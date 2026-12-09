// Copyright 2026 The Erigon Authors
// This file is part of Erigon.
//
// Erigon is free software: you can redistribute it and/or modify
// it under the terms of the GNU Lesser General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// Erigon is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU Lesser General Public License for more details.
//
// You should have received a copy of the GNU Lesser General Public License
// along with Erigon. If not, see <http://www.gnu.org/licenses/>.

package snapshotauth

import (
	"errors"
	"fmt"
	"slices"
	"time"
)

// maxChainDepth bounds the parent walk. Since v2 delegations link
// parents by hash (resolved out-of-band), a malicious artefact could
// otherwise present an unbounded — or cyclic — chain. 16 links is far
// beyond any legitimate delegation depth.
const maxChainDepth = 16

// ParentResolver fetches a parent delegation's canonical CBOR by its
// sha256 hash (the value stored in a child's ParentHash). The verifier
// binds the result back to the requested hash, so a resolver cannot
// substitute a different parent. Returns an error if the hash is
// unknown. nil is acceptable only when verifying a root or a chain
// known to be single-link.
type ParentResolver func(parentHash []byte) (parentCBOR []byte, err error)

// Verifier evaluates a delegation chain against a configured set of
// trust roots. Construct once with NewVerifier; Verify is safe to call
// concurrently — Verifier holds no mutable state.
type Verifier struct {
	roots []ResolvedRoot
}

// NewVerifier returns a Verifier configured with the given resolved
// roots. The slice is copied; the verifier won't observe later
// mutations. Resolve roots with ResolveTrustRoots first — a Verifier
// decides against what a root's log says, so an unresolved root has
// nothing to decide against.
func NewVerifier(roots []ResolvedRoot) *Verifier {
	cp := make([]ResolvedRoot, len(roots))
	copy(cp, roots)
	return &Verifier{roots: cp}
}

// VerifyResult is the validated outcome of a successful chain check.
// MatchedRoot tells the caller WHICH configured root the chain rooted
// at — useful for diagnostics (which DID / ENR / bootnode endorsed
// this peer).
type VerifyResult struct {
	Leaf        *Delegation
	Chain       []*Delegation // root..leaf order
	MatchedRoot TrustRoot
}

// Verify checks a delegation chain against the configured trust roots.
// On success returns the decoded leaf and the matched root. Returns an
// error describing the first failure (signature, time, capability
// attenuation, depth, audience, or no-matching-root).
//
// Required-side parameters:
//
//   - leafCBOR: canonical CBOR of the leaf delegation (the deepest
//     link the peer presented; parent links nest inside).
//   - audience: 33-byte compressed pubkey the leaf must address — the
//     peer whose authority we are checking.
//   - requireCaps: capabilities the leaf must grant; usually
//     [snapshot:advertise, snapshot:serve] for source selection.
//   - now: evaluation time (caller passes time.Now() in production;
//     tests pass a fixed instant).
//   - resolveParent: fetches each parent delegation by its ParentHash.
//     May be nil when the leaf is a root (no ParentHash) — a non-root
//     leaf with a nil resolver is an error.
func (v *Verifier) Verify(leafCBOR []byte, audience []byte, requireCaps []string, now time.Time, resolveParent ParentResolver) (*VerifyResult, error) {
	if len(v.roots) == 0 {
		return nil, errors.New("verifier has no trust roots configured")
	}

	leaf, err := Decode(leafCBOR)
	if err != nil {
		return nil, fmt.Errorf("decode leaf: %w", err)
	}
	if !equalBytes(leaf.Audience, audience) {
		return nil, fmt.Errorf("leaf audience does not match expected pubkey")
	}

	// Walk back to the root, building the chain leaf..root, then
	// reverse so each step verifies against its parent above it. v2
	// delegations link parents by hash: resolveParent fetches the
	// parent CBOR and the result is bound back to ParentHash, so a
	// resolver cannot substitute a different parent.
	chainLeafFirst := []*Delegation{leaf}
	for cur := leaf; len(cur.ParentHash) > 0; {
		if resolveParent == nil {
			return nil, fmt.Errorf("delegation at depth %d has a parent but no ParentResolver was supplied", len(chainLeafFirst)-1)
		}
		if len(chainLeafFirst) >= maxChainDepth {
			return nil, fmt.Errorf("delegation chain exceeds max depth %d (cyclic or abusive parent links?)", maxChainDepth)
		}
		parentCBOR, err := resolveParent(cur.ParentHash)
		if err != nil {
			return nil, fmt.Errorf("resolve parent at depth %d: %w", len(chainLeafFirst), err)
		}
		if !equalBytes(HashOf(parentCBOR), cur.ParentHash) {
			return nil, fmt.Errorf("resolved parent at depth %d does not hash to the child's ParentHash", len(chainLeafFirst))
		}
		parent, err := Decode(parentCBOR)
		if err != nil {
			return nil, fmt.Errorf("decode parent at depth %d: %w", len(chainLeafFirst), err)
		}
		chainLeafFirst = append(chainLeafFirst, parent)
		cur = parent
	}
	// Reverse to root..leaf so loop indices read naturally.
	chain := make([]*Delegation, len(chainLeafFirst))
	for i, d := range chainLeafFirst {
		chain[len(chainLeafFirst)-1-i] = d
	}
	root := chain[0]

	matched, ok := RootNaming(v.roots, root.Issuer, issuedAt(root, now))
	if !ok {
		return nil, fmt.Errorf("chain root issuer is not an authority of any configured trust root")
	}

	for i, link := range chain {
		if err := link.VerifySignature(); err != nil {
			return nil, fmt.Errorf("signature failure at depth %d: %w", i, err)
		}
		if !timeWithin(link, now) {
			return nil, fmt.Errorf("delegation at depth %d not currently valid (NotBefore/Expires bounds)", i)
		}
		if i > 0 {
			parent := chain[i-1]
			if !equalBytes(parent.Audience, link.Issuer) {
				return nil, fmt.Errorf("chain integrity break at depth %d: parent.audience != child.issuer", i)
			}
			if !capabilitiesAreSubset(link.Capabilities, parent.Capabilities) {
				return nil, fmt.Errorf("capability attenuation violated at depth %d: child grants caps the parent did not", i)
			}
			if parent.DepthCap == 0 {
				return nil, fmt.Errorf("parent at depth %d is a leaf (DepthCap=0); cannot re-delegate", i-1)
			}
			if link.DepthCap > parent.DepthCap-1 {
				return nil, fmt.Errorf("depth attenuation violated at depth %d: child cap %d > parent cap %d - 1",
					i, link.DepthCap, parent.DepthCap)
			}
			if !hasCapability(parent.Capabilities, string(CapDelegate)) {
				return nil, fmt.Errorf("parent at depth %d lacks snapshot:delegate; cannot re-delegate", i-1)
			}
		}
	}

	for _, want := range requireCaps {
		if !hasCapability(leaf.Capabilities, want) {
			return nil, fmt.Errorf("leaf missing required capability %q", want)
		}
	}

	// Defense-in-depth: a leaf carrying a chain.v2:hash: cap declares
	// itself a Content UCAN, which by contract is self-issued
	// (a self-issued attestation). A consumer that reads leaf.Audience to derive
	// publisher identity would be fooled by a crafted UCAN with
	// issuer != audience, so reject that shape here.
	if leafHasContentHashCap(leaf) && !equalBytes(leaf.Issuer, leaf.Audience) {
		return nil, errors.New("content UCAN leaf must be self-issued (issuer == audience)")
	}

	return &VerifyResult{
		Leaf:        leaf,
		Chain:       chain,
		MatchedRoot: matched,
	}, nil
}

// RootNaming returns the first root whose log named the given key as an
// authority at the given moment.
//
// The moment matters, and it is the one the signature was made at, not
// now: a key that signed while it held authority goes on having signed,
// so a later rotation must not retroactively void what it issued.
// Revoking what a compromised key signed is the revocation list's job,
// not the log's. An empty root set names nothing.
func RootNaming(roots []ResolvedRoot, key []byte, at time.Time) (TrustRoot, bool) {
	if len(key) == 0 {
		return TrustRoot{}, false
	}
	for _, r := range roots {
		for _, authority := range r.State.AuthoritiesAt(at) {
			if equalBytes(authority, key) {
				return r.TrustRoot, true
			}
		}
	}
	return TrustRoot{}, false
}

// issuedAt is when a delegation says it started speaking. A delegation
// with no NotBefore names no moment, so it is judged as of now.
func issuedAt(d *Delegation, now time.Time) time.Time {
	if d.NotBefore == 0 {
		return now
	}
	return time.Unix(d.NotBefore, 0)
}

// timeWithin reports whether now is in [NotBefore, Expires]. Zero
// NotBefore means effective-immediately; zero Expires means indefinite.
func timeWithin(d *Delegation, now time.Time) bool {
	unix := now.Unix()
	if d.NotBefore != 0 && unix < d.NotBefore {
		return false
	}
	if d.Expires != 0 && unix > d.Expires {
		return false
	}
	return true
}

// capabilitiesAreSubset reports whether every capability in child is
// also in parent. Both slices are assumed already sorted/de-duplicated
// (the canonical form New() produces).
func capabilitiesAreSubset(child, parent []string) bool {
	parentSet := make(map[string]struct{}, len(parent))
	for _, c := range parent {
		parentSet[c] = struct{}{}
	}
	for _, c := range child {
		if _, ok := parentSet[c]; !ok {
			return false
		}
	}
	return true
}

func hasCapability(caps []string, want string) bool {
	return slices.Contains(caps, want)
}

// leafHasContentHashCap reports whether a leaf binds a document by its hash -
// a catalogue's Content UCAN or a residency document's. Either shape is
// self-issued by contract, which is what the caller checks.
func leafHasContentHashCap(d *Delegation) bool {
	for _, c := range d.Capabilities {
		if _, ok := ParseContentHashCapability(c); ok {
			return true
		}
		if _, ok := ParseResidencyHashCapability(c); ok {
			return true
		}
	}
	return false
}
