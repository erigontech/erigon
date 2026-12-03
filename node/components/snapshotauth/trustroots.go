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
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/mr-tron/base58"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
	"github.com/erigontech/erigon/p2p/enode"
)

// didKeySecp256k1Prefix is the secp256k1-pub multicodec (0xe7) in
// unsigned-varint form, the leading bytes of a did:key payload for a
// secp256k1 public key.
var didKeySecp256k1Prefix = []byte{0xe7, 0x01}

// TrustRoot is an identity we are configured to trust, named by its
// SCID. It holds no key: which keys speak for an identity is what that
// identity's log says, and the log answers it differently at different
// times. ResolveTrustRoots turns a root into the keys it names.
//
// DID is the spelling the operator wrote, kept so diagnostics can say
// what they configured rather than what it resolved to.
type TrustRoot struct {
	SCID string
	DID  string

	// Floor is how far the anchor says this identity's log had run when it
	// was written. A root kept cold is never a peer, so its log arrives from
	// whoever carries it, and a prefix of a valid log is a valid log — the
	// floor is what a carried copy has to clear. Nil for a root whose log is
	// already held.
	Floor *LogFloor

	// log is carried only by a root minted from a bare key, where the
	// identity is synthetic and we already hold every entry it will
	// ever have. A did:scid root leaves this empty and is resolved.
	log []map[string]any
}

// LogFloor is a position in a log and the entry that occupies it. The
// position alone would miss an authority that signed two different
// successors: both forks verify and run to the same length.
type LogFloor struct {
	Depth   int
	Version string
}

// ResolvedRoot is a TrustRoot together with its verified log. Trust
// decisions are made against State, never against a key held here.
type ResolvedRoot struct {
	TrustRoot
	State *scid.State

	// Entries is the log that was verified to produce State. A root is
	// resolved once, from a source the operator chose; keeping its entries
	// is what lets a chain naming the root be walked later without asking
	// the network for something already settled.
	Entries []map[string]any
}

// ParseTrustRoots parses the --snapshot.trust-roots specification (a
// comma-separated list) into TrustRoots. Every element names an
// identity, whichever way it is spelled:
//
//   - "did:scid:vh:1:..."       — an identity's own identifier; its log
//     is fetched at resolution time.
//   - "enr:..." / "enode://..." — a node record. The embedded key is
//     not an identity, so it is wrapped into the frozen identity that
//     key amounts to.
//   - "did:key:z..."            — a base58btc did:key over a secp256k1
//     key; wrapped the same way.
//   - 66 hex chars              — a raw 33-byte compressed secp256k1
//     key; wrapped the same way.
//
// A wrapped key is a real identity that can never rotate, which is what
// configuring a bare key has always meant. Writing a did:scid instead
// is what buys rotation and revocation.
//
// Whitespace around elements and empty elements are ignored; an empty
// spec yields a nil slice and no error.
func ParseTrustRoots(spec string) ([]TrustRoot, error) {
	var roots []TrustRoot
	for raw := range strings.SplitSeq(spec, ",") {
		elem := strings.TrimSpace(raw)
		if elem == "" {
			continue
		}
		root, err := parseTrustRoot(elem)
		if err != nil {
			return nil, fmt.Errorf("trust root %q: %w", elem, err)
		}
		roots = append(roots, root)
	}
	return roots, nil
}

func parseTrustRoot(elem string) (TrustRoot, error) {
	elem, floor, err := splitFloor(elem)
	if err != nil {
		return TrustRoot{}, err
	}
	root, err := parseRootIdentity(elem)
	if err != nil {
		return TrustRoot{}, err
	}
	root.Floor = floor
	return root, nil
}

// splitFloor takes the "@<depth>:<versionId>" an anchor may carry off the
// identity it qualifies.
func splitFloor(elem string) (string, *LogFloor, error) {
	id, suffix, found := strings.Cut(elem, "@")
	if !found {
		return elem, nil, nil
	}
	depthText, version, ok := strings.Cut(suffix, ":")
	if !ok || version == "" {
		return "", nil, fmt.Errorf("floor %q is not <depth>:<versionId>", suffix)
	}
	depth, err := strconv.Atoi(depthText)
	if err != nil || depth < 1 {
		return "", nil, fmt.Errorf("floor depth %q is not a positive count", depthText)
	}
	return id, &LogFloor{Depth: depth, Version: version}, nil
}

func parseRootIdentity(elem string) (TrustRoot, error) {
	switch {
	case elem == DevRootSpec:
		return DevRoot()
	case strings.HasPrefix(elem, scid.DIDPrefix):
		id, ok := scid.ParseDID(elem)
		if !ok {
			return TrustRoot{}, fmt.Errorf("did:scid does not carry a base58 sha256 identifier")
		}
		return TrustRoot{SCID: id, DID: elem}, nil
	case strings.HasPrefix(elem, "did:web:"):
		return TrustRoot{}, fmt.Errorf("did:web trust roots are not yet supported")
	case strings.HasPrefix(elem, "did:"):
		pub, err := didKeyPubkey(elem)
		if err != nil {
			return TrustRoot{}, err
		}
		return frozenRoot(pub, elem)
	case strings.HasPrefix(elem, "enr:"), strings.HasPrefix(elem, "enode://"):
		n, err := enode.Parse(enode.ValidSchemes, elem)
		if err != nil {
			return TrustRoot{}, fmt.Errorf("parse node record: %w", err)
		}
		pub := n.Pubkey()
		if pub == nil {
			return TrustRoot{}, fmt.Errorf("node record carries no secp256k1 key")
		}
		return frozenRoot(crypto.CompressPubkey(pub), elem)
	default:
		pub, err := hex.DecodeString(strings.TrimPrefix(elem, "0x"))
		if err != nil {
			return TrustRoot{}, fmt.Errorf("not an enr:, did:, or hex pubkey")
		}
		return frozenRoot(pub, elem)
	}
}

// TrustRootForKey returns the identity a bare public key amounts to: a
// frozen one, holding that key and unable to rotate. Use it where a key
// arrives from somewhere that predates identities — an old config
// field, a manifest written before the log existed.
func TrustRootForKey(pub []byte) (TrustRoot, error) {
	return frozenRoot(pub, hex.EncodeToString(pub))
}

// frozenRoot wraps a bare key into the identity it amounts to. The DID
// kept is the spelling the operator wrote, so an error message names
// what is in their config file.
func frozenRoot(pub []byte, spelling string) (TrustRoot, error) {
	g, err := scid.FrozenKey(pub)
	if err != nil {
		return TrustRoot{}, err
	}
	return TrustRoot{SCID: g.SCID, DID: spelling, log: []map[string]any{g.Doc}}, nil
}

func didKeyPubkey(did string) ([]byte, error) {
	const prefix = "did:key:z"
	if !strings.HasPrefix(did, prefix) {
		return nil, fmt.Errorf("only did:key with base58btc multibase (z...) is supported")
	}
	decoded, err := base58.Decode(strings.TrimPrefix(did, prefix))
	if err != nil {
		return nil, fmt.Errorf("base58 decode: %w", err)
	}
	if !bytes.HasPrefix(decoded, didKeySecp256k1Prefix) {
		return nil, fmt.Errorf("did:key is not a secp256k1 key")
	}
	pub := decoded[len(didKeySecp256k1Prefix):]
	if err := validateCompressedPubkey(pub); err != nil {
		return nil, err
	}
	return pub, nil
}

func validateCompressedPubkey(pub []byte) error {
	if len(pub) != 33 {
		return fmt.Errorf("compressed secp256k1 pubkey must be 33 bytes, got %d", len(pub))
	}
	if _, err := crypto.DecompressPubkey(pub); err != nil {
		return fmt.Errorf("invalid compressed secp256k1 pubkey: %w", err)
	}
	return nil
}

// LogResolver fetches the entries of an append-only log by the SCID it
// belongs to. Where the log comes from — disk, a peer, a web host — is
// the caller's concern; ResolveTrustRoots binds the result back to the
// requested SCID, so a resolver cannot answer with another identity.
type LogResolver func(scidID string) (entries []map[string]any, err error)

// ResolveTrustRoots reads each root's log and returns what it says. A
// root minted from a bare key carries its own log and never reaches the
// resolver, so a key-only configuration needs no resolver at all.
//
// A log naming no authority is an error rather than an empty set:
// silently resolving to nothing would leave the operator with a
// configured root that can never match.
func ResolveTrustRoots(roots []TrustRoot, resolve LogResolver) ([]ResolvedRoot, error) {
	out := make([]ResolvedRoot, 0, len(roots))
	for _, r := range roots {
		entries, err := rootEntries(r, resolve)
		if err != nil {
			return nil, err
		}
		if entries == nil {
			// Nothing local, but the anchor says how far the log had run, so a
			// copy carried by a peer can be held to that and the node starts
			// without one.
			out = append(out, ResolvedRoot{TrustRoot: r})
			continue
		}
		state, err := scid.VerifyLog(entries)
		if err != nil {
			return nil, fmt.Errorf("trust root %s: %w", r.DID, err)
		}
		if state.SCID != r.SCID {
			return nil, fmt.Errorf("trust root %s: resolved log does not identify it (got %s)", r.DID, state.SCID)
		}
		if len(state.Authorities) == 0 {
			return nil, fmt.Errorf("trust root %s: log names no authority", r.DID)
		}
		if err := r.Floor.satisfiedBy(entries); err != nil {
			return nil, fmt.Errorf("trust root %s: %w", r.DID, err)
		}
		out = append(out, ResolvedRoot{TrustRoot: r, State: state, Entries: entries})
	}
	return out, nil
}

// rootEntries returns the log a root was configured with or resolved to, and
// nil when there is none to be had and the anchor's floor makes that safe.
func rootEntries(r TrustRoot, resolve LogResolver) ([]map[string]any, error) {
	if r.log != nil {
		return r.log, nil
	}
	if resolve != nil {
		entries, err := resolve(r.SCID)
		if err == nil {
			return entries, nil
		}
		if r.Floor == nil {
			return nil, fmt.Errorf("trust root %s: resolve log: %w", r.DID, err)
		}
		return nil, nil
	}
	if r.Floor == nil {
		return nil, fmt.Errorf("trust root %s: no log resolver supplied, and the anchor names no floor "+
			"a carried copy could be held to", r.DID)
	}
	return nil, nil
}

// satisfiedBy reports whether a log reaches the floor and holds the entry the
// floor names there. A nil floor asks nothing.
func (f *LogFloor) satisfiedBy(entries []map[string]any) error {
	if f == nil {
		return nil
	}
	if len(entries) < f.Depth {
		return fmt.Errorf("log stops at %d entries, short of the anchor's floor at %d", len(entries), f.Depth)
	}
	version, err := scid.VersionIDOf(entries[f.Depth-1])
	if err != nil {
		return fmt.Errorf("entry %d: %w", f.Depth, err)
	}
	if version != f.Version {
		return fmt.Errorf("entry %d is %s, and the anchor names %s there", f.Depth, version, f.Version)
	}
	return nil
}

// TrustRootPin is the stored form of a configured root set: the SCIDs it
// names, sorted and comma-joined. It is what locks a trust universe to a
// datadir, and it is written plainly so an operator can read back what
// their datadir is pinned to.
//
// Rotating the keys behind a root does not change it, which is the whole
// reason a root is an identity rather than a key.
func TrustRootPin(roots []TrustRoot) string {
	ids := make([]string, len(roots))
	for i, r := range roots {
		ids[i] = r.SCID
	}
	sort.Strings(ids)
	return strings.Join(ids, ",")
}

// TrustRootPinMatches reports whether a value read back from a datadir
// still names the configured roots, accepting the opaque 32-byte hash
// that datadirs created before the pin was readable hold.
func TrustRootPinMatches(stored []byte, spec string, roots []TrustRoot) bool {
	if len(stored) == sha256.Size {
		legacy, err := legacyFingerprint(spec)
		return err == nil && bytes.Equal(stored, legacy[:])
	}
	pin := TrustRootPin(roots)
	if string(stored) == pin {
		return true
	}
	dev, err := DevRoot()
	if err != nil {
		return false
	}
	classical := strings.Split(string(stored), ",")
	for i, id := range classical {
		if id == classicalDevSCID {
			classical[i] = dev.SCID
		}
	}
	sort.Strings(classical)
	return strings.Join(classical, ",") == pin
}

// classicalDevSCID is the development root as it was before the dev key moved
// to a post-quantum suite. A datadir pinned to it was pinned to "dev", which
// names the same root.
const classicalDevSCID = "DsKKKrejY9onv1zzgtHLN5CB4oPB4mYRemnjqWjJCf3H"

// SeedFloors installs every configured anchor's floor into the ratchet, so a
// log carried by a peer is held to what the anchor said even on a datadir
// that has never seen that identity.
func SeedFloors(ratchet *LogRatchet, roots []ResolvedRoot) error {
	if ratchet == nil {
		return nil
	}
	for _, r := range roots {
		if r.Floor == nil {
			continue
		}
		if err := ratchet.Seed(r.SCID, *r.Floor); err != nil {
			return fmt.Errorf("trust root %s: %w", r.DID, err)
		}
	}
	return nil
}
