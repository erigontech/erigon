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
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
)

// Capability is a colon-namespaced authorisation token. The package
// recognises a fixed set of snapshot capabilities; unrecognised values
// are rejected at parse time so a typo in a delegation surfaces
// immediately rather than at trust-evaluation time.
type Capability string

const (
	// CapAdvertise authorises the audience to advertise V2 manifests
	// the verifier should treat as trusted source claims.
	CapAdvertise Capability = "snapshot:advertise"

	// CapServe authorises the audience to serve snapshot file bytes
	// to the verifier (i.e. be picked as a download source).
	CapServe Capability = "snapshot:serve"

	// CapAuxServe authorises the audience to serve derived data rather than
	// chain bytes. Reserved and granted to nobody: serving it is a different
	// right from CapServe and must not be implied by it. Registered here
	// because an unrecognised capability is rejected at parse time, which
	// would otherwise make the name undelegatable later.
	//
	// It predates extensions being modelled as narrowings of one grant
	// (CommandAdvertiseType), which is where this right belongs. It cannot
	// move until serving has a command path to narrow, since it lives in this
	// vocabulary and the narrowings live in the other.
	CapAuxServe Capability = "aux:serve"

	// spec:Admission.Grant
	// CapAdmit names an identity that may admit content to the archive, and
	// so counts towards a quorum denominator: admission is a granted role, so
	// an identity the trust anchor never delegated to is in no population
	// however much it advertises (spec/lean/Archival/Admission.lean). Deliberately not implied by
	// CapAdvertise - the offer and the admission are two readings of one
	// document, and a denominator assembled from offers is a denominator
	// assembled from self-assertions.
	//
	// The grant's NotBefore/Expires are what make a denominator answerable
	// as of an instant, which a coordinate's population needs: it is pinned
	// to the era the coordinate came into being, not to who is granted now.
	//
	// Reserved and granted to nobody yet: the quorum denominator still
	// counts observed issuers. Registered here because an unrecognised
	// capability is rejected at parse time, which would otherwise make the
	// name undelegatable later.
	CapAdmit Capability = "snapshot:admit"

	// CapDelegate authorises the audience to issue further
	// delegations under a chain rooted at this delegation. Without
	// this, the audience is a leaf authority — it can advertise/serve
	// per its own caps but cannot pass authority on.
	CapDelegate Capability = "snapshot:delegate"

	// CapContentHashPrefix is the prefix of a Content-UCAN capability.
	// Unlike the fixed snapshot:* capabilities, a content-hash
	// capability is dynamic: chain.v2:hash:<sha256-hex> binds a Content
	// UCAN to the exact manifest bytes it attests. Recognised
	// prefix-wise (see ParseContentHashCapability), not by exact match.
	CapContentHashPrefix = "chain.v2:hash:"

	// CapResidencyHashPrefix binds a Content UCAN to the exact residency
	// document it attests: residency:hash:<sha256-hex>. A residency document
	// carries what an issuer holds and will serve, which changes far more
	// often than a catalogue, so it is attested separately and its UCAN is
	// re-minted whenever the document is re-issued. Recognised prefix-wise,
	// like CapContentHashPrefix.
	CapResidencyHashPrefix = "residency:hash:"

	// CapForkTransitionPrefix is the prefix of a fork-transition
	// capability that authorises the audience to invoke debug_setFork
	// against a running node for a specific target fork. Dynamic
	// (parsed prefix-wise via ParseForkTransitionCapability); form is
	// fork:transition:<fork-chain-name>. Binding the capability to a
	// specific chain name prevents a UCAN issued for one fork from
	// authorising transitions to another.
	//
	// Verified in-process by Ethereum.SetFork before delegating to
	// fork.Controller — reaching the RPC no longer implies control
	// over chain identity. Operators mint transition caps via
	// MintForkTransitionUCAN (short-lived; hours-to-days) rather than
	// reusing the long-lived fork-authority UCAN.
	CapForkTransitionPrefix = "fork:transition:"
)

// AllCapabilities is the canonical set the package recognises.
var AllCapabilities = []Capability{
	CapAdvertise,
	CapServe,
	CapAuxServe,
	CapAdmit,
	CapDelegate,
}

// ParseCapabilities parses a comma-separated list of capability
// strings, returning the canonical (sorted, de-duplicated) form. An
// unrecognised value is reported as an error so a CLI typo is caught
// at issue time rather than verify time. This is the CLI-facing entry
// point; it only accepts the fixed AllCapabilities set because
// prefix-based caps (content-hash, forked-from) are not human-entered.
func ParseCapabilities(s string) ([]string, error) {
	if strings.TrimSpace(s) == "" {
		return nil, fmt.Errorf("capability list is empty")
	}
	known := make(map[string]struct{}, len(AllCapabilities))
	for _, c := range AllCapabilities {
		known[string(c)] = struct{}{}
	}
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		if _, ok := known[p]; !ok {
			return nil, fmt.Errorf("unknown capability %q (known: %s)", p, capabilityNamesJoined())
		}
		out = append(out, p)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("capability list resolved to empty after trimming")
	}
	return canonicalCapabilities(out), nil
}

// validateCapability accepts the programmatic superset that Mint*
// callers construct via New: fixed AllCapabilities plus the two dynamic
// prefix caps (chain.v2:hash:<64-hex>, fork:transition:<name>). Rejects
// typos and malformed prefix payloads at mint time so a bad cap can't
// slip past to Verify.
func validateCapability(c string) error {
	if c == "" {
		return fmt.Errorf("empty capability")
	}
	for _, k := range AllCapabilities {
		if c == string(k) {
			return nil
		}
	}
	if hashHex, ok := ParseContentHashCapability(c); ok {
		if len(hashHex) != 2*sha256.Size {
			return fmt.Errorf("content-hash capability %q: hash must be %d lowercase hex chars", c, 2*sha256.Size)
		}
		if _, err := hex.DecodeString(hashHex); err != nil {
			return fmt.Errorf("content-hash capability %q: hash is not valid hex", c)
		}
		return nil
	}
	if _, ok := ParseForkTransitionCapability(c); ok {
		return nil
	}
	return fmt.Errorf("unknown capability %q", c)
}

// ContentHashCapability builds the Content-UCAN capability binding an
// attestation to a manifest: chain.v2:hash:<sha256-hex>. hashHex is the
// lowercase hex sha256 of the manifest's .toml bytes.
func ContentHashCapability(hashHex string) string {
	return CapContentHashPrefix + hashHex
}

// ParseContentHashCapability reports whether cap is a content-hash
// capability and, if so, returns the hex hash it binds. ok=false for
// any non-content-hash capability.
func ParseContentHashCapability(capability string) (hashHex string, ok bool) {
	if !strings.HasPrefix(capability, CapContentHashPrefix) {
		return "", false
	}
	return strings.TrimPrefix(capability, CapContentHashPrefix), true
}

// ParseResidencyHashCapability is ParseContentHashCapability for a residency
// document's Content UCAN.
func ParseResidencyHashCapability(capability string) (hashHex string, ok bool) {
	if !strings.HasPrefix(capability, CapResidencyHashPrefix) {
		return "", false
	}
	return strings.TrimPrefix(capability, CapResidencyHashPrefix), true
}

// ForkTransitionCapability builds a fork-transition capability for a
// specific fork chain name: fork:transition:<name>. Bearer of a UCAN
// carrying this cap can invoke debug_setFork against a node whose
// operator accepts the UCAN's issuer trust root, for THAT fork
// specifically. Different fork name → separate cap → replay across
// forks is impossible.
func ForkTransitionCapability(forkChainName string) (string, error) {
	name := strings.TrimSpace(forkChainName)
	if name == "" {
		return "", fmt.Errorf("ForkTransitionCapability: empty fork chain name")
	}
	if strings.ContainsAny(name, " \t\n\r") {
		return "", fmt.Errorf("ForkTransitionCapability: fork chain name %q contains whitespace", forkChainName)
	}
	return CapForkTransitionPrefix + name, nil
}

// ParseForkTransitionCapability reports whether cap is a
// fork-transition capability and, if so, returns the fork chain name
// it binds. ok=false for any non-fork-transition capability or for
// an empty target name.
func ParseForkTransitionCapability(capability string) (forkChainName string, ok bool) {
	if !strings.HasPrefix(capability, CapForkTransitionPrefix) {
		return "", false
	}
	name := strings.TrimPrefix(capability, CapForkTransitionPrefix)
	if name == "" {
		return "", false
	}
	return name, true
}

func capabilityNamesJoined() string {
	parts := make([]string, len(AllCapabilities))
	for i, c := range AllCapabilities {
		parts[i] = string(c)
	}
	return strings.Join(parts, ", ")
}
