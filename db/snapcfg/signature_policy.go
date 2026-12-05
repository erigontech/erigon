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

package snapcfg

import (
	"fmt"
	"slices"
	"strings"
)

// SignaturePolicy is which signature suites a chain's identities are built
// from and checked against.
//
// Suites are named here as strings rather than resolved, because this package
// is configuration: the names are turned into suites where the identity layer
// is wired, and an unknown name is reported there.
type SignaturePolicy struct {
	// Mint is the suite a new identity on this chain derives its authority
	// keys in. It does not move an existing identity: a log commits to its
	// successor key by hash, so changing suite is a rotation, not an edit.
	Mint string

	// Accept is every suite this chain's verifiers admit. Carrying the old
	// suite alongside the new one is how a chain migrates; dropping it is how
	// the migration finishes, and until then the stronger suite buys nothing,
	// because an attacker simply presents an identity in the weaker one.
	Accept []string
}

// DefaultSignaturePolicy is what a chain that says nothing uses.
//
// Post-quantum, and nothing classical alone: an identity log never expires,
// so one minted in a breakable suite stays forgeable for as long as it is
// pinned. Must name the suite scid.SeedKeyring defaults to.
var DefaultSignaturePolicy = SignaturePolicy{
	Mint:   "secp256k1+ml-dsa-44",
	Accept: []string{"secp256k1+ml-dsa-44"},
}

// EmbeddedSignaturePolicy holds per-chain overrides. Chains absent from the
// map use DefaultSignaturePolicy, or their parent's policy when they are a
// fork.
var EmbeddedSignaturePolicy = map[string]SignaturePolicy{}

// SignaturePolicyFor returns the policy for a chain, falling back through its
// ancestry before the default.
//
// ancestry is the chain's parents, nearest first. A fork that fell back to the
// default would undo its parent's move to a stronger suite just by being
// created, so the parent's policy is the floor until the fork states its own.
func SignaturePolicyFor(chain string, ancestry ...string) SignaturePolicy {
	for _, name := range append([]string{chain}, ancestry...) {
		if p, ok := EmbeddedSignaturePolicy[name]; ok {
			return p
		}
	}
	return DefaultSignaturePolicy
}

// Validate reports a policy that could never work.
func (p SignaturePolicy) Validate() error {
	mint := strings.TrimSpace(p.Mint)
	if mint == "" {
		return fmt.Errorf("signature policy names no suite to mint identities in")
	}
	if len(p.Accept) == 0 {
		return fmt.Errorf("signature policy accepts no suite, so it could verify nothing")
	}
	if !slices.Contains(p.Accept, mint) {
		return fmt.Errorf("signature policy mints %s and does not accept it, so this node could not verify what it signs", mint)
	}
	return nil
}

// ParseSignaturePolicy reads an operator override.
//
// The grammar is the mint suite first, then any further suites to accept:
// "secp256k1+ml-dsa-44,secp256k1" mints hybrid keys and still verifies
// classical ones. The mint suite is always accepted, so the invariant
// Validate checks cannot be broken by writing the flag.
func ParseSignaturePolicy(spec string) (SignaturePolicy, error) {
	parts := strings.Split(spec, ",")
	out := SignaturePolicy{}
	for _, p := range parts {
		name := strings.TrimSpace(p)
		if name == "" {
			continue
		}
		if out.Mint == "" {
			out.Mint = name
		}
		if !slices.Contains(out.Accept, name) {
			out.Accept = append(out.Accept, name)
		}
	}
	if out.Mint == "" {
		return SignaturePolicy{}, fmt.Errorf("signature-suite spec %q names no suite", spec)
	}
	return out, out.Validate()
}

// ResolveSignaturePolicy is the policy a node runs under: the operator's
// override when given, otherwise the chain's, otherwise its parent's, and
// finally the default.
func ResolveSignaturePolicy(chain, override string, ancestry ...string) (SignaturePolicy, error) {
	if strings.TrimSpace(override) != "" {
		return ParseSignaturePolicy(override)
	}
	p := SignaturePolicyFor(chain, ancestry...)
	return p, p.Validate()
}
