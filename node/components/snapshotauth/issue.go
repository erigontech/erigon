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
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

// IssueBundle is what an operator hands a node: a grant from the root whose
// log is given, and that log alongside it so a consumer can check the grant
// without the root ever being online.
//
// The signer must be one the root's log currently names, which is checked
// here rather than left for a consumer to discover.
func IssueBundle(ctx context.Context, rootLog []map[string]any, signer scid.Signer,
	audienceDID string, grants []GrantSpec, now time.Time,
) ([]byte, error) {
	state, err := scid.VerifyLog(rootLog)
	if err != nil {
		return nil, fmt.Errorf("issue bundle: root log: %w", err)
	}
	if !names(state.AuthoritiesAt(time.Now()), signer.PublicKey()) {
		return nil, fmt.Errorf("issue bundle: %s does not name this key as its authority",
			scid.DIDPrefix+state.SCID)
	}
	if len(grants) == 0 {
		return nil, fmt.Errorf("issue bundle: no grant to issue")
	}
	delegations := make([][]byte, 0, len(grants))
	for _, g := range grants {
		delegation, mintErr := MintGrant(ctx, scid.DIDPrefix+state.SCID, audienceDID, g.Command, signer, now.Add(g.Validity))
		if mintErr != nil {
			return nil, mintErr
		}
		delegations = append(delegations, delegation)
	}
	logBytes, err := scid.MarshalLog(rootLog)
	if err != nil {
		return nil, fmt.Errorf("issue bundle: %w", err)
	}
	return MarshalBundle(&ProofBundle{
		Delegations: delegations,
		Logs:        [][]byte{logBytes},
	})
}

// AuthoritySignerFor returns the keyring generation an identity's log
// currently names, or nil when the keyring holds none of them. A log cannot
// have rotated more often than it has entries, so the search is bounded by
// the log itself.
func AuthoritySignerFor(ctx context.Context, ring scid.Keyring, state *scid.State,
	logLen int, at time.Time,
) (scid.Signer, error) {
	if state == nil {
		return nil, fmt.Errorf("authority signer: nothing resolved to name one")
	}
	want := state.AuthoritiesAt(at)
	for generation := uint32(0); int(generation) <= logLen; generation++ {
		signer, err := ring.At(ctx, generation)
		if err != nil {
			return nil, err
		}
		if names(want, signer.PublicKey()) {
			return signer, nil
		}
	}
	return nil, nil
}

func names(keys [][]byte, want []byte) bool {
	for _, k := range keys {
		if bytes.Equal(k, want) {
			return true
		}
	}
	return false
}

// AnchorSpelling is what consumers pin for this root: its identity and how
// far its log had run when the anchor was written. Deriving it from the same
// log a grant was issued under is what keeps the two from disagreeing.
func AnchorSpelling(rootLog []map[string]any) (string, error) {
	state, err := scid.VerifyLog(rootLog)
	if err != nil {
		return "", err
	}
	version, err := scid.VersionIDOf(rootLog[len(rootLog)-1])
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s%s@%d:%s", scid.DIDPrefix, state.SCID, len(rootLog), version), nil
}

// MintRoot creates a trust root for a chain: a genesis document naming the
// first authority the seed derives and committing to its successor, so the
// root can rotate without ever becoming a different identity.
//
// The chain's genesis hash is what anchors it. Two operators minting a root
// for the same chain get different identities, which is correct — a root is
// who vouches, not what is vouched for.
func MintRoot(ctx context.Context, seed []byte, chainName string, genesisHash common.Hash,
	at time.Time,
) ([]map[string]any, error) {
	ring := scid.SeedKeyring{Seed: seed}
	authority, err := ring.At(ctx, 0)
	if err != nil {
		return nil, err
	}
	successor, err := ring.At(ctx, 1)
	if err != nil {
		return nil, err
	}
	g, err := scid.NewChainGenesis(scid.GenesisParams{
		Chain:         scid.ChainRef{Name: chainName, GenesisHash: genesisHash},
		UpdateKeys:    [][]byte{authority.PublicKey()},
		NextKeyHashes: [][]byte{scid.KeyHash(successor.PublicKey())},
		Time:          at,
	})
	if err != nil {
		return nil, err
	}
	return []map[string]any{g.Doc}, nil
}

// ParseGrantSpecs reads grants written as command or command=validity.
func ParseGrantSpecs(specs []string) ([]GrantSpec, error) {
	grants := make([]GrantSpec, 0, len(specs))
	for _, spec := range specs {
		command, validityText, hasValidity := strings.Cut(spec, "=")
		if !strings.HasPrefix(command, "/") {
			return nil, fmt.Errorf("grant %q: a command is a path starting with /", spec)
		}
		validity := DefaultAuthorityValidity
		if hasValidity {
			v, err := time.ParseDuration(validityText)
			if err != nil || v <= 0 {
				return nil, fmt.Errorf("grant %q: validity is not a positive duration", spec)
			}
			validity = v
		}
		grants = append(grants, GrantSpec{Command: command, Validity: validity})
	}
	return grants, nil
}
