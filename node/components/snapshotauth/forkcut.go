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
	"fmt"

	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
	"github.com/erigontech/erigon/node/components/snapshotauth/ucan"
)

// ForkCutOf reads where a chain identity left its parent, and whether it
// names a parent at all.
//
// The edge lives in the genesis entry, which is the only entry that places a
// chain in the tree: appending to a log can rotate keys and move a binding,
// and can never relocate the chain it speaks for.
func ForkCutOf(entries []map[string]any) (at uint64, forked bool, err error) {
	if len(entries) == 0 {
		return 0, false, fmt.Errorf("fork cut: empty log")
	}
	ref := scid.ChainRefOf(entries[0])
	if ref.ForkedFrom == nil {
		return 0, false, nil
	}
	return ref.ForkedFrom.AtBlock, true, nil
}

// CutMatchesIdentity checks that the range a chain's archive claims and the
// range its identity was created for are the same.
//
// They are set independently today — the archive takes its cut from chain
// config, the identity commits to one in its genesis — and a chain whose two
// disagree can publish outside the range it was ever granted. A root chain
// names no edge and owns its archive from genesis, so it is asked for a cut
// of zero and nothing else.
func CutMatchesIdentity(entries []map[string]any, cutBlock uint64) error {
	at, forked, err := ForkCutOf(entries)
	if err != nil {
		return err
	}
	switch {
	case !forked && cutBlock != 0:
		return fmt.Errorf("archive claims a cut at %d, and this identity names no parent to have cut from", cutBlock)
	case forked && at != cutBlock:
		return fmt.Errorf("archive claims a cut at %d, and this identity was created at %d", cutBlock, at)
	}
	return nil
}

// ChainCutAgrees checks every identity vouching for a peer against the range
// the archive claims.
//
// An identity that names no parent says nothing here — a distributor's own
// identity never does. One that does name a parent is a chain in the tree,
// and the block it was created at has to be the block the archive cuts at,
// whichever hop of the chain it sits on.
func ChainCutAgrees(chain []*ucan.Delegation, cutBlock uint64, resolve LogResolver) error {
	seen := map[string]bool{}
	for _, d := range chain {
		for _, did := range []string{d.Issuer, d.Audience} {
			if seen[did] {
				continue
			}
			seen[did] = true
			id, ok := scid.ParseDID(did)
			if !ok {
				continue
			}
			entries, err := resolve(id)
			if err != nil {
				// Not every identity in a chain has to be resolvable here;
				// the chain walk already decided what it needed.
				continue
			}
			at, forked, err := ForkCutOf(entries)
			if err != nil || !forked {
				continue
			}
			if at != cutBlock {
				return fmt.Errorf("%s was created at block %d, and this archive cuts at %d",
					did, at, cutBlock)
			}
		}
	}
	return nil
}

// ChainEdgeAgrees checks that every fork in a chain names as its parent the
// identity that granted it.
//
// A chain's genesis says where it left its parent, and a delegation says who
// vouched for it. Those are separate claims, and only one of them is signed by
// the parent: without this check a fork granted by one chain can claim descent
// from another, borrowing a lineage nobody issued and misplacing every file it
// serves, since the edge is what places a chain in the tree.
//
// The cut block is checked separately, against the archive. This is about
// which parent, not which block.
func ChainEdgeAgrees(chain []*ucan.Delegation, resolve LogResolver) error {
	for _, d := range chain {
		audience, ok := scid.ParseDID(d.Audience)
		if !ok {
			continue
		}
		entries, err := resolve(audience)
		if err != nil {
			// The chain walk already decided which identities it needed.
			continue
		}
		edge := scid.ChainRefOf(entries[0]).ForkedFrom
		if edge == nil {
			continue
		}
		issuer, ok := scid.ParseDID(d.Issuer)
		if !ok {
			return fmt.Errorf("%s names a parent, and its grant comes from %q, which is not an identity",
				d.Audience, d.Issuer)
		}
		if edge.SCID != issuer {
			return fmt.Errorf("%s says it forked from %s, and it was granted by %s",
				d.Audience, scid.DIDPrefix+edge.SCID, d.Issuer)
		}
	}
	return nil
}
