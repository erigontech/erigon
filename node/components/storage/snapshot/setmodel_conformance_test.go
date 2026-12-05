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

package snapshot

import (
	"slices"
	"testing"

	"github.com/erigontech/erigon/db/state/statecfg"

	"github.com/erigontech/erigon/node/components/storage/snapshot/setmodel"
)

// Membership is the one input setmodel trusts: every rule it enforces is
// relative to the members a set declares. These tests measure the production
// answer against what the model requires, so a gap is a number rather than an
// impression.

const kvPrimary = "domain/v2.0-accounts.352-368.kv"

func kvOnDisk() []string {
	return []string{
		kvPrimary,
		"domain/v2.0-accounts.352-368.bt",
		"domain/v1.2-accounts.352-368.kvei",
		kvPrimary + ".torrent",
		"domain/v2.0-accounts.352-368.bt.torrent",
		"domain/v1.2-accounts.352-368.kvei.torrent",
	}
}

// Requirement membership-declared-once, accessor half: every accessor the
// entity declares is named, whatever version prefix it carries. Which ones
// those are is per-entity — accounts a btree and an existence filter,
// commitment a hashmap.
func TestConformance_MembershipNamesEveryAccessor(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	for _, want := range []string{
		"domain/v2.0-accounts.352-368.bt",
		"domain/v1.2-accounts.352-368.kvei",
	} {
		if got := AccessorsOf(kvPrimary, kvOnDisk()); !slices.Contains(got, want) {
			t.Errorf("membership omits %s; got %v", want, got)
		}
	}
	const commitment = "domain/v2.2-commitment.330-331.kv"
	got := AccessorsOf(commitment, []string{commitment, "domain/v2.1-commitment.330-331.kvi"})
	if !slices.Contains(got, "domain/v2.1-commitment.330-331.kvi") {
		t.Errorf("membership omits commitment's hashmap accessor; got %v", got)
	}
}

// A segment's indexes are named after the index, not the segment, so the
// declaring type is what lists them. Pins the fix that cleared the bootstrap
// gate; without it invalidation discarded half the set.
func TestConformance_MembershipNamesASegmentsSecondIndex(t *testing.T) {
	const seg = "v1.1-003800-003900-transactions.seg"
	onDisk := []string{
		seg,
		"v2.0-003800-003900-transactions.idx",
		"v2.0-003800-003900-transactions-to-block.idx",
	}
	got := AccessorsOf(seg, onDisk)
	if !slices.Contains(got, "v2.0-003800-003900-transactions-to-block.idx") {
		t.Errorf("membership omits the second index; got %v", got)
	}
}

// Requirement metainfo-is-a-member: MET. A set declares the sidecar of every
// member that has bytes — one per member, not one per set.
func TestConformance_MembershipNamesTheMetainfoOfEveryMember(t *testing.T) {
	members, ok := Members(kvPrimary)
	if !ok {
		t.Fatalf("Members(%q) declined the name", kvPrimary)
	}
	hashed := map[string]bool{}
	for _, m := range members {
		if m.Role == RoleMetainfo {
			hashed[m.Of] = true
		}
	}
	for _, m := range members {
		if m.Role != RoleMetainfo && !hashed[m.Name] {
			t.Errorf("%s has no metainfo; requirement %q is unmet", m.Name, setmodel.ReqMetainfoIsMember)
		}
	}
}

// The model requires a set to declare a primary and a metainfo for every
// member that has bytes. Built from the production answer, the declaration is
// now accepted — the same measurement that recorded the gap, reporting it
// closed.
func TestConformance_ModelAcceptsTheSetProductionDeclares(t *testing.T) {
	for _, primary := range []string{
		kvPrimary,
		"domain/v2.2-commitment.330-331.kv",
		"history/v1.1-accounts.352-368.v",
		"v1.1-003800-003900-transactions.seg",
	} {
		t.Run(primary, func(t *testing.T) {
			members, ok := Members(primary)
			if !ok {
				t.Fatalf("Members(%q) declined the name", primary)
			}
			coord, ok := CoordinateOf(primary)
			if !ok {
				t.Fatalf("no coordinate for %s", primary)
			}

			declared := make([]setmodel.Member, 0, len(members))
			for _, m := range members {
				declared = append(declared, setmodel.Member{
					Kind: modelKind(m.Role), Name: m.Name, Of: m.Of,
				})
			}

			err := setmodel.New().BeginEstablish(setmodel.Builder,
				setmodel.Coordinate{Type: coord.Type, From: coord.From, To: coord.To}, declared)
			if err != nil {
				t.Fatalf("model refused the production membership: %v", err)
			}
		})
	}
}

func modelKind(r SetRole) setmodel.MemberKind {
	switch r {
	case RolePrimary:
		return setmodel.Primary
	case RoleMetainfo:
		return setmodel.Metainfo
	}
	return setmodel.Accessor
}
