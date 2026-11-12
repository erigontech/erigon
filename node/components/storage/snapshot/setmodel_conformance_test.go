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
	"strings"
	"testing"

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

// Requirement metainfo-is-a-member: UNMET. Production membership answers with
// bytes only, so a caller asking what belongs to a set is told to leave every
// sidecar behind. The invalidation path was taught to delete them directly;
// membership itself was not, so the next caller to ask gets the same wrong
// answer. Tightening membership must flip this test.
func TestConformance_MembershipOmitsTheMetainfo_KnownGap(t *testing.T) {
	got := AccessorsOf(kvPrimary, kvOnDisk())
	for _, name := range got {
		if strings.HasSuffix(name, ".torrent") {
			t.Fatalf("membership now names %s — requirement %q is met; "+
				"tighten this test to assert every member has its sidecar",
				name, setmodel.ReqMetainfoIsMember)
		}
	}
	t.Logf("gap: %s names %d accessors and no metainfo", "AccessorsOf", len(got))
}

// The model requires a set to declare a metainfo for every member that has
// bytes. Built from the production answer, the declaration is refused — which
// is the gap above, measured through the model rather than asserted by hand.
func TestConformance_ModelRefusesTheSetProductionWouldDeclare(t *testing.T) {
	coord := setmodel.Coordinate{Type: "accounts", From: 352, To: 368}

	declared := []setmodel.Member{{Kind: setmodel.Primary, Name: kvPrimary}}
	for _, a := range AccessorsOf(kvPrimary, kvOnDisk()) {
		declared = append(declared, setmodel.Member{Kind: setmodel.Accessor, Name: a})
	}

	err := setmodel.New().BeginEstablish(setmodel.Builder, coord, declared)
	if err == nil {
		t.Fatal("model accepted the production membership; the metainfo gap is closed, " +
			"so this test should now assert acceptance")
	}
	if !strings.Contains(err.Error(), setmodel.ReqMetainfoIsMember) {
		t.Fatalf("refused under the wrong requirement: %v", err)
	}
	t.Logf("baseline: %v", err)
}
