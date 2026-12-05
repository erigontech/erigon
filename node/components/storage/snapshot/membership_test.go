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
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/erigontech/erigon/db/state/statecfg"
)

func namesByRole(members []SetMember, role SetRole) []string {
	var out []string
	for _, m := range members {
		if m.Role == role {
			out = append(out, m.Name)
		}
	}
	slices.Sort(out)
	return out
}

func membersOf(t *testing.T, primary string) []SetMember {
	t.Helper()
	m, ok := Members(primary)
	if !ok {
		t.Fatalf("Members(%q) declined the name", primary)
	}
	return m
}

// Which accessors a set has is per-entity: accounts carries a btree and an
// existence filter, commitment a hashmap. A single extension map is right for
// no entity in particular, which is why the declaration comes from the schema.
//
// Commitment's accessors depend on the v3 switch, so the test pins it: these
// names are what the schema declares with it off.
func TestMembers_DeclaresWhatTheSchemaDeclares(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	for _, tc := range []struct {
		primary   string
		accessors []string
	}{
		{"domain/v2.0-accounts.352-368.kv", []string{
			"domain/v1.2-accounts.352-368.kvei",
			"domain/v2.0-accounts.352-368.bt",
		}},
		{"domain/v2.2-commitment.330-331.kv", []string{
			"domain/v2.1-commitment.330-331.kvi",
		}},
		{"history/v1.1-accounts.352-368.v", []string{
			"accessor/v2.0-accounts.352-368.vi",
		}},
		{"idx/v2.0-tracesto.352-356.ef", []string{
			"accessor/v2.1-tracesto.352-356.efi",
		}},
		{"v1.1-003800-003900-transactions.seg", []string{
			"v2.0-003800-003900-transactions-to-block.idx",
			"v2.0-003800-003900-transactions.idx",
		}},
		{"v1.1-003800-003900-headers.seg", []string{
			"v2.0-003800-003900-headers.idx",
		}},
	} {
		t.Run(tc.primary, func(t *testing.T) {
			got := namesByRole(membersOf(t, tc.primary), RoleAccessor)
			if !slices.Equal(got, tc.accessors) {
				t.Errorf("accessors %v, want %v", got, tc.accessors)
			}
		})
	}
}

// Requirement metainfo-is-a-member: one sidecar per member that has bytes, not
// one per set.
func TestMembers_EveryMemberWithBytesHasItsMetainfo(t *testing.T) {
	members := membersOf(t, "domain/v2.0-accounts.352-368.kv")

	hashed := map[string]bool{}
	for _, m := range members {
		if m.Role == RoleMetainfo {
			hashed[m.Of] = true
		}
	}
	for _, m := range members {
		if m.Role == RoleMetainfo {
			continue
		}
		if !hashed[m.Name] {
			t.Errorf("%s has no metainfo", m.Name)
		}
		if !slices.ContainsFunc(members, func(x SetMember) bool { return x.Name == m.Name+".torrent" }) {
			t.Errorf("%s's metainfo is not named after it", m.Name)
		}
	}
}

// A txNum-named set carries v4.0 throughout: its accessors are written at the
// naming pivot's version, not at the schema's current one.
func TestMembers_TxNumNamedSetCarriesV4Throughout(t *testing.T) {
	for _, m := range membersOf(t, "domain/v4.0-accounts.146093750-146403419.kv") {
		if !strings.Contains(m.Name, "v4.0-") {
			t.Errorf("%s is not spelled at v4.0", m.Name)
		}
	}
}

// A name that is not a primary has no set.
func TestMembers_DeclinesWhatIsNotAPrimary(t *testing.T) {
	for _, name := range []string{
		"domain/v2.0-accounts.352-368.bt",
		"accessor/v2.1-tracesto.352-356.efi",
		"salt-state.txt",
		"erigondb.toml",
		"",
	} {
		if _, ok := Members(name); ok {
			t.Errorf("Members(%q) claimed a set", name)
		}
	}
}

// strays names the accessors some OTHER entity of the same primary kind
// declares — the files a directory scan can legitimately offer that are not
// members of this set.
func strays(t *testing.T, primary string) []string {
	t.Helper()
	declared := namesByRole(membersOf(t, primary), RoleAccessor)
	have := map[string]bool{}
	for _, d := range declared {
		have[filepath.Ext(d)] = true
	}
	var out []string
	for _, ext := range accessorExtsByPrimary[filepath.Ext(primary)] {
		if have[ext] {
			continue
		}
		out = append(out, strings.TrimSuffix(primary, filepath.Ext(primary))+ext)
	}
	return out
}

// The derivation callers actually use must answer what the schema declares.
// AccessorsOf filters a directory listing; given a listing that holds this
// set's members and another entity's accessors, it must name the members and
// only the members.
func TestMembers_AgreesWithAccessorsOf(t *testing.T) {
	for _, primary := range []string{
		"domain/v2.0-accounts.352-368.kv",
		"domain/v2.2-commitment.330-331.kv",
		"domain/v4.0-accounts.146093750-146403419.kv",
		"history/v1.1-accounts.352-368.v",
		"idx/v2.0-tracesto.352-356.ef",
		"v1.1-003800-003900-transactions.seg",
	} {
		t.Run(primary, func(t *testing.T) {
			want := namesByRole(membersOf(t, primary), RoleAccessor)
			candidates := append(slices.Clone(want), strays(t, primary)...)

			got := AccessorsOf(primary, candidates)
			slices.Sort(got)
			if !slices.Equal(got, want) {
				t.Errorf("AccessorsOf named %v, the schema declares %v", got, want)
			}
		})
	}
}

// An epoch block set's indexes carry the marker of its segment; a member
// spelled without it would be another regime's file and never complete the set.
func TestMembers_EpochBlockSetMembersCarryTheMarker(t *testing.T) {
	const primary = "v1.1-000001-000002-transactions-ep.seg"
	key, ok := SetKeyOf(primary)
	if !ok {
		t.Fatalf("SetKeyOf(%q) declined the name", primary)
	}
	if key.From != 1_024 || key.To != 2_048 {
		t.Fatalf("epoch coordinate = [%d,%d), want [1024,2048)", key.From, key.To)
	}

	accessors := namesByRole(membersOf(t, primary), RoleAccessor)
	if len(accessors) == 0 {
		t.Fatal("transactions set declares no indexes")
	}
	for _, name := range accessors {
		if !strings.HasSuffix(name, "-ep.idx") {
			t.Errorf("accessor %q of an epoch segment lacks the marker", name)
		}
		got, ok := SetKeyOf(name)
		if !ok || got != key {
			t.Errorf("SetKeyOf(%q) = %+v, %v; want %+v", name, got, ok, key)
		}
	}
}
