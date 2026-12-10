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

package clparams

import "testing"

func TestHezeLineage(t *testing.T) {
	forks := [...]struct {
		version     StateVersion
		hezeLineage bool
	}{
		{Phase0Version, false},
		{AltairVersion, false},
		{BellatrixVersion, false},
		{CapellaVersion, false},
		{DenebVersion, false},
		{ElectraVersion, false},
		{FuluVersion, false},
		{GloasVersion, false},
		{HezeVersion, true},
		{EIP8483Version, false},
		{PQVersion, false},
	}
	if len(forks) != int(HighestStateVersion)+1 {
		t.Fatal("missing lineage expectation for a state version")
	}
	for i, fork := range forks {
		if fork.version != StateVersion(i) {
			t.Fatalf("expected version %d in lineage table, got %d", i, fork.version)
		}
		if got := fork.version.IsHezeLineage(); got != fork.hezeLineage {
			t.Errorf("%s.IsHezeLineage() = %t, want %t", fork.version, got, fork.hezeLineage)
		}
	}
	for v, name := range map[StateVersion]string{EIP8483Version: "eip8483", PQVersion: "pq"} {
		if got := v.String(); got != name {
			t.Errorf("%d.String() = %q, want %q", v, got, name)
		}
		parsed, err := StringToClVersion(name)
		if err != nil || parsed != v {
			t.Errorf("StringToClVersion(%q) = %d, %v; want %d", name, parsed, err, v)
		}
	}
	if (HighestStateVersion + 1).IsHezeLineage() {
		t.Error("unknown version has Heze lineage")
	}
}

func TestStringToImplementedClVersion(t *testing.T) {
	for name, want := range map[string]StateVersion{"phase0": Phase0Version, "gloas": GloasVersion, "heze": HezeVersion} {
		got, err := StringToImplementedClVersion(name)
		if err != nil || got != want {
			t.Errorf("StringToImplementedClVersion(%q) = %d, %v; want %d", name, got, err, want)
		}
	}
	for _, name := range []string{"eip8483", "pq", "unknown", ""} {
		if got, err := StringToImplementedClVersion(name); err == nil {
			t.Errorf("StringToImplementedClVersion(%q) = %d, want an error", name, got)
		}
	}
}
