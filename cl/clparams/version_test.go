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
	if EIP8483Version != 9 || PQVersion != 10 || HighestStateVersion != PQVersion {
		t.Fatalf("fork IDs changed: EIP8483=%d PQ=%d highest=%d", EIP8483Version, PQVersion, HighestStateVersion)
	}

	want := [...]bool{
		Phase0Version:    false,
		AltairVersion:    false,
		BellatrixVersion: false,
		CapellaVersion:   false,
		DenebVersion:     false,
		ElectraVersion:   false,
		FuluVersion:      false,
		GloasVersion:     false,
		HezeVersion:      true,
		EIP8483Version:   false,
		PQVersion:        false,
	}
	if len(want) != int(HighestStateVersion)+1 {
		t.Fatal("missing lineage expectation for a state version")
	}
	for i, expected := range want {
		v := StateVersion(i)
		if got := v.IsHezeLineage(); got != expected {
			t.Errorf("%s.IsHezeLineage() = %t, want %t", v, got, expected)
		}
		if got := v >= GloasVersion; got != (i >= int(GloasVersion)) {
			t.Errorf("%s Gloas-or-later = %t, want %t", v, got, i >= int(GloasVersion))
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
