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
	"testing"

	"github.com/stretchr/testify/require"
)

// An archive publisher writes eleven state roles. Five of them —
// rcache and the four standalone inverted indices — map to no Domain
// this package names, and a foreign build contributes more. Their
// files are still state files: the range in the name is a step range.
func TestPopulateFromName_UnregisteredStateRoleKeepsTheStepAxis(t *testing.T) {
	t.Parallel()
	for _, name := range []string{
		"v3.0-rcache.398-399.kv",
		"v3.0-rcache.398-399.v",
		"v1.0-rcache.398-399.bt",
		"v1.0-logaddrs.0-2048.ef",
		"v1.0-logaddrs.0-2048.efi",
		"v1.0-logtopics.0-2048.ef",
		"v1.0-tracesfrom.0-2048.ef",
		"v1.0-tracesto.0-2048.ef",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := &FileEntry{Name: name}
			require.True(t, PopulateFromName(e))
			require.NotZero(t, e.ToStep, "a state file's range is a step range")
			require.Zero(t, e.FromBlock, "a state file has no block coordinate")
			require.Zero(t, e.ToBlock, "a state file has no block coordinate")
		})
	}
}

// A role from a build that is not this one carries no block coordinate
// for us to invent.
func TestPopulateFromName_AForeignStateRoleGetsNoBlockRange(t *testing.T) {
	t.Parallel()
	e := &FileEntry{Name: "v1.0-qmtree-roots.0-4096.v"}
	require.True(t, PopulateFromName(e))
	require.Zero(t, e.ToBlock)
	require.Equal(t, uint64(4096), e.ToStep)
}

// The axis and the location come off one table, so a role the Domain
// lookup cannot place still lands on the right axis.
func TestStateTreeAxisFollowsTheLayout(t *testing.T) {
	t.Parallel()
	for name, want := range map[string]bool{
		"v3.0-accounts.398-399.kv":         true,
		"v3.0-accounts.398-399.v":          true,
		"v3.0-rcache.398-399.kv":           true,
		"v1.0-logaddrs.0-2048.ef":          true,
		"v1.0-accounts.0-2048.efi":         true,
		"v1.1-000900-001000-headers.seg":   false,
		"v1.1-000900-001000-headers.idx":   false,
		"v1.1-000000-000010-BlockRoot.seg": false,
		"erigondb.toml":                    false,
		"salt-state.txt":                   false,
	} {
		require.Equal(t, want, isStateTreeName(name), name)
	}
}
