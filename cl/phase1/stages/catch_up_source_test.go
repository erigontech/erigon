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

package stages

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
)

func TestANodeBehindTheClockForwardSyncsOnlyWhenItHasASource(t *testing.T) {
	behind := Args{hasDownloaded: true, seenEpoch: 1, targetEpoch: 3, seenSlot: 32, targetSlot: 96}
	for _, tc := range []struct {
		name  string
		peers uint64
		http  bool
		want  StageName
	}{
		{name: "no peers and no beacon API", want: ""},
		{name: "a peer", peers: 1, want: ForwardSync},
		{name: "a beacon API and no peers", http: true, want: ForwardSync},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := behind
			args.peers, args.httpSyncSource = tc.peers, tc.http
			require.Equal(t, tc.want, MetaCatchingUp(args))
		})
	}
}

func TestABootResumesItsOwnChainWhenItHoldsTheLoadedStatesBlocks(t *testing.T) {
	for _, tc := range []struct {
		name          string
		loadedSlot    uint64
		persistedHead uint64
		want          bool
	}{
		{name: "genesis", want: true},
		{name: "a restart above its checkpoint", loadedSlot: 5, persistedHead: 7, want: true},
		{name: "a restart at its checkpoint", loadedSlot: 5, persistedHead: 5, want: true},
		{name: "a checkpoint fetched from elsewhere", loadedSlot: 5, want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
			if tc.persistedHead > 0 {
				require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
					return beacon_indicies.MarkRootCanonical(tx, tc.persistedHead, common.Hash{byte(tc.persistedHead)})
				}))
			}
			var got bool
			require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
				var err error
				got, err = resumesOwnChain(tx, tc.loadedSlot)
				return err
			}))
			require.Equal(t, tc.want, got)
		})
	}
}
