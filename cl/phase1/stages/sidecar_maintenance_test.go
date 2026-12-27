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
	"os"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/das"
	peerdasstate "github.com/erigontech/erigon/cl/das/state"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
	blob_mock_services "github.com/erigontech/erigon/cl/persistence/blob_storage/mock_services"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/p2p/enode"
	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
)

type slowPruneRead struct{ afero.File }

func (f slowPruneRead) Readdir(n int) ([]os.FileInfo, error) {
	time.Sleep(4 * time.Second)
	return f.File.Readdir(n)
}

func (fs *slowPruneFS) Open(name string) (afero.File, error) {
	x, e := fs.Fs.Open(name)
	if name == "1583" && e == nil {
		return slowPruneRead{x}, nil
	}
	return x, e
}

type slowPruneFS struct {
	afero.Fs
	removed           atomic.Int32
	state             *peerdasstate.PeerDasState
	advertised, local uint64
}

func (fs *slowPruneFS) Rename(oldName, newName string) error {
	if oldName == "1582" {
		fs.advertised = fs.state.GetEarliestAvailableSlot()
		fs.local = fs.state.GetLocalReadFloor()
	}
	return fs.Fs.Rename(oldName, newName)
}

func (fs *slowPruneFS) RemoveAll(name string) error {
	time.Sleep(32 * time.Second)
	return fs.Fs.RemoveAll(name)
}

func (fs *slowPruneFS) Remove(name string) error {
	fs.removed.Add(1)
	time.Sleep(32 * time.Second)
	return fs.Fs.Remove(name)
}

func TestSidecarMaintenanceRollover(t *testing.T) {
	ctrl := gomock.NewController(t)
	b := clparams.MainnetBeaconConfig
	if clparams.GetBeaconConfig() == nil {
		clparams.InitGlobalStaticConfig(&b)
	}
	blobs := blob_mock_services.NewMockBlobStorage(ctrl)
	blobs.EXPECT().PruneBelow(gomock.Any()).Return(nil).AnyTimes()
	blobs.EXPECT().KeepHistory(gomock.Any(), gomock.Any(), gomock.Any()).Return(uint64(0), nil).AnyTimes()
	fs := &slowPruneFS{Fs: afero.NewBasePathFs(afero.NewOsFs(), t.TempDir())}
	for _, dir := range []string{"1582", "1583", "1596"} {
		require.NoError(t, fs.Mkdir(dir, 0o755))
	}
	clock := eth_clock.NewMockEthereumClock(ctrl)
	columns := blob_storage.NewDataColumnStore(fs, &b, beaconevents.NewEventEmitter())
	for i, slot := range []uint64{15829990, 15830020} {
		side := cltypes.NewDataColumnSidecar()
		side.SignedBlockHeader = &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{Slot: slot}}
		require.NoError(t, columns.WriteColumnSidecars(t.Context(), common.Hash{byte(i + 1)}, 0, side))
	}
	first, found, err := columns.EarliestStoredSlot()
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, uint64(15829990), first)
	cfg := &Cfg{indiciesDB: mdbxtest.NewTestDB(t, dbcfg.ChainDB), ethClock: clock, beaconCfg: &b, blobStore: blobs}
	fs.state = peerdasstate.NewPeerDasState(&b, nil)
	cfg.peerDas = das.NewPeerDas(nil, &b, &cfg.caplinConfig, columns, blobs, nil, enode.ID{}, clock, fs.state, nil, nil, cfg.indiciesDB)
	stage := ConsensusClStages().Stages[CleanupAndPruning]
	synctest.Test(t, func(t *testing.T) {
		stopCleanup := blob_storage.StartBucketCleanup(t.Context(), blobs, columns, fs.state.AdvancePruneFloor)
		defer stopCleanup()
		stop := cfg.StartSidecarMaintenance(t.Context(), log.New())
		defer stop()
		for _, slot := range []uint64{15961087, 15961088, 15961089} {
			requests := 1
			if slot == 15961089 {
				// Requests during the retained-bucket scan coalesce to one more run.
				requests = 100
			}
			clock.EXPECT().GetCurrentSlot().Return(slot).Times(requests + 1)
			now := time.Now()
			for range requests {
				require.NoError(t, stage.ActionFunc(t.Context(), log.New(), cfg, Args{seenSlot: slot}))
			}
			elapsed := time.Since(now)
			synctest.Wait()
			require.Zero(t, elapsed, "cleanup blocked on sidecar I/O")
			if slot == 15961088 {
				require.Equal(t, uint64(15830016), fs.advertised)
				require.Equal(t, fs.advertised, fs.local)
				require.Equal(t, int32(1), fs.removed.Load())
			}
		}
		time.Sleep(9 * time.Second)
		synctest.Wait()
		require.Equal(t, uint64(15830020), fs.state.GetEarliestAvailableSlot())
	})
}
