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
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/das"
	das_mock "github.com/erigontech/erigon/cl/das/mock_services"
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
	blobs.EXPECT().PruneBelow(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	blobs.EXPECT().KeepHistory(gomock.Any(), gomock.Any(), gomock.Any()).Return(uint64(0), nil).AnyTimes()
	fs := &slowPruneFS{Fs: afero.NewBasePathFs(afero.NewOsFs(), t.TempDir())}
	clock := eth_clock.NewMockEthereumClock(ctrl)
	columns := blob_storage.NewDataColumnStore(fs, &b, beaconevents.NewEventEmitter())
	for i, slot := range []uint64{15829990, 15830020} {
		side := cltypes.NewDataColumnSidecar()
		side.SignedBlockHeader = &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{Slot: slot}}
		require.NoError(t, columns.WriteColumnSidecars(t.Context(), common.Hash{byte(i + 1)}, 0, side))
	}
	first, found, err := columns.EarliestStoredSlot(t.Context())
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
		// The last slot is an epoch later, so its cutoff passes the retained column.
		for _, slot := range []uint64{15961087, 15961088, 15961120} {
			requests := 1
			if slot == 15961120 {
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
		require.Equal(t, uint64(15830048), fs.state.GetEarliestAvailableSlot())
	})
}

func startTestMaintenance(t *testing.T, prune func(context.Context, uint64) error) (cfg *Cfg, peerDas *das_mock.MockPeerDas, logs *bytes.Buffer, stop func()) {
	t.Helper()
	ctrl := gomock.NewController(t)
	b := clparams.MainnetBeaconConfig
	clock := eth_clock.NewMockEthereumClock(ctrl)
	clock.EXPECT().GetCurrentSlot().Return(uint64(15961088)).AnyTimes()
	blobs := blob_mock_services.NewMockBlobStorage(ctrl)
	blobs.EXPECT().KeepHistory(gomock.Any(), gomock.Any(), gomock.Any()).Return(uint64(0), nil).AnyTimes()
	blobs.EXPECT().PruneBelow(gomock.Any(), gomock.Any()).DoAndReturn(prune).AnyTimes()
	peerDas = das_mock.NewMockPeerDas(ctrl)
	cfg = &Cfg{ethClock: clock, beaconCfg: &b, blobStore: blobs, peerDas: peerDas}
	logs = &bytes.Buffer{}
	logger := log.New()
	logger.SetHandler(log.StreamHandler(logs, log.LogfmtFormat()))
	stop = cfg.StartSidecarMaintenance(t.Context(), logger)
	return cfg, peerDas, logs, stop
}

func TestSidecarMaintenanceStopWaitsForThePrune(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// The column prune has no expected call: it must not start after the stop.
		cfg, _, logs, stop := startTestMaintenance(t, func(context.Context, uint64) error {
			time.Sleep(4 * time.Second)
			return os.ErrClosed
		})
		cfg.sidecarWake <- struct{}{}
		synctest.Wait()
		start := time.Now()
		stop()
		require.Equal(t, 4*time.Second, time.Since(start))
		require.Empty(t, logs.String())
	})
}

func TestSidecarMaintenanceStopDuringTheColumnPruneDoesNotWarn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg, peerDas, logs, stop := startTestMaintenance(t, func(context.Context, uint64) error { return nil })
		peerDas.EXPECT().PruneBelow(gomock.Any(), gomock.Any()).DoAndReturn(func(context.Context, uint64) error {
			time.Sleep(4 * time.Second)
			return os.ErrClosed
		})
		cfg.sidecarWake <- struct{}{}
		synctest.Wait()
		stop()
		require.Empty(t, logs.String())
	})
}

func TestSidecarMaintenanceStorageCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg, peerDas, logs, stop := startTestMaintenance(t, func(context.Context, uint64) error {
			return fmt.Errorf("storage stopped: %w", context.Canceled)
		})
		defer stop()
		peerDas.EXPECT().PruneBelow(gomock.Any(), gomock.Any()).Return(context.Canceled)
		cfg.sidecarWake <- struct{}{}
		synctest.Wait()
		require.Empty(t, logs.String())

		peerDas.EXPECT().PruneBelow(gomock.Any(), gomock.Any()).Return(errors.Join(context.Canceled, os.ErrPermission))
		cfg.sidecarWake <- struct{}{}
		synctest.Wait()
		require.Contains(t, logs.String(), "failed to prune data column sidecars")
	})
}

func TestSidecarMaintenanceSurvivesAPanic(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		cfg, peerDas, logs, stop := startTestMaintenance(t, func(context.Context, uint64) error {
			if calls++; calls == 1 {
				panic("broken sidecar")
			}
			return nil
		})
		defer stop()
		peerDas.EXPECT().PruneBelow(gomock.Any(), gomock.Any()).Return(nil).Times(2)
		for range 2 {
			cfg.sidecarWake <- struct{}{}
			synctest.Wait()
		}
		require.Equal(t, 2, calls)
		require.Contains(t, logs.String(), "broken sidecar")
	})
}
