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

package handlers

import (
	"bytes"
	"context"
	"io"
	"math"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/das"
	peerdasstate "github.com/erigontech/erigon/cl/das/state"
	peerdasutils "github.com/erigontech/erigon/cl/das/utils"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
	blobstoragemock "github.com/erigontech/erigon/cl/persistence/blob_storage/mock_services"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/cl/sentinel/communication"
	"github.com/erigontech/erigon/cl/sentinel/communication/ssz_snappy"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/p2p/enode"
)

var initDataColumnSidecarTestConfig sync.Once

func TestPackedColumnResponse(t *testing.T) {
	for _, tc := range []struct {
		name  string
		serve func(*columnHandlerFixture, *testing.T) error
		roots []common.Hash
	}{
		{"range", (*columnHandlerFixture).serveByRange, []common.Hash{{1}, {2}}},
		{"root", (*columnHandlerFixture).serveByRoot, []common.Hash{{0x42}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			serve := func(packed bool) ([]byte, *columnPackFS) {
				f := newColumnHandlerFixture(t, 0, 4)
				fs := &columnPackFS{Fs: afero.NewMemMapFs()}
				store := blob_storage.NewDataColumnStore(fs, f.handlers.beaconConfig, beaconevents.NewEventEmitter())
				f.handlers.dataColumnStorage = store
				for slot, root := range tc.roots {
					var columns []*cltypes.DataColumnSidecar
					for i := range 3 {
						sidecar := cltypes.NewDataColumnSidecar()
						sidecar.Index = uint64(i)
						sidecar.SignedBlockHeader.Header.Slot = uint64(slot)
						if packed && i == 1 {
							sidecar.KzgCommitmentsInclusionProof = solid.NewHashVector(cltypes.CommitmentBranchSize)
						}
						if !packed && i == 2 {
							sidecar.SignedBlockHeader.Signature[0] = 1
						}
						columns = append(columns, sidecar)
					}
					if packed {
						require.NoError(t, store.WriteColumnSidecarsBatch(t.Context(), root, columns))
						columns[2].SignedBlockHeader.Signature[0] = 1
						var override bytes.Buffer
						require.NoError(t, ssz_snappy.EncodeAndWrite(&override, columns[2]))
						require.NoError(t, afero.WriteFile(fs, "0/"+root.String()+"_2", override.Bytes(), 0o600))
					} else {
						for i, sidecar := range columns {
							require.NoError(t, store.WriteColumnSidecars(t.Context(), root, int64(i), sidecar))
						}
					}
				}
				require.NoError(t, tc.serve(f, t))
				return f.stream.response.Bytes(), fs
			}
			loose, _ := serve(false)
			packed, fs := serve(true)
			columns, _ := decodeColumnChunks(t, loose)
			require.Len(t, columns, 3*len(tc.roots))
			require.Equal(t, loose, packed)
			require.Zero(t, fs.live)
			require.Equal(t, 1, fs.peak)
			require.Equal(t, len(tc.roots), fs.opens)
		})
	}
}

func TestPackedColumnResponseClosesOnEarlyReturn(t *testing.T) {
	for _, mode := range []string{"refuse", "refuse all missing", "range write error", "root write error"} {
		t.Run(mode, func(t *testing.T) {
			f := newColumnHandlerFixture(t, 0, 3)
			fs := &columnPackFS{Fs: afero.NewMemMapFs()}
			cfg := f.handlers.beaconConfig
			store := blob_storage.NewDataColumnStore(fs, cfg, beaconevents.NewEventEmitter())
			f.handlers.dataColumnStorage = store
			root := common.Hash{1}
			if mode == "root write error" {
				root = common.Hash{0x42}
			}
			columns := []*cltypes.DataColumnSidecar{cltypes.NewDataColumnSidecar(), cltypes.NewDataColumnSidecar()}
			columns[1].Index = 1
			wantOpens := 1
			if mode == "refuse all missing" {
				columns[0].Index, columns[1].Index = 3, 4
				wantOpens = 2
			}
			require.NoError(t, store.WriteColumnSidecarsBatch(t.Context(), root, columns))
			f.stream.failWriteDeadlineAt = 2
			switch mode {
			case "refuse", "refuse all missing":
				state := peerdasstate.NewPeerDasState(cfg, &clparams.NetworkConfig{})
				state.RaiseAdvertisedCgc(cfg.NumberOfCustodyGroups)
				state.SetEarliestAvailableSlot(1)
				f.handlers.peerdasStateReader = state
				f.handlers.me = new(enode.LocalNode)
				require.NoError(t, f.serveByRange(t))
				requireColumnResourceUnavailable(t, f.stream.response.Bytes())
			case "range write error":
				require.ErrorIs(t, f.serveByRange(t), errTestWriteDeadline)
			case "root write error":
				require.ErrorIs(t, f.serveByRoot(t), errTestWriteDeadline)
			}
			require.Equal(t, wantOpens, fs.opens)
			require.Equal(t, 1, fs.peak)
			require.Zero(t, fs.live)
		})
	}
}

func TestRequestCost(t *testing.T) {
	for _, tc := range []struct {
		name                     string
		count, multiplier, limit uint64
		want                     int
	}{
		{"zero count", 0, 6, 72, 0},
		{"zero multiplier", 2, 0, 72, 0},
		{"zero limit", 2, 6, 0, 0},
		{"admission only", 1, 1, 72, 0},
		{"small product", 2, 6, 72, 11},
		{"at cap", 12, 6, 72, 71},
		{"above cap", 13, 6, 72, 71},
		{"cap not divisible by multiplier", 12, 6, 71, 70},
		{"overflowing product", math.MaxUint64, math.MaxUint64, 72, 71},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, requestCost(tc.count, tc.multiplier, tc.limit))
		})
	}
}

func TestDataColumnSidecarsByRootMissingRootReturnsEmptySuccess(t *testing.T) {
	ctx, host, host1, beaconCfg := setupDataColumnSidecarHandlerTest(t)

	req := solid.NewDynamicListSSZ[*cltypes.DataColumnsByRootIdentifier](1)
	id := &cltypes.DataColumnsByRootIdentifier{
		BlockRoot: common.Hash{0x42},
		Columns:   solid.NewUint64ListSSZ(int(beaconCfg.NumberOfColumns)),
	}
	id.Columns.Append(0)
	req.Append(id)

	var reqBuf bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&reqBuf, req))

	stream, err := host1.NewStream(ctx, host.ID(), protocol.ID(communication.DataColumnSidecarsByRootProtocolV1))
	require.NoError(t, err)
	t.Cleanup(func() { stream.Close() })

	expectDataColumnSidecarEmptyResponse(t, stream, reqBuf.Bytes())
}

func TestDataColumnSidecarsByRootBeforeFuluReturnsResourceUnavailable(t *testing.T) {
	ctx, host, host1, beaconCfg := setupDataColumnSidecarHandlerTestWithFuluForkEpoch(t, math.MaxUint64)

	req := solid.NewDynamicListSSZ[*cltypes.DataColumnsByRootIdentifier](1)
	id := &cltypes.DataColumnsByRootIdentifier{
		BlockRoot: common.Hash{0x42},
		Columns:   solid.NewUint64ListSSZ(int(beaconCfg.NumberOfColumns)),
	}
	id.Columns.Append(0)
	req.Append(id)

	var reqBuf bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&reqBuf, req))

	stream, err := host1.NewStream(ctx, host.ID(), protocol.ID(communication.DataColumnSidecarsByRootProtocolV1))
	require.NoError(t, err)
	t.Cleanup(func() { stream.Close() })

	expectDataColumnSidecarResourceUnavailable(t, stream, reqBuf.Bytes())
}

func TestDataColumnSidecarsByRootBeforeFuluInvalidColumnReturnsInvalidRequest(t *testing.T) {
	ctx, host, host1, beaconCfg := setupDataColumnSidecarHandlerTestWithFuluForkEpoch(t, math.MaxUint64)

	req := solid.NewDynamicListSSZ[*cltypes.DataColumnsByRootIdentifier](1)
	id := &cltypes.DataColumnsByRootIdentifier{
		BlockRoot: common.Hash{0x42},
		Columns:   solid.NewUint64ListSSZ(int(beaconCfg.NumberOfColumns) + 1),
	}
	id.Columns.Append(beaconCfg.NumberOfColumns)
	req.Append(id)

	var reqBuf bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&reqBuf, req))

	stream, err := host1.NewStream(ctx, host.ID(), protocol.ID(communication.DataColumnSidecarsByRootProtocolV1))
	require.NoError(t, err)
	t.Cleanup(func() { stream.Close() })

	expectDataColumnSidecarResponsePrefix(t, stream, reqBuf.Bytes(), InvalidRequestPrefix)
}

func TestDataColumnSidecarsByRootFoundSidecarReturnsSuccessWithoutTrailingResourceUnavailable(t *testing.T) {
	ctx, host, host1, beaconCfg, indiciesDB, columnStorage := setupDataColumnSidecarHandlerTestWithStore(t, 0)

	tx, err := indiciesDB.BeginRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	blocks := populateDatabaseWithBlocks(t, tests.NewMockBlockReader(), tx, getEthClock(t).GetCurrentSlot(), 0)
	require.NoError(t, tx.Commit())

	header := blocks[0].SignedBeaconBlockHeader()
	slot := header.Header.Slot
	blockRoot, err := header.Header.HashSSZ()
	require.NoError(t, err)
	columnIndex := uint64(0)
	sidecar := cltypes.NewDataColumnSidecar()
	sidecar.Index = columnIndex
	sidecar.SignedBlockHeader.Header.Slot = slot
	require.NoError(t, columnStorage.WriteColumnSidecars(ctx, blockRoot, int64(columnIndex), sidecar))

	req := solid.NewDynamicListSSZ[*cltypes.DataColumnsByRootIdentifier](1)
	id := &cltypes.DataColumnsByRootIdentifier{
		BlockRoot: blockRoot,
		Columns:   solid.NewUint64ListSSZ(int(beaconCfg.NumberOfColumns)),
	}
	id.Columns.Append(columnIndex)
	req.Append(id)

	var reqBuf bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&reqBuf, req))

	stream, err := host1.NewStream(ctx, host.ID(), protocol.ID(communication.DataColumnSidecarsByRootProtocolV1))
	require.NoError(t, err)
	t.Cleanup(func() { stream.Close() })
	require.NoError(t, stream.SetDeadline(time.Now().Add(5*time.Second)))

	_, err = stream.Write(reqBuf.Bytes())
	require.NoError(t, err)
	require.NoError(t, stream.CloseWrite())

	firstByte := make([]byte, 1)
	_, err = io.ReadFull(stream, firstByte)
	require.NoError(t, err)
	require.Equal(t, byte(SuccessfulResponsePrefix), firstByte[0])

	forkDigest := make([]byte, 4)
	_, err = io.ReadFull(stream, forkDigest)
	require.NoError(t, err)

	got := cltypes.NewDataColumnSidecar()
	require.NoError(t, ssz_snappy.DecodeAndReadNoForkDigest(stream, got, clparams.FuluVersion))
	require.Equal(t, columnIndex, got.Index)

	require.NoError(t, stream.SetReadDeadline(time.Now().Add(200*time.Millisecond)))
	buf := make([]byte, 1)
	n, err := stream.Read(buf)
	require.Zero(t, n)
	require.Error(t, err)
}

func TestDataColumnSidecarsByRootMissingColumnReturnsEmptySuccess(t *testing.T) {
	ctx, host, host1, beaconCfg, indiciesDB, columnStorage := setupDataColumnSidecarHandlerTestWithStore(t, 0)

	tx, err := indiciesDB.BeginRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	blocks := populateDatabaseWithBlocks(t, tests.NewMockBlockReader(), tx, getEthClock(t).GetCurrentSlot(), 0)
	require.NoError(t, tx.Commit())

	header := blocks[0].SignedBeaconBlockHeader()
	slot := header.Header.Slot
	blockRoot, err := header.Header.HashSSZ()
	require.NoError(t, err)
	storedColumnIndex := uint64(0)
	sidecar := cltypes.NewDataColumnSidecar()
	sidecar.Index = storedColumnIndex
	sidecar.SignedBlockHeader.Header.Slot = slot
	require.NoError(t, columnStorage.WriteColumnSidecars(ctx, blockRoot, int64(storedColumnIndex), sidecar))

	req := solid.NewDynamicListSSZ[*cltypes.DataColumnsByRootIdentifier](1)
	id := &cltypes.DataColumnsByRootIdentifier{
		BlockRoot: blockRoot,
		Columns:   solid.NewUint64ListSSZ(int(beaconCfg.NumberOfColumns)),
	}
	id.Columns.Append(1)
	req.Append(id)

	var reqBuf bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&reqBuf, req))

	stream, err := host1.NewStream(ctx, host.ID(), protocol.ID(communication.DataColumnSidecarsByRootProtocolV1))
	require.NoError(t, err)
	t.Cleanup(func() { stream.Close() })

	expectDataColumnSidecarEmptyResponse(t, stream, reqBuf.Bytes())
}

func TestDataColumnSidecarsByRootEmptyRequestReturnsEmptySuccess(t *testing.T) {
	ctx, host, host1, _ := setupDataColumnSidecarHandlerTest(t)

	req := solid.NewDynamicListSSZ[*cltypes.DataColumnsByRootIdentifier](1)

	var reqBuf bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&reqBuf, req))

	stream, err := host1.NewStream(ctx, host.ID(), protocol.ID(communication.DataColumnSidecarsByRootProtocolV1))
	require.NoError(t, err)
	t.Cleanup(func() { stream.Close() })

	expectDataColumnSidecarEmptyResponse(t, stream, reqBuf.Bytes())
}

func TestDataColumnSidecarsByRootEmptyColumnsReturnsEmptySuccess(t *testing.T) {
	ctx, host, host1, beaconCfg := setupDataColumnSidecarHandlerTest(t)

	req := solid.NewDynamicListSSZ[*cltypes.DataColumnsByRootIdentifier](1)
	req.Append(&cltypes.DataColumnsByRootIdentifier{
		BlockRoot: common.Hash{0x42},
		Columns:   solid.NewUint64ListSSZ(int(beaconCfg.NumberOfColumns)),
	})

	var reqBuf bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&reqBuf, req))

	stream, err := host1.NewStream(ctx, host.ID(), protocol.ID(communication.DataColumnSidecarsByRootProtocolV1))
	require.NoError(t, err)
	t.Cleanup(func() { stream.Close() })

	expectDataColumnSidecarEmptyResponse(t, stream, reqBuf.Bytes())
}

func TestDataColumnSidecarsByRootInvalidColumnReturnsInvalidRequest(t *testing.T) {
	ctx, host, host1, beaconCfg := setupDataColumnSidecarHandlerTest(t)

	req := solid.NewDynamicListSSZ[*cltypes.DataColumnsByRootIdentifier](1)
	id := &cltypes.DataColumnsByRootIdentifier{
		BlockRoot: common.Hash{0x42},
		Columns:   solid.NewUint64ListSSZ(int(beaconCfg.NumberOfColumns) + 1),
	}
	id.Columns.Append(beaconCfg.NumberOfColumns)
	req.Append(id)

	var reqBuf bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&reqBuf, req))

	stream, err := host1.NewStream(ctx, host.ID(), protocol.ID(communication.DataColumnSidecarsByRootProtocolV1))
	require.NoError(t, err)
	t.Cleanup(func() { stream.Close() })

	expectDataColumnSidecarResponsePrefix(t, stream, reqBuf.Bytes(), InvalidRequestPrefix)
}

func TestDataColumnSidecarsByRootTooManyColumnsReturnsInvalidRequest(t *testing.T) {
	ctx, host, host1, beaconCfg := setupDataColumnSidecarHandlerTest(t)

	req := solid.NewDynamicListSSZ[*cltypes.DataColumnsByRootIdentifier](1)
	id := &cltypes.DataColumnsByRootIdentifier{
		BlockRoot: common.Hash{0x42},
		Columns:   solid.NewUint64ListSSZ(int(beaconCfg.NumberOfColumns) + 1),
	}
	for range beaconCfg.NumberOfColumns + 1 {
		id.Columns.Append(0)
	}
	req.Append(id)

	var reqBuf bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&reqBuf, req))

	stream, err := host1.NewStream(ctx, host.ID(), protocol.ID(communication.DataColumnSidecarsByRootProtocolV1))
	require.NoError(t, err)
	t.Cleanup(func() { stream.Close() })

	expectDataColumnSidecarResponsePrefix(t, stream, reqBuf.Bytes(), InvalidRequestPrefix)
}

type savedColumnsStore struct {
	blob_storage.DataColumnStorage
	saved         func(slot uint64) []uint64
	lookups       int
	served        int
	servedColumns []uint64
}

func (m *savedColumnsStore) ColumnSidecarExists(_ context.Context, slot uint64, _ common.Hash, column int64) (bool, error) {
	m.lookups++
	return slices.Contains(m.saved(slot), uint64(column)), nil
}

func (m *savedColumnsStore) WriteStream(_ io.Writer, _ uint64, _ common.Hash, column uint64) error {
	m.served++
	m.servedColumns = append(m.servedColumns, column)
	return nil
}

type discardStream struct{ network.Stream }

func (discardStream) Write(p []byte) (int, error)      { return len(p), nil }
func (discardStream) SetWriteDeadline(time.Time) error { return nil }

func serveColumnsByRange(t *testing.T, ctx context.Context, limit, slots uint64, saved func(slot uint64) []uint64) *savedColumnsStore {
	t.Helper()
	store, err := serveRequestedColumns(t, ctx, limit, slots, []uint64{0, 1, 2}, saved)
	require.NoError(t, err)
	return store
}

func serveRequestedColumns(t *testing.T, ctx context.Context, limit, slots uint64, columns []uint64, saved func(slot uint64) []uint64) (*savedColumnsStore, error) {
	t.Helper()
	_, mainnetCfg := clparams.GetConfigsByNetwork(1)
	cfg := *mainnetCfg
	cfg.MaxRequestDataColumnSidecars = limit
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch, cfg.ElectraForkEpoch, cfg.FuluForkEpoch = 0, 0, 0, 0, 0, 0
	cfg.InitializeForkSchedule()
	_, indiciesDB := setupStore(t)
	tx, err := indiciesDB.BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	for slot := range slots {
		require.NoError(t, beacon_indicies.MarkRootCanonical(tx, slot, common.Hash{byte(slot + 1)}))
	}
	store := &savedColumnsStore{saved: saved}
	c := &ConsensusHandlers{ctx: t.Context(), beaconConfig: &cfg, dataColumnStorage: store, ethClock: eth_clock.NewEthereumClock(0, common.Hash{}, &cfg), now: time.Now}
	c.peerdasStateReader = peerdasstate.NewPeerDasState(&cfg, &clparams.NetworkConfig{})
	req := &cltypes.ColumnSidecarsByRangeRequest{Columns: solid.NewUint64ListSSZ(int(cfg.NumberOfColumns))}
	for _, column := range columns {
		req.Columns.Append(column)
	}

	return store, c.writeColumnsByRange(ctx, discardStream{}, tx, req, c.now(), 0, slots, slots, limit)
}

func TestDataColumnSidecarsByRangeServesAfterBloblessBlocks(t *testing.T) {
	store := serveColumnsByRange(t, t.Context(), 10, 64, func(slot uint64) []uint64 {
		if slot == 63 {
			return []uint64{0, 1, 2}
		}
		return nil
	})
	require.Equal(t, 3, store.served)
}

func TestDataColumnSidecarsByRangeStopsBetweenWholeBlocks(t *testing.T) {
	store := serveColumnsByRange(t, t.Context(), 10, 32, func(uint64) []uint64 { return []uint64{0, 1, 2} })
	require.Equal(t, 9, store.served)
}

func TestDataColumnSidecarsByRangeStopsLookupsAtTheLimit(t *testing.T) {
	store := serveColumnsByRange(t, t.Context(), 9, 32, func(slot uint64) []uint64 {
		if slot < 3 {
			return []uint64{0, 1, 2}
		}
		return nil
	})
	require.Equal(t, 9, store.served)
	require.Equal(t, 9, store.lookups)
}

func TestDataColumnSidecarsByRangeStopsAtTheDeadline(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	store, err := serveRequestedColumns(t, ctx, 10, 32, []uint64{0, 1, 2}, func(uint64) []uint64 {
		cancel()
		return []uint64{0, 1, 2}
	})
	require.ErrorIs(t, err, context.Canceled, "an aborted scan must not end as an empty success")
	require.Equal(t, 1, store.lookups)
	require.Zero(t, store.served)
}

func TestDataColumnSidecarsByRangeServesSortedUniqueColumns(t *testing.T) {
	store, err := serveRequestedColumns(t, t.Context(), 10, 1, []uint64{2, 0, 2}, func(uint64) []uint64 { return []uint64{0, 1, 2} })
	require.NoError(t, err)
	require.Equal(t, []uint64{0, 2}, store.servedColumns)
}

func TestDataColumnSidecarsByRangeZeroCountReturnsEmptySuccess(t *testing.T) {
	ctx, host, host1, beaconCfg := setupDataColumnSidecarHandlerTest(t)

	req := &cltypes.ColumnSidecarsByRangeRequest{
		StartSlot: 0,
		Count:     0,
		Columns:   solid.NewUint64ListSSZ(int(beaconCfg.NumberOfColumns)),
	}
	req.Columns.Append(0)

	var reqBuf bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&reqBuf, req))

	stream, err := host1.NewStream(ctx, host.ID(), protocol.ID(communication.DataColumnSidecarsByRangeProtocolV1))
	require.NoError(t, err)
	t.Cleanup(func() { stream.Close() })

	expectDataColumnSidecarEmptyResponse(t, stream, reqBuf.Bytes())
}

func TestDataColumnSidecarsByRangeEmptyColumnsReturnsEmptySuccess(t *testing.T) {
	ctx, host, host1, beaconCfg := setupDataColumnSidecarHandlerTest(t)

	req := &cltypes.ColumnSidecarsByRangeRequest{
		StartSlot: 0,
		Count:     1,
		Columns:   solid.NewUint64ListSSZ(int(beaconCfg.NumberOfColumns)),
	}

	var reqBuf bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&reqBuf, req))

	stream, err := host1.NewStream(ctx, host.ID(), protocol.ID(communication.DataColumnSidecarsByRangeProtocolV1))
	require.NoError(t, err)
	t.Cleanup(func() { stream.Close() })

	expectDataColumnSidecarEmptyResponse(t, stream, reqBuf.Bytes())
}

func TestDataColumnSidecarsByRangeMissingSidecarsReturnsEmptySuccess(t *testing.T) {
	ctx, host, host1, beaconCfg := setupDataColumnSidecarHandlerTest(t)

	req := &cltypes.ColumnSidecarsByRangeRequest{
		StartSlot: 0,
		Count:     1,
		Columns:   solid.NewUint64ListSSZ(int(beaconCfg.NumberOfColumns)),
	}
	req.Columns.Append(0)

	var reqBuf bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&reqBuf, req))

	stream, err := host1.NewStream(ctx, host.ID(), protocol.ID(communication.DataColumnSidecarsByRangeProtocolV1))
	require.NoError(t, err)
	t.Cleanup(func() { stream.Close() })

	expectDataColumnSidecarEmptyResponse(t, stream, reqBuf.Bytes())
}

func TestDataColumnSidecarsByRangeFutureRangeReturnsEmptySuccess(t *testing.T) {
	ctx, host, host1, beaconCfg := setupDataColumnSidecarHandlerTest(t)

	req := &cltypes.ColumnSidecarsByRangeRequest{
		StartSlot: getEthClock(t).GetCurrentSlot() + 1,
		Count:     1,
		Columns:   solid.NewUint64ListSSZ(int(beaconCfg.NumberOfColumns)),
	}
	req.Columns.Append(0)

	var reqBuf bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&reqBuf, req))

	stream, err := host1.NewStream(ctx, host.ID(), protocol.ID(communication.DataColumnSidecarsByRangeProtocolV1))
	require.NoError(t, err)
	t.Cleanup(func() { stream.Close() })

	expectDataColumnSidecarEmptyResponse(t, stream, reqBuf.Bytes())
}

func TestDataColumnSidecarsByRangeBeforeFuluReturnsEmptySuccess(t *testing.T) {
	ctx, host, host1, beaconCfg := setupDataColumnSidecarHandlerTestWithFuluForkEpoch(t, 1)

	req := &cltypes.ColumnSidecarsByRangeRequest{
		StartSlot: 0,
		Count:     beaconCfg.SlotsPerEpoch,
		Columns:   solid.NewUint64ListSSZ(int(beaconCfg.NumberOfColumns)),
	}
	req.Columns.Append(0)

	var reqBuf bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&reqBuf, req))

	stream, err := host1.NewStream(ctx, host.ID(), protocol.ID(communication.DataColumnSidecarsByRangeProtocolV1))
	require.NoError(t, err)
	t.Cleanup(func() { stream.Close() })

	expectDataColumnSidecarEmptyResponse(t, stream, reqBuf.Bytes())
}

func TestDataColumnSidecarsByRangeInvalidColumnReturnsInvalidRequest(t *testing.T) {
	ctx, host, host1, beaconCfg := setupDataColumnSidecarHandlerTest(t)

	req := &cltypes.ColumnSidecarsByRangeRequest{
		StartSlot: 0,
		Count:     1,
		Columns:   solid.NewUint64ListSSZ(int(beaconCfg.NumberOfColumns) + 1),
	}
	req.Columns.Append(beaconCfg.NumberOfColumns)

	var reqBuf bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&reqBuf, req))

	stream, err := host1.NewStream(ctx, host.ID(), protocol.ID(communication.DataColumnSidecarsByRangeProtocolV1))
	require.NoError(t, err)
	t.Cleanup(func() { stream.Close() })

	expectDataColumnSidecarResponsePrefix(t, stream, reqBuf.Bytes(), InvalidRequestPrefix)
}

func TestDataColumnSidecarsByRangeTooManyColumnsReturnsInvalidRequest(t *testing.T) {
	ctx, host, host1, beaconCfg := setupDataColumnSidecarHandlerTest(t)

	req := &cltypes.ColumnSidecarsByRangeRequest{
		StartSlot: 0,
		Count:     1,
		Columns:   solid.NewUint64ListSSZ(int(beaconCfg.NumberOfColumns) + 1),
	}
	for range beaconCfg.NumberOfColumns + 1 {
		req.Columns.Append(0)
	}

	var reqBuf bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&reqBuf, req))

	stream, err := host1.NewStream(ctx, host.ID(), protocol.ID(communication.DataColumnSidecarsByRangeProtocolV1))
	require.NoError(t, err)
	t.Cleanup(func() { stream.Close() })

	expectDataColumnSidecarResponsePrefix(t, stream, reqBuf.Bytes(), InvalidRequestPrefix)
}

func TestDataColumnSidecarsByRangeOverflowReturnsInvalidRequest(t *testing.T) {
	ctx, host, host1, beaconCfg := setupDataColumnSidecarHandlerTest(t)

	req := &cltypes.ColumnSidecarsByRangeRequest{
		StartSlot: math.MaxUint64,
		Count:     1,
		Columns:   solid.NewUint64ListSSZ(int(beaconCfg.NumberOfColumns)),
	}
	req.Columns.Append(0)

	var reqBuf bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&reqBuf, req))

	stream, err := host1.NewStream(ctx, host.ID(), protocol.ID(communication.DataColumnSidecarsByRangeProtocolV1))
	require.NoError(t, err)
	t.Cleanup(func() { stream.Close() })

	expectDataColumnSidecarResponsePrefix(t, stream, reqBuf.Bytes(), InvalidRequestPrefix)
}

func TestDataColumnSidecarsByRangeTooLargeReturnsInvalidRequest(t *testing.T) {
	ctx, host, host1, beaconCfg := setupDataColumnSidecarHandlerTest(t)

	req := &cltypes.ColumnSidecarsByRangeRequest{
		StartSlot: 0,
		Count:     beaconCfg.MinEpochsForDataColumnSidecarsRequests*beaconCfg.SlotsPerEpoch + 1,
		Columns:   solid.NewUint64ListSSZ(int(beaconCfg.NumberOfColumns)),
	}
	req.Columns.Append(0)

	var reqBuf bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&reqBuf, req))

	stream, err := host1.NewStream(ctx, host.ID(), protocol.ID(communication.DataColumnSidecarsByRangeProtocolV1))
	require.NoError(t, err)
	t.Cleanup(func() { stream.Close() })

	expectDataColumnSidecarResponsePrefix(t, stream, reqBuf.Bytes(), InvalidRequestPrefix)
}

func TestDataColumnSidecarsByRangeEarliestAvailableSlot(t *testing.T) {
	_, mainnetCfg := clparams.GetConfigsByNetwork(1)
	cfg := *mainnetCfg
	cfg.FuluForkEpoch = 0
	curSlot := getEthClock(t).GetCurrentSlot()
	windowStart := cfg.DataColumnSidecarServeRangeStartSlot(curSlot)
	backfilled := curSlot - 100
	raised := curSlot - 10
	keptFrom := clparams.CaplinConfig{ColumnKeepSlots: 1_000}.ColumnRetentionFloor(&cfg, curSlot)

	for _, tc := range []struct {
		name                          string
		earliest, raise, start, count uint64
		columns                       []uint64
		emptyStore, refused, served   bool
	}{
		{name: "wholly below the earliest slot", earliest: backfilled, start: backfilled - 10, count: 5, refused: true},
		{name: "below the earliest slot with no stored column", earliest: backfilled, start: backfilled - 10, count: 5, emptyStore: true, refused: true},
		{name: "crosses the earliest slot", earliest: backfilled, start: backfilled - 2, count: 5, refused: true},
		{name: "crosses the window start", earliest: backfilled, start: windowStart - 5, count: 100, refused: true},
		{name: "keep slots below the window", earliest: keptFrom, start: keptFrom - 100, count: 5, refused: true},
		{name: "starts at the earliest slot", earliest: backfilled, start: backfilled, count: 5, served: true},
		{name: "earliest slot at the window start", earliest: windowStart, start: windowStart - 5, count: 100, served: true},
		{name: "wholly below the window", earliest: backfilled, start: windowStart - 5, count: 5},
		{name: "above the clock slot", earliest: curSlot + 1, start: curSlot + 100, count: 5},
		{name: "held column below a custody raise", earliest: backfilled, raise: raised, start: backfilled, count: 5, served: true},
		{name: "added column below a custody raise", earliest: backfilled, raise: raised, start: backfilled, count: 5, columns: []uint64{1}, refused: true},
		{name: "held and added column below a custody raise", earliest: backfilled, raise: raised, start: backfilled, count: 5, columns: []uint64{0, 1}, refused: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state := peerdasstate.NewPeerDasState(&clparams.MainnetBeaconConfig, &clparams.NetworkConfig{})
			state.SetEarliestAvailableSlot(tc.earliest)
			state.SetCustodyRaiseSlot(tc.raise)
			ctx, host, host1, beaconCfg, indiciesDB, columnStorage := setupDataColumnSidecarHandlerTestWithState(t, 0, state)

			tx, err := indiciesDB.BeginRw(ctx)
			require.NoError(t, err)
			defer tx.Rollback()
			blocks := populateDatabaseWithBlocks(t, tests.NewMockBlockReader(), tx, tc.earliest, 0)
			require.NoError(t, tx.Commit())
			if !tc.emptyStore {
				storeColumnSidecar(t, columnStorage, blocks[0], 0)
			}

			columns := tc.columns
			if columns == nil {
				columns = []uint64{0}
			}
			reply := columnsByRangeReply(t, host, host1, beaconCfg, tc.start, tc.count, columns)

			switch {
			case tc.refused:
				requireColumnResourceUnavailable(t, reply)
			case tc.served:
				require.Greater(t, len(reply), 5)
				sidecars, _ := decodeColumnSidecars(t, reply, clparams.FuluVersion)
				require.Equal(t, tc.earliest, sidecars[0].SignedBlockHeader.Header.Slot)
			default:
				require.Empty(t, reply)
			}
		})
	}
}

func TestDataColumnSidecarsByRangeBeforeFirstStoredColumn(t *testing.T) {
	clock, cfg := columnRangeClock(clparams.FuluVersion)
	first := clock.GetCurrentSlot() - 100
	for _, tc := range []struct {
		name          string
		count         uint64
		missingColumn bool
		missingRoot   bool
		skipped       bool
		emptyStore    bool
		refused       bool
		want          []uint64
	}{
		{name: "serves columns after two blocks without blobs", count: 5, want: []uint64{first + 2, first + 3, first + 4}},
		{name: "refuses a block with blobs but no column", count: 5, missingColumn: true, refused: true},
		{name: "refuses a slot without a canonical root", count: 5, missingRoot: true, refused: true},
		{name: "continues past a proven skip", count: 5, skipped: true, want: []uint64{first + 2, first + 3, first + 4}},
		{name: "ignores a missing root after the request", count: 1, missingRoot: true, want: []uint64{}},
		{name: "refuses an empty store", count: 5, emptyStore: true, refused: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state := peerdasstate.NewPeerDasState(cfg, &clparams.NetworkConfig{})
			state.RaiseAdvertisedCgc(80)
			ctx, server, client, _, db, store := setupDataColumnSidecarHandlerTestWithClock(t, clock, cfg, state)
			tx, err := db.BeginRw(ctx)
			require.NoError(t, err)
			defer tx.Rollback()
			for slot := first; slot < first+5; slot++ {
				if slot == first+1 && (tc.missingRoot || tc.skipped) {
					continue
				}
				block := cltypes.NewSignedBeaconBlock(cfg, clparams.FuluVersion)
				block.Block.Slot = slot
				if slot == first+2 && tc.skipped {
					block.Block.ParentRoot, err = beacon_indicies.ReadCanonicalBlockRoot(tx, first)
					require.NoError(t, err)
				}
				if slot >= first+2 || (slot == first+1 && tc.missingColumn) {
					block.GetBlobKzgCommitments().Append(&cltypes.KZGCommitment{1})
				}
				require.NoError(t, beacon_indicies.WriteBeaconBlockAndIndicies(tx, block, true))
				if slot >= first+2 && !tc.emptyStore {
					storeColumnSidecar(t, store, block, 0)
				}
			}
			require.NoError(t, tx.Commit())
			das.InitEarliestAvailableSlot(t.Context(), state, store, cfg, &clparams.CaplinConfig{}, clock.GetCurrentSlot())
			if !tc.emptyStore {
				require.Equal(t, first+2, state.GetEarliestAvailableSlot())
			}

			reply := columnsByRangeReply(t, server, client, cfg, first, tc.count, []uint64{0})
			if tc.refused {
				requireColumnResourceUnavailable(t, reply)
				return
			}
			require.Equal(t, tc.want, columnReplySlots(t, reply, clparams.FuluVersion))
		})
	}
}

func TestDataColumnSidecarsByRangeRefusesMissingBodyBeforeFirstColumn(t *testing.T) {
	clock, cfg := columnRangeClock(clparams.FuluVersion)
	first := clock.GetCurrentSlot() - 100
	state := peerdasstate.NewPeerDasState(cfg, &clparams.NetworkConfig{})
	ctx, server, client, _, db, store := setupDataColumnSidecarHandlerTestWithClock(t, clock, cfg, state)
	custody, err := peerdasutils.GetCustodyColumns(enode.ID{}, state.GetAdvertisedCgc())
	require.NoError(t, err)
	require.False(t, custody[0])
	require.True(t, custody[1])
	tx, err := db.BeginRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	for slot := first; slot < first+5; slot++ {
		if slot == first+1 {
			require.NoError(t, beacon_indicies.MarkRootCanonical(tx, slot, common.Hash{1}))
			continue
		}
		block := cltypes.NewSignedBeaconBlock(cfg, clparams.FuluVersion)
		block.Block.Slot = slot
		require.NoError(t, beacon_indicies.WriteBeaconBlockAndIndicies(tx, block, true))
	}
	later := cltypes.NewSignedBeaconBlock(cfg, clparams.FuluVersion)
	later.Block.Slot = first + 5
	later.GetBlobKzgCommitments().Append(&cltypes.KZGCommitment{1})
	require.NoError(t, beacon_indicies.WriteBeaconBlockAndIndicies(tx, later, true))
	require.NoError(t, tx.Commit())

	check := func(t *testing.T, earliest uint64) {
		t.Helper()
		das.InitEarliestAvailableSlot(t.Context(), state, store, cfg, &clparams.CaplinConfig{}, clock.GetCurrentSlot())
		require.Equal(t, earliest, state.GetEarliestAvailableSlot())
		require.Empty(t, columnsByRangeReply(t, server, client, cfg, first, 5, []uint64{0}))
		requireColumnResourceUnavailable(t, columnsByRangeReply(t, server, client, cfg, first, 5, []uint64{1}))
	}
	t.Run("empty store", func(t *testing.T) {
		check(t, clock.GetCurrentSlot()+1)
	})
	t.Run("later stored column", func(t *testing.T) {
		storeColumnSidecar(t, store, later, 0)
		check(t, first+5)
	})
}

func TestDataColumnSidecarsByRangeWithEmptyStore(t *testing.T) {
	clock, cfg := columnRangeClock(clparams.FuluVersion)
	first := clock.GetCurrentSlot() - 6
	state := peerdasstate.NewPeerDasState(cfg, &clparams.NetworkConfig{})
	state.RaiseAdvertisedCgc(80)
	ctx, server, client, _, db, store := setupDataColumnSidecarHandlerTestWithClock(t, clock, cfg, state)
	das.InitEarliestAvailableSlot(t.Context(), state, store, cfg, &clparams.CaplinConfig{}, first+4)
	require.Equal(t, first+5, state.GetEarliestAvailableSlot())

	tx, err := db.BeginRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	for slot := first; slot <= first+5; slot++ {
		block := cltypes.NewSignedBeaconBlock(cfg, clparams.FuluVersion)
		block.Block.Slot = slot
		if slot == first+5 {
			block.GetBlobKzgCommitments().Append(&cltypes.KZGCommitment{1})
		}
		require.NoError(t, beacon_indicies.WriteBeaconBlockAndIndicies(tx, block, true))
	}
	require.NoError(t, tx.Commit())

	t.Run("serves blocks without blobs", func(t *testing.T) {
		require.Empty(t, columnsByRangeReply(t, server, client, cfg, first, 5, []uint64{0}))
	})
	t.Run("ignores blobs at the advertised slot", func(t *testing.T) {
		require.Empty(t, columnsByRangeReply(t, server, client, cfg, first, 7, []uint64{0}))
	})
}

func newLowColumnRange(t *testing.T, start, count uint64) (*columnHandlerFixture, *mock_services.ForkChoiceStorageMock) {
	t.Helper()
	f := newColumnHandlerFixture(t, 0, 1)
	state := peerdasstate.NewPeerDasState(f.handlers.beaconConfig, &clparams.NetworkConfig{})
	state.SetEarliestAvailableSlot(start + count)
	f.handlers.peerdasStateReader = state
	f.handlers.me = new(enode.LocalNode)
	fc := &mock_services.ForkChoiceStorageMock{HeadSlotVal: start + count}
	f.handlers.forkChoiceReader = fc
	f.queueRequest(t, &cltypes.ColumnSidecarsByRangeRequest{StartSlot: start, Count: count, Columns: f.columns}, communication.DataColumnSidecarsByRangeProtocolV1)
	return f, fc
}

func TestDataColumnSidecarsByRangeCanceledDuringSkipProof(t *testing.T) {
	f, fc := newLowColumnRange(t, 1, 1)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	f.handlers.ctx = ctx
	fc.GetHeadNodeFn = func() (forkchoice.ForkChoiceNode, uint64, error) {
		cancel()
		return forkchoice.ForkChoiceNode{}, 0, ctx.Err()
	}

	err := runHandler(t, f.handlers, f.stream, f.handlers.dataColumnSidecarsByRangeHandler)
	require.ErrorIs(t, err, context.Canceled, "reply %x", f.stream.response.Bytes())
	require.Empty(t, f.stream.response.Bytes())
}

func TestDataColumnSidecarsByRangeProvesSkippedSlotsOnce(t *testing.T) {
	f, fc := newLowColumnRange(t, 1, 5)
	require.NoError(t, f.db.Update(t.Context(), func(tx kv.RwTx) error {
		require.NoError(t, beacon_indicies.MarkRootCanonical(tx, 0, common.Hash{1}))
		require.NoError(t, beacon_indicies.MarkRootCanonical(tx, 5, common.Hash{2}))
		return beacon_indicies.WriteParentBlockRoot(tx, common.Hash{2}, common.Hash{1})
	}))

	require.NoError(t, runHandler(t, f.handlers, f.stream, f.handlers.dataColumnSidecarsByRangeHandler))
	require.Equal(t, 1, f.store.writes)
	require.Equal(t, int64(1), fc.AncestorCalls.Load())
}

func TestDataColumnSidecarsByRangeSkipsUnindexedGenesis(t *testing.T) {
	f, _ := newLowColumnRange(t, 0, 2)
	require.NoError(t, f.db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.MarkRootCanonical(tx, 1, common.Hash{1})
	}))
	require.NoError(t, runHandler(t, f.handlers, f.stream, f.handlers.dataColumnSidecarsByRangeHandler))
	columns, _ := decodeColumnChunks(t, f.stream.response.Bytes())
	require.Equal(t, []uint64{0}, columns)
}

func TestDataColumnSidecarsByRangeForkChoice(t *testing.T) {
	for _, tc := range []struct {
		name string
		slot uint64
	}{
		{"skipped slot", 1},
		{"block at the requested slot", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, fc := newLowColumnRange(t, 2, 1)
			root := common.Hash{1}
			fc.Ancestors = map[uint64]forkchoice.ForkChoiceNode{2: {Root: root}}
			fc.Headers = map[common.Hash]*cltypes.BeaconBlockHeader{root: {Slot: tc.slot}}
			require.NoError(t, runHandler(t, f.handlers, f.stream, f.handlers.dataColumnSidecarsByRangeHandler))
			require.Equal(t, int64(1), fc.AncestorCalls.Load())
			if tc.slot == 2 {
				requireColumnResourceUnavailable(t, f.stream.response.Bytes())
			} else {
				require.Empty(t, f.stream.response.Bytes())
			}
		})
	}
}

type failedCanonicalRootTx struct{ kv.Tx }

func (failedCanonicalRootTx) GetOne(string, []byte) ([]byte, error) {
	return nil, io.ErrUnexpectedEOF
}

func TestDataColumnSidecarsByRangeReturnsReadErrors(t *testing.T) {
	t.Run("canonical root", func(t *testing.T) {
		f := newColumnHandlerFixture(t, 0, 1)
		req := &cltypes.ColumnSidecarsByRangeRequest{StartSlot: 1, Count: 1, Columns: f.columns}
		err := f.handlers.writeColumnsByRange(t.Context(), f.stream, failedCanonicalRootTx{}, req, f.clock.now(), 1, 2, 2, 1)
		require.ErrorIs(t, err, io.ErrUnexpectedEOF, "reply %x", f.stream.response.Bytes())
		require.Empty(t, f.stream.response.Bytes())
	})
	t.Run("column", func(t *testing.T) {
		f := newColumnHandlerFixture(t, 0, 1)
		store := blobstoragemock.NewMockDataColumnStorage(gomock.NewController(t))
		store.EXPECT().ColumnSidecarExists(gomock.Any(), uint64(0), common.Hash{1}, int64(0)).Return(false, io.ErrUnexpectedEOF)
		f.handlers.dataColumnStorage = store
		err := f.serveByRange(t)
		require.ErrorIs(t, err, io.ErrUnexpectedEOF, "reply %x", f.stream.response.Bytes())
		require.Empty(t, f.stream.response.Bytes())
	})
}

func TestDataColumnSidecarsByRangeRefusesMissingHistoryAfterHead(t *testing.T) {
	f := newColumnHandlerFixture(t, 0, 1)
	state := peerdasstate.NewPeerDasState(f.handlers.beaconConfig, &clparams.NetworkConfig{})
	state.SetEarliestAvailableSlot(2)
	f.handlers.peerdasStateReader = state
	f.handlers.forkChoiceReader = &mock_services.ForkChoiceStorageMock{}
	f.handlers.me = new(enode.LocalNode)
	f.handlers.dataColumnStorage = blob_storage.NewDataColumnStore(afero.NewMemMapFs(), f.handlers.beaconConfig, beaconevents.NewEventEmitter())
	block := cltypes.NewSignedBeaconBlock(f.handlers.beaconConfig, clparams.FuluVersion)
	storeColumnSidecar(t, f.handlers.dataColumnStorage, block, 0)

	f.queueRequest(t, &cltypes.ColumnSidecarsByRangeRequest{StartSlot: 1, Count: 1, Columns: f.columns}, communication.DataColumnSidecarsByRangeProtocolV1)
	require.NoError(t, runHandler(t, f.handlers, f.stream, f.handlers.dataColumnSidecarsByRangeHandler))
	requireColumnResourceUnavailable(t, f.stream.response.Bytes())
}

func TestDataColumnSidecarsByRangeRefusesStoreReadError(t *testing.T) {
	f := newColumnHandlerFixture(t, 0, 1)
	state := peerdasstate.NewPeerDasState(f.handlers.beaconConfig, &clparams.NetworkConfig{})
	state.SetEarliestAvailableSlot(2)
	state.RaiseAdvertisedCgc(80)
	f.handlers.peerdasStateReader = state
	f.handlers.me = new(enode.LocalNode)
	store := blobstoragemock.NewMockDataColumnStorage(gomock.NewController(t))
	store.EXPECT().ColumnSidecarExists(gomock.Any(), uint64(0), common.Hash{1}, int64(0)).Return(false, io.ErrUnexpectedEOF)
	f.handlers.dataColumnStorage = store

	require.NoError(t, f.serveByRange(t))
	requireColumnResourceUnavailable(t, f.stream.response.Bytes())
}

func TestDataColumnSidecarsByRangeBlocksBelowCustodyRaise(t *testing.T) {
	first := getEthClock(t).GetCurrentSlot() - 100

	for _, tc := range []struct {
		name  string
		raise uint64
		want  []uint64
	}{
		{name: "stops at a block without the added column", raise: first + 3, want: []uint64{0, 1}},
		{name: "serves a partial block at the raise slot", raise: first + 2, want: []uint64{0, 1, 0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state := peerdasstate.NewPeerDasState(&clparams.MainnetBeaconConfig, &clparams.NetworkConfig{})
			state.SetEarliestAvailableSlot(first)
			state.SetCustodyRaiseSlot(tc.raise)
			ctx, host, host1, beaconCfg, indiciesDB, columnStorage := setupDataColumnSidecarHandlerTestWithState(t, 0, state)

			tx, err := indiciesDB.BeginRw(ctx)
			require.NoError(t, err)
			defer tx.Rollback()
			blocks := populateDatabaseWithBlocks(t, tests.NewMockBlockReader(), tx, first, 2)
			require.NoError(t, tx.Commit())
			storeColumnSidecar(t, columnStorage, blocks[0], 0)
			storeColumnSidecar(t, columnStorage, blocks[0], 1)
			storeColumnSidecar(t, columnStorage, blocks[2], 0)

			reply := columnsByRangeReply(t, host, host1, beaconCfg, first, 3, []uint64{0, 1})

			got, _ := decodeColumnChunks(t, reply)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestDataColumnSidecarsByRangeBelowEarliest(t *testing.T) {
	first := getEthClock(t).GetCurrentSlot() - 100
	state := peerdasstate.NewPeerDasState(&clparams.MainnetBeaconConfig, &clparams.NetworkConfig{})
	state.RaiseAdvertisedCgc(80)
	ctx, server, client, cfg, db, store := setupDataColumnSidecarHandlerTestWithState(t, 0, state)
	custody, err := peerdasutils.GetCustodyColumns(enode.ID{}, state.GetAdvertisedCgc())
	require.NoError(t, err)
	require.True(t, custody[0])
	require.False(t, custody[7])
	require.Zero(t, state.GetCustodyRaiseSlot())

	tx, err := db.BeginRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	var blocks [6]*cltypes.SignedBeaconBlock
	for i := range blocks {
		block := cltypes.NewSignedBeaconBlock(cfg, clparams.FuluVersion)
		block.Block.Slot = first + uint64(i)
		block.GetBlobKzgCommitments().Append(&cltypes.KZGCommitment{1})
		require.NoError(t, beacon_indicies.WriteBeaconBlockAndIndicies(tx, block, true))
		blocks[i] = block
	}
	require.NoError(t, tx.Commit())
	state.SetEarliestAvailableSlot(first + 5)
	t.Run("skips a missing column outside custody with an empty store", func(t *testing.T) {
		require.Empty(t, columnsByRangeReply(t, server, client, cfg, first, 3, []uint64{7}))
	})
	storeColumnSidecar(t, store, blocks[0], 0)

	t.Run("refuses a gap after a stored column", func(t *testing.T) {
		reply := columnsByRangeReply(t, server, client, cfg, first+1, 3, []uint64{0})
		requireColumnResourceUnavailable(t, reply)
	})

	storeColumnSidecar(t, store, blocks[5], 0)
	t.Run("stops before a gap after sending a column", func(t *testing.T) {
		reply := columnsByRangeReply(t, server, client, cfg, first, 6, []uint64{0})
		got, _ := decodeColumnChunks(t, reply)
		require.Equal(t, []uint64{0}, got)
	})

	for _, block := range blocks[1:5] {
		storeColumnSidecar(t, store, block, 0)
	}
	state.SetEarliestAvailableSlot(first + 3)
	check := func(t *testing.T, start uint64) {
		reply := columnsByRangeReply(t, server, client, cfg, start, 3, []uint64{0, 7})
		got, _ := decodeColumnChunks(t, reply)
		require.Equal(t, []uint64{0, 0, 0}, got)
	}
	t.Run("serves held columns at earliest", func(t *testing.T) { check(t, first+3) })
	t.Run("serves held columns below earliest", func(t *testing.T) { check(t, first) })
	t.Run("skips a missing column outside custody", func(t *testing.T) {
		require.Empty(t, columnsByRangeReply(t, server, client, cfg, first, 3, []uint64{7}))
	})
}

const columnWindowStart uint64 = 14_080_000

func columnRangeClock(version clparams.StateVersion) (eth_clock.EthereumClock, *clparams.BeaconChainConfig) {
	_, cfg := clparams.GetConfigsByNetwork(1)
	cfg.GloasForkEpoch = math.MaxUint64
	if version == clparams.GloasVersion {
		cfg.GloasForkEpoch = cfg.FuluForkEpoch + 1
	}
	cfg.InitializeForkSchedule()
	curSlot := columnWindowStart + cfg.MinEpochsForDataColumnSidecarsRequests*cfg.SlotsPerEpoch
	clock := eth_clock.NewEthereumClockWithNow(0, common.Hash{}, cfg, func() time.Time {
		return time.Unix(int64(curSlot*cfg.SecondsPerSlot), 0)
	})
	return clock, cfg
}

func TestDataColumnSidecarsByRangeCrossesServeWindow(t *testing.T) {
	clock, cfg := columnRangeClock(clparams.FuluVersion)
	windowStart := cfg.DataColumnSidecarServeRangeStartSlot(clock.GetCurrentSlot())
	require.Equal(t, columnWindowStart, windowStart)
	state := peerdasstate.NewPeerDasState(cfg, &clparams.NetworkConfig{})
	state.RaiseAdvertisedCgc(80)
	state.SetEarliestAvailableSlot(windowStart)
	state.SetCustodyRaiseSlot(14_200_000)
	ctx, server, client, _, db, store := setupDataColumnSidecarHandlerTestWithClock(t, clock, cfg, state)

	tx, err := db.BeginRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	var beforeWindow *cltypes.SignedBeaconBlock
	var want []uint64
	for slot := windowStart - 10; slot < windowStart+54; slot++ {
		block := cltypes.NewSignedBeaconBlock(cfg, clparams.FuluVersion)
		block.Block.Slot = slot
		block.GetBlobKzgCommitments().Append(&cltypes.KZGCommitment{1})
		require.NoError(t, beacon_indicies.WriteBeaconBlockAndIndicies(tx, block, true))
		if slot >= windowStart {
			storeColumnSidecar(t, store, block, 0)
			want = append(want, slot)
		} else if slot == windowStart-1 {
			beforeWindow = block
		}
	}
	require.NoError(t, tx.Commit())

	reply := columnsByRangeReply(t, server, client, cfg, windowStart-10, 64, []uint64{0})
	require.Equal(t, want, columnReplySlots(t, reply, clparams.FuluVersion))

	storeColumnSidecar(t, store, beforeWindow, 0)
	reply = columnsByRangeReply(t, server, client, cfg, windowStart-1, 2, []uint64{0})
	require.Equal(t, []uint64{windowStart - 1, windowStart}, columnReplySlots(t, reply, clparams.FuluVersion))
}

func TestDataColumnSidecarsByRangeSkipsBlocksWithoutColumns(t *testing.T) {
	for _, tc := range []struct {
		name        string
		version     clparams.StateVersion
		missingBody bool
		missingRoot bool
		revealed    bool
		noChild     bool
	}{
		{name: "Fulu without blobs", version: clparams.FuluVersion},
		{name: "missing body", version: clparams.FuluVersion, missingBody: true},
		{name: "missing history", version: clparams.FuluVersion, missingRoot: true},
		{name: "Gloas without a payload", version: clparams.GloasVersion},
		{name: "Gloas with a revealed payload", version: clparams.GloasVersion, revealed: true},
		{name: "Gloas without an indexed child", version: clparams.GloasVersion, noChild: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock, cfg := columnRangeClock(tc.version)
			first := clock.GetCurrentSlot() - 100
			require.Equal(t, tc.version, cfg.GetCurrentStateVersion(first/cfg.SlotsPerEpoch))
			state := peerdasstate.NewPeerDasState(cfg, &clparams.NetworkConfig{})
			state.RaiseAdvertisedCgc(80)
			state.SetEarliestAvailableSlot(first + 3)
			ctx, server, client, _, db, store := setupDataColumnSidecarHandlerTestWithClock(t, clock, cfg, state)

			tx, err := db.BeginRw(ctx)
			require.NoError(t, err)
			defer tx.Rollback()
			var parentRoot, parentHash common.Hash
			for slot := first; slot <= first+2; slot++ {
				if slot == first+2 && tc.noChild {
					break
				}
				if slot == first+1 && tc.missingRoot {
					continue
				}
				if slot == first+1 && tc.missingBody {
					require.NoError(t, beacon_indicies.MarkRootCanonical(tx, slot, common.Hash{1}))
					continue
				}
				block := cltypes.NewSignedBeaconBlock(cfg, tc.version)
				block.Block.Slot = slot
				if slot != first+1 || tc.version == clparams.GloasVersion {
					block.GetBlobKzgCommitments().Append(&cltypes.KZGCommitment{1})
				}
				if tc.version == clparams.GloasVersion {
					block.Block.ParentRoot = parentRoot
					bid := block.Block.Body.SignedExecutionPayloadBid.Message
					bid.Slot = slot
					bid.ParentBlockRoot = parentRoot
					bid.ParentBlockHash = parentHash
					bid.BlockHash = common.Hash{byte(slot - first + 1)}
					parentRoot, err = block.Block.HashSSZ()
					require.NoError(t, err)
					if slot != first+1 || tc.revealed {
						parentHash = bid.BlockHash
					}
				}
				require.NoError(t, beacon_indicies.WriteBeaconBlockAndIndicies(tx, block, true))
				if slot != first+1 {
					storeColumnSidecar(t, store, block, 0)
				}
			}
			require.NoError(t, tx.Commit())

			unavailable := tc.missingBody || tc.missingRoot || tc.revealed || tc.noChild
			if unavailable {
				t.Run("only slot", func(t *testing.T) {
					reply := columnsByRangeReply(t, server, client, cfg, first+1, 1, []uint64{0})
					requireColumnResourceUnavailable(t, reply)
				})
			}
			t.Run("first in range", func(t *testing.T) {
				reply := columnsByRangeReply(t, server, client, cfg, first+1, 2, []uint64{0})
				if unavailable {
					requireColumnResourceUnavailable(t, reply)
					return
				}
				require.Equal(t, []uint64{first + 2}, columnReplySlots(t, reply, tc.version))
			})
			t.Run("after a chunk", func(t *testing.T) {
				reply := columnsByRangeReply(t, server, client, cfg, first, 3, []uint64{0})
				if unavailable {
					require.Equal(t, []uint64{first}, columnReplySlots(t, reply, tc.version))
					return
				}
				require.Equal(t, []uint64{first, first + 2}, columnReplySlots(t, reply, tc.version))
			})
			if tc.revealed {
				require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
					root, err := beacon_indicies.ReadCanonicalBlockRoot(tx, first+1)
					require.NoError(t, err)
					return beacon_indicies.WriteExecutionBlockHash(tx, root, common.Hash{2})
				}))
				reply := columnsByRangeReply(t, server, client, cfg, first+1, 2, []uint64{0})
				requireColumnResourceUnavailable(t, reply)
			}
		})
	}
}

func columnReplySlots(t *testing.T, reply []byte, version clparams.StateVersion) []uint64 {
	t.Helper()
	sidecars, _ := decodeColumnSidecars(t, reply, version)
	slots := make([]uint64, len(sidecars))
	for i, sidecar := range sidecars {
		require.Equal(t, uint64(0), sidecar.Index)
		if version < clparams.GloasVersion {
			slots[i] = sidecar.SignedBlockHeader.Header.Slot
		} else {
			slots[i] = sidecar.Slot
		}
	}
	return slots
}

func storeColumnSidecar(t *testing.T, store blob_storage.DataColumnStorage, block *cltypes.SignedBeaconBlock, column uint64) {
	t.Helper()
	blockRoot, err := block.SignedBeaconBlockHeader().Header.HashSSZ()
	require.NoError(t, err)
	sidecar := cltypes.NewDataColumnSidecarWithVersion(block.Version())
	sidecar.Index = column
	if block.Version() >= clparams.GloasVersion {
		sidecar.Slot = block.Block.Slot
		sidecar.BeaconBlockRoot = blockRoot
	} else {
		sidecar.SignedBlockHeader.Header.Slot = block.Block.Slot
	}
	require.NoError(t, store.WriteColumnSidecars(t.Context(), blockRoot, int64(column), sidecar))
}

func columnsByRangeReply(t *testing.T, server, client host.Host, cfg *clparams.BeaconChainConfig, start, count uint64, columns []uint64) []byte {
	t.Helper()
	req := &cltypes.ColumnSidecarsByRangeRequest{
		StartSlot: start,
		Count:     count,
		Columns:   solid.NewUint64ListSSZ(int(cfg.NumberOfColumns)),
	}
	for _, column := range columns {
		req.Columns.Append(column)
	}
	var reqBuf bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&reqBuf, req))

	stream, err := client.NewStream(t.Context(), server.ID(), protocol.ID(communication.DataColumnSidecarsByRangeProtocolV1))
	require.NoError(t, err)
	t.Cleanup(func() { stream.Close() })
	require.NoError(t, stream.SetDeadline(time.Now().Add(5*time.Second)))
	_, err = stream.Write(reqBuf.Bytes())
	require.NoError(t, err)
	require.NoError(t, stream.CloseWrite())
	reply, err := io.ReadAll(stream)
	require.NoError(t, err)
	return reply
}

func setupDataColumnSidecarHandlerTest(t *testing.T) (context.Context, host.Host, host.Host, *clparams.BeaconChainConfig) {
	ctx, server, client, beaconCfg, _, _ := setupDataColumnSidecarHandlerTestWithStore(t, 0)
	return ctx, server, client, beaconCfg
}

func setupDataColumnSidecarHandlerTestWithFuluForkEpoch(t *testing.T, fuluForkEpoch uint64) (context.Context, host.Host, host.Host, *clparams.BeaconChainConfig) {
	ctx, server, client, beaconCfg, _, _ := setupDataColumnSidecarHandlerTestWithStore(t, fuluForkEpoch)
	return ctx, server, client, beaconCfg
}

func setupDataColumnSidecarHandlerTestWithStore(t *testing.T, fuluForkEpoch uint64) (context.Context, host.Host, host.Host, *clparams.BeaconChainConfig, kv.RwDB, blob_storage.DataColumnStorage) {
	t.Helper()
	state := peerdasstate.NewPeerDasState(&clparams.MainnetBeaconConfig, &clparams.NetworkConfig{})
	return setupDataColumnSidecarHandlerTestWithState(t, fuluForkEpoch, state)
}

func setupDataColumnSidecarHandlerTestWithState(t *testing.T, fuluForkEpoch uint64, state peerdasstate.PeerDasStateReader) (context.Context, host.Host, host.Host, *clparams.BeaconChainConfig, kv.RwDB, blob_storage.DataColumnStorage) {
	t.Helper()
	_, cfg := clparams.GetConfigsByNetwork(1)
	cfg.FuluForkEpoch = fuluForkEpoch
	return setupDataColumnSidecarHandlerTestWithClock(t, getEthClock(t), cfg, state)
}

func setupDataColumnSidecarHandlerTestWithClock(t *testing.T, ethClock eth_clock.EthereumClock, cfg *clparams.BeaconChainConfig, state peerdasstate.PeerDasStateReader) (context.Context, host.Host, host.Host, *clparams.BeaconChainConfig, kv.RwDB, blob_storage.DataColumnStorage) {
	t.Helper()
	ctx := context.Background()

	server, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, server.Close()) })

	client, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close()) })

	require.NoError(t, server.Connect(ctx, peer.AddrInfo{
		ID:    client.ID(),
		Addrs: client.Addrs(),
	}))

	_, indiciesDB := setupStore(t)
	t.Cleanup(func() { indiciesDB.Close() })

	initDataColumnSidecarTestConfig.Do(func() {
		if clparams.GetBeaconConfig() == nil {
			_, mainnetCfg := clparams.GetConfigsByNetwork(1)
			clparams.InitGlobalStaticConfig(mainnetCfg)
		}
	})
	columnStorage := blob_storage.NewDataColumnStore(afero.NewMemMapFs(), cfg, beaconevents.NewEventEmitter())
	snapshots := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, cfg, datadir.New(t.TempDir()), log.New())
	t.Cleanup(snapshots.Close)

	c := NewConsensusHandlers(
		ctx,
		freezeblocks.NewBeaconSnapshotReader(snapshots, nil, cfg),
		indiciesDB,
		server,
		&clparams.NetworkConfig{},
		new(enode.LocalNode),
		cfg,
		ethClock,
		nil, &mock_services.ForkChoiceStorageMock{HeadSlotVal: ethClock.GetCurrentSlot()}, nil, nil, columnStorage, state, true, nil,
	)
	c.Start()

	return ctx, server, client, cfg, indiciesDB, columnStorage
}

func requireColumnResourceUnavailable(t *testing.T, reply []byte) {
	t.Helper()
	var want bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&want, &emptyString{}, ResourceUnavailablePrefix))
	require.Equal(t, want.Bytes(), reply)
}

func expectDataColumnSidecarResourceUnavailable(t *testing.T, stream network.Stream, reqData []byte) {
	t.Helper()

	expectDataColumnSidecarResponsePrefix(t, stream, reqData, ResourceUnavailablePrefix)
}

func expectDataColumnSidecarResponsePrefix(t *testing.T, stream network.Stream, reqData []byte, prefix byte) {
	t.Helper()

	require.NoError(t, stream.SetDeadline(time.Now().Add(5*time.Second)))

	_, err := stream.Write(reqData)
	require.NoError(t, err)
	require.NoError(t, stream.CloseWrite())

	firstByte := make([]byte, 1)
	_, err = io.ReadFull(stream, firstByte)
	require.NoError(t, err)
	require.Equal(t, prefix, firstByte[0])
}

func expectDataColumnSidecarEmptyResponse(t *testing.T, stream network.Stream, reqData []byte) {
	t.Helper()

	require.NoError(t, stream.SetDeadline(time.Now().Add(5*time.Second)))

	_, err := stream.Write(reqData)
	require.NoError(t, err)
	require.NoError(t, stream.CloseWrite())

	buf := make([]byte, 1)
	n, err := stream.Read(buf)
	require.Zero(t, n)
	require.ErrorIs(t, err, io.EOF)
}
