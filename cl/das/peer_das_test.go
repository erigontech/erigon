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

package das

import (
	"cmp"
	"container/heap"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	goethkzg "github.com/crate-crypto/go-eth-kzg"
	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	peerdasstate "github.com/erigontech/erigon/cl/das/state"
	peerdasutils "github.com/erigontech/erigon/cl/das/utils"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
	blob_storage_mock_services "github.com/erigontech/erigon/cl/persistence/blob_storage/mock_services"
	"github.com/erigontech/erigon/cl/phase1/core/state/lru"
	"github.com/erigontech/erigon/cl/sentinel/httpreqresp"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/crypto/kzg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/p2p/enode"
)

var archiveBlobsRetention = clparams.CaplinRetention{Sidecars: clparams.CaplinFloor{Archive: true}}

// initTestBeaconConfig installs cfg as the global config if no test has done so
// yet. InitGlobalStaticConfig panics on a second call, so tests in this package
// must agree on every global-only field; they may differ only in fork epochs,
// which each test reads from its own local config.
func initTestBeaconConfig(cfg *clparams.BeaconChainConfig) {
	if clparams.GetBeaconConfig() == nil {
		clparams.InitGlobalStaticConfig(cfg)
	}
}

type writeNotifyingBlobStorage struct {
	blob_storage.BlobStorage
	written chan struct{}
	once    sync.Once
}

type transientBlobWriteStorage struct {
	blob_storage.BlobStorage
	calls     atomic.Int32
	succeeded chan struct{}
	once      sync.Once
}

func (s *transientBlobWriteStorage) WriteBlobSidecars(ctx context.Context, root common.Hash, sidecars []*cltypes.BlobSidecar) error {
	if s.calls.Add(1) == 1 {
		return errors.New("transient blob write failure")
	}
	if err := s.BlobStorage.WriteBlobSidecars(ctx, root, sidecars); err != nil {
		return err
	}
	s.once.Do(func() { close(s.succeeded) })
	return nil
}

type unavailableRootsBlobStorage struct {
	blob_storage.BlobStorage
	roots    map[common.Hash]struct{}
	attempts atomic.Int32
	started  chan struct{}
	once     sync.Once
}

func (s *unavailableRootsBlobStorage) KzgCommitmentsCount(ctx context.Context, blockRoot common.Hash) (uint32, error) {
	if _, unavailable := s.roots[blockRoot]; unavailable {
		s.attempts.Add(1)
		s.once.Do(func() { close(s.started) })
		return 0, errors.New("blob storage unavailable")
	}
	return s.BlobStorage.KzgCommitmentsCount(ctx, blockRoot)
}

type savedColumnReadCountingStorage struct {
	blob_storage.DataColumnStorage
	reads atomic.Int32
}

type transientSavedColumnIndexStorage struct {
	blob_storage.DataColumnStorage
	calls  atomic.Int32
	failAt int32
	failed chan struct{}
	onFail func()
	once   sync.Once
}

type transientColumnSidecarReadStorage struct {
	blob_storage.DataColumnStorage
	columnIndex   int64
	readErr       error
	targetReads   atomic.Int32
	targetRemoves atomic.Int32
	onFail        func()
	failed        chan struct{}
	once          sync.Once
}

// gateBlobStorage runs atGate at the second KzgCommitmentsCount call. The worker makes that call at the pre-write
// check of its first attempt: after the matrix recovery and before it reads the stored columns again.
type gateBlobStorage struct {
	blob_storage.BlobStorage
	atGate func(ctx context.Context) error
	calls  atomic.Int32
}

func (s *gateBlobStorage) KzgCommitmentsCount(ctx context.Context, blockRoot common.Hash) (uint32, error) {
	if s.calls.Add(1) == 2 {
		if err := s.atGate(ctx); err != nil {
			return 0, err
		}
	}
	return s.BlobStorage.KzgCommitmentsCount(ctx, blockRoot)
}

type blockingGate struct {
	entered chan struct{}
	release chan struct{}
}

func newBlockingGate() *blockingGate {
	return &blockingGate{entered: make(chan struct{}), release: make(chan struct{})}
}

func (g *blockingGate) block(ctx context.Context) error {
	close(g.entered)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-g.release:
		return nil
	}
}

type postPruneColumnWriteStorage struct {
	blob_storage.DataColumnStorage
	pruned atomic.Bool
	writes atomic.Int32
	want   int32
	done   chan struct{}
	once   sync.Once
}

func (s *postPruneColumnWriteStorage) WriteColumnSidecars(ctx context.Context, blockRoot common.Hash, columnIndex int64, sidecar *cltypes.DataColumnSidecar) error {
	err := s.DataColumnStorage.WriteColumnSidecars(ctx, blockRoot, columnIndex, sidecar)
	s.countWrites(1)
	return err
}

func (s *postPruneColumnWriteStorage) WriteColumnSidecarsBatch(ctx context.Context, blockRoot common.Hash, sidecars []*cltypes.DataColumnSidecar) error {
	err := s.DataColumnStorage.WriteColumnSidecarsBatch(ctx, blockRoot, sidecars)
	s.countWrites(len(sidecars))
	return err
}

func (s *postPruneColumnWriteStorage) countWrites(n int) {
	if s.pruned.Load() && s.writes.Add(int32(n)) == s.want {
		s.once.Do(func() { close(s.done) })
	}
}

func (s *savedColumnReadCountingStorage) GetSavedColumnIndex(ctx context.Context, slot uint64, blockRoot common.Hash) ([]uint64, error) {
	s.reads.Add(1)
	return s.DataColumnStorage.GetSavedColumnIndex(ctx, slot, blockRoot)
}

func (s *transientSavedColumnIndexStorage) GetSavedColumnIndex(ctx context.Context, slot uint64, blockRoot common.Hash) ([]uint64, error) {
	if s.calls.Add(1) == s.failAt {
		if s.onFail != nil {
			s.onFail()
		}
		s.once.Do(func() { close(s.failed) })
		return nil, errors.New("transient saved-column read failure")
	}
	return s.DataColumnStorage.GetSavedColumnIndex(ctx, slot, blockRoot)
}

func (s *transientColumnSidecarReadStorage) ReadColumnSidecarByColumnIndex(ctx context.Context, slot uint64, blockRoot common.Hash, columnIndex int64) (*cltypes.DataColumnSidecar, error) {
	if columnIndex == s.columnIndex && s.targetReads.Add(1) == 1 {
		if s.onFail != nil {
			s.onFail()
		}
		s.once.Do(func() { close(s.failed) })
		return nil, s.readErr
	}
	return s.DataColumnStorage.ReadColumnSidecarByColumnIndex(ctx, slot, blockRoot, columnIndex)
}

func (s *transientColumnSidecarReadStorage) RemoveColumnSidecars(ctx context.Context, slot uint64, blockRoot common.Hash, columnIndices ...int64) error {
	for _, columnIndex := range columnIndices {
		if columnIndex == s.columnIndex {
			s.targetRemoves.Add(1)
		}
	}
	return s.DataColumnStorage.RemoveColumnSidecars(ctx, slot, blockRoot, columnIndices...)
}

type blockHashCountingBlock struct {
	cltypes.ColumnSyncableSignedBlock
	calls atomic.Int32
}

func (b *blockHashCountingBlock) BlockHashSSZ() ([32]byte, error) {
	b.calls.Add(1)
	return b.ColumnSyncableSignedBlock.BlockHashSSZ()
}

func (s *writeNotifyingBlobStorage) WriteBlobSidecars(ctx context.Context, blockRoot common.Hash, sidecars []*cltypes.BlobSidecar) error {
	if err := s.BlobStorage.WriteBlobSidecars(ctx, blockRoot, sidecars); err != nil {
		return err
	}
	s.once.Do(func() { close(s.written) })
	return nil
}

type testKZGKey struct {
	index int
	dense bool
}

type testKZGData struct {
	blob       goethkzg.Blob
	commitment goethkzg.KZGCommitment
	blobProof  goethkzg.KZGProof
	cells      []cltypes.Cell
	cellProofs []cltypes.KZGProof
}

var testKZGCache = struct {
	sync.Mutex
	data map[testKZGKey]testKZGData
}{data: make(map[testKZGKey]testKZGData)}

func testBlobData(t testing.TB, index int, dense bool) testKZGData {
	t.Helper()
	testKZGCache.Lock()
	defer testKZGCache.Unlock()
	key := testKZGKey{index: index, dense: dense}
	data, ok := testKZGCache.data[key]
	if !ok {
		if dense {
			for j := 0; j < len(data.blob); j += 32 {
				data.blob[j+31], data.blob[j+30] = byte(index+1), byte(j/32+index)
			}
		} else {
			data.blob[0] = byte(index + 1)
		}
		var err error
		data.commitment, err = kzg.Ctx().BlobToKZGCommitment(&data.blob, 0)
		require.NoError(t, err)
		data.cells, data.cellProofs, err = peerdasutils.ComputeCellsAndKZGProofs(data.blob[:])
		require.NoError(t, err)
		if !dense {
			data.blobProof, err = kzg.Ctx().ComputeBlobKZGProof(&data.blob, data.commitment, 0)
			require.NoError(t, err)
		}
		testKZGCache.data[key] = data
	}
	data.cells = slices.Clone(data.cells)
	data.cellProofs = slices.Clone(data.cellProofs)
	return data
}

func recoverableFuluData(t *testing.T, cfg *clparams.BeaconChainConfig) (*cltypes.SignedBeaconBlock, common.Hash, []*cltypes.BlobSidecar, []*cltypes.DataColumnSidecar) {
	return recoverableFuluDataAtSlot(t, cfg, 100)
}

func recoverableFuluDataAtSlot(t *testing.T, cfg *clparams.BeaconChainConfig, slot uint64) (*cltypes.SignedBeaconBlock, common.Hash, []*cltypes.BlobSidecar, []*cltypes.DataColumnSidecar) {
	return recoverableFuluDataAtSlotWithExecutionBlockHash(t, cfg, slot, common.Hash{})
}

func recoverableFuluDataAtSlotWithExecutionBlockHash(t *testing.T, cfg *clparams.BeaconChainConfig, slot uint64, executionBlockHash common.Hash) (*cltypes.SignedBeaconBlock, common.Hash, []*cltypes.BlobSidecar, []*cltypes.DataColumnSidecar) {
	return recoverableFuluDataWithBlobs(t, cfg, slot, executionBlockHash, 2)
}

func recoverableFuluDataWithBlobs(t *testing.T, cfg *clparams.BeaconChainConfig, slot uint64, executionBlockHash common.Hash, blobCount int) (*cltypes.SignedBeaconBlock, common.Hash, []*cltypes.BlobSidecar, []*cltypes.DataColumnSidecar) {
	t.Helper()
	block := cltypes.NewSignedBeaconBlock(cfg, clparams.FuluVersion)
	block.Block.Slot = slot
	block.Block.Body.ExecutionPayload.BlockHash = executionBlockHash
	blobs := make([]goethkzg.Blob, blobCount)
	for i := range blobs {
		blobs[i] = goethkzg.Blob{byte(i + 1)}
	}
	commitments := make([]goethkzg.KZGCommitment, len(blobs))
	blobProofs := make([]goethkzg.KZGProof, len(blobs))
	cellsAndProofs := make([]peerdasutils.CellsAndKZGProofs, len(blobs))
	for i := range blobs {
		data := testBlobData(t, i, false)
		commitment := data.commitment
		commitments[i] = commitment
		blobProofs[i] = data.blobProof
		block.GetBlobKzgCommitments().Append((*cltypes.KZGCommitment)(&commitment))
		cellsAndProofs[i] = peerdasutils.CellsAndKZGProofs{Blobs: data.cells, Proofs: data.cellProofs}
	}
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	proofRaw, err := block.Block.Body.KzgCommitmentsInclusionProof()
	require.NoError(t, err)
	columnProof := solid.NewHashVector(cltypes.CommitmentBranchSize)
	for i := range proofRaw {
		columnProof.Set(i, proofRaw[i])
	}
	columns, err := peerdasutils.GetDataColumnSidecars(block.SignedBeaconBlockHeader(), block.GetBlobKzgCommitments(), columnProof, cellsAndProofs)
	require.NoError(t, err)

	sidecars := make([]*cltypes.BlobSidecar, len(blobs))
	for i := range blobs {
		proof := blobProofs[i]
		branch, err := block.Block.Body.KzgCommitmentMerkleProof(i)
		require.NoError(t, err)
		inclusionProof := solid.NewHashVector(cltypes.CommitmentBranchSize)
		for j := range branch {
			inclusionProof.Set(j, common.Hash(branch[j]))
		}
		sidecars[i] = cltypes.NewBlobSidecar(uint64(i), (*cltypes.Blob)(&blobs[i]), common.Bytes48(commitments[i]), common.Bytes48(proof), block.SignedBeaconBlockHeader(), inclusionProof)
	}
	return block, root, sidecars, columns
}

func recoverableGloasColumns(t *testing.T, cfg *clparams.BeaconChainConfig, slot uint64) (*cltypes.SignedBeaconBlock, common.Hash, []*cltypes.DataColumnSidecar) {
	t.Helper()
	block := cltypes.NewSignedBeaconBlock(cfg, clparams.GloasVersion)
	block.Block.Slot = slot
	blobs := []goethkzg.Blob{{1}, {2}}
	cellsAndProofs := make([]peerdasutils.CellsAndKZGProofs, len(blobs))
	for i := range blobs {
		data := testBlobData(t, i, false)
		commitment := data.commitment
		block.GetBlobKzgCommitments().Append((*cltypes.KZGCommitment)(&commitment))
		cellsAndProofs[i] = peerdasutils.CellsAndKZGProofs{Blobs: data.cells, Proofs: data.cellProofs}
	}
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	columns, err := peerdasutils.GetDataColumnSidecarsGloas(cfg, slot, root, cellsAndProofs)
	require.NoError(t, err)
	return block, root, columns
}

func TestColumnsToStore(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	initTestBeaconConfig(&cfg)
	withCgc := func(cgc uint64) func(*testing.T) PeerDas {
		return func(t *testing.T) PeerDas {
			d := newELBlobsTestPeerDas(t, &cfg, &clparams.CaplinConfig{})
			d.state.SetCustodyGroupCount(cgc, func() uint64 { return 0 })
			return d
		}
	}
	withCaplinConfig := func(caplinConfig clparams.CaplinConfig) func(*testing.T) PeerDas {
		return func(t *testing.T) PeerDas { return newELBlobsTestPeerDas(t, &cfg, &caplinConfig) }
	}
	networkConfig := clparams.NetworkConfigs[chainspec.MainnetChainID]
	for _, tc := range []struct {
		name        string
		peerDas     func(*testing.T) PeerDas
		custodyOnly bool
	}{
		{name: "custody", peerDas: withCaplinConfig(clparams.CaplinConfig{}), custodyOnly: true},
		{name: "supernode", peerDas: withCgc(cfg.NumberOfCustodyGroups)},
		{name: "archive", peerDas: withCaplinConfig(clparams.CaplinConfig{Retention: archiveBlobsRetention})},
		{name: "immediate backfill", peerDas: withCaplinConfig(clparams.CaplinConfig{ImmediateBlobsBackfilling: true})},
		{name: "no local node", peerDas: func(*testing.T) PeerDas {
			return &peerdas{state: peerdasstate.NewPeerDasState(&cfg, &networkConfig), beaconConfig: &cfg, caplinConfig: &clparams.CaplinConfig{}}
		}},
		{name: "custody lookup error", peerDas: withCgc(cfg.NumberOfCustodyGroups + 1)},
		{name: "nil", peerDas: func(*testing.T) PeerDas { return nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := tc.peerDas(t)
			store := ColumnsToStore(d)
			if !tc.custodyOnly {
				for column := range cfg.NumberOfColumns {
					require.True(t, store(column), "column %d", column)
				}
				return
			}
			custody, err := d.StateReader().GetMyCustodyColumns()
			require.NoError(t, err)
			require.Less(t, len(custody), int(cfg.NumberOfColumns))
			for column := range cfg.NumberOfColumns {
				require.Equal(t, custody[column], store(column), "column %d", column)
			}
		})
	}
}

func TestBlobRecoveryEnabled(t *testing.T) {
	fuluScheduled := clparams.MainnetBeaconConfig
	fuluNever := fuluScheduled
	fuluNever.FuluForkEpoch = math.MaxUint64
	archive := clparams.CaplinConfig{Retention: archiveBlobsRetention}
	for _, tc := range []struct {
		name         string
		cfg          *clparams.BeaconChainConfig
		caplinConfig clparams.CaplinConfig
		supernode    bool
		want         bool
	}{
		{"archive, Fulu scheduled", &fuluScheduled, archive, false, true},
		{"supernode, Fulu scheduled", &fuluScheduled, clparams.CaplinConfig{}, true, true},
		{"neither, Fulu scheduled", &fuluScheduled, clparams.CaplinConfig{}, false, false},
		{"archive, Fulu never", &fuluNever, archive, false, false},
		{"supernode, Fulu never", &fuluNever, clparams.CaplinConfig{}, true, false},
		{"neither, Fulu never", &fuluNever, clparams.CaplinConfig{}, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := newELBlobsTestPeerDas(t, tc.cfg, &tc.caplinConfig)
			if tc.supernode {
				d.state.SetCustodyGroupCount(tc.cfg.NumberOfCustodyGroups, func() uint64 { return 0 })
			}

			require.Equal(t, tc.want, d.blobRecoveryEnabled())
		})
	}
}

func TestPeerDasPruneBelowUpdatesEarliestAvailableSlot(t *testing.T) {
	tests := []struct {
		name           string
		initial, floor uint64
		pruned         uint64
		stored         uint64
		found          bool
		storedErr      error
		pruneErr       error
		want           uint64
		wantReadFloor  uint64
	}{
		{name: "advances", initial: 0, floor: 100, want: 100, wantReadFloor: 100},
		{name: "advances to the lowest stored bucket above the floor", initial: 0, floor: 100, stored: 150, found: true, want: 150, wantReadFloor: 100},
		{name: "ignores a stored bucket below the floor", initial: 0, floor: 100, stored: 50, found: true, want: 100, wantReadFloor: 100},
		{name: "follows the lowest stored bucket down", initial: 300, floor: 100, stored: 150, found: true, want: 150, wantReadFloor: 100},
		{name: "does not move backwards on a store error", initial: 100, pruned: 100, floor: 50, storedErr: errors.New("readdir failed"), want: 100, wantReadFloor: 100},
		{name: "advances to the floor on a store error", initial: 0, floor: 100, storedErr: errors.New("readdir failed"), want: 100, wantReadFloor: 100},
		{name: "zero floor resets to the lowest stored bucket", initial: 100, floor: 0, stored: 150, found: true, want: 150, wantReadFloor: 0},
		{name: "store starting in bucket zero resets to zero", initial: 100, floor: 0, found: true, want: 0, wantReadFloor: 0},
		{name: "empty store keeps the slot above a zero floor", initial: 100, floor: 0, want: 100, wantReadFloor: 0},
		{name: "empty store does not move down to the floor", initial: 300, floor: 100, want: 300, wantReadFloor: 100},
		{name: "zero floor resets on a store error", initial: 100, pruned: 100, floor: 0, stored: 150, found: true, storedErr: errors.New("readdir failed"), want: 0, wantReadFloor: 0},
		{name: "advances after prune error", initial: 100, floor: 200, pruneErr: errors.New("prune failed"), want: 200, wantReadFloor: 200},
		{name: "does not advance when prune did not start", initial: 100, pruned: 100, floor: 200, pruneErr: fmt.Errorf("readdir: %w", blob_storage.ErrPruneNotStarted), want: 100, wantReadFloor: 100},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			columnStorage := blob_storage_mock_services.NewMockDataColumnStorage(ctrl)
			columnStorage.EXPECT().PruneBelow(test.floor).Return(test.pruneErr)
			columnStorage.EXPECT().EarliestStoredSlot().Return(test.stored, test.found, test.storedErr).AnyTimes()
			cfg := clparams.MainnetBeaconConfig
			state := peerdasstate.NewPeerDasState(&cfg, &clparams.NetworkConfig{})
			state.SetEarliestAvailableSlot(test.initial)
			state.SetLocalReadFloor(test.pruned)
			d := &peerdas{state: state, columnStorage: columnStorage, recoveryPruneFloor: test.pruned}

			err := d.PruneBelow(test.floor)
			require.ErrorIs(t, err, test.pruneErr)
			require.Equal(t, test.want, state.GetEarliestAvailableSlot())
			require.Equal(t, test.wantReadFloor, state.GetLocalReadFloor())
		})
	}
}

func TestPeerDasInitEarliestAvailableSlotAdvertisesOnlyStoredColumns(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	const currentSlot = 15_000_000
	floor := cfg.DataColumnSidecarServeRangeStartSlot(currentSlot)
	tests := []struct {
		name      string
		stored    uint64
		found     bool
		storedErr error
		want      uint64
	}{
		{name: "empty store advertises no history", want: currentSlot + 1},
		{name: "store error advertises no history", storedErr: errors.New("readdir failed"), want: currentSlot + 1},
		{name: "stored bucket below the floor advertises the floor", stored: floor / 10_000 * 10_000, found: true, want: floor},
		{name: "stored bucket above the floor advertises the bucket", stored: floor + 30_000, found: true, want: floor + 30_000},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			columnStorage := blob_storage_mock_services.NewMockDataColumnStorage(ctrl)
			columnStorage.EXPECT().EarliestStoredSlot().Return(test.stored, test.found, test.storedErr)
			state := peerdasstate.NewPeerDasState(&cfg, &clparams.NetworkConfig{})

			InitEarliestAvailableSlot(state, columnStorage, &cfg, &clparams.CaplinConfig{}, currentSlot)

			require.Equal(t, test.want, state.GetEarliestAvailableSlot())
		})
	}
}

func TestPeerDasInitEarliestAvailableSlotHonoursColumnKeepSlots(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	const currentSlot = 15_000_000
	specFloor := cfg.DataColumnSidecarServeRangeStartSlot(currentSlot)
	caplinCfg := clparams.CaplinConfig{ColumnKeepSlots: currentSlot - specFloor + 1_000_000}
	stored := specFloor - 500_000
	ctrl := gomock.NewController(t)
	columnStorage := blob_storage_mock_services.NewMockDataColumnStorage(ctrl)
	columnStorage.EXPECT().EarliestStoredSlot().Return(stored, true, nil)
	state := peerdasstate.NewPeerDasState(&cfg, &clparams.NetworkConfig{})

	InitEarliestAvailableSlot(state, columnStorage, &cfg, &caplinCfg, currentSlot)

	require.Equal(t, stored, state.GetEarliestAvailableSlot())
}

func TestPeerDasPruneBelowDoesNotAdvertiseColumnsPrunedUnderAShorterWindow(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	initTestBeaconConfig(&cfg)
	fs := afero.NewMemMapFs()
	before := blob_storage.NewDataColumnStore(fs, &cfg, beaconevents.NewEventEmitter())
	for _, slot := range []uint64{15_000, 25_000, 35_000, 45_000} {
		sidecar := cltypes.NewDataColumnSidecarWithVersion(clparams.FuluVersion)
		sidecar.SignedBlockHeader = &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{Slot: slot}}
		require.NoError(t, before.WriteColumnSidecars(t.Context(), common.Hash{byte(slot / 10_000)}, 0, sidecar))
	}
	require.NoError(t, before.PruneBelow(32_000))

	state := peerdasstate.NewPeerDasState(&cfg, &clparams.NetworkConfig{})
	d := &peerdas{state: state, columnStorage: blob_storage.NewDataColumnStore(fs, &cfg, beaconevents.NewEventEmitter())}
	require.NoError(t, d.PruneBelow(5_000))

	require.Equal(t, uint64(35_000), state.GetEarliestAvailableSlot())
}

func TestPeerDasPruneBelowFollowsBackfilledColumnsDown(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	initTestBeaconConfig(&cfg)
	store := blob_storage.NewDataColumnStore(afero.NewMemMapFs(), &cfg, beaconevents.NewEventEmitter())
	write := func(slot uint64) {
		sidecar := cltypes.NewDataColumnSidecarWithVersion(clparams.FuluVersion)
		sidecar.SignedBlockHeader = &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{Slot: slot}}
		require.NoError(t, store.WriteColumnSidecars(t.Context(), common.Hash{byte(slot / 10_000)}, 0, sidecar))
	}
	state := peerdasstate.NewPeerDasState(&cfg, &clparams.NetworkConfig{})
	d := &peerdas{state: state, columnStorage: store}

	write(35_000)
	require.NoError(t, d.PruneBelow(5_000))
	require.Equal(t, uint64(35_000), state.GetEarliestAvailableSlot())

	write(25_000)
	write(15_000)
	require.NoError(t, d.PruneBelow(5_000))
	require.Equal(t, uint64(15_000), state.GetEarliestAvailableSlot())
}

func TestDownloadRequestAsksForTheColumnsOfACorruptPackSkippedByTheEarliestSlotScan(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	initTestBeaconConfig(&cfg)
	const slot = 35_123
	root := common.Hash{1}
	fs := afero.NewMemMapFs()
	store := blob_storage.NewDataColumnStore(fs, &cfg, beaconevents.NewEventEmitter())
	column := func(index uint64) *cltypes.DataColumnSidecar {
		sidecar := cltypes.NewDataColumnSidecarWithVersion(clparams.FuluVersion)
		sidecar.Index = index
		sidecar.SignedBlockHeader.Header.Slot = slot
		return sidecar
	}
	require.NoError(t, store.WriteColumnSidecarsBatch(t.Context(), root, []*cltypes.DataColumnSidecar{column(1), column(2)}))
	require.NoError(t, store.WriteColumnSidecars(t.Context(), root, 0, column(0)))
	saved, err := store.GetSavedColumnIndex(t.Context(), slot, root)
	require.NoError(t, err)
	require.Equal(t, []uint64{0, 1, 2}, saved)
	packPath := fmt.Sprintf("%d/packs/%s.pack", slot/10_000, root)
	packBytes, err := afero.ReadFile(fs, packPath)
	require.NoError(t, err)
	packBytes[0] ^= 0xff
	require.NoError(t, afero.WriteFile(fs, packPath, packBytes, 0o644))

	d := &peerdas{state: peerdasstate.NewPeerDasState(&cfg, &clparams.NetworkConfig{}), columnStorage: store}
	require.NoError(t, d.PruneBelow(5_000))

	req, err := initializeDownloadRequestFromRecoveryDetails(
		[]*blobRecoveryMetadata{{blockRoot: root, slot: slot}}, nil, &cfg, store,
		map[cltypes.CustodyIndex]bool{0: true, 1: true, 2: true})
	require.NoError(t, err)
	require.Equal(t, map[uint64]bool{1: true, 2: true}, req.downloadTable[downloadTableEntry{blockRoot: root, slot: slot}])
}

func TestPeerDasPruneBelowKeepsTheLocalReadFloorWhenTheCutoffMovesBack(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	initTestBeaconConfig(&cfg)
	const (
		prunedSlot     = 15_949_999
		backfilledSlot = 15_951_000
		storedSlot     = 15_955_000
		cutoff         = 15_950_016
		lowerCutoff    = cutoff - 32
	)
	store := blob_storage.NewDataColumnStore(afero.NewMemMapFs(), &cfg, beaconevents.NewEventEmitter())
	write := func(slot uint64) {
		sidecar := cltypes.NewDataColumnSidecarWithVersion(clparams.FuluVersion)
		sidecar.SignedBlockHeader = &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{Slot: slot}}
		require.NoError(t, store.WriteColumnSidecars(t.Context(), common.Hash{byte(slot / 1_000)}, 0, sidecar))
	}
	write(prunedSlot)
	write(storedSlot)
	state := peerdasstate.NewPeerDasState(&cfg, &clparams.NetworkConfig{})
	d := &peerdas{state: state, columnStorage: store}

	require.NoError(t, d.PruneBelow(cutoff))
	require.Equal(t, uint64(cutoff), state.GetLocalReadFloor())

	require.NoError(t, d.PruneBelow(lowerCutoff))
	require.Equal(t, uint64(cutoff), state.GetLocalReadFloor())
	require.Equal(t, uint64(storedSlot), state.GetEarliestAvailableSlot())

	write(backfilledSlot)
	require.NoError(t, d.PruneBelow(lowerCutoff))
	require.Equal(t, uint64(cutoff), state.GetLocalReadFloor())
	require.Equal(t, uint64(backfilledSlot), state.GetEarliestAvailableSlot())

	require.NoError(t, d.PruneBelow(0))
	require.Zero(t, state.GetLocalReadFloor())

	require.NoError(t, d.PruneBelow(lowerCutoff))
	require.Equal(t, uint64(cutoff), state.GetLocalReadFloor())
}

func TestPeerDasPruneBelowUpdatesRecoveryOwnership(t *testing.T) {
	pruneErr := errors.New("partial prune")
	for _, test := range []struct {
		name      string
		err       error
		wantPrune bool
	}{
		{name: "success", wantPrune: true},
		{name: "partial", err: pruneErr, wantPrune: true},
		{name: "not started", err: blob_storage.ErrPruneNotStarted},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			columnStorage := blob_storage_mock_services.NewMockDataColumnStorage(ctrl)
			columnStorage.EXPECT().PruneBelow(uint64(10)).Return(test.err)
			columnStorage.EXPECT().EarliestStoredSlot().Return(uint64(0), false, nil).AnyTimes()
			cfg := clparams.MainnetBeaconConfig
			state := peerdasstate.NewPeerDasState(&cfg, &clparams.NetworkConfig{})
			d := &peerdas{state: state, columnStorage: columnStorage, recoverBlobsQueue: make(chan recoverBlobsRequest, 8)}
			below := recoverBlobsRequest{slot: 9, blockRoot: common.Hash{9}}
			at := recoverBlobsRequest{slot: 10, blockRoot: common.Hash{10}}
			above := recoverBlobsRequest{slot: 11, blockRoot: common.Hash{11}}
			require.True(t, d.delayBlobRecovery(below))
			require.True(t, d.delayBlobRecovery(at))
			require.True(t, d.delayBlobRecovery(above))
			require.True(t, d.cacheBlobRecoveryResult(below.blockRoot, &blobRecoveryResult{encodedBytes: 1}))

			err := d.PruneBelow(10)
			require.ErrorIs(t, err, test.err)
			if !test.wantPrune {
				require.Contains(t, d.recoveryRetries, below.blockRoot)
				require.Contains(t, d.recoveryResults, below.blockRoot)
				require.Contains(t, d.recoverySlots, below.slot)
				require.Equal(t, 1, d.recoveryResultBytes)
				require.Zero(t, d.recoveryPruneFloor)
				return
			}
			require.NotContains(t, d.recoveryRetries, below.blockRoot)
			require.NotContains(t, d.isRecovering, below.blockRoot)
			require.NotContains(t, d.recoveryResults, below.blockRoot)
			require.NotContains(t, d.recoverySlots, below.slot)
			require.Zero(t, d.recoveryResultBytes)
			require.Contains(t, d.recoveryRetries, at.blockRoot)
			require.Contains(t, d.recoveryRetries, above.blockRoot)
			require.Len(t, d.recoveryRetryQueue, 2)
			require.Equal(t, uint64(10), d.recoveryPruneFloor)
			require.False(t, d.delayBlobRecovery(below))
			require.NotContains(t, d.isRecovering, below.blockRoot)
		})
	}
}

func TestPeerDasPruneBelowHandlesQueuedAndActiveRecovery(t *testing.T) {
	ctrl := gomock.NewController(t)
	columnStorage := blob_storage_mock_services.NewMockDataColumnStorage(ctrl)
	columnStorage.EXPECT().PruneBelow(uint64(10)).Return(nil)
	columnStorage.EXPECT().EarliestStoredSlot().Return(uint64(0), false, nil).AnyTimes()
	cfg := clparams.MainnetBeaconConfig
	state := peerdasstate.NewPeerDasState(&cfg, &clparams.NetworkConfig{})
	d := &peerdas{state: state, columnStorage: columnStorage, recoverBlobsQueue: make(chan recoverBlobsRequest, 2)}
	active := recoverBlobsRequest{slot: 8, blockRoot: common.Hash{8}}
	queued := recoverBlobsRequest{slot: 9, blockRoot: common.Hash{9}}
	require.NoError(t, d.enqueueBlobRecovery(active))
	require.NoError(t, d.enqueueBlobRecovery(queued))
	activeToken := <-d.recoverBlobsQueue
	activeToken, generation, ok := d.claimBlobRecovery(activeToken)
	require.True(t, ok)

	require.NoError(t, d.PruneBelow(10))
	require.True(t, d.isRecovering[active.blockRoot])
	require.False(t, d.delayBlobRecovery(activeToken))
	d.releaseBlobRecovery(active.blockRoot, generation)
	require.NotContains(t, d.isRecovering, active.blockRoot)

	queuedToken := <-d.recoverBlobsQueue
	_, _, ok = d.claimBlobRecovery(queuedToken)
	require.False(t, ok)
	require.NotContains(t, d.isRecovering, queued.blockRoot)
}

func TestPeerDasPruneBelowPreventsActiveRecoveryFromRecreatingColumns(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.FuluForkEpoch = 0
	cfg.InitializeForkSchedule()
	initTestBeaconConfig(&cfg)
	const slot = uint64(9_999)
	block, root, _, columns := recoverableFuluDataAtSlot(t, &cfg, slot)

	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	nodeDB, err := enode.OpenDB("")
	require.NoError(t, err)
	t.Cleanup(func() { nodeDB.Close() })
	state := peerdasstate.NewPeerDasState(&cfg, &clparams.NetworkConfig{})
	state.SetLocalNodeID(enode.NewLocalNode(nodeDB, key))
	custodyColumns, err := state.GetMyCustodyColumns()
	require.NoError(t, err)
	require.NotEmpty(t, custodyColumns)

	columnFS := afero.NewMemMapFs()
	baseColumnStorage := blob_storage.NewDataColumnStore(columnFS, &cfg, beaconevents.NewEventEmitter())
	seeded := 0
	for index, sidecar := range columns {
		if custodyColumns[uint64(index)] {
			continue
		}
		require.NoError(t, baseColumnStorage.WriteColumnSidecars(t.Context(), root, int64(index), sidecar))
		seeded++
		if seeded == int((cfg.NumberOfColumns+1)/2) {
			break
		}
	}
	require.Equal(t, int((cfg.NumberOfColumns+1)/2), seeded)
	columnStorage := &postPruneColumnWriteStorage{
		DataColumnStorage: baseColumnStorage,
		want:              int32(len(custodyColumns)),
		done:              make(chan struct{}),
	}

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	blobFS := afero.NewMemMapFs()
	baseBlobStorage := blob_storage.NewBlobStore(db, blobFS)
	gate := newBlockingGate()
	blobStorage := &gateBlobStorage{BlobStorage: baseBlobStorage, atGate: gate.block}
	metadata, err := newBlobRecoveryMetadata(block, root)
	require.NoError(t, err)
	d := &peerdas{
		beaconConfig:      &cfg,
		state:             state,
		columnStorage:     columnStorage,
		blobStorage:       blobStorage,
		recoverBlobsQueue: make(chan recoverBlobsRequest, 1),
		isRecovering:      make(map[common.Hash]bool),
	}
	require.NoError(t, d.enqueueBlobRecovery(recoverBlobsRequest{slot: slot, blockRoot: root, metadata: metadata}))

	ctx, cancel := context.WithCancel(t.Context())
	workerDone := make(chan struct{})
	go func() {
		d.blobsRecoverWorker(ctx)
		close(workerDone)
	}()
	t.Cleanup(func() {
		select {
		case <-gate.release:
		default:
			close(gate.release)
		}
		cancel()
		<-workerDone
	})
	select {
	case <-gate.entered:
	case <-time.After(30 * time.Second):
		t.Fatal("blob recovery did not reach the pre-write check")
	}

	require.NoError(t, d.PruneBelow(slot+1))
	columnStorage.pruned.Store(true)
	close(gate.release)
	select {
	case <-columnStorage.done:
	case <-time.After(30 * time.Second):
		t.Fatal("blob recovery did not finish its column persistence suffix")
	}
	requireBlobRecoveryReleased(t, d, root)

	freshColumns := blob_storage.NewDataColumnStore(columnFS, &cfg, beaconevents.NewEventEmitter())
	storedColumns, err := freshColumns.GetSavedColumnIndex(t.Context(), slot, root)
	require.NoError(t, err)
	require.Empty(t, storedColumns)
	blobs, found, err := baseBlobStorage.ReadBlobSidecars(t.Context(), slot, root)
	require.NoError(t, err)
	require.True(t, found)
	require.Len(t, blobs, 2)
}

func TestGloasRecoveryPersistsGeneratedCustodyColumnAtOriginalIdentity(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = 1
	cfg.GloasForkEpoch = 2
	cfg.InitializeForkSchedule()
	initTestBeaconConfig(&cfg)
	slot := 2 * cfg.SlotsPerEpoch
	block, root, columns := recoverableGloasColumns(t, &cfg, slot)

	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	nodeDB, err := enode.OpenDB("")
	require.NoError(t, err)
	t.Cleanup(func() { nodeDB.Close() })
	state := peerdasstate.NewPeerDasState(&cfg, &clparams.NetworkConfig{})
	state.SetLocalNodeID(enode.NewLocalNode(nodeDB, key))
	custodyColumns, err := state.GetMyCustodyColumns()
	require.NoError(t, err)
	require.NotEmpty(t, custodyColumns)

	columnFS := afero.NewMemMapFs()
	columnStorage := blob_storage.NewDataColumnStore(columnFS, &cfg, beaconevents.NewEventEmitter())
	seeded := 0
	for index, sidecar := range columns {
		if custodyColumns[uint64(index)] {
			continue
		}
		require.NoError(t, columnStorage.WriteColumnSidecars(t.Context(), root, int64(index), sidecar))
		seeded++
		if seeded == int((cfg.NumberOfColumns+1)/2) {
			break
		}
	}
	require.Equal(t, int((cfg.NumberOfColumns+1)/2), seeded)

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	blobStorage := blob_storage.NewBlobStore(db, afero.NewMemMapFs())
	metadata, err := newBlobRecoveryMetadata(block, root)
	require.NoError(t, err)
	gloasDataCache, err := lru.New[common.Hash, *gloasBlockData]("testGloasData", 1)
	require.NoError(t, err)
	gloasDataCache.Add(root, &gloasBlockData{
		BlobKzgCommitments:      block.GetBlobKzgCommitments(),
		SignedBeaconBlockHeader: block.SignedBeaconBlockHeader(),
	})
	d := &peerdas{
		beaconConfig:      &cfg,
		state:             state,
		columnStorage:     columnStorage,
		blobStorage:       blobStorage,
		recoverBlobsQueue: make(chan recoverBlobsRequest, 1),
		isRecovering:      make(map[common.Hash]bool),
		gloasDataCache:    gloasDataCache,
	}
	require.NoError(t, d.enqueueBlobRecovery(recoverBlobsRequest{slot: slot, blockRoot: root, metadata: metadata}))
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		d.blobsRecoverWorker(ctx)
		close(done)
	}()
	t.Cleanup(func() { cancel(); <-done })

	var stored *cltypes.DataColumnSidecar
	for index := range custodyColumns {
		require.Eventually(t, func() bool {
			fresh := blob_storage.NewDataColumnStore(columnFS, &cfg, beaconevents.NewEventEmitter())
			var readErr error
			stored, readErr = fresh.ReadColumnSidecarByColumnIndex(t.Context(), slot, root, int64(index))
			return readErr == nil
		}, 10*time.Second, 10*time.Millisecond)
		break
	}
	require.Equal(t, clparams.GloasVersion, stored.Version())
	require.Equal(t, slot, stored.Slot)
	require.Equal(t, root, stored.BeaconBlockRoot)
}

func TestDownloadColumnsAndRecoverBlobsAdmitsPartialBlobCount(t *testing.T) {
	ctrl := gomock.NewController(t)
	cfg := clparams.MainnetBeaconConfig
	block := cltypes.NewSignedBeaconBlock(&cfg, clparams.FuluVersion)
	block.Block.Slot = 100
	block.GetBlobKzgCommitments().Append(&cltypes.KZGCommitment{})
	block.GetBlobKzgCommitments().Append(&cltypes.KZGCommitment{})
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)

	columnStorage := blob_storage_mock_services.NewMockDataColumnStorage(ctrl)
	columnStorage.EXPECT().GetSavedColumnIndex(gomock.Any(), block.Block.Slot, root).Return(nil, nil).Times(2)
	blobStorage := blob_storage_mock_services.NewMockBlobStorage(ctrl)
	blobStorage.EXPECT().KzgCommitmentsCount(gomock.Any(), root).Return(uint32(1), nil)
	d := &peerdas{beaconConfig: &cfg, columnStorage: columnStorage, blobStorage: blobStorage}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	require.NoError(t, d.DownloadColumnsAndRecoverBlobs(ctx, []cltypes.ColumnSyncableSignedBlock{block}))
}

func assertDownloadColumnsOverwritesBlobStorage(t *testing.T, initialSidecars func([]*cltypes.BlobSidecar) []*cltypes.BlobSidecar) {
	t.Helper()
	cfg := clparams.MainnetBeaconConfig
	cfg.FuluForkEpoch = 0
	cfg.InitializeForkSchedule()
	initTestBeaconConfig(&cfg)
	block, root, sidecars, columns := recoverableFuluData(t, &cfg)

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	fs := afero.NewMemMapFs()
	storage := blob_storage.NewBlobStore(db, fs)
	require.NoError(t, storage.WriteBlobSidecars(t.Context(), root, initialSidecars(sidecars)))
	notifying := &writeNotifyingBlobStorage{BlobStorage: storage, written: make(chan struct{})}
	columnStorage := blob_storage.NewDataColumnStore(afero.NewMemMapFs(), &cfg, beaconevents.NewEventEmitter())
	for i := range (cfg.NumberOfColumns + 1) / 2 {
		require.NoError(t, columnStorage.WriteColumnSidecars(t.Context(), root, int64(i), columns[i]))
	}

	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	d := &peerdas{
		beaconConfig:      &cfg,
		caplinConfig:      &clparams.CaplinConfig{Retention: archiveBlobsRetention},
		state:             peerdasstate.NewPeerDasState(&cfg, &clparams.NetworkConfig{}),
		columnStorage:     columnStorage,
		blobStorage:       notifying,
		recoverBlobsQueue: make(chan recoverBlobsRequest, 1),
		isRecovering:      make(map[common.Hash]bool),
	}
	go d.blobsRecoverWorker(ctx)

	require.NoError(t, d.DownloadColumnsAndRecoverBlobs(ctx, []cltypes.ColumnSyncableSignedBlock{block}))
	select {
	case <-notifying.written:
	case <-time.After(30 * time.Second):
		t.Fatal("incomplete or invalid blob storage was not overwritten by PeerDAS recovery")
	}

	requireBlobSidecarsStored(t, blob_storage.NewBlobStore(db, fs), block.Block.Slot, root, sidecars)
}

func TestDownloadColumnsAndRecoverBlobsOverwritesPartialBlobStorage(t *testing.T) {
	assertDownloadColumnsOverwritesBlobStorage(t, func(sidecars []*cltypes.BlobSidecar) []*cltypes.BlobSidecar {
		return sidecars[:1]
	})
}

func TestDownloadColumnsAndRecoverBlobsOverwritesInvalidBlobStorageWithExpectedCount(t *testing.T) {
	assertDownloadColumnsOverwritesBlobStorage(t, func(sidecars []*cltypes.BlobSidecar) []*cltypes.BlobSidecar {
		return []*cltypes.BlobSidecar{sidecars[0], sidecars[0]}
	})
}

func TestDownloadColumnsAndRecoverBlobsRetriesTransientInitialRecoveryRead(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.FuluForkEpoch = 0
	cfg.InitializeForkSchedule()
	initTestBeaconConfig(&cfg)
	block, root, sidecars, columns := recoverableFuluData(t, &cfg)

	baseColumnStorage := blob_storage.NewDataColumnStore(afero.NewMemMapFs(), &cfg, beaconevents.NewEventEmitter())
	for i := range (cfg.NumberOfColumns + 1) / 2 {
		require.NoError(t, baseColumnStorage.WriteColumnSidecars(t.Context(), root, int64(i), columns[i]))
	}
	columnStorage := &transientSavedColumnIndexStorage{
		DataColumnStorage: baseColumnStorage,
		failAt:            3,
		failed:            make(chan struct{}),
	}
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	blobFS := afero.NewMemMapFs()
	baseBlobStorage := blob_storage.NewBlobStore(db, blobFS)
	blobStorage := &writeNotifyingBlobStorage{BlobStorage: baseBlobStorage, written: make(chan struct{})}
	d := &peerdas{
		beaconConfig:      &cfg,
		caplinConfig:      &clparams.CaplinConfig{Retention: archiveBlobsRetention},
		state:             peerdasstate.NewPeerDasState(&cfg, &clparams.NetworkConfig{}),
		columnStorage:     columnStorage,
		blobStorage:       blobStorage,
		recoverBlobsQueue: make(chan recoverBlobsRequest, 1),
		isRecovering:      make(map[common.Hash]bool),
	}
	ctx, cancel := context.WithCancel(t.Context())
	workerDone := make(chan struct{})
	go func() {
		d.blobsRecoverWorker(ctx)
		close(workerDone)
	}()
	t.Cleanup(func() {
		cancel()
		<-workerDone
	})

	require.NoError(t, d.DownloadColumnsAndRecoverBlobs(ctx, []cltypes.ColumnSyncableSignedBlock{block}))
	select {
	case <-columnStorage.failed:
	case <-time.After(30 * time.Second):
		t.Fatal("worker did not reach the transient saved-column read failure")
	}
	d.recoveringMutex.Lock()
	_, ownerRetained := d.recoveryRequests[root]
	d.recoveringMutex.Unlock()
	require.True(t, ownerRetained, "transient recovery read must retain exact ownership")

	select {
	case <-blobStorage.written:
	case <-time.After(30 * time.Second):
		t.Fatal("transient saved-column read lost the sole recovery owner")
	}
	require.Eventually(t, func() bool {
		d.recoveringMutex.Lock()
		defer d.recoveringMutex.Unlock()
		_, owned := d.recoveryRequests[root]
		return !owned
	}, 30*time.Second, 10*time.Millisecond)
	fresh := blob_storage.NewBlobStore(db, blobFS)
	stored, found, err := fresh.ReadBlobSidecars(t.Context(), block.Block.Slot, root)
	require.NoError(t, err)
	require.True(t, found)
	require.Len(t, stored, len(sidecars))
}

func TestDownloadColumnsAndRecoverBlobsDoesNotRetryCanceledInitialRecoveryRead(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.FuluForkEpoch = 0
	cfg.InitializeForkSchedule()
	initTestBeaconConfig(&cfg)
	block, root, _, columns := recoverableFuluData(t, &cfg)

	baseColumnStorage := blob_storage.NewDataColumnStore(afero.NewMemMapFs(), &cfg, beaconevents.NewEventEmitter())
	for i := range (cfg.NumberOfColumns + 1) / 2 {
		require.NoError(t, baseColumnStorage.WriteColumnSidecars(t.Context(), root, int64(i), columns[i]))
	}
	ctx, cancel := context.WithCancel(t.Context())
	columnStorage := &transientSavedColumnIndexStorage{
		DataColumnStorage: baseColumnStorage,
		failAt:            3,
		failed:            make(chan struct{}),
		onFail:            cancel,
	}
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	blobStorage := blob_storage.NewBlobStore(db, afero.NewMemMapFs())
	d := &peerdas{
		beaconConfig:      &cfg,
		caplinConfig:      &clparams.CaplinConfig{Retention: archiveBlobsRetention},
		state:             peerdasstate.NewPeerDasState(&cfg, &clparams.NetworkConfig{}),
		columnStorage:     columnStorage,
		blobStorage:       blobStorage,
		recoverBlobsQueue: make(chan recoverBlobsRequest, 1),
		isRecovering:      make(map[common.Hash]bool),
	}
	workerDone := make(chan struct{})
	go func() {
		d.blobsRecoverWorker(ctx)
		close(workerDone)
	}()

	require.NoError(t, d.DownloadColumnsAndRecoverBlobs(ctx, []cltypes.ColumnSyncableSignedBlock{block}))
	select {
	case <-columnStorage.failed:
	case <-time.After(30 * time.Second):
		t.Fatal("worker did not reach the canceled saved-column read")
	}
	select {
	case <-workerDone:
	case <-time.After(30 * time.Second):
		t.Fatal("canceled recovery worker did not stop")
	}
	require.Equal(t, int32(3), columnStorage.calls.Load())
	d.recoveringMutex.Lock()
	_, owned := d.recoveryRequests[root]
	d.recoveringMutex.Unlock()
	require.False(t, owned)
	stored, found, err := blobStorage.ReadBlobSidecars(t.Context(), block.Block.Slot, root)
	require.NoError(t, err)
	require.False(t, found)
	require.Empty(t, stored)
}

func TestDownloadColumnsAndRecoverBlobsRetriesTransientColumnReadWithoutRemoving(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.FuluForkEpoch = 0
	cfg.InitializeForkSchedule()
	initTestBeaconConfig(&cfg)
	block, root, sidecars, columns := recoverableFuluData(t, &cfg)

	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	nodeDB, err := enode.OpenDB("")
	require.NoError(t, err)
	t.Cleanup(func() { nodeDB.Close() })
	state := peerdasstate.NewPeerDasState(&cfg, &clparams.NetworkConfig{})
	state.SetLocalNodeID(enode.NewLocalNode(nodeDB, key))
	custodyColumns, err := state.GetMyCustodyColumns()
	require.NoError(t, err)
	require.NotEmpty(t, custodyColumns)
	var targetColumn uint64
	for column := range custodyColumns {
		targetColumn = column
		break
	}

	columnFS := afero.NewMemMapFs()
	baseColumnStorage := blob_storage.NewDataColumnStore(columnFS, &cfg, beaconevents.NewEventEmitter())
	require.NoError(t, baseColumnStorage.WriteColumnSidecars(t.Context(), root, int64(targetColumn), columns[targetColumn]))
	seeded := 1
	for column, sidecar := range columns {
		if uint64(column) == targetColumn {
			continue
		}
		require.NoError(t, baseColumnStorage.WriteColumnSidecars(t.Context(), root, int64(column), sidecar))
		seeded++
		if seeded == int((cfg.NumberOfColumns+1)/2) {
			break
		}
	}
	require.Equal(t, int((cfg.NumberOfColumns+1)/2), seeded)
	columnStorage := &transientColumnSidecarReadStorage{
		DataColumnStorage: baseColumnStorage,
		columnIndex:       int64(targetColumn),
		readErr:           errors.New("transient column-sidecar read failure"),
		failed:            make(chan struct{}),
	}
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	blobFS := afero.NewMemMapFs()
	baseBlobStorage := blob_storage.NewBlobStore(db, blobFS)
	blobStorage := &writeNotifyingBlobStorage{BlobStorage: baseBlobStorage, written: make(chan struct{})}
	d := &peerdas{
		beaconConfig:      &cfg,
		caplinConfig:      &clparams.CaplinConfig{Retention: archiveBlobsRetention},
		state:             state,
		columnStorage:     columnStorage,
		blobStorage:       blobStorage,
		recoverBlobsQueue: make(chan recoverBlobsRequest, 1),
		isRecovering:      make(map[common.Hash]bool),
	}
	ctx, cancel := context.WithCancel(t.Context())
	workerDone := make(chan struct{})
	go func() {
		d.blobsRecoverWorker(ctx)
		close(workerDone)
	}()
	t.Cleanup(func() {
		cancel()
		<-workerDone
	})

	require.NoError(t, d.DownloadColumnsAndRecoverBlobs(ctx, []cltypes.ColumnSyncableSignedBlock{block}))
	select {
	case <-columnStorage.failed:
	case <-time.After(30 * time.Second):
		t.Fatal("worker did not reach the transient column-sidecar read failure")
	}
	select {
	case <-blobStorage.written:
	case <-time.After(30 * time.Second):
		t.Fatal("transient column-sidecar read lost the sole recovery owner")
	}
	require.Eventually(t, func() bool {
		d.recoveringMutex.Lock()
		defer d.recoveringMutex.Unlock()
		_, owned := d.recoveryRequests[root]
		return !owned
	}, 30*time.Second, 10*time.Millisecond)
	require.Equal(t, int32(2), columnStorage.targetReads.Load())
	require.Zero(t, columnStorage.targetRemoves.Load())
	_, err = baseColumnStorage.ReadColumnSidecarByColumnIndex(t.Context(), block.Block.Slot, root, int64(targetColumn))
	require.NoError(t, err)
	fresh := blob_storage.NewBlobStore(db, blobFS)
	stored, found, err := fresh.ReadBlobSidecars(t.Context(), block.Block.Slot, root)
	require.NoError(t, err)
	require.True(t, found)
	require.Len(t, stored, len(sidecars))
}

func TestDownloadColumnsAndRecoverBlobsRemovesMissingColumnAndReleasesOwner(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.FuluForkEpoch = 0
	cfg.InitializeForkSchedule()
	initTestBeaconConfig(&cfg)
	block, root, _, columns := recoverableFuluData(t, &cfg)

	baseColumnStorage := blob_storage.NewDataColumnStore(afero.NewMemMapFs(), &cfg, beaconevents.NewEventEmitter())
	for column := range (cfg.NumberOfColumns + 1) / 2 {
		require.NoError(t, baseColumnStorage.WriteColumnSidecars(t.Context(), root, int64(column), columns[column]))
	}
	columnStorage := &transientColumnSidecarReadStorage{
		DataColumnStorage: baseColumnStorage,
		columnIndex:       0,
		readErr:           os.ErrNotExist,
		failed:            make(chan struct{}),
	}
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	blobStorage := blob_storage.NewBlobStore(db, afero.NewMemMapFs())
	d := &peerdas{
		beaconConfig:      &cfg,
		caplinConfig:      &clparams.CaplinConfig{Retention: archiveBlobsRetention},
		state:             peerdasstate.NewPeerDasState(&cfg, &clparams.NetworkConfig{}),
		columnStorage:     columnStorage,
		blobStorage:       blobStorage,
		recoverBlobsQueue: make(chan recoverBlobsRequest, 1),
		isRecovering:      make(map[common.Hash]bool),
	}
	ctx, cancel := context.WithCancel(t.Context())
	workerDone := make(chan struct{})
	go func() {
		d.blobsRecoverWorker(ctx)
		close(workerDone)
	}()
	t.Cleanup(func() {
		cancel()
		<-workerDone
	})

	require.NoError(t, d.DownloadColumnsAndRecoverBlobs(ctx, []cltypes.ColumnSyncableSignedBlock{block}))
	select {
	case <-columnStorage.failed:
	case <-time.After(30 * time.Second):
		t.Fatal("worker did not reach the missing column-sidecar read")
	}
	require.Eventually(t, func() bool {
		d.recoveringMutex.Lock()
		_, owned := d.recoveryRequests[root]
		d.recoveringMutex.Unlock()
		return !owned && columnStorage.targetRemoves.Load() == 1
	}, 30*time.Second, 10*time.Millisecond)
	require.Equal(t, int32(1), columnStorage.targetReads.Load())
	_, err := baseColumnStorage.ReadColumnSidecarByColumnIndex(t.Context(), block.Block.Slot, root, 0)
	require.ErrorIs(t, err, os.ErrNotExist)
	saved, err := baseColumnStorage.GetSavedColumnIndex(t.Context(), block.Block.Slot, root)
	require.NoError(t, err)
	require.Len(t, saved, int((cfg.NumberOfColumns+1)/2)-1)
	stored, found, err := blobStorage.ReadBlobSidecars(t.Context(), block.Block.Slot, root)
	require.NoError(t, err)
	require.False(t, found)
	require.Empty(t, stored)
}

func TestDownloadColumnsAndRecoverBlobsDoesNotRetryCanceledColumnRead(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.FuluForkEpoch = 0
	cfg.InitializeForkSchedule()
	initTestBeaconConfig(&cfg)
	block, root, _, columns := recoverableFuluData(t, &cfg)

	baseColumnStorage := blob_storage.NewDataColumnStore(afero.NewMemMapFs(), &cfg, beaconevents.NewEventEmitter())
	for column := range (cfg.NumberOfColumns + 1) / 2 {
		require.NoError(t, baseColumnStorage.WriteColumnSidecars(t.Context(), root, int64(column), columns[column]))
	}
	ctx, cancel := context.WithCancel(t.Context())
	columnStorage := &transientColumnSidecarReadStorage{
		DataColumnStorage: baseColumnStorage,
		columnIndex:       0,
		readErr:           errors.New("transient column-sidecar read failure"),
		onFail:            cancel,
		failed:            make(chan struct{}),
	}
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	blobStorage := blob_storage.NewBlobStore(db, afero.NewMemMapFs())
	d := &peerdas{
		beaconConfig:      &cfg,
		caplinConfig:      &clparams.CaplinConfig{Retention: archiveBlobsRetention},
		state:             peerdasstate.NewPeerDasState(&cfg, &clparams.NetworkConfig{}),
		columnStorage:     columnStorage,
		blobStorage:       blobStorage,
		recoverBlobsQueue: make(chan recoverBlobsRequest, 1),
		isRecovering:      make(map[common.Hash]bool),
	}
	workerDone := make(chan struct{})
	go func() {
		d.blobsRecoverWorker(ctx)
		close(workerDone)
	}()

	require.NoError(t, d.DownloadColumnsAndRecoverBlobs(ctx, []cltypes.ColumnSyncableSignedBlock{block}))
	select {
	case <-columnStorage.failed:
	case <-time.After(30 * time.Second):
		t.Fatal("worker did not reach the canceled column-sidecar read")
	}
	select {
	case <-workerDone:
	case <-time.After(30 * time.Second):
		t.Fatal("worker did not stop after cancellation")
	}
	require.Equal(t, int32(1), columnStorage.targetReads.Load())
	require.Zero(t, columnStorage.targetRemoves.Load())
	d.recoveringMutex.Lock()
	_, owned := d.recoveryRequests[root]
	d.recoveringMutex.Unlock()
	require.False(t, owned)
	d.recoveryRetryMutex.Lock()
	_, delayed := d.recoveryRetries[root]
	d.recoveryRetryMutex.Unlock()
	require.False(t, delayed)
	_, err := baseColumnStorage.ReadColumnSidecarByColumnIndex(t.Context(), block.Block.Slot, root, 0)
	require.NoError(t, err)
	stored, found, err := blobStorage.ReadBlobSidecars(t.Context(), block.Block.Slot, root)
	require.NoError(t, err)
	require.False(t, found)
	require.Empty(t, stored)
}

func TestBlobRecoveryRetriesTransientFinalWrite(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.FuluForkEpoch = 0
	cfg.InitializeForkSchedule()
	initTestBeaconConfig(&cfg)
	block, root, sidecars, columns := recoverableFuluData(t, &cfg)

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	baseBlobStorage := blob_storage.NewBlobStore(db, afero.NewMemMapFs())
	blobStorage := &transientBlobWriteStorage{BlobStorage: baseBlobStorage, succeeded: make(chan struct{})}
	baseColumnStorage := blob_storage.NewDataColumnStore(afero.NewMemMapFs(), &cfg, beaconevents.NewEventEmitter())
	columnStorage := &savedColumnReadCountingStorage{DataColumnStorage: baseColumnStorage}
	for i := range (cfg.NumberOfColumns + 1) / 2 {
		require.NoError(t, columnStorage.WriteColumnSidecars(t.Context(), root, int64(i), columns[i]))
	}

	ctx, cancel := context.WithCancel(t.Context())
	d := &peerdas{
		beaconConfig:      &cfg,
		caplinConfig:      &clparams.CaplinConfig{Retention: archiveBlobsRetention},
		state:             peerdasstate.NewPeerDasState(&cfg, &clparams.NetworkConfig{}),
		columnStorage:     columnStorage,
		blobStorage:       blobStorage,
		recoverBlobsQueue: make(chan recoverBlobsRequest, 1),
		isRecovering:      make(map[common.Hash]bool),
	}
	done := make(chan struct{})
	go func() { d.blobsRecoverWorker(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })

	require.NoError(t, d.DownloadColumnsAndRecoverBlobs(ctx, []cltypes.ColumnSyncableSignedBlock{block}))
	select {
	case <-blobStorage.succeeded:
	case <-time.After(10 * time.Second):
		t.Fatal("transient final write dropped the recovery owner")
	}
	requireBlobRecoveryReleased(t, d, root)
	require.Equal(t, int32(2), blobStorage.calls.Load())
	require.Equal(t, int32(5), columnStorage.reads.Load(), "final-write retry must reuse reconstruction")
	stored, found, err := baseBlobStorage.ReadBlobSidecars(t.Context(), block.Block.Slot, root)
	require.NoError(t, err)
	require.True(t, found)
	require.Len(t, stored, len(sidecars))
}

func TestDownloadColumnsAndRecoverBlobsRetainsAllDelayedRootsAndAdmitsHealthyRoot(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.FuluForkEpoch = 0
	cfg.InitializeForkSchedule()
	initTestBeaconConfig(&cfg)
	block, root, _, columns := recoverableFuluData(t, &cfg)

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	storage := blob_storage.NewBlobStore(db, afero.NewMemMapFs())
	notifying := &writeNotifyingBlobStorage{BlobStorage: storage, written: make(chan struct{})}
	unavailable := &unavailableRootsBlobStorage{
		BlobStorage: notifying,
		roots:       make(map[common.Hash]struct{}),
		started:     make(chan struct{}),
	}
	columnStorage := blob_storage.NewDataColumnStore(afero.NewMemMapFs(), &cfg, beaconevents.NewEventEmitter())
	for i := range (cfg.NumberOfColumns + 1) / 2 {
		require.NoError(t, columnStorage.WriteColumnSidecars(t.Context(), root, int64(i), columns[i]))
	}

	d := &peerdas{
		beaconConfig:      &cfg,
		caplinConfig:      &clparams.CaplinConfig{Retention: archiveBlobsRetention},
		state:             peerdasstate.NewPeerDasState(&cfg, &clparams.NetworkConfig{}),
		columnStorage:     columnStorage,
		blobStorage:       unavailable,
		recoverBlobsQueue: make(chan recoverBlobsRequest, 128),
		isRecovering:      make(map[common.Hash]bool),
	}
	poisonedCount := cap(d.recoverBlobsQueue) + 1
	for i := range poisonedCount {
		poisonedRoot := common.Hash{byte(i + 1), 0xff}
		unavailable.roots[poisonedRoot] = struct{}{}
		d.delayBlobRecovery(recoverBlobsRequest{slot: block.Block.Slot, blockRoot: poisonedRoot})
	}
	require.Len(t, d.recoveryRetries, poisonedCount)
	require.Len(t, d.isRecovering, poisonedCount)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var workers sync.WaitGroup
	for range numOfBlobRecoveryWorkers {
		workers.Go(func() { d.blobsRecoverWorker(ctx) })
	}
	select {
	case <-unavailable.started:
	case <-time.After(3 * time.Second):
		cancel()
		workers.Wait()
		t.Fatal("delayed poison roots were not retried")
	}
	require.NoError(t, d.DownloadColumnsAndRecoverBlobs(t.Context(), []cltypes.ColumnSyncableSignedBlock{block}))
	select {
	case <-notifying.written:
	case <-time.After(10 * time.Second):
		cancel()
		workers.Wait()
		t.Fatal("delayed retries blocked a fresh healthy recovery root")
	}
	require.Positive(t, unavailable.attempts.Load())
	d.recoveringMutex.Lock()
	for poisonedRoot := range unavailable.roots {
		require.Contains(t, d.isRecovering, poisonedRoot)
	}
	d.recoveringMutex.Unlock()
	cancel()
	workers.Wait()
}

func TestBlobsRecoverWorkerStopsWhenDurableCheckIsCanceled(t *testing.T) {
	ctrl := gomock.NewController(t)
	cfg := clparams.MainnetBeaconConfig
	block := cltypes.NewSignedBeaconBlock(&cfg, clparams.FuluVersion)
	block.Block.Slot = 100
	block.GetBlobKzgCommitments().Append(&cltypes.KZGCommitment{})
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)

	readStarted := make(chan struct{})
	postCancelRecovery := make(chan struct{})
	blobStorage := blob_storage_mock_services.NewMockBlobStorage(ctrl)
	blobStorage.EXPECT().KzgCommitmentsCount(gomock.Any(), root).Return(uint32(1), nil)
	blobStorage.EXPECT().ReadBlobSidecars(gomock.Any(), block.Block.Slot, root).DoAndReturn(
		func(ctx context.Context, _ uint64, _ common.Hash) ([]*cltypes.BlobSidecar, bool, error) {
			close(readStarted)
			<-ctx.Done()
			return nil, false, ctx.Err()
		},
	)
	columnStorage := blob_storage_mock_services.NewMockDataColumnStorage(ctrl)
	columnStorage.EXPECT().GetSavedColumnIndex(gomock.Any(), block.Block.Slot, root).DoAndReturn(
		func(context.Context, uint64, common.Hash) ([]uint64, error) {
			close(postCancelRecovery)
			return nil, errors.New("unexpected recovery after cancellation")
		},
	).AnyTimes()

	ctx, cancel := context.WithCancel(t.Context())
	d := &peerdas{
		beaconConfig:      &cfg,
		columnStorage:     columnStorage,
		blobStorage:       blobStorage,
		recoverBlobsQueue: make(chan recoverBlobsRequest, 1),
		isRecovering:      make(map[common.Hash]bool),
	}
	metadata, err := newBlobRecoveryMetadata(block, root)
	require.NoError(t, err)
	d.recoverBlobsQueue <- recoverBlobsRequest{slot: block.Block.Slot, blockRoot: root, metadata: metadata}
	workerDone := make(chan struct{})
	go func() {
		d.blobsRecoverWorker(ctx)
		close(workerDone)
	}()

	<-readStarted
	cancel()
	<-workerDone
	select {
	case <-postCancelRecovery:
		t.Fatal("worker started recovery after its durable check was canceled")
	default:
	}
}

func TestBlobsRecoverWorkerStopsWhenRecoveryContextIsCanceled(t *testing.T) {
	ctrl := gomock.NewController(t)
	cfg := clparams.MainnetBeaconConfig
	root := common.HexToHash("0xcafe")
	ctx, cancel := context.WithCancel(t.Context())
	postCancelColumnRead := make(chan struct{})

	blobStorage := blob_storage_mock_services.NewMockBlobStorage(ctrl)
	blobStorage.EXPECT().KzgCommitmentsCount(gomock.Any(), root).Return(uint32(0), nil)
	columnStorage := blob_storage_mock_services.NewMockDataColumnStorage(ctrl)
	columnStorage.EXPECT().GetSavedColumnIndex(gomock.Any(), uint64(100), root).DoAndReturn(
		func(context.Context, uint64, common.Hash) ([]uint64, error) {
			cancel()
			return make([]uint64, (cfg.NumberOfColumns+1)/2), nil
		},
	)
	columnStorage.EXPECT().ReadColumnSidecarByColumnIndex(gomock.Any(), uint64(100), root, gomock.Any()).DoAndReturn(
		func(context.Context, uint64, common.Hash, int64) (*cltypes.DataColumnSidecar, error) {
			close(postCancelColumnRead)
			return nil, errors.New("unexpected column read after cancellation")
		},
	).AnyTimes()
	columnStorage.EXPECT().RemoveColumnSidecars(gomock.Any(), uint64(100), root, gomock.Any()).Return(nil).AnyTimes()

	d := &peerdas{
		beaconConfig:      &cfg,
		columnStorage:     columnStorage,
		blobStorage:       blobStorage,
		recoverBlobsQueue: make(chan recoverBlobsRequest, 1),
		isRecovering:      make(map[common.Hash]bool),
	}
	d.recoverBlobsQueue <- recoverBlobsRequest{slot: 100, blockRoot: root}
	workerDone := make(chan struct{})
	go func() {
		d.blobsRecoverWorker(ctx)
		close(workerDone)
	}()

	<-workerDone
	select {
	case <-postCancelColumnRead:
		t.Fatal("worker read recovery columns after its context was canceled")
	default:
	}
}

func TestBlobsRecoverWorkerRechecksDurableCompletionBeforeWrite(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.FuluForkEpoch = 0
	cfg.InitializeForkSchedule()
	initTestBeaconConfig(&cfg)
	block, root, sidecars, columns := recoverableFuluData(t, &cfg)
	columnStorage := blob_storage.NewDataColumnStore(afero.NewMemMapFs(), &cfg, beaconevents.NewEventEmitter())
	for i := range (cfg.NumberOfColumns + 1) / 2 {
		require.NoError(t, columnStorage.WriteColumnSidecars(t.Context(), root, int64(i), columns[i]))
	}

	ctrl := gomock.NewController(t)
	ctx, cancel := context.WithCancel(t.Context())
	var countReads atomic.Int32
	blobStorage := blob_storage_mock_services.NewMockBlobStorage(ctrl)
	blobStorage.EXPECT().KzgCommitmentsCount(gomock.Any(), root).DoAndReturn(
		func(context.Context, common.Hash) (uint32, error) {
			if countReads.Add(1) == 1 {
				return 0, nil
			}
			return uint32(len(sidecars)), nil
		},
	).AnyTimes()
	blobStorage.EXPECT().ReadBlobSidecars(gomock.Any(), block.Block.Slot, root).DoAndReturn(
		func(context.Context, uint64, common.Hash) ([]*cltypes.BlobSidecar, bool, error) {
			cancel()
			return sidecars, true, nil
		},
	).AnyTimes()
	overwriteAttempted := make(chan struct{})
	var overwriteOnce sync.Once
	blobStorage.EXPECT().WriteBlobSidecars(gomock.Any(), root, gomock.Any()).DoAndReturn(
		func(context.Context, common.Hash, []*cltypes.BlobSidecar) error {
			overwriteOnce.Do(func() { close(overwriteAttempted) })
			cancel()
			return errors.New("unexpected overwrite of concurrent completion")
		},
	).AnyTimes()

	metadata, err := newBlobRecoveryMetadata(block, root)
	require.NoError(t, err)
	d := &peerdas{
		beaconConfig:      &cfg,
		columnStorage:     columnStorage,
		blobStorage:       blobStorage,
		recoverBlobsQueue: make(chan recoverBlobsRequest, 1),
		isRecovering:      make(map[common.Hash]bool),
	}
	d.recoverBlobsQueue <- recoverBlobsRequest{slot: block.Block.Slot, blockRoot: root, metadata: metadata}
	workerDone := make(chan struct{})
	go func() {
		d.blobsRecoverWorker(ctx)
		close(workerDone)
	}()
	select {
	case <-workerDone:
	case <-time.After(30 * time.Second):
		t.Fatal("blob recovery worker did not finish")
	}
	select {
	case <-overwriteAttempted:
		t.Fatal("worker overwrote blob storage that completed during recovery")
	default:
	}
	require.GreaterOrEqual(t, countReads.Load(), int32(2), "worker must revalidate immediately before writing")
}

func TestMetadataFreeBlobRecoveryRechecksConcurrentCompletionBeforeWrite(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.FuluForkEpoch = 0
	cfg.InitializeForkSchedule()
	initTestBeaconConfig(&cfg)
	block, root, _, columns := recoverableFuluData(t, &cfg)
	columnStorage := blob_storage.NewDataColumnStore(afero.NewMemMapFs(), &cfg, beaconevents.NewEventEmitter())
	for i := range (cfg.NumberOfColumns + 1) / 2 {
		require.NoError(t, columnStorage.WriteColumnSidecars(t.Context(), root, int64(i), columns[i]))
	}

	ctrl := gomock.NewController(t)
	ctx, cancel := context.WithCancel(t.Context())
	var countReads atomic.Int32
	blobStorage := blob_storage_mock_services.NewMockBlobStorage(ctrl)
	blobStorage.EXPECT().KzgCommitmentsCount(gomock.Any(), root).DoAndReturn(
		func(context.Context, common.Hash) (uint32, error) {
			if countReads.Add(1) == 1 {
				return 0, nil
			}
			cancel()
			return 1, nil
		},
	).AnyTimes()
	overwriteAttempted := make(chan struct{})
	var overwriteOnce sync.Once
	blobStorage.EXPECT().WriteBlobSidecars(gomock.Any(), root, gomock.Any()).DoAndReturn(
		func(context.Context, common.Hash, []*cltypes.BlobSidecar) error {
			overwriteOnce.Do(func() { close(overwriteAttempted) })
			return errors.New("unexpected metadata-free overwrite")
		},
	).AnyTimes()
	d := &peerdas{
		beaconConfig:      &cfg,
		columnStorage:     columnStorage,
		blobStorage:       blobStorage,
		recoverBlobsQueue: make(chan recoverBlobsRequest, 1),
		isRecovering:      make(map[common.Hash]bool),
	}
	require.NoError(t, d.enqueueBlobRecovery(recoverBlobsRequest{slot: block.Block.Slot, blockRoot: root}))
	d.blobsRecoverWorker(ctx)

	select {
	case <-overwriteAttempted:
		t.Fatal("metadata-free recovery overwrote concurrent durable data")
	default:
	}
	require.GreaterOrEqual(t, countReads.Load(), int32(2))
}

func TestBlobsRecoverWorkerContinuesAfterTransientAdmissionValidation(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.FuluForkEpoch = 0
	cfg.InitializeForkSchedule()
	initTestBeaconConfig(&cfg)
	block, root, sidecars, columns := recoverableFuluData(t, &cfg)
	columnStorage := blob_storage.NewDataColumnStore(afero.NewMemMapFs(), &cfg, beaconevents.NewEventEmitter())
	for i := range (cfg.NumberOfColumns + 1) / 2 {
		require.NoError(t, columnStorage.WriteColumnSidecars(t.Context(), root, int64(i), columns[i]))
	}

	ctrl := gomock.NewController(t)
	ctx, cancel := context.WithCancel(t.Context())
	blobStorage := blob_storage_mock_services.NewMockBlobStorage(ctrl)
	blobStorage.EXPECT().KzgCommitmentsCount(gomock.Any(), root).DoAndReturn(
		func(context.Context, common.Hash) (uint32, error) {
			return uint32(len(sidecars)), nil
		},
	).AnyTimes()
	var durableReads atomic.Int32
	blobStorage.EXPECT().ReadBlobSidecars(gomock.Any(), block.Block.Slot, root).DoAndReturn(
		func(context.Context, uint64, common.Hash) ([]*cltypes.BlobSidecar, bool, error) {
			if durableReads.Add(1) == 1 {
				return nil, false, errors.New("transient admission read failure")
			}
			return nil, false, nil
		},
	).AnyTimes()
	writeAttempted := make(chan struct{})
	var writeOnce sync.Once
	blobStorage.EXPECT().WriteBlobSidecars(gomock.Any(), root, gomock.Any()).DoAndReturn(
		func(context.Context, common.Hash, []*cltypes.BlobSidecar) error {
			writeOnce.Do(func() { close(writeAttempted) })
			cancel()
			return errors.New("stop after observing recovery write")
		},
	).AnyTimes()

	metadata, err := newBlobRecoveryMetadata(block, root)
	require.NoError(t, err)
	d := &peerdas{
		beaconConfig:      &cfg,
		state:             peerdasstate.NewPeerDasState(&cfg, &clparams.NetworkConfig{}),
		columnStorage:     columnStorage,
		blobStorage:       blobStorage,
		recoverBlobsQueue: make(chan recoverBlobsRequest, 2),
		isRecovering:      make(map[common.Hash]bool),
	}
	d.recoverBlobsQueue <- recoverBlobsRequest{slot: block.Block.Slot, blockRoot: root, metadata: metadata}
	workerDone := make(chan struct{})
	go func() {
		d.blobsRecoverWorker(ctx)
		close(workerDone)
	}()
	select {
	case <-workerDone:
	case <-time.After(30 * time.Second):
		t.Fatal("blob recovery worker did not release capacity")
	}
	select {
	case <-writeAttempted:
	default:
		t.Fatal("transient admission validation dropped the only recovery owner")
	}
	require.Equal(t, int32(3), durableReads.Load(), "worker must revalidate after the delay and at the write boundary")
}

func TestBlobsRecoverWorkerRetriesTransientPrewriteValidation(t *testing.T) {
	assertBlobsRecoverWorkerPrewriteUnavailable(t, false)
}

func TestBlobsRecoverWorkerPacesPersistentPrewriteUnavailableUntilCancellation(t *testing.T) {
	assertBlobsRecoverWorkerPrewriteUnavailable(t, true)
}

func TestBlobsRecoverWorkersDoNotStarveHealthyRootBehindPersistentUnavailable(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.FuluForkEpoch = 0
	cfg.InitializeForkSchedule()
	initTestBeaconConfig(&cfg)
	block, _, sidecars, columns := recoverableFuluData(t, &cfg)
	existingColumns := make([]uint64, (cfg.NumberOfColumns+1)/2)
	encodedColumns := make([][]byte, len(existingColumns))
	for i := range existingColumns {
		existingColumns[i] = uint64(i)
		encoded, err := columns[i].EncodeSSZ(nil)
		require.NoError(t, err)
		encodedColumns[i] = encoded
	}

	headers := make(map[common.Hash]cltypes.BeaconBlockHeader, numOfBlobRecoveryWorkers+1)
	rootWithProposer := func(proposerIndex uint64) common.Hash {
		header := *block.SignedBeaconBlockHeader().Header
		header.ProposerIndex = proposerIndex
		root, err := header.HashSSZ()
		require.NoError(t, err)
		headers[root] = header
		return root
	}

	ctrl := gomock.NewController(t)
	columnStorage := blob_storage_mock_services.NewMockDataColumnStorage(ctrl)
	columnStorage.EXPECT().GetSavedColumnIndex(gomock.Any(), block.Block.Slot, gomock.Any()).Return(existingColumns, nil).AnyTimes()
	columnStorage.EXPECT().WriteColumnSidecarsBatch(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	columnStorage.EXPECT().ReadColumnSidecarByColumnIndex(gomock.Any(), block.Block.Slot, gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, _ uint64, root common.Hash, columnIndex int64) (*cltypes.DataColumnSidecar, error) {
			column := cltypes.NewDataColumnSidecarWithVersion(clparams.FuluVersion)
			if err := column.DecodeSSZ(encodedColumns[columnIndex], int(clparams.FuluVersion)); err != nil {
				return nil, err
			}
			*column.SignedBlockHeader.Header = headers[root]
			return column, nil
		},
	).AnyTimes()

	poisonedRoots := make(map[common.Hash]bool, numOfBlobRecoveryWorkers)
	requests := make([]recoverBlobsRequest, 0, numOfBlobRecoveryWorkers+1)
	baseMetadata, err := newBlobRecoveryMetadata(block, common.Hash{})
	require.NoError(t, err)
	for i := range numOfBlobRecoveryWorkers {
		root := rootWithProposer(uint64(i + 1))
		poisonedRoots[root] = true
		metadata := *baseMetadata
		metadata.blockRoot = root
		requests = append(requests, recoverBlobsRequest{slot: block.Block.Slot, blockRoot: root, metadata: &metadata})
	}
	healthyRoot := rootWithProposer(uint64(numOfBlobRecoveryWorkers + 1))
	healthyMetadata := *baseMetadata
	healthyMetadata.blockRoot = healthyRoot
	healthyRequest := recoverBlobsRequest{slot: block.Block.Slot, blockRoot: healthyRoot, metadata: &healthyMetadata}

	blobStorage := blob_storage_mock_services.NewMockBlobStorage(ctrl)
	var storageMutex sync.Mutex
	countReads := make(map[common.Hash]int)
	blobStorage.EXPECT().KzgCommitmentsCount(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, root common.Hash) (uint32, error) {
			storageMutex.Lock()
			defer storageMutex.Unlock()
			countReads[root]++
			if countReads[root] == 1 {
				return 0, nil
			}
			return uint32(len(sidecars)), nil
		},
	).AnyTimes()
	allPoisonedObserved := make(chan struct{})
	poisonedSeen := make(map[common.Hash]bool, numOfBlobRecoveryWorkers)
	blobStorage.EXPECT().ReadBlobSidecars(gomock.Any(), block.Block.Slot, gomock.Any()).DoAndReturn(
		func(_ context.Context, _ uint64, root common.Hash) ([]*cltypes.BlobSidecar, bool, error) {
			if poisonedRoots[root] {
				storageMutex.Lock()
				if !poisonedSeen[root] {
					poisonedSeen[root] = true
					if len(poisonedSeen) == numOfBlobRecoveryWorkers {
						close(allPoisonedObserved)
					}
				}
				storageMutex.Unlock()
				return nil, false, errors.New("persistent storage outage")
			}
			return nil, false, nil
		},
	).AnyTimes()
	healthyWritten := make(chan struct{})
	poisonedWrite := make(chan struct{})
	var healthyWriteOnce sync.Once
	var poisonedWriteOnce sync.Once
	blobStorage.EXPECT().WriteBlobSidecars(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, root common.Hash, _ []*cltypes.BlobSidecar) error {
			if poisonedRoots[root] {
				poisonedWriteOnce.Do(func() { close(poisonedWrite) })
			} else if root == healthyRoot {
				healthyWriteOnce.Do(func() { close(healthyWritten) })
			}
			return errors.New("stop after observing recovery write")
		},
	).AnyTimes()

	ctx, cancel := context.WithCancel(t.Context())
	d := &peerdas{
		beaconConfig:      &cfg,
		state:             peerdasstate.NewPeerDasState(&cfg, &clparams.NetworkConfig{}),
		columnStorage:     columnStorage,
		blobStorage:       blobStorage,
		recoverBlobsQueue: make(chan recoverBlobsRequest, 16),
		isRecovering:      make(map[common.Hash]bool),
	}
	for _, request := range requests {
		d.recoverBlobsQueue <- request
	}
	workersDone := make(chan struct{})
	var workers sync.WaitGroup
	for range numOfBlobRecoveryWorkers {
		workers.Go(func() { d.blobsRecoverWorker(ctx) })
	}
	go func() {
		workers.Wait()
		close(workersDone)
	}()
	select {
	case <-allPoisonedObserved:
	case <-time.After(30 * time.Second):
		cancel()
		<-workersDone
		t.Fatal("not every recovery worker reached persistent unavailable storage")
	}
	d.recoverBlobsQueue <- healthyRequest
	select {
	case <-healthyWritten:
	case <-time.After(10 * time.Second):
		cancel()
		<-workersDone
		t.Fatal("persistent unavailable roots starved a healthy recovery root")
	}
	select {
	case <-poisonedWrite:
		t.Fatal("persistent unavailable storage was overwritten")
	default:
	}
	cancel()
	select {
	case <-workersDone:
	case <-time.After(30 * time.Second):
		t.Fatal("recovery workers did not drain after cancellation")
	}
	d.recoveringMutex.Lock()
	require.Empty(t, d.isRecovering)
	d.recoveringMutex.Unlock()
	d.recoveryRetryMutex.Lock()
	require.Empty(t, d.recoveryRetries)
	d.recoveryRetryMutex.Unlock()
	d.recoveringMutex.Lock()
	require.Empty(t, d.recoveryResults)
	require.Zero(t, d.recoveryResultBytes)
	d.recoveringMutex.Unlock()
}

func TestEnqueueBlobRecoveryDeduplicatesOwnedRoot(t *testing.T) {
	d := &peerdas{
		recoverBlobsQueue: make(chan recoverBlobsRequest, 2),
		isRecovering:      make(map[common.Hash]bool),
	}
	request := recoverBlobsRequest{blockRoot: common.Hash{1}}
	require.NoError(t, d.enqueueBlobRecovery(request))
	require.NoError(t, d.enqueueBlobRecovery(request))
	require.Len(t, d.recoverBlobsQueue, 1)
	require.Len(t, d.isRecovering, 1)

	queued := <-d.recoverBlobsQueue
	_, generation, ok := d.claimBlobRecovery(queued)
	require.True(t, ok)
	_, _, ok = d.claimBlobRecovery(queued)
	require.False(t, ok)
	d.releaseBlobRecovery(queued.blockRoot, generation)
	require.Empty(t, d.isRecovering)
}

func TestEnqueueBlobRecoveryPreservesOwnershipAtCapacity(t *testing.T) {
	d := &peerdas{
		recoverBlobsQueue: make(chan recoverBlobsRequest, 2),
		isRecovering:      make(map[common.Hash]bool),
	}
	first := recoverBlobsRequest{blockRoot: common.Hash{1}}
	second := recoverBlobsRequest{blockRoot: common.Hash{2}}
	third := recoverBlobsRequest{blockRoot: common.Hash{3}}
	require.NoError(t, d.enqueueBlobRecovery(first))
	require.NoError(t, d.enqueueBlobRecovery(second))
	require.NoError(t, d.enqueueBlobRecovery(third))
	require.Len(t, d.recoverBlobsQueue, 2)
	require.Len(t, d.isRecovering, 3)
	require.Contains(t, d.recoveryRetries, third.blockRoot)

	queued := <-d.recoverBlobsQueue
	_, generation, ok := d.claimBlobRecovery(queued)
	require.True(t, ok)
	d.releaseBlobRecovery(queued.blockRoot, generation)
	d.recoveryRetries[third.blockRoot].notBefore = time.Now()
	d.recoveryPreferRetry = true
	retry, ok := d.nextBlobRecoveryRequest(t.Context())
	require.True(t, ok)
	require.Equal(t, third.blockRoot, retry.blockRoot)
	require.Len(t, d.recoverBlobsQueue, 1)
	require.Len(t, d.isRecovering, 2)
}

func TestNextBlobRecoveryRequestAlternatesReadyQueueAndRetry(t *testing.T) {
	d := &peerdas{
		recoverBlobsQueue: make(chan recoverBlobsRequest, 1),
		isRecovering:      make(map[common.Hash]bool),
	}
	queued := recoverBlobsRequest{blockRoot: common.Hash{1}}
	delayed := recoverBlobsRequest{blockRoot: common.Hash{2}}
	d.recoverBlobsQueue <- queued
	require.True(t, d.delayBlobRecovery(delayed))
	d.recoveryRetryMutex.Lock()
	d.recoveryRetries[delayed.blockRoot].notBefore = time.Now().Add(-time.Second)
	heap.Fix(&d.recoveryRetryQueue, d.recoveryRetries[delayed.blockRoot].heapIndex)
	d.recoveryRetryMutex.Unlock()

	first, ok := d.nextBlobRecoveryRequest(t.Context())
	require.True(t, ok)
	require.Equal(t, queued.blockRoot, first.blockRoot)
	second, ok := d.nextBlobRecoveryRequest(t.Context())
	require.True(t, ok)
	require.Equal(t, delayed.blockRoot, second.blockRoot)
}

func makeDelayedBlobRecoveriesOverdue(d *peerdas) {
	d.recoveryRetryMutex.Lock()
	defer d.recoveryRetryMutex.Unlock()
	for _, delayed := range d.recoveryRetries {
		delayed.notBefore = time.Now().Add(-time.Second)
	}
	heap.Init(&d.recoveryRetryQueue)
}

func TestNextBlobRecoveryRequestGloballyPacesDelayedRetries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := &peerdas{recoverBlobsQueue: make(chan recoverBlobsRequest, 1)}
		const retries = 9
		for i := range retries {
			request := recoverBlobsRequest{slot: uint64(i + 1), blockRoot: common.Hash{byte(i + 1)}}
			require.True(t, d.delayBlobRecovery(request))
		}
		makeDelayedBlobRecoveriesOverdue(d)

		started := time.Now()
		for range retries {
			_, ok := d.nextBlobRecoveryRequest(t.Context())
			require.True(t, ok)
		}
		require.GreaterOrEqual(t, time.Since(started), blobRecoveryValidationRetryInterval-10*time.Millisecond)
		require.Len(t, d.isRecovering, retries)
		require.Empty(t, d.recoveryRetries)

		typeOfPeerDas := reflect.TypeFor[peerdas]()
		heapField, hasHeap := typeOfPeerDas.FieldByName("recoveryRetryQueue")
		_, hasLinearOrder := typeOfPeerDas.FieldByName("recoveryRetryOrder")
		require.True(t, hasHeap)
		require.True(t, reflect.PointerTo(heapField.Type).Implements(reflect.TypeFor[heap.Interface]()))
		require.False(t, hasLinearOrder)
	})
}

func TestBlobRecoveryMetadataUpgradeRepairsInvalidEqualCountStorage(t *testing.T) {
	for _, lifecycle := range []string{"queued", "active", "delayed"} {
		t.Run(lifecycle, func(t *testing.T) {
			cfg := clparams.MainnetBeaconConfig
			cfg.FuluForkEpoch = 0
			cfg.InitializeForkSchedule()
			initTestBeaconConfig(&cfg)
			block, root, sidecars, columns := recoverableFuluData(t, &cfg)
			columnStorage := blob_storage.NewDataColumnStore(afero.NewMemMapFs(), &cfg, beaconevents.NewEventEmitter())
			for i := range (cfg.NumberOfColumns + 1) / 2 {
				require.NoError(t, columnStorage.WriteColumnSidecars(t.Context(), root, int64(i), columns[i]))
			}

			ctrl := gomock.NewController(t)
			firstCountStarted := make(chan struct{})
			releaseFirstCount := make(chan struct{})
			var countCalls atomic.Int32
			blobStorage := blob_storage_mock_services.NewMockBlobStorage(ctrl)
			blobStorage.EXPECT().KzgCommitmentsCount(gomock.Any(), root).DoAndReturn(
				func(context.Context, common.Hash) (uint32, error) {
					if lifecycle == "active" && countCalls.Add(1) == 1 {
						close(firstCountStarted)
						<-releaseFirstCount
					}
					return uint32(len(sidecars)), nil
				},
			).AnyTimes()
			blobStorage.EXPECT().ReadBlobSidecars(gomock.Any(), block.Block.Slot, root).Return(nil, false, nil).AnyTimes()
			written := make(chan struct{})
			var writeOnce sync.Once
			ctx, cancel := context.WithCancel(t.Context())
			blobStorage.EXPECT().WriteBlobSidecars(gomock.Any(), root, gomock.Any()).DoAndReturn(
				func(context.Context, common.Hash, []*cltypes.BlobSidecar) error {
					writeOnce.Do(func() { close(written) })
					cancel()
					return errors.New("stop after metadata repair")
				},
			).AnyTimes()
			metadata, err := newBlobRecoveryMetadata(block, root)
			require.NoError(t, err)
			d := &peerdas{
				beaconConfig:      &cfg,
				state:             peerdasstate.NewPeerDasState(&cfg, &clparams.NetworkConfig{}),
				columnStorage:     columnStorage,
				blobStorage:       blobStorage,
				recoverBlobsQueue: make(chan recoverBlobsRequest, 2),
				isRecovering:      make(map[common.Hash]bool),
			}
			nilRequest := recoverBlobsRequest{slot: block.Block.Slot, blockRoot: root}
			strongRequest := recoverBlobsRequest{slot: block.Block.Slot, blockRoot: root, metadata: metadata}
			switch lifecycle {
			case "queued":
				require.NoError(t, d.enqueueBlobRecovery(nilRequest))
				require.NoError(t, d.enqueueBlobRecovery(strongRequest))
			case "delayed":
				d.delayBlobRecovery(nilRequest)
				require.NoError(t, d.enqueueBlobRecovery(strongRequest))
			case "active":
				require.NoError(t, d.enqueueBlobRecovery(nilRequest))
			}

			workerDone := make(chan struct{})
			go func() {
				d.blobsRecoverWorker(ctx)
				close(workerDone)
			}()
			if lifecycle == "active" {
				select {
				case <-firstCountStarted:
				case <-time.After(10 * time.Second):
					cancel()
					<-workerDone
					t.Fatal("metadata-free recovery did not become active")
				}
				require.NoError(t, d.enqueueBlobRecovery(strongRequest))
				close(releaseFirstCount)
			}
			select {
			case <-written:
			case <-time.After(30 * time.Second):
				cancel()
				<-workerDone
				t.Fatal("stronger metadata did not retain recovery ownership")
			}
			cancel()
			<-workerDone
		})
	}
}

func TestBlobRecoveryResultCacheEnforcesByteCapacity(t *testing.T) {
	d := &peerdas{}
	firstRoot := common.Hash{1}
	secondRoot := common.Hash{2}
	require.True(t, d.cacheBlobRecoveryResult(firstRoot, &blobRecoveryResult{encodedBytes: maxBlobRecoveryResultBytes - 1}))
	require.True(t, d.cacheBlobRecoveryResult(secondRoot, &blobRecoveryResult{encodedBytes: 2}))
	require.NotContains(t, d.recoveryResults, firstRoot)
	require.Contains(t, d.recoveryResults, secondRoot)
	require.Equal(t, 2, d.recoveryResultBytes)
	require.False(t, d.cacheBlobRecoveryResult(common.Hash{3}, &blobRecoveryResult{encodedBytes: maxBlobRecoveryResultBytes + 1}))
}

func TestBlobRecoveryResultCacheUsesEncodedProtocolBoundary(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.BlobSchedule = []clparams.BlobParameters{{Epoch: 1, MaxBlobsPerBlock: 48}}
	require.EqualValues(t, 48, cfg.MaxBlobsPerBlockUpperBound())

	resultForBlobs := func(count int) *blobRecoveryResult {
		matrix := make([][]cltypes.MatrixEntry, count)
		for i := range count {
			matrix[i] = make([]cltypes.MatrixEntry, 128)
		}
		return newBlobRecoveryResult(nil, false, nil, nil, nil, matrix, uint64(count), 0)
	}

	d := &peerdas{recoverBlobsQueue: make(chan recoverBlobsRequest, 1)}
	fortyOne := resultForBlobs(41)
	fortyTwo := resultForBlobs(42)
	require.LessOrEqual(t, fortyOne.encodedBytes, maxBlobRecoveryResultBytes)
	require.Greater(t, fortyTwo.encodedBytes, maxBlobRecoveryResultBytes)
	require.True(t, d.cacheBlobRecoveryResult(common.Hash{41}, fortyOne))
	require.False(t, d.cacheBlobRecoveryResult(common.Hash{42}, fortyTwo))
}

func TestBlobRecoveryResultCacheEvictionPreservesExactRetryOwnership(t *testing.T) {
	resultForBlobs := func(count int) *blobRecoveryResult {
		matrix := make([][]cltypes.MatrixEntry, count)
		for i := range count {
			matrix[i] = make([]cltypes.MatrixEntry, 128)
		}
		return newBlobRecoveryResult(nil, false, nil, nil, nil, matrix, uint64(count), 0)
	}

	d := &peerdas{recoverBlobsQueue: make(chan recoverBlobsRequest, 1)}
	first := recoverBlobsRequest{slot: 1, blockRoot: common.Hash{1}}
	second := recoverBlobsRequest{slot: 2, blockRoot: common.Hash{2}}
	firstResult := resultForBlobs(21)
	secondResult := resultForBlobs(21)
	require.Less(t, firstResult.encodedBytes, maxBlobRecoveryResultBytes)
	require.Less(t, secondResult.encodedBytes, maxBlobRecoveryResultBytes)
	require.Greater(t, firstResult.encodedBytes+secondResult.encodedBytes, maxBlobRecoveryResultBytes)
	require.True(t, d.delayBlobRecovery(first))
	require.True(t, d.delayBlobRecovery(second))
	require.True(t, d.cacheBlobRecoveryResult(first.blockRoot, firstResult))
	require.True(t, d.cacheBlobRecoveryResult(second.blockRoot, secondResult))
	require.NotContains(t, d.recoveryResults, first.blockRoot)
	require.Contains(t, d.recoveryResults, second.blockRoot)
	require.Contains(t, d.recoveryRetries, first.blockRoot)
	require.Contains(t, d.recoveryRetries, second.blockRoot)
	require.Contains(t, d.isRecovering, first.blockRoot)
	require.Contains(t, d.isRecovering, second.blockRoot)
	require.LessOrEqual(t, d.recoveryResultBytes, maxBlobRecoveryResultBytes)
}

func TestBlobsRecoverWorkerClearsQueuedOwnershipOnShutdown(t *testing.T) {
	ctrl := gomock.NewController(t)
	blobStorage := blob_storage_mock_services.NewMockBlobStorage(ctrl)
	blobStorage.EXPECT().KzgCommitmentsCount(gomock.Any(), gomock.Any()).Return(uint32(1), nil).AnyTimes()
	d := &peerdas{
		blobStorage:       blobStorage,
		recoverBlobsQueue: make(chan recoverBlobsRequest, 2),
		isRecovering:      make(map[common.Hash]bool),
	}
	require.NoError(t, d.enqueueBlobRecovery(recoverBlobsRequest{blockRoot: common.Hash{1}}))
	require.NoError(t, d.enqueueBlobRecovery(recoverBlobsRequest{blockRoot: common.Hash{2}}))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	d.blobsRecoverWorker(ctx)

	require.Empty(t, d.isRecovering)
	require.Empty(t, d.recoveryRequests)
	require.Empty(t, d.recoveryGenerations)
	require.Empty(t, d.recoveryRetries)
	require.Empty(t, d.recoveryRetryQueue)
	require.Empty(t, d.recoverySlots)
	require.Empty(t, d.recoverySlotQueue)
}

func assertBlobsRecoverWorkerPrewriteUnavailable(t *testing.T, persistent bool) {
	t.Helper()
	cfg := clparams.MainnetBeaconConfig
	cfg.FuluForkEpoch = 0
	cfg.InitializeForkSchedule()
	initTestBeaconConfig(&cfg)
	block, root, sidecars, columns := recoverableFuluData(t, &cfg)
	baseColumnStorage := blob_storage.NewDataColumnStore(afero.NewMemMapFs(), &cfg, beaconevents.NewEventEmitter())
	columnStorage := &savedColumnReadCountingStorage{DataColumnStorage: baseColumnStorage}
	for i := range (cfg.NumberOfColumns + 1) / 2 {
		require.NoError(t, columnStorage.WriteColumnSidecars(t.Context(), root, int64(i), columns[i]))
	}

	ctrl := gomock.NewController(t)
	ctx, cancel := context.WithCancel(t.Context())
	blobStorage := blob_storage_mock_services.NewMockBlobStorage(ctrl)
	var countReads atomic.Int32
	blobStorage.EXPECT().KzgCommitmentsCount(gomock.Any(), root).DoAndReturn(
		func(context.Context, common.Hash) (uint32, error) {
			if countReads.Add(1) == 1 {
				return 0, nil
			}
			return uint32(len(sidecars)), nil
		},
	).AnyTimes()
	var durableReads atomic.Int32
	blobStorage.EXPECT().ReadBlobSidecars(gomock.Any(), block.Block.Slot, root).DoAndReturn(
		func(context.Context, uint64, common.Hash) ([]*cltypes.BlobSidecar, bool, error) {
			read := durableReads.Add(1)
			if persistent || read == 1 {
				if persistent && read == 2 {
					cancel()
				}
				return nil, false, errors.New("prewrite storage unavailable")
			}
			return nil, false, nil
		},
	).AnyTimes()
	writeAttempted := make(chan struct{})
	var writeOnce sync.Once
	blobStorage.EXPECT().WriteBlobSidecars(gomock.Any(), root, gomock.Any()).DoAndReturn(
		func(context.Context, common.Hash, []*cltypes.BlobSidecar) error {
			writeOnce.Do(func() { close(writeAttempted) })
			cancel()
			return errors.New("stop after observing recovery write")
		},
	).AnyTimes()

	metadata, err := newBlobRecoveryMetadata(block, root)
	require.NoError(t, err)
	d := &peerdas{
		beaconConfig:      &cfg,
		state:             peerdasstate.NewPeerDasState(&cfg, &clparams.NetworkConfig{}),
		columnStorage:     columnStorage,
		blobStorage:       blobStorage,
		recoverBlobsQueue: make(chan recoverBlobsRequest, 2),
		isRecovering:      make(map[common.Hash]bool),
	}
	d.recoverBlobsQueue <- recoverBlobsRequest{slot: block.Block.Slot, blockRoot: root, metadata: metadata}
	workerDone := make(chan struct{})
	go func() {
		d.blobsRecoverWorker(ctx)
		close(workerDone)
	}()
	select {
	case <-workerDone:
	case <-time.After(30 * time.Second):
		t.Fatal("blob recovery worker did not stop")
	}
	expectedReads, expectedColumnReads := int32(3), int32(2)
	if persistent {
		expectedReads, expectedColumnReads = 2, 1
	}
	require.Equal(t, expectedReads, durableReads.Load(), "prewrite validation must be paced and retain ownership")
	require.Equal(t, expectedColumnReads, columnStorage.reads.Load(), "prewrite retry must reuse the completed reconstruction")
	select {
	case <-writeAttempted:
		require.False(t, persistent, "persistent unavailable storage must not be overwritten")
	default:
		require.True(t, persistent, "finite transient outage dropped the recovery owner")
	}
}

func TestRecoverBlobsRequestDoesNotRetainFullBlock(t *testing.T) {
	blockType := reflect.TypeFor[cltypes.ColumnSyncableSignedBlock]()
	requestType := reflect.TypeFor[recoverBlobsRequest]()
	for field := range requestType.Fields() {
		require.NotEqual(t, blockType, field.Type, "recovery queue must not retain a full block")
	}
}

func TestDownloadRequestDoesNotRetainFullBlock(t *testing.T) {
	blockType := reflect.TypeFor[cltypes.ColumnSyncableSignedBlock]()
	requestType := reflect.TypeFor[downloadRequest]()
	for field := range requestType.Fields() {
		fieldType := field.Type
		if fieldType.Kind() == reflect.Map {
			require.NotEqual(t, blockType, fieldType.Elem(), "column download lifecycle must not retain full blocks")
		}
	}
}

func TestDownloadColumnsHashesBlockOncePerLifecycle(t *testing.T) {
	ctrl := gomock.NewController(t)
	cfg := clparams.MainnetBeaconConfig
	block := cltypes.NewSignedBeaconBlock(&cfg, clparams.FuluVersion)
	block.Block.Slot = 100
	block.GetBlobKzgCommitments().Append(&cltypes.KZGCommitment{})
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	counted := &blockHashCountingBlock{ColumnSyncableSignedBlock: block}

	columnStorage := blob_storage_mock_services.NewMockDataColumnStorage(ctrl)
	columnStorage.EXPECT().GetSavedColumnIndex(gomock.Any(), block.Block.Slot, root).Return(nil, nil).Times(2)
	blobStorage := blob_storage_mock_services.NewMockBlobStorage(ctrl)
	blobStorage.EXPECT().KzgCommitmentsCount(gomock.Any(), root).Return(uint32(0), nil)
	d := &peerdas{beaconConfig: &cfg, columnStorage: columnStorage, blobStorage: blobStorage}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	require.NoError(t, d.DownloadColumnsAndRecoverBlobs(ctx, []cltypes.ColumnSyncableSignedBlock{counted}))
	require.Equal(t, int32(1), counted.calls.Load(), "block root must be reused across the download lifecycle")
}

func TestBlobRecoveryMetadataIsCompactImmutableAcrossBlockSchemas(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	tests := []struct {
		name    string
		version clparams.StateVersion
		block   func() cltypes.ColumnSyncableSignedBlock
	}{
		{name: "fulu block", version: clparams.FuluVersion, block: func() cltypes.ColumnSyncableSignedBlock {
			return cltypes.NewSignedBeaconBlock(&cfg, clparams.FuluVersion)
		}},
		{name: "fulu blinded block", version: clparams.FuluVersion, block: func() cltypes.ColumnSyncableSignedBlock {
			return cltypes.NewSignedBlindedBeaconBlock(&cfg, clparams.FuluVersion)
		}},
		{name: "gloas block", version: clparams.GloasVersion, block: func() cltypes.ColumnSyncableSignedBlock {
			return cltypes.NewSignedBeaconBlock(&cfg, clparams.GloasVersion)
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			block := test.block()
			commitment := cltypes.KZGCommitment{1}
			block.GetBlobKzgCommitments().Append(&commitment)
			root, err := block.BlockHashSSZ()
			require.NoError(t, err)

			metadata, err := newBlobRecoveryMetadata(block, root)
			require.NoError(t, err)
			commitment[0] = 2

			require.Equal(t, common.Hash(root), metadata.blockRoot)
			require.Equal(t, block.GetSlot(), metadata.slot)
			require.Equal(t, test.version, metadata.version)
			require.Equal(t, byte(1), metadata.commitments[0][0], "metadata must own its copied commitment")
		})
	}
}

func TestBlobRecoveryMetadataRejectsWrongBlockSignature(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.FuluForkEpoch = 0
	cfg.InitializeForkSchedule()
	initTestBeaconConfig(&cfg)
	block, root, sidecars, _ := recoverableFuluData(t, &cfg)
	sidecars[0].SignedBlockHeader.Signature[0] = 1
	metadata, err := newBlobRecoveryMetadata(block, root)
	require.NoError(t, err)

	ctrl := gomock.NewController(t)
	blobStorage := blob_storage_mock_services.NewMockBlobStorage(ctrl)
	blobStorage.EXPECT().ReadBlobSidecars(gomock.Any(), block.Block.Slot, root).Return(sidecars, true, nil)
	d := &peerdas{blobStorage: blobStorage}

	require.Equal(t, blobRecoveryInvalid, d.validateStoredBlobRecoveryMetadata(t.Context(), metadata, uint32(len(sidecars))))
}

func TestIsExpectedColumnDownloadMiss(t *testing.T) {
	require.False(t, isExpectedColumnDownloadMiss(nil))
	require.True(t, isExpectedColumnDownloadMiss(&httpreqresp.PeerResponseError{
		Code: httpreqresp.ResponseCodeResourceUnavailable,
	}))
	require.True(t, isExpectedColumnDownloadMiss(fmt.Errorf("column miss: %w", &httpreqresp.PeerResponseError{
		Code: httpreqresp.ResponseCodeResourceUnavailable,
	})))
	require.False(t, isExpectedColumnDownloadMiss(&httpreqresp.PeerResponseError{
		Code:    httpreqresp.ResponseCodeServerError,
		Message: "broken",
	}))
	require.False(t, isExpectedColumnDownloadMiss(&httpreqresp.HTTPError{
		StatusCode: 400,
		Body:       "Read Code: EOF",
	}))
	require.False(t, isExpectedColumnDownloadMiss(errors.New("peer error code: 2 (server error). Error message: broken")))
}

func TestResolveColumnSidecarSlotAndRoot(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = 1
	cfg.GloasForkEpoch = 2
	cfg.InitializeForkSchedule()
	initTestBeaconConfig(&cfg)
	d := &peerdas{beaconConfig: &cfg}
	spe := cfg.SlotsPerEpoch

	t.Run("rejects Gloas schema carrying a pre-Gloas slot", func(t *testing.T) {
		// A peer selects the Gloas decode schema (no SignedBlockHeader) via the
		// response fork-digest, then claims slot 0, which maps to a pre-Gloas
		// fork. The pre-Gloas branch must not dereference the absent header.
		sidecar := cltypes.NewDataColumnSidecarWithVersion(clparams.GloasVersion)
		sidecar.Slot = 0
		require.Nil(t, sidecar.SignedBlockHeader)
		_, _, ok := d.resolveColumnSidecarSlotAndRoot(sidecar)
		require.False(t, ok)
	})

	t.Run("rejects pre-Gloas schema with nil signed block header", func(t *testing.T) {
		sidecar := cltypes.NewDataColumnSidecarWithVersion(clparams.FuluVersion)
		sidecar.SignedBlockHeader = nil
		_, _, ok := d.resolveColumnSidecarSlotAndRoot(sidecar)
		require.False(t, ok)
	})

	t.Run("accepts a consistent Fulu sidecar", func(t *testing.T) {
		sidecar := cltypes.NewDataColumnSidecarWithVersion(clparams.FuluVersion)
		require.NotNil(t, sidecar.SignedBlockHeader)
		sidecar.SignedBlockHeader.Header.Slot = spe // epoch 1 => Fulu
		slot, blockRoot, ok := d.resolveColumnSidecarSlotAndRoot(sidecar)
		require.True(t, ok)
		require.Equal(t, spe, slot)
		want, err := sidecar.SignedBlockHeader.Header.HashSSZ()
		require.NoError(t, err)
		require.Equal(t, common.Hash(want), blockRoot)
	})

	t.Run("accepts a consistent Gloas sidecar", func(t *testing.T) {
		sidecar := cltypes.NewDataColumnSidecarWithVersion(clparams.GloasVersion)
		sidecar.Slot = 2 * spe // epoch 2 => Gloas
		sidecar.BeaconBlockRoot = common.HexToHash("0xabc")
		slot, blockRoot, ok := d.resolveColumnSidecarSlotAndRoot(sidecar)
		require.True(t, ok)
		require.Equal(t, 2*spe, slot)
		require.Equal(t, common.HexToHash("0xabc"), blockRoot)
	})
}

type recoveredColumnsPublish struct {
	ctx      context.Context
	sidecars []*cltypes.DataColumnSidecar
}

type failingColumnWrites struct {
	blob_storage.DataColumnStorage
}

func (failingColumnWrites) WriteColumnSidecars(context.Context, common.Hash, int64, *cltypes.DataColumnSidecar) error {
	return errors.New("column write failed")
}

func (failingColumnWrites) WriteColumnSidecarsBatch(context.Context, common.Hash, []*cltypes.DataColumnSidecar) error {
	return errColumnBatchFailed
}

var (
	errColumnBatchFailed  = errors.New("column batch write failed")
	errColumnSingleFailed = errors.New("column single write failed")
)

type failingColumnBatch struct {
	blob_storage.DataColumnStorage
	keep       int
	failSingle map[uint64]bool
	singles    atomic.Int32
}

func (s *failingColumnBatch) WriteColumnSidecarsBatch(ctx context.Context, blockRoot common.Hash, sidecars []*cltypes.DataColumnSidecar) error {
	if err := s.DataColumnStorage.WriteColumnSidecarsBatch(ctx, blockRoot, sidecars[:min(s.keep, len(sidecars))]); err != nil {
		return err
	}
	return errColumnBatchFailed
}

func (s *failingColumnBatch) WriteColumnSidecars(ctx context.Context, blockRoot common.Hash, columnIndex int64, sidecar *cltypes.DataColumnSidecar) error {
	s.singles.Add(1)
	if s.failSingle[uint64(columnIndex)] {
		return errColumnSingleFailed
	}
	return s.DataColumnStorage.WriteColumnSidecars(ctx, blockRoot, columnIndex, sidecar)
}

// recoveryTestSlot is the last slot of the first column bucket, so PruneBelow(recoveryTestSlot+1) drops the bucket.
const recoveryTestSlot = uint64(9_999)

type recoveryOptions struct {
	caplinConfig *clparams.CaplinConfig
	supernode    bool
	// blobs is the blob count of the block; zero means two.
	blobs int
	// unscheduled leaves the recovery to the test: the helper starts the worker but enqueues no request.
	unscheduled bool
	// instrument runs before the worker starts and may wrap the storages of r.d.
	instrument func(r *recoveryRun)
}

type recoveryRun struct {
	d          *peerdas
	block      *cltypes.SignedBeaconBlock
	root       common.Hash
	metadata   *blobRecoveryMetadata
	blobs      []*cltypes.BlobSidecar
	columns    []*cltypes.DataColumnSidecar
	stored     map[uint64]bool
	published  <-chan recoveredColumnsPublish
	stopWorker context.CancelFunc
}

func (r *recoveryRun) unstoredColumns() []*cltypes.DataColumnSidecar {
	return slices.DeleteFunc(slices.Clone(r.columns), func(sidecar *cltypes.DataColumnSidecar) bool { return r.stored[sidecar.Index] })
}

// startRecoveryWithPublisher stores half of a Fulu block's columns and runs a blob recovery worker whose column
// publisher blocks until the test ends. The stored columns are all outside custody, except on a supernode, which stores
// the first half.
func startRecoveryWithPublisher(t *testing.T, opts recoveryOptions) *recoveryRun {
	t.Helper()
	cfg := clparams.MainnetBeaconConfig
	cfg.FuluForkEpoch = 0
	cfg.InitializeForkSchedule()
	initTestBeaconConfig(&cfg)
	block, root, blobs, columns := recoverableFuluDataWithBlobs(t, &cfg, recoveryTestSlot, common.Hash{}, cmp.Or(opts.blobs, 2))

	d := newELBlobsTestPeerDas(t, &cfg, opts.caplinConfig)
	if opts.supernode {
		d.state.SetCustodyGroupCount(cfg.NumberOfCustodyGroups, func() uint64 { return 0 })
		require.True(t, d.state.IsSupernode())
	}
	custodyColumns, err := d.state.GetMyCustodyColumns()
	require.NoError(t, err)

	stored := make(map[uint64]bool)
	for index, sidecar := range columns {
		if (!opts.supernode && custodyColumns[uint64(index)]) || len(stored) == int((cfg.NumberOfColumns+1)/2) {
			continue
		}
		require.NoError(t, d.columnStorage.WriteColumnSidecars(t.Context(), root, int64(index), sidecar))
		stored[uint64(index)] = true
	}
	metadata, err := newBlobRecoveryMetadata(block, root)
	require.NoError(t, err)
	d.blobStorage = blob_storage.NewBlobStore(mdbxtest.NewTestDB(t, dbcfg.ChainDB), afero.NewMemMapFs())
	d.recoverBlobsQueue = make(chan recoverBlobsRequest, 1)
	d.isRecovering = make(map[common.Hash]bool)
	calls := make(chan recoveredColumnsPublish, 1)
	unblock := make(chan struct{})
	d.SetColumnPublisher(func(ctx context.Context, sidecars []*cltypes.DataColumnSidecar) {
		select {
		case calls <- recoveredColumnsPublish{ctx: ctx, sidecars: sidecars}:
			<-unblock
		case <-unblock:
		}
	})
	r := &recoveryRun{d: d, block: block, root: root, metadata: metadata, blobs: blobs, columns: columns, stored: stored, published: calls}
	if opts.instrument != nil {
		opts.instrument(r)
	}
	if !opts.unscheduled {
		require.NoError(t, d.enqueueBlobRecovery(recoverBlobsRequest{slot: recoveryTestSlot, blockRoot: root, metadata: metadata}))
	}

	ctx, cancel := context.WithCancel(t.Context())
	r.stopWorker = cancel
	done := make(chan struct{})
	go func() {
		d.blobsRecoverWorker(ctx)
		close(done)
	}()
	t.Cleanup(func() { close(unblock); cancel(); <-done })
	return r
}

func (r *recoveryRun) requireBlobsRecovered(t *testing.T) {
	t.Helper()
	requireBlobSidecarsStored(t, r.d.blobStorage, recoveryTestSlot, r.root, r.blobs)
}

func (r *recoveryRun) requireNoBlobSidecars(t *testing.T) {
	t.Helper()
	_, found, err := r.d.blobStorage.ReadBlobSidecars(t.Context(), recoveryTestSlot, r.root)
	require.NoError(t, err)
	require.False(t, found)
}

func requireBlobSidecarsStored(t *testing.T, storage blob_storage.BlobStorage, slot uint64, root common.Hash, want []*cltypes.BlobSidecar) {
	t.Helper()
	stored, found, err := storage.ReadBlobSidecars(t.Context(), slot, root)
	require.NoError(t, err)
	require.True(t, found)
	require.Len(t, stored, len(want))
	require.NoError(t, blob_storage.VerifyBlobSidecars(stored, clparams.FuluVersion, nil))
	for i := range stored {
		require.Equal(t, uint64(i), stored[i].Index)
		require.Equal(t, want[i].KzgCommitment, stored[i].KzgCommitment)
	}
}

func requireBlobRecoveryReleased(t *testing.T, d *peerdas, root common.Hash) {
	t.Helper()
	require.Eventually(t, func() bool {
		d.recoveringMutex.Lock()
		defer d.recoveringMutex.Unlock()
		_, owned := d.isRecovering[root]
		return !owned
	}, 30*time.Second, 10*time.Millisecond, "the worker did not release the recovery owner")
}

func receiveRecoveredColumnsPublish(t *testing.T, published <-chan recoveredColumnsPublish) recoveredColumnsPublish {
	t.Helper()
	select {
	case call := <-published:
		return call
	case <-time.After(30 * time.Second):
		t.Fatal("recovered columns were not published")
		return recoveredColumnsPublish{}
	}
}

func publishedColumnIndices(sidecars []*cltypes.DataColumnSidecar) []uint64 {
	indices := make([]uint64, 0, len(sidecars))
	for _, sidecar := range sidecars {
		indices = append(indices, sidecar.Index)
	}
	return indices
}

// An archive node subscribes to every column subnet, so it publishes every column that recovery reconstructs. The
// publish runs on a context bounded in time and detached from the worker, and does not hold up the worker.
func TestBlobRecoveryPublishesReconstructedColumnsOnSubscribedSubnets(t *testing.T) {
	r := startRecoveryWithPublisher(t, recoveryOptions{caplinConfig: &clparams.CaplinConfig{Retention: archiveBlobsRetention}})

	call := receiveRecoveredColumnsPublish(t, r.published)

	var reconstructed []uint64
	for index := range r.d.beaconConfig.NumberOfColumns {
		if !r.stored[index] {
			reconstructed = append(reconstructed, index)
		}
	}
	require.ElementsMatch(t, reconstructed, publishedColumnIndices(call.sidecars))
	for _, sidecar := range call.sidecars {
		require.True(t, VerifyDataColumnSidecarKZGProofs(sidecar))
	}
	requireBlobRecoveryReleased(t, r.d, r.root)
	_, bounded := call.ctx.Deadline()
	require.True(t, bounded)
	r.stopWorker()
	require.NoError(t, call.ctx.Err())
}

// A node that subscribes only to its custody subnets publishes only its custody columns.
func TestBlobRecoveryPublishesOnlyColumnsOnSubscribedSubnets(t *testing.T) {
	r := startRecoveryWithPublisher(t, recoveryOptions{caplinConfig: &clparams.CaplinConfig{}})

	call := receiveRecoveredColumnsPublish(t, r.published)

	custodyColumns, err := r.d.state.GetMyCustodyColumns()
	require.NoError(t, err)
	var custody []uint64
	for index := range custodyColumns {
		custody = append(custody, index)
	}
	require.ElementsMatch(t, custody, publishedColumnIndices(call.sidecars))
}

// A custody column that recovery fails to write is not published, so it is not marked seen and a gossip copy can
// still store it.
func TestBlobRecoveryDoesNotPublishCustodyColumnsItFailedToWrite(t *testing.T) {
	r := startRecoveryWithPublisher(t, recoveryOptions{
		caplinConfig: &clparams.CaplinConfig{Retention: archiveBlobsRetention},
		instrument:   func(r *recoveryRun) { r.d.columnStorage = failingColumnWrites{r.d.columnStorage} },
	})

	call := receiveRecoveredColumnsPublish(t, r.published)

	custodyColumns, err := r.d.state.GetMyCustodyColumns()
	require.NoError(t, err)
	var reconstructedOutsideCustody []uint64
	for index := range r.d.beaconConfig.NumberOfColumns {
		if !r.stored[index] && !custodyColumns[index] {
			reconstructedOutsideCustody = append(reconstructedOutsideCustody, index)
		}
	}
	require.ElementsMatch(t, reconstructedOutsideCustody, publishedColumnIndices(call.sidecars))
}

func drainColumnEvents(events <-chan *beaconevents.EventStream) []uint64 {
	var indices []uint64
	for {
		select {
		case event := <-events:
			indices = append(indices, event.Data.(*beaconevents.DataColumnSidecarData).Index)
		default:
			return indices
		}
	}
}

func TestBlobRecoveryWritesColumnsOneAtATimeAfterAFailedBatch(t *testing.T) {
	r := startRecoveryWithPublisher(t, recoveryOptions{
		caplinConfig: &clparams.CaplinConfig{},
		supernode:    true,
		instrument:   func(r *recoveryRun) { r.d.columnStorage = &failingColumnBatch{DataColumnStorage: r.d.columnStorage} },
	})

	call := receiveRecoveredColumnsPublish(t, r.published)

	requireBlobRecoveryReleased(t, r.d, r.root)
	missing := publishedColumnIndices(r.unstoredColumns())
	require.ElementsMatch(t, missing, publishedColumnIndices(call.sidecars))
	saved, err := r.d.columnStorage.GetSavedColumnIndex(t.Context(), recoveryTestSlot, r.root)
	require.NoError(t, err)
	require.Subset(t, saved, missing)
}

func TestBlobRecoveryKeepsTheColumnsABatchStoredBeforeItFailed(t *testing.T) {
	events := make(chan *beaconevents.EventStream, 1024)
	var columns *failingColumnBatch
	r := startRecoveryWithPublisher(t, recoveryOptions{
		caplinConfig: &clparams.CaplinConfig{},
		supernode:    true,
		instrument: func(r *recoveryRun) {
			emitter := beaconevents.NewEventEmitter()
			subscription := emitter.Operation().Subscribe(events)
			t.Cleanup(subscription.Unsubscribe)
			store := blob_storage.NewDataColumnStore(afero.NewMemMapFs(), r.d.beaconConfig, emitter)
			for index := range r.stored {
				require.NoError(t, store.WriteColumnSidecars(t.Context(), r.root, int64(index), r.columns[index]))
			}
			drainColumnEvents(events)
			columns = &failingColumnBatch{DataColumnStorage: store, keep: 3}
			r.d.columnStorage = columns
		},
	})

	call := receiveRecoveredColumnsPublish(t, r.published)

	requireBlobRecoveryReleased(t, r.d, r.root)
	missing := publishedColumnIndices(r.unstoredColumns())
	require.ElementsMatch(t, missing, publishedColumnIndices(call.sidecars))
	saved, err := r.d.columnStorage.GetSavedColumnIndex(t.Context(), recoveryTestSlot, r.root)
	require.NoError(t, err)
	require.Subset(t, saved, missing)
	require.ElementsMatch(t, missing, drainColumnEvents(events))
	require.Equal(t, int32(len(missing)), columns.singles.Load())
}

func TestBlobRecoveryPublishesOnlyTheColumnsItStoredAfterAFailedBatch(t *testing.T) {
	var unwritable uint64
	r := startRecoveryWithPublisher(t, recoveryOptions{
		caplinConfig: &clparams.CaplinConfig{},
		supernode:    true,
		instrument: func(r *recoveryRun) {
			unwritable = r.unstoredColumns()[0].Index
			r.d.columnStorage = &failingColumnBatch{DataColumnStorage: r.d.columnStorage, failSingle: map[uint64]bool{unwritable: true}}
		},
	})

	call := receiveRecoveredColumnsPublish(t, r.published)

	requireBlobRecoveryReleased(t, r.d, r.root)
	want := slices.DeleteFunc(publishedColumnIndices(r.unstoredColumns()), func(index uint64) bool { return index == unwritable })
	require.ElementsMatch(t, want, publishedColumnIndices(call.sidecars))
	saved, err := r.d.columnStorage.GetSavedColumnIndex(t.Context(), recoveryTestSlot, r.root)
	require.NoError(t, err)
	require.NotContains(t, saved, unwritable)
	require.Len(t, saved, int(r.d.beaconConfig.NumberOfColumns)-1)
}

func writeThreeColumnsAfterAFailedBatch(t *testing.T, failSingle map[uint64]bool) (map[uint64]bool, error) {
	cfg := clparams.MainnetBeaconConfig
	initTestBeaconConfig(&cfg)
	store := blob_storage.NewDataColumnStore(afero.NewMemMapFs(), &cfg, beaconevents.NewEventEmitter())
	d := &peerdas{columnStorage: &failingColumnBatch{DataColumnStorage: store, failSingle: failSingle}}
	sidecars := make([]*cltypes.DataColumnSidecar, 3)
	for i := range sidecars {
		sidecars[i] = cltypes.NewDataColumnSidecarWithVersion(clparams.FuluVersion)
		sidecars[i].Index = uint64(i)
		sidecars[i].SignedBlockHeader.Header.Slot = recoveryTestSlot
	}
	return d.writeColumnSidecarsBatched(t.Context(), recoveryTestSlot, common.Hash{1}, sidecars)
}

func TestWriteColumnSidecarsBatchedJoinsTheBatchAndTheSingleError(t *testing.T) {
	failed, err := writeThreeColumnsAfterAFailedBatch(t, map[uint64]bool{1: true})

	require.True(t, failed[1])
	require.ErrorIs(t, err, errColumnBatchFailed)
	require.ErrorIs(t, err, errColumnSingleFailed)
}

func capturePeerDasLogs(run func()) []*log.Record {
	records := make(chan *log.Record, 64)
	previous := log.Root().GetHandler()
	defer log.Root().SetHandler(previous)
	log.Root().SetHandler(log.FilterHandler(func(r *log.Record) bool { return strings.HasPrefix(r.Msg, "[peerdas]") }, log.ChannelHandler(records)))
	run()
	captured := make([]*log.Record, len(records))
	for i := range captured {
		captured[i] = <-records
	}
	return captured
}

func logContextValue(record *log.Record, key string) any {
	for i := 0; i+1 < len(record.Ctx); i += 2 {
		if record.Ctx[i] == key {
			return record.Ctx[i+1]
		}
	}
	return nil
}

func TestWriteColumnSidecarsBatchedLogsTheBatchErrorAfterASuccessfulFallback(t *testing.T) {
	write := func(failSingle map[uint64]bool) []*log.Record {
		return capturePeerDasLogs(func() { _, _ = writeThreeColumnsAfterAFailedBatch(t, failSingle) })
	}

	t.Run("every single write succeeds", func(t *testing.T) {
		records := write(nil)

		require.Len(t, records, 1)
		require.Equal(t, log.LvlWarn, records[0].Lvl)
		require.Equal(t, errColumnBatchFailed, logContextValue(records[0], "err"))
	})

	t.Run("a single write fails", func(t *testing.T) {
		require.Empty(t, write(map[uint64]bool{1: true}))
	})
}

// countingColumnStorage counts the column writes made through it.
type countingColumnStorage struct {
	blob_storage.DataColumnStorage
	writes  atomic.Int32
	batches atomic.Int32
}

func (s *countingColumnStorage) WriteColumnSidecars(ctx context.Context, blockRoot common.Hash, columnIndex int64, sidecar *cltypes.DataColumnSidecar) error {
	s.writes.Add(1)
	return s.DataColumnStorage.WriteColumnSidecars(ctx, blockRoot, columnIndex, sidecar)
}

func (s *countingColumnStorage) WriteColumnSidecarsBatch(ctx context.Context, blockRoot common.Hash, sidecars []*cltypes.DataColumnSidecar) error {
	s.writes.Add(int32(len(sidecars)))
	s.batches.Add(1)
	return s.DataColumnStorage.WriteColumnSidecarsBatch(ctx, blockRoot, sidecars)
}

func (r *recoveryRun) countColumnWrites() *countingColumnStorage {
	columns := &countingColumnStorage{DataColumnStorage: r.d.columnStorage}
	r.d.columnStorage = columns
	return columns
}

type lateColumns struct {
	late    []*cltypes.DataColumnSidecar
	lateErr error
}

// storeLateColumns stores late at the pre-write check, so a read of the stored columns moved before the matrix step
// misses them. It must run before countColumnWrites, so the worker's write counter does not see them.
func (r *recoveryRun) storeLateColumns(late []*cltypes.DataColumnSidecar) *lateColumns {
	stored := &lateColumns{late: late}
	columns := r.d.columnStorage
	r.d.blobStorage = &gateBlobStorage{BlobStorage: r.d.blobStorage, atGate: func(ctx context.Context) error {
		for _, sidecar := range late {
			if err := columns.WriteColumnSidecars(ctx, r.root, int64(sidecar.Index), sidecar); err != nil {
				stored.lateErr = err
			}
		}
		return nil
	}}
	return stored
}

// Columns that gossip stores during the matrix step are neither written nor published by the worker. The test stores
// them at the pre-write check.
func TestBlobRecoverySkipsColumnsStoredDuringMatrixRecovery(t *testing.T) {
	var late *lateColumns
	var columns *countingColumnStorage
	r := startRecoveryWithPublisher(t, recoveryOptions{
		caplinConfig: &clparams.CaplinConfig{},
		supernode:    true,
		instrument: func(r *recoveryRun) {
			late = r.storeLateColumns(r.unstoredColumns())
			columns = r.countColumnWrites()
		},
	})

	requireBlobRecoveryReleased(t, r.d, r.root)

	require.NoError(t, late.lateErr)
	r.requireBlobsRecovered(t)
	require.Zero(t, columns.writes.Load(), "column writes by the worker")
	require.Never(t, func() bool { return len(r.published) > 0 }, 100*time.Millisecond, 10*time.Millisecond, "published columns")
}

// failFirstBlobWriteStorage runs onFail and fails the first blob write.
type failFirstBlobWriteStorage struct {
	blob_storage.BlobStorage
	onFail func()
	writes atomic.Int32
}

func (s *failFirstBlobWriteStorage) WriteBlobSidecars(ctx context.Context, blockRoot common.Hash, sidecars []*cltypes.BlobSidecar) error {
	if s.writes.Add(1) == 1 {
		s.onFail()
		return errors.New("transient blob write failure")
	}
	return s.BlobStorage.WriteBlobSidecars(ctx, blockRoot, sidecars)
}

// sendSavedColumns sends the column indices stored for r's block.
func (r *recoveryRun) sendSavedColumns(t *testing.T, saved chan<- []uint64) func() {
	return func() {
		indices, _ := r.d.columnStorage.GetSavedColumnIndex(t.Context(), recoveryTestSlot, r.root)
		saved <- indices
	}
}

// The columns are what makes the data available, so they are stored before the blob sidecars are written, and a failed
// blob write is retried without them.
func TestBlobRecoveryStoresColumnsBeforeWritingBlobSidecars(t *testing.T) {
	var blobs *failFirstBlobWriteStorage
	saved := make(chan []uint64, 1)
	r := startRecoveryWithPublisher(t, recoveryOptions{
		caplinConfig: &clparams.CaplinConfig{},
		supernode:    true,
		instrument: func(r *recoveryRun) {
			blobs = &failFirstBlobWriteStorage{BlobStorage: r.d.blobStorage, onFail: r.sendSavedColumns(t, saved)}
			r.d.blobStorage = blobs
		},
	})

	select {
	case savedAtFirstBlobWrite := <-saved:
		require.Len(t, savedAtFirstBlobWrite, int(r.d.beaconConfig.NumberOfColumns))
	case <-time.After(30 * time.Second):
		t.Fatal("blob recovery did not write the blob sidecars")
	}

	requireBlobRecoveryReleased(t, r.d, r.root)
	require.Equal(t, int32(2), blobs.writes.Load())
	r.requireBlobsRecovered(t)
}

// dropCachedResultStorage drops the cached recovery result once the worker has tried to write the blob sidecars, as a
// cache eviction or a restart would before the retry.
type dropCachedResultStorage struct {
	blob_storage.BlobStorage
	d      *peerdas
	root   common.Hash
	writes atomic.Int32
}

func (s *dropCachedResultStorage) WriteBlobSidecars(ctx context.Context, blockRoot common.Hash, sidecars []*cltypes.BlobSidecar) error {
	s.writes.Add(1)
	return s.BlobStorage.WriteBlobSidecars(ctx, blockRoot, sidecars)
}

func (s *dropCachedResultStorage) KzgCommitmentsCount(ctx context.Context, blockRoot common.Hash) (uint32, error) {
	if s.writes.Load() > 0 {
		s.d.removeBlobRecoveryResult(s.root)
	}
	return s.BlobStorage.KzgCommitmentsCount(ctx, blockRoot)
}

// The columns outside the custody of an archive node that is not a supernode are the recovery inputs. They stay until
// the blob sidecars are written, so a retry that finds no cached result still recovers the blobs.
func TestBlobRecoveryKeepsRecoveryInputsUntilBlobSidecarsAreWritten(t *testing.T) {
	saved := make(chan []uint64, 1)
	r := startRecoveryWithPublisher(t, recoveryOptions{
		caplinConfig: &clparams.CaplinConfig{Retention: archiveBlobsRetention},
		instrument: func(r *recoveryRun) {
			firstWrite := &failFirstBlobWriteStorage{BlobStorage: r.d.blobStorage, onFail: r.sendSavedColumns(t, saved)}
			r.d.blobStorage = &dropCachedResultStorage{BlobStorage: firstWrite, d: r.d, root: r.root}
		},
	})

	var savedAtFirstBlobWrite []uint64
	select {
	case savedAtFirstBlobWrite = <-saved:
	case <-time.After(30 * time.Second):
		t.Fatal("blob recovery did not write the blob sidecars")
	}
	requireBlobRecoveryReleased(t, r.d, r.root)

	r.requireBlobsRecovered(t)
	custody, err := r.d.state.GetMyCustodyColumns()
	require.NoError(t, err)
	savedAfterRecovery, err := r.d.columnStorage.GetSavedColumnIndex(t.Context(), recoveryTestSlot, r.root)
	require.NoError(t, err)
	require.ElementsMatch(t, slices.Collect(maps.Keys(custody)), savedAfterRecovery)
	require.Subset(t, savedAtFirstBlobWrite, slices.Collect(maps.Keys(r.stored)))
}

// A retry after an unavailable pre-write check completes the cached result, and the cache releases exactly the bytes
// it counted for it.
func TestBlobRecoveryResultCacheIsEmptyAfterPrewriteRetry(t *testing.T) {
	r := startRecoveryWithPublisher(t, recoveryOptions{
		caplinConfig: &clparams.CaplinConfig{},
		instrument: func(r *recoveryRun) {
			r.d.blobStorage = &gateBlobStorage{BlobStorage: r.d.blobStorage, atGate: func(context.Context) error {
				return errors.New("blob storage unavailable")
			}}
		},
	})

	requireBlobRecoveryReleased(t, r.d, r.root)

	r.requireBlobsRecovered(t)
	r.d.recoveringMutex.Lock()
	defer r.d.recoveringMutex.Unlock()
	require.Empty(t, r.d.recoveryResults)
	require.Zero(t, r.d.recoveryResultBytes)
}

// A worker that cannot read its custody columns writes none of the reconstructed columns, so the retry after a failed
// blob write writes them.
func TestBlobRecoveryRetriesColumnsWhenCustodyReadFailed(t *testing.T) {
	r := startRecoveryWithPublisher(t, recoveryOptions{
		caplinConfig: &clparams.CaplinConfig{},
		supernode:    true,
		instrument: func(r *recoveryRun) {
			healthy := r.d.state
			unreadable := peerdasstate.NewPeerDasState(r.d.beaconConfig, &clparams.NetworkConfig{})
			unreadable.SetLocalNodeID(newCgcTestLocalNode(t))
			unreadable.SetCustodyGroupCount(r.d.beaconConfig.NumberOfCustodyGroups+1, func() uint64 { return 0 })
			_, err := unreadable.GetMyCustodyColumns()
			require.Error(t, err)
			r.d.blobStorage = &failFirstBlobWriteStorage{
				BlobStorage: &gateBlobStorage{BlobStorage: r.d.blobStorage, atGate: func(context.Context) error {
					r.d.state = unreadable
					return nil
				}},
				onFail: func() { r.d.state = healthy },
			}
		},
	})

	requireBlobRecoveryReleased(t, r.d, r.root)

	r.requireBlobsRecovered(t)
	saved, err := r.d.columnStorage.GetSavedColumnIndex(t.Context(), recoveryTestSlot, r.root)
	require.NoError(t, err)
	require.Len(t, saved, int(r.d.beaconConfig.NumberOfColumns))
}

// Columns whose write failed are not marked as stored, so the retry after a failed blob write writes them.
func TestBlobRecoveryRetriesColumnsWhoseWriteFailed(t *testing.T) {
	r := startRecoveryWithPublisher(t, recoveryOptions{
		caplinConfig: &clparams.CaplinConfig{},
		supernode:    true,
		instrument: func(r *recoveryRun) {
			healthy := r.d.columnStorage
			r.d.columnStorage = failingColumnWrites{healthy}
			r.d.blobStorage = &failFirstBlobWriteStorage{
				BlobStorage: r.d.blobStorage,
				onFail:      func() { r.d.columnStorage = healthy },
			}
		},
	})

	requireBlobRecoveryReleased(t, r.d, r.root)

	r.requireBlobsRecovered(t)
	saved, err := r.d.columnStorage.GetSavedColumnIndex(t.Context(), recoveryTestSlot, r.root)
	require.NoError(t, err)
	require.Len(t, saved, int(r.d.beaconConfig.NumberOfColumns))
}

type removalRecordingColumnStorage struct {
	blob_storage.DataColumnStorage
	removed [][]int64
}

func (s *removalRecordingColumnStorage) RemoveColumnSidecars(ctx context.Context, slot uint64, blockRoot common.Hash, columnIndices ...int64) error {
	s.removed = append(s.removed, slices.Clone(columnIndices))
	return s.DataColumnStorage.RemoveColumnSidecars(ctx, slot, blockRoot, columnIndices...)
}

// The column phase runs twice when its writes fail and the blob write fails, and each non-custody column is still
// removed once.
func TestBlobRecoveryRemovesEachNonCustodyColumnOnceAfterARetry(t *testing.T) {
	var columns *removalRecordingColumnStorage
	r := startRecoveryWithPublisher(t, recoveryOptions{
		caplinConfig: &clparams.CaplinConfig{Retention: archiveBlobsRetention},
		instrument: func(r *recoveryRun) {
			healthy := r.d.columnStorage
			columns = &removalRecordingColumnStorage{DataColumnStorage: failingColumnWrites{healthy}}
			r.d.columnStorage = columns
			r.d.blobStorage = &failFirstBlobWriteStorage{
				BlobStorage: r.d.blobStorage,
				onFail:      func() { columns.DataColumnStorage = healthy },
			}
		},
	})

	requireBlobRecoveryReleased(t, r.d, r.root)

	r.requireBlobsRecovered(t)
	require.Len(t, columns.removed, 1)
	nonCustody := make([]int64, 0, len(r.stored))
	for index := range r.stored {
		nonCustody = append(nonCustody, int64(index))
	}
	require.ElementsMatch(t, nonCustody, columns.removed[0])
}

// A failed custody column write does not keep the recovery inputs on disk once the blob sidecars are stored.
func TestBlobRecoveryRemovesNonCustodyColumnsAfterACustodyColumnWriteFailed(t *testing.T) {
	r := startRecoveryWithPublisher(t, recoveryOptions{
		caplinConfig: &clparams.CaplinConfig{Retention: archiveBlobsRetention},
		instrument: func(r *recoveryRun) {
			r.d.columnStorage = failingColumnWrites{r.d.columnStorage}
		},
	})

	requireBlobRecoveryReleased(t, r.d, r.root)

	r.requireBlobsRecovered(t)
	saved, err := r.d.columnStorage.GetSavedColumnIndex(t.Context(), recoveryTestSlot, r.root)
	require.NoError(t, err)
	require.Empty(t, saved)
}

// Columns outside custody that are stored after the column phase are removed with the recovery inputs once the blob
// sidecars are written.
func TestBlobRecoveryRemovesNonCustodyColumnsStoredBeforeTheBlobWrite(t *testing.T) {
	var late []*cltypes.DataColumnSidecar
	var lateErr error
	r := startRecoveryWithPublisher(t, recoveryOptions{
		caplinConfig: &clparams.CaplinConfig{Retention: archiveBlobsRetention},
		instrument: func(r *recoveryRun) {
			custody, err := r.d.state.GetMyCustodyColumns()
			require.NoError(t, err)
			late = slices.DeleteFunc(r.unstoredColumns(), func(sidecar *cltypes.DataColumnSidecar) bool { return custody[sidecar.Index] })
			columns := r.d.columnStorage
			r.d.blobStorage = &failFirstBlobWriteStorage{BlobStorage: r.d.blobStorage, onFail: func() {
				for _, sidecar := range late {
					lateErr = errors.Join(lateErr, columns.WriteColumnSidecars(t.Context(), r.root, int64(sidecar.Index), sidecar))
				}
			}}
		},
	})
	require.NotEmpty(t, late)

	requireBlobRecoveryReleased(t, r.d, r.root)

	r.requireBlobsRecovered(t)
	require.NoError(t, lateErr)
	custody, err := r.d.state.GetMyCustodyColumns()
	require.NoError(t, err)
	saved, err := r.d.columnStorage.GetSavedColumnIndex(t.Context(), recoveryTestSlot, r.root)
	require.NoError(t, err)
	require.ElementsMatch(t, slices.Collect(maps.Keys(custody)), saved)
}

// Recovery inputs that enter custody before the blob sidecars are written are kept.
func TestBlobRecoveryKeepsRecoveryInputsThatEnterCustodyBeforeTheBlobWrite(t *testing.T) {
	r := startRecoveryWithPublisher(t, recoveryOptions{
		caplinConfig: &clparams.CaplinConfig{Retention: archiveBlobsRetention},
		instrument: func(r *recoveryRun) {
			r.d.blobStorage = &failFirstBlobWriteStorage{BlobStorage: r.d.blobStorage, onFail: func() {
				r.d.state.SetCustodyGroupCount(r.d.beaconConfig.NumberOfCustodyGroups, func() uint64 { return 0 })
			}}
		},
	})

	requireBlobRecoveryReleased(t, r.d, r.root)

	r.requireBlobsRecovered(t)
	saved, err := r.d.columnStorage.GetSavedColumnIndex(t.Context(), recoveryTestSlot, r.root)
	require.NoError(t, err)
	require.Subset(t, saved, slices.Collect(maps.Keys(r.stored)))
}

// With nothing stored during the matrix recovery, the worker writes and publishes every missing column.
func TestBlobRecoveryWritesAndPublishesMissingColumns(t *testing.T) {
	var columns *countingColumnStorage
	r := startRecoveryWithPublisher(t, recoveryOptions{
		caplinConfig: &clparams.CaplinConfig{},
		supernode:    true,
		instrument:   func(r *recoveryRun) { columns = r.countColumnWrites() },
	})

	call := receiveRecoveredColumnsPublish(t, r.published)

	requireBlobRecoveryReleased(t, r.d, r.root)
	r.requireBlobsRecovered(t)
	missing := publishedColumnIndices(r.unstoredColumns())
	require.ElementsMatch(t, missing, publishedColumnIndices(call.sidecars))
	require.Equal(t, int32(len(missing)), columns.writes.Load(), "column writes by the worker")
	require.Equal(t, int32(1), columns.batches.Load(), "column batch writes by the worker")
}

// A corrupted stored cell makes every reconstructed column fail its KZG proofs, so the worker neither stores nor
// publishes any of them, and it builds no blob sidecars from the matrix.
func TestBlobRecoveryDropsReconstructedColumnsWithInvalidKZGProofs(t *testing.T) {
	r := startRecoveryWithPublisher(t, recoveryOptions{
		caplinConfig: &clparams.CaplinConfig{},
		supernode:    true,
		instrument: func(r *recoveryRun) {
			r.d.columnStorage = &damagedColumnReadStorage{
				DataColumnStorage: r.d.columnStorage,
				columns:           map[int64]bool{0: true},
				damage:            func(s *cltypes.DataColumnSidecar) { s.Column.Get(0)[cltypes.BytesPerCell-1] ^= 1 },
			}
		},
	})

	requireBlobRecoveryReleased(t, r.d, r.root)

	require.Never(t, func() bool { return len(r.published) > 0 }, 100*time.Millisecond, 10*time.Millisecond, "published columns")
	saved, err := r.d.columnStorage.GetSavedColumnIndex(t.Context(), recoveryTestSlot, r.root)
	require.NoError(t, err)
	require.ElementsMatch(t, slices.Collect(maps.Keys(r.stored)), saved)
	r.requireNoBlobSidecars(t)
}

type damagedColumnReadStorage struct {
	blob_storage.DataColumnStorage
	columns map[int64]bool
	damage  func(*cltypes.DataColumnSidecar)
}

func (s *damagedColumnReadStorage) ReadColumnSidecarByColumnIndex(ctx context.Context, slot uint64, blockRoot common.Hash, columnIndex int64) (*cltypes.DataColumnSidecar, error) {
	sidecar, err := s.DataColumnStorage.ReadColumnSidecarByColumnIndex(ctx, slot, blockRoot, columnIndex)
	if err == nil && s.columns[columnIndex] {
		s.damage(sidecar)
	}
	return sidecar, err
}

func (r *recoveryRun) storeColumn(t *testing.T, index uint64) {
	t.Helper()
	require.NoError(t, r.d.columnStorage.WriteColumnSidecars(t.Context(), r.root, int64(index), r.columns[index]))
	r.stored[index] = true
}

func (r *recoveryRun) requireStoredBlobs(t *testing.T) {
	t.Helper()
	stored, found, err := r.d.blobStorage.ReadBlobSidecars(t.Context(), recoveryTestSlot, r.root)
	require.NoError(t, err)
	require.True(t, found)
	require.Len(t, stored, len(r.blobs))
	for i := range stored {
		require.Equal(t, r.blobs[i].KzgCommitment, stored[i].KzgCommitment)
		require.True(t, r.blobs[i].Blob == stored[i].Blob, "blob %d", i)
		require.Equal(t, r.blobs[i].SignedBlockHeader, stored[i].SignedBlockHeader, "header of blob %d", i)
	}
}

// A stored column that decodes but has the wrong shape is removed and skipped. The other columns still recover the
// blobs, and the removed column is rebuilt from the recovered matrix and stored again.
func TestBlobRecoveryRemovesMalformedStoredColumnAndRecovers(t *testing.T) {
	dropLastRow := func(s *cltypes.DataColumnSidecar) {
		s.Column.Truncate(s.Column.Len() - 1)
		s.KzgProofs.Truncate(s.KzgProofs.Len() - 1)
	}
	dropLastRowAndCommitment := func(s *cltypes.DataColumnSidecar) {
		dropLastRow(s)
		s.KzgCommitments.Truncate(s.KzgCommitments.Len() - 1)
	}
	gloasEpoch := recoveryTestSlot / clparams.MainnetBeaconConfig.SlotsPerEpoch
	for _, gloas := range []bool{false, true} {
		for _, tc := range []struct {
			name      string
			malformed int64
			fuluOnly  bool
			damage    func(*cltypes.DataColumnSidecar)
		}{
			{"fewer proofs than cells", 1, false, func(s *cltypes.DataColumnSidecar) { s.KzgProofs.Truncate(s.KzgProofs.Len() - 1) }},
			{"fewer cells than proofs", 1, false, func(s *cltypes.DataColumnSidecar) { s.Column.Truncate(s.Column.Len() - 1) }},
			{"one cell and proof fewer than commitments", 1, false, dropLastRow},
			{"one cell and proof fewer than commitments in the first column", 0, false, dropLastRow},
			{"one commitment, cell and proof fewer than the other columns", 1, true, dropLastRowAndCommitment},
			{"one commitment, cell and proof fewer than the block in the first column", 0, true, dropLastRowAndCommitment},
			{"signed header that is not the block's", 0, true, func(s *cltypes.DataColumnSidecar) { s.SignedBlockHeader.Header.ProposerIndex++ }},
			{"no commitments, cells and proofs in the first column", 0, true, func(s *cltypes.DataColumnSidecar) {
				s.Column.Clear()
				s.KzgProofs.Clear()
				s.KzgCommitments.Clear()
			}},
		} {
			if gloas && tc.fuluOnly {
				continue
			}
			t.Run(fmt.Sprintf("gloas=%t/%s", gloas, tc.name), func(t *testing.T) {
				var removals *removalRecordingColumnStorage
				r := startRecoveryWithPublisher(t, recoveryOptions{
					caplinConfig: &clparams.CaplinConfig{BlobPruningDisabled: true},
					supernode:    true,
					instrument: func(r *recoveryRun) {
						r.storeColumn(t, r.d.beaconConfig.NumberOfColumns/2)
						damaged := &damagedColumnReadStorage{DataColumnStorage: r.d.columnStorage, columns: map[int64]bool{tc.malformed: true}, damage: tc.damage}
						removals = &removalRecordingColumnStorage{DataColumnStorage: damaged}
						r.d.columnStorage = removals
						if gloas {
							forkToGloasAt(t, r, gloasEpoch)
						}
					},
				})

				requireBlobRecoveryReleased(t, r.d, r.root)
				r.requireStoredBlobs(t)
				call := receiveRecoveredColumnsPublish(t, r.published)
				require.Equal(t, []int64{tc.malformed}, slices.Concat(removals.removed...))
				require.ElementsMatch(t, append(publishedColumnIndices(r.unstoredColumns()), uint64(tc.malformed)), publishedColumnIndices(call.sidecars))
				saved, err := r.d.columnStorage.GetSavedColumnIndex(t.Context(), recoveryTestSlot, r.root)
				require.NoError(t, err)
				require.ElementsMatch(t, publishedColumnIndices(r.columns), saved)
			})
		}
	}
}

// A stored column that cannot be read is removed and skipped, and the other columns still recover the blobs.
func TestBlobRecoveryRecoversBlobsWhenAStoredColumnIsMissing(t *testing.T) {
	const missing = 1
	var storage *transientColumnSidecarReadStorage
	r := startRecoveryWithPublisher(t, recoveryOptions{
		caplinConfig: &clparams.CaplinConfig{},
		supernode:    true,
		instrument: func(r *recoveryRun) {
			r.storeColumn(t, r.d.beaconConfig.NumberOfColumns/2)
			storage = &transientColumnSidecarReadStorage{DataColumnStorage: r.d.columnStorage, columnIndex: missing, readErr: os.ErrNotExist, failed: make(chan struct{})}
			r.d.columnStorage = storage
		},
	})

	requireBlobRecoveryReleased(t, r.d, r.root)
	r.requireBlobsRecovered(t)
	call := receiveRecoveredColumnsPublish(t, r.published)
	require.Equal(t, int32(1), storage.targetRemoves.Load())
	require.ElementsMatch(t, append(publishedColumnIndices(r.unstoredColumns()), missing), publishedColumnIndices(call.sidecars))
	saved, err := r.d.columnStorage.GetSavedColumnIndex(t.Context(), recoveryTestSlot, r.root)
	require.NoError(t, err)
	require.ElementsMatch(t, publishedColumnIndices(r.columns), saved)
}

// With fewer than half of the columns left after the malformed ones are rejected, the worker removes the malformed
// columns and recovers nothing.
func TestBlobRecoveryDoesNotRecoverWhenMalformedColumnsLeaveLessThanHalf(t *testing.T) {
	gloasEpoch := recoveryTestSlot / clparams.MainnetBeaconConfig.SlotsPerEpoch
	for _, gloas := range []bool{false, true} {
		for _, everyStoredColumn := range []bool{false, true} {
			t.Run(fmt.Sprintf("gloas=%t/everyStoredColumn=%t", gloas, everyStoredColumn), func(t *testing.T) {
				var malformed []int64
				var removals *removalRecordingColumnStorage
				r := startRecoveryWithPublisher(t, recoveryOptions{
					caplinConfig: &clparams.CaplinConfig{},
					supernode:    true,
					instrument: func(r *recoveryRun) {
						malformed = []int64{1, 2}
						if everyStoredColumn {
							malformed = nil
							for index := range r.stored {
								malformed = append(malformed, int64(index))
							}
						}
						damaged := &damagedColumnReadStorage{
							DataColumnStorage: r.d.columnStorage,
							columns:           make(map[int64]bool),
							damage:            func(s *cltypes.DataColumnSidecar) { s.KzgProofs.Truncate(s.KzgProofs.Len() - 1) },
						}
						for _, index := range malformed {
							damaged.columns[index] = true
						}
						removals = &removalRecordingColumnStorage{DataColumnStorage: damaged}
						r.d.columnStorage = removals
						if gloas {
							forkToGloasAt(t, r, gloasEpoch)
						}
					},
				})

				requireBlobRecoveryReleased(t, r.d, r.root)
				r.requireNoBlobSidecars(t)
				require.ElementsMatch(t, malformed, slices.Concat(removals.removed...))
				require.Empty(t, r.published)
				saved, err := r.d.columnStorage.GetSavedColumnIndex(t.Context(), recoveryTestSlot, r.root)
				require.NoError(t, err)
				want := slices.DeleteFunc(slices.Sorted(maps.Keys(r.stored)), func(index uint64) bool { return slices.Contains(malformed, int64(index)) })
				require.ElementsMatch(t, want, saved)
			})
		}
	}
}

// cacheMatrixWithInvalidColumn caches a reconstructed matrix whose first row has a bad cell in an unstored column, and
// returns that column. A bad input cell would spread to every reconstructed column, so the test seeds the matrix.
func (r *recoveryRun) cacheMatrixWithInvalidColumn(t *testing.T) uint64 {
	t.Helper()
	existing := slices.Sorted(maps.Keys(r.stored))
	var entries []cltypes.MatrixEntry
	var anyColumn *cltypes.DataColumnSidecar
	for _, index := range existing {
		column, err := r.d.columnStorage.ReadColumnSidecarByColumnIndex(t.Context(), recoveryTestSlot, r.root, int64(index))
		require.NoError(t, err)
		anyColumn = cmp.Or(anyColumn, column)
		for row := range column.Column.Len() {
			entries = append(entries, cltypes.MatrixEntry{Cell: *column.Column.Get(row), KzgProof: *column.KzgProofs.Get(row), RowIndex: uint64(row), ColumnIndex: index})
		}
	}
	matrix, err := peerdasutils.RecoverMatrix(entries, uint64(len(r.blobs)))
	require.NoError(t, err)
	bad := r.unstoredColumns()[0].Index
	matrix[0][bad].Cell[31] ^= 1
	result := newBlobRecoveryResult(existing, false, nil, nil, anyColumn, matrix, uint64(len(r.blobs)), 0)
	require.True(t, r.d.cacheBlobRecoveryResult(r.root, result))
	return bad
}

// One reconstructed column with a bad cell fails the batch check. The worker still stores and publishes the other
// columns, but builds no blob sidecars from the bad matrix and drops its cached result.
func TestBlobRecoveryStoresTheOtherColumnsWhenOneReconstructedColumnIsInvalid(t *testing.T) {
	var bad uint64
	r := startRecoveryWithPublisher(t, recoveryOptions{
		caplinConfig: &clparams.CaplinConfig{},
		supernode:    true,
		instrument:   func(r *recoveryRun) { bad = r.cacheMatrixWithInvalidColumn(t) },
	})

	call := receiveRecoveredColumnsPublish(t, r.published)
	requireBlobRecoveryReleased(t, r.d, r.root)

	r.requireNoBlobSidecars(t)
	require.Nil(t, r.d.blobRecoveryResult(r.root))
	want := slices.DeleteFunc(publishedColumnIndices(r.unstoredColumns()), func(index uint64) bool { return index == bad })
	require.ElementsMatch(t, want, publishedColumnIndices(call.sidecars))
	saved, err := r.d.columnStorage.GetSavedColumnIndex(t.Context(), recoveryTestSlot, r.root)
	require.NoError(t, err)
	require.ElementsMatch(t, slices.Concat(slices.Collect(maps.Keys(r.stored)), want), saved)
}

type onColumnBatchWriteStorage struct {
	blob_storage.DataColumnStorage
	onWrite func()
}

func (s *onColumnBatchWriteStorage) WriteColumnSidecarsBatch(ctx context.Context, blockRoot common.Hash, sidecars []*cltypes.DataColumnSidecar) error {
	s.onWrite()
	return s.DataColumnStorage.WriteColumnSidecarsBatch(ctx, blockRoot, sidecars)
}

// A recovery that a newer request overtakes is retried. The retry must not reuse the cached matrix whose reconstructed
// column failed verification.
func TestBlobRecoveryDropsTheCachedMatrixWhenARetryFollowsAnInvalidReconstructedColumn(t *testing.T) {
	r := startRecoveryWithPublisher(t, recoveryOptions{
		caplinConfig: &clparams.CaplinConfig{},
		supernode:    true,
		unscheduled:  true,
		instrument: func(r *recoveryRun) {
			r.cacheMatrixWithInvalidColumn(t)
			r.d.columnStorage = &onColumnBatchWriteStorage{DataColumnStorage: r.d.columnStorage, onWrite: func() {
				if err := r.d.enqueueBlobRecovery(recoverBlobsRequest{slot: recoveryTestSlot, blockRoot: r.root, metadata: r.metadata}); err != nil {
					t.Error(err)
				}
			}}
		},
	})
	require.NoError(t, r.d.enqueueBlobRecovery(recoverBlobsRequest{slot: recoveryTestSlot, blockRoot: r.root}))

	r.d.initBlobRecoveryRetries()
	require.Eventually(t, func() bool {
		r.d.recoveryRetryMutex.Lock()
		defer r.d.recoveryRetryMutex.Unlock()
		return r.d.recoveryRetries[r.root] != nil
	}, 30*time.Second, time.Millisecond, "the overtaken recovery was not retried")

	require.Nil(t, r.d.blobRecoveryResult(r.root))
}

// A failed read of the stored columns after the matrix recovery leaves the worker with the columns it read before.
func TestBlobRecoveryKeepsStoredColumnsWhenRereadFails(t *testing.T) {
	var columns *transientSavedColumnIndexStorage
	r := startRecoveryWithPublisher(t, recoveryOptions{
		caplinConfig: &clparams.CaplinConfig{},
		supernode:    true,
		instrument: func(r *recoveryRun) {
			columns = &transientSavedColumnIndexStorage{DataColumnStorage: r.d.columnStorage, failAt: 2, failed: make(chan struct{})}
			r.d.columnStorage = columns
		},
	})

	call := receiveRecoveredColumnsPublish(t, r.published)

	requireBlobRecoveryReleased(t, r.d, r.root)
	select {
	case <-columns.failed:
	default:
		t.Fatal("the worker did not reread the stored columns")
	}
	r.requireBlobsRecovered(t)
	require.ElementsMatch(t, publishedColumnIndices(r.unstoredColumns()), publishedColumnIndices(call.sidecars))
}

// An archive node that is not a supernode removes the columns outside its custody that gossip stores during the matrix
// step, and does not publish them. The test stores them at the pre-write check.
func TestBlobRecoveryRemovesNonCustodyColumnsStoredDuringMatrixRecovery(t *testing.T) {
	var late *lateColumns
	r := startRecoveryWithPublisher(t, recoveryOptions{
		caplinConfig: &clparams.CaplinConfig{Retention: archiveBlobsRetention},
		instrument: func(r *recoveryRun) {
			custody, err := r.d.state.GetMyCustodyColumns()
			require.NoError(t, err)
			late = r.storeLateColumns(slices.DeleteFunc(r.unstoredColumns(), func(sidecar *cltypes.DataColumnSidecar) bool { return custody[sidecar.Index] }))
		},
	})
	custody, err := r.d.state.GetMyCustodyColumns()
	require.NoError(t, err)
	require.NotEmpty(t, late.late)

	call := receiveRecoveredColumnsPublish(t, r.published)

	requireBlobRecoveryReleased(t, r.d, r.root)
	require.NoError(t, late.lateErr)
	var custodyIndices []uint64
	for index := range custody {
		custodyIndices = append(custodyIndices, index)
	}
	require.ElementsMatch(t, custodyIndices, publishedColumnIndices(call.sidecars))
	saved, err := r.d.columnStorage.GetSavedColumnIndex(t.Context(), recoveryTestSlot, r.root)
	require.NoError(t, err)
	require.ElementsMatch(t, custodyIndices, saved)
}

// When a prune drops the block's columns after the matrix recovery, the worker still skips the columns it read before
// the matrix step and rebuilds only the others.
func TestBlobRecoveryPrunedDuringMatrixRecoveryRebuildsOnlyUnstoredColumns(t *testing.T) {
	var columns *countingColumnStorage
	gate := newBlockingGate()
	r := startRecoveryWithPublisher(t, recoveryOptions{
		caplinConfig: &clparams.CaplinConfig{},
		supernode:    true,
		instrument: func(r *recoveryRun) {
			columns = r.countColumnWrites()
			r.d.blobStorage = &gateBlobStorage{BlobStorage: r.d.blobStorage, atGate: gate.block}
		},
	})
	select {
	case <-gate.entered:
	case <-time.After(30 * time.Second):
		t.Fatal("blob recovery did not reach the pre-write check")
	}

	require.NoError(t, r.d.PruneBelow(recoveryTestSlot+1))
	close(gate.release)
	call := receiveRecoveredColumnsPublish(t, r.published)

	requireBlobRecoveryReleased(t, r.d, r.root)
	r.requireBlobsRecovered(t)
	missing := publishedColumnIndices(r.unstoredColumns())
	require.ElementsMatch(t, missing, publishedColumnIndices(call.sidecars))
	require.Equal(t, int32(len(missing)), columns.writes.Load(), "column writes by the worker")
	require.Equal(t, int32(1), columns.batches.Load(), "column batch writes by the worker")
	saved, err := r.d.columnStorage.GetSavedColumnIndex(t.Context(), recoveryTestSlot, r.root)
	require.NoError(t, err)
	require.Empty(t, saved)
}

type firstColumnReadStorage struct {
	blob_storage.DataColumnStorage
	root      common.Hash
	firstRead chan time.Time
	reads     atomic.Int32
}

func (s *firstColumnReadStorage) ReadColumnSidecarByColumnIndex(ctx context.Context, slot uint64, blockRoot common.Hash, columnIndex int64) (*cltypes.DataColumnSidecar, error) {
	if blockRoot == s.root {
		s.reads.Add(1)
		select {
		case s.firstRead <- time.Now():
		default:
		}
	}
	return s.DataColumnStorage.ReadColumnSidecarByColumnIndex(ctx, slot, blockRoot, columnIndex)
}

// gossipRecovery is a supernode with 64 columns stored whose recovery the test schedules the way gossip does. The
// slot of the block starts an hour from now, so its deadline does not limit the wait unless the test sets slotStart.
type gossipRecovery struct {
	*recoveryRun
	slotStart    atomic.Int64
	firstRead    chan time.Time
	columnReads  *firstColumnReadStorage
	workerWrites *countingColumnStorage
	releaseClock func()
}

// startGossipRecovery runs the worker. When gated, the worker waits at its first read of the slot time until
// releaseClock is called, so gossip can go on until the worker decides when to start. configure may change the
// peerdas before the worker starts.
func startGossipRecovery(t *testing.T, gated bool, configure ...func(*recoveryRun)) *gossipRecovery {
	t.Helper()
	return startGossipRecoveryWithBlobs(t, gated, 0, configure...)
}

// startGossipRecoveryWithBlobs is startGossipRecovery for a block with blobs blobs; zero means two. The deferred column
// sync has a wake channel but no worker.
func startGossipRecoveryWithBlobs(t *testing.T, gated bool, blobs int, configure ...func(*recoveryRun)) *gossipRecovery {
	t.Helper()
	g := &gossipRecovery{firstRead: make(chan time.Time, 1)}
	clockGate := make(chan struct{})
	g.releaseClock = sync.OnceFunc(func() { close(clockGate) })
	if !gated {
		g.releaseClock()
	}
	g.slotStart.Store(time.Now().Add(time.Hour).UnixNano())
	g.recoveryRun = startRecoveryWithPublisher(t, recoveryOptions{
		caplinConfig: &clparams.CaplinConfig{},
		supernode:    true,
		unscheduled:  true,
		blobs:        blobs,
		instrument: func(r *recoveryRun) {
			r.d.blocksToCheckSync.wake = make(chan struct{}, 1)
			clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
			clock.EXPECT().GetSlotTime(gomock.Any()).DoAndReturn(func(uint64) time.Time {
				<-clockGate
				return time.Unix(0, g.slotStart.Load())
			}).AnyTimes()
			r.d.ethClock = clock
			g.workerWrites = r.countColumnWrites()
			g.columnReads = &firstColumnReadStorage{DataColumnStorage: r.d.columnStorage, root: r.root, firstRead: g.firstRead}
			r.d.columnStorage = g.columnReads
			for _, apply := range configure {
				apply(r)
			}
		},
	})
	t.Cleanup(g.releaseClock)
	return g
}

// forkToGloasAt sets the chain of the recovery to fork to Gloas at gloasForkEpoch, with every earlier fork at genesis.
// A Gloas recovery takes the commitments and header of the block from the cache, so the cache holds the ones of the
// stored columns.
func forkToGloasAt(t *testing.T, r *recoveryRun, gloasForkEpoch uint64) {
	t.Helper()
	cfg := *r.d.beaconConfig
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch, cfg.ElectraForkEpoch = 0, 0, 0, 0, 0
	cfg.GloasForkEpoch = gloasForkEpoch
	r.d.beaconConfig = &cfg
	gloasData, err := lru.New[common.Hash, *gloasBlockData]("gossipRecoveryGloasData", 1)
	require.NoError(t, err)
	gloasData.Add(r.root, &gloasBlockData{BlobKzgCommitments: r.columns[0].KzgCommitments, SignedBeaconBlockHeader: r.columns[0].SignedBlockHeader})
	r.d.gloasDataCache = gloasData
	r.d.columnStorage = namedGloasColumns{r.d.columnStorage}
}

// namedGloasColumns reads the stored columns as Gloas columns do, with the root of their block. The fixture stores them in
// the Fulu schema, which has no such field.
type namedGloasColumns struct{ blob_storage.DataColumnStorage }

func (s namedGloasColumns) ReadColumnSidecarByColumnIndex(ctx context.Context, slot uint64, blockRoot common.Hash, columnIndex int64) (*cltypes.DataColumnSidecar, error) {
	sidecar, err := s.DataColumnStorage.ReadColumnSidecarByColumnIndex(ctx, slot, blockRoot, columnIndex)
	if err == nil {
		sidecar.BeaconBlockRoot = blockRoot
	}
	return sidecar, err
}

// scheduleCall is the interval in which a TryScheduleRecover call ran. The call takes its waitFrom time inside it.
type scheduleCall struct{ begin, end time.Time }

func (g *gossipRecovery) timedSchedule() (scheduleCall, error) {
	begin := time.Now()
	err := g.d.TryScheduleRecover(recoveryTestSlot, g.root)
	return scheduleCall{begin: begin, end: time.Now()}, err
}

func (g *gossipRecovery) schedule(t *testing.T) scheduleCall {
	t.Helper()
	call, err := g.timedSchedule()
	require.NoError(t, err)
	return call
}

// storeColumnsUpTo stores columns in index order until count are stored. The writes bypass the counting wrapper, so
// they do not count as writes by the worker.
func (g *gossipRecovery) storeColumnsUpTo(t *testing.T, count int, afterEach func()) {
	t.Helper()
	for index, sidecar := range g.recoveryRun.columns {
		if len(g.stored) == count {
			return
		}
		if g.stored[uint64(index)] {
			continue
		}
		require.NoError(t, g.workerWrites.DataColumnStorage.WriteColumnSidecars(t.Context(), g.root, int64(index), sidecar))
		g.stored[uint64(index)] = true
		if afterEach != nil {
			afterEach()
		}
	}
}

func (g *gossipRecovery) awaitClaim(t *testing.T) {
	t.Helper()
	require.Eventually(t, func() bool {
		g.d.recoveringMutex.Lock()
		defer g.d.recoveringMutex.Unlock()
		return g.d.isRecovering[g.root]
	}, 30*time.Second, time.Millisecond, "the worker did not claim the recovery")
}

func (g *gossipRecovery) awaitFirstRead(t *testing.T) time.Time {
	t.Helper()
	select {
	case at := <-g.firstRead:
		return at
	case <-time.After(30 * time.Second):
		t.Fatal("the worker did not start the recovery")
		return time.Time{}
	}
}

const (
	// wantQuietPeriod repeats blobRecoveryQuietPeriod on purpose, so the expected value does not follow the code.
	wantQuietPeriod = 150 * time.Millisecond
	// startSlack is the time a recovery may need to start after the moment it is due.
	startSlack = 350 * time.Millisecond
)

func TestBlobRecoveryWaitsForGossipToGoQuietBeforeReadingColumns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := startGossipRecovery(t, false)

		call := g.schedule(t)
		started := g.awaitFirstRead(t)

		require.GreaterOrEqual(t, started.Sub(call.begin), wantQuietPeriod)
	})
}

// A column stored while the worker waits does not extend the wait of a root that cannot hold for the by-root sync.
func TestBlobRecoveryWaitIsNotRestartedByStoredColumns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := startGossipRecovery(t, false)

		first := g.schedule(t)
		time.Sleep(wantQuietPeriod / 6)
		second := g.schedule(t)
		for range 2 {
			time.Sleep(wantQuietPeriod / 6)
			g.schedule(t)
		}
		started := g.awaitFirstRead(t)

		require.False(t, started.Before(first.begin.Add(wantQuietPeriod)), "the worker started before the quiet period of the first column passed")
		require.True(t, started.Before(second.begin.Add(wantQuietPeriod)), "a later column extended the wait")
	})
}

// A column stored after the worker claimed the request does not restart the wait of a root that cannot hold, so a
// request whose wait has passed starts at once.
func TestBlobRecoveryWaitIsNotRestartedByAColumnStoredAfterTheClaim(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := startGossipRecovery(t, true)

		first := g.schedule(t)
		g.awaitClaim(t)
		time.Sleep(time.Until(first.end.Add(wantQuietPeriod)))
		second := g.schedule(t)
		g.releaseClock()
		started := g.awaitFirstRead(t)

		require.False(t, started.Before(first.begin.Add(wantQuietPeriod)), "the worker started before the quiet period of the first column passed")
		require.Less(t, started.Sub(second.end), wantQuietPeriod/2, "the column stored after the claim restarted the wait")
	})
}

// A block whose remaining columns never arrive is recovered once gossip has gone quiet.
func TestBlobRecoveryRecoversMissingColumnsOnceGossipIsQuiet(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := startGossipRecovery(t, false)
		g.storeColumnsUpTo(t, 100, nil)

		scheduled := g.schedule(t)
		started := g.awaitFirstRead(t)
		call := receiveRecoveredColumnsPublish(t, g.published)

		require.Less(t, started.Sub(scheduled.end), wantQuietPeriod+startSlack)
		requireBlobRecoveryReleased(t, g.d, g.root)
		g.requireBlobsRecovered(t)
		missing := publishedColumnIndices(g.unstoredColumns())
		require.Len(t, missing, 28)
		require.ElementsMatch(t, missing, publishedColumnIndices(call.sidecars))
		require.Equal(t, int32(len(missing)), g.workerWrites.writes.Load(), "column writes by the worker")
	})
}

// When gossip delivers the remaining columns before the worker decides to start, the matrix is complete: the worker
// writes the blob sidecars and no column.
func TestBlobRecoveryFindsCompleteMatrixWhenGossipDeliversEveryColumn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := startGossipRecovery(t, true)

		g.schedule(t)
		g.storeColumnsUpTo(t, int(g.d.beaconConfig.NumberOfColumns), func() { g.schedule(t) })
		storedLastColumn := time.Now()
		g.releaseClock()
		started := g.awaitFirstRead(t)

		require.False(t, started.Before(storedLastColumn), "the worker started before gossip delivered the last column")
		requireBlobRecoveryReleased(t, g.d, g.root)
		g.requireBlobsRecovered(t)
		require.Zero(t, g.workerWrites.writes.Load(), "column writes by the worker")
		require.Never(t, func() bool { return len(g.published) > 0 }, 100*time.Millisecond, 10*time.Millisecond, "published columns")
	})
}

// Columns that keep arriving do not extend the quiet period of the first column of a root that cannot hold. The slot
// deadline caps it: a quarter of the slot before Gloas, and the custody grace after the payload deadline from Gloas.
func TestBlobRecoveryStartsAtTheQuietPeriodOrTheSlotDeadlineWhileColumnsKeepArriving(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	slotEpoch := recoveryTestSlot / cfg.SlotsPerEpoch
	slotDuration := time.Duration(cfg.SecondsPerSlot) * time.Second
	payloadDue := slotDuration * time.Duration(cfg.PayloadDueBps) / 10_000
	payloadAttestationDue := time.Duration(cfg.PayloadAttestationDueMs()) * time.Millisecond
	fuluDeadline := slotDuration / 4
	gloasDeadline := payloadDue + (payloadAttestationDue-payloadDue)/2
	require.Equal(t, 7500*time.Millisecond, gloasDeadline)

	for _, tc := range []struct {
		name           string
		gloasForkEpoch uint64
		deadline       time.Duration
		untilDeadline  time.Duration
	}{
		{"fulu deadline after the quiet period", slotEpoch + 1, fuluDeadline, time.Second},
		{"fulu deadline inside the quiet period", slotEpoch + 1, fuluDeadline, wantQuietPeriod / 3},
		{"fulu deadline passed", slotEpoch + 1, fuluDeadline, -time.Second},
		{"gloas deadline after the quiet period", slotEpoch, gloasDeadline, time.Second},
		{"gloas deadline inside the quiet period", slotEpoch, gloasDeadline, wantQuietPeriod / 3},
		{"gloas deadline passed", slotEpoch, gloasDeadline, -time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g := startGossipRecovery(t, false, func(r *recoveryRun) { forkToGloasAt(t, r, tc.gloasForkEpoch) })
				slotStart := time.Now().Add(tc.untilDeadline - tc.deadline)
				g.slotStart.Store(slotStart.UnixNano())
				first := g.schedule(t)
				stop, stopped := make(chan struct{}), make(chan struct{})
				stopProducer := sync.OnceFunc(func() { close(stop); <-stopped })
				t.Cleanup(stopProducer)
				go func() {
					defer close(stopped)
					for {
						select {
						case <-stop:
							return
						case <-time.After(wantQuietPeriod / 10):
						}
						if _, err := g.timedSchedule(); err != nil {
							t.Error(err)
						}
					}
				}()

				started := g.awaitFirstRead(t)
				stopProducer()

				deadline := slotStart.Add(tc.deadline)
				earliest := first.begin.Add(wantQuietPeriod)
				if deadline.Before(earliest) {
					earliest = deadline
				}
				latest := first.end.Add(wantQuietPeriod)
				if deadline.Before(latest) {
					latest = deadline
				}
				if latest.Before(first.end) {
					latest = first.end
				}
				require.False(t, started.Before(earliest), "the worker started before the quiet period of the first column or the slot deadline")
				require.Less(t, started.Sub(latest), wantQuietPeriod/10, "the worker started after the quiet period of the first column or the slot deadline")
			})
		})
	}
}

// A request with metadata starts without waiting for gossip.
func TestBlobRecoveryWithMetadataDoesNotWait(t *testing.T) {
	g := startGossipRecovery(t, false)

	scheduled := time.Now()
	require.NoError(t, g.d.tryScheduleRecover(recoveryTestSlot, g.root, g.metadata))
	started := g.awaitFirstRead(t)

	require.Less(t, started.Sub(scheduled), 100*time.Millisecond)
	requireBlobRecoveryReleased(t, g.d, g.root)
}

// A request with metadata that arrives after the worker claimed the gossip request and before it decides starts without
// the quiet wait, and its recovery is not lost.
func TestBlobRecoveryWithMetadataArrivingBeforeTheDecisionIsRecovered(t *testing.T) {
	g := startGossipRecovery(t, true)
	g.schedule(t)
	g.awaitClaim(t)

	require.NoError(t, g.d.tryScheduleRecover(recoveryTestSlot, g.root, g.metadata))
	g.releaseClock()
	g.awaitFirstRead(t)

	requireBlobRecoveryReleased(t, g.d, g.root)
	g.requireBlobsRecovered(t)
}

// Retries of other roots that are overdue do not hold up a recovery that gossip scheduled.
func TestBlobRecoveryStartsOnTimeBehindOverdueRetries(t *testing.T) {
	g := startGossipRecovery(t, false)
	for i := range 32 {
		require.True(t, g.d.delayBlobRecovery(recoverBlobsRequest{slot: recoveryTestSlot, blockRoot: common.Hash{0xee, byte(i)}}))
	}
	makeDelayedBlobRecoveriesOverdue(g.d)

	scheduled := g.schedule(t)
	started := g.awaitFirstRead(t)

	require.Less(t, started.Sub(scheduled.end), wantQuietPeriod+startSlack)
}

func claimedBlobRecovery(t *testing.T) (*peerdas, recoverBlobsRequest) {
	t.Helper()
	return claimedBlobRecoveryOf(t, recoverBlobsRequest{slot: 10, blockRoot: common.Hash{1}, waitFrom: time.Now().Add(time.Hour)})
}

func claimedBlobRecoveryOf(t *testing.T, request recoverBlobsRequest) (*peerdas, recoverBlobsRequest) {
	t.Helper()
	d := &peerdas{
		state:             &peerdasstate.PeerDasState{},
		recoverBlobsQueue: make(chan recoverBlobsRequest, 1),
		isRecovering:      make(map[common.Hash]bool),
	}
	require.NoError(t, d.enqueueBlobRecovery(request))
	_, _, ok := d.claimBlobRecovery(<-d.recoverBlobsQueue)
	require.True(t, ok)
	return d, request
}

// The worker decides to park on the newest request the root owns, which may differ from the one it claimed.
func TestParkBlobRecoveryDecidesOnTheNewestOwnedRequest(t *testing.T) {
	root := common.Hash{1}
	longAgo := time.Now().Add(-time.Hour)
	farDeadline := time.Now().Add(time.Hour)
	for _, tc := range []struct {
		name     string
		claimed  time.Time
		newest   *recoverBlobsRequest
		deadline time.Time
		parks    bool
	}{
		{"nothing newer", longAgo, nil, farDeadline, false},
		{"later column does not replace the request", longAgo, &recoverBlobsRequest{waitFrom: time.Now().Add(time.Hour)}, farDeadline, false},
		{"later holdable column replaces the request", longAgo, &recoverBlobsRequest{waitFrom: time.Now().Add(time.Hour), holdable: true}, farDeadline, true},
		{"metadata replaces the request", time.Now(), &recoverBlobsRequest{metadata: &blobRecoveryMetadata{}}, farDeadline, false},
		{"deadline passed", time.Now(), nil, longAgo, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, _ := claimedBlobRecoveryOf(t, recoverBlobsRequest{slot: 10, blockRoot: root, waitFrom: tc.claimed})
			if tc.newest != nil {
				tc.newest.slot, tc.newest.blockRoot = 10, root
				require.NoError(t, d.enqueueBlobRecovery(*tc.newest))
			}

			parked := d.parkBlobRecovery(root, tc.deadline)

			d.recoveringMutex.Lock()
			defer d.recoveringMutex.Unlock()
			require.Equal(t, tc.parks, parked)
			require.Equal(t, !tc.parks, d.isRecovering[root], "the claim after the decision")
		})
	}
}

// A later request without metadata replaces the owned one only for a holdable root, and only when it is newer. A request
// with metadata is never replaced by one without.
func TestEnqueueBlobRecoveryReplacesTheOwnedRequestOnlyForALaterHoldableColumn(t *testing.T) {
	root := common.Hash{1}
	first := time.Unix(1000, 0)
	later := first.Add(time.Second)
	for _, tc := range []struct {
		name     string
		owned    recoverBlobsRequest
		incoming recoverBlobsRequest
		replaced bool
	}{
		{"later holdable column", recoverBlobsRequest{waitFrom: first, holdable: true}, recoverBlobsRequest{waitFrom: later, holdable: true}, true},
		{"later column of a root that cannot hold", recoverBlobsRequest{waitFrom: first}, recoverBlobsRequest{waitFrom: later}, false},
		{"older holdable column", recoverBlobsRequest{waitFrom: later}, recoverBlobsRequest{waitFrom: first, holdable: true}, false},
		{"holdable column after a column of a root that cannot hold", recoverBlobsRequest{waitFrom: first, holdable: false}, recoverBlobsRequest{waitFrom: later, holdable: true}, true},
		{"column of a root that cannot hold after a holdable column", recoverBlobsRequest{waitFrom: first, holdable: true}, recoverBlobsRequest{waitFrom: later}, false},
		{"holdable column after a request with metadata", recoverBlobsRequest{metadata: &blobRecoveryMetadata{}}, recoverBlobsRequest{waitFrom: later, holdable: true}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.owned.slot, tc.owned.blockRoot = 10, root
			tc.incoming.slot, tc.incoming.blockRoot = 10, root
			d, _ := claimedBlobRecoveryOf(t, tc.owned)

			require.NoError(t, d.enqueueBlobRecovery(tc.incoming))

			d.recoveringMutex.Lock()
			defer d.recoveringMutex.Unlock()
			want := tc.owned
			if tc.replaced {
				want = tc.incoming
			}
			require.Equal(t, want, d.recoveryRequests[root])
			require.Equal(t, uint64(1), d.recoveryGenerations[root], "a column bumped the generation")
		})
	}
}

// A request with metadata that replaces a parked root is the one the timer puts back.
func TestParkedBlobRecoveryRequeuesTheMetadataRequestThatReplacedIt(t *testing.T) {
	d, request := claimedBlobRecovery(t)
	require.True(t, d.parkBlobRecovery(request.blockRoot, time.Now().Add(time.Hour)))
	withMetadata := recoverBlobsRequest{slot: request.slot, blockRoot: request.blockRoot, metadata: &blobRecoveryMetadata{}}
	require.NoError(t, d.enqueueBlobRecovery(withMetadata))

	d.requeueParkedBlobRecovery(request.blockRoot)

	require.Len(t, d.recoverBlobsQueue, 1)
	require.Equal(t, withMetadata, <-d.recoverBlobsQueue)
}

// A parked recovery that finds the queue full is delayed instead of lost.
func TestParkedBlobRecoveryIsDelayedWhenTheQueueIsFull(t *testing.T) {
	d, request := claimedBlobRecovery(t)
	require.True(t, d.parkBlobRecovery(request.blockRoot, time.Now().Add(time.Hour)))
	d.recoverBlobsQueue <- recoverBlobsRequest{slot: 10, blockRoot: common.Hash{2}}

	d.requeueParkedBlobRecovery(request.blockRoot)

	require.NotNil(t, d.recoveryRetries[request.blockRoot], "the parked recovery was not delayed")
}

// A quiet wait is not a retry, so parking and requeueing leave the retry pacing as it was.
func TestParkedBlobRecoveryLeavesRetryPacingAlone(t *testing.T) {
	d, request := claimedBlobRecovery(t)
	require.True(t, d.delayBlobRecovery(recoverBlobsRequest{slot: 10, blockRoot: common.Hash{2}}))
	retryAfter := time.Unix(1, 0)
	d.recoveryRetryAfter = retryAfter
	d.recoveryPreferRetry = true

	require.True(t, d.parkBlobRecovery(request.blockRoot, time.Now().Add(time.Hour)))
	d.requeueParkedBlobRecovery(request.blockRoot)

	require.Equal(t, retryAfter, d.recoveryRetryAfter)
	require.True(t, d.recoveryPreferRetry)
	require.Len(t, d.recoveryRetries, 1)
	require.Equal(t, 1, d.recoveryRetryQueue.Len())
	require.Len(t, d.recoverBlobsQueue, 1)
	require.Equal(t, request, <-d.recoverBlobsQueue)
}

// A parked root is owned but inactive, so a prune or a stopping worker drops it, and the timer then has nothing to
// put back.
func TestParkedBlobRecoveryIsDroppedByPruneAndShutdown(t *testing.T) {
	for _, tc := range []struct {
		name string
		drop func(d *peerdas, request recoverBlobsRequest)
	}{
		{"prune", func(d *peerdas, request recoverBlobsRequest) { d.pruneBlobRecoveriesBelow(request.slot + 1) }},
		{"shutdown", func(d *peerdas, _ recoverBlobsRequest) { d.clearDelayedBlobRecoveries() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, request := claimedBlobRecovery(t)
			d.parkBlobRecovery(request.blockRoot, time.Now().Add(time.Hour))

			tc.drop(d, request)
			d.requeueParkedBlobRecovery(request.blockRoot)

			require.Empty(t, d.isRecovering)
			require.Empty(t, d.recoverBlobsQueue)
		})
	}
}

func (r *recoveryRun) scheduleWithoutMetadata(t *testing.T) {
	t.Helper()
	require.NoError(t, r.d.enqueueBlobRecovery(recoverBlobsRequest{slot: recoveryTestSlot, blockRoot: r.root}))
}

func (r *recoveryRun) requireAllColumnsStored(t *testing.T) {
	t.Helper()
	saved, err := r.d.columnStorage.GetSavedColumnIndex(t.Context(), recoveryTestSlot, r.root)
	require.NoError(t, err)
	require.Len(t, saved, int(r.d.beaconConfig.NumberOfColumns))
}

func (r *recoveryRun) requireNoCachedRecoveryResult(t *testing.T) {
	t.Helper()
	r.d.recoveringMutex.Lock()
	defer r.d.recoveringMutex.Unlock()
	require.Empty(t, r.d.recoveryResults)
	require.Zero(t, r.d.recoveryResultBytes)
}

// atFuluFromGenesis sets the fork epochs of every fork before Fulu in the chain config of the recovery to zero.
func atFuluFromGenesis(r *recoveryRun) {
	cfg := *r.d.beaconConfig
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch, cfg.ElectraForkEpoch = 0, 0, 0, 0, 0
	cfg.InitializeForkSchedule()
	r.d.beaconConfig = &cfg
}

func TestLazyBlobRecoveryStoresColumnsWithoutBlobSidecars(t *testing.T) {
	g := startGossipRecovery(t, false, atFuluFromGenesis)

	g.schedule(t)
	requireBlobRecoveryReleased(t, g.d, g.root)

	g.requireNoBlobSidecars(t)
	count, err := g.d.blobStorage.KzgCommitmentsCount(t.Context(), g.root)
	require.NoError(t, err)
	require.Zero(t, count)
	g.requireAllColumnsStored(t)
	require.NoError(t, g.d.TryScheduleRecover(recoveryTestSlot, g.root))
	g.d.recoveringMutex.Lock()
	defer g.d.recoveringMutex.Unlock()
	require.NotContains(t, g.d.isRecovering, g.root)
	require.Empty(t, g.d.recoverBlobsQueue)
}

// TestLazyBlobRecoverySkipsABlockWithAllColumnsStored checks that a request without metadata for a block whose columns
// are all stored needs no recovery, so the worker reads no column.
func TestLazyBlobRecoverySkipsABlockWithAllColumnsStored(t *testing.T) {
	g := startGossipRecovery(t, false, atFuluFromGenesis)
	g.schedule(t)
	requireBlobRecoveryReleased(t, g.d, g.root)
	g.requireAllColumnsStored(t)
	firstRecoveryReads := g.columnReads.reads.Load()
	require.Positive(t, firstRecoveryReads)

	g.scheduleWithoutMetadata(t)
	requireBlobRecoveryReleased(t, g.d, g.root)

	require.Equal(t, firstRecoveryReads, g.columnReads.reads.Load(), "column reads of the second request")
	g.requireNoBlobSidecars(t)
}

// TestLazyBlobRecoveryRepairsAMalformedGloasColumnWithoutBlobSidecars checks that a malformed stored column is removed
// and rebuilt from the others, and that the lazy recovery still writes no blob sidecars.
func TestLazyBlobRecoveryRepairsAMalformedGloasColumnWithoutBlobSidecars(t *testing.T) {
	const malformed = 1
	var removals *removalRecordingColumnStorage
	r := startRecoveryWithPublisher(t, recoveryOptions{
		caplinConfig: &clparams.CaplinConfig{},
		supernode:    true,
		instrument: func(r *recoveryRun) {
			r.storeColumn(t, r.d.beaconConfig.NumberOfColumns/2)
			damaged := &damagedColumnReadStorage{
				DataColumnStorage: r.d.columnStorage,
				columns:           map[int64]bool{malformed: true},
				damage:            func(s *cltypes.DataColumnSidecar) { s.KzgProofs.Truncate(s.KzgProofs.Len() - 1) },
			}
			removals = &removalRecordingColumnStorage{DataColumnStorage: damaged}
			r.d.columnStorage = removals
			forkToGloasAt(t, r, recoveryTestSlot/clparams.MainnetBeaconConfig.SlotsPerEpoch)
		},
	})
	require.True(t, r.d.lazyBlobSidecars(recoveryTestSlot))

	requireBlobRecoveryReleased(t, r.d, r.root)

	require.Equal(t, []int64{malformed}, slices.Concat(removals.removed...))
	call := receiveRecoveredColumnsPublish(t, r.published)
	require.ElementsMatch(t, append(publishedColumnIndices(r.unstoredColumns()), malformed), publishedColumnIndices(call.sidecars))
	r.requireAllColumnsStored(t)
	r.requireNoBlobSidecars(t)
	r.requireNoCachedRecoveryResult(t)
}

func TestLazyImportColumnsFromBlobsSchedulesNoRecovery(t *testing.T) {
	cfg := elBlobsTestConfig(clparams.MainnetBeaconConfig.FarFutureEpoch)
	d := newELBlobsTestPeerDas(t, cfg, &clparams.CaplinConfig{})
	d.state.SetCustodyGroupCount(cfg.NumberOfCustodyGroups, func() uint64 { return 0 })
	require.True(t, d.state.IsSupernode())
	d.blobStorage = blob_storage.NewBlobStore(mdbxtest.NewTestDB(t, dbcfg.ChainDB), afero.NewMemMapFs())
	d.recoverBlobsQueue = make(chan recoverBlobsRequest, 1)
	block, root, blobs, proofs := elBlobsFixture(t, cfg, 2)

	_, err := d.ImportColumnsFromBlobs(t.Context(), block, blobs, proofs, nil)
	require.NoError(t, err)

	saved, err := d.columnStorage.GetSavedColumnIndex(t.Context(), block.Block.Slot, root)
	require.NoError(t, err)
	require.Len(t, saved, int(cfg.NumberOfColumns))
	require.Empty(t, d.recoverBlobsQueue)
	require.NotContains(t, d.isRecovering, root)
	_, found, err := d.blobStorage.ReadBlobSidecars(t.Context(), block.Block.Slot, root)
	require.NoError(t, err)
	require.False(t, found)
}

// dropColumnStorage never stores one column. A batch write stores the other columns and reports errColumnBatchFailed,
// or success with silent; a single write of the column fails.
type dropColumnStorage struct {
	blob_storage.DataColumnStorage
	column  uint64
	silent  bool
	batches atomic.Int32
}

func (s *dropColumnStorage) WriteColumnSidecarsBatch(ctx context.Context, blockRoot common.Hash, sidecars []*cltypes.DataColumnSidecar) error {
	s.batches.Add(1)
	others := slices.DeleteFunc(slices.Clone(sidecars), func(sidecar *cltypes.DataColumnSidecar) bool { return sidecar.Index == s.column })
	if err := s.DataColumnStorage.WriteColumnSidecarsBatch(ctx, blockRoot, others); err != nil || s.silent {
		return err
	}
	return errColumnBatchFailed
}

func (s *dropColumnStorage) WriteColumnSidecars(ctx context.Context, blockRoot common.Hash, columnIndex int64, sidecar *cltypes.DataColumnSidecar) error {
	if uint64(columnIndex) == s.column {
		return errColumnSingleFailed
	}
	return s.DataColumnStorage.WriteColumnSidecars(ctx, blockRoot, columnIndex, sidecar)
}

// TestLazyBlobRecoveryEndsAfterOneStoreAttempt checks that a column that the write did not store, also when the write
// reported success, does not make the worker retry the recovery.
func TestLazyBlobRecoveryEndsAfterOneStoreAttempt(t *testing.T) {
	for _, silent := range []bool{false, true} {
		t.Run(fmt.Sprintf("silent=%t", silent), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var columns *dropColumnStorage
				r := startRecoveryWithPublisher(t, recoveryOptions{
					caplinConfig: &clparams.CaplinConfig{},
					supernode:    true,
					unscheduled:  true,
					instrument: func(r *recoveryRun) {
						atFuluFromGenesis(r)
						columns = &dropColumnStorage{DataColumnStorage: r.d.columnStorage, column: r.d.beaconConfig.NumberOfColumns - 1, silent: silent}
						r.d.columnStorage = columns
					},
				})
				r.scheduleWithoutMetadata(t)

				requireBlobRecoveryReleased(t, r.d, r.root)

				require.Never(t, func() bool { return columns.batches.Load() != 1 }, 2*blobRecoveryValidationRetryInterval+100*time.Millisecond, 10*time.Millisecond, "column batch writes by the worker")
				saved, err := r.d.columnStorage.GetSavedColumnIndex(t.Context(), recoveryTestSlot, r.root)
				require.NoError(t, err)
				require.Len(t, saved, int(r.d.beaconConfig.NumberOfColumns)-1)
				require.NotContains(t, saved, columns.column)
				r.requireNoBlobSidecars(t)
				r.requireNoCachedRecoveryResult(t)
			})
		})
	}
}

// useBlobFiles gives the run a blob store on a file system of its own, and returns a function that removes the file of a
// blob sidecar, so a test can lose a file and keep the count row.
func useBlobFiles(t *testing.T, r *recoveryRun) (removeFile func(index uint64) error) {
	t.Helper()
	files := afero.NewMemMapFs()
	r.d.blobStorage = blob_storage.NewBlobStore(mdbxtest.NewTestDB(t, dbcfg.ChainDB), files)
	return func(index uint64) error {
		return files.Remove(fmt.Sprintf("%d/%s_%d", recoveryTestSlot/10_000, r.root.String(), index))
	}
}

// Outside lazy mode the count row is no proof that the blob files exist, so a retry of a failed blob write goes on
// when a file is missing under a positive row.
func TestBlobRecoveryRetriesAFailedBlobWriteThatLeftACountRowWithAMissingFile(t *testing.T) {
	var damageErr error
	r := startRecoveryWithPublisher(t, recoveryOptions{
		caplinConfig: &clparams.CaplinConfig{BlobPruningDisabled: true},
		supernode:    true,
		unscheduled:  true,
		instrument: func(r *recoveryRun) {
			atFuluFromGenesis(r)
			removeFile := useBlobFiles(t, r)
			store := r.d.blobStorage
			r.d.blobStorage = &failFirstBlobWriteStorage{BlobStorage: store, onFail: func() {
				damageErr = store.WriteBlobSidecars(t.Context(), r.root, r.blobs)
				if damageErr == nil {
					damageErr = removeFile(1)
				}
			}}
		},
	})
	r.scheduleWithoutMetadata(t)

	requireBlobRecoveryReleased(t, r.d, r.root)

	require.NoError(t, damageErr)
	r.requireBlobsRecovered(t)
}

func TestRecoveryDone(t *testing.T) {
	for _, tc := range []struct {
		name         string
		caplinConfig clparams.CaplinConfig
		supernode    bool
		prepare      func(t *testing.T, r *recoveryRun, removeFile func(index uint64) error)
		want         bool
	}{
		{name: "lazy with some columns", supernode: true},
		{name: "lazy with every column", supernode: true, want: true, prepare: func(t *testing.T, r *recoveryRun, _ func(uint64) error) {
			for _, sidecar := range r.unstoredColumns() {
				r.storeColumn(t, sidecar.Index)
			}
		}},
		{
			name: "supernode outside lazy mode with every blob file", caplinConfig: clparams.CaplinConfig{BlobPruningDisabled: true}, supernode: true, want: true,
			prepare: func(t *testing.T, r *recoveryRun, _ func(uint64) error) {
				require.NoError(t, r.d.blobStorage.WriteBlobSidecars(t.Context(), r.root, r.blobs))
			},
		},
		{
			name: "supernode outside lazy mode with a blob file missing", caplinConfig: clparams.CaplinConfig{BlobPruningDisabled: true}, supernode: true,
			prepare: func(t *testing.T, r *recoveryRun, removeFile func(uint64) error) {
				require.NoError(t, r.d.blobStorage.WriteBlobSidecars(t.Context(), r.root, r.blobs))
				require.NoError(t, removeFile(1))
			},
		},
		{name: "supernode outside lazy mode with no count row", caplinConfig: clparams.CaplinConfig{BlobPruningDisabled: true}, supernode: true},
		{
			name: "archive custody node with a blob file missing", caplinConfig: clparams.CaplinConfig{Retention: archiveBlobsRetention}, want: true,
			prepare: func(t *testing.T, r *recoveryRun, removeFile func(uint64) error) {
				require.NoError(t, r.d.blobStorage.WriteBlobSidecars(t.Context(), r.root, r.blobs))
				require.NoError(t, removeFile(1))
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var removeFile func(index uint64) error
			r := startRecoveryWithPublisher(t, recoveryOptions{caplinConfig: &tc.caplinConfig, supernode: tc.supernode, unscheduled: true, instrument: func(r *recoveryRun) {
				atFuluFromGenesis(r)
				removeFile = useBlobFiles(t, r)
			}})
			if tc.prepare != nil {
				tc.prepare(t, r, removeFile)
			}

			done, err := r.d.recoveryDone(t.Context(), recoveryTestSlot, r.root)

			require.NoError(t, err)
			require.Equal(t, tc.want, done)
		})
	}
}

func TestBlobRecoveryWritesBlobSidecarsOutsideLazyMode(t *testing.T) {
	for name, tc := range map[string]struct {
		caplinConfig clparams.CaplinConfig
		supernode    bool
	}{
		"archive supernode":           {clparams.CaplinConfig{Retention: archiveBlobsRetention}, true},
		"archive custody node":        {clparams.CaplinConfig{Retention: archiveBlobsRetention}, false},
		"immediate blobs backfilling": {clparams.CaplinConfig{ImmediateBlobsBackfilling: true}, true},
		"column keep slots":           {clparams.CaplinConfig{ColumnKeepSlots: 1}, true},
		"blob pruning disabled":       {clparams.CaplinConfig{BlobPruningDisabled: true}, true},
	} {
		t.Run(name, func(t *testing.T) {
			r := startRecoveryWithPublisher(t, recoveryOptions{caplinConfig: &tc.caplinConfig, supernode: tc.supernode, unscheduled: true, instrument: atFuluFromGenesis})
			r.scheduleWithoutMetadata(t)

			requireBlobRecoveryReleased(t, r.d, r.root)

			r.requireBlobsRecovered(t)
		})
	}
}

func TestLazyBlobSidecars(t *testing.T) {
	const fuluEpoch, gloasEpoch = 10, 20
	slotsPerEpoch := clparams.MainnetBeaconConfig.SlotsPerEpoch
	fuluSlot, gloasSlot, electraSlot := fuluEpoch*slotsPerEpoch, gloasEpoch*slotsPerEpoch, (fuluEpoch-1)*slotsPerEpoch

	for _, tc := range []struct {
		name        string
		slot        uint64
		custodyNode bool
		raiseSlot   uint64
		mutate      func(cfg *clparams.BeaconChainConfig, caplinConfig *clparams.CaplinConfig)
		want        bool
	}{
		{name: "fulu supernode", slot: fuluSlot, want: true},
		{name: "gloas supernode", slot: gloasSlot, want: true},
		{name: "slot before fulu", slot: electraSlot},
		{name: "archive blobs", slot: fuluSlot, mutate: func(_ *clparams.BeaconChainConfig, c *clparams.CaplinConfig) { c.Retention = archiveBlobsRetention }},
		{name: "immediate blobs backfilling", slot: fuluSlot, mutate: func(_ *clparams.BeaconChainConfig, c *clparams.CaplinConfig) { c.ImmediateBlobsBackfilling = true }},
		{name: "not a supernode", slot: fuluSlot, custodyNode: true},
		{name: "custody raised after the slot", slot: fuluSlot, raiseSlot: fuluSlot + 1},
		{name: "custody raised at the slot", slot: fuluSlot, raiseSlot: fuluSlot, want: true},
		{name: "column keep slots", slot: fuluSlot, mutate: func(_ *clparams.BeaconChainConfig, c *clparams.CaplinConfig) { c.ColumnKeepSlots = 1 }},
		{name: "blob pruning disabled", slot: fuluSlot, mutate: func(_ *clparams.BeaconChainConfig, c *clparams.CaplinConfig) { c.BlobPruningDisabled = true }},
		{name: "column window shorter than blob window", slot: fuluSlot, mutate: func(cfg *clparams.BeaconChainConfig, _ *clparams.CaplinConfig) {
			cfg.MinEpochsForDataColumnSidecarsRequests = cfg.MinEpochsForBlobSidecarsRequests - 1
		}},
		{name: "column window longer than blob window", slot: fuluSlot, want: true, mutate: func(cfg *clparams.BeaconChainConfig, _ *clparams.CaplinConfig) {
			cfg.MinEpochsForDataColumnSidecarsRequests = cfg.MinEpochsForBlobSidecarsRequests + 1
		}},
		{name: "block window shorter than blob window", slot: fuluSlot, mutate: func(cfg *clparams.BeaconChainConfig, _ *clparams.CaplinConfig) {
			cfg.MinEpochsForBlockRequestsConfig = cfg.MinEpochsForBlobSidecarsRequests - 1
		}},
		{name: "block window as long as blob window", slot: fuluSlot, want: true, mutate: func(cfg *clparams.BeaconChainConfig, _ *clparams.CaplinConfig) {
			cfg.MinEpochsForBlockRequestsConfig = cfg.MinEpochsForBlobSidecarsRequests
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := elBlobsTestConfig(gloasEpoch)
			cfg.FuluForkEpoch = fuluEpoch
			caplinConfig := &clparams.CaplinConfig{}
			if tc.mutate != nil {
				tc.mutate(cfg, caplinConfig)
			}
			d := newELBlobsTestPeerDas(t, cfg, caplinConfig)
			if !tc.custodyNode {
				d.state.SetCustodyGroupCount(cfg.NumberOfCustodyGroups, func() uint64 { return 0 })
			}
			require.Equal(t, !tc.custodyNode, d.state.IsSupernode())
			d.state.SetCustodyRaiseSlot(tc.raiseSlot)

			require.Equal(t, tc.want, d.lazyBlobSidecars(tc.slot))
		})
	}
}

func TestArchivedAvailabilityReadErrors(t *testing.T) {
	readErr := errors.New("storage unavailable")
	for _, tc := range []struct {
		name               string
		columnErr, blobErr error
		immediate          bool
		recovered          uint32
	}{
		{name: "column index", columnErr: readErr},
		{name: "blob count", blobErr: readErr, immediate: true},
		{name: "recovered blobs", columnErr: readErr, recovered: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			columns := blob_storage_mock_services.NewMockDataColumnStorage(ctrl)
			blobs := blob_storage_mock_services.NewMockBlobStorage(ctrl)
			root := common.Hash{1}
			columns.EXPECT().GetSavedColumnIndex(gomock.Any(), uint64(64), root).Return(nil, tc.columnErr)
			blobs.EXPECT().KzgCommitmentsCount(gomock.Any(), root).Return(tc.recovered, tc.blobErr)
			d := &peerdas{columnStorage: columns, blobStorage: blobs, beaconConfig: &clparams.MainnetBeaconConfig, caplinConfig: &clparams.CaplinConfig{Retention: clparams.CaplinRetention{Sidecars: clparams.CaplinFloor{Archive: !tc.immediate}}, ImmediateBlobsBackfilling: tc.immediate}}
			available, err := d.IsDataAvailable(64, root)
			require.Equal(t, tc.recovered > 0, available)
			if available {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, readErr)
			}
		})
	}
}
