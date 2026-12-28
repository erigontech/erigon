package das

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	peerdasstate "github.com/erigontech/erigon/cl/das/state"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
	blob_storage_mock_services "github.com/erigontech/erigon/cl/persistence/blob_storage/mock_services"
	"github.com/erigontech/erigon/cl/phase1/core/state/lru"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
)

// elBlobsFixture returns a Fulu block with n distinct dense blobs and the engine_getBlobsV2
// style response (blobs and per-cell proofs) for it.
func elBlobsFixture(t testing.TB, cfg *clparams.BeaconChainConfig, n int) (*cltypes.SignedBeaconBlock, common.Hash, [][]byte, [][][]byte) {
	t.Helper()
	return elBlobsFixtureOfVersion(t, cfg, clparams.FuluVersion, n)
}

func elBlobsFixtureOfVersion(t testing.TB, cfg *clparams.BeaconChainConfig, version clparams.StateVersion, n int) (*cltypes.SignedBeaconBlock, common.Hash, [][]byte, [][][]byte) {
	t.Helper()
	block := cltypes.NewSignedBeaconBlock(cfg, version)
	block.Block.Slot = 100
	blobs := make([][]byte, n)
	proofs := make([][][]byte, n)
	for i := range blobs {
		data := testBlobData(t, i, true)
		block.GetBlobKzgCommitments().Append((*cltypes.KZGCommitment)(&data.commitment))
		cellProofs := data.cellProofs
		blobs[i] = data.blob[:]
		for j := range cellProofs {
			proofs[i] = append(proofs[i], cellProofs[j][:])
		}
	}
	// A proof moved to another blob at the same cell index must not verify.
	for i := 1; i < n; i++ {
		for j := range proofs[i] {
			require.NotEqual(t, proofs[0][j], proofs[i][j], "blob %d cell %d", i, j)
		}
	}
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	return block, root, blobs, proofs
}

// elBlobsTestConfig returns a mainnet config with every fork up to Fulu active from genesis and Gloas from gloasForkEpoch.
func elBlobsTestConfig(gloasForkEpoch uint64) *clparams.BeaconChainConfig {
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch = 0, 0, 0, 0
	cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch = 0, 0, gloasForkEpoch
	return &cfg
}

func newELBlobsTestPeerDas(t testing.TB, cfg *clparams.BeaconChainConfig, caplinConfig *clparams.CaplinConfig) *peerdas {
	t.Helper()
	// The block and sidecar types read the global config. It is a mainnet copy so the fork epochs of cfg do not leak
	// into other tests.
	global := clparams.MainnetBeaconConfig
	initTestBeaconConfig(&global)
	networkConfig := clparams.NetworkConfigs[chainspec.MainnetChainID]
	state := peerdasstate.NewPeerDasState(cfg, &networkConfig)
	state.SetLocalNodeID(newCgcTestLocalNode(t))
	d := &peerdas{
		state:         state,
		beaconConfig:  cfg,
		caplinConfig:  caplinConfig,
		columnStorage: blob_storage.NewDataColumnStore(afero.NewMemMapFs(), cfg, beaconevents.NewEventEmitter()),
	}
	d.initBlobBuilds()
	return d
}

func TestImportColumnsFromBlobsStoresCustodyColumns(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	initTestBeaconConfig(&cfg)
	d := newELBlobsTestPeerDas(t, &cfg, &clparams.CaplinConfig{})
	block, root, blobs, proofs := elBlobsFixture(t, &cfg, 2)

	available, err := d.IsDataAvailable(block.Block.Slot, root)
	require.NoError(t, err)
	require.False(t, available)

	stored, err := d.ImportColumnsFromBlobs(t.Context(), block, blobs, proofs, nil)
	require.NoError(t, err)

	available, err = d.IsDataAvailable(block.Block.Slot, root)
	require.NoError(t, err)
	require.True(t, available)
	custody, err := d.state.GetMyCustodyColumns()
	require.NoError(t, err)
	saved, err := d.columnStorage.GetSavedColumnIndex(t.Context(), block.Block.Slot, root)
	require.NoError(t, err)
	require.Len(t, saved, len(custody))
	require.Len(t, stored, len(custody))
	for _, sidecar := range stored {
		require.True(t, custody[sidecar.Index])
	}
	for _, index := range saved {
		require.True(t, custody[index])
		sidecar, err := d.columnStorage.ReadColumnSidecarByColumnIndex(t.Context(), block.Block.Slot, root, int64(index))
		require.NoError(t, err)
		require.True(t, VerifyDataColumnSidecar(sidecar))
		require.True(t, VerifyDataColumnSidecarInclusionProof(sidecar))
		require.True(t, VerifyDataColumnSidecarKZGProofs(sidecar))
	}
}

func TestImportColumnsFromBlobsWritesCustodyColumnsInOneBatch(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	initTestBeaconConfig(&cfg)
	d := newELBlobsTestPeerDas(t, &cfg, &clparams.CaplinConfig{})
	columnStorage := blob_storage_mock_services.NewMockDataColumnStorage(gomock.NewController(t))
	d.columnStorage = columnStorage
	block, root, blobs, proofs := elBlobsFixture(t, &cfg, 2)
	custody, err := d.state.GetMyCustodyColumns()
	require.NoError(t, err)
	require.NotEmpty(t, custody)
	require.Less(t, len(custody), int(cfg.NumberOfColumns))
	var written []*cltypes.DataColumnSidecar
	columnStorage.EXPECT().WriteColumnSidecarsBatch(gomock.Any(), root, gomock.Any()).
		DoAndReturn(func(_ context.Context, _ common.Hash, sidecars []*cltypes.DataColumnSidecar) error {
			written = sidecars
			return nil
		}).Times(1)

	stored, err := d.ImportColumnsFromBlobs(t.Context(), block, blobs, proofs, nil)
	require.NoError(t, err)

	require.Len(t, written, len(custody))
	for _, sidecar := range written {
		require.True(t, custody[sidecar.Index])
	}
	require.Equal(t, written, stored)
}

func TestImportColumnsFromBlobsWritesColumnsOneAtATimeAfterAFailedBatch(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	initTestBeaconConfig(&cfg)
	d := newELBlobsTestPeerDas(t, &cfg, &clparams.CaplinConfig{})
	d.columnStorage = &failingColumnBatch{DataColumnStorage: d.columnStorage}
	block, root, blobs, proofs := elBlobsFixture(t, &cfg, 2)
	custody, err := d.state.GetMyCustodyColumns()
	require.NoError(t, err)
	want := slices.Collect(maps.Keys(custody))

	toPublish, err := d.ImportColumnsFromBlobs(t.Context(), block, blobs, proofs, nil)
	require.NoError(t, err)

	require.ElementsMatch(t, want, publishedColumnIndices(toPublish))
	saved, err := d.columnStorage.GetSavedColumnIndex(t.Context(), block.Block.Slot, root)
	require.NoError(t, err)
	require.ElementsMatch(t, want, saved)
}

func TestImportColumnsFromBlobsReturnsTheErrorOfAFailedSingleWrite(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	initTestBeaconConfig(&cfg)
	d := newELBlobsTestPeerDas(t, &cfg, &clparams.CaplinConfig{Retention: archiveBlobsRetention})
	const unwritable = 5
	d.columnStorage = &failingColumnBatch{DataColumnStorage: d.columnStorage, failSingle: map[uint64]bool{unwritable: true}}
	d.blobStorage = blob_storage.NewBlobStore(mdbxtest.NewTestDB(t, dbcfg.ChainDB), afero.NewMemMapFs())
	d.recoverBlobsQueue = make(chan recoverBlobsRequest, 1)
	block, root, blobs, proofs := elBlobsFixture(t, &cfg, 2)

	toPublish, err := d.ImportColumnsFromBlobs(t.Context(), block, blobs, proofs, nil)

	require.Nil(t, toPublish)
	require.ErrorIs(t, err, errColumnBatchFailed)
	require.ErrorIs(t, err, errColumnSingleFailed)
	saved, err := d.columnStorage.GetSavedColumnIndex(t.Context(), block.Block.Slot, root)
	require.NoError(t, err)
	require.NotContains(t, saved, uint64(unwritable))
	require.Len(t, saved, int(cfg.NumberOfColumns)-1)
	requireRecoveryScheduled(t, d, block.Block.Slot, root)
}

func requireRecoveryScheduled(t *testing.T, d *peerdas, slot uint64, root common.Hash) {
	t.Helper()
	require.Len(t, d.recoverBlobsQueue, 1)
	request := <-d.recoverBlobsQueue
	require.Equal(t, root, request.blockRoot)
	require.Equal(t, slot, request.slot)
}

type statCountingFs struct {
	afero.Fs
	stats atomic.Int32
}

func (f *statCountingFs) Stat(name string) (os.FileInfo, error) {
	f.stats.Add(1)
	return f.Fs.Stat(name)
}

func TestIsDataAvailableReadsOnlyCustodyColumns(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	initTestBeaconConfig(&cfg)
	d := newELBlobsTestPeerDas(t, &cfg, &clparams.CaplinConfig{})
	fs := &statCountingFs{Fs: afero.NewMemMapFs()}
	d.columnStorage = blob_storage.NewDataColumnStore(fs, &cfg, beaconevents.NewEventEmitter())
	block, root, blobs, proofs := elBlobsFixture(t, &cfg, 1)
	custody, err := d.state.GetMyCustodyColumns()
	require.NoError(t, err)
	require.Less(t, len(custody), int(cfg.NumberOfColumns))

	available, err := d.IsDataAvailable(block.Block.Slot, root)
	require.NoError(t, err)
	require.False(t, available)
	require.Equal(t, int32(1), fs.stats.Load(), "the check must stop at the first missing custody column")

	_, err = d.ImportColumnsFromBlobs(t.Context(), block, blobs, proofs, nil)
	require.NoError(t, err)
	fs.stats.Store(0)
	available, err = d.IsDataAvailable(block.Block.Slot, root)
	require.NoError(t, err)
	require.True(t, available)
	require.Equal(t, int32(len(custody)), fs.stats.Load())
}

func TestImportColumnsFromBlobsStoresAllColumnsInArchiveMode(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	initTestBeaconConfig(&cfg)
	d := newELBlobsTestPeerDas(t, &cfg, &clparams.CaplinConfig{Retention: archiveBlobsRetention})
	d.blobStorage = blob_storage.NewBlobStore(mdbxtest.NewTestDB(t, dbcfg.ChainDB), afero.NewMemMapFs())
	d.recoverBlobsQueue = make(chan recoverBlobsRequest, 1)
	block, root, blobs, proofs := elBlobsFixture(t, &cfg, 2)

	toPublish, err := d.ImportColumnsFromBlobs(t.Context(), block, blobs, proofs, nil)
	require.NoError(t, err)

	saved, err := d.columnStorage.GetSavedColumnIndex(t.Context(), block.Block.Slot, root)
	require.NoError(t, err)
	require.Len(t, saved, int(cfg.NumberOfColumns))
	require.Len(t, toPublish, int(cfg.NumberOfColumns))
	requireRecoveryScheduled(t, d, block.Block.Slot, root)
}

// Without a custody set the node subscribes to no column subnet: it keeps every column and publishes none.
func TestImportColumnsFromBlobsStoresAllColumnsOnCustodyLookupError(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	initTestBeaconConfig(&cfg)
	d := newELBlobsTestPeerDas(t, &cfg, &clparams.CaplinConfig{})
	d.state.SetCustodyGroupCount(cfg.NumberOfCustodyGroups+1, func() uint64 { return 0 })
	block, root, blobs, proofs := elBlobsFixture(t, &cfg, 2)

	toPublish, err := d.ImportColumnsFromBlobs(t.Context(), block, blobs, proofs, nil)
	require.NoError(t, err)

	saved, err := d.columnStorage.GetSavedColumnIndex(t.Context(), block.Block.Slot, root)
	require.NoError(t, err)
	require.Len(t, saved, int(cfg.NumberOfColumns))
	require.Empty(t, toPublish)
}

// An archive node subscribes to every column subnet whatever its custody set.
func TestImportColumnsFromBlobsPublishesAllColumnsInArchiveModeOnCustodyLookupError(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	initTestBeaconConfig(&cfg)
	d := newELBlobsTestPeerDas(t, &cfg, &clparams.CaplinConfig{Retention: archiveBlobsRetention})
	d.blobStorage = blob_storage.NewBlobStore(mdbxtest.NewTestDB(t, dbcfg.ChainDB), afero.NewMemMapFs())
	d.recoverBlobsQueue = make(chan recoverBlobsRequest, 1)
	d.state.SetCustodyGroupCount(cfg.NumberOfCustodyGroups+1, func() uint64 { return 0 })
	_, err := d.state.GetMyCustodyColumns()
	require.Error(t, err)
	block, _, blobs, proofs := elBlobsFixture(t, &cfg, 2)

	toPublish, err := d.ImportColumnsFromBlobs(t.Context(), block, blobs, proofs, nil)
	require.NoError(t, err)

	require.Len(t, toPublish, int(cfg.NumberOfColumns))
}

func TestImportColumnsFromBlobsStoresAllColumnsWithoutLocalNode(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	initTestBeaconConfig(&cfg)
	d := newELBlobsTestPeerDas(t, &cfg, &clparams.CaplinConfig{})
	networkConfig := clparams.NetworkConfigs[chainspec.MainnetChainID]
	d.state = peerdasstate.NewPeerDasState(&cfg, &networkConfig)
	block, root, blobs, proofs := elBlobsFixture(t, &cfg, 2)

	toPublish, err := d.ImportColumnsFromBlobs(t.Context(), block, blobs, proofs, nil)
	require.NoError(t, err)

	saved, err := d.columnStorage.GetSavedColumnIndex(t.Context(), block.Block.Slot, root)
	require.NoError(t, err)
	require.Len(t, saved, int(cfg.NumberOfColumns))
	require.Empty(t, toPublish)
}

func TestImportColumnsFromBlobsRejectsUnusableResponses(t *testing.T) {
	tests := map[string]func(blobs [][]byte, proofs [][][]byte) ([][]byte, [][][]byte){
		"missing blob":      func(b [][]byte, p [][][]byte) ([][]byte, [][][]byte) { return b[:1], p[:1] },
		"empty entry":       func(b [][]byte, p [][][]byte) ([][]byte, [][][]byte) { b[1] = nil; return b, p },
		"short blob":        func(b [][]byte, p [][][]byte) ([][]byte, [][][]byte) { b[1] = b[1][:100]; return b, p },
		"missing proofs":    func(b [][]byte, p [][][]byte) ([][]byte, [][][]byte) { p[1] = p[1][:1]; return b, p },
		"short proof":       func(b [][]byte, p [][][]byte) ([][]byte, [][][]byte) { p[1][3] = p[1][3][:47]; return b, p },
		"extra blob":        func(b [][]byte, p [][][]byte) ([][]byte, [][][]byte) { return append(b, b[0]), append(p, p[0]) },
		"extra blob only":   func(b [][]byte, p [][][]byte) ([][]byte, [][][]byte) { return append(b, b[0]), p },
		"extra proofs only": func(b [][]byte, p [][][]byte) ([][]byte, [][][]byte) { return b, append(p, p[0]) },
	}
	for _, version := range []clparams.StateVersion{clparams.FuluVersion, clparams.GloasVersion} {
		cfg := elBlobsTestConfig(0)
		if version == clparams.FuluVersion {
			cfg.GloasForkEpoch = cfg.FarFutureEpoch
		}
		for name, corrupt := range tests {
			t.Run(fmt.Sprintf("%s/%s", version, name), func(t *testing.T) {
				d := newELBlobsTestPeerDas(t, cfg, &clparams.CaplinConfig{})
				block, root, blobs, proofs := elBlobsFixtureOfVersion(t, cfg, version, 2)
				blobs, proofs = corrupt(blobs, proofs)

				_, err := d.ImportColumnsFromBlobs(t.Context(), block, blobs, proofs, func([]*cltypes.DataColumnSidecar) {
					t.Fatal("claimed the columns of an unusable response")
				})
				require.Error(t, err)

				saved, err := d.columnStorage.GetSavedColumnIndex(t.Context(), block.Block.Slot, root)
				require.NoError(t, err)
				require.Empty(t, saved)
			})
		}
	}
}

// The EL verifies cell proofs when it admits a blob transaction, so the columns are built from its
// response as is (Fulu p2p: clients SHOULD skip verification of blobs from the local EL).
func TestImportColumnsFromBlobsTrustsELCellProofs(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	initTestBeaconConfig(&cfg)
	d := newELBlobsTestPeerDas(t, &cfg, &clparams.CaplinConfig{Retention: archiveBlobsRetention})
	d.blobStorage = blob_storage.NewBlobStore(mdbxtest.NewTestDB(t, dbcfg.ChainDB), afero.NewMemMapFs())
	d.recoverBlobsQueue = make(chan recoverBlobsRequest, 1)
	block, root, blobs, proofs := elBlobsFixture(t, &cfg, 2)
	proofs[0][5] = proofs[0][6]

	_, err := d.ImportColumnsFromBlobs(t.Context(), block, blobs, proofs, nil)
	require.NoError(t, err)

	sidecar, err := d.columnStorage.ReadColumnSidecarByColumnIndex(t.Context(), block.Block.Slot, root, 5)
	require.NoError(t, err)
	require.Equal(t, proofs[0][5], sidecar.KzgProofs.Get(0)[:])
}

func TestImportColumnsFromBlobsSupernodeSchedulesRecovery(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	initTestBeaconConfig(&cfg)
	d := newELBlobsTestPeerDas(t, &cfg, &clparams.CaplinConfig{})
	d.state.SetCustodyGroupCount(cfg.NumberOfCustodyGroups, func() uint64 { return 0 })
	require.True(t, d.state.IsSupernode())
	d.blobStorage = blob_storage.NewBlobStore(mdbxtest.NewTestDB(t, dbcfg.ChainDB), afero.NewMemMapFs())
	d.recoverBlobsQueue = make(chan recoverBlobsRequest, 1)
	block, root, blobs, proofs := elBlobsFixture(t, &cfg, 2)

	_, err := d.ImportColumnsFromBlobs(t.Context(), block, blobs, proofs, nil)
	require.NoError(t, err)

	requireRecoveryScheduled(t, d, block.Block.Slot, root)
}

func TestImportColumnsFromBlobsPublishesAllColumnsWhenSubscribedToAllTopics(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	initTestBeaconConfig(&cfg)
	d := newELBlobsTestPeerDas(t, &cfg, &clparams.CaplinConfig{SubscribeAllTopics: true})
	block, root, blobs, proofs := elBlobsFixture(t, &cfg, 2)

	toPublish, err := d.ImportColumnsFromBlobs(t.Context(), block, blobs, proofs, nil)
	require.NoError(t, err)

	require.Len(t, toPublish, int(cfg.NumberOfColumns))
	custody, err := d.state.GetMyCustodyColumns()
	require.NoError(t, err)
	saved, err := d.columnStorage.GetSavedColumnIndex(t.Context(), block.Block.Slot, root)
	require.NoError(t, err)
	require.Len(t, saved, len(custody))
	for _, index := range saved {
		require.True(t, custody[index])
	}
}

func TestImportColumnsFromBlobsBuildsGloasSidecars(t *testing.T) {
	cfg := elBlobsTestConfig(0)
	d := newELBlobsTestPeerDas(t, cfg, &clparams.CaplinConfig{})
	block, root, blobs, proofs := elBlobsFixtureOfVersion(t, cfg, clparams.GloasVersion, 2)
	commitments := block.GetBlobKzgCommitments()

	toPublish, err := d.ImportColumnsFromBlobs(t.Context(), block, blobs, proofs, nil)
	require.NoError(t, err)

	custody, err := d.state.GetMyCustodyColumns()
	require.NoError(t, err)
	require.Len(t, toPublish, len(custody))
	saved, err := d.columnStorage.GetSavedColumnIndex(t.Context(), block.Block.Slot, root)
	require.NoError(t, err)
	require.Len(t, saved, len(custody))
	for _, sidecar := range toPublish {
		require.True(t, custody[sidecar.Index])
		require.Equal(t, clparams.GloasVersion, sidecar.Version())
		require.Equal(t, block.Block.Slot, sidecar.Slot)
		require.Equal(t, root, sidecar.BeaconBlockRoot)
		require.Nil(t, sidecar.SignedBlockHeader)
		require.Nil(t, sidecar.KzgCommitments)
		require.Nil(t, sidecar.KzgCommitmentsInclusionProof)
		require.Equal(t, len(blobs), sidecar.Column.Len())
		require.Equal(t, len(blobs), sidecar.KzgProofs.Len())
		for i := range blobs {
			require.Equal(t, proofs[i][sidecar.Index], sidecar.KzgProofs.Get(i)[:])
		}
		encoded, err := sidecar.EncodeSSZ(nil)
		require.NoError(t, err)

		decoded := cltypes.NewDataColumnSidecarWithVersion(clparams.GloasVersion)
		require.NoError(t, decoded.DecodeSSZ(encoded, int(clparams.GloasVersion)))
		reencoded, err := decoded.EncodeSSZ(nil)
		require.NoError(t, err)
		require.Equal(t, encoded, reencoded)

		fromStorage, err := d.columnStorage.ReadColumnSidecarByColumnIndex(t.Context(), block.Block.Slot, root, int64(sidecar.Index))
		require.NoError(t, err)
		storedEncoded, err := fromStorage.EncodeSSZ(nil)
		require.NoError(t, err)
		require.Equal(t, encoded, storedEncoded)
		require.True(t, VerifyDataColumnSidecarWithCommitments(fromStorage, commitments))
		require.True(t, VerifyDataColumnSidecarKZGProofsWithCommitments(fromStorage, commitments))
	}
}

func TestImportColumnsFromBlobsBuildsSidecarsOfTheBlockForkAtTheGloasBoundary(t *testing.T) {
	const gloasForkEpoch = 10
	cfg := elBlobsTestConfig(gloasForkEpoch)
	d := newELBlobsTestPeerDas(t, cfg, &clparams.CaplinConfig{})
	gloasSlot := gloasForkEpoch * cfg.SlotsPerEpoch
	for _, test := range []struct {
		version clparams.StateVersion
		slot    uint64
	}{
		{clparams.FuluVersion, gloasSlot - 1},
		{clparams.GloasVersion, gloasSlot},
	} {
		t.Run(test.version.String(), func(t *testing.T) {
			block, _, blobs, proofs := elBlobsFixtureOfVersion(t, cfg, test.version, 2)
			block.Block.Slot = test.slot
			root, err := block.Block.HashSSZ()
			require.NoError(t, err)

			toPublish, err := d.ImportColumnsFromBlobs(t.Context(), block, blobs, proofs, nil)
			require.NoError(t, err)

			require.NotEmpty(t, toPublish)
			isFulu := test.version == clparams.FuluVersion
			for _, sidecar := range toPublish {
				require.Equal(t, isFulu, sidecar.SignedBlockHeader != nil)
				require.Equal(t, !isFulu, sidecar.Version() == clparams.GloasVersion)
				fromStorage, err := d.columnStorage.ReadColumnSidecarByColumnIndex(t.Context(), test.slot, root, int64(sidecar.Index))
				require.NoError(t, err)
				require.Equal(t, test.version, fromStorage.Version())
				encoded, err := sidecar.EncodeSSZ(nil)
				require.NoError(t, err)
				storedEncoded, err := fromStorage.EncodeSSZ(nil)
				require.NoError(t, err)
				require.Equal(t, encoded, storedEncoded)
			}
		})
	}
}

func TestImportColumnsFromBlobsStoresAndPublishesAllGloasColumnsInArchiveMode(t *testing.T) {
	cfg := elBlobsTestConfig(0)
	d := newELBlobsTestPeerDas(t, cfg, &clparams.CaplinConfig{Retention: archiveBlobsRetention})
	d.blobStorage = blob_storage.NewBlobStore(mdbxtest.NewTestDB(t, dbcfg.ChainDB), afero.NewMemMapFs())
	d.recoverBlobsQueue = make(chan recoverBlobsRequest, 1)
	block, root, blobs, proofs := elBlobsFixtureOfVersion(t, cfg, clparams.GloasVersion, 2)

	toPublish, err := d.ImportColumnsFromBlobs(t.Context(), block, blobs, proofs, nil)
	require.NoError(t, err)

	saved, err := d.columnStorage.GetSavedColumnIndex(t.Context(), block.Block.Slot, root)
	require.NoError(t, err)
	require.Len(t, saved, int(cfg.NumberOfColumns))
	require.Len(t, toPublish, int(cfg.NumberOfColumns))
	requireRecoveryScheduled(t, d, block.Block.Slot, root)
}

func TestImportColumnsFromBlobsRejectsBlockWithoutCommitmentList(t *testing.T) {
	cfg := elBlobsTestConfig(0)
	tests := map[string]struct {
		version clparams.StateVersion
		strip   func(*cltypes.SignedBeaconBlock)
	}{
		"gloas without bid":         {clparams.GloasVersion, func(b *cltypes.SignedBeaconBlock) { b.Block.Body.SignedExecutionPayloadBid = nil }},
		"gloas without bid message": {clparams.GloasVersion, func(b *cltypes.SignedBeaconBlock) { b.Block.Body.SignedExecutionPayloadBid.Message = nil }},
		"fulu nil commitments":      {clparams.FuluVersion, func(b *cltypes.SignedBeaconBlock) { b.Block.Body.BlobKzgCommitments = nil }},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			d := newELBlobsTestPeerDas(t, cfg, &clparams.CaplinConfig{})
			block, _, blobs, proofs := elBlobsFixtureOfVersion(t, cfg, test.version, 2)
			test.strip(block)

			require.NotPanics(t, func() {
				_, err := d.ImportColumnsFromBlobs(t.Context(), block, blobs, proofs, nil)
				require.Error(t, err)
			})
		})
	}
}

// The recovery worker reads a Gloas block's commitments and header from fork choice, so it runs for a block that fork
// choice holds.
func TestImportColumnsFromBlobsGloasRecoveryRunsForBlockInForkChoice(t *testing.T) {
	cfg := elBlobsTestConfig(0)
	d := newELBlobsTestPeerDas(t, cfg, &clparams.CaplinConfig{Retention: archiveBlobsRetention})
	d.blobStorage = blob_storage.NewBlobStore(mdbxtest.NewTestDB(t, dbcfg.ChainDB), afero.NewMemMapFs())
	d.recoverBlobsQueue = make(chan recoverBlobsRequest, 1)
	gloasDataCache, err := lru.New[common.Hash, *gloasBlockData]("testGloasData", 1)
	require.NoError(t, err)
	d.gloasDataCache = gloasDataCache
	block, root, blobs, proofs := elBlobsFixtureOfVersion(t, cfg, clparams.GloasVersion, 2)
	d.forkChoice = forkChoiceBlocks{root: block}
	clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
	clock.EXPECT().GetSlotTime(gomock.Any()).Return(time.Unix(0, 0)).AnyTimes()
	d.ethClock = clock

	_, err = d.ImportColumnsFromBlobs(t.Context(), block, blobs, proofs, nil)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		d.blobsRecoverWorker(ctx)
		close(done)
	}()
	t.Cleanup(func() { cancel(); <-done })

	require.Eventually(t, func() bool { return d.IsBlobAlreadyRecovered(root) }, 30*time.Second, 20*time.Millisecond)
}

func requireSameColumns(t testing.TB, expected, actual []*cltypes.DataColumnSidecar) {
	t.Helper()
	require.Len(t, actual, len(expected))
	for i := range expected {
		require.Same(t, expected[i], actual[i])
	}
}

func TestImportColumnsFromBlobsClaimsBeforeTheWrite(t *testing.T) {
	cfg := elBlobsTestConfig(0)
	d := newELBlobsTestPeerDas(t, cfg, &clparams.CaplinConfig{})
	columnStorage := blob_storage_mock_services.NewMockDataColumnStorage(gomock.NewController(t))
	d.columnStorage = columnStorage
	block, root, blobs, proofs := elBlobsFixtureOfVersion(t, cfg, clparams.GloasVersion, 2)
	var events []string
	var claimed, written []*cltypes.DataColumnSidecar
	columnStorage.EXPECT().WriteColumnSidecarsBatch(gomock.Any(), root, gomock.Any()).
		DoAndReturn(func(_ context.Context, _ common.Hash, sidecars []*cltypes.DataColumnSidecar) error {
			events = append(events, "write")
			written = sidecars
			return nil
		}).Times(1)

	toPublish, err := d.ImportColumnsFromBlobs(t.Context(), block, blobs, proofs, func(sidecars []*cltypes.DataColumnSidecar) {
		events = append(events, "claim")
		claimed = sidecars
	})
	require.NoError(t, err)

	require.Equal(t, []string{"claim", "write"}, events)
	require.NotEmpty(t, claimed)
	requireSameColumns(t, written, claimed)
	requireSameColumns(t, written, toPublish)
}

func TestImportColumnsFromBlobsReturnsThePublicationSetWithTheWriteErrorWhenClaiming(t *testing.T) {
	cfg := elBlobsTestConfig(0)
	d := newELBlobsTestPeerDas(t, cfg, &clparams.CaplinConfig{})
	columnStorage := blob_storage_mock_services.NewMockDataColumnStorage(gomock.NewController(t))
	d.columnStorage = columnStorage
	block, root, blobs, proofs := elBlobsFixtureOfVersion(t, cfg, clparams.GloasVersion, 2)
	writeErr := errors.New("write failed")
	var claimed []*cltypes.DataColumnSidecar
	columnStorage.EXPECT().WriteColumnSidecarsBatch(gomock.Any(), root, gomock.Any()).Return(errors.New("batch write failed")).Times(1)
	columnStorage.EXPECT().WriteColumnSidecars(gomock.Any(), root, gomock.Any(), gomock.Any()).Return(writeErr).MinTimes(1)

	toPublish, err := d.ImportColumnsFromBlobs(t.Context(), block, blobs, proofs, func(sidecars []*cltypes.DataColumnSidecar) { claimed = sidecars })

	require.ErrorIs(t, err, writeErr)
	require.NotEmpty(t, claimed)
	requireSameColumns(t, claimed, toPublish)
}

var errRenameFailed = errors.New("rename failed")

// renameFailingFs fails every Rename onto a pack, so a batch write fails as a whole. It counts the other Renames
// and fails them from the failAt-th on, which leaves the earlier ones durable.
type renameFailingFs struct {
	afero.Fs
	failAt  int32
	renames atomic.Int32
}

func (f *renameFailingFs) Rename(oldname, newname string) error {
	if strings.HasSuffix(newname, ".pack") || f.renames.Add(1) >= f.failAt {
		return errRenameFailed
	}
	return f.Fs.Rename(oldname, newname)
}

// newPartialWriteImport returns a node whose column write fails after storedColumns columns are stored. The node is a
// supernode without archive retention if supernode is set, and an archive node otherwise.
func newPartialWriteImport(t *testing.T, version clparams.StateVersion, storedColumns int, supernode bool) (*peerdas, importFixture) {
	t.Helper()
	cfg := elBlobsTestConfig(0)
	if version == clparams.FuluVersion {
		cfg.GloasForkEpoch = cfg.FarFutureEpoch
	}
	d := newELBlobsTestPeerDas(t, cfg, &clparams.CaplinConfig{Retention: archiveBlobsRetention})
	if supernode {
		d.caplinConfig = &clparams.CaplinConfig{}
		d.state.SetCustodyGroupCount(cfg.NumberOfCustodyGroups, func() uint64 { return 0 })
		require.True(t, d.state.IsSupernode())
		require.False(t, d.IsArchivedMode())
	}
	fs := &renameFailingFs{Fs: afero.NewMemMapFs(), failAt: int32(storedColumns) + 1}
	d.columnStorage = blob_storage.NewDataColumnStore(fs, cfg, beaconevents.NewEventEmitter())
	d.blobStorage = blob_storage.NewBlobStore(mdbxtest.NewTestDB(t, dbcfg.ChainDB), afero.NewMemMapFs())
	d.recoverBlobsQueue = make(chan recoverBlobsRequest, 1)
	block, root, blobs, proofs := elBlobsFixtureOfVersion(t, cfg, version, 2)
	return d, importFixture{block: block, root: root, blobs: blobs, proofs: proofs}
}

type importFixture struct {
	block  *cltypes.SignedBeaconBlock
	root   common.Hash
	blobs  [][]byte
	proofs [][][]byte
}

func TestImportColumnsFromBlobsSchedulesRecoveryAfterAPartialWriteWhenClaiming(t *testing.T) {
	d, f := newPartialWriteImport(t, clparams.GloasVersion, 64, false)

	toPublish, err := d.ImportColumnsFromBlobs(t.Context(), f.block, f.blobs, f.proofs, func([]*cltypes.DataColumnSidecar) {})

	require.ErrorIs(t, err, errRenameFailed)
	require.Len(t, toPublish, int(d.beaconConfig.NumberOfColumns))
	saved, err := d.columnStorage.GetSavedColumnIndex(t.Context(), f.block.Block.Slot, f.root)
	require.NoError(t, err)
	require.Len(t, saved, int(d.beaconConfig.NumberOfColumns)/2)
	requireRecoveryScheduled(t, d, f.block.Block.Slot, f.root)
}

func TestImportColumnsFromBlobsWithoutClaimKeepsTheWriteErrorResult(t *testing.T) {
	fromBlock := func(t *testing.T, d *peerdas, f importFixture) ([]*cltypes.DataColumnSidecar, error) {
		return d.ImportColumnsFromBlobs(t.Context(), f.block, f.blobs, f.proofs, nil)
	}
	fromColumn := func(t *testing.T, d *peerdas, f importFixture) ([]*cltypes.DataColumnSidecar, error) {
		cellsAndProofs, err := d.cellsOfBlobs(len(f.blobs), f.blobs, f.proofs)
		require.NoError(t, err)
		columns, err := fuluDataColumnSidecars(f.block, f.block.GetBlobKzgCommitments(), cellsAndProofs)
		require.NoError(t, err)
		return d.ImportFuluColumnsFromBlobs(t.Context(), columns[0], f.blobs, f.proofs)
	}
	for name, tc := range map[string]struct {
		importColumns func(*testing.T, *peerdas, importFixture) ([]*cltypes.DataColumnSidecar, error)
		storedColumns int
		supernode     bool
		scheduled     bool
	}{
		"block, half of the columns":       {importColumns: fromBlock, storedColumns: 64, scheduled: true},
		"block, under half of columns":     {importColumns: fromBlock, storedColumns: 63},
		"column, half of the columns":      {importColumns: fromColumn, storedColumns: 64, scheduled: true},
		"column, under half of columns":    {importColumns: fromColumn, storedColumns: 63},
		"supernode, half of the columns":   {importColumns: fromBlock, storedColumns: 64, supernode: true, scheduled: true},
		"supernode, under half of columns": {importColumns: fromBlock, storedColumns: 63, supernode: true},
	} {
		t.Run(name, func(t *testing.T) {
			d, f := newPartialWriteImport(t, clparams.FuluVersion, tc.storedColumns, tc.supernode)

			toPublish, err := tc.importColumns(t, d, f)

			require.ErrorIs(t, err, errRenameFailed)
			require.Nil(t, toPublish)
			saved, err := d.columnStorage.GetSavedColumnIndex(t.Context(), f.block.Block.Slot, f.root)
			require.NoError(t, err)
			require.Len(t, saved, tc.storedColumns)
			if !tc.scheduled {
				require.Empty(t, d.recoverBlobsQueue)
				return
			}
			requireRecoveryScheduled(t, d, f.block.Block.Slot, f.root)
		})
	}
}

func TestImportColumnsFromBlobsWithoutClaimChoosesThePublicationSetAfterTheWrite(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	initTestBeaconConfig(&cfg)
	d := newELBlobsTestPeerDas(t, &cfg, &clparams.CaplinConfig{})
	columnStorage := blob_storage_mock_services.NewMockDataColumnStorage(gomock.NewController(t))
	d.columnStorage = columnStorage
	block, root, blobs, proofs := elBlobsFixture(t, &cfg, 2)
	columnStorage.EXPECT().WriteColumnSidecarsBatch(gomock.Any(), root, gomock.Any()).
		DoAndReturn(func(context.Context, common.Hash, []*cltypes.DataColumnSidecar) error {
			d.state.SetCustodyGroupCount(cfg.NumberOfCustodyGroups+1, func() uint64 { return 0 })
			return nil
		}).Times(1)

	toPublish, err := d.ImportColumnsFromBlobs(t.Context(), block, blobs, proofs, nil)
	require.NoError(t, err)

	require.Empty(t, toPublish)
}

func TestImportColumnsFromBlobsClaimsExactlyTheStoredColumnsToPublish(t *testing.T) {
	cfg := elBlobsTestConfig(0)
	allColumns := func(map[uint64]bool) map[uint64]bool {
		all := make(map[uint64]bool, cfg.NumberOfColumns)
		for index := range cfg.NumberOfColumns {
			all[index] = true
		}
		return all
	}
	for name, tc := range map[string]struct {
		caplinConfig clparams.CaplinConfig
		custodyError bool
		expected     func(custody map[uint64]bool) map[uint64]bool
	}{
		"custody node":         {expected: func(custody map[uint64]bool) map[uint64]bool { return custody }},
		"subscribe all topics": {caplinConfig: clparams.CaplinConfig{SubscribeAllTopics: true}, expected: func(custody map[uint64]bool) map[uint64]bool { return custody }},
		"archive":              {caplinConfig: clparams.CaplinConfig{Retention: archiveBlobsRetention}, expected: allColumns},
		"custody lookup error": {custodyError: true},
	} {
		t.Run(name, func(t *testing.T) {
			d := newELBlobsTestPeerDas(t, cfg, &tc.caplinConfig)
			d.blobStorage = blob_storage.NewBlobStore(mdbxtest.NewTestDB(t, dbcfg.ChainDB), afero.NewMemMapFs())
			d.recoverBlobsQueue = make(chan recoverBlobsRequest, 1)
			custody, err := d.state.GetMyCustodyColumns()
			require.NoError(t, err)
			require.Less(t, len(custody), int(cfg.NumberOfColumns))
			if tc.custodyError {
				d.state.SetCustodyGroupCount(cfg.NumberOfCustodyGroups+1, func() uint64 { return 0 })
			}
			block, _, blobs, proofs := elBlobsFixtureOfVersion(t, cfg, clparams.GloasVersion, 2)
			claims := 0
			claimed := map[uint64]bool{}

			_, err = d.ImportColumnsFromBlobs(t.Context(), block, blobs, proofs, func(sidecars []*cltypes.DataColumnSidecar) {
				claims++
				for _, sidecar := range sidecars {
					claimed[sidecar.Index] = true
				}
			})
			require.NoError(t, err)

			if tc.expected == nil {
				require.Zero(t, claims)
				return
			}
			require.Equal(t, 1, claims)
			require.Equal(t, tc.expected(custody), claimed)
		})
	}
}

// A Fulu column carries the header, commitments and inclusion proof of its block, so the columns built from it are the
// ones built from the block.
func TestImportFuluColumnsFromBlobsOfAColumnBuildsTheBlockColumns(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	initTestBeaconConfig(&cfg)
	// Both instances return every column they build.
	allColumns := &clparams.CaplinConfig{SubscribeAllTopics: true}
	block, root, blobs, proofs := elBlobsFixture(t, &cfg, 2)
	fromBlock, err := newELBlobsTestPeerDas(t, &cfg, allColumns).ImportColumnsFromBlobs(t.Context(), block, blobs, proofs, nil)
	require.NoError(t, err)
	require.Len(t, fromBlock, int(cfg.NumberOfColumns))

	d := newELBlobsTestPeerDas(t, &cfg, allColumns)
	fromColumn, err := d.ImportFuluColumnsFromBlobs(t.Context(), fromBlock[3], blobs, proofs)
	require.NoError(t, err)

	require.Len(t, fromColumn, len(fromBlock))
	for i := range fromBlock {
		expected, err := fromBlock[i].EncodeSSZ(nil)
		require.NoError(t, err)
		actual, err := fromColumn[i].EncodeSSZ(nil)
		require.NoError(t, err)
		require.Equal(t, expected, actual, "column %d", i)
	}
	available, err := d.IsDataAvailable(block.Block.Slot, root)
	require.NoError(t, err)
	require.True(t, available)
}
