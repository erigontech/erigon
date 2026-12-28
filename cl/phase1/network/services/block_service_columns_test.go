package services

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	das_mock "github.com/erigontech/erigon/cl/das/mock_services"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
)

func TestProcessMessageRetriesWhenStoredColumnArrives(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service, block, processing, peerDas := newFuluColumnGossipFixture(t)
		root, err := block.Block.HashSSZ()
		require.NoError(t, err)
		storage := blob_storage.NewDataColumnStore(afero.NewMemMapFs(), service.beaconCfg, service.emitter)
		peerDas.EXPECT().IsDataAvailable(block.Block.Slot, root).DoAndReturn(func(slot uint64, root common.Hash) (bool, error) {
			return storage.ColumnSidecarExists(t.Context(), slot, root, 0)
		}).Times(2)
		logger, records := timelineLogger(log.LvlDebug)
		service.timelines = newBlockTimelines(timelineClock(t, block.Block.Slot), logger)

		require.NoError(t, service.ProcessMessage(t.Context(), nil, block))
		synctest.Wait()
		job := serviceJob(t, service, root)
		job.mu.Lock()
		require.True(t, job.waitsForColumns)
		job.mu.Unlock()
		processing.err = nil

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		start := time.Now()
		go service.timelines.run(ctx)
		go service.loop(ctx)
		synctest.Wait()
		sidecar := cltypes.NewDataColumnSidecarWithVersion(clparams.FuluVersion)
		sidecar.SignedBlockHeader = block.SignedBeaconBlockHeader()
		require.NoError(t, storage.WriteColumnSidecars(t.Context(), root, 0, sidecar))
		synctest.Wait()

		require.Equal(t, start, time.Now(), "the ticker must not have fired")
		require.Equal(t, int32(2), processing.calls.Load())
		_, queued := service.blocksScheduledForLaterExecution.Load(root)
		require.False(t, queued)

		require.Len(t, records, 1)
		fields := recordFields(t, <-records)
		require.Equal(t, common.Hash(root), fields["root"])
		require.Equal(t, 2, fields["attempts"])
		require.Equal(t, true, fields["waitedForColumns"])
		require.IsType(t, int64(0), fields["seenMs"], "a gossip block has an arrival time")
	})
}

type columnGatedOnBlockStore struct {
	*onBlockErrorStore
	ready    atomic.Bool
	notReady error
}

func (s *columnGatedOnBlockStore) OnBlock(ctx context.Context, block *cltypes.SignedBeaconBlock, newPayload, fullValidation, checkDataAvaiability bool) error {
	if !s.ready.Load() {
		s.calls.Add(1)
		return s.notReady
	}
	return s.onBlockErrorStore.OnBlock(ctx, block, newPayload, fullValidation, checkDataAvaiability)
}

// Real time, not synctest: a goroutine blocked on a mutex is not durably blocked.
func TestArchiveColumnRetryDoesNotWaitForOperationFeed(t *testing.T) {
	service, block, processing, peerDas := newFuluColumnGossipFixture(t)
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	events := make(chan *beaconevents.EventStream)
	subscription := service.emitter.Operation().Subscribe(events)
	defer subscription.Unsubscribe()
	storage := blob_storage.NewDataColumnStore(afero.NewMemMapFs(), service.beaconCfg, service.emitter)
	gated := &columnGatedOnBlockStore{onBlockErrorStore: processing, notReady: processing.err}
	processing.err = nil
	service.forkchoiceStore = gated
	peerDas.EXPECT().IsDataAvailable(block.Block.Slot, root).DoAndReturn(func(slot uint64, root common.Hash) (bool, error) {
		saved, err := storage.GetSavedColumnIndex(t.Context(), slot, root)
		if len(saved) > 0 {
			gated.ready.Store(true)
		}
		return len(saved) > 0, err
	}).AnyTimes()

	require.NoError(t, service.ProcessMessage(t.Context(), nil, block))
	require.Eventually(t, func() bool {
		queued, ok := service.blocksScheduledForLaterExecution.Load(root)
		if !ok {
			return false
		}
		job := queued.(*blockJob)
		job.mu.Lock()
		defer job.mu.Unlock()
		return job.waitsForColumns
	}, acceptTestTimeout, time.Millisecond)
	handle := &publishedBlockJobHandle{job: serviceJob(t, service, root)}
	ctx, cancel := context.WithTimeout(t.Context(), 2*blockJobExpiry)
	defer cancel()
	go service.loop(ctx)
	sidecar := cltypes.NewDataColumnSidecarWithVersion(clparams.FuluVersion)
	sidecar.SignedBlockHeader = block.SignedBeaconBlockHeader()
	writeDone := make(chan error, 1)
	go func() { writeDone <- storage.WriteColumnSidecars(t.Context(), root, 0, sidecar) }()

	require.NoError(t, handle.Wait(ctx))
	_, queued := service.blocksScheduledForLaterExecution.Load(root)
	require.False(t, queued)
	<-events
	require.NoError(t, <-writeDone)
}

type afterOnBlockStore struct {
	*onBlockErrorStore
	after func()
}

func (s *afterOnBlockStore) OnBlock(ctx context.Context, block *cltypes.SignedBeaconBlock, newPayload, fullValidation, checkDataAvaiability bool) error {
	err := s.onBlockErrorStore.OnBlock(ctx, block, newPayload, fullValidation, checkDataAvaiability)
	if s.after != nil {
		s.after()
		s.after = nil
	}
	return err
}

func TestProcessMessageRetriesWhenLastColumnArrivesBeforeJobWaits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service, block, processing, peerDas := newFuluColumnGossipFixture(t)
		root, err := block.Block.HashSSZ()
		require.NoError(t, err)
		storage := blob_storage.NewDataColumnStore(afero.NewMemMapFs(), service.beaconCfg, service.emitter)
		peerDas.EXPECT().IsDataAvailable(block.Block.Slot, root).DoAndReturn(func(slot uint64, root common.Hash) (bool, error) {
			return storage.ColumnSidecarExists(t.Context(), slot, root, 0)
		})

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go service.loop(ctx)
		synctest.Wait()
		service.forkchoiceStore = &afterOnBlockStore{onBlockErrorStore: processing, after: func() {
			sidecar := cltypes.NewDataColumnSidecarWithVersion(clparams.FuluVersion)
			sidecar.SignedBlockHeader = block.SignedBeaconBlockHeader()
			require.NoError(t, storage.WriteColumnSidecars(t.Context(), root, 0, sidecar))
			synctest.Wait()
			processing.err = nil
		}}

		service.startGossipImport = func(f func()) { f() }
		start := time.Now()
		require.NoError(t, service.ProcessMessage(t.Context(), nil, block))
		synctest.Wait()

		require.Equal(t, start, time.Now(), "the ticker must not have fired")
		require.Equal(t, int32(2), processing.calls.Load())
		_, queued := service.blocksScheduledForLaterExecution.Load(root)
		require.False(t, queued)
	})
}

func newFuluColumnGossipFixture(t *testing.T) (*blockService, *cltypes.SignedBeaconBlock, *onBlockErrorStore, *das_mock.MockPeerDas) {
	t.Helper()
	return newColumnGossipFixture(t, clparams.FuluVersion, 0)
}

// newColumnGossipFixture builds a signed block of the given version; offset shifts the payload timestamp.
func newColumnGossipFixture(t *testing.T, version clparams.StateVersion, offset uint64) (*blockService, *cltypes.SignedBeaconBlock, *onBlockErrorStore, *das_mock.MockPeerDas) {
	t.Helper()
	parentState, cfg := newUpgradedValidationState(t, version, func(cfg *clparams.BeaconChainConfig, _ uint64) {
		cfg.AltairForkEpoch = 0
		cfg.BellatrixForkEpoch = 0
		cfg.CapellaForkEpoch = 0
		cfg.DenebForkEpoch = cfg.FarFutureEpoch
		cfg.ElectraForkEpoch = cfg.FarFutureEpoch
		cfg.FuluForkEpoch = cfg.FarFutureEpoch
		if version >= clparams.DenebVersion {
			cfg.DenebForkEpoch = 0
		}
		if version >= clparams.ElectraVersion {
			cfg.ElectraForkEpoch = 0
		}
		if version >= clparams.FuluVersion {
			cfg.FuluForkEpoch = 0
		}
		cfg.GloasForkEpoch = cfg.FarFutureEpoch
	})
	parentSlot := parentState.Slot()
	childSlot := parentSlot + 1
	proposerState, err := parentState.Copy()
	require.NoError(t, err)
	require.NoError(t, transition.DefaultMachine.ProcessSlots(proposerState, childSlot))
	proposerIndex, err := proposerState.GetBeaconProposerIndexForSlot(childSlot)
	require.NoError(t, err)
	privateKey, err := bls.GenerateKey()
	require.NoError(t, err)
	validatorView, err := parentState.ValidatorForValidatorIndex(int(proposerIndex))
	require.NoError(t, err)
	validator := validatorView.Clone()
	var publicKey [48]byte
	copy(publicKey[:], bls.CompressPublicKey(privateKey.PublicKey()))
	validator.SetPublicKey(publicKey)
	parentState.SetValidatorAtIndex(int(proposerIndex), validator)

	parent := cltypes.NewSignedBeaconBlock(cfg, version)
	parent.Block.Slot = parentSlot
	parentRoot, err := parent.Block.HashSSZ()
	require.NoError(t, err)
	block := cltypes.NewSignedBeaconBlock(cfg, version)
	block.Block.Slot = childSlot
	block.Block.ProposerIndex = proposerIndex
	block.Block.ParentRoot = parentRoot
	block.Block.Body.BlobKzgCommitments.Append(&cltypes.KZGCommitment{1})
	block.Block.Body.ExecutionPayload.Time = state.ComputeTimestampAtSlot(parentState, childSlot) + offset
	domain, err := parentState.GetDomain(cfg.DomainBeaconProposer, childSlot/cfg.SlotsPerEpoch)
	require.NoError(t, err)
	signingRoot, err := fork.ComputeSigningRoot(block.Block, domain)
	require.NoError(t, err)
	copy(block.Signature[:], privateKey.Sign(signingRoot[:]).Bytes())

	ctrl := gomock.NewController(t)
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	syncedData := synced_data.NewSyncedDataManager(cfg, true)
	require.NoError(t, syncedData.OnHeadState(parentState))
	clock := eth_clock.NewMockEthereumClock(ctrl)
	clock.EXPECT().GetCurrentSlot().Return(childSlot).AnyTimes()
	clock.EXPECT().IsSlotCurrentSlotWithMaximumClockDisparity(gomock.Any()).Return(true).AnyTimes()
	store := mock_services.NewForkChoiceStorageMock(t)
	peerDas := das_mock.NewMockPeerDas(ctrl)
	store.MockPeerDas = peerDas
	store.Headers[parentRoot] = parent.SignedBeaconBlockHeader().Header.Copy()
	store.Blocks[parentRoot] = parent
	store.StateAtBlockRootVal[parentRoot] = parentState
	emitter := beaconevents.NewEventEmitter()
	service := newBlockService(db, store, syncedData, clock, cfg, emitter)
	service.startELColumnsImport = func(context.Context, *cltypes.SignedBeaconBlock) {}
	processing := &onBlockErrorStore{ForkChoiceStorage: store, err: forkchoice.ErrEIP7594ColumnDataNotAvailable}
	service.forkchoiceStore = processing
	return service, block, processing, peerDas
}

func TestDrainBlockRootsBoundsConcurrentRefill(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stored := make(chan common.Hash, 256)
		for i := range cap(stored) {
			stored <- common.Hash{byte(i)}
		}
		first := <-stored
		for range cap(stored) {
			go func() { stored <- common.Hash{0xff} }()
		}
		synctest.Wait()

		roots := drainBlockRoots(stored, first)
		synctest.Wait()

		require.Contains(t, roots, [32]byte(first))
		require.Len(t, stored, cap(stored)-1)
	})
}

func TestScheduledBlockRetriesWhenCustodyColumnsAreStored(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service, _, peerDas, _ := setupELBlobsBlockService(t)
		block, root, _ := elBlobsTestBlock(t, clparams.FuluVersion, 1)
		processing := &onBlockErrorStore{
			ForkChoiceStorage: service.forkchoiceStore,
			err:               forkchoice.ErrEIP7594ColumnDataNotAvailable,
		}
		service.forkchoiceStore = processing
		service.emitter = beaconevents.NewEventEmitter()
		peerDas.EXPECT().IsDataAvailable(block.Block.Slot, root).Return(true, nil)

		service.ScheduleBlockForLaterProcessing(block)
		job := serviceJob(t, service, root)
		service.processScheduledBlock(t.Context(), root, job, time.Now())
		require.Equal(t, int32(1), processing.calls.Load())
		processing.err = nil

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		start := time.Now()
		go service.loop(ctx)
		synctest.Wait()
		service.emitter.NotifyDataColumnStored(root)
		synctest.Wait()

		require.Equal(t, start, time.Now(), "the ticker must not have fired")
		require.Equal(t, int32(2), processing.calls.Load())
		_, queued := service.blocksScheduledForLaterExecution.Load([32]byte(root))
		require.False(t, queued)
	})
}

func TestEnvelopeArrivalRetriesELColumnsImportFromTheLoop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service, engine, peerDas, columns := setupELBlobsBlockService(t)
		block, root, hashes := elBlobsTestBlock(t, clparams.GloasVersion, 2)
		admitToForkChoice(service, block, root)
		service.emitter = beaconevents.NewEventEmitter()
		blobs := [][]byte{{1}, {2}}
		proofs := [][][]byte{{{1}}, {{2}}}
		stored := []*cltypes.DataColumnSidecar{cltypes.NewDataColumnSidecarWithVersion(clparams.GloasVersion)}
		gomock.InOrder(
			peerDas.EXPECT().IsDataAvailable(block.Block.Slot, root).Return(false, nil),
			engine.EXPECT().GetBlobs(gomock.Any(), hashes, clparams.GloasVersion).Return(nil, nil, nil),
			peerDas.EXPECT().IsDataAvailable(block.Block.Slot, root).Return(false, nil),
			engine.EXPECT().GetBlobs(gomock.Any(), hashes, clparams.GloasVersion).Return(blobs, proofs, nil),
			peerDas.EXPECT().ImportColumnsFromBlobs(gomock.Any(), block, blobs, proofs, gomock.Any()).Return(stored, nil),
		)
		service.importColumnsFromELBlobs(t.Context(), block)

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go service.loop(ctx)
		synctest.Wait()
		service.emitter.NotifyEnvelopeArrived(root)
		synctest.Wait()

		require.Equal(t, [][]*cltypes.DataColumnSidecar{stored}, columns.published)
	})
}

func TestEnvelopeArrivalRetryDoesNotBlockTheLoop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service, engine, peerDas, _ := setupELBlobsBlockService(t)
		slowBlock, slowRoot, slowHashes := elBlobsTestBlock(t, clparams.GloasVersion, 2)
		otherBlock, otherRoot, otherHashes := elBlobsTestBlock(t, clparams.GloasVersion, 3)
		admitToForkChoice(service, slowBlock, slowRoot)
		admitToForkChoice(service, otherBlock, otherRoot)
		peerDas.EXPECT().IsDataAvailable(slowBlock.Block.Slot, slowRoot).Return(false, nil).Times(2)
		peerDas.EXPECT().IsDataAvailable(otherBlock.Block.Slot, otherRoot).Return(false, nil).Times(2)
		service.emitter = beaconevents.NewEventEmitter()
		engine.EXPECT().GetBlobs(gomock.Any(), slowHashes, clparams.GloasVersion).Return(nil, nil, nil)
		engine.EXPECT().GetBlobs(gomock.Any(), slowHashes, clparams.GloasVersion).DoAndReturn(
			func(ctx context.Context, _ []common.Hash, _ clparams.StateVersion) ([][]byte, [][][]byte, error) {
				<-ctx.Done()
				return nil, nil, ctx.Err()
			})
		engine.EXPECT().GetBlobs(gomock.Any(), otherHashes, clparams.GloasVersion).Return(nil, nil, nil)
		otherRetried := false
		engine.EXPECT().GetBlobs(gomock.Any(), otherHashes, clparams.GloasVersion).DoAndReturn(
			func(context.Context, []common.Hash, clparams.StateVersion) ([][]byte, [][][]byte, error) {
				otherRetried = true
				return nil, nil, nil
			})
		service.importColumnsFromELBlobs(t.Context(), slowBlock)
		service.importColumnsFromELBlobs(t.Context(), otherBlock)

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go service.loop(ctx)
		synctest.Wait()
		service.emitter.NotifyEnvelopeArrived(slowRoot)
		service.emitter.NotifyEnvelopeArrived(otherRoot)
		synctest.Wait()

		require.True(t, otherRetried, "a retry waiting on the EL must not stop the loop from handling the next envelope")
	})
}

func TestColumnNotificationsRetryOnlyOnceCustodyIsComplete(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service, _, peerDas, _ := setupELBlobsBlockService(t)
		block, root, _ := elBlobsTestBlock(t, clparams.FuluVersion, 1)
		processing := &onBlockErrorStore{
			ForkChoiceStorage: service.forkchoiceStore,
			err:               forkchoice.ErrEIP7594ColumnDataNotAvailable,
		}
		service.forkchoiceStore = processing
		service.emitter = beaconevents.NewEventEmitter()
		var available atomic.Bool
		var availabilityChecks atomic.Int32
		peerDas.EXPECT().IsDataAvailable(block.Block.Slot, root).DoAndReturn(func(uint64, common.Hash) (bool, error) {
			wasAvailable := available.Load()
			if availabilityChecks.Add(1) == 2 {
				// The loop is inside this check, so it drains the whole burst at once.
				available.Store(true)
				for range 8 {
					service.emitter.NotifyDataColumnStored(root)
				}
			}
			return wasAvailable, nil
		}).Times(3)

		service.ScheduleBlockForLaterProcessing(block)
		job := serviceJob(t, service, root)
		service.processScheduledBlock(t.Context(), root, job, time.Now())
		processing.err = nil

		for range 8 {
			service.emitter.NotifyDataColumnStored(root)
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go service.loop(ctx)
		synctest.Wait()
		require.Equal(t, int32(1), processing.calls.Load())
		require.Equal(t, int32(1), availabilityChecks.Load())

		service.emitter.NotifyDataColumnStored(root)
		synctest.Wait()
		require.Equal(t, int32(2), processing.calls.Load())
		require.Equal(t, int32(3), availabilityChecks.Load())
	})
}

func TestColumnNotificationDoesNotRetryJobsNotWaitingForColumns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service, _, _, _ := setupELBlobsBlockService(t)
		block, root, _ := elBlobsTestBlock(t, clparams.FuluVersion, 1)
		processing := &onBlockErrorStore{
			ForkChoiceStorage: service.forkchoiceStore,
			err:               errors.New("transient import error"),
		}
		service.forkchoiceStore = processing
		service.emitter = beaconevents.NewEventEmitter()

		service.ScheduleBlockForLaterProcessing(block)
		job := serviceJob(t, service, root)
		service.processScheduledBlock(t.Context(), root, job, time.Now())
		job.mu.Lock()
		require.False(t, job.waitsForColumns)
		job.mu.Unlock()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go service.loop(ctx)
		synctest.Wait()
		service.emitter.NotifyDataColumnStored(root)
		synctest.Wait()

		require.Equal(t, int32(1), processing.calls.Load())
	})
}
