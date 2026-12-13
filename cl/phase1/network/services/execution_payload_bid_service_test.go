package services

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	synced_data_mock "github.com/erigontech/erigon/cl/beacon/synced_data/mock_services"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	state2 "github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	forkchoice_mock "github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	serviceinterface "github.com/erigontech/erigon/cl/phase1/network/services/service_interface"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/cl/validator/validator_params"
	"github.com/erigontech/erigon/common"
)

func setupExecutionPayloadBidService(t *testing.T, ctrl *gomock.Controller) (
	*executionPayloadBidService,
	*synced_data_mock.MockSyncedData,
	*eth_clock.MockEthereumClock,
	*forkchoice_mock.ForkChoiceStorageMock,
	*pool.EpbsPool,
) {
	mockSyncedData := synced_data_mock.NewMockSyncedData(ctrl)
	ethClockMock := eth_clock.NewMockEthereumClock(ctrl)
	ethClockMock.EXPECT().GenesisTime().Return(uint64(0)).AnyTimes()
	ethClockMock.EXPECT().GetSlotTime(gomock.Any()).DoAndReturn(func(slot uint64) time.Time {
		return time.Unix(int64(slot*12), 0)
	}).AnyTimes()
	fcMock := forkchoice_mock.NewForkChoiceStorageMock(t)
	fcMock.HeadLate = true
	epbsPool := pool.NewEpbsPool()
	beaconCfg := clparams.MainnetBeaconConfig
	beaconCfg.SlotsPerEpoch = 32
	beaconCfg.SlotsPerHistoricalRoot = 8192
	beaconCfg.MinSeedLookahead = 1
	beaconCfg.DomainBeaconBuilder = [4]byte{0x0B, 0x00, 0x00, 0x00}
	fcMock.StateAtBlockRootVal[common.HexToHash("0xbbbb")] = newBidParentState(&beaconCfg, testDependentRoot)
	fcMock.Headers[common.HexToHash("0xbbbb")] = &cltypes.BeaconBlockHeader{Slot: 99}
	fcMock.ExecutionPayloadGasLimitMap[common.HexToHash("0xaaaa")] = 30_000_000
	fcMock.Ancestors[63] = forkchoice.ForkChoiceNode{Root: testDependentRoot, PayloadStatus: cltypes.PayloadStatusPending}
	headRoot := common.HexToHash("0xeeee")
	headBlock := cltypes.NewBeaconBlock(&beaconCfg, clparams.GloasVersion)
	headBlock.ParentRoot = common.HexToHash("0xbbbb")
	headBlock.Body.SignedExecutionPayloadBid = &cltypes.SignedExecutionPayloadBid{Message: &cltypes.ExecutionPayloadBid{
		ParentBlockHash: common.HexToHash("0xaaaa"),
		BlockHash:       common.HexToHash("0xdddd"),
	}}
	fcMock.HeadVal = headRoot
	fcMock.Headers[headRoot] = &cltypes.BeaconBlockHeader{ParentRoot: headBlock.ParentRoot, Slot: 99}
	fcMock.Blocks[headRoot] = &cltypes.SignedBeaconBlock{Block: headBlock}
	prevBlsVerify := blsVerify
	blsVerify = func(_ []byte, _ []byte, _ []byte) (bool, error) { return true, nil }
	t.Cleanup(func() { blsVerify = prevBlsVerify })

	service := NewExecutionPayloadBidService(t.Context(), mockSyncedData, fcMock, ethClockMock, &beaconCfg,
		epbsPool, beaconevents.NewEventEmitter(), nil).(*executionPayloadBidService)
	service.now = func() time.Time { return ethClockMock.GetSlotTime(ethClockMock.GetCurrentSlot()) }

	return service, mockSyncedData, ethClockMock, fcMock, epbsPool
}

func newTestSignedExecutionPayloadBid(slot uint64, builderIndex uint64, value uint64) *cltypes.SignedExecutionPayloadBid {
	return &cltypes.SignedExecutionPayloadBid{
		Message: &cltypes.ExecutionPayloadBid{
			Slot:               slot,
			BuilderIndex:       builderIndex,
			Value:              value,
			ParentBlockHash:    common.HexToHash("0xaaaa"),
			ParentBlockRoot:    common.HexToHash("0xbbbb"),
			BlockHash:          common.HexToHash("0xcccc"),
			GasLimit:           30_000_000,
			FeeRecipient:       common.HexToAddress("0x1234567890abcdef1234567890abcdef12345678"),
			BlobKzgCommitments: *solid.NewStaticListSSZ[*cltypes.KZGCommitment](cltypes.MaxBlobsCommittmentsPerBlock, 48),
		},
		Signature: common.Bytes96{},
	}
}

// addPreferencesToPool adds a SignedProposerPreferences to the pool for the given slot.
func addPreferencesToPool(epbsPool *pool.EpbsPool, slot uint64) {
	addPreferencesToPoolWithRoot(epbsPool, slot, testDependentRoot)
}

func addPreferencesToPoolWithRoot(epbsPool *pool.EpbsPool, slot uint64, dependentRoot common.Hash) {
	epbsPool.ProposerPreferences.Add(pool.ProposerPreferencesKey{
		Slot:          slot,
		DependentRoot: dependentRoot,
	}, &cltypes.SignedProposerPreferences{
		Message: &cltypes.ProposerPreferences{
			ProposalSlot:   slot,
			ValidatorIndex: 99,
			FeeRecipient:   common.HexToAddress("0x1234567890abcdef1234567890abcdef12345678"),
			TargetGasLimit: 30_000_000,
			DependentRoot:  dependentRoot,
		},
	})
}

func newBidParentState(cfg *clparams.BeaconChainConfig, dependentRoot common.Hash) *state2.CachingBeaconState {
	s := state2.New(cfg)
	s.SetVersion(clparams.GloasVersion)
	if err := s.SetSlot(99); err != nil {
		panic(err)
	}
	if err := s.SetBlockRootAt(63, dependentRoot); err != nil {
		panic(err)
	}
	s.SetFinalizedCheckpoint(solid.Checkpoint{Epoch: 2})
	for i := range 8 {
		var pk common.Bytes48
		pk[0] = byte(i)
		if err := s.AddValidator(solid.NewValidatorFromParameters(pk, common.Hash{}, 0, false, 0, 0, cfg.FarFutureEpoch, cfg.FarFutureEpoch), cfg.EffectiveBalanceIncrement); err != nil {
			panic(err)
		}
	}
	s.SetPreviousEpochParticipationFlags(make(cltypes.ParticipationFlagsList, 8))
	s.SetCurrentEpochParticipationFlags(make(cltypes.ParticipationFlagsList, 8))
	s.SetProposerLookahead(solid.NewUint64VectorSSZ(int((cfg.MinSeedLookahead + 1) * cfg.SlotsPerEpoch)))
	builders := solid.NewStaticListSSZ[*cltypes.Builder](64, 73)
	for range 64 {
		builders.Append(&cltypes.Builder{
			Version:           cfg.PayloadBuilderVersion,
			Balance:           cfg.MinDepositAmount + 1_000_000_000,
			DepositEpoch:      1,
			WithdrawableEpoch: cfg.FarFutureEpoch,
		})
	}
	s.SetBuilders(builders)
	return s
}

func TestExecutionPayloadBidServiceNames(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, _, _, _ := setupExecutionPayloadBidService(t, ctrl)

	names := service.Names()
	require.Len(t, names, 1)
	require.Equal(t, "execution_payload_bid", names[0])
}

func TestBidValidationStateUsesSingleForkchoiceView(t *testing.T) {
	t.Run("same epoch builds view directly", func(t *testing.T) {
		service, _, _, fc, _ := setupExecutionPayloadBidService(t, gomock.NewController(t))
		parentRoot := common.HexToHash("0xbbbb")
		parentState := fc.StateAtBlockRootVal[parentRoot]
		var viewCalls int
		fc.ViewStateAtBlockRootFn = func(root common.Hash, fn func(*state2.CachingBeaconState) error) error {
			viewCalls++
			require.Equal(t, parentRoot, root)
			return fn(parentState)
		}

		entry, err := service.bidValidationState(parentRoot, 100)
		require.NoError(t, err)
		require.NotNil(t, entry.view)
		second, err := service.bidValidationState(parentRoot, 100)
		require.NoError(t, err)
		require.Same(t, entry, second)
		require.Equal(t, 1, viewCalls)
	})

	t.Run("view failure", func(t *testing.T) {
		service, _, _, fc, _ := setupExecutionPayloadBidService(t, gomock.NewController(t))
		parentRoot := common.HexToHash("0xbbbb")
		viewErr := errors.New("view failed")
		fc.ViewStateAtBlockRootFn = func(common.Hash, func(*state2.CachingBeaconState) error) error {
			return viewErr
		}

		_, err := service.bidValidationState(parentRoot, 100)
		require.EqualError(t, err, "ignore: bid dependency unavailable: state for parent_block_root 0x000000000000000000000000000000000000000000000000000000000000bbbb not available")
		require.ErrorIs(t, err, errBidDependencyUnavailable)
		require.Zero(t, service.validationStateCache.Len())
	})

	t.Run("parent check failure", func(t *testing.T) {
		service, _, _, fc, _ := setupExecutionPayloadBidService(t, gomock.NewController(t))
		parentRoot := common.HexToHash("0xbbbb")
		parentState := fc.StateAtBlockRootVal[parentRoot]
		require.NoError(t, parentState.SetSlot(101))
		fc.ViewStateAtBlockRootFn = func(_ common.Hash, fn func(*state2.CachingBeaconState) error) error {
			return fn(parentState)
		}

		_, err := service.bidValidationState(parentRoot, 100)
		require.ErrorContains(t, err, "parent state slot 101 is after bid slot 100")
		require.NotErrorIs(t, err, ErrIgnore)
		require.Zero(t, service.validationStateCache.Len())
	})
}

func TestBidValidationStateAdvancesPendingPaymentsAcrossEpoch(t *testing.T) {
	service, _, _, fc, _ := setupExecutionPayloadBidService(t, gomock.NewController(t))
	parentRoot := common.HexToHash("0xbbbb")
	parent := newBidValidationEpochBoundaryState(t, service.beaconCfg)
	builder := parent.GetBuilders().Get(0)
	builder.Balance = service.beaconCfg.MinDepositAmount + 300
	parent.SetFinalizedCheckpoint(solid.Checkpoint{Epoch: 1})
	parent.SetCurrentJustifiedCheckpoint(solid.Checkpoint{Epoch: 2})
	parent.SetJustificationBits(cltypes.JustificationBits{true})
	currentParticipation := make(cltypes.ParticipationFlagsList, parent.ValidatorLength())
	for index := range currentParticipation {
		currentParticipation[index] = currentParticipation[index].Add(int(service.beaconCfg.TimelyTargetFlagIndex))
	}
	parent.SetCurrentEpochParticipationFlags(currentParticipation)
	require.False(t, state2.IsActiveBuilder(parent, 0))
	pendingPayments := solid.NewVectorSSZ[*cltypes.BuilderPendingPayment](int(2 * service.beaconCfg.SlotsPerEpoch))
	pendingPayments.Set(0, &cltypes.BuilderPendingPayment{Withdrawal: &cltypes.BuilderPendingWithdrawal{BuilderIndex: 0, Amount: 100}})
	pendingPayments.Set(1, &cltypes.BuilderPendingPayment{Weight: math.MaxUint64, Withdrawal: &cltypes.BuilderPendingWithdrawal{BuilderIndex: 0, Amount: 50}})
	pendingPayments.Set(int(service.beaconCfg.SlotsPerEpoch), &cltypes.BuilderPendingPayment{Withdrawal: &cltypes.BuilderPendingWithdrawal{BuilderIndex: 0, Amount: 100}})
	parent.SetBuilderPendingPayments(pendingPayments)

	var viewCalls int
	fc.ViewStateAtBlockRootFn = func(root common.Hash, fn func(*state2.CachingBeaconState) error) error {
		viewCalls++
		require.Equal(t, parentRoot, root)
		return fn(parent)
	}

	expected, err := parent.Copy()
	require.NoError(t, err)
	require.NoError(t, transition.DefaultMachine.ProcessSlots(expected, 128))
	require.Equal(t, 1, expected.GetBuilderPendingWithdrawals().Len())
	require.Equal(t, uint64(100), expected.GetBuilderPendingPayments().Get(0).Withdrawal.Amount)
	require.Equal(t, uint64(2), expected.FinalizedCheckpoint().Epoch)
	require.True(t, state2.IsActiveBuilder(expected, 0))
	require.Equal(t, uint64(150), state2.GetPendingBalanceToWithdrawForBuilder(expected, 0))
	bid := newTestSignedExecutionPayloadBid(128, 0, 100).Message
	wantBuilder := expected.GetBuilders().Get(int(bid.BuilderIndex))

	entry, err := service.bidValidationState(parentRoot, bid.Slot)
	require.NoError(t, err)
	gotBuilder, gotErr := entry.view.builderForBid(bid, service.beaconCfg)
	require.NoError(t, gotErr)
	require.Equal(t, wantBuilder.Pubkey, gotBuilder.pubkey)
	require.Equal(t, wantBuilder.ExecutionAddress, gotBuilder.executionAddress)
	require.Equal(t, wantBuilder.Version, gotBuilder.version)
	wantCapacity, ok := state2.BuilderBidCapacity(wantBuilder.Balance, service.beaconCfg.MinDepositAmount, state2.GetPendingBalanceToWithdrawForBuilder(expected, bid.BuilderIndex))
	require.True(t, ok)
	require.Equal(t, uint64(150), wantCapacity)
	require.Equal(t, wantCapacity, gotBuilder.maxBidValueGwei)
	require.Equal(t, 1, viewCalls)
	require.Equal(t, uint64(127), parent.Slot())
}

func newBidValidationEpochBoundaryState(t *testing.T, cfg *clparams.BeaconChainConfig) *state2.CachingBeaconState {
	t.Helper()
	parent := newBidParentState(cfg, testDependentRoot)
	require.NoError(t, parent.SetSlot(127))
	for index := 8; index < 64; index++ {
		validator := solid.NewValidatorFromParameters(common.Bytes48{byte(index)}, common.Hash{}, cfg.MaxEffectiveBalance, false, 0, 0, cfg.FarFutureEpoch, cfg.FarFutureEpoch)
		require.NoError(t, parent.AddValidator(validator, cfg.MaxEffectiveBalance))
	}
	parent.SetPreviousEpochParticipationFlags(make(cltypes.ParticipationFlagsList, parent.ValidatorLength()))
	parent.SetCurrentEpochParticipationFlags(make(cltypes.ParticipationFlagsList, parent.ValidatorLength()))
	parent.SetInactivityScores(make([]uint64, parent.ValidatorLength()))
	for index := range parent.ValidatorLength() {
		require.NoError(t, parent.SetEffectiveBalanceForValidatorAtIndex(index, cfg.MaxEffectiveBalance))
		require.NoError(t, parent.SetValidatorBalance(index, cfg.MaxEffectiveBalance))
	}
	return parent
}

func TestBidValidationStateConcurrentSameKeyLoadsOnce(t *testing.T) {
	service, _, _, fc, _ := setupExecutionPayloadBidService(t, gomock.NewController(t))
	parentRoot := common.HexToHash("0xbbbb")
	parent := fc.StateAtBlockRootVal[parentRoot]
	var loads, started atomic.Int32
	release := make(chan struct{})
	fc.ViewStateAtBlockRootFn = func(root common.Hash, fn func(*state2.CachingBeaconState) error) error {
		if root != parentRoot {
			return fmt.Errorf("unexpected root %v", root)
		}
		if loads.Add(1) == 1 {
			<-release
		}
		return fn(parent)
	}

	const goroutines = 16
	start := make(chan struct{})
	errs := make(chan error, goroutines)
	var wg sync.WaitGroup
	for range goroutines {
		wg.Go(func() {
			<-start
			started.Add(1)
			entry, err := service.bidValidationState(parentRoot, 100)
			if err == nil {
				_, err = entry.view.builderForBid(newTestSignedExecutionPayloadBid(100, 0, 1).Message, service.beaconCfg)
			}
			errs <- err
		})
	}
	close(start)
	require.Eventually(t, func() bool { return started.Load() == goroutines && loads.Load() == 1 }, 5*time.Second, time.Millisecond)
	time.Sleep(20 * time.Millisecond) // let the other goroutines reach the entry lock while the first load is blocked
	close(release)
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	require.Equal(t, int32(1), loads.Load())
}

func TestBidValidationViewMatchesState(t *testing.T) {
	type testCase struct {
		name         string
		setup        func(*testing.T, *clparams.BeaconChainConfig) (*state2.CachingBeaconState, *state2.CachingBeaconState, *cltypes.ExecutionPayloadBid)
		wantErr      string
		wantIgnore   bool
		wantCapacity uint64
	}
	tests := []testCase{
		{
			name: "same epoch with missed slots",
			setup: func(t *testing.T, cfg *clparams.BeaconChainConfig) (*state2.CachingBeaconState, *state2.CachingBeaconState, *cltypes.ExecutionPayloadBid) {
				parent := newBidParentState(cfg, testDependentRoot)
				require.NoError(t, parent.SetSlot(96))
				parent.SetLatestExecutionPayloadBid(&cltypes.ExecutionPayloadBid{BlockHash: common.Hash{0x31}})
				advanced, err := parent.Copy()
				require.NoError(t, err)
				require.NoError(t, transition.DefaultMachine.ProcessSlots(advanced, 100))
				return parent, advanced, newTestSignedExecutionPayloadBid(100, 0, 1).Message
			},
		},
		{
			name:    "builder index out of range",
			wantErr: "builder index 1 out of range (max: 1)",
			setup: func(t *testing.T, cfg *clparams.BeaconChainConfig) (*state2.CachingBeaconState, *state2.CachingBeaconState, *cltypes.ExecutionPayloadBid) {
				s := newBidValidationViewTestState(t, cfg, 100)
				return s, nil, newTestSignedExecutionPayloadBid(100, 1, 1).Message
			},
		},
		{
			name:    "nil builder",
			wantErr: "builder 0 is not active",
			setup: func(t *testing.T, cfg *clparams.BeaconChainConfig) (*state2.CachingBeaconState, *state2.CachingBeaconState, *cltypes.ExecutionPayloadBid) {
				s := newBidValidationViewTestState(t, cfg, 100)
				s.GetBuilders().Set(0, nil)
				return s, nil, newTestSignedExecutionPayloadBid(100, 0, 1).Message
			},
		},
		{
			name:    "builders list unavailable",
			wantErr: "builders list not available",
			setup: func(t *testing.T, cfg *clparams.BeaconChainConfig) (*state2.CachingBeaconState, *state2.CachingBeaconState, *cltypes.ExecutionPayloadBid) {
				s := newBidValidationViewTestState(t, cfg, 100)
				s.SetBuilders(nil)
				return s, nil, newTestSignedExecutionPayloadBid(100, 0, 1).Message
			},
		},
		{
			name:    "wrong version",
			wantErr: "builder 0 has unsupported version 1",
			setup: func(t *testing.T, cfg *clparams.BeaconChainConfig) (*state2.CachingBeaconState, *state2.CachingBeaconState, *cltypes.ExecutionPayloadBid) {
				s := newBidValidationViewTestState(t, cfg, 100)
				s.GetBuilders().Get(0).Version++
				return s, nil, newTestSignedExecutionPayloadBid(100, 0, 1).Message
			},
		},
		{
			name:    "inactive builder",
			wantErr: "builder 0 is not active",
			setup: func(t *testing.T, cfg *clparams.BeaconChainConfig) (*state2.CachingBeaconState, *state2.CachingBeaconState, *cltypes.ExecutionPayloadBid) {
				s := newBidValidationViewTestState(t, cfg, 100)
				s.GetBuilders().Get(0).WithdrawableEpoch = 3
				return s, nil, newTestSignedExecutionPayloadBid(100, 0, 1).Message
			},
		},
		{
			name:         "exact capacity",
			wantCapacity: 100,
			setup: func(t *testing.T, cfg *clparams.BeaconChainConfig) (*state2.CachingBeaconState, *state2.CachingBeaconState, *cltypes.ExecutionPayloadBid) {
				s := newBidValidationViewTestState(t, cfg, 100)
				s.GetBuilders().Get(0).Balance = cfg.MinDepositAmount + 100
				s.GetBuilderPendingWithdrawals().Append(nil)
				return s, nil, newTestSignedExecutionPayloadBid(100, 0, 100).Message
			},
		},
		{
			name:         "pending withdrawals and payments reduce capacity",
			wantCapacity: 250,
			setup: func(t *testing.T, cfg *clparams.BeaconChainConfig) (*state2.CachingBeaconState, *state2.CachingBeaconState, *cltypes.ExecutionPayloadBid) {
				s := newBidValidationViewTestState(t, cfg, 100)
				s.GetBuilders().Get(0).Balance = cfg.MinDepositAmount + 500
				s.GetBuilders().Append(&cltypes.Builder{
					Pubkey:            common.Bytes48{0x21},
					Version:           cfg.PayloadBuilderVersion,
					ExecutionAddress:  common.Address{0x22},
					Balance:           cfg.MinDepositAmount + 500,
					DepositEpoch:      1,
					WithdrawableEpoch: cfg.FarFutureEpoch,
				})
				s.GetBuilderPendingWithdrawals().Append(&cltypes.BuilderPendingWithdrawal{BuilderIndex: 1, Amount: 100})
				s.GetBuilderPendingWithdrawals().Append(&cltypes.BuilderPendingWithdrawal{BuilderIndex: 0, Amount: 70})
				s.GetBuilderPendingPayments().Set(0, &cltypes.BuilderPendingPayment{Withdrawal: &cltypes.BuilderPendingWithdrawal{BuilderIndex: 1, Amount: 150}})
				s.GetBuilderPendingPayments().Set(1, &cltypes.BuilderPendingPayment{Withdrawal: &cltypes.BuilderPendingWithdrawal{BuilderIndex: 0, Amount: 80}})
				return s, nil, newTestSignedExecutionPayloadBid(100, 1, 250).Message
			},
		},
		{
			name: "valid zero capacity",
			setup: func(t *testing.T, cfg *clparams.BeaconChainConfig) (*state2.CachingBeaconState, *state2.CachingBeaconState, *cltypes.ExecutionPayloadBid) {
				s := newBidValidationViewTestState(t, cfg, 100)
				s.GetBuilders().Get(0).Balance = cfg.MinDepositAmount
				return s, nil, newTestSignedExecutionPayloadBid(100, 0, 0).Message
			},
		},
		{
			name:       "one over capacity",
			wantErr:    fmt.Sprintf("%v: builder 0 cannot cover bid value 101", ErrIgnore),
			wantIgnore: true,
			setup: func(t *testing.T, cfg *clparams.BeaconChainConfig) (*state2.CachingBeaconState, *state2.CachingBeaconState, *cltypes.ExecutionPayloadBid) {
				s := newBidValidationViewTestState(t, cfg, 100)
				s.GetBuilders().Get(0).Balance = cfg.MinDepositAmount + 100
				return s, nil, newTestSignedExecutionPayloadBid(100, 0, 101).Message
			},
		},
		{
			name:       "zero bid below minimum",
			wantErr:    fmt.Sprintf("%v: builder 0 cannot cover bid value 0", ErrIgnore),
			wantIgnore: true,
			setup: func(t *testing.T, cfg *clparams.BeaconChainConfig) (*state2.CachingBeaconState, *state2.CachingBeaconState, *cltypes.ExecutionPayloadBid) {
				s := newBidValidationViewTestState(t, cfg, 100)
				s.GetBuilders().Get(0).Balance = cfg.MinDepositAmount - 1
				return s, nil, newTestSignedExecutionPayloadBid(100, 0, 0).Message
			},
		},
		{
			name:       "maximum bid",
			wantErr:    fmt.Sprintf("%v: builder 0 cannot cover bid value %d", ErrIgnore, uint64(math.MaxUint64)),
			wantIgnore: true,
			setup: func(t *testing.T, cfg *clparams.BeaconChainConfig) (*state2.CachingBeaconState, *state2.CachingBeaconState, *cltypes.ExecutionPayloadBid) {
				s := newBidValidationViewTestState(t, cfg, 100)
				s.GetBuilders().Get(0).Balance = math.MaxUint64
				return s, nil, newTestSignedExecutionPayloadBid(100, 0, math.MaxUint64).Message
			},
		},
		{
			name:       "zero bid with pending sum overflow",
			wantErr:    fmt.Sprintf("%v: builder 0 cannot cover bid value 0", ErrIgnore),
			wantIgnore: true,
			setup: func(t *testing.T, cfg *clparams.BeaconChainConfig) (*state2.CachingBeaconState, *state2.CachingBeaconState, *cltypes.ExecutionPayloadBid) {
				s := newBidValidationViewTestState(t, cfg, 100)
				s.GetBuilders().Get(0).Balance = math.MaxUint64
				withdrawals := solid.NewStaticListSSZ[*cltypes.BuilderPendingWithdrawal](64, new(cltypes.BuilderPendingWithdrawal).EncodingSizeSSZ())
				withdrawals.Append(&cltypes.BuilderPendingWithdrawal{BuilderIndex: 0, Amount: math.MaxUint64})
				s.SetBuilderPendingWithdrawals(withdrawals)
				payments := solid.NewVectorSSZ[*cltypes.BuilderPendingPayment](int(2 * cfg.SlotsPerEpoch))
				payments.Set(0, &cltypes.BuilderPendingPayment{Withdrawal: &cltypes.BuilderPendingWithdrawal{BuilderIndex: 0, Amount: 1}})
				s.SetBuilderPendingPayments(payments)
				return s, nil, newTestSignedExecutionPayloadBid(100, 0, 0).Message
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cfg := clparams.MainnetBeaconConfig
			cfg.SlotsPerEpoch = 32
			cfg.SlotsPerHistoricalRoot = 8192
			viewState, advancedState, bid := test.setup(t, &cfg)
			bidEpoch := state2.GetEpochAtSlot(&cfg, bid.Slot)
			view, err := newBidValidationView(viewState, &cfg, bidEpoch)
			require.NoError(t, err)

			gotBuilder, gotErr := view.builderForBid(bid, &cfg)
			if test.wantErr != "" {
				require.EqualError(t, gotErr, test.wantErr)
				require.Equal(t, test.wantIgnore, errors.Is(gotErr, ErrIgnore))
			} else {
				require.NoError(t, gotErr)
				if advancedState != nil {
					wantBuilder := advancedState.GetBuilders().Get(int(bid.BuilderIndex))
					require.Equal(t, wantBuilder.Pubkey, gotBuilder.pubkey)
					require.Equal(t, wantBuilder.ExecutionAddress, gotBuilder.executionAddress)
					require.Equal(t, wantBuilder.Version, gotBuilder.version)
					wantCapacity, ok := state2.BuilderBidCapacity(wantBuilder.Balance, cfg.MinDepositAmount, state2.GetPendingBalanceToWithdrawForBuilder(advancedState, bid.BuilderIndex))
					require.True(t, ok)
					require.Equal(t, wantCapacity, gotBuilder.maxBidValueGwei)
				} else {
					require.Equal(t, common.Bytes48{0x21}, gotBuilder.pubkey)
					require.Equal(t, common.Address{0x22}, gotBuilder.executionAddress)
					require.Equal(t, cfg.PayloadBuilderVersion, gotBuilder.version)
					require.Equal(t, test.wantCapacity, gotBuilder.maxBidValueGwei)
				}
			}

			expectedState := viewState
			if advancedState != nil {
				expectedState = advancedState
			}
			domain, err := expectedState.GetDomain(cfg.DomainBeaconBuilder, bidEpoch)
			require.NoError(t, err)
			require.Equal(t, common.Hash(domain), view.domain)
			latestBid := expectedState.GetLatestExecutionPayloadBid()
			require.Equal(t, latestBid != nil, view.hasLatestBid)
			if latestBid != nil {
				require.Equal(t, latestBid.BlockHash, view.latestBidBlockHash)
			}
		})
	}
}

func newBidValidationViewTestState(t *testing.T, cfg *clparams.BeaconChainConfig, slot uint64) *state2.CachingBeaconState {
	t.Helper()
	s := state2.New(cfg)
	s.SetVersion(clparams.GloasVersion)
	require.NoError(t, s.SetSlot(slot))
	s.SetFork(&cltypes.Fork{CurrentVersion: common.Bytes4{0x12}})
	s.SetFinalizedCheckpoint(solid.Checkpoint{Epoch: 3})
	builders := solid.NewStaticListSSZ[*cltypes.Builder](64, new(cltypes.Builder).EncodingSizeSSZ())
	builders.Append(&cltypes.Builder{
		Pubkey:            common.Bytes48{0x21},
		Version:           cfg.PayloadBuilderVersion,
		ExecutionAddress:  common.Address{0x22},
		Balance:           cfg.MinDepositAmount + 1_000,
		DepositEpoch:      1,
		WithdrawableEpoch: cfg.FarFutureEpoch,
	})
	s.SetBuilders(builders)
	s.SetBuilderPendingWithdrawals(solid.NewStaticListSSZ[*cltypes.BuilderPendingWithdrawal](64, new(cltypes.BuilderPendingWithdrawal).EncodingSizeSSZ()))
	s.SetBuilderPendingPayments(solid.NewVectorSSZ[*cltypes.BuilderPendingPayment](int(2 * cfg.SlotsPerEpoch)))
	s.SetLatestExecutionPayloadBid(&cltypes.ExecutionPayloadBid{BlockHash: common.Hash{0x23}})
	return s
}

func TestExecutionPayloadBidServiceNilMessage(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, _, _, _ := setupExecutionPayloadBidService(t, ctrl)

	err := service.ProcessMessage(context.Background(), nil, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "nil execution payload bid message")

	err = service.ProcessMessage(context.Background(), nil, &cltypes.SignedExecutionPayloadBid{})
	require.Error(t, err)
	require.Contains(t, err.Error(), "nil execution payload bid message")
}

func TestExecutionPayloadBidServiceRejectsUnrepresentableSlotBeforeDependencies(t *testing.T) {
	for _, test := range []struct {
		name           string
		slot           uint64
		secondsPerSlot uint64
	}{
		{name: "slot addition overflow", slot: math.MaxUint64, secondsPerSlot: 12},
		{name: "unix second overflow", slot: math.MaxInt64/12 + 1, secondsPerSlot: 12},
		{name: "zero seconds per slot", slot: 100, secondsPerSlot: 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			clock := eth_clock.NewMockEthereumClock(ctrl)
			clock.EXPECT().GenesisTime().Return(uint64(0)).AnyTimes()
			cfg := clparams.MainnetBeaconConfig
			cfg.SecondsPerSlot = test.secondsPerSlot
			stateCalls := 0
			fc := forkchoice_mock.NewForkChoiceStorageMock(t)
			fc.GetStateAtBlockRootFn = func(common.Hash) (*state2.CachingBeaconState, error) {
				stateCalls++
				return nil, nil
			}
			service := &executionPayloadBidService{
				forkchoiceStore: fc,
				ethClock:        clock,
				beaconCfg:       &cfg,
				epbsPool:        pool.NewEpbsPool(),
				now:             func() time.Time { return time.Unix(0, 0) },
				seenCache:       newSeenBidStore(),
			}

			err := service.ProcessMessage(context.Background(), nil, newTestSignedExecutionPayloadBid(test.slot, 1, 1))
			require.ErrorIs(t, err, ErrIgnore)
			require.Zero(t, stateCalls)
		})
	}
}

func TestSafeSlotTimeRepresentabilityBoundaries(t *testing.T) {
	ctrl := gomock.NewController(t)
	clock := eth_clock.NewMockEthereumClock(ctrl)
	clock.EXPECT().GenesisTime().Return(uint64(7)).AnyTimes()
	cfg := clparams.MainnetBeaconConfig
	cfg.SecondsPerSlot = 12
	lastSlot := uint64((math.MaxInt64 - 7) / 12)
	wantUnixSeconds := uint64(7) + lastSlot*cfg.SecondsPerSlot

	got, ok := safeSlotTime(clock, &cfg, lastSlot)
	require.True(t, ok)
	require.Equal(t, time.Unix(int64(wantUnixSeconds), 0), got)
	_, ok = safeSlotTime(clock, &cfg, lastSlot+1)
	require.False(t, ok)
	_, ok = safeSlotTime(clock, &cfg, math.MaxUint64)
	require.False(t, ok)

	cfg.SecondsPerSlot = 0
	_, ok = safeSlotTime(clock, &cfg, 1)
	require.False(t, ok)
}

func TestExecutionPayloadBidServiceOrdersHighestBeforeStatelessChecks(t *testing.T) {
	ctrl := gomock.NewController(t)
	service, _, ethClockMock, _, epbsPool := setupExecutionPayloadBidService(t, ctrl)
	msg := newTestSignedExecutionPayloadBid(100, 1, 1)
	msg.Message.ExecutionPayment = 10
	msg.Message.ExecutionPayment = 1
	epbsPool.StoreHighestBid(pool.HighestBidKey{
		Slot: msg.Message.Slot, ParentBlockHash: msg.Message.ParentBlockHash, ParentBlockRoot: msg.Message.ParentBlockRoot,
	}, newTestSignedExecutionPayloadBid(100, 2, 2))
	ethClockMock.EXPECT().GetCurrentSlot().Return(uint64(100))

	err := service.ProcessMessage(context.Background(), nil, msg)
	require.ErrorIs(t, err, ErrIgnore)
	require.Contains(t, err.Error(), "not higher")
}

func TestExecutionPayloadBidServiceAuthenticatesAcceptedBidOnce(t *testing.T) {
	ctrl := gomock.NewController(t)
	service, _, ethClockMock, fcMock, epbsPool := setupExecutionPayloadBidService(t, ctrl)
	msg := newTestSignedExecutionPayloadBid(100, 1, 1)
	addPreferencesToPool(epbsPool, 100)
	fcMock.ExecutionPayloadStatusMap[msg.Message.ParentBlockHash] = execution_client.PayloadStatusValidated
	ethClockMock.EXPECT().GetCurrentSlot().Return(uint64(100))
	var calls int
	blsVerify = func(_, _, _ []byte) (bool, error) {
		calls++
		return true, nil
	}

	require.NoError(t, service.ProcessMessage(context.Background(), nil, msg))
	require.Equal(t, 1, calls)
}

func TestValidateDirectBidDoesNotApplyGossipHighestFilter(t *testing.T) {
	ctrl := gomock.NewController(t)
	service, _, ethClockMock, fcMock, epbsPool := setupExecutionPayloadBidService(t, ctrl)
	msg := newTestSignedExecutionPayloadBid(100, 1, 1)
	addPreferencesToPool(epbsPool, 100)
	fcMock.ExecutionPayloadStatusMap[msg.Message.ParentBlockHash] = execution_client.PayloadStatusValidated
	epbsPool.StoreHighestBid(pool.HighestBidKey{
		Slot: msg.Message.Slot, ParentBlockHash: msg.Message.ParentBlockHash, ParentBlockRoot: msg.Message.ParentBlockRoot,
	}, newTestSignedExecutionPayloadBid(100, 2, 2))
	ethClockMock.EXPECT().GetCurrentSlot().Return(uint64(100)).Times(2)

	require.NoError(t, service.ValidateBid(context.Background(), msg))
	require.Error(t, service.ProcessMessage(context.Background(), nil, msg))
}

func TestValidateDirectBidDoesNotRequireGossipProposerPreferences(t *testing.T) {
	ctrl := gomock.NewController(t)
	service, _, ethClockMock, fcMock, epbsPool := setupExecutionPayloadBidService(t, ctrl)
	msg := newTestSignedExecutionPayloadBid(100, 1, 1)
	fcMock.ExecutionPayloadStatusMap[msg.Message.ParentBlockHash] = execution_client.PayloadStatusValidated
	ethClockMock.EXPECT().GetCurrentSlot().Return(uint64(100))

	require.Empty(t, epbsPool.ProposerPreferences.Keys())
	require.NoError(t, service.ValidateBid(context.Background(), msg))
}

func TestValidateDirectBidAllowsExecutionPayment(t *testing.T) {
	ctrl := gomock.NewController(t)
	service, _, ethClockMock, fcMock, _ := setupExecutionPayloadBidService(t, ctrl)
	msg := newTestSignedExecutionPayloadBid(100, 1, 1)
	msg.Message.ExecutionPayment = 1
	fcMock.ExecutionPayloadStatusMap[msg.Message.ParentBlockHash] = execution_client.PayloadStatusValidated
	ethClockMock.EXPECT().GetCurrentSlot().Return(uint64(100))

	require.NoError(t, service.ValidateBid(context.Background(), msg))
}

func TestExecutionPayloadBidRejectsParentBlockHash(t *testing.T) {
	for _, api := range []bool{false, true} {
		for _, zero := range []bool{false, true} {
			service, _, clock, fc, epbsPool := setupExecutionPayloadBidService(t, gomock.NewController(t))
			msg := newTestSignedExecutionPayloadBid(100, 1, 1)
			if zero {
				msg.Message.ParentBlockHash = common.Hash{}
			}
			msg.Message.BlockHash = msg.Message.ParentBlockHash
			fc.ExecutionPayloadStatusMap[msg.Message.ParentBlockHash] = execution_client.PayloadStatusValidated
			addPreferencesToPool(epbsPool, 100)
			clock.EXPECT().GetCurrentSlot().Return(uint64(100))
			var err error
			if api {
				err = service.ValidateBid(t.Context(), msg)
			} else {
				err = service.ProcessMessage(t.Context(), nil, msg)
			}
			require.ErrorContains(t, err, "block hash equals parent block hash", "api=%t zero=%t", api, zero)
			require.NotErrorIs(t, err, ErrIgnore)
			require.Zero(t, service.seenCache.Count(newSeenBidKey(msg.Message)))
			require.Empty(t, epbsPool.HighestBids.Keys())
		}
	}
}

func TestValidateDirectBidUsesFrozenParentWhenHeadFlipsToSibling(t *testing.T) {
	ctrl := gomock.NewController(t)
	service, _, ethClockMock, fcMock, _ := setupExecutionPayloadBidService(t, ctrl)
	msg := newTestSignedExecutionPayloadBid(100, 1, 1)
	fcMock.ExecutionPayloadStatusMap[msg.Message.ParentBlockHash] = execution_client.PayloadStatusValidated
	siblingRoot := common.Hash{0xfa}
	fcMock.HeadVal = siblingRoot
	fcMock.Headers[siblingRoot] = &cltypes.BeaconBlockHeader{ParentRoot: common.Hash{0xfb}, Slot: 99}
	siblingBlock := cltypes.NewBeaconBlock(service.beaconCfg, clparams.GloasVersion)
	siblingBlock.Body.SignedExecutionPayloadBid.Message.ParentBlockHash = common.Hash{0xfc}
	siblingBlock.Body.SignedExecutionPayloadBid.Message.BlockHash = common.Hash{0xfd}
	fcMock.Blocks[siblingRoot] = &cltypes.SignedBeaconBlock{Block: siblingBlock}
	ethClockMock.EXPECT().GetCurrentSlot().Return(uint64(100))

	require.NoError(t, service.ValidateBid(context.Background(), msg))
}

func TestExecutionPayloadBidServiceWrongSlot(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, ethClockMock, _, _ := setupExecutionPayloadBidService(t, ctrl)

	// Bid for slot 100, but current slot is 50 → IGNORE
	msg := newTestSignedExecutionPayloadBid(100, 1, 1000)
	ethClockMock.EXPECT().GetCurrentSlot().Return(uint64(50))

	err := service.ProcessMessage(context.Background(), nil, msg)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrIgnore)
	require.Contains(t, err.Error(), "not current")
}

func TestIsCurrentOrNextSlotClockDisparityBoundaries(t *testing.T) {
	ctrl := gomock.NewController(t)
	service, _, _, _, _ := setupExecutionPayloadBidService(t, ctrl)
	lower := service.ethClock.GetSlotTime(99).Add(-maximumGossipClockDisparity)
	upper := service.ethClock.GetSlotTime(101).Add(maximumGossipClockDisparity)

	tests := []struct {
		name string
		now  time.Time
		want bool
	}{
		{name: "before lower", now: lower.Add(-time.Millisecond), want: false},
		{name: "at lower", now: lower, want: true},
		{name: "after lower", now: lower.Add(time.Millisecond), want: true},
		{name: "before upper", now: upper.Add(-time.Millisecond), want: true},
		{name: "at upper", now: upper, want: true},
		{name: "after upper", now: upper.Add(time.Millisecond), want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			require.Equal(t, test.want, isCurrentOrNextSlot(service.ethClock, service.beaconCfg, test.now, 100, maximumGossipClockDisparity))
		})
	}
}

func TestExecutionPayloadBidServiceCurrentSlot(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, ethClockMock, fcMock, epbsPool := setupExecutionPayloadBidService(t, ctrl)

	msg := newTestSignedExecutionPayloadBid(100, 1, 1000)
	addPreferencesToPool(epbsPool, 100)

	// Current slot == bid slot → valid
	ethClockMock.EXPECT().GetCurrentSlot().Return(uint64(100))

	// Set up forkchoice mock
	fcMock.ExecutionPayloadStatusMap[common.HexToHash("0xaaaa")] = execution_client.PayloadStatusValidated
	fcMock.Headers[common.HexToHash("0xbbbb")] = &cltypes.BeaconBlockHeader{}

	err := service.ProcessMessage(context.Background(), nil, msg)
	require.NoError(t, err)
}

func TestExecutionPayloadBidServiceRejectsNonPayloadBuilderVersion(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, ethClockMock, fcMock, epbsPool := setupExecutionPayloadBidService(t, ctrl)

	msg := newTestSignedExecutionPayloadBid(100, 1, 1000)
	addPreferencesToPool(epbsPool, 100)

	parentState := newBidParentState(service.beaconCfg, testDependentRoot)
	parentState.GetBuilders().Get(1).Version = service.beaconCfg.PayloadBuilderVersion + 1
	fcMock.StateAtBlockRootVal[msg.Message.ParentBlockRoot] = parentState

	ethClockMock.EXPECT().GetCurrentSlot().Return(uint64(100))
	fcMock.ExecutionPayloadStatusMap[msg.Message.ParentBlockHash] = execution_client.PayloadStatusValidated
	fcMock.Headers[msg.Message.ParentBlockRoot] = &cltypes.BeaconBlockHeader{}

	err := service.ProcessMessage(context.Background(), nil, msg)
	require.Error(t, err)
	require.Contains(t, err.Error(), "unsupported version")
}

func TestExecutionPayloadBidServiceNextSlot(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, ethClockMock, fcMock, epbsPool := setupExecutionPayloadBidService(t, ctrl)

	msg := newTestSignedExecutionPayloadBid(101, 1, 1000)
	parentState := fcMock.StateAtBlockRootVal[msg.Message.ParentBlockRoot]
	addPreferencesToPool(epbsPool, 101)

	// A next-slot bid becomes eligible at the current slot's payload attestation deadline.
	service.now = func() time.Time {
		return ethClockMock.GetSlotTime(100).Add(time.Duration(service.beaconCfg.PayloadAttestationDueMs()) * time.Millisecond)
	}
	fcMock.Headers[fcMock.HeadVal].Slot = 100

	fcMock.ExecutionPayloadStatusMap[common.HexToHash("0xaaaa")] = execution_client.PayloadStatusValidated
	fcMock.Headers[common.HexToHash("0xbbbb")] = &cltypes.BeaconBlockHeader{}

	err := service.ProcessMessage(context.Background(), nil, msg)
	require.NoError(t, err)
	require.Equal(t, uint64(99), parentState.Slot())
}

func TestExecutionPayloadBidServiceNoPreferences(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, ethClockMock, _, epbsPool := setupExecutionPayloadBidService(t, ctrl)

	msg := newTestSignedExecutionPayloadBid(100, 1, 1000)
	// Do NOT add preferences for slot 100

	ethClockMock.EXPECT().GetCurrentSlot().Return(uint64(100))

	err := service.ProcessMessage(context.Background(), nil, msg)
	require.ErrorIs(t, err, ErrIgnore)

	// Bid should NOT be in highest bids (pending, not validated)
	bidKey := pool.HighestBidKey{Slot: 100, ParentBlockHash: common.HexToHash("0xaaaa"), ParentBlockRoot: common.HexToHash("0xbbbb")}
	_, found := epbsPool.GetHighestBid(bidKey)
	require.False(t, found)
	require.Zero(t, service.validationStateCache.Len())
}

func TestExecutionPayloadBidServiceRejectsNonZeroExecutionPaymentWithMissingStateBeforeQueue(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, ethClockMock, fcMock, _ := setupExecutionPayloadBidService(t, ctrl)
	msg := newTestSignedExecutionPayloadBid(100, 1, 1000)
	msg.Message.ExecutionPayment = 1
	delete(fcMock.StateAtBlockRootVal, msg.Message.ParentBlockRoot)

	ethClockMock.EXPECT().GetCurrentSlot().Return(uint64(100))

	err := service.ProcessMessage(context.Background(), nil, msg)

	require.Error(t, err)
	require.Contains(t, err.Error(), "execution_payment must be 0")
}

func TestExecutionPayloadBidServiceRejectsTooManyBlobCommitmentsWithMissingStateBeforeQueue(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, ethClockMock, fcMock, _ := setupExecutionPayloadBidService(t, ctrl)
	msg := newTestSignedExecutionPayloadBid(100, 1, 1000)
	delete(fcMock.StateAtBlockRootVal, msg.Message.ParentBlockRoot)
	maxBlobs := int(service.beaconCfg.GetBlobParameters(100 / service.beaconCfg.SlotsPerEpoch).MaxBlobsPerBlock)
	for i := 0; i <= maxBlobs; i++ {
		msg.Message.BlobKzgCommitments.Append(&cltypes.KZGCommitment{})
	}

	ethClockMock.EXPECT().GetCurrentSlot().Return(uint64(100))

	err := service.ProcessMessage(context.Background(), nil, msg)

	require.Error(t, err)
	require.Contains(t, err.Error(), "too many blob_kzg_commitments")
}

func TestExecutionPayloadBidServiceWaitsForMatchingDependentRootPreference(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, ethClockMock, fcMock, epbsPool := setupExecutionPayloadBidService(t, ctrl)
	msg := newTestSignedExecutionPayloadBid(100, 1, 1000)
	wrongRoot := common.Hash{0xee}
	epbsPool.ProposerPreferences.Add(pool.ProposerPreferencesKey{Slot: 100, DependentRoot: wrongRoot}, &cltypes.SignedProposerPreferences{
		Message: &cltypes.ProposerPreferences{
			ProposalSlot:   100,
			ValidatorIndex: 99,
			FeeRecipient:   msg.Message.FeeRecipient,
			TargetGasLimit: 30_000_000,
			DependentRoot:  wrongRoot,
		},
	})

	ethClockMock.EXPECT().GetCurrentSlot().Return(uint64(100))
	err := service.ProcessMessage(context.Background(), nil, msg)
	require.ErrorIs(t, err, ErrIgnore)

	addPreferencesToPool(epbsPool, 100)
	fcMock.ExecutionPayloadStatusMap[msg.Message.ParentBlockHash] = execution_client.PayloadStatusValidated
	fcMock.Headers[msg.Message.ParentBlockRoot] = &cltypes.BeaconBlockHeader{}
	ethClockMock.EXPECT().GetCurrentSlot().Return(uint64(100))

	require.NoError(t, service.ProcessMessage(context.Background(), nil, msg))
	_, found := epbsPool.GetHighestBid(pool.HighestBidKey{Slot: 100, ParentBlockHash: msg.Message.ParentBlockHash, ParentBlockRoot: msg.Message.ParentBlockRoot})
	require.True(t, found)
}

func TestExecutionPayloadBidServiceMissingParentStateIsNotQueued(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, ethClockMock, fcMock, epbsPool := setupExecutionPayloadBidService(t, ctrl)
	msg := newTestSignedExecutionPayloadBid(100, 1, 1000)
	addPreferencesToPool(epbsPool, 100)
	fcMock.Headers[msg.Message.ParentBlockRoot] = &cltypes.BeaconBlockHeader{}
	fcMock.ExecutionPayloadStatusMap[msg.Message.ParentBlockHash] = execution_client.PayloadStatusValidated
	delete(fcMock.StateAtBlockRootVal, msg.Message.ParentBlockRoot)

	ethClockMock.EXPECT().GetCurrentSlot().Return(uint64(100))
	err := service.ProcessMessage(context.Background(), nil, msg)
	require.ErrorIs(t, err, ErrIgnore)
	_, found := epbsPool.GetHighestBid(pool.HighestBidKey{Slot: 100, ParentBlockHash: msg.Message.ParentBlockHash, ParentBlockRoot: msg.Message.ParentBlockRoot})
	require.False(t, found)
}

func TestExecutionPayloadBidServiceUsesDependentRootFromForkchoiceStore(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, ethClockMock, fcMock, epbsPool := setupExecutionPayloadBidService(t, ctrl)

	parentState := newBidParentState(service.beaconCfg, common.Hash{0xdd})
	fcMock.StateAtBlockRootVal[common.HexToHash("0xbbbb")] = parentState

	addPreferencesToPoolWithRoot(epbsPool, 100, testDependentRoot)

	msg := newTestSignedExecutionPayloadBid(100, 1, 1000)
	ethClockMock.EXPECT().GetCurrentSlot().Return(uint64(100))
	fcMock.ExecutionPayloadStatusMap[msg.Message.ParentBlockHash] = execution_client.PayloadStatusValidated
	fcMock.Headers[msg.Message.ParentBlockRoot] = &cltypes.BeaconBlockHeader{}

	err := service.ProcessMessage(context.Background(), nil, msg)
	require.NoError(t, err)
	require.Equal(t, uint64(99), parentState.Slot())
	_, found := epbsPool.GetHighestBid(pool.HighestBidKey{Slot: 100, ParentBlockHash: msg.Message.ParentBlockHash, ParentBlockRoot: msg.Message.ParentBlockRoot})
	require.True(t, found)
}

func TestExecutionPayloadBidServiceUsesGenesisDependentRootInEarlyEpoch(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, ethClockMock, fcMock, epbsPool := setupExecutionPayloadBidService(t, ctrl)
	msg := newTestSignedExecutionPayloadBid(1, 1, 1000)
	fcMock.Headers[fcMock.HeadVal].Slot = 0
	genesisRoot := common.HexToHash("0x1234")
	fcMock.Ancestors[0] = forkchoice.ForkChoiceNode{Root: genesisRoot}
	fcMock.Headers[msg.Message.ParentBlockRoot] = &cltypes.BeaconBlockHeader{}
	fcMock.StateAtBlockRootVal[msg.Message.ParentBlockRoot] = newBidParentState(service.beaconCfg, genesisRoot)
	require.NoError(t, fcMock.StateAtBlockRootVal[msg.Message.ParentBlockRoot].SetSlot(0))
	fcMock.StateAtBlockRootVal[msg.Message.ParentBlockRoot].GetBuilders().Get(1).DepositEpoch = 0
	fcMock.ExecutionPayloadStatusMap[msg.Message.ParentBlockHash] = execution_client.PayloadStatusValidated
	addPreferencesToPoolWithRoot(epbsPool, 1, genesisRoot)

	ethClockMock.EXPECT().GetCurrentSlot().Return(uint64(1))

	err := service.ProcessMessage(context.Background(), nil, msg)
	require.NoError(t, err)
}

func TestBidCompatibleWithHead(t *testing.T) {
	headRoot := common.HexToHash("0x10")
	parentRoot := common.HexToHash("0x20")
	parentPayload := common.HexToHash("0x30")
	headPayload := common.HexToHash("0x40")
	headHeader := &cltypes.BeaconBlockHeader{ParentRoot: parentRoot, Slot: 99}
	headBid := &cltypes.ExecutionPayloadBid{ParentBlockHash: parentPayload, BlockHash: headPayload}

	service, _, _, _, _ := setupExecutionPayloadBidService(t, gomock.NewController(t))
	buildsOnParent := &cltypes.ExecutionPayloadBid{Slot: 100, ParentBlockRoot: parentRoot, ParentBlockHash: parentPayload}
	require.True(t, service.bidCompatibleWithHead(buildsOnParent, headRoot, headHeader, headBid, true))
	buildsOnHead := &cltypes.ExecutionPayloadBid{Slot: 100, ParentBlockRoot: headRoot, ParentBlockHash: headPayload}
	require.True(t, service.bidCompatibleWithHead(buildsOnHead, headRoot, headHeader, headBid, true))
	require.False(t, service.bidCompatibleWithHead(buildsOnHead, headRoot, headHeader, headBid, false))
	stale := &cltypes.ExecutionPayloadBid{Slot: 100, ParentBlockRoot: common.HexToHash("0x50"), ParentBlockHash: parentPayload}
	require.False(t, service.bidCompatibleWithHead(stale, headRoot, headHeader, headBid, false))
}

func TestExecutionPayloadBidServiceFirstGloasSlotBuildsOnFuluHead(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	service, _, _, fc, _ := setupExecutionPayloadBidService(t, ctrl)
	headRoot := common.HexToHash("0xf001")
	payloadHash := common.HexToHash("0xf002")
	headBlock := cltypes.NewBeaconBlock(service.beaconCfg, clparams.FuluVersion)
	headBlock.Body.ExecutionPayload.BlockHash = payloadHash
	fc.HeadVal = headRoot
	fc.Headers[headRoot] = &cltypes.BeaconBlockHeader{Slot: 99}
	fc.Blocks[headRoot] = &cltypes.SignedBeaconBlock{Block: headBlock}

	compatible, err := service.isBidCompatibleWithHead(&cltypes.ExecutionPayloadBid{
		Slot: 100, ParentBlockRoot: headRoot, ParentBlockHash: payloadHash,
	})
	require.NoError(t, err)
	require.True(t, compatible)
}

func TestExecutionPayloadBidServiceUsesCoherentHeadNodeSnapshot(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	service, _, _, fc, _ := setupExecutionPayloadBidService(t, ctrl)
	headRoot := fc.HeadVal
	fc.GetHeadNodeFn = func() (forkchoice.ForkChoiceNode, uint64, error) {
		fc.HeadVal = common.HexToHash("0xdead")
		return forkchoice.ForkChoiceNode{Root: headRoot, PayloadStatus: cltypes.PayloadStatusFull}, fc.HeadSlotVal, nil
	}
	compatible, err := service.isBidCompatibleWithHead(&cltypes.ExecutionPayloadBid{
		Slot: 100, ParentBlockRoot: headRoot, ParentBlockHash: common.HexToHash("0xdddd"),
	})
	require.NoError(t, err)
	require.True(t, compatible)
}

func TestSeenBidKeyIncludesParentTuple(t *testing.T) {
	bid1 := newTestSignedExecutionPayloadBid(100, 1, 1000).Message
	bid2 := newTestSignedExecutionPayloadBid(100, 1, 1001).Message
	bid2.ParentBlockRoot = common.HexToHash("0xdddd")
	require.NotEqual(t, newSeenBidKey(bid1), newSeenBidKey(bid2))

	bid2.ParentBlockRoot = bid1.ParentBlockRoot
	bid2.ParentBlockHash = common.HexToHash("0xdddd")
	require.NotEqual(t, newSeenBidKey(bid1), newSeenBidKey(bid2))

	bid2.ParentBlockHash = bid1.ParentBlockHash
	bid2.BuilderIndex++
	require.NotEqual(t, newSeenBidKey(bid1), newSeenBidKey(bid2))
}

func TestExecutionPayloadBidServiceGasLimitIncompatible(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, ethClockMock, fcMock, epbsPool := setupExecutionPayloadBidService(t, ctrl)

	msg := newTestSignedExecutionPayloadBid(100, 1, 1000)
	msg.Message.GasLimit = 99_999 // Incompatible with target 30_000_000 given parent 30_000_000

	addPreferencesToPool(epbsPool, 100)
	ethClockMock.EXPECT().GetCurrentSlot().Return(uint64(100))

	// Set up parent block hash as known with gas limit
	fcMock.ExecutionPayloadStatusMap[common.HexToHash("0xaaaa")] = execution_client.PayloadStatusValidated
	fcMock.ExecutionPayloadGasLimitMap[common.HexToHash("0xaaaa")] = 30_000_000
	fcMock.Headers[msg.Message.ParentBlockRoot] = &cltypes.BeaconBlockHeader{}

	err := service.ProcessMessage(context.Background(), nil, msg)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrIgnore) // Now IGNORE, not REJECT
	require.Contains(t, err.Error(), "gas_limit")
}

func TestExecutionPayloadBidServiceKnownPayloadWithoutGasLimitIsIgnored(t *testing.T) {
	ctrl := gomock.NewController(t)
	service, _, ethClockMock, fcMock, epbsPool := setupExecutionPayloadBidService(t, ctrl)
	msg := newTestSignedExecutionPayloadBid(100, 1, 1000)
	addPreferencesToPool(epbsPool, 100)
	fcMock.ExecutionPayloadStatusMap[msg.Message.ParentBlockHash] = execution_client.PayloadStatusValidated
	delete(fcMock.ExecutionPayloadGasLimitMap, msg.Message.ParentBlockHash)
	ethClockMock.EXPECT().GetCurrentSlot().Return(uint64(100))
	var blsCalls int
	blsVerify = func(_, _, _ []byte) (bool, error) {
		blsCalls++
		return true, nil
	}

	err := service.ProcessMessage(context.Background(), nil, msg)
	require.ErrorIs(t, err, ErrIgnore)
	require.Contains(t, err.Error(), "gas limit")
	require.Zero(t, blsCalls)
	require.Zero(t, service.validationStateCache.Len())
}

func TestExecutionPayloadBidServiceHeadUnavailableDoesNotFetchValidationState(t *testing.T) {
	ctrl := gomock.NewController(t)
	service, _, ethClockMock, fcMock, epbsPool := setupExecutionPayloadBidService(t, ctrl)
	msg := newTestSignedExecutionPayloadBid(100, 1, 1000)
	addPreferencesToPool(epbsPool, 100)
	fcMock.ExecutionPayloadStatusMap[msg.Message.ParentBlockHash] = execution_client.PayloadStatusValidated
	fcMock.GetHeadNodeFn = func() (forkchoice.ForkChoiceNode, uint64, error) {
		return forkchoice.ForkChoiceNode{}, 0, errors.New("head unavailable")
	}
	ethClockMock.EXPECT().GetCurrentSlot().Return(uint64(100))

	err := service.ProcessMessage(context.Background(), nil, msg)
	require.ErrorIs(t, err, ErrIgnore)
	require.Contains(t, err.Error(), "head unavailable")
	require.Zero(t, service.validationStateCache.Len())
}

func TestExecutionPayloadBidServiceDuplicate(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, ethClockMock, fcMock, epbsPool := setupExecutionPayloadBidService(t, ctrl)

	msg := newTestSignedExecutionPayloadBid(100, 1, 1000)
	addPreferencesToPool(epbsPool, 100)

	fcMock.ExecutionPayloadStatusMap[common.HexToHash("0xaaaa")] = execution_client.PayloadStatusValidated
	fcMock.Headers[common.HexToHash("0xbbbb")] = &cltypes.BeaconBlockHeader{}

	// First call succeeds
	ethClockMock.EXPECT().GetCurrentSlot().Return(uint64(100))

	err := service.ProcessMessage(context.Background(), nil, msg)
	require.NoError(t, err)

	// An equal-value bid is ignored before looking up the builder's state.
	delete(fcMock.StateAtBlockRootVal, msg.Message.ParentBlockRoot)
	ethClockMock.EXPECT().GetCurrentSlot().Return(uint64(100))

	err = service.ProcessMessage(context.Background(), nil, msg)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrIgnore)
	require.Contains(t, err.Error(), "not higher than existing")
}

func TestExecutionPayloadBidServiceBuilderInactiveError(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, ethClockMock, fcMock, epbsPool := setupExecutionPayloadBidService(t, ctrl)

	msg := newTestSignedExecutionPayloadBid(100, 1, 1000)
	parentState := newBidParentState(service.beaconCfg, testDependentRoot)
	parentState.GetBuilders().Get(1).WithdrawableEpoch = 3
	fcMock.StateAtBlockRootVal[msg.Message.ParentBlockRoot] = parentState
	fcMock.Headers[msg.Message.ParentBlockRoot] = &cltypes.BeaconBlockHeader{}
	fcMock.ExecutionPayloadStatusMap[msg.Message.ParentBlockHash] = execution_client.PayloadStatusValidated
	addPreferencesToPool(epbsPool, 100)

	ethClockMock.EXPECT().GetCurrentSlot().Return(uint64(100))

	err := service.ProcessMessage(context.Background(), nil, msg)
	require.Error(t, err)
	require.Contains(t, err.Error(), "bid validation failed")
	require.Contains(t, err.Error(), "not active")

	// Should NOT be marked as seen
	seenKey := newSeenBidKey(msg.Message)
	require.Zero(t, service.seenCache.Count(seenKey))
}

func TestExecutionPayloadBidServiceRejectsInvalidBuilderBeforeBalance(t *testing.T) {
	for _, inactive := range []bool{false, true} {
		service, _, clock, fc, _ := setupExecutionPayloadBidService(t, gomock.NewController(t))
		msg := newTestSignedExecutionPayloadBid(100, 1, 1000)
		clock.EXPECT().GetCurrentSlot().Return(uint64(100)).AnyTimes()
		fc.ExecutionPayloadStatusMap[msg.Message.ParentBlockHash] = execution_client.PayloadStatusValidated
		builder := fc.StateAtBlockRootVal[msg.Message.ParentBlockRoot].GetBuilders().Get(1)
		builder.Balance = 0
		want := "unsupported version"
		if inactive {
			builder.WithdrawableEpoch = 3
			want = "not active"
		} else {
			builder.Version = service.beaconCfg.PayloadBuilderVersion + 1
		}
		err := service.ValidateBid(t.Context(), msg)
		require.ErrorContains(t, err, want)
		require.NotErrorIs(t, err, ErrIgnore)
	}
}

func TestExecutionPayloadBidServiceParentBlockHashUnknown(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, ethClockMock, fcMock, epbsPool := setupExecutionPayloadBidService(t, ctrl)

	msg := newTestSignedExecutionPayloadBid(100, 1, 1000)
	addPreferencesToPool(epbsPool, 100)

	ethClockMock.EXPECT().GetCurrentSlot().Return(uint64(100))

	// parent_block_hash NOT in forkchoice
	// (ExecutionPayloadStatusMap is empty for this hash)
	fcMock.Headers[msg.Message.ParentBlockRoot] = &cltypes.BeaconBlockHeader{}

	err := service.ProcessMessage(context.Background(), nil, msg)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrIgnore)
	require.Contains(t, err.Error(), "parent_block_hash")
}

func TestExecutionPayloadBidServiceParentBlockRootUnknown(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, ethClockMock, fcMock, epbsPool := setupExecutionPayloadBidService(t, ctrl)

	msg := newTestSignedExecutionPayloadBid(100, 1, 1000)
	addPreferencesToPool(epbsPool, 100)

	ethClockMock.EXPECT().GetCurrentSlot().Return(uint64(100))

	// parent_block_hash known, but parent_block_root NOT known
	fcMock.ExecutionPayloadStatusMap[common.HexToHash("0xaaaa")] = execution_client.PayloadStatusValidated
	// Headers map is empty → parent_block_root not found
	delete(fcMock.Headers, msg.Message.ParentBlockRoot)
	delete(fcMock.StateAtBlockRootVal, msg.Message.ParentBlockRoot)

	err := service.ProcessMessage(context.Background(), nil, msg)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrIgnore)
	require.Contains(t, err.Error(), "parent_block_root")
}

func TestExecutionPayloadBidServiceHighestBid(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, ethClockMock, fcMock, epbsPool := setupExecutionPayloadBidService(t, ctrl)

	fcMock.ExecutionPayloadStatusMap[common.HexToHash("0xaaaa")] = execution_client.PayloadStatusValidated
	fcMock.Headers[common.HexToHash("0xbbbb")] = &cltypes.BeaconBlockHeader{}

	addPreferencesToPool(epbsPool, 100)

	// First bid: value 1000
	msg1 := newTestSignedExecutionPayloadBid(100, 1, 1000)
	ethClockMock.EXPECT().GetCurrentSlot().Return(uint64(100))

	err := service.ProcessMessage(context.Background(), nil, msg1)
	require.NoError(t, err)

	// Check highest bid
	bidKey := pool.HighestBidKey{Slot: 100, ParentBlockHash: common.HexToHash("0xaaaa"), ParentBlockRoot: common.HexToHash("0xbbbb")}
	stored, found := epbsPool.GetHighestBid(bidKey)
	require.True(t, found)
	require.Equal(t, uint64(1000), stored.Message.Value)

	// Second bid from different builder: value 2000 (higher → should replace)
	msg2 := newTestSignedExecutionPayloadBid(100, 2, 2000)
	ethClockMock.EXPECT().GetCurrentSlot().Return(uint64(100))

	err = service.ProcessMessage(context.Background(), nil, msg2)
	require.NoError(t, err)

	stored, found = epbsPool.GetHighestBid(bidKey)
	require.True(t, found)
	require.Equal(t, uint64(2000), stored.Message.Value)

	// Third bid from yet another builder: value 500 (lower → IGNORE)
	msg3 := newTestSignedExecutionPayloadBid(100, 3, 500)
	ethClockMock.EXPECT().GetCurrentSlot().Return(uint64(100))

	err = service.ProcessMessage(context.Background(), nil, msg3)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrIgnore)
	require.Contains(t, err.Error(), "not higher than existing")

	// Highest bid should still be 2000
	stored, found = epbsPool.GetHighestBid(bidKey)
	require.True(t, found)
	require.Equal(t, uint64(2000), stored.Message.Value)
}

func TestExecutionPayloadBidServiceStoreValidBidDoesNotOverwriteHigherBid(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, _, _, epbsPool := setupExecutionPayloadBidService(t, ctrl)
	service.now = func() time.Time { return time.Unix(100*12, 0) }
	high := newTestSignedExecutionPayloadBid(100, 1, 2000)
	low := newTestSignedExecutionPayloadBid(100, 2, 500)

	require.NoError(t, service.storeValidBidAt(high, time.Time{}, 1, false))
	err := service.storeValidBidAt(low, time.Time{}, 1, false)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrIgnore)

	bidKey := pool.HighestBidKey{Slot: 100, ParentBlockHash: high.Message.ParentBlockHash, ParentBlockRoot: high.Message.ParentBlockRoot}
	stored, found := epbsPool.GetHighestBid(bidKey)
	require.True(t, found)
	require.Equal(t, high, stored)
	require.Zero(t, service.seenCache.Count(newSeenBidKey(low.Message)))
}

func TestExecutionPayloadBidServiceSeenBidsRetainsEveryBidInGossipWindow(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, _, _, _ := setupExecutionPayloadBidService(t, ctrl)
	service.now = func() time.Time { return time.Unix(100*12, 0) }

	const builders = 576
	for builderIndex := range uint64(builders) {
		bid := newTestSignedExecutionPayloadBid(100, builderIndex, 1000)
		bid.Message.ParentBlockHash[0] = byte(builderIndex)
		bid.Message.ParentBlockHash[1] = byte(builderIndex >> 8)
		bid.Message.ParentBlockRoot[0] = byte(builderIndex)
		bid.Message.ParentBlockRoot[1] = byte(builderIndex >> 8)
		require.NoError(t, service.storeValidBidAt(bid, service.now(), 1, false))
	}

	first := newTestSignedExecutionPayloadBid(100, 0, 1000)
	require.NotZero(t, service.seenCache.Count(newSeenBidKey(first.Message)))
	firstKey := pool.HighestBidKey{Slot: 100, ParentBlockHash: first.Message.ParentBlockHash, ParentBlockRoot: first.Message.ParentBlockRoot}
	_, found := service.epbsPool.HighestBids.Get(firstKey)
	require.True(t, found)
	lower := newTestSignedExecutionPayloadBid(100, builders+1, 999)
	err := service.storeValidBidAt(lower, service.now(), 1, false)
	require.ErrorIs(t, err, ErrIgnore)
	stored, found := service.epbsPool.HighestBids.Get(firstKey)
	require.True(t, found)
	require.Equal(t, uint64(1000), stored.Message.Value)
}

func TestExecutionPayloadBidServiceSeenBidsPrunesAfterGossipWindow(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, _, _, _ := setupExecutionPayloadBidService(t, ctrl)
	boundary := time.Unix(101*12, 0).Add(maximumGossipClockDisparity)
	service.now = func() time.Time { return boundary }
	stale := newTestSignedExecutionPayloadBid(100, 1, 1000)
	require.NoError(t, service.storeValidBidAt(stale, service.now(), 1, false))
	require.NotZero(t, service.seenCache.Count(newSeenBidKey(stale.Message)))

	service.now = func() time.Time { return boundary.Add(time.Nanosecond) }
	trigger := newTestSignedExecutionPayloadBid(101, 2, 1000)
	trigger.Message.ParentBlockHash = common.Hash{2}
	trigger.Message.ParentBlockRoot = common.Hash{3}
	require.NoError(t, service.storeValidBidAt(trigger, service.now(), 1, false))
	require.Zero(t, service.seenCache.Count(newSeenBidKey(stale.Message)))
	_, found := service.epbsPool.HighestBids.Get(pool.HighestBidKey{
		Slot:            stale.Message.Slot,
		ParentBlockHash: stale.Message.ParentBlockHash,
		ParentBlockRoot: stale.Message.ParentBlockRoot,
	})
	require.False(t, found)
}

func TestExecutionPayloadBidServiceRetainsPreferencesThroughBidWindow(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	service, _, _, fc, epbsPool := setupExecutionPayloadBidService(t, ctrl)
	bid := newTestSignedExecutionPayloadBid(100, 1, 1000)
	dependentRoot := fc.Ancestors[63].Root
	preferences := &cltypes.SignedProposerPreferences{Message: &cltypes.ProposerPreferences{
		ProposalSlot:  bid.Message.Slot,
		DependentRoot: dependentRoot,
	}}
	epbsPool.ProposerPreferences.Add(pool.ProposerPreferencesKey{Slot: bid.Message.Slot, DependentRoot: dependentRoot}, preferences)
	now := time.Unix(100*12, 0).Add(maximumGossipClockDisparity + time.Nanosecond)
	epbsPool.ProposerPreferences.PruneSlots(func(entrySlot uint64) bool {
		return isPastBidWindow(service.ethClock, service.beaconCfg, now, entrySlot)
	})

	matched, ok, err := service.matchingProposerPreferences(bid)
	require.NoError(t, err)
	require.True(t, ok)
	require.Same(t, preferences, matched)
}

func TestExecutionPayloadBidServiceRejectsLowerBidBeforeStateFetch(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, ethClockMock, fcMock, epbsPool := setupExecutionPayloadBidService(t, ctrl)

	msg := newTestSignedExecutionPayloadBid(100, 3, 500)
	existing := newTestSignedExecutionPayloadBid(100, 1, 2000)
	bidKey := pool.HighestBidKey{Slot: msg.Message.Slot, ParentBlockHash: msg.Message.ParentBlockHash, ParentBlockRoot: msg.Message.ParentBlockRoot}
	epbsPool.StoreHighestBid(bidKey, existing)

	delete(fcMock.StateAtBlockRootVal, msg.Message.ParentBlockRoot)

	ethClockMock.EXPECT().GetCurrentSlot().Return(uint64(100))
	err := service.ProcessMessage(context.Background(), nil, msg)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrIgnore)
	require.Contains(t, err.Error(), "not higher than existing")
	require.Zero(t, service.validationStateCache.Len())
}

func TestExecutionPayloadBidServiceAcceptsSameBuilderAtSameSlotForDifferentParent(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, ethClockMock, fcMock, epbsPool := setupExecutionPayloadBidService(t, ctrl)

	parentHash1 := common.HexToHash("0xaaaa")
	parentHash2 := common.HexToHash("0xdddd")
	parentRoot1 := common.HexToHash("0xbbbb")
	parentRoot2 := common.HexToHash("0xeeee")

	fcMock.ExecutionPayloadStatusMap[parentHash1] = execution_client.PayloadStatusValidated
	fcMock.ExecutionPayloadStatusMap[parentHash2] = execution_client.PayloadStatusValidated
	fcMock.ExecutionPayloadGasLimitMap[parentHash2] = 30_000_000
	fcMock.Headers[parentRoot1] = &cltypes.BeaconBlockHeader{Slot: 99}
	fcMock.StateAtBlockRootVal[parentRoot2] = newBidParentState(service.beaconCfg, testDependentRoot)

	addPreferencesToPool(epbsPool, 100)

	msg1 := newTestSignedExecutionPayloadBid(100, 1, 1000)
	msg1.Message.ParentBlockHash = parentHash1
	ethClockMock.EXPECT().GetCurrentSlot().Return(uint64(100))

	err := service.ProcessMessage(context.Background(), nil, msg1)
	require.NoError(t, err)

	msg2 := newTestSignedExecutionPayloadBid(100, 1, 500)
	msg2.Message.ParentBlockHash = parentHash2
	msg2.Message.ParentBlockRoot = parentRoot2
	ethClockMock.EXPECT().GetCurrentSlot().Return(uint64(100))

	err = service.ProcessMessage(context.Background(), nil, msg2)
	require.NoError(t, err)

	bidKey1 := pool.HighestBidKey{Slot: 100, ParentBlockHash: parentHash1, ParentBlockRoot: parentRoot1}
	bidKey2 := pool.HighestBidKey{Slot: 100, ParentBlockHash: parentHash2, ParentBlockRoot: parentRoot2}
	stored1, found1 := epbsPool.GetHighestBid(bidKey1)
	stored2, found2 := epbsPool.GetHighestBid(bidKey2)
	require.True(t, found1)
	require.True(t, found2)
	require.Equal(t, uint64(1000), stored1.Message.Value)
	require.Equal(t, uint64(500), stored2.Message.Value)
}

func TestExecutionPayloadBidServiceSuccess(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, ethClockMock, fcMock, epbsPool := setupExecutionPayloadBidService(t, ctrl)

	msg := newTestSignedExecutionPayloadBid(100, 1, 1000)
	addPreferencesToPool(epbsPool, 100)

	ethClockMock.EXPECT().GetCurrentSlot().Return(uint64(100))

	fcMock.ExecutionPayloadStatusMap[common.HexToHash("0xaaaa")] = execution_client.PayloadStatusValidated
	fcMock.Headers[common.HexToHash("0xbbbb")] = &cltypes.BeaconBlockHeader{}

	err := service.ProcessMessage(context.Background(), nil, msg)
	require.NoError(t, err)

	// Verify stored in seen cache
	seenKey := newSeenBidKey(msg.Message)
	require.NotZero(t, service.seenCache.Count(seenKey))

	// Verify stored in pool
	bidKey := pool.HighestBidKey{Slot: 100, ParentBlockHash: common.HexToHash("0xaaaa"), ParentBlockRoot: common.HexToHash("0xbbbb")}
	stored, found := epbsPool.GetHighestBid(bidKey)
	require.True(t, found)
	require.Equal(t, msg, stored)
}

func TestExecutionPayloadBidServiceParentBuilderExitPredicate(t *testing.T) {
	for _, test := range []struct {
		name                                string
		fullParent, samePubkey, sameAddress bool
	}{
		{"matching full parent", true, true, true},
		{"different pubkey", true, false, true},
		{"different address", true, true, false},
		{"empty parent", false, true, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			service, _, clock, fc, epbsPool := setupExecutionPayloadBidService(t, gomock.NewController(t))
			msg := newTestSignedExecutionPayloadBid(100, 1, 1000)
			addPreferencesToPool(epbsPool, 100)
			clock.EXPECT().GetCurrentSlot().Return(uint64(100)).AnyTimes()
			fc.ExecutionPayloadStatusMap[msg.Message.ParentBlockHash] = execution_client.PayloadStatusValidated
			parent := fc.StateAtBlockRootVal[msg.Message.ParentBlockRoot]
			if test.fullParent {
				parent.SetLatestExecutionPayloadBid(&cltypes.ExecutionPayloadBid{BlockHash: msg.Message.ParentBlockHash})
			}
			builder := parent.GetBuilders().Get(1)
			builder.Pubkey = common.Bytes48{1}
			builder.ExecutionAddress = common.Address{2}
			request := &solid.BuilderExitRequest{PubKey: builder.Pubkey, SourceAddress: builder.ExecutionAddress}
			if !test.samePubkey {
				request.PubKey[0]++
			}
			if !test.sameAddress {
				request.SourceAddress[0]++
			}
			requests := cltypes.NewExecutionRequests(service.beaconCfg)
			requests.BuilderExits.Append(request)
			if test.fullParent {
				fc.Envelopes[msg.Message.ParentBlockRoot] = &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{ExecutionRequests: requests}}
			}
			reader := &countingBidEnvelopeReader{ForkChoiceStorageReader: fc}
			service.forkchoiceStore = reader
			err := service.ProcessMessage(t.Context(), nil, msg)
			if test.fullParent && test.samePubkey && test.sameAddress {
				require.ErrorIs(t, err, ErrIgnore)
				require.ErrorContains(t, err, "builder may exit")
				require.Zero(t, service.seenCache.Count(newSeenBidKey(msg.Message)))
				require.Empty(t, epbsPool.HighestBids.Keys())
				request.PubKey[0]++
				request.SourceAddress[0]++
				require.ErrorIs(t, service.ValidateBid(t.Context(), msg), ErrIgnore)
			} else {
				require.NoError(t, err)
				require.NotZero(t, service.seenCache.Count(newSeenBidKey(msg.Message)))
				require.Len(t, epbsPool.HighestBids.Keys(), 1)
				require.NoError(t, service.ValidateBid(t.Context(), msg))
			}
			wantReads := int32(0)
			if test.fullParent {
				wantReads = 1
			}
			require.Equal(t, wantReads, reader.reads.Load())
		})
	}
}

func TestExecutionPayloadBidServicePreGloasParentDoesNotReadLatestBid(t *testing.T) {
	service, _, _, fc, _ := setupExecutionPayloadBidService(t, gomock.NewController(t))
	msg := newTestSignedExecutionPayloadBid(100, 1, 1000)
	parent := fc.StateAtBlockRootVal[msg.Message.ParentBlockRoot]
	parent.SetLatestExecutionPayloadBid(nil)
	view, err := newBidValidationView(parent, service.beaconCfg, state2.GetEpochAtSlot(service.beaconCfg, msg.Message.Slot))
	require.NoError(t, err)
	entry := &bidValidationStateEntry{
		view:          view,
		parentSlot:    99,
		parentVersion: clparams.FuluVersion,
		parentRandao:  msg.Message.PrevRandao,
	}

	require.NotPanics(t, func() {
		builder, err := entry.builderForBid(msg.Message, service.beaconCfg)
		require.NoError(t, err)
		require.NoError(t, service.validateBidAuthentication(t.Context(), msg, entry, builder, time.Now()))
	})
}

func TestExecutionPayloadBidServiceGloasParentRejectsMissingLatestBid(t *testing.T) {
	service, _, _, fc, _ := setupExecutionPayloadBidService(t, gomock.NewController(t))
	msg := newTestSignedExecutionPayloadBid(100, 1, 1000)
	parent := fc.StateAtBlockRootVal[msg.Message.ParentBlockRoot]
	parent.SetLatestExecutionPayloadBid(nil)
	view, err := newBidValidationView(parent, service.beaconCfg, state2.GetEpochAtSlot(service.beaconCfg, msg.Message.Slot))
	require.NoError(t, err)
	entry := &bidValidationStateEntry{
		view:          view,
		parentSlot:    99,
		parentVersion: clparams.GloasVersion,
		parentRandao:  msg.Message.PrevRandao,
	}

	require.NotPanics(t, func() {
		builder, err := entry.builderForBid(msg.Message, service.beaconCfg)
		require.NoError(t, err)
		err = service.validateBidAuthentication(t.Context(), msg, entry, builder, time.Now())
		require.ErrorIs(t, err, ErrIgnore)
		require.ErrorContains(t, err, "latest execution payload bid unavailable")
	})
}

func TestExecutionPayloadBidServiceReusesParentExitSummary(t *testing.T) {
	service, _, clock, fc, _ := setupExecutionPayloadBidService(t, gomock.NewController(t))
	msg := newTestSignedExecutionPayloadBid(100, 1, 1000)
	clock.EXPECT().GetCurrentSlot().Return(uint64(100)).AnyTimes()
	fc.ExecutionPayloadStatusMap[msg.Message.ParentBlockHash] = execution_client.PayloadStatusValidated
	parent := fc.StateAtBlockRootVal[msg.Message.ParentBlockRoot]
	parent.SetLatestExecutionPayloadBid(&cltypes.ExecutionPayloadBid{BlockHash: msg.Message.ParentBlockHash})
	fc.Envelopes[msg.Message.ParentBlockRoot] = &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{
		ExecutionRequests: cltypes.NewExecutionRequests(service.beaconCfg),
	}}
	reader := &countingBidEnvelopeReader{ForkChoiceStorageReader: fc}
	service.forkchoiceStore = reader

	require.NoError(t, service.ValidateBid(t.Context(), msg))
	require.NoError(t, service.ValidateBid(t.Context(), msg))
	require.Equal(t, int32(1), reader.reads.Load())
}

type countingBidEnvelopeReader struct {
	forkchoice.ForkChoiceStorageReader
	reads      atomic.Int32
	err        error
	beforeRead func()
}

type cachedParentExitReader struct {
	*countingBidEnvelopeReader
	root         common.Hash
	requests     []solid.BuilderExitRequest
	unavailable  atomic.Bool
	beforeLookup func()
}

func (r *cachedParentExitReader) GetCachedParentBuilderExitRequests(root common.Hash) ([]solid.BuilderExitRequest, bool) {
	if r.beforeLookup != nil {
		r.beforeLookup()
	}
	if root != r.root || r.unavailable.Load() {
		return nil, false
	}
	return r.requests, true
}

func (r *countingBidEnvelopeReader) ReadEnvelopeFromDisk(root common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error) {
	r.reads.Add(1)
	if r.beforeRead != nil {
		r.beforeRead()
	}
	if r.err != nil {
		return nil, r.err
	}
	return r.ForkChoiceStorageReader.ReadEnvelopeFromDisk(root)
}

func TestExecutionPayloadBidServiceUsesCachedParentExitSummary(t *testing.T) {
	service, _, _, fc, _ := setupExecutionPayloadBidService(t, gomock.NewController(t))
	root := common.HexToHash("0x01")
	reader := &cachedParentExitReader{
		countingBidEnvelopeReader: &countingBidEnvelopeReader{ForkChoiceStorageReader: fc},
		root:                      root,
		requests:                  []solid.BuilderExitRequest{{SourceAddress: common.Address{1}}},
	}
	service.forkchoiceStore = reader

	requests, err := service.parentBuilderExitRequests(t.Context(), root, time.Now())
	require.NoError(t, err)
	require.Equal(t, reader.requests, requests)
	require.Zero(t, reader.reads.Load())
	reader.requests[0].SourceAddress[0] = 2
	requests, err = service.parentBuilderExitRequests(t.Context(), root, time.Now())
	require.NoError(t, err)
	require.Equal(t, byte(1), requests[0].SourceAddress[0])
}

func TestExecutionPayloadBidServiceHotCacheSupersedesTransientFailure(t *testing.T) {
	service, _, _, fc, _ := setupExecutionPayloadBidService(t, gomock.NewController(t))
	root := common.HexToHash("0x01")
	reader := &cachedParentExitReader{
		countingBidEnvelopeReader: &countingBidEnvelopeReader{ForkChoiceStorageReader: fc},
		root:                      root,
		requests:                  []solid.BuilderExitRequest{{SourceAddress: common.Address{1}}},
	}
	service.forkchoiceStore = reader
	now := time.Unix(100*12, 0)
	service.parentExitsCache.Add(root, parentBuilderExitsResult{
		err:     errBidDependencyUnavailable,
		retryAt: now.Add(parentBuilderExitsRetryDelay),
	})

	requests, err := service.parentBuilderExitRequests(t.Context(), root, now)
	require.NoError(t, err)
	require.Equal(t, reader.requests, requests)
	require.Zero(t, reader.reads.Load())
}

func TestExecutionPayloadBidServiceRechecksHotCacheAfterWaitingForWork(t *testing.T) {
	service, _, _, fc, _ := setupExecutionPayloadBidService(t, gomock.NewController(t))
	root := common.HexToHash("0x01")
	now := time.Unix(100*12, 0)
	service.now = func() time.Time { return now }
	firstLookup := make(chan struct{})
	var once sync.Once
	reader := &cachedParentExitReader{
		countingBidEnvelopeReader: &countingBidEnvelopeReader{
			ForkChoiceStorageReader: fc,
			err:                     errors.New("temporary read failure"),
		},
		root:     root,
		requests: []solid.BuilderExitRequest{{SourceAddress: common.Address{1}}},
		beforeLookup: func() {
			once.Do(func() { close(firstLookup) })
		},
	}
	reader.unavailable.Store(true)
	service.forkchoiceStore = reader
	service.parentExitsWork <- struct{}{}

	type result struct {
		requests []solid.BuilderExitRequest
		err      error
	}
	results := make(chan result, 1)
	go func() {
		requests, err := service.parentBuilderExitRequests(t.Context(), root, now)
		results <- result{requests: requests, err: err}
	}()
	<-firstLookup
	reader.unavailable.Store(false)
	<-service.parentExitsWork

	got := <-results
	require.NoError(t, got.err)
	require.Equal(t, reader.requests, got.requests)
	require.Zero(t, reader.reads.Load())
}

func TestExecutionPayloadBidServiceRefreshesRetryTimeAfterWaitingForWork(t *testing.T) {
	service, _, _, fc, _ := setupExecutionPayloadBidService(t, gomock.NewController(t))
	root := common.HexToHash("0x01")
	now := time.Unix(100*12, 0)
	currentTime := now
	service.now = func() time.Time { return currentTime }
	firstLookup := make(chan struct{})
	var once sync.Once
	reader := &cachedParentExitReader{
		countingBidEnvelopeReader: &countingBidEnvelopeReader{ForkChoiceStorageReader: fc},
		root:                      root,
		beforeLookup: func() {
			once.Do(func() { close(firstLookup) })
		},
	}
	reader.unavailable.Store(true)
	service.forkchoiceStore = reader
	fc.Envelopes[root] = &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{
		ExecutionRequests: cltypes.NewExecutionRequests(service.beaconCfg),
	}}
	service.parentExitsWork <- struct{}{}

	type result struct {
		requests []solid.BuilderExitRequest
		err      error
	}
	results := make(chan result, 1)
	go func() {
		requests, err := service.parentBuilderExitRequests(t.Context(), root, now)
		results <- result{requests: requests, err: err}
	}()
	<-firstLookup
	service.parentExitsMu.Lock()
	service.parentExitsCache.Add(root, parentBuilderExitsResult{
		err:     errBidDependencyUnavailable,
		retryAt: now.Add(parentBuilderExitsRetryDelay),
	})
	service.parentExitsMu.Unlock()
	currentTime = now.Add(2 * parentBuilderExitsRetryDelay)
	<-service.parentExitsWork

	got := <-results
	require.NoError(t, got.err)
	require.Empty(t, got.requests)
	require.Equal(t, int32(1), reader.reads.Load())
}

func TestExecutionPayloadBidServiceRetriesUnavailableParentExits(t *testing.T) {
	service, _, clock, fc, _ := setupExecutionPayloadBidService(t, gomock.NewController(t))
	msg := newTestSignedExecutionPayloadBid(100, 1, 1000)
	clock.EXPECT().GetCurrentSlot().Return(uint64(100)).AnyTimes()
	fc.ExecutionPayloadStatusMap[msg.Message.ParentBlockHash] = execution_client.PayloadStatusValidated
	fc.StateAtBlockRootVal[msg.Message.ParentBlockRoot].SetLatestExecutionPayloadBid(&cltypes.ExecutionPayloadBid{BlockHash: msg.Message.ParentBlockHash})
	reader := &countingBidEnvelopeReader{ForkChoiceStorageReader: fc}
	service.forkchoiceStore = reader
	now := time.Unix(100*12, 0)
	service.now = func() time.Time { return now }
	advance := func() { now = now.Add(parentBuilderExitsRetryDelay) }
	for range 2 {
		require.ErrorIs(t, service.ValidateBid(t.Context(), msg), errBidDependencyUnavailable)
		advance()
	}
	fc.Envelopes[msg.Message.ParentBlockRoot] = &cltypes.SignedExecutionPayloadEnvelope{}
	require.ErrorIs(t, service.ValidateBid(t.Context(), msg), errBidDependencyUnavailable)
	advance()
	fc.Envelopes[msg.Message.ParentBlockRoot].Message = &cltypes.ExecutionPayloadEnvelope{}
	require.ErrorIs(t, service.ValidateBid(t.Context(), msg), errBidDependencyUnavailable)
	advance()
	fc.Envelopes[msg.Message.ParentBlockRoot].Message.ExecutionRequests = cltypes.NewExecutionRequests(service.beaconCfg)
	readErr := errors.New("temporary read failure")
	reader.err = readErr
	err := service.ValidateBid(t.Context(), msg)
	require.ErrorIs(t, err, errBidDependencyUnavailable)
	require.ErrorIs(t, err, readErr)
	advance()
	reader.err = nil
	require.NoError(t, service.ValidateBid(t.Context(), msg))
	require.NoError(t, service.ValidateBid(t.Context(), msg))
	require.Equal(t, int32(6), reader.reads.Load())
}

func TestExecutionPayloadBidServiceCollapsesConcurrentFailedParentExitReads(t *testing.T) {
	service, _, clock, fc, _ := setupExecutionPayloadBidService(t, gomock.NewController(t))
	msg := newTestSignedExecutionPayloadBid(100, 1, 1000)
	clock.EXPECT().GetCurrentSlot().Return(uint64(100)).AnyTimes()
	fc.ExecutionPayloadStatusMap[msg.Message.ParentBlockHash] = execution_client.PayloadStatusValidated
	fc.StateAtBlockRootVal[msg.Message.ParentBlockRoot].SetLatestExecutionPayloadBid(&cltypes.ExecutionPayloadBid{BlockHash: msg.Message.ParentBlockHash})
	fc.Envelopes[msg.Message.ParentBlockRoot] = &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{ExecutionRequests: cltypes.NewExecutionRequests(service.beaconCfg)}}
	started, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	readErr := errors.New("temporary read failure")
	reader := &countingBidEnvelopeReader{ForkChoiceStorageReader: fc, err: readErr, beforeRead: func() {
		once.Do(func() { close(started) })
		<-release
	}}
	service.forkchoiceStore = reader
	now := time.Unix(100*12, 0)
	service.now = func() time.Time { return now }

	results := make(chan error, 1)
	go func() { results <- service.ValidateBid(t.Context(), msg) }()
	<-started
	service.validationStateCache.Remove(bidValidationStateKey{parentBlockRoot: msg.Message.ParentBlockRoot, slot: msg.Message.Slot})
	canceled := make(chan error, 7)
	for range 7 {
		canceledCtx, cancel := context.WithCancel(t.Context())
		cancel()
		go func() { canceled <- service.ValidateBid(canceledCtx, msg) }()
	}
	for range 7 {
		err := <-canceled
		require.ErrorIs(t, err, ErrIgnore)
		require.ErrorIs(t, err, context.Canceled)
	}
	close(release)

	err := <-results
	require.ErrorIs(t, err, errBidDependencyUnavailable)
	require.ErrorIs(t, err, readErr)
	require.Equal(t, int32(1), reader.reads.Load())

	reader.beforeRead = nil
	require.ErrorIs(t, service.ValidateBid(t.Context(), msg), readErr)
	require.Equal(t, int32(1), reader.reads.Load())

	now = now.Add(parentBuilderExitsRetryDelay)
	reader.err = nil
	require.NoError(t, service.ValidateBid(t.Context(), msg))
	require.Equal(t, int32(2), reader.reads.Load())
}

func TestExecutionPayloadBidServiceBoundsDistinctParentExitReads(t *testing.T) {
	service, _, _, fc, _ := setupExecutionPayloadBidService(t, gomock.NewController(t))
	started, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	readErr := errors.New("temporary read failure")
	reader := &countingBidEnvelopeReader{ForkChoiceStorageReader: fc, err: readErr, beforeRead: func() {
		once.Do(func() { close(started) })
		<-release
	}}
	service.forkchoiceStore = reader
	now := time.Unix(100*12, 0)
	service.now = func() time.Time { return now }
	first := make(chan error, 1)
	go func() {
		_, err := service.parentBuilderExitRequests(t.Context(), common.HexToHash("0x01"), now)
		first <- err
	}()
	<-started

	for i := byte(2); i < 10; i++ {
		ctx, cancel := context.WithCancel(t.Context())
		result := make(chan error, 1)
		go func(root common.Hash) {
			_, err := service.parentBuilderExitRequests(ctx, root, now)
			result <- err
		}(common.BytesToHash([]byte{i}))
		cancel()
		err := <-result
		require.ErrorIs(t, err, ErrIgnore)
		require.ErrorIs(t, err, context.Canceled)
	}
	service.parentExitsMu.Lock()
	require.Len(t, service.parentExitsCalls, parentBuilderExitsMaxInFlight)
	service.parentExitsMu.Unlock()
	require.Equal(t, int32(1), reader.reads.Load())
	close(release)
	require.ErrorIs(t, <-first, readErr)
}

func TestExecutionPayloadBidServiceCollapsesConcurrentParentExitReads(t *testing.T) {
	service, _, clock, fc, _ := setupExecutionPayloadBidService(t, gomock.NewController(t))
	msg := newTestSignedExecutionPayloadBid(100, 1, 1000)
	clock.EXPECT().GetCurrentSlot().Return(uint64(100)).AnyTimes()
	fc.ExecutionPayloadStatusMap[msg.Message.ParentBlockHash] = execution_client.PayloadStatusValidated
	fc.StateAtBlockRootVal[msg.Message.ParentBlockRoot].SetLatestExecutionPayloadBid(&cltypes.ExecutionPayloadBid{BlockHash: msg.Message.ParentBlockHash})
	fc.Envelopes[msg.Message.ParentBlockRoot] = &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{ExecutionRequests: cltypes.NewExecutionRequests(service.beaconCfg)}}
	started, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	reader := &countingBidEnvelopeReader{ForkChoiceStorageReader: fc, beforeRead: func() {
		once.Do(func() { close(started) })
		<-release
	}}
	service.forkchoiceStore = reader
	results := make(chan error, 8)
	for range 8 {
		go func() { results <- service.ValidateBid(t.Context(), msg) }()
	}
	<-started
	close(release)
	for range 8 {
		require.NoError(t, <-results)
	}
	require.Equal(t, int32(1), reader.reads.Load())
}

func TestExecutionPayloadBidServiceRetriesInvalidParentExitSummary(t *testing.T) {
	for _, nilRequest := range []bool{false, true} {
		service, _, clock, fc, _ := setupExecutionPayloadBidService(t, gomock.NewController(t))
		msg := newTestSignedExecutionPayloadBid(100, 1, 1000)
		clock.EXPECT().GetCurrentSlot().Return(uint64(100)).AnyTimes()
		now := time.Unix(100*12, 0)
		service.now = func() time.Time { return now }
		fc.ExecutionPayloadStatusMap[msg.Message.ParentBlockHash] = execution_client.PayloadStatusValidated
		fc.StateAtBlockRootVal[msg.Message.ParentBlockRoot].SetLatestExecutionPayloadBid(&cltypes.ExecutionPayloadBid{BlockHash: msg.Message.ParentBlockHash})
		requests := cltypes.NewExecutionRequests(service.beaconCfg)
		if nilRequest {
			requests.BuilderExits.Append(nil)
		} else {
			requests.BuilderExits.Append(&solid.BuilderExitRequest{})
			requests.BuilderExits.Append(&solid.BuilderExitRequest{})
			service.beaconCfg.MaxBuilderExitRequestsPerPayload = 1
		}
		fc.Envelopes[msg.Message.ParentBlockRoot] = &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{ExecutionRequests: requests}}
		require.ErrorIs(t, service.ValidateBid(t.Context(), msg), errBidDependencyUnavailable)
		requests.BuilderExits.Clear()
		now = now.Add(parentBuilderExitsRetryDelay)
		require.NoError(t, service.ValidateBid(t.Context(), msg))
	}
}

func TestExecutionPayloadBidServiceRejectsWhenPreferencesAreMissing(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	service, _, ethClock, _, _ := setupExecutionPayloadBidService(t, ctrl)
	msg := newTestSignedExecutionPayloadBid(100, 1, 1000)
	ethClock.EXPECT().GetCurrentSlot().Return(uint64(100))

	err := service.ProcessMessage(context.Background(), nil, msg)
	require.ErrorIs(t, err, ErrIgnore)
	require.Contains(t, err.Error(), "proposer preferences not available")
}

func TestExecutionPayloadBidServiceRejectsInvalidSignatureVariantsBeforeValidBid(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, ethClock, fc, epbsPool := setupExecutionPayloadBidService(t, ctrl)
	valid := newTestSignedExecutionPayloadBid(100, 1, 1000)
	blsVerify = func(signature, _, _ []byte) (bool, error) { return signature[0] == 0, nil }
	fc.Headers[valid.Message.ParentBlockRoot] = &cltypes.BeaconBlockHeader{Slot: 99}
	fc.ExecutionPayloadStatusMap[valid.Message.ParentBlockHash] = execution_client.PayloadStatusValidated
	addPreferencesToPool(epbsPool, 100)
	const invalidVariants = 5
	ethClock.EXPECT().GetCurrentSlot().Return(uint64(100)).Times(invalidVariants + 1)

	for i := range invalidVariants {
		invalid := newTestSignedExecutionPayloadBid(100, 1, 1000)
		invalid.Signature[0] = byte(i + 1)
		err := service.ProcessMessage(context.Background(), nil, invalid)
		require.ErrorContains(t, err, "invalid builder signature")
	}
	require.NoError(t, service.ProcessMessage(context.Background(), nil, valid))

	stored, ok := epbsPool.HighestBids.Get(pool.HighestBidKey{
		Slot:            valid.Message.Slot,
		ParentBlockHash: valid.Message.ParentBlockHash,
		ParentBlockRoot: valid.Message.ParentBlockRoot,
	})
	require.True(t, ok)
	require.Equal(t, valid.Signature, stored.Signature)
}

func TestExecutionPayloadBidServiceRejectsNonAdvancingKnownParentBeforeQueue(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	service, _, ethClock, fc, _ := setupExecutionPayloadBidService(t, ctrl)
	msg := newTestSignedExecutionPayloadBid(100, 1, 1000)
	fc.Headers[msg.Message.ParentBlockRoot] = &cltypes.BeaconBlockHeader{Slot: 100}
	require.NoError(t, fc.StateAtBlockRootVal[msg.Message.ParentBlockRoot].SetSlot(100))
	ethClock.EXPECT().GetCurrentSlot().Return(uint64(100))

	err := service.ProcessMessage(context.Background(), nil, msg)
	require.Error(t, err)
}

func TestExecutionPayloadBidServiceDecodeGossipMessage(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, _, _, _ := setupExecutionPayloadBidService(t, ctrl)

	original := newTestSignedExecutionPayloadBid(100, 1, 1000)
	encoded, err := original.EncodeSSZ(nil)
	require.NoError(t, err)

	for _, test := range []struct {
		name    string
		version clparams.StateVersion
	}{
		{name: "pre-Gloas", version: clparams.ElectraVersion},
		{name: "Gloas", version: clparams.GloasVersion},
	} {
		t.Run(test.name, func(t *testing.T) {
			decoded, err := service.DecodeGossipMessage("peer123", encoded, test.version)
			require.NoError(t, err)
			require.NotNil(t, decoded)
			require.Equal(t, original.Message.Slot, decoded.Message.Slot)
			require.Equal(t, original.Message.BuilderIndex, decoded.Message.BuilderIndex)
			require.Equal(t, original.Message.Value, decoded.Message.Value)
			require.Equal(t, original.Message.GasLimit, decoded.Message.GasLimit)
			require.Equal(t, original.Message.ParentBlockHash, decoded.Message.ParentBlockHash)
		})
	}
}

func TestExecutionPayloadBidServiceDecodeGossipMessageInvalid(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, _, _, _ := setupExecutionPayloadBidService(t, ctrl)

	_, err := service.DecodeGossipMessage("peer123", []byte{0x00, 0x01, 0x02}, clparams.GloasVersion)
	require.Error(t, err)
}

func TestExecutionPayloadBidServiceDecodeGossipMessageRejectsNonCanonicalOffsets(t *testing.T) {
	ctrl := gomock.NewController(t)
	service, _, _, _, _ := setupExecutionPayloadBidService(t, ctrl)
	encoded, err := newTestSignedExecutionPayloadBid(100, 1, 1000).EncodeSSZ(nil)
	require.NoError(t, err)
	const signedFixedSize = 100
	const bidFixedSize = 224
	const commitmentsOffsetPosition = 188
	nonCanonical := append([]byte(nil), encoded[:signedFixedSize+bidFixedSize]...)
	nonCanonical = append(nonCanonical, make([]byte, 4)...)
	nonCanonical = append(nonCanonical, encoded[signedFixedSize+bidFixedSize:]...)
	offset := signedFixedSize + commitmentsOffsetPosition
	binary.LittleEndian.PutUint32(nonCanonical[offset:], binary.LittleEndian.Uint32(encoded[offset:])+4)

	_, err = service.DecodeGossipMessage("peer123", nonCanonical, clparams.GloasVersion)
	require.Error(t, err)
}

func TestExecutionPayloadBidServiceDecodeGossipMessageRejectsNonCanonicalOffset(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, _, _, _ := setupExecutionPayloadBidService(t, ctrl)
	original := newTestSignedExecutionPayloadBid(100, 1, 1000)
	encoded, err := original.EncodeSSZ(nil)
	require.NoError(t, err)

	const signedBidFixedSize = 4 + 96
	binary.LittleEndian.PutUint32(encoded, signedBidFixedSize+1)
	encoded = append(encoded, 0)
	copy(encoded[signedBidFixedSize+1:], encoded[signedBidFixedSize:])
	encoded[signedBidFixedSize] = 0

	var lax cltypes.SignedExecutionPayloadBid
	require.NoError(t, lax.DecodeSSZ(encoded, int(clparams.GloasVersion)))

	_, err = service.DecodeGossipMessage("peer123", encoded, clparams.GloasVersion)
	require.Error(t, err)
}

func TestExecutionPayloadBidServiceNonZeroExecutionPayment(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, ethClockMock, _, epbsPool := setupExecutionPayloadBidService(t, ctrl)

	msg := newTestSignedExecutionPayloadBid(100, 1, 1000)
	msg.Message.ExecutionPayment = 500 // must be 0 at gossip time
	addPreferencesToPool(epbsPool, 100)

	ethClockMock.EXPECT().GetCurrentSlot().Return(uint64(100))

	err := service.ProcessMessage(context.Background(), nil, msg)
	require.Error(t, err)
	require.Contains(t, err.Error(), "execution_payment must be 0")
}

func TestExecutionPayloadBidServiceFeeRecipientMismatch(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, ethClockMock, fcMock, epbsPool := setupExecutionPayloadBidService(t, ctrl)

	msg := newTestSignedExecutionPayloadBid(100, 1, 1000)
	msg.Message.FeeRecipient = common.HexToAddress("0xdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef")
	addPreferencesToPool(epbsPool, 100)
	fcMock.Headers[msg.Message.ParentBlockRoot] = &cltypes.BeaconBlockHeader{}

	ethClockMock.EXPECT().GetCurrentSlot().Return(uint64(100))

	err := service.ProcessMessage(context.Background(), nil, msg)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrIgnore)
	require.Contains(t, err.Error(), "fee_recipient")
	require.Contains(t, err.Error(), "does not match")
}

func TestExecutionPayloadBidServiceRejectsTooManyBlobCommitments(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, ethClockMock, _, epbsPool := setupExecutionPayloadBidService(t, ctrl)

	msg := newTestSignedExecutionPayloadBid(100, 1, 1000)
	maxBlobs := int(service.beaconCfg.GetBlobParameters(100 / service.beaconCfg.SlotsPerEpoch).MaxBlobsPerBlock)
	for i := 0; i <= maxBlobs; i++ {
		msg.Message.BlobKzgCommitments.Append(&cltypes.KZGCommitment{})
	}
	addPreferencesToPool(epbsPool, 100)

	ethClockMock.EXPECT().GetCurrentSlot().Return(uint64(100))

	err := service.ProcessMessage(context.Background(), nil, msg)
	require.Error(t, err)
	require.Contains(t, err.Error(), "too many blob_kzg_commitments")
}

func TestExecutionPayloadBidServiceRejectsPrevRandaoMismatch(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, ethClockMock, fcMock, epbsPool := setupExecutionPayloadBidService(t, ctrl)

	msg := newTestSignedExecutionPayloadBid(100, 1, 1000)
	parentState := newBidParentState(service.beaconCfg, testDependentRoot)
	require.NoError(t, parentState.SetRandaoMixAt(int(state2.Epoch(parentState)%service.beaconCfg.EpochsPerHistoricalVector), common.Hash{0x42}))
	fcMock.StateAtBlockRootVal[msg.Message.ParentBlockRoot] = parentState
	fcMock.Headers[msg.Message.ParentBlockRoot] = &cltypes.BeaconBlockHeader{}
	fcMock.ExecutionPayloadStatusMap[msg.Message.ParentBlockHash] = execution_client.PayloadStatusValidated
	addPreferencesToPool(epbsPool, 100)

	ethClockMock.EXPECT().GetCurrentSlot().Return(uint64(100))

	err := service.ProcessMessage(context.Background(), nil, msg)
	require.Error(t, err)
	require.Contains(t, err.Error(), "prev_randao")
}

func TestExecutionPayloadBidServiceRejectsBidAtParentSlot(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, ethClockMock, fcMock, epbsPool := setupExecutionPayloadBidService(t, ctrl)

	msg := newTestSignedExecutionPayloadBid(100, 1, 1000)
	addPreferencesToPool(epbsPool, 100)

	ethClockMock.EXPECT().GetCurrentSlot().Return(uint64(100))
	fcMock.ExecutionPayloadStatusMap[msg.Message.ParentBlockHash] = execution_client.PayloadStatusValidated
	fcMock.Headers[msg.Message.ParentBlockRoot] = &cltypes.BeaconBlockHeader{Slot: 100}

	err := service.ProcessMessage(context.Background(), nil, msg)
	require.Error(t, err)
	require.Contains(t, err.Error(), "not greater than parent block slot")
}

func TestExecutionPayloadBidServiceFailedValidationNotStored(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, ethClockMock, fcMock, epbsPool := setupExecutionPayloadBidService(t, ctrl)

	msg := newTestSignedExecutionPayloadBid(100, 1, 1000)
	parentState := newBidParentState(service.beaconCfg, testDependentRoot)
	parentState.GetBuilders().Get(1).WithdrawableEpoch = 3
	fcMock.StateAtBlockRootVal[msg.Message.ParentBlockRoot] = parentState
	addPreferencesToPool(epbsPool, 100)

	ethClockMock.EXPECT().GetCurrentSlot().Return(uint64(100))

	err := service.ProcessMessage(context.Background(), nil, msg)
	require.Error(t, err)

	// Should NOT be in seen cache
	seenKey := newSeenBidKey(msg.Message)
	require.Zero(t, service.seenCache.Count(seenKey))

	// Should NOT be in pool
	bidKey := pool.HighestBidKey{Slot: 100, ParentBlockHash: common.HexToHash("0xaaaa"), ParentBlockRoot: common.HexToHash("0xbbbb")}
	_, found := epbsPool.GetHighestBid(bidKey)
	require.False(t, found)
}

func TestExecutionPayloadBidServiceBuilderBidLimit(t *testing.T) {
	service, _, clock, fc, bids := setupExecutionPayloadBidService(t, gomock.NewController(t))
	clock.EXPECT().GetCurrentSlot().Return(uint64(100)).AnyTimes()
	msg := newTestSignedExecutionPayloadBid(100, 1, 1)
	addPreferencesToPool(bids, 100)
	fc.ExecutionPayloadStatusMap[msg.Message.ParentBlockHash] = execution_client.PayloadStatusValidated
	parent := fc.StateAtBlockRootVal[msg.Message.ParentBlockRoot]
	parent.GetBuilders().Get(1).Balance = 3_000_000_000
	parent.GetBuilderPendingWithdrawals().Append(&cltypes.BuilderPendingWithdrawal{BuilderIndex: 1, Amount: 1_000_000_000})
	for _, value := range []uint64{1, 2} {
		require.NoError(t, service.ProcessMessage(t.Context(), nil, newTestSignedExecutionPayloadBid(100, 1, value)))
	}
	require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, newTestSignedExecutionPayloadBid(100, 1, 3)), ErrIgnore)
}

func TestExecutionPayloadBidServicePreviousSlotDeadline(t *testing.T) {
	service, _, clock, fc, bids := setupExecutionPayloadBidService(t, gomock.NewController(t))
	msg := newTestSignedExecutionPayloadBid(100, 1, 1)
	addPreferencesToPool(bids, 100)
	fc.ExecutionPayloadStatusMap[msg.Message.ParentBlockHash] = execution_client.PayloadStatusValidated
	deadline := clock.GetSlotTime(99).Add(time.Duration(service.beaconCfg.PayloadAttestationDueMs()) * time.Millisecond)
	service.now = func() time.Time { return deadline.Add(-time.Millisecond) }
	require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, msg), ErrIgnore)
	service.now = func() time.Time { return deadline }
	require.NoError(t, service.ProcessMessage(t.Context(), nil, msg))
}

func TestBidOnHeadParentRequiresReorg(t *testing.T) {
	service, _, _, fc, _ := setupExecutionPayloadBidService(t, gomock.NewController(t))
	bid := newTestSignedExecutionPayloadBid(100, 1, 1).Message
	fc.HeadLate = false
	fc.Headers[bid.ParentBlockRoot].Slot = 98
	for _, slot := range []uint64{100, 101} {
		bid.Slot = slot
		compatible, err := service.isBidCompatibleWithHead(bid)
		require.NoError(t, err)
		require.False(t, compatible)
	}
	fc.Headers[common.Hash{42}] = &cltypes.BeaconBlockHeader{Slot: 99}
	bid.Slot = 100
	compatible, err := service.isBidCompatibleWithHead(bid)
	require.NoError(t, err)
	require.True(t, compatible)
}

func TestLocalProposerCanUseBidAboveForwardingLimit(t *testing.T) {
	service, _ := setupLocalProposerBids(t)
	msg := newTestSignedExecutionPayloadBid(100, 1, 5)
	require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, msg), ErrIgnore)

	checks := 0
	blsVerify = func(_, _, _ []byte) (bool, error) {
		checks++
		return true, nil
	}
	for _, value := range []uint64{4, 5} {
		require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, newTestSignedExecutionPayloadBid(100, 1, value)), ErrIgnore)
	}
	require.Zero(t, checks, "an over-limit bid must improve the proposer's best to need a signature check")
	require.NoError(t, service.ProcessMessage(t.Context(), nil, newTestSignedExecutionPayloadBid(100, 2, 3)))
	require.Equal(t, 1, checks)
	key := pool.HighestBidKey{Slot: 100, ParentBlockHash: msg.Message.ParentBlockHash, ParentBlockRoot: msg.Message.ParentBlockRoot}
	best, ok := service.epbsPool.GetHighestBid(key)
	require.True(t, ok)
	require.Equal(t, uint64(5), best.Message.Value)
	forwarded, ok := service.epbsPool.ForwardedBidValues.Get(key)
	require.True(t, ok)
	require.Equal(t, uint64(3), forwarded)
}

func setupLocalProposerBids(t *testing.T) (*executionPayloadBidService, *forkchoice_mock.ForkChoiceStorageMock) {
	t.Helper()
	service, _, clock, fc, bids := setupExecutionPayloadBidService(t, gomock.NewController(t))
	service.now = func() time.Time { return clock.GetSlotTime(100) }
	service.validators = validator_params.NewValidatorParams()
	service.validators.AddAttachedValidator(99)
	addPreferencesToPool(bids, 100)
	msg := newTestSignedExecutionPayloadBid(100, 1, 1)
	fc.ExecutionPayloadStatusMap[msg.Message.ParentBlockHash] = execution_client.PayloadStatusValidated
	parent := fc.StateAtBlockRootVal[msg.Message.ParentBlockRoot]
	parent.GetBuilders().Get(1).Balance = service.beaconCfg.MinDepositAmount + 10
	require.NoError(t, service.ProcessMessage(t.Context(), nil, msg))
	return service, fc
}

func TestLocalProposerPeerSignatureChecks(t *testing.T) {
	for _, tc := range []struct {
		name       string
		verifyErr  error
		wantChecks int
	}{
		{"signature mismatch", nil, 1},
		{"malformed signature", bls.ErrDeserializeSignature, 1},
		{"signature outside group", bls.ErrNotGroupSignature, 1},
		{"unusable builder key", bls.ErrDeserializePublicKey, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			service, _ := setupLocalProposerBids(t)
			ctx := serviceinterface.WithGossipPeer(t.Context(), "relay")
			checks := 0
			blsVerify = func(_, _, _ []byte) (bool, error) {
				checks++
				if checks == 1 {
					return false, tc.verifyErr
				}
				return true, nil
			}
			require.ErrorIs(t, service.ProcessMessage(ctx, nil, newTestSignedExecutionPayloadBid(100, 1, 2)), ErrIgnore)
			require.Equal(t, 1, checks)
			require.ErrorIs(t, service.ProcessMessage(ctx, nil, newTestSignedExecutionPayloadBid(100, 1, 3)), ErrIgnore)
			require.Equal(t, tc.wantChecks, checks)
		})
	}
}

func TestLocalProposerPeerCanForwardBidsBelowLimitAndInNextSlot(t *testing.T) {
	service, fc := setupLocalProposerBids(t)
	ctx := serviceinterface.WithGossipPeer(t.Context(), "relay")
	blsVerify = func(_, _, _ []byte) (bool, error) { return false, nil }
	require.ErrorIs(t, service.ProcessMessage(ctx, nil, newTestSignedExecutionPayloadBid(100, 1, 2)), ErrIgnore)
	blsVerify = func(_, _, _ []byte) (bool, error) { return true, nil }
	require.NoError(t, service.ProcessMessage(ctx, nil, newTestSignedExecutionPayloadBid(100, 2, 3)))

	service.now = func() time.Time { return service.ethClock.GetSlotTime(101) }
	fc.Headers[fc.HeadVal].Slot = 100
	addPreferencesToPool(service.epbsPool, 101)
	require.NoError(t, service.ProcessMessage(ctx, nil, newTestSignedExecutionPayloadBid(101, 1, 1)))
	next := newTestSignedExecutionPayloadBid(101, 1, 4)
	require.ErrorIs(t, service.ProcessMessage(ctx, nil, next), ErrIgnore)
	best, ok := service.epbsPool.GetHighestBid(highestBidKey(next.Message))
	require.True(t, ok)
	require.Same(t, next, best)
}

func TestLocalProposerQueuesOverLimitChecksPerPeer(t *testing.T) {
	for _, tc := range []struct {
		name       string
		firstValid bool
		expireSlot bool
		wantChecks int32
		wantBest   uint64
	}{
		{"bad signature stops queued checks", false, false, 2, 4},
		{"valid bid lets the next bid compete", true, false, 3, 5},
		{"bid window closes while waiting", true, true, 2, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			service, _ := setupLocalProposerBids(t)
			synctest.Test(t, func(t *testing.T) {
				firstCheck, release := make(chan struct{}), make(chan struct{})
				var checks atomic.Int32
				blsVerify = func(_, _, _ []byte) (bool, error) {
					if checks.Add(1) == 1 {
						close(firstCheck)
						<-release
						return tc.firstValid, nil
					}
					return true, nil
				}
				firstPeer := serviceinterface.WithGossipPeer(t.Context(), "peer A")
				results := make(chan error, 2)
				go func() { results <- service.ProcessMessage(firstPeer, nil, newTestSignedExecutionPayloadBid(100, 1, 2)) }()
				<-firstCheck
				go func() { results <- service.ProcessMessage(firstPeer, nil, newTestSignedExecutionPayloadBid(100, 1, 5)) }()
				synctest.Wait()
				checksWhileWaiting := checks.Load()

				otherPeer := serviceinterface.WithGossipPeer(t.Context(), "peer B")
				otherBid := newTestSignedExecutionPayloadBid(100, 1, 4)
				otherResult := service.ProcessMessage(otherPeer, nil, otherBid)
				if tc.expireSlot {
					service.now = func() time.Time { return service.ethClock.GetSlotTime(102) }
				}
				close(release)
				require.ErrorIs(t, <-results, ErrIgnore)
				require.ErrorIs(t, <-results, ErrIgnore)
				require.ErrorIs(t, otherResult, ErrIgnore)
				require.EqualValues(t, 1, checksWhileWaiting)
				require.Equal(t, tc.wantChecks, checks.Load())
				best, ok := service.epbsPool.GetHighestBid(highestBidKey(otherBid.Message))
				require.True(t, ok)
				require.Equal(t, tc.wantBest, best.Message.Value)
			})
		})
	}
}
