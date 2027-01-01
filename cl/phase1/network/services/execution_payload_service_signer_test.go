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

package services

import (
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/beacon/synced_data"
	synced_data_mock "github.com/erigontech/erigon/cl/beacon/synced_data/mock_services"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
)

var testEnvelopeGenesisValidatorsRoot = common.HexToHash("0x2222222222222222222222222222222222222222222222222222222222222222")

const (
	testEnvelopeSlot       = 1_000_000
	testEnvelopeBuilders   = 16
	testEnvelopeValidators = 8
)

func testEnvelopeKey(label string, index int) *bls.PrivateKey {
	key, err := bls.NewPrivateKeyFromIKM([]byte(fmt.Sprintf("%s-%d-0123456789abcdef0123456789abcdef", label, index)))
	if err != nil {
		panic(err)
	}
	return key
}

func testEnvelopePubkey(key *bls.PrivateKey) (pk common.Bytes48) {
	copy(pk[:], bls.CompressPublicKey(key.PublicKey()))
	return pk
}

func newTestEnvelopeHeadState() *state.CachingBeaconState {
	cfg := &clparams.MainnetBeaconConfig
	s := state.New(cfg)
	s.SetVersion(clparams.GloasVersion)
	s.SetGenesisValidatorsRoot(testEnvelopeGenesisValidatorsRoot)
	if err := s.SetSlot(testEnvelopeSlot); err != nil {
		panic(err)
	}
	for i := range testEnvelopeValidators {
		v := solid.NewValidatorFromParameters(testEnvelopePubkey(testEnvelopeKey("validator", i)), common.Hash{}, 0, false, 0, 0, cfg.FarFutureEpoch, cfg.FarFutureEpoch)
		if err := s.AddValidator(v, cfg.EffectiveBalanceIncrement); err != nil {
			panic(err)
		}
	}
	s.SetPreviousEpochParticipationFlags(make(cltypes.ParticipationFlagsList, testEnvelopeValidators))
	s.SetCurrentEpochParticipationFlags(make(cltypes.ParticipationFlagsList, testEnvelopeValidators))
	lookahead := solid.NewUint64VectorSSZ(int((cfg.MinSeedLookahead + 1) * cfg.SlotsPerEpoch))
	for i := range lookahead.Length() {
		lookahead.Set(i, uint64(i%testEnvelopeValidators))
	}
	s.SetProposerLookahead(lookahead)
	builders := solid.NewStaticListSSZ[*cltypes.Builder](testEnvelopeBuilders, 73)
	for i := range testEnvelopeBuilders {
		builders.Append(&cltypes.Builder{
			Pubkey:            testEnvelopePubkey(testEnvelopeKey("builder", i)),
			Version:           cfg.PayloadBuilderVersion,
			Balance:           cfg.MinDepositAmount + 1_000_000_000,
			DepositEpoch:      1,
			WithdrawableEpoch: cfg.FarFutureEpoch,
		})
	}
	s.SetBuilders(builders)
	s.SetFinalizedCheckpoint(solid.Checkpoint{Epoch: 2})
	return s
}

func newTestHeadSyncedData(t testing.TB) synced_data.SyncedData {
	return newSyncedDataWithHead(t, newTestEnvelopeHeadState())
}

func newSyncedDataWithHead(t testing.TB, head *state.CachingBeaconState) synced_data.SyncedData {
	m := synced_data_mock.NewMockSyncedData(gomock.NewController(t))
	m.EXPECT().ViewHeadState(gomock.Any()).DoAndReturn(func(fn synced_data.ViewHeadStateFn) error {
		return fn(head)
	}).AnyTimes()
	return m
}

func testEnvelopeSelfBuildProposer(slot uint64) int {
	proposer, ok := newTestEnvelopeHeadState().ProposerIndexFromLookahead(slot)
	if !ok {
		panic("slot outside proposer lookahead")
	}
	return int(proposer)
}

func signEnvelopeWithConfig(cfg *clparams.BeaconChainConfig, signed *cltypes.SignedExecutionPayloadEnvelope, key *bls.PrivateKey) *cltypes.SignedExecutionPayloadEnvelope {
	epoch := state.GetEpochAtSlot(cfg, signed.Message.Payload.SlotNumber)
	domain, err := fork.ComputeDomainAtEpoch(cfg, cfg.DomainBeaconBuilder, epoch, testEnvelopeGenesisValidatorsRoot)
	if err != nil {
		panic(err)
	}
	signingRoot, err := fork.ComputeSigningRoot(signed.Message, domain)
	if err != nil {
		panic(err)
	}
	copy(signed.Signature[:], key.Sign(signingRoot[:]).Bytes())
	return signed
}

func signEnvelope(signed *cltypes.SignedExecutionPayloadEnvelope, key *bls.PrivateKey) *cltypes.SignedExecutionPayloadEnvelope {
	return signEnvelopeWithConfig(&clparams.MainnetBeaconConfig, signed, key)
}

func newSignedBuilderEnvelopeOfSize(t testing.TB, blockRoot common.Hash, builderIndex, size int) *cltypes.SignedExecutionPayloadEnvelope {
	t.Helper()
	signed := newTestSignedEnvelope(testEnvelopeSlot, blockRoot, uint64(builderIndex))
	padding := size - signed.EncodingSizeSSZ()
	require.GreaterOrEqual(t, padding, 0)
	require.NoError(t, signed.Message.Payload.BlockAccessList.SetBytes(make([]byte, padding)))
	require.Equal(t, size, signed.EncodingSizeSSZ())
	return signEnvelope(signed, testEnvelopeKey("builder", builderIndex))
}

func newSignedSelfBuildEnvelope(t testing.TB, slot uint64, blockRoot common.Hash, signer int) *cltypes.SignedExecutionPayloadEnvelope {
	t.Helper()
	return signEnvelope(newTestSignedEnvelope(slot, blockRoot, clparams.BuilderIndexSelfBuild), testEnvelopeKey("validator", signer))
}

func distinctRoot(i int) (root common.Hash) {
	binary.BigEndian.PutUint64(root[:], uint64(i)+1)
	return root
}

func TestExecutionPayloadServiceIgnoresUnknownBlockEnvelopeFromUnregisteredBuilder(t *testing.T) {
	service, _ := setupExecutionPayloadService(t)
	impl := service.(*executionPayloadService)

	err := service.ProcessMessage(t.Context(), nil, signEnvelope(newTestSignedEnvelope(testEnvelopeSlot, common.Hash{1}, testEnvelopeBuilders), testEnvelopeKey("builder", testEnvelopeBuilders)))

	require.ErrorIs(t, err, ErrIgnore)
	require.Zero(t, impl.pending.count.Load())
	require.Zero(t, impl.pendingBytes.Load())
}

func TestExecutionPayloadServiceIgnoresUnknownBlockEnvelopeWithBadSignature(t *testing.T) {
	service, _ := setupExecutionPayloadService(t)
	impl := service.(*executionPayloadService)
	signed := signEnvelope(newTestSignedEnvelope(testEnvelopeSlot, common.Hash{1}, 1), testEnvelopeKey("builder", 2))

	err := service.ProcessMessage(t.Context(), nil, signed)

	require.ErrorIs(t, err, ErrIgnore)
	require.Zero(t, impl.pending.count.Load())
	require.Zero(t, impl.pendingBytes.Load())
}

func TestExecutionPayloadServiceSelfBuildUnknownBlockEnvelopeMustBeSignedBySlotProposer(t *testing.T) {
	proposer := testEnvelopeSelfBuildProposer(testEnvelopeSlot)
	other := (proposer + 1) % testEnvelopeValidators

	t.Run("proposer", func(t *testing.T) {
		service, _ := setupExecutionPayloadService(t)
		impl := service.(*executionPayloadService)

		err := service.ProcessMessage(t.Context(), nil, newSignedSelfBuildEnvelope(t, testEnvelopeSlot, common.Hash{1}, proposer))

		require.ErrorIs(t, err, ErrIgnore)
		require.Equal(t, int32(1), impl.pending.count.Load())
	})
	t.Run("other validator", func(t *testing.T) {
		service, _ := setupExecutionPayloadService(t)
		impl := service.(*executionPayloadService)

		err := service.ProcessMessage(t.Context(), nil, newSignedSelfBuildEnvelope(t, testEnvelopeSlot, common.Hash{1}, other))

		require.ErrorIs(t, err, ErrIgnore)
		require.Zero(t, impl.pending.count.Load())
	})
	t.Run("slot outside lookahead", func(t *testing.T) {
		service, _ := setupExecutionPayloadService(t)
		impl := service.(*executionPayloadService)
		cfg := &clparams.MainnetBeaconConfig
		clock := eth_clock.NewEthereumClockWithNow(0, common.Hash{}, cfg, func() time.Time {
			return time.Unix(int64((testEnvelopeSlot+10*cfg.SlotsPerEpoch)*cfg.SecondsPerSlot), 0)
		})
		impl.ethClock = clock
		slot := uint64(testEnvelopeSlot + 10*cfg.SlotsPerEpoch)

		err := service.ProcessMessage(t.Context(), nil, newSignedSelfBuildEnvelope(t, slot, common.Hash{1}, proposer))

		require.ErrorIs(t, err, ErrIgnore)
		require.Zero(t, impl.pending.count.Load())
	})
}

func TestExecutionPayloadServiceCapsPendingEnvelopesPerSigner(t *testing.T) {
	service, _ := setupExecutionPayloadService(t)
	impl := service.(*executionPayloadService)

	for i := range maxPendingEnvelopesPerSigner {
		err := service.ProcessMessage(t.Context(), nil, newTestSignedEnvelope(testEnvelopeSlot, distinctRoot(i), 1))
		require.ErrorIs(t, err, ErrIgnore)
	}
	require.Equal(t, int32(maxPendingEnvelopesPerSigner), impl.pending.count.Load())

	err := service.ProcessMessage(t.Context(), nil, newTestSignedEnvelope(testEnvelopeSlot, distinctRoot(maxPendingEnvelopesPerSigner), 1))
	require.ErrorIs(t, err, ErrIgnore)
	require.ErrorIs(t, err, errSignerEntryCap)
	require.Equal(t, int32(maxPendingEnvelopesPerSigner), impl.pending.count.Load())

	err = service.ProcessMessage(t.Context(), nil, newTestSignedEnvelope(testEnvelopeSlot, distinctRoot(maxPendingEnvelopesPerSigner), 2))
	require.ErrorIs(t, err, ErrIgnore)
	require.Equal(t, int32(maxPendingEnvelopesPerSigner+1), impl.pending.count.Load())
}

func TestExecutionPayloadServiceReleasesSignerCapWhenPendingEnvelopeExpires(t *testing.T) {
	service, _ := setupExecutionPayloadService(t)
	impl := service.(*executionPayloadService)
	for i := range maxPendingEnvelopesPerSigner {
		require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, newTestSignedEnvelope(testEnvelopeSlot, distinctRoot(i), 1)), ErrIgnore)
	}
	impl.pending.jobs.Range(func(_, v any) bool {
		v.(*pendingJob[*pendingEnvelopeJob]).creationTime = time.Now().Add(-pendingEnvelopeExpiry - time.Second)
		return false
	})
	impl.pending.processPending(t.Context())
	require.Equal(t, int32(maxPendingEnvelopesPerSigner-1), impl.pending.count.Load())

	err := service.ProcessMessage(t.Context(), nil, newTestSignedEnvelope(testEnvelopeSlot, distinctRoot(maxPendingEnvelopesPerSigner), 1))

	require.ErrorIs(t, err, ErrIgnore)
	require.Equal(t, int32(maxPendingEnvelopesPerSigner), impl.pending.count.Load())
}

func TestExecutionPayloadServiceDuplicateUnknownBlockEnvelopeSkipsSignerLookup(t *testing.T) {
	service, _ := setupExecutionPayloadService(t)
	impl := service.(*executionPayloadService)
	signed := newTestSignedEnvelope(testEnvelopeSlot, common.Hash{1}, 1)
	require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, signed), ErrIgnore)
	head := newTestEnvelopeHeadState()
	lookups := 0
	counting := synced_data_mock.NewMockSyncedData(gomock.NewController(t))
	counting.EXPECT().ViewHeadState(gomock.Any()).DoAndReturn(func(fn synced_data.ViewHeadStateFn) error {
		lookups++
		return fn(head)
	}).AnyTimes()
	impl.syncedData = counting

	err := service.ProcessMessage(t.Context(), nil, signed)

	require.ErrorIs(t, err, ErrIgnore)
	require.Contains(t, err.Error(), "already queued")
	require.Zero(t, lookups)
	require.Equal(t, int32(1), impl.pending.count.Load())
}

func TestExecutionPayloadServiceFutureSlotClockDisparityBoundary(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	nextSlotStart := time.Unix(int64((testEnvelopeSlot+1)*cfg.SecondsPerSlot), 0)
	for name, tc := range map[string]struct {
		now    time.Time
		queued int32
	}{
		"inside disparity":  {now: nextSlotStart.Add(-400 * time.Millisecond), queued: 1},
		"outside disparity": {now: nextSlotStart.Add(-600 * time.Millisecond), queued: 0},
	} {
		t.Run(name, func(t *testing.T) {
			service, _ := setupExecutionPayloadService(t)
			impl := service.(*executionPayloadService)
			impl.ethClock = eth_clock.NewEthereumClockWithNow(0, common.Hash{}, cfg, func() time.Time { return tc.now })

			err := service.ProcessMessage(t.Context(), nil, newTestSignedEnvelope(testEnvelopeSlot+1, common.Hash{1}, 1))

			require.ErrorIs(t, err, ErrIgnore)
			require.Equal(t, tc.queued, impl.pending.count.Load())
		})
	}
}

func TestExecutionPayloadServiceBoundsPendingEnvelopeBytesPerSigner(t *testing.T) {
	service, _ := setupExecutionPayloadService(t)
	impl := service.(*executionPayloadService)
	limit := int(clparams.MaxPayloadSize)
	small := newTestSignedEnvelope(testEnvelopeSlot, common.Hash{}, 1).EncodingSizeSSZ()

	require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, newSignedBuilderEnvelopeOfSize(t, distinctRoot(0), 1, limit-small)), ErrIgnore)
	require.Equal(t, int32(1), impl.pending.count.Load())

	require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, newSignedBuilderEnvelopeOfSize(t, distinctRoot(1), 1, 2*small)), ErrIgnore)
	require.Equal(t, int32(1), impl.pending.count.Load())

	require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, newSignedBuilderEnvelopeOfSize(t, distinctRoot(2), 1, small)), ErrIgnore)
	require.Equal(t, int32(2), impl.pending.count.Load())
	require.Equal(t, uint64(limit), impl.pendingBytes.Load())
}

func TestExecutionPayloadServiceReleasesSignerByteBudgetWhenPendingEnvelopeExpires(t *testing.T) {
	service, _ := setupExecutionPayloadService(t)
	impl := service.(*executionPayloadService)
	half := int(clparams.MaxPayloadSize) / 2
	for i := range 2 {
		require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, newSignedBuilderEnvelopeOfSize(t, distinctRoot(i), 1, half)), ErrIgnore)
	}
	require.Equal(t, int32(2), impl.pending.count.Load())
	impl.pending.jobs.Range(func(_, v any) bool {
		v.(*pendingJob[*pendingEnvelopeJob]).creationTime = time.Now().Add(-pendingEnvelopeExpiry - time.Second)
		return false
	})
	impl.pending.processPending(t.Context())
	require.Equal(t, int32(1), impl.pending.count.Load())

	require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, newSignedBuilderEnvelopeOfSize(t, distinctRoot(2), 1, half)), ErrIgnore)

	require.Equal(t, int32(2), impl.pending.count.Load())
}

func TestExecutionPayloadServiceChecksSignerByteLimitBeforeSignature(t *testing.T) {
	service, _ := setupExecutionPayloadService(t)
	impl := service.(*executionPayloadService)
	limit := int(clparams.MaxPayloadSize)
	require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, newSignedBuilderEnvelopeOfSize(t, distinctRoot(0), 1, limit)), ErrIgnore)
	require.Equal(t, int32(1), impl.pending.count.Load())
	badSignature := newSignedBuilderEnvelopeOfSize(t, distinctRoot(1), 1, 1000)
	signEnvelope(badSignature, testEnvelopeKey("builder", 2))

	err := service.ProcessMessage(t.Context(), nil, badSignature)

	require.ErrorIs(t, err, ErrIgnore)
	require.ErrorIs(t, err, errSignerByteLimit)
}

func TestExecutionPayloadServicePendingByteBudgetNeedsManySigners(t *testing.T) {
	service, _ := setupExecutionPayloadService(t)
	impl := service.(*executionPayloadService)
	limit := int(clparams.MaxPayloadSize)
	signers := int((maxPendingEnvelopeBytes + uint64(limit) - 1) / uint64(limit))

	for builder := 1; builder < signers; builder++ {
		for i := range 2 {
			require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, newSignedBuilderEnvelopeOfSize(t, distinctRoot(i), builder, limit)), ErrIgnore)
		}
	}
	require.Equal(t, int32(signers-1), impl.pending.count.Load())

	require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, newSignedBuilderEnvelopeOfSize(t, distinctRoot(0), signers, limit)), ErrIgnore)
	require.Equal(t, int32(signers), impl.pending.count.Load())
}

func TestExecutionPayloadServiceQueuePendingEnvelopeEnforcesSignerLimits(t *testing.T) {
	queue := func(impl *executionPayloadService, i, size int) (bool, error) {
		signed := newSignedBuilderEnvelopeOfSize(t, distinctRoot(i), 1, size)
		key, err := newPendingEnvelopeKey(signed.Message.BeaconBlockRoot, signed)
		require.NoError(t, err)
		signer := envelopeSigner{index: 1}
		return impl.queuePendingEnvelopeWithKey(key, signed, time.Now(), &signer)
	}
	small := newTestSignedEnvelope(testEnvelopeSlot, common.Hash{}, 1).EncodingSizeSSZ()

	t.Run("entry cap", func(t *testing.T) {
		service, _ := setupExecutionPayloadService(t)
		impl := service.(*executionPayloadService)
		for i := range maxPendingEnvelopesPerSigner {
			queued, err := queue(impl, i, small)
			require.NoError(t, err)
			require.True(t, queued)
		}

		queued, err := queue(impl, maxPendingEnvelopesPerSigner, small)

		require.ErrorIs(t, err, errSignerEntryCap)
		require.False(t, queued)
	})
	t.Run("byte limit", func(t *testing.T) {
		service, _ := setupExecutionPayloadService(t)
		impl := service.(*executionPayloadService)
		queued, err := queue(impl, 0, int(clparams.MaxPayloadSize))
		require.NoError(t, err)
		require.True(t, queued)

		queued, err = queue(impl, 1, small)

		require.ErrorIs(t, err, errSignerByteLimit)
		require.False(t, queued)
	})
	t.Run("concurrent entry cap", func(t *testing.T) {
		service, _ := setupExecutionPayloadService(t)
		impl := service.(*executionPayloadService)
		const senders = 64
		envelopes := make([]*cltypes.SignedExecutionPayloadEnvelope, senders)
		keys := make([]pendingEnvelopeKey, senders)
		for i := range senders {
			envelopes[i] = newSignedBuilderEnvelopeOfSize(t, distinctRoot(i), 1, small)
			var err error
			keys[i], err = newPendingEnvelopeKey(envelopes[i].Message.BeaconBlockRoot, envelopes[i])
			require.NoError(t, err)
		}
		start := make(chan struct{})
		var queuedCount, capRejections atomic.Int32
		var wg sync.WaitGroup
		for i := range senders {
			wg.Go(func() {
				<-start
				signer := envelopeSigner{index: 1}
				queued, err := impl.queuePendingEnvelopeWithKey(keys[i], envelopes[i], time.Now(), &signer)
				if queued {
					queuedCount.Add(1)
				}
				if errors.Is(err, errSignerEntryCap) {
					capRejections.Add(1)
				}
			})
		}

		close(start)
		wg.Wait()

		require.Equal(t, int32(maxPendingEnvelopesPerSigner), queuedCount.Load())
		require.Equal(t, int32(senders-maxPendingEnvelopesPerSigner), capRejections.Load())
		require.Equal(t, int32(maxPendingEnvelopesPerSigner), impl.pending.count.Load())
	})
}

func TestExecutionPayloadServiceUnknownBlockEnvelopeUsesDomainOfEnvelopeEpoch(t *testing.T) {
	service, _ := setupExecutionPayloadService(t)
	impl := service.(*executionPayloadService)
	slot := uint64(testEnvelopeSlot + clparams.MainnetBeaconConfig.SlotsPerEpoch)
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch = slot / cfg.SlotsPerEpoch
	impl.beaconCfg = &cfg
	impl.ethClock = newTestEnvelopeClock(slot)
	proposer := testEnvelopeSelfBuildProposer(slot)
	signed := signEnvelopeWithConfig(&cfg, newTestSignedEnvelope(slot, common.Hash{1}, clparams.BuilderIndexSelfBuild), testEnvelopeKey("validator", proposer))

	err := service.ProcessMessage(t.Context(), nil, signed)

	require.ErrorIs(t, err, ErrIgnore)
	require.Equal(t, int32(1), impl.pending.count.Load())
}

func TestExecutionPayloadServiceUnknownBlockEnvelopeNeedsActiveBuilder(t *testing.T) {
	service, _ := setupExecutionPayloadService(t)
	impl := service.(*executionPayloadService)
	head := newTestEnvelopeHeadState()
	head.GetBuilders().Get(3).WithdrawableEpoch = 5
	head.GetBuilders().Get(4).DepositEpoch = 2
	impl.syncedData = newSyncedDataWithHead(t, head)

	for _, inactive := range []uint64{3, 4} {
		err := service.ProcessMessage(t.Context(), nil, newTestSignedEnvelope(testEnvelopeSlot, common.Hash{1}, inactive))
		require.ErrorIs(t, err, ErrIgnore)
		require.Zero(t, impl.pending.count.Load())
	}

	err := service.ProcessMessage(t.Context(), nil, newTestSignedEnvelope(testEnvelopeSlot, common.Hash{1}, 1))
	require.ErrorIs(t, err, ErrIgnore)
	require.Equal(t, int32(1), impl.pending.count.Load())
}

func TestExecutionPayloadServiceSelfBuildSignerDoesNotShareQuotaWithBuilder(t *testing.T) {
	service, _ := setupExecutionPayloadService(t)
	impl := service.(*executionPayloadService)
	proposer := testEnvelopeSelfBuildProposer(testEnvelopeSlot)
	for i := range maxPendingEnvelopesPerSigner {
		require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, newTestSignedEnvelope(testEnvelopeSlot, distinctRoot(i), uint64(proposer))), ErrIgnore)
	}
	require.Equal(t, int32(maxPendingEnvelopesPerSigner), impl.pending.count.Load())

	err := service.ProcessMessage(t.Context(), nil, newSignedSelfBuildEnvelope(t, testEnvelopeSlot, distinctRoot(maxPendingEnvelopesPerSigner), proposer))

	require.ErrorIs(t, err, ErrIgnore)
	require.Equal(t, int32(maxPendingEnvelopesPerSigner+1), impl.pending.count.Load())
}

func TestExecutionPayloadServiceSignerFillsWhileResolving(t *testing.T) {
	s, _ := newPendingEnvelopeTestService(t)
	root := common.Hash{1}
	env := newTestSignedEnvelope(100, root, 1)
	deadline := time.Now()
	m := synced_data_mock.NewMockSyncedData(gomock.NewController(t))
	s.syncedData = m
	m.EXPECT().ViewHeadState(gomock.Any()).DoAndReturn(func(fn synced_data.ViewHeadStateFn) error {
		for i := range maxPendingEnvelopesPerSigner {
			r := common.Hash{byte(i + 1)}
			copy := newTestSignedEnvelope(100, r, 1)
			key, err := newPendingEnvelopeKey(r, copy)
			require.NoError(t, err)
			queued, err := s.queuePendingEnvelopeWithKey(key, copy, deadline, &envelopeSigner{index: 1})
			require.NoError(t, err)
			require.True(t, queued)
		}
		return fn(newTestEnvelopeHeadState())
	})
	early := deadline.Add(-time.Millisecond)
	queued, err := s.queueSignedEnvelope(root, nil, env, early)
	require.NoError(t, err)
	require.False(t, queued)
	require.Equal(t, early, s.earliestQueuedArrival(root, env, deadline))
}

func TestEnvelopeLiveReadFailureBeforeSignerAvailable(t *testing.T) {
	s, f := newPendingEnvelopeTestService(t)
	root := common.Hash{1}
	env := newTestSignedEnvelope(100, root, 1)
	f.Blocks[root] = newTestGloasBlock(100, 1)
	f.SetEnvelope(root, env)
	s.seenEnvelopesCache.Add(seenEnvelopeKey{root, 1}, struct{}{})
	head := synced_data_mock.NewMockSyncedData(gomock.NewController(t))
	head.EXPECT().ViewHeadState(gomock.Any()).Return(errors.New("head not available"))
	s.syncedData = head
	f.ReadEnvelopeFromDiskFunc = func(common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error) {
		return nil, errors.New("temporary read failure")
	}
	var got time.Time
	f.RememberEnvelopeArrivalFunc = func(signed *cltypes.SignedExecutionPayloadEnvelope, at time.Time) {
		require.True(t, signed.Equal(env))
		got = at
	}
	now := time.Now()
	s.now = func() time.Time { return now }
	require.ErrorIs(t, s.ProcessMessage(t.Context(), nil, env), ErrIgnore)
	require.Zero(t, s.pending.count.Load())
	require.False(t, f.ExecutionPayloadReceivedBefore(root, now.Add(time.Second)))
	require.Equal(t, now, got)
}
