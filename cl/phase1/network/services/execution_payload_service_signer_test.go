// Copyright 2024 The Erigon Authors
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
	"fmt"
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
	return s
}

func newTestHeadSyncedData(t testing.TB) synced_data.SyncedData {
	head := newTestEnvelopeHeadState()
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

func signEnvelope(signed *cltypes.SignedExecutionPayloadEnvelope, key *bls.PrivateKey) {
	cfg := &clparams.MainnetBeaconConfig
	domain, err := newTestEnvelopeHeadState().GetDomain(cfg.DomainBeaconBuilder, state.GetEpochAtSlot(cfg, signed.Message.Payload.SlotNumber))
	if err != nil {
		panic(err)
	}
	signingRoot, err := fork.ComputeSigningRoot(signed.Message, domain)
	if err != nil {
		panic(err)
	}
	copy(signed.Signature[:], key.Sign(signingRoot[:]).Bytes())
}

func signTestEnvelope(t testing.TB, signed *cltypes.SignedExecutionPayloadEnvelope, key *bls.PrivateKey) *cltypes.SignedExecutionPayloadEnvelope {
	t.Helper()
	signEnvelope(signed, key)
	return signed
}

func newSignedBuilderEnvelope(t testing.TB, slot uint64, blockRoot common.Hash, builderIndex int) *cltypes.SignedExecutionPayloadEnvelope {
	t.Helper()
	return signTestEnvelope(t, newTestSignedEnvelope(slot, blockRoot, uint64(builderIndex)), testEnvelopeKey("builder", builderIndex))
}

func newSignedSelfBuildEnvelope(t testing.TB, slot uint64, blockRoot common.Hash, signer int) *cltypes.SignedExecutionPayloadEnvelope {
	t.Helper()
	return signTestEnvelope(t, newTestSignedEnvelope(slot, blockRoot, clparams.BuilderIndexSelfBuild), testEnvelopeKey("validator", signer))
}

func distinctRoot(i int) (root common.Hash) {
	binary.BigEndian.PutUint64(root[:], uint64(i)+1)
	return root
}

func TestExecutionPayloadServiceIgnoresUnknownBlockEnvelopeFromUnregisteredBuilder(t *testing.T) {
	service, _ := setupExecutionPayloadService(t)
	impl := service.(*executionPayloadService)

	err := service.ProcessMessage(t.Context(), nil, newSignedBuilderEnvelope(t, testEnvelopeSlot, common.Hash{1}, testEnvelopeBuilders))

	require.ErrorIs(t, err, ErrIgnore)
	require.Zero(t, impl.pending.count.Load())
	require.Zero(t, impl.pendingBytes.Load())
}

func TestExecutionPayloadServiceIgnoresUnknownBlockEnvelopeWithBadSignature(t *testing.T) {
	service, _ := setupExecutionPayloadService(t)
	impl := service.(*executionPayloadService)
	signed := signTestEnvelope(t, newTestSignedEnvelope(testEnvelopeSlot, common.Hash{1}, 1), testEnvelopeKey("builder", 2))

	err := service.ProcessMessage(t.Context(), nil, signed)

	require.ErrorIs(t, err, ErrIgnore)
	require.Zero(t, impl.pending.count.Load())
	require.Zero(t, impl.pendingBytes.Load())
}

func TestExecutionPayloadServiceQueuesUnknownBlockEnvelopeSignedByRegisteredBuilder(t *testing.T) {
	service, _ := setupExecutionPayloadService(t)
	impl := service.(*executionPayloadService)

	err := service.ProcessMessage(t.Context(), nil, newSignedBuilderEnvelope(t, testEnvelopeSlot, common.Hash{1}, 1))

	require.ErrorIs(t, err, ErrIgnore)
	require.Equal(t, int32(1), impl.pending.count.Load())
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
		err := service.ProcessMessage(t.Context(), nil, newSignedBuilderEnvelope(t, testEnvelopeSlot, distinctRoot(i), 1))
		require.ErrorIs(t, err, ErrIgnore)
	}
	require.Equal(t, int32(maxPendingEnvelopesPerSigner), impl.pending.count.Load())

	err := service.ProcessMessage(t.Context(), nil, newSignedBuilderEnvelope(t, testEnvelopeSlot, distinctRoot(maxPendingEnvelopesPerSigner), 1))
	require.ErrorIs(t, err, ErrIgnore)
	require.Equal(t, int32(maxPendingEnvelopesPerSigner), impl.pending.count.Load())

	err = service.ProcessMessage(t.Context(), nil, newSignedBuilderEnvelope(t, testEnvelopeSlot, distinctRoot(maxPendingEnvelopesPerSigner), 2))
	require.ErrorIs(t, err, ErrIgnore)
	require.Equal(t, int32(maxPendingEnvelopesPerSigner+1), impl.pending.count.Load())
}

func TestExecutionPayloadServiceReleasesSignerCapWhenPendingEnvelopeExpires(t *testing.T) {
	service, _ := setupExecutionPayloadService(t)
	impl := service.(*executionPayloadService)
	for i := range maxPendingEnvelopesPerSigner {
		require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, newSignedBuilderEnvelope(t, testEnvelopeSlot, distinctRoot(i), 1)), ErrIgnore)
	}
	impl.pending.jobs.Range(func(_, v any) bool {
		v.(*pendingJob[*pendingEnvelopeJob]).creationTime = time.Now().Add(-pendingEnvelopeExpiry - time.Second)
		return false
	})
	impl.pending.processPending(t.Context())
	require.Equal(t, int32(maxPendingEnvelopesPerSigner-1), impl.pending.count.Load())

	err := service.ProcessMessage(t.Context(), nil, newSignedBuilderEnvelope(t, testEnvelopeSlot, distinctRoot(maxPendingEnvelopesPerSigner), 1))

	require.ErrorIs(t, err, ErrIgnore)
	require.Equal(t, int32(maxPendingEnvelopesPerSigner), impl.pending.count.Load())
}

func TestExecutionPayloadServiceDuplicateUnknownBlockEnvelopeSkipsSignerLookup(t *testing.T) {
	service, _ := setupExecutionPayloadService(t)
	impl := service.(*executionPayloadService)
	signed := newSignedBuilderEnvelope(t, testEnvelopeSlot, common.Hash{1}, 1)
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

			err := service.ProcessMessage(t.Context(), nil, newSignedBuilderEnvelope(t, testEnvelopeSlot+1, common.Hash{1}, 1))

			require.ErrorIs(t, err, ErrIgnore)
			require.Equal(t, tc.queued, impl.pending.count.Load())
		})
	}
}
