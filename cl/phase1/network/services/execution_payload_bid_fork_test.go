package services

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/fork"
	state2 "github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
)

func TestExecutionPayloadBidServiceFirstGloasBidDoesNotRequireFuluEnvelope(t *testing.T) {
	service, _, clock, fc, _ := setupExecutionPayloadBidService(t, gomock.NewController(t))
	cfg := service.beaconCfg
	cfg.GloasForkEpoch = 3
	cfg.FuluForkEpoch = 0
	cfg.InitializeForkSchedule()
	msg := newTestSignedExecutionPayloadBid(96, 0, 1000)
	clock.EXPECT().GetCurrentSlot().Return(uint64(96)).AnyTimes()
	fc.ExecutionPayloadStatusMap[msg.Message.ParentBlockHash] = execution_client.PayloadStatusValidated
	fc.Headers[msg.Message.ParentBlockRoot] = &cltypes.BeaconBlockHeader{Slot: 95}
	parent := newForkBoundaryParentState(t, cfg, clparams.FuluVersion, 95)
	parent.SetLatestBlockHeader(&cltypes.BeaconBlockHeader{Slot: 95})
	parent.SetLatestExecutionPayloadHeader(&cltypes.Eth1Header{BlockHash: msg.Message.ParentBlockHash})
	key, err := bls.GenerateKey()
	require.NoError(t, err)
	deposit := &solid.PendingDeposit{Slot: 0, Amount: state2.GetActivationExitChurnLimit(parent) + cfg.MinDepositAmount}
	copy(deposit.PubKey[:], bls.CompressPublicKey(key.PublicKey()))
	deposit.WithdrawalCredentials[0] = byte(cfg.BuilderWithdrawalPrefix)
	data := &cltypes.DepositData{PubKey: deposit.PubKey, WithdrawalCredentials: deposit.WithdrawalCredentials, Amount: deposit.Amount}
	messageRoot, err := data.MessageHash()
	require.NoError(t, err)
	domain, err := fork.ComputeDomain(cfg.DomainDeposit[:], utils.Uint32ToBytes4(uint32(cfg.GenesisForkVersion)), [32]byte{})
	require.NoError(t, err)
	signingRoot := crypto.Sha256(messageRoot[:], domain)
	copy(deposit.Signature[:], key.Sign(signingRoot[:]).Bytes())
	parent.GetPendingDeposits().Append(deposit)
	fc.StateAtBlockRootVal[msg.Message.ParentBlockRoot] = parent
	expected, err := parent.Copy()
	require.NoError(t, err)
	require.NoError(t, transition.DefaultMachine.ProcessSlots(expected, msg.Message.Slot))
	require.Equal(t, clparams.GloasVersion, expected.Version())
	expectedDomain, err := expected.GetDomain(cfg.DomainBeaconBuilder, state2.Epoch(expected))
	require.NoError(t, err)
	bidErr := service.ValidateBid(t.Context(), msg)
	require.NoError(t, service.ValidateBid(t.Context(), msg))
	entry, err := service.bidValidationState(msg.Message.ParentBlockRoot, msg.Message.Slot)
	require.NoError(t, err)
	require.Equal(t, clparams.FuluVersion, parent.Version())
	require.Len(t, entry.view.builders, 1)
	require.True(t, entry.view.builders[0].active)
	require.Equal(t, msg.Message.ParentBlockHash, entry.view.latestBidBlockHash)
	require.Equal(t, common.Hash(expectedDomain), entry.view.domain)
	require.Empty(t, fc.Envelopes)
	require.NoError(t, bidErr)
}

func TestExecutionPayloadBidServiceAcceptsBidAcrossGloasHezeBoundary(t *testing.T) {
	tests := []struct {
		name        string
		clockSlot   uint64
		bidSlot     uint64
		forkVersion func(*clparams.BeaconChainConfig) clparams.ConfigForkVersion
	}{
		{name: "NextSlotIsFirstHezeSlot", clockSlot: 95, bidSlot: 96, forkVersion: func(c *clparams.BeaconChainConfig) clparams.ConfigForkVersion { return c.HezeForkVersion }},
		{name: "FirstHezeSlot", clockSlot: 96, bidSlot: 96, forkVersion: func(c *clparams.BeaconChainConfig) clparams.ConfigForkVersion { return c.HezeForkVersion }},
		{name: "LastGloasSlot", clockSlot: 95, bidSlot: 95, forkVersion: func(c *clparams.BeaconChainConfig) clparams.ConfigForkVersion { return c.GloasForkVersion }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			service, _, clock, fc, epbsPool := setupExecutionPayloadBidService(t, gomock.NewController(t))
			cfg := service.beaconCfg
			cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch = 0, 0, 0, 0
			cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch, cfg.HezeForkEpoch = 0, 0, 0, 3
			cfg.InitializeForkSchedule()

			msg := newTestSignedExecutionPayloadBid(tt.bidSlot, 1, 1000)
			parent := newHezeBoundaryParentState(t, cfg)
			fc.StateAtBlockRootVal[msg.Message.ParentBlockRoot] = parent
			fc.Headers[msg.Message.ParentBlockRoot] = &cltypes.BeaconBlockHeader{Slot: 94}
			fc.Headers[fc.HeadVal] = &cltypes.BeaconBlockHeader{ParentRoot: msg.Message.ParentBlockRoot, Slot: tt.bidSlot - 1}
			fc.Ancestors[31] = fc.Ancestors[63]
			fc.ExecutionPayloadStatusMap[msg.Message.ParentBlockHash] = execution_client.PayloadStatusValidated
			addPreferencesToPool(epbsPool, tt.bidSlot)
			clock.EXPECT().GetCurrentSlot().Return(tt.clockSlot).AnyTimes()
			service.now = func() time.Time {
				return clock.GetSlotTime(tt.clockSlot).Add(time.Duration(cfg.PayloadAttestationDueMs()) * time.Millisecond)
			}

			encoded, err := msg.EncodeSSZ(nil)
			require.NoError(t, err)
			topicVersion := cfg.GetCurrentStateVersion(tt.bidSlot / cfg.SlotsPerEpoch)
			decoded, err := service.DecodeGossipMessage("", encoded, topicVersion)
			require.NoError(t, err)

			events := make(chan *beaconevents.EventStream, 1)
			subscription := service.emitters.Operation().Subscribe(events)
			defer subscription.Unsubscribe()
			require.NoError(t, service.ProcessMessage(t.Context(), nil, decoded))
			require.Equal(t, &beaconevents.VersionedSignedExecutionPayloadBid{Version: topicVersion.String(), Data: decoded}, (<-events).Data)
			stored, found := epbsPool.GetHighestBid(pool.HighestBidKey{Slot: tt.bidSlot, ParentBlockHash: msg.Message.ParentBlockHash, ParentBlockRoot: msg.Message.ParentBlockRoot})
			require.True(t, found)
			require.Equal(t, uint64(1000), stored.Message.Value)

			expectedDomain, err := fork.ComputeDomain(cfg.DomainBeaconBuilder[:], utils.Uint32ToBytes4(uint32(tt.forkVersion(cfg))), parent.GenesisValidatorsRoot())
			require.NoError(t, err)
			entry, err := service.bidValidationState(msg.Message.ParentBlockRoot, tt.bidSlot)
			require.NoError(t, err)
			require.Equal(t, common.Hash(expectedDomain), entry.view.domain)
		})
	}
}

func newHezeBoundaryParentState(t *testing.T, cfg *clparams.BeaconChainConfig) *state2.CachingBeaconState {
	t.Helper()
	parent := newForkBoundaryParentState(t, cfg, clparams.GloasVersion, 94)
	parent.SetFork(&cltypes.Fork{
		PreviousVersion: utils.Uint32ToBytes4(uint32(cfg.FuluForkVersion)),
		CurrentVersion:  utils.Uint32ToBytes4(uint32(cfg.GloasForkVersion)),
	})
	require.NoError(t, parent.SetBlockRootAt(63, testDependentRoot))
	parent.SetBuilders(newBidParentState(cfg, testDependentRoot).GetBuilders())
	return parent
}

func newForkBoundaryParentState(t *testing.T, cfg *clparams.BeaconChainConfig, version clparams.StateVersion, slot uint64) *state2.CachingBeaconState {
	t.Helper()
	s := state2.New(cfg)
	s.SetVersion(version)
	require.NoError(t, s.SetSlot(slot))
	s.SetFinalizedCheckpoint(solid.Checkpoint{Epoch: 2})
	for i := range 64 {
		validator := solid.NewValidatorFromParameters(common.Bytes48{byte(i)}, common.Hash{}, cfg.MaxEffectiveBalance, false, 0, 0, cfg.FarFutureEpoch, cfg.FarFutureEpoch)
		require.NoError(t, s.AddValidator(validator, cfg.MaxEffectiveBalance))
	}
	s.SetInactivityScores(make([]uint64, 64))
	s.SetPreviousEpochParticipationFlags(make(cltypes.ParticipationFlagsList, 64))
	s.SetCurrentEpochParticipationFlags(make(cltypes.ParticipationFlagsList, 64))
	s.SetProposerLookahead(solid.NewUint64VectorSSZ(int((cfg.MinSeedLookahead + 1) * cfg.SlotsPerEpoch)))
	return s
}
