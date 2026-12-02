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

package handler

import (
	"context"
	"math/big"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/transition/impl/eth2"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/engineapi/engine_types"
)

// A withdrawal request in the FULL parent payload exits a validator before the block's operations
// run, so a voluntary exit of the same validator would make the produced block invalid.
func TestProduceBeaconBodyChecksOperationsAgainstTheFullParentState(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctrl := gomock.NewController(t)
		postState, handler, _, forkchoiceStore, _ := setupGloasPreparationTest(t)
		handler.beaconChainCfg.ShardCommitteePeriod = 0
		cfg := handler.beaconChainCfg
		baseState := state.New(cfg)
		require.NoError(t, postState.CopyInto(baseState))
		handler.epbsPool = pool.NewEpbsPool()
		handler.elClientVersion.Store(elClientVersionUnavailable)
		handler.selfBuildPayloads = evictingSelfBuildPayloadCache{}
		handler.blobBundles = evictingBlobBundleCache{}

		const exiting = 32 // active, not exiting
		sourceAddress := common.Address{0x51}
		var credentials common.Hash
		credentials[0] = byte(cfg.ETH1AddressWithdrawalPrefixByte)
		copy(credentials[12:], sourceAddress[:])
		require.NoError(t, baseState.SetWithdrawalCredentialForValidatorAtIndex(exiting, credentials))
		exit := &cltypes.SignedVoluntaryExit{VoluntaryExit: &cltypes.VoluntaryExit{ValidatorIndex: exiting}}
		require.NoError(t, eth2.IsVoluntaryExitApplicable(baseState, exit.VoluntaryExit), "the exit is valid before the parent payload")
		handler.operationsPool.VoluntaryExitsPool.Insert(exiting, exit)

		requests := cltypes.NewExecutionRequestsWithVersion(cfg, clparams.GloasVersion)
		requests.Withdrawals.Append(&solid.WithdrawalRequest{
			SourceAddress:   sourceAddress,
			ValidatorPubKey: baseState.ValidatorSet().Get(exiting).PublicKey(),
			Amount:          cfg.FullExitRequestAmount,
		})
		requestsRoot, err := requests.HashSSZ()
		require.NoError(t, err)
		grandparentHash, parentHash := common.HexToHash("0x1111"), common.HexToHash("0x2222")
		baseState.SetLatestBlockHash(grandparentHash)
		baseState.SetLatestExecutionPayloadBid(&cltypes.ExecutionPayloadBid{
			ParentBlockHash:       grandparentHash,
			BlockHash:             parentHash,
			GasLimit:              30_000_000,
			ExecutionRequestsRoot: common.Hash(requestsRoot),
			Slot:                  baseState.Slot(),
		})
		targetSlot := baseState.Slot() + 1
		root, err := baseState.BlockRoot()
		require.NoError(t, err)
		baseBlockRoot := common.Hash(root)
		forkchoiceStore.HeadVal = baseBlockRoot
		forkchoiceStore.HeadSlotVal = baseState.Slot()
		forkchoiceStore.HeadPayloadStatusVal = cltypes.PayloadStatusFull
		forkchoiceStore.ShouldBuildOnFullVal = new(true)
		forkchoiceStore.ExecutionPayloadGasLimitMap[parentHash] = 30_000_000
		forkchoiceStore.Envelopes[baseBlockRoot] = &cltypes.SignedExecutionPayloadEnvelope{}
		handler.parentExecutionRequests.Add(baseBlockRoot, requests)

		clock := eth_clock.NewMockEthereumClock(ctrl)
		clock.EXPECT().GetCurrentSlot().Return(targetSlot).AnyTimes()
		clock.EXPECT().GetSlotTime(targetSlot).Return(time.Now()).AnyTimes()
		handler.ethClock = clock

		payload := cltypes.NewEth1Block(clparams.GloasVersion, cfg)
		payload.ParentHash = parentHash
		payload.BlockHash = common.HexToHash("0x3333")
		payload.PrevRandao = baseState.GetRandaoMixes(targetSlot / cfg.SlotsPerEpoch)
		payload.GasLimit = 30_000_000
		payload.Extra = solid.NewExtraData()
		payload.Transactions = solid.NewTransactionsSSZFromTransactions(nil)
		payload.Withdrawals = solid.NewStaticListSSZ[*cltypes.Withdrawal](int(cfg.MaxWithdrawalsPerPayload), 44)
		engine := execution_client.NewMockExecutionEngine(ctrl)
		engine.EXPECT().ForkChoiceUpdate(gomock.Any(), gomock.Any(), gomock.Any(), parentHash, gomock.Any(), clparams.GloasVersion).
			DoAndReturn(func(context.Context, common.Hash, common.Hash, common.Hash, *engine_types.PayloadAttributes, clparams.StateVersion) ([]byte, error) {
				return []byte{1}, nil
			})
		engine.EXPECT().GetAssembledBlock(gomock.Any(), []byte{1}, clparams.GloasVersion).
			Return(payload, &engine_types.BlobsBundle{}, nil, big.NewInt(1), nil)
		handler.engine = engine

		body, _, err := handler.produceBeaconBody(t.Context(), baseState.Slot(), baseBlockRoot, baseState,
			targetSlot, common.Bytes96{0xc0}, common.Hash{})

		require.NoError(t, err)
		require.Zero(t, body.VoluntaryExits.Len(), "the FULL parent payload already exits the validator")
		require.NoError(t, eth2.IsVoluntaryExitApplicable(baseState, exit.VoluntaryExit), "production must not modify the base state")
	})
}

// The parent at slot P is FULL, slot P+1 is missed and the block is proposed at P+2. A vote made at
// P+1 for block P is not a same-slot vote, so its head flag depends on whether block P's payload is
// available, which block processing records only when it applies the parent payload.
func TestAttestationHeadFlagIsScoredWithTheFullParentPayloadApplied(t *testing.T) {
	postState, handler, _, _, _ := setupGloasPreparationTest(t)
	cfg := handler.beaconChainCfg
	baseState := state.New(cfg)
	require.NoError(t, postState.CopyInto(baseState))
	parentSlot := baseState.LatestBlockHeader().Slot
	voteSlot, targetSlot := parentSlot+1, parentSlot+2
	require.NoError(t, transition.DefaultMachine.ProcessSlots(baseState, targetSlot))
	// As after block P: process_slot cleared P's bit before the block, and no block has applied P's payload yet.
	baseState.SetExecutionPayloadAvailability(parentSlot, false)
	targetEpoch := voteSlot / cfg.SlotsPerEpoch
	committee, err := baseState.GetBeaconCommitee(voteSlot, 0)
	require.NoError(t, err)
	require.NotEmpty(t, committee)
	// The voter has no flags yet, so each flag the vote gets is a new one.
	baseState.SetEpochParticipationForValidatorIndex(targetEpoch == state.Epoch(baseState), int(committee[0]), 0)

	fullState, err := withdrawalsStateForExecutionPayloadSource(baseState, executionPayloadSource{
		gloasPath:               gloasPayloadPathFull,
		parentExecutionRequests: cltypes.NewExecutionRequestsWithVersion(cfg, clparams.GloasVersion),
	})
	require.NoError(t, err)
	require.NotSame(t, baseState, fullState)

	headRoot, err := baseState.GetBlockRootAtSlot(voteSlot)
	require.NoError(t, err)
	targetRoot, err := state.GetBlockRoot(baseState, targetEpoch)
	require.NoError(t, err)
	vote := func(index uint64) *solid.Attestation {
		raw := make([]byte, len(committee)/8+1)
		raw[0] = 1 // the first member
		raw[len(committee)/8] |= 1 << (len(committee) % 8)
		committeeBits := solid.NewBitVector(int(cfg.MaxCommitteesPerSlot))
		require.NoError(t, committeeBits.SetBitAt(0, true))
		att := &solid.Attestation{
			AggregationBits: solid.BitlistFromBytes(raw, int(cfg.MaxValidatorsPerCommittee*cfg.MaxCommitteesPerSlot)),
			Data: &solid.AttestationData{
				Slot:            voteSlot,
				CommitteeIndex:  index,
				BeaconBlockRoot: headRoot,
				Source:          includableSource(baseState, targetEpoch),
				Target:          solid.Checkpoint{Epoch: targetEpoch, Root: targetRoot},
			},
			CommitteeBits: committeeBits,
		}
		att.SetVersion(clparams.GloasVersion)
		return att
	}
	scoresHead := func(s *state.CachingBeaconState, att *solid.Attestation) bool {
		candidate, err := newAttestationCandidate(s, att)
		require.NoError(t, err)
		require.Len(t, candidate.newFlags, 1)
		return candidate.newFlags[0]&(1<<cfg.TimelyHeadFlagIndex) != 0
	}

	// index 1 says the payload of block P is available; block processing credits its head flag.
	require.True(t, scoresHead(fullState, vote(1)))
	require.False(t, scoresHead(baseState, vote(1)), "without the parent payload the head flag of a FULL vote is missed")
	// index 0 says it is not; block processing gives it no head flag.
	require.False(t, scoresHead(fullState, vote(0)))
	require.True(t, scoresHead(baseState, vote(0)), "without the parent payload an EMPTY vote is credited a head flag it does not get")
}
