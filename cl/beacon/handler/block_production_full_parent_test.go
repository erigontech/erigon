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
	"math/big"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	mock_services "github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/transition/impl/eth2"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/engineapi/engine_types"
)

// fullParentProduction produces a block on a FULL parent: the base state's block, whose payload
// carries the given execution requests.
type fullParentProduction struct {
	handler         *ApiHandler
	forkchoiceStore *mock_services.ForkChoiceStorageMock
	baseState       *state.CachingBeaconState
	baseBlockRoot   common.Hash
	parentSlot      uint64
	targetSlot      uint64
}

func newFullParentProduction(t *testing.T) *fullParentProduction {
	t.Helper()
	postState, handler, _, forkchoiceStore, _ := setupGloasPreparationTest(t)
	baseState := state.New(handler.beaconChainCfg)
	require.NoError(t, postState.CopyInto(baseState))
	handler.epbsPool = pool.NewEpbsPool()
	handler.elClientVersion.Store(elClientVersionUnavailable)
	handler.selfBuildPayloads = evictingSelfBuildPayloadCache{}
	handler.blobBundles = evictingBlobBundleCache{}
	return &fullParentProduction{handler: handler, forkchoiceStore: forkchoiceStore, baseState: baseState, parentSlot: baseState.Slot()}
}

// start makes the base state's block a FULL parent and advances the base state over missedSlots to
// the proposal slot.
func (f *fullParentProduction) start(t *testing.T, requests *cltypes.ExecutionRequests, missedSlots uint64) {
	t.Helper()
	cfg, s := f.handler.beaconChainCfg, f.baseState
	requestsRoot, err := requests.HashSSZ()
	require.NoError(t, err)
	grandparentHash, parentHash := common.HexToHash("0x1111"), common.HexToHash("0x2222")
	s.SetLatestBlockHash(grandparentHash)
	s.SetLatestExecutionPayloadBid(&cltypes.ExecutionPayloadBid{
		ParentBlockHash:       grandparentHash,
		BlockHash:             parentHash,
		GasLimit:              30_000_000,
		ExecutionRequestsRoot: common.Hash(requestsRoot),
		Slot:                  f.parentSlot,
	})
	root, err := s.BlockRoot()
	require.NoError(t, err)
	f.baseBlockRoot = common.Hash(root)
	f.targetSlot = f.parentSlot + 1 + missedSlots
	if missedSlots > 0 {
		require.NoError(t, transition.DefaultMachine.ProcessSlots(s, f.targetSlot))
		// As after a block: process_slot cleared its bit, and no block has applied its payload yet.
		s.SetExecutionPayloadAvailability(f.parentSlot, false)
	}

	forkchoiceStore := f.forkchoiceStore
	forkchoiceStore.HeadVal = f.baseBlockRoot
	forkchoiceStore.HeadSlotVal = f.parentSlot
	forkchoiceStore.HeadPayloadStatusVal = cltypes.PayloadStatusFull
	forkchoiceStore.ShouldBuildOnFullVal = new(true)
	forkchoiceStore.ExecutionPayloadGasLimitMap[parentHash] = 30_000_000
	forkchoiceStore.Envelopes[f.baseBlockRoot] = &cltypes.SignedExecutionPayloadEnvelope{}
	f.handler.parentExecutionRequests.Add(f.baseBlockRoot, requests)

	ctrl := gomock.NewController(t)
	clock := eth_clock.NewMockEthereumClock(ctrl)
	clock.EXPECT().GetCurrentSlot().Return(f.targetSlot).AnyTimes()
	clock.EXPECT().GetSlotTime(f.targetSlot).Return(time.Now()).AnyTimes()
	f.handler.ethClock = clock

	payload := cltypes.NewEth1Block(clparams.GloasVersion, cfg)
	payload.ParentHash = parentHash
	payload.BlockHash = common.HexToHash("0x3333")
	payload.PrevRandao = s.GetRandaoMixes(f.targetSlot / cfg.SlotsPerEpoch)
	payload.GasLimit = 30_000_000
	payload.Extra = solid.NewExtraData()
	payload.Transactions = solid.NewTransactionsSSZFromTransactions(nil)
	payload.Withdrawals = solid.NewStaticListSSZ[*cltypes.Withdrawal](int(cfg.MaxWithdrawalsPerPayload), 44)
	engine := execution_client.NewMockExecutionEngine(ctrl)
	engine.EXPECT().ForkChoiceUpdate(gomock.Any(), gomock.Any(), gomock.Any(), parentHash, gomock.Any(), clparams.GloasVersion).
		Return([]byte{1}, nil)
	engine.EXPECT().GetAssembledBlock(gomock.Any(), []byte{1}, clparams.GloasVersion).
		Return(payload, &engine_types.BlobsBundle{}, nil, big.NewInt(1), nil)
	f.handler.engine = engine
}

func (f *fullParentProduction) produce(t *testing.T) *cltypes.BeaconBody {
	t.Helper()
	body, _, err := f.handler.produceBeaconBody(t.Context(), f.parentSlot, f.baseBlockRoot, f.baseState,
		f.targetSlot, common.Bytes96{0xc0}, common.Hash{})
	require.NoError(t, err)
	return body
}

// A withdrawal request in the FULL parent payload exits a validator before the block's operations
// run, so a voluntary exit of the same validator would make the produced block invalid.
func TestProduceBeaconBodyChecksOperationsAgainstTheFullParentState(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFullParentProduction(t)
		cfg := f.handler.beaconChainCfg
		cfg.ShardCommitteePeriod = 0
		const exiting = 32 // active, not exiting
		sourceAddress := common.Address{0x51}
		var credentials common.Hash
		credentials[0] = byte(cfg.ETH1AddressWithdrawalPrefixByte)
		copy(credentials[12:], sourceAddress[:])
		require.NoError(t, f.baseState.SetWithdrawalCredentialForValidatorAtIndex(exiting, credentials))
		exit := &cltypes.SignedVoluntaryExit{VoluntaryExit: &cltypes.VoluntaryExit{ValidatorIndex: exiting}}
		require.NoError(t, eth2.IsVoluntaryExitApplicable(f.baseState, exit.VoluntaryExit), "the exit is valid before the parent payload")
		f.handler.operationsPool.VoluntaryExitsPool.Insert(exiting, exit)
		requests := cltypes.NewExecutionRequestsWithVersion(cfg, clparams.GloasVersion)
		requests.Withdrawals.Append(&solid.WithdrawalRequest{
			SourceAddress:   sourceAddress,
			ValidatorPubKey: f.baseState.ValidatorSet().Get(exiting).PublicKey(),
			Amount:          cfg.FullExitRequestAmount,
		})
		f.start(t, requests, 0)

		body := f.produce(t)

		require.Zero(t, body.VoluntaryExits.Len(), "the FULL parent payload already exits the validator")
		require.NoError(t, eth2.IsVoluntaryExitApplicable(f.baseState, exit.VoluntaryExit), "production must not modify the base state")
	})
}

// The parent at slot P is FULL, slot P+1 is missed and the block is proposed at P+2. A vote made at
// P+1 for block P is not a same-slot vote, so its head flag depends on whether block P's payload is
// available, which block processing records only when it applies the parent payload. The voter has
// already earned the source and target flags, so the vote is worth packing only for a head flag.
func TestProduceBeaconBodyScoresTheHeadFlagWithTheFullParentPayloadApplied(t *testing.T) {
	for _, test := range []struct {
		name   string
		index  uint64
		packed bool
	}{
		{name: "vote for the FULL payload gets the head flag", index: 1, packed: true},
		{name: "vote for the EMPTY payload gets no head flag", index: 0, packed: false},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newFullParentProduction(t)
				cfg, s := f.handler.beaconChainCfg, f.baseState
				voteSlot := f.parentSlot + 1
				committee, err := s.GetBeaconCommitee(voteSlot, 0)
				require.NoError(t, err)
				require.NotEmpty(t, committee)
				voter := committee[0]
				key, err := bls.GenerateKey()
				require.NoError(t, err)
				validator := s.ValidatorSet().Get(int(voter))
				validator.SetPublicKey([48]byte(bls.CompressPublicKey(key.PublicKey())))
				s.SetValidatorAtIndex(int(voter), validator)
				f.start(t, cltypes.NewExecutionRequestsWithVersion(cfg, clparams.GloasVersion), 1)

				targetEpoch := voteSlot / cfg.SlotsPerEpoch
				require.Equal(t, state.Epoch(s), targetEpoch)
				s.SetEpochParticipationForValidatorIndex(true, int(voter),
					cltypes.ParticipationFlags(1<<cfg.TimelySourceFlagIndex|1<<cfg.TimelyTargetFlagIndex))
				targetRoot, err := state.GetBlockRoot(s, targetEpoch)
				require.NoError(t, err)
				data := &solid.AttestationData{
					Slot:            voteSlot,
					CommitteeIndex:  test.index,
					BeaconBlockRoot: f.baseBlockRoot,
					Source:          includableSource(s, targetEpoch),
					Target:          solid.Checkpoint{Epoch: targetEpoch, Root: targetRoot},
				}
				domain, err := s.GetDomain(cfg.DomainBeaconAttester, targetEpoch)
				require.NoError(t, err)
				signingRoot, err := fork.ComputeSigningRoot(data, domain)
				require.NoError(t, err)
				raw := make([]byte, len(committee)/8+1)
				raw[0] = 1 // the voter
				raw[len(committee)/8] |= 1 << (len(committee) % 8)
				committeeBits := solid.NewBitVector(int(cfg.MaxCommitteesPerSlot))
				require.NoError(t, committeeBits.SetBitAt(0, true))
				vote := &solid.Attestation{
					AggregationBits: solid.BitlistFromBytes(raw, int(cfg.MaxValidatorsPerCommittee*cfg.MaxCommitteesPerSlot)),
					Data:            data,
					Signature:       common.Bytes96(key.Sign(signingRoot[:]).Bytes()),
					CommitteeBits:   committeeBits,
				}
				vote.SetVersion(clparams.GloasVersion)
				f.handler.operationsPool.AttestationsPool.Insert(vote.Signature, vote)

				body := f.produce(t)

				if !test.packed {
					require.Zero(t, body.Attestations.Len())
					return
				}
				require.Equal(t, 1, body.Attestations.Len())
				require.Equal(t, test.index, body.Attestations.Get(0).Data.CommitteeIndex)
			})
		})
	}
}
