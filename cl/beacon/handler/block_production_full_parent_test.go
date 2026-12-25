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

// parentProduction produces a block on the base state's block, whose payload carries the given
// execution requests and is FULL or EMPTY in fork choice.
type parentProduction struct {
	handler         *ApiHandler
	forkchoiceStore *mock_services.ForkChoiceStorageMock
	baseState       *state.CachingBeaconState
	baseBlockRoot   common.Hash
	parentSlot      uint64
	targetSlot      uint64
	version         clparams.StateVersion
}

func newParentProduction(t *testing.T) *parentProduction {
	t.Helper()
	return newParentProductionAt(t, clparams.GloasVersion)
}

func newParentProductionAt(t *testing.T, version clparams.StateVersion) *parentProduction {
	t.Helper()
	postState, handler, _, forkchoiceStore, _ := setupGloasPreparationTest(t)
	if version >= clparams.HezeVersion {
		require.NoError(t, postState.UpgradeToHeze())
		handler.beaconChainCfg.HezeForkEpoch = postState.Slot() / handler.beaconChainCfg.SlotsPerEpoch
		handler.beaconChainCfg.InitializeForkSchedule()
	}
	baseState := state.New(handler.beaconChainCfg)
	require.NoError(t, postState.CopyInto(baseState))
	handler.epbsPool = pool.NewEpbsPool()
	handler.elClientVersion.Store(elClientVersionUnavailable)
	return &parentProduction{handler: handler, forkchoiceStore: forkchoiceStore, baseState: baseState, parentSlot: baseState.Slot(), version: version}
}

// start makes the base state's block a parent with the given payload status and advances the base
// state to the proposal slot, missedSlots after the parent's next slot.
func (f *parentProduction) start(t *testing.T, requests *cltypes.ExecutionRequests, missedSlots uint64, parentStatus cltypes.PayloadStatus) {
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
	require.NoError(t, transition.DefaultMachine.ProcessSlots(s, f.targetSlot))
	require.False(t, s.GetExecutionPayloadAvailability().GetBitAt(int(f.parentSlot%cfg.SlotsPerHistoricalRoot)),
		"no block has applied the parent payload yet")

	forkchoiceStore := f.forkchoiceStore
	forkchoiceStore.HeadVal = f.baseBlockRoot
	forkchoiceStore.HeadSlotVal = f.parentSlot
	forkchoiceStore.HeadPayloadStatusVal = parentStatus
	executionParent := grandparentHash
	if parentStatus == cltypes.PayloadStatusFull {
		executionParent = parentHash
		forkchoiceStore.Envelopes[f.baseBlockRoot] = &cltypes.SignedExecutionPayloadEnvelope{}
		f.handler.parentExecutionRequests.Add(f.baseBlockRoot, requests)
	}

	ctrl := gomock.NewController(t)
	clock := eth_clock.NewMockEthereumClock(ctrl)
	clock.EXPECT().GetCurrentSlot().Return(f.targetSlot).AnyTimes()
	clock.EXPECT().GetSlotTime(f.targetSlot).Return(time.Now()).AnyTimes()
	f.handler.ethClock = clock

	payload := cltypes.NewEth1Block(f.version, cfg)
	payload.ParentHash = executionParent
	payload.BlockHash = common.HexToHash("0x3333")
	payload.PrevRandao = s.GetRandaoMixes(f.targetSlot / cfg.SlotsPerEpoch)
	payload.GasLimit = 30_000_000
	payload.Extra = solid.NewExtraData()
	payload.Transactions = solid.NewTransactionsSSZFromTransactions(nil)
	payload.Withdrawals = solid.NewStaticListSSZ[*cltypes.Withdrawal](int(cfg.MaxWithdrawalsPerPayload), 44)
	engine := execution_client.NewMockExecutionEngine(ctrl)
	engine.EXPECT().ForkChoiceUpdate(gomock.Any(), gomock.Any(), gomock.Any(), executionParent, gomock.Any(), f.version).
		Return([]byte{1}, true, nil)
	engine.EXPECT().GetAssembledBlock(gomock.Any(), []byte{1}, f.version).
		Return(payload, &engine_types.BlobsBundle{}, nil, big.NewInt(1), nil)
	f.handler.engine = engine
}

func (f *parentProduction) produce(t *testing.T) *cltypes.BeaconBody {
	t.Helper()
	body, _, err := f.handler.produceBeaconBody(t.Context(), f.parentSlot, f.baseBlockRoot, f.baseState,
		f.targetSlot, common.Bytes96{0xc0}, common.Hash{})
	require.NoError(t, err)
	return body
}

func TestProduceBeaconBodyCommitsToTheSlotForkRequestsLayout(t *testing.T) {
	for _, version := range []clparams.StateVersion{clparams.GloasVersion, clparams.HezeVersion} {
		t.Run(version.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newParentProductionAt(t, version)
				f.start(t, cltypes.NewExecutionRequestsWithVersion(f.handler.beaconChainCfg, version), 0, cltypes.PayloadStatusEmpty)

				body := f.produce(t)

				want, err := cltypes.NewExecutionRequestsWithVersion(f.handler.beaconChainCfg, version).HashSSZ()
				require.NoError(t, err)
				bid := body.SignedExecutionPayloadBid.Message
				require.Equal(t, common.Hash(want), bid.ExecutionRequestsRoot)
				cached, ok := f.handler.selfBuildPayloads.Get(bid.BlockHash)
				require.True(t, ok)
				require.Equal(t, version, cached.ExecutionRequests.Version())
			})
		})
	}
}

// A withdrawal request in the FULL parent payload exits a validator before the block's operations
// run, so a voluntary exit of the same validator would make the produced block invalid. On an EMPTY
// parent the request is not applied and the exit stays valid.
func TestProduceBeaconBodyChecksOperationsAgainstTheParentPayloadState(t *testing.T) {
	for _, test := range []struct {
		name         string
		parentStatus cltypes.PayloadStatus
		packed       bool
	}{
		{name: "FULL parent payload exits the validator", parentStatus: cltypes.PayloadStatusFull, packed: false},
		{name: "EMPTY parent leaves the exit valid", parentStatus: cltypes.PayloadStatusEmpty, packed: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newParentProduction(t)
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
				f.start(t, requests, 0, test.parentStatus)

				body := f.produce(t)

				if test.packed {
					require.Equal(t, 1, body.VoluntaryExits.Len())
					require.Equal(t, uint64(exiting), body.VoluntaryExits.Get(0).VoluntaryExit.ValidatorIndex)
				} else {
					require.Zero(t, body.VoluntaryExits.Len())
				}
				require.NoError(t, eth2.IsVoluntaryExitApplicable(f.baseState, exit.VoluntaryExit), "production must not modify the base state")
			})
		})
	}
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
				f := newParentProduction(t)
				cfg, s := f.handler.beaconChainCfg, f.baseState
				voteSlot := f.parentSlot + 1
				committee, err := s.GetBeaconCommitee(voteSlot, 0)
				require.NoError(t, err)
				require.NotEmpty(t, committee)
				voter := committee[0]
				key, err := bls.GenerateKey()
				require.NoError(t, err)
				validator := s.ValidatorSet().Get(int(voter)).Clone()
				validator.SetPublicKey([48]byte(bls.CompressPublicKey(key.PublicKey())))
				s.SetValidatorAtIndex(int(voter), validator)
				f.start(t, cltypes.NewExecutionRequestsWithVersion(cfg, clparams.GloasVersion), 1, cltypes.PayloadStatusFull)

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
