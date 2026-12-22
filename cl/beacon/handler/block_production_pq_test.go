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
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	leanpq "leanvm.org/go"

	"github.com/erigontech/erigon/cl/beacon/beaconhttp"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/crypto/pq"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/engineapi/engine_types"
)

// pqConfig is the mainnet config with every fork up to PQ at genesis.
func pqConfig() *clparams.BeaconChainConfig {
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch = 0, 0, 0, 0
	cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch, cfg.HezeForkEpoch, cfg.IzarForkEpoch = 0, 0, 0, 0, 0
	cfg.InitializeForkSchedule()
	return &cfg
}

// fakeBlockProofs packs fixed attestations and proof, and keeps the state and deadline it was asked for.
type fakeBlockProofs struct {
	attestations []*solid.Attestation
	proof        []byte
	slot         uint64
	deadline     time.Time
}

func (f *fakeBlockProofs) Pack(s *state.CachingBeaconState, _ common.Hash, deadline time.Time) ([]*solid.Attestation, []byte, error) {
	f.slot, f.deadline = s.Slot(), deadline
	return f.attestations, f.proof, nil
}

func newXMSSKey(t *testing.T, seed byte) (*leanpq.XmssSecretKey, common.Bytes48) {
	t.Helper()
	key, err := leanpq.XmssSecretKeyFromSeedPruned([32]byte{seed}, 0, 0)
	require.NoError(t, err)
	t.Cleanup(key.Close)
	pubkey, err := key.PublicKey()
	require.NoError(t, err)
	var padded common.Bytes48
	copy(padded[8:], pubkey[:])
	return key, padded
}

func signXMSS(t *testing.T, key *leanpq.XmssSecretKey, signingRoot [32]byte) []byte {
	t.Helper()
	sig, err := key.Sign(pq.SigningMessage(signingRoot), 0)
	require.NoError(t, err)
	return sig[:]
}

// pqProductionState is a PQ state at slot 0 with 64 validators: one committee of 2 per slot. The members of the
// slot 1 committee and the proposer of slot 3 have XMSS keys, and the proposer has a VRF root.
func pqProductionState(t *testing.T) (*state.CachingBeaconState, map[uint64]*leanpq.XmssSecretKey, *leanpq.VrfKey) {
	t.Helper()
	cfg := pqConfig()
	s := state.New(cfg)
	s.SetVersion(clparams.IzarVersion)
	pqForkVersion := utils.Uint32ToBytes4(uint32(cfg.IzarForkVersion))
	s.SetFork(&cltypes.Fork{PreviousVersion: pqForkVersion, CurrentVersion: pqForkVersion})
	newValidator := func(pubkey common.Bytes48) solid.Validator {
		v := solid.NewValidatorPQ()
		v.SetPublicKey(pubkey)
		v.SetEffectiveBalance(cfg.MaxEffectiveBalance)
		v.SetExitEpoch(cfg.FarFutureEpoch)
		v.SetWithdrawableEpoch(cfg.FarFutureEpoch)
		return v
	}
	for range 64 {
		require.NoError(t, s.AddValidator(newValidator(common.Bytes48{}), cfg.MaxEffectiveBalance))
		s.AddCurrentEpochParticipationFlags(0)
		s.AddPreviousEpochParticipationFlags(0)
	}
	keys := make(map[uint64]*leanpq.XmssSecretKey)
	committee, err := s.GetBeaconCommitee(1, 0)
	require.NoError(t, err)
	for i, index := range committee {
		key, pubkey := newXMSSKey(t, byte(i+1))
		s.SetValidatorAtIndex(int(index), newValidator(pubkey))
		keys[uint64(index)] = key
	}
	proposer, err := s.GetBeaconProposerIndexForSlot(3)
	require.NoError(t, err)
	if keys[proposer] == nil {
		key, pubkey := newXMSSKey(t, 3)
		s.SetValidatorAtIndex(int(proposer), newValidator(pubkey))
		keys[proposer] = key
	}
	vrfKey, err := leanpq.VrfKeyFromSeedPruned([32]byte{4}, 0, 8)
	require.NoError(t, err)
	t.Cleanup(vrfKey.Close)
	vrfRoot, err := vrfKey.Root()
	require.NoError(t, err)
	v, err := s.ValidatorForValidatorIndex(int(proposer))
	require.NoError(t, err)
	withVrf := newValidator(v.PublicKey())
	withVrf.SetVrfRoot(vrfRoot)
	s.SetValidatorAtIndex(int(proposer), withVrf)
	return s, keys, vrfKey
}

// committeeAggregate is the slot 1 committee vote for root with a proof of both signatures.
func committeeAggregate(t *testing.T, s *state.CachingBeaconState, keys map[uint64]*leanpq.XmssSecretKey, root common.Hash) (*solid.Attestation, []byte) {
	t.Helper()
	cfg := s.BeaconConfig()
	data := &solid.AttestationData{Slot: 1, BeaconBlockRoot: root, Target: solid.Checkpoint{Root: root}}
	domain, err := fork.ComputeDomainAtEpoch(cfg, cfg.DomainBeaconAttester, 0, s.GenesisValidatorsRoot())
	require.NoError(t, err)
	message, err := fork.ComputeSigningRoot(data, domain)
	require.NoError(t, err)
	committee, err := s.GetBeaconCommitee(1, 0)
	require.NoError(t, err)
	var signatures [][]byte
	for _, index := range committee {
		signatures = append(signatures, signXMSS(t, keys[uint64(index)], message))
	}
	committeeBits := solid.NewBitVector(int(cfg.MaxCommitteesPerSlotPQ))
	require.NoError(t, committeeBits.SetBitAt(0, true))
	att := &solid.Attestation{
		Data:            data,
		CommitteeBits:   committeeBits,
		AggregationBits: solid.BitlistFromBytes([]byte{0b111}, int(cfg.MaxValidatorsPerCommittee*cfg.MaxCommitteesPerSlotPQ)),
	}
	att.SetVersion(clparams.IzarVersion)
	statements, err := state.GetAttestationStatements(s, att)
	require.NoError(t, err)
	proof, err := pq.ProveAggregates(statements, [][][]byte{signatures})
	require.NoError(t, err)
	return att, proof
}

// At PQ the v4 request carries the pq consensus version and a VRF proof as the randao reveal.
func TestPostEthV4ValidatorBlockReadsTheVRFProofAtPQ(t *testing.T) {
	_, handler, _, _, _ := setupGloasPreparationTest(t)
	handler.beaconChainCfg = pqConfig()
	handler.elClientVersion.Store(elClientVersionUnavailable)
	clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
	clock.EXPECT().GetCurrentSlot().Return(uint64(0)).AnyTimes()
	handler.ethClock = clock

	vrfProof := hexutil.Encode(make([]byte, clparams.VRFProofSize))
	blsReveal := common.Bytes96{}.String()
	for _, test := range []struct {
		name, version, randaoReveal, wantErr string
	}{
		// The request passes parsing and stops at the slot check.
		{"VRF proof", "izar", vrfProof, "block slot 10 is after the next slot 1"},
		{"BLS reveal", "izar", blsReveal, "invalid randao_reveal"},
		{"gloas version", "gloas", vrfProof, "consensus version"},
	} {
		t.Run(test.name, func(t *testing.T) {
			request := httptest.NewRequestWithContext(t.Context(), http.MethodPost,
				"/eth/v4/validator/blocks/10?include_payload=true&randao_reveal="+test.randaoReveal, strings.NewReader(v4RequestBody(0, 100)))
			request.Header.Set("Content-Type", "application/json")
			request.Header.Set("Eth-Consensus-Version", test.version)
			routeContext := chi.NewRouteContext()
			routeContext.URLParams.Add("slot", "10")
			request = request.WithContext(context.WithValue(request.Context(), chi.RouteCtxKey, routeContext))

			_, err := handler.PostEthV4ValidatorBlock(httptest.NewRecorder(), request)
			var endpointErr *beaconhttp.EndpointError
			require.ErrorAs(t, err, &endpointErr)
			require.Equal(t, http.StatusBadRequest, endpointErr.Code)
			require.ErrorContains(t, err, test.wantErr)
		})
	}
}

// A block produced at PQ, signed by the proposer, passes the state transition with every check: the VRF reveal, the
// XMSS block signature, the empty self-build bid signature and the STARK proof of its attestations.
func TestProducedPQBlockPassesTheStateTransition(t *testing.T) {
	_, handler, _, forkchoiceStore, _ := setupGloasPreparationTest(t)
	preState, keys, vrfKey := pqProductionState(t)
	cfg := preState.BeaconConfig()
	handler.beaconChainCfg = cfg
	handler.elClientVersion.Store(elClientVersionUnavailable)

	parentHash, parentBidHash := common.HexToHash("0x1111"), common.HexToHash("0x2222")
	preState.SetLatestBlockHash(parentHash)
	preState.SetLatestExecutionPayloadBid(&cltypes.ExecutionPayloadBid{BlockHash: parentBidHash})
	root, err := preState.BlockRoot()
	require.NoError(t, err)
	baseBlockRoot := common.Hash(root)
	const targetSlot = 3
	baseState, err := preState.Copy()
	require.NoError(t, err)
	require.NoError(t, transition.DefaultMachine.ProcessSlots(baseState, targetSlot))

	forkchoiceStore.HeadVal = baseBlockRoot
	forkchoiceStore.HeadSlotVal = 0
	forkchoiceStore.HeadPayloadStatusVal = cltypes.PayloadStatusEmpty
	ctrl := gomock.NewController(t)
	slotStart := time.Now()
	clock := eth_clock.NewMockEthereumClock(ctrl)
	clock.EXPECT().GetCurrentSlot().Return(uint64(targetSlot)).AnyTimes()
	clock.EXPECT().GetSlotTime(uint64(targetSlot)).Return(slotStart).AnyTimes()
	clock.EXPECT().IsSlotCurrentSlotWithMaximumClockDisparity(gomock.Any()).Return(true).AnyTimes()
	handler.ethClock = clock

	payload := cltypes.NewEth1Block(clparams.IzarVersion, cfg)
	payload.ParentHash = parentHash
	payload.BlockHash = common.HexToHash("0x3333")
	payload.PrevRandao = baseState.GetRandaoMixes(0)
	payload.GasLimit = 30_000_000
	payload.Extra = solid.NewExtraData()
	payload.Transactions = solid.NewTransactionsSSZFromTransactions(nil)
	payload.Withdrawals = solid.NewStaticListSSZ[*cltypes.Withdrawal](int(cfg.MaxWithdrawalsPerPayload), 44)
	engine := execution_client.NewMockExecutionEngine(ctrl)
	engine.EXPECT().ForkChoiceUpdate(gomock.Any(), gomock.Any(), gomock.Any(), parentHash, gomock.Any(), clparams.IzarVersion).
		Return([]byte{1}, nil).Times(2)
	engine.EXPECT().GetAssembledBlock(gomock.Any(), []byte{1}, clparams.IzarVersion).
		Return(payload, &engine_types.BlobsBundle{}, nil, big.NewInt(1), nil).Times(2)
	handler.engine = engine

	att, proof := committeeAggregate(t, baseState, keys, baseBlockRoot)
	packer := &fakeBlockProofs{attestations: []*solid.Attestation{att}, proof: proof}
	handler.pqBlockProofs = packer

	// A bid request needs only the payload, so it does not pack the attestations.
	bidCtx := context.WithValue(t.Context(), gloasBlockProductionOptionsKey{}, &gloasBlockProductionOptions{bidRequest: true, deferPayloadCache: true})
	_, _, err = handler.produceBeaconBody(bidCtx, 0, baseBlockRoot, baseState, targetSlot, common.Bytes96{}, common.Hash{})
	require.NoError(t, err)
	require.Zero(t, packer.slot)
	vrfProof, err := vrfKey.Proof(targetSlot)
	require.NoError(t, err)
	options := &gloasBlockProductionOptions{vrfProof: vrfProof[:]}
	ctx := context.WithValue(t.Context(), gloasBlockProductionOptionsKey{}, options)

	block, err := handler.produceBlock(ctx, 100, 0, baseBlockRoot, baseState, targetSlot, common.Bytes96{}, common.Hash{})
	require.NoError(t, err)
	require.Equal(t, uint64(targetSlot), packer.slot)
	require.Equal(t, slotStart.Add(attestationDue(cfg, clparams.IzarVersion)*3/4), packer.deadline)
	postState, _, err := handler.processProducedBlock(baseState, block)
	require.NoError(t, err)
	block.StateRoot, err = postState.HashSSZ()
	require.NoError(t, err)

	pqRequestsRoot, err := cltypes.NewExecutionRequestsWithVersion(cfg, clparams.IzarVersion).HashSSZ()
	require.NoError(t, err)
	require.Equal(t, common.Hash(pqRequestsRoot), block.BeaconBody.SignedExecutionPayloadBid.Message.ExecutionRequestsRoot)
	envelopeRequestsRoot, err := options.selfBuildPayload.ExecutionRequests.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, pqRequestsRoot, envelopeRequestsRoot)

	encoded, err := block.ToExecution().Block.EncodeSSZ(nil)
	require.NoError(t, err)
	decoded := cltypes.NewSignedBeaconBlock(cfg, clparams.IzarVersion)
	require.NoError(t, decoded.Block.DecodeSSZ(encoded, int(clparams.IzarVersion)))
	domain, err := baseState.GetDomain(cfg.DomainBeaconProposer, 0)
	require.NoError(t, err)
	signingRoot, err := fork.ComputeSigningRoot(decoded.Block, domain)
	require.NoError(t, err)
	decoded.XMSSSignature = signXMSS(t, keys[block.ProposerIndex], signingRoot)

	require.Equal(t, 1, decoded.Block.Body.Attestations.Len())
	require.Equal(t, proof, decoded.Block.Body.Proof.Bytes())
	require.NoError(t, transition.TransitionState(preState, decoded, nil, true))
}
