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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	leanpq "leanvm.org/go"

	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/fork"
	state2 "github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/utils/pqcrypto"
	"github.com/erigontech/erigon/common"
)

func TestProposerSlashingServicePQ(t *testing.T) {
	f := newPQGossipFixture(t)
	newSlashing := func(proposer, leafSlot uint64) *cltypes.ProposerSlashing {
		header := func(root byte) *cltypes.SignedBeaconBlockHeader {
			h := &cltypes.BeaconBlockHeader{Slot: 1, ProposerIndex: proposer, Root: common.Hash{root}}
			sig := f.sign(t, proposer, f.signingRoot(t, h, f.cfg.DomainBeaconProposer), pqcrypto.SlotLeafIndex(leafSlot, pqcrypto.LeafOffsetBeaconProposer))
			return &cltypes.SignedBeaconBlockHeader{Header: h, XMSSSignature: sig[:]}
		}
		return &cltypes.ProposerSlashing{Header1: header(1), Header2: header(2)}
	}
	newService := func() (*proposerSlashingService, *pool.OperationPool[common.Bytes96, *cltypes.ProposerSlashing]) {
		slashings := pool.NewOperationPool[common.Bytes96, *cltypes.ProposerSlashing](10, "proposerSlashingsPool")
		operations := pool.OperationsPool{ProposerSlashingsPool: slashings}
		return NewProposerSlashingService(operations, f.syncedData, f.cfg, f.clock, beaconevents.NewEventEmitter()), slashings
	}

	t.Run("valid signatures", func(t *testing.T) {
		service, slashings := newService()
		require.NoError(t, service.ProcessMessage(t.Context(), nil, newSlashing(f.committee[0], 1)))
		require.NoError(t, service.ProcessMessage(t.Context(), nil, newSlashing(f.committee[1], 1)))
		require.Len(t, slashings.Raw(), 2)
	})
	t.Run("signatures at another leaf", func(t *testing.T) {
		service, slashings := newService()
		err := service.ProcessMessage(t.Context(), nil, newSlashing(f.committee[0], 2))
		require.ErrorIs(t, err, pqcrypto.ErrInvalidSignature)
		require.Empty(t, slashings.Raw())
	})
}

func TestVerifyProposerPreferencesSignaturePQ(t *testing.T) {
	f := newPQGossipFixture(t)
	proposer := f.committee[0]
	preferences := &cltypes.ProposerPreferences{ProposalSlot: 3, ValidatorIndex: proposer, TargetGasLimit: 60_000_000}
	message := f.signingRoot(t, preferences, f.cfg.DomainProposerPreferences)
	pubkey := f.headState.ValidatorSet().Get(int(proposer)).PublicKey()
	verify := func(leafIndex uint64) error {
		sig := f.sign(t, proposer, message, leafIndex)
		msg := &cltypes.SignedProposerPreferences{Message: preferences, XMSSSignature: sig[:]}
		return VerifyProposerPreferencesSignature(f.cfg, msg, pubkey, f.headState.GenesisValidatorsRoot())
	}

	require.NoError(t, verify(pqcrypto.SlotLeafIndex(3, pqcrypto.LeafOffsetProposerPreferences)))
	require.ErrorIs(t, verify(pqcrypto.SlotLeafIndex(3, pqcrypto.LeafOffsetBeaconProposer)), pqcrypto.ErrInvalidSignature)
}

func TestExecutionPayloadBidAuthenticationPQ(t *testing.T) {
	const firstBuilderBidLeaf = 1<<15 + 1<<29
	key, err := leanpq.XmssSecretKeyFromSeed([32]byte{0xb1})
	require.NoError(t, err)
	t.Cleanup(key.Close)
	xmssPubkey, err := key.PublicKey()
	require.NoError(t, err)
	builderAddress := common.Address{2}

	// exitPrefix is nil for no exit request in the parent payload, else the first 16 bytes of the exit request pubkey.
	authenticate := func(t *testing.T, leafIndex uint64, exitPrefix []byte) error {
		service, _, clock, fc, _ := setupExecutionPayloadBidService(t, gomock.NewController(t))
		clock.EXPECT().GetCurrentSlot().Return(uint64(100)).AnyTimes()
		msg := newTestSignedExecutionPayloadBid(100, 1, 1000)
		parent := fc.StateAtBlockRootVal[msg.Message.ParentBlockRoot]
		parent.SetLatestExecutionPayloadBid(&cltypes.ExecutionPayloadBid{BlockHash: msg.Message.ParentBlockHash})
		builder := parent.GetBuilders().Get(1)
		builder.Pubkey = state2.PadXMSSPubkey(xmssPubkey)
		builder.ExecutionAddress = builderAddress
		requests := cltypes.NewExecutionRequests(service.beaconCfg)
		if exitPrefix != nil {
			request := &solid.BuilderExitRequest{SourceAddress: builderAddress}
			copy(request.PubKey[:16], exitPrefix)
			copy(request.PubKey[16:], xmssPubkey[:])
			requests.BuilderExits.Append(request)
		}
		fc.Envelopes[msg.Message.ParentBlockRoot] = &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{ExecutionRequests: requests}}

		view, err := newBidValidationView(parent, service.beaconCfg, state2.GetEpochAtSlot(service.beaconCfg, msg.Message.Slot))
		require.NoError(t, err)
		signingRoot, err := fork.ComputeSigningRoot(msg.Message, view.domain[:])
		require.NoError(t, err)
		sig, err := key.Sign(signingRoot, uint32(leafIndex))
		require.NoError(t, err)
		msg.XMSSSignature = sig[:]
		entry := &bidValidationStateEntry{view: view, parentSlot: 99, parentVersion: clparams.PQVersion, parentRandao: msg.Message.PrevRandao}
		bidBuilder, err := entry.builderForBid(msg.Message, service.beaconCfg)
		require.NoError(t, err)
		return service.validateBidAuthentication(t.Context(), msg, entry, bidBuilder, time.Now())
	}

	t.Run("valid signature", func(t *testing.T) {
		require.NoError(t, authenticate(t, firstBuilderBidLeaf+5, nil))
	})
	t.Run("signature outside the builder bid leaves", func(t *testing.T) {
		require.ErrorIs(t, authenticate(t, pqcrypto.SlotLeafIndex(100, pqcrypto.LeafOffsetBeaconProposer), nil), pqcrypto.ErrInvalidSignature)
	})
	t.Run("exit request ignores the first 16 pubkey bytes", func(t *testing.T) {
		err := authenticate(t, firstBuilderBidLeaf, []byte{0xff, 0xee})
		require.ErrorIs(t, err, ErrIgnore)
		require.ErrorContains(t, err, "builder may exit")
	})
}
