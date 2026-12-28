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
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	leanpq "leanvm.org/go"

	mockAggregation "github.com/erigontech/erigon/cl/aggregation/mock_services"
	"github.com/erigontech/erigon/cl/beacon/beacon_router_configuration"
	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/crypto/pq"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/public_keys_registry"
	"github.com/erigontech/erigon/cl/phase1/network/subnets"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
)

// pqGossipFixture is a PQ head state at slot 2 with 64 validators, so each slot of epoch 0 has one committee of 2
// validators. The members of the slot 1 committee have XMSS keys.
type pqGossipFixture struct {
	cfg        *clparams.BeaconChainConfig
	headState  *state.CachingBeaconState
	committee  []uint64
	keys       map[uint64]*leanpq.XmssSecretKey
	data       *solid.AttestationData
	fc         *mock_services.ForkChoiceStorageMock
	syncedData *synced_data.SyncedDataManager
	clock      eth_clock.EthereumClock
}

func newPQGossipFixture(t *testing.T) *pqGossipFixture {
	t.Helper()
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch = 0, 0, 0, 0
	cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch, cfg.HezeForkEpoch, cfg.IzarForkEpoch = 0, 0, 0, 0, 0
	s := state.New(&cfg)
	s.SetVersion(clparams.IzarVersion)
	pqForkVersion := utils.Uint32ToBytes4(uint32(cfg.IzarForkVersion))
	s.SetFork(&cltypes.Fork{PreviousVersion: pqForkVersion, CurrentVersion: pqForkVersion})
	require.NoError(t, s.SetSlot(2))
	newValidator := func() solid.Validator {
		v := solid.NewValidatorPQ()
		v.SetEffectiveBalance(cfg.MaxEffectiveBalance)
		v.SetExitEpoch(cfg.FarFutureEpoch)
		v.SetWithdrawableEpoch(cfg.FarFutureEpoch)
		return v
	}
	for range 64 {
		require.NoError(t, s.AddValidator(newValidator(), cfg.MaxEffectiveBalance))
	}
	require.NoError(t, state.InitializeAttestingSets(s))
	committee, err := s.GetBeaconCommitee(1, 0)
	require.NoError(t, err)
	require.Len(t, committee, 2)
	f := &pqGossipFixture{cfg: &cfg, headState: s, keys: make(map[uint64]*leanpq.XmssSecretKey)}
	for i, index := range committee {
		key, err := leanpq.XmssSecretKeyFromSeedPruned([32]byte{byte(i + 1)}, 0, 0)
		require.NoError(t, err)
		t.Cleanup(key.Close)
		pubkey, err := key.PublicKey()
		require.NoError(t, err)
		var padded common.Bytes48
		copy(padded[8:], pubkey[:])
		v := newValidator()
		v.SetPublicKey(padded)
		s.SetValidatorAtIndex(int(index), v)
		f.committee = append(f.committee, uint64(index))
		f.keys[uint64(index)] = key
	}
	target := solid.Checkpoint{Epoch: 0, Root: common.Hash{0x02}}
	f.data = &solid.AttestationData{Slot: 1, BeaconBlockRoot: common.Hash{0x01}, Target: target}
	f.fc = &mock_services.ForkChoiceStorageMock{
		Headers:                map[common.Hash]*cltypes.BeaconBlockHeader{f.data.BeaconBlockRoot: {Slot: 0}},
		Ancestors:              map[uint64]forkchoice.ForkChoiceNode{0: {Root: target.Root}},
		FinalizedCheckpointVal: target,
	}
	f.syncedData = synced_data.NewSyncedDataManager(&cfg, true)
	require.NoError(t, f.syncedData.OnHeadState(s))
	f.clock = eth_clock.NewEthereumClock(uint64(time.Now().Unix())-2*cfg.SecondsPerSlot-1, common.Hash{}, &cfg)
	return f
}

func (f *pqGossipFixture) signingRoot(t *testing.T, obj interface{ HashSSZ() ([32]byte, error) }, domainType [4]byte) [32]byte {
	t.Helper()
	domain, err := fork.ComputeDomainAtEpoch(f.cfg, domainType, 0, f.headState.GenesisValidatorsRoot())
	require.NoError(t, err)
	root, err := fork.ComputeSigningRoot(obj, domain)
	require.NoError(t, err)
	return root
}

func (f *pqGossipFixture) sign(t *testing.T, validatorIndex uint64, message [32]byte) leanpq.XmssSignature {
	t.Helper()
	sig, err := f.keys[validatorIndex].Sign(pq.SigningMessage(message), 0)
	require.NoError(t, err)
	return sig
}

func (f *pqGossipFixture) attestationService(t *testing.T) (*attestationService, *pool.PQAttestationPool, *attestingIndicesRecorder) {
	t.Helper()
	votes := &attestingIndicesRecorder{ForkChoiceStorageMock: f.fc}
	service, pqPool := f.attestationServiceWith(t, votes)
	return service, pqPool, votes
}

func (f *pqGossipFixture) attestationServiceWith(t *testing.T, store forkchoice.ForkChoiceStorage) (*attestationService, *pool.PQAttestationPool) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	netCfg := clparams.NetworkConfigs[chainspec.MainnetChainID]
	// The pool keeps BLS aggregates, so a PQ attestation must not reach it.
	aggregationPool := mockAggregation.NewMockAggregationPool(gomock.NewController(t))
	pqPool := pool.NewPQAttestationPool()
	service := NewAttestationService(ctx, store, aggregationPool, pqPool, f.clock, f.syncedData, f.cfg, &netCfg,
		beaconevents.NewEventEmitter(), NewBatchSignatureVerifier(ctx, nil), false)
	return service.(*attestationService), pqPool
}

type importedBlocksForkGraph struct {
	fork_graph.ForkGraph
	postState *state.CachingBeaconState
	blocks    map[common.Hash]*cltypes.SignedBeaconBlock
}

func (g *importedBlocksForkGraph) AddChainSegment(block *cltypes.SignedBeaconBlock, _ bool) (*state.CachingBeaconState, fork_graph.ChainSegmentInsertionResult, error) {
	root, err := block.Block.HashSSZ()
	if err != nil {
		return nil, fork_graph.LogisticError, err
	}
	g.blocks[root] = block
	return g.postState, fork_graph.Success, nil
}

func (g *importedBlocksForkGraph) GetBlock(root common.Hash) (*cltypes.SignedBeaconBlock, bool) {
	if block, ok := g.blocks[root]; ok {
		return block, true
	}
	return g.ForkGraph.GetBlock(root)
}

func (g *importedBlocksForkGraph) GetHeader(root common.Hash) (*cltypes.BeaconBlockHeader, bool) {
	if block, ok := g.blocks[root]; ok {
		return block.SignedBeaconBlockHeader().Header, true
	}
	return g.ForkGraph.GetHeader(root)
}

func (g *importedBlocksForkGraph) GetCurrentJustifiedCheckpoint(common.Hash) (solid.Checkpoint, bool) {
	return g.postState.CurrentJustifiedCheckpoint(), true
}

func TestIzarGossipVoteChangesTheHeadAfterItsSlot(t *testing.T) {
	for _, tc := range []struct{ fastConfirmation, inItsSlot bool }{{false, false}, {false, true}, {true, false}, {true, true}} {
		t.Run(fmt.Sprintf("fast confirmation %t, arrives in its slot %t", tc.fastConfirmation, tc.inItsSlot), func(t *testing.T) {
			f := newPQGossipFixture(t)
			anchor, err := f.headState.Copy()
			require.NoError(t, err)
			require.NoError(t, anchor.SetSlot(0))
			anchor.SetLatestExecutionPayloadBid(&cltypes.ExecutionPayloadBid{BlockHash: common.Hash{0xff}})
			anchorRoot, err := anchor.BlockRoot()
			require.NoError(t, err)
			disk, err := fork_graph.NewForkGraphDisk(anchor, f.syncedData, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{})
			require.NoError(t, err)
			graph := &importedBlocksForkGraph{ForkGraph: disk, postState: f.headState, blocks: make(map[common.Hash]*cltypes.SignedBeaconBlock)}
			store, err := forkchoice.NewForkChoiceStore(f.clock, anchor, nil, pool.NewOperationsPool(f.cfg), graph, beaconevents.NewEventEmitter(), f.syncedData, nil, public_keys_registry.NewInMemoryPublicKeysRegistry(), nil, false, nil)
			require.NoError(t, err)
			store.SetSynced(true)
			if tc.fastConfirmation {
				store.EnableFastConfirmation(store.FinalizedCheckpoint())
			}

			nextSlot := 2 * f.cfg.SecondsPerSlot * 1000
			store.OnTick(nextSlot - 1)
			var branches []common.Hash
			for i := range 2 {
				block := cltypes.NewSignedBeaconBlock(f.cfg, clparams.IzarVersion)
				block.Block.Slot = f.data.Slot
				block.Block.ParentRoot = anchorRoot
				block.Block.ProposerIndex = uint64(i)
				block.Block.Body.SignedExecutionPayloadBid = &cltypes.SignedExecutionPayloadBid{Message: &cltypes.ExecutionPayloadBid{BlockHash: common.Hash{byte(i + 1)}}}
				root, err := block.Block.HashSSZ()
				require.NoError(t, err)
				require.NoError(t, store.OnBlock(t.Context(), block, false, false, false))
				branches = append(branches, root)
			}
			slices.SortFunc(branches, func(a, b common.Hash) int { return a.Cmp(b) })
			voted, winsTie := branches[0], branches[1]

			data := *f.data
			data.BeaconBlockRoot = voted
			data.Target = store.JustifiedCheckpoint()
			attester := f.committee[1]
			sig := f.sign(t, attester, f.signingRoot(t, &data, f.cfg.DomainBeaconAttester))
			service, _ := f.attestationServiceWith(t, store)
			service.enableFastConfirmation = tc.fastConfirmation
			service.batchSignatureVerifier.Start()
			subnet := uint64(0)

			requireHead := func(want common.Hash) {
				t.Helper()
				head, _, err := store.GetHead(nil)
				require.NoError(t, err)
				require.Equal(t, want, head)
			}
			if tc.inItsSlot {
				service.ethClock = eth_clock.NewEthereumClock(uint64(time.Now().Unix())-f.cfg.SecondsPerSlot-1, common.Hash{}, f.cfg)
			} else {
				store.OnTick(nextSlot)
			}
			requireHead(winsTie)
			require.NoError(t, service.ProcessMessage(t.Context(), &subnet, &AttestationForGossip{
				SingleAttestation: &solid.SingleAttestation{AttesterIndex: attester, Data: &data, XMSSSignature: sig[:]},
			}))
			require.NoError(t, service.batchSignatureVerifier.FlushAttestations(t.Context()))
			if tc.inItsSlot {
				requireHead(winsTie)
				store.OnTick(nextSlot)
			}
			requireHead(voted)
		})
	}
}

func TestIzarVoteWithHezeHead(t *testing.T) {
	f := newIzarForkHead(t)
	first := f.cfg.IzarForkEpoch * f.cfg.SlotsPerEpoch
	root := f.syncedData.HeadRoot()
	target := solid.Checkpoint{Epoch: f.cfg.IzarForkEpoch, Root: root}
	fixture := pqGossipFixture{
		cfg: f.cfg, syncedData: f.syncedData,
		clock: eth_clock.NewEthereumClock(uint64(time.Now().Unix())-(first+2)*f.cfg.SecondsPerSlot, common.Hash{}, f.cfg),
		fc: &mock_services.ForkChoiceStorageMock{
			Headers:                map[common.Hash]*cltypes.BeaconBlockHeader{root: {Slot: f.head.Slot()}},
			Ancestors:              map[uint64]forkchoice.ForkChoiceNode{first: {Root: root}},
			FinalizedCheckpointVal: target,
		},
	}
	for _, slot := range []uint64{first, first + 1} {
		t.Run(fmt.Sprintf("slot %d", slot), func(t *testing.T) {
			service, _, votes := fixture.attestationService(t)
			service.batchSignatureVerifier.Start()
			data := &solid.AttestationData{Slot: slot, BeaconBlockRoot: root, Target: target}
			sig := f.sign(t, data, f.cfg.DomainBeaconAttester, target.Epoch)
			subnet := uint64(0)
			err := service.ProcessMessage(t.Context(), &subnet, &AttestationForGossip{
				SingleAttestation: &solid.SingleAttestation{AttesterIndex: f.index, Data: data, XMSSSignature: sig},
			})
			require.NoError(t, service.batchSignatureVerifier.FlushAttestations(t.Context()))
			if slot == first {
				require.NoError(t, err)
				require.Equal(t, [][]uint64{{f.index}}, votes.calls())
			} else {
				require.Empty(t, votes.calls())
				require.ErrorContains(t, err, "attester is not a member")
			}
		})
	}
}

func TestIgnoreVoteWhenIzarUpgradeFails(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.IzarForkEpoch = 1
	head := state.New(&cfg)
	head.SetVersion(clparams.HezeVersion)
	manager := synced_data.NewSyncedDataManager(&cfg, true)
	require.NoError(t, manager.OnHeadState(head))
	target := solid.Checkpoint{Epoch: cfg.IzarForkEpoch, Root: manager.HeadRoot()}
	_, _, err := beaconCommittee(&mock_services.ForkChoiceStorageMock{}, manager, target, target.Root, cfg.SlotsPerEpoch, 0, cfg.SlotsPerEpoch, nil, nil)
	require.ErrorIs(t, err, ErrIgnore)
}

func TestAttestationServicePQ(t *testing.T) {
	f := newPQGossipFixture(t)
	netCfg := clparams.NetworkConfigs[chainspec.MainnetChainID]
	subnet := subnets.ComputeSubnetForAttestation(1, f.data.Slot, 0, f.cfg.SlotsPerEpoch, netCfg.AttestationSubnetCount)
	attester := f.committee[1]
	message := f.signingRoot(t, f.data, f.cfg.DomainBeaconAttester)
	newAttestation := func(sig leanpq.XmssSignature) *AttestationForGossip {
		single := &solid.SingleAttestation{CommitteeIndex: 0, AttesterIndex: attester, Data: f.data, XMSSSignature: sig[:]}
		return &AttestationForGossip{SingleAttestation: single, ImmediateProcess: true}
	}

	t.Run("signature of another validator", func(t *testing.T) {
		service, _, votes := f.attestationService(t)
		service.batchSignatureVerifier.Start()
		zero := uint64(0)
		att := newAttestation(f.sign(t, f.committee[0], message))
		require.ErrorIs(t, service.ProcessMessage(t.Context(), &zero, att), pq.ErrInvalidSignature)
		require.NoError(t, service.batchSignatureVerifier.FlushAttestations(t.Context()))
		require.Empty(t, votes.calls())
	})
	for _, tc := range []struct {
		name         string
		blockSlot    uint64
		payloadIndex uint64
		calls        [][]uint64
	}{
		{"block older than the vote counts", f.data.Slot - 1, 0, [][]uint64{{attester}}},
		{"payload of an older block counts", f.data.Slot - 1, 1, [][]uint64{{attester}}},
		{"block of the slot of the vote counts", f.data.Slot, 0, [][]uint64{{attester}}},
		{"block newer than the vote does not count", f.data.Slot + 1, 0, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			header := f.fc.Headers[f.data.BeaconBlockRoot]
			t.Cleanup(func() { f.fc.Headers[f.data.BeaconBlockRoot], f.fc.VerifiedPayloads = header, nil })
			f.fc.Headers[f.data.BeaconBlockRoot] = &cltypes.BeaconBlockHeader{Slot: tc.blockSlot}
			f.fc.VerifiedPayloads = map[common.Hash]bool{f.data.BeaconBlockRoot: true}
			service, pqPool, votes := f.attestationService(t)
			service.batchSignatureVerifier.Start()
			zero := uint64(0)
			data := *f.data
			data.CommitteeIndex = tc.payloadIndex
			att := newAttestation(f.sign(t, attester, f.signingRoot(t, &data, f.cfg.DomainBeaconAttester)))
			att.SingleAttestation.Data = &data
			require.NoError(t, service.ProcessMessage(t.Context(), &zero, att))
			require.Equal(t, []*solid.SingleAttestation{att.SingleAttestation}, pqPool.Singles())
			require.ErrorIs(t, service.ProcessMessage(t.Context(), &zero, att), ErrIgnore)
			require.NoError(t, service.batchSignatureVerifier.FlushAttestations(t.Context()))
			require.Equal(t, tc.calls, votes.calls())
			for _, voted := range votes.data {
				require.Equal(t, data, voted)
				require.Equal(t, tc.payloadIndex, voted.CommitteeIndex)
			}
		})
	}
	for _, immediate := range []bool{false, true} {
		t.Run(fmt.Sprintf("relay does not wait for fork choice, a flush does, immediate %t", immediate), func(t *testing.T) {
			service, pqPool, votes := f.attestationService(t)
			service.batchSignatureVerifier.Start()
			votes.mu.Lock()
			release := sync.OnceFunc(votes.mu.Unlock)
			defer release()
			zero := uint64(0)
			att := newAttestation(f.sign(t, attester, message))
			att.ImmediateProcess = immediate
			result := make(chan error, 1)
			go func() { result <- service.ProcessMessage(t.Context(), &zero, att) }()
			select {
			case err := <-result:
				require.NoError(t, err)
			case <-time.After(5 * time.Second):
				t.Fatal("relay waited for fork choice")
			}
			require.Equal(t, []*solid.SingleAttestation{att.SingleAttestation}, pqPool.Singles())

			ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
			defer cancel()
			require.ErrorIs(t, service.batchSignatureVerifier.FlushAttestations(ctx), context.DeadlineExceeded)
			release()
			require.NoError(t, service.batchSignatureVerifier.FlushAttestations(t.Context()))
			require.Equal(t, [][]uint64{{attester}}, votes.calls())
		})
	}
	t.Run("vote waits for a full queue after its context ends", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			service, _, votes := f.attestationService(t)
			service.ethClock = eth_clock.NewEthereumClock(uint64(time.Now().Unix())-2*f.cfg.SecondsPerSlot-1, common.Hash{}, f.cfg)
			verifier := service.batchSignatureVerifier
			for range cap(verifier.attestationCallbacks) {
				verifier.attestationCallbacks <- func() {}
			}
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			zero := uint64(0)
			att := newAttestation(f.sign(t, attester, message))
			att.ImmediateProcess = false
			result := make(chan error, 1)
			go func() { result <- service.ProcessMessage(ctx, &zero, att) }()
			synctest.Wait()
			require.True(t, service.validatorVotes.seen(attester, f.data.Target.Epoch))
			require.Empty(t, result)
			verifier.Start()
			require.NoError(t, <-result)
			require.NoError(t, verifier.FlushAttestations(t.Context()))
			require.Equal(t, [][]uint64{{attester}}, votes.calls())
		})
	})
	t.Run("shutdown releases a REST vote waiting for queue space", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			service, pqPool, votes := f.attestationService(t)
			service.ethClock = eth_clock.NewEthereumClock(uint64(time.Now().Unix())-2*f.cfg.SecondsPerSlot-1, common.Hash{}, f.cfg)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			verifier := NewBatchSignatureVerifier(ctx, nil)
			service.batchSignatureVerifier = verifier
			for range cap(verifier.attestationCallbacks) {
				verifier.attestationCallbacks <- func() {}
			}
			att := newAttestation(f.sign(t, attester, message))
			result := make(chan error, 1)
			go func() { result <- service.ProcessMessage(t.Context(), nil, att) }()
			synctest.Wait()
			require.Empty(t, result)
			cancel()
			require.ErrorIs(t, <-result, context.Canceled)
			require.Empty(t, pqPool.Singles())
			require.Empty(t, votes.calls())
		})
	})
	t.Run("vote that loses the claim does not count", func(t *testing.T) {
		service, pqPool, votes := f.attestationService(t)
		service.batchSignatureVerifier.Start()
		t.Cleanup(func() { f.fc.AncestorFn = nil })
		f.fc.AncestorFn = func(_ common.Hash, slot uint64) forkchoice.ForkChoiceNode {
			f.fc.AncestorFn = nil
			require.True(t, service.validatorVotes.claim(attester, f.data.Target.Epoch))
			return f.fc.Ancestors[slot]
		}
		zero := uint64(0)
		att := newAttestation(f.sign(t, attester, message))
		require.ErrorIs(t, service.ProcessMessage(t.Context(), &zero, att), ErrAttestationAlreadySeen)
		require.NoError(t, service.batchSignatureVerifier.FlushAttestations(t.Context()))
		require.Empty(t, pqPool.Singles())
		require.Empty(t, votes.calls())
	})
	t.Run("wrong subnet rejected at izar", func(t *testing.T) {
		service, _, _ := f.attestationService(t)
		wrongSubnet := uint64(1)
		att := newAttestation(f.sign(t, attester, message))
		err := service.ProcessMessage(t.Context(), &wrongSubnet, att)
		require.ErrorContains(t, err, "wrong subnet")
	})
	t.Run("slot mapping uses single subnet at izar", func(t *testing.T) {
		service, pqPool, _ := f.attestationService(t)
		// Slot 1 gives subnet 1 with 64 subnets; at Izar it must map to subnet 0.
		require.Equal(t, uint64(1), subnet)
		zero := uint64(0)
		att := newAttestation(f.sign(t, attester, message))
		require.NoError(t, service.ProcessMessage(t.Context(), &zero, att))
		require.Equal(t, []*solid.SingleAttestation{att.SingleAttestation}, pqPool.Singles())
	})
	t.Run("target epoch older than head previous epoch ignored unless the block failed validation", func(t *testing.T) {
		service, _, _ := f.attestationService(t)
		headCopy, err := f.headState.Copy()
		require.NoError(t, err)
		require.NoError(t, headCopy.SetSlot(2*f.cfg.SlotsPerEpoch))
		require.NoError(t, f.syncedData.OnHeadState(headCopy))
		// Clock at epoch 1 allows epoch 0 as previous epoch, while head is already at epoch 2.
		f.clock = eth_clock.NewEthereumClock(uint64(time.Now().Unix())-f.cfg.SlotsPerEpoch*f.cfg.SecondsPerSlot-1, common.Hash{}, f.cfg)
		service.ethClock = f.clock
		f.fc.TargetBeaconCommitteeFn = func(solid.Checkpoint, uint64, uint64, func() bool) ([]uint32, uint64, error) {
			t.Fatal("must not build target checkpoint state")
			return nil, 0, nil
		}
		att := newAttestation(f.sign(t, attester, message))
		zero := uint64(0)
		err = service.ProcessMessage(t.Context(), &zero, att)
		require.ErrorIs(t, err, ErrIgnore)
		require.ErrorContains(t, err, "older than head state's previous epoch")

		delete(f.fc.Headers, f.data.BeaconBlockRoot)
		f.fc.InvalidBlocks = map[common.Hash]struct{}{f.data.BeaconBlockRoot: {}}
		err = service.ProcessMessage(t.Context(), &zero, att)
		require.NotErrorIs(t, err, ErrIgnore)
		require.ErrorContains(t, err, "failed validation")
	})
}

// Validators do not aggregate from Izar, so an aggregate is rejected.
func TestAggregateAndProofServiceRejectsIzarAggregate(t *testing.T) {
	f := newPQGossipFixture(t)
	committeeBits := solid.NewBitVector(int(f.cfg.MaxCommitteesPerSlot))
	require.NoError(t, committeeBits.SetBitAt(0, true))
	message := &cltypes.AggregateAndProof{AggregatorIndex: f.committee[0], Aggregate: &solid.Attestation{
		Data:            f.data,
		CommitteeBits:   committeeBits,
		AggregationBits: solid.BitlistFromBytes([]byte{0b111}, int(f.cfg.MaxValidatorsPerCommittee*f.cfg.MaxCommitteesPerSlot)),
	}}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	opPool := pool.NewOperationsPool(f.cfg)
	service := NewAggregateAndProofService(ctx, f.syncedData, f.fc, f.clock, f.cfg, &clparams.NetworkConfig{}, opPool, false, NewBatchSignatureVerifier(ctx, nil), false)
	err := service.ProcessMessage(t.Context(), nil, &SignedAggregateAndProofForGossip{
		SignedAggregateAndProof: &cltypes.SignedAggregateAndProof{Message: message},
		ImmediateProcess:        true,
	})
	require.ErrorContains(t, err, "izar has no aggregates")
}
