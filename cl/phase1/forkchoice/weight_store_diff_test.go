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

package forkchoice

import (
	"bytes"
	"context"
	_ "embed"
	"slices"
	"testing"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/beacon/beacon_router_configuration"
	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/clparams/initial_state"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	das_mock "github.com/erigontech/erigon/cl/das/mock_services"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
	state2 "github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/public_keys_registry"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/cl/validator/validator_params"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
)

//go:embed test_data/anchor_state.ssz_snappy
var diffAnchorEnc []byte

//go:embed test_data/block_0x3af8b5b42ca135c75b32abb32b3d71badb73695d3dc638bacfb6c8b7bcbee1a9.ssz_snappy
var diffBlock3aEnc []byte

//go:embed test_data/block_0xc2788d6005ee2b92c3df2eff0aeab0374d155fa8ca1f874df305fa376ce334cf.ssz_snappy
var diffBlockc2Enc []byte

//go:embed test_data/block_0xd4503d46e43df56de4e19acb0f93b3b52087e422aace49a7c3816cf59bafb0ad.ssz_snappy
var diffBlockd4Enc []byte

//go:embed test_data/attestation_0xfb924d35b2888d9cd70e6879c1609e6cad7ea3b028a501967747d96e49068cb6.ssz_snappy
var diffAttEnc []byte

// buildExAnteStore reconstructs the ex-ante fork-choice scenario with an
// attestation processed. f.latestMessages is populated and the GLOAS weight
// tree can seed itself from that latest-message snapshot on first use.
func buildExAnteStore(tb testing.TB) *ForkChoiceStore {
	tb.Helper()
	store, bd4 := buildExAnteStorePendingLast(tb, nil)
	require.NoError(tb, store.OnBlock(context.Background(), bd4, false, true, false))
	store.SetSynced(true)
	s0, err := store.GetStateAtBlockRoot(store.ProposerBoostRoot())
	require.NoError(tb, err)
	require.NoError(tb, store.syncedDataManager.OnHeadState(s0))
	att := &solid.Attestation{}
	require.NoError(tb, utils.DecodeSSZSnappy(att, diffAttEnc, int(clparams.AltairVersion)))
	require.NoError(tb, store.OnAttestation(att, false, false))
	return store
}

// buildExAnteStorePendingLast builds the same scenario but stops before the last block,
// so a caller can drive that one itself through a supplied engine.
func buildExAnteStorePendingLast(tb testing.TB, engine execution_client.ExecutionEngine) (*ForkChoiceStore, *cltypes.SignedBeaconBlock) {
	tb.Helper()
	ctx := context.Background()
	store, b3a, bc2, bd4 := buildExAnteStoreBeforeBlocks(tb, engine, nil)
	store.OnTick(0)
	store.OnTick(12 * 1000)
	require.NoError(tb, store.OnBlock(ctx, b3a, false, true, false))
	store.OnTick(36 * 1000)
	require.NoError(tb, store.OnBlock(ctx, bc2, false, true, false))
	return store, bd4
}

func TestOnBlockUpdatesCustodyForAttachedValidatorWithoutFeeRecipient(t *testing.T) {
	store, block := buildExAnteStorePendingLast(t, nil)
	store.localValidators.AddAttachedValidator(0)
	_, found := store.localValidators.GetFeeRecipient(0)
	require.False(t, found)

	peerDas := das_mock.NewMockPeerDas(gomock.NewController(t))
	peerDas.EXPECT().UpdateValidatorsCustody(gomock.Any()).Times(1)
	store.peerDas = peerDas

	require.NoError(t, store.OnBlock(t.Context(), block, false, true, false))
}

func buildExAnteStoreBeforeBlocks(tb testing.TB, engine execution_client.ExecutionEngine, genesisTime *uint64) (*ForkChoiceStore, *cltypes.SignedBeaconBlock, *cltypes.SignedBeaconBlock, *cltypes.SignedBeaconBlock) {
	tb.Helper()
	cfg := &clparams.MainnetBeaconConfig
	sd := synced_data.NewSyncedDataManager(cfg, true)
	b3a := cltypes.NewSignedBeaconBlock(cfg, clparams.DenebVersion)
	bc2 := cltypes.NewSignedBeaconBlock(cfg, clparams.DenebVersion)
	bd4 := cltypes.NewSignedBeaconBlock(cfg, clparams.DenebVersion)
	require.NoError(tb, utils.DecodeSSZSnappy(b3a, diffBlock3aEnc, int(clparams.AltairVersion)))
	require.NoError(tb, utils.DecodeSSZSnappy(bc2, diffBlockc2Enc, int(clparams.AltairVersion)))
	require.NoError(tb, utils.DecodeSSZSnappy(bd4, diffBlockd4Enc, int(clparams.AltairVersion)))
	anchor := state2.New(cfg)
	require.NoError(tb, utils.DecodeSSZSnappy(anchor, diffAnchorEnc, int(clparams.AltairVersion)))
	if genesisTime != nil {
		anchor.SetGenesisTime(*genesisTime)
	}
	em := beaconevents.NewEventEmitter()
	gs, err := initial_state.GetGenesisState(tb.Context(), 1)
	require.NoError(tb, err)
	clk := eth_clock.NewEthereumClock(gs.GenesisTime(), gs.GenesisValidatorsRoot(), cfg)
	bs := blob_storage.NewBlobStore(mdbxtest.NewTestDB(tb, dbcfg.ChainDB), afero.NewMemMapFs())
	forkGraphDisk, err := fork_graph.NewForkGraphDisk(anchor, nil, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{})
	require.NoError(tb, err)
	store, err := NewForkChoiceStore(clk, anchor, engine, pool.NewOperationsPool(cfg),
		forkGraphDisk,
		em, sd, bs, public_keys_registry.NewInMemoryPublicKeysRegistry(), validator_params.NewValidatorParams(), false, nil)
	require.NoError(tb, err)
	return store, b3a, bc2, bd4
}

// TestGloasWeightTreeMatchesFullScan asserts the maintained delta tree returns
// the same attestation score and weight as the trusted full-scan weightStore.
func TestGloasWeightTreeMatchesFullScan(t *testing.T) {
	f := buildExAnteStore(t)

	justified := f.justifiedCheckpoint.Load().(solid.Checkpoint)
	cs, err := f.getCheckpointState(justified)
	require.NoError(t, err)
	require.NotNil(t, cs)

	// Mirror the production contract: getCheckpointState runs outside the lock,
	// the scoring pass (prepare + queries) holds f.mu.
	f.mu.Lock()
	defer f.mu.Unlock()

	full := newWeightStoreFromCheckpointState(f, cs)
	tree := f.gloasWeightTree.prepare(justified, cs)

	blocks := f.getFilteredBlockTree(justified.Root, justified, f.Slot())
	require.NotEmpty(t, blocks)

	sawNonZero := false
	for root := range blocks {
		node := ForkChoiceNode{Root: root, PayloadStatus: cltypes.PayloadStatusPending}
		wantScore := full.GetAttestationScore(node)
		wantWeight := full.GetWeight(node, f.Slot())
		require.Equalf(t, wantScore, tree.GetAttestationScore(node), "attestation score mismatch at %x", root)
		require.Equalf(t, wantWeight, tree.GetWeight(node, f.Slot()), "weight mismatch at %x", root)
		if wantWeight > 0 {
			sawNonZero = true
		}
	}
	require.True(t, sawNonZero, "differential check is vacuous: no node carried weight")
}

// TestGloasWeightTreeDeltaMatchesFullScan drives vote reassignments through
// the production dirty-validator path, then asserts the delta tree still
// matches the full-scan oracle under each payload-status view.
func TestGloasWeightTreeDeltaMatchesFullScan(t *testing.T) {
	f := buildExAnteStore(t)
	justified := f.justifiedCheckpoint.Load().(solid.Checkpoint)
	cs, err := f.getCheckpointState(justified)
	require.NoError(t, err)
	require.NotNil(t, cs)

	f.mu.Lock()
	defer f.mu.Unlock()

	full := newWeightStoreFromCheckpointState(f, cs)
	f.gloasWeightTree.prepare(justified, cs)

	voters := make([]uint64, 0)
	for i := 0; i < f.latestMessages.latestMessagesCount(); i++ {
		if msg, has := f.latestMessages.get(i); has && msg != (LatestMessage{}) {
			voters = append(voters, uint64(i))
		}
	}
	require.GreaterOrEqual(t, len(voters), 2, "fixture must seed multiple voters to exercise reassignment")

	blocks := f.getFilteredBlockTree(justified.Root, justified, f.Slot())
	roots := make([]common.Hash, 0, len(blocks))
	for r := range blocks {
		roots = append(roots, r)
	}
	require.GreaterOrEqual(t, len(roots), 2)
	slices.SortFunc(roots, func(a, b common.Hash) int { return bytes.Compare(a[:], b[:]) })

	for n, vi := range voters {
		target := roots[n%len(roots)]
		hdr, ok := f.forkGraph.GetHeader(target)
		require.True(t, ok)
		f.setLatestMessage(vi, LatestMessage{
			Root:           target,
			Slot:           hdr.Slot + 1,
			PayloadPresent: n%2 == 0,
		})
	}
	tree := f.gloasWeightTree.prepare(justified, cs)

	sawNonZero := false
	for _, root := range roots {
		for _, ps := range []cltypes.PayloadStatus{
			cltypes.PayloadStatusPending,
			cltypes.PayloadStatusEmpty,
			cltypes.PayloadStatusFull,
		} {
			node := ForkChoiceNode{Root: root, PayloadStatus: ps}
			want := full.GetAttestationScore(node)
			require.Equalf(t, want, tree.GetAttestationScore(node),
				"attestation score mismatch at %x (payload status %d)", root, ps)
			require.Equalf(t, full.GetWeight(node, f.Slot()), tree.GetWeight(node, f.Slot()),
				"weight mismatch at %x (payload status %d)", root, ps)
			if want > 0 {
				sawNonZero = true
			}
		}
	}
	require.True(t, sawNonZero, "differential check is vacuous: no node carried weight")
}

func TestComputeHeadGloasUsesCheckpointMatchingState(t *testing.T) {
	f := buildExAnteStore(t)
	justified := f.justifiedCheckpoint.Load().(solid.Checkpoint)
	cs, err := f.getCheckpointState(justified)
	require.NoError(t, err)
	require.NotNil(t, cs)

	f.mu.Lock()
	defer f.mu.Unlock()
	expected, _, err := f.computeHeadGloasWithAnchorFallback(justified, cs, f.Slot())
	require.NoError(t, err)

	_, newRoot := decodeDiffBlock(t, diffBlockc2Enc)
	require.NotEqual(t, justified.Root, newRoot)
	f.justifiedCheckpoint.Store(solid.Checkpoint{Epoch: justified.Epoch + 1, Root: newRoot})

	got, _, err := f.computeHeadGloasWithAnchorFallback(justified, cs, f.Slot())
	require.NoError(t, err)
	require.Equal(t, expected, got)
}
