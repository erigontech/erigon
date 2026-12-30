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

package forkchoice_test

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/beacon/beacon_router_configuration"
	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/clparams/initial_state"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/public_keys_registry"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/cl/validator/validator_params"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/execution/execmodule/chainreader"
)

func TestOnBlockHashMismatchPreservesVerifiedPayload(t *testing.T) {
	for _, tc := range []struct {
		name string
		load func() ([]*cltypes.SignedBeaconBlock, *state.CachingBeaconState, *state.CachingBeaconState)
	}{
		{name: "bellatrix", load: tests.GetBellatrixRandom},
		{name: "capella", load: tests.GetCapellaRandom},
		{name: "electra", load: tests.GetElectraRandom},
	} {
		t.Run(tc.name, func(t *testing.T) {
			blocks, anchorState, _ := tc.load()
			block := blocks[0]
			blockRoot, err := block.Block.HashSSZ()
			require.NoError(t, err)
			executionHash := block.Block.Body.ExecutionPayload.BlockHash
			encoded, err := block.EncodeSSZ(nil)
			require.NoError(t, err)
			invalid := cltypes.NewSignedBeaconBlock(anchorState.BeaconConfig(), block.Version())
			require.NoError(t, invalid.DecodeSSZ(encoded, int(block.Version())))
			invalid.Block.Body.ExecutionPayload.GasUsed++
			if block.Version() >= clparams.DenebVersion {
				invalid.Block.Body.ExecutionPayload.Transactions = solid.NewTransactionsSSZFromTransactions(nil)
				invalid.Block.Body.ExecutionPayload.BlobGasUsed = 0
				invalid.Block.Body.BlobKzgCommitments = solid.NewStaticListSSZ[*cltypes.KZGCommitment](cltypes.MaxBlobsCommittmentsPerBlock, 48)
			}
			invalidRoot, err := invalid.Block.HashSSZ()
			require.NoError(t, err)
			require.NotEqual(t, blockRoot, invalidRoot)
			engine, err := execution_client.NewExecutionClientDirect(chainreader.ChainReaderWriterEth1{}, nil)
			require.NoError(t, err)
			mockEngine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
			mockEngine.EXPECT().NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(engine.NewPayload)
			store := newBellatrixForkChoiceStore(t, anchorState, mockEngine)
			store.OnTick((anchorState.GenesisTime() + block.Block.Slot*anchorState.BeaconConfig().SecondsPerSlot) * 1000)
			require.NoError(t, store.OnBlock(t.Context(), block, false, true, false))
			store.MarkPayloadVerified(blockRoot, executionHash)
			status, ok := store.GetRecentExecutionPayloadStatus(executionHash)
			require.True(t, ok)
			require.Equal(t, execution_client.PayloadStatus(execution_client.PayloadStatusValidated), status)

			err = store.OnBlock(t.Context(), invalid, true, true, false)
			require.ErrorContains(t, err, "OnBlock: invalid execution payload hash")
			require.ErrorIs(t, err, forkchoice.ErrBlockInvalid)

			status, ok = store.GetRecentExecutionPayloadStatus(executionHash)
			require.True(t, ok)
			require.Equal(t, execution_client.PayloadStatus(execution_client.PayloadStatusValidated), status)

			var requestsHash common.Hash
			if block.Version() >= clparams.ElectraVersion {
				requestsHash = cltypes.ComputeExecutionRequestHash(invalid.Block.Body.GetExecutionRequestsList())
			}
			invalid.Block.Body.ExecutionPayload.BlockHash, err = invalid.Block.Body.ExecutionPayload.ComputeBlockHash(&invalid.Block.ParentRoot, requestsHash, nil)
			require.NoError(t, err)
			mockEngine.EXPECT().NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(execution_client.PayloadStatusInvalidated, nil)
			require.ErrorContains(t, store.OnBlock(t.Context(), invalid, true, true, false), "execution payload is invalid")
			err = store.OnBlock(t.Context(), invalid, true, true, false)
			require.ErrorContains(t, err, "block is invalid")
			require.ErrorIs(t, err, forkchoice.ErrBlockInvalid)
		})
	}
}

func TestInlinePayloadReusesValidVerdictOnlyForMatchingHash(t *testing.T) {
	for _, late := range []bool{false, true} {
		t.Run(fmt.Sprintf("late=%t", late), func(t *testing.T) {
			blocks, anchor, _ := tests.GetBellatrixRandom()
			block := blocks[0]
			payload := block.Block.Body.ExecutionPayload
			hash, err := payload.ComputeBlockHash(&block.Block.ParentRoot, common.Hash{}, nil)
			require.NoError(t, err)
			payload.BlockHash = hash
			encoded, err := block.EncodeSSZ(nil)
			require.NoError(t, err)
			cfg := anchor.BeaconConfig()
			store := newBellatrixForkChoiceStore(t, anchor, nil)
			store.OnTick((anchor.GenesisTime() + block.Block.Slot*cfg.SecondsPerSlot) * 1000)
			importBlock := func(graffiti, recipient byte) common.Hash {
				t.Helper()
				b := cltypes.NewSignedBeaconBlock(cfg, block.Version())
				require.NoError(t, b.DecodeSSZ(encoded, int(block.Version())))
				b.Block.Body.Graffiti[0] ^= graffiti
				b.Block.Body.ExecutionPayload.FeeRecipient[0] ^= recipient
				post, err := anchor.Copy()
				require.NoError(t, err)
				require.NoError(t, transition.TransitionState(post, b, nil, false))
				b.Block.StateRoot, err = post.HashSSZ()
				require.NoError(t, err)
				domain, err := post.GetDomain(cfg.DomainBeaconProposer, state.Epoch(post))
				require.NoError(t, err)
				signingRoot, err := fork.ComputeSigningRoot(b.Block, domain)
				require.NoError(t, err)
				copy(b.Signature[:], sign(t, b.Block.ProposerIndex, signingRoot[:]))
				root, err := b.Block.HashSSZ()
				require.NoError(t, err)
				require.NoError(t, store.OnBlock(t.Context(), b, false, true, false))
				_, retained := store.GetBlock(root)
				require.True(t, retained)
				return root
			}
			original := importBlock(0, 0)
			uncached := importBlock(1, 1)
			if !late {
				store.MarkPayloadVerified(original, hash)
			}
			twin := importBlock(1, 0)
			changed := importBlock(0, 1)
			require.NotEqual(t, original, twin)
			require.NotEqual(t, original, changed)
			if late {
				require.True(t, store.IsRootOptimistic(twin))
				require.True(t, store.IsRootOptimistic(changed))
				store.MarkPayloadVerified(original, hash)
			}
			status, _ := store.GetRecentExecutionPayloadStatusByRoot(changed)
			require.EqualValues(t, execution_client.PayloadStatusNone, status)
			require.False(t, store.IsRootOptimistic(original))
			require.False(t, store.IsRootOptimistic(twin))
			require.True(t, store.IsRootOptimistic(changed))
			for _, tc := range []struct {
				name string
				root common.Hash
			}{
				{"cached", changed},
				{"uncached", uncached},
			} {
				t.Run(tc.name, func(t *testing.T) {
					store.OnHeadPayloadValidated(tc.root, hash)
					require.True(t, store.IsRootOptimistic(tc.root))
					status, _ := store.GetRecentExecutionPayloadStatusByRoot(tc.root)
					require.EqualValues(t, execution_client.PayloadStatusNone, status)
				})
			}
			for _, root := range []common.Hash{original, twin} {
				store.OnHeadPayloadValidated(root, hash)
				require.False(t, store.IsRootOptimistic(root))
				status, _ := store.GetRecentExecutionPayloadStatusByRoot(root)
				require.EqualValues(t, execution_client.PayloadStatusValidated, status)
			}
		})
	}
}

func TestOnBlockSeedsEpochBoundaryCopyWithRescannedTotal(t *testing.T) {
	blocks, anchor, post := tests.GetCapellaRandom()
	anchorTotal := anchor.GetTotalActiveBalance()
	store := newBellatrixForkChoiceStore(t, anchor, nil)

	for i, block := range blocks {
		store.OnTick((anchor.GenesisTime() + block.Block.Slot*anchor.BeaconConfig().SecondsPerSlot) * 1000)
		require.NoError(t, store.OnBlock(t.Context(), block, false, false, false))
		root, err := block.Block.HashSSZ()
		require.NoError(t, err)
		copied, err := store.GetStateAtBlockRoot(root)
		require.NoError(t, err)
		rescanned, err := copied.Copy()
		require.NoError(t, err)
		recorded, ok := store.TotalActiveBalance(root)
		require.True(t, ok)

		require.Equal(t, rescanned.GetTotalActiveBalance(), recorded)
		require.Equal(t, rescanned.GetTotalActiveBalance(), copied.GetTotalActiveBalance())
		require.Equal(t, rescanned.BaseRewardPerIncrement(), copied.BaseRewardPerIncrement())

		if i == len(blocks)-1 {
			require.Equal(t, post.GetTotalActiveBalance(), rescanned.GetTotalActiveBalance())
			require.NotEqual(t, anchorTotal, rescanned.GetTotalActiveBalance())
		}
	}
}

func TestOnBlockDoesNotCacheValidatedPayloadWhenEngineReturnsError(t *testing.T) {
	blocks, anchorState, _ := tests.GetBellatrixRandom()
	block := blocks[0]
	blockRoot, err := block.Block.HashSSZ()
	require.NoError(t, err)

	ctrl := gomock.NewController(t)
	engine := execution_client.NewMockExecutionEngine(ctrl)
	injected := errors.New("injected validation error")
	engine.EXPECT().
		NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(execution_client.PayloadStatusValidated, injected)
	store := newBellatrixForkChoiceStore(t, anchorState, engine)

	err = store.OnBlock(context.Background(), block, true, true, false)

	require.ErrorIs(t, err, injected)
	require.False(t, store.IsPayloadVerified(blockRoot))
}

func TestOnBlockRejectsKnownInvalidPayloadWithoutRepeatingEngineCall(t *testing.T) {
	blocks, anchorState, _ := tests.GetBellatrixRandom()
	block := blocks[0]
	ctrl := gomock.NewController(t)
	engine := execution_client.NewMockExecutionEngine(ctrl)
	engine.EXPECT().
		NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(execution_client.PayloadStatusInvalidated, errors.New("injected invalid payload"))
	store := newBellatrixForkChoiceStore(t, anchorState, engine)

	require.Error(t, store.OnBlock(context.Background(), block, true, true, false))
	require.Error(t, store.OnBlock(context.Background(), block, true, true, false))
}

func TestOnBlockKnownInvalidRetryClearsOptimisticCandidate(t *testing.T) {
	blocks, anchorState, _ := tests.GetBellatrixRandom()
	block := blocks[0]
	blockRoot, err := block.Block.HashSSZ()
	require.NoError(t, err)
	executionHash := block.Block.Body.ExecutionPayload.BlockHash
	ctrl := gomock.NewController(t)
	engine := execution_client.NewMockExecutionEngine(ctrl)
	engine.EXPECT().
		NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(execution_client.PayloadStatusNotValidated, nil)
	store := newBellatrixForkChoiceStore(t, anchorState, engine)

	require.NoError(t, store.OnBlock(context.Background(), block, true, true, false))
	require.True(t, store.IsRootOptimistic(blockRoot))
	store.MarkPayloadInvalid(blockRoot, executionHash)
	require.Error(t, store.OnBlock(context.Background(), block, true, true, false))
	require.False(t, store.IsRootOptimistic(blockRoot))
}

func TestOnBlockInvalidPayloadWithLatestValidHashRevertsHeadToValidBranch(t *testing.T) {
	blocks, anchorState, _ := tests.GetBellatrixRandom()
	roots := make([]common.Hash, 4)
	for i := range roots {
		root, err := blocks[i].Block.HashSSZ()
		require.NoError(t, err)
		roots[i] = root
	}
	invalidResponse := &execution_client.InvalidPayloadError{
		LatestValidHash: blocks[0].Block.Body.ExecutionPayload.BlockHash,
		Err:             errors.New("injected invalid payload"),
	}
	engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
	gomock.InOrder(
		engine.EXPECT().NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(execution_client.PayloadStatusValidated, nil),
		engine.EXPECT().NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(execution_client.PayloadStatusNotValidated, nil),
		engine.EXPECT().NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(execution_client.PayloadStatusNotValidated, nil),
		engine.EXPECT().NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(execution_client.PayloadStatusInvalidated, invalidResponse),
	)
	store := newUntickedBellatrixForkChoiceStore(t, anchorState, engine)

	for i, block := range blocks[:3] {
		store.OnTick((anchorState.GenesisTime() + block.Block.Slot*anchorState.BeaconConfig().SecondsPerSlot) * 1000)
		require.NoError(t, store.OnBlock(t.Context(), block, true, true, false), i)
	}
	head, _, err := store.GetHead(nil)
	require.NoError(t, err)
	require.Equal(t, roots[2], head)

	store.OnTick((anchorState.GenesisTime() + blocks[3].Block.Slot*anchorState.BeaconConfig().SecondsPerSlot) * 1000)
	require.ErrorIs(t, store.OnBlock(t.Context(), blocks[3], true, true, false), forkchoice.ErrBlockInvalid)

	head, _, err = store.GetHead(nil)
	require.NoError(t, err)
	require.Equal(t, roots[0], head)
	require.False(t, store.IsRootOptimistic(roots[1]))
	require.False(t, store.IsRootOptimistic(roots[2]))
}

func newBellatrixForkChoiceStore(t *testing.T, anchorState *state.CachingBeaconState, engine execution_client.ExecutionEngine) *forkchoice.ForkChoiceStore {
	t.Helper()
	store := newUntickedBellatrixForkChoiceStore(t, anchorState, engine)
	store.OnTick(2000 * 1000)
	return store
}

func newUntickedBellatrixForkChoiceStore(t *testing.T, anchorState *state.CachingBeaconState, engine execution_client.ExecutionEngine) *forkchoice.ForkChoiceStore {
	t.Helper()
	return newUntickedForkChoiceStoreWithSyncedData(t, anchorState, engine, synced_data.NewSyncedDataManager(&clparams.MainnetBeaconConfig, true))
}

func newUntickedForkChoiceStoreWithSyncedData(t *testing.T, anchorState *state.CachingBeaconState, engine execution_client.ExecutionEngine, syncedData *synced_data.SyncedDataManager) *forkchoice.ForkChoiceStore {
	t.Helper()
	genesisState, err := initial_state.GetGenesisState(t.Context(), 1)
	require.NoError(t, err)
	ethClock := eth_clock.NewEthereumClock(genesisState.GenesisTime(), genesisState.GenesisValidatorsRoot(), &clparams.MainnetBeaconConfig)
	forkGraphDisk, err := fork_graph.NewForkGraphDisk(anchorState, nil, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{Beacon: true})
	require.NoError(t, err)
	store, err := forkchoice.NewForkChoiceStore(
		ethClock,
		anchorState,
		engine,
		pool.NewOperationsPool(&clparams.MainnetBeaconConfig),
		forkGraphDisk,
		beaconevents.NewEventEmitter(),
		syncedData,
		blob_storage.NewBlobStore(mdbxtest.NewTestDB(t, dbcfg.ChainDB), afero.NewMemMapFs()),
		public_keys_registry.NewInMemoryPublicKeysRegistry(),
		validator_params.NewValidatorParams(),
		false,
		nil,
	)
	require.NoError(t, err)
	return store
}

//go:embed test_data/anchor_state.ssz_snappy
var anchorStateEncoded []byte

//go:embed test_data/block_0x3af8b5b42ca135c75b32abb32b3d71badb73695d3dc638bacfb6c8b7bcbee1a9.ssz_snappy
var block3aEncoded []byte

//go:embed test_data/block_0xc2788d6005ee2b92c3df2eff0aeab0374d155fa8ca1f874df305fa376ce334cf.ssz_snappy
var blockc2Encoded []byte

//go:embed test_data/block_0xd4503d46e43df56de4e19acb0f93b3b52087e422aace49a7c3816cf59bafb0ad.ssz_snappy
var blockd4Encoded []byte

//go:embed test_data/attestation_0xfb924d35b2888d9cd70e6879c1609e6cad7ea3b028a501967747d96e49068cb6.ssz_snappy
var attestationEncoded []byte

// this is consensus spec test altair/forkchoice/ex_ante/ex_ante_attestations_is_greater_than_proposer_boost_with_boost
func TestForkChoiceBasic(t *testing.T) {
	ctx := context.Background()
	expectedCheckpoint := &solid.Checkpoint{
		Root:  common.HexToHash("0x564d76d91f66c1fb2977484a6184efda2e1c26dd01992e048353230e10f83201"),
		Epoch: 0,
	}
	sd := synced_data.NewSyncedDataManager(&clparams.MainnetBeaconConfig, true)
	// Decode test blocks
	block0x3a, block0xc2, block0xd4 := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.DenebVersion),
		cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.DenebVersion),
		cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.DenebVersion)
	require.NoError(t, utils.DecodeSSZSnappy(block0x3a, block3aEncoded, int(clparams.AltairVersion)))
	require.NoError(t, utils.DecodeSSZSnappy(block0xc2, blockc2Encoded, int(clparams.AltairVersion)))
	require.NoError(t, utils.DecodeSSZSnappy(block0xd4, blockd4Encoded, int(clparams.AltairVersion)))
	// decode test attestation
	testAttestation := &solid.Attestation{}
	require.NoError(t, utils.DecodeSSZSnappy(testAttestation, attestationEncoded, int(clparams.AltairVersion)))
	// Initialize forkchoice store
	anchorState := state.New(&clparams.MainnetBeaconConfig)
	require.NoError(t, utils.DecodeSSZSnappy(anchorState, anchorStateEncoded, int(clparams.AltairVersion)))
	pool := pool.NewOperationsPool(&clparams.MainnetBeaconConfig)
	emitters := beaconevents.NewEventEmitter()

	// Create required components
	genesisState, err := initial_state.GetGenesisState(t.Context(), 1) // Mainnet
	require.NoError(t, err)
	ethClock := eth_clock.NewEthereumClock(genesisState.GenesisTime(), genesisState.GenesisValidatorsRoot(), &clparams.MainnetBeaconConfig)
	blobStorage := blob_storage.NewBlobStore(mdbxtest.NewTestDB(t, dbcfg.ChainDB), afero.NewMemMapFs())
	localValidators := validator_params.NewValidatorParams()

	forkGraphDisk, err := fork_graph.NewForkGraphDisk(anchorState, nil, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{})
	require.NoError(t, err)
	store, err := forkchoice.NewForkChoiceStore(
		ethClock,
		anchorState,
		nil, // execution engine
		pool,
		forkGraphDisk,
		emitters,
		sd,
		blobStorage,
		public_keys_registry.NewInMemoryPublicKeysRegistry(),
		localValidators,
		false, // probabilisticHeadGetter
		nil,   // db: no KV persistence in tests
	)
	require.NoError(t, err)
	// first steps
	store.OnTick(0)
	store.OnTick(12 * 1000)
	blockRoot, err := block0x3a.Block.HashSSZ()
	require.NoError(t, err)
	require.NoError(t, store.ValidateBlockForPublishing(block0x3a, false))
	_, insertedByPreflight := store.GetHeader(blockRoot)
	require.False(t, insertedByPreflight)
	block0x3a.Block.StateRoot[0] ^= 1
	require.ErrorIs(t, store.ValidateBlockForPublishing(block0x3a, false), forkchoice.ErrBlockInvalid)
	block0x3a.Block.StateRoot[0] ^= 1
	require.NoError(t, store.OnBlock(ctx, block0x3a, false, true, false))
	// Check if we get correct status (1)
	require.Equal(t, uint64(12), store.Time())
	require.Equal(t, store.ProposerBoostRoot(), common.HexToHash("0xc9bd7bcb6dfa49dc4e5a67ca75e89062c36b5c300bc25a1b31db4e1a89306071"))
	require.Equal(t, *expectedCheckpoint, store.JustifiedCheckpoint())
	require.Equal(t, *expectedCheckpoint, store.FinalizedCheckpoint())
	headRoot, headSlot, err := store.GetHead(nil)
	require.NoError(t, err)
	require.Equal(t, headRoot, common.HexToHash("0xc9bd7bcb6dfa49dc4e5a67ca75e89062c36b5c300bc25a1b31db4e1a89306071"))
	require.Equal(t, uint64(1), headSlot)
	selectedRoot, selectedSlot, ok := sd.SelectedHead()
	require.True(t, ok)
	require.Equal(t, headRoot, selectedRoot)
	require.Equal(t, headSlot, selectedSlot)
	// process another tick and another block
	store.OnTick(36 * 1000)
	require.NoError(t, store.OnBlock(ctx, block0xc2, false, true, false))
	// Check if we get correct status (2)
	require.Equal(t, uint64(36), store.Time())
	require.Equal(t, store.ProposerBoostRoot(), common.HexToHash("0x744cc484f6503462f0f3a5981d956bf4fcb3e57ab8687ed006467e05049ee033"))
	require.Equal(t, *expectedCheckpoint, store.JustifiedCheckpoint())
	require.Equal(t, *expectedCheckpoint, store.FinalizedCheckpoint())
	headRoot, headSlot, err = store.GetHead(nil)
	require.NoError(t, err)
	require.Equal(t, uint64(3), headSlot)
	require.Equal(t, headRoot, common.HexToHash("0x744cc484f6503462f0f3a5981d956bf4fcb3e57ab8687ed006467e05049ee033"))
	selectedRoot, selectedSlot, ok = sd.SelectedHead()
	require.True(t, ok)
	require.Equal(t, headRoot, selectedRoot)
	require.Equal(t, headSlot, selectedSlot)
	// last block
	require.NoError(t, store.OnBlock(ctx, block0xd4, false, true, false))
	require.Equal(t, uint64(36), store.Time())
	require.Equal(t, store.ProposerBoostRoot(), common.HexToHash("0x744cc484f6503462f0f3a5981d956bf4fcb3e57ab8687ed006467e05049ee033"))
	require.Equal(t, *expectedCheckpoint, store.JustifiedCheckpoint())
	require.Equal(t, *expectedCheckpoint, store.FinalizedCheckpoint())
	headRoot, headSlot, err = store.GetHead(nil)
	require.NoError(t, err)
	require.Equal(t, uint64(3), headSlot)
	require.Equal(t, headRoot, common.HexToHash("0x744cc484f6503462f0f3a5981d956bf4fcb3e57ab8687ed006467e05049ee033"))
	// lastly do attestation
	require.NoError(t, store.OnAttestation(testAttestation, false, false))
	bs, err := store.GetStateAtBlockRoot(headRoot)
	require.NoError(t, err)
	require.NoError(t, sd.OnHeadState(bs))
}

func TestCurrentStateReadersDoNotShareStateWithBlockImport(t *testing.T) {
	ctx := context.Background()
	blockA := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.DenebVersion)
	blockB := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.DenebVersion)
	require.NoError(t, utils.DecodeSSZSnappy(blockA, block3aEncoded, int(clparams.AltairVersion)))
	require.NoError(t, utils.DecodeSSZSnappy(blockB, blockc2Encoded, int(clparams.AltairVersion)))
	anchorState := state.New(&clparams.MainnetBeaconConfig)
	require.NoError(t, utils.DecodeSSZSnappy(anchorState, anchorStateEncoded, int(clparams.AltairVersion)))
	sd := synced_data.NewSyncedDataManager(&clparams.MainnetBeaconConfig, true)
	graph, err := fork_graph.NewForkGraphDisk(anchorState, nil, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{})
	require.NoError(t, err)
	genesisState, err := initial_state.GetGenesisState(t.Context(), 1)
	require.NoError(t, err)
	store, err := forkchoice.NewForkChoiceStore(
		eth_clock.NewEthereumClock(genesisState.GenesisTime(), genesisState.GenesisValidatorsRoot(), &clparams.MainnetBeaconConfig),
		anchorState,
		nil,
		pool.NewOperationsPool(&clparams.MainnetBeaconConfig),
		graph,
		beaconevents.NewEventEmitter(),
		sd,
		blob_storage.NewBlobStore(mdbxtest.NewTestDB(t, dbcfg.ChainDB), afero.NewMemMapFs()),
		public_keys_registry.NewInMemoryPublicKeysRegistry(),
		validator_params.NewValidatorParams(),
		false,
		nil,
	)
	require.NoError(t, err)
	store.OnTick(12 * 1000)
	require.NoError(t, store.OnBlock(ctx, blockA, false, true, false))
	rootA, err := blockA.Block.HashSSZ()
	require.NoError(t, err)

	first, err := store.GetStateAtBlockRoot(rootA)
	require.NoError(t, err)
	second, err := store.GetStateAtBlockRoot(rootA)
	require.NoError(t, err)
	require.NotSame(t, first, second)

	stop := make(chan struct{})
	started := make(chan struct{}, 8)
	errs := make(chan error, 8)
	var readers sync.WaitGroup
	for range 8 {
		readers.Go(func() {
			started <- struct{}{}
			for {
				select {
				case <-stop:
					errs <- nil
					return
				default:
				}
				readState, readErr := store.GetStateAtBlockRoot(rootA)
				if readErr == nil {
					readErr = assertStateRootRoundTrip(readState, blockA.Block.StateRoot)
				}
				if readErr != nil {
					errs <- readErr
					return
				}
			}
		})
	}
	for range 8 {
		<-started
	}

	writerDone := make(chan error, 1)
	go func() {
		store.OnTick(36 * 1000)
		writerDone <- store.OnBlock(ctx, blockB, false, true, false)
	}()
	select {
	case err := <-writerDone:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("block import timed out")
	}
	close(stop)
	readers.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}

	rootB, err := blockB.Block.HashSSZ()
	require.NoError(t, err)
	postB, err := store.GetStateAtBlockRoot(rootB)
	require.NoError(t, err)
	require.NoError(t, assertStateRootRoundTrip(postB, blockB.Block.StateRoot))
}

func assertStateRootRoundTrip(source *state.CachingBeaconState, want common.Hash) error {
	if source == nil {
		return errors.New("state is nil")
	}
	cachedRoot, err := source.HashSSZ()
	if err != nil {
		return err
	}
	if cachedRoot != want {
		return fmt.Errorf("cached state root %x, want %x", cachedRoot, want)
	}
	encoded, err := source.EncodeSSZ(nil)
	if err != nil {
		return err
	}
	decoded := state.New(source.BeaconConfig())
	if err := decoded.DecodeSSZ(encoded, int(source.Version())); err != nil {
		return err
	}
	freshRoot, err := decoded.HashSSZ()
	if err != nil {
		return err
	}
	if freshRoot != want {
		return fmt.Errorf("fresh state root %x, want %x", freshRoot, want)
	}
	copyState, err := source.Copy()
	if err != nil {
		return err
	}
	copyRoot, err := copyState.HashSSZ()
	if err != nil {
		return err
	}
	if copyRoot != want {
		return fmt.Errorf("copied state root %x, want %x", copyRoot, want)
	}
	return nil
}

func TestForkChoiceChainBellatrix(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	ctx := context.Background()
	blocks, anchorState, _ := tests.GetBellatrixRandom()
	cfg := clparams.MainnetBeaconConfig

	intermediaryState, err := anchorState.Copy()
	require.NoError(t, err)

	intermediaryBlockRoot := blocks[0].Block.ParentRoot
	for i := range 35 {
		require.NoError(t, transition.TransitionState(intermediaryState, blocks[i], nil, false))
		intermediaryBlockRoot, err = blocks[i].Block.HashSSZ()
		require.NoError(t, err)
	}
	// Initialize forkchoice store
	pool := pool.NewOperationsPool(&clparams.MainnetBeaconConfig)
	emitters := beaconevents.NewEventEmitter()
	sd := synced_data.NewSyncedDataManager(&clparams.MainnetBeaconConfig, true)

	// Create required components
	genesisState, err := initial_state.GetGenesisState(t.Context(), 1) // Mainnet
	require.NoError(t, err)
	ethClock := eth_clock.NewEthereumClock(genesisState.GenesisTime(), genesisState.GenesisValidatorsRoot(), &clparams.MainnetBeaconConfig)
	blobStorage := blob_storage.NewBlobStore(mdbxtest.NewTestDB(t, dbcfg.ChainDB), afero.NewMemMapFs())
	localValidators := validator_params.NewValidatorParams()

	forkGraphDisk, err := fork_graph.NewForkGraphDisk(anchorState, nil, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{
		Beacon: true,
	})
	require.NoError(t, err)
	store, err := forkchoice.NewForkChoiceStore(
		ethClock,
		anchorState,
		nil, // execution engine
		pool,
		forkGraphDisk,
		emitters,
		sd,
		blobStorage,
		public_keys_registry.NewInMemoryPublicKeysRegistry(),
		localValidators,
		false, // probabilisticHeadGetter
		nil,   // db: no KV persistence in tests
	)
	store.OnTick(2000 * 1000)
	require.NoError(t, err)
	for _, block := range blocks {
		require.NoError(t, store.OnBlock(ctx, block, false, true, false))
	}
	root1, err := blocks[20].Block.HashSSZ()
	require.NoError(t, err)

	rewards, ok := store.BlockRewards(common.Hash(root1))
	require.True(t, ok)
	require.Equal(t, uint64(0x511ad), rewards.Attestations)
	// test randao mix
	mixes := solid.NewHashVector(int(clparams.MainnetBeaconConfig.EpochsPerHistoricalVector))
	require.True(t, store.RandaoMixes(intermediaryBlockRoot, mixes))
	for i := 0; i < mixes.Length(); i++ {
		require.Equal(t, mixes.Get(i), intermediaryState.RandaoMixes().Get(i), "mixes mismatch at index %d, have: %x, expected: %x", i, mixes.Get(i), intermediaryState.RandaoMixes().Get(i))
	}
	currentIntermediarySyncCommittee, nextIntermediarySyncCommittee, ok := store.GetSyncCommittees(cfg.SyncCommitteePeriod(store.HighestSeen()))
	require.True(t, ok)

	require.Equal(t, intermediaryState.CurrentSyncCommittee(), currentIntermediarySyncCommittee)
	require.Equal(t, intermediaryState.NextSyncCommittee(), nextIntermediarySyncCommittee)

	bs, has := store.GetLightClientBootstrap(intermediaryBlockRoot)
	require.True(t, has)
	bsRoot, err := bs.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, common.Hash(bsRoot), common.HexToHash("0x58a3f366bcefe6c30fb3a6506bed726f9a51bb272c77a8a3ed88c34435d44cb7"))
}

func TestOnBlockWithoutFullValidationRejectsBadSlashingSignature(t *testing.T) {
	blocks, pre, _ := tests.GetPhase0Random()
	block := blocks[0]
	require.Positive(t, block.Block.Body.ProposerSlashings.Len())
	block.Block.Body.ProposerSlashings.Get(0).Header1.Signature = common.Bytes96(bls.InfiniteSignature)
	store := newBellatrixForkChoiceStore(t, pre, nil)
	store.OnTick((pre.GenesisTime() + block.Block.Slot*pre.BeaconConfig().SecondsPerSlot) * 1000)
	err := store.OnBlock(t.Context(), block, false, false, false)
	require.Error(t, err, "OnBlock imported a new block with an invalid proposer-slashing signature")
	require.ErrorContains(t, err, "signature")
	require.Equal(t, store.AnchorSlot(), store.HighestSeen())
	require.Equal(t, store.AnchorRoot(), store.HighestSeenRoot())
}

// A VALID forkchoice update for an optimistic head means the EL validated the head and its ancestors.
func TestHeadPayloadValidatedClearsOptimisticHeadAndAncestors(t *testing.T) {
	blocks, anchorState, _ := tests.GetBellatrixRandom()
	roots := make([]common.Hash, 3)
	for i := range roots {
		root, err := blocks[i].Block.HashSSZ()
		require.NoError(t, err)
		roots[i] = root
	}
	newStore := func(t *testing.T, statuses ...execution_client.PayloadStatus) (*forkchoice.ForkChoiceStore, *execution_client.MockExecutionEngine) {
		engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
		calls := make([]any, len(statuses))
		for i, status := range statuses {
			calls[i] = engine.EXPECT().NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(status, nil)
		}
		gomock.InOrder(calls...)
		store := newBellatrixForkChoiceStore(t, anchorState, engine)
		for i, block := range blocks[:len(statuses)] {
			require.NoError(t, store.OnBlock(t.Context(), block, true, true, false), i)
		}
		return store, engine
	}
	optimisticHead := []execution_client.PayloadStatus{execution_client.PayloadStatusValidated, execution_client.PayloadStatusNotValidated, execution_client.PayloadStatusNotValidated}
	payloadStatus := func(store *forkchoice.ForkChoiceStore, root common.Hash) execution_client.PayloadStatus {
		status, _ := store.GetRecentExecutionPayloadStatusByRoot(root)
		return status
	}

	t.Run("head payload", func(t *testing.T) {
		store, _ := newStore(t, optimisticHead...)
		require.True(t, store.IsRootOptimistic(roots[2]))
		store.OnHeadPayloadValidated(roots[2], blocks[2].Block.Body.ExecutionPayload.BlockHash)
		for _, root := range roots[1:] {
			require.False(t, store.IsRootOptimistic(root))
			require.EqualValues(t, execution_client.PayloadStatusValidated, payloadStatus(store, root))
		}
	})
	t.Run("another payload", func(t *testing.T) {
		store, _ := newStore(t, optimisticHead...)
		store.OnHeadPayloadValidated(roots[2], blocks[1].Block.Body.ExecutionPayload.BlockHash)
		for _, root := range roots[1:] {
			require.True(t, store.IsRootOptimistic(root))
			require.EqualValues(t, execution_client.PayloadStatusNotValidated, payloadStatus(store, root))
		}
	})
	t.Run("validated head above an optimistic parent", func(t *testing.T) {
		store, _ := newStore(t, optimisticHead...)
		headHash := blocks[2].Block.Body.ExecutionPayload.BlockHash
		store.MarkPayloadVerified(roots[2], headHash)
		require.EqualValues(t, execution_client.PayloadStatusNotValidated, payloadStatus(store, roots[1]))
		store.OnHeadPayloadValidated(roots[2], headHash)
		require.EqualValues(t, execution_client.PayloadStatusValidated, payloadStatus(store, roots[1]))
	})
	t.Run("head imported without NewPayload", func(t *testing.T) {
		store, _ := newStore(t)
		for i, block := range blocks[:len(roots)] {
			require.NoError(t, store.OnBlock(t.Context(), block, false, true, false), i)
		}
		require.True(t, store.IsRootOptimistic(roots[2]))
		require.NotEqualValues(t, execution_client.PayloadStatusValidated, payloadStatus(store, roots[2]))
	})
	// A VALID answer for a head the store holds as INVALIDATED contradicts it, so nothing is promoted.
	t.Run("invalidated head", func(t *testing.T) {
		store, _ := newStore(t, optimisticHead...)
		headHash := blocks[2].Block.Body.ExecutionPayload.BlockHash
		store.MarkPayloadInvalid(roots[2], headHash)
		store.OnHeadPayloadValidated(roots[2], headHash)
		require.True(t, store.IsRootOptimistic(roots[1]))
		require.EqualValues(t, execution_client.PayloadStatusNotValidated, payloadStatus(store, roots[1]))
	})
	// Only the head and its ancestors are validated, not a block of another fork with a lower EL block number.
	t.Run("block of another fork", func(t *testing.T) {
		store, engine := newStore(t, optimisticHead...)
		engine.EXPECT().NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(execution_client.PayloadStatusNotValidated, nil)
		enc, err := blocks[1].EncodeSSZ(nil)
		require.NoError(t, err)
		fork := cltypes.NewSignedBeaconBlock(anchorState.BeaconConfig(), blocks[1].Version())
		require.NoError(t, fork.DecodeSSZ(enc, int(blocks[1].Version())))
		payload := fork.Block.Body.ExecutionPayload
		payload.FeeRecipient[0] ^= 0xff
		payload.BlockHash, err = payload.ComputeBlockHash(&fork.Block.ParentRoot, common.Hash{}, nil)
		require.NoError(t, err)
		forkRoot, err := fork.Block.HashSSZ()
		require.NoError(t, err)
		require.NoError(t, store.OnBlock(t.Context(), fork, true, false, false))
		require.True(t, store.IsRootOptimistic(forkRoot))
		store.OnHeadPayloadValidated(roots[2], blocks[2].Block.Body.ExecutionPayload.BlockHash)
		require.False(t, store.IsRootOptimistic(roots[1]))
		require.True(t, store.IsRootOptimistic(forkRoot))
		require.EqualValues(t, execution_client.PayloadStatusNotValidated, payloadStatus(store, common.Hash(forkRoot)))

		// The previous VALID head's chain ends the walk only at its ancestors, not at a block of the same slot.
		store.OnHeadPayloadValidated(forkRoot, fork.Block.Body.ExecutionPayload.BlockHash)
		require.False(t, store.IsRootOptimistic(forkRoot))
		require.EqualValues(t, execution_client.PayloadStatusValidated, payloadStatus(store, common.Hash(forkRoot)))
	})
}
