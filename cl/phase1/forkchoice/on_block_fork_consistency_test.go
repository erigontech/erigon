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

package forkchoice

import (
	"context"
	"errors"
	"io"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/types"
)

func TestKzgCommitmentValidationErrorIsPermanent(t *testing.T) {
	cause := errors.New("blob hash mismatch")
	err := invalidKzgCommitmentsError(cause)
	require.ErrorIs(t, err, ErrBlockInvalid)
	require.ErrorIs(t, err, cause)
}

func TestOnBlockBlobMismatchSchedulesPurge(t *testing.T) {
	f, block := newFuluStoreWithBlock(t)
	f.OnTick(block.Block.Slot * f.beaconCfg.SecondsPerSlot * 1000)
	client, purges := newBlobPurgeTestClient(t)
	f.engine = client
	payload := block.Block.Body.ExecutionPayload
	payload.Extra = solid.NewExtraData()
	payload.Transactions = &solid.TransactionsSSZ{}
	payload.Withdrawals = solid.NewStaticListSSZ[*cltypes.Withdrawal](int(f.beaconCfg.MaxWithdrawalsPerPayload), 44)
	requestsHash := cltypes.ComputeExecutionRequestHash(block.Block.Body.GetExecutionRequestsList())
	setBlockHash := func() {
		t.Helper()
		hash, err := payload.ComputeBlockHash(&block.Block.ParentRoot, requestsHash, nil)
		require.NoError(t, err)
		payload.BlockHash = hash
	}
	reject := func() {
		t.Helper()
		err := f.OnBlock(t.Context(), block, true, false, false)
		require.ErrorIs(t, err, ErrBlockInvalid)
		require.ErrorIs(t, err, misc.ErrMismatchBlobHashes)
	}

	setBlockHash()
	reject()
	require.Empty(t, purges.hashes, "wrong commitments alone must preserve the body")
	payload.BlobGasUsed = misc.GetBlobGasUsed(1)
	reject()
	require.Empty(t, purges.hashes, "the payload still claims the previous block hash")
	setBlockHash()
	reject()
	require.Equal(t, []common.Hash{payload.BlockHash}, purges.hashes)
}

func TestOnBlockRecordsBlobMismatchAsFailedTransition(t *testing.T) {
	blocks, anchor, _ := tests.GetElectraRandom()
	_, blobBlock := kzgCommitmentFixture(t, 1, 1)
	for _, tc := range []struct {
		name         string
		transactions [][]byte
		commitments  []*cltypes.KZGCommitment
		checkData    bool
		cause        error
		recorded     bool
	}{
		{name: "commitment without blob transaction", commitments: []*cltypes.KZGCommitment{{1}}, cause: misc.ErrMismatchBlobHashes, recorded: true},
		{name: "blob transaction without commitment", transactions: blobBlock.Body.ExecutionPayload.Transactions.UnderlyngReference(), checkData: true, cause: misc.ErrMismatchBlobHashes, recorded: true},
		{name: "undecodable transaction", transactions: [][]byte{{types.BlobTxType}}, commitments: []*cltypes.KZGCommitment{{1}}, cause: io.ErrUnexpectedEOF},
	} {
		t.Run(tc.name, func(t *testing.T) {
			test := newOverlapTestStore(t, anchor, newReturningEngine(t, execution_client.PayloadStatusValidated, nil), false)
			block := cloneOverlapFixture(t, blocks[0])
			block.Block.Body.ExecutionPayload.Transactions = solid.NewTransactionsSSZFromTransactions(tc.transactions)
			block.Block.Body.BlobKzgCommitments.Clear()
			for _, commitment := range tc.commitments {
				block.Block.Body.BlobKzgCommitments.Append(commitment)
			}
			root, err := block.Block.HashSSZ()
			require.NoError(t, err)
			tickOverlapStore(test, block)

			for range 2 {
				err := test.store.OnBlock(t.Context(), block, true, false, tc.checkData)
				require.ErrorIs(t, err, ErrBlockInvalid)
				require.ErrorIs(t, err, tc.cause)
			}
			head, _, err := test.store.GetHead(nil)
			require.NoError(t, err)
			require.Equal(t, test.graph.AnchorRoot(), head)
			require.Equal(t, tc.recorded, test.graph.IsBlockInvalid(root))
			require.Equal(t, tc.recorded, test.store.FailedStateTransition(root))
			require.Equal(t, tc.recorded, test.store.IsPayloadProcessed(root))

			require.NoError(t, test.graph.Prune(block.Block.Slot+1))
			require.False(t, test.graph.IsBlockInvalid(root))
		})
	}
}

// A response's decoded schema comes from the peer-chosen fork digest, so it is
// independent of the slot the block claims. Gloas removed ExecutionPayload and
// BlobKzgCommitments from BeaconBody, so a Gloas-decoded block whose slot maps
// to a pre-Gloas fork must be rejected before the pre-Gloas branch reads them.
func TestOnBlockRejectsForkSchemaSlotMismatch(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	store := buildExAnteStore(t)

	// Borrow slot/parent from a block the store already accepted, so the block
	// clears the early ancestry and timing checks and reaches version dispatch.
	ref := cltypes.NewSignedBeaconBlock(cfg, clparams.DenebVersion)
	require.NoError(t, utils.DecodeSSZSnappy(ref, diffBlock3aEnc, int(clparams.AltairVersion)))

	mismatched := cltypes.NewSignedBeaconBlock(cfg, clparams.GloasVersion)
	mismatched.Block.Slot = ref.Block.Slot
	mismatched.Block.ProposerIndex = ref.Block.ProposerIndex
	mismatched.Block.ParentRoot = ref.Block.ParentRoot
	mismatched.Block.StateRoot = ref.Block.StateRoot

	require.Equal(t, clparams.GloasVersion, mismatched.Version(), "decoded schema must be Gloas")
	require.Nil(t, mismatched.Block.Body.BlobKzgCommitments, "Gloas schema leaves BlobKzgCommitments unset")
	require.Nil(t, mismatched.Block.Body.ExecutionPayload, "Gloas schema leaves ExecutionPayload unset")
	require.Less(t, cfg.GetCurrentStateVersion(mismatched.Block.Slot/cfg.SlotsPerEpoch), clparams.GloasVersion,
		"slot must map to a pre-Gloas fork for the mismatch to exist")

	err := store.OnBlock(context.Background(), mismatched, false, true, true)
	require.ErrorIs(t, err, ErrForkSchemaSlotMismatch)
}

func TestOnBlockDoesNotShortCircuitKnownPreGloasBlock(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	block := cltypes.NewSignedBeaconBlock(&cfg, clparams.DenebVersion)
	block.Block.Slot = 1
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	graph := &getFinalizedExecutionHashForkGraph{
		headers: map[common.Hash]*cltypes.BeaconBlockHeader{root: {Slot: block.Block.Slot}},
	}
	store := &ForkChoiceStore{beaconCfg: &cfg, forkGraph: graph}

	err = store.OnBlock(context.Background(), block, true, false, false)

	require.ErrorContains(t, err, "block is too early")
	require.ErrorIs(t, err, ErrBlockTooEarly)
	require.NotErrorIs(t, err, ErrBlockInvalid)
}

func TestValidateBlockForPublishingClassifiesClockBoundaryAsInvalid(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	block := cltypes.NewSignedBeaconBlock(&cfg, clparams.DenebVersion)
	block.Block.Slot = 1
	store := &ForkChoiceStore{beaconCfg: &cfg, forkGraph: &getFinalizedExecutionHashForkGraph{}}

	err := store.ValidateBlockForPublishing(block, false)

	require.ErrorIs(t, err, ErrBlockTooEarly)
	require.ErrorIs(t, err, ErrBlockInvalid)
}
