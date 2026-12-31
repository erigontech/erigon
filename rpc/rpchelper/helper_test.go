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

package rpchelper

import (
	"context"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/membatchwithdb"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/rpc"
)

type rawdbBlockReader struct {
	dbservices.FullBlockReader
}

func (rawdbBlockReader) CanonicalHash(_ context.Context, tx kv.Getter, blockNum uint64) (common.Hash, bool, error) {
	h, err := rawdb.ReadCanonicalHash(tx, blockNum)
	return h, h != (common.Hash{}), err
}

func (rawdbBlockReader) MinimumBlockAvailable(context.Context, kv.Tx) (uint64, error) {
	return 0, nil
}

func (rawdbBlockReader) HeaderNumber(_ context.Context, tx kv.Getter, hash common.Hash) (*uint64, error) {
	return rawdb.ReadHeaderNumber(tx, hash), nil
}

var (
	byNumber = rpc.BlockNumberOrHashWithNumber
	sideHash = common.Hash{0x02, 2}
)

func hashOf(n uint64) common.Hash { return common.Hash{0x01, byte(n)} }

func byHash(h common.Hash) rpc.BlockNumberOrHash { return rpc.BlockNumberOrHashWithHash(h, true) }

// newExecutedChainTx returns a tx with canonical blocks 0..5, a side block at
// height 2 and execution progress at 3.
func newExecutedChainTx(t *testing.T) kv.TemporalRwTx {
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	tx, err := db.BeginTemporalRw(t.Context()) //nolint:gocritic
	require.NoError(t, err)
	t.Cleanup(tx.Rollback)
	for n := uint64(0); n <= 5; n++ {
		require.NoError(t, rawdb.WriteCanonicalHash(tx, hashOf(n), n))
		require.NoError(t, rawdb.WriteHeaderNumber(tx, hashOf(n), n))
	}
	require.NoError(t, rawdb.WriteHeaderNumber(tx, sideHash, 2))
	require.NoError(t, stages.SaveStageProgress(tx, stages.Execution, 3))
	return tx
}

type failingBlockReader struct {
	rawdbBlockReader
	err error
}

func (r failingBlockReader) CanonicalHash(context.Context, kv.Getter, uint64) (common.Hash, bool, error) {
	return common.Hash{}, false, r.err
}

type earliestFloorReader struct {
	rawdbBlockReader
	floor uint64
}

func (r earliestFloorReader) EarliestBlock(context.Context, kv.Tx) (uint64, error) {
	return r.floor, nil
}

func TestEarliestFollowsTheReaderFloor(t *testing.T) {
	tx := newExecutedChainTx(t)
	number, hash, _, err := ResolveExecutedBlock(t.Context(), true, byNumber(rpc.EarliestBlockNumber), tx, earliestFloorReader{floor: 2})
	require.NoError(t, err)
	require.Equal(t, uint64(2), number)
	require.Equal(t, hashOf(2), hash)

	number, _, _, err = ResolveExecutedBlock(t.Context(), true, byNumber(0), tx, earliestFloorReader{floor: 2})
	require.NoError(t, err)
	require.Zero(t, number, "an explicit block 0 is not the earliest tag")

	_, _, _, err = ResolveExecutedBlock(t.Context(), true, byNumber(rpc.EarliestBlockNumber), tx, rawdbBlockReader{})
	require.Error(t, err, "a reader without EarliestBlock must not fall back to another floor")
}

func TestResolveExecutedBlock(t *testing.T) {
	tx := newExecutedChainTx(t)
	rawdb.WriteForkchoiceHead(tx, hashOf(5))
	rawdb.WriteForkchoiceSafe(tx, hashOf(2))
	rawdb.WriteForkchoiceFinalized(tx, hashOf(1))

	for _, tc := range []struct {
		name       string
		sel        rpc.BlockNumberOrHash
		wantNumber uint64
		wantLatest bool
	}{
		{"number below execution", byNumber(2), 2, false},
		{"number at execution", byNumber(3), 3, true},
		{"latestExecuted", byNumber(rpc.LatestExecutedBlockNumber), 3, true},
		{"safe", byNumber(rpc.SafeBlockNumber), 2, false},
		{"finalized", byNumber(rpc.FinalizedBlockNumber), 1, false},
		{"canonical hash", byHash(hashOf(3)), 3, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			number, hash, latest, err := ResolveExecutedBlock(t.Context(), true, tc.sel, tx, rawdbBlockReader{})
			require.NoError(t, err)
			require.Equal(t, tc.wantNumber, number)
			require.Equal(t, hashOf(tc.wantNumber), hash)
			require.Equal(t, tc.wantLatest, latest)
		})
	}

	for _, tc := range []struct {
		name string
		sel  rpc.BlockNumberOrHash
	}{
		{"number above execution", byNumber(4)},
		{"latest above execution", byNumber(rpc.LatestBlockNumber)},
		{"canonical hash above execution", byHash(hashOf(4))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, _, err := ResolveExecutedBlock(t.Context(), true, tc.sel, tx, rawdbBlockReader{})
			var notExecuted *BlockNotExecutedError
			require.ErrorAs(t, err, &notExecuted)
			require.Equal(t, uint64(3), notExecuted.LastExecuted)
		})
	}

	t.Run("unknown number", func(t *testing.T) {
		_, _, _, err := ResolveExecutedBlock(t.Context(), true, byNumber(9), tx, rawdbBlockReader{})
		require.ErrorAs(t, err, &rpc.BlockNotFoundErr{})
	})

	t.Run("non-canonical hash", func(t *testing.T) {
		_, _, _, err := ResolveExecutedBlock(t.Context(), true, byHash(sideHash), tx, rawdbBlockReader{})
		require.ErrorAs(t, err, &NonCanonicalHashError{})
	})

	t.Run("non-canonical hash not required canonical", func(t *testing.T) {
		number, hash, _, err := ResolveExecutedBlock(t.Context(), false, byHash(sideHash), tx, rawdbBlockReader{})
		require.NoError(t, err)
		require.Equal(t, uint64(2), number)
		require.Equal(t, sideHash, hash)
	})
}

func TestResolveExecutedBlockLatestWithoutForkchoiceHead(t *testing.T) {
	tx := newExecutedChainTx(t)

	number, hash, latest, err := ResolveExecutedBlock(t.Context(), true, byNumber(rpc.LatestBlockNumber), tx, rawdbBlockReader{})
	require.NoError(t, err)
	require.Equal(t, uint64(3), number)
	require.Equal(t, hashOf(3), hash)
	require.True(t, latest)
}

// TestForkchoiceTagsOffTheCanonicalChain checks the tags when the saved forkchoice blocks are not on the canonical
// chain: latest follows execution, and safe and finalized are not available.
func TestForkchoiceTagsOffTheCanonicalChain(t *testing.T) {
	aboveExecution := common.Hash{0x03, 9}
	for _, tc := range []struct {
		name string
		hash common.Hash
	}{
		{"another block is canonical at its number", sideHash},
		{"no block is canonical at its number", aboveExecution},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tx := newExecutedChainTx(t)
			require.NoError(t, rawdb.WriteHeaderNumber(tx, aboveExecution, 9))
			rawdb.WriteForkchoiceHead(tx, tc.hash)
			rawdb.WriteForkchoiceSafe(tx, tc.hash)
			rawdb.WriteForkchoiceFinalized(tx, tc.hash)

			number, hash, latest, err := ResolveExecutedBlock(t.Context(), true, byNumber(rpc.LatestBlockNumber), tx, rawdbBlockReader{})
			require.NoError(t, err)
			require.Equal(t, uint64(3), number)
			require.Equal(t, hashOf(3), hash)
			require.True(t, latest)
			number, err = GetLatestBlockNumber(tx)
			require.NoError(t, err)
			require.Equal(t, uint64(3), number)
			for _, tag := range []rpc.BlockNumber{rpc.SafeBlockNumber, rpc.FinalizedBlockNumber} {
				_, _, _, err = ResolveExecutedBlock(t.Context(), true, byNumber(tag), tx, rawdbBlockReader{})
				require.ErrorAs(t, err, new(*unknownBlockError), tag)
			}
		})
	}
}

// canonicalReadErrorTx fails the read of the canonical hash at one block number.
type canonicalReadErrorTx struct {
	kv.TemporalTx
	number uint64
	err    error
}

func (tx canonicalReadErrorTx) GetOne(table string, key []byte) ([]byte, error) {
	if table == kv.HeaderCanonical && binary.BigEndian.Uint64(key) == tx.number {
		return nil, tx.err
	}
	return tx.TemporalTx.GetOne(table, key)
}

func TestForkchoiceTagsKeepReadError(t *testing.T) {
	tx := newExecutedChainTx(t)
	rawdb.WriteForkchoiceHead(tx, hashOf(2))
	rawdb.WriteForkchoiceSafe(tx, hashOf(2))
	rawdb.WriteForkchoiceFinalized(tx, hashOf(2))
	readErr := errors.New("canonical hash read failed")
	failing := canonicalReadErrorTx{tx, 2, readErr}

	for _, tag := range []rpc.BlockNumber{rpc.LatestBlockNumber, rpc.SafeBlockNumber, rpc.FinalizedBlockNumber} {
		_, _, _, err := ResolveExecutedBlock(t.Context(), true, byNumber(tag), failing, rawdbBlockReader{})
		require.ErrorIs(t, err, readErr, tag)
	}
	for _, get := range []func(kv.Tx) (uint64, error){GetLatestBlockNumber, GetSafeBlockNumber, GetFinalizedBlockNumber} {
		_, err := get(failing)
		require.ErrorIs(t, err, readErr)
	}
}

// TestForkchoiceTagsReadCanonicalHashOnce fails if a tag that names a canonical forkchoice block asks the block reader
// for the hash again.
func TestForkchoiceTagsReadCanonicalHashOnce(t *testing.T) {
	tx := newExecutedChainTx(t)
	rawdb.WriteForkchoiceHead(tx, hashOf(3))
	rawdb.WriteForkchoiceSafe(tx, hashOf(2))
	rawdb.WriteForkchoiceFinalized(tx, hashOf(1))
	br := failingBlockReader{err: errors.New("second canonical hash read")}

	for tag, want := range map[rpc.BlockNumber]uint64{rpc.LatestBlockNumber: 3, rpc.SafeBlockNumber: 2, rpc.FinalizedBlockNumber: 1} {
		number, hash, latest, err := ResolveExecutedBlock(t.Context(), true, byNumber(tag), tx, br)
		require.NoError(t, err, tag)
		require.Equal(t, want, number)
		require.Equal(t, hashOf(want), hash)
		require.Equal(t, want == 3, latest)
	}
}

func TestResolveExecutedBlockReadsOnlyGivenTx(t *testing.T) {
	tx := newExecutedChainTx(t)
	overlay, err := membatchwithdb.NewMemoryBatch(tx)
	require.NoError(t, err)
	defer overlay.Close()
	require.NoError(t, stages.SaveStageProgress(overlay, stages.Execution, 5))

	_, _, _, err = ResolveExecutedBlock(t.Context(), true, byNumber(5), tx, rawdbBlockReader{})
	var notExecuted *BlockNotExecutedError
	require.ErrorAs(t, err, &notExecuted)
	require.Equal(t, uint64(3), notExecuted.LastExecuted)

	number, _, latest, err := ResolveExecutedBlock(t.Context(), true, byNumber(5), overlay.NewReadView(tx), rawdbBlockReader{})
	require.NoError(t, err)
	require.Equal(t, uint64(5), number)
	require.True(t, latest)
}

func TestResolveExecutedBlockKeepsReaderError(t *testing.T) {
	tx := newExecutedChainTx(t)
	readerErr := errors.New("block reader failure")

	_, _, _, err := ResolveExecutedBlock(t.Context(), true, byNumber(2), tx, failingBlockReader{err: readerErr})
	require.ErrorIs(t, err, readerErr)
	require.NotErrorAs(t, err, &rpc.BlockNotFoundErr{})
	var notExecuted *BlockNotExecutedError
	require.NotErrorAs(t, err, &notExecuted)
}

func TestCanonicalBlockNumberByHash(t *testing.T) {
	tx := newExecutedChainTx(t)
	aboveHeadHash := common.Hash{0x03, 9}
	require.NoError(t, rawdb.WriteHeaderNumber(tx, aboveHeadHash, 9))

	for _, tc := range []struct {
		name             string
		hash             common.Hash
		number           uint64
		known, canonical bool
	}{
		{"canonical", hashOf(4), 4, true, true},
		{"unknown", common.Hash{0x04}, 0, false, false},
		{"another canonical block at its height", sideHash, 2, true, false},
		{"no canonical block at its height", aboveHeadHash, 9, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			number, known, canonical, err := CanonicalBlockNumberByHash(t.Context(), tc.hash, tx, rawdbBlockReader{})
			require.NoError(t, err)
			require.Equal(t, tc.number, number)
			require.Equal(t, tc.known, known)
			require.Equal(t, tc.canonical, canonical)
		})
	}

	t.Run("reader error", func(t *testing.T) {
		readerErr := errors.New("canonical hash read failed")
		_, _, _, err := CanonicalBlockNumberByHash(t.Context(), hashOf(4), tx, failingBlockReader{err: readerErr})
		require.ErrorIs(t, err, readerErr)
	})
}
