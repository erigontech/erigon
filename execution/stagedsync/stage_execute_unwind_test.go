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

package stagedsync

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/state/changeset"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/shards"
)

// Pins that the unwind early-return (u.UnwindPoint >= s.BlockNumber) prunes
// uncommitted overlay writes above committed progress (s.BlockNumber) — the
// whole (s.BlockNumber, u.UnwindPoint] range re-executes since u.Done is skipped,
// so those writes must go too, not just ones above u.UnwindPoint — while a write
// at/below committed progress survives (no over-pruning).
func TestUnwindExecutionStage_PrunesUncommittedOverlayWrite(t *testing.T) {
	t.Parallel()

	logger := log.New()
	dirs := datadir.New(t.TempDir())
	db := temporaltest.NewTestDB(t, dirs, temporaltest.WithStepSize(10_000))

	snaps := db.(freezeblocks.HasBlockFiles).DebugBlockFiles()
	br := freezeblocks.NewBlockReader(snaps)

	ctx := context.Background()
	tx, err := db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	// txNum layout: block b owns txNums [perBlock*b, perBlock*b+perBlock-1], so
	// TxnumReader().Min(b) == perBlock*b (the block's first/system txNum).
	const perBlock = uint64(10)
	for b := uint64(0); b <= 8; b++ {
		require.NoError(t, rawdbv3.TxNums.Append(tx, b, b*perBlock+perBlock-1))
	}

	doms, err := execctx.NewSharedDomains(ctx, tx, logger)
	require.NoError(t, err)
	defer doms.Close()
	doms.SetChangesetAccumulator(&changeset.StateChangeSet{})

	const (
		committedBlock = uint64(5) // execution-stage progress (last flushed block)
		unwindPoint    = uint64(7) // = failedBlock-1; >= committedBlock => disk no-op
		failedBlock    = uint64(8) // block whose post-exec gas check failed mid-batch
	)
	// The early-return prunes from Min(s.BlockNumber+1) = Min(committedBlock+1),
	// the first re-executed txNum — verify that boundary (not unwindPoint+1).
	pruneFloorTxNum, err := br.TxnumReader().Min(ctx, tx, committedBlock+1)
	require.NoError(t, err)
	require.Equal(t, (committedBlock+1)*perBlock, pruneFloorTxNum, "sanity: prune floor == first txNum of committedBlock+1")

	// sysKey is written by the first re-executed block's begin-system tx — at
	// exactly the boundary txNum. It re-executes, so it must be pruned too.
	sysAddr := common.HexToAddress("0x00000000000000000000000000000000000000cc")
	sysSlot := common.Hash{31: 0x03}
	sysKey := dbutils.GenerateStoragePlainKey(sysAddr, sysSlot)
	sysVal := []byte{0xd0, 0x0d}
	sysTxNum := pruneFloorTxNum

	// staleKey mirrors ca5daf64 slot0: first-written by failedBlock's tx19 at a
	// txNum strictly above the unwind boundary — must be pruned on unwind.
	staleAddr := common.HexToAddress("0xca5daf6473971693b760cc65d726f72c6849d615")
	staleSlot := common.Hash{} // slot 0
	staleKey := dbutils.GenerateStoragePlainKey(staleAddr, staleSlot)
	staleValHash := common.HexToHash("0xd7549f2a387fa81a1d5a77adc7bd3f782ac0780c460689d88e22aee6916a3a34")
	staleVal := staleValHash[:]
	const staleTxNum = failedBlock*perBlock + 5 // inside failedBlock, above the boundary

	// reexecKey is written by a block in (committedBlock, unwindPoint] — i.e.
	// above committed progress. The early return skips u.Done, so progress stays
	// at committedBlock and this block re-executes; its overlay write must be
	// pruned, even though it's at/below the unwind point.
	reexecAddr := common.HexToAddress("0x00000000000000000000000000000000000000aa")
	reexecSlot := common.Hash{31: 0x01}
	reexecKey := dbutils.GenerateStoragePlainKey(reexecAddr, reexecSlot)
	reexecVal := []byte{0xbe, 0xef}
	const reexecTxNum = unwindPoint * perBlock // inside the unwind-target block (block 7 > committed 5)

	// keepKey is written at exactly the last committed txNum — committed state,
	// must survive (the prune boundary is one past it).
	keepAddr := common.HexToAddress("0x00000000000000000000000000000000000000bb")
	keepSlot := common.Hash{31: 0x02}
	keepKey := dbutils.GenerateStoragePlainKey(keepAddr, keepSlot)
	keepVal := []byte{0xca, 0xfe}
	const keepTxNum = committedBlock*perBlock + perBlock - 1 // committed block's end-system txNum

	doms.SetTxNum(keepTxNum)
	require.NoError(t, doms.DomainPut(kv.StorageDomain, tx, keepKey, keepVal, keepTxNum, nil))
	doms.SetTxNum(sysTxNum)
	require.NoError(t, doms.DomainPut(kv.StorageDomain, tx, sysKey, sysVal, sysTxNum, nil))
	doms.SetTxNum(reexecTxNum)
	require.NoError(t, doms.DomainPut(kv.StorageDomain, tx, reexecKey, reexecVal, reexecTxNum, nil))
	doms.SetTxNum(staleTxNum)
	require.NoError(t, doms.DomainPut(kv.StorageDomain, tx, staleKey, staleVal, staleTxNum, nil))

	// Sanity: all visible through the overlay before the unwind.
	got, _, err := doms.GetLatest(kv.StorageDomain, tx, staleKey)
	require.NoError(t, err)
	require.Equal(t, staleVal, got, "precondition: stale write must be visible pre-unwind")
	got, _, err = doms.GetLatest(kv.StorageDomain, tx, reexecKey)
	require.NoError(t, err)
	require.Equal(t, reexecVal, got, "precondition: re-exec-range write must be visible pre-unwind")

	cfg := ExecuteBlockCfg{blockReader: br}
	s := &StageState{ID: stages.Execution, BlockNumber: committedBlock}
	u := &UnwindState{ID: stages.Execution, UnwindPoint: unwindPoint, CurrentBlockNumber: failedBlock}
	require.GreaterOrEqual(t, u.UnwindPoint, s.BlockNumber, "test must exercise the no-op-disk-unwind branch")

	require.NoError(t, UnwindExecutionStage(u, s, doms, tx, ctx, cfg, logger))

	// The failed block's first-time write must be gone, so a re-execution reads
	// the committed value (absent here -> empty) and charges SSTORE_SET again.
	got, _, err = doms.GetLatest(kv.StorageDomain, tx, staleKey)
	require.NoError(t, err)
	require.Empty(t, got,
		"after Unwind, the overlay must not return failedBlock(%d) tx write %x (got %x)",
		failedBlock, staleVal, got)

	// The write at exactly the boundary txNum re-executes too — must be pruned.
	got, _, err = doms.GetLatest(kv.StorageDomain, tx, sysKey)
	require.NoError(t, err)
	require.Empty(t, got,
		"after Unwind, the overlay must not return the write at the boundary txNum %d (got %x): "+
			"the first re-executed block's system tx is inside the re-executed range",
		sysTxNum, got)

	// A write in (committedBlock, unwindPoint] re-executes too, so it must also
	// be pruned — the prune floor is s.BlockNumber+1, not u.UnwindPoint+1.
	got, _, err = doms.GetLatest(kv.StorageDomain, tx, reexecKey)
	require.NoError(t, err)
	require.Empty(t, got,
		"after Unwind, the overlay must not return the re-exec-range write at block %d (got %x): "+
			"prune floor must be s.BlockNumber+1, not u.UnwindPoint+1",
		unwindPoint, got)

	// A write at/below committed progress is committed state — must survive.
	got, _, err = doms.GetLatest(kv.StorageDomain, tx, keepKey)
	require.NoError(t, err)
	require.Equal(t, keepVal, got, "write at/below committed progress must survive the prune")
}

func makeHeader(number uint64, root common.Hash) *types.Header {
	return &types.Header{
		Number:     *uint256.NewInt(number),
		Root:       root,
		Difficulty: *uint256.NewInt(1),
	}
}

func newUnwindTx(t *testing.T, top uint64) (kv.TemporalRwTx, *execctx.SharedDomains, *freezeblocks.BlockReader) {
	t.Helper()
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()), temporaltest.WithStepSize(16))
	br := freezeblocks.NewBlockReader(db.(freezeblocks.HasBlockFiles).DebugBlockFiles())
	tx, doms := temporaltest.NewTestTxSD(t, db)
	for number := uint64(0); number <= top; number++ {
		require.NoError(t, rawdbv3.TxNums.Append(tx, number, number*3+2))
	}
	doms.SetTxNum(top*3 + 2)
	return tx, doms, br
}

// writeBlock stores a header and, when touched is not nil, a diffset that changes that account.
func writeBlock(t *testing.T, tx kv.RwTx, parent common.Hash, number uint64, root byte, touched *common.Address) common.Hash {
	t.Helper()
	header := makeHeader(number, common.Hash{root})
	header.ParentHash = parent
	require.NoError(t, rawdb.WriteHeader(tx, header))
	cs := &changeset.StateChangeSet{}
	if touched != nil {
		cs.Diffs[kv.AccountsDomain].DomainUpdate(touched[:], kv.Step(0), nil)
		require.NoError(t, changeset.WriteDiffSet(tx, number, header.Hash(), cs))
	}
	return header.Hash()
}

func unwindTo(t *testing.T, tx kv.TemporalRwTx, doms *execctx.SharedDomains, br *freezeblocks.BlockReader, unwindPoint, top uint64) (*shards.Accumulator, error) {
	t.Helper()
	acc := &shards.Accumulator{}
	acc.StartChange(makeHeader(unwindPoint, common.Hash{}), nil, true)
	err := unwindExec3(
		&UnwindState{ID: stages.Execution, UnwindPoint: unwindPoint, CurrentBlockNumber: top},
		&StageState{ID: stages.Execution, BlockNumber: top}, doms, tx, t.Context(),
		ExecuteBlockCfg{blockReader: br}, acc, log.New(),
	)
	return acc, err
}

func TestUnwindExec3RequiresExecutedDiffsets(t *testing.T) {
	for _, test := range []struct {
		name    string
		stored  []uint64
		missing uint64
		sibling uint64 // height of a fork block that has a diffset, 0 for none
	}{
		{"all_missing", nil, 3, 0},
		{"executed_tip_missing", []uint64{1}, 3, 0},
		{"complete", []uint64{1, 2, 3}, 0, 0},
		{"interior_missing", []uint64{1, 3}, 2, 0},
		{"interior_missing_sibling_has_diffset", []uint64{1, 3}, 2, 2},
	} {
		t.Run(test.name, func(t *testing.T) {
			tx, doms, br := newUnwindTx(t, 3)
			touched := common.Address{0x01}
			var hashes [4]common.Hash
			for number := uint64(0); number <= 3; number++ {
				var parent common.Hash
				if number > 0 {
					parent = hashes[number-1]
				}
				var diffset *common.Address
				if slices.Contains(test.stored, number) {
					diffset = &touched
				}
				hashes[number] = writeBlock(t, tx, parent, number, 0x01, diffset)
				require.NoError(t, rawdb.WriteCanonicalHash(tx, hashes[number], number))
			}
			if test.sibling > 0 {
				writeBlock(t, tx, hashes[test.sibling-1], test.sibling, 0x02, &touched)
			}
			_, err := unwindTo(t, tx, doms, br, 0, 3)
			if test.missing > 0 {
				require.ErrorContains(t, err, fmt.Sprintf("missing diffset for executed block %d", test.missing))
				require.Equal(t, uint64(11), doms.TxNum(), "a failed unwind must not move the state boundary")
			} else {
				require.NoError(t, err)
				require.Equal(t, uint64(3), doms.TxNum())
			}
		})
	}
}

// Two forks at height 10 both have a diffset; only the parent of the executed block at 11 tells which one to unwind.
func TestUnwindExec3FollowsParentChain(t *testing.T) {
	executed, other, top := common.Address{0x0a}, common.Address{0x0b}, common.Address{0x0c}
	for _, test := range []struct {
		name             string
		otherIsCanonical bool
	}{
		{"canonical_is_other_fork", true},
		{"no_canonical_hash", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			tx, doms, br := newUnwindTx(t, 11)
			base := writeBlock(t, tx, common.Hash{}, 9, 0x09, nil)
			otherHash := writeBlock(t, tx, base, 10, 0x0b, &other)
			executedHash := writeBlock(t, tx, base, 10, 0x0a, &executed)
			topHash := writeBlock(t, tx, executedHash, 11, 0x0c, &top)
			if test.otherIsCanonical {
				require.NoError(t, rawdb.WriteCanonicalHash(tx, otherHash, 10))
				require.NoError(t, rawdb.WriteCanonicalHash(tx, topHash, 11))
			}

			acc, err := unwindTo(t, tx, doms, br, 9, 11)
			require.NoError(t, err)
			require.True(t, acc.HasAccountChange(top), "diffset of the executed block at 11 must be unwound")
			require.True(t, acc.HasAccountChange(executed), "diffset of the parent of the executed block must be unwound")
			require.False(t, acc.HasAccountChange(other), "diffset of the other fork must not be unwound")
		})
	}
}

func TestUnwindExec3TopHeightManyDiffsets(t *testing.T) {
	a, b := common.Address{0x0a}, common.Address{0x0b}
	t.Run("canonical", func(t *testing.T) {
		tx, doms, br := newUnwindTx(t, 11)
		writeBlock(t, tx, common.Hash{}, 11, 0x0a, &a)
		bHash := writeBlock(t, tx, common.Hash{}, 11, 0x0b, &b)
		require.NoError(t, rawdb.WriteCanonicalHash(tx, bHash, 11))

		acc, err := unwindTo(t, tx, doms, br, 10, 11)
		require.NoError(t, err)
		require.True(t, acc.HasAccountChange(b))
		require.False(t, acc.HasAccountChange(a))
	})
	t.Run("no_canonical_hash", func(t *testing.T) {
		tx, doms, br := newUnwindTx(t, 11)
		writeBlock(t, tx, common.Hash{}, 11, 0x0a, &a)
		writeBlock(t, tx, common.Hash{}, 11, 0x0b, &b)

		_, err := unwindTo(t, tx, doms, br, 10, 11)
		require.ErrorContains(t, err, "diffsets ambiguous for: 11")
	})
}

// The canonical block at the top has no diffset; a sibling diffset at that height must not be unwound instead.
func TestUnwindExec3TopCanonicalWithoutDiffsetErrors(t *testing.T) {
	tx, doms, br := newUnwindTx(t, 3)
	parent, sibling := common.Address{0x0a}, common.Address{0x0f}
	parentHash := writeBlock(t, tx, common.Hash{}, 2, 0x02, &parent)
	require.NoError(t, rawdb.WriteCanonicalHash(tx, parentHash, 2))
	executedHash := writeBlock(t, tx, parentHash, 3, 0x03, nil)
	require.NoError(t, rawdb.WriteCanonicalHash(tx, executedHash, 3))
	writeBlock(t, tx, parentHash, 3, 0x13, &sibling)

	_, err := unwindTo(t, tx, doms, br, 1, 3)
	require.ErrorContains(t, err, "missing diffset for executed block 3")
}

func TestUnwindExec3TopDiffsetOnlyInParentMemory(t *testing.T) {
	tx, parent, br := newUnwindTx(t, 11)
	executed, top := common.Address{0x0a}, common.Address{0x0c}
	executedHash := writeBlock(t, tx, common.Hash{}, 10, 0x0a, &executed)
	header := makeHeader(11, common.Hash{0x0c})
	header.ParentHash = executedHash
	require.NoError(t, rawdb.WriteHeader(tx, header))
	cs := &changeset.StateChangeSet{}
	cs.Diffs[kv.AccountsDomain].DomainUpdate(top[:], kv.Step(0), nil)
	parent.SavePastChangesetAccumulator(header.Hash(), 11, cs)

	doms, err := execctx.NewSharedDomains(t.Context(), tx, log.New())
	require.NoError(t, err)
	t.Cleanup(doms.Close)
	doms.SetParent(parent)
	doms.SetTxNum(parent.TxNum())

	acc, err := unwindTo(t, tx, doms, br, 9, 11)
	require.NoError(t, err)
	require.True(t, acc.HasAccountChange(top))
	require.True(t, acc.HasAccountChange(executed))
}

func TestUnwindExec3TopNoCanonicalNoDiffsetErrors(t *testing.T) {
	tx, doms, br := newUnwindTx(t, 11)
	parent := writeBlock(t, tx, common.Hash{}, 10, 0x0a, &common.Address{0x0a})
	writeBlock(t, tx, parent, 11, 0x0b, nil)

	_, err := unwindTo(t, tx, doms, br, 9, 11)
	require.ErrorContains(t, err, "missing diffset for executed block 11")
}

func saveInMemory(t *testing.T, doms *execctx.SharedDomains, parent common.Hash, number uint64, root byte, touched common.Address) common.Hash {
	t.Helper()
	header := makeHeader(number, common.Hash{root})
	header.ParentHash = parent
	cs := &changeset.StateChangeSet{}
	cs.Diffs[kv.AccountsDomain].DomainUpdate(touched[:], kv.Step(0), nil)
	doms.SavePastChangesetAccumulator(header.Hash(), number, cs)
	return header.Hash()
}

// Block 11 has its diffset only in the unflushed SharedDomains, block 10 only in the database.
func TestUnwindExec3AcrossFlushBoundary(t *testing.T) {
	flushed, unflushed := common.Address{0x0a}, common.Address{0x0b}
	for _, canonical := range []bool{true, false} {
		t.Run(fmt.Sprintf("canonical=%t", canonical), func(t *testing.T) {
			tx, doms, br := newUnwindTx(t, 11)
			base := writeBlock(t, tx, common.Hash{}, 9, 0x09, nil)
			flushedHash := writeBlock(t, tx, base, 10, 0x0a, &flushed)
			header := makeHeader(11, common.Hash{0x0b})
			header.ParentHash = flushedHash
			require.NoError(t, rawdb.WriteHeader(tx, header))
			saveInMemory(t, doms, flushedHash, 11, 0x0b, unflushed)
			if canonical {
				require.NoError(t, rawdb.WriteCanonicalHash(tx, flushedHash, 10))
				require.NoError(t, rawdb.WriteCanonicalHash(tx, header.Hash(), 11))
			}

			acc, err := unwindTo(t, tx, doms, br, 9, 11)
			require.NoError(t, err)
			require.True(t, acc.HasAccountChange(unflushed))
			require.True(t, acc.HasAccountChange(flushed))
		})
	}
}

func TestUnwindExec3TopNoCanonicalSameDiffsetInMemoryAndDB(t *testing.T) {
	tx, doms, br := newUnwindTx(t, 11)
	top := common.Address{0x0b}
	topHash := writeBlock(t, tx, common.Hash{}, 11, 0x0b, &top)
	require.Equal(t, topHash, saveInMemory(t, doms, common.Hash{}, 11, 0x0b, top))

	acc, err := unwindTo(t, tx, doms, br, 10, 11)
	require.NoError(t, err)
	require.True(t, acc.HasAccountChange(top))
}

func TestUnwindExec3TopNoCanonicalMemoryAndDBDiffer(t *testing.T) {
	tx, doms, br := newUnwindTx(t, 11)
	writeBlock(t, tx, common.Hash{}, 11, 0x0a, &common.Address{0x0a})
	saveInMemory(t, doms, common.Hash{}, 11, 0x0b, common.Address{0x0b})

	_, err := unwindTo(t, tx, doms, br, 10, 11)
	require.ErrorContains(t, err, "diffsets ambiguous for: 11")
}

// Block 11 has a diffset but no header, so the parent of block 11 is unknown.
func TestUnwindExec3MissingHeaderMidChain(t *testing.T) {
	tx, doms, br := newUnwindTx(t, 12)
	touched := common.Address{0x0a}
	base := writeBlock(t, tx, common.Hash{}, 9, 0x09, nil)
	h10 := writeBlock(t, tx, base, 10, 0x0a, &touched)
	header11 := makeHeader(11, common.Hash{0x0b})
	header11.ParentHash = h10
	cs := &changeset.StateChangeSet{}
	cs.Diffs[kv.AccountsDomain].DomainUpdate(touched[:], kv.Step(0), nil)
	require.NoError(t, changeset.WriteDiffSet(tx, 11, header11.Hash(), cs))
	h12 := writeBlock(t, tx, header11.Hash(), 12, 0x0c, &touched)
	require.NoError(t, rawdb.WriteCanonicalHash(tx, h12, 12))

	_, err := unwindTo(t, tx, doms, br, 9, 12)
	require.ErrorContains(t, err, "missing header of executed block 11")
	require.Equal(t, uint64(12*3+2), doms.TxNum(), "a failed unwind must not move the state boundary")
}
