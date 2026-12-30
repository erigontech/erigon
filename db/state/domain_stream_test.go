package state

import (
	"bytes"
	"container/heap"
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	btree2 "github.com/tidwall/btree"

	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/db/state/statecfg"
)

func TestCursorHeapPriority_RAMOverDBOverFILE(t *testing.T) {
	t.Parallel()
	// When the same key exists in RAM, DB, and FILE with equal endTxNum,
	// RAM must win (highest priority), then DB, then FILE.
	// This prevents IteratePrefix from returning stale DB/FILE values
	// when the key has been updated in the uncommitted RAM batch.
	items := []*CursorItem{
		{t: FILE_CURSOR, key: []byte("key1"), val: []byte("file_val"), endTxNum: 100, reverse: true},
		{t: DB_CURSOR, key: []byte("key1"), val: []byte("db_val"), endTxNum: 100, reverse: true},
		{t: RAM_CURSOR, key: []byte("key1"), val: []byte("ram_val"), endTxNum: 100, reverse: true},
	}

	var h CursorHeap
	heap.Init(&h)
	for _, item := range items {
		heap.Push(&h, item)
	}

	top := heap.Pop(&h).(*CursorItem)
	assert.Equal(t, RAM_CURSOR, top.t, "RAM cursor must have highest priority")
	assert.Equal(t, []byte("ram_val"), top.val)

	top = heap.Pop(&h).(*CursorItem)
	assert.Equal(t, DB_CURSOR, top.t, "DB cursor must have second priority")

	top = heap.Pop(&h).(*CursorItem)
	assert.Equal(t, FILE_CURSOR, top.t, "FILE cursor must have lowest priority")
}

func TestCursorHeapPriority_MaxUint64TieBreak(t *testing.T) {
	t.Parallel()
	// Reproduces the exact scenario from #20246: RAM and DB both use
	// math.MaxUint64 as endTxNum in debugIteratePrefixLatest.
	// RAM must win so DomainDelPrefix picks up the current uncommitted value.
	var h CursorHeap
	heap.Init(&h)
	heap.Push(&h, &CursorItem{t: DB_CURSOR, key: []byte("key1"), val: []byte("0f"), endTxNum: collateAll, reverse: true})
	heap.Push(&h, &CursorItem{t: RAM_CURSOR, key: []byte("key1"), val: []byte("15"), endTxNum: collateAll, reverse: true})

	top := heap.Pop(&h).(*CursorItem)
	assert.Equal(t, RAM_CURSOR, top.t, "RAM must beat DB when endTxNum is equal")
	assert.Equal(t, []byte("15"), top.val)
}

func TestCursorHeapPriority_EndTxNumStillWins(t *testing.T) {
	t.Parallel()
	// Higher endTxNum should still beat lower endTxNum regardless of cursor type.
	var h CursorHeap
	heap.Init(&h)
	heap.Push(&h, &CursorItem{t: RAM_CURSOR, key: []byte("key1"), val: []byte("old"), endTxNum: 50, reverse: true})
	heap.Push(&h, &CursorItem{t: FILE_CURSOR, key: []byte("key1"), val: []byte("new"), endTxNum: 100, reverse: true})

	top := heap.Pop(&h).(*CursorItem)
	assert.Equal(t, FILE_CURSOR, top.t, "higher endTxNum wins regardless of cursor type")
	assert.Equal(t, []byte("new"), top.val)
}

func TestCursorHeapMergeLoop_RAMOverridesDB(t *testing.T) {
	t.Parallel()
	// Simulates the merge loop in debugIteratePrefixLatest where the same key
	// exists in both RAM and DB with endTxNum=MaxUint64. The loop takes lastVal
	// from the heap top, then pops all items with that key. RAM must be the top
	// so lastVal comes from RAM, not DB.
	//
	// This is the exact scenario that caused #20246: DomainDelPrefix iterated
	// storage keys, and the DB value (stale) was picked instead of the RAM value
	// (current uncommitted write).
	prefix := []byte("addr")
	key1 := []byte("addr" + "slot09")
	key2 := []byte("addr" + "slotFF")

	var h CursorHeap
	heap.Init(&h)

	// RAM has key1=0x15 (current), key2=0xAA
	// DB has key1=0x0f (stale), key2=0xBB
	// Simulating: RAM_CURSOR items are pushed first, then DB_CURSOR items,
	// but insertion order shouldn't matter — heap ordering should handle it.
	heap.Push(&h, &CursorItem{t: DB_CURSOR, key: key1, val: []byte{0x0f}, endTxNum: collateAll, reverse: true})
	heap.Push(&h, &CursorItem{t: RAM_CURSOR, key: key1, val: []byte{0x15}, endTxNum: collateAll, reverse: true})
	heap.Push(&h, &CursorItem{t: DB_CURSOR, key: key2, val: []byte{0xBB}, endTxNum: collateAll, reverse: true})
	heap.Push(&h, &CursorItem{t: RAM_CURSOR, key: key2, val: []byte{0xAA}, endTxNum: collateAll, reverse: true})

	// Run the same merge loop as debugIteratePrefixLatest
	type result struct {
		key, val []byte
	}
	var results []result

	for h.Len() > 0 {
		lastKey := append([]byte{}, h[0].key...)
		lastVal := append([]byte{}, h[0].val...)

		if !bytes.HasPrefix(lastKey, prefix) {
			break
		}

		// Pop all items with this key
		for h.Len() > 0 && bytes.Equal(h[0].key, lastKey) {
			heap.Pop(&h)
		}

		if len(lastVal) > 0 {
			results = append(results, result{lastKey, lastVal})
		}
	}

	assert.Len(t, results, 2)
	// key1: RAM value 0x15 must win over DB value 0x0f
	assert.Equal(t, key1, results[0].key)
	assert.Equal(t, []byte{0x15}, results[0].val, "RAM value must override DB for key1")
	// key2: RAM value 0xAA must win over DB value 0xBB
	assert.Equal(t, key2, results[1].key)
	assert.Equal(t, []byte{0xAA}, results[1].val, "RAM value must override DB for key2")
}

// TestDomain_IteratePrefix_PrefersFilesOverDB verifies that debugIteratePrefixLatest
// skips DB entries whose step falls within the file range, so file values are
// returned instead of stale DB data.
//
// After a partial (lexicographic) prune, the DB may retain stale entries with
// steps already covered by files. The fix (#20355) skips DB entries where
// step.ToTxNum < files.EndTxNum(), so they are never pushed into the heap.
func TestDomain_IteratePrefix_PrefersFilesOverDB(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}
	t.Parallel()

	ctx := t.Context()
	require := require.New(t)

	stepSize := uint64(16)
	db, d := testDbAndDomainOfStep(t, statecfg.Schema.AccountsDomain, stepSize)

	// Write a key at step 0 (txNum=1) with V0, then at step 1 (txNum=17) with V1.
	var key [8]byte
	key[0] = 0x01
	key[7] = 0x01
	prefix := key[:4]

	var v0, v1 [8]byte
	v0[7] = 0xAA
	v1[7] = 0xBB

	tx, err := db.BeginRw(ctx)
	require.NoError(err)
	defer tx.Rollback()

	dt := d.beginForTests()
	writer := dt.NewWriter(db)

	require.NoError(writer.PutWithPrev(key[:], v0[:], 1, nil))
	require.NoError(writer.Flush(ctx, tx))

	require.NoError(writer.PutWithPrev(key[:], v1[:], 17, v0[:]))
	require.NoError(writer.Flush(ctx, tx))

	writer.Close()
	dt.Close()
	require.NoError(tx.Commit())

	// Build files for steps 0 and 1 without pruning.
	tx, err = db.BeginRw(ctx)
	require.NoError(err)
	defer tx.Rollback()
	collateAndMergeOnce(t, d, tx, kv.Step(0), false)
	collateAndMergeOnce(t, d, tx, kv.Step(1), false)
	require.NoError(tx.Commit())

	// Files now cover the key with latest value V1.
	dt = d.beginForTests()
	require.Greater(dt.files.EndTxNum(), uint64(0), "files should exist")
	dt.Close()

	// Leave only the stale step 0 entry (V0) in DB.
	tx, err = db.BeginRw(ctx)
	require.NoError(err)
	defer tx.Rollback()
	require.NoError(tx.Delete(d.ValuesTable, valsKey(nil, key[:], 1)))
	require.NoError(tx.Commit())

	// debugIteratePrefixLatest should return V1 (from files),
	// not V0 (from the stale DB entry at step 0).
	roTx, err := db.BeginRo(ctx)
	require.NoError(err)
	defer roTx.Rollback()

	dt = d.beginForTests()
	defer dt.Close()

	var gotVal []byte
	var ramIter btree2.MapIter[string, []dataWithTxNum]
	err = dt.debugIteratePrefixLatest(prefix, ramIter, func(k, v []byte) (bool, error) {
		if bytes.Equal(k, key[:]) {
			gotVal = bytes.Clone(v)
		}
		return true, nil
	}, roTx)
	require.NoError(err)

	require.Equal(v1[:], gotVal,
		"file value (V1) must win over stale DB value (V0) when DB step is within file range")
}

// TestDomainLatestIterFile_PrefersFilesOverDB verifies that DomainLatestIterFile
// (used by DebugRangeLatest) skips DB entries whose step falls within the file
// range, so file values are returned instead of stale DB data.
//
// This is the DomainLatestIterFile counterpart to
// TestDomain_IteratePrefix_PrefersFilesOverDB which tests debugIteratePrefixLatest.
func TestDomainLatestIterFile_PrefersFilesOverDB(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	ctx := context.Background()
	require := require.New(t)

	stepSize := uint64(16)
	db, d := testDbAndDomainOfStep(t, statecfg.Schema.AccountsDomain, stepSize)

	// Write a key at step 0 (txNum=1) with V0, then at step 1 (txNum=17) with V1.
	var key [8]byte
	key[0] = 0x01
	key[7] = 0x01

	var v0, v1 [8]byte
	v0[7] = 0xAA
	v1[7] = 0xBB

	tx, err := db.BeginRw(ctx)
	require.NoError(err)
	defer tx.Rollback()

	dt := d.beginForTests()
	writer := dt.NewWriter(db)

	require.NoError(writer.PutWithPrev(key[:], v0[:], 1, nil))
	require.NoError(writer.Flush(ctx, tx))

	require.NoError(writer.PutWithPrev(key[:], v1[:], 17, v0[:]))
	require.NoError(writer.Flush(ctx, tx))

	writer.Close()
	dt.Close()
	require.NoError(tx.Commit())

	// Build files for steps 0 and 1 without pruning.
	tx, err = db.BeginRw(ctx)
	require.NoError(err)
	defer tx.Rollback()
	collateAndMergeOnce(t, d, tx, kv.Step(0), false)
	collateAndMergeOnce(t, d, tx, kv.Step(1), false)
	require.NoError(tx.Commit())

	// Files now cover the key with latest value V1.
	dt = d.beginForTests()
	require.Greater(dt.files.EndTxNum(), uint64(0), "files should exist")
	dt.Close()

	// Leave only the stale step 0 entry (V0) in DB.
	tx, err = db.BeginRw(ctx)
	require.NoError(err)
	defer tx.Rollback()
	require.NoError(tx.Delete(d.ValuesTable, valsKey(nil, key[:], 1)))
	require.NoError(tx.Commit())

	// DebugRangeLatest (which uses DomainLatestIterFile) should return V1
	// (from files), not V0 (from the stale DB entry at step 0).
	roTx := beginRo(t, db)

	dt = d.beginForTests()
	defer dt.Close()

	iter, err := dt.DebugRangeLatest(roTx, nil, nil, kv.Unlim)
	require.NoError(err)
	defer iter.Close()

	var gotVal []byte
	for iter.HasNext() {
		k, v, err := iter.Next()
		require.NoError(err)
		if bytes.Equal(k, key[:]) {
			gotVal = bytes.Clone(v)
		}
	}

	require.Equal(v1[:], gotVal,
		"file value (V1) must win over stale DB value (V0) when DB step is within file range")
}

func TestDomainBTreeCursorError(t *testing.T) {
	db, d := testDbAndDomain(t)
	require.NoError(t, db.UpdateNosync(t.Context(), func(tx kv.RwTx) error {
		for step, keys := range []string{"a", "ab", "abc"} {
			for _, k := range []byte(keys) {
				require.NoError(t, tx.Put(d.ValuesTable, valsKey(nil, []byte{k}, kv.Step(step)), []byte{k}))
			}
		}
		return nil
	}))
	buildBtIndexSteps(t, db, d, 4*d.stepSize)
	tx := beginRo(t, db)
	dt := d.beginForTests()
	defer dt.Close()
	require.Len(t, dt.files, 3)

	full := dt.reusableReader(2)
	dt.dataReaders[2] = dt.dataReader(dt.files[0].src.decompressor)
	it, err := dt.DebugRangeLatestFromFiles(nil, nil, kv.Unlim)
	if it != nil {
		it.Close()
	}
	assert.ErrorContains(t, err, "pair 1/3 key not found")

	history := &testCursorDupSort{}
	roTx := &testTx{cursor: &testCursor{}, dupCursor: history}
	_, err = dt.RangeAsOf(t.Context(), roTx, nil, nil, dt.files.EndTxNum(), order.Asc, kv.Unlim)
	require.ErrorContains(t, err, "pair 1/3 key not found")
	require.Equal(t, 1, history.closed)

	var ram btree2.MapIter[string, []dataWithTxNum]
	err = dt.debugIteratePrefixLatest(nil, ram, func(k, v []byte) (bool, error) {
		return true, nil
	}, tx)
	assert.ErrorContains(t, err, "pair 1/3 key not found")

	dt.dataReaders[2] = dt.dataReader(dt.files[1].src.decompressor)
	for _, limit := range []int{kv.Unlim, 1} {
		it, err = dt.DebugRangeLatest(tx, nil, nil, limit)
		require.NoError(t, err)
		require.True(t, it.HasNext())
		_, _, err = it.Next()
		require.ErrorContains(t, err, "pair 2/3 key not found")
		assert.True(t, it.HasNext())
		k, v, retryErr := it.Next()
		it.Close()
		assert.ErrorIs(t, retryErr, err)
		assert.Nil(t, k)
		assert.Nil(t, v)
	}

	dt.dataReaders[2] = full
	it, err = dt.DebugRangeLatestFromFiles(nil, nil, kv.Unlim)
	require.NoError(t, err)
	defer it.Close()
	var keys []byte
	for it.HasNext() {
		k, _, err := it.Next()
		require.NoError(t, err)
		keys = append(keys, k...)
	}
	require.Equal(t, "abc", string(keys))
}

func TestWalkLatestInDB(t *testing.T) {
	db, d := testDbAndDomainOfStep(t, statecfg.Schema.CommitmentDomain, 10)
	tx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	for _, row := range []struct {
		step   kv.Step
		key, v string
	}{
		{1, "b", "in files"},
		{1, "e", "in files"},
		{2, "a", "out of range"},
		{2, "b", "old"},
		{2, "c", "old"},
		{2, "d", "only"},
		{4, "b", "new"},
		{4, "c", ""},
		{4, "f", "out of range"},
	} {
		require.NoError(t, tx.Put(d.ValuesTable, valsKey(nil, []byte(row.key), row.step), []byte(row.v)))
	}
	dt := d.beginForTests()
	defer dt.Close()
	dt.files = visibleFiles{{endTxNum: 20}}
	defer func() { dt.files = nil }()
	at := &AggregatorRoTx{}
	at.d[kv.CommitmentDomain] = dt

	walk := func(limit int) (got []string) {
		require.NoError(t, at.WalkLatestInDB(kv.CommitmentDomain, []byte("b"), []byte("f"), tx, func(k, v []byte) bool {
			got = append(got, string(k)+"="+string(v))
			return len(got) < limit
		}))
		return got
	}
	require.Equal(t, []string{"b=new", "c=", "d=only"}, walk(10))
	require.Equal(t, []string{"b=new"}, walk(1))
}

// Coordinates.a_writable_row_outranks_the_file_only_when_stamped_with_the_steps_last_txNum,
// for a LargeValues domain and for both directions at once: a DB row above the
// files horizon must beat the file entry it supersedes, while a stale row below
// the horizon must lose to it.
//
// It takes two keys to reach advanceLargeValsDBCursor at all. initCursorOnDB
// pushes the first row at or above the horizon and stops, so the advance runs
// only once a second qualifying key is there to move on to.
func TestDomainLatestIterFile_LargeValues_ADbRowAboveTheHorizonWins(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}
	t.Parallel()

	ctx := context.Background()
	require := require.New(t)

	stepSize := uint64(16)
	db, d := testDbAndDomainOfStep(t, statecfg.Schema.CodeDomain, stepSize)

	var filed, writable [8]byte
	filed[0], filed[7] = 0x01, 0x01
	writable[0], writable[7] = 0x02, 0x02

	var v0, v1, w0, w1 [8]byte
	v0[7], v1[7], w0[7], w1[7] = 0xAA, 0xBB, 0xCC, 0xDD

	tx, err := db.BeginRw(ctx)
	require.NoError(err)
	defer tx.Rollback()

	dt := d.beginForTests()
	writer := dt.NewWriter(db)
	require.NoError(writer.PutWithPrev(filed[:], v0[:], 1, nil))
	require.NoError(writer.PutWithPrev(writable[:], w0[:], 2, nil))
	require.NoError(writer.Flush(ctx, tx))
	require.NoError(writer.PutWithPrev(filed[:], v1[:], 17, v0[:]))
	require.NoError(writer.Flush(ctx, tx))
	// Step 2 stays in the writable store: no file is built for it.
	require.NoError(writer.PutWithPrev(writable[:], w1[:], 33, w0[:]))
	require.NoError(writer.Flush(ctx, tx))
	writer.Close()
	dt.Close()
	require.NoError(tx.Commit())

	tx, err = db.BeginRw(ctx)
	require.NoError(err)
	defer tx.Rollback()
	collateAndMergeOnce(t, d, tx, kv.Step(0), false)
	collateAndMergeOnce(t, d, tx, kv.Step(1), false)
	require.NoError(tx.Commit())

	dt = d.beginForTests()
	filesEnd := dt.files.EndTxNum()
	dt.Close()
	require.Equal(2*stepSize, filesEnd, "files must stop at the step-2 boundary")

	// Leave only the stale step-0 row for the filed key, so its DB row sits
	// below the horizon while the other key's step-2 row sits above it.
	tx, err = db.BeginRw(ctx)
	require.NoError(err)
	defer tx.Rollback()
	require.NoError(tx.Delete(d.ValuesTable, valsKey(nil, filed[:], kv.Step(1))))
	require.NoError(tx.Commit())

	roTx := beginRo(t, db)
	dt = d.beginForTests()
	defer dt.Close()

	iter, err := dt.DebugRangeLatest(roTx, nil, nil, kv.Unlim)
	require.NoError(err)
	defer iter.Close()

	got := map[string][]byte{}
	for iter.HasNext() {
		k, v, err := iter.Next()
		require.NoError(err)
		got[string(k)] = bytes.Clone(v)
	}

	require.Equal(v1[:], got[string(filed[:])],
		"a DB row below the files horizon is stale: the file value must win")
	require.Equal(w1[:], got[string(writable[:])],
		"a DB row above the files horizon is newer than any file entry: it must win")
}

// Coordinates.a_writable_row_outranks_the_file_only_when_stamped_with_the_steps_last_txNum,
// under the horizon that makes the two stamps differ.
//
// A step-aligned horizon cannot tell them apart: the step's first txNum and the
// horizon coincide, so either stamp admits the row. Only a horizon inside a
// step separates them — the step's first txNum falls below it and drops a row
// the files do not answer for, while the step's last txNum keeps it. The
// horizon is set directly because a mid-step one is the product of a mode-C or
// mode-D unwind, not of collation.
func TestDbCursorsAreStampedWithTheStepsLastTxNum(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	require := require.New(t)

	const stepSize = 16
	const straddledStep = kv.Step(1)
	db, d := testDbAndDomainOfStep(t, statecfg.Schema.CodeDomain, stepSize)

	var first, second [8]byte
	first[0], first[7] = 0x01, 0x01
	second[0], second[7] = 0x02, 0x02

	var v, w [8]byte
	v[7], w[7] = 0xAA, 0xBB

	tx, err := db.BeginRw(ctx)
	require.NoError(err)
	defer tx.Rollback()
	dt := d.beginForTests()
	writer := dt.NewWriter(db)
	require.NoError(writer.PutWithPrev(first[:], v[:], straddledStep.ToTxNum(stepSize)+1, nil))
	require.NoError(writer.PutWithPrev(second[:], w[:], straddledStep.ToTxNum(stepSize)+2, nil))
	require.NoError(writer.Flush(ctx, tx))
	writer.Close()
	dt.Close()
	require.NoError(tx.Commit())

	roTx := beginRo(t, db)
	dt = d.beginForTests()
	defer dt.Close()

	var h CursorHeap
	heap.Init(&h)
	defer func() {
		for _, ci := range h {
			ci.dbCursor.Close()
		}
	}()
	inRange := func([]byte) bool { return true }
	require.NoError(dt.pushDBCursors(&h, roTx, nil, inRange))
	require.Equal(1, h.Len(), "one cursor for the one step holding rows")

	item := heap.Pop(&h).(*CursorItem)
	require.Equal(first[:], item.key)
	require.Equal(straddledStep.LastTxNum(stepSize), item.endTxNum)

	require.NoError(item.advanceDB(&h, inRange))
	require.Equal(1, h.Len(), "the advance must carry the same stamp to the next key")

	item = heap.Pop(&h).(*CursorItem)
	require.Equal(second[:], item.key)
	require.Equal(straddledStep.LastTxNum(stepSize), item.endTxNum)
}
