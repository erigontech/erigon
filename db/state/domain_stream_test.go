package state

import (
	"bytes"
	"container/heap"
	"context"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	btree2 "github.com/tidwall/btree"

	"github.com/erigontech/erigon/common/background"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/commitment/eip8297"
	"github.com/erigontech/erigon/execution/commitment/v3/pbt"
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

func TestCommitmentDomain_DebugRangeLatestOffsetsSkipPrefix(t *testing.T) {
	db, d := testDbAndDomainOfStep(t, statecfg.Schema.CommitmentBinDomain, 16)
	ctx := t.Context()
	tx, err := db.BeginRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	domainRoTx := d.beginForTests()
	writer := domainRoTx.NewWriter(db)
	for keyNum := range 31 {
		path := eip8297.Bitpath{BitLen: 16}
		prefix := uint64(keyNum%15 + 1)
		value := (prefix << 12) | uint64(keyNum)
		for bit := int16(0); bit < path.BitLen; bit++ {
			path.SetBitAt(bit, value>>uint(path.BitLen-1-bit)&1)
		}
		key, keyErr := pbt.EncodeRowKey(&path)
		require.NoError(t, keyErr)
		require.NoError(t, writer.PutWithPrev(key, []byte{byte(keyNum + 100)}, uint64(keyNum+1), nil))
	}
	require.NoError(t, writer.Flush(ctx, tx))
	writer.Close()
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	_, _, _, err = domainRoTx.DebugRangeLatestVerifyData(cancelled, tx, pbt.GlobalRootKey(), 4, 1)
	require.ErrorIs(t, err, context.Canceled)
	domainRoTx.Close()
	collateAndMerge(t, tx, d, 160)
	require.NoError(t, tx.Commit())

	readTx, err := db.BeginRo(ctx)
	require.NoError(t, err)
	defer readTx.Rollback()
	domainRoTx = d.beginForTests()
	defer domainRoTx.Close()
	all, err := domainRoTx.DebugRangeLatestFromFiles(nil, nil, kv.Unlim)
	require.NoError(t, err)
	var keys [][]byte
	for all.HasNext() {
		key, _, nextErr := all.Next()
		require.NoError(t, nextErr)
		keys = append(keys, key)
	}
	all.Close()
	require.Greater(t, len(keys), 1)
	firstPath, err := eip8297.DecodeBitPath(keys[0])
	require.NoError(t, err)
	starts := [][]byte{keys[0]}
	for _, key := range keys[1:] {
		path, pathErr := eip8297.DecodeBitPath(key)
		require.NoError(t, pathErr)
		if path.Words[0]>>60 != firstPath.Words[0]>>60 {
			starts = append(starts, key)
			break
		}
	}
	require.Len(t, starts, 2)
	_, _, _, err = domainRoTx.DebugRangeLatestVerifyData(cancelled, nil, pbt.GlobalRootKey(), 4, 1)
	require.ErrorIs(t, err, context.Canceled)
	prefixOffsets, fileEnds, _, err := domainRoTx.DebugRangeLatestVerifyData(ctx, readTx, pbt.GlobalRootKey(), 4, 1)
	require.NoError(t, err)
	offsets := make([][]uint64, len(starts))
	for i, start := range starts {
		offsets[i] = make([]uint64, len(fileEnds))
		copy(offsets[i], fileEnds)
		path, pathErr := eip8297.DecodeBitPath(start)
		require.NoError(t, pathErr)
		for fileIndex, offset := range prefixOffsets[path.Words[0]>>60] {
			if offset != ^uint64(0) {
				offsets[i][fileIndex] = offset
			}
		}
	}
	require.Len(t, offsets, len(starts))
	var skipped bool
	for fileIndex := range offsets[0] {
		if offsets[1][fileIndex] > offsets[0][fileIndex] {
			skipped = true
			break
		}
	}
	require.True(t, skipped, "later task must start after the earlier task: offsets=%v", offsets)
	it, err := domainRoTx.DebugRangeLatestWithOffsets(readTx, starts[1], nil, kv.Unlim, offsets[1])
	require.NoError(t, err)
	defer it.Close()
	require.True(t, it.HasNext())
	first, _, err := it.Next()
	require.NoError(t, err)
	require.Equal(t, starts[1], first)
	endOffsets := make([]uint64, len(offsets[0]))
	for fileIndex := range endOffsets {
		endOffsets[fileIndex] = uint64(domainRoTx.reusableReader(fileIndex).DataLen())
	}
	empty, err := domainRoTx.DebugRangeLatestWithOffsets(readTx, starts[0], nil, kv.Unlim, endOffsets)
	require.NoError(t, err)
	defer empty.Close()
	require.False(t, empty.HasNext(), "range reader rescanned a file after its end offset")
	if len(fileEnds) > 1 {
		partialOffsets := append([]uint64(nil), fileEnds...)
		partialOffsets[0] = 0
		partial, err := domainRoTx.DebugRangeLatestWithOffsets(readTx, starts[0], nil, kv.Unlim, partialOffsets)
		require.NoError(t, err)
		defer partial.Close()
		var partialKeys [][]byte
		firstFileStamp := domainRoTx.files[0].endTxNum - 1
		for partial.HasNext() {
			key, _, nextErr := partial.Next()
			require.NoError(t, nextErr)
			require.Equal(t, firstFileStamp, partial.Stamp())
			partialKeys = append(partialKeys, key)
		}
		seen := make(map[string]struct{}, len(partialKeys))
		for _, key := range partialKeys {
			seen[string(key)] = struct{}{}
		}
		require.Len(t, seen, len(partialKeys))
	}
}

func TestCursorHeapPriority_MaxUint64TieBreak(t *testing.T) {
	t.Parallel()
	// Reproduces the exact scenario from #20246: RAM and DB both use
	// math.MaxUint64 as endTxNum in debugIteratePrefixLatest.
	// RAM must win so DomainDelPrefix picks up the current uncommitted value.
	var h CursorHeap
	heap.Init(&h)
	heap.Push(&h, &CursorItem{t: DB_CURSOR, key: []byte("key1"), val: []byte("0f"), endTxNum: ^uint64(0), reverse: true})
	heap.Push(&h, &CursorItem{t: RAM_CURSOR, key: []byte("key1"), val: []byte("15"), endTxNum: ^uint64(0), reverse: true})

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
	heap.Push(&h, &CursorItem{t: DB_CURSOR, key: key1, val: []byte{0x0f}, endTxNum: ^uint64(0), reverse: true})
	heap.Push(&h, &CursorItem{t: RAM_CURSOR, key: key1, val: []byte{0x15}, endTxNum: ^uint64(0), reverse: true})
	heap.Push(&h, &CursorItem{t: DB_CURSOR, key: key2, val: []byte{0xBB}, endTxNum: ^uint64(0), reverse: true})
	heap.Push(&h, &CursorItem{t: RAM_CURSOR, key: key2, val: []byte{0xAA}, endTxNum: ^uint64(0), reverse: true})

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

func TestDomain_FileWalksReturnReadError(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	require := require.New(t)

	db, d := testDbAndDomainOfStep(t, statecfg.Schema.StorageDomain, 16)
	prefix := []byte{0x01, 0x02}
	keys := [][]byte{{0x01, 0x02, 0x01}, {0x01, 0x02, 0x02}, {0x01, 0x02, 0x03}}

	tx, err := db.BeginRw(ctx)
	require.NoError(err)
	defer tx.Rollback()
	dt := d.beginForTests()
	writer := dt.NewWriter(db)
	for _, k := range keys {
		require.NoError(writer.PutWithPrev(k, []byte{0xAA}, 1, nil))
	}
	require.NoError(writer.Flush(ctx, tx))
	writer.Close()
	dt.Close()
	collateAndMergeOnce(t, d, tx, kv.Step(0), true)
	require.NoError(tx.Commit())

	dt = d.beginForTests()
	defer dt.Close()
	require.Len(dt.files, 1)

	// Copy the .kv file without the value of its last key.
	src := dt.files[0].src.decompressor
	r := d.dataReader(src)
	r.Reset(0)
	var lastKeyEnd, wordsLen uint64
	for r.HasNext() {
		_, lastKeyEnd = r.Next(nil)
		wordsLen, _ = r.Skip()
	}
	raw := readFileBytesForTest(t, src.FilePath())
	wordsStart := uint64(src.Size()) - wordsLen
	truncatedPath := filepath.Join(t.TempDir(), src.FileName())
	require.NoError(os.WriteFile(truncatedPath, raw[:wordsStart+lastKeyEnd], 0o600))
	truncated, err := seg.NewDecompressor(truncatedPath)
	require.NoError(err)
	defer truncated.Close()
	dt.dataReaders = []*seg.Reader{d.dataReader(truncated)}

	roTx, err := db.BeginRo(ctx)
	require.NoError(err)
	defer roTx.Rollback()

	var visited int
	var ramIter btree2.MapIter[string, []dataWithTxNum]
	err = dt.debugIteratePrefixLatest(prefix, ramIter, func(k, v []byte) (bool, error) {
		visited++
		return true, nil
	}, roTx)
	require.ErrorContains(err, "val not found")
	require.Positive(visited, "the seek must succeed so the walk reaches the missing value")

	it, err := dt.DebugRangeLatestFromFiles(nil, nil, kv.Unlim)
	require.NoError(err)
	defer it.Close()
	for err == nil && it.HasNext() {
		_, _, err = it.Next()
	}
	require.ErrorContains(err, "val not found")
}

func TestDomain_IteratePrefix_MatchesModel(t *testing.T) {
	t.Parallel()
	const stepSize = uint64(16)
	db, d := testDbAndDomainOfStep(t, statecfg.Schema.StorageDomain, stepSize)
	tx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()

	rnd := rand.New(rand.NewPCG(1, 2))
	model := map[string]string{}
	randomRow := func() (k, v []byte) {
		k = []byte{byte(1 + rnd.IntN(30)), 0, byte(rnd.IntN(20))}
		if rnd.IntN(4) > 0 {
			v = []byte{byte(1 + rnd.IntN(255)), byte(rnd.IntN(255))}
		}
		model[string(k)] = string(v)
		return k, v
	}

	dt := d.beginForTests()
	for _, step := range []uint64{0, 1, 2, 4, 7, 8} { // the DB has step gaps
		w := dt.NewWriter(db)
		for range 40 {
			k, v := randomRow()
			require.NoError(t, w.PutWithPrev(k, v, step*stepSize, nil))
		}
		require.NoError(t, w.Flush(t.Context(), tx))
		w.Close()
	}
	dt.Close()
	for step := range kv.Step(3) {
		require.NoError(t, d.collateBuildIntegrate(t.Context(), step, tx, background.NewProgressSet()))
	}
	var ram btree2.Map[string, []dataWithTxNum]
	for range 40 {
		k, v := randomRow()
		ram.Set(string(k), []dataWithTxNum{{data: []byte("older")}, {data: v}})
	}

	dt = d.beginForTests()
	defer dt.Close()
	require.Len(t, dt.files, 3)
	want := map[string]map[string]string{}
	for k, v := range model {
		if want[k[:2]] == nil {
			want[k[:2]] = map[string]string{}
		}
		want[k[:2]][k] = v
	}
	type row struct{ prefix, k, v []byte }
	var rows []row
	for addr := range byte(33) { // 0, 31 and 32 are outside of the written range
		prefix := []byte{addr, 0}
		tx := &cursorCountingTx{Tx: tx}
		var keys [][]byte
		require.NoError(t, dt.debugIteratePrefixLatest(prefix, ram.Iter(), func(k, v []byte) (bool, error) {
			keys = append(keys, k)
			rows = append(rows, row{prefix, k, v})
			return true, nil
		}, tx))
		require.True(t, slices.IsSortedFunc(keys, bytes.Compare))
		if len(want[string(prefix)]) == 0 {
			require.Equal(t, 1, tx.cursors, "prefix %x: a step without rows must not open a cursor", prefix)
		}
	}
	got := map[string]map[string]string{}
	for _, r := range rows { // read after all walks: later seeks must not overwrite earlier rows
		if got[string(r.prefix)] == nil {
			got[string(r.prefix)] = map[string]string{}
		}
		require.NotContains(t, got[string(r.prefix)], string(r.k))
		got[string(r.prefix)][string(r.k)] = string(r.v)
	}
	require.Equal(t, want, got)
}

type cursorCountingTx struct {
	kv.Tx
	cursors int
}

func (tx *cursorCountingTx) Cursor(table string) (kv.Cursor, error) {
	tx.cursors++
	return tx.Tx.Cursor(table)
}
