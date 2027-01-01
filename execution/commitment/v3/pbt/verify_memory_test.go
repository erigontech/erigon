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

package pbt

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"runtime"
	"slices"
	"sort"
	"sync/atomic"
	"testing"
	"time"

	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/commitment/eip8297"
	"github.com/stretchr/testify/require"
)

type pbinVerifyMemoryContext struct {
	records map[string][]byte
	reads   atomic.Int64
}

func (c *pbinVerifyMemoryContext) Branch(key []byte) ([]byte, kv.Step, error) {
	c.reads.Add(1)
	return bytes.Clone(c.records[string(key)]), 0, nil
}

func (c *pbinVerifyMemoryContext) PutBranch(key, data, _ []byte) error {
	if len(data) == 0 {
		delete(c.records, string(key))
		return nil
	}
	c.records[string(key)] = bytes.Clone(data)
	return nil
}

func (c *pbinVerifyMemoryContext) Account([]byte) (*commitment.Update, error) {
	return nil, nil
}

func (c *pbinVerifyMemoryContext) Storage([]byte) (*commitment.Update, error) {
	return nil, nil
}

func TestPBinVerifierWithoutRecordsDoesNotAllocateBucketKeyIndex(t *testing.T) {
	ctx := &pbinVerifyMemoryContext{records: make(map[string][]byte)}
	trie := NewTrie(ctx)
	_, err := trie.Process([]Op{{Key: trieCodeKey(0, 0, 1), Value: testTrieValue(1)}})
	require.NoError(t, err)
	verifier := trie.newVerifier()
	require.NoError(t, verifier.verify())
	require.Nil(t, verifier.verifiedBucketKeys)
}

type pbinRangeContext struct {
	commitment.PatriciaContext
	records   map[string][]byte
	emitted   *atomic.Uint64
	afterEmit func(uint64, uint64)
}

func (c *pbinRangeContext) ReadVerifyRange(from, to []byte, emit func([]byte, []byte) error) (uint64, error) {
	keys := make([]string, 0, len(c.records))
	for key := range c.records {
		if bytes.Compare([]byte(key), from) >= 0 && bytes.Compare([]byte(key), to) < 0 {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	var count, size uint64
	for _, key := range keys {
		data := bytes.Clone(c.records[key])
		if err := emit([]byte(key), data); err != nil {
			return count, err
		}
		count++
		size += uint64(len(key) + len(data))
		if c.emitted != nil {
			c.emitted.Add(1)
		}
		if c.afterEmit != nil {
			c.afterEmit(count, size)
		}
	}
	return count, nil
}

func TestPBinReleasedTaskRowsUnreachable(t *testing.T) {
	corpus := newParallelRoundCorpus(t, parallelRoundTestShape)
	base := &trieTestContext{records: corpus.snapshot}
	verifier := NewTrie(base).newVerifier()
	root, err := verifier.loadRoot()
	require.NoError(t, err)
	var paths []eip8297.Bitpath
	require.NoError(t, verifier.collectChainPaths(root.row, &paths, make(map[string]struct{})))
	require.NotEmpty(t, paths)
	stats := new(VerifyStats)
	verifier.SetVerifyStats(stats)
	require.NoError(t, verifier.verifyChains(t.Context(), 2, func(context.Context) (commitment.PatriciaContext, func()) {
		return &pbinRangeContext{PatriciaContext: base, records: corpus.snapshot}, nil
	}))
	require.Greater(t, len(verifier.verifiedChains), 2)
	require.Equal(t, stats.TaskRowsLoaded.Load(), stats.TaskRowsReleased.Load())
	require.Zero(t, stats.LiveRows.Load())

	released := NewTrie(base).newVerifier()
	released.ctx = &pbinRangeContext{PatriciaContext: base, records: corpus.snapshot}
	var finalized atomic.Uint64
	require.NoError(t, released.loadVerifyRows(paths[0]))
	for _, data := range released.verifyRows {
		counter := &finalized
		runtime.SetFinalizer(&data[0], func(*byte) { counter.Add(1) })
	}
	emitted := uint64(len(released.verifyRows))
	released.releaseVerifyRows()
	require.Positive(t, emitted)
	for range 10 {
		runtime.GC()
		time.Sleep(10 * time.Millisecond)
	}
	retained := emitted - finalized.Load()
	runtime.KeepAlive(released)
	require.Zero(t, retained, "released task row buffers remain reachable: retained=%d, emitted=%d, finalized=%d, rows_live=%d", retained, emitted, finalized.Load(), stats.LiveRows.Load())
}

func TestPBinLiveRowsDuringLoad(t *testing.T) {
	const (
		holdChunkBytes = 1 << 20
		rowValueBytes  = 1 << 19
	)
	corpus := newParallelRoundCorpus(t, parallelRoundTestShape)
	base := &trieTestContext{records: corpus.snapshot}
	verifier := NewTrie(base).newVerifier()
	root, err := verifier.loadRoot()
	require.NoError(t, err)
	var paths []eip8297.Bitpath
	require.NoError(t, verifier.collectChainPaths(root.row, &paths, make(map[string]struct{})))
	require.NotEmpty(t, paths)
	stats := new(VerifyStats)
	verifier.SetVerifyStats(stats)
	records := make(map[string][]byte)
	for key := range corpus.snapshot {
		path, err := eip8297.DecodeBitPath([]byte(key))
		if err == nil && path.BitLen >= paths[0].BitLen && path.HasPrefix(&paths[0]) {
			records[key] = make([]byte, rowValueBytes)
		}
	}
	var actualRows, actualBytes, liveRows, liveBytes uint64
	verifier.ctx = &pbinRangeContext{PatriciaContext: base, records: records, afterEmit: func(rows, size uint64) {
		actualRows, actualBytes = rows, size
		liveRows, liveBytes = stats.LiveRows.Load(), stats.LiveBytes.Load()
	}}
	require.NoError(t, verifier.loadVerifyRows(paths[0]))
	defer verifier.releaseVerifyRows()
	require.Positive(t, actualRows)
	require.Greater(t, actualBytes, uint64(holdChunkBytes))
	require.Equal(t, actualRows, verifier.verifyTaskRows)
	require.Less(t, actualRows-liveRows, uint64(holdChunkBytes/rowValueBytes), "during range load: rows_live=%d, retained_rows=%d; bytes_live=%d, retained_bytes=%d", liveRows, actualRows, liveBytes, actualBytes)
	require.Less(t, actualBytes-liveBytes, uint64(holdChunkBytes), "during range load: rows_live=%d, retained_rows=%d; bytes_live=%d, retained_bytes=%d", liveRows, actualRows, liveBytes, actualBytes)
	require.Equal(t, verifier.verifyTaskRows, stats.LiveRows.Load())
	require.Equal(t, verifier.verifyTaskBytes, stats.LiveBytes.Load())
}

func pbinLargeChainContext(t *testing.T, slots int) *trieTestContext {
	t.Helper()
	ops := []Op{
		{Key: accountKey(0, 0), Value: testTrieValue(1)},
		{Key: trieCodeKey(0, 0, 1), Value: testTrieValue(1)},
	}
	value := eip8297.EncodeStorageValue([]byte{1})
	var digests eip8297.DigestCache
	var slot [32]byte
	addStorage := func(address byte, count int) {
		for i := range count {
			binary.BigEndian.PutUint64(slot[23:31], uint64(i+1))
			ops = append(ops, Op{Key: digests.StorageKey(bytes.Repeat([]byte{address}, 20), slot[:]), Value: value})
		}
	}
	addStorage(0x11, slots)
	addStorage(0x22, 2)
	slices.SortFunc(ops, func(a, b Op) int { return bytes.Compare(a.Key, b.Key) })
	ctx := newTrieTestContext()
	_, err := NewTrie(ctx).Process(ops)
	require.NoError(t, err)
	return ctx
}

type pbinCountedRangeContext struct {
	*pbinRangeContext
	referenced uint64
	failAfter  int
}

var errPBinRangeRead = errors.New("range read failed")

func (c *pbinCountedRangeContext) VerifyKeyCount(referenced uint64) error {
	c.referenced = referenced
	return nil
}

func (c *pbinCountedRangeContext) ReadVerifyRange(from, to []byte, emit func([]byte, []byte) error) (uint64, error) {
	rows := 0
	return c.pbinRangeContext.ReadVerifyRange(from, to, func(key, value []byte) error {
		if rows++; c.failAfter != 0 && rows > c.failAfter {
			return errPBinRangeRead
		}
		return emit(key, value)
	})
}

func pbinVerifyRanges(records map[string][]byte, stats *VerifyStats, limit uint64, failAfter int) (uint64, error) {
	view := func() *pbinCountedRangeContext {
		base := &trieTestContext{records: records}
		return &pbinCountedRangeContext{pbinRangeContext: &pbinRangeContext{PatriciaContext: base, records: records}, failAfter: failAfter}
	}
	main := view()
	trie := NewTrie(main)
	trie.verifyRowByteLimit = limit
	trie.SetVerifyStats(stats)
	err := trie.VerifyContext(context.Background(), 2, func(context.Context) (commitment.PatriciaContext, func()) {
		return view(), nil
	})
	return main.referenced, err
}

func TestPBinVerifyBoundsBufferedRowsOfLargeChain(t *testing.T) {
	const (
		limit            = 1 << 20
		maxBufferedBytes = 3 << 20
	)
	ctx := pbinLargeChainContext(t, 60_000)
	var stored uint64
	for key, data := range ctx.records {
		stored += uint64(len(key) + len(data))
	}
	require.Greater(t, stored, uint64(maxBufferedBytes))

	stats := new(VerifyStats)
	_, err := pbinVerifyRanges(ctx.records, stats, limit, 0)
	require.NoError(t, err)
	require.Equal(t, uint64(2), stats.TaskWorkers.Load())
	require.Zero(t, stats.PointLookups.Load())
	require.Zero(t, stats.LiveBytes.Load())
	require.Less(t, stats.PeakBytes.Load(), uint64(maxBufferedBytes), "peak buffered bytes=%d, stored bytes=%d", stats.PeakBytes.Load(), stored)
}

func pbinStreamedCorpus(t *testing.T) *trieTestContext {
	t.Helper()
	var digests eip8297.DigestCache
	var ops []Op
	var slot [32]byte
	address := func(contract uint16) []byte {
		var a [20]byte
		binary.BigEndian.PutUint16(a[:], contract)
		return a[:]
	}
	addStorage := func(contract uint16, number uint64) {
		binary.BigEndian.PutUint64(slot[24:], number)
		ops = append(ops, Op{Key: digests.StorageKey(address(contract), slot[:]), Value: eip8297.EncodeStorageValue([]byte{1})})
	}
	for i := range 3000 {
		ops = append(ops, Op{Key: digests.AccountKey(address(uint16(i)), 0), Value: testTrieValue(1)})
	}
	sharedByte := digests.AccountStoragePrefix(address(1))[1]
	var neighbours []uint16
	for contract := uint16(10); len(neighbours) < 2; contract++ {
		if digests.AccountStoragePrefix(address(contract))[1] == sharedByte {
			neighbours = append(neighbours, contract)
		}
	}
	addStorage(1, 64)
	addStorage(neighbours[0], 64)
	addStorage(neighbours[0], 65)
	for i := range uint64(600) {
		addStorage(neighbours[1], (i+1)<<8)
		addStorage(2, i+64)
	}
	slices.SortFunc(ops, func(a, b Op) int { return bytes.Compare(a.Key, b.Key) })
	ctx := newTrieTestContext()
	_, err := NewTrie(ctx).Process(ops)
	require.NoError(t, err)
	return ctx
}

func pbinChainPaths(t *testing.T, ctx *trieTestContext) []eip8297.Bitpath {
	t.Helper()
	probe := NewTrie(ctx).newVerifier()
	root, err := probe.loadRoot()
	require.NoError(t, err)
	var chains []eip8297.Bitpath
	require.NoError(t, probe.collectChainPaths(root.row, &chains, make(map[string]struct{})))
	require.Greater(t, len(chains), 2)
	return chains
}

func TestPBinVerifyStreamedChainLookahead(t *testing.T) {
	ctx := pbinStreamedCorpus(t)
	worker := func(records map[string][]byte, emitted *atomic.Uint64) *Trie {
		verifier := NewTrie(&pbinRangeContext{PatriciaContext: ctx, records: records, emitted: emitted}).newVerifier()
		verifier.verifyRowByteLimit = 1
		return verifier
	}
	for _, path := range pbinChainPaths(t, ctx) {
		verifier := worker(ctx.records, nil)
		buffered := 0
		verifier.verifyProgress = func([]byte) { buffered = max(buffered, len(verifier.verifyRows)) }
		require.NoError(t, verifier.verifyChain(path).err)
		require.Less(t, buffered, 8, "chain %d bits", path.BitLen)

		key, err := rowKeyForPath(&path)
		require.NoError(t, err)
		records := maps.Clone(ctx.records)
		delete(records, string(key))
		var emitted atomic.Uint64
		require.ErrorContains(t, worker(records, &emitted).verifyChain(path).err, "is missing")
		require.Less(t, emitted.Load(), uint64(8), "chain %d bits read past its missing row", path.BitLen)
	}
}

func TestPBinVerifyAncestorKeyAfterDescendants(t *testing.T) {
	ops := []Op{{Key: trieCodeKey(0x12, 0, 1), Value: testTrieValue(1)}}
	for i := range 256 {
		for _, last := range []byte{0, 0x80} {
			key := trieCodeKey(0xab, 0x50, 1)
			key[4], key[5] = byte(i), last
			ops = append(ops, Op{Key: key, Value: testTrieValue(1)})
		}
	}
	ops = append(ops, Op{Key: trieCodeKey(0xab, 0x51, 1), Value: testTrieValue(1)})
	ctx := newTrieTestContext()
	_, err := NewTrie(ctx).Process(ops)
	require.NoError(t, err)

	parent := eip8297.PathFromBits([]byte{eip8297.CodeZone, 0xab, 0x50}, 20)
	parentKey, err := EncodeRowKey(&parent)
	require.NoError(t, err)
	require.Equal(t, []byte{eip8297.CodeZone, 0xab, 0x50, 4}, parentKey)
	require.Contains(t, ctx.records, string(parentKey))
	var descendants uint64
	for key := range ctx.records {
		if bytes.HasPrefix([]byte(key), parentKey[:3]) && key < string(parentKey) {
			descendants++
		}
	}
	require.Greater(t, descendants, uint64(256))

	verify := func(stored, ranged map[string][]byte, failAfter int) (verifiedChain, int, uint64) {
		stats := new(VerifyStats)
		view := &pbinRangeContext{PatriciaContext: &trieTestContext{records: stored}, records: ranged}
		verifier := NewTrie(&pbinCountedRangeContext{pbinRangeContext: view, failAfter: failAfter}).newVerifier()
		verifier.verifyRowByteLimit = 1
		verifier.SetVerifyStats(stats)
		buffered := 0
		verifier.verifyProgress = func([]byte) { buffered = max(buffered, len(verifier.verifyRows)) }
		chain := verifier.verifyChain(parent)
		require.Zero(t, stats.LiveRows.Load())
		require.Zero(t, stats.LiveBytes.Load())
		return chain, buffered, stats.PointLookups.Load()
	}

	chain, buffered, lookups := verify(ctx.records, ctx.records, 0)
	require.NoError(t, chain.err)
	require.Less(t, buffered, 8)
	require.Equal(t, descendants+1, chain.referencedKeys)
	require.Equal(t, uint64(17), lookups)

	without := maps.Clone(ctx.records)
	delete(without, string(parentKey))
	changed := maps.Clone(ctx.records)
	changed[string(parentKey)] = append(bytes.Clone(changed[string(parentKey)]), 0)
	deep := eip8297.PathFromBits([]byte{eip8297.CodeZone, 0xab, 0x50, 0, 0, 0, 0}, 56)
	extraKey, err := EncodeRowKey(&deep)
	require.NoError(t, err)
	require.NotContains(t, ctx.records, string(extraKey))
	extra := maps.Clone(ctx.records)
	extra[string(extraKey)] = ctx.records[string(parentKey)]

	for _, tc := range []struct {
		name           string
		stored, ranged map[string][]byte
		failAfter      int
		want           string
	}{
		{"missing", without, without, 0, "is missing"},
		{"extra", extra, extra, 0, "unreferenced verification row"},
		{"absent from range", ctx.records, without, 0, "does not match its range"},
		{"changed in range", ctx.records, changed, 0, "does not match its range"},
		{"range failure", ctx.records, ctx.records, 3, errPBinRangeRead.Error()},
	} {
		chain, _, _ := verify(tc.stored, tc.ranged, tc.failAfter)
		require.ErrorContains(t, chain.err, tc.want, tc.name)
	}
}

func TestPBinVerifyStopsAtOrphanRun(t *testing.T) {
	ctx := newTrieTestContext()
	var ops []Op
	for _, b := range []byte{0x60, 0x61, 0xf0} {
		ops = append(ops, Op{Key: trieCodeKey(0xab, b, 1), Value: testTrieValue(1)})
	}
	_, err := NewTrie(ctx).Process(ops)
	require.NoError(t, err)
	parent := eip8297.PathFromBits([]byte{eip8297.CodeZone, 0xab}, 16)
	root, err := EncodeRowKey(&parent)
	require.NoError(t, err)
	require.Contains(t, ctx.records, string(root))
	var emitted atomic.Uint64
	verify := func() error {
		v := NewTrie(&pbinRangeContext{PatriciaContext: ctx, records: ctx.records, emitted: &emitted}).newVerifier()
		v.verifyRowByteLimit = 1
		return v.verifyChain(parent).err
	}
	require.NoError(t, verify())
	emitted.Store(0)
	for i := range 128 {
		p := eip8297.PathFromBits([]byte{eip8297.CodeZone, 0xab, 0x10, byte(i)}, 32)
		key, err := EncodeRowKey(&p)
		require.NoError(t, err)
		ctx.records[string(key)] = ctx.records[string(root)]
	}
	require.ErrorContains(t, verify(), "unreferenced verification row")
	require.Less(t, emitted.Load(), uint64(8))
}

func TestPBinVerifyStreamedRows(t *testing.T) {
	ctx := pbinStreamedCorpus(t)
	chains := pbinChainPaths(t, ctx)
	keys := slices.Sorted(maps.Keys(ctx.records))

	for _, limit := range []uint64{1, 0} {
		t.Run(fmt.Sprintf("limit=%d", limit), func(t *testing.T) {
			verify := func(records map[string][]byte, failAfter int) (uint64, error) {
				stats := new(VerifyStats)
				referenced, err := pbinVerifyRanges(records, stats, limit, failAfter)
				require.Zero(t, stats.LiveRows.Load())
				require.Zero(t, stats.LiveBytes.Load())
				require.Equal(t, stats.TaskRowsLoaded.Load(), stats.TaskRowsReleased.Load())
				return referenced, err
			}
			referenced, err := verify(ctx.records, 0)
			require.NoError(t, err)
			require.Equal(t, uint64(len(ctx.records)), referenced)

			_, err = verify(ctx.records, 3)
			require.ErrorIs(t, err, errPBinRangeRead)

			for i := 0; i < len(chains); i += 7 {
				for _, fill := range []uint64{0, 1} {
					extra := chains[i]
					for extra.BitLen < 400 {
						bit := eip8297.PathFromBits([]byte{byte(fill) << 7}, 1)
						extra.Append(&bit)
					}
					key, err := EncodeRowKey(&extra)
					require.NoError(t, err)
					require.NotContains(t, ctx.records, string(key))
					records := maps.Clone(ctx.records)
					records[string(key)] = ctx.records[keys[0]]
					_, err = verify(records, 0)
					require.ErrorContains(t, err, "unreferenced verification row")
				}
			}

			for i := 0; i < len(keys); i += 13 {
				records := maps.Clone(ctx.records)
				delete(records, keys[i])
				_, err = verify(records, 0)
				require.ErrorContains(t, err, "is missing", "removed row %x", keys[i])
			}
		})
	}
}
