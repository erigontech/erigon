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

package changeset_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/state/changeset"
	"github.com/erigontech/erigon/node/ethconfig"
)

func TestNoOverflowPages(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	db := mdbxtest.InMem(t, mdbx.New(dbcfg.ChainDB, log.Root()), dirs.Chaindata).PageSize(ethconfig.DefaultChainDBPageSize).MustOpen()
	t.Cleanup(db.Close)

	ctx := t.Context()
	tx, err := db.BeginRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	k, v := make([]byte, changeset.DiffChunkKeyLen), make([]byte, changeset.DiffChunkLen)
	k[0] = 0
	_ = tx.Put(kv.ChangeSets3, k, v)
	k[0] = 1
	_ = tx.Put(kv.ChangeSets3, k, v)
	st, err := tx.(*mdbx.MdbxTx).BucketStat(kv.ChangeSets3)
	require.NoError(t, err)

	// no ofverflow pages: no problems with FreeList maintainance costs
	require.Equal(t, 0, int(st.OverflowPages))
	require.Equal(t, 1, int(st.LeafPages))
	require.Equal(t, 2, int(st.Entries))
}

func TestSerializeDeserializeDiff(t *testing.T) {
	t.Parallel()

	d := []kv.DomainEntryDiff{
		{Key: "key188888888", Value: []byte("value1")},
		{Key: "key288888888", Value: []byte("value2")},
		{Key: "key388888888", Value: []byte("value3")},
		{Key: "key388888888", Value: []byte("value3")},
	}

	serialized := changeset.SerializeDiffSet(d, nil)
	fmt.Println(len(serialized))
	deserialized := changeset.DeserializeDiffSet(serialized)

	require.Equal(t, d, deserialized)
}

func TestSerializeDeserializeDiffEmpty(t *testing.T) {
	t.Parallel()

	var empty []kv.DomainEntryDiff
	serialized := changeset.SerializeDiffSet(empty, nil)
	require.Equal(t, []byte{0, 1, 0, 0, 0, 0}, serialized) // version [0,1] + count (4 bytes, zero entries)
	deserialized := changeset.DeserializeDiffSet(serialized)
	require.Empty(t, deserialized)
}

func TestDeserializeOldFormatEmpty(t *testing.T) {
	t.Parallel()

	// Old empty format: dictLen=0, diffSetLen=0
	oldEmpty := []byte{0, 0, 0, 0, 0}
	deserialized := changeset.DeserializeDiffSet(oldEmpty)
	require.Empty(t, deserialized)
}

func TestDeserializeOldFormatNonEmpty(t *testing.T) {
	t.Parallel()

	// Construct old dictionary-based format bytes:
	// dictLen(1) = 1
	// dict entry: 8 bytes step + 1 byte (unused) = 9 bytes
	// diffSetLen(4) = 2
	// entry 1: keyLen(4) + key + valLen(4) + val + dictIdx(1)
	// entry 2: keyLen(4) + key + valLen(4=0) + dictIdx(1) (valueLen=0 → nil)

	var buf []byte
	// dictLen = 1
	buf = append(buf, 1)
	// dict entry: step=42 (8 bytes big-endian) + 1 byte unused
	step := make([]byte, 8)
	binary.BigEndian.PutUint64(step, 42)
	buf = append(buf, step...)
	buf = append(buf, 0) // unused byte

	// diffSetLen = 2
	diffSetLen := make([]byte, 4)
	binary.BigEndian.PutUint32(diffSetLen, 2)
	buf = append(buf, diffSetLen...)

	// entry 1: key="abc", value="xyz", dictIdx=0
	keyLen := make([]byte, 4)
	binary.BigEndian.PutUint32(keyLen, 3)
	buf = append(buf, keyLen...)
	buf = append(buf, "abc"...)
	valLen := make([]byte, 4)
	binary.BigEndian.PutUint32(valLen, 3)
	buf = append(buf, valLen...)
	buf = append(buf, "xyz"...)
	buf = append(buf, 0) // dictIdx

	// entry 2: key="def", valueLen=0 (→ nil), dictIdx=0
	binary.BigEndian.PutUint32(keyLen, 3)
	buf = append(buf, keyLen...)
	buf = append(buf, "def"...)
	binary.BigEndian.PutUint32(valLen, 0)
	buf = append(buf, valLen...)
	buf = append(buf, 0) // dictIdx

	deserialized := changeset.DeserializeDiffSet(buf)
	require.Len(t, deserialized, 2)
	require.Equal(t, "abc", deserialized[0].Key)
	require.Equal(t, []byte("xyz"), deserialized[0].Value)
	require.Equal(t, "def", deserialized[1].Key)
	require.Nil(t, deserialized[1].Value)
}

func TestDeserializeNilValue(t *testing.T) {
	t.Parallel()

	d := []kv.DomainEntryDiff{
		{Key: "key1_padding", Value: []byte("value1")},
		{Key: "key2_padding", Value: nil},
		{Key: "key3_padding", Value: []byte{}},
	}

	serialized := changeset.SerializeDiffSet(d, nil)
	deserialized := changeset.DeserializeDiffSet(serialized)

	require.Len(t, deserialized, 3)
	require.Equal(t, "key1_padding", deserialized[0].Key)
	require.Equal(t, []byte("value1"), deserialized[0].Value)
	require.Equal(t, "key2_padding", deserialized[1].Key)
	require.Nil(t, deserialized[1].Value)
	require.Equal(t, "key3_padding", deserialized[2].Key)
	require.Equal(t, []byte{}, deserialized[2].Value)
}

func TestMergeDiffSet(t *testing.T) {
	t.Parallel()

	d1 := []kv.DomainEntryDiff{
		{Key: "key188888888", Value: []byte("value1")},
		{Key: "key288888888", Value: []byte("value2")},
		{Key: "key388888888", Value: []byte("value3")},
	}

	d2 := []kv.DomainEntryDiff{
		{Key: "key188888888", Value: []byte("value5")},
		{Key: "key388888888", Value: []byte("value6")},
		{Key: "key488888888", Value: []byte("value4")},
	}

	merged := changeset.MergeDiffSets(d1, d2)
	require.Len(t, merged, 4)

	require.Equal(t, d2[0], merged[0])
	require.Equal(t, d1[1], merged[1])
	require.Equal(t, d2[1], merged[2])
	require.Equal(t, d2[2], merged[3])
}

// createTestDiffSet creates a StateChangeSet with realistic data
func createTestDiffSet(tb testing.TB, numAccounts, numStorage, numCode, numCommitment int) *changeset.StateChangeSet {
	tb.Helper()

	diffSet := &changeset.StateChangeSet{}

	// Accounts domain - 20 byte addresses with account data
	for i := range numAccounts {
		key := make([]byte, 20)
		key[0] = byte(i >> 8)
		key[1] = byte(i)
		value := make([]byte, 70) // typical account encoding size
		diffSet.Diffs[kv.AccountsDomain].DomainUpdate(key, kv.Step(100), value)
	}

	// Storage domain - 20 byte address + 32 byte location
	for i := range numStorage {
		key := make([]byte, 52)
		key[0] = byte(i >> 16)
		key[1] = byte(i >> 8)
		key[2] = byte(i)
		value := make([]byte, 32) // storage value
		diffSet.Diffs[kv.StorageDomain].DomainUpdate(key, kv.Step(100), value)
	}

	// Code domain - 20 byte address with code hash
	for i := range numCode {
		key := make([]byte, 20)
		key[0] = byte(i >> 8)
		key[1] = byte(i)
		value := make([]byte, 32) // code hash
		diffSet.Diffs[kv.CodeDomain].DomainUpdate(key, kv.Step(100), value)
	}

	// Commitment domain - variable key with trie node data
	for i := range numCommitment {
		key := make([]byte, 8+i%32) // variable length keys
		key[0] = byte(i >> 8)
		key[1] = byte(i)
		value := make([]byte, 64+i%64) // variable length values
		diffSet.Diffs[kv.CommitmentDomain].DomainUpdate(key, kv.Step(100), value)
	}

	return diffSet
}

func TestReadDiffSetHashes(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	db := mdbxtest.InMem(t, mdbx.New(dbcfg.ChainDB, log.Root()), dirs.Chaindata).PageSize(ethconfig.DefaultChainDBPageSize).MustOpen()
	t.Cleanup(db.Close)
	tx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()

	write := func(number uint64, hash common.Hash, keys int) {
		require.NoError(t, changeset.WriteDiffSet(tx, number, hash, createTestDiffSet(t, keys, 0, 0, 0)))
	}
	multiChunk, oneChunk := common.Hash{0x01}, common.Hash{0xff}
	write(4, common.Hash{0x04}, 1)
	write(5, multiChunk, 500)
	write(5, oneChunk, 1)
	write(6, common.Hash{0x06}, 1)

	hashes, err := changeset.ReadDiffSetHashes(tx, 5)
	require.NoError(t, err)
	require.Equal(t, []common.Hash{multiChunk, oneChunk}, hashes)

	hashes, err = changeset.ReadDiffSetHashes(tx, 7)
	require.NoError(t, err)
	require.Empty(t, hashes)
}

func TestRewriteDiffSetReplacesSelectedSteps(t *testing.T) {
	_, tx := mdbxtest.NewTestTx(t)
	const block = 5
	hash := common.Hash{5}
	addEntries := func(diff *kv.DomainDiff, key string, values map[kv.Step]byte) {
		for step, value := range values {
			diff.DomainUpdate([]byte(key), step, []byte{value})
		}
	}

	var stored, writes changeset.StateChangeSet
	addEntries(&stored.Diffs[kv.ReceiptDomain], "a", map[kv.Step]byte{0: 10, 1: 11, 2: 12, 3: 13, 4: 14})
	stored.Diffs[kv.AccountsDomain].DomainUpdate([]byte("a"), 1, []byte{9})
	require.NoError(t, changeset.WriteDiffSet(tx, block, hash, &stored))

	addEntries(&writes.Diffs[kv.ReceiptDomain], "b", map[kv.Step]byte{1: 21, 2: 22})
	addEntries(&writes.Diffs[kv.ReceiptDomain], "a", map[kv.Step]byte{3: 23})
	writes.Diffs[kv.AccountsDomain].DomainUpdate([]byte("a"), 1, []byte{99})
	first := map[kv.Domain]kv.Step{kv.ReceiptDomain: 1}
	require.NoError(t, changeset.RewriteDiffSet(tx, block, hash, first, 2, &writes))

	diffs, found, err := changeset.ReadDiffSet(tx, block, hash)
	require.NoError(t, err)
	require.True(t, found)
	var want kv.DomainDiff
	addEntries(&want, "a", map[kv.Step]byte{0: 10, 3: 23, 4: 14})
	addEntries(&want, "b", map[kv.Step]byte{1: 21, 2: 22})
	require.Equal(t, want.GetDiffSet(), diffs[kv.ReceiptDomain])
	require.Equal(t, stored.Diffs[kv.AccountsDomain].GetDiffSet(), diffs[kv.AccountsDomain])
}

func TestRewriteDiffSetSkipsPrunedBlock(t *testing.T) {
	_, tx := mdbxtest.NewTestTx(t)
	var writes changeset.StateChangeSet
	writes.Diffs[kv.ReceiptDomain].DomainUpdate([]byte{1}, 0, []byte{1})
	require.NoError(t, changeset.RewriteDiffSet(tx, 1, common.Hash{1}, map[kv.Domain]kv.Step{kv.ReceiptDomain: 0}, 0, &writes))
	rows, err := tx.Count(kv.ChangeSets3)
	require.NoError(t, err)
	require.Zero(t, rows)
}

func TestClearDomainDiffsKeepsFrozenStepsAndOtherDomains(t *testing.T) {
	_, tx := mdbxtest.NewTestTx(t)
	key := []byte{0}
	var block changeset.StateChangeSet
	block.Diffs[kv.RCacheDomain].DomainUpdate(key, 0, []byte{1})
	frozen := block.Diffs[kv.RCacheDomain].GetDiffSet()
	block.Diffs[kv.RCacheDomain].DomainUpdate(key, 1, make([]byte, 2*changeset.DiffChunkLen))
	block.Diffs[kv.RCacheDomain].DomainUpdate(key, 2, []byte{3})
	block.Diffs[kv.ReceiptDomain].DomainUpdate(key, 1, []byte{2})
	hashes := []common.Hash{{1}, {2}}
	for _, hash := range hashes {
		require.NoError(t, changeset.WriteDiffSet(tx, 1, hash, &block))
	}

	require.NoError(t, changeset.ClearDomainDiffs(t.Context(), tx, map[kv.Domain]kv.Step{kv.RCacheDomain: 1}))
	for _, hash := range hashes {
		diffs, found, err := changeset.ReadDiffSet(tx, 1, hash)
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, frozen, diffs[kv.RCacheDomain])
		require.Equal(t, block.Diffs[kv.ReceiptDomain].GetDiffSet(), diffs[kv.ReceiptDomain])
	}
	rows, err := tx.Count(kv.ChangeSets3)
	require.NoError(t, err)
	require.EqualValues(t, 4, rows, "one count and one chunk per block after clearing the large value")
}

func TestClearDomainDiffsCanceled(t *testing.T) {
	_, tx := mdbxtest.NewTestTx(t)
	hash := common.Hash{1}
	var stored changeset.StateChangeSet
	stored.Diffs[kv.ReceiptDomain].DomainUpdate([]byte{1}, 0, []byte{1})
	require.NoError(t, changeset.WriteDiffSet(tx, 1, hash, &stored))

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := changeset.ClearDomainDiffs(ctx, tx, map[kv.Domain]kv.Step{kv.ReceiptDomain: 0})
	require.ErrorIs(t, err, context.Canceled)
	diffs, found, err := changeset.ReadDiffSet(tx, 1, hash)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, stored.Diffs[kv.ReceiptDomain].GetDiffSet(), diffs[kv.ReceiptDomain])
}

func TestClearDomainDiffsWithLegacyChunkSize(t *testing.T) {
	_, tx := mdbxtest.NewTestTx(t)
	const block = 9
	hash := common.Hash{9}
	var original changeset.StateChangeSet
	original.Diffs[kv.CodeDomain].DomainUpdate(make([]byte, 20), 0, make([]byte, 2500))
	original.Diffs[kv.ReceiptDomain].DomainUpdate([]byte{1}, 0, []byte{1})

	// An older writer could fit this entire changeset in one 4,064-byte chunk.
	var chunk []byte
	for i := range original.Diffs {
		field := legacyStepZeroDiff(original.Diffs[i].GetDiffSet())
		chunk = binary.BigEndian.AppendUint32(chunk, uint32(len(field)))
		chunk = append(chunk, field...)
	}
	require.Greater(t, len(chunk), changeset.DiffChunkLen)
	require.LessOrEqual(t, len(chunk), 4*1024-32)
	key := dbutils.BlockBodyKey(block, hash)
	chunkKey := binary.BigEndian.AppendUint64(key, 0)
	require.NoError(t, tx.Put(kv.ChangeSets3, key, dbutils.EncodeBlockNumber(1)))
	require.NoError(t, tx.Put(kv.ChangeSets3, chunkKey, chunk))

	before, found, err := changeset.ReadDiffSet(tx, block, hash)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, original.Diffs[kv.ReceiptDomain].GetDiffSet(), before[kv.ReceiptDomain])
	first := map[kv.Domain]kv.Step{kv.ReceiptDomain: 1}
	require.NoError(t, changeset.ClearDomainDiffs(t.Context(), tx, first))
	var codeWrites changeset.StateChangeSet
	codeWrites.Diffs[kv.CodeDomain].DomainUpdate([]byte{2}, 1, []byte{2})
	require.NoError(t, changeset.RewriteDiffSet(tx, block, hash, first, 1, &codeWrites))
	count, err := tx.GetOne(kv.ChangeSets3, key)
	require.NoError(t, err)
	require.Equal(t, dbutils.EncodeBlockNumber(1), count, "an unchanged changeset keeps its stored chunks")
	stored, err := tx.GetOne(kv.ChangeSets3, chunkKey)
	require.NoError(t, err)
	require.Equal(t, chunk, stored)

	require.NoError(t, changeset.ClearDomainDiffs(t.Context(), tx, map[kv.Domain]kv.Step{kv.CodeDomain: 1, kv.ReceiptDomain: 0}))
	stored, err = tx.GetOne(kv.ChangeSets3, chunkKey)
	require.NoError(t, err)
	require.True(t, bytes.HasPrefix(stored, chunk[:changeset.DiffChunkLen]), "clearing receipts preserves the code bytes in the first chunk")
	after, found, err := changeset.ReadDiffSet(tx, block, hash)
	require.NoError(t, err)
	require.True(t, found)
	require.Empty(t, after[kv.ReceiptDomain])
	require.Equal(t, original.Diffs[kv.CodeDomain].GetDiffSet(), after[kv.CodeDomain])
}

func legacyStepZeroDiff(entries []kv.DomainEntryDiff) []byte {
	if len(entries) == 0 {
		return []byte{0, 0, 0, 0, 0}
	}
	// Each entry uses dictionary index zero for its previous step (step zero).
	field := binary.BigEndian.AppendUint64([]byte{1}, ^uint64(0))
	field = append(field, 0)
	field = binary.BigEndian.AppendUint32(field, uint32(len(entries)))
	for _, entry := range entries {
		field = binary.BigEndian.AppendUint32(field, uint32(len(entry.Key)))
		field = append(field, entry.Key...)
		field = binary.BigEndian.AppendUint32(field, uint32(len(entry.Value)))
		field = append(field, entry.Value...)
		field = append(field, 0)
	}
	return field
}

func TestReadDiffSetHashesSkipsChunksWithoutCountKey(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	db := mdbxtest.InMem(t, mdbx.New(dbcfg.ChainDB, log.Root()), dirs.Chaindata).PageSize(ethconfig.DefaultChainDBPageSize).MustOpen()
	t.Cleanup(db.Close)
	tx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()

	orphan, complete := common.Hash{0x01}, common.Hash{0xff}
	for _, h := range []common.Hash{orphan, complete} {
		require.NoError(t, changeset.WriteDiffSet(tx, 5, h, createTestDiffSet(t, 500, 0, 0, 0)))
	}
	countKey := append(binary.BigEndian.AppendUint64(nil, 5), orphan[:]...)
	require.NoError(t, tx.Delete(kv.ChangeSets3, countKey))

	hashes, err := changeset.ReadDiffSetHashes(tx, 5)
	require.NoError(t, err)
	require.Equal(t, []common.Hash{complete}, hashes)
}
