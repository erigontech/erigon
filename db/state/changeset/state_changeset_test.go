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

	entries := []kv.DomainEntryDiff{
		{Key: "abc", Value: []byte("xyz")},
		{Key: "def"},
	}
	require.Equal(t, entries, changeset.DeserializeDiffSet(legacyDiffSet(entries, 42)))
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

func TestStateChangeSetFramingRoundTrip(t *testing.T) {
	_, tx := mdbxtest.NewTestTx(t)
	hash := common.Hash{1}
	var changes, binaryChanges changeset.StateChangeSet
	changes.Diffs[kv.AccountsDomain].DomainUpdate([]byte("account"), 3, []byte("previous"))
	binaryChanges.Diffs[kv.CommitmentBinDomain].DomainUpdate([]byte("branch"), 3, []byte("root"))
	require.NoError(t, changeset.WriteDiffSet(tx, 1, hash, &changes))
	key := append(dbutils.BlockBodyKey(1, hash), make([]byte, 8)...)
	raw, err := tx.GetOne(kv.ChangeSets3, key)
	require.NoError(t, err)
	var legacy []byte
	for i := range kv.CommitmentBinDomain {
		legacy = append(legacy, frameDiffDomains(changeset.SerializeDiffSet(changes.Diffs[i].GetDiffSet(), nil))...)
	}
	require.Equal(t, legacy, raw)

	first := map[kv.Domain]kv.Step{kv.CommitmentBinDomain: 3}
	require.NoError(t, changeset.RewriteDiffSet(tx, 1, hash, first, 3, &binaryChanges))
	changes.Diffs[kv.CommitmentBinDomain] = binaryChanges.Diffs[kv.CommitmentBinDomain]
	require.NoError(t, changeset.WriteDiffSet(tx, 2, hash, &changes))
	for _, block := range []uint64{1, 2} {
		diffs, found, err := changeset.ReadDiffSet(tx, block, hash)
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, changes.Diffs[kv.AccountsDomain].GetDiffSet(), diffs[kv.AccountsDomain])
		require.Equal(t, changes.Diffs[kv.CommitmentBinDomain].GetDiffSet(), diffs[kv.CommitmentBinDomain])
	}
}

func TestStateChangeSetFramingShortDomainCount(t *testing.T) {
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	blockHash := common.Hash{2}
	payload := frameDiffDomains(
		changeset.SerializeDiffSet([]kv.DomainEntryDiff{{Key: "account", Value: []byte("value")}}, nil),
		changeset.SerializeDiffSet(nil, nil),
	)
	payload = append([]byte{0xff, 1, 2}, payload...)
	writeRawDiffSet(t, db, 2, blockHash, payload)

	tx, err := db.BeginRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()

	diffs, found, err := changeset.ReadDiffSet(tx, 2, blockHash)
	require.NoError(t, err)
	require.True(t, found)
	require.Len(t, diffs[0], 1)
	require.Nil(t, diffs[2])
	require.Nil(t, diffs[kv.DomainLen-1])
}

func TestStateChangeSetFramingLegacy(t *testing.T) {
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	blockHash := common.Hash{3}
	domains := make([][]byte, 6)
	for i := range domains {
		domains[i] = changeset.SerializeDiffSet(nil, nil)
	}
	domains[kv.CommitmentDomain] = changeset.SerializeDiffSet([]kv.DomainEntryDiff{{Key: "state", Value: []byte("root")}}, nil)
	writeRawDiffSet(t, db, 3, blockHash, frameDiffDomains(domains...))

	tx, err := db.BeginRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()

	diffs, found, err := changeset.ReadDiffSet(tx, 3, blockHash)
	require.NoError(t, err)
	require.True(t, found)
	require.Len(t, diffs[kv.CommitmentDomain], 1)
	require.Equal(t, []byte("root"), diffs[kv.CommitmentDomain][0].Value)
	require.Nil(t, diffs[kv.CommitmentBinDomain])
}

func TestStateChangeSetFramingTruncated(t *testing.T) {
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	blockHash := common.Hash{4}
	writeRawDiffSet(t, db, 4, blockHash, []byte{0xff, 1, byte(kv.DomainLen), 0, 0, 0, 4})

	tx, err := db.BeginRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()

	_, found, err := changeset.ReadDiffSet(tx, 4, blockHash)
	require.ErrorContains(t, err, "truncated changeset domain 0: need 4 bytes")
	require.False(t, found)
}

func writeRawDiffSet(tb testing.TB, db kv.RwDB, blockNumber uint64, blockHash common.Hash, payload []byte) {
	tb.Helper()
	err := db.Update(tb.Context(), func(tx kv.RwTx) error {
		blockKey := dbutils.BlockBodyKey(blockNumber, blockHash)
		if err := tx.Put(kv.ChangeSets3, blockKey, dbutils.EncodeBlockNumber(1)); err != nil {
			return err
		}
		chunkKey := make([]byte, len(blockKey)+8)
		copy(chunkKey, blockKey)
		return tx.Put(kv.ChangeSets3, chunkKey, payload)
	})
	require.NoError(tb, err)
}

func frameDiffDomains(domains ...[]byte) []byte {
	var payload []byte
	for _, domain := range domains {
		payload = binary.BigEndian.AppendUint32(payload, uint32(len(domain)))
		payload = append(payload, domain...)
	}
	return payload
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

func TestStateChangeSetFramingLegacyAccountsLengthLooksVersioned(t *testing.T) {
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	blockHash := common.Hash{5}
	domains := make([][]byte, 6)
	for i := range domains {
		domains[i] = changeset.SerializeDiffSet(nil, nil)
	}
	value := make([]byte, 1<<24+64)
	domains[kv.AccountsDomain] = changeset.SerializeDiffSet([]kv.DomainEntryDiff{{Key: "account", Value: value}}, nil)
	payload := frameDiffDomains(domains...)
	require.Equal(t, []byte{1, 0}, payload[:2])
	writeRawDiffSet(t, db, 5, blockHash, payload)

	tx, err := db.BeginRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()

	diffs, found, err := changeset.ReadDiffSet(tx, 5, blockHash)
	require.NoError(t, err)
	require.True(t, found)
	require.Len(t, diffs[kv.AccountsDomain], 1)
	require.Len(t, diffs[kv.AccountsDomain][0].Value, len(value))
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
	stored.Diffs[kv.StorageDomain].DomainUpdate([]byte("a"), 2, []byte{8})
	unselected := []kv.Domain{kv.AccountsDomain, kv.CodeDomain, kv.RCacheDomain}
	for _, domain := range unselected {
		stored.Diffs[domain].DomainUpdate([]byte("a"), 1, []byte{byte(domain)})
	}
	require.NoError(t, changeset.WriteDiffSet(tx, block, hash, &stored))

	addEntries(&writes.Diffs[kv.ReceiptDomain], "b", map[kv.Step]byte{1: 21, 2: 22})
	addEntries(&writes.Diffs[kv.ReceiptDomain], "a", map[kv.Step]byte{3: 23})
	writes.Diffs[kv.AccountsDomain].DomainUpdate([]byte("a"), 1, []byte{99})
	first := map[kv.Domain]kv.Step{kv.StorageDomain: 2, kv.ReceiptDomain: 1}
	require.NoError(t, changeset.RewriteDiffSet(tx, block, hash, first, 2, &writes))

	diffs, found, err := changeset.ReadDiffSet(tx, block, hash)
	require.NoError(t, err)
	require.True(t, found)
	var want kv.DomainDiff
	addEntries(&want, "a", map[kv.Step]byte{0: 10, 3: 23, 4: 14})
	addEntries(&want, "b", map[kv.Step]byte{1: 21, 2: 22})
	require.Equal(t, want.GetDiffSet(), diffs[kv.ReceiptDomain])
	require.Empty(t, diffs[kv.StorageDomain])
	for _, domain := range unselected {
		require.Equal(t, stored.Diffs[domain].GetDiffSet(), diffs[domain], domain)
	}

	var replacement changeset.StateChangeSet
	replacement.Diffs[kv.ReceiptDomain].DomainUpdate([]byte("a"), 0, []byte{30})
	require.NoError(t, changeset.RewriteDiffSet(tx, block, hash, map[kv.Domain]kv.Step{kv.ReceiptDomain: 0}, 0, &replacement))
	diffs, _, err = changeset.ReadDiffSet(tx, block, hash)
	require.NoError(t, err)
	require.Contains(t, diffs[kv.ReceiptDomain], replacement.Diffs[kv.ReceiptDomain].GetDiffSet()[0], "a replacement of the same length must be stored")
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
	const block = 9
	hash := common.Hash{9}
	var original changeset.StateChangeSet
	original.Diffs[kv.CodeDomain].DomainUpdate(make([]byte, 20), 0, make([]byte, 2500))
	original.Diffs[kv.ReceiptDomain].DomainUpdate([]byte{1}, 0, []byte{1})

	// An older writer could fit this entire changeset in one 4,064-byte chunk.
	var chunk []byte
	for i := range original.Diffs[:kv.CommitmentBinDomain] {
		field := legacyDiffSet(original.Diffs[i].GetDiffSet(), ^uint64(0))
		chunk = binary.BigEndian.AppendUint32(chunk, uint32(len(field)))
		chunk = append(chunk, field...)
	}
	require.Greater(t, len(chunk), changeset.DiffChunkLen)
	require.LessOrEqual(t, len(chunk), 4*1024-32)
	key := dbutils.BlockBodyKey(block, hash)
	chunkKey := binary.BigEndian.AppendUint64(key, 0)
	seedLegacyChunk := func(t *testing.T) kv.RwTx {
		t.Helper()
		_, tx := mdbxtest.NewTestTx(t)
		require.NoError(t, tx.Put(kv.ChangeSets3, key, dbutils.EncodeBlockNumber(1)))
		require.NoError(t, tx.Put(kv.ChangeSets3, chunkKey, chunk))

		before, found, err := changeset.ReadDiffSet(tx, block, hash)
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, original.Diffs[kv.ReceiptDomain].GetDiffSet(), before[kv.ReceiptDomain])
		return tx
	}

	t.Run("no_edit_keeps_original_chunk", func(t *testing.T) {
		tx := seedLegacyChunk(t)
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
	})

	t.Run("clearing_receipts_keeps_code_encoding", func(t *testing.T) {
		tx := seedLegacyChunk(t)
		require.NoError(t, changeset.ClearDomainDiffs(t.Context(), tx, map[kv.Domain]kv.Step{kv.CodeDomain: 1, kv.ReceiptDomain: 0}))
		stored, err := tx.GetOne(kv.ChangeSets3, chunkKey)
		require.NoError(t, err)
		require.True(t, bytes.HasPrefix(stored, chunk[:changeset.DiffChunkLen]), "clearing receipts preserves the code bytes in the first chunk")
		after, found, err := changeset.ReadDiffSet(tx, block, hash)
		require.NoError(t, err)
		require.True(t, found)
		require.Empty(t, after[kv.ReceiptDomain])
		require.Equal(t, original.Diffs[kv.CodeDomain].GetDiffSet(), after[kv.CodeDomain])
	})
}

func legacyDiffSet(entries []kv.DomainEntryDiff, encodedPreviousStep uint64) []byte {
	if len(entries) == 0 {
		return []byte{0, 0, 0, 0, 0}
	}
	// All entries use index zero in the old previous-step dictionary.
	field := binary.BigEndian.AppendUint64([]byte{1}, encodedPreviousStep)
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
