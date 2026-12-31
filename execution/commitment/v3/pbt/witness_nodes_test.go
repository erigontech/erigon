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
	"encoding/binary"
	"fmt"
	"maps"
	"slices"
	"sort"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/commitment/eip8297"
	"github.com/erigontech/erigon/execution/commitment/eip8297/witness"
	"github.com/erigontech/erigon/internal/commitmenttest/commitmentflags"
	"github.com/erigontech/erigon/internal/commitmenttest/pbtfixtures"
)

type pbinOracleNode struct {
	path []byte
	blob []byte
	hash common.Hash
}

func TestPBinWitnessResolverRowsMatchModel(t *testing.T) {
	pbinUseBlake3(t)
	entries := append(pbinResolverEntries(), randomEntries(0x8297, 96)...)
	ctx, engineRoot := pbinResolverRows(t, entries)
	wantNodes, wantRoot := pbinOracleNodes(t, entries)
	require.Equal(t, wantRoot, engineRoot)
	resolver := NewPBinWitnessResolver(ctx, wantRoot)
	resolvedRoot, err := resolver.RootHash()
	require.NoError(t, err)
	require.Equal(t, wantRoot, resolvedRoot)
	pbinAssertResolverNodes(t, resolver, "mixed", wantNodes)
	for _, path := range pbinResolverAbsentPaths() {
		got, err := resolver.Resolve(path)
		require.NoError(t, err)
		require.Nil(t, got, "empty path %x returned a neighbour", path)
	}
}

func TestPBinWitnessResolverAwkwardShapes(t *testing.T) {
	pbinUseBlake3(t)
	entries := []pbtfixtures.Entry{
		{Key: eip8297.TreeKeyAccount([]byte{1}, eip8297.BasicDataLeafKey), Value: testTrieValueBytes(1)},
		{Key: eip8297.TreeKeyAccount([]byte{2}, eip8297.BasicDataLeafKey), Value: testTrieValueBytes(2)},
	}
	pbinAssertResolverShape(t, "awkward", entries)
}

func TestPBinWitnessResolverOverflowStorage(t *testing.T) {
	pbinUseBlake3(t)
	address := []byte{0xd3}
	entries := make([]pbtfixtures.Entry, 0, 17)
	for slot := uint64(256); slot <= 272; slot++ {
		entries = append(entries, pbtfixtures.Entry{Key: eip8297.TreeKeyStorage(address, pbinResolverSlot(slot)), Value: pbinResolverValue(0xd3, byte(slot))})
	}
	ctx, root := pbinResolverRows(t, entries)
	wantNodes, _ := pbinOracleNodes(t, entries)
	resolver := NewPBinWitnessResolver(ctx, root)
	got, err := resolver.Resolve(nil)
	require.NoError(t, err)
	require.Equal(t, wantNodes[0].blob, got, "overflow storage root blob")
}

func TestPBinWitnessResolverRejectsPathBelowGroup(t *testing.T) {
	pbinUseBlake3(t)
	var first, second [32]byte
	first[len(first)-1] = 0x72
	second[len(second)-1] = 0x73
	entries := []pbtfixtures.Entry{
		{Key: eip8297.TreeKey(eip8297.AccountZone, first[:], 0), Value: testTrieValueBytes(1)},
		{Key: eip8297.TreeKey(eip8297.AccountZone, first[:], 128), Value: testTrieValueBytes(2)},
		{Key: eip8297.TreeKey(eip8297.AccountZone, second[:], 0), Value: testTrieValueBytes(3)},
	}
	ctx, root := pbinResolverRows(t, entries)
	wantNodes, _ := pbinOracleNodes(t, entries)
	resolver := NewPBinWitnessResolver(ctx, root)
	for _, node := range wantNodes {
		decoded, decodeErr := witness.PBinDecodeBlob(node.blob)
		require.NoError(t, decodeErr)
		if decoded.Group == nil {
			continue
		}
		path, decodeErr := pbinDecodeWitnessPath(node.path)
		require.NoError(t, decodeErr)
		for bit := range uint64(2) {
			below := path
			below.AppendBit(bit)
			got, resolveErr := resolver.Resolve(witness.PBinPath(&below))
			require.NoErrorf(t, resolveErr, "group extension %d", bit)
			require.Nilf(t, got, "group extension %d returned a group leaf", bit)
		}
		return
	}
	t.Fatal("group node not found")
}

func TestPBinWitnessResolverAnchorsGlobalRoot(t *testing.T) {
	pbinUseBlake3(t)
	address := []byte{0xd3}
	entries := make([]pbtfixtures.Entry, 0, 4)
	for _, slot := range []uint64{64, 65, 256, 272} {
		entries = append(entries, pbtfixtures.Entry{Key: eip8297.TreeKeyStorage(address, pbinResolverSlot(slot)), Value: pbinResolverValue(0xd3, byte(slot))})
	}
	ctx, root := pbinResolverRows(t, entries)
	ctx.records[string(GlobalRootKey())][4] ^= 0xff
	_, err := NewPBinWitnessResolver(ctx, root).Resolve(nil)
	require.ErrorContains(t, err, "global root")
}

func TestPBinWitnessResolverRejectsMissingBucketDescriptor(t *testing.T) {
	pbinUseBlake3(t)
	address := common.Address{19: 0xd3}
	entries := []pbtfixtures.Entry{
		{Key: eip8297.TreeKeyStorage(address[:], pbinResolverSlot(256)), Value: pbinResolverValue(1, 1)},
		{Key: eip8297.TreeKeyStorage(address[:], pbinResolverSlot(272)), Value: pbinResolverValue(1, 2)},
	}
	ctx, root := pbinResolverRows(t, entries)
	bucketKey, err := BucketRootKey(address[:])
	require.NoError(t, err)
	delete(ctx.records, string(bucketKey))
	_, err = NewPBinWitnessResolver(ctx, root).Resolve(nil)
	require.ErrorContains(t, err, "bucket")
}

func TestPBinWitnessResolverGroupRootReadBound(t *testing.T) {
	pbinUseBlake3(t)
	stem := bytes.Repeat([]byte{0x72}, 32)
	entries := make([]pbtfixtures.Entry, 0, 256)
	for sub := range 256 {
		value := testTrieValueBytes(byte(sub))
		if sub == eip8297.DelegationLeafKey {
			value = pbinDelegationValue()
		}
		entries = append(entries, pbtfixtures.Entry{Key: eip8297.TreeKey(eip8297.AccountZone, stem, byte(sub)), Value: value})
	}
	requireResolverReadBound(t, entries, 18)
}

func TestPBinWitnessResolverBucketGroupRootReadBound(t *testing.T) {
	pbinUseBlake3(t)
	address := bytes.Repeat([]byte{0xd3}, 20)
	entries := make([]pbtfixtures.Entry, 0, 256)
	for slot := uint64(256); slot < 512; slot++ {
		entries = append(entries, pbtfixtures.Entry{Key: eip8297.TreeKeyStorage(address, pbinResolverSlot(slot)), Value: pbinResolverValue(0xd3, byte(slot))})
	}
	requireResolverReadBound(t, entries, 19)
}

func requireResolverReadBound(t *testing.T, entries []pbtfixtures.Entry, limit int) {
	t.Helper()
	ctx, root := pbinResolverRows(t, entries)
	ctx.reads = nil
	_, err := NewPBinWitnessResolver(ctx, root).Resolve(nil)
	require.NoError(t, err)
	require.LessOrEqual(t, len(ctx.reads), limit, "group root resolution reads too many rows")
}

func TestPBinWitnessResolverSystematicShapes(t *testing.T) {
	pbinUseBlake3(t)
	for poolIndex, pool := range pbinResolverShapePools() {
		pbinForEachSubset(pool, 1, 4, func(entries []pbtfixtures.Entry) {
			pbinAssertResolverShape(t, fmt.Sprintf("pool-%d", poolIndex), entries)
		})
	}
	sample := pbinResolverShapeSample()
	pbinForEachSubset(sample, 5, len(sample), func(entries []pbtfixtures.Entry) {
		pbinAssertResolverShape(t, fmt.Sprintf("sample-%d", len(entries)), entries)
	})
}

func TestPBinWitnessResolverOverflowShapes(t *testing.T) {
	pbinUseBlake3(t)
	unique := make(map[string]pbtfixtures.Entry)
	for _, count := range []int{1, 2, 16, 17, 64, 256} {
		entries := pbinOverflowShapeEntries(count)
		pbinAssertResolverShape(t, fmt.Sprintf("overflow-%d", count), entries)
		for _, entry := range entries {
			unique[string(entry.Key)] = entry
		}
	}
	pbinAssertResolverShape(t, "overflow-mixed", slices.Collect(maps.Values(unique)))
}

func TestPBinWitnessResolverCorruption(t *testing.T) {
	pbinUseBlake3(t)
	trees := [][]pbtfixtures.Entry{
		pbinResolverShapeSample()[:4],
		pbinResolverCorruptionEntries(),
		pbinResolverShapeSample(),
	}
	for treeIndex, entries := range trees {
		entries := append([]pbtfixtures.Entry(nil), entries...)
		ctx, _ := pbinResolverRows(t, entries)
		wantNodes, wantRoot := pbinOracleNodes(t, entries)
		for recordKey, raw := range ctx.records {
			for offset := range raw {
				corrupted := bytes.Clone(raw)
				corrupted[offset] ^= 0xff
				ctx.records[recordKey] = corrupted
				resolver := NewPBinWitnessResolver(ctx, wantRoot)
				if recordKey == string(GlobalRootKey()) {
					_, rootErr := resolver.Resolve(nil)
					require.Error(t, rootErr, "corrupt global root record byte %d was accepted", offset)
					continue
				}
				for _, want := range wantNodes {
					got, resolveErr := resolver.Resolve(want.path)
					if resolveErr == nil {
						require.Equal(t, want.blob, got, "corrupt tree %d record %x byte %d path %x", treeIndex, recordKey, offset, want.path)
					}
				}
			}
			ctx.records[recordKey] = raw
		}
	}
}

func TestPBinWitnessResolverRejectsCorruptAuthenticatedEmptyChild(t *testing.T) {
	pbinUseBlake3(t)
	entries := make([]pbtfixtures.Entry, 0, 8)
	for digest := range 4 {
		var stem [32]byte
		stem[len(stem)-1] = byte(digest)
		for _, sub := range []byte{0, 128} {
			entries = append(entries, pbtfixtures.Entry{Key: eip8297.TreeKey(eip8297.AccountZone, stem[:], sub), Value: testTrieValueBytes(1)})
		}
	}
	ctx, root := pbinResolverRows(t, entries)
	wantNodes, _ := pbinOracleNodes(t, entries)
	firstPath, err := keyPath(entries[0].Key)
	require.NoError(t, err)
	rowPath := firstPath.Slice(0, 260)
	rowKey, err := EncodeRowKey(&rowPath)
	require.NoError(t, err)
	corrupted := bytes.Clone(ctx.records[string(rowKey)])
	require.NotEmpty(t, corrupted)
	corrupted[2] ^= 0xff
	ctx.records[string(rowKey)] = corrupted
	resolver := NewPBinWitnessResolver(ctx, root)
	checked := 0
	for _, want := range wantNodes {
		path, decodeErr := pbinDecodeWitnessPath(want.path)
		require.NoError(t, decodeErr)
		if path.BitLen < 263 {
			continue
		}
		_, resolveErr := resolver.Resolve(want.path)
		require.ErrorContains(t, resolveErr, "authenticated child", "corrupt authenticated empty child was accepted at %x", want.path)
		checked++
	}
	require.NotZero(t, checked)
}

func TestPBinWitnessResolverBucketReadBound(t *testing.T) {
	pbinUseBlake3(t)
	address := bytes.Repeat([]byte{0x91}, 20)
	entries := []pbtfixtures.Entry{
		{Key: eip8297.TreeKeyStorage(address, pbinResolverSlot(256)), Value: pbinResolverValue(1, 1)},
		{Key: eip8297.TreeKeyStorage(address, pbinResolverSlot(272)), Value: pbinResolverValue(1, 2)},
	}
	ctx, _ := pbinResolverRows(t, entries)
	wantNodes, _ := pbinOracleNodes(t, entries)
	bucketPath := wantNodes[0].path
	root, err := NewTrie(ctx).RootHash()
	require.NoError(t, err)
	resolver := NewPBinWitnessResolver(ctx, root)
	ctx.reads = nil
	got, err := resolver.Resolve(bucketPath)
	require.NoError(t, err)
	require.NotEmpty(t, got)
	require.LessOrEqual(t, len(ctx.reads), 264/4+2, "bucket resolution reads unrelated rows")
	bucketKey, err := BucketRootKey(address)
	require.NoError(t, err)
	require.Contains(t, ctx.reads, bucketKey)
}

func TestPBinWitnessResolverUsesParentRows(t *testing.T) {
	pbinUseBlake3(t)
	history, wantRoot, rootBlob := pbinParentHistory(t)
	resolver := NewPBinWitnessResolver(history, wantRoot)
	gotRoot, err := resolver.RootHash()
	require.NoError(t, err)
	require.Equal(t, wantRoot, gotRoot)
	got, err := resolver.Resolve(nil)
	require.NoError(t, err)
	require.Equal(t, rootBlob, got, "parent root blob")
	require.NotEqual(t, history.records[string(GlobalRootKey())], got)
}

func TestPBinWitnessResolverRejectsBadRows(t *testing.T) {
	pbinUseBlake3(t)
	entries := pbinResolverEntries()[:8]
	t.Run("missing row", func(t *testing.T) {
		ctx, _ := pbinResolverRows(t, entries)
		wantNodes, wantRoot := pbinOracleNodes(t, entries)
		var removed string
		for key := range ctx.records {
			if key != string(GlobalRootKey()) {
				removed = key
				delete(ctx.records, key)
				break
			}
		}
		require.NotEmpty(t, removed)
		resolver := NewPBinWitnessResolver(ctx, wantRoot)
		_, err := resolver.Resolve(wantNodes[len(wantNodes)-1].path)
		require.ErrorContains(t, err, "row")
	})
	t.Run("corrupt row", func(t *testing.T) {
		ctx, _ := pbinResolverRows(t, entries)
		_, wantRoot := pbinOracleNodes(t, entries)
		ctx.records[string(GlobalRootKey())] = []byte{0xff}
		_, err := NewPBinWitnessResolver(ctx, wantRoot).RootHash()
		require.Error(t, err)
	})
	t.Run("group depth", func(t *testing.T) {
		key := eip8297.TreeKeyAccount([]byte{0x99}, 0)
		group := witness.PBinGroup{Position: 1, Stem: bytes.Clone(key[:len(key)-1]), Subs: []byte{0, 1}, Values: [][]byte{testTrieValueBytes(1), testTrieValueBytes(2)}}
		blob, err := witness.PBinEncodeGroup(group)
		require.NoError(t, err)
		require.ErrorContains(t, pbinValidateWitnessBlob(nil, blob), "group position")
	})
}

func TestPBinWitnessResolverRejectsCorruptGroup(t *testing.T) {
	pbinUseBlake3(t)
	var codeHash common.Hash
	entries := []pbtfixtures.Entry{
		{Key: eip8297.TreeKeyCodeChunk(codeHash, 0), Value: pbinResolverValue(1, 1)},
		{Key: eip8297.TreeKeyCodeChunk(codeHash, 1), Value: pbinResolverValue(1, 2)},
	}
	t.Run("root", func(t *testing.T) {
		ctx, _ := pbinResolverRows(t, entries)
		pbinCorruptLeaf(t, ctx, entries[1].Key, 6)
		root, rootErr := NewTrie(ctx).RootHash()
		require.NoError(t, rootErr)
		_, err := NewPBinWitnessResolver(ctx, root).Resolve(nil)
		require.ErrorContains(t, err, "pointer")
	})
	t.Run("below branch", func(t *testing.T) {
		all := append(pbinResolverEntries(), randomEntries(0x8297, 96)...)
		ctx, _ := pbinResolverRows(t, all)
		wantNodes, wantRoot := pbinOracleNodes(t, all)
		var target, corruptKey []byte
		for _, node := range wantNodes {
			decoded, decodeErr := witness.PBinDecodeBlob(node.blob)
			require.NoError(t, decodeErr)
			if group := decoded.Group; group != nil {
				target = node.path
				corruptKey = append(bytes.Clone(group.Stem), group.Subs[0])
				break
			}
		}
		require.NotEmpty(t, target)
		require.NotEmpty(t, corruptKey)
		_, err := NewPBinWitnessResolver(ctx, wantRoot).Resolve(target)
		require.NoError(t, err)
		pbinCorruptLeaf(t, ctx, corruptKey, 6)
		_, err = NewPBinWitnessResolver(ctx, wantRoot).Resolve(target)
		require.Error(t, err)
	})
}

func TestPBinWitnessResolverRootReadBound(t *testing.T) {
	pbinUseBlake3(t)
	for _, count := range []int{10000, 100000} {
		t.Run(fmt.Sprintf("%d", count), func(t *testing.T) {
			entries := pbinLargeEntries(int64(0x8297+count), count)
			ctx, root := pbinResolverRows(t, entries)
			resolver := NewPBinWitnessResolver(ctx, root)
			ctx.reads = nil
			_, err := resolver.RootHash()
			require.NoError(t, err)
			require.LessOrEqual(t, len(ctx.reads), 2, "root resolution reads the whole tree")
			ctx.reads = nil
			_, err = NewPBinWitnessResolver(ctx, root).Resolve(nil)
			require.NoError(t, err)
			require.LessOrEqual(t, len(ctx.reads), 2, "root resolution reads the whole tree")
			path := pbinLargeNodePath(t, ctx)
			ctx.reads = nil
			_, err = resolver.Resolve(witness.PBinPath(&path))
			require.NoError(t, err)
			require.LessOrEqual(t, len(ctx.reads), int(path.BitLen/4)+17, "single-node resolution reads unrelated rows")
		})
	}
}

func pbinLargeNodePath(t *testing.T, ctx *trieTestContext) eip8297.Bitpath {
	t.Helper()
	data := ctx.records[string(GlobalRootKey())]
	record, err := DecodeRecord(GlobalRootKey(), data)
	require.NoError(t, err)
	if record.Form == ExtRoot {
		path := record.SelfExt
		path.AppendBit(0)
		return path
	}
	slots := occupiedSlots(&record)
	result, err := FoldRow(GlobalRootKey(), &record)
	require.NoError(t, err)
	path := rowPrefix(&eip8297.Bitpath{}, slots[0], 0, result.Split)
	path.AppendBit(0)
	return path
}

func pbinLargeEntries(seed int64, count int) []pbtfixtures.Entry {
	entries := randomEntries(seed, count)
	for i := range entries {
		seed := byte(i)
		switch entries[i].Key[0] {
		case eip8297.AccountZone:
			switch entries[i].Key[len(entries[i].Key)-1] {
			case eip8297.BasicDataLeafKey:
				entries[i].Value = testTrieValueBytes(seed)
			case eip8297.DelegationLeafKey:
				entries[i].Value = pbinDelegationValue()
			default:
				entries[i].Value = pbinResolverValue(seed, seed)
			}
		default:
			entries[i].Value = pbinResolverValue(seed, seed)
		}
	}
	return entries
}

func pbinCorruptLeaf(t *testing.T, ctx *trieTestContext, key []byte, suffix byte) {
	t.Helper()
	for recordKey, raw := range ctx.records {
		record, err := DecodeRecord([]byte(recordKey), raw)
		require.NoError(t, err)
		for slot := range record.Cells {
			cell := &record.Cells[slot]
			if cell.Kind != LeafCell || !bytes.Equal(cell.Key, key) {
				continue
			}
			cell.Value[len(cell.Value)-1] = suffix
			ctx.records[recordKey], err = EncodeRecord([]byte(recordKey), &record)
			require.NoError(t, err)
			return
		}
	}
	t.Fatalf("leaf %x not found", key)
}

func pbinUseBlake3(t *testing.T) {
	commitmentflags.Restore(t)
	require.NoError(t, eip8297.SetHashSuite(eip8297.HashBlake3))
}

func pbinDelegationValue() []byte {
	delegation := make([]byte, eip8297.DelegationCodeLength)
	copy(delegation, eip8297.DelegationMarker[:])
	encoded := eip8297.EncodeDelegation(delegation)
	return encoded[:]
}

func pbinResolverEntries() []pbtfixtures.Entry {
	entries := make([]pbtfixtures.Entry, 0, 500)
	for group, count := range []int{1, 2, 17, 64, 128, 256} {
		address := []byte{byte(group + 1)}
		for sub := range count {
			value := pbinResolverValue(byte(group), byte(sub))
			if sub == eip8297.BasicDataLeafKey {
				value = testTrieValueBytes(byte(group + 1))
			} else if sub == eip8297.DelegationLeafKey {
				value = pbinDelegationValue()
			}
			entries = append(entries, pbtfixtures.Entry{Key: eip8297.TreeKeyAccount(address, byte(sub)), Value: value})
		}
	}
	address := []byte{0x40}
	for _, slot := range []uint64{64, 65, 256, 257, 1000} {
		entries = append(entries, pbtfixtures.Entry{Key: eip8297.TreeKeyStorage(address, pbinResolverSlot(slot)), Value: pbinResolverValue(0x40, byte(slot))})
	}
	codeHash := common.Hash{0x55}
	for chunk := range 3 {
		entries = append(entries, pbtfixtures.Entry{Key: eip8297.TreeKeyCodeChunk(codeHash, chunk), Value: pbinResolverValue(0x60, byte(chunk))})
	}
	sort.Slice(entries, func(i, j int) bool { return bytes.Compare(entries[i].Key, entries[j].Key) < 0 })
	return entries
}

func pbinResolverShapePools() [][]pbtfixtures.Entry {
	accounts := make([]pbtfixtures.Entry, 0, 8)
	for address := byte(1); address <= 8; address++ {
		accounts = append(accounts, pbtfixtures.Entry{Key: eip8297.TreeKeyAccount([]byte{address}, eip8297.BasicDataLeafKey), Value: testTrieValueBytes(address)})
	}
	codes := make([]pbtfixtures.Entry, 0, 8)
	for hashValue := byte(1); hashValue <= 4; hashValue++ {
		var codeHash common.Hash
		codeHash[0] = hashValue
		for chunk := range 2 {
			codes = append(codes, pbtfixtures.Entry{Key: eip8297.TreeKeyCodeChunk(codeHash, chunk), Value: pbinResolverValue(hashValue, byte(chunk))})
		}
	}
	address := []byte{0x42}
	storage := make([]pbtfixtures.Entry, 0, 6)
	for _, slot := range []uint64{0, 63, 64, 255, 256, 272} {
		storage = append(storage, pbtfixtures.Entry{Key: eip8297.TreeKeyStorage(address, pbinResolverSlot(slot)), Value: pbinResolverValue(0x42, byte(slot))})
	}
	return [][]pbtfixtures.Entry{accounts, codes, storage, pbinResolverShapeSample()}
}

func pbinResolverShapeSample() []pbtfixtures.Entry {
	var first, second [32]byte
	second[0] = 0x80
	return []pbtfixtures.Entry{
		{Key: eip8297.TreeKeyAccount([]byte{1}, eip8297.BasicDataLeafKey), Value: testTrieValueBytes(1)},
		{Key: eip8297.TreeKeyAccount([]byte{8}, eip8297.BasicDataLeafKey), Value: testTrieValueBytes(8)},
		{Key: eip8297.TreeKeyCodeChunk(common.Hash{1}, 0), Value: pbinResolverValue(1, 0)},
		{Key: eip8297.TreeKeyStorage([]byte{0x42}, pbinResolverSlot(0)), Value: pbinResolverValue(0x42, 0)},
		{Key: eip8297.TreeKeyStorage([]byte{0x42}, pbinResolverSlot(256)), Value: pbinResolverValue(0x42, 1)},
		{Key: eip8297.TreeKeyCodeChunk(common.Hash{2}, 1), Value: pbinResolverValue(2, 1)},
		{Key: eip8297.TreeKey(eip8297.AccountZone, first[:], eip8297.BasicDataLeafKey), Value: testTrieValueBytes(0x70)},
		{Key: eip8297.TreeKey(eip8297.AccountZone, second[:], eip8297.BasicDataLeafKey), Value: testTrieValueBytes(0x71)},
	}
}

func pbinResolverCorruptionEntries() []pbtfixtures.Entry {
	entries := make([]pbtfixtures.Entry, 0, 10)
	for address := byte(1); address <= 8; address++ {
		entries = append(entries, pbtfixtures.Entry{Key: eip8297.TreeKeyAccount([]byte{address}, eip8297.BasicDataLeafKey), Value: testTrieValueBytes(address)})
	}
	address := []byte{9}
	for slot := uint64(256); slot <= 272; slot++ {
		entries = append(entries, pbtfixtures.Entry{Key: eip8297.TreeKeyStorage(address, pbinResolverSlot(slot)), Value: pbinResolverValue(9, byte(slot))})
	}
	return entries
}

func pbinOverflowShapeEntries(count int) []pbtfixtures.Entry {
	address := make([]byte, 20)
	address[len(address)-1] = 0xd3
	firstStorage := eip8297.TreeKeyStorage(address, pbinResolverSlot(256))
	firstStem := bytes.Clone(firstStorage[1:33])
	neighborStem := bytes.Clone(firstStem)
	neighborStem[len(neighborStem)-1]++
	entries := []pbtfixtures.Entry{
		{Key: eip8297.TreeKey(eip8297.AccountZone, firstStem, eip8297.BasicDataLeafKey), Value: testTrieValueBytes(1)},
		{Key: eip8297.TreeKey(eip8297.AccountZone, firstStem, eip8297.CodeHashLeafKey), Value: pbinResolverValue(1, 1)},
		{Key: eip8297.TreeKey(eip8297.AccountZone, neighborStem, eip8297.BasicDataLeafKey), Value: testTrieValueBytes(2)},
		{Key: eip8297.TreeKey(eip8297.AccountZone, neighborStem, eip8297.CodeHashLeafKey), Value: pbinResolverValue(2, 2)},
	}
	for slot := uint64(256); slot < 256+uint64(count); slot++ {
		entries = append(entries, pbtfixtures.Entry{
			Key:   eip8297.TreeKeyStorage(address, pbinResolverSlot(slot)),
			Value: pbinResolverValue(0xd3, byte(slot)),
		})
	}
	return entries
}

func pbinForEachSubset(entries []pbtfixtures.Entry, minSize, maxSize int, visit func([]pbtfixtures.Entry)) {
	var subset []pbtfixtures.Entry
	var walk func(int, int)
	walk = func(start, size int) {
		if size == 0 {
			visit(append([]pbtfixtures.Entry(nil), subset...))
			return
		}
		for index := start; index <= len(entries)-size; index++ {
			subset = append(subset, entries[index])
			walk(index+1, size-1)
			subset = subset[:len(subset)-1]
		}
	}
	for size := minSize; size <= maxSize && size <= len(entries); size++ {
		walk(0, size)
	}
}

func pbinResolverRows(t *testing.T, entries []pbtfixtures.Entry) (*trieTestContext, common.Hash) {
	t.Helper()
	sort.Slice(entries, func(i, j int) bool { return bytes.Compare(entries[i].Key, entries[j].Key) < 0 })
	ctx := newTrieTestContext()
	root, err := NewTrie(ctx).Process(entriesToOps(entries))
	require.NoError(t, err)
	return ctx, root
}

func pbinAssertResolverShape(t *testing.T, name string, entries []pbtfixtures.Entry) {
	t.Helper()
	ctx, engineRoot := pbinResolverRows(t, entries)
	wantNodes, wantRoot := pbinOracleNodes(t, entries)
	require.Equalf(t, wantRoot, engineRoot, "shape %s root", name)
	resolver := NewPBinWitnessResolver(ctx, wantRoot)
	pbinAssertResolverNodes(t, resolver, name, wantNodes)
	for _, path := range pbinShapeAbsentPaths(wantNodes) {
		got, err := resolver.Resolve(path)
		require.NoErrorf(t, err, "shape %s absent path %x", name, path)
		require.Nilf(t, got, "shape %s absent path %x returned a neighbour", name, path)
	}
}

func pbinAssertResolverNodes(t *testing.T, resolver *PBinWitnessResolver, name string, wantNodes []pbinOracleNode) {
	t.Helper()
	for _, want := range wantNodes {
		got, err := resolver.Resolve(want.path)
		require.NoErrorf(t, err, "shape %s path %x", name, want.path)
		require.Equalf(t, want.blob, got, "shape %s blob comparison at %x", name, want.path)
	}
}

func pbinShapeAbsentPaths(nodes []pbinOracleNode) [][]byte {
	existing := make(map[string]struct{}, len(nodes))
	paths := make([][]byte, 0)
	for _, node := range nodes {
		existing[string(node.path)] = struct{}{}
	}
	add := func(path eip8297.Bitpath) {
		encoded := witness.PBinPath(&path)
		if _, ok := existing[string(encoded)]; ok {
			return
		}
		if len(encoded) == 0 {
			return
		}
		existing[string(encoded)] = struct{}{}
		paths = append(paths, encoded)
	}
	for _, node := range nodes {
		path, err := pbinDecodeWitnessPath(node.path)
		if err != nil {
			continue
		}
		if path.BitLen > 0 {
			sibling := path
			last := sibling.BitLen - 1
			sibling.SetBitAt(last, 1-sibling.Bit(last))
			add(sibling)
		}
		decoded, err := witness.PBinDecodeBlob(node.blob)
		if err != nil || (decoded.Leaf == nil && decoded.Group == nil) || path.BitLen == eip8297.MaxPathBits {
			continue
		}
		for bit := range uint64(2) {
			extension := path
			extension.AppendBit(bit)
			add(extension)
		}
	}
	return paths
}

func entriesToOps(entries []pbtfixtures.Entry) []Op {
	ops := make([]Op, len(entries))
	for i, entry := range entries {
		ops[i] = Op{Key: entry.Key, Value: valueArray(entry.Value)}
	}
	return ops
}

type pbinResolverHistoryContext struct {
	*trieTestContext
	parent map[string][]byte
}

func (c *pbinResolverHistoryContext) ParentBranch(key []byte) ([]byte, kv.Step, error) {
	return bytes.Clone(c.parent[string(key)]), 0, nil
}

func pbinParentHistory(t *testing.T) (*pbinResolverHistoryContext, common.Hash, []byte) {
	t.Helper()
	entries := pbinResolverEntries()[:8]
	parent, _ := pbinResolverRows(t, entries)
	parentRoot, err := NewTrie(parent).RootHash()
	require.NoError(t, err)
	latest := newTrieTestContext()
	latest.records = cloneRecords(parent.records)
	requireProcess(t, latest, []Op{{Key: entries[0].Key, Value: testTrieValue(0x88)}})
	wantNodes, wantRoot := pbinOracleNodes(t, entries)
	require.Equal(t, wantRoot, parentRoot)
	return &pbinResolverHistoryContext{latest, parent.records}, parentRoot, wantNodes[0].blob
}

func pbinResolverValue(prefix, suffix byte) []byte {
	value := make([]byte, eip8297.ValueLength)
	value[0] = prefix
	value[len(value)-1] = suffix
	return value
}

func pbinResolverSlot(value uint64) []byte {
	slot := make([]byte, 32)
	binary.BigEndian.PutUint64(slot[24:], value)
	return slot
}

func pbinResolverAbsentPaths() [][]byte {
	bits := bytes.Repeat([]byte{0xff}, 66)
	longPath := eip8297.PathFromBits(bits, 527)
	shortPath := eip8297.PathFromBits(bits, 526)
	return [][]byte{
		witness.PBinPath(&longPath),
		witness.PBinPath(&shortPath),
	}
}

func pbinOracleNodes(t *testing.T, entries []pbtfixtures.Entry) ([]pbinOracleNode, common.Hash) {
	t.Helper()
	var result []pbinOracleNode
	root := pbinOracleBuild(t, entries, eip8297.Bitpath{}, &result)
	sort.Slice(result, func(i, j int) bool { return bytes.Compare(result[i].path, result[j].path) < 0 })
	return result, root.hash
}

func pbinOracleBuild(t *testing.T, entries []pbtfixtures.Entry, walk eip8297.Bitpath, nodes *[]pbinOracleNode) pbinOracleNode {
	t.Helper()
	if len(entries) == 0 {
		t.Fatal("empty oracle subtree")
	}
	if len(entries) == 1 {
		blob, err := witness.PBinEncodeLeaf(entries[0].Key, entries[0].Value)
		require.NoError(t, err)
		return pbinOracleStore(walk, blob, nodes)
	}
	stem := entries[0].Key[:len(entries[0].Key)-1]
	allStem := true
	for _, entry := range entries[1:] {
		if !bytes.Equal(stem, entry.Key[:len(entry.Key)-1]) {
			allStem = false
			break
		}
	}
	if allStem {
		group := witness.PBinGroup{Position: uint16(walk.BitLen), Stem: bytes.Clone(stem), Subs: make([]byte, len(entries)), Values: make([][]byte, len(entries))}
		for i, entry := range entries {
			group.Subs[i] = entry.Key[len(entry.Key)-1]
			group.Values[i] = bytes.Clone(entry.Value)
		}
		blob, err := witness.PBinEncodeGroup(group)
		require.NoError(t, err)
		return pbinOracleStore(walk, blob, nodes)
	}
	firstPath := eip8297.PathFromBytes(entries[0].Key)
	lastPath := eip8297.PathFromBytes(entries[len(entries)-1].Key)
	divergence := walk.BitLen
	for divergence < firstPath.BitLen && divergence < lastPath.BitLen && firstPath.Bit(divergence) == lastPath.Bit(divergence) {
		divergence++
	}
	prefix := firstPath.Slice(walk.BitLen, divergence)
	leftEntries := make([]pbtfixtures.Entry, 0, len(entries))
	rightEntries := make([]pbtfixtures.Entry, 0, len(entries))
	for _, entry := range entries {
		path := eip8297.PathFromBytes(entry.Key)
		if path.Bit(divergence) == 0 {
			leftEntries = append(leftEntries, entry)
		} else {
			rightEntries = append(rightEntries, entry)
		}
	}
	leftWalk := walk
	leftWalk.Append(&prefix)
	leftWalk.AppendBit(0)
	rightWalk := walk
	rightWalk.Append(&prefix)
	rightWalk.AppendBit(1)
	left := pbinOracleBuild(t, leftEntries, leftWalk, nodes)
	right := pbinOracleBuild(t, rightEntries, rightWalk, nodes)
	blob, err := witness.PBinEncodeBranch(&prefix, &left.hash, &right.hash)
	require.NoError(t, err)
	return pbinOracleStore(walk, blob, nodes)
}

func pbinOracleStore(walk eip8297.Bitpath, blob []byte, nodes *[]pbinOracleNode) pbinOracleNode {
	hash, err := witness.PBinHashBlob(blob)
	if err != nil {
		panic(err)
	}
	node := pbinOracleNode{path: witness.PBinPath(&walk), blob: blob, hash: hash}
	*nodes = append(*nodes, node)
	return node
}
