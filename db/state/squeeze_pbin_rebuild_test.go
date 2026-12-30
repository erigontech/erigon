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

package state

import (
	"bytes"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/commitment/eip8297"
	"github.com/erigontech/erigon/execution/commitment/v3/pbt"
)

func pbinRebuildBatches(ops []pbt.Op, tmpDir string, maxOps, maxBytes int) ([][]pbt.Op, error) {
	var batches [][]pbt.Op
	err := pbinForEachLeafBatch(tmpDir, maxOps, maxBytes, nil, func(batch []pbt.Op, _ []uint64, _ [][]byte, _ bool) error {
		batches = append(batches, slices.Clone(batch))
		return nil
	}, func(emit func(PBinLeaf) error) error {
		for i := range ops {
			if err := emit(PBinLeaf{Key: ops[i].Key, Value: ops[i].Value[:], Stamp: uint64(i)}); err != nil {
				return err
			}
		}
		return nil
	})
	return batches, err
}

func pbinSortedOps(ops []pbt.Op) []pbt.Op {
	sorted := slices.Clone(ops)
	slices.SortFunc(sorted, func(a, b pbt.Op) int { return bytes.Compare(a.Key, b.Key) })
	return sorted
}

func TestPBinRebuildBatchesRejectUnorderedStream(t *testing.T) {
	addressA := bytes.Repeat([]byte{0x01}, 20)
	addressB := bytes.Repeat([]byte{0x02}, 20)
	ops := []pbt.Op{
		{Key: eip8297.TreeKeyAccount(addressB, eip8297.BasicDataLeafKey), Value: [32]byte{1}},
		{Key: eip8297.TreeKeyAccount(addressA, eip8297.BasicDataLeafKey), Value: [32]byte{2}},
	}
	ops = pbinSortedOps(ops)
	ops[0], ops[1] = ops[1], ops[0]
	_, err := pbinRebuildBatches(ops, t.TempDir(), 2, 1<<20)
	require.ErrorContains(t, err, "operation stream is not strictly ordered")
}

func TestPBinRebuildBatchesFollowTreeKeyOrder(t *testing.T) {
	addressA := bytes.Repeat([]byte{0x01}, 20)
	addressB := bytes.Repeat([]byte{0x02}, 20)
	ops := []pbt.Op{
		{Key: eip8297.TreeKeyStorage(addressB, bytes.Repeat([]byte{0x02}, 32)), Value: [32]byte{1}},
		{Key: eip8297.TreeKeyAccount(addressA, eip8297.BasicDataLeafKey), Value: [32]byte{2}},
		{Key: eip8297.TreeKeyCodeChunk(common.BytesToHash(bytes.Repeat([]byte{0x03}, 32)), 0), Value: [32]byte{3}},
		{Key: eip8297.TreeKeyAccount(addressB, eip8297.BasicDataLeafKey), Value: [32]byte{4}},
	}

	ops = pbinSortedOps(ops)
	batches, err := pbinRebuildBatches(ops, t.TempDir(), 2, 1<<20)
	require.NoError(t, err)
	lastInPartition := make(map[pbinPartition][]byte)
	seen := 0
	for _, batch := range batches {
		require.NotEmpty(t, batch)
		for i, op := range batch {
			if i > 0 {
				require.Less(t, bytes.Compare(batch[i-1].Key, op.Key), 0, "batch is not sorted")
			}
			partition := pbinPartitionOf(op.Key)
			if last, ok := lastInPartition[partition]; ok {
				require.Less(t, bytes.Compare(last, op.Key), 0, "partition %x is out of order", partition[:])
			}
			lastInPartition[partition] = op.Key
			seen++
		}
	}
	require.Equal(t, len(ops), seen)
}

func TestPBinRebuildBatchesEmpty(t *testing.T) {
	batches, err := pbinRebuildBatches(nil, t.TempDir(), 2, 256)
	require.NoError(t, err)
	require.Empty(t, batches)
}

func TestPBinRebuildBatchesSplitWhale(t *testing.T) {
	address := bytes.Repeat([]byte{0x7a}, 20)
	ops := make([]pbt.Op, 0, 6)
	for slot := byte(64); slot < 70; slot++ {
		key := make([]byte, 32)
		key[len(key)-1] = slot
		ops = append(ops, pbt.Op{Key: eip8297.TreeKeyStorage(address, key), Value: [32]byte{slot}})
	}

	batches, err := pbinRebuildBatches(ops, t.TempDir(), 2, 1<<20)
	require.NoError(t, err)
	require.Len(t, batches, 3)
	for _, batch := range batches {
		require.Len(t, batch, 2)
	}
	require.Equal(t, ops[0].Key, batches[0][0].Key)
	require.Equal(t, ops[len(ops)-1].Key, batches[2][1].Key)
}

func TestPBinRebuildBatchStreamPreservesOperations(t *testing.T) {
	address := bytes.Repeat([]byte{0x3a}, 20)
	ops := []pbt.Op{
		{Key: eip8297.TreeKeyStorage(address, bytes.Repeat([]byte{0x02}, 32)), Value: [32]byte{1}},
		{Key: eip8297.TreeKeyAccount(address, eip8297.BasicDataLeafKey), Value: [32]byte{2}},
		{Key: eip8297.TreeKeyStorage(address, bytes.Repeat([]byte{0x01}, 32)), Value: [32]byte{3}},
	}
	ops = pbinSortedOps(ops)
	want, err := pbinRebuildBatches(ops, t.TempDir(), 10, 1<<20)
	require.NoError(t, err)
	require.Len(t, want, 1)
	require.ElementsMatch(t, ops, want[0])
}
