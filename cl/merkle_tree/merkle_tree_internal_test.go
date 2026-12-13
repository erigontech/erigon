package merkle_tree

import (
	"fmt"
	"math"
	"testing"
	"unsafe"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/length"
)

func testLeaf(idx int, out []byte) {
	clear(out[:length.Hash])
	out[0] = byte(idx)
	out[1] = byte(idx >> 8)
	out[length.Hash-1] = 1
}

func atLimitBytes(limit uint64, i int) int {
	width := uint64(1) << (i + 1)
	return int((limit+width-1)/width) * length.Hash
}

func referenceRoot(t *testing.T, count int, limit uint64) common.Hash {
	flat := make([]byte, count*length.Hash)
	for i := range count {
		testLeaf(i, flat[i*length.Hash:])
	}
	var root common.Hash
	require.NoError(t, MerkleRootFromFlatFromIntermediateLevelWithLimit(flat, root[:], int(limit), 0))
	return root
}

func newTestTree(count, depth int, limit *uint64) *MerkleTree {
	tree := &MerkleTree{}
	tree.Initialize(count, depth, testLeaf, limit)
	return tree
}

func requireLayersExact(t *testing.T, m *MerkleTree) {
	t.Helper()
	require.Equal(t, len(m.layers), cap(m.layers))
	for i, layer := range m.layers {
		if layer != nil {
			require.Equal(t, len(layer), cap(layer), "layer %d", i)
		}
	}
}

func TestMerkleTreeGrowingListKeepsGrowthCapacity(t *testing.T) {
	limit := uint64(1 << 20)
	limited, twin := newTestTree(100, 12, &limit), newTestTree(100, 12, nil)
	requireSameCaps := func() {
		t.Helper()
		require.Equal(t, len(twin.layers), len(limited.layers))
		for i := range twin.layers {
			require.Equal(t, cap(twin.layers[i]), cap(limited.layers[i]), "layer %d", i)
		}
	}
	limited.ComputeRoot()
	twin.ComputeRoot()
	requireSameCaps()
	for range 300 {
		limited.AppendLeaf()
		twin.AppendLeaf()
		limited.ComputeRoot()
		twin.ComputeRoot()
		requireSameCaps()
	}
}

func TestMerkleTreeHugeLimitKeepsGrowthCapacity(t *testing.T) {
	for _, limit := range []uint64{math.MaxUint64, math.MaxUint64 - 1, 1<<63 + 1} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			limited, twin := newTestTree(100, 12, &limit), newTestTree(100, 12, nil)
			for range 5 {
				limited.AppendLeaf()
				twin.AppendLeaf()
			}
			for i := range twin.layers {
				require.Equal(t, cap(twin.layers[i]), cap(limited.layers[i]), "layer %d", i)
			}
		})
	}
}

func TestMerkleTreeCopyIntoReusesLargerDestination(t *testing.T) {
	limit := uint64(256)
	large := newTestTree(256, 8, &limit)
	large.ComputeRoot()
	var dst MerkleTree
	large.CopyInto(&dst)
	pointers := make([]*byte, len(dst.layers))
	caps := make([]int, len(dst.layers))
	for i, layer := range dst.layers {
		pointers[i], caps[i] = unsafe.SliceData(layer), cap(layer)
	}

	small := newTestTree(200, 8, &limit)
	small.ComputeRoot()
	small.CopyInto(&dst)

	for i, layer := range dst.layers {
		require.Same(t, pointers[i], unsafe.SliceData(layer), "layer %d", i)
		require.Equal(t, caps[i], cap(layer), "layer %d", i)
	}
	require.Equal(t, referenceRoot(t, 200, limit), dst.ComputeRoot())
}

func TestMerkleTreeFullTreeLayersAreExact(t *testing.T) {
	cases := []struct {
		limit uint64
		depth int
	}{{3, 8}, {5, 8}, {6, 8}, {12, 8}, {64, 8}, {256, 8}, {8192, 12}}
	for _, tc := range cases {
		for _, markFirst := range []bool{false, true} {
			t.Run(fmt.Sprintf("limit%d_mark%t", tc.limit, markFirst), func(t *testing.T) {
				count := int(tc.limit)
				tree := newTestTree(count, tc.depth, &tc.limit)
				if markFirst {
					tree.MarkLeafAsDirty(count - 1)
				}
				require.Equal(t, referenceRoot(t, count, tc.limit), tree.ComputeRoot())
				requireLayersExact(t, tree)
			})
		}
	}
}

func TestMerkleTreeReinitializeUsesNewLimit(t *testing.T) {
	for _, first := range []*uint64{nil, new(uint64(1 << 20))} {
		tree := newTestTree(100, 12, first)
		tree.ComputeRoot()
		limit := uint64(256)
		tree.Initialize(256, 8, testLeaf, &limit)
		require.Equal(t, referenceRoot(t, 256, limit), tree.ComputeRoot())
		requireLayersExact(t, tree)
	}
}

func TestMerkleTreeTailTreeCapacityBoundedByLimit(t *testing.T) {
	for _, limit := range []uint64{3, 5, 6, 12, 64, 256} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			tree := newTestTree(1, 8, &limit)
			tree.ComputeRoot()
			for count := 2; count <= int(limit); count++ {
				tree.AppendLeaf()
				tree.MarkLeafAsDirty(count - 1)
				require.Equal(t, referenceRoot(t, count, limit), tree.ComputeRoot(), "count %d", count)
				for i, layer := range tree.layers {
					require.LessOrEqual(t, len(layer), cap(layer), "count %d layer %d", count, i)
					require.LessOrEqual(t, cap(layer), atLimitBytes(limit, i), "count %d layer %d", count, i)
				}
			}
			requireLayersExact(t, tree)
		})
	}

	limit := uint64(256)
	tree := newTestTree(200, 8, &limit)
	tree.ComputeRoot()
	require.Equal(t, 4096, cap(tree.layers[0]))
}

func TestMerkleTreeCopyIntoFreshIsExact(t *testing.T) {
	for _, tc := range []struct {
		count int
		limit uint64
	}{{5, 5}, {12, 12}, {256, 256}, {200, 256}, {4, 6}} {
		tree := newTestTree(tc.count, 8, &tc.limit)
		tree.ComputeRoot()
		var dst MerkleTree
		tree.CopyInto(&dst)
		requireLayersExact(t, &dst)
	}
}

func dirtyTrackingBytes(m *MerkleTree) int {
	return cap(m.dirtyLeaves) * 8
}

func TestMerkleTreeDirtyTrackingUsesOneBitPerLeaf(t *testing.T) {
	limit := uint64(1 << 20)
	for _, n := range []int{1, 63, 64, 65, 200, 256, 8192} {
		require.Equal(t, (n+63)/64*8, dirtyTrackingBytes(newTestTree(n, 12, &limit)), "n %d", n)
	}

	tree := newTestTree(64, 12, &limit)
	tree.AppendLeaf()
	require.Equal(t, 16, dirtyTrackingBytes(tree))

	var dst MerkleTree
	newTestTree(200, 12, &limit).CopyInto(&dst)
	require.Equal(t, 32, dirtyTrackingBytes(&dst))
}
