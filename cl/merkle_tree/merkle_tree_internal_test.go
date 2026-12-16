package merkle_tree

import (
	"fmt"
	"math"
	"testing"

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
					require.LessOrEqual(t, cap(layer), ceil(int(limit), 2<<i)*length.Hash, "count %d layer %d", count, i)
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
