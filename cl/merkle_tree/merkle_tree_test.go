package merkle_tree_test

import (
	"fmt"
	"runtime"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/merkle_tree"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/length"
)

func getExpectedRoot(t *testing.T, testBuffer []byte) common.Hash {
	var root common.Hash
	require.NoError(t, merkle_tree.MerkleRootFromFlatLeaves(testBuffer, root[:]))
	return root
}

func getExpectedRootWithLimit(t *testing.T, testBuffer []byte, limit int) common.Hash {
	var root common.Hash
	require.NoError(t, merkle_tree.MerkleRootFromFlatLeavesWithLimit(testBuffer, root[:], uint64(limit)))
	return root
}

func TestPowerOf2MerkleTree(t *testing.T) {
	mt := merkle_tree.MerkleTree{}
	testBuffer := make([]byte, 4*length.Hash)
	testBuffer[0] = 1
	testBuffer[32] = 2
	testBuffer[64] = 3
	testBuffer[96] = 9
	mt.Initialize(4, 6, func(idx int, out []byte) {
		copy(out, testBuffer[idx*length.Hash:(idx+1)*length.Hash])
	}, nil)
	expectedRoot1 := getExpectedRoot(t, testBuffer)
	require.Equal(t, expectedRoot1, mt.ComputeRoot())
	testBuffer[64] = 4
	require.Equal(t, expectedRoot1, mt.ComputeRoot())
	mt.MarkLeafAsDirty(2)
	expectedRoot2 := getExpectedRoot(t, testBuffer)
	require.Equal(t, expectedRoot2, mt.ComputeRoot())
	testBuffer[64] = 3
	mt.MarkLeafAsDirty(2)
	require.Equal(t, expectedRoot1, mt.ComputeRoot())
}

func TestMerkleTreeAppendLeaf(t *testing.T) {
	mt := merkle_tree.MerkleTree{}
	testBuffer := make([]byte, 4*length.Hash)
	testBuffer[0] = 1
	testBuffer[32] = 2
	testBuffer[64] = 3
	testBuffer[96] = 9
	mt.Initialize(4, 6, func(idx int, out []byte) {
		copy(out, testBuffer[idx*length.Hash:(idx+1)*length.Hash])
	}, nil)
	// Test AppendLeaf
	mt.AppendLeaf()
	testBuffer = append(testBuffer, make([]byte, 4*length.Hash)...) //nolint:makezero
	testBuffer[128] = 5
	expectedRoot1 := getExpectedRoot(t, testBuffer)
	require.Equal(t, expectedRoot1, mt.ComputeRoot())
	// adding 3 more empty leaves should not change the root
	mt.AppendLeaf()
	mt.AppendLeaf()
	mt.AppendLeaf()
	require.Equal(t, expectedRoot1, mt.ComputeRoot())
}

func TestMerkleTreeRootEmpty(t *testing.T) {
	mt := merkle_tree.MerkleTree{}
	mt.Initialize(0, 6, func(idx int, out []byte) {
	}, nil)
	require.Equal(t, "0x0000000000000000000000000000000000000000000000000000000000000000", mt.ComputeRoot().String())
}

func TestMerkleTreeRootSingleElement(t *testing.T) {
	mt := merkle_tree.MerkleTree{}
	testBuffer := make([]byte, length.Hash)
	testBuffer[0] = 1
	mt.Initialize(1, 6, func(idx int, out []byte) {
		copy(out, testBuffer)
	}, nil)
	require.Equal(t, "0x0100000000000000000000000000000000000000000000000000000000000000", mt.ComputeRoot().String())
}

func TestMerkleTreeAppendLeafWithLowMaxDepth(t *testing.T) {
	mt := merkle_tree.MerkleTree{}
	testBuffer := make([]byte, 4*length.Hash)
	testBuffer[0] = 1
	testBuffer[32] = 2
	testBuffer[64] = 3
	testBuffer[96] = 9
	mt.Initialize(4, 2, func(idx int, out []byte) {
		copy(out, testBuffer[idx*length.Hash:(idx+1)*length.Hash])
	}, nil)
	// Test AppendLeaf
	mt.AppendLeaf()
	testBuffer = append(testBuffer, make([]byte, 4*length.Hash)...) //nolint:makezero
	testBuffer[128] = 5
	expectedRoot := getExpectedRoot(t, testBuffer)
	require.Equal(t, expectedRoot, mt.ComputeRoot())
	// adding 3 more empty leaves should not change the root
	mt.AppendLeaf()
	mt.AppendLeaf()
	mt.AppendLeaf()
	require.Equal(t, expectedRoot, mt.ComputeRoot())
}

func TestMerkleTree17Elements(t *testing.T) {
	mt := merkle_tree.MerkleTree{}
	testBuffer := make([]byte, 17*length.Hash)
	testBuffer[0] = 1
	testBuffer[32] = 2
	testBuffer[64] = 3
	testBuffer[96] = 9
	testBuffer[128] = 5
	mt.Initialize(17, 2, func(idx int, out []byte) {
		copy(out, testBuffer[idx*length.Hash:(idx+1)*length.Hash])
	}, nil)
	// Test AppendLeaf
	expectedRoot := getExpectedRoot(t, testBuffer)
	require.Equal(t, expectedRoot, mt.ComputeRoot())
}

func TestMerkleTreeAppendLeafWithLowMaxDepthAndLimitAndTestWR(t *testing.T) {
	mt := merkle_tree.MerkleTree{}
	testBuffer := make([]byte, 4*length.Hash)
	testBuffer[0] = 1
	testBuffer[32] = 2
	testBuffer[64] = 3
	testBuffer[96] = 9
	lm := uint64(1 << 12)
	mt.Initialize(4, 2, func(idx int, out []byte) {
		copy(out, testBuffer[idx*length.Hash:(idx+1)*length.Hash])
	}, &lm)
	// Test AppendLeaf
	mt.AppendLeaf()
	testBuffer = append(testBuffer, make([]byte, 4*length.Hash)...) //nolint:makezero
	testBuffer[128] = 5
	expectedRoot := getExpectedRootWithLimit(t, testBuffer, int(lm))
	require.Equal(t, expectedRoot, mt.ComputeRoot())
}

func TestMerkleTreeBaseLevel(t *testing.T) {
	const base = 5
	want := func(leaves [][32]byte, limit uint64) common.Hash {
		var root [32]byte
		require.NoError(t, merkle_tree.MerkleRootFromFlatFromIntermediateLevelWithLimit(flatChunks(leaves), root[:], int(limit)<<base, base))
		return root
	}
	for _, limit := range []uint64{1, 4, 16, 5000} {
		for count := 1; count <= min(int(limit), 40); count++ {
			t.Run(fmt.Sprintf("limit%d_leaves%d", limit, count), func(t *testing.T) {
				leaves := progressiveTestChunks(count)
				tree := &merkle_tree.MerkleTree{}
				tree.Initialize(count, merkle_tree.OptimalMaxTreeCacheDepth, func(idx int, out []byte) { copy(out, leaves[idx][:]) }, &limit)
				tree.SetBaseLevel(base)
				require.Equal(t, want(leaves, limit), tree.ComputeRoot())

				leaves[count-1][0] ^= 1
				tree.MarkLeafAsDirty(count - 1)
				require.Equal(t, want(leaves, limit), tree.ComputeRoot())

				if uint64(count) < limit {
					leaves = append(leaves, [32]byte{7})
					tree.AppendLeaf()
					tree.MarkLeafAsDirty(count)
					require.Equal(t, want(leaves, limit), tree.ComputeRoot())
				}

				var copied merkle_tree.MerkleTree
				tree.CopyInto(&copied)
				copied.SetComputeLeafFn(func(idx int, out []byte) { copy(out, leaves[idx][:]) })
				leaves[0][0] ^= 1
				copied.MarkLeafAsDirty(0)
				require.Equal(t, want(leaves, limit), copied.ComputeRoot())
			})
		}
	}
}

func TestMerkleTreeAppendAfterCopy(t *testing.T) {
	const count = 200
	leaves := progressiveTestChunks(count)
	leaf := func(idx int, out []byte) { copy(out, leaves[idx][:]) }
	tree := new(merkle_tree.MerkleTree)
	tree.Initialize(60, merkle_tree.OptimalMaxTreeCacheDepth, leaf, nil)
	tree.ComputeRoot()
	for n := 60; n < count; n++ {
		copied := new(merkle_tree.MerkleTree)
		tree.CopyInto(copied)
		copied.AppendLeaf()
		copied.MarkLeafAsDirty(n)
		for _, idx := range []int{n - 60, n - 58} {
			leaves[idx][0] ^= 1
			copied.MarkLeafAsDirty(idx)
		}
		pending := new(merkle_tree.MerkleTree)
		copied.CopyInto(pending)
		want := getExpectedRoot(t, flatChunks(leaves[:n+1]))
		require.Equal(t, want, copied.ComputeRoot(), "%d leaves", n+1)
		require.Equal(t, want, pending.ComputeRoot(), "copy of a dirty tree, %d leaves", n+1)
		tree = copied
	}
}

func TestMerkleTreeMarkLeafOutOfRange(t *testing.T) {
	tree := new(merkle_tree.MerkleTree)
	tree.Initialize(5, merkle_tree.OptimalMaxTreeCacheDepth, func(_ int, out []byte) { clear(out) }, nil)
	want := tree.ComputeRoot()

	for _, idx := range []int{5, 10, 63, 64} {
		require.Panics(t, func() { tree.MarkLeafAsDirty(idx) }, "leaf %d of 5", idx)
	}

	require.Equal(t, want, tree.ComputeRoot())
	tree.AppendLeaf()
	require.NotPanics(t, func() { tree.MarkLeafAsDirty(5) })
}

func TestMerkleTreeCopyHasNoSpareSpace(t *testing.T) {
	const leaves = 1 << 16
	tree := new(merkle_tree.MerkleTree)
	tree.Initialize(leaves, merkle_tree.OptimalMaxTreeCacheDepth, func(idx int, out []byte) {
		clear(out)
		out[0] = byte(idx)
	}, nil)
	want := tree.ComputeRoot()
	copied := new(merkle_tree.MerkleTree)

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	tree.CopyInto(copied)
	runtime.ReadMemStats(&after)

	const layers = leaves * length.Hash // the layers above the leaves hold one hash per leaf in total
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(layers)*102/100)
	copied.MarkLeafAsDirty(0)
	require.Equal(t, want, copied.ComputeRoot())
}

func TestMerkleTreeRepeatedCopyKeepsOneAllocation(t *testing.T) {
	const leaves = 1 << 16
	copied := new(merkle_tree.MerkleTree)
	heap := func() uint64 {
		var stats runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&stats)
		return stats.HeapAlloc
	}

	before := heap()
	for _, n := range []int{leaves + 1, leaves + 5, leaves + 7} {
		tree := new(merkle_tree.MerkleTree)
		tree.Initialize(n, merkle_tree.OptimalMaxTreeCacheDepth, func(_ int, out []byte) { clear(out) }, nil)
		tree.ComputeRoot()
		tree.CopyInto(copied)
	}
	after := heap()

	require.Less(t, after, before+leaves*length.Hash*11/10)
	runtime.KeepAlive(copied)
}

func TestMerkleTreeBaseLevelRequiresLimit(t *testing.T) {
	tree := &merkle_tree.MerkleTree{}
	tree.Initialize(1, merkle_tree.OptimalMaxTreeCacheDepth, func(int, []byte) {}, nil)
	require.Panics(t, func() { tree.SetBaseLevel(5) })
	require.NotPanics(t, func() { tree.SetBaseLevel(0) })
}

func TestMerkleTreeReinitializeHashesLikeFresh(t *testing.T) {
	leaves := make([]byte, 3*length.Hash)
	for i := range leaves {
		leaves[i] = byte(i)
	}
	leaf := func(idx int, out []byte) { copy(out, leaves[idx*length.Hash:(idx+1)*length.Hash]) }
	used := func() *merkle_tree.MerkleTree {
		limit := uint64(4)
		mt := new(merkle_tree.MerkleTree)
		mt.Initialize(3, 6, leaf, &limit)
		mt.SetBaseLevel(3)
		mt.ComputeRoot()
		return mt
	}
	limit := uint64(8)
	for _, tc := range []struct {
		name   string
		leaves int
		limit  *uint64
	}{
		{"empty with limit", 0, &limit},
		{"leaves with limit", 3, &limit},
		{"leaves without limit", 3, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var fresh merkle_tree.MerkleTree
			fresh.Initialize(tc.leaves, 6, leaf, tc.limit)
			reused := used()

			reused.Initialize(tc.leaves, 6, leaf, tc.limit)

			require.Equal(t, fresh.ComputeRoot(), reused.ComputeRoot())
		})
	}
	var empty merkle_tree.MerkleTree
	empty.Initialize(0, 6, leaf, &limit)
	require.Equal(t, common.Hash(merkle_tree.ZeroHashes[3]), empty.ComputeRoot())
}

type testLeaves struct{ chunks [][32]byte }

func (l *testLeaves) compute(idx int, out []byte) { copy(out, l.chunks[idx][:]) }

func (l *testLeaves) root(t *testing.T, limit uint64, base int) common.Hash {
	var root common.Hash
	require.NoError(t, merkle_tree.MerkleRootFromFlatFromIntermediateLevelWithLimit(flatChunks(l.chunks), root[:], int(limit)<<base, base))
	return root
}

func (l *testLeaves) clone() *testLeaves {
	return &testLeaves{chunks: append([][32]byte(nil), l.chunks...)}
}

func newLimitedTree(l *testLeaves, depth int, limit uint64, base int) *merkle_tree.MerkleTree {
	tree := &merkle_tree.MerkleTree{}
	tree.Initialize(len(l.chunks), depth, l.compute, &limit)
	tree.SetBaseLevel(base)
	return tree
}

func TestMerkleTreeGrowthAndCopyMatchFlatRoot(t *testing.T) {
	for _, limit := range []uint64{12, 256, 1 << 40} {
		for _, count := range []int{1, 5, 64, 65, 200} {
			if uint64(count) > limit {
				continue
			}
			for _, depth := range []int{6, 12} {
				for _, base := range []int{0, 2} {
					t.Run(fmt.Sprintf("limit%d_count%d_depth%d_base%d", limit, count, depth, base), func(t *testing.T) {
						src := &testLeaves{chunks: progressiveTestChunks(count)}
						tree := newLimitedTree(src, depth, limit, base)
						require.Equal(t, src.root(t, limit, base), tree.ComputeRoot())

						for _, idx := range []int{0, count / 2, count - 1} {
							src.chunks[idx][1] ^= 0x55
							tree.MarkLeafAsDirty(idx)
						}
						require.Equal(t, src.root(t, limit, base), tree.ComputeRoot())

						for range min(int(limit)-count, 100) {
							src.chunks = append(src.chunks, [32]byte{byte(len(src.chunks)), 9})
							tree.AppendLeaf()
							tree.MarkLeafAsDirty(len(src.chunks) - 1)
							require.Equal(t, src.root(t, limit, base), tree.ComputeRoot())
						}

						larger := &testLeaves{chunks: progressiveTestChunks(len(src.chunks) + 300)}
						smaller := &testLeaves{chunks: progressiveTestChunks(max(len(src.chunks)/2, 1))}
						for name, dst := range map[string]*merkle_tree.MerkleTree{
							"fresh":   {},
							"larger":  newLimitedTree(larger, depth, limit+300, base),
							"smaller": newLimitedTree(smaller, depth, limit, base),
						} {
							if name != "fresh" {
								dst.ComputeRoot()
							}
							srcLeaves := src.clone()
							tree.SetComputeLeafFn(srcLeaves.compute)
							tree.CopyInto(dst)

							dstLeaves := srcLeaves.clone()
							dst.SetComputeLeafFn(dstLeaves.compute)
							srcLeaves.chunks[0][2] ^= 1
							tree.MarkLeafAsDirty(0)
							dstLeaves.chunks[len(dstLeaves.chunks)-1][3] ^= 1
							dst.MarkLeafAsDirty(len(dstLeaves.chunks) - 1)
							require.Equal(t, srcLeaves.root(t, limit, base), tree.ComputeRoot(), name)
							require.Equal(t, dstLeaves.root(t, limit, base), dst.ComputeRoot(), name)

							srcLeaves.chunks[0][2] ^= 1
							tree.MarkLeafAsDirty(0)
							require.Equal(t, src.root(t, limit, base), tree.ComputeRoot(), name)
						}
					})
				}
			}
		}
	}
}

func TestMerkleTreeDirtyMarksAtWordBoundaries(t *testing.T) {
	const limit = 256
	for _, count := range []int{63, 64, 65, 127, 128, 129} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			src := &testLeaves{chunks: progressiveTestChunks(count)}
			tree := newLimitedTree(src, 12, limit, 0)
			require.Equal(t, src.root(t, limit, 0), tree.ComputeRoot())

			for _, idx := range []int{0, 62, 63, 64, 127, 128, count - 1} {
				if idx >= count {
					continue
				}
				src.chunks[idx][1] ^= 0x33
				tree.MarkLeafAsDirty(idx)
			}
			require.Equal(t, src.root(t, limit, 0), tree.ComputeRoot())

			if count == 63 || count == 127 {
				for range 2 {
					src.chunks = append(src.chunks, [32]byte{byte(len(src.chunks)), 7})
					tree.AppendLeaf()
					tree.MarkLeafAsDirty(len(src.chunks) - 1)
					require.Equal(t, src.root(t, limit, 0), tree.ComputeRoot())
				}
			}
		})
	}
}

func TestMerkleTreeCopyIntoKeepsPendingDirtyLeaves(t *testing.T) {
	const limit = 256
	srcLeaves := &testLeaves{chunks: progressiveTestChunks(129)}
	src := newLimitedTree(srcLeaves, 12, limit, 0)
	src.ComputeRoot()
	for _, idx := range []int{0, 64, 128} {
		srcLeaves.chunks[idx][1] ^= 0x77
		src.MarkLeafAsDirty(idx)
	}
	dstLeaves := srcLeaves.clone()
	var dst merkle_tree.MerkleTree
	src.CopyInto(&dst)
	dst.SetComputeLeafFn(dstLeaves.compute)

	require.Equal(t, srcLeaves.root(t, limit, 0), src.ComputeRoot())
	require.Equal(t, dstLeaves.root(t, limit, 0), dst.ComputeRoot())
}

func TestMerkleTreeCopyIntoReusedDestinationBeforeFirstRoot(t *testing.T) {
	const count, limit = 256, 256
	for _, markBeforeCopy := range []bool{true, false} {
		t.Run(fmt.Sprintf("markBeforeCopy=%v", markBeforeCopy), func(t *testing.T) {
			leaves := &testLeaves{chunks: progressiveTestChunks(count)}
			dst := newLimitedTree(leaves, 12, limit, 0)
			dst.ComputeRoot()

			src := newLimitedTree(leaves, 12, limit, 0)
			if markBeforeCopy {
				src.MarkLeafAsDirty(count - 1)
			}
			src.CopyInto(dst)
			dst.SetComputeLeafFn(leaves.compute)
			if !markBeforeCopy {
				dst.MarkLeafAsDirty(count - 1)
			}

			require.Equal(t, leaves.root(t, limit, 0), dst.ComputeRoot())
			require.Equal(t, leaves.root(t, limit, 0), src.ComputeRoot())
		})
	}
}

func markEvenLeavesConcurrently(tree *merkle_tree.MerkleTree, leaves int, whileMarking func()) {
	const markers = 8
	var markersWG, workerWG sync.WaitGroup
	start := make(chan struct{})
	finished := make(chan struct{})
	for g := range markers {
		markersWG.Go(func() {
			<-start
			for i := 0; i < leaves; i += 2 {
				if (i/2)%markers == g {
					tree.MarkLeafAsDirty(i)
				}
			}
		})
	}
	workerWG.Go(func() {
		<-start
		for {
			select {
			case <-finished:
				return
			default:
				whileMarking()
			}
		}
	})
	close(start)
	markersWG.Wait()
	close(finished)
	workerWG.Wait()
}

func TestMerkleTreeConcurrentMarkLeafAsDirty(t *testing.T) {
	const leaves, limit = 256, 256
	src := &testLeaves{chunks: progressiveTestChunks(leaves)}
	tree := newLimitedTree(src, 12, limit, 0)
	tree.ComputeRoot()
	for round := 1; round <= 50; round++ {
		for i := 0; i < leaves; i += 2 {
			src.chunks[i] = [32]byte{byte(round), byte(i), 0xAA}
		}
		markEvenLeavesConcurrently(tree, leaves, func() { tree.ComputeRoot() })
		require.Equal(t, src.root(t, limit, 0), tree.ComputeRoot(), "round %d", round)
	}
}

func TestMerkleTreeConcurrentMarkAndCopyInto(t *testing.T) {
	const leaves, limit = 256, 256
	srcLeaves := &testLeaves{chunks: progressiveTestChunks(leaves)}
	src := newLimitedTree(srcLeaves, 12, limit, 0)
	src.ComputeRoot()
	var dst merkle_tree.MerkleTree
	src.CopyInto(&dst)
	dstLeaves := srcLeaves.clone()
	dst.SetComputeLeafFn(dstLeaves.compute)
	for round := 1; round <= 20; round++ {
		for i := range srcLeaves.chunks {
			srcLeaves.chunks[i] = [32]byte{byte(round), byte(i), 0xBB}
		}
		markEvenLeavesConcurrently(src, leaves, func() { src.CopyInto(&dst) })
		src.CopyInto(&dst)
		dstLeaves.chunks = append(dstLeaves.chunks[:0], srcLeaves.chunks...)
		want := srcLeaves.root(t, limit, 0)
		require.Equal(t, want, dst.ComputeRoot(), "round %d", round)
		require.Equal(t, want, src.ComputeRoot(), "round %d", round)
	}
}

func TestMerkleTreeMarkLeafAsDirtyOutOfRangePanics(t *testing.T) {
	src := &testLeaves{chunks: progressiveTestChunks(200)}
	tree := newLimitedTree(src, 12, 256, 0)
	for _, idx := range []int{-1, 200, 255} {
		require.Panics(t, func() { tree.MarkLeafAsDirty(idx) }, idx)
	}
}

func TestMerkleTreeOverLimitPanics(t *testing.T) {
	src := &testLeaves{chunks: progressiveTestChunks(4)}
	tree := newLimitedTree(src, 2, 4, 0)
	tree.AppendLeaf()
	src.chunks = append(src.chunks, [32]byte{1})
	require.Panics(t, func() { tree.ComputeRoot() })
}

func TestMerkleTreeMarkBeforeFirstRoot(t *testing.T) {
	for _, tc := range []struct {
		name   string
		count  int
		limit  *uint64
		marked int
	}{
		{"limit256_255", 256, new(uint64(256)), 255},
		{"limit256_0", 256, new(uint64(256)), 0},
		{"limit256_1", 256, new(uint64(256)), 1},
		{"limit256_128", 256, new(uint64(256)), 128},
		{"limit2pow20_199", 200, new(uint64(1 << 20)), 199},
		{"without_limit_255", 256, nil, 255},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := &testLeaves{chunks: progressiveTestChunks(tc.count)}
			tree := &merkle_tree.MerkleTree{}
			tree.Initialize(tc.count, 8, src.compute, tc.limit)
			src.chunks[tc.marked][1] ^= 0x5A
			tree.MarkLeafAsDirty(tc.marked)
			if tc.limit == nil || uint64(tc.count) < *tc.limit {
				src.chunks = append(src.chunks, [32]byte{0xA5, byte(tc.count)})
				tree.AppendLeaf()
			}

			var want common.Hash
			if tc.limit == nil {
				require.NoError(t, merkle_tree.MerkleRootFromFlatLeaves(flatChunks(src.chunks), want[:]))
			} else {
				want = src.root(t, *tc.limit, 0)
			}
			require.Equal(t, want, tree.ComputeRoot())
		})
	}
}
