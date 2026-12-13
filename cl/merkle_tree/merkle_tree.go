package merkle_tree

import (
	"bytes"
	"math/bits"
	"sync"
	"sync/atomic"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/length"
)

func ceil(num, divisor int) int {
	return (num + (divisor - 1)) / divisor
}

const OptimalMaxTreeCacheDepth = 12

type MerkleTree struct {
	computeLeaf func(idx int, out []byte)
	layers      [][]byte // Flat hash-layers
	leavesCount int

	hashBuf [64]byte // buffer to store the input for hash(hash1, hash2)
	limit   *uint64  // Optional limit for the number of leaves (this will enable limit-oriented hashing)

	baseLevel int // height of the leaves above the bottom of the full tree

	dirtyLeaves []atomic.Uint64 // one bit per leaf
	mu          sync.RWMutex
}

// Layout of the layers:

// 0-n: intermediate layers
// Root is not stored in the layers, root is recomputed on demand
// The first layer is not the leaf layer, but the first intermediate layer, the leaf layer is not stored in the layers.

// Initialize initializes the Merkle tree with the given number of leaves and the maximum depth of the tree cache.
func (m *MerkleTree) Initialize(leavesCount, maxTreeCacheDepth int, computeLeaf func(idx int, out []byte), limitOptional *uint64) {
	m.computeLeaf = computeLeaf
	m.leavesCount = leavesCount
	m.baseLevel = 0
	m.limit = nil
	if limitOptional != nil {
		m.limit = new(uint64)
		*m.limit = *limitOptional
	}
	m.layers = make([][]byte, maxTreeCacheDepth)
	firstLayerSize := ((leavesCount + 1) / 2) * length.Hash
	m.layers[0] = make([]byte, firstLayerSize, m.layerCapacity(0, firstLayerSize))
	m.dirtyLeaves = make([]atomic.Uint64, (leavesCount+63)/64)
}

// layerCapacity returns the capacity for a layer of size bytes: 1.5x for growth, never more than the layer needs at the limit.
func (m *MerkleTree) layerCapacity(layerIdx, size int) int {
	grown := size / 2 * 3
	if m.limit == nil {
		return grown
	}
	shift := uint(layerIdx + 1)
	nodes := *m.limit >> shift
	if *m.limit&(1<<shift-1) != 0 {
		nodes++
	}
	if nodes <= uint64(grown/length.Hash) {
		grown = int(nodes) * length.Hash
	}
	return max(size, grown)
}

// SetBaseLevel makes the leaves stand for subtrees of height level, so padding
// uses the zero hash of the matching height. The limit is still counted in leaves.
// It must be called before the first ComputeRoot; a nonzero level panics without a limit.
func (m *MerkleTree) SetBaseLevel(level int) {
	if level != 0 && m.limit == nil {
		panic("merkle_tree: SetBaseLevel requires a limit")
	}
	m.baseLevel = level
}

func (m *MerkleTree) SetComputeLeafFn(computeLeaf func(idx int, out []byte)) {
	m.computeLeaf = computeLeaf
}

func (m *MerkleTree) MarkLeafAsDirty(idx int) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if idx >= m.leavesCount {
		panic("merkle_tree: leaf index out of range")
	}
	m.dirtyLeaves[idx/64].Or(1 << (idx % 64))
}

// MarkLeafAsDirty resets the leaf at the given index, so that it will be recomputed on the next call to ComputeRoot.
func (m *MerkleTree) markLeafAsDirty(idx int) {
	for i := 0; i < len(m.layers); i++ {
		currDivisor := 1 << (i + 1) // i+1 because the first layer is not the leaf layer
		layerSize := (m.leavesCount + (currDivisor - 1)) / currDivisor
		if layerSize == 0 {
			break
		}
		if m.layers[i] == nil {
			size := layerSize * length.Hash
			m.layers[i] = make([]byte, size, m.layerCapacity(i, size))
		}
		copy(m.layers[i][(idx/currDivisor)*length.Hash:], ZeroHashes[0][:])
		if layerSize == 1 {
			break
		}
	}
}

func (m *MerkleTree) AppendLeaf() {
	m.mu.Lock()
	defer m.mu.Unlock()
	/*
		Step 1: Append a new dirty leaf
		Step 2: Extend each layer with the new leaf when needed
	*/
	for i := 0; i < len(m.layers); i++ {
		m.extendLayer(i)
	}
	if m.leavesCount%64 == 0 {
		m.dirtyLeaves = append(m.dirtyLeaves, atomic.Uint64{})
	}
	m.leavesCount++
}

// extendLayer grows the layer with the given index for the appended leaf and zeroes its last node.
func (m *MerkleTree) extendLayer(layerIdx int) {
	var prevLayerNodeCount int
	if layerIdx == 0 {
		prevLayerNodeCount = m.leavesCount + 1
	} else {
		prevLayerNodeCount = len(m.layers[layerIdx-1]) / length.Hash
	}
	// find previous layer nodes count and round  to the next power of 2
	newExpectendLayerNodeCount := prevLayerNodeCount / 2
	if newExpectendLayerNodeCount == 0 {
		m.layers[layerIdx] = m.layers[layerIdx][:0]
		return
	}
	if prevLayerNodeCount%2 != 0 {
		newExpectendLayerNodeCount++
	}

	newLayerSize := newExpectendLayerNodeCount * length.Hash

	if m.layers[layerIdx] == nil {
		m.layers[layerIdx] = make([]byte, newLayerSize, m.layerCapacity(layerIdx, newLayerSize))
	} else {
		if newLayerSize > cap(m.layers[layerIdx]) {
			tmp := m.layers[layerIdx]
			m.layers[layerIdx] = make([]byte, newLayerSize, m.layerCapacity(layerIdx, newLayerSize))
			copy(m.layers[layerIdx], tmp)
		}
		m.layers[layerIdx] = m.layers[layerIdx][:newLayerSize]
		copy(m.layers[layerIdx][newLayerSize-length.Hash:], ZeroHashes[0][:])
	}
}

// ComputeRoot computes the root of the Merkle tree.
func (m *MerkleTree) ComputeRoot() common.Hash {
	m.mu.Lock()
	defer m.mu.Unlock()
	var root common.Hash
	if len(m.layers) == 0 {
		return ZeroHashes[0]
	}
	for i := range m.dirtyLeaves {
		word := m.dirtyLeaves[i].Load()
		if word == 0 {
			continue
		}
		for ; word != 0; word &= word - 1 {
			m.markLeafAsDirty(i*64 + bits.TrailingZeros64(word))
		}
		m.dirtyLeaves[i].Store(0)
	}

	if m.leavesCount == 0 {
		if m.limit == nil {
			return ZeroHashes[0]
		}
		return ZeroHashes[int(GetDepth(*m.limit))+m.baseLevel]
	}

	if m.leavesCount <= 3 {
		buf := make([]byte, 0, 3*length.Hash)
		for i := 0; i < m.leavesCount; i++ {
			m.computeLeaf(i, m.hashBuf[:length.Hash])
			buf = append(buf, m.hashBuf[:length.Hash]...)
		}
		if m.limit != nil {
			if err := MerkleRootFromFlatFromIntermediateLevelWithLimit(buf, root[:], int(*m.limit)<<m.baseLevel, m.baseLevel); err != nil {
				panic(err)
			}
			return root
		}
		if err := MerkleRootFromFlatFromIntermediateLevel(buf, root[:], m.leavesCount*length.Hash, 0); err != nil {
			panic(err)
		}
		return root
	}

	if len(m.layers[0]) == length.Hash {
		var node common.Hash
		m.computeLeaf(0, node[:])
		if m.limit != nil {
			if err := MerkleRootFromFlatFromIntermediateLevelWithLimit(node[:], root[:], int(*m.limit)<<m.baseLevel, m.baseLevel); err != nil {
				panic(err)
			}
			return root
		}
		return node
	}

	// Compute the root
	for i := 0; i < len(m.layers); i++ {
		m.computeLayer(i)
	}
	// Find last layer with more than 0 elements
	for i := 0; i < len(m.layers); i++ {
		if len(m.layers[i]) == 0 {
			m.finishHashing(i-1, root[:])
			return root
		}
	}
	m.finishHashing(len(m.layers)-1, root[:])
	return root
}

func (m *MerkleTree) CopyInto(other *MerkleTree) {
	other.mu.Lock()
	m.mu.RLock()
	defer m.mu.RUnlock()
	defer other.mu.Unlock()

	// Copy primitive fields
	other.computeLeaf = m.computeLeaf
	other.leavesCount = m.leavesCount
	other.baseLevel = m.baseLevel
	if m.limit != nil {
		other.limit = new(uint64) // Shallow copy
		*other.limit = *m.limit
	} else {
		other.limit = nil
	}

	requiredLayersLen := len(m.layers)
	if cap(other.layers) < requiredLayersLen {
		other.layers = make([][]byte, requiredLayersLen)
	} else {
		other.layers = other.layers[:requiredLayersLen]
	}

	// Reuse the layers of other when all of them fit. Otherwise cut all layers from one new
	// allocation: a kept layer would hold the whole old one in memory. There is no spare
	// space, because most copies never grow, and AppendLeaf adds its own.
	total, fits := 0, true
	for i, layer := range m.layers {
		total += len(layer)
		fits = fits && len(layer) <= cap(other.layers[i])
	}
	if !fits {
		clear(other.layers)
		slab := make([]byte, total)
		for i, layer := range m.layers {
			if n := len(layer); n > 0 {
				other.layers[i], slab = slab[:0:n], slab[n:]
			}
		}
	}
	for i, layer := range m.layers {
		if layer == nil {
			other.layers[i] = nil
			continue
		}
		other.layers[i] = append(other.layers[i][:0], layer...)
	}

	if n := len(m.dirtyLeaves); cap(other.dirtyLeaves) < n {
		other.dirtyLeaves = make([]atomic.Uint64, n)
	} else {
		other.dirtyLeaves = other.dirtyLeaves[:n]
	}
	for i := range m.dirtyLeaves {
		if word := m.dirtyLeaves[i].Load(); other.dirtyLeaves[i].Load() != word {
			other.dirtyLeaves[i].Store(word)
		}
	}
}

func (m *MerkleTree) finishHashing(lastLayerIdx int, root []byte) {
	if m.limit == nil {
		if err := MerkleRootFromFlatFromIntermediateLevel(m.layers[lastLayerIdx], root, m.leavesCount*length.Hash, lastLayerIdx+1); err != nil {
			panic(err)
		}
		return
	}

	if err := MerkleRootFromFlatFromIntermediateLevelWithLimit(m.layers[lastLayerIdx], root, int(*m.limit)<<m.baseLevel, lastLayerIdx+1+m.baseLevel); err != nil {
		panic(err)
	}
}

func (m *MerkleTree) computeLayer(layerIdx int) {
	currentDivisor := 1 << uint(layerIdx+1)
	if m.layers[layerIdx] == nil {
		// find previous layer nodes count and round  to the next power of 2
		prevLayerNodeCount := len(m.layers[layerIdx-1]) / length.Hash
		newExpectendLayerNodeCount := prevLayerNodeCount / 2
		if newExpectendLayerNodeCount == 0 {
			m.layers[layerIdx] = m.layers[layerIdx][:0]
			return
		}
		if prevLayerNodeCount%2 != 0 {
			newExpectendLayerNodeCount++
		}
		newLayerSize := newExpectendLayerNodeCount * length.Hash
		m.layers[layerIdx] = make([]byte, newLayerSize, m.layerCapacity(layerIdx, newLayerSize))
	}
	if len(m.layers[layerIdx]) == 0 {
		return
	}

	hashBuf := &m.hashBuf
	for i := range ceil(m.leavesCount, currentDivisor) {
		fromOffset := i * length.Hash
		toOffset := (i + 1) * length.Hash
		if !bytes.Equal(m.layers[layerIdx][fromOffset:toOffset], ZeroHashes[0][:]) {
			continue
		}
		if layerIdx == 0 {
			// leaf layer is always dirty
			leafIndexBegin := i * 2
			m.computeLeaf(leafIndexBegin, hashBuf[:length.Hash])
			if leafIndexBegin == m.leavesCount-1 {
				copy(hashBuf[length.Hash:], ZeroHashes[m.baseLevel][:])
			} else {
				m.computeLeaf(leafIndexBegin+1, hashBuf[length.Hash:])
			}
			if err := HashByteSlice(m.layers[layerIdx][fromOffset:toOffset], hashBuf[:]); err != nil {
				panic(err)
			}
			continue
		}
		childFromOffset := (i * 2) * length.Hash
		childToOffset := (i*2 + 2) * length.Hash
		if childToOffset > len(m.layers[layerIdx-1]) {
			copy(hashBuf[:length.Hash], m.layers[layerIdx-1][childFromOffset:])
			copy(hashBuf[length.Hash:], ZeroHashes[layerIdx+m.baseLevel][:])
		} else {
			copy(hashBuf[:], m.layers[layerIdx-1][childFromOffset:childToOffset])
		}
		if err := HashByteSlice(m.layers[layerIdx][fromOffset:toOffset], hashBuf[:]); err != nil {
			panic(err)
		}
	}
}
