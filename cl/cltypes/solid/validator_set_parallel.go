package solid

import (
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"

	"github.com/prysmaticlabs/gohashtree"

	"github.com/erigontech/erigon/cl/merkle_tree"
)

const parallelMinChunks = 64

type validatorRootWorkerPool struct {
	maxWorkers       int
	workerLimit      func() int
	totalHelperLimit func() int
	minChunks        int
	liveHelpers      atomic.Int64
	helperHook       func(int)
}

func newValidatorRootWorkerPool(maxWorkers int) *validatorRootWorkerPool {
	maxWorkers = max(1, maxWorkers)
	return &validatorRootWorkerPool{
		maxWorkers:       maxWorkers,
		workerLimit:      func() int { return maxWorkers },
		totalHelperLimit: func() int { return maxWorkers - 1 },
		minChunks:        parallelMinChunks,
	}
}

// Each build uses at most half of GOMAXPROCS, while overlapping builds share
// up to GOMAXPROCS helpers instead of one build's share.
func newDefaultValidatorRootWorkerPool() *validatorRootWorkerPool {
	workers := newValidatorRootWorkerPool(8)
	workers.workerLimit = func() int { return max(1, runtime.GOMAXPROCS(0)/2) }
	workers.totalHelperLimit = func() int { return runtime.GOMAXPROCS(0) }
	return workers
}

var validatorRootWorkers = newDefaultValidatorRootWorkerPool()

func (p *validatorRootWorkerPool) workerCount() int {
	return min(p.maxWorkers, max(1, p.workerLimit()))
}

func (p *validatorRootWorkerPool) acquireHelpers(chunkCount int) int {
	if chunkCount < p.minChunks {
		return 0
	}
	helperCount := 0
	buildHelperLimit := p.workerCount() - 1
	totalHelperLimit := int64(p.totalHelperLimit())
	for helperCount < buildHelperLimit {
		liveHelpers := p.liveHelpers.Load()
		if liveHelpers >= totalHelperLimit {
			return helperCount
		}
		if p.liveHelpers.CompareAndSwap(liveHelpers, liveHelpers+1) {
			helperCount++
			if p.helperHook != nil {
				p.helperHook(1)
			}
		}
	}
	return helperCount
}

func (p *validatorRootWorkerPool) releaseHelpers(helperCount int) {
	for range helperCount {
		p.liveHelpers.Add(-1)
		if p.helperHook != nil {
			p.helperHook(-1)
		}
	}
}

var validatorRootScratch = sync.Pool{New: func() any { return new([16][32]byte) }}

func validatorLeaf(elem, out []byte) {
	chunks := validatorRootScratch.Get().(*[16][32]byte)
	validatorRoot(Validator(elem), out, chunks)
	validatorRootScratch.Put(chunks)
}

func validatorRoot(validator Validator, out []byte, chunks *[16][32]byte) {
	layout, ok := LayoutForRecordLen(len(validator))
	if !ok {
		panic(fmt.Sprintf("validator leaf: %v: %d bytes", errUnknownValidatorLen, len(validator)))
	}
	if layout.Izar {
		izarValidatorRoot(validator, out, chunks)
		return
	}
	clear(chunks[:8])
	hashTwoChunks(chunks[0:], validator[:48])
	copy(chunks[1][:], validator[48:80])
	fillTailChunks(chunks[2:8], validator[80:])
	hashChunkLayers(chunks[:8])
	copy(out, chunks[0][:])
}

// izarValidatorRoot hashes the 11 fields of an Izar record as a progressive
// container: subtrees of 1, 4 and 16 leaves, then the active fields.
func izarValidatorRoot(validator Validator, out []byte, chunks *[16][32]byte) {
	clear(chunks[:])
	chunks[0][0] = validator[0]
	hashTwoChunks(chunks[1:], validator[izarPubKeyOffset:izarVrfRootOffset])
	hashTwoChunks(chunks[2:], validator[izarVrfRootOffset:izarExecutionAddressOffset])
	copy(chunks[3][:], validator[izarExecutionAddressOffset:izarMaxEffectiveBalanceOffset])
	copy(chunks[4][:8], validator[izarMaxEffectiveBalanceOffset:izarHeadSize])
	fillTailChunks(chunks[5:11], validator[izarHeadSize:])

	hashChunkLayers(chunks[5:13])
	chunks[6] = merkle_tree.ZeroHashes[3]
	hashChunkLayers(chunks[5:7])
	chunks[6] = [32]byte{}
	hashChunkLayers(chunks[5:7])

	hashChunkLayers(chunks[1:5])
	chunks[2] = chunks[5]
	hashChunkLayers(chunks[1:3])
	hashChunkLayers(chunks[0:2])
	chunks[1] = izarValidatorActiveFields
	hashChunkLayers(chunks[0:2])
	copy(out, chunks[0][:])
}

func fillTailChunks(chunks [][32]byte, tail []byte) {
	copy(chunks[0][:8], tail[0:8])
	chunks[1][0] = tail[8]
	for i := range 4 {
		copy(chunks[2+i][:8], tail[9+8*i:17+8*i])
	}
}

// hashChunkLayers hashes a power-of-two number of chunks in place down to chunks[0].
func hashChunkLayers(chunks [][32]byte) {
	for n := len(chunks); n > 1; n /= 2 {
		if err := gohashtree.Hash(chunks[:n/2], chunks[:n]); err != nil {
			panic(err)
		}
	}
}

// hashTwoChunks writes the SSZ root of b, a byte vector of 33 to 64 bytes, to out[0].
func hashTwoChunks(out [][32]byte, b []byte) {
	var in [2][32]byte
	copy(in[0][:], b)
	copy(in[1][:], b[32:])
	if err := gohashtree.Hash(out[:1], in[:]); err != nil {
		panic(err)
	}
}
