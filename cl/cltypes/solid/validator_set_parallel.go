package solid

import (
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"

	"github.com/prysmaticlabs/gohashtree"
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
	count := layout.HashLeafCount()
	padded := 1
	for padded < count {
		padded <<= 1
	}
	clear(chunks[:padded])
	var pos, leaf int
	hashTwoChunks(chunks[0:], validator[:layout.PubKeySize])
	pos, leaf = layout.PubKeySize, 1
	if layout.HasVrfRoot {
		hashTwoChunks(chunks[leaf:], validator[pos:pos+validatorVrfRootSize])
		pos, leaf = pos+validatorVrfRootSize, leaf+1
	}
	copy(chunks[leaf][:], validator[pos:pos+32])
	pos, leaf = pos+32, leaf+1
	copy(chunks[leaf][:8], validator[pos:pos+8])
	pos, leaf = pos+8, leaf+1
	chunks[leaf][0] = validator[pos]
	pos, leaf = pos+1, leaf+1
	for range 4 {
		copy(chunks[leaf][:8], validator[pos:pos+8])
		pos, leaf = pos+8, leaf+1
	}

	half := padded / 2
	if err := gohashtree.Hash(chunks[:half], chunks[:padded]); err != nil {
		panic(err)
	}
	for half > 1 {
		half /= 2
		if err := gohashtree.Hash(chunks[:half], chunks[:half*2]); err != nil {
			panic(err)
		}
	}
	copy(out, chunks[0][:])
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
