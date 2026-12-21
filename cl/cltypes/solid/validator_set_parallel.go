package solid

import (
	"runtime"
	"sync"
	"sync/atomic"

	"github.com/prysmaticlabs/gohashtree"

	"github.com/erigontech/erigon/common/length"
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
	leaves := validator.hashLeaves()
	clear(chunks[:leaves])
	c := 1
	if len(validator) == ValidatorSizePQ {
		hashTwoChunks(chunks[0:], validator[:length.Bytes40])
		hashTwoChunks(chunks[1:], validator[length.Bytes40:2*length.Bytes40])
		c = 2
	} else {
		hashTwoChunks(chunks[0:], validator[:length.Bytes48])
	}
	t := validator.tail()
	copy(chunks[c][:], validator[t:t+32])
	copy(chunks[c+1][:8], validator[t+32:t+40])
	chunks[c+2][0] = validator[t+40]
	for i := range 4 {
		copy(chunks[c+3+i][:8], validator[t+41+i*8:t+49+i*8])
	}
	for n := leaves; n > 1; n /= 2 {
		if err := gohashtree.Hash(chunks[:n/2], chunks[:n]); err != nil {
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
