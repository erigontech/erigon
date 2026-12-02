package stagedsync

import (
	"sync/atomic"

	"github.com/erigontech/erigon/execution/exec"
)

// ExecWorkers keeps the idle executor between ExecV3 calls; its owner must Close it.
type ExecWorkers struct{ idle atomic.Pointer[execState] }

// closedExec holds the slot of a closed ExecWorkers, so a late put closes its state.
var closedExec = new(execState)

// execState is what one ExecV3 call hands to the next. jobs is nil when only the workers are kept.
type execState struct {
	workers       []*exec.WorkerContext
	jobs          chan func()
	applyResults  chan applyResult
	commitResults chan applyResult
	rootResults   chan commitmentResult
	blockRequests chan *blockRequest
	execRequests  chan *execRequest
	results       chan *exec.TxResult
}

// take checks out the idle executor when it has n workers, or a new one without workers.
func (w *ExecWorkers) take(n int) *execState {
	var s *execState
	if w != nil {
		if s = w.idle.Load(); s == closedExec || !w.idle.CompareAndSwap(s, nil) {
			s = nil
		}
	}
	if s == nil || len(s.workers) != n {
		s.close()
		s = &execState{}
	}
	if s.jobs == nil {
		s.start(n)
	}
	return s
}

// put parks s for the next take. Without keep only the workers stay: the run may have failed mid-stream.
func (w *ExecWorkers) put(s *execState, keep bool) {
	if s == nil {
		return
	}
	if !keep {
		close(s.jobs)
		s = &execState{workers: s.workers}
	}
	s.drain()
	if w == nil || !w.idle.CompareAndSwap(nil, s) {
		s.close()
	}
}

func (w *ExecWorkers) Close() {
	if w != nil {
		w.idle.Swap(closedExec).close()
	}
}

func (s *execState) start(n int) {
	s.jobs = make(chan func())
	for range n {
		go func(jobs chan func()) {
			for job := range jobs {
				job()
			}
		}(s.jobs)
	}
	s.applyResults, s.commitResults = make(chan applyResult, 16_384), make(chan applyResult, 16_384)
	s.rootResults = make(chan commitmentResult, 64)
	s.blockRequests = make(chan *blockRequest, 2_048)
	s.execRequests = make(chan *execRequest, 128)
	s.results = make(chan *exec.TxResult, n*8)
}

func (s *execState) close() {
	if s == nil {
		return
	}
	if s.jobs != nil {
		close(s.jobs)
	}
	closeWorkers(s.workers)
}

func (s *execState) drain() {
	for {
		select {
		case <-s.applyResults:
		case <-s.commitResults:
		case <-s.rootResults:
		case <-s.blockRequests:
		case <-s.execRequests:
		case <-s.results:
		default:
			return
		}
	}
}
