package threading

import (
	"fmt"
	"runtime"
	"sync"
	"time"

	"github.com/erigontech/erigon/common/dbg"
)

type ParallelExecutor struct {
	jobs []func() error
	wg   sync.WaitGroup
}

// CreateWorkerPool initializes a pool of workers to process tasks.
func NewParallelExecutor() *ParallelExecutor {
	return &ParallelExecutor{}
}

// close work channel and finish
func (wp *ParallelExecutor) Execute() error {
	var errOut error
	var once sync.Once
	if dbg.CaplinSyncedDataMangerDeadlockDetection {
		st := dbg.Stack()
		ch := make(chan struct{})
		go func() {
			select {
			case <-ch:
			case <-time.After(100 * time.Second):
				fmt.Println("Deadlock detected - ParallelExecutor", st)
			}
		}()
		defer close(ch)
	}
	for _, job := range wp.jobs {
		wp.wg.Go(func() {
			if err := job(); err != nil {
				once.Do(func() { errOut = err })
			}
		})
	}
	wp.wg.Wait()
	return errOut
}

// enqueue work
func (wp *ParallelExecutor) AddWork(f func() error) {
	wp.jobs = append(wp.jobs, f)
}

func ParallellForLoop(numWorkers int, from, to int, f func(int) error) error {
	// divide the work into numWorkers parts
	size := (to - from) / numWorkers
	wp := ParallelExecutor{}
	for i := range numWorkers {
		start := from + i*size
		end := start + size
		if i == numWorkers-1 {
			end = to
		}
		wp.AddWork(func() error {
			for j := start; j < end; j++ {
				if err := f(j); err != nil {
					return err
				}
			}
			return nil
		})
	}
	return wp.Execute()
}

const (
	minItemsPerChunk = 1024
	maxChunkWorkers  = 8
)

// ParallelChunks splits [0, n) into ranges and runs f on them. A small n stays on the calling goroutine.
func ParallelChunks(n int, f func(from, to int) error) error {
	workers := min(maxChunkWorkers, n/minItemsPerChunk)
	if workers > 1 { // GOMAXPROCS takes a scheduler lock
		workers = min(workers, runtime.GOMAXPROCS(0))
	}
	if workers <= 1 {
		return f(0, n)
	}
	size := (n + workers - 1) / workers
	return ParallellForLoop(workers, 0, workers, func(w int) error {
		return f(w*size, min((w+1)*size, n))
	})
}
