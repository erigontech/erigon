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

func NewParallelExecutor() *ParallelExecutor {
	return &ParallelExecutor{}
}

// Execute runs each added job on its own goroutine, waits for all of them and returns one of their errors.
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
	// MinItemsPerChunk is the smallest range ParallelChunks gives to a goroutine of its own.
	MinItemsPerChunk = 1024
	maxChunkWorkers  = 8
)

// ParallelChunks splits [0, n) into ranges and runs f on them. A small n stays on the calling goroutine.
func ParallelChunks(n int, f func(from, to int)) {
	workers := min(maxChunkWorkers, n/MinItemsPerChunk)
	if workers > 1 { // GOMAXPROCS takes a scheduler lock
		workers = min(workers, runtime.GOMAXPROCS(0))
	}
	if workers <= 1 {
		f(0, n)
		return
	}
	size := n / workers
	var wg sync.WaitGroup
	for w := range workers {
		from, to := w*size, (w+1)*size
		if w == workers-1 {
			to = n
		}
		wg.Go(func() { f(from, to) })
	}
	wg.Wait()
}
