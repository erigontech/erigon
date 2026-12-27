package threading

import (
	"fmt"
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
	if numWorkers <= 1 {
		for j := from; j < to; j++ {
			if err := f(j); err != nil {
				return err
			}
		}
		return nil
	}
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
