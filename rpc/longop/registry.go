// Package longop runs admin operations that outlive the request that asked for
// them. An operation keyed by a caller-supplied id can be waited on again, so
// losing the connection costs the caller its reply, never the work.
package longop

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// ErrCodeOperationInProgress is the JSON-RPC code telling the caller to ask
// again with the same id.
const ErrCodeOperationInProgress = -32002

// DefaultResultTTL is how long a finished operation stays available to a
// caller that has not collected its result yet.
const DefaultResultTTL = 30 * time.Minute

// ErrInProgress reports that the operation outlived the caller's wait. Match it
// with errors.Is; the concrete error carries the id to ask about.
var ErrInProgress = errors.New("operation still in progress")

// InProgressError names the operation the caller should ask about again.
type InProgressError struct {
	ID      string
	Op      string
	Elapsed time.Duration
}

func (e *InProgressError) Error() string {
	return fmt.Sprintf("%s has been running for %s; call again with id %q to wait for it",
		e.Op, e.Elapsed.Truncate(time.Second), e.ID)
}

func (e *InProgressError) Unwrap() error { return ErrInProgress }

func (e *InProgressError) ErrorCode() int { return ErrCodeOperationInProgress }

func (e *InProgressError) ErrorData() any {
	return map[string]any{"id": e.ID, "operation": e.Op, "elapsedSeconds": int64(e.Elapsed.Seconds())}
}

type job struct {
	op       string
	done     chan struct{}
	err      error
	started  time.Time
	finished time.Time
}

// Registry owns the operations it starts. They run under its context, so a
// caller that goes away does not take the work with it.
type Registry struct {
	ctx context.Context
	ttl time.Duration

	mu   sync.Mutex
	jobs map[string]*job
}

func NewRegistry(ctx context.Context) *Registry {
	return &Registry{ctx: ctx, ttl: DefaultResultTTL, jobs: map[string]*job{}}
}

// Await starts op under id, or attaches to the one already running under it,
// and waits up to wait for a result. A wait of zero or less does not give up.
// An empty id runs the operation without registering it, so it is detached but
// cannot be attached to later.
func (r *Registry) Await(ctx context.Context, id, op string, wait time.Duration, fn func(context.Context) error) error {
	j, err := r.attach(ctx, id, op, fn)
	if err != nil {
		return err
	}

	var expired <-chan time.Time
	if wait > 0 {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		expired = timer.C
	}

	select {
	case <-j.done:
		return j.err
	case <-ctx.Done():
		return ctx.Err()
	case <-expired:
		return &InProgressError{ID: id, Op: op, Elapsed: time.Since(j.started)}
	}
}

func (r *Registry) attach(callerCtx context.Context, id, op string, fn func(context.Context) error) (*job, error) {
	if id == "" {
		return r.start(callerCtx, op, fn), nil
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	r.sweepLocked()

	if existing, ok := r.jobs[id]; ok {
		if existing.op != op {
			return nil, fmt.Errorf("id %q is in use by %s, which is not %s", id, existing.op, op)
		}
		return existing, nil
	}

	j := r.start(callerCtx, op, fn)
	r.jobs[id] = j
	return j, nil
}

// start runs fn under the caller's context values but not its cancellation, so
// a caller that goes away loses its reply and not the work. The registry's own
// context still stops the operation, which is how shutdown reaches it.
func (r *Registry) start(callerCtx context.Context, op string, fn func(context.Context) error) *job {
	j := &job{op: op, done: make(chan struct{}), started: time.Now()}
	opCtx, cancel := context.WithCancel(context.WithoutCancel(callerCtx))
	stopWatchingShutdown := context.AfterFunc(r.ctx, cancel)
	go func() {
		defer close(j.done)
		defer stopWatchingShutdown()
		defer cancel()
		err := fn(opCtx)
		r.mu.Lock()
		j.err, j.finished = err, time.Now()
		r.mu.Unlock()
	}()
	return j
}

func (r *Registry) sweepLocked() {
	for id, j := range r.jobs {
		if !j.finished.IsZero() && time.Since(j.finished) > r.ttl {
			delete(r.jobs, id)
		}
	}
}
