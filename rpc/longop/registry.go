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

// DefaultLease is how long an operation is held without the caller asking
// about it again, when the caller names no lease of its own.
const DefaultLease = 10 * time.Minute

// Attachment is what a caller asks for: how long it will wait for the answer,
// and how long the node should hold the operation without hearing from it.
// Asking again renews the lease, so a caller stays interested by repeating the
// call; one that stops has its operation dropped.
type Attachment struct {
	Wait  time.Duration
	Lease time.Duration
}

// spec:LongOperation.a_lease_outlasts_the_wait_it_answers
// spec:LongOperation.a_declared_lease_is_honoured
// spec:LongOperation.no_declared_lease_falls_back
//
// lease is the held-for duration this attachment implies. A lease no longer
// than the wait would drop the operation between telling the caller to ask
// again and it asking, so the wait sets the floor.
func (a Attachment) lease() time.Duration {
	lease := a.Lease
	if lease <= 0 {
		lease = DefaultLease
	}
	if lease <= a.Wait {
		lease = 2 * a.Wait
	}
	return lease
}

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
	result   any
	err      error
	started  time.Time
	finished time.Time

	// cancel drops the operation. Safe at any point a caller could reach:
	// the work either rolls back or has passed the stage that still watches
	// for cancellation.
	cancel   context.CancelFunc
	deadline time.Time
}

// Registry owns the operations it starts. They run under its context, so a
// caller that goes away does not take the work with it.
type Registry struct {
	ctx context.Context
	ttl time.Duration

	wake chan struct{}

	mu       sync.Mutex
	jobs     map[string]*job
	sweeping bool
}

func NewRegistry(ctx context.Context) *Registry {
	return &Registry{ctx: ctx, ttl: DefaultResultTTL, jobs: map[string]*job{}, wake: make(chan struct{}, 1)}
}

// Await starts op under id, or attaches to the one already running under it,
// and waits up to wait for a result. A wait of zero or less does not give up.
// An empty id runs the operation without registering it, so it is detached but
// cannot be attached to later.
func (r *Registry) Await(ctx context.Context, id, op string, at Attachment, fn func(context.Context) error) error {
	_, err := r.await(ctx, id, op, at, func(opCtx context.Context) (any, error) {
		return nil, fn(opCtx)
	})
	return err
}

// AwaitValue is Await for an operation that answers with a value. The value is
// held with the job, so a caller that had to ask again gets the answer the
// operation already produced instead of running it a second time.
func AwaitValue[T any](r *Registry, ctx context.Context, id, op string, at Attachment, fn func(context.Context) (T, error)) (T, error) {
	var zero T
	v, err := r.await(ctx, id, op, at, func(opCtx context.Context) (any, error) {
		return fn(opCtx)
	})
	if err != nil {
		return zero, err
	}
	typed, ok := v.(T)
	if !ok {
		return zero, fmt.Errorf("id %q holds a %T, which is not the expected result of %s", id, v, op)
	}
	return typed, nil
}

func (r *Registry) await(ctx context.Context, id, op string, at Attachment, fn func(context.Context) (any, error)) (any, error) {
	j, err := r.attach(ctx, id, op, at, fn)
	if err != nil {
		return nil, err
	}

	var expired <-chan time.Time
	if at.Wait > 0 {
		timer := time.NewTimer(at.Wait)
		defer timer.Stop()
		expired = timer.C
	}

	select {
	case <-j.done:
		return j.result, j.err
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-expired:
		return nil, &InProgressError{ID: id, Op: op, Elapsed: time.Since(j.started)}
	}
}

// spec:LongOperation.asking_again_is_not_a_second_operation
// spec:LongOperation.a_name_in_use_by_other_work_is_rejected
// spec:LongOperation.a_free_name_starts_one_operation
func (r *Registry) attach(callerCtx context.Context, id, op string, at Attachment, fn func(context.Context) (any, error)) (*job, error) {
	if id == "" {
		// Nothing can ask about an unnamed operation again, so its caller's
		// connection is the only sign of interest there is: it holds the
		// operation and dropping it drops the work.
		return r.startBoundToCaller(callerCtx, op, fn), nil
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	r.sweepLocked()

	if existing, ok := r.jobs[id]; ok {
		if existing.op != op {
			return nil, fmt.Errorf("id %q is in use by %s, which is not %s", id, existing.op, op)
		}
		existing.deadline = time.Now().Add(at.lease())
		r.ensureSweeperLocked()
		return existing, nil
	}

	j := r.start(callerCtx, op, fn)
	j.deadline = time.Now().Add(at.lease())
	r.jobs[id] = j
	r.ensureSweeperLocked()
	return j, nil
}

// spec:LongOperation.only_a_named_operation_outlives_its_caller
//
// start runs fn under the caller's context values but not its cancellation, so
// a caller that goes away loses its reply and not the work. The registry's own
// context still stops the operation, which is how shutdown reaches it.
func (r *Registry) start(callerCtx context.Context, op string, fn func(context.Context) (any, error)) *job {
	return r.run(context.WithoutCancel(callerCtx), op, fn)
}

// startBoundToCaller runs fn under the caller's cancellation as well as the
// registry's. Used where no id was given, so nothing can renew a lease.
func (r *Registry) startBoundToCaller(callerCtx context.Context, op string, fn func(context.Context) (any, error)) *job {
	return r.run(callerCtx, op, fn)
}

func (r *Registry) run(base context.Context, op string, fn func(context.Context) (any, error)) *job {
	j := &job{op: op, done: make(chan struct{}), started: time.Now()}
	opCtx, cancel := context.WithCancel(base)
	j.cancel = cancel
	stopWatchingShutdown := context.AfterFunc(r.ctx, cancel)
	go func() {
		defer close(j.done)
		defer stopWatchingShutdown()
		defer cancel()
		result, err := fn(opCtx)
		r.mu.Lock()
		j.result, j.err, j.finished = result, err, time.Now()
		r.mu.Unlock()
	}()
	return j
}

// spec:LongOperation.a_standing_lease_keeps_the_operation
// spec:LongOperation.a_lapsed_lease_drops_the_operation
// spec:LongOperation.a_finished_operation_keeps_its_answer
// spec:LongOperation.a_lease_does_not_expire_an_answer
func (r *Registry) sweepLocked() {
	now := time.Now()
	for id, j := range r.jobs {
		if !j.finished.IsZero() {
			if now.Sub(j.finished) > r.ttl {
				delete(r.jobs, id)
			}
			continue
		}
		// Still running and nobody has asked about it within the lease it was
		// started under: drop it rather than hold the work for a caller that
		// is not listening.
		if !j.deadline.IsZero() && now.After(j.deadline) && j.cancel != nil {
			j.cancel()
		}
	}
}

// ensureSweeperLocked starts the sweeper if it is not already running. A
// lease has to be enforced without anyone calling in, which is the whole point
// of it, so sweeping only when a caller attaches would never reach an
// abandoned operation.
func (r *Registry) ensureSweeperLocked() {
	if r.sweeping {
		r.notifySweeper()
		return
	}
	r.sweeping = true
	go r.sweep()
}

// sweep runs while the registry holds jobs, and exits once it holds none, so
// an idle registry costs no goroutine.
func (r *Registry) sweep() {
	timer := time.NewTimer(time.Minute)
	defer timer.Stop()
	for {
		r.mu.Lock()
		r.sweepLocked()
		if len(r.jobs) == 0 {
			r.sweeping = false
			r.mu.Unlock()
			return
		}
		next := r.nextWakeLocked()
		r.mu.Unlock()

		timer.Reset(next)
		select {
		case <-r.ctx.Done():
			r.mu.Lock()
			r.sweeping = false
			r.mu.Unlock()
			return
		case <-timer.C:
		case <-r.wake:
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
	}
}

// nextWakeLocked is when the sweeper next has something to do: the soonest
// lease or result expiry. An idle registry waits a while rather than spinning.
func (r *Registry) nextWakeLocked() time.Duration {
	next := time.Minute
	now := time.Now()
	for _, j := range r.jobs {
		at := j.deadline
		if !j.finished.IsZero() {
			at = j.finished.Add(r.ttl)
		}
		if at.IsZero() {
			continue
		}
		if d := at.Sub(now); d < next {
			next = d
		}
	}
	return max(next, time.Millisecond)
}

// notifySweeper tells the sweeper its next deadline may have moved closer.
func (r *Registry) notifySweeper() {
	select {
	case r.wake <- struct{}{}:
	default:
	}
}
