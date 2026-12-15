package longop

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestSecondCallAttachesToTheRunningJob(t *testing.T) {
	t.Parallel()
	reg := NewRegistry(t.Context())

	var started atomic.Int32
	release := make(chan struct{})
	fn := func(context.Context) error {
		started.Add(1)
		<-release
		return nil
	}
	defer close(release)

	go func() { _ = reg.Await(t.Context(), "op", "test", Attachment{Wait: time.Minute}, fn) }()
	require.Eventually(t, func() bool { return started.Load() == 1 }, time.Second, time.Millisecond)

	err := reg.Await(t.Context(), "op", "test", Attachment{Wait: 50 * time.Millisecond}, fn)
	require.ErrorIs(t, err, ErrInProgress)
	require.Equal(t, int32(1), started.Load())
}

func TestCallerGoingAwayLeavesTheJobRunning(t *testing.T) {
	t.Parallel()
	reg := NewRegistry(t.Context())

	started := make(chan struct{})
	release := make(chan struct{})
	jobCtxErr := make(chan error, 1)
	fn := func(ctx context.Context) error {
		close(started)
		<-release
		jobCtxErr <- ctx.Err()
		return nil
	}

	callerCtx, cancel := context.WithCancel(t.Context())
	go func() { _ = reg.Await(callerCtx, "op", "test", Attachment{Wait: time.Minute}, fn) }()
	<-started

	cancel()
	close(release)
	require.NoError(t, <-jobCtxErr)
}

func TestAFinishedJobKeepsItsResultForTheNextCaller(t *testing.T) {
	t.Parallel()
	reg := NewRegistry(t.Context())

	want := errors.New("unwound to 100")
	var calls atomic.Int32
	fn := func(context.Context) error {
		calls.Add(1)
		return want
	}

	require.ErrorIs(t, reg.Await(t.Context(), "op", "test", Attachment{Wait: time.Minute}, fn), want)
	require.ErrorIs(t, reg.Await(t.Context(), "op", "test", Attachment{Wait: time.Minute}, fn), want)
	require.Equal(t, int32(1), calls.Load())
}

func TestAnIdInUseByAnotherOperationIsRefused(t *testing.T) {
	t.Parallel()
	reg := NewRegistry(t.Context())
	noop := func(context.Context) error { return nil }

	require.NoError(t, reg.Await(t.Context(), "op", "setHead 100", Attachment{Wait: time.Minute}, noop))

	err := reg.Await(t.Context(), "op", "setHead 200", Attachment{Wait: time.Minute}, noop)
	require.ErrorContains(t, err, `id "op" is in use by setHead 100`)
}

func TestAnOperationWithNoIdCannotBeAttachedTo(t *testing.T) {
	t.Parallel()
	reg := NewRegistry(t.Context())

	var calls atomic.Int32
	fn := func(context.Context) error {
		calls.Add(1)
		return nil
	}

	require.NoError(t, reg.Await(t.Context(), "", "test", Attachment{Wait: time.Minute}, fn))
	require.NoError(t, reg.Await(t.Context(), "", "test", Attachment{Wait: time.Minute}, fn))
	require.Equal(t, int32(2), calls.Load())
}

func TestAWaitOfZeroDoesNotGiveUp(t *testing.T) {
	t.Parallel()
	reg := NewRegistry(t.Context())

	fn := func(context.Context) error {
		time.Sleep(50 * time.Millisecond)
		return nil
	}
	require.NoError(t, reg.Await(t.Context(), "op", "test", Attachment{}, fn))
}

type ctxKey struct{}

func TestTheOperationKeepsTheCallersContextValues(t *testing.T) {
	t.Parallel()
	reg := NewRegistry(t.Context())

	seen := make(chan any, 1)
	callerCtx := context.WithValue(t.Context(), ctxKey{}, "carried")
	require.NoError(t, reg.Await(callerCtx, "op", "test", Attachment{Wait: time.Minute}, func(ctx context.Context) error {
		seen <- ctx.Value(ctxKey{})
		return nil
	}))
	require.Equal(t, "carried", <-seen)
}

func TestShutdownStopsARunningOperation(t *testing.T) {
	t.Parallel()
	nodeCtx, shutdown := context.WithCancel(t.Context())
	reg := NewRegistry(nodeCtx)

	started := make(chan struct{})
	opErr := make(chan error, 1)
	go func() {
		_ = reg.Await(t.Context(), "op", "test", Attachment{Wait: time.Minute}, func(ctx context.Context) error {
			close(started)
			<-ctx.Done()
			opErr <- ctx.Err()
			return nil
		})
	}()
	<-started

	shutdown()
	require.ErrorIs(t, <-opErr, context.Canceled)
}

// debug_setFork answers with a value, not just an error, so a caller that has
// to ask again must get that value back rather than re-running the transition.
func TestAValueOperationReturnsItsResultToTheSecondCaller(t *testing.T) {
	t.Parallel()
	reg := NewRegistry(t.Context())

	release := make(chan struct{})
	var runs atomic.Int32
	transition := func(context.Context) (string, error) {
		runs.Add(1)
		<-release
		return "restart-required", nil
	}

	_, err := AwaitValue(reg, t.Context(), "fork-1", "setFork", Attachment{Wait: time.Millisecond}, transition)
	require.ErrorIs(t, err, ErrInProgress)

	close(release)
	got, err := AwaitValue(reg, t.Context(), "fork-1", "setFork", Attachment{}, transition)
	require.NoError(t, err)
	require.Equal(t, "restart-required", got)
	require.Equal(t, int32(1), runs.Load(), "the transition ran twice")
}

func TestAValueOperationPropagatesItsError(t *testing.T) {
	t.Parallel()
	reg := NewRegistry(t.Context())

	boom := errors.New("boom")
	got, err := AwaitValue(reg, t.Context(), "fork-2", "setFork", Attachment{},
		func(context.Context) (*string, error) { return nil, boom })

	require.ErrorIs(t, err, boom)
	require.Nil(t, got)
}

func TestAnAbandonedOperationIsDroppedWhenItsLeaseLapses(t *testing.T) {
	t.Parallel()
	reg := NewRegistry(t.Context())

	started := make(chan struct{})
	jobCtx := make(chan context.Context, 1)
	fn := func(ctx context.Context) error {
		jobCtx <- ctx
		close(started)
		<-ctx.Done()
		return ctx.Err()
	}

	go func() {
		_ = reg.Await(t.Context(), "op", "test", Attachment{Wait: 10 * time.Millisecond, Lease: 50 * time.Millisecond}, fn)
	}()
	<-started

	ctx := <-jobCtx
	require.Eventually(t, func() bool { return ctx.Err() != nil }, 2*time.Second, 10*time.Millisecond,
		"nobody asked again within the lease, so the operation should have been dropped")
}

func TestAskingAgainRenewsTheLease(t *testing.T) {
	t.Parallel()
	reg := NewRegistry(t.Context())

	started := make(chan struct{})
	jobCtx := make(chan context.Context, 1)
	release := make(chan struct{})
	fn := func(ctx context.Context) error {
		jobCtx <- ctx
		close(started)
		<-release
		return nil
	}
	defer close(release)

	at := Attachment{Wait: 10 * time.Millisecond, Lease: 150 * time.Millisecond}
	go func() { _ = reg.Await(t.Context(), "op", "test", at, fn) }()
	<-started
	ctx := <-jobCtx

	// Ask again repeatedly, each well inside the lease, for longer than one
	// lease would have survived unattended.
	for range 6 {
		time.Sleep(40 * time.Millisecond)
		require.ErrorIs(t, reg.Await(t.Context(), "op", "test", at, fn), ErrInProgress)
	}
	require.NoError(t, ctx.Err(), "a caller that keeps asking keeps the operation")
}

func TestALeaseIsNeverShorterThanTheWaitItAnswers(t *testing.T) {
	t.Parallel()
	// A caller told to ask again after Wait must still find its operation, so
	// a lease at or below the wait is raised rather than honoured.
	require.Greater(t, Attachment{Wait: time.Minute, Lease: time.Second}.lease(), time.Minute)
	require.Equal(t, 5*time.Minute, Attachment{Wait: time.Minute, Lease: 5 * time.Minute}.lease())
	require.Equal(t, DefaultLease, Attachment{Wait: 0, Lease: 0}.lease())
}

// The sweeper lives only as long as there is something to sweep: it exits once
// the last result has aged out, and a registry that was never used never starts
// one. synctest fails the test if a goroutine in the bubble is still blocked
// when it returns, which is how a sweeper that outlives its work shows up.
func TestTheSweeperExitsOnceTheRegistryIsEmpty(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reg := NewRegistry(context.Background())
		require.NoError(t, reg.Await(t.Context(), "op", "test", Attachment{Wait: time.Minute},
			func(context.Context) error { return nil }))
		time.Sleep(DefaultResultTTL + time.Second)
		synctest.Wait()
	})
}

func TestAnUnusedRegistryStartsNoSweeper(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		NewRegistry(context.Background())
		synctest.Wait()
	})
}
