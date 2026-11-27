package longop

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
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

	go func() { _ = reg.Await(t.Context(), "op", "test", time.Minute, fn) }()
	require.Eventually(t, func() bool { return started.Load() == 1 }, time.Second, time.Millisecond)

	err := reg.Await(t.Context(), "op", "test", 50*time.Millisecond, fn)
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
	go func() { _ = reg.Await(callerCtx, "op", "test", time.Minute, fn) }()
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

	require.ErrorIs(t, reg.Await(t.Context(), "op", "test", time.Minute, fn), want)
	require.ErrorIs(t, reg.Await(t.Context(), "op", "test", time.Minute, fn), want)
	require.Equal(t, int32(1), calls.Load())
}

func TestAnIdInUseByAnotherOperationIsRefused(t *testing.T) {
	t.Parallel()
	reg := NewRegistry(t.Context())
	noop := func(context.Context) error { return nil }

	require.NoError(t, reg.Await(t.Context(), "op", "setHead 100", time.Minute, noop))

	err := reg.Await(t.Context(), "op", "setHead 200", time.Minute, noop)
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

	require.NoError(t, reg.Await(t.Context(), "", "test", time.Minute, fn))
	require.NoError(t, reg.Await(t.Context(), "", "test", time.Minute, fn))
	require.Equal(t, int32(2), calls.Load())
}

func TestAWaitOfZeroDoesNotGiveUp(t *testing.T) {
	t.Parallel()
	reg := NewRegistry(t.Context())

	fn := func(context.Context) error {
		time.Sleep(50 * time.Millisecond)
		return nil
	}
	require.NoError(t, reg.Await(t.Context(), "op", "test", 0, fn))
}

type ctxKey struct{}

func TestTheOperationKeepsTheCallersContextValues(t *testing.T) {
	t.Parallel()
	reg := NewRegistry(t.Context())

	seen := make(chan any, 1)
	callerCtx := context.WithValue(t.Context(), ctxKey{}, "carried")
	require.NoError(t, reg.Await(callerCtx, "op", "test", time.Minute, func(ctx context.Context) error {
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
		_ = reg.Await(t.Context(), "op", "test", time.Minute, func(ctx context.Context) error {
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

	_, err := AwaitValue(reg, t.Context(), "fork-1", "setFork", time.Millisecond, transition)
	require.ErrorIs(t, err, ErrInProgress)

	close(release)
	got, err := AwaitValue(reg, t.Context(), "fork-1", "setFork", 0, transition)
	require.NoError(t, err)
	require.Equal(t, "restart-required", got)
	require.Equal(t, int32(1), runs.Load(), "the transition ran twice")
}

func TestAValueOperationPropagatesItsError(t *testing.T) {
	t.Parallel()
	reg := NewRegistry(t.Context())

	boom := errors.New("boom")
	got, err := AwaitValue(reg, t.Context(), "fork-2", "setFork", 0,
		func(context.Context) (*string, error) { return nil, boom })

	require.ErrorIs(t, err, boom)
	require.Nil(t, got)
}
