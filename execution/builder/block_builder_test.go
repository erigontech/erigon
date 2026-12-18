// Copyright 2026 The Erigon Authors
// This file is part of Erigon.
//
// Erigon is free software: you can redistribute it and/or modify
// it under the terms of the GNU Lesser General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// Erigon is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU Lesser General Public License for more details.
//
// You should have received a copy of the GNU Lesser General Public License
// along with Erigon. If not, see <http://www.gnu.org/licenses/>.

package builder

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/execution/types"
)

func waitForInterrupt(interrupt *atomic.Bool) error {
	for range 1000 {
		if interrupt.Load() {
			return nil
		}
		time.Sleep(time.Millisecond)
	}
	return errors.New("build was never interrupted")
}

func TestBlockBuilderRunningHasNotFailed(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		t.Cleanup(func() { close(release) })
		b := NewBlockBuilder(t.Context(), func(_ context.Context, _ *Parameters, _ *atomic.Bool) (*types.BlockWithReceipts, error) {
			<-release
			return nil, errors.New("builder stopped")
		}, &Parameters{}, time.Minute, time.Minute)

		synctest.Wait()
		require.False(t, b.Failed())
	})
}

func TestBlockBuilderStoppedForItsPayloadHasNotFailed(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		b := NewBlockBuilder(t.Context(), func(_ context.Context, _ *Parameters, interrupt *atomic.Bool) (*types.BlockWithReceipts, error) {
			if err := waitForInterrupt(interrupt); err != nil {
				return nil, err
			}
			return &types.BlockWithReceipts{Block: types.NewBlock(&types.Header{}, nil, nil, nil, nil, nil)}, nil
		}, &Parameters{}, time.Minute, time.Minute)

		_, err := b.Stop(t.Context())
		require.NoError(t, err)

		// Collecting the payload is what a proposal does. Reading that as failure would make a repeated
		// request rebuild from scratch instead of being handed the block that was just built.
		require.False(t, b.Failed())
	})
}

func TestBlockBuilderHasFailedOnceItErrors(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		b := NewBlockBuilder(t.Context(), func(_ context.Context, _ *Parameters, _ *atomic.Bool) (*types.BlockWithReceipts, error) {
			return nil, errors.New("build failed")
		}, &Parameters{}, time.Minute, time.Minute)

		synctest.Wait()
		require.True(t, b.Failed())
	})
}

func TestBlockBuilderStaysReusableOnceItFillsTheBlock(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		built := make(chan struct{})
		b := NewBlockBuilder(t.Context(), func(_ context.Context, _ *Parameters, _ *atomic.Bool) (*types.BlockWithReceipts, error) {
			defer close(built)
			return &types.BlockWithReceipts{Block: types.NewBlock(&types.Header{}, nil, nil, nil, nil, nil)}, nil
		}, &Parameters{}, time.Minute, time.Minute)

		<-built
		// A builder that ran out of room holds a complete payload, so its id is still worth reusing.
		synctest.Wait()
		require.False(t, b.Failed())
	})
}

func TestBlockBuilderReleasesABuildThatIgnoresTheDeadline(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		// A build parked in something that never reads the interrupt flag - a transaction provider
		// waiting on a block, say - would hold its read view until the builder count forced it out.
		start := time.Now()
		released := make(chan error, 1)
		b := NewBlockBuilder(t.Context(), func(ctx context.Context, _ *Parameters, _ *atomic.Bool) (*types.BlockWithReceipts, error) {
			select {
			case <-ctx.Done():
				released <- ctx.Err()
			case <-time.After(time.Minute):
				released <- errors.New("build was never released")
			}
			return nil, errors.New("builder stopped")
		}, &Parameters{}, time.Millisecond, 10*time.Millisecond)

		require.ErrorIs(t, <-released, context.Canceled)
		require.Equal(t, 11*time.Millisecond, time.Since(start))
		synctest.Wait()
		require.True(t, b.Failed())
	})
}

func TestBlockBuilderStillHandsOverAPayloadWhenItsBudgetRunsOut(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		// Reaching the budget asks for the block it has, which is what the budget is for. Only a build
		// that will not answer is discarded.
		b := NewBlockBuilder(t.Context(), func(_ context.Context, _ *Parameters, interrupt *atomic.Bool) (*types.BlockWithReceipts, error) {
			if err := waitForInterrupt(interrupt); err != nil {
				return nil, err
			}
			return &types.BlockWithReceipts{Block: types.NewBlock(&types.Header{}, nil, nil, nil, nil, nil)}, nil
		}, &Parameters{}, time.Millisecond, time.Minute)

		<-b.done
		require.NotNil(t, b.Block())
		require.False(t, b.Failed())
	})
}

func TestBlockBuilderKeepsAHealthyBuildThatIsSlowToObserveTheStop(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		// A single heavy transaction has no interrupt boundary, so a healthy build can be slow to
		// answer the stop without being unresponsive. Discarding it destroys a payload a proposal may
		// still collect.
		b := NewBlockBuilder(t.Context(), func(ctx context.Context, _ *Parameters, _ *atomic.Bool) (*types.BlockWithReceipts, error) {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(500 * time.Millisecond):
				return &types.BlockWithReceipts{Block: types.NewBlock(&types.Header{}, nil, nil, nil, nil, nil)}, nil
			}
		}, &Parameters{}, time.Millisecond, 5*time.Second)

		result, err := b.Stop(t.Context())
		require.NoError(t, err)
		require.NotNil(t, result)
	})
}

func TestBlockBuilderReleasesABuildThatWedgesAfterObservingTheStop(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		// Observing the stop earns the build its grace, not an unbounded stay. Discard must still cancel
		// context-aware work that blocks later in the build.
		start := time.Now()
		released := make(chan error, 1)
		NewBlockBuilder(t.Context(), func(ctx context.Context, _ *Parameters, interrupt *atomic.Bool) (*types.BlockWithReceipts, error) {
			if err := waitForInterrupt(interrupt); err != nil {
				released <- err
				return nil, err
			}
			select {
			case <-ctx.Done():
				released <- ctx.Err()
			case <-time.After(time.Minute):
				released <- errors.New("build was never released")
			}
			return nil, errors.New("builder stopped")
		}, &Parameters{}, time.Millisecond, 50*time.Millisecond)

		require.ErrorIs(t, <-released, context.Canceled)
		require.Equal(t, 51*time.Millisecond, time.Since(start))
	})
}

func TestBlockBuilderReplaysPayloadCompletedAfterDiscard(t *testing.T) {
	t.Parallel()

	want := &types.BlockWithReceipts{Block: types.NewBlock(&types.Header{}, nil, nil, nil, nil, nil)}
	b := NewBlockBuilder(t.Context(), func(ctx context.Context, _ *Parameters, _ *atomic.Bool) (*types.BlockWithReceipts, error) {
		<-ctx.Done()
		return want, nil
	}, &Parameters{}, time.Minute, time.Minute)

	b.Discard()
	select {
	case <-b.done:
	case <-time.After(5 * time.Second):
		t.Fatal("discarded builder did not finish")
	}

	require.True(t, b.Discarded())
	for range 2 {
		got, err := b.Stop(t.Context())
		require.NoError(t, err)
		require.Same(t, want, got)
	}
}

func TestBlockBuilderStopPrefersCompletedOutcomeOverCanceledCaller(t *testing.T) {
	t.Parallel()

	wantBlock := &types.BlockWithReceipts{Block: types.NewBlock(&types.Header{}, nil, nil, nil, nil, nil)}
	wantErr := errors.New("build failed")
	tests := []struct {
		name   string
		result *types.BlockWithReceipts
		err    error
	}{
		{name: "payload", result: wantBlock},
		{name: "error", err: wantErr},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			b := NewBlockBuilder(t.Context(), func(context.Context, *Parameters, *atomic.Bool) (*types.BlockWithReceipts, error) {
				return tc.result, tc.err
			}, &Parameters{}, time.Minute, time.Minute)
			select {
			case <-b.done:
			case <-time.After(5 * time.Second):
				t.Fatal("builder did not finish")
			}

			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			for range 100 {
				got, err := b.Stop(ctx)
				if tc.err != nil {
					require.ErrorIs(t, err, tc.err)
					continue
				}
				require.NoError(t, err)
				require.Same(t, tc.result, got)
			}
		})
	}
}

func TestBlockBuilderStopPrefersPayloadCompletedDuringSelection(t *testing.T) {
	t.Parallel()

	callerCtx, cancel := context.WithCancel(t.Context())
	cancel()
	want := &types.BlockWithReceipts{}

	// Stop's select evaluates channel operands in source order before choosing a ready case.
	// Completing the builder from the context's Done method makes both cases ready together.
	for range 100 {
		builder := &BlockBuilder{done: make(chan struct{}), stopped: make(chan struct{}), parentBlockWaitStopped: make(chan struct{})}
		stopCtx := &finishOnDoneContext{
			Context: callerCtx,
			finish: func() {
				builder.mu.Lock()
				builder.result = want
				builder.state.Store(blockBuilderCompleted)
				builder.mu.Unlock()
				close(builder.done)
			},
		}

		result, err := builder.Stop(stopCtx)
		require.NoError(t, err)
		require.Same(t, want, result)
	}
}

func TestBlockBuilderStopReturnsImmediatelyAfterDiscard(t *testing.T) {
	t.Parallel()

	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	b := NewBlockBuilder(t.Context(), func(context.Context, *Parameters, *atomic.Bool) (*types.BlockWithReceipts, error) {
		<-release
		return nil, errors.New("builder stopped")
	}, &Parameters{}, time.Minute, time.Minute)
	b.Discard()

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := b.Stop(ctx)
	require.ErrorIs(t, err, ErrDiscarded)
}
