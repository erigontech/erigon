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

package jsonrpc

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/rpc/longop"
	"github.com/erigontech/erigon/rpc/rpchelper"
)

// forkControllerBackend embeds a rpchelper.ApiBackend and implements
// ForkController with a canned response — lets DebugAPIImpl exercise
// the type-assert-and-delegate path with a stub.
type forkControllerBackend struct {
	rpchelper.ApiBackend
	got     string
	gotUCAN string
	returns *rpchelper.SetForkResult
	err     error
}

func (b *forkControllerBackend) SetFork(_ context.Context, chainName, authorityUCAN string) (*rpchelper.SetForkResult, error) {
	b.got = chainName
	b.gotUCAN = authorityUCAN
	return b.returns, b.err
}

// TestDebugSetFork_UnavailableWhenBackendLacksForkController: the RPC
// must fail loud with an actionable error when the backend has no
// SetFork surface (e.g. standalone rpcdaemon that reaches the node
// via gRPC). Silently returning nil would hide the deployment gap
// from the operator.
func TestDebugSetFork_UnavailableWhenBackendLacksForkController(t *testing.T) {
	t.Parallel()

	api := &DebugAPIImpl{ethBackend: bareBackend{}}
	result, err := api.SetFork(context.Background(), "target-chain", "any-ucan", nil, nil)
	require.Nil(t, result)
	require.Error(t, err)
	require.Contains(t, err.Error(), "not available in this deployment")
}

// TestDebugSetFork_DelegatesToForkController: when the backend does
// implement ForkController, the RPC forwards the target chain name
// and returns the controller's payload unchanged.
func TestDebugSetFork_DelegatesToForkController(t *testing.T) {
	t.Parallel()

	fc := &forkControllerBackend{
		returns: &rpchelper.SetForkResult{
			FromChain:       "hoodi",
			ToChain:         "hoodi-fork-42",
			UnwoundFrom:     100,
			UnwoundTo:       80,
			RestartRequired: true,
			Message:         "restart with --chain=hoodi-fork-42",
		},
	}
	api := &DebugAPIImpl{ethBackend: fc, longOps: longop.NewRegistry(t.Context())}
	result, err := api.SetFork(context.Background(), "hoodi-fork-42", "b64-ucan-blob", nil, nil)
	require.NoError(t, err)
	require.NotNil(t, result)
	require.Equal(t, "hoodi-fork-42", fc.got, "RPC must forward chainName")
	require.Equal(t, "b64-ucan-blob", fc.gotUCAN, "RPC must forward authorityUCAN unchanged")
	require.Equal(t, "hoodi", result.FromChain)
	require.Equal(t, "hoodi-fork-42", result.ToChain)
	require.Equal(t, uint64(100), result.UnwoundFrom)
	require.Equal(t, uint64(80), result.UnwoundTo)
	require.True(t, result.RestartRequired)
}

// TestDebugSetFork_PropagatesControllerError: a validation failure
// in the controller (unknown chain, no parent relationship, etc.)
// surfaces through the RPC unwrapped so the operator can act on it.
func TestDebugSetFork_PropagatesControllerError(t *testing.T) {
	t.Parallel()

	fc := &forkControllerBackend{err: errors.New("target chain has no parent relationship with current")}
	api := &DebugAPIImpl{ethBackend: fc, longOps: longop.NewRegistry(t.Context())}
	result, err := api.SetFork(context.Background(), "some-fork", "b64-ucan-blob", nil, nil)
	require.Nil(t, result)
	require.Error(t, err)
	require.Contains(t, err.Error(), "no parent relationship")
}

// bareBackend embeds rpchelper.ApiBackend without implementing
// ForkController — exercises the type-assert-fail branch.
type bareBackend struct{ rpchelper.ApiBackend }

// blockingForkController holds the transition open so a caller can be made to
// give up on it while it is still running.
type blockingForkController struct {
	rpchelper.ApiBackend
	release chan struct{}
	calls   atomic.Int32
}

func (b *blockingForkController) SetFork(_ context.Context, chainName, _ string) (*rpchelper.SetForkResult, error) {
	b.calls.Add(1)
	<-b.release
	return &rpchelper.SetForkResult{ToChain: chainName, RestartRequired: true}, nil
}

// setFork stops every Restartable and starts it again, so it outlives a
// connection even more readily than setHead. Asking again with the same id
// must return the transition's own answer, not start a second one.
func TestSetForkWithAnIdIsResumable(t *testing.T) {
	t.Parallel()

	fc := &blockingForkController{release: make(chan struct{})}
	api := &DebugAPIImpl{
		ethBackend: fc,
		longOps:    longop.NewRegistry(t.Context()),
		attachWait: 50 * time.Millisecond,
	}
	id := "fork-transition-1"

	result, err := api.SetFork(t.Context(), "hoodi-fork-42", "b64-ucan-blob", &id, nil)
	require.Nil(t, result)
	require.ErrorIs(t, err, longop.ErrInProgress)
	var inProgress *longop.InProgressError
	require.ErrorAs(t, err, &inProgress)
	require.Equal(t, longop.ErrCodeOperationInProgress, inProgress.ErrorCode())

	close(fc.release)
	result, err = api.SetFork(t.Context(), "hoodi-fork-42", "b64-ucan-blob", &id, nil)
	require.NoError(t, err)
	require.Equal(t, "hoodi-fork-42", result.ToChain)
	require.True(t, result.RestartRequired)
	require.Equal(t, int32(1), fc.calls.Load(), "the fork transition ran twice")
}

// leaseWatchForkController reports when the node dropped its transition.
type leaseWatchForkController struct {
	rpchelper.ApiBackend
	enter   sync.Once
	drop    sync.Once
	entered chan struct{}
	dropped chan struct{}
}

func (c *leaseWatchForkController) SetFork(ctx context.Context, _, _ string) (*rpchelper.SetForkResult, error) {
	c.enter.Do(func() { close(c.entered) })
	<-ctx.Done()
	c.drop.Do(func() { close(c.dropped) })
	return nil, ctx.Err()
}

// A fork transition is held on the same terms as any other long operation: the
// caller names a lease and keeps it alive by asking again.
func TestSetForkDropsATransitionWhoseLeaseLapses(t *testing.T) {
	t.Parallel()

	fc := &leaseWatchForkController{entered: make(chan struct{}), dropped: make(chan struct{})}
	api := &DebugAPIImpl{
		ethBackend: fc,
		longOps:    longop.NewRegistry(t.Context()),
		attachWait: 20 * time.Millisecond,
	}
	id := "fork-transition-2"
	lease := hexutil.Uint64(1)

	_, err := api.SetFork(t.Context(), "hoodi-fork-42", "b64-ucan-blob", &id, &lease)
	require.ErrorIs(t, err, longop.ErrInProgress)

	select {
	case <-fc.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("transition never started")
	}
	select {
	case <-fc.dropped:
	case <-time.After(10 * time.Second):
		t.Fatal("nobody asked again within the lease, so the transition should have been dropped")
	}
}
