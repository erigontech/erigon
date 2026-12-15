package jsonrpc

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cmd/rpcdaemon/rpcdaemontest"
	"github.com/erigontech/erigon/cmd/rpcdaemon/rpcservices"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/builder"
	"github.com/erigontech/erigon/node/direct"
	"github.com/erigontech/erigon/node/privateapi"
	"github.com/erigontech/erigon/rpc/longop"
	"github.com/erigontech/erigon/rpc/rpccfg"
	"github.com/erigontech/erigon/rpc/rpchelper"
)

// blockingSetHeadBackend holds the unwind open so the test can ask about it
// while it is still running.
type blockingSetHeadBackend struct {
	mockEthBackend
	release chan struct{}
	calls   atomic.Int32
}

func (b *blockingSetHeadBackend) SetHead(ctx context.Context, targetBlock uint64) error {
	b.calls.Add(1)
	<-b.release
	return nil
}

// A deep unwind outlives the connection that asked for it. Given an operation
// id, the caller is told to ask again rather than left holding a socket, and
// asking again waits for the same unwind instead of starting a second one.
func TestSetHeadWithAnIdIsResumable(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	ctx := m.Ctx

	roTx, err := m.DB.BeginRo(ctx)
	require.NoError(t, err)
	defer roTx.Rollback()
	head, err := rpchelper.GetLatestBlockNumber(roTx)
	require.NoError(t, err)
	roTx.Rollback()

	backend := &blockingSetHeadBackend{release: make(chan struct{})}
	server := privateapi.NewEthBackendServer(ctx, backend, m.DB, m.Notifications, m.BlockReader,
		log.New(), builder.NewLatestBlockBuiltStore(), m.ChainConfig)
	api := NewPrivateDebugAPI(newBaseApiForTest(m), m.DB,
		rpcservices.NewRemoteBackend(direct.NewEthBackendClientDirect(server), m.DB, m.BlockReader),
		&rpccfg.DebugApiConfig{})
	api.attachWait = 50 * time.Millisecond

	id := "soak-iter-3"
	target := hexutil.Uint64(head - 1)

	err = api.SetHead(ctx, target, &id, nil)
	require.ErrorIs(t, err, longop.ErrInProgress)

	var inProgress *longop.InProgressError
	require.ErrorAs(t, err, &inProgress)
	require.Equal(t, longop.ErrCodeOperationInProgress, inProgress.ErrorCode())
	require.Equal(t, id, inProgress.ID)

	close(backend.release)
	require.NoError(t, api.SetHead(ctx, target, &id, nil))
	require.Equal(t, int32(1), backend.calls.Load())
}

// leaseWatchBackend reports when its unwind was entered and when the node
// dropped it.
type leaseWatchBackend struct {
	mockEthBackend
	enter   sync.Once
	drop    sync.Once
	entered chan struct{}
	dropped chan struct{}
}

func (b *leaseWatchBackend) SetHead(ctx context.Context, targetBlock uint64) error {
	b.enter.Do(func() { close(b.entered) })
	<-ctx.Done()
	b.drop.Do(func() { close(b.dropped) })
	return ctx.Err()
}

// A caller that declares a lease and then stops asking has its unwind dropped.
// The node holds an operation for a caller that keeps checking, not for one
// that has gone quiet.
func TestSetHeadDropsAnOperationWhoseLeaseLapses(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	ctx := m.Ctx

	roTx, err := m.DB.BeginRo(ctx)
	require.NoError(t, err)
	defer roTx.Rollback()
	head, err := rpchelper.GetLatestBlockNumber(roTx)
	require.NoError(t, err)
	roTx.Rollback()

	backend := &leaseWatchBackend{entered: make(chan struct{}), dropped: make(chan struct{})}
	server := privateapi.NewEthBackendServer(ctx, backend, m.DB, m.Notifications, m.BlockReader,
		log.New(), builder.NewLatestBlockBuiltStore(), m.ChainConfig)
	api := NewPrivateDebugAPI(newBaseApiForTest(m), m.DB,
		rpcservices.NewRemoteBackend(direct.NewEthBackendClientDirect(server), m.DB, m.BlockReader),
		&rpccfg.DebugApiConfig{})
	api.attachWait = 20 * time.Millisecond

	id := "soak-iter-4"
	lease := hexutil.Uint64(1)
	require.ErrorIs(t, api.SetHead(ctx, hexutil.Uint64(head-1), &id, &lease), longop.ErrInProgress)

	select {
	case <-backend.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("unwind never started")
	}
	select {
	case <-backend.dropped:
	case <-time.After(10 * time.Second):
		t.Fatal("nobody asked again within the lease, so the unwind should have been dropped")
	}
}

// A lease says how long to hold an operation without hearing from its caller,
// and nothing can ask about an operation that was never named. Honouring one
// without the other would be holding work nobody can claim.
func TestSetHeadRefusesALeaseWithoutAnOperationID(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := NewPrivateDebugAPI(newBaseApiForTest(m), m.DB, nil, &rpccfg.DebugApiConfig{})

	lease := hexutil.Uint64(60)
	err := api.SetHead(m.Ctx, hexutil.Uint64(1), nil, &lease)
	require.ErrorContains(t, err, "operation id")
}
