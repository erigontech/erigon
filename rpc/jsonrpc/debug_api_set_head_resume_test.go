package jsonrpc

import (
	"context"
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

	err = api.SetHead(ctx, target, &id)
	require.ErrorIs(t, err, longop.ErrInProgress)

	var inProgress *longop.InProgressError
	require.ErrorAs(t, err, &inProgress)
	require.Equal(t, longop.ErrCodeOperationInProgress, inProgress.ErrorCode())
	require.Equal(t, id, inProgress.ID)

	close(backend.release)
	require.NoError(t, api.SetHead(ctx, target, &id))
	require.Equal(t, int32(1), backend.calls.Load())
}
