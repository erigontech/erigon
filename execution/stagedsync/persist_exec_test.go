package stagedsync

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/exec"
)

func TestExecWorkersCloseCancelsAndJoinsRuns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := NewExecWorkers()
		ctx, _, end := w.begin(t.Context(), 1)
		require.NotNil(t, end)
		ended := make(chan struct{})
		go func() {
			<-ctx.Done()
			time.Sleep(time.Second)
			close(ended)
			end(nil, true)
		}()
		w.Close()
		select {
		case <-ended:
		default:
			t.Fatal("Close returned before the run ended")
		}

		_, _, end = w.begin(t.Context(), 1)
		require.Nil(t, end, "a closed set checked out a pool")
		worker := exec.NewWorkerContext(t.Context(), false, nil, nil, nil, chain.AllProtocolChanges, nil, nil, datadir.Dirs{}, log.New())
		putWorkers(w, []*exec.WorkerContext{worker})
		require.Nil(t, w.idle.Load(), "a closed set kept idle workers")
	})
}
