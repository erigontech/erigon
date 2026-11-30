package debug

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v3"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/node/logging"
)

func TestExitWritesLinesLoggedBeforeIt(t *testing.T) {
	dir := t.TempDir()
	t.Cleanup(logging.CloseFileLogs) // runs before TempDir removal; Windows cannot remove an open file
	var logger log.Logger
	cmd := &cli.Command{
		Flags: logging.Flags,
		Action: func(_ context.Context, cmd *cli.Command) error {
			logger = logging.SetupLoggerCtx("test", cmd, log.LvlCrit, log.LvlInfo, false)
			return nil
		},
	}
	require.NoError(t, cmd.Run(context.Background(), []string{"test", "--" + logging.LogDirPathFlag.Name, dir, "--" + logging.LogDirVerbosityFlag.Name, "debug"}))

	const n = 1000
	for range n {
		logger.Debug("before exit")
	}
	Exit()

	data, err := os.ReadFile(filepath.Join(dir, "test.log"))
	require.NoError(t, err)
	require.Equal(t, n, strings.Count(string(data), "before exit"))
}

func TestExitWithoutFileLog(t *testing.T) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		Exit()
		Exit()
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Exit did not return")
	}
}
