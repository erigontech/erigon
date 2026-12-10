package stagedsync

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// The first tx runs only after the last one has started, so a later tx reads the counter slot
// before the first tx writes it: its re-run must name that slot.
func TestRerunKeysNameCounterSlot(t *testing.T) {
	rkFile = filepath.Join(t.TempDir(), "rerunkeys")
	rkOut = nil
	rkN.Store(0)
	lastStarted := make(chan struct{})
	poolOnRun = func(tx, run int) {
		switch {
		case tx == poolTestTxs-1 && run == 1:
			close(lastStarted)
		case tx == 0 && run == 1:
			select {
			case <-lastStarted:
			case <-time.After(time.Minute):
				t.Error("the last tx did not start while the first tx waited")
			}
		}
	}
	t.Cleanup(func() { poolOnRun, rkFile, rkOut = nil, "", nil })

	require.NoError(t, runPoolReplay(t, context.Background(), counterChainFixture(t, poolTestTxs), "16", nil))

	out, err := os.ReadFile(rkFile)
	require.NoError(t, err)
	want := fmt.Sprintf(" storage %x %064x ", counterAddr, 0)
	var named int
	for line := range strings.Lines(string(out)) {
		if strings.HasPrefix(line, "R ") && strings.Contains(line, want) {
			named++
		}
	}
	require.Positive(t, named, "no re-run named the counter slot:\n%s", out)
}
