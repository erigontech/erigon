package execmodule

import (
	"context"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/types"
)

type recordCollector struct{ records []*log.Record }

func (h *recordCollector) Log(r *log.Record) error               { h.records = append(h.records, r); return nil }
func (h *recordCollector) Enabled(context.Context, log.Lvl) bool { return true }

func TestHeadValidatedLogsBlockAtInfo(t *testing.T) {
	rec := &recordCollector{}
	logger := log.New()
	logger.SetHandler(rec)
	e := &ExecModule{logger: logger, forkValidator: newForkValidator(context.Background(), 0, nil, nil, 1, nil)}
	header := &types.Header{Number: *uint256.NewInt(7), GasUsed: 21_000}

	e.logHeadUpdated(common.Hash{1}, header, 0, "head validated", false)

	require.Len(t, rec.records, 1)
	r := rec.records[0]
	require.Equal(t, log.LvlInfo, r.Lvl)
	fields := map[string]any{}
	for i := 0; i+1 < len(r.Ctx); i += 2 {
		fields[r.Ctx[i].(string)] = r.Ctx[i+1]
	}
	for _, k := range []string{"hash", "number", "gas", "execution"} {
		require.Contains(t, fields, k)
	}
}
