package runtime

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/state/execctx/execctxapi"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// BenchmarkGapRows runs the hot loops of EEST test_push and test_keccak rows (probe).
func BenchmarkGapRows(b *testing.B) {
	h := func(s string) []byte { x, _ := hex.DecodeString(s); return x }
	row := func(pre, body string) []byte {
		p, t := h(pre), h(body)
		n := (65536 - len(p) - 3) / len(t)
		return append(append(p, bytes.Repeat(t, n)...), 0x60, byte(len(p)-1), 0x56)
	}
	target := accounts.InternAddress(common.HexToAddress("0x7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a"))
	call := row("365f5f375b", "5f5f365f73"+target.Value().Hex()[2:]+"5afa50")
	pushes := func(n int) []byte {
		ins := append([]byte{0x5f + byte(n)}, make([]byte, n)...)
		ins[n] = 1
		return bytes.Repeat(ins, 1024)
	}
	for _, n := range []int{2, 8, 9, 20, 32} {
		gapRow(b, fmt.Sprintf("push%d", n), call, nil, map[accounts.Address][]byte{target: pushes(n)})
	}
	gapRow(b, "keccak-empty", row("365f6000375b", "3660002050"), nil, nil)
	gapRow(b, "keccak-64-off31", row("365f601f375b", "36601f2050"), bytes.Repeat([]byte{0x66}, 64), nil)
}

func gapRow(b *testing.B, name string, code, input []byte, extra map[accounts.Address][]byte) {
	b.Helper()
	gas := mdgas.MdGas{Execution: 1 << 24}
	cfg := new(Config)
	setDefaults(cfg)
	db := temporaltest.NewTestDB(b, datadir.New(b.TempDir()))
	tx, domains := temporaltest.NewTestTxSD(b, db)
	require.NoError(b, rawdbv3.TxNums.Append(tx, 1, 1))
	cfg.State = benchState(b, state.NewReaderV3(domains.AsStateGetter(tx, execctxapi.StateGetterOptions{})))
	defer cfg.State.Close()
	cfg.GasLimit = gas.Execution
	cfg.Origin = accounts.ZeroAddress
	destination := accounts.InternAddress(common.BytesToAddress([]byte("contract")))
	vmenv := NewEnv(cfg)
	require.NoError(b, cfg.State.CreateAccount(destination, true))
	require.NoError(b, cfg.State.SetCode(destination, code, tracing.CodeChangeUnspecified))
	for a, c := range extra {
		require.NoError(b, cfg.State.CreateAccount(a, true))
		require.NoError(b, cfg.State.SetCode(a, c, tracing.CodeChangeUnspecified))
	}
	_, left, _, err := vmenv.Call(cfg.Origin, destination, input, gas, cfg.Value, false)
	mustOOG(b, left, err)
	b.Run(name, func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			snap := cfg.State.PushSnapshot()
			_, left, _, err := vmenv.Call(cfg.Origin, destination, input, gas, cfg.Value, false)
			mustOOG(b, left, err)
			cfg.State.RevertToSnapshot(snap, nil)
			cfg.State.PopSnapshot(snap)
		}
	})
}
