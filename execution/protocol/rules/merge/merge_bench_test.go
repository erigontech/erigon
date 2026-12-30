package merge

import (
	"testing"

	"github.com/erigontech/erigon/common/log/v3"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func BenchmarkFinalizeDeposits(b *testing.B) {
	cfg := chainspec.Mainnet.Config
	logger := log.New()
	syscall := func(accounts.Address, []byte) ([]byte, error) { return nil, nil }
	for _, tc := range []struct {
		name  string
		every int
	}{
		{"None", 0},
		{"Sparse", 512},
		{"Dense", 1},
	} {
		b.Run(tc.name, func(b *testing.B) {
			engine := New(nil)
			receipts := make(types.Receipts, 256)
			var data []byte
			for i := range receipts {
				logs := make(types.Logs, 4)
				for j := range logs {
					n := i*len(logs) + j
					if tc.every > 0 && n%tc.every == 0 {
						deposit, flat := depositLog(b, byte(i))
						logs[j] = deposit
						data = append(data, flat...)
					} else {
						logs[j] = &types.Log{}
					}
				}
				receipts[i] = &types.Receipt{Logs: logs}
			}
			want := types.FlatRequests{}
			if len(data) != 0 {
				want = append(want, types.FlatRequest{Type: types.DepositRequestType, RequestData: data})
			}
			header := &types.Header{Time: *cfg.PragueTime, RequestsHash: want.Hash()}
			ts := pragueState(b)
			b.ReportAllocs()
			for b.Loop() {
				if _, err := engine.Finalize(cfg, header, ts, nil, receipts, nil, nil, syscall, false, logger); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
