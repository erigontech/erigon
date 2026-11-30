package state

import (
	"math/big"
	"testing"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/holiman/uint256"
)

// benchmarkCreateAccount measures the per-create cost of createAccount in the
// call/trace configuration (a private version map), with conflict detection
// either skipped (noConflict=true, today's call paths) or run (noConflict=false,
// what deleting the flag would make calls do). The delta is exactly the synthetic
// read-set work the flag gates.
func benchmarkCreateAccount(b *testing.B, noConflict bool) {
	const batch = 256
	ts, vm := newNoMaterializeTS(NewNoopReader())
	defer ts.Close()

	addrs := make([]accounts.Address, batch)
	for i := range addrs {
		addrs[i] = accounts.InternAddress(common.BigToAddress(big.NewInt(int64(i + 1))))
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if i%batch == 0 {
			startNoMaterializeTx(ts, vm, 0)
			if noConflict {
				ts.SetNoConflictDetection()
			}
		}
		if err := ts.CreateAccount(addrs[i%batch], true); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCreateAccountNoConflictDetection(b *testing.B)   { benchmarkCreateAccount(b, true) }
func BenchmarkCreateAccountWithConflictDetection(b *testing.B) { benchmarkCreateAccount(b, false) }

// BenchmarkExecCycleIO mimics the parallel executor's per-transaction IO cycle:
// acquire a pooled run-state over a shared block store, do a handful of
// representative balance/nonce reads+writes, extract the read-set (which escapes
// into the result, as result.TxIn does), then release the state to the pool.
// It measures the per-tx allocation the read-set escape forces, which a zero-alloc
// IO-set has to drive to zero.
func BenchmarkExecCycleIO(b *testing.B) {
	bs := NewBlockState(nil)
	reader := NewNoopReader()
	sender := accounts.InternAddress(common.BigToAddress(big.NewInt(1)))
	recipient := accounts.InternAddress(common.BigToAddress(big.NewInt(2)))
	one := uint256.NewInt(1)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ts := AcquireExec(reader, bs, 1, i)
		_, _ = ts.GetBalance(sender)
		_, _ = ts.GetNonce(sender)
		_, _ = ts.GetBalance(recipient)
		_ = ts.SubBalance(sender, *one, tracing.BalanceChangeUnspecified)
		_ = ts.AddBalance(recipient, *one, tracing.BalanceChangeUnspecified)
		_ = ts.SetNonce(sender, uint64(i+1), tracing.NonceChangeUnspecified)
		rs := ts.Reads()
		ReleaseExec(ts)
		// The executor recycles a tx's read-set once the block is applied; model that
		// here so the benchmark measures the steady state where the component is reused.
		RecycleReadSet(rs)
	}
}

// BenchmarkExecCycleFinalize extends BenchmarkExecCycleIO to the full per-tx IO
// escape the executor forces: it also calls FinalizedWrites, whose Snapshot
// detaches a committable write-set that escapes into result.TxOut / slot.writes
// and lives until the block is applied. It measures the per-tx write-set
// allocation a pooled, executor-recycled write-set has to drive to zero.
func BenchmarkExecCycleFinalize(b *testing.B) {
	bs := NewBlockState(nil)
	reader := NewNoopReader()
	sender := accounts.InternAddress(common.BigToAddress(big.NewInt(1)))
	recipient := accounts.InternAddress(common.BigToAddress(big.NewInt(2)))
	one := uint256.NewInt(1)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ts := AcquireExec(reader, bs, 1, i)
		_, _ = ts.GetBalance(sender)
		_, _ = ts.GetNonce(sender)
		_, _ = ts.GetBalance(recipient)
		_ = ts.SubBalance(sender, *one, tracing.BalanceChangeUnspecified)
		_ = ts.AddBalance(recipient, *one, tracing.BalanceChangeUnspecified)
		_ = ts.SetNonce(sender, uint64(i+1), tracing.NonceChangeUnspecified)
		rs := ts.Reads()
		writes, err := ts.FinalizedWrites(nil)
		if err != nil {
			b.Fatal(err)
		}
		ReleaseExec(ts)
		RecycleReadSet(rs)
		RecycleWriteSet(writes)
	}
}
