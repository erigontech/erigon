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

package execmodule_test

import (
	"crypto/ecdsa"
	"encoding/binary"
	"flag"
	"fmt"
	"math/big"
	"os"
	"runtime"
	"runtime/debug"
	"runtime/pprof"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
)

var benchCoinbase = benchAddress("fees", 0)

const (
	benchGasLimit    = 36_000_000
	benchTxsPerBlock = 1000 // 21M gas, comfortably under the limit
)

type workload string

const (
	warmAccounts workload = "warm"
	coldAccounts workload = "cold"
	hotAccount   workload = "hot"
	oneSender    workload = "onesender"
)

var stateSizes = []struct {
	n      int
	name   string
	blocks int
}{
	{10_000, "10kaccounts", 1},
	{100_000, "100kaccounts", 8},
	{1_000_000, "1Maccounts", 8},
}

var windowProfile = flag.String("windowprofile", "",
	"path prefix for a CPU profile covering only the timed block loop; incompatible with -cpuprofile")

var windowProfileSeq atomic.Int64

func BenchmarkValidatePayload(b *testing.B) {
	sizes := stateSizes
	if testing.Short() {
		sizes = sizes[:1]
	}
	for _, bal := range []bool{false, true} {
		for _, w := range []workload{warmAccounts, coldAccounts, hotAccount, oneSender} {
			if bal && w == coldAccounts {
				continue // under Amsterdam a transfer to an absent account reverts
			}
			name := string(w)
			if bal {
				name += "-bal"
			}
			for _, size := range sizes {
				b.Run(fmt.Sprintf("%s/%s", name, size.name), func(b *testing.B) {
					benchmarkValidatePayload(b, w, bal, size.n, size.blocks)
				})
			}
		}
	}
}

// stateBudget is how much of the pre-state one op may consume, as a fraction.
// Trie depth goes with log16(keys), so holding growth under a tenth keeps every
// point on the state-size sweep within ~0.03 nibbles of its own pre-state and
// of the other points.
const stateBudget = 0.1

func benchmarkValidatePayload(b *testing.B, w workload, bal bool, stateSize, blocksPerOp int) {
	if used := float64(blocksPerOp*benchTxsPerBlock) / float64(stateSize); used > stateBudget {
		b.Fatalf("%s consumes %.2f× the %d-account pre-state over %d blocks (budget %.2f); "+
			"lower the blocks for this size or raise the state size", w, used, stateSize, blocksPerOp, stateBudget)
	}

	senders := benchSenders(b)
	ctx := b.Context()

	var totalGas uint64
	var newPayload, fcu time.Duration
	var validated, txs int
	var npAllocs, npBytes uint64
	var before, after runtime.MemStats

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		func() {
			b.StopTimer()
			m, blocks := benchFixture(b, w, bal, stateSize, blocksPerOp, senders)
			defer m.Close()
			runtime.GC()
			stopWindowProfile := startWindowProfile(b)
			defer stopWindowProfile()
			b.StartTimer()

			for _, block := range blocks {
				runtime.ReadMemStats(&before)
				start := time.Now()
				status, err := m.InsertBlocks(ctx, []*types.Block{block})
				require.NoError(b, err)
				require.Equal(b, execmodule.ExecutionStatusSuccess, status)

				result, err := m.ValidateChain(ctx, block)
				require.NoError(b, err)
				require.Equal(b, execmodule.ExecutionStatusSuccess, result.ValidationStatus)
				newPayload += time.Since(start)
				runtime.ReadMemStats(&after)
				npAllocs += after.Mallocs - before.Mallocs
				npBytes += after.TotalAlloc - before.TotalAlloc
				txs += len(block.Transactions())

				start = time.Now()
				fcuResult, err := m.UpdateForkChoice(ctx, block.Header())
				require.NoError(b, err)
				require.Equal(b, execmodule.ExecutionStatusSuccess, fcuResult.Status)
				fcu += time.Since(start)

				totalGas += block.GasUsed()
			}
			b.StopTimer()
			validated += len(blocks)
		}()
	}

	perBlock := float64(validated)
	b.ReportMetric(float64(newPayload.Nanoseconds())/perBlock/1e6, "newPayload_ms")
	b.ReportMetric(float64(fcu.Nanoseconds())/perBlock/1e6, "fcu_ms")
	if secs := newPayload.Seconds(); secs > 0 {
		b.ReportMetric((float64(totalGas)/1e6)/secs, "Mgas/s")
	}
	b.ReportMetric(float64(newPayload.Nanoseconds())/float64(txs), "np_ns/tx")
	b.ReportMetric(float64(npAllocs)/float64(txs), "np_allocs/tx")
	b.ReportMetric(float64(npBytes)/float64(txs), "np_B/tx")
	b.ReportMetric(gogcPercent(), "gogc")
	b.ReportMetric(float64(blocksPerOp*benchTxsPerBlock)/float64(stateSize), "txPerAccount")
}

func benchFixture(b *testing.B, w workload, bal bool, stateSize, blocksPerOp int, senders []*ecdsa.PrivateKey) (*execmoduletester.ExecModuleTester, []*types.Block) {
	alloc := make(types.GenesisAlloc, stateSize+benchTxsPerBlock)
	senderBalance := new(big.Int).Exp(big.NewInt(10), big.NewInt(22), nil)
	for _, key := range senders {
		alloc[crypto.PubkeyToAddress(key.PublicKey)] = types.GenesisAccount{Balance: senderBalance}
	}
	for i := range stateSize {
		alloc[benchAddress("acct", uint64(i))] = types.GenesisAccount{Balance: big.NewInt(1)}
	}
	// A zero tip still calls AddBalance(coinbase, 0), which on an absent account
	// falls through to a create and records a versioned write. Left as blockgen's
	// unfunded zero address that is a write every transaction in the block shares,
	// which serialises every arm and buries the destination cost under it.
	alloc[benchCoinbase] = types.GenesisAccount{Balance: senderBalance}

	gspec := &types.Genesis{
		Config:   benchChainConfig(bal),
		GasLimit: benchGasLimit,
		Alloc:    alloc,
	}
	m := execmoduletester.New(
		nil,
		execmoduletester.WithGenesisSpec(gspec),
		execmoduletester.WithKey(senders[0]),
	)
	gspec.Alloc = nil

	signer := *types.LatestSignerForChainID(nil)
	var coldSeq uint64
	chainResult, err := m.GenerateChain(blocksPerOp, func(blockIdx int, bg *blockgen.BlockGen) {
		bg.SetCoinbase(benchCoinbase)
		gasPrice := bg.GetHeader().BaseFee
		for i := range benchTxsPerBlock {
			var to common.Address
			sender, nonce := senders[i], uint64(blockIdx)
			switch w {
			case oneSender:
				to = benchAddress("acct", uint64(blockIdx*benchTxsPerBlock+i))
				sender, nonce = senders[0], uint64(blockIdx*benchTxsPerBlock+i)
			case warmAccounts:
				to = benchAddress("acct", uint64(blockIdx*benchTxsPerBlock+i))
			case coldAccounts:
				to = benchAddress("acct", uint64(stateSize)+coldSeq)
				coldSeq++
			case hotAccount:
				to = benchAddress("acct", 0)
			}
			txn, err := types.SignTx(
				types.NewTransaction(nonce, to, uint256.NewInt(1), params.TxGas, gasPrice, nil),
				signer, sender,
			)
			require.NoError(b, err)
			bg.AddTx(txn)
		}
	})
	require.NoError(b, err)
	requireAllSucceeded(b, chainResult)
	// blockgen assembles mutable blocks, whose header hash is not cached; newPayload
	// builds immutable ones.
	blocks := make([]*types.Block, len(chainResult.Blocks))
	for i, block := range chainResult.Blocks {
		blocks[i] = block.WithSeal(block.HeaderNoCopy())
	}
	return m, blocks
}

func benchSenders(b *testing.B) []*ecdsa.PrivateKey {
	senders := make([]*ecdsa.PrivateKey, benchTxsPerBlock)
	for i := range senders {
		key, err := crypto.HexToECDSA(fmt.Sprintf("%064x", i+1))
		require.NoError(b, err)
		senders[i] = key
	}
	return senders
}

func gogcPercent() float64 {
	p := debug.SetGCPercent(100)
	debug.SetGCPercent(p)
	return float64(p)
}

func startWindowProfile(b *testing.B) func() {
	if *windowProfile == "" {
		return func() {}
	}
	name := strings.ReplaceAll(b.Name(), "/", "_")
	path := fmt.Sprintf("%s-%s-%d.prof", *windowProfile, name, windowProfileSeq.Add(1))
	f, err := os.Create(path)
	require.NoError(b, err)
	require.NoError(b, pprof.StartCPUProfile(f))
	b.Logf("window cpu profile: %s (b.N=%d)", path, b.N)
	return func() {
		pprof.StopCPUProfile()
		require.NoError(b, f.Close())
	}
}

// benchChainConfig is AllProtocolChanges, without Amsterdam unless bal is set.
// Without Amsterdam it is where mainnet is; under Amsterdam a transfer to an
// account that does not exist reverts and burns the whole gas limit, which would
// empty the cold arm.
func benchChainConfig(bal bool) *chain.Config {
	cfg := chain.AllProtocolChanges.Copy()
	if !bal {
		cfg.AmsterdamTime = nil
	}
	return cfg
}

func requireAllSucceeded(b *testing.B, chainResult *blockgen.ChainPack) {
	b.Helper()
	for blockIdx, receipts := range chainResult.Receipts {
		if len(receipts) != benchTxsPerBlock {
			b.Fatalf("block %d has %d receipts, want %d", blockIdx, len(receipts), benchTxsPerBlock)
		}
		for txIdx, receipt := range receipts {
			if receipt.Status != types.ReceiptStatusSuccessful {
				b.Fatalf("block %d txn %d reverted (gas used %d of %d): the workload is not doing what the arm claims",
					blockIdx, txIdx, receipt.GasUsed, params.TxGas)
			}
		}
	}
}

func benchAddress(space string, i uint64) common.Address {
	var a common.Address
	copy(a[:4], space)
	binary.BigEndian.PutUint64(a[12:], i+1)
	return a
}
