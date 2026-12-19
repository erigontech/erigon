package exec

import (
	"context"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/cache"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
)

var (
	PreExecAhead   = dbg.EnvInt("EXEC0_PREEXEC", 0) // blocks ahead of the executing block; 0 = off
	PreExecWorkers = dbg.EnvInt("EXEC0_PREEXEC_WORKERS", 8)
	StartupRA      = dbg.EnvBool("EXEC0_RA", false)
)

// StartPreExec executes the transactions of the blocks after the one the executor reads, on committed state and
// without writes, so their reads fill the page cache and sc. Send the block number the executor starts.
func StartPreExec(ctx context.Context, db kv.TemporalRoDB, reader dbservices.FullBlockReader, config *chain.Config,
	engine rules.EngineReader, sc *cache.StateCache, logger log.Logger) (chan<- uint64, func()) {
	ch := make(chan uint64, 64)
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	var blocks, txs atomic.Uint64
	start := time.Now()
	go func() {
		defer close(done)
		var latest, warmed uint64
		for {
			select {
			case <-ctx.Done():
				return
			case bn, ok := <-ch:
				if !ok {
					return
				}
				latest = max(latest, bn)
			}
		drain:
			for {
				select {
				case bn, ok := <-ch:
					if !ok {
						return
					}
					latest = max(latest, bn)
				default:
					break drain
				}
			}
			for b := max(warmed, latest) + 1; b <= latest+uint64(PreExecAhead); b++ {
				if ctx.Err() != nil {
					return
				}
				n, err := preExecBlock(ctx, db, reader, config, engine, sc, b)
				if err != nil {
					logger.Debug("[exec0 preexec]", "block", b, "err", err)
				}
				warmed = b
				blocks.Add(1)
				txs.Add(uint64(n))
			}
		}
	}()
	return ch, func() {
		cancel()
		<-done
		logger.Info("[exec0 preexec] done", "blocks", blocks.Load(), "txs", txs.Load(), "elapsed", time.Since(start))
	}
}

func preExecBlock(ctx context.Context, db kv.TemporalRoDB, reader dbservices.FullBlockReader, config *chain.Config,
	engine rules.EngineReader, sc *cache.StateCache, blockNum uint64) (int, error) {
	tx, err := db.BeginTemporalRo(ctx)
	if err != nil {
		return 0, err
	}
	block, err := reader.BlockByNumber(ctx, tx, blockNum)
	tx.Rollback()
	if err != nil || block == nil {
		return 0, err
	}
	header := block.HeaderNoCopy()
	txns := block.Transactions()
	signer := types.MakeSigner(config, blockNum, header.Time)
	var next atomic.Int64
	g, gctx := errgroup.WithContext(kv.WithNonBlockingAcquire(ctx))
	for range min(PreExecWorkers, len(txns)) {
		g.Go(func() error {
			tx, err := db.BeginTemporalRo(gctx)
			if err != nil {
				return nil
			}
			defer tx.Rollback()
			ts := state.New(state.NewReaderV3(readAheadGetter(tx, sc, true)))
			defer ts.Close()
			ts.WithTxContext(blockNum, 0)
			blockHash := func(number uint64) (common.Hash, error) {
				hash, _, err := reader.CanonicalHash(gctx, tx, number)
				return hash, err
			}
			blockCtx := protocol.NewEVMBlockContext(header, blockHash, engine, accounts.InternAddress(header.Coinbase), config)
			evm := vm.NewEVM(blockCtx, evmtypes.TxContext{}, ts, config, vm.Config{NoBAL: true})
			evm.SetPrecompileGasCap(mempoolWarmupPrecompileGas)
			gp := protocol.NewGasPool(0, 0)
			for i := int(next.Add(1) - 1); i < len(txns); i = int(next.Add(1) - 1) {
				if err := gctx.Err(); err != nil {
					return err
				}
				txn := txns[i]
				msg, err := txn.AsMessage(*signer, header.BaseFee, evm.ChainRules())
				if err != nil {
					continue
				}
				msg.SetCheckNonce(false)
				ts.Reset()
				ts.SetNoConflictDetection()
				gp.Reset(header.GasLimit, txn.GetBlobGas())
				evm.Reset(protocol.NewEVMTxContext(msg), ts)
				_, _ = protocol.ApplyMessage(evm, msg, gp, true, false, nil)
			}
			return nil
		})
	}
	return len(txns), g.Wait()
}
