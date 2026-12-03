package exec

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/state/execctx/execctxapi"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
)

// Runahead stub (alex/runahead_39_dbg): on a block without a BAL, run the block's large txs on the parent state with
// a reader that never waits for a storage miss. A miss reads as absent and goes to a pool of prefetch readers that
// fill the state cache, so the real run finds the slots the tx computes (mapping keys, call targets) already read.
var (
	archRunahead       = dbg.EnvBool("ARCH_RUNAHEAD", false)
	archRunaheadMinGas = uint64(dbg.EnvInt("ARCH_RUNAHEAD_MIN_GAS", 300_000))
	archRunaheadRuns   = dbg.EnvInt("ARCH_RUNAHEAD_RUNS", 1)
	archRunaheadLog    = dbg.EnvBool("ARCH_RUNAHEAD_LOG", false)
	archRunaheadIO     = dbg.EnvInt("ARCH_RUNAHEAD_IO", 32)
	// archRunaheadIdle stops a tx's run once a window of this length passes with no state read: compute has nothing to prefetch.
	archRunaheadIdle = time.Duration(dbg.EnvInt("ARCH_RUNAHEAD_IDLE_US", 200)) * time.Microsecond
)

// runaheadGetter answers a storage read from the state cache or as absent, and queues the missed key for the
// prefetch pool. Other domains read through: account and code reads steer control flow and are few.
type runaheadGetter struct {
	execctxapi.StateGetter
	ctx    context.Context
	misses chan<- []byte
	queued atomic.Int64 // state reads, the idle guard's progress
	missed atomic.Int64 // storage reads answered as absent
}

func (g *runaheadGetter) GetLatest(domain kv.Domain, key []byte, opts kv.GetLatestOptions) ([]byte, kv.Step, error) {
	if err := g.ctx.Err(); err != nil {
		return nil, 0, err
	}
	g.queued.Add(1)
	if domain != kv.StorageDomain {
		return g.StateGetter.GetLatest(domain, key, opts)
	}
	if cpg, ok := g.StateGetter.(*cachePopulatingGetter); ok {
		if v, _, ok := cpg.view.GetVisible(domain, key); ok {
			return v, 0, nil
		}
	}
	g.missed.Add(1)
	select {
	case g.misses <- common.Copy(key):
	default:
	}
	return nil, 0, nil
}

func (bra *BlockReadAheader) SetRunaheadConfig(config *chain.Config) { bra.runaheadConfig = config }

func (bra *BlockReadAheader) runahead(ctx context.Context, db kv.RoDB, header *types.Header, txns types.Transactions) error {
	config := bra.runaheadConfig
	if config == nil {
		return nil
	}
	var big []types.Transaction
	for _, txn := range txns {
		if txn.GetGasLimit() >= archRunaheadMinGas {
			big = append(big, txn)
		}
	}
	if len(big) == 0 {
		return nil
	}
	slices.SortStableFunc(big, func(a, b types.Transaction) int { return cmp.Compare(b.GetGasLimit(), a.GetGasLimit()) })

	start := time.Now()
	misses := make(chan []byte, 1<<16)
	g, gctx := errgroup.WithContext(ctx)
	var runs errgroup.Group
	var next, nRuns, nMisses atomic.Int64
	for range archRunaheadIO {
		g.Go(func() error {
			// The read tx opens on the first miss: a block with nothing to prefetch opens none.
			key, open := <-misses
			if !open {
				return nil
			}
			tx, err := db.BeginRo(gctx)
			if err != nil {
				return err
			}
			defer tx.Rollback()
			ttx, ok := tx.(kv.TemporalTx)
			if !ok {
				return errors.New("runahead requires a temporal read transaction")
			}
			getter := readAheadGetter(ttx, bra.stateCache, false)
			for ; open; key, open = <-misses {
				if gctx.Err() != nil {
					continue
				}
				nMisses.Add(1)
				if _, _, err := getter.GetLatest(kv.StorageDomain, key, kv.GetLatestOptions{}); err != nil {
					return err
				}
			}
			return nil
		})
	}
	signer := types.MakeSigner(config, header.Number.Uint64(), header.Time)
	for range min(archRunaheadRuns, len(big)) {
		runs.Go(func() error {
			tx, err := db.BeginRo(gctx)
			if err != nil {
				return err
			}
			defer tx.Rollback()
			ttx, ok := tx.(kv.TemporalTx)
			if !ok {
				return errors.New("runahead requires a temporal read transaction")
			}
			getter := &runaheadGetter{StateGetter: readAheadGetter(ttx, bra.stateCache, true), ctx: gctx, misses: misses}
			ibs := state.New(state.NewReaderV3(getter))
			defer ibs.Close()
			ibs.SetTxContext(header.Number.Uint64(), 0)
			noHash := func(uint64) (common.Hash, error) { return common.Hash{}, nil }
			evm := vm.NewEVM(protocol.NewEVMBlockContext(header, noHash, nil, accounts.InternAddress(header.Coinbase), config),
				evmtypes.TxContext{}, ibs, config, vm.Config{NoBAL: true})
			gp := protocol.NewGasPool(0, 0)
			for i := int(next.Add(1) - 1); i < len(big); i = int(next.Add(1) - 1) {
				if gctx.Err() != nil {
					return nil
				}
				txn := big[i]
				msg, err := txn.AsMessage(*signer, header.BaseFee, evm.ChainRules())
				if err != nil || msg.FrameTransaction() != nil {
					continue
				}
				msg.SetCheckNonce(false)
				ibs.Reset()
				ibs.SetNoConflictDetection()
				gp.Reset(header.GasLimit, txn.GetBlobGas())
				evm.Reset(protocol.NewEVMTxContext(msg), ibs)
				stop := context.AfterFunc(gctx, evm.Cancel)
				last := getter.queued.Load()
				reads0, missed0, begin := last, getter.missed.Load(), time.Since(start)
				var done atomic.Bool
				var idle *time.Timer
				idle = time.AfterFunc(archRunaheadIdle, func() {
					if done.Load() {
						return
					}
					if now := getter.queued.Load(); now != last {
						last = now
						idle.Reset(archRunaheadIdle)
						return
					}
					evm.Cancel()
				})
				res, applyErr := protocol.ApplyMessage(evm, msg, gp, true, true, nil)
				done.Store(true)
				idle.Stop()
				stop()
				if errors.Is(applyErr, protocol.ErrExecPanic) {
					return applyErr
				}
				nRuns.Add(1)
				if archRunaheadLog {
					var used uint64
					var reverted bool
					var execErr error
					if res != nil {
						used, reverted, execErr = res.ReceiptGasUsed, res.Reverted, res.Err
					}
					log.Info("[runahead] tx", "num", header.Number.Uint64(), "to", txn.GetTo(), "limit", txn.GetGasLimit(), "used", used, "reverted", reverted,
						"execErr", execErr, "applyErr", applyErr, "cancelled", evm.Cancelled(), "reads", getter.queued.Load()-reads0,
						"missed", getter.missed.Load()-missed0, "begin", begin, "end", time.Since(start))
				}
			}
			return nil
		})
	}
	err := runs.Wait()
	close(misses)
	if perr := g.Wait(); err == nil {
		err = perr
	}
	if archRunaheadLog {
		log.Info("[runahead] block", "num", header.Number.Uint64(), "txs", len(big), "runs", nRuns.Load(), "prefetched", nMisses.Load(), "took", time.Since(start), "err", err)
	}
	log.Debug("[runahead] block", "num", header.Number.Uint64(), "txs", len(big), "runs", nRuns.Load(), "misses", nMisses.Load(), "err", err)
	return err
}
