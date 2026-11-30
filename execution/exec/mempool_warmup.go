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

package exec

import (
	"cmp"
	"context"
	"errors"
	"math"
	"sync/atomic"
	"time"

	mapset "github.com/deckarep/golang-set/v2"
	"golang.org/x/sync/errgroup"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/db/state/execctx/execctxapi"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/commitment"
	commitmentv3 "github.com/erigontech/erigon/execution/commitment/v3"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
)

const (
	mempoolWarmupWorkers  = 4
	mempoolWarmupInterval = 250 * time.Millisecond
	mempoolWarmupMaxTxs   = 20_000
)

// mempoolWarmupTxGas bounds each transaction: evm.Cancel cannot stop a running precompile, and its gas bounds its time.
var mempoolWarmupTxGas uint64 = 500_000

// mempoolWarmupMaxBranchPaths bounds the account and storage paths a pass walks in the v3 trie, since pending transactions choose them.
// Each worker may queue only its share of the budget that is left.
const mempoolWarmupMaxBranchPaths = 50_000

var errMempoolWarmupHeadChanged = errors.New("mempool warmup head changed")

type MempoolTransactions func(ctx context.Context, head common.Hash, height, gasBudget uint64, limit int, seen mapset.Set[[32]byte]) (types.Transactions, error)

type mempoolWarmupStats struct {
	accounts, slots                int
	branchPaths                    map[string]struct{}
	branchPathsWalked, branchReads uint64
}

type mempoolWarmupGetter struct {
	execctxapi.StateGetter
	ctx          context.Context
	stats        *mempoolWarmupStats
	seenBranches mapset.Set[string]
}

func (g *mempoolWarmupGetter) GetLatest(domain kv.Domain, key []byte, opts kv.GetLatestOptions) ([]byte, kv.Step, error) {
	if err := g.ctx.Err(); err != nil {
		return nil, 0, err
	}
	switch domain {
	case kv.AccountsDomain:
		g.stats.accounts++
	case kv.StorageDomain:
		g.stats.slots++
	default:
		return g.StateGetter.GetLatest(domain, key, opts)
	}
	value, step, err := g.StateGetter.GetLatest(domain, key, opts)
	if err == nil && g.seenBranches != nil && g.seenBranches.Cardinality()+mempoolWarmupWorkers*(len(g.stats.branchPaths)+1) <= mempoolWarmupMaxBranchPaths {
		plainKey := string(key)
		if !g.seenBranches.Contains(plainKey) {
			g.stats.branchPaths[plainKey] = struct{}{}
		}
	}
	return value, step, err
}

func (bra *BlockReadAheader) WarmMempool(
	ctx context.Context, db kv.TemporalRoDB, reader dbservices.CanonicalReader,
	config *chain.Config, engine rules.EngineReader, child *types.Header, provide MempoolTransactions, logger log.Logger,
) {
	start := time.Now()
	headHash, height := child.ParentHash, child.Number.Uint64()-1
	gasBudget := 2 * min(child.GasLimit, math.MaxUint64/2)
	ticker := time.NewTicker(mempoolWarmupInterval)
	defer ticker.Stop()
	seen := mapset.NewSet[[32]byte]()
	var seenBranches mapset.Set[string]
	if execctx.PickTrieVariant() == commitment.VariantCommitmentV3 {
		seenBranches = mapset.NewSet[string]()
	}
	var stats mempoolWarmupStats
	var rounds int
	var lastErr error
	for ctx.Err() == nil {
		remaining := mempoolWarmupMaxTxs - seen.Cardinality()
		rounds++
		txns, err := provide(ctx, headHash, height, gasBudget, remaining, seen)
		if err == nil {
			err = bra.warmMempoolTxns(ctx, db, reader, config, engine, child, headHash, txns[:min(remaining, len(txns))], seen, seenBranches, &stats)
		}
		if err != nil {
			lastErr = err
		}
		if errors.Is(err, errMempoolWarmupHeadChanged) || seen.Cardinality() == mempoolWarmupMaxTxs {
			break
		}
		select {
		case <-ctx.Done():
		case <-ticker.C:
		}
	}
	logger.Debug("[mempool warmup] pass", "head", headHash, "rounds", rounds, "txs", seen.Cardinality(),
		"accounts", stats.accounts, "slots", stats.slots, "branchPathsWalked", stats.branchPathsWalked, "branchReads", stats.branchReads,
		"elapsed", time.Since(start), "cancelled", ctx.Err() != nil, "err", lastErr)
}

func checkMempoolWarmupHead(tx kv.TemporalTx, hash common.Hash, height uint64) error {
	head, err := tx.GetOne(kv.HeadBlockKey, []byte(kv.HeadBlockKey))
	if err != nil {
		return err
	}
	if common.BytesToHash(head) != hash {
		return errMempoolWarmupHeadChanged
	}
	progress, err := stages.GetStageProgress(tx, stages.Execution)
	if err != nil {
		return err
	}
	if progress != height {
		return errMempoolWarmupHeadChanged
	}
	return nil
}

func (bra *BlockReadAheader) warmMempoolTxns(
	ctx context.Context, db kv.TemporalRoDB, reader dbservices.CanonicalReader,
	config *chain.Config, engine rules.EngineReader, child *types.Header, headHash common.Hash, txns types.Transactions, seen mapset.Set[[32]byte], seenBranches mapset.Set[string], total *mempoolWarmupStats,
) error {
	var next atomic.Int64
	var stats [mempoolWarmupWorkers]mempoolWarmupStats
	group, workerCtx := errgroup.WithContext(kv.WithNonBlockingAcquire(ctx))
	signer := types.MakeSigner(config, child.Number.Uint64(), child.Time)
	for worker := range min(mempoolWarmupWorkers, len(txns)) {
		group.Go(func() (err error) {
			// running is the claim of the txn that has not finished; an error releases only it for the next round.
			var running common.Hash
			defer func() {
				if err != nil {
					seen.Remove(running)
				}
			}()
			tx, err := db.BeginTemporalRo(workerCtx)
			if err != nil {
				if errors.Is(err, kv.ErrReadTxLimitExceeded) {
					return nil
				}
				return err
			}
			defer tx.Rollback()
			if err := checkMempoolWarmupHead(tx, headHash, child.Number.Uint64()-1); err != nil {
				return err
			}
			getter := &mempoolWarmupGetter{
				StateGetter: readAheadGetter(tx, bra.stateCache, true), ctx: workerCtx, stats: &stats[worker], seenBranches: seenBranches,
			}
			if seenBranches != nil {
				stats[worker].branchPaths = make(map[string]struct{})
			}
			ibs := state.New(state.NewReaderV3(getter))
			defer ibs.Close()
			ibs.SetTxContext(child.Number.Uint64(), 0)
			blockHash := func(number uint64) (common.Hash, error) {
				hash, _, err := reader.CanonicalHash(workerCtx, tx, number)
				return hash, err
			}
			blockCtx := protocol.NewEVMBlockContext(child, blockHash, engine, accounts.InternAddress(child.Coinbase), config)
			evm := vm.NewEVM(blockCtx, evmtypes.TxContext{}, ibs, config, vm.Config{NoBAL: true})
			gp := protocol.NewGasPool(0, 0)

			for i := int(next.Add(1) - 1); i < len(txns); i = int(next.Add(1) - 1) {
				running = common.Hash{}
				if err := workerCtx.Err(); err != nil {
					return err
				}
				txn := txns[i]
				hash := txn.Hash()
				if !seen.Add(hash) {
					continue
				}
				running = hash
				msg, err := txn.AsMessage(*signer, child.BaseFee, evm.ChainRules())
				if err != nil {
					continue
				}
				msg.SetCheckNonce(false)
				// A frame runs on its own frame limits, which ChangeGas does not cap.
				if msg.FrameTransaction() != nil && txn.GetGasLimit() > mempoolWarmupTxGas {
					continue
				}
				if msg.Gas() > mempoolWarmupTxGas {
					msg.ChangeGas(0, mempoolWarmupTxGas)
				}
				ibs.Reset()
				ibs.SetNoConflictDetection()
				if txn.IsContractDeploy() {
					if err := ibs.SetNonce(msg.From(), txn.GetNonce(), tracing.NonceChangeUnspecified); err != nil {
						return err
					}
				}
				gp.Reset(child.GasLimit, txn.GetBlobGas())
				evm.Reset(protocol.NewEVMTxContext(msg), ibs)
				stop := context.AfterFunc(workerCtx, evm.Cancel)
				// No engine: its service-transaction check runs a system call that evm.Cancel cannot stop.
				_, applyErr := protocol.ApplyMessage(evm, msg, gp, true, false, nil)
				if !stop() {
					return workerCtx.Err()
				}
				if errors.Is(applyErr, protocol.ErrExecPanic) {
					return applyErr
				}
				if err := ibs.StateReadError(); err != nil {
					return err
				}
			}
			return walkMempoolV3Branches(workerCtx, tx, &stats[worker], seenBranches)
		})
	}
	err := group.Wait()
	for _, worker := range stats {
		total.accounts += worker.accounts
		total.slots += worker.slots
		total.branchPathsWalked += worker.branchPathsWalked
		total.branchReads += worker.branchReads
	}
	return err
}

func walkMempoolV3Branches(ctx context.Context, tx kv.TemporalTx, stats *mempoolWarmupStats, walked mapset.Set[string]) error {
	var readErr error
	read := func(key []byte) []byte {
		if ctx.Err() != nil {
			return nil
		}
		stats.branchReads++
		data, _, err := tx.GetLatest(kv.CommitmentDomain, key, kv.GetLatestOptions{})
		if err != nil {
			readErr = err
			return nil
		}
		return data
	}
	for plainKey := range stats.branchPaths {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !walked.Add(plainKey) {
			continue
		}
		key := []byte(plainKey)
		account := crypto.Keccak256Hash(key[:length.Addr])
		var slotHash []byte
		if len(key) > length.Addr {
			slot := crypto.Keccak256Hash(key[length.Addr:])
			slotHash = slot[:]
		}
		commitmentv3.PrefetchPath(read, account[:], slotHash)
		if err := cmp.Or(readErr, ctx.Err()); err != nil {
			walked.Remove(plainKey)
			return err
		}
		stats.branchPathsWalked++
	}
	return nil
}
