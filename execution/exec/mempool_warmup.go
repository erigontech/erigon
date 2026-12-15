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
	"maps"
	"math"
	"slices"
	"sync/atomic"
	"time"

	mapset "github.com/deckarep/golang-set/v2"
	"golang.org/x/sync/errgroup"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/dbg"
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

	mempoolWarmupPrecompileGas = 300_000
)

// mempoolWarmupMaxBranchPaths bounds the account and storage paths a pass walks in the v3 trie, since pending transactions choose them.
// Each worker may queue only its share of the budget that is left.
const mempoolWarmupMaxBranchPaths = 50_000

var errMempoolWarmupHeadChanged = errors.New("mempool warmup head changed")

type MempoolTransactions func(ctx context.Context, head common.Hash, height, gasBudget uint64, limit int, seen mapset.Set[[32]byte]) (types.Transactions, error)

type mempoolNonce struct {
	sender accounts.Address
	nonce  uint64
}

type mempoolWarmupStats struct {
	senders                        map[accounts.Address]struct{}
	prior                          map[mempoolNonce]struct{}
	ran                            []mempoolNonce
	chains, chainedTxs, orphanSucc int
	accounts, slots                int
	branchPaths                    map[string]struct{}
	branchPathsWalked, branchReads uint64
}

func hasKeyedNonce(txn types.Transaction) bool {
	frame, ok := txn.Unwrap().(*types.FrameTransaction)
	return ok && !frame.UsesLegacyNonce()
}

func (s *mempoolWarmupStats) record(sender accounts.Address, txn types.Transaction, count int, prior map[mempoolNonce]struct{}) {
	if s.senders == nil {
		s.senders = make(map[accounts.Address]struct{})
	}
	s.senders[sender] = struct{}{}
	if hasKeyedNonce(txn) {
		return
	}
	key := mempoolNonce{sender, txn.GetNonce()}
	s.ran = append(s.ran, key)
	if key.nonce > 0 {
		if _, ok := prior[mempoolNonce{key.sender, key.nonce - 1}]; ok {
			s.orphanSucc++
		}
	}
	if count == 2 {
		s.chains++
		s.chainedTxs += 2
	} else if count > 2 {
		s.chainedTxs++
	}
}

type mempoolV3Paths struct {
	walked mapset.Set[string] // walked or reserved paths; the cap counts both
	retry  mapset.Set[string] // reserved paths that a failed worker did not walk
}

type mempoolWarmupGetter struct {
	execctxapi.StateGetter
	ctx           context.Context
	stats         *mempoolWarmupStats
	v3Paths       *mempoolV3Paths
	branchWorkers int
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
	if err == nil && g.v3Paths != nil && g.v3Paths.walked.Cardinality()+g.branchWorkers*(len(g.stats.branchPaths)+1) <= mempoolWarmupMaxBranchPaths {
		plainKey := string(key)
		if !g.v3Paths.walked.Contains(plainKey) {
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
	var v3Paths *mempoolV3Paths
	if execctx.PickTrieVariant() == commitment.VariantCommitmentV3 {
		v3Paths = &mempoolV3Paths{walked: mapset.NewSet[string](), retry: mapset.NewSet[string]()}
	}
	var stats mempoolWarmupStats
	var rounds int
	var lastErr error
	for ctx.Err() == nil {
		remaining := mempoolWarmupMaxTxs - seen.Cardinality()
		rounds++
		txns, err := provide(ctx, headHash, height, gasBudget, remaining, seen)
		if err == nil {
			err = bra.warmMempoolTxns(ctx, db, reader, config, engine, child, headHash, txns[:min(remaining, len(txns))], seen, v3Paths, &stats)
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
		"senders", len(stats.senders), "chains", stats.chains, "chainedTxs", stats.chainedTxs, "orphanSucc", stats.orphanSucc,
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

func groupMempoolTxns(ctx context.Context, txns types.Transactions, signer *types.Signer) ([]types.Transactions, error) {
	if !dbg.MempoolWarmupSenderChains {
		return slices.Collect(slices.Chunk(txns, 1)), nil
	}
	groups := make([]types.Transactions, 0, len(txns))
	bySender := make(map[accounts.Address]int)
	for i, txn := range txns {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		sender, err := txn.Sender(*signer)
		if err != nil || hasKeyedNonce(txn) {
			groups = append(groups, txns[i:i+1:i+1])
			continue
		}
		if idx, ok := bySender[sender]; ok {
			groups[idx] = append(groups[idx], txn)
			continue
		}
		bySender[sender] = len(groups)
		groups = append(groups, txns[i:i+1:i+1])
	}
	return groups, nil
}

func advanceMempoolState(ts *state.TransactionState, rules *chain.Rules, accepted bool) error {
	if accepted {
		writes, err := ts.FinalizedWrites(rules)
		if err != nil {
			return err
		}
		ts.FlushWritesToVersionMap(writes)
	} else {
		ts.PublishOrigins()
	}
	ts.ResetLogs()
	ts.EndTransaction()
	ts.ResetCallIO()
	return nil
}

func (bra *BlockReadAheader) warmMempoolTxns(
	ctx context.Context, db kv.TemporalRoDB, reader dbservices.CanonicalReader,
	config *chain.Config, engine rules.EngineReader, child *types.Header, headHash common.Hash, txns types.Transactions, seen mapset.Set[[32]byte], v3Paths *mempoolV3Paths, total *mempoolWarmupStats,
) error {
	var next atomic.Int64
	var stats [mempoolWarmupWorkers]mempoolWarmupStats
	signer := types.MakeSigner(config, child.Number.Uint64(), child.Time)
	groups, err := groupMempoolTxns(ctx, txns, signer)
	if err != nil {
		return err
	}
	group, workerCtx := errgroup.WithContext(kv.WithNonBlockingAcquire(ctx))
	workers := min(mempoolWarmupWorkers, len(groups))
	if v3Paths != nil && v3Paths.retry.Cardinality() != 0 {
		workers = max(workers, 1)
	}
	branchWorkers := mempoolWarmupWorkers
	if dbg.MempoolWarmupSenderChains {
		branchWorkers = workers
	}
	for worker := range workers {
		group.Go(func() (err error) {
			// running is the claim of the txn that has not finished; an error releases only it for the next round.
			var running common.Hash
			defer func() {
				if err != nil {
					seen.Remove(running)
					if v3Paths != nil {
						for plainKey := range stats[worker].branchPaths {
							if v3Paths.walked.Add(plainKey) {
								v3Paths.retry.Add(plainKey)
							}
						}
					}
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
				StateGetter: readAheadGetter(tx, bra.stateCache, true), ctx: workerCtx, stats: &stats[worker], v3Paths: v3Paths,
				branchWorkers: branchWorkers,
			}
			if v3Paths != nil {
				stats[worker].branchPaths = make(map[string]struct{})
			}
			ts := state.New(state.NewReaderV3(getter))
			defer ts.Close()
			blockHash := func(number uint64) (common.Hash, error) {
				hash, _, err := reader.CanonicalHash(workerCtx, tx, number)
				return hash, err
			}
			blockCtx := protocol.NewEVMBlockContext(child, blockHash, engine, accounts.InternAddress(child.Coinbase), config)
			evm := vm.NewEVM(blockCtx, evmtypes.TxContext{}, ts, config, vm.Config{NoBAL: true})
			evm.SetPrecompileGasCap(mempoolWarmupPrecompileGas)
			gp := protocol.NewGasPool(0, 0)

			for i := int(next.Add(1) - 1); i < len(groups); i = int(next.Add(1) - 1) {
				batch := groups[i]
				if len(batch) > 1 {
					slices.SortStableFunc(batch, func(a, b types.Transaction) int {
						return cmp.Compare(a.GetNonce(), b.GetNonce())
					})
				}
				executed := 0
				for idx, txn := range batch {
					running = common.Hash{}
					if err := workerCtx.Err(); err != nil {
						return err
					}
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
					if executed == 0 {
						ts.Reset()
						if len(batch) == 1 {
							ts.SetNoConflictDetection()
						}
					}
					ts.WithTxContext(child.Number.Uint64(), executed)
					if txn.IsContractDeploy() {
						if err := ts.SetNonce(msg.From(), txn.GetNonce(), tracing.NonceChangeUnspecified); err != nil {
							return err
						}
					}
					gp.Reset(child.GasLimit, txn.GetBlobGas())
					evm.Reset(protocol.NewEVMTxContext(msg), ts)
					stop := context.AfterFunc(workerCtx, evm.Cancel)
					// No engine: its service-transaction check runs a system call that evm.Cancel cannot stop.
					_, applyErr := protocol.ApplyMessage(evm, msg, gp, true, false, nil)
					if !stop() {
						return workerCtx.Err()
					}
					if errors.Is(applyErr, protocol.ErrExecPanic) {
						return applyErr
					}
					if err := ts.StateReadError(); err != nil {
						return err
					}
					executed++
					if idx+1 < len(batch) {
						if err := advanceMempoolState(ts, evm.ChainRules(), applyErr == nil); err != nil {
							return err
						}
					}
					stats[worker].record(msg.From(), txn, executed, total.prior)
				}
			}
			running = common.Hash{}
			return walkMempoolV3Branches(workerCtx, tx, &stats[worker], v3Paths)
		})
	}
	err = group.Wait()
	if total.prior == nil {
		total.prior = make(map[mempoolNonce]struct{})
		total.senders = make(map[accounts.Address]struct{})
	}
	for _, worker := range stats {
		maps.Copy(total.senders, worker.senders)
		for _, key := range worker.ran {
			total.prior[key] = struct{}{}
		}
		total.chains += worker.chains
		total.chainedTxs += worker.chainedTxs
		total.orphanSucc += worker.orphanSucc
		total.accounts += worker.accounts
		total.slots += worker.slots
		total.branchPathsWalked += worker.branchPathsWalked
		total.branchReads += worker.branchReads
	}
	return err
}

func walkMempoolV3Branches(ctx context.Context, tx kv.TemporalTx, stats *mempoolWarmupStats, paths *mempoolV3Paths) error {
	if paths == nil {
		return nil
	}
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
	walk := func(plainKey string) error {
		key := []byte(plainKey)
		account := crypto.Keccak256Hash(key[:length.Addr])
		var slotHash []byte
		if len(key) > length.Addr {
			slot := crypto.Keccak256Hash(key[length.Addr:])
			slotHash = slot[:]
		}
		commitmentv3.PrefetchPath(read, account[:], slotHash)
		if err := cmp.Or(readErr, ctx.Err()); err != nil {
			paths.retry.Add(plainKey)
			return err
		}
		stats.branchPathsWalked++
		return nil
	}
	for plainKey, ok := paths.retry.Pop(); ok; plainKey, ok = paths.retry.Pop() {
		if err := walk(plainKey); err != nil {
			return err
		}
	}
	for plainKey := range stats.branchPaths {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !paths.walked.Add(plainKey) {
			continue
		}
		if err := walk(plainKey); err != nil {
			return err
		}
	}
	return nil
}
