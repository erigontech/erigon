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

	mapset "github.com/deckarep/golang-set/v3"
	"github.com/holiman/uint256"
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
	"github.com/erigontech/erigon/execution/protocol/params"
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

// systemHistoryLength is the ring buffer length of the EIP-4788 and EIP-2935 system contracts.
const systemHistoryLength = 8191

// systemCallWrites returns the storage slots that child's system calls write: the timestamp and root slots of EIP-4788,
// and from Prague the block hash slot of EIP-2935. The EIP-2935 ring writes a slot again after systemHistoryLength
// blocks and the EIP-4788 ring after at least systemHistoryLength seconds, so these slots are usually cold when the
// block arrives.
func systemCallWrites(config *chain.Config, child *types.Header) types.BlockAccessList {
	slot := func(index uint64) types.SlotChanges {
		return types.SlotChanges{Slot: accounts.InternKey(uint256.NewInt(index).Bytes32())}
	}
	var writes types.BlockAccessList
	if config.IsCancun(child.Time) {
		index := child.Time % systemHistoryLength
		writes = append(writes, types.AccountChanges{
			Address:        params.BeaconRootsAddress.Value(),
			StorageChanges: []types.SlotChanges{slot(index), slot(index + systemHistoryLength)},
		})
	}
	if config.IsPrague(child.Time) {
		writes = append(writes, types.AccountChanges{
			Address:        params.HistoryStorageAddress.Value(),
			StorageChanges: []types.SlotChanges{slot((child.Number.Uint64() - 1) % systemHistoryLength)},
		})
	}
	return writes
}

// warmSystemCalls skips system contracts without code: a system call to an address without code reads no storage.
func (bra *BlockReadAheader) warmSystemCalls(ctx context.Context, db kv.TemporalRoDB, config *chain.Config, child *types.Header) error {
	calls := systemCallWrites(config, child)
	if len(calls) == 0 {
		return nil
	}
	var writes types.BlockAccessList
	err := db.ViewTemporal(ctx, func(tx kv.TemporalTx) error {
		reader := state.NewReaderV3(readAheadGetter(tx, bra.stateCache, false))
		for i := range calls {
			if err := ctx.Err(); err != nil {
				return err
			}
			data, err := reader.ReadAccountData(accounts.InternAddress(calls[i].Address))
			if err != nil {
				return err
			}
			if data != nil && !data.CodeHash.IsEmpty() {
				writes = append(writes, calls[i])
			}
		}
		return nil
	})
	if err != nil || len(writes) == 0 {
		return err
	}
	return bra.warmBAL(ctx, db, writes, nil, balCodeWarmupNone, len(writes))
}

type MempoolTransactions func(ctx context.Context, head common.Hash, height, gasBudget uint64, limit int, seen mapset.Set[[32]byte]) (types.Transactions, error)

type mempoolWarmupStats struct {
	accounts, slots                int
	branchPaths                    map[string]struct{}
	branchPathsWalked, branchReads uint64
}

type mempoolV3Paths struct {
	walked mapset.Set[string] // walked or reserved paths; the cap counts both
	retry  mapset.Set[string] // reserved paths that a failed worker did not walk
}

type mempoolWarmupGetter struct {
	execctxapi.StateGetter
	ctx     context.Context
	stats   *mempoolWarmupStats
	v3Paths *mempoolV3Paths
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
	if err == nil && g.v3Paths != nil && g.v3Paths.walked.Cardinality()+mempoolWarmupWorkers*(len(g.stats.branchPaths)+1) <= mempoolWarmupMaxBranchPaths {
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
	var systemCalls errgroup.Group
	if dbg.ReadAhead {
		systemCalls.Go(func() error { return bra.warmSystemCalls(kv.WithNonBlockingAcquire(ctx), db, config, child) })
	}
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
	lastErr = firstFailure(lastErr, systemCalls.Wait())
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

func newWarmupEVM(ctx context.Context, tx kv.TemporalTx, reader dbservices.CanonicalReader, config *chain.Config, engine rules.EngineReader, header *types.Header, ts *state.TransactionState) *vm.EVM {
	blockHash := func(number uint64) (common.Hash, error) {
		hash, _, err := reader.CanonicalHash(ctx, tx, number)
		return hash, err
	}
	blockCtx := protocol.NewEVMBlockContext(header, blockHash, engine, accounts.InternAddress(header.Coinbase), config)
	evm := vm.NewEVM(blockCtx, evmtypes.TxContext{}, ts, config, vm.Config{NoBAL: true})
	evm.SetPrecompileGasCap(mempoolWarmupPrecompileGas)
	return evm
}

func applyWarmupMessage(ctx context.Context, evm *vm.EVM, ts *state.TransactionState, msg *types.Message, gp *protocol.GasPool) error {
	evm.Reset(protocol.NewEVMTxContext(msg), ts)
	stop := context.AfterFunc(ctx, evm.Cancel)
	// No engine: its service-transaction check runs a system call that evm.Cancel cannot stop.
	_, applyErr := protocol.ApplyMessage(evm, msg, gp, true, false, nil)
	if !stop() {
		return ctx.Err()
	}
	if errors.Is(applyErr, protocol.ErrExecPanic) {
		return applyErr
	}
	return ts.StateReadError()
}

func (bra *BlockReadAheader) warmMempoolTxns(
	ctx context.Context, db kv.TemporalRoDB, reader dbservices.CanonicalReader,
	config *chain.Config, engine rules.EngineReader, child *types.Header, headHash common.Hash, txns types.Transactions, seen mapset.Set[[32]byte], v3Paths *mempoolV3Paths, total *mempoolWarmupStats,
) error {
	var next atomic.Int64
	var stats [mempoolWarmupWorkers]mempoolWarmupStats
	group, workerCtx := errgroup.WithContext(kv.WithNonBlockingAcquire(ctx))
	signer := types.MakeSigner(config, child.Number.Uint64(), child.Time)
	workers := len(txns)
	if v3Paths != nil && v3Paths.retry.Cardinality() != 0 {
		workers = max(workers, 1)
	}
	for worker := range min(mempoolWarmupWorkers, workers) {
		group.Go(func() (err error) {
			// running is the claim of the txn that has not finished; an error releases only it for the next round.
			var running common.Hash
			defer func() {
				if err != nil {
					seen.Remove(running)
					if v3Paths != nil && ctx.Err() == nil {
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
			}
			if v3Paths != nil {
				stats[worker].branchPaths = make(map[string]struct{})
			}
			ts := state.New(state.NewReaderV3(getter))
			defer ts.Close()
			ts.WithTxContext(child.Number.Uint64(), 0)
			evm := newWarmupEVM(workerCtx, tx, reader, config, engine, child, ts)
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
				ts.Reset()
				ts.SetNoConflictDetection()
				if txn.IsContractDeploy() {
					if err := ts.SetNonce(msg.From(), txn.GetNonce(), tracing.NonceChangeUnspecified); err != nil {
						return err
					}
				}
				gp.Reset(child.GasLimit, txn.GetBlobGas())
				if err := applyWarmupMessage(workerCtx, evm, ts, msg, gp); err != nil {
					return err
				}
			}
			running = common.Hash{}
			return walkMempoolV3Branches(workerCtx, tx, &stats[worker], v3Paths)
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
