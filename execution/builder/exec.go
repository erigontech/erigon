// Copyright 2024 The Erigon Authors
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

package builder

import (
	context0 "context"
	"fmt"
	"sync/atomic"
	"time"

	mapset "github.com/deckarep/golang-set/v3"
	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/db/state/execctx/execctxapi"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/metrics"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/stagedsync"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/txnprovider"
)

const txnBatchSize = 50

type BuilderExecCfg struct {
	builderState           BuilderState
	notifier               stagedsync.ChainEventNotifier
	chainConfig            *chain.Config
	engine                 rules.Engine
	blockReader            dbservices.FullBlockReader
	vmConfig               *vm.Config
	interrupt              *atomic.Bool
	payloadId              uint64
	txnProvider            txnprovider.TxnProvider
	requireAllTransactions bool
}

func StageBuilderExecCfg(
	builderState BuilderState,
	notifier stagedsync.ChainEventNotifier,
	chainConfig *chain.Config,
	engine rules.Engine,
	vmConfig *vm.Config,
	interrupt *atomic.Bool,
	payloadId uint64,
	txnProvider txnprovider.TxnProvider,
	requireAllTransactions bool,
	blockReader dbservices.FullBlockReader,
) BuilderExecCfg {
	return BuilderExecCfg{
		builderState:           builderState,
		notifier:               notifier,
		chainConfig:            chainConfig,
		engine:                 engine,
		blockReader:            blockReader,
		vmConfig:               vmConfig,
		interrupt:              interrupt,
		payloadId:              payloadId,
		txnProvider:            txnProvider,
		requireAllTransactions: requireAllTransactions,
	}
}

// execBlock assembles a block using versioned state. The assembler records a
// write set for initialization, each included transaction and finalization.
// Later phases see earlier writes through the version map.
//
// State changes flow through a single execution path:
//  1. TransactionState executes transactions using a NoopWriter / in-memory buffer (no per-tx writes to sd)
//  2. the builder applies the assembler's per-phase write sets to sd
//  3. ComputeCommitment(sd) produces the state root
//  4. sd writes are discarded when Builder.Build returns (tx is read-only, sd is never flushed)
//
// TODO:
// - resubmitAdjustCh - variable is not implemented
func execBlock(ctx context0.Context, sd *execctx.SharedDomains, tx kv.TemporalTx, executionAt uint64, cfg BuilderExecCfg, execCfg stagedsync.ExecuteBlockCfg, logger log.Logger) (err error) {
	const logPrefix = "BuilderExec"

	// Copy vmConfig to avoid mutating the shared struct across concurrent Build calls.
	vmConfig := *cfg.vmConfig
	vmConfig.NoReceipts = false
	cfg.vmConfig = &vmConfig
	current := cfg.builderState.BuiltBlock

	txNum, _, err := sd.SeekCommitment(ctx, tx)
	if err != nil {
		return err
	}
	sd.SetTxNum(txNum)

	stateReader := state.NewReaderV3(sd.AsStateGetter(tx, execctxapi.StateGetterOptions{}))

	ts := state.New(stateReader).WithTxContext(current.Header.Number.Uint64(), -1)
	defer ts.Close()

	current.PayloadId = cfg.payloadId
	retries := make(nonceRetries)
	ba := exec.NewBlockAssembler(exec.AssemblerCfg{
		ChainConfig:            cfg.chainConfig,
		Engine:                 cfg.engine,
		BlockReader:            cfg.blockReader,
		RequireAllTransactions: cfg.requireAllTransactions,
		OnNonceTooHigh:         retries.add,
	}, current)

	execCfg = execCfg.WithAuthor(accounts.InternAddress(cfg.builderState.BuilderConfig.Etherbase))

	getHeader := func(hash common.Hash, number uint64) (*types.Header, error) {
		if execCfg.BlockReader() == nil {
			return rawdb.ReadHeader(tx, hash, number), nil
		}
		return execCfg.BlockReader().Header(ctx, tx, hash, number)
	}

	if err := ba.Initialize(ts, tx, logger); err != nil {
		return err
	}

	coinbase := accounts.InternAddress(cfg.builderState.BuilderConfig.Etherbase)

	yielded := mapset.NewSet[[32]byte]()
	// Filtering must see accepted writes without adding reads to the BAL.
	acceptedState := func() *state.VersionMapView {
		return ts.VersionMap().ViewAtTxIndex(len(ba.Txns), stateReader)
	}

	interrupt := cfg.interrupt
	filtration := &filtrationStats{}
	signals := stopSignalsOf(ctx)
	// The provider's wait limit also bounds polling. A batch already fetched
	// still gets its chance to execute.
	// The first fetch always runs: a build that starts late must not return an
	// empty block while the provider has transactions ready.
	direct := signals.parentBlockWaitStopped == nil && interrupt != nil && !cfg.requireAllTransactions
	if !cfg.requireAllTransactions && common.Stopped(signals.parentBlockWaitStopped) != nil {
		// A late build may execute only as long as one that started on time.
		ba.StartInterruptGrace(signals.stoppedAt.Add(parentBlockWaitGrace))
	}
	var pollStart time.Time
	for first := true; first || cfg.requireAllTransactions || common.Stopped(signals.parentBlockWaitStopped) == nil; first = false {
		// A direct build only has a flag. Once set, keep the start time of
		// the interrupted fetch, even if the entire batch was filtered out.
		if direct {
			if pollStart.IsZero() || !interrupt.Load() {
				pollStart = time.Now()
			} else if time.Since(pollStart) >= parentBlockWaitGrace {
				break
			}
		}
		txns, provided, err := getNextTransactions(ctx, cfg, ba.CumulativeGasUsed(), txnBatchSize, executionAt, yielded, retries, acceptedState(), logger, filtration)
		if err != nil {
			return err
		}

		if len(txns) > 0 {
			rejectedGasBefore := ba.BALRejectedGas()
			logs, stop, err := ba.AddTransactions(ctx, getHeader, txns, coinbase, cfg.vmConfig, ts, interrupt, logPrefix, logger)
			if err != nil {
				return err
			}
			NotifyPendingLogs(logPrefix, cfg.notifier, logs, logger)
			if stop {
				break
			}
			released, err := retries.releaseReady(yielded, acceptedState())
			if err != nil {
				return err
			}
			// The pool deducts gas and block space before execution. A BAL rejection
			// can free room for another transaction even after a short batch.
			if released || ba.BALRejectedGas() != rejectedGasBefore {
				continue
			}
		}

		// Filtering can shrink a full batch even when the provider has more transactions.
		if provided >= txnBatchSize {
			continue
		}
		if cfg.requireAllTransactions || interrupt == nil || interrupt.Load() {
			break
		}
		select {
		case <-time.After(50 * time.Millisecond):
		case <-signals.stopped:
		}
	}
	logger.Info("Block txn filtration", append([]any{"block", current.Header.Number.Uint64()}, filtration.logArgs()...)...)

	metrics.UpdateBlockProducerProductionDelay(current.ParentHeaderTime, current.Header.Number.Uint64(), logger)

	logger.Debug("SpawnBuilderExecStage", "block", current.Header.Number, "txn", ba.Txns.Len(), "payload", cfg.payloadId)
	if ba.Uncles == nil {
		ba.Uncles = []*types.Header{}
	}
	if ba.Txns == nil {
		ba.Txns = []types.Transaction{}
	}
	if ba.Receipts == nil {
		ba.Receipts = types.Receipts{}
	}

	block, err := ba.AssembleBlock(ts, tx, logger)
	if err != nil {
		return err
	}

	blockHeight := block.NumberU64()

	// If SELFDESTRUCT or EIP-161 removes an account, ApplyWrites must clear
	// its storage before applying later writes to the same address.
	for _, ws := range ba.WriteSets() {
		if ws == nil || ws.IsEmpty() {
			continue
		}
		if err := state.ApplyWrites(ws, sd, tx, blockHeight, txNum, false); err != nil {
			return fmt.Errorf("apply versioned block writes: %w", err)
		}
	}

	rh, err := sd.ComputeCommitment(ctx, tx, false, blockHeight, txNum, logPrefix, nil)
	if err != nil {
		return fmt.Errorf("compute commitment failed: %w", err)
	}
	current.Header.Root = common.BytesToHash(rh)

	logger.Info("FinalizeBlockExecution", "block", current.Header.Number, "txn", current.Txns.Len(), "gas", current.Header.GasUsed, "receipt", current.Receipts.Len(), "payload", cfg.payloadId)

	return nil
}

func getNextTransactions(
	ctx context0.Context,
	cfg BuilderExecCfg,
	gasUsed protocol.GasUsed,
	amount int,
	executionAt uint64,
	alreadyYielded mapset.Set[[32]byte],
	retries nonceRetries,
	reader state.StateReader,
	logger log.Logger,
	stats *filtrationStats,
) ([]types.Transaction, int, error) {
	if cfg.txnProvider == nil {
		return nil, 0, nil
	}
	block := cfg.builderState.BuiltBlock
	header := block.Header
	availableRlpSpace := block.AvailableRlpSpace(cfg.chainConfig)
	remainingBlobGas := uint64(0)
	if header.BlobGasUsed != nil {
		maxBlobs := cfg.chainConfig.GetMaxBlobsPerBlock(header.Time)
		if cfg.builderState.BuilderConfig.MaxBlobsPerBlock != nil {
			maxBlobs = min(maxBlobs, *cfg.builderState.BuilderConfig.MaxBlobsPerBlock)
		}
		remainingBlobGas = maxBlobs*params.GasPerBlob - *header.BlobGasUsed
	}

	provideOpts := []txnprovider.ProvideOption{
		txnprovider.WithAmount(amount),
		txnprovider.WithParentBlockNum(executionAt),
		txnprovider.WithParentBlockWaitStop(stopSignalsOf(ctx).parentBlockWaitStopped),
		txnprovider.WithBlockTime(header.Time),
		// The pool cannot predict how much state gas earlier transactions in
		// the batch will use. Before each transaction runs, the executor checks
		// its gas limits against the remaining budgets.
		txnprovider.WithGasTarget(mdgas.NewFullMdGas(
			header.GasLimit-gasUsed.BlockExecution,
			header.GasLimit-gasUsed.BlockState,
			remainingBlobGas,
		)),
		txnprovider.WithTxnIdsFilter(alreadyYielded),
		txnprovider.WithAvailableRlpSpace(availableRlpSpace),
	}

	allTxns, err := cfg.txnProvider.ProvideTxns(ctx, provideOpts...)
	if err != nil {
		return nil, 0, err
	}
	if cfg.requireAllTransactions {
		// Explicit lists must be checked against each preceding transaction's actual
		// writes. The pool filter predicts nonces and can reorder dependent transactions.
		return allTxns, len(allTxns), nil
	}

	txns, err := filterBadTransactions(allTxns, cfg.chainConfig, header, reader, retries, logger, stats)
	if err != nil {
		return nil, 0, err
	}
	return txns, len(allTxns), nil
}

type deferredTxn struct {
	hash  [32]byte
	nonce uint64
}

// The pool skips hashes in yielded. To retry a deferred transaction,
// releaseReady removes its hash from yielded. If the nonce is already
// used, the hash stays in yielded for the rest of the build.
type nonceRetries map[accounts.Address][]deferredTxn

func (retries nonceRetries) add(txn types.Transaction) {
	sender, _ := txn.GetSender()
	retries[sender] = append(retries[sender], deferredTxn{hash: txn.Hash(), nonce: txn.GetNonce()})
}

// The pool scans from the start on each fetch. To avoid a fetch per nonce,
// count up to txnBatchSize consecutive nonce values from the sender's next
// nonce, stopping at the first gap. Deferred transactions can arrive out
// of order. All alternatives in the counted range become eligible together.
func readyNonceCount(txns []deferredTxn, start uint64) uint64 {
	var present [txnBatchSize]bool
	for _, txn := range txns {
		if txn.nonce < start {
			continue
		}
		if offset := txn.nonce - start; offset < txnBatchSize {
			present[offset] = true
		}
	}
	var count uint64
	for count < txnBatchSize && present[count] {
		count++
	}
	return count
}

// A rejection can leave the nonce available for an alternative. A frame
// that calls CREATE can advance the nonce past a waiting transaction.
func (retries nonceRetries) releaseReady(yielded mapset.Set[[32]byte], reader state.StateReader) (bool, error) {
	var released bool
	for sender, txns := range retries {
		account, err := reader.ReadAccountData(sender)
		if err != nil {
			return false, err
		}
		var nextNonce uint64
		if account != nil {
			nextNonce = account.Nonce
		}
		readyCount := readyNonceCount(txns, nextNonce)
		pending := txns[:0]
		for _, txn := range txns {
			switch {
			case txn.nonce < nextNonce:
				continue
			case txn.nonce-nextNonce < readyCount:
				yielded.Remove(txn.hash)
				released = true
			default:
				pending = append(pending, txn)
			}
		}
		clear(txns[len(pending):])
		if len(pending) == 0 {
			delete(retries, sender)
		} else {
			retries[sender] = pending
		}
	}
	return released, nil
}

// filtrationStats accumulates txpool-filtration outcomes across all batches of a
// single block build, so the builder can log one concise summary instead of a
// per-batch line.
type filtrationStats struct {
	filtered      int
	badChainID    int
	noSender      int
	noAccount     int
	nonceTooLow   int
	notEOA        int
	feeTooLow     int
	overflow      int
	balanceTooLow int
}

func (s *filtrationStats) dropped() int {
	return s.badChainID + s.noSender + s.noAccount + s.nonceTooLow + s.notEOA + s.feeTooLow + s.overflow + s.balanceTooLow
}

// logArgs returns key/value pairs for the summary, omitting zero-valued drop reasons.
func (s *filtrationStats) logArgs() []any {
	args := []any{"filtered", s.filtered, "dropped", s.dropped()}
	add := func(k string, v int) {
		if v > 0 {
			args = append(args, k, v)
		}
	}
	add("bad_chain_id", s.badChainID)
	add("no_sender", s.noSender)
	add("no_account", s.noAccount)
	add("nonce_too_low", s.nonceTooLow)
	add("not_eoa", s.notEOA)
	add("fee_too_low", s.feeTooLow)
	add("overflow", s.overflow)
	add("balance_too_low", s.balanceTooLow)
	return args
}

func filterBadTransactions(
	transactions []types.Transaction,
	config *chain.Config,
	header *types.Header,
	reader state.StateReader,
	retries nonceRetries,
	logger log.Logger,
	stats *filtrationStats,
) ([]types.Transaction, error) {
	initialCnt := len(transactions)
	isLondon := config.IsLondon(header.Number.Uint64())
	var filtered []types.Transaction
	// An earlier transaction in this batch may cost less than its maximum
	// or be rejected. Defer transactions that fail a check based on the
	// predicted nonce or balance. releaseReady checks only nonces. The filter
	// rechecks balances when the pool offers the transactions again.
	predictedAccounts := make(map[accounts.Address]accounts.Account)

	missedTxs := 0
	badChainId := 0
	noSenderCnt := 0
	noAccountCnt := 0
	nonceTooLowCnt := 0
	notEOACnt := 0
	feeTooLowCnt := 0
	balanceTooLowCnt := 0
	overflowCnt := 0
	for len(transactions) > 0 && missedTxs != len(transactions) {
		transaction := transactions[0]
		transactions = transactions[1:]
		frame, isFrame := transaction.Unwrap().(*types.FrameTransaction)
		transactionChainId := transaction.GetChainID()
		if !transactionChainId.IsZero() && transactionChainId.Cmp(config.ChainID) != 0 {
			badChainId++
			continue
		}
		senderAddress, ok := transaction.GetSender()
		if !ok {
			noSenderCnt++
			continue
		}
		account, predicted := predictedAccounts[senderAddress]
		if !predicted {
			current, err := reader.ReadAccountData(senderAddress)
			if err != nil {
				return nil, err
			}
			if current == nil && !isFrame {
				noAccountCnt++
				continue
			}
			if current != nil {
				account = *current
			}
		}
		nonce := transaction.GetNonce()
		if nonce < account.Nonce {
			if predicted {
				retries.add(transaction)
			} else {
				nonceTooLowCnt++
			}
			continue
		}
		if nonce > account.Nonce {
			missedTxs++
			transactions = append(transactions, transaction)
			continue
		}
		missedTxs = 0

		// Make sure the sender is an EOA (EIP-3607)
		if !account.IsEmptyCodeHash() && !isFrame {
			isEoaCodeAllowed := false
			if config.IsPrague(header.Time) {
				code, err := reader.ReadAccountCode(senderAddress)
				if err != nil {
					return nil, err
				}
				_, isEoaCodeAllowed = types.ParseECDSAEnabledDelegation(code)
			}

			if !isEoaCodeAllowed {
				notEOACnt++
				continue
			}
		}

		if isLondon {
			baseFee256 := header.BaseFee
			var feeErr error
			if isFrame {
				var blobBaseFee uint256.Int
				if header.ExcessBlobGas != nil && frame.GetBlobGas() != 0 {
					var err error
					blobBaseFee, err = misc.GetBlobGasPrice(config, *header.ExcessBlobGas, header.Time)
					if err != nil {
						return nil, err
					}
				}
				_, _, feeErr = frame.Fees.RequiredCost(frame.GetGasLimit(), frame.GetBlobGas(), baseFee256, &blobBaseFee)
			} else if !transaction.GetFeeCap().IsZero() || !transaction.GetTipCap().IsZero() {
				feeErr = protocol.CheckEip1559TxGasFeeCap(senderAddress, transaction.GetFeeCap(), transaction.GetTipCap(), baseFee256, false /* isFree */)
			}
			if feeErr != nil {
				feeTooLowCnt++
				continue
			}
		}
		if !isFrame {
			want := uint256.NewInt(transaction.GetGasLimit())
			want, overflow := want.MulOverflow(want, transaction.GetFeeCap())
			if overflow {
				overflowCnt++
				continue
			}
			want, overflow = want.AddOverflow(want, transaction.GetValue())
			if overflow {
				overflowCnt++
				continue
			}
			if account.Balance.Cmp(want) < 0 {
				if predicted {
					retries.add(transaction)
				} else {
					balanceTooLowCnt++
				}
				continue
			}
			account.Balance.Sub(&account.Balance, want)
		}
		account.Nonce++
		predictedAccounts[senderAddress] = account
		filtered = append(filtered, transaction)
	}
	for _, txn := range transactions {
		retries.add(txn)
	}

	logger.Debug("Filtration", "initial", initialCnt, "noSender", noSenderCnt, "noAccount", noAccountCnt, "nonceTooLow", nonceTooLowCnt, "nonceTooHigh", missedTxs, "senderNotEOA", notEOACnt, "feeTooLow", feeTooLowCnt, "overflow", overflowCnt, "balanceTooLow", balanceTooLowCnt, "badChainID", badChainId, "filtered", len(filtered))
	if stats != nil {
		stats.filtered += len(filtered)
		stats.badChainID += badChainId
		stats.noSender += noSenderCnt
		stats.noAccount += noAccountCnt
		stats.nonceTooLow += nonceTooLowCnt
		stats.notEOA += notEOACnt
		stats.feeTooLow += feeTooLowCnt
		stats.overflow += overflowCnt
		stats.balanceTooLow += balanceTooLowCnt
	}
	return filtered, nil
}

func NotifyPendingLogs(logPrefix string, notifier stagedsync.ChainEventNotifier, logs types.Logs, logger log.Logger) {
	if len(logs) == 0 {
		return
	}

	if notifier == nil {
		logger.Debug(fmt.Sprintf("[%s] rpc notifier is not set, rpc daemon won't be updated about pending logs", logPrefix))
		return
	}
	notifier.OnNewPendingLogs(logs)
}
