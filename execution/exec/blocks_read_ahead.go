package exec

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/erigontech/secp256k1"
	lru "github.com/hashicorp/golang-lru/v2"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/mmap"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/db/state/execctx/execctxapi"
	"github.com/erigontech/erigon/execution/cache"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

type BlockReadAheader struct {
	// keeps some caches for block themselves
	headers *lru.Cache[common.Hash, *types.Header]
	bodies  *lru.Cache[common.Hash, *types.Body]
	bals    *lru.Cache[common.Hash, *types.BlockAccessListSidecar]

	recoveries   *lru.Cache[common.Hash, *SendersRecovery]
	recoveriesMu sync.Mutex // serializes AddSendersRecovery so that only it evicts
	// deferred keeps the recoveries that one fork-validation run left to execution:
	// execution writes their senders to the DB, so other blocks' recoveries must not evict them.
	deferred   map[common.Hash]*SendersRecovery
	deferredMu sync.Mutex
	senders    *types.SenderCache

	// The single permit belongs either to one warmup or to the code suspending
	// warmup across an unwind. Warmups never wait for it: read-ahead is
	// best-effort, and queued work would be stale by the time an unwind ends.
	warmupGate   *semaphore.Weighted
	warmupMu     sync.Mutex
	cancelWarmup context.CancelFunc
	warmupDone   chan struct{} // closed when the running warmup ends

	// stateCache is the process-global state cache that SharedDomains.GetLatest
	// consults on the EVM hot path. When set, warmBody routes its prefetches
	// through a cache-populating getter so the same hashmap the EVM probes is
	// pre-warmed. Without it, prefetches only warm OS page cache + RoTx
	// cursors — disconnected from the cache layer the EVM actually reads.
	// Mirrors reth's CachedReads / ExecutionCache "same hashmap" property.
	stateCache *cache.StateCache
}

const sendersRecoveries = 4

func NewBlockReadAheader() *BlockReadAheader {
	headers, err := lru.New[common.Hash, *types.Header](4)
	if err != nil {
		panic(err)
	}
	bodies, err := lru.New[common.Hash, *types.Body](4)
	if err != nil {
		panic(err)
	}
	bals, err := lru.New[common.Hash, *types.BlockAccessListSidecar](4)
	if err != nil {
		panic(err)
	}
	recoveries, err := lru.New[common.Hash, *SendersRecovery](sendersRecoveries)
	if err != nil {
		panic(err)
	}
	return &BlockReadAheader{
		recoveries: recoveries,
		deferred:   map[common.Hash]*SendersRecovery{},
		senders:    types.NodeSenderCache(),
		headers:    headers,
		bodies:     bodies,
		bals:       bals,
		warmupGate: semaphore.NewWeighted(1),
	}
}

// SetStateCache wires the process-global state cache so warmBody's
// prefetches land in the same hashmap that SharedDomains.GetLatest probes
// on the EVM hot path. Without this, prefetches warm OS page cache only —
// the EVM still pays the file accessor stack on its first per-address read.
// Idempotent; safe to call before the first AddHeaderAndBody.
func (bra *BlockReadAheader) SetStateCache(sc *cache.StateCache) {
	bra.stateCache = sc
}

// cachePopulatingGetter wraps a TemporalGetter and fills a StateCache
// ReadView as a side effect. Used by warmBody to make read-ahead prefetches
// populate the same in-process cache layer that SharedDomains.GetLatest
// consults — eliminating the file-accessor stack cost on the EVM's first
// touch of any prefetched address.
//
// Code reads also populate the content-addressed and size-cache layers.
type cachePopulatingGetter struct {
	kv.TemporalGetter
	view     cache.ReadView
	snapshot cache.Frontier
	stepSize uint64 // for the read txNum upper bound (last txNum of the read's step)
	// Without a code phase the warmup does not write the addr→codeHash seed: exec reads it first but falls back to the
	// cached account record.
	skipCodeHashSeed bool
}

func readAheadGetter(ttx kv.TemporalTx, sc *cache.StateCache, readsCode bool) execctxapi.StateGetter {
	if sc == nil {
		return execctx.NewTemporalTxStateGetter(ttx)
	}
	debug := ttx.Debug()
	stateVersion, err := rawdb.GetStateVersion(ttx)
	if err != nil {
		return execctx.NewTemporalTxStateGetter(ttx)
	}
	frontier := cache.FrontierWithStateVersion(debug, stateVersion)
	getter := &cachePopulatingGetter{TemporalGetter: ttx, view: sc.View(frontier), stepSize: debug.StepSize(), skipCodeHashSeed: !readsCode}
	if !kv.UnderlyingTxIsWritable(ttx) {
		getter.snapshot = frontier
	}
	return getter
}

func (cpg *cachePopulatingGetter) GetLatest(name kv.Domain, k []byte, opts kv.GetLatestOptions) ([]byte, kv.Step, error) {
	if opts.MaxStep() == kv.NoStepBound {
		if v, txNum, ok := cpg.view.GetVisible(name, k); ok {
			if name == kv.AccountsDomain {
				cpg.seedCodeHash(k, v, txNum)
			}
			return v, kv.Step(txNum / cpg.stepSize), nil
		}
	}
	v, step, err := cpg.TemporalGetter.GetLatest(name, k, opts)
	if err == nil && opts.MaxStep() == kv.NoStepBound {
		readTxNum := cache.ClampFillTxNum(cpg.snapshot, name, step.LastTxNum(cpg.stepSize))
		cpg.view.Fill(name, k, v, readTxNum)
		if name == kv.AccountsDomain {
			cpg.seedCodeHash(k, v, readTxNum)
		}
	}
	return v, step, err
}

func (cpg *cachePopulatingGetter) seedCodeHash(addr, account []byte, txNum uint64) {
	if cpg.skipCodeHashSeed {
		return
	}
	if h := accounts.DeserialiseV3CodeHash(account); h != nil {
		cpg.view.SeedAddrCodeHash(addr, common.Hash(h), txNum)
	}
}

func (cpg *cachePopulatingGetter) GetCode(addr []byte, _ uint64) ([]byte, bool, error) {
	if code, ok := cpg.view.GetCodeByAddressHash(addr); ok {
		return code, true, nil
	}
	code, _, err := cpg.GetLatest(kv.CodeDomain, addr, kv.GetLatestOptions{})
	if err != nil {
		return nil, false, err
	}
	return code, len(code) > 0, nil
}

func (cpg *cachePopulatingGetter) GetCodeSize(addr []byte, txNum uint64) (int, bool, error) {
	code, found, err := cpg.GetCode(addr, txNum)
	return len(code), found, err
}

func (bra *BlockReadAheader) AddHeaderAndBody(ctx context.Context, db kv.RoDB, tx kv.Getter, header *types.Header, body *types.Body) {
	if header == nil || body == nil {
		return
	}
	blockHash := header.Hash()
	bra.headers.Add(blockHash, header)
	bra.bodies.Add(blockHash, body)
	if db == nil || tx == nil || ctx == nil || !dbg.ReadAhead {
		return
	}
	if !bra.warmupGate.TryAcquire(1) {
		return
	}
	ctx, cancel := context.WithCancel(ctx)
	bra.warmupMu.Lock()
	bra.cancelWarmup = cancel
	bra.warmupMu.Unlock()
	done := bra.markWarmupRunning()
	var bal types.BlockAccessList
	if header.HasNonEmptyBAL() {
		balSidecar, ok := bra.bals.Get(blockHash)
		if !ok {
			data, err := rawdb.ReadBlockAccessListBytes(tx, blockHash, header.Number.Uint64())
			if err != nil {
				log.Warn("[warmBody] failed to read BAL", "blockNum", header.Number.Uint64(), "blockHash", blockHash, "err", err)
			} else if len(data) != 0 {
				balSidecar, err = types.DecodeBlockAccessListSidecar(data)
				if err != nil {
					log.Warn("[warmBody] failed to read BAL", "blockNum", header.Number.Uint64(), "blockHash", blockHash, "err", err)
				} else {
					bra.bals.Add(blockHash, balSidecar)
				}
			}
		}
		bal = balSidecar.BlockAccessList()
	}
	go func() {
		defer bra.warmupGate.Release(1)
		defer close(done)
		defer cancel()
		bra.warmBody(ctx, db, header, body, bal, dbg.ReadAheadWorkers)
	}()
}

// CancelWarmup requests cancellation of the active warmup without waiting for it
// to finish. It does not prevent later warmups from starting.
func (bra *BlockReadAheader) CancelWarmup() {
	bra.warmupMu.Lock()
	defer bra.warmupMu.Unlock()
	if bra.cancelWarmup != nil {
		bra.cancelWarmup()
	}
}

func (bra *BlockReadAheader) startWarmup(warm func()) bool {
	if !bra.warmupGate.TryAcquire(1) {
		return false
	}
	done := bra.markWarmupRunning()
	go func() {
		defer bra.warmupGate.Release(1)
		defer close(done)
		warm()
	}()
	return true
}

// SuspendWarmup cancels active warmup, waits for it to finish, and prevents
// new warmups until the returned function is called. Keep it suspended while
// staged unwind state is being read or published. If ctx is cancelled first,
// no suspension remains pending.
func (bra *BlockReadAheader) SuspendWarmup(ctx context.Context) (func(), error) {
	bra.CancelWarmup()
	if err := bra.warmupGate.Acquire(ctx, 1); err != nil {
		return nil, err
	}
	return sync.OnceFunc(func() { bra.warmupGate.Release(1) }), nil
}

// WaitForRunningWarmup waits until no warmup is running, or until the context is cancelled.
func (bra *BlockReadAheader) WaitForRunningWarmup(ctx context.Context) {
	bra.warmupMu.Lock()
	done := bra.warmupDone
	bra.warmupMu.Unlock()
	if done == nil {
		return
	}
	select {
	case <-done:
	case <-ctx.Done():
	}
}

func (bra *BlockReadAheader) markWarmupRunning() chan struct{} {
	done := make(chan struct{})
	bra.warmupMu.Lock()
	bra.warmupDone = done
	bra.warmupMu.Unlock()
	return done
}

// WaitForWarmup waits until neither a warmup nor a suspension owns the permit,
// or until the context is cancelled. Call it before closing the database to
// keep the database Close from waiting on the warmup's open txs.
func (bra *BlockReadAheader) WaitForWarmup(ctx context.Context) {
	if err := bra.warmupGate.Acquire(ctx, 1); err == nil {
		bra.warmupGate.Release(1)
	}
}

// SendersRecovery recovers the senders of a block's txs in the background. It sets each
// sender on its tx, so a reader of tx senders must wait for the tx in Sender or for the
// whole recovery in Wait.
type SendersRecovery struct {
	done     chan struct{}
	senders  []accounts.Address
	ready    []atomic.Bool
	waiters  atomic.Int32
	mu       sync.Mutex
	wake     sync.Cond
	finished bool
	err      error
	failedTx int
}

type senderError struct {
	txIndex int
	err     error
}

func (e *senderError) Error() string { return e.err.Error() }
func (e *senderError) Unwrap() error { return e.err }

// StartSendersRecovery leaves half of the CPUs to the execution that runs while it recovers.
func StartSendersRecovery(ctx context.Context, senders *types.SenderCache, signer *types.Signer, txns types.Transactions) *SendersRecovery {
	return startSendersRecovery(ctx, senders, func(int) *types.Signer { return signer }, txns, max(1, secp256k1.NumOfContexts()/2))
}

func StartBatchSendersRecovery(ctx context.Context, senders *types.SenderCache, signers []*types.Signer, txns types.Transactions) *SendersRecovery {
	return startSendersRecovery(ctx, senders, func(i int) *types.Signer { return signers[i] }, txns, secp256k1.NumOfContexts())
}

func newSendersRecovery(txns int) *SendersRecovery {
	r := &SendersRecovery{done: make(chan struct{}), senders: make([]accounts.Address, txns), ready: make([]atomic.Bool, txns), failedTx: -1}
	r.wake.L = &r.mu
	return r
}

func startSendersRecovery(ctx context.Context, senders *types.SenderCache, signerOf func(int) *types.Signer, txns types.Transactions, workers int) *SendersRecovery {
	r := newSendersRecovery(len(txns))
	go func() {
		var next atomic.Int64
		group, groupCtx := errgroup.WithContext(ctx)
		for w := range min(workers, len(txns)) {
			cryptoContext := secp256k1.ContextForThread(w)
			group.Go(func() error {
				for i := int(next.Add(1) - 1); i < len(txns); i = int(next.Add(1) - 1) {
					if err := groupCtx.Err(); err != nil {
						return err
					}
					from, err := senders.Sender(cryptoContext, signerOf(i), txns[i])
					if err != nil {
						return &senderError{txIndex: i, err: fmt.Errorf("%w: error recovering sender for tx=%x, %w", rules.ErrInvalidBlock, txns[i].Hash(), err)}
					}
					r.recovered(txns, i, from)
				}
				return nil
			})
		}
		err := group.Wait()
		if se, ok := errors.AsType[*senderError](err); ok {
			r.failedTx, err = se.txIndex, se.err
		}
		r.finish(err)
	}()
	return r
}

func (r *SendersRecovery) recovered(txns types.Transactions, i int, from accounts.Address) {
	txns[i].SetSender(from)
	r.senders[i] = from
	r.ready[i].Store(true)
	if r.waiters.Load() > 0 {
		r.mu.Lock()
		r.wake.Broadcast()
		r.mu.Unlock()
	}
}

func (r *SendersRecovery) finish(err error) {
	r.mu.Lock()
	r.err, r.finished = err, true
	r.wake.Broadcast()
	r.mu.Unlock()
	close(r.done)
}

// Sender waits until the sender of txns[i] is recovered and set on the tx, or the recovery ends.
// It takes no context: the recovery always ends, as its own context bounds it.
func (r *SendersRecovery) Sender(i int) (accounts.Address, error) {
	if r.ready[i].Load() {
		return r.senders[i], nil
	}
	r.waiters.Add(1)
	r.mu.Lock()
	for !r.ready[i].Load() && !r.finished {
		r.wake.Wait()
	}
	err := r.err
	r.mu.Unlock()
	r.waiters.Add(-1)
	if r.ready[i].Load() {
		return r.senders[i], nil
	}
	return accounts.NilAddress, err
}

func (r *SendersRecovery) Wait(ctx context.Context) ([]accounts.Address, error) {
	select {
	case <-r.done:
		return r.senders, r.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Covers reports whether execution can take the senders of a block with txns txs from r:
// r has one sender per tx and has not ended with an error other than an invalid signature.
func (r *SendersRecovery) Covers(txns int) bool {
	if len(r.senders) != txns {
		return false
	}
	select {
	case <-r.done:
		return r.err == nil || errors.Is(r.err, rules.ErrInvalidBlock)
	default:
		return true
	}
}

func (r *SendersRecovery) FailedTx() int {
	return r.failedTx
}

func (bra *BlockReadAheader) SenderCache() *types.SenderCache { return bra.senders }

func (bra *BlockReadAheader) AddSendersRecovery(blockHash common.Hash, r *SendersRecovery) {
	bra.recoveriesMu.Lock()
	defer bra.recoveriesMu.Unlock()
	// An evicted recovery may still set senders on txs that the senders stage recovers again.
	if !bra.recoveries.Contains(blockHash) && bra.recoveries.Len() == sendersRecoveries {
		if _, evicted, ok := bra.recoveries.RemoveOldest(); ok {
			<-evicted.done
		}
	}
	bra.recoveries.Add(blockHash, r)
}

func (bra *BlockReadAheader) TakeSendersRecovery(blockHash common.Hash) (*SendersRecovery, bool) {
	r, ok := bra.recoveries.Peek(blockHash)
	if ok {
		bra.recoveries.Remove(blockHash)
	}
	return r, ok
}

func (bra *BlockReadAheader) DeferSenders(blockHash common.Hash, r *SendersRecovery) {
	bra.deferredMu.Lock()
	defer bra.deferredMu.Unlock()
	bra.deferred[blockHash] = r
}

func (bra *BlockReadAheader) DeferredSenders(blockHash common.Hash) *SendersRecovery {
	if bra == nil {
		return nil
	}
	bra.deferredMu.Lock()
	defer bra.deferredMu.Unlock()
	return bra.deferred[blockHash]
}

func (bra *BlockReadAheader) TakeDeferredSenders(blockHash common.Hash) (*SendersRecovery, bool) {
	bra.deferredMu.Lock()
	defer bra.deferredMu.Unlock()
	r, ok := bra.deferred[blockHash]
	delete(bra.deferred, blockHash)
	return r, ok
}

// ReleaseDeferredSenders ends the fork-validation run that deferred recoveries. It waits for
// each recovery, as it still sets senders on txs that other readers share.
func (bra *BlockReadAheader) ReleaseDeferredSenders() {
	bra.deferredMu.Lock()
	defer bra.deferredMu.Unlock()
	for hash, r := range bra.deferred {
		<-r.done
		delete(bra.deferred, hash)
	}
}

func (bra *BlockReadAheader) AddBlockAccessList(blockHash common.Hash, bal *types.BlockAccessListSidecar) {
	if bal == nil {
		return
	}
	bra.bals.Add(blockHash, bal)
}

const balWarmupStorageChunkSize = 64

type balCodeWarmupMode uint8

const (
	balCodeWarmupNone balCodeWarmupMode = iota
	balCodeWarmupTxnDestinations
	balCodeWarmupAll
)

type balWarmupTask struct {
	accountIndex uint32
	slotFrom     uint32
	slotTo       uint32
}

func balCodeWarmupModeForFlags(warmBALCode, warmTxCode bool) balCodeWarmupMode {
	if warmBALCode {
		return balCodeWarmupAll
	}
	if warmTxCode {
		return balCodeWarmupTxnDestinations
	}
	return balCodeWarmupNone
}

func makeBALWarmupPlan(bal types.BlockAccessList, workers int) ([]balWarmupTask, int) {
	taskCount := 0
	for i := range bal {
		slots := len(bal[i].StorageChanges) + len(bal[i].StorageReads)
		taskCount += max(1, (slots+balWarmupStorageChunkSize-1)/balWarmupStorageChunkSize)
	}
	tasks := make([]balWarmupTask, 0, taskCount)
	for accountIndex := range bal {
		account := &bal[accountIndex]
		slots := len(account.StorageChanges) + len(account.StorageReads)
		if slots == 0 {
			tasks = append(tasks, balWarmupTask{accountIndex: uint32(accountIndex)})
			continue
		}
		for slotFrom := 0; slotFrom < slots; slotFrom += balWarmupStorageChunkSize {
			tasks = append(tasks, balWarmupTask{accountIndex: uint32(accountIndex), slotFrom: uint32(slotFrom), slotTo: uint32(min(slotFrom+balWarmupStorageChunkSize, slots))})
		}
	}
	return tasks, min(workers, len(tasks))
}

func uniqueTransactionDestinations(txns types.Transactions) map[accounts.Address]struct{} {
	destinations := make(map[accounts.Address]struct{}, len(txns))
	for _, txn := range txns {
		to := txn.GetTo()
		if to == nil {
			continue
		}
		address := accounts.InternAddress(*to)
		destinations[address] = struct{}{}
	}
	return destinations
}

func warmBALStateTask(ctx context.Context, stateReader *state.ReaderV3, account *types.AccountChanges, task balWarmupTask, codeMode balCodeWarmupMode, txCodeDestinations map[accounts.Address]struct{}) error {
	address := accounts.InternAddress(account.Address)
	var accountData *accounts.Account
	if task.slotFrom == 0 {
		var err error
		accountData, err = stateReader.ReadAccountData(address)
		if err != nil {
			return err
		}
	}
	storageChanges := uint32(len(account.StorageChanges))
	for slotIndex := task.slotFrom; slotIndex < task.slotTo; slotIndex++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		var slot common.Hash
		if slotIndex < storageChanges {
			slot = account.StorageChanges[slotIndex].Slot.Value()
		} else {
			slot = account.StorageReads[slotIndex-storageChanges]
		}
		if _, _, err := stateReader.ReadAccountStorageByPlainKey(address, slot); err != nil {
			return err
		}
	}
	if task.slotFrom != 0 || codeMode == balCodeWarmupNone {
		return nil
	}
	warmCode := false
	if codeMode == balCodeWarmupAll {
		warmCode = len(account.CodeChanges) > 0 || (accountData != nil && !accountData.CodeHash.IsEmpty())
	} else if _, ok := txCodeDestinations[address]; ok {
		warmCode = accountData != nil && !accountData.CodeHash.IsEmpty()
	}
	if warmCode {
		_, err := stateReader.ReadAccountCode(address)
		return err
	}
	return nil
}

// warmBody warms state for all transactions in a body using multiple workers.
// It reads: To accounts, To account code, To account storage from access lists,
// the accounts the block credits, and block-level access lists. Each worker creates its own transaction.
// AddHeaderAndBody permits only one warmBody at a time; concurrent requests
// skip warming.
func (bra *BlockReadAheader) warmBody(ctx context.Context, db kv.RoDB, header *types.Header, body *types.Body, bal types.BlockAccessList, workers int) {
	if !dbg.ReadAhead {
		return
	}
	if workers <= 0 {
		workers = 1
	}
	if len(bal) > 0 {
		codeMode := balCodeWarmupModeForFlags(dbg.ReadAheadBALCode, dbg.ReadAheadTxCode)
		if err := bra.warmBAL(ctx, db, bal, body.Transactions, codeMode, workers); err != nil && !errors.Is(err, context.Canceled) {
			log.Warn("[warmBAL] failed", "blockNum", header.Number.Uint64(), "blockHash", header.Hash(), "err", err)
		}
		return
	}
	txnWorkers := min(workers, len(body.Transactions))
	var txnBegins sync.WaitGroup
	txnBegins.Add(txnWorkers)
	var credits errgroup.Group
	if accounts := blockCredits(header, body); len(accounts) > 0 {
		// Started after the warmTxns begins, this pass takes only read transactions that warmTxns does not need.
		credits.Go(func() error {
			txnBegins.Wait()
			return bra.warmBAL(kv.WithNonBlockingAcquire(ctx), db, accounts, nil, balCodeWarmupNone, workers)
		})
	}
	if err := bra.warmTxns(ctx, db, body.Transactions, txnWorkers, &txnBegins); err != nil && !errors.Is(err, context.Canceled) {
		log.Warn("[warmTxns] failed", "blockNum", header.Number.Uint64(), "blockHash", header.Hash(), "err", err)
	}
	if err := credits.Wait(); err != nil && !warmupSkipped(err) {
		log.Warn("[warmBody] block credits failed", "blockNum", header.Number.Uint64(), "blockHash", header.Hash(), "err", err)
	}
}

// blockCredits returns the accounts that a block can credit outside its transactions: the coinbase of a block that
// pays fees or a block reward, and the withdrawal recipients. A transaction can name the same account. On Gnosis the
// block does not credit the withdrawal recipients, so their reads are wasted.
func blockCredits(header *types.Header, body *types.Body) types.BlockAccessList {
	addresses := make([]common.Address, 0, 1+len(body.Withdrawals))
	if len(body.Transactions) > 0 || !header.Difficulty.IsZero() {
		addresses = append(addresses, header.Coinbase)
	}
	for _, w := range body.Withdrawals {
		addresses = append(addresses, w.Address)
	}
	slices.SortFunc(addresses, common.Address.Cmp)
	addresses = slices.Compact(addresses)
	credits := make(types.BlockAccessList, len(addresses))
	for i, address := range addresses {
		// The trie warmup takes only changed accounts. It does not use the value.
		credits[i] = types.AccountChanges{Address: address, BalanceChanges: []*types.BalanceChange{{}}}
	}
	return credits
}

var hexWarmupsOffLog sync.Once

// balHexTrieWarmups reports whether the BAL trie warmup and the commitment branch batch prefetch run for variant:
// both read hex-patricia branch keys, so commitment v3 runs neither.
func balHexTrieWarmups(variant commitment.TrieVariant) bool {
	if variant != commitment.VariantCommitmentV3 {
		return true
	}
	hexWarmupsOffLog.Do(func() {
		log.Info("[warmBAL] commitment v3: the BAL trie warmup and the commitment branch batch prefetch read hex-patricia keys, both off")
	})
	return false
}

func (bra *BlockReadAheader) warmBAL(ctx context.Context, db kv.RoDB, bal types.BlockAccessList, txns types.Transactions, codeMode balCodeWarmupMode, workers int) error {
	var txCodeDestinations map[accounts.Address]struct{}
	if codeMode == balCodeWarmupTxnDestinations {
		txCodeDestinations = uniqueTransactionDestinations(txns)
	}
	tasks, balWorkers := makeBALWarmupPlan(bal, workers)
	trieKeys := sync.OnceValue(func() [][]byte {
		if ctx.Err() != nil {
			return nil
		}
		return balCommitmentWarmupKeys(bal)
	})
	var group sync.WaitGroup
	var trieErr, stateErr error
	hexWarmups := balHexTrieWarmups(execctx.PickTrieVariant())
	if dbg.TrieBALWarmupers > 0 && hexWarmups {
		group.Go(func() {
			trieErr = warmBALCommitment(ctx, db, trieKeys(), dbg.TrieBALWarmupers)
		})
	}
	var cold coldState
	if mmap.NewProbe() != nil {
		prefetchTrie := prefetchBALCommitment
		if !hexWarmups {
			prefetchTrie = prefetchBALCommitmentV3
		}
		group.Go(func() {
			prefetchTrie(ctx, db, trieKeys())
		})
		cold = stateKeysCold(ctx, db, bal)
	}
	group.Go(func() {
		warm, warmTasks, warmWorkers := bal, tasks, balWorkers
		if cold.any() {
			var stripped bool
			if warm, stripped = perKeyWarmupBAL(bal, cold, prefetchBALState(ctx, db, bal, cold)); stripped {
				warmTasks, warmWorkers = makeBALWarmupPlan(warm, workers)
			}
		}
		stateErr = bra.warmBALState(ctx, db, warm, warmTasks, codeMode, txCodeDestinations, warmWorkers)
	})
	group.Wait()
	return firstFailure(stateErr, trieErr)
}

// balAccounts returns the BAL without its storage changes and reads.
func balAccounts(bal types.BlockAccessList) types.BlockAccessList {
	accs := make(types.BlockAccessList, len(bal))
	for i := range bal {
		accs[i] = bal[i]
		accs[i].StorageChanges, accs[i].StorageReads = nil, nil
	}
	return accs
}

// perKeyWarmupBAL is the part of the BAL the per-key warmup reads after the batch. The batch only reads pages, so the
// per-key warmup still fills the state cache, but not with the slots the batch read: a per-key read of them that
// starts after the batch only competes with exec.
func perKeyWarmupBAL(bal types.BlockAccessList, cold coldState, storageRead bool) (warm types.BlockAccessList, stripped bool) {
	if cold.storage && storageRead {
		return balAccounts(bal), true
	}
	return bal, false
}

func (bra *BlockReadAheader) warmBALState(ctx context.Context, db kv.RoDB, bal types.BlockAccessList, tasks []balWarmupTask, codeMode balCodeWarmupMode, txCodeDestinations map[accounts.Address]struct{}, workers int) error {
	var nextTask atomic.Uint64
	errs := make([]error, workers)
	var wg errgroup.Group
	for w := range workers {
		wg.Go(func() (err error) {
			defer func() { errs[w] = err }()
			startTime := time.Now()
			tx, err := db.BeginRo(ctx)
			if err != nil {
				return err
			}
			defer tx.Rollback()
			ttx, ok := tx.(kv.TemporalTx)
			if !ok {
				return errors.New("BAL warmup requires a temporal read transaction")
			}
			stateReader := state.NewReaderV3(readAheadGetter(ttx, bra.stateCache, codeMode != balCodeWarmupNone))
			tasksProcessed := 0
			for {
				select {
				case <-ctx.Done():
					return ctx.Err()
				default:
				}
				taskIndex := int(nextTask.Add(1) - 1)
				if taskIndex >= len(tasks) {
					break
				}
				task := tasks[taskIndex]
				account := &bal[task.accountIndex]
				if err := warmBALStateTask(ctx, stateReader, account, task, codeMode, txCodeDestinations); err != nil {
					if ctx.Err() != nil {
						return ctx.Err()
					}
					log.Warn("[warmBAL] state task failed", "worker", w, "account", account.Address, "err", err)
				}
				tasksProcessed++
			}
			log.Debug("[warmBAL] state worker finished", "worker", w, "tasks", tasksProcessed, "elapsed", time.Since(startTime))
			return nil
		})
	}
	_ = wg.Wait()
	return firstFailure(errs...)
}

// warmTxns splits txns into workers ranges, at most len(txns). Each worker calls begins.Done once its BeginRo returns.
func (bra *BlockReadAheader) warmTxns(ctx context.Context, db kv.RoDB, txns types.Transactions, workers int, begins *sync.WaitGroup) error {
	wg, workerCtx := errgroup.WithContext(ctx)
	for w := range workers {
		start, end := w*len(txns)/workers, (w+1)*len(txns)/workers
		wg.Go(func() error {
			startTime := time.Now()
			tx, err := db.BeginRo(workerCtx)
			if err != nil {
				begins.Done()
				return err
			}
			defer tx.Rollback()
			begins.Done()
			ttx, ok := tx.(kv.TemporalTx)
			if !ok {
				return errors.New("transaction warmup requires a temporal read transaction")
			}
			stateReader := state.NewReaderV3(readAheadGetter(ttx, bra.stateCache, true))
			for txIdx := start; txIdx < end; txIdx++ {
				select {
				case <-workerCtx.Done():
					return workerCtx.Err()
				default:
				}
				txn := txns[txIdx]
				// Warm To account and its code if it has one
				if toAddr := txn.GetTo(); toAddr != nil {
					to := accounts.InternAddress(*toAddr)
					acct, err := stateReader.ReadAccountData(to)
					if err != nil {
						log.Warn("[warmTxns] account read failed", "worker", w, "tx", txIdx, "address", to, "err", err)
					} else if acct != nil && !acct.CodeHash.IsEmpty() {
						if _, err := stateReader.ReadAccountCode(to); err != nil {
							log.Warn("[warmTxns] code read failed", "worker", w, "tx", txIdx, "address", to, "err", err)
						}
					}
				}
				// Warm transaction access list accounts and their code
				for _, entry := range txn.GetAccessList() {
					if err := workerCtx.Err(); err != nil {
						return err
					}
					addr := accounts.InternAddress(entry.Address)
					acct, err := stateReader.ReadAccountData(addr)
					if err != nil {
						log.Warn("[warmTxns] access-list account read failed", "worker", w, "tx", txIdx, "address", addr, "err", err)
					} else if acct != nil && !acct.CodeHash.IsEmpty() {
						if _, err := stateReader.ReadAccountCode(addr); err != nil {
							log.Warn("[warmTxns] access-list code read failed", "worker", w, "tx", txIdx, "address", addr, "err", err)
						}
					}
					for _, slot := range entry.StorageKeys {
						if err := workerCtx.Err(); err != nil {
							return err
						}
						if _, _, err := stateReader.ReadAccountStorageByPlainKey(addr, slot); err != nil {
							log.Warn("[warmTxns] access-list storage read failed", "worker", w, "tx", txIdx, "address", addr, "slot", slot, "err", err)
						}
					}
				}
			}
			log.Debug("[warmTxns] worker finished", "worker", w, "txns", end-start, "elapsed", time.Since(startTime))
			return nil
		})
	}
	return wg.Wait()
}

func (bra *BlockReadAheader) ReadBodyWithTransactions(blockHash common.Hash) (*types.Body, bool) {
	return bra.bodies.Get(blockHash)
}

func (bra *BlockReadAheader) ReadBlockWithSenders(blockHash common.Hash) (*types.Block, bool) {
	header, ok := bra.headers.Get(blockHash)
	if header == nil || !ok {
		return nil, false
	}
	body, ok := bra.bodies.Get(blockHash)
	if body == nil || !ok {
		return nil, false
	}
	if bra.DeferredSenders(blockHash) == nil {
		// A registered recovery still sets senders on these txs.
		if r, ok := bra.recoveries.Peek(blockHash); ok {
			<-r.done
		}
		for _, txn := range body.Transactions {
			if _, ok := txn.GetSender(); !ok {
				return nil, false
			}
		}
	}
	bal, _ := bra.bals.Get(blockHash)
	return types.NewBlockFromStorage(header.Hash(), header, body.Transactions, body.Uncles, body.Withdrawals, bal), true
}

func BlocksReadAhead(ctx context.Context, workers int, db kv.RoDB, engine rules.Engine, blockReader dbservices.FullBlockReader) (chan uint64, context.CancelFunc) {
	const readAheadBlocks = 500
	readAhead := make(chan uint64, readAheadBlocks)
	g, gCtx := errgroup.WithContext(ctx)
	for range workers {
		g.Go(func() (err error) {
			var bn uint64
			var ok bool
			var tx kv.Tx
			defer func() {
				if tx != nil {
					tx.Rollback()
				}
			}()

			for i := 0; ; i++ {
				select {
				case bn, ok = <-readAhead:
					if !ok {
						return
					}
				case <-gCtx.Done():
					return gCtx.Err()
				}

				if i%100 == 0 {
					if tx != nil {
						tx.Rollback()
					}
					tx, err = db.BeginRo(ctx)
					if err != nil {
						return err
					}
				}

				if err := blocksReadAheadFunc(gCtx, tx, bn+readAheadBlocks, engine, blockReader); err != nil {
					return err
				}
			}
		})
	}
	return readAhead, func() {
		close(readAhead)
		_ = g.Wait()
	}
}

func blocksReadAheadFunc(ctx context.Context, tx kv.Tx, blockNum uint64, engine rules.Engine, blockReader dbservices.FullBlockReader) error {
	block, err := blockReader.BlockByNumber(ctx, tx, blockNum)
	if err != nil {
		return err
	}
	if block == nil {
		return nil
	}
	_, _ = engine.Author(block.HeaderNoCopy()) // heavy on some engines and cached

	ttx, ok := tx.(kv.TemporalTx)
	if !ok {
		return nil
	}

	stateReader := state.NewReaderV3(execctx.NewTemporalTxStateGetter(ttx))
	senders := block.Body().SendersFromTxs()

	for _, sender := range senders {
		a, _ := stateReader.ReadAccountData(accounts.InternAddress(sender))
		if a == nil {
			continue
		}

		// Code domain using .bt index - means no false-positives
		if code, _ := stateReader.ReadAccountCode(accounts.InternAddress(sender)); len(code) > 0 {
			_, _ = code[0], code[len(code)-1]
		}
	}

	for _, txn := range block.Transactions() {
		toaddr := txn.GetTo()
		if toaddr != nil {
			to := accounts.InternAddress(*toaddr)
			a, _ := stateReader.ReadAccountData(to)
			if a == nil {
				continue
			}
			//if account != nil && !bytes.Equal(account.CodeHash, types.EmptyCodeHash.Bytes()) {
			//	reader.Code(*tx.To(), common.BytesToHash(account.CodeHash))
			//}
			if code, _ := stateReader.ReadAccountCode(to); len(code) > 0 {
				_, _ = code[0], code[len(code)-1]
			}

			for _, list := range txn.GetAccessList() {
				_, _ = stateReader.ReadAccountData(accounts.InternAddress(list.Address))
				if len(list.StorageKeys) > 0 {
					for _, slot := range list.StorageKeys {
						_, _, _ = stateReader.ReadAccountStorageByPlainKey(accounts.InternAddress(list.Address), slot)
					}
				}
			}
			// TODO: exec txn and pre-fetch commitment keys. see also: `func (p *statePrefetcher) Prefetch` in geth
		}

	}
	_, _ = stateReader.ReadAccountData(accounts.InternAddress(block.Coinbase()))

	return nil
}
