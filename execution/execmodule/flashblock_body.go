package execmodule

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/common/txtrace"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// FlashblockInputs are the FIXED header inputs for the in-progress flashblock — everything BuildFlashHeader
// needs that is NOT derived from the body. Supplied by the consensus half (the cocoon driver) which owns the
// payload attributes; the execution half owns the body. Generic (no cocoon types) so it lives in erigon.
type FlashblockInputs struct {
	Parent                common.Hash
	Number                uint64
	GasLimit              uint64
	BaseFee               uint256.Int
	Timestamp             uint64
	PrevRandao            common.Hash // header.MixDigest
	FeeRecipient          common.Address
	ParentBeaconBlockRoot common.Hash
	Withdrawals           []*types.Withdrawal
	SlotNumber            *uint64 // from Amsterdam (EIP-7843)

	// SlotExceeded names transactions the producer includes in this block as FAILED because they could not
	// execute within the slot. BuildFlashHeader records their body positions in the header's extra-data, which
	// is how every other node learns the verdict (protocol.SlotExceededIndices).
	SlotExceeded []common.Hash
}

// FlashblockOutputs is the CLOSE's computed output side of the header (all-zero for an in-progress /
// unsealed block, whose output is deferred to the seal).
type FlashblockOutputs struct {
	Root        common.Hash
	GasUsed     uint64
	ReceiptHash common.Hash
	Bloom       types.Bloom
	// BlockAccessListHash is zero for an in-progress block, whose access list is known only at the close.
	BlockAccessListHash common.Hash
}

// BuildFlashHeader constructs a flashblock header from its FIXED inputs, body, and (possibly zero) computed
// output side. The SINGLE header constructor for the flashblock flow so the in-progress and sealed headers
// stay byte-for-byte in lockstep. Moved from the cocoon driver into the execution half: the exec module owns
// the block body it maintains + executes, so it also owns the header derived from that body.
func BuildFlashHeader(in FlashblockInputs, txs [][]byte, out FlashblockOutputs) *types.Header {
	txHash := types.DeriveSha(types.BinaryTransactions(txs))
	wh := types.DeriveSha(types.Withdrawals(in.Withdrawals))
	var blockNum uint256.Int
	blockNum.SetUint64(in.Number)
	baseFee := in.BaseFee
	zeroBlobGas := uint64(0)
	pbbr := in.ParentBeaconBlockRoot
	reqHash := empty.RequestsHash
	return &types.Header{
		ParentHash:            in.Parent,
		UncleHash:             empty.UncleHash,
		Coinbase:              in.FeeRecipient,
		Root:                  out.Root,
		TxHash:                txHash,
		ReceiptHash:           out.ReceiptHash,
		Bloom:                 out.Bloom,
		Difficulty:            uint256.Int{},
		Number:                blockNum,
		GasLimit:              in.GasLimit,
		GasUsed:               out.GasUsed,
		Time:                  in.Timestamp,
		MixDigest:             in.PrevRandao,
		BaseFee:               &baseFee,
		WithdrawalsHash:       &wh,
		BlobGasUsed:           &zeroBlobGas,
		ExcessBlobGas:         &zeroBlobGas,
		ParentBeaconBlockRoot: &pbbr,
		RequestsHash:          &reqHash,
		Extra:                 slotExceededExtra(in.SlotExceeded, txs),
		SlotNumber:            in.SlotNumber,
		BlockAccessListHash:   accessListHash(in, out),
	}
}

// accessListSidecar is a sealed block's access list sidecar and the hash its header carries.
func accessListSidecar(list types.BlockAccessList, gasLimit uint64, txs int) (*types.BlockAccessListSidecar, common.Hash, error) {
	sidecar := types.NewBlockAccessListSidecar(list)
	if err := sidecar.ValidateForBlock(gasLimit, txs); err != nil {
		return nil, common.Hash{}, fmt.Errorf("block access list: %w", err)
	}
	h, err := sidecar.Hash()
	if err != nil {
		return nil, common.Hash{}, fmt.Errorf("hash block access list: %w", err)
	}
	return sidecar, h, nil
}

// accessListHash is the header's block access list hash, which a block carries from Amsterdam, as its slot number.
func accessListHash(in FlashblockInputs, out FlashblockOutputs) *common.Hash {
	if in.SlotNumber == nil {
		return nil
	}
	h := out.BlockAccessListHash
	return &h
}

// slotExceededExtra is the extra-data naming which of txs the block includes as slot-exceeded, by body
// position. A named transaction that is not in the body contributes nothing. The driver never names more
// than one header carries, so the cap here only keeps a header valid.
func slotExceededExtra(named []common.Hash, txs [][]byte) []byte {
	if len(named) == 0 {
		return nil
	}
	set := make(map[common.Hash]struct{}, len(named))
	for _, h := range named {
		set[h] = struct{}{}
	}
	var idx []int
	for i, rlp := range txs {
		if _, ok := set[crypto.Keccak256Hash(rlp)]; ok {
			idx = append(idx, i)
			if len(idx) == protocol.MaxSlotExceeded {
				break
			}
		}
	}
	extra, _ := protocol.EncodeSlotExceeded(idx)
	return extra
}

// snKeyExec identifies a tx by sender+nonce for in-body dedup (a resubmit under a new hash reuses the pair).
type snKeyExec struct {
	addr  accounts.Address
	nonce uint64
}

// flashBodyState is the exec-owned in-progress block body. The execution half maintains it across PreExecute
// rounds: the driver streams UNFILTERED committed txs, exec filters them against its own SD (drop stale /
// duplicate nonces) and keeps ONLY the applicable ones here — so the body it builds, inserts, and executes is
// the filtered set by construction. This is the fix for the "filter then throw the result away" bug: there is
// no second, externally-inserted unfiltered body. Guarded by flashMu.
type flashBodyState struct {
	mu   sync.Mutex
	num  uint64             // block number this body belongs to; 0 = none open
	body [][]byte           // filtered tx RLPs, in order
	seen map[snKeyExec]bool // (sender,nonce) already decided (kept OR dropped) — never re-filter/re-add
	// The in-progress block's IDENTITY + the inputs it was built under, so exec (not the driver) owns the
	// whole in-progress flashblock. The driver reads these via FlashblockState() instead of caching its own
	// ib* under ibMu; the OUTPUT root/receipts are the last pre-exec's computed values (the final sealed
	// values come from the CLOSE — SealBlock's returned block). Set on a successful PreExecute, cleared on
	// reset. This is what removes the driver-data-lock-vs-exec-semaphore deadlock class.
	// bodyNonce is the last nonce this body already holds per sender — the body's OWN record, so the filter
	// can tell whether a tx it is about to keep actually continues the body it is appending to. The frontier
	// SD answers "what nonce comes next in STATE"; the two must agree, and this is what catches them
	// disagreeing at the moment the gap is created rather than at replay time.
	bodyNonce   map[accounts.Address]uint64
	commitOrder bool
	valid       bool             // a PreExecute has validated for this in-progress block
	built       FlashblockInputs // the header inputs the current in-progress header was built under (attrs compare)
	hash        common.Hash      // the current in-progress header hash
	root        common.Hash      // last pre-exec computed state root (per-round; seal recomputes the final)
	receipts    int              // receipts accumulated across rounds (== body txs)
	parent      common.Hash
	rebuilding  rebuildOf
	changed     chan struct{}
}

// changedLocked returns a channel closed by the next reset or seal of the in-progress block.
func (f *flashBodyState) changedLocked() <-chan struct{} {
	if f.changed == nil {
		f.changed = make(chan struct{})
	}
	return f.changed
}

func (f *flashBodyState) signalLocked() {
	if f.changed != nil {
		close(f.changed)
		f.changed = nil
	}
}

// AssembleInProgress seals the CURRENT in-progress flashblock — block-end over its maintained SD (ValidateChain,
// ZERO body re-execution) — and returns the sealed header WITHOUT advancing the frontier or re-keying the fork.
// It is the NON-MUTATING seal a follower uses to verify a delivered newPayload against what it would itself
// produce (verifyNewPayload's pre-marker fallback). Returns (nil,false) when no valid in-progress flashblock is
// recorded. Acquires the semaphore. This is the verb that replaced the driver reading FlashblockState/-Body +
// ValidateChain to seal from mirrored ib* state.
func (e *ExecModule) AssembleInProgress(ctx context.Context) (*types.Header, bool, error) {
	if err := e.semaphore.Acquire(ctx, 1); err != nil {
		return nil, false, err
	}
	defer e.semaphore.Release(1)
	e.semTake("AssembleInProgress")
	defer e.semDrop()
	e.flash.mu.Lock()
	num, hash, valid := e.flash.num, e.flash.hash, e.flash.valid
	built := e.flash.built
	body := append([][]byte(nil), e.flash.body...)
	e.flash.mu.Unlock()
	if !valid || hash == (common.Hash{}) {
		return nil, false, nil
	}
	res, err := e.closePreExecutedLocked(ctx, hash, num)
	if err != nil {
		return nil, false, err
	}
	if res.ValidationStatus != ExecutionStatusSuccess {
		return nil, false, fmt.Errorf("AssembleInProgress: close status=%v err=%q", res.ValidationStatus, res.ValidationError)
	}
	out := FlashblockOutputs{Root: res.ComputedRoot, GasUsed: res.GasUsed, ReceiptHash: res.ReceiptHash, Bloom: res.Bloom}
	if built.SlotNumber != nil {
		if _, out.BlockAccessListHash, err = accessListSidecar(res.BlockAccessList, built.GasLimit, len(body)); err != nil {
			return nil, false, fmt.Errorf("AssembleInProgress: %w", err)
		}
	}
	sealed := BuildFlashHeader(built, body, out)
	return sealed, true, nil
}

// InProgressRoot returns the last pre-exec computed state root of the in-progress flashblock and whether one is
// valid — a test/inspection hook on exec (the owner of the state), not a driver-orchestration surface.
func (e *ExecModule) InProgressRoot() (common.Hash, bool) {
	e.flash.mu.Lock()
	defer e.flash.mu.Unlock()
	return e.flash.root, e.flash.valid
}

// InProgressReceiptCount returns the receipts accumulated across the in-progress flashblock's rounds (== body
// txs executed so far) — a test/inspection hook on exec.
func (e *ExecModule) InProgressReceiptCount() int {
	e.flash.mu.Lock()
	defer e.flash.mu.Unlock()
	return e.flash.receipts
}

// InProgressBlock returns the in-progress flashblock's current header hash + number + whether it is valid — a
// test/inspection hook on exec (the owner of the in-progress identity), used to drive a ValidateChain close.
func (e *ExecModule) InProgressBlock() (common.Hash, uint64, bool) {
	e.flash.mu.Lock()
	defer e.flash.mu.Unlock()
	return e.flash.hash, e.flash.num, e.flash.valid
}

// resetLocked starts a fresh in-progress body for block num.
func (f *flashBodyState) resetLocked(num uint64) {
	f.num = num
	f.body = nil
	f.seen = make(map[snKeyExec]bool)
	f.bodyNonce = make(map[accounts.Address]uint64)
	f.valid = false
	f.built = FlashblockInputs{}
	f.hash = common.Hash{}
	f.root = common.Hash{}
	f.receipts = 0
	f.parent = common.Hash{}
	f.signalLocked()
}

// PreExecuteFlashblock is the encapsulated execution half: the driver hands it the UNFILTERED committed tx
// stream for the in-progress block plus the consensus-owned header inputs; exec filters the stream against its
// own frontier SD, appends the survivors to the body it MAINTAINS, builds the header from that filtered body,
// inserts it, and pre-executes the new txs. Returns the current (filtered) body + its hash. The filter and the
// body it guards live together, so the inserted/executed/sealed body is always the filtered set — the driver
// no longer builds a body, computes a header, or calls InsertBlocks.
func (e *ExecModule) PreExecuteFlashblock(ctx context.Context, inputs FlashblockInputs, newTxRLPs [][]byte) (*types.RawBody, common.Hash, ValidationResult, error) {
	// THE ROUND IS THE INNER LOOP AND RUNS IN ITS OWN DOMAIN. It takes roundMu, never the module
	// semaphore: block assembly may hold that for as long as it needs and a round proceeds regardless.
	// See the roundMu declaration for what holding the semaphore here used to cost.
	// ⚠ INSTRUMENTED AND IT STAYS. A round still overruns its deadline by 30-105ms after moving off
	// the module semaphore, so the wait is somewhere else. lockMs is time queued on this domain (the
	// previous round, or a seal reconciling); workMs is the round itself. Deleting this measurement
	// once already produced a false "clean" reading.
	lockStart := time.Now()
	e.roundMu.Lock()
	lockWait := time.Since(lockStart)
	defer e.roundMu.Unlock()
	// A round that reads or replaces the canonical context shares it with newPayload and fork choice, which hold the
	// module semaphore; taken without waiting, since the semaphore is ordered before roundMu.
	if e.roundReachesCanonicalLocked(ctx, inputs) {
		if !e.semaphore.TryAcquire(1) {
			return nil, common.Hash{}, ValidationResult{ValidationStatus: ExecutionStatusBusy}, nil
		}
		defer e.semaphore.Release(1)
	}
	workStart := time.Now()
	body, h, vr, err := e.preExecuteFlashblockLocked(ctx, inputs, newTxRLPs)
	work := time.Since(workStart)
	if lockWait+work > 25*time.Millisecond {
		e.logger.Warn("[round-cost] where a round goes",
			"lockMs", lockWait.Milliseconds(), "workMs", work.Milliseconds(), "txs", len(newTxRLPs))
	}
	return body, h, vr, err
}

func (e *ExecModule) roundReachesCanonicalLocked(ctx context.Context, inputs FlashblockInputs) bool {
	if _, _, sd := e.preExec.Active(); sd == nil {
		return true
	}
	e.flash.mu.Lock()
	open := e.flash.num
	e.flash.mu.Unlock()
	if open != 0 && open < inputs.Number {
		return true
	}
	sealed := e.sealedAtLocked(ctx, inputs.Number)
	return sealed != nil && (sealed.ParentHash != inputs.Parent || sealed.Time != inputs.Timestamp)
}

// preExecuteFlashblockLocked is PreExecuteFlashblock's body with the caller ALREADY holding the round
// domain (e.roundMu), so SealBlock can open the successor flashblock (empty round) atomically inside its
// own hold. An outer caller that also holds e.semaphore takes them in that order — semaphore, then roundMu.
func (e *ExecModule) preExecuteFlashblockLocked(ctx context.Context, inputs FlashblockInputs, newTxRLPs [][]byte) (*types.RawBody, common.Hash, ValidationResult, error) {
	return e.accumulateFlashblockLocked(ctx, inputs, newTxRLPs, false)
}

// accumulateFlashblockLocked is the shared body of the accumulate and re-open paths. restore=true means the
// supplied transactions were ALREADY accepted into this block and are being replayed under corrected
// attributes, so they are restored verbatim instead of being re-filtered.
func (e *ExecModule) accumulateFlashblockLocked(ctx context.Context, inputs FlashblockInputs, newTxRLPs [][]byte, restore bool) (*types.RawBody, common.Hash, ValidationResult, error) {
	if h := e.postExecutedOn(inputs.Number, inputs.Parent); h != nil {
		return nil, common.Hash{}, ValidationResult{}, fmt.Errorf("%w: block %d %x", ErrPostExecuted, inputs.Number, h.Hash())
	}
	if restore {
		return e.reopenFlashblockLocked(ctx, inputs, newTxRLPs)
	}
	roundStart := time.Now()
	// A round for a height this node already sealed, under a different parent or slot, means the consensus
	// layer passed over that block and is asking for the height again. Orphan it first, or this round executes
	// into its state.
	if sealed := e.sealedAtLocked(ctx, inputs.Number); sealed != nil && (sealed.ParentHash != inputs.Parent || sealed.Time != inputs.Timestamp) {
		if parent := e.headerByHashLocked(ctx, inputs.Parent); parent != nil {
			e.orphanFromLocked(parent)
		}
	}
	// A round above the open block means that block was never sealed and the chain moved past it on another one.
	e.flash.mu.Lock()
	open := e.flash.num
	e.flash.mu.Unlock()
	if open != 0 && open < inputs.Number {
		if parent := e.headerByHashLocked(ctx, inputs.Parent); parent != nil {
			e.orphanAboveLocked(parent, open)
		}
	}
	e.flash.mu.Lock()
	if e.flash.num != inputs.Number {
		e.flash.resetLocked(inputs.Number)
		e.flash.parent = inputs.Parent
	}
	// ⚠ A ROUND MUST NOT SILENTLY RE-STAMP THE ATTRIBUTES. Every successful round writes e.flash.built =
	// inputs at the end of this function. If the proposer attributes moved on since the block opened, that
	// makes the stamp agree with the NEWEST round while the transactions already in the body executed under
	// the OLD values — a block whose header no longer describes its own execution, which no follower can
	// reproduce. The close cannot see it either: the stamp it compares has already been corrected. Report
	// it, so "did this happen?" is a count rather than an argument. ReconcileAttrs is what prevents it.
	if e.flash.valid && e.flash.num == inputs.Number && !sameProposerAttrs(e.flash.built, inputs) {
		e.logger.Warn("[attrs-restamp] round carries attributes the open block did not execute under",
			"block", inputs.Number, "bodyTxs", len(e.flash.body), "roundTxs", len(newTxRLPs),
			"builtTs", e.flash.built.Timestamp, "roundTs", inputs.Timestamp)
	}
	// Filter the incoming stream against the frontier SD nonce + in-body dedup, appending survivors. A tx below
	// the sender's frontier nonce is already sealed on the frontier (a DAG double-commit that straddled a block
	// boundary) — drop it and REMEMBER it (seen) so a re-drain does not reconsider it. This is where the stale
	// operator resolveBlock re-injection is removed, so it never reaches execution.
	kept, keptHashes, droppedHashes, err := e.filterStreamLocked(ctx, newTxRLPs)
	if err != nil {
		e.flash.mu.Unlock()
		return nil, common.Hash{}, ValidationResult{ValidationStatus: ExecutionStatusBusy}, err
	}
	// The round's transactions join the MAINTAINED body here, before they have executed — the header this
	// round builds and inserts has to carry them. So every path out of this function that does not commit
	// the round has to put the body back: the seal reads e.flash.body, and a body still carrying a round
	// that never executed seals transactions the state knows nothing about.
	roundBase := len(e.flash.body)
	e.flash.body = append(e.flash.body, kept...)
	body := append([][]byte(nil), e.flash.body...)
	e.flash.mu.Unlock()
	committed := false
	// stopped is set when the round committed only a PREFIX of what it was fed. See ExecutionStopped.
	var stopped *ExecutionStopped
	defer func() {
		if !committed {
			e.rollbackRound(inputs.Number, roundBase)
		}
	}()
	// Record this round's per-tx cost on EVERY path, including the ones that fail. The batch sizer's time
	// bound exists to predict precisely the rounds that overrun their budget, so those must be sampled —
	// recording only rounds that went on to seal left the window able to learn from the fast ones alone.
	defer func() { e.execCost.recordRoundTime(time.Since(roundStart), len(kept)) }()

	header := BuildFlashHeader(inputs, body, FlashblockOutputs{})
	hash := header.Hash()
	rawBlock := &types.RawBlock{Header: header, Body: &types.RawBody{Transactions: body, Withdrawals: inputs.Withdrawals}}
	vr, err := e.preExecuteLocked(ctx, rawBlock, func(txs [][]byte) *types.Header {
		return BuildFlashHeader(inputs, txs, FlashblockOutputs{})
	})
	// What the FILTER kept, which is the only honest answer to "how many of these went in".
	vr.RoundKept = len(kept)
	vr.RoundKeptHashes = keptHashes
	vr.RoundDroppedHashes = droppedHashes
	// A STOPPED round keeps what it executed. Everything past that is as if it had never been fed: out of
	// the maintained body, out of the header, and back to the caller to offer again.
	if err == nil && vr.ValidationStatus == ExecutionStatusSuccess && vr.AppliedTxs < len(body) {
		body = body[:vr.AppliedTxs]
		header = BuildFlashHeader(inputs, body, FlashblockOutputs{})
		hash = header.Hash()
		e.rollbackRound(inputs.Number, vr.AppliedTxs)
		// GAS-FULL does not come from the caller, so it is not in the caller's cancellation. It is the
		// one reason where the transaction at the boundary was EXCLUDED rather than never reached —
		// the block had no room for it — and the caller needs to know that to offer it again.
		reason := stopReasonOf(ctx)
		if vr.GasFull {
			reason = StopGasFull
		}
		stopped = &ExecutionStopped{
			Reason: reason, Num: inputs.Number, Txs: len(kept), Applied: vr.AppliedTxs - roundBase,
		}
		// The prefix is what stayed in the body; the rest was rolled back out of it.
		vr.RoundKept = stopped.Applied
		if stopped.Applied >= 0 && stopped.Applied <= len(keptHashes) {
			vr.RoundKeptHashes = keptHashes[:stopped.Applied]
		}
	}
	// A round that MERGED is committed, whatever the clock says. Its state is in the block, so reporting
	// it abandoned would requeue transactions the block already holds — and when there is a commit claim,
	// the caller saw it taken and is waiting for exactly this result.
	merged := err == nil && vr.ValidationStatus == ExecutionStatusSuccess
	// Otherwise, a round that ran out of the time its caller gave it is a DROP, not a failure, and it has
	// to be recognised BEFORE the verdict below: execution cut off mid-round reports the block as INVALID,
	// which is true of the half-executed body and says nothing about the transactions.
	//
	// Nothing is left behind: the deferred rollback takes the round's transactions back out of the body
	// and the staged state was closed rather than merged, so the block is exactly what it was before.
	if !merged && (errors.Is(err, ExecutionStopped{}) || ctx.Err() != nil) {
		// Applied is 0: this round kept nothing. The staged state was closed rather than merged, so
		// nothing it executed survives — see ExecutionStopped. A round that DID keep a prefix does not
		// come through here; it succeeded, and says how much it kept in `stopped` below.
		return nil, common.Hash{}, ValidationResult{}, ExecutionStopped{
			Reason: stopReasonOf(ctx), Num: inputs.Number, Txs: len(kept),
		}
	}
	if err != nil {
		return nil, common.Hash{}, vr, err
	}
	// A BadBlock round comes back with a NIL error — the status carries the verdict. Falling through on it
	// recorded the round as valid below with root 0x00…, receipts 0, and a hash over a body whose transactions
	// never executed: the in-progress block was adopted CORRUPT, and only the fork choice ever said so
	// ("invalid gasUsed: have N, gasLimit M"). The verdict IS the error.
	if vr.ValidationStatus != ExecutionStatusSuccess {
		return nil, common.Hash{}, vr, fmt.Errorf("accumulateFlashblock: num=%d roundTxs=%d status=%v verr=%q",
			inputs.Number, len(kept), vr.ValidationStatus, vr.ValidationError)
	}
	{
		var forkTxNum, curTxNum uint64
		if _, _, esd := e.preExec.Active(); esd != nil {
			forkTxNum = esd.TxNum()
		}
		if e.currentContext != nil {
			curTxNum = e.currentContext.TxNum()
		}
		e.logger.Debug("[TRACE-preexec] round", "block", inputs.Number,
			"roundKept", len(kept), "bodyLen", len(body), "forkTxNum", forkTxNum, "curTxNum", curTxNum,
			"receipts", vr.FlashblockReceiptCount, "gasUsed", vr.GasUsed, "gasLimit", inputs.GasLimit, "status", vr.ValidationStatus, "root", vr.ComputedRoot)
	}
	// Exec OWNS the in-progress state: record identity + outputs so the driver reads them via FlashblockState()
	// instead of caching ib* under ibMu. (num/body are already maintained above.)
	e.flash.mu.Lock()
	if e.flash.num == inputs.Number {
		e.flash.valid = true
		e.flash.built = inputs
		e.flash.hash = hash
		e.flash.root = vr.ComputedRoot
		e.flash.receipts = vr.FlashblockReceiptCount
	}
	e.flash.mu.Unlock()
	// ⚠ FILTER-KEPT IS NOT EXECUTED, AND THE DIFFERENCE IS WHERE A RE-OFFER COMES FROM. The filter's
	// survivors join the maintained body BEFORE they run; a stopped round commits only a prefix and
	// rollbackRound takes the rest back out, so those transactions return and are offered again.
	// RoundKeptHashes is the prefix that actually applied, so this is the stage that means "executed".
	if txtrace.On() {
		for _, h := range vr.RoundKeptHashes {
			if txtrace.Known(h) {
				txtrace.Record(txtrace.ExecCommitted, 0, h, inputs.Number, 1)
			}
		}
	}
	committed = true
	// The round succeeded AND was stopped: it committed the prefix it executed and the caller takes the
	// rest back. The error says which, and how many — there is nothing for the caller to work out from a
	// body length it never sees.
	if stopped != nil {
		return &types.RawBody{Transactions: body, Withdrawals: inputs.Withdrawals}, hash, vr, *stopped
	}
	return &types.RawBody{Transactions: body, Withdrawals: inputs.Withdrawals}, hash, vr, nil
}

// rollbackRound returns the maintained body to `base`, undoing this round's append. Guarded on the block
// number so a round that outlived its block cannot truncate its successor's body.
func (e *ExecModule) rollbackRound(number uint64, base int) {
	e.flash.mu.Lock()
	defer e.flash.mu.Unlock()
	if e.flash.num != number || len(e.flash.body) <= base {
		return
	}
	dropped := len(e.flash.body) - base
	// The filter's record of the body has to come back with the body. A (sender,nonce) left marked `seen`
	// is one the block can never be offered again — the filter treats seen as DECIDED and never reconsiders
	// it — and a bodyNonce left pointing past the body makes the next round's continuity check read off
	// transactions that are no longer there. Both used to be left behind, which only did not show because a
	// rolled-back round took the whole block's remaining fill with it.
	e.forgetBodyLocked(e.flash.body[base:])
	e.flash.body = e.flash.body[:base]
	e.rebuildBodyNoncesLocked()
	e.logger.Debug("[intra-block] round rolled back out of the body", "block", number, "dropped", dropped, "bodyLen", base)
}

// senderOf resolves a raw transaction's sender, from the transaction itself or by recovery.
func (e *ExecModule) senderOf(rlp []byte) (accounts.Address, uint64, bool) {
	tx, derr := types.DecodeTransaction(rlp)
	if derr != nil {
		return accounts.Address{}, 0, false
	}
	s, ok := tx.GetSender()
	if !ok {
		if rec, serr := types.LatestSignerForChainID(e.config.ChainID).Sender(tx); serr == nil {
			s, ok = rec, true
		}
	}
	return s, tx.GetNonce(), ok
}

// forgetBodyLocked un-decides the transactions in txs, so the filter may consider them again.
func (e *ExecModule) forgetBodyLocked(txs [][]byte) {
	for _, rlp := range txs {
		if s, nonce, ok := e.senderOf(rlp); ok {
			delete(e.flash.seen, snKeyExec{addr: s, nonce: nonce})
		}
	}
}

// rebuildBodyNoncesLocked recomputes the per-sender last body nonce from the body itself, which is the only
// place it can be read honestly once the body has changed length.
func (e *ExecModule) rebuildBodyNoncesLocked() {
	e.flash.bodyNonce = make(map[accounts.Address]uint64, len(e.flash.bodyNonce))
	for _, rlp := range e.flash.body {
		if s, nonce, ok := e.senderOf(rlp); ok {
			e.flash.bodyNonce[s] = nonce
		}
	}
}

// reopenFlashblockLocked re-opens the CURRENT block under corrected attributes, restoring a body that was
// ALREADY accepted into it.
//
// The body is restored VERBATIM. Re-running the stream filter over it would re-adjudicate transactions that
// were admitted rounds ago, against whichever generation happens to be active at this instant — and the
// re-open has just abandoned the one they were executed into. When that read resolves to a state where they
// are already applied they are judged "stale" and dropped, the block seals without them, and because the
// driver has already taken them off its backlog they are lost outright: observed as a block handed txs=1
// sealing sealedTxs=0, with a single trailing transaction that could then never mine. Membership was decided
// when the transaction was first accepted; a header correction must not revisit it.
//
// Caller holds e.semaphore. e.flash.seen and bodyNonce are rebuilt from the restored body so a later
// accumulation round still dedups against it.
func (e *ExecModule) reopenFlashblockLocked(ctx context.Context, inputs FlashblockInputs, body [][]byte) (*types.RawBody, common.Hash, ValidationResult, error) {
	e.flash.mu.Lock()
	e.flash.resetLocked(inputs.Number)
	e.flash.parent = inputs.Parent
	signer := types.LatestSignerForChainID(e.config.ChainID)
	for _, rlp := range body {
		tx, derr := types.DecodeTransaction(rlp)
		if derr != nil {
			continue
		}
		s, ok := tx.GetSender()
		if !ok {
			if rec, serr := signer.Sender(tx); serr == nil {
				s, ok = rec, true
			}
		}
		if ok {
			e.flash.seen[snKeyExec{addr: s, nonce: tx.GetNonce()}] = true
			e.flash.bodyNonce[s] = tx.GetNonce()
		}
	}
	e.flash.body = append([][]byte(nil), body...)
	restored := append([][]byte(nil), e.flash.body...)
	e.flash.mu.Unlock()

	header := BuildFlashHeader(inputs, restored, FlashblockOutputs{})
	hash := header.Hash()
	rawBlock := &types.RawBlock{Header: header, Body: &types.RawBody{Transactions: restored, Withdrawals: inputs.Withdrawals}}
	vr, err := e.preExecuteLocked(ctx, rawBlock, nil)
	if err != nil {
		return nil, common.Hash{}, vr, err
	}
	// Same as the accumulate path: a BadBlock status arrives with a nil error, and recording it as valid
	// would publish a re-opened block whose restored body never executed.
	if vr.ValidationStatus != ExecutionStatusSuccess {
		return nil, common.Hash{}, vr, fmt.Errorf("reopenFlashblock: num=%d restoredTxs=%d status=%v verr=%q",
			inputs.Number, len(restored), vr.ValidationStatus, vr.ValidationError)
	}
	e.logger.Info("[execmodule] block re-opened under corrected attributes", "block", inputs.Number,
		"restoredTxs", len(restored), "receipts", vr.FlashblockReceiptCount, "status", vr.ValidationStatus)
	e.flash.mu.Lock()
	if e.flash.num == inputs.Number {
		e.flash.valid = true
		e.flash.built = inputs
		e.flash.hash = hash
		e.flash.root = vr.ComputedRoot
		e.flash.receipts = vr.FlashblockReceiptCount
	}
	e.flash.mu.Unlock()
	return &types.RawBody{Transactions: restored, Withdrawals: inputs.Withdrawals}, hash, vr, nil
}

// filterStreamLocked filters newTxRLPs against the frontier SD account nonces (sequencing per sender across the
// batch), dropping stale (nonce below the account's frontier nonce) and duplicate (sender,nonce already
// decided) candidates, and RECORDS every decided (sender,nonce) in seen so a re-drain is never reconsidered.
// Caller holds e.flash.mu. Returns the survivors in order. Reuses filterCandidatesByNonce's sequencing via the
// frontier state reader.
func (e *ExecModule) filterStreamLocked(ctx context.Context, newTxRLPs [][]byte) ([][]byte, []common.Hash, []common.Hash, error) {
	if len(newTxRLPs) == 0 {
		return nil, nil, nil, nil
	}
	reader, closeReader, err := e.frontierStateReader(ctx)
	if err != nil {
		return nil, nil, nil, err
	}
	defer closeReader()
	signer := types.LatestSignerForChainID(e.config.ChainID)

	// The frontier nonce, advanced by what this in-progress body already holds for the sender.
	nextNonce := func(a accounts.Address) uint64 {
		if n, ok := e.flash.bodyNonce[a]; ok {
			return n + 1
		}
		if acc, aerr := reader.ReadAccountData(a); aerr == nil && acc != nil {
			return acc.Nonce
		}
		return 0
	}

	cands, nBad := decodeCandidates(newTxRLPs, signer)
	if !e.flash.commitOrder {
		cands = orderBySenderNonce(cands)
	}
	traceOn := txtrace.On()
	v := judgeInCommitOrder(cands, nextNonce, e.flash.seen, func(c txCandidate, outcome judgement, exp uint64) {
		s := c.sender
		tracked := traceOn && txtrace.Tracks(s.Value().String())
		switch outcome {
		case judgedStale:
			if tracked {
				txtrace.Record(txtrace.ExecStale, c.nonce, c.hash, exp, 2)
			}
			srcKind, srcBlock := "canonical", uint64(0)
			if _, n, sd := e.preExec.Active(); sd != nil {
				srcKind, srcBlock = "preexec", n
			}
			e.logger.Warn("[TRACE-filter] STALE drop", "block", e.flash.num, "sender", s,
				"nonce", c.nonce, "exp", exp, "src", srcKind, "srcBlock", srcBlock)
		case judgedFuture:
			if tracked {
				txtrace.Record(txtrace.ExecFuture, c.nonce, c.hash, exp, 2)
			}
		case judgedKept:
			if prev, have := e.flash.bodyNonce[s]; have && c.nonce != prev+1 {
				e.logger.Error("[BODY-AUDIT] filter kept a tx that does not continue the body",
					"block", e.flash.num, "sender", s, "lastInBody", prev, "keeping", c.nonce,
					"stateNext", exp, "bodyLen", len(e.flash.body))
			}
			if tracked {
				txtrace.Record(txtrace.ExecFiltered, c.nonce, c.hash, uint64(e.flash.num), 1)
			}
			e.flash.bodyNonce[s] = c.nonce
		}
	})
	nStale, nFuture, nSeen := v.stale, v.future, v.seen
	survivors := make([][]byte, 0, len(v.kept))
	keptHashes := make([]common.Hash, 0, len(v.kept))
	for _, c := range v.kept {
		survivors = append(survivors, c.rlp)
		keptHashes = append(keptHashes, c.hash)
	}
	droppedHashes := v.decidedAgainst(e.flash.commitOrder)
	if nStale+nFuture+nSeen+nBad > 0 {
		// ⚠ IS THE STREAM ORDERED? A contiguous sequence from one sender, delivered in order, must produce
		// no future nonces at all. These name what the round was actually offered against what execution
		// expected, so "the stream is ordered" is a measurement rather than an assumption.
		// ⚠ A ROUND MIXES SENDERS, SO THERE IS NO SINGLE NONCE RANGE. This printed cands[0] and
		// cands[last] as "firstNonce"/"lastNonce", which reads as a window but is just two unrelated
		// senders' nonces — it produced lines like firstNonce=4650 lastNonce=318 and invited exactly
		// the wrong reading. A nonce only means anything beside the sender it belongs to, so the gap
		// is reported for ONE sender: the worst offender, and how far ahead it is.
		senders := make(map[accounts.Address]struct{}, len(cands))
		var futSender accounts.Address
		var futNonce, futExp, futGap uint64
		for _, c := range cands {
			senders[c.sender] = struct{}{}
			if exp := nextNonce(c.sender); c.nonce > exp && c.nonce-exp > futGap {
				futSender, futNonce, futExp, futGap = c.sender, c.nonce, exp, c.nonce-exp
			}
		}
		e.logger.Info("[TRACE-filter] round", "block", e.flash.num, "in", len(newTxRLPs),
			"kept", len(survivors), "stale", nStale, "future", nFuture, "seen", nSeen, "undecodable", nBad,
			"senders", len(senders), "worstFutureSender", futSender, "itsNonce", futNonce,
			"itsExpected", futExp, "aheadBy", futGap)
	}

	// ⚠ EXECUTION'S HALF OF THE CONSERVATION CHECK: everything offered to exec, and everything that
	// came out the far side into a body. A per-round line cannot show a stream that is re-offered
	// forever — 4,034 deferred every block reads the same as 4,034 new arrivals — so the running
	// totals are what separate "the work is arriving" from "the same work is going round again".
	e.censusOffered += uint64(len(newTxRLPs))
	e.censusKept += uint64(len(survivors))
	e.censusStale += uint64(nStale)
	e.censusFuture += uint64(nFuture)
	e.censusSeen += uint64(nSeen)
	// ⚠ OFFERINGS ARE NOT TRANSACTIONS, and only the distinct counts can be reconciled against what
	// was submitted. 14,766,923 offerings for a 4,800 burst is ~3,000 presentations of the same work;
	// against the cumulative total alone that is indistinguishable from 14.7M arrivals. The sets are
	// ⚠ THE DISTINCT SETS ARE UNBOUNDED AND DO NOT SHIP ENABLED. One entry per distinct transaction,
	// never pruned — fine for a burst rig, a leak on a long-running node, and this one already has an
	// OOM problem of its own. They answer "offerings versus transactions", which only a diagnostic run
	// asks, so they are allocated only when tracing is on. The cumulative scalars above cost nothing
	// and stay.
	if !txtrace.On() {
		return survivors, keptHashes, droppedHashes, nil
	}
	if e.censusOfferedSet == nil {
		e.censusOfferedSet = make(map[common.Hash]struct{})
		e.censusKeptSet = make(map[common.Hash]struct{})
		e.censusBySender = make(map[accounts.Address]senderCensus)
	}
	// ⚠ SPLIT BY SENDER, BECAUSE THE SENDERS ARE NOT DOING THE SAME THING. The burst is one sponsor's
	// ordered run; the coin work is many one-time accounts with a nonce or two each. Added together
	// they produce a funnel that describes neither — "4,800 submitted, 1,432 kept" cannot be checked
	// against a total that also holds every coin transaction. Per sender, how far each one's work got
	// is a fact; in aggregate it is an average over two unrelated populations.
	kept := make(map[common.Hash]struct{}, len(keptHashes))
	for _, h := range keptHashes {
		kept[h] = struct{}{}
		e.censusKeptSet[h] = struct{}{}
	}
	for _, c := range cands {
		if _, dup := e.censusOfferedSet[c.hash]; !dup {
			e.censusOfferedSet[c.hash] = struct{}{}
			s := e.censusBySender[c.sender]
			s.offered++
			if !s.haveOffered || c.nonce > s.maxOffered {
				s.maxOffered, s.haveOffered = c.nonce, true
			}
			e.censusBySender[c.sender] = s
		}
		if _, ok := kept[c.hash]; ok {
			s := e.censusBySender[c.sender]
			s.kept++
			if !s.haveKept || c.nonce > s.maxKept {
				s.maxKept, s.haveKept = c.nonce, true
			}
			e.censusBySender[c.sender] = s
		}
	}
	if e.censusOffered-e.censusLastLogged >= 10_000 {
		e.censusLastLogged = e.censusOffered
		e.logger.Warn("[exec-census] offered in, kept out",
			"offerings", e.censusOffered, "distinctOffered", len(e.censusOfferedSet),
			"kept", e.censusKept, "distinctKept", len(e.censusKeptSet),
			"reofferFactor", e.censusOffered/uint64(max(len(e.censusOfferedSet), 1)),
			"stale", e.censusStale, "future", e.censusFuture, "seen", e.censusSeen,
			"senders", len(e.censusBySender), "topSenders", e.censusBySenderSummary(4))
	}
	return survivors, keptHashes, droppedHashes, nil
}

// auditSealedBody checks that the block just sealed can actually be RE-EXECUTED from its parent state, which
// is what a follower, a resync, and receipt derivation all do. Two things must hold: each sender's nonces are
// contiguous in body order, and the post-seal account nonce equals that sender's last body nonce + 1. A
// violation means the state advanced by transactions the body does not record — the block seals, but replaying
// it fails with "nonce too high". Cheap (one pass over the body plus one account read per distinct sender) and
// it names the block and sender, so the failure is reported where it is created rather than at replay.
func (e *ExecModule) auditSealedBody(ctx context.Context, number uint64, txs types.Transactions) {
	if len(txs) == 0 {
		return
	}
	signer := types.LatestSignerForChainID(e.config.ChainID)
	type span struct {
		first, last uint64
		count       int
	}
	seq := make(map[accounts.Address]*span)
	for i, tx := range txs {
		s, ok := tx.GetSender()
		if !ok {
			if rec, serr := signer.Sender(tx); serr == nil {
				s, ok = rec, true
			}
		}
		if !ok {
			continue
		}
		n := tx.GetNonce()
		sp, have := seq[s]
		if !have {
			seq[s] = &span{first: n, last: n, count: 1}
			continue
		}
		if n != sp.last+1 {
			e.logger.Error("[BODY-AUDIT] nonce gap inside the sealed body",
				"block", number, "sender", s, "prev", sp.last, "got", n, "idx", i, "bodyTxs", len(txs))
		}
		sp.last = n
		sp.count++
	}

	_, _, sd := e.preExec.Active()
	if sd == nil {
		return
	}
	roTx, err := e.db.BeginTemporalRo(ctx)
	if err != nil {
		return
	}
	defer roTx.Rollback()
	var reader state.StateReader
	if ov := sd.BlockOverlay(); ov != nil {
		ov.UpdateTxn(roTx)
		reader = state.NewReaderV3(sd.AsGetter(ov))
	} else {
		reader = state.NewReaderV3(sd.AsGetter(roTx))
	}
	for addr, sp := range seq {
		acc, aerr := reader.ReadAccountData(addr)
		if aerr != nil || acc == nil {
			continue
		}
		if acc.Nonce != sp.last+1 {
			e.logger.Error("[BODY-AUDIT] state nonce disagrees with the sealed body",
				"block", number, "sender", addr, "stateNonce", acc.Nonce,
				"bodyFirst", sp.first, "bodyLast", sp.last, "bodyCount", sp.count, "bodyTxs", len(txs))
		}
	}
}

// frontierStateReader opens a StateReader over the current frontier (the in-progress extending-fork SD when
// present, else the canonical head) so the stream filter reads the SAME account nonces execution will see.
// Returns the reader plus a cleanup that rolls back the borrowed tx.
func (e *ExecModule) frontierStateReader(ctx context.Context) (state.StateReader, func(), error) {
	roTx, err := e.db.BeginTemporalRo(ctx)
	if err != nil {
		return nil, func() {}, err
	}
	// Read the SAME accumulated state execution will build on — the in-progress block's own SD — so the
	// filter sees the nonces already applied on the frontier. Reading the lagging canonical DB here would
	// make a valid next-nonce tx look like a future gap and be wrongly dropped.
	var sd *execctx.SharedDomains
	if _, _, activeSD := e.preExec.Active(); activeSD != nil {
		sd = activeSD
	} else {
		sd = e.currentContext
	}
	if sd == nil {
		// No in-progress or canonical SD yet (the very first block): read genesis/canonical state straight off
		// the DB tx (a TemporalTx is itself a TemporalGetter). A fresh account reads nonce 0 — correct base.
		return state.NewReaderV3(execctx.NewTemporalTxStateGetter(roTx)), func() { roTx.Rollback() }, nil
	}
	ov := sd.BlockOverlay()
	if ov != nil {
		ov.UpdateTxn(roTx)
		return state.NewReaderV3(sd.AsGetter(ov)), func() { roTx.Rollback() }, nil
	}
	return state.NewReaderV3(sd.AsGetter(roTx)), func() { roTx.Rollback() }, nil
}

type txCandidate struct {
	rlp    []byte
	hash   common.Hash
	sender accounts.Address
	nonce  uint64
}

// decodeCandidates decodes a round's transactions in the order offered, counting those it cannot decode or attribute.
func decodeCandidates(newTxRLPs [][]byte, signer *types.Signer) ([]txCandidate, int) {
	cands := make([]txCandidate, 0, len(newTxRLPs))
	bad := 0
	for _, rlp := range newTxRLPs {
		tx, derr := types.DecodeTransaction(rlp)
		if derr != nil {
			bad++
			continue
		}
		s, ok := tx.GetSender()
		if !ok {
			if rec, serr := signer.Sender(tx); serr == nil {
				s, ok = rec, true
			}
		}
		if !ok {
			bad++
			continue
		}
		cands = append(cands, txCandidate{rlp: rlp, hash: tx.Hash(), sender: s, nonce: tx.GetNonce()})
	}
	return cands, bad
}

type judgement int

const (
	judgedKept judgement = iota
	judgedStale
	judgedFuture
	judgedSeen
)

type commitOrderVerdict struct {
	kept                []txCandidate
	dropped             []common.Hash
	deferred            []common.Hash
	stale, future, seen int
}

// judgeInCommitOrder judges candidates strictly in the order given, so every node reaches the same body from the
// same commit order. A gapped nonce is deferred and left out of seen, so it may be offered again after its predecessor.
func judgeInCommitOrder(cands []txCandidate, expected func(accounts.Address) uint64, seen map[snKeyExec]bool,
	note func(txCandidate, judgement, uint64)) commitOrderVerdict {
	var v commitOrderVerdict
	next := make(map[accounts.Address]uint64)
	expect := func(a accounts.Address) uint64 {
		if n, ok := next[a]; ok {
			return n
		}
		return expected(a)
	}
	for _, c := range cands {
		k := snKeyExec{addr: c.sender, nonce: c.nonce}
		exp := expect(c.sender)
		outcome := judgedKept
		switch {
		case seen[k]:
			outcome = judgedSeen
			v.seen++
		case c.nonce < exp:
			outcome = judgedStale
			seen[k] = true
			v.stale++
		case c.nonce > exp:
			outcome = judgedFuture
			v.future++
			v.deferred = append(v.deferred, c.hash)
		default:
			seen[k] = true
			next[c.sender] = exp + 1
			v.kept = append(v.kept, c)
		}
		if outcome == judgedStale || outcome == judgedSeen {
			v.dropped = append(v.dropped, c.hash)
		}
		if note != nil {
			note(c, outcome, exp)
		}
	}
	return v
}

// BuilderNonces is the highest nonce per sender that the in-progress block body already holds. The txpool
// needs it because its own view of a sender tracks the COMMITTED head: until this block seals, every
// transaction behind the ones taken here reads as nonce-gapped and will not be handed back to the feed.
// See TxPool.OnBuilderNonces.
// ⚠ KEYED BY common.Address, NOT accounts.Address. The body indexes senders by the interned
// accounts.Address, which is a distinct type (unique.Handle[common.Address]) — and the consumer reaches
// this through a type assertion, so returning the interned form does not fail to compile, it fails to
// MATCH, and the caller silently does nothing. That cost a whole run: the pool went on withholding and
// the drain log looked exactly as it had before the fix.
func (e *ExecModule) BuilderNonces() map[common.Address]uint64 {
	e.flash.mu.Lock()
	defer e.flash.mu.Unlock()
	if len(e.flash.bodyNonce) == 0 {
		return nil
	}
	out := make(map[common.Address]uint64, len(e.flash.bodyNonce))
	for a, n := range e.flash.bodyNonce {
		out[a.Value()] = n
	}
	return out
}

// senderCensus is how far one sender's work got: offered to execution, and accepted into a body.
//
// ⚠ THE COUNTS SAY HOW MUCH, THE NONCES SAY HOW FAR. For an ordered run from one sponsor those are
// different questions: 1,400 of 4,800 kept is consistent both with a stream that got 1,400 deep and
// stopped, and with one that took scattered transactions and left holes everywhere. The high-water
// nonce at each boundary distinguishes them, and the gap between boundaries is where it stalled.
type senderCensus struct {
	offered, kept         int
	maxOffered, maxKept   uint64
	haveOffered, haveKept bool
}

// censusBySenderSummary names the busiest senders and how much of their work execution took.
func (e *ExecModule) censusBySenderSummary(n int) string {
	type row struct {
		a accounts.Address
		c senderCensus
	}
	rows := make([]row, 0, len(e.censusBySender))
	for a, c := range e.censusBySender {
		rows = append(rows, row{a, c})
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].c.offered > rows[j].c.offered })
	var b strings.Builder
	for i, r := range rows {
		if i >= n {
			break
		}
		if i > 0 {
			b.WriteString(" ")
		}
		fmt.Fprintf(&b, "%s:kept=%d/%d,maxNonce=%d/%d", r.a.Value(),
			r.c.kept, r.c.offered, r.c.maxKept, r.c.maxOffered)
	}
	if b.Len() == 0 {
		return "none"
	}
	return b.String()
}

// decidedAgainst names the candidates the caller must stop offering; under commit-order execution a gapped nonce
// is among them, since its place in the order has passed.
func (v commitOrderVerdict) decidedAgainst(commitOrder bool) []common.Hash {
	if !commitOrder {
		return v.dropped
	}
	return append(slices.Clone(v.dropped), v.deferred...)
}

// orderBySenderNonce puts each sender's transactions in nonce order, keeping senders in the order they first appear.
func orderBySenderNonce(cands []txCandidate) []txCandidate {
	rank := make(map[accounts.Address]int, len(cands))
	for _, c := range cands {
		if _, ok := rank[c.sender]; !ok {
			rank[c.sender] = len(rank)
		}
	}
	out := slices.Clone(cands)
	sort.SliceStable(out, func(i, j int) bool {
		if rank[out[i].sender] != rank[out[j].sender] {
			return rank[out[i].sender] < rank[out[j].sender]
		}
		return out[i].nonce < out[j].nonce
	})
	return out
}

// RebuildFlashblock re-executes the in-progress block from body alone, discarding everything else it executed.
func (e *ExecModule) RebuildFlashblock(ctx context.Context, inputs FlashblockInputs, body [][]byte) (ValidationResult, error) {
	if err := e.semaphore.Acquire(ctx, 1); err != nil {
		return ValidationResult{}, err
	}
	defer e.semaphore.Release(1)
	e.roundMu.Lock()
	defer e.roundMu.Unlock()
	e.flash.mu.Lock()
	e.flash.rebuilding = rebuildOf{number: inputs.Number, parent: inputs.Parent}
	e.flash.mu.Unlock()
	defer func() {
		e.flash.mu.Lock()
		e.flash.rebuilding = rebuildOf{}
		e.flash.signalLocked()
		e.flash.mu.Unlock()
	}()
	e.abandonExtendingForkLocked()
	_, _, vr, err := e.accumulateFlashblockLocked(ctx, inputs, body, len(body) > 0)
	return vr, err
}

// AbandonFlashblock drops the in-progress block, so a newPayload waiting on its height executes the agreed block.
func (e *ExecModule) AbandonFlashblock(ctx context.Context) error {
	// A seal executes into the in-progress generation without the semaphore, so it is excluded by its own lock.
	e.assembleMu.Lock()
	defer e.assembleMu.Unlock()
	if err := e.semaphore.Acquire(ctx, 1); err != nil {
		return err
	}
	defer e.semaphore.Release(1)
	e.roundMu.Lock()
	defer e.roundMu.Unlock()
	e.preExec.AbandonInProgress()
	e.flash.mu.Lock()
	e.flash.resetLocked(0)
	e.flash.mu.Unlock()
	return nil
}

type rebuildOf struct {
	number uint64
	parent common.Hash
}
