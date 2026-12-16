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

package txpool

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"sort"
	"time"

	"github.com/holiman/uint256"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv/kvcache"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/txnprovider/txpool/txpoolcfg"
)

// frameReservation prevents pooled transactions from promising the same payer
// balance more than once. Reservations are protected by the pool lock.
type frameReservation struct {
	cost       uint256.Int
	paymasters uint64
}

// A state-dependent rejection applies only to the generation that produced it.
// A cached sender conflict can be reused only while the blocking hash is pooled.
// Cache access and membership checks require the pool lock. A copied rejection
// can be compared with a captured generation after unlocking.
type frameRejection struct {
	generation uint64
	blocker    common.Hash
	reason     txpoolcfg.DiscardReason
}

func (r frameRejection) applies(p *TxPool, generation uint64) bool {
	if r.blocker != (common.Hash{}) {
		_, pooled := p.byHash[string(r.blocker[:])]
		return pooled
	}
	return r.generation == generation
}

func (r frameRejection) appliesToHead(generation uint64) bool {
	return r.blocker == (common.Hash{}) && r.generation == generation
}

// cacheFrameAdmissionRejection records a rejection for the current generation
// while the caller holds the pool lock. If the hash is pooled, caching a rejected
// copy could make revalidation discard the original frame.
func (p *TxPool) cacheFrameAdmissionRejection(hash string, generation uint64, reason txpoolcfg.DiscardReason) {
	if generation == p.stateGeneration && p.byHash[hash] == nil {
		p.frameRejections.Add(hash, frameRejection{generation: generation, reason: reason})
	}
}

// RejectFramePrefix caches a prefix policy rejection for gossip deduplication.
// The rejection depends only on the transaction, so it remains valid across state changes.
func (p *TxPool) RejectFramePrefix(hash common.Hash) {
	p.lock.Lock()
	defer p.lock.Unlock()
	p.discardReasonsLRU.Add(string(hash[:]), txpoolcfg.InvalidFrame)
}

type frameValidationResult struct {
	validation  *protocol.FrameValidation
	blocker     *metaTxn                // the pooled entry that prevented simulation
	reason      txpoolcfg.DiscardReason // NotSet means this stage found no rejection.
	headChanged bool
}

// frameRevalidationBatch ties parked entries to the pool's state view while
// their backend validation runs outside the pool lock.
type frameRevalidationBatch struct {
	generation uint64
	blockHash  common.Hash
	parked     []*metaTxn
}

var errFrameStateChanged = errors.New("frame validation state changed")

// A simulation batch shares one deadline, including waits for the gate and head changes.
// Queue and state-recovery waits do not consume it; admission starts a fresh budget
// after recovery. Startup validates one restored frame per batch so earlier frames
// cannot exhaust later budgets.
const frameValidationTimeout = 5 * time.Second

// Restore frames before ordinary transactions so their parked entries protect
// nonce successors until validation finishes outside the pool lock.
// The caller must hold the pool lock to read the local transaction history.
func (p *TxPool) splitRestoredTxns(txns TxnSlots) (ordinary, frames TxnSlots) {
	for i, txn := range txns.Txns {
		// Replayed notifications must not apply admission penalties to pooled transactions.
		if p.byHash[string(txn.IDHash[:])] != nil {
			continue
		}
		isLocal := p.isLocalLRU.Contains(string(txn.IDHash[:]))
		if txn.TxType() == FrameTxnType {
			frames.Append(txn, txns.Senders.At(i), isLocal)
		} else {
			ordinary.Append(txn, txns.Senders.At(i), isLocal)
		}
	}
	return ordinary, frames
}

// restoreFramesLocked queues rows that fail local admission checks for deletion
// on the next flush. Frames that pass stay indexed and unselectable while awaiting
// simulation, even if the backend is unavailable. Payer funds are reserved only
// after successful validation. The caller holds the pool lock.
func (p *TxPool) restoreFramesLocked(blockNum uint64, txns TxnSlots) (parked []*metaTxn) {
	var announcements Announcements
	cells := make(blobCells)
	for i, txn := range txns.Txns {
		if p.byHash[string(txn.IDHash[:])] != nil {
			continue
		}
		sender, isLocal := txns.Senders.AddressAt(i), txns.IsLocal[i]
		txn.SenderID, txn.Traced = p.senders.getOrCreateID(sender, p.logger)
		reason := p.validateFrame(txn, isLocal)
		if reason == txpoolcfg.Success && txn.HasBlobs() {
			reason = p.validateBlobTxn(txn, isLocal, &admissionView{})
			if reason == txpoolcfg.Success {
				reason = p.validateBlobSidecar(txn, cells)
			}
		}
		if reason == txpoolcfg.Success {
			txn.frameValidation = nil
			mt := newMetaTxn(txn, isLocal, blockNum)
			if reason = p.addLocked(mt, &announcements, cells); reason == txpoolcfg.NotSet {
				p.senderLastActivity[txn.SenderID] = blockNum
				p.frameAccountsToRefresh[sender] = struct{}{}
				parked = append(parked, mt)
				continue
			}
		}
		p.deletedTxns = append(p.deletedTxns, newMetaTxn(&TxnSlot{IDHash: txn.IDHash, SenderID: txn.SenderID}, false, 0))
	}
	return parked
}

func (p *TxPool) parkedFrame(senderID uint64) *metaTxn {
	frame := p.all.senderIDFrameTxn[senderID]
	if frame == nil || frame.currentSubPool != 0 {
		return nil
	}
	return frame
}

func (p *TxPool) validateFrame(txn *TxnSlot, isLocal bool) txpoolcfg.DiscardReason {
	if !p.isBogota() {
		return txpoolcfg.TypeNotActivated
	}
	frame := txn.Txn.(*types.FrameTransaction)
	// Check the validation-prefix gas budget before running any native verifier.
	if err := protocol.ValidateFrameTransactionPrefix(frame); err != nil {
		return txpoolcfg.InvalidFrame
	}
	limits, err := frame.ValidatedGasLimits()
	if err != nil {
		return txpoolcfg.InvalidFrame
	}
	if !isLocal {
		// A frame pays for blobs and execution from the same signed fee budget.
		minFee, blobFee := uint256.NewInt(p.cfg.MinFeeCap), uint256.NewInt(p.pendingBlobFee.Load())
		_, blobCost, err := frame.Fees.RequiredCost(limits.Total(), frame.GetBlobGas(), minFee, blobFee)
		if err != nil {
			if frame.Fees.MaxFee.Lt(&blobCost) {
				return txpoolcfg.FeeTooLow
			}
			return txpoolcfg.UnderPriced
		}
	}
	if limits.Execution > p.blockGasLimit.Load() || limits.State > p.blockGasLimit.Load() {
		return txpoolcfg.GasLimitTooHigh
	}
	return txpoolcfg.Success
}

func (a *txnAdmission) needsFrameValidation() bool {
	return a.txn.TxType() == FrameTxnType && a.fixedReason == txpoolcfg.NotSet
}

// Osaka changes the proof format, and Amsterdam starts caching derived cells.
// If both are active when verification starts, the batch can reuse a successful
// sidecar check even when a new head requires another frame simulation.
func (p *TxPool) frameSidecarRulesStable() bool {
	return p.isOsaka() && p.isAmsterdam()
}

// prepareFrames checks pool policy under the pool lock. It releases the lock
// for the backend simulation against the captured head and for sidecar matching.
// applyFrameValidation rechecks the state generation under the lock before
// admission uses a simulation result.
// At the same head, a replacement can finish preparation or a pooled blocker
// can disappear. Recheck blocked frames and keep completed simulations.
// A new generation requires fresh simulation results.
func (p *TxPool) prepareFrames(ctx, simulationCtx context.Context, batch *admissionBatch, previousGeneration *uint64) (uint64, error) {
	p.lock.Lock()
	stale := p.stateViewStale
	sameGeneration := previousGeneration != nil && *previousGeneration == p.stateGeneration
	p.lock.Unlock()
	if stale {
		return 0, errStateViewStale
	}
	if sameGeneration && !slices.ContainsFunc(batch.txns, func(a txnAdmission) bool { return a.frame.blocker != nil }) {
		return *previousGeneration, nil
	}
	generation, stateBlockHash, needsState := func() (uint64, common.Hash, bool) {
		p.lock.Lock()
		defer p.lock.Unlock()
		return p.precheckFramesLocked(batch.txns, previousGeneration, nil)
	}()
	if needsState {
		err := p.withLockedState(ctx, nil, func(state kvcache.CacheView) error {
			generation, stateBlockHash, _ = p.precheckFramesLocked(batch.txns, previousGeneration, state)
			return nil
		})
		if err != nil {
			return 0, err
		}
	}
	for i := range batch.txns {
		a := &batch.txns[i]
		if a.needsFrameValidation() && a.frame.reason == txpoolcfg.NotSet && a.frame.validation == nil {
			a.frame = p.simulateFrameResult(simulationCtx, a.txn, generation, stateBlockHash, true /* admission */)
			if a.frame.validation != nil && !a.canReuseSidecarCheck && a.txn.HasBlobs() && p.frameSidecarRulesStable() {
				a.canReuseSidecarCheck = p.reusePooledSidecar(a.txn, batch.cellsByHash)
			}
			if a.frame.headChanged && p.waitForStateChange(simulationCtx, generation) {
				break
			}
		}
	}
	return generation, nil
}

// Ask for an account view only when a later frame would rely on an earlier
// ordinary transaction to free its slot. Opening the view can release the lock,
// so the second pass checks pool membership and the head again.
func (p *TxPool) precheckFramesLocked(txns []txnAdmission, previousGeneration *uint64, state kvcache.CacheView) (uint64, common.Hash, bool) {
	reuseResults := previousGeneration != nil && *previousGeneration == p.stateGeneration
	if !reuseResults && p.precheckOrdinaryFrameReplacements(txns, state) {
		return 0, common.Hash{}, true
	}
	ordinaryMayFreeSlot := make(map[*metaTxn]bool)
	frameMayReplace := make(map[*metaTxn]bool)
	for i := range txns {
		a := &txns[i]
		if a.fixedReason != txpoolcfg.NotSet {
			continue
		}
		var pooled *metaTxn
		if len(p.all.senderIDFrameTxn) != 0 {
			senderID, _ := p.senders.getID(a.sender)
			pooled = p.all.senderIDFrameTxn[senderID]
		}
		if a.txn.TxType() != FrameTxnType {
			if !a.rejectedForFrame && a.canAttemptReplacement(pooled) {
				if !reuseResults && frameMayReplace[pooled] {
					// An earlier frame may change which price this input must beat.
					// Simulate independent frames before retrying the blocked ones.
					a.rejectedForFrame = true
				} else {
					ordinaryMayFreeSlot[pooled] = true
				}
			}
			continue
		}
		if ordinaryMayFreeSlot[pooled] {
			pooled = nil
		}
		sameHash := pooled != nil && pooled.TxnSlot.IDHash == a.txn.IDHash
		// A temporary backend failure left no result to reuse on this pass.
		if !reuseResults || a.frame.blocker != nil || a.frame.reason == txpoolcfg.FrameValidationUnavailable {
			// Gossip admits one frame at a time. A remote copy with blobs still
			// needs its own sidecar check. In a batch, an earlier bad proof from
			// the same peer could also cause the pool to skip this copy.
			if sameHash && !frameMayReplace[pooled] && (a.local || (len(txns) == 1 && !a.txn.HasBlobs())) {
				a.frame = frameValidationResult{reason: txpoolcfg.DuplicateHash, blocker: pooled}
			} else {
				a.frame = p.precheckFrame(a.txn, a.local, pooled)
			}
		}
		if a.frame.reason == txpoolcfg.NotSet && pooled != nil && !sameHash {
			// A replacement frame keeps the slot occupied, but can displace the hash
			// that a later duplicate or replacement expects to find.
			frameMayReplace[pooled] = true
		}
	}
	return p.stateGeneration, p.stateBlockHash, false
}

func (a *txnAdmission) canAttemptReplacement(pooled *metaTxn) bool {
	return !a.needsPreparation && a.reason == txpoolcfg.NotSet &&
		pooled != nil && pooled.TxnSlot.Nonce == a.txn.Nonce
}

func (a *txnAdmission) usesClaimedNonce(claimed func(AuthAndNonce) bool) bool {
	return claimed(AuthAndNonce{a.sender, a.txn.Nonce}) || slices.ContainsFunc(a.txn.AuthAndNonces, claimed)
}

func (p *TxPool) canReplaceAtAccountNonce(a *txnAdmission, pooled *metaTxn, additionalSenderSlots int, released map[AuthAndNonce]bool) bool {
	if !a.canAttemptReplacement(pooled) || p.belowPendingBlobFee(a.txn) {
		return false
	}
	return p.checkReplacement(a.txn, a.local, pooled, additionalSenderSlots).reason == txpoolcfg.NotSet &&
		p.checkAuthorizations(a.txn, a.sender, pooled, released) == txpoolcfg.NotSet
}

// A later replacement can use an authorization that an earlier replacement releases.
// Insertion checks the actual owner at each input's turn.
func (p *TxPool) recordPossibleAuthorizationReleases(a *txnAdmission, released map[AuthAndNonce]bool) {
	if len(p.auths) == 0 {
		return
	}
	owner := p.all.get(a.txn.SenderID, a.txn.Nonce)
	if owner == nil || len(owner.TxnSlot.AuthAndNonces) == 0 || owner.TxnSlot.IDHash == a.txn.IDHash {
		return
	}
	if !p.canReplaceAtAccountNonce(a, owner, 0, released) {
		return
	}
	retained := make(map[AuthAndNonce]bool, len(a.txn.AuthAndNonces))
	for _, auth := range a.txn.AuthAndNonces {
		retained[auth] = true
	}
	for _, auth := range owner.TxnSlot.AuthAndNonces {
		if !retained[auth] {
			released[auth] = true
		}
	}
}

// Check replacement eligibility at the head used for frame simulation, including
// inputs whose authorizations or sidecars have already been prepared.
func (p *TxPool) precheckOrdinaryFrameReplacements(txns []txnAdmission, state kvcache.CacheView) (needsState bool) {
	if len(txns) < 2 || len(p.all.senderIDFrameTxn) == 0 {
		return false
	}
	firstClaim := make(map[AuthAndNonce]int)
	earlierInputs := make(map[common.Address]int)
	if state != nil {
		for i := range txns {
			if txns[i].fixedReason != txpoolcfg.NotSet {
				continue
			}
			earlierInputs[txns[i].sender]++
			for _, auth := range txns[i].txn.AuthAndNonces {
				if _, exists := firstClaim[auth]; !exists {
					firstClaim[auth] = i
				}
			}
		}
	}
	laterFrames := make(map[common.Address]*metaTxn)
	for i := len(txns) - 1; i >= 0; i-- {
		a := &txns[i]
		if a.fixedReason != txpoolcfg.NotSet {
			continue
		}
		if state != nil {
			// The reverse scan leaves only earlier inputs in the count. Each can add at most one sender slot.
			earlierInputs[a.sender]--
		}
		if a.txn.TxType() == FrameTxnType {
			senderID, _ := p.senders.getID(a.sender)
			pooled := p.all.senderIDFrameTxn[senderID]
			// A different frame at the same nonce can compete for the slot
			// regardless of whether an earlier ordinary replacement succeeds.
			if pooled != nil && (pooled.TxnSlot.Nonce != a.txn.Nonce || pooled.TxnSlot.IDHash == a.txn.IDHash) {
				laterFrames[a.sender] = pooled
			}
			continue
		}
		pooled := laterFrames[a.sender]
		a.rejectedForFrame = false
		if !a.canAttemptReplacement(pooled) {
			// Admission checks a deferred input's price and authorizations after preparation.
			a.rejectedForFrame = pooled != nil && a.needsPreparation
			continue
		}
		if state == nil {
			return true
		}
		replacement := *a.txn
		replacement.SenderID = pooled.TxnSlot.SenderID
		reason, err := p.validateOrdinaryTxn(&replacement, a.local, &admissionView{state: state}, false)
		if err != nil {
			// A failed state read leaves eligibility undecided until admission.
			continue
		}
		// Earlier inputs can raise the required tip or reserve a nonce through
		// SetCode. Simulate independent frames first while the replacement is uncertain.
		claimedEarlier := func(auth AuthAndNonce) bool {
			first, ok := firstClaim[auth]
			return ok && first < i
		}
		a.rejectedForFrame = reason != txpoolcfg.Success || a.usesClaimedNonce(claimedEarlier) ||
			!p.canReplaceAtAccountNonce(a, pooled, earlierInputs[a.sender], nil)
	}
	return false
}

// Retry the frames whose replacements still qualify after counting earlier
// validated inputs. Those inputs can still fail at insertion, so a possible
// conflict delays simulation only until the other frames have had their turn.
func (p *TxPool) retryBlockedFrames(txns []txnAdmission) bool {
	if !slices.ContainsFunc(txns, func(a txnAdmission) bool { return a.rejectedForFrame }) {
		return false
	}
	earlierInputs := make(map[uint64]int)
	claimed := make(map[AuthAndNonce]bool)
	claimedEarlier := func(auth AuthAndNonce) bool { return claimed[auth] }
	released := make(map[AuthAndNonce]bool)
	var uncertain []*txnAdmission
	var ready bool
	for i := range txns {
		a := &txns[i]
		if a.reason != txpoolcfg.NotSet {
			continue
		}
		if a.rejectedForFrame {
			pooled := p.all.senderIDFrameTxn[a.txn.SenderID]
			if !a.usesClaimedNonce(claimedEarlier) && p.canReplaceAtAccountNonce(a, pooled, earlierInputs[a.txn.SenderID], released) {
				a.rejectedForFrame = false
				ready = true
			} else if !ready && p.canReplaceAtAccountNonce(a, pooled, 0, released) {
				uncertain = append(uncertain, a)
			}
		}
		earlierInputs[a.txn.SenderID]++
		for _, auth := range a.txn.AuthAndNonces {
			claimed[auth] = true
		}
		p.recordPossibleAuthorizationReleases(a, released)
	}
	if ready {
		return true
	}
	for _, a := range uncertain {
		a.rejectedForFrame = false
	}
	return len(uncertain) != 0
}

// precheckFrame requires the pool lock. The caller passes nil when another input
// could free the sender's frame slot. This lets the candidate reach simulation
// even if a conflict with the current occupant is cached.
func (p *TxPool) precheckFrame(txn *TxnSlot, isLocal bool, pooled *metaTxn) frameValidationResult {
	if rejection, ok := p.frameRejections.Get(string(txn.IDHash[:])); ok {
		if rejection.appliesToHead(p.stateGeneration) {
			return frameValidationResult{reason: rejection.reason}
		}
		if pooled != nil && rejection.blocker == pooled.TxnSlot.IDHash {
			return frameValidationResult{reason: rejection.reason, blocker: pooled}
		}
	}
	if reason := p.validateFrame(txn, isLocal); reason != txpoolcfg.Success {
		return frameValidationResult{reason: reason}
	}
	if reason := p.checkFrameSender(txn, pooled); reason != txpoolcfg.Success {
		return frameValidationResult{reason: reason, blocker: pooled}
	}
	return frameValidationResult{}
}

// Head publication can precede pool updates. Waiting on the generation also
// covers recovery and same-height reorgs without polling the backend.
func (p *TxPool) waitForStateChange(ctx context.Context, generation uint64) bool {
	return p.waitForCondition(ctx, nil, func() bool {
		p.lock.Lock()
		defer p.lock.Unlock()
		return generation != p.stateGeneration
	})
}

// applyFrameValidation requires the pool lock. Fixed sidecar rejections and
// prechecked duplicates whose hash is still pooled survive a head change. Other
// frames retry when their generation or blocker changes while time remains.
// After the deadline, keep current simulations and check stale frames for
// policy rejections or a spent account nonce. Insertion confirms duplicates
// and resolves sender conflicts in input order. A frame that still needs
// simulation gets FrameValidationUnavailable.
func (p *TxPool) applyFrameValidation(ctx context.Context, txns []txnAdmission, generation uint64, stateCache kvcache.CacheView) error {
	stale := generation != p.stateGeneration
	for i := range txns {
		a := &txns[i]
		if !a.needsFrameValidation() {
			continue
		}
		txn := a.txn
		result := a.frame
		if result.reason == txpoolcfg.DuplicateHash && p.byHash[string(txn.IDHash[:])] != nil {
			a.reason = txpoolcfg.DuplicateHash
			continue
		}
		if stale {
			if ctx.Err() == nil {
				return errFrameStateChanged
			}
			result = frameValidationResult{reason: txpoolcfg.FrameValidationUnavailable}
			if reason := p.validateFrame(txn, a.local); reason != txpoolcfg.Success {
				result.reason = reason
			}
		}
		if result.blocker == nil && result.reason != txpoolcfg.FrameValidationUnavailable {
			// Copy NotSet too so a successful retry clears the previous pass's rejection.
			a.reason = result.reason
			continue
		}
		// A spent account nonce takes precedence over a sender conflict, even
		// when simulation is unavailable. Use the same state view as admission.
		senderNonce, _, _, err := p.senders.info(stateCache, txn.SenderID)
		if err != nil {
			return err
		}
		if txn.Nonce < senderNonce {
			a.reason = txpoolcfg.NonceTooLow
			continue
		}
		blockerChanged := result.blocker != nil && p.all.senderIDFrameTxn[txn.SenderID] != result.blocker
		if blockerChanged && ctx.Err() == nil {
			return errFrameStateChanged
		}
		a.reason = txpoolcfg.FrameValidationUnavailable
	}
	return nil
}

// Earlier inputs may have changed the sender's frame since precheck. Resolve
// sender conflicts at this input's turn while the caller holds the pool lock.
func (p *TxPool) finalizeFrameRejection(txn *TxnSlot, reason txpoolcfg.DiscardReason) txpoolcfg.DiscardReason {
	switch reason {
	case txpoolcfg.NonceTooLow:
		p.cacheFrameAdmissionRejection(string(txn.IDHash[:]), p.stateGeneration, reason)
	case txpoolcfg.DuplicateHash, txpoolcfg.FrameValidationUnavailable:
		// A prechecked duplicate reaches here only if its pooled copy is gone.
		// Its simulation was skipped, so a later submission must simulate it before admission.
		if senderReason := p.checkFrameSender(txn, p.all.senderIDFrameTxn[txn.SenderID]); senderReason != txpoolcfg.Success {
			return senderReason
		}
		reason = txpoolcfg.FrameValidationUnavailable
		p.discardReasonsLRU.Add(string(txn.IDHash[:]), reason)
	}
	return reason
}

func (p *TxPool) simulateFrameResult(ctx context.Context, txn *TxnSlot, generation uint64, stateBlockHash common.Hash, admission bool) frameValidationResult {
	result, err := p.simulateFrame(ctx, txn, generation, stateBlockHash, admission)
	if err != nil {
		// Backend failures do not establish invalidity. New submissions may retry
		// a head mismatch; admitted transactions remain parked.
		p.logger.Debug("[txpool] Frame validation unavailable", "hash", txn.IDHash, "err", err)
		return frameValidationResult{reason: txpoolcfg.FrameValidationUnavailable, headChanged: status.Code(err) == codes.Aborted}
	}
	return result
}

func (p *TxPool) simulateFrame(ctx context.Context, txn *TxnSlot, generation uint64, stateBlockHash common.Hash, admission bool) (frameValidationResult, error) {
	if p.ethBackend == nil {
		return frameValidationResult{}, errors.New("frame validation backend is unavailable")
	}
	// Serialize expensive simulations across admission and revalidation without
	// blocking access to the pool. Waiting here consumes the batch deadline too.
	select {
	case p.frameValidationGate <- struct{}{}:
		defer func() { <-p.frameValidationGate }()
	case <-ctx.Done():
		return frameValidationResult{}, ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return frameValidationResult{}, err
	}
	// A simulation waiting on the gate can reuse a rejection for this head.
	// The admission loop resolves sender conflicts against the pool at insertion.
	hash := string(txn.IDHash[:])
	p.lock.Lock()
	if p.stateViewStale {
		p.lock.Unlock()
		return frameValidationResult{}, errFrameStateChanged
	}
	rejection, rejected := p.frameRejections.Get(hash)
	rejected = rejected && rejection.appliesToHead(generation)
	p.lock.Unlock()
	if rejected {
		return frameValidationResult{reason: rejection.reason}, nil
	}
	var data bytes.Buffer
	if err := txn.Txn.MarshalBinary(&data); err != nil {
		return frameValidationResult{}, err
	}
	req := &remoteproto.FrameValidationRequest{Transaction: data.Bytes()}
	if stateBlockHash != (common.Hash{}) {
		req.ExpectedBlockHash = gointerfaces.ConvertHashToH256(stateBlockHash)
	}
	reply, err := p.ethBackend.FrameValidation(ctx, req)
	if err != nil {
		return frameValidationResult{}, err
	}
	if !reply.Valid {
		reason := txpoolcfg.InvalidFrame
		if reply.RejectionReason == remoteproto.FrameValidationReply_NONCE_TOO_LOW {
			reason = txpoolcfg.NonceTooLow
		}
		if admission {
			// Publish before releasing the gate so waiting submissions can reuse the rejection.
			// Revalidation records a failure only when it discards the same parked entry.
			p.lock.Lock()
			p.cacheFrameAdmissionRejection(hash, generation, reason)
			p.lock.Unlock()
		}
		return frameValidationResult{reason: reason}, nil
	}
	if reply.Payer.GetHi() == nil ||
		reply.PayerBalance.GetHi() == nil || reply.PayerBalance.GetLo() == nil {
		return frameValidationResult{}, errors.New("invalid frame validation reply")
	}
	v := &protocol.FrameValidation{
		Payer:        gointerfaces.ConvertH160toAddress(reply.Payer),
		PayerBalance: *gointerfaces.ConvertH256ToUint256Int(reply.PayerBalance),
		Paymaster:    reply.Paymaster,
		Deadline:     reply.Deadline,
	}
	v.Dependencies = make([]common.Address, 0, len(reply.Dependencies)+2)
	v.Dependencies = append(v.Dependencies, txn.Txn.(*types.FrameTransaction).SenderAddress, v.Payer)
	for _, dependency := range reply.Dependencies {
		if dependency.GetHi() == nil {
			return frameValidationResult{}, errors.New("invalid frame validation dependency")
		}
		v.Dependencies = append(v.Dependencies, gointerfaces.ConvertH160toAddress(dependency))
	}
	for _, proxy := range reply.ProxyDependencies {
		if proxy.GetHi() == nil {
			return frameValidationResult{}, errors.New("invalid frame proxy dependency")
		}
		address := gointerfaces.ConvertH160toAddress(proxy)
		if !slices.Contains(v.ProxyDependencies, address) {
			v.ProxyDependencies = append(v.ProxyDependencies, address)
		}
	}
	for _, dependency := range reply.CreationNonces {
		if dependency == nil || dependency.Address.GetHi() == nil || dependency.MinNonce > dependency.MaxNonce {
			return frameValidationResult{}, errors.New("invalid frame creation nonce dependency")
		}
		address := gointerfaces.ConvertH160toAddress(dependency.Address)
		v.Dependencies = append(v.Dependencies, address)
		v.CreationNonces = append(v.CreationNonces, protocol.FrameCreationNonce{
			Address: address, MinNonce: dependency.MinNonce, MaxNonce: dependency.MaxNonce,
		})
	}
	v.Signers = make([]protocol.FrameSignerDependency, len(reply.Signers))
	for i, signer := range reply.Signers {
		if signer == nil || signer.Address.GetHi() == nil {
			return frameValidationResult{}, errors.New("invalid frame signer dependency")
		}
		v.Signers[i] = protocol.FrameSignerDependency{
			Address:     gointerfaces.ConvertH160toAddress(signer.Address),
			CodeAllowed: signer.CodeAllowed,
			Canonical:   signer.Canonical,
			Paymaster:   signer.Paymaster,
		}
	}
	return frameValidationResult{validation: v}, nil
}

// checkFrameSender requires the pool lock. A replacement must match the nonce
// of the sender's pooled frame, even if that frame is parked.
func (p *TxPool) checkFrameSender(txn *TxnSlot, pooled *metaTxn) txpoolcfg.DiscardReason {
	if pooled == nil {
		return txpoolcfg.Success
	}
	if pooled.TxnSlot.Nonce != txn.Nonce {
		p.frameRejections.Add(string(txn.IDHash[:]), frameRejection{blocker: pooled.TxnSlot.IDHash, reason: txpoolcfg.InvalidFrame})
		return txpoolcfg.InvalidFrame
	}
	return txpoolcfg.Success
}

// checkFrameAdmission checks sender exclusivity and payer and signer reservations under
// the pool lock. Restored frames remain parked without a validation result.
func (p *TxPool) checkFrameAdmission(txn *TxnSlot, found *metaTxn) txpoolcfg.DiscardReason {
	// Simulation releases the pool lock, so sender conflicts must be checked again.
	if reason := p.checkFrameSender(txn, p.all.senderIDFrameTxn[txn.SenderID]); reason != txpoolcfg.Success {
		return reason
	}
	v := txn.frameValidation
	if v == nil {
		// A restored candidate cannot displace an admitted transaction before validation.
		if found != nil {
			return txpoolcfg.NotReplaced
		}
		return txpoolcfg.NotSet
	}
	return p.checkFrameReservation(txn, v, found)
}

func frameMaxFee(txn *TxnSlot) *uint256.Int {
	return &txn.Txn.(*types.FrameTransaction).Fees.MaxFee
}

// checkFrameReservation requires the pool lock. Replacements and revalidation
// reuse signer and proxy slots they still depend on. If the payer is unchanged,
// its existing fee reservation counts toward the new one.
func (p *TxPool) checkFrameReservation(txn *TxnSlot, v *protocol.FrameValidation, previous *metaTxn) txpoolcfg.DiscardReason {
	if reason := p.checkFrameSignerLimits(v, previous); reason != txpoolcfg.NotSet {
		// Retry after the next state update, even if a signer slot becomes free sooner.
		p.frameRejections.Add(string(txn.IDHash[:]), frameRejection{generation: p.stateGeneration, reason: reason})
		return reason
	}
	var old *protocol.FrameValidation
	if previous != nil {
		old = previous.TxnSlot.frameValidation
	}
	for _, proxy := range v.ProxyDependencies {
		if p.frameProxyUsers[proxy] >= max(1, p.cfg.AccountSlots) && (old == nil || !slices.Contains(old.ProxyDependencies, proxy)) {
			return txpoolcfg.FrameProxyLimit
		}
	}
	reserved := p.frameReservations[v.Payer]
	if old != nil && old.Payer == v.Payer {
		reserved.cost.Sub(&reserved.cost, frameMaxFee(previous.TxnSlot))
		if old.Paymaster {
			reserved.paymasters--
		}
	}
	// All coded paymasters use the non-canonical pool policy: one pending frame
	// transaction per paymaster, even when its balance could cover more.
	if v.Paymaster && reserved.paymasters != 0 {
		return txpoolcfg.InvalidFrame
	}
	var total uint256.Int
	if _, overflow := total.AddOverflow(&reserved.cost, frameMaxFee(txn)); overflow || total.Gt(&v.PayerBalance) {
		return txpoolcfg.InsufficientFunds
	}
	// Ordinary transactions spend the same balance. Include their pooled costs,
	// except for the transaction being replaced, before reserving a frame's fees.
	funded := true
	if senderID, ok := p.senders.getID(v.Payer); ok {
		p.all.ascend(senderID, func(mt *metaTxn) bool {
			if mt == previous {
				return true
			}
			_, overflow := total.AddOverflow(&total, requiredBalance(mt.TxnSlot))
			funded = !overflow && !total.Gt(&v.PayerBalance)
			return funded
		})
	}
	if !funded {
		return txpoolcfg.InsufficientFunds
	}
	return txpoolcfg.NotSet
}

// Blocked nonce chains may exceed the queued limit, and parked frames are
// outside the sub-pools. Both still count toward total capacity.
func (p *TxPool) enforceTotalCapacity(pendingBaseFee uint64) {
	excess := len(p.byHash) - p.pending.limit - p.baseFee.limit - p.queued.limit
	if excess <= 0 {
		return
	}
	var parked []*metaTxn
	for _, mt := range p.all.senderIDFrameTxn {
		if mt.currentSubPool == 0 {
			parked = append(parked, mt)
		}
	}
	fee := *uint256.NewInt(pendingBaseFee)
	sort.Slice(parked, func(i, j int) bool { return parked[i].worse(parked[j], fee) })
	for excess > 0 && len(parked) > 0 {
		worst := parked[0]
		for _, candidate := range []*metaTxn{p.pending.Worst(), p.baseFee.Worst(), p.queued.Worst()} {
			if candidate != nil && candidate.worse(worst, fee) {
				worst = candidate
			}
		}
		reason := txpoolcfg.QueuedPoolOverflow
		switch worst.currentSubPool {
		case PendingSubPool:
			reason = txpoolcfg.PendingPoolOverflow
		case BaseFeeSubPool:
			reason = txpoolcfg.BaseFeePoolOverflow
		}
		if worst.currentSubPool == 0 {
			parked = parked[1:]
		} else {
			p.removeFromSubPool(worst, "total pool overflow")
			p.frameAccountsToRefresh[p.senders.senderID2Addr[worst.TxnSlot.SenderID]] = struct{}{}
		}
		p.discardLocked(worst, reason)
		excess--
	}
}

func (p *TxPool) reserveFrame(txn *TxnSlot) {
	v := txn.frameValidation
	if v == nil {
		return
	}
	p.reserveFrameSigners(v)
	for _, proxy := range v.ProxyDependencies {
		p.frameProxyUsers[proxy]++
	}
	if p.frameReservations == nil {
		p.frameReservations = make(map[common.Address]frameReservation)
	}
	r := p.frameReservations[v.Payer]
	r.cost.Add(&r.cost, frameMaxFee(txn))
	if v.Paymaster {
		r.paymasters++
	}
	p.frameReservations[v.Payer] = r
	p.frameAccountsToRefresh[v.Payer] = struct{}{}
}

func (p *TxPool) releaseFrame(txn *TxnSlot) {
	v := txn.frameValidation
	if v == nil {
		return
	}
	p.releaseFrameSigners(v)
	for _, proxy := range v.ProxyDependencies {
		if p.frameProxyUsers[proxy] == 1 {
			delete(p.frameProxyUsers, proxy)
		} else {
			p.frameProxyUsers[proxy]--
		}
	}
	r := p.frameReservations[v.Payer]
	r.cost.Sub(&r.cost, frameMaxFee(txn))
	if v.Paymaster {
		r.paymasters--
	}
	if r.cost.IsZero() && r.paymasters == 0 {
		delete(p.frameReservations, v.Payer)
	} else {
		p.frameReservations[v.Payer] = r
	}
	p.frameAccountsToRefresh[v.Payer] = struct{}{}
}

// Frame removal and payer reservations can change ordinary transaction eligibility.
// Defer refreshes until promotion has a current state view and no sender-index
// iteration is in progress.
func (p *TxPool) refreshFrameAccounts(cacheView kvcache.CacheView) error {
	for len(p.frameAccountsToRefresh) > 0 {
		for address := range p.frameAccountsToRefresh {
			senderID, ok := p.senders.getID(address)
			if !ok || !p.all.hasTxns(senderID) {
				delete(p.frameAccountsToRefresh, address)
				continue
			}
			if err := p.refreshSender(cacheView, senderID); err != nil {
				return err
			}
		}
	}
	return nil
}

// Parked frames keep their reservations and nonce indexes. Refresh their senders
// so nonce successors also stop being selectable until validation succeeds.
func (p *TxPool) parkFrameLocked(mt *metaTxn, reason string) {
	p.removeFromSubPool(mt, reason)
	frame := mt.TxnSlot.Txn.(*types.FrameTransaction)
	p.frameAccountsToRefresh[frame.SenderAddress] = struct{}{}
}

// invalidateFrames drops expired transactions and parks those whose validation may be stale.
// The caller holds the pool lock; revalidateFrames performs the EVM work later.
func (p *TxPool) invalidateFrames(changes *remoteproto.StateChangeBatch) []*metaTxn {
	if len(p.all.senderIDFrameTxn) == 0 {
		return nil
	}
	head := changes.ChangeBatch[len(changes.ChangeBatch)-1]
	pendingTime := protocol.FrameValidationTime(p.chainConfig, head.BlockTime)
	touched := make(map[common.Address]struct{})
	codeAllowedAfterChange := make(map[common.Address]bool)
	accountChanges := make(map[common.Address][]byte)
	for _, batch := range changes.ChangeBatch {
		for _, change := range batch.Changes {
			address := gointerfaces.ConvertH160toAddress(change.Address)
			touched[address] = struct{}{}
			switch change.Action {
			case remoteproto.Action_CODE, remoteproto.Action_UPSERT_CODE:
				codeAllowedAfterChange[address] = types.EcrecoverCodeAllowed(change.Code)
			case remoteproto.Action_REMOVE:
				codeAllowedAfterChange[address] = true
			}
			if change.Action == remoteproto.Action_UPSERT || change.Action == remoteproto.Action_UPSERT_CODE {
				accountChanges[address] = change.Data
			}
		}
	}
	var parked []*metaTxn
	for _, mt := range p.all.senderIDFrameTxn {
		frame := mt.TxnSlot.Txn.(*types.FrameTransaction)
		previous := mt.TxnSlot.frameValidation
		if previous == nil {
			parked = append(parked, mt)
			continue
		}
		// Blob costs can change with the block context even when none
		// of the validation's account dependencies changed.
		affected := mt.currentSubPool == 0 || frame.GetBlobGas() != 0
		// The signed deadline needs only a timestamp check. Changes to the verifier's
		// code still trigger validation through its recorded dependency below.
		if previous.Deadline < pendingTime && frame.ExpiryFrame() != nil {
			p.removeFromSubPool(mt, "frame expired")
			p.discardLocked(mt, txpoolcfg.FrameStateChanged)
			continue
		}
		// Helpers depend on every code change; signers depend only on whether their
		// code is allowed. Keep these dependencies separate so an address used in both
		// roles still triggers revalidation on every code change.
		// Sender and payer state can also affect approval or funding.
		for _, dependency := range previous.Dependencies {
			var changed bool
			if dependency == frame.SenderAddress || dependency == previous.Payer {
				_, changed = touched[dependency]
			} else {
				_, changed = codeAllowedAfterChange[dependency]
			}
			if changed {
				affected = true
				break
			}
		}
		if !affected {
			for _, signer := range previous.Signers {
				if allowed, changed := codeAllowedAfterChange[signer.Address]; changed && allowed != signer.CodeAllowed {
					affected = true
					break
				}
			}
		}
		if !affected {
			for _, dependency := range previous.CreationNonces {
				data, ok := accountChanges[dependency.Address]
				if !ok {
					continue
				}
				var account accounts.Account
				if len(data) == 0 || accounts.DeserialiseV3(&account, data) != nil || account.Nonce < dependency.MinNonce || account.Nonce > dependency.MaxNonce {
					affected = true
					break
				}
			}
		}
		if !affected {
			continue
		}
		p.parkFrameLocked(mt, "frame validation pending")
		parked = append(parked, mt)
	}
	return parked
}

// revalidateFrames simulates parked transactions outside the pool lock. A result
// applies only if the state generation still matches and the same entry is still parked.
func (p *TxPool) revalidateFrames(ctx context.Context, parked []*metaTxn, generation uint64, stateBlockHash common.Hash) error {
	if len(parked) == 0 {
		return nil
	}
	validationCtx, cancel := context.WithTimeout(ctx, frameValidationTimeout)
	defer cancel()
	for _, mt := range parked {
		result := p.simulateFrameResult(validationCtx, mt.TxnSlot, generation, stateBlockHash, false /* admission */)
		if result.reason == txpoolcfg.FrameValidationUnavailable {
			// Keep admitted transactions parked. The next block update retries
			// them even without further dependency changes.
			continue
		}
		p.lock.Lock()
		if generation != p.stateGeneration {
			// The newer block update also picks up parked transactions.
			p.lock.Unlock()
			return nil
		}
		if p.byHash[string(mt.TxnSlot.IDHash[:])] != mt || mt.currentSubPool != 0 {
			p.lock.Unlock()
			continue
		}
		validation := result.validation
		if validation != nil && p.checkFrameReservation(mt.TxnSlot, validation, mt) == txpoolcfg.NotSet {
			p.releaseFrame(mt.TxnSlot)
			mt.TxnSlot.frameValidation = validation
			p.reserveFrame(mt.TxnSlot)
			p.addQueued(mt, "frame revalidated")
			frame := mt.TxnSlot.Txn.(*types.FrameTransaction)
			p.frameAccountsToRefresh[frame.SenderAddress] = struct{}{}
		} else {
			// A simulation rejection applies to this generation. A reservation failure
			// can clear at the same head when another transaction leaves the pool.
			if validation == nil {
				p.frameRejections.Add(string(mt.TxnSlot.IDHash[:]), frameRejection{generation: generation, reason: result.reason})
			}
			p.discardLocked(mt, txpoolcfg.FrameStateChanged)
		}
		p.lock.Unlock()
	}
	err := p.withLockedState(ctx, nil, func(cacheView kvcache.CacheView) error {
		var announcements Announcements
		if err := p.promote(cacheView, p.pendingBaseFee.Load(), p.pendingBlobFee.Load(), &announcements); err != nil {
			return err
		}
		p.notifyPendingTxns(announcements)
		p.publishDepthMetrics()
		return nil
	})
	if errors.Is(err, errStateViewStale) {
		// Recovery invalidates this generation; the next block update revalidates and promotes again.
		return nil
	}
	return err
}
