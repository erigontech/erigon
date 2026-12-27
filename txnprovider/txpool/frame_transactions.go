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

// Rejections without a blocker expire with state; sender-policy rejections expire when
// the conflicting transaction leaves the pool. Cache access and blocker membership
// checks require p.lock; copied rejection values can be used after unlocking.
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

func (r frameRejection) validationResult() frameValidationResult {
	return frameValidationResult{reason: r.reason, senderConflict: r.blocker != (common.Hash{})}
}

// RejectFramePrefix caches a prefix policy rejection for gossip deduplication.
// The rejection depends only on the transaction, so it remains valid across state changes.
func (p *TxPool) RejectFramePrefix(hash common.Hash) {
	p.lock.Lock()
	defer p.lock.Unlock()
	p.discardReasonsLRU.Add(string(hash[:]), txpoolcfg.InvalidFrame)
}

type frameValidationResult struct {
	validation     *protocol.FrameValidation
	reason         txpoolcfg.DiscardReason
	headChanged    bool
	senderConflict bool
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
// on the next flush. A stored row whose check could not read state is kept: the
// failure says nothing about the row. Frames that pass stay indexed and
// unselectable while awaiting simulation, even if the backend is unavailable.
// Payer funds are reserved only after successful validation. The caller holds
// the pool lock.
func (p *TxPool) restoreFramesLocked(view kvcache.CacheView, blockNum uint64, txns TxnSlots, fromDB bool) (parked []*metaTxn) {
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
			if reason = p.addLocked(view, mt, &announcements, cells); reason == txpoolcfg.NotSet {
				p.senderLastActivity[txn.SenderID] = blockNum
				p.frameAccountsToRefresh[sender] = struct{}{}
				parked = append(parked, mt)
				continue
			}
		}
		if !fromDB || reason != txpoolcfg.ErrGetSenderInfo {
			p.deletedTxns = append(p.deletedTxns, newMetaTxn(&TxnSlot{IDHash: txn.IDHash, SenderID: txn.SenderID}, false, 0))
		} else {
			p.forgetUnusedSenders([]uint64{txn.SenderID})
			p.discardReasonsLRU.Add(string(txn.IDHash[:]), reason)
		}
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
func (p *TxPool) prepareFrames(ctx context.Context, batch *admissionBatch) uint64 {
	generation, stateBlockHash := p.precheckFrames(batch.txns)
	for i := range batch.txns {
		a := &batch.txns[i]
		if !a.needsFrameValidation() || a.frame.reason != txpoolcfg.Success {
			continue
		}
		a.frame = p.simulateFrameResult(ctx, a.txn, generation, stateBlockHash)
		if a.frame.validation != nil && !a.canReuseSidecarCheck && a.txn.HasBlobs() && p.frameSidecarRulesStable() {
			a.canReuseSidecarCheck = p.reusePooledSidecar(a.txn, batch.cellsByHash)
		}
		if a.frame.headChanged && p.waitForStateChange(ctx, generation) {
			break
		}
	}
	return generation
}

func (p *TxPool) precheckFrames(txns []txnAdmission) (uint64, common.Hash) {
	p.lock.Lock()
	defer p.lock.Unlock()
	for i := range txns {
		a := &txns[i]
		if !a.needsFrameValidation() {
			continue
		}
		if rejection, ok := p.frameRejections.Get(string(a.txn.IDHash[:])); ok && rejection.applies(p, p.stateGeneration) {
			a.frame = rejection.validationResult()
			continue
		}
		senderID, _ := p.senders.getID(a.sender)
		a.frame = p.precheckFrame(a.txn, a.local, senderID)
	}
	return p.stateGeneration, p.stateBlockHash
}

// frameVariantPooled requires the pool lock. A transaction with the same
// transaction hash and other proofs makes the arrival a duplicate, whatever its
// own proofs are, once that transaction is pooled or has passed simulation.
func (p *TxPool) frameVariantPooled(txn *TxnSlot) bool {
	txnHash := txn.Txn.Hash()
	if pooled := p.framesByTxnHash[txnHash]; pooled != nil {
		return pooled.TxnSlot.IDHash != txn.IDHash
	}
	admitted, ok := p.frameAdmissions[txnHash]
	return ok && admitted != txn.IDHash
}

// finishFrameAdmissions forgets the simulated frames of a batch that has ended.
func (p *TxPool) finishFrameAdmissions(txns []txnAdmission) {
	p.lock.Lock()
	defer p.lock.Unlock()
	for i := range txns {
		if txn := txns[i].txn; txn.TxType() == FrameTxnType && p.frameAdmissions[txn.Txn.Hash()] == txn.IDHash {
			delete(p.frameAdmissions, txn.Txn.Hash())
		}
	}
}

// precheckFrame requires the pool lock.
func (p *TxPool) precheckFrame(txn *TxnSlot, isLocal bool, senderID uint64) frameValidationResult {
	if p.frameVariantPooled(txn) {
		return frameValidationResult{reason: txpoolcfg.DuplicateHash}
	}
	result := frameValidationResult{reason: p.validateFrame(txn, isLocal)}
	if result.reason == txpoolcfg.Success && senderID != 0 {
		result.reason = p.checkFrameSender(txn, senderID)
		result.senderConflict = result.reason != txpoolcfg.Success
	}
	return result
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

// applyFrameValidation requires the pool lock. A fixed sidecar rejection survives
// a head change. Other frames retry on a stale generation or a cleared sender
// conflict while time remains.
//
// After the deadline, keep current simulation results and repeat the policy
// checks for stale ones. If simulation is unavailable, check the sender's nonce
// and any conflict with a pooled frame before falling back to the retryable
// FrameValidationUnavailable reason.
func (p *TxPool) applyFrameValidation(ctx context.Context, txns []txnAdmission, generation uint64, stateCache kvcache.CacheView) error {
	stale := generation != p.stateGeneration
	for i := range txns {
		a := &txns[i]
		if !a.needsFrameValidation() {
			continue
		}
		txn := a.txn
		// Simulation checks only the body. A remote frame arrives alone, so
		// we can check a pooled copy's sidecar before applying the result.
		if !a.local && txn.HasBlobs() && !a.canReuseSidecarCheck && p.byHash[string(txn.IDHash[:])] != nil {
			a.needsPreparation = true
			return errPreparationRequired
		}
		// Simulation releases the pool lock, so a variant may be pooled by now.
		if p.frameVariantPooled(txn) {
			a.reason = txpoolcfg.DuplicateHash
			continue
		}
		result := a.frame
		if stale {
			if ctx.Err() == nil {
				return errFrameStateChanged
			}
			result = frameValidationResult{reason: p.validateFrame(txn, a.local)}
			if result.reason == txpoolcfg.Success {
				result.reason = txpoolcfg.FrameValidationUnavailable
			}
		}
		if result.senderConflict || result.reason == txpoolcfg.FrameValidationUnavailable {
			if reason := p.checkFrameSenderState(txn, stateCache); reason != txpoolcfg.Success {
				result.reason = reason
			} else if result.senderConflict && ctx.Err() == nil {
				// A sender conflict can clear without a head change. Retry the skipped simulation.
				return errFrameStateChanged
			} else {
				result.reason = txpoolcfg.FrameValidationUnavailable
			}
		}
		if result.reason == txpoolcfg.Success {
			// A successful retry clears the previous pass's rejection.
			a.reason = txpoolcfg.NotSet
			continue
		}
		a.reason = result.reason
		if result.reason == txpoolcfg.FrameValidationUnavailable {
			p.discardReasonsLRU.Add(string(txn.IDHash[:]), result.reason)
		}
	}
	return nil
}

// checkFrameSenderState requires the pool lock and the same state view as the
// rest of admission. A consumed account nonce takes precedence over sender
// policy, including cached conflicts.
func (p *TxPool) checkFrameSenderState(txn *TxnSlot, stateCache kvcache.CacheView) txpoolcfg.DiscardReason {
	senderNonce, _, _, err := p.senders.info(stateCache, txn.SenderID)
	if err != nil {
		p.logger.Warn("[txpool] Failed to read frame sender state", "hash", common.Hash(txn.IDHash), "err", err)
		return txpoolcfg.ErrGetSenderInfo
	}
	if txn.Nonce < senderNonce {
		p.frameRejections.Add(string(txn.IDHash[:]), frameRejection{generation: p.stateGeneration, reason: txpoolcfg.NonceTooLow})
		return txpoolcfg.NonceTooLow
	}
	return p.checkFrameSender(txn, txn.SenderID)
}

func (p *TxPool) simulateFrameResult(ctx context.Context, txn *TxnSlot, generation uint64, stateBlockHash common.Hash) frameValidationResult {
	result, err := p.simulateFrame(ctx, txn, generation, stateBlockHash)
	if err != nil {
		// Backend failures do not establish invalidity. New submissions may retry
		// a head mismatch; admitted transactions remain parked.
		p.logger.Debug("[txpool] Frame validation unavailable", "hash", txn.IDHash, "err", err)
		return frameValidationResult{reason: txpoolcfg.FrameValidationUnavailable, headChanged: status.Code(err) == codes.Aborted}
	}
	return result
}

func (p *TxPool) simulateFrame(ctx context.Context, txn *TxnSlot, generation uint64, stateBlockHash common.Hash) (frameValidationResult, error) {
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
	// Another request may have cached a rejection while this one waited.
	// Publish rejections before releasing the gate so its waiters can reuse them.
	hash := string(txn.IDHash[:])
	p.lock.Lock()
	if p.stateViewStale {
		p.lock.Unlock()
		return frameValidationResult{}, errFrameStateChanged
	}
	if p.frameVariantPooled(txn) {
		p.lock.Unlock()
		return frameValidationResult{reason: txpoolcfg.DuplicateHash}, nil
	}
	rejection, rejected := p.frameRejections.Get(hash)
	rejected = rejected && rejection.applies(p, generation)
	p.lock.Unlock()
	if rejected {
		return rejection.validationResult(), nil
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
		p.lock.Lock()
		if generation == p.stateGeneration {
			p.frameRejections.Add(hash, frameRejection{generation: generation, reason: reason})
		}
		p.lock.Unlock()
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
	// Recorded before the gate opens, so that a waiting variant is not simulated.
	p.lock.Lock()
	if p.byHash[hash] == nil {
		p.frameAdmissions[txn.Txn.Hash()] = txn.IDHash
	}
	p.lock.Unlock()
	return frameValidationResult{validation: v, reason: txpoolcfg.Success}, nil
}

// checkFrameSender requires the pool lock. A replacement must match the nonce
// of the sender's pooled frame, even if that frame is parked.
func (p *TxPool) checkFrameSender(txn *TxnSlot, senderID uint64) txpoolcfg.DiscardReason {
	pooled := p.all.senderIDFrameTxn[senderID]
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
	if reason := p.checkFrameSender(txn, txn.SenderID); reason != txpoolcfg.Success {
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
// reuse signer slots they still depend on. If the payer is unchanged,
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
	excess := len(p.byHash)
	// The sum of large limits overflows int, so subtract them one at a time.
	for _, limit := range []int{p.pending.limit, p.baseFee.limit, p.queued.limit} {
		if excess -= limit; excess <= 0 {
			return
		}
	}
	var parked []*metaTxn
	for _, mt := range p.all.senderIDFrameTxn {
		if mt.currentSubPool == 0 {
			parked = append(parked, mt)
		}
	}
	fee := *uint256.NewInt(pendingBaseFee)
	horizon := p.pending.worst.expiryHorizon
	sort.Slice(parked, func(i, j int) bool { return parked[i].worse(parked[j], fee, horizon) })
	for excess > 0 && len(parked) > 0 {
		worst := parked[0]
		for _, candidate := range []*metaTxn{p.pending.Worst(), p.baseFee.Worst(), p.queued.Worst()} {
			if candidate != nil && candidate.worse(worst, fee, horizon) {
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

// revalidateFrames simulates parked transactions outside the pool lock. Results
// apply only while both the state generation and the pooled entry still match.
func (p *TxPool) revalidateFrames(ctx context.Context, parked []*metaTxn, generation uint64, stateBlockHash common.Hash) error {
	if len(parked) == 0 {
		return nil
	}
	validationCtx, cancel := context.WithTimeout(ctx, frameValidationTimeout)
	defer cancel()
	for _, mt := range parked {
		result := p.simulateFrameResult(validationCtx, mt.TxnSlot, generation, stateBlockHash)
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
