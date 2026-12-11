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

package forkchoice

import (
	"context"
	"errors"

	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
)

// GetExecutionHead resolves the execution hash for a Gloas fork-choice node.
// The boolean means the hash was resolved, not that the EL verified or adopted it.
// Canonical FCU permits an unverified FULL head; preparation checks verification separately.
func (f *ForkChoiceStore) GetExecutionHead(head ForkChoiceNode) (common.Hash, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.executionHead(head)
}

func (f *ForkChoiceStore) executionHead(head ForkChoiceNode) (common.Hash, bool) {
	bid := f.executionPayloadBid(head.Root)
	if bid == nil {
		return common.Hash{}, false
	}
	if head.PayloadStatus == cltypes.PayloadStatusFull {
		return bid.BlockHash, true
	}
	return bid.ParentBlockHash, true
}

// GetHeadExecutionHash is the execution hash an FCU names for the head: the resolved bid hash,
// or the block's cached hash when no bid resolves.
func (f *ForkChoiceStore) GetHeadExecutionHash(head ForkChoiceNode) common.Hash {
	if hash, ok := f.GetExecutionHead(head); ok {
		return hash
	}
	return f.GetEth1Hash(head.Root)
}

// ApplyGloasHeadVerdict applies the EL reply to the execution hash sent in forkchoiceUpdated.
// For an EMPTY or PENDING head with a bid, this is the bid's ParentBlockHash.
// Callers must discard this head update if the engine rejects it or the hash is already invalid.
// A conflicting engine reply leaves the stored verdict in place.
func (f *ForkChoiceStore) ApplyGloasHeadVerdict(hash common.Hash, engineReportedValid bool, err error) (discardHead bool) {
	invalid, rejectedWithHash := errors.AsType[*execution_client.InvalidPayloadError](err)
	if !engineReportedValid && !rejectedWithHash && !errors.Is(err, execution_client.ErrInvalidEnvelope) {
		return f.executionHashMarkedInvalid(hash)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	knownInvalid := f.executionHashMarkedInvalid(hash)
	switch {
	case engineReportedValid && knownInvalid:
		log.Error("[Caplin] Execution layer confirmed a rejected fork choice head", "executionHash", hash)
		return true
	case engineReportedValid:
		f.validateExecutionHeadLocked(hash)
		return false
	case !knownInvalid && f.executionHashWasValidatedLocked(hash):
		log.Error("[Caplin] Execution layer rejected a validated fork choice head", "executionHash", hash, "err", err)
		f.validateExecutionHeadLocked(hash)
		return true
	}
	log.Warn("[Caplin] Execution layer rejected fork choice head", "executionHash", hash, "err", err)
	f.invalidateGloasPayloadLocked(hash, common.Hash{}, invalid)
	return true
}

func (f *ForkChoiceStore) validateExecutionHeadLocked(hash common.Hash) {
	if payload := f.resolveOptimisticPayloadLocked(hash, execution_client.PayloadStatusValidated); payload != nil {
		f.validateOptimisticAncestorsLocked(payload.parentHash)
	} else if f.executionPayloadStatus != nil {
		f.executionPayloadStatus.Add(hash, execution_client.PayloadStatusValidated)
	}
}

func (f *ForkChoiceStore) executionHashWasValidatedLocked(hash common.Hash) bool {
	if f.executionPayloadStatus != nil {
		if status, _ := f.executionPayloadStatus.Peek(hash); status == execution_client.PayloadStatusValidated {
			return true
		}
	}
	if f.forkGraph == nil {
		return false
	}
	// Another beacon root can still carry the verified payload after its hash is evicted.
	for root, block := range f.forkGraph.RangeRetainedBlocks {
		if bid := block.Body.SignedExecutionPayloadBid; bid != nil && bid.Message != nil {
			if bid.Message.BlockHash != hash {
				continue
			}
		} else if payload := block.Body.ExecutionPayload; payload == nil || payload.BlockHash != hash {
			continue
		}
		if verified, _ := f.forkGraph.PayloadAccepted(root); verified {
			return true
		}
	}
	return false
}

// LockExecutionHead orders the head's execution hash resolution and FCU, head-state installs, and publication's attestation data caching.
func (f *ForkChoiceStore) LockExecutionHead(ctx context.Context) (unlock func(), err error) {
	if err := f.executionHeadLock.Acquire(ctx, 1); err != nil {
		return nil, err
	}
	return func() { f.executionHeadLock.Release(1) }, nil
}

// TryLockExecutionHead is LockExecutionHead that gives up at once when the lock is held.
func (f *ForkChoiceStore) TryLockExecutionHead() (unlock func(), ok bool) {
	if !f.executionHeadLock.TryAcquire(1) {
		return nil, false
	}
	return func() { f.executionHeadLock.Release(1) }, true
}

// ForkChoiceUpdateApplied reports whether an FCU result counts as applied: a success or a timeout.
// A busy or failed FCU does not.
func ForkChoiceUpdateApplied(err error) bool {
	return err == nil || errors.Is(err, execution_client.ErrForkChoiceUpdateTimeout)
}

// RecordExecutionHead stores the execution head of an FCU if it was applied.
func (f *ForkChoiceStore) RecordExecutionHead(hash common.Hash, fcuErr error) {
	if ForkChoiceUpdateApplied(fcuErr) {
		f.lastExecutionHead.Store(hash)
	}
}

// LastExecutionHead is the hash of the last FCU recorded by RecordExecutionHead.
func (f *ForkChoiceStore) LastExecutionHead() common.Hash {
	hash, _ := f.lastExecutionHead.Load().(common.Hash)
	return hash
}
