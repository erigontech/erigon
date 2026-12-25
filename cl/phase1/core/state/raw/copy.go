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

package raw

import (
	"sync/atomic"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
)

func (b *BeaconState) CopyInto(dst *BeaconState) error {
	b.mu.RLock()
	defer b.mu.RUnlock()

	dst.version = b.version
	dst.targetBalances = b.targetBalances
	dst.genesisTime = b.genesisTime
	dst.genesisValidatorsRoot = b.genesisValidatorsRoot
	dst.slot = b.slot
	dst.fork = b.fork.Copy()
	dst.latestBlockHeader = b.latestBlockHeader.Copy()
	b.blockRoots.CopyTo(dst.blockRoots)
	b.stateRoots.CopyTo(dst.stateRoots)
	b.historicalRoots.CopyTo(dst.historicalRoots)
	dst.eth1Data = b.eth1Data.Copy()
	dst.eth1DataVotes = solid.NewStaticListSSZ[*cltypes.Eth1Data](int(b.beaconConfig.Eth1DataVotesLength()), 72)
	b.eth1DataVotes.Range(func(index int, value *cltypes.Eth1Data, length int) bool {
		dst.eth1DataVotes.Append(value.Copy())
		return true
	})
	dst.eth1DepositIndex = b.eth1DepositIndex
	b.validators.CopyTo(dst.validators)
	b.balances.CopyTo(dst.balances)
	b.randaoMixes.CopyTo(dst.randaoMixes)
	b.slashings.CopyTo(dst.slashings)
	b.previousEpochParticipation.CopyTo(dst.previousEpochParticipation)
	b.currentEpochParticipation.CopyTo(dst.currentEpochParticipation)
	dst.currentEpochAttestations.Clear()
	dst.previousEpochAttestations.Clear()
	b.currentEpochAttestations.Range(func(index int, value *solid.PendingAttestation, length int) bool {
		dst.currentEpochAttestations.Append(value)
		return true
	})
	b.previousEpochAttestations.Range(func(index int, value *solid.PendingAttestation, length int) bool {
		dst.previousEpochAttestations.Append(value)
		return true
	})
	dst.finalizedCheckpoint = b.finalizedCheckpoint
	dst.currentJustifiedCheckpoint = b.currentJustifiedCheckpoint
	dst.previousJustifiedCheckpoint = b.previousJustifiedCheckpoint
	dst.justificationBits = b.justificationBits.Copy()
	if b.version == clparams.Phase0Version {
		setUint64ListProgressiveHashing(dst.inactivityScores, false)
		dst.init()
		return nil
	}
	b.inactivityScores.CopyTo(dst.inactivityScores)
	if b.version.HasSyncCommittee() {
		dst.currentSyncCommittee = b.currentSyncCommittee.Copy()
		dst.nextSyncCommittee = b.nextSyncCommittee.Copy()
	}

	if b.version >= clparams.BellatrixVersion {
		if b.version >= clparams.GloasVersion {
			dst.latestExecutionPayloadBid = b.latestExecutionPayloadBid.Copy()
		} else {
			dst.latestExecutionPayloadHeader = b.latestExecutionPayloadHeader.Copy()
		}
	}
	dst.nextWithdrawalIndex = b.nextWithdrawalIndex
	dst.nextWithdrawalValidatorIndex = b.nextWithdrawalValidatorIndex
	dst.historicalSummaries = solid.NewStaticListSSZ[*cltypes.HistoricalSummary](int(b.beaconConfig.HistoricalRootsLimit), 64)
	b.historicalSummaries.Range(func(_ int, value *cltypes.HistoricalSummary, _ int) bool {
		dst.historicalSummaries.Append(value)
		return true
	})
	if b.version >= clparams.ElectraVersion {
		// Electra fields
		dst.depositRequestsStartIndex = b.depositRequestsStartIndex
		dst.depositBalanceToConsume = b.depositBalanceToConsume
		dst.exitBalanceToConsume = b.exitBalanceToConsume
		dst.earliestExitEpoch = b.earliestExitEpoch
		dst.consolidationBalanceToConsume = b.consolidationBalanceToConsume
		dst.earliestConsolidationEpoch = b.earliestConsolidationEpoch
		dst.pendingDeposits = b.pendingDeposits.ShallowCopy()
		dst.pendingPartialWithdrawals = b.pendingPartialWithdrawals.ShallowCopy()
		dst.pendingConsolidations = b.pendingConsolidations.ShallowCopy()
	}

	if b.version >= clparams.FuluVersion {
		b.proposerLookahead.CopyTo(dst.proposerLookahead)
	}

	if b.version >= clparams.GloasVersion {
		dst.builders = b.builders.ShallowCopy()
		dst.nextWithdrawalBuilderIndex = b.nextWithdrawalBuilderIndex
		b.executionPayloadAvailability.CopyTo(dst.executionPayloadAvailability)
		b.builderPendingPayments.CopyTo(dst.builderPendingPayments)
		dst.builderPendingWithdrawals = b.builderPendingWithdrawals.ShallowCopy()
		dst.latestBlockHash = b.latestBlockHash
		dst.payloadExpectedWithdrawals = b.payloadExpectedWithdrawals.ShallowCopy()
		if ptcSize := b.ptcWindow.Get(0).Length(); dst.ptcWindow.Get(0).Length() != ptcSize {
			dst.ptcWindow = solid.NewUint64VectorOfVectors(b.ptcWindow.Length(), ptcSize)
		}
		for i := 0; i < b.ptcWindow.Length(); i++ {
			ptc := dst.ptcWindow.Get(i)
			b.ptcWindow.Get(i).CopyTo(ptc)
			dst.ptcWindow.Set(i, ptc)
		}
	}

	dst.validatorPQPositions = nil
	dst.validatorPQRemoved = false
	if b.version == clparams.HezeVersion {
		dst.validatorPQRegistrations = b.validatorPQRegistrations.ShallowCopy()
		dst.builderPQRegistrations = b.builderPQRegistrations.ShallowCopy()
	}
	if b.version >= clparams.IzarVersion {
		if dst.attestingSets == nil || dst.attestingSets.Length() != b.attestingSets.Length() || dst.attestingSets.Limit() != b.attestingSets.Limit() {
			dst.attestingSets = solid.NewAttestingSets(b.attestingSets.Length(), b.attestingSets.Limit())
		}
		b.attestingSets.CopyTo(dst.attestingSets)
		dst.coreEntryBalance = b.coreEntryBalance
	}
	// Now sync internals: copy the cached leaf hashes but mark every leaf
	// dirty so the destination will recompute them on the next HashSSZ().
	// This avoids propagating stale cache entries when the source state is
	// mutated after the copy (e.g. by TransitionState on a shared
	// currentState pointer in the fork graph, or by a background goroutine
	// accessing the state after a ViewHeadState lock is released).
	copy(dst.leaves, b.leaves)
	dst.touchedLeaves = make([]atomic.Uint32, StateLeafSizeLatest)
	for leafIndex := range dst.touchedLeaves {
		dst.touchedLeaves[leafIndex].Store(LeafDirtyValue)
	}
	return nil
}

func (b *BeaconState) Copy() (*BeaconState, error) {
	copied := New(b.BeaconConfig())
	return copied, b.CopyInto(copied)
}
