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

package fork_graph

import (
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/transition/impl/eth2"
	"github.com/erigontech/erigon/common"
)

/*
* The state store process is related to graph theory in the sense that the Ethereum blockchain can be thought of as a directed graph,
* where each block represents a node and the links between blocks represent directed edges.
* In this context, rolling back the state of Ethereum to a previous state can be thought of as traversing the graph in reverse,
* from the current state to a previous state.
* The process of reverting the state involves undoing the changes made in the blocks that have been added to the blockchain since the previous state.
* This can be thought of as "reversing the edges" in the graph, effectively undoing the changes made to the state of Ethereum.
* By thinking of the Ethereum blockchain as a graph, we can use graph theory concepts, such as traversal algorithms,
* to analyze and manipulate the state of the blockchain.
 */
type ForkGraph interface {
	// AddChainSegment processes a new block and returns the post-state.
	AddChainSegment(signedBlock *cltypes.SignedBeaconBlock, fullValidation bool) (*state.CachingBeaconState, ChainSegmentInsertionResult, error)
	// BeginChainSegment and CommitChainSegment require the fork-choice write lock;
	// ChainSegment.Transition between them needs no lock.
	// The caller must supply blockRoot as signedBlock.Block's hash tree root.
	BeginChainSegment(signedBlock *cltypes.SignedBeaconBlock, blockRoot common.Hash, fullValidation bool) (*ChainSegment, ChainSegmentInsertionResult, error)
	CommitChainSegment(segment *ChainSegment) (*state.CachingBeaconState, ChainSegmentInsertionResult, error)
	SetNextEpochState(parentRoot common.Hash, state *state.CachingBeaconState)
	// ViewNextEpochState calls fn with the precomputed epoch-start state if it was advanced from parentRoot to slot.
	// fn runs under the fork graph lock: it must be cheap and must not call back into fork choice.
	ViewNextEpochState(parentRoot common.Hash, slot uint64, fn func(*state.CachingBeaconState) error) (bool, error)
	GetHeader(blockRoot common.Hash) (*cltypes.BeaconBlockHeader, bool)
	GetBlock(blockRoot common.Hash) (*cltypes.SignedBeaconBlock, bool)
	RangeRetainedBlocks(visit func(common.Hash, *cltypes.BeaconBlock))
	HasBlockChildAtOrAfter(blockRoot common.Hash, slot uint64) bool
	HasBlockEquivocation(slot, proposerIndex uint64, exceptRoot common.Hash) bool
	// CurrentStateLocked is valid only while the caller holds the fork-choice lock.
	// Mutation requires the write lock, and callers must not retain the result after unlocking.
	CurrentStateLocked(blockRoot common.Hash) *state.CachingBeaconState
	ReplayState(blockRoot common.Hash) (*state.CachingBeaconState, error)
	GetCurrentJustifiedCheckpoint(blockRoot common.Hash) (solid.Checkpoint, bool)
	GetFinalizedCheckpoint(blockRoot common.Hash) (solid.Checkpoint, bool)
	GetSyncCommittees(period uint64) (*solid.SyncCommittee, *solid.SyncCommittee, bool)
	MarkHeaderAsInvalid(blockRoot common.Hash)
	// MarkBlobHashMismatch records a block whose blob commitments do not match its transactions: the block is invalid,
	// and its payload is invalid in this block, because every EL must reject the payload together with these commitments.
	// The same payload in a block with a matching commitment list can still be valid. It does nothing for a block with a stored header.
	MarkBlobHashMismatch(blockRoot common.Hash, slot uint64)
	IsBlockInvalid(blockRoot common.Hash) bool
	FailedStateTransition(blockRoot common.Hash) bool
	IsPayloadProcessed(blockRoot common.Hash) bool
	MarkPayloadUnavailable(blockRoot common.Hash)
	MarkPayloadAvailable(blockRoot common.Hash)
	IsPayloadUnavailable(blockRoot common.Hash) bool
	MarkPayloadAccepted(blockRoot common.Hash, verified bool)
	ClearPayloadAccepted(blockRoot common.Hash)
	PayloadAccepted(blockRoot common.Hash) (verified bool, ok bool)
	AnchorSlot() uint64
	AnchorRoot() common.Hash
	Prune(uint64) error
	GetBlockRewards(blockRoot common.Hash) (*eth2.BlockRewardsCollector, bool)
	LowestAvailableSlot() uint64
	GetLightClientBootstrap(blockRoot common.Hash) (*cltypes.LightClientBootstrap, bool)
	NewestLightClientUpdate() *cltypes.LightClientUpdate
	NewestLightClientFinalityUpdate() *cltypes.LightClientUpdate
	GetLightClientUpdates(startPeriod, endPeriod uint64, head common.Hash) []*cltypes.LightClientUpdate
	KeepFinalizedLightClientUpdates(finalized common.Hash)
	GetCurrentParticipationIndicies(epoch uint64) (*solid.ParticipationBitList, error)
	GetPreviousParticipationIndicies(epoch uint64) (*solid.ParticipationBitList, error)
	HasBeaconStateOnDisk(blockRoot common.Hash) bool
	DumpBeaconStateOnDisk(blockRoot common.Hash, state *state.CachingBeaconState, forced bool) error
	// [New in Gloas:EIP7732] Execution payload envelope persistence.
	// With deferred payload processing, envelopes are stored for serving by range/root
	// and for the store.payloads membership check (HasEnvelope), but no separate
	// execution_payload_state is maintained.
	DumpEnvelopeOnDisk(blockRoot common.Hash, envelope *cltypes.SignedExecutionPayloadEnvelope) error
	ReadEnvelopeFromDisk(blockRoot common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error)
	HasEnvelope(blockRoot common.Hash) bool
	RejectEnvelope(blockRoot common.Hash) bool
	IsEnvelopeRejected(blockRoot common.Hash) bool
}
