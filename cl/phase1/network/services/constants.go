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

package services

import (
	"errors"
	"fmt"
	"time"

	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/utils/bls"
)

const (
	seenBlockCacheSize          = 1000 // SeenBlockCacheSize is the size of the cache for seen blocks.
	blockJobsIntervalTick       = 50 * time.Millisecond
	publishedBlockWakeBuffer    = 16
	attestationJobsIntervalTick = 100 * time.Millisecond
	blockJobExpiry              = 30 * time.Second
	blockRetryInitialDelay      = 250 * time.Millisecond
	blockRetryMaxDelay          = 2 * time.Second
	maximumGossipClockDisparity = 500 * time.Millisecond
	// One mainnet slot of single attestations (~1M active validators / 32 slots), as seen on all subnets.
	maxAttestationsAwaitingBlock = 1 << 15
	// About 13 times the blocks of one blockJobExpiry window with 12 s slots, and 5 times with 5 s slots.
	maxQueuedGossipBlocks = 32
	// An honest proposer signs one block for each of its slots and rarely has two slots in one blockJobExpiry window.
	maxQueuedGossipBlocksPerProposer = 2
)

var (
	ErrIgnore                          = errors.New("ignore") // ErrIgnore is used to indicate that the message should be ignored.
	ErrAggregatorAlreadyKnown          = errors.New("aggregator already known")
	errAggregateNotInPropagationRange  = fmt.Errorf("%w: aggregate not in propagation range", ErrIgnore)
	errCommitteeIndexOutOfRange        = errors.New("invalid committee index in aggregate and proof")
	ErrAggregateAlreadyCovered         = errors.New("aggregate bits already covered")
	ErrAggregatorAlreadySeen           = errors.New("aggregator already seen")
	ErrProposerPreferenceAlreadySeen   = errors.New("already seen proposer preferences")
	ErrAttestationQueued               = errors.New("attestation queued")
	ErrAttestationAlreadySeen          = errors.New("validator already seen in target epoch") // Returned before or after signature validation, so it does not prove the submitted attestation is valid.
	ErrBlockNotSeen                    = errors.New("block not seen")
	ErrBlockYoungerThanParent          = errors.New("block is younger than parent")
	ErrInvalidCommitmentsCount         = errors.New("invalid commitments count")
	ErrCommitmentsInclusionProofFailed = errors.New("commitments inclusion proof failed")
	ErrInvalidSidecarSlot              = errors.New("invalid sidecar slot")
	ErrBlobIndexOutOfRange             = errors.New("blob index out of range")
)

var (
	computeSigningRoot = fork.ComputeSigningRoot
	blsVerify          = bls.Verify
)
