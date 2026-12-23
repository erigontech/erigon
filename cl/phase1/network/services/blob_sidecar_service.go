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
	"context"
	"errors"
	"fmt"
	"time"

	goethkzg "github.com/crate-crypto/go-eth-kzg"
	"github.com/libp2p/go-libp2p/core/peer"

	"github.com/erigontech/erigon/cl/gossip"
	"github.com/erigontech/erigon/cl/utils/bls"

	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/monitor"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/core/state/lru"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto/kzg"
)

type blobSidecarService struct {
	forkchoiceStore   forkchoice.ForkChoiceStorage
	beaconCfg         *clparams.BeaconChainConfig
	syncedDataManager *synced_data.SyncedDataManager
	ethClock          eth_clock.EthereumClock
	emitters          *beaconevents.EventEmitter
	seenSidecar       *lru.Cache[seenSidecarKey, struct{}]
	expectedProposer  func(ctx context.Context, parentRoot common.Hash, parentSlot, slot uint64) (uint64, error)

	test bool
}

// NewBlobSidecarService creates a new blob sidecar service
func NewBlobSidecarService(
	ctx context.Context,
	beaconCfg *clparams.BeaconChainConfig,
	forkchoiceStore forkchoice.ForkChoiceStorage,
	syncedDataManager *synced_data.SyncedDataManager,
	ethClock eth_clock.EthereumClock,
	emitters *beaconevents.EventEmitter,
	test bool,
) BlobSidecarsService {
	seenSidecar, err := lru.New[seenSidecarKey, struct{}]("seenBlobSidecar", int(beaconCfg.MaxBlobsPerBlockElectra*beaconCfg.SlotsPerEpoch*4))
	if err != nil {
		panic(err)
	}
	b := &blobSidecarService{
		beaconCfg:         beaconCfg,
		forkchoiceStore:   forkchoiceStore,
		syncedDataManager: syncedDataManager,
		test:              test,
		ethClock:          ethClock,
		emitters:          emitters,
		seenSidecar:       seenSidecar,
		expectedProposer:  newExpectedProposers(ctx, beaconCfg, forkchoiceStore, syncedDataManager).get,
	}
	return b
}

func (b *blobSidecarService) Names() []string {
	names := make([]string, 0, b.beaconCfg.BlobSidecarSubnetCountElectra)
	for i := 0; i < int(b.beaconCfg.BlobSidecarSubnetCountElectra); i++ {
		names = append(names, gossip.TopicNameBlobSidecar(uint64(i)))
	}
	return names
}

func (b *blobSidecarService) IsMyGossipMessage(name string) bool {
	return gossip.IsTopicBlobSidecar(name)
}

func (b *blobSidecarService) DecodeGossipMessage(_ peer.ID, data []byte, version clparams.StateVersion) (*cltypes.BlobSidecar, error) {
	obj := &cltypes.BlobSidecar{}
	if err := decodeGossipSSZ(obj, data, version); err != nil {
		return nil, err
	}
	return obj, nil
}

// ProcessMessage processes a blob sidecar message
func (b *blobSidecarService) ProcessMessage(ctx context.Context, subnetId *uint64, msg *cltypes.BlobSidecar) error {
	if b.test {
		if err := b.verifyBlobSidecar(ctx, msg, 0); err != nil {
			return err
		}
		return b.forkchoiceStore.AddPreverifiedBlobSidecar(msg)
	}

	header := msg.SignedBlockHeader.Header
	seenKey := seenSidecarKey{slot: header.Slot, proposerIndex: header.ProposerIndex, index: msg.Index}
	// [IGNORE] The sidecar is the first sidecar for the tuple (block_header.slot, block_header.proposer_index, blob_sidecar.index)
	if b.seenSidecar.Contains(seenKey) {
		return ErrIgnore
	}

	sidecarVersion := b.beaconCfg.GetCurrentStateVersion(msg.SignedBlockHeader.Header.Slot / b.beaconCfg.SlotsPerEpoch)
	// [REJECT] The sidecar's index is consistent with MAX_BLOBS_PER_BLOCK -- i.e. blob_sidecar.index < MAX_BLOBS_PER_BLOCK.
	maxBlobsPerBlock := b.beaconCfg.MaxBlobsPerBlockByVersion(sidecarVersion)
	if msg.Index >= maxBlobsPerBlock {
		return errors.New("blob index out of range")
	}
	// [REJECT] The sidecar is for the correct subnet -- i.e. compute_subnet_for_blob_sidecar(blob_sidecar.index) == subnet_id
	sidecarSubnetIndex := msg.Index % b.beaconCfg.BlobSidecarSubnetCountByVersion(sidecarVersion)
	if sidecarSubnetIndex != *subnetId {
		return ErrBlobIndexOutOfRange
	}
	currentSlot := b.ethClock.GetCurrentSlot()
	sidecarSlot := msg.SignedBlockHeader.Header.Slot
	// [IGNORE] The block is not from a future slot (with a MAXIMUM_GOSSIP_CLOCK_DISPARITY allowance) -- i.e. validate that
	// signed_beacon_block.message.slot <= current_slot (a client MAY queue future blocks for processing at the appropriate slot).
	if currentSlot < sidecarSlot && !b.ethClock.IsSlotCurrentSlotWithMaximumClockDisparity(sidecarSlot) {
		return ErrIgnore
	}

	// [IGNORE] The sidecar is from a slot greater than the latest finalized slot -- i.e. validate that block_header.slot > compute_start_slot_at_epoch(store.finalized_checkpoint.epoch)
	// One finalized checkpoint for both finality checks below, so that a checkpoint update between
	// them cannot turn an ignored sidecar into a rejected one.
	finalizedCheckpoint := b.forkchoiceStore.FinalizedCheckpoint()
	finalizedStartSlot, ok := safeMultiplyUint64(finalizedCheckpoint.Epoch, b.beaconCfg.SlotsPerEpoch)
	if !ok {
		return errors.New("finalized checkpoint slot is not representable")
	}
	if sidecarSlot <= finalizedStartSlot {
		return ErrIgnore
	}

	blockRoot, err := msg.SignedBlockHeader.Header.HashSSZ()
	if err != nil {
		return err
	}
	// Do not bother with blocks processed by fork choice already.
	if _, has := b.forkchoiceStore.GetHeader(blockRoot); has {
		return ErrIgnore
	}

	parentHeader, has := b.forkchoiceStore.GetHeader(msg.SignedBlockHeader.Header.ParentRoot)
	if !has {
		// [REJECT] The sidecar's block's parent passes validation.
		if b.forkchoiceStore.FailedStateTransition(header.ParentRoot) {
			return fmt.Errorf("parent block %v failed validation", header.ParentRoot)
		}
		return ErrIgnore
	}
	if msg.SignedBlockHeader.Header.Slot <= parentHeader.Slot {
		return ErrInvalidSidecarSlot
	}
	// [REJECT] The finalized checkpoint is an ancestor, clamped to the anchor slot.
	if b.forkchoiceStore.Ancestor(header.ParentRoot, max(finalizedStartSlot, b.forkchoiceStore.AnchorSlot())).Root != finalizedCheckpoint.Root {
		return errors.New("finalized checkpoint is not an ancestor of the sidecar's block")
	}

	if err := b.verifyBlobSidecar(ctx, msg, parentHeader.Slot); err != nil {
		return err
	}
	// A concurrent sidecar may have been accepted during validation.
	if seen, _ := b.seenSidecar.ContainsOrAdd(seenKey, struct{}{}); seen {
		return ErrIgnore
	}
	if err := b.forkchoiceStore.AddPreverifiedBlobSidecar(msg); err != nil {
		b.seenSidecar.Remove(seenKey)
		return err
	}
	b.emitters.Operation().SendBlobSidecar(msg)
	return nil
}

func (b *blobSidecarService) verifyBlobSidecar(ctx context.Context, msg *cltypes.BlobSidecar, parentSlot uint64) error {
	kzgCtx := kzg.Ctx()

	if !b.test && !cltypes.VerifyCommitmentInclusionProof(msg.KzgCommitment, msg.CommitmentInclusionProof, msg.Index,
		msg.SignedBlockHeader.Header.BodyRoot) {
		return ErrCommitmentsInclusionProofFailed
	}

	start := time.Now()
	if err := kzgCtx.VerifyBlobKZGProof((*goethkzg.Blob)(&msg.Blob), goethkzg.KZGCommitment(msg.KzgCommitment), goethkzg.KZGProof(msg.KzgProof)); err != nil {
		return fmt.Errorf("blob KZG proof verification failed: %w", err)
	}

	if !b.test {
		if err := b.verifySidecarsSignature(msg.SignedBlockHeader); err != nil {
			return err
		}
		// Verify proofs and the signature first so unavailable proposer state
		// cannot turn an invalid sidecar into IGNORE.
		header := msg.SignedBlockHeader.Header
		expectedProposer, err := b.expectedProposer(ctx, header.ParentRoot, parentSlot, header.Slot)
		if err != nil {
			return err
		}
		if header.ProposerIndex != expectedProposer {
			return fmt.Errorf("blob sidecar proposer index %d does not match expected proposer %d", header.ProposerIndex, expectedProposer)
		}
	}
	monitor.ObserveBlobVerificationTime(start)
	return nil
}

func (b *blobSidecarService) verifySidecarsSignature(header *cltypes.SignedBeaconBlockHeader) error {
	if _, ok := b.forkchoiceStore.GetHeader(header.Header.ParentRoot); !ok {
		return errors.New("parent header not found")
	}

	var (
		domain []byte
		pk     common.Bytes48
		err    error
	)
	// Load head state
	if err := b.syncedDataManager.ViewHeadState(func(headState *state.CachingBeaconState) error {
		domain, err = fork.ComputeDomainAtEpoch(b.beaconCfg, b.beaconCfg.DomainBeaconProposer, header.Header.Slot/b.beaconCfg.SlotsPerEpoch, headState.GenesisValidatorsRoot())
		if err != nil {
			return err
		}

		pk, err = headState.ValidatorPublicKey(int(header.Header.ProposerIndex))
		if err != nil {
			return err
		}
		return nil
	}); err != nil {
		return err
	}

	sigRoot, err := fork.ComputeSigningRoot(header.Header, domain)
	if err != nil {
		return err
	}

	ok, err := bls.Verify(header.Signature[:], sigRoot[:], pk[:])
	if err != nil {
		return err
	}
	if !ok {
		return errors.New("blob signature validation: signature not valid")
	}
	return nil
}
