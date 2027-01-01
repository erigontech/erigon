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

package eth2

import (
	"encoding/hex"
	"errors"
	"fmt"

	"github.com/erigontech/erigon/cl/abstract"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/core/state/raw"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/bls"
)

// ErrInvalidBlockSignature reports a bad proposer signature. The block root does not cover the
// signature, so this error does not prove that the block itself is invalid.
var ErrInvalidBlockSignature = errors.New("invalid block signature")

// ErrInvalidEnvelopeSignature reports an envelope signature that is malformed or does not verify.
// Peers are banned for it. A wrong signing root or domain for a new fork would ban honest peers;
// spec tests pin both, unlike the payload hash derivation, whose mismatch is not banned.
var ErrInvalidEnvelopeSignature = errors.New("invalid envelope signature")

// EnvelopeSignatureFault returns ErrInvalidEnvelopeSignature when the result of bls.Verify
// proves the signature bad. Public key and other local failures return nil.
func EnvelopeSignatureFault(valid bool, err error) error {
	switch {
	case errors.Is(err, bls.ErrDeserializeSignature), errors.Is(err, bls.ErrNotGroupSignature):
		return fmt.Errorf("%w: %w", ErrInvalidEnvelopeSignature, err)
	case err == nil && !valid:
		return ErrInvalidEnvelopeSignature
	}
	return nil
}

func (imp *impl) VerifyTransition(s abstract.BeaconState, currentBlock *cltypes.BeaconBlock) error {
	if !imp.FullValidation {
		return nil
	}
	expectedStateRoot, err := s.HashSSZ()
	if err != nil {
		return fmt.Errorf("unable to generate state root: %w", err)
	}
	if expectedStateRoot != currentBlock.StateRoot {
		return fmt.Errorf("expected state root differs from received state root, slot %d , we have %s, ans %s", s.Slot(), hex.EncodeToString(expectedStateRoot[:]), hex.EncodeToString(currentBlock.StateRoot[:]))
	}
	return nil
}

func (imp *impl) VerifyBlockSignature(s abstract.BeaconState, block *cltypes.SignedBeaconBlock) error {
	if !imp.FullValidation {
		return nil
	}
	valid, err := VerifyBlockSignature(s, block)
	if errors.Is(err, raw.ErrInvalidValidatorIndex) {
		return fmt.Errorf("invalid proposer index: %w", err)
	}
	if err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidBlockSignature, err)
	}
	if !valid {
		return ErrInvalidBlockSignature
	}
	return nil
}

func VerifyBlockSignature(s abstract.BeaconState, block *cltypes.SignedBeaconBlock) (bool, error) {
	proposer, err := s.ValidatorForValidatorIndex(int(block.Block.ProposerIndex))
	if err != nil {
		return false, err
	}
	cfg := s.BeaconConfig()
	blockEpoch := state.GetEpochAtSlot(cfg, block.Block.Slot)

	var domain []byte
	// Check whether the block belongs to a newer fork than the state currently
	// knows about.  This happens during gossip validation: the head state has
	// not yet been advanced through ProcessSlots, so its fork info still
	// reflects the previous fork.  In that case we derive the signing domain
	// directly from the beacon-config fork schedule.
	blockVersion := cfg.GetCurrentStateVersion(blockEpoch)
	if blockVersion > s.Version() {
		forkVersion := utils.Uint32ToBytes4(uint32(cfg.GetForkVersionByVersion(blockVersion)))
		domain, err = fork.ComputeDomain(
			cfg.DomainBeaconProposer[:],
			forkVersion,
			s.GenesisValidatorsRoot(),
		)
	} else {
		domain, err = s.GetDomain(cfg.DomainBeaconProposer, blockEpoch)
	}
	if err != nil {
		return false, err
	}
	sigRoot, err := fork.ComputeSigningRoot(block.Block, domain)
	if err != nil {
		return false, err
	}
	pk := proposer.PublicKey()
	return bls.Verify(block.Signature[:], sigRoot[:], pk[:])
}
