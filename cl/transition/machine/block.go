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

package machine

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/erigontech/erigon/cl/abstract"
	"github.com/erigontech/erigon/cl/crypto/pq"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
)

// ProcessBlock processes a block with the block processor
func ProcessBlock(impl BlockProcessor, s abstract.BeaconState, block cltypes.GenericBeaconBlock) error {
	return ProcessBlockWithSignatureValidation(impl, s, block, true)
}

func ProcessBlockWithSignatureValidation(impl BlockProcessor, s abstract.BeaconState, block cltypes.GenericBeaconBlock, validateSignatures bool) error {
	var (
		version                                = s.Version()
		body                                   = block.GetBody()
		signatures, messages, publicKeys       [][]byte
		bidSignature, bidMessage, bidPublicKey []byte
	)

	// Check the state version is correct.
	if block.Version() != version {
		return fmt.Errorf("processBlock: wrong state version for block at slot %d. state version %v. block version %v", block.GetSlot(), version, block.Version())
	}

	// [New in Gloas:EIP7732] process_parent_execution_payload BEFORE process_block_header
	var parentSlot uint64
	if version >= clparams.GloasVersion {
		parentSlot = s.LatestBlockHeader().Slot
		if err := impl.ProcessParentExecutionPayload(s, block); err != nil {
			return fmt.Errorf("processBlock: failed to process parent execution payload: %w", err)
		}
	}

	// 1. process_block_header
	bodyRoot, err := body.HashSSZ()
	if err != nil {
		return fmt.Errorf("processBlock: failed to hash block body: %w", err)
	}
	if err := impl.ProcessBlockHeader(s, block.GetSlot(), block.GetProposerIndex(), block.GetParentRoot(), bodyRoot); err != nil {
		return fmt.Errorf("processBlock: failed to process block header: %w", err)
	}

	if version >= clparams.GloasVersion {
		// 2. [Modified in Gloas:EIP7732] process_withdrawals(state)
		if err := impl.ProcessWithdrawals(s, nil); err != nil {
			return fmt.Errorf("processBlock: failed to process withdrawals: %w", err)
		}
		// 3. [New in Gloas:EIP7732] process_execution_payload_bid(state, block)
		if err := impl.ProcessExecutionPayloadBid(s, block); err != nil {
			return fmt.Errorf("processBlock: failed to process execution payload bid: %w", err)
		}
		signedBid := body.GetSignedExecutionPayloadBid()
		if signedBid.Message.BuilderIndex != clparams.BuilderIndexSelfBuild && version < clparams.IzarVersion {
			bidSignature, bidMessage, bidPublicKey, err = state.ExecutionPayloadBidSignatureSet(s, signedBid)
			if err != nil {
				return fmt.Errorf("processBlock: failed to get execution payload bid signature set: %w", err)
			}
			signatures, messages, publicKeys = append(signatures, bidSignature), append(messages, bidMessage), append(publicKeys, bidPublicKey)
		}
	} else if version >= clparams.BellatrixVersion {
		// Pre-Gloas: process execution payload if enabled
		payloadHeader, err := body.GetPayloadHeader()
		if err != nil {
			return fmt.Errorf("processBlock: failed to extract execution payload header: %w", err)
		}
		if executionEnabled(s, payloadHeader.BlockHash) {
			if version >= clparams.CapellaVersion {
				expect, err := state.GetExpectedWithdrawals(s, state.Epoch(s))
				if err != nil {
					return fmt.Errorf("processBlock: failed to get expected withdrawals: %w", err)
				}
				expectWithdrawals := solid.NewStaticListSSZ[*cltypes.Withdrawal](int(s.BeaconConfig().MaxWithdrawalsPerPayload), 44)
				for i := range expect.Withdrawals {
					expectWithdrawals.Append(expect.Withdrawals[i])
				}
				expectedRoot, err := expectWithdrawals.HashSSZ()
				if err != nil {
					return fmt.Errorf("processBlock: failed to hash expected withdrawals: %w", err)
				}
				if payloadHeader.WithdrawalsRoot != expectedRoot {
					return fmt.Errorf("processBlock: withdrawals root mismatch: payload %x, expected %x", payloadHeader.WithdrawalsRoot, expectedRoot)
				}
				if err := impl.ProcessWithdrawals(s, expectWithdrawals); err != nil {
					return fmt.Errorf("processBlock: failed to process withdrawals: %w", err)
				}
			}
			if err := impl.ProcessExecutionPayload(s, body); err != nil {
				return fmt.Errorf("processBlock: failed to process execution payload: %w", err)
			}
		}
	}

	// 4. process_randao
	sigs, msgs, pubKeys, err := processRandao(impl, s, body, block)
	if err != nil {
		return err
	}
	signatures, messages, publicKeys = append(signatures, sigs...), append(messages, msgs...), append(publicKeys, pubKeys...)

	// 5. process_eth1_data
	if !version.IsHezeLineage() {
		if err := impl.ProcessEth1Data(s, body.GetEth1Data()); err != nil {
			return fmt.Errorf("processBlock: failed to process Eth1 data: %w", err)
		}
	}

	// 6. process_operations
	sigs, msgs, pubKeys, err = ProcessOperations(impl, s, body, parentSlot)
	if err != nil {
		return fmt.Errorf("processBlock: failed to process block body operations: %w", err)
	}
	signatures, messages, publicKeys = append(signatures, sigs...), append(messages, msgs...), append(publicKeys, pubKeys...)

	// process signature validation
	if validateSignatures && version >= clparams.IzarVersion {
		if err := verifyPQSignatures(s, body); err != nil {
			return fmt.Errorf("processBlock: %w", err)
		}
	}
	if validateSignatures && len(signatures) != 0 {
		valid, err := bls.VerifyMultipleSignatures(signatures, messages, publicKeys)
		if err != nil || !valid {
			if bidSignature != nil {
				bidValid, bidErr := bls.Verify(bidSignature, bidMessage, bidPublicKey)
				if bidErr != nil {
					return fmt.Errorf("processBlock: failed to verify bid signature: %w", bidErr)
				}
				if !bidValid {
					return fmt.Errorf("processBlock: %w: invalid bid signature", ErrInvalidExecutionPayloadBid)
				}
			}
			if err != nil {
				return err
			}
			return errors.New("block signature validation failed")
		}
	}

	// 7. process_sync_aggregate
	if version.HasSyncCommittee() {
		if err := impl.ProcessSyncAggregate(s, body.GetSyncAggregate()); err != nil {
			return fmt.Errorf("processBlock: failed to process sync aggregate: %w", err)
		}
	}

	return nil
}

// ProcessOperations is called by ProcessBlock and processes the block body operations
func ProcessOperations(impl BlockOperationProcessor, s abstract.BeaconState, blockBody cltypes.GenericBeaconBody, parentSlot uint64) (signatures [][]byte, messages [][]byte, publicKeys [][]byte, err error) {
	switch {
	case s.Version() <= clparams.DenebVersion:
		maxDepositsAllowed := int(min(s.BeaconConfig().MaxDeposits, s.Eth1Data().DepositCount-s.Eth1DepositIndex()))
		if blockBody.GetDeposits().Len() != maxDepositsAllowed {
			return nil, nil, nil, errors.New("outstanding deposits do not match maximum deposits")
		}
	case s.Version() < clparams.FuluVersion:
		eth1DepositIndexLimit := min(s.Eth1Data().DepositCount, s.GetDepositRequestsStartIndex())
		if s.Eth1DepositIndex() < eth1DepositIndexLimit {
			if uint64(blockBody.GetDeposits().Len()) != min(s.BeaconConfig().MaxDeposits, eth1DepositIndexLimit-s.Eth1DepositIndex()) {
				return nil, nil, nil, errors.New("outstanding deposits do not match maximum deposits")
			}
		} else {
			if blockBody.GetDeposits().Len() != 0 {
				return nil, nil, nil, errors.New("no deposits allowed after deposit contract limit")
			}
		}
	case !s.Version().IsHezeLineage() && blockBody.GetDeposits().Len() != 0:
		return nil, nil, nil, errors.New("old-style deposits are not allowed after Fulu")
	}
	if s.Version() >= clparams.GloasVersion {
		if err := validateGloasOperationCounts(blockBody, s.BeaconConfig(), s.Version()); err != nil {
			return nil, nil, nil, err
		}
	}
	if s.Version() >= clparams.IzarVersion {
		if !state.HasValidSignatureCounts(s.BeaconConfig(), blockBody) {
			return nil, nil, nil, errors.New("invalid block signature counts")
		}
	}

	// Process each proposer slashing
	sigs, msgs, pubKeys, err := processProposerSlashings(impl, s, blockBody)
	if err != nil {
		return
	}
	signatures, messages, publicKeys = append(signatures, sigs...), append(messages, msgs...), append(publicKeys, pubKeys...)

	// attester slashings
	if err := forEachProcess(s, blockBody.GetAttesterSlashings(), impl.ProcessAttesterSlashing); err != nil {
		return nil, nil, nil, fmt.Errorf("ProcessProposerSlashing: %w", err)
	}

	// Process each attestations
	if err := impl.ProcessAttestations(s, blockBody.GetAttestations(), parentSlot); err != nil {
		return nil, nil, nil, fmt.Errorf("ProcessAttestation: %w", err)
	}

	if s.Version() >= clparams.IzarVersion {
		orbitCount, orbitErr := state.GetOrbitAttestationSignatureCount(s, blockBody)
		if orbitErr != nil {
			return nil, nil, nil, fmt.Errorf("GetOrbitAttestationSignatureCount: %w", orbitErr)
		}
		if orbitCount > s.BeaconConfig().MaxOrbitAttestationSignaturesPerBlock {
			return nil, nil, nil, fmt.Errorf("too many orbit attestation signatures: %d > %d", orbitCount, s.BeaconConfig().MaxOrbitAttestationSignaturesPerBlock)
		}
		return
	}

	if s.Version() < clparams.FuluVersion {
		// Process each deposit
		if err := forEachProcess(s, blockBody.GetDeposits(), impl.ProcessDeposit); err != nil {
			return nil, nil, nil, fmt.Errorf("ProcessDeposit: %w", err)
		}
	}

	// Process each voluntary exit.
	sigs, msgs, pubKeys, err = processVoluntaryExits(impl, s, blockBody)
	if err != nil {
		return nil, nil, nil, err
	}
	signatures, messages, publicKeys = append(signatures, sigs...), append(messages, msgs...), append(publicKeys, pubKeys...)

	if s.Version() < clparams.CapellaVersion {
		return
	}

	// Process each execution change. this will only have entries after the capella fork.
	sigs, msgs, pubKeys, err = processBlsToExecutionChanges(impl, s, blockBody)
	if err != nil {
		return nil, nil, nil, err
	}
	signatures, messages, publicKeys = append(signatures, sigs...), append(messages, msgs...), append(publicKeys, pubKeys...)

	if clparams.ElectraVersion <= s.Version() && s.Version() < clparams.GloasVersion {
		if err := forEachProcess(s, blockBody.GetExecutionRequests().Deposits, impl.ProcessDepositRequest); err != nil {
			return nil, nil, nil, fmt.Errorf("ProcessDepositRequest: %w", err)
		}
		if err := forEachProcess(s, blockBody.GetExecutionRequests().Withdrawals, impl.ProcessWithdrawalRequest); err != nil {
			return nil, nil, nil, fmt.Errorf("ProcessWithdrawalRequest: %w", err)
		}
		if err := forEachProcess(s, blockBody.GetExecutionRequests().Consolidations, impl.ProcessConsolidationRequest); err != nil {
			return nil, nil, nil, fmt.Errorf("ProcessConsolidationRequest: %w", err)
		}
	}

	// [New in Gloas:EIP7732] Process payload attestations
	if s.Version() >= clparams.GloasVersion {
		sigs, msgs, pubKeys, err = processPayloadAttestations(impl, s, blockBody)
		if err != nil {
			return nil, nil, nil, err
		}
		signatures, messages, publicKeys = append(signatures, sigs...), append(messages, msgs...), append(publicKeys, pubKeys...)
	}

	return
}

// verifyPQSignatures verifies the XMSS signatures that the BLS batch covers before PQ: the bid of an external
// builder and both headers of each proposer slashing.
func verifyPQSignatures(s abstract.BeaconState, body cltypes.GenericBeaconBody) error {
	signedBid := body.GetSignedExecutionPayloadBid()
	if signedBid.Message.BuilderIndex != clparams.BuilderIndexSelfBuild {
		if err := VerifyPQBidSignature(s, signedBid); err != nil {
			return err
		}
	}
	return solid.RangeErr[*cltypes.ProposerSlashing](body.GetProposerSlashings(), func(_ int, slashing *cltypes.ProposerSlashing, _ int) error {
		return VerifyPQProposerSlashingSignatures(s, slashing)
	})
}

func VerifyPQBidSignature(s abstract.BeaconState, signedBid *cltypes.SignedExecutionPayloadBid) error {
	_, signingRoot, pubkey, err := state.ExecutionPayloadBidSignatureSet(s, signedBid)
	if err != nil {
		return err
	}
	if err := pq.XMSSVerify(state.RequestXMSSPubkey(common.Bytes48(pubkey)), pq.SigningMessage([32]byte(signingRoot)), signedBid.XMSSSignature); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidExecutionPayloadBid, err)
	}
	return nil
}

func VerifyPQProposerSlashingSignatures(s abstract.BeaconState, slashing *cltypes.ProposerSlashing) error {
	proposer, err := s.ValidatorForValidatorIndex(int(slashing.Header1.Header.ProposerIndex))
	if err != nil {
		return err
	}
	for _, signedHeader := range []*cltypes.SignedBeaconBlockHeader{slashing.Header1, slashing.Header2} {
		domain, err := s.GetDomain(s.BeaconConfig().DomainBeaconProposer, state.GetEpochAtSlot(s.BeaconConfig(), signedHeader.Header.Slot))
		if err != nil {
			return fmt.Errorf("unable to get domain: %w", err)
		}
		signingRoot, err := fork.ComputeSigningRoot(signedHeader.Header, domain)
		if err != nil {
			return fmt.Errorf("unable to compute signing root: %w", err)
		}
		if err := pq.XMSSVerify(proposer.XMSSPublicKey(), pq.SigningMessage(signingRoot), signedHeader.XMSSSignature); err != nil {
			return fmt.Errorf("proposer slashing: %w", err)
		}
	}
	return nil
}

func processPayloadAttestations(impl BlockOperationProcessor, s abstract.BeaconState, blockBody cltypes.GenericBeaconBody) (sigs [][]byte, msgs [][]byte, pubKeys [][]byte, err error) {
	err = solid.RangeErr[*cltypes.PayloadAttestation](blockBody.GetPayloadAttestations(), func(index int, attestation *cltypes.PayloadAttestation, length int) error {
		if err := impl.ProcessPayloadAttestation(s, attestation); err != nil {
			return fmt.Errorf("ProcessPayloadAttestation: %w", err)
		}
		indexedAttestation, err := s.GetIndexedPayloadAttestation(attestation)
		if err != nil {
			return fmt.Errorf("ProcessPayloadAttestation: failed to get indexed payload attestation: %w", err)
		}
		signature, signingRoot, aggregatePublicKey, err := state.IndexedPayloadAttestationSignatureSet(s, indexedAttestation)
		if err != nil {
			return fmt.Errorf("ProcessPayloadAttestation: %w", err)
		}
		sigs = append(sigs, signature)
		msgs = append(msgs, signingRoot)
		pubKeys = append(pubKeys, aggregatePublicKey)
		return nil
	})
	return
}

func validateGloasOperationCounts(blockBody cltypes.GenericBeaconBody, cfg *clparams.BeaconChainConfig, version clparams.StateVersion) error {
	maxAttesterSlashings := cfg.MaxAttesterSlashingsElectra
	maxAttestations := cfg.MaxAttestationsElectra
	if version >= clparams.IzarVersion {
		maxAttesterSlashings = cfg.MaxAttesterSlashingsIzar
		maxAttestations = cfg.MaxAttestationsIzar
	}
	operationCounts := []struct {
		name  string
		count int
		limit uint64
	}{
		{"proposer slashings", blockBody.GetProposerSlashings().Len(), cfg.MaxProposerSlashings},
		{"attester slashings", blockBody.GetAttesterSlashings().Len(), maxAttesterSlashings},
		{"attestations", blockBody.GetAttestations().Len(), maxAttestations},
		{"voluntary exits", blockBody.GetVoluntaryExits().Len(), cfg.MaxVoluntaryExits},
		{"BLS-to-execution changes", blockBody.GetExecutionChanges().Len(), cfg.MaxBlsToExecutionChanges},
		{"payload attestations", blockBody.GetPayloadAttestations().Len(), cfg.MaxPayloadAttestations},
	}
	for _, operationCount := range operationCounts {
		if uint64(operationCount.count) > operationCount.limit {
			return fmt.Errorf("too many %s: %d > %d", operationCount.name, operationCount.count, operationCount.limit)
		}
	}
	return nil
}

func forEachProcess[T solid.EncodableHashableSSZ](
	s abstract.BeaconState,
	list *solid.ListSSZ[T],
	f func(s abstract.BeaconState, item T) error,
) error {
	return solid.RangeErr(list, func(index int, item T, length int) error {
		return f(s, item)
	})
}

func processRandao(impl BlockProcessor, s abstract.BeaconState, body cltypes.GenericBeaconBody, block cltypes.GenericBeaconBlock) (sigs [][]byte, msgs [][]byte, pubKeys [][]byte, err error) {
	// Process RANDAO reveal.
	proposerIndex := block.GetProposerIndex()
	if s.Version() >= clparams.IzarVersion {
		if err = impl.ProcessRandao(s, body.GetVRFProof(), proposerIndex); err != nil {
			return nil, nil, nil, fmt.Errorf("processBlock: failed to process RANDAO reveal: %w", err)
		}
		return
	}
	randao := body.GetRandaoReveal()
	epoch := state.Epoch(s)
	proposer, err := s.ValidatorForValidatorIndex(int(proposerIndex))
	if err != nil {
		return nil, nil, nil, err
	}
	if impl.FullValidate() {
		domain, err := s.GetDomain(s.BeaconConfig().DomainRandao, epoch)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("ProcessRandao: unable to get domain: %w", err)
		}
		// compute signing root epoch
		b := make([]byte, 32)
		binary.LittleEndian.PutUint64(b, epoch)
		signingRoot := crypto.Sha256(b, domain)

		pk := proposer.PublicKey()
		sigs, msgs, pubKeys = append(sigs, randao[:]), append(msgs, signingRoot[:]), append(pubKeys, pk[:])
	}
	if err = impl.ProcessRandao(s, randao[:], proposerIndex); err != nil {
		return nil, nil, nil, fmt.Errorf("processBlock: failed to process RANDAO reveal: %w", err)
	}
	return
}

func processProposerSlashings(impl BlockOperationProcessor, s abstract.BeaconState, blockBody cltypes.GenericBeaconBody) (sigs [][]byte, msgs [][]byte, pubKeys [][]byte, err error) {
	// From PQ, ProcessBlock verifies the XMSS header signatures in verifyPQSignatures
	if s.Version() >= clparams.IzarVersion {
		if err = forEachProcess(s, blockBody.GetProposerSlashings(), impl.ProcessProposerSlashing); err != nil {
			err = fmt.Errorf("ProcessProposerSlashing: %w", err)
		}
		return
	}
	// Process each proposer slashing
	err = solid.RangeErr[*cltypes.ProposerSlashing](blockBody.GetProposerSlashings(), func(index int, propSlashing *cltypes.ProposerSlashing, length int) error {
		for _, signedHeader := range []*cltypes.SignedBeaconBlockHeader{propSlashing.Header1, propSlashing.Header2} {
			proposer, err := s.ValidatorForValidatorIndex(int(propSlashing.Header1.Header.ProposerIndex))
			if err != nil {
				return err
			}

			domain, err := s.GetDomain(
				s.BeaconConfig().DomainBeaconProposer,
				state.GetEpochAtSlot(s.BeaconConfig(), signedHeader.Header.Slot),
			)
			if err != nil {
				return fmt.Errorf("unable to get domain: %w", err)
			}
			signingRoot, err := fork.ComputeSigningRoot(signedHeader.Header, domain)
			if err != nil {
				return fmt.Errorf("unable to compute signing root: %w", err)
			}
			pk := proposer.PublicKey()
			sigs, msgs, pubKeys = append(sigs, signedHeader.Signature[:]), append(msgs, signingRoot[:]), append(pubKeys, pk[:])
		}

		if err = impl.ProcessProposerSlashing(s, propSlashing); err != nil {
			return fmt.Errorf("ProcessProposerSlashing: %w", err)
		}
		return nil
	})

	return
}

func processVoluntaryExits(impl BlockOperationProcessor, s abstract.BeaconState, blockBody cltypes.GenericBeaconBody) (sigs [][]byte, msgs [][]byte, pubKeys [][]byte, err error) {
	// TODO: Refactor the batch signature verification
	// Process each voluntary exit.
	err = solid.RangeErr[*cltypes.SignedVoluntaryExit](blockBody.GetVoluntaryExits(), func(index int, exit *cltypes.SignedVoluntaryExit, length int) error {
		voluntaryExit := exit.VoluntaryExit

		// We can skip it in some instances if we want to optimistically sync up.
		if impl.FullValidate() {
			// Domain is always computed with CAPELLA_FORK_VERSION for >= Deneb
			var domain []byte
			if s.Version() < clparams.DenebVersion {
				domain, err = s.GetDomain(s.BeaconConfig().DomainVoluntaryExit, voluntaryExit.Epoch)
			} else {
				domain, err = fork.ComputeDomain(s.BeaconConfig().DomainVoluntaryExit[:], utils.Uint32ToBytes4(uint32(s.BeaconConfig().CapellaForkVersion)), s.GenesisValidatorsRoot())
			}
			if err != nil {
				return err
			}
			signingRoot, err := fork.ComputeSigningRoot(voluntaryExit, domain)
			if err != nil {
				return err
			}

			var pk [48]byte
			if s.Version() >= clparams.GloasVersion && state.IsBuilderIndex(voluntaryExit.ValidatorIndex) {
				return fmt.Errorf("ProcessVoluntaryExit: builder index voluntary exits are not supported")
			} else {
				validator, err := s.ValidatorForValidatorIndex(int(voluntaryExit.ValidatorIndex))
				if err != nil {
					return err
				}
				pk = validator.PublicKey()
			}
			sigs, msgs, pubKeys = append(sigs, exit.Signature[:]), append(msgs, signingRoot[:]), append(pubKeys, pk[:])
		}

		if err = impl.ProcessVoluntaryExit(s, exit); err != nil {
			return fmt.Errorf("ProcessVoluntaryExit: %w", err)
		}
		return nil
	})

	return
}

func processBlsToExecutionChanges(impl BlockOperationProcessor, s abstract.BeaconState, blockBody cltypes.GenericBeaconBody) (sigs [][]byte, msgs [][]byte, pubKeys [][]byte, err error) {
	// Process each execution change. this will only have entries after the capella fork.
	err = solid.RangeErr[*cltypes.SignedBLSToExecutionChange](blockBody.GetExecutionChanges(), func(index int, addressChange *cltypes.SignedBLSToExecutionChange, length int) error {
		change := addressChange.Message

		beaconConfig := s.BeaconConfig()
		validator, err := s.ValidatorForValidatorIndex(int(change.ValidatorIndex))
		if err != nil {
			return err
		}

		if impl.FullValidate() {
			// Perform full validation if requested.
			wc := validator.WithdrawalCredentials()
			// Check the validator's withdrawal credentials prefix.
			if wc[0] != byte(beaconConfig.BLSWithdrawalPrefixByte) {
				return errors.New("invalid withdrawal credentials prefix")
			}

			// Check the validator's withdrawal credentials against the provided message.
			hashedFrom := crypto.Sha256(change.From[:])
			if !bytes.Equal(hashedFrom[1:], wc[1:]) {
				return errors.New("invalid withdrawal credentials")
			}

			// Compute the signing domain and verify the message signature.
			domain, err := fork.ComputeDomain(
				beaconConfig.DomainBLSToExecutionChange[:],
				utils.Uint32ToBytes4(uint32(beaconConfig.GenesisForkVersion)),
				s.GenesisValidatorsRoot(),
			)
			if err != nil {
				return err
			}
			signedRoot, err := fork.ComputeSigningRoot(change, domain)
			if err != nil {
				return err
			}
			sigs, msgs, pubKeys = append(sigs, addressChange.Signature[:]), append(msgs, signedRoot[:]), append(pubKeys, change.From[:])
		}

		if err := impl.ProcessBlsToExecutionChange(s, addressChange); err != nil {
			return fmt.Errorf("ProcessBlsToExecutionChange: %w", err)
		}
		return nil
	})

	return
}
