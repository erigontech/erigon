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

package services

import (
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/telemetry"
	"github.com/erigontech/erigon/cl/utils/pqcrypto"
	"github.com/erigontech/erigon/common"
)

var errNotAggregator = errors.New("validator is not in the aggregation committee")

// xmssPublicKey returns the XMSS key of a PQ validator from its 48-byte state form.
func xmssPublicKey(pubkey common.Bytes48) [pqcrypto.PubkeyLength]byte {
	return [pqcrypto.PubkeyLength]byte(pubkey[48-pqcrypto.PubkeyLength:])
}

// verifyAttestationXMSS is the signature check of the PQ beacon_attestation gossip rule.
func verifyAttestationXMSS(syncedData synced_data.SyncedData, cfg *clparams.BeaconChainConfig, data *solid.AttestationData, validatorIndex uint64, sig []byte) error {
	pubkey, signingRoot, err := attestationSignatureData(syncedData, cfg, data, validatorIndex, data.Target.Epoch)
	if err != nil {
		return err
	}
	return pqcrypto.VerifyXMSS(xmssPublicKey(pubkey), pqcrypto.AttestationLeafIndex(data.Target.Epoch), signingRoot, sig)
}

// processPQAttestation verifies the XMSS signature, records the vote and keeps the attestation in the PQ pool.
// The aggregation pool keeps BLS aggregates, so the attestation does not go there.
func (s *attestationService) processPQAttestation(validatorIndex uint64, att *AttestationForGossip) error {
	single := att.SingleAttestation
	if err := verifyAttestationXMSS(s.syncedDataManager, s.beaconCfg, single.Data, validatorIndex, single.XMSSSignature); err != nil {
		return err
	}
	if !s.validatorVotes.claim(validatorIndex, single.Data.Target.Epoch) {
		return fmt.Errorf("%w: %w", ErrIgnore, ErrAttestationAlreadySeen)
	}
	s.pqAttestations.AddSingle(single)
	s.emitters.Operation().SendSingleAttestation(single)
	return nil
}

// aggregationCommittee reads the aggregation committee from the state that beaconCommittee reads the committee from.
func aggregationCommittee(fc forkchoice.ForkChoiceStorageReader, syncedData synced_data.SyncedData, target solid.Checkpoint, slot, committeeIndex uint64) ([]uint64, error) {
	var (
		aggregators    []uint64
		useTargetState bool
	)
	err := syncedData.ViewHeadStateWithIdentity(func(headState *state.CachingBeaconState, headRoot common.Hash, _ uint64) error {
		if !fc.HeadStateHasTargetShuffling(headState, headRoot, target) {
			useTargetState = true
			return nil
		}
		var err error
		aggregators, err = state.GetAggregationCommittee(headState, slot, committeeIndex)
		return err
	})
	if err != nil || !useTargetState {
		return aggregators, err
	}
	aggregators, err = fc.TargetAggregationCommittee(target, slot, committeeIndex)
	if err != nil {
		return nil, fmt.Errorf("%w: target aggregation committee: %w", ErrIgnore, err)
	}
	return aggregators, nil
}

// verifyAggregatorXMSS is the aggregator signature check of the PQ beacon_aggregate_and_proof gossip rule.
func verifyAggregatorXMSS(headState *state.CachingBeaconState, signedAggregate *cltypes.SignedAggregateAndProof) error {
	_, signingRoot, pubkey, err := AggregatorSignature(headState, signedAggregate)
	if err != nil {
		return err
	}
	leafIndex := pqcrypto.SlotLeafIndex(signedAggregate.Message.Aggregate.Data.Slot, pqcrypto.LeafOffsetAggregateAndProof)
	return pqcrypto.VerifyXMSS(xmssPublicKey(common.Bytes48(pubkey)), leafIndex, [32]byte(signingRoot), signedAggregate.XMSSSignature)
}

// verifyPQAggregate runs the aggregator, signature and STARK checks of the PQ beacon_aggregate_and_proof gossip
// rule. attestingIndices are in committee order, so they give the keys of the aggregate's single statement.
func (a *aggregateAndProofServiceImpl) verifyPQAggregate(attempt *telemetry.AggregateAttempt, signedAggregate *cltypes.SignedAggregateAndProof, committeeIndex uint64, attestingIndices []uint64) error {
	data := signedAggregate.Message.Aggregate.Data
	aggregators, err := aggregationCommittee(a.forkchoiceStore, a.syncedDataManager, data.Target, data.Slot, committeeIndex)
	if err != nil {
		return err
	}
	if !slices.Contains(aggregators, signedAggregate.Message.AggregatorIndex) {
		return errNotAggregator
	}
	statement := pqcrypto.Statement{
		Pubkeys:   make([][pqcrypto.PubkeyLength]byte, 0, len(attestingIndices)),
		LeafIndex: pqcrypto.AttestationLeafIndex(data.Target.Epoch),
	}
	if err := a.syncedDataManager.ViewHeadState(func(headState *state.CachingBeaconState) error {
		if err := verifyAggregatorXMSS(headState, signedAggregate); err != nil {
			return err
		}
		for _, index := range attestingIndices {
			validator, err := headState.ValidatorForValidatorIndex(int(index))
			if err != nil {
				return err
			}
			statement.Pubkeys = append(statement.Pubkeys, validator.XMSSPublicKey())
		}
		domain, err := fork.ComputeDomainAtEpoch(a.beaconCfg, a.beaconCfg.DomainBeaconAttester, data.Target.Epoch, headState.GenesisValidatorsRoot())
		if err != nil {
			return err
		}
		statement.Message, err = fork.ComputeSigningRoot(data, domain)
		return err
	}); err != nil {
		return err
	}
	start := time.Now()
	err = pqcrypto.VerifyAggregates([]pqcrypto.Statement{statement}, signedAggregate.Message.Proof.Bytes())
	attempt.ProofVerified(time.Since(start))
	return err
}
