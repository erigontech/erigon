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
	"context"
	"fmt"

	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/crypto/pq"
	"github.com/erigontech/erigon/cl/phase1/core/state"
)

// verifyAttestationXMSS is the signature check of the PQ beacon_attestation gossip rule.
func verifyAttestationXMSS(syncedData synced_data.SyncedData, cfg *clparams.BeaconChainConfig, data *solid.AttestationData, validatorIndex uint64, sig []byte) error {
	pubkey, signingRoot, err := attestationSignatureData(syncedData, cfg, data, validatorIndex, data.Target.Epoch)
	if err != nil {
		return err
	}
	return pq.XMSSVerify(state.RequestXMSSPubkey(pubkey), pq.SigningMessage(signingRoot), sig)
}

// processPQAttestation verifies the XMSS signature, records the vote and keeps the attestation in the PQ pool.
// The aggregation pool keeps BLS aggregates, so the attestation does not go there.
func (s *attestationService) processPQAttestation(ctx context.Context, validatorIndex uint64, att *AttestationForGossip, attestation *solid.Attestation, applyVote bool) error {
	single := att.SingleAttestation
	if err := verifyAttestationXMSS(s.syncedDataManager, s.beaconCfg, single.Data, validatorIndex, single.XMSSSignature); err != nil {
		return err
	}
	if !s.validatorVotes.claim(validatorIndex, single.Data.Target.Epoch) {
		return fmt.Errorf("%w: %w", ErrIgnore, ErrAttestationAlreadySeen)
	}
	if applyVote {
		vote := func() { s.forkchoiceStore.ProcessAttestingIndicies(attestation, []uint64{validatorIndex}) }
		if att.ImmediateProcess {
			vote()
		} else if err := s.batchSignatureVerifier.queueAttestationCallback(ctx, vote); err != nil {
			return err
		}
	}
	s.pqAttestations.AddSingle(single)
	s.emitters.Operation().SendSingleAttestation(single)
	return nil
}
