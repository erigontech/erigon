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
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/libp2p/go-libp2p/core/peer"

	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/gossip"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/node/gointerfaces/sentinelproto"
)

// SignedBLSToExecutionChangeForGossip type represents SignedBLSToExecutionChange with the gossip data where it's coming from.
type SignedBLSToExecutionChangeForGossip struct {
	SignedBLSToExecutionChange *cltypes.SignedBLSToExecutionChange
	Receiver                   *sentinelproto.Peer
	ImmediateVerification      bool
}

type blsToExecutionChangeService struct {
	operationsPool         pool.OperationsPool
	emitters               *beaconevents.EventEmitter
	syncedDataManager      synced_data.SyncedData
	beaconCfg              *clparams.BeaconChainConfig
	ethClock               eth_clock.EthereumClock
	batchSignatureVerifier *BatchSignatureVerifier
	seen                   *seenValidators
	immediateMu            sync.Mutex
}

func NewBLSToExecutionChangeService(
	operationsPool pool.OperationsPool,
	emitters *beaconevents.EventEmitter,
	syncedDataManager synced_data.SyncedData,
	beaconCfg *clparams.BeaconChainConfig,
	ethClock eth_clock.EthereumClock,
	batchSignatureVerifier *BatchSignatureVerifier,
) BLSToExecutionChangeService {
	return &blsToExecutionChangeService{
		operationsPool:         operationsPool,
		emitters:               emitters,
		syncedDataManager:      syncedDataManager,
		beaconCfg:              beaconCfg,
		ethClock:               ethClock,
		batchSignatureVerifier: batchSignatureVerifier,
		seen:                   &seenValidators{},
	}
}

func (s *blsToExecutionChangeService) Names() []string {
	return []string{gossip.TopicNameBlsToExecutionChange}
}

func (s *blsToExecutionChangeService) IsMyGossipMessage(name string) bool {
	return name == gossip.TopicNameBlsToExecutionChange
}

func (s *blsToExecutionChangeService) DecodeGossipMessage(pid peer.ID, data []byte, version clparams.StateVersion) (*SignedBLSToExecutionChangeForGossip, error) {
	obj := &SignedBLSToExecutionChangeForGossip{
		Receiver:                   &sentinelproto.Peer{Pid: pid.String()},
		SignedBLSToExecutionChange: &cltypes.SignedBLSToExecutionChange{},
	}
	if err := decodeGossipSSZ(obj.SignedBLSToExecutionChange, data, version); err != nil {
		return nil, err
	}
	return obj, nil
}

func (s *blsToExecutionChangeService) ProcessMessage(ctx context.Context, subnet *uint64, msg *SignedBLSToExecutionChangeForGossip) error {
	if msg == nil || msg.SignedBLSToExecutionChange == nil || msg.SignedBLSToExecutionChange.Message == nil {
		return errors.New("invalid BLS to execution change")
	}
	// The head can lag the fork epoch when slots are missed. The validator
	// credentials and genesis root needed by the API are available before Capella.
	if msg.ImmediateVerification && s.ethClock.GetCurrentEpoch() < s.beaconCfg.CapellaForkEpoch {
		return errors.New("cannot submit BLS to execution changes before Capella")
	}
	// https://github.com/ethereum/consensus-specs/blob/dev/specs/capella/p2p-interface.md#bls_to_execution_change
	// [IGNORE] The signed_bls_to_execution_change is the first valid signed bls to execution change received
	// for the validator with index signed_bls_to_execution_change.message.validator_index.
	change := msg.SignedBLSToExecutionChange.Message
	if !msg.ImmediateVerification {
		if s.seen.contains(change.ValidatorIndex) || s.operationsPool.BLSToExecutionChangesPool.Has(msg.SignedBLSToExecutionChange.Signature) {
			return ErrIgnore
		}
	}

	var wc, genesisValidatorRoot common.Hash
	if err := s.syncedDataManager.ViewHeadState(func(stateReader *state.CachingBeaconState) error {
		if !msg.ImmediateVerification && stateReader.Version() < clparams.CapellaVersion {
			return ErrIgnore
		}
		// ref: https://github.com/ethereum/consensus-specs/blob/dev/specs/capella/beacon-chain.md#new-process_bls_to_execution_change
		// assert address_change.validator_index < len(state.validators)
		validator, err := stateReader.ValidatorForValidatorIndex(int(change.ValidatorIndex))
		if err != nil {
			return fmt.Errorf("unable to retrieve validator: %w", err)
		}
		wc = validator.WithdrawalCredentials()

		// assert bls.Verify(address_change.from_bls_pubkey, signing_root, signed_address_change.signature)
		genesisValidatorRoot = stateReader.GenesisValidatorsRoot()
		return nil
	}); err != nil {
		return err
	}

	// assert validator.withdrawal_credentials[:1] == BLS_WITHDRAWAL_PREFIX
	if wc[0] != byte(s.beaconCfg.BLSWithdrawalPrefixByte) {
		return errors.New("invalid withdrawal credentials prefix")
	}

	// assert validator.withdrawal_credentials[1:] == hash(address_change.from_bls_pubkey)[1:]
	// Perform full validation if requested.
	// Check the validator's withdrawal credentials against the provided message.
	hashedFrom := crypto.Sha256(change.From[:])
	if !bytes.Equal(hashedFrom[1:], wc[1:]) {
		return errors.New("invalid withdrawal credentials hash")
	}

	domain, err := fork.ComputeDomain(s.beaconCfg.DomainBLSToExecutionChange[:], utils.Uint32ToBytes4(uint32(s.beaconCfg.GenesisForkVersion)), genesisValidatorRoot)
	if err != nil {
		return err
	}
	signedRoot, err := computeSigningRoot(change, domain)
	if err != nil {
		return err
	}
	restore := false

	aggregateVerificationData := &AggregateVerificationData{
		Signatures:  [][]byte{msg.SignedBLSToExecutionChange.Signature[:]},
		SignRoots:   [][]byte{signedRoot[:]},
		Pks:         [][]byte{change.From[:]},
		SendingPeer: msg.Receiver,
		Claim: func() error {
			if msg.ImmediateVerification {
				s.immediateMu.Lock()
			}
			if msg.ImmediateVerification {
				if s.seen.claim(change.ValidatorIndex) {
					return nil
				}
				if !s.seen.isPending(change.ValidatorIndex) && !s.hasPooledChange(change.ValidatorIndex) {
					restore = true
					return nil
				}
				s.immediateMu.Unlock()
				return ErrIgnore
			}
			if !s.seen.claimPending(change.ValidatorIndex) {
				return ErrIgnore
			}
			return nil
		},
	}
	if msg.ImmediateVerification {
		return s.batchSignatureVerifier.immediateVerificationAndStore(aggregateVerificationData, func() bool {
			defer s.immediateMu.Unlock()
			return s.storeVerifiedChange(msg.SignedBLSToExecutionChange, restore)
		})
	}
	aggregateVerificationData.F = func() {
		defer s.seen.releasePending(change.ValidatorIndex)
		s.storeVerifiedChange(msg.SignedBLSToExecutionChange, false)
	}
	return s.batchSignatureVerifier.VerifyBlsToExecutionChange(ctx, aggregateVerificationData)
}

func (s *blsToExecutionChangeService) hasPooledChange(validatorIndex uint64) bool {
	for _, change := range s.operationsPool.BLSToExecutionChangesPool.Raw() {
		if change != nil && change.Message != nil && change.Message.ValidatorIndex == validatorIndex {
			return true
		}
	}
	return false
}

func (s *blsToExecutionChangeService) storeVerifiedChange(change *cltypes.SignedBLSToExecutionChange, restore bool) bool {
	if restore {
		if !s.operationsPool.BLSToExecutionChangesPool.InsertAfterEviction(change.Signature, change) {
			return false
		}
	} else if !s.operationsPool.BLSToExecutionChangesPool.Insert(change.Signature, change) {
		return false
	}
	s.emitters.Operation().SendBlsToExecution(change)
	return true
}
