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
	"sync"
	"time"

	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/gossip"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/transition/impl/eth2"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/node/gointerfaces/sentinelproto"
	"github.com/libp2p/go-libp2p/core/peer"
)

type voluntaryExitService struct {
	operationsPool         pool.OperationsPool
	emitters               *beaconevents.EventEmitter
	syncedDataManager      synced_data.SyncedData
	beaconCfg              *clparams.BeaconChainConfig
	ethClock               eth_clock.EthereumClock
	batchSignatureVerifier *BatchSignatureVerifier
	seen                   *seenValidators
	immediateMu            sync.Mutex
	now                    func() time.Time
}

// SignedVoluntaryExitForGossip type represents SignedVoluntaryExit with the gossip data where it's coming from.
type SignedVoluntaryExitForGossip struct {
	SignedVoluntaryExit   *cltypes.SignedVoluntaryExit
	Receiver              *sentinelproto.Peer
	ImmediateVerification bool
}

func NewVoluntaryExitService(
	operationsPool pool.OperationsPool,
	emitters *beaconevents.EventEmitter,
	syncedDataManager synced_data.SyncedData,
	beaconCfg *clparams.BeaconChainConfig,
	ethClock eth_clock.EthereumClock,
	batchSignatureVerifier *BatchSignatureVerifier,
) VoluntaryExitService {
	return &voluntaryExitService{
		operationsPool:         operationsPool,
		emitters:               emitters,
		syncedDataManager:      syncedDataManager,
		beaconCfg:              beaconCfg,
		ethClock:               ethClock,
		batchSignatureVerifier: batchSignatureVerifier,
		seen:                   &seenValidators{},
		now:                    time.Now,
	}
}

func (s *voluntaryExitService) Names() []string {
	return []string{gossip.TopicNameVoluntaryExit}
}

func (s *voluntaryExitService) IsMyGossipMessage(name string) bool {
	return name == gossip.TopicNameVoluntaryExit
}

func (s *voluntaryExitService) DecodeGossipMessage(pid peer.ID, data []byte, version clparams.StateVersion) (*SignedVoluntaryExitForGossip, error) {
	obj := &SignedVoluntaryExitForGossip{
		Receiver:            &sentinelproto.Peer{Pid: pid.String()},
		SignedVoluntaryExit: &cltypes.SignedVoluntaryExit{},
	}
	if err := decodeGossipSSZ(obj.SignedVoluntaryExit, data, version); err != nil {
		return nil, err
	}
	return obj, nil
}

func (s *voluntaryExitService) ProcessMessage(ctx context.Context, subnet *uint64, msg *SignedVoluntaryExitForGossip) error {
	if msg == nil || msg.SignedVoluntaryExit == nil || msg.SignedVoluntaryExit.VoluntaryExit == nil {
		return errors.New("invalid voluntary exit")
	}
	// ref: https://github.com/ethereum/consensus-specs/blob/dev/specs/phase0/p2p-interface.md#voluntary_exit
	voluntaryExit := msg.SignedVoluntaryExit.VoluntaryExit

	// [IGNORE] The voluntary exit is the first valid voluntary exit received for the validator with index signed_voluntary_exit.message.validator_index.
	if !msg.ImmediateVerification {
		if s.seen.contains(voluntaryExit.ValidatorIndex) {
			return ErrIgnore
		}
	}

	currentEpoch := uint64(0)
	now := s.now().Add(maximumGossipClockDisparity)
	if !now.Before(s.ethClock.GetSlotTime(0)) {
		currentEpoch = s.ethClock.GetEpochAtSlot(s.ethClock.GetSlotByTime(now))
	}
	if voluntaryExit.Epoch > currentEpoch {
		if msg.ImmediateVerification {
			return errors.New("exits must specify an epoch when they become valid; they are not valid before then")
		}
		return ErrIgnore
	}

	var (
		signingRoot common.Hash
		pk          common.Bytes48
		domain      []byte
	)

	// ref: https://github.com/ethereum/consensus-specs/blob/dev/specs/phase0/beacon-chain.md#voluntary-exits
	// def process_voluntary_exit(state: BeaconState, signed_voluntary_exit: SignedVoluntaryExit) -> None:
	if err := s.syncedDataManager.ViewHeadState(func(state *state.CachingBeaconState) error {
		val, err := state.ValidatorForValidatorIndex(int(voluntaryExit.ValidatorIndex))
		if err != nil {
			if msg.ImmediateVerification {
				return err
			}
			return ErrIgnore
		}
		curEpoch := state.Slot() / s.beaconCfg.SlotsPerEpoch

		if val.ExitEpoch() != s.beaconCfg.FarFutureEpoch {
			if msg.ImmediateVerification {
				return fmt.Errorf("verify exit has not been initiated. exitEpoch: %d, farFutureEpoch: %d", val.ExitEpoch(), s.beaconCfg.FarFutureEpoch)
			}
			return ErrIgnore
		}
		// Verify the validator is active
		// assert is_active_validator(validator, get_current_epoch(state))
		if !val.Active(curEpoch) {
			if !msg.ImmediateVerification && val.Active(currentEpoch) {
				return ErrIgnore
			}
			return errors.New("validator is not active")
		}

		// Verify the validator has been active long enough
		// assert get_current_epoch(state) >= validator.activation_epoch + SHARD_COMMITTEE_PERIOD
		eligibleEpoch := val.ActivationEpoch() + s.beaconCfg.ShardCommitteePeriod
		if curEpoch < eligibleEpoch {
			if !msg.ImmediateVerification && currentEpoch >= eligibleEpoch {
				return ErrIgnore
			}
			return errors.New("verify the validator has been active long enough")
		}

		if state.Version() >= clparams.ElectraVersion && eth2.GetPendingBalanceToWithdraw(state, voluntaryExit.ValidatorIndex) != 0 {
			if msg.ImmediateVerification {
				return errors.New("validator has pending withdrawals in the queue")
			}
			return ErrIgnore
		}

		// Verify signature
		// domain = get_domain(state, DOMAIN_VOLUNTARY_EXIT, voluntary_exit.epoch)
		// signing_root = compute_signing_root(voluntary_exit, domain)
		// assert bls.Verify(validator.pubkey, signing_root, signed_voluntary_exit.signature)
		pk = val.PublicKey()
		domainType := s.beaconCfg.DomainVoluntaryExit
		if state.Version() < clparams.DenebVersion {
			domain, err = state.GetDomain(domainType, voluntaryExit.Epoch)
		} else if state.Version() >= clparams.DenebVersion {
			domain, err = fork.ComputeDomain(domainType[:], utils.Uint32ToBytes4(uint32(s.beaconCfg.CapellaForkVersion)), state.GenesisValidatorsRoot())
		}
		if err != nil {
			return err
		}
		signingRoot, err = computeSigningRoot(voluntaryExit, domain)
		return err
	}); err != nil {
		return err
	}
	signingRoot, err := computeSigningRoot(voluntaryExit, domain)
	if err != nil {
		return err
	}
	restore := false

	aggregateVerificationData := &AggregateVerificationData{
		Signatures:  [][]byte{msg.SignedVoluntaryExit.Signature[:]},
		SignRoots:   [][]byte{signingRoot[:]},
		Pks:         [][]byte{pk[:]},
		SendingPeer: msg.Receiver,
		Claim: func() error {
			if msg.ImmediateVerification {
				if s.seen.claim(voluntaryExit.ValidatorIndex) {
					return nil
				}
				if s.seen.isPending(voluntaryExit.ValidatorIndex) ||
					s.operationsPool.VoluntaryExitsPool.Has(voluntaryExit.ValidatorIndex) ||
					!s.seen.signatureMatches(voluntaryExit.ValidatorIndex, msg.SignedVoluntaryExit.Signature) {
					return ErrIgnore
				}
				restore = true
				return nil
			}
			if !s.seen.claimPending(voluntaryExit.ValidatorIndex) {
				return ErrIgnore
			}
			return nil
		},
	}

	if !msg.ImmediateVerification {
		aggregateVerificationData.F = func() {
			s.storeVerifiedExit(msg.SignedVoluntaryExit, false)
		}
		return s.batchSignatureVerifier.VerifyVoluntaryExit(ctx, aggregateVerificationData)
	}
	s.immediateMu.Lock()
	defer s.immediateMu.Unlock()
	return s.batchSignatureVerifier.immediateVerificationAndStore(aggregateVerificationData, func() bool {
		return s.storeVerifiedExit(msg.SignedVoluntaryExit, restore)
	})
}

func (s *voluntaryExitService) storeVerifiedExit(exit *cltypes.SignedVoluntaryExit, restore bool) bool {
	var stored bool
	if restore {
		stored = s.operationsPool.VoluntaryExitsPool.InsertAfterEviction(exit.VoluntaryExit.ValidatorIndex, exit)
	} else {
		stored = s.operationsPool.VoluntaryExitsPool.Insert(exit.VoluntaryExit.ValidatorIndex, exit)
	}
	if !stored {
		s.seen.releasePending(exit.VoluntaryExit.ValidatorIndex)
		return false
	}
	s.seen.remember(exit.VoluntaryExit.ValidatorIndex, exit.Signature)
	s.emitters.Operation().SendVoluntaryExit(exit)
	return true
}
