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

	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/gossip"
	st "github.com/erigontech/erigon/cl/phase1/core/state"
	serviceinterface "github.com/erigontech/erigon/cl/phase1/network/services/service_interface"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/libp2p/go-libp2p/core/peer"
)

type proposerSlashingService struct {
	operationsPool    pool.OperationsPool
	syncedDataManager synced_data.SyncedData
	beaconCfg         *clparams.BeaconChainConfig
	ethClock          eth_clock.EthereumClock
	emitters          *beaconevents.EventEmitter

	seenMu        sync.Mutex
	seenProposers map[uint64][]seenProposerSlashing
}

type seenProposerSlashing struct {
	epoch  uint64
	domain common.Hash
}

func NewProposerSlashingService(
	operationsPool pool.OperationsPool,
	syncedDataManager synced_data.SyncedData,
	beaconCfg *clparams.BeaconChainConfig,
	ethClock eth_clock.EthereumClock,
	emitters *beaconevents.EventEmitter,
) *proposerSlashingService {
	return &proposerSlashingService{
		operationsPool:    operationsPool,
		syncedDataManager: syncedDataManager,
		beaconCfg:         beaconCfg,
		ethClock:          ethClock,
		emitters:          emitters,
	}
}

func (s *proposerSlashingService) Names() []string {
	return []string{gossip.TopicNameProposerSlashing}
}

func (s *proposerSlashingService) IsMyGossipMessage(name string) bool {
	return name == gossip.TopicNameProposerSlashing
}

func (s *proposerSlashingService) DecodeGossipMessage(_ peer.ID, data []byte, version clparams.StateVersion) (*cltypes.ProposerSlashing, error) {
	obj := &cltypes.ProposerSlashing{}
	if err := decodeGossipSSZ(obj, data, version); err != nil {
		return nil, err
	}
	return obj, nil
}

func (s *proposerSlashingService) ProcessMessage(ctx context.Context, subnet *uint64, msg *cltypes.ProposerSlashing) error {
	// https://github.com/ethereum/consensus-specs/blob/dev/specs/phase0/p2p-interface.md#proposer_slashing

	if msg == nil || msg.Header1 == nil || msg.Header1.Header == nil {
		return errors.New("proposer slashing is missing signed_header_1 or its message")
	}
	h1 := msg.Header1.Header
	pIndex := h1.ProposerIndex
	_, fromGossip := serviceinterface.GossipPeer(ctx)
	if fromGossip && s.seenOnHead(pIndex) {
		return ErrIgnore
	}
	if msg.Header2 == nil || msg.Header2.Header == nil {
		return errors.New("proposer slashing is missing signed_header_2 or its message")
	}
	h2 := msg.Header2.Header

	// Verify header slots match
	if h1.Slot != h2.Slot {
		return fmt.Errorf("non-matching slots on proposer slashing: %d != %d", h1.Slot, h2.Slot)
	}

	// Verify header proposer indices match
	if h1.ProposerIndex != h2.ProposerIndex {
		return fmt.Errorf("non-matching proposer indices proposer slashing: %d != %d", h1.ProposerIndex, h2.ProposerIndex)
	}

	// Verify the headers are different
	if *h1 == *h2 {
		return errors.New("proposee slashing headers are the same")
	}

	return s.syncedDataManager.ViewHeadState(func(state *st.CachingBeaconState) error {
		if fromGossip && s.seen(state, pIndex, nil) {
			return ErrIgnore
		}
		proposer, err := state.ValidatorForValidatorIndex(int(h1.ProposerIndex))
		if err != nil {
			return fmt.Errorf("unable to retrieve state: %w", err)
		}
		// Gossip is bounded by the wall clock, API submissions by the state they are validated on.
		// The head can lag an epoch boundary, so checking gossip against the state would reject a
		// slashable proposer and get the forwarding peer banned.
		checkEpoch := st.Epoch(state)
		if fromGossip {
			checkEpoch = s.ethClock.GetCurrentEpoch()
		}
		if !proposer.IsSlashable(checkEpoch) {
			return fmt.Errorf("proposer is not slashable: %v", proposer)
		}

		epoch := st.GetEpochAtSlot(s.beaconCfg, h1.Slot)
		domain, err := state.GetDomain(s.beaconCfg.DomainBeaconProposer, epoch)
		if err != nil {
			return fmt.Errorf("unable to get domain: %w", err)
		}
		// Verify signatures for both headers
		for _, signedHeader := range []*cltypes.SignedBeaconBlockHeader{msg.Header1, msg.Header2} {
			pk := proposer.PublicKey()
			signingRoot, err := computeSigningRoot(signedHeader.Header, domain)
			if err != nil {
				return fmt.Errorf("unable to compute signing root: %w", err)
			}
			valid, err := blsVerify(signedHeader.Signature[:], signingRoot[:], pk[:])
			if err != nil {
				return fmt.Errorf("unable to verify signature: %w", err)
			}
			if !valid {
				return fmt.Errorf("invalid signature: signature %v, root %v, pubkey %v", signedHeader.Signature[:], signingRoot[:], pk)
			}
		}

		if s.seen(state, pIndex, &seenProposerSlashing{epoch: epoch, domain: common.BytesToHash(domain)}) {
			return ErrIgnore
		}
		s.operationsPool.ProposerSlashingsPool.Insert(pool.ComputeKeyForProposerSlashing(msg), msg)
		s.emitters.Operation().SendProposerSlashing(msg)
		return nil
	})
}

func (s *proposerSlashingService) seenOnHead(pIndex uint64) bool {
	var seen bool
	if err := s.syncedDataManager.ViewHeadState(func(state *st.CachingBeaconState) error {
		seen = s.seen(state, pIndex, nil)
		return nil
	}); err != nil {
		s.seenMu.Lock()
		defer s.seenMu.Unlock()
		seen = len(s.seenProposers[pIndex]) > 0
	}
	return seen
}

func (s *proposerSlashingService) seen(state *st.CachingBeaconState, pIndex uint64, accepted *seenProposerSlashing) bool {
	s.seenMu.Lock()
	defer s.seenMu.Unlock()
	// A proposer counts as seen while any of its accepted slashings still verifies on the head.
	for _, prev := range s.seenProposers[pIndex] {
		if domain, err := state.GetDomain(s.beaconCfg.DomainBeaconProposer, prev.epoch); err == nil && common.BytesToHash(domain) == prev.domain {
			return true
		}
	}
	if accepted != nil {
		if s.seenProposers == nil {
			s.seenProposers = map[uint64][]seenProposerSlashing{}
		}
		s.seenProposers[pIndex] = append(s.seenProposers[pIndex], *accepted)
	}
	return false
}
