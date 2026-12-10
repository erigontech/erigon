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

package pq_aggregator

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/cl/utils/pqcrypto"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
)

var ErrNotAggregator = errors.New("validator is not in the aggregation committee")

// Service builds the aggregates of local PQ aggregators. The aggregator at a position of the aggregation committee
// proves the single attestations of its committee that arrived before its cutoff, in its own goroutine, so proving
// never runs on the gossip or fork-choice path. The validator client signs and publishes the aggregate.
type Service struct {
	ctx        context.Context
	cfg        *clparams.BeaconChainConfig
	clock      eth_clock.EthereumClock
	syncedData synced_data.SyncedData
	pool       *pool.PQAttestationPool
	now        func() time.Time
	waitUntil  func(ctx context.Context, at time.Time) error

	mu     sync.Mutex
	duties map[dutyKey][]*duty // sorted by position
}

type dutyKey struct {
	slot, committeeIndex uint64
}

type duty struct {
	position uint64
	done     chan struct{}
	// set before done is closed; aggregate is nil if there was nothing to aggregate
	aggregate *pool.PQAggregate
	dataRoot  common.Hash
	err       error
}

func NewService(ctx context.Context, cfg *clparams.BeaconChainConfig, clock eth_clock.EthereumClock, syncedData synced_data.SyncedData, pqPool *pool.PQAttestationPool) *Service {
	return &Service{
		ctx:        ctx,
		cfg:        cfg,
		clock:      clock,
		syncedData: syncedData,
		pool:       pqPool,
		now:        time.Now,
		waitUntil:  waitUntil,
		duties:     make(map[dutyKey][]*duty),
	}
}

func waitUntil(ctx context.Context, at time.Time) error {
	timer := time.NewTimer(time.Until(at))
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Service) slotTime(slot, ms uint64) time.Time {
	return s.clock.GetSlotTime(slot).Add(time.Duration(ms) * time.Millisecond)
}

// AddDuty schedules the aggregate of validatorIndex at its position in the aggregation committee of the committee.
func (s *Service) AddDuty(slot, committeeIndex, validatorIndex uint64) error {
	position := -1
	if err := s.syncedData.ViewHeadState(func(headState *state.CachingBeaconState) error {
		committee, err := state.GetAggregationCommittee(headState, slot, committeeIndex)
		position = slices.Index(committee, validatorIndex)
		return err
	}); err != nil {
		return err
	}
	if position < 0 {
		return fmt.Errorf("%w: validator %d, slot %d, committee %d", ErrNotAggregator, validatorIndex, slot, committeeIndex)
	}
	s.schedule(dutyKey{slot: slot, committeeIndex: committeeIndex}, uint64(position))
	return nil
}

func (s *Service) schedule(key dutyKey, position uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	current := s.clock.GetSlotByTime(s.now())
	// A validator client subscribes to its whole epoch again, so a slot that is gone must not come back. Duties are
	// known at most one epoch ahead.
	if key.slot+2 < current || key.slot/s.cfg.SlotsPerEpoch > current/s.cfg.SlotsPerEpoch+1 {
		return
	}
	maps.DeleteFunc(s.duties, func(k dutyKey, _ []*duty) bool { return k.slot+2 < current })
	at, found := slices.BinarySearchFunc(s.duties[key], position, func(d *duty, p uint64) int { return cmp.Compare(d.position, p) })
	if found {
		return
	}
	d := &duty{position: position, done: make(chan struct{})}
	s.duties[key] = slices.Insert(s.duties[key], at, d)
	go s.run(key, d)
}

func (s *Service) run(key dutyKey, d *duty) {
	defer close(d.done)
	if d.err = s.waitUntil(s.ctx, s.slotTime(key.slot, s.cfg.AggregationCutoffMs(d.position))); d.err != nil {
		return
	}
	// Duties are added in any order, so the position before this one is read at the cutoff.
	s.mu.Lock()
	var previous *duty
	if at := slices.Index(s.duties[key], d); at > 0 {
		previous = s.duties[key][at-1]
	}
	s.mu.Unlock()
	d.aggregate, d.dataRoot, d.err = s.build(key, previous)
	if d.err != nil {
		log.Warn("[PQ aggregator] could not build the aggregate", "slot", key.slot, "committee", key.committeeIndex, "position", d.position, "err", d.err)
	}
}

// bestVote returns the attestation data with the most single attestations, and their signatures by attester.
func bestVote(singles []*solid.SingleAttestation) (*solid.AttestationData, common.Hash, map[uint64][]byte, error) {
	type vote struct {
		data       *solid.AttestationData
		signatures map[uint64][]byte
	}
	votes := make(map[common.Hash]*vote)
	for _, single := range singles {
		root, err := single.Data.HashSSZ()
		if err != nil {
			return nil, common.Hash{}, nil, err
		}
		v, ok := votes[root]
		if !ok {
			v = &vote{data: single.Data, signatures: make(map[uint64][]byte)}
			votes[root] = v
		}
		v.signatures[single.AttesterIndex] = single.XMSSSignature
	}
	if len(votes) == 0 {
		return nil, common.Hash{}, nil, nil
	}
	best := slices.MaxFunc(slices.Collect(maps.Keys(votes)), func(a, b common.Hash) int {
		if c := cmp.Compare(len(votes[a].signatures), len(votes[b].signatures)); c != 0 {
			return c
		}
		return bytes.Compare(b[:], a[:])
	})
	return votes[best].data, best, votes[best].signatures, nil
}

func (s *Service) build(key dutyKey, previous *duty) (*pool.PQAggregate, common.Hash, error) {
	data, dataRoot, signaturesByAttester, err := bestVote(s.pool.SingleAttestations(key.slot, key.committeeIndex))
	if err != nil || data == nil {
		return nil, common.Hash{}, err
	}
	var (
		att        *solid.Attestation
		signatures [][]byte
		statements []pqcrypto.Statement
	)
	if err := s.syncedData.ViewHeadState(func(headState *state.CachingBeaconState) error {
		committee, err := headState.GetBeaconCommitee(key.slot, key.committeeIndex)
		if err != nil {
			return err
		}
		// one bit per member, then the length bit
		bits := make([]byte, len(committee)/8+1)
		for i, index := range committee {
			if signature, ok := signaturesByAttester[uint64(index)]; ok {
				signatures = append(signatures, signature)
				bits[i/8] |= 1 << (i % 8)
			}
		}
		bits[len(committee)/8] |= 1 << (len(committee) % 8)
		aggregationBits := solid.BitlistFromBytes(bits, int(s.cfg.MaxValidatorsPerCommittee*s.cfg.MaxCommitteesPerSlotPQ))
		committeeBits := solid.NewBitVector(int(s.cfg.MaxCommitteesPerSlotPQ))
		if err := committeeBits.SetBitAt(int(key.committeeIndex), true); err != nil {
			return err
		}
		att = &solid.Attestation{AggregationBits: aggregationBits, Data: data, CommitteeBits: committeeBits}
		att.SetVersion(clparams.PQVersion)
		statements, err = state.GetAttestationStatements(headState, att)
		return err
	}); err != nil {
		return nil, common.Hash{}, err
	}
	if len(signatures) == 0 {
		return nil, common.Hash{}, nil
	}
	if previous != nil {
		select {
		case <-previous.done:
		case <-s.ctx.Done():
			return nil, common.Hash{}, s.ctx.Err()
		}
		if previous.aggregate != nil && previous.dataRoot == dataRoot &&
			utils.IsNonStrictSupersetBitlist(previous.aggregate.Attestation.AggregationBits.Bytes(), att.AggregationBits.Bytes()) {
			return previous.aggregate, dataRoot, nil
		}
	}
	covering, err := s.pool.Covering(att)
	if err != nil || covering != nil {
		return covering, dataRoot, err
	}
	proof, err := pqcrypto.ProveAggregates(statements, [][][]byte{signatures})
	if err != nil {
		return nil, common.Hash{}, err
	}
	return &pool.PQAggregate{Attestation: att, Proof: proof}, dataRoot, nil
}

// Aggregate returns the aggregate with the data root of the last position whose broadcast time has come, or nil if
// it has none. A committee with no registered aggregator is served as position 0.
func (s *Service) Aggregate(ctx context.Context, slot, committeeIndex uint64, dataRoot common.Hash) (*pool.PQAggregate, error) {
	key := dutyKey{slot: slot, committeeIndex: committeeIndex}
	s.mu.Lock()
	registered := len(s.duties[key]) > 0
	s.mu.Unlock()
	if !registered {
		s.schedule(key, 0)
	}
	// Half a delay of slack for a validator client whose clock runs ahead.
	now := s.now().Add(time.Duration(s.cfg.BpsToMs(s.cfg.AggregatorDelayBps)) * time.Millisecond / 2)
	s.mu.Lock()
	var due []*duty
	for _, d := range s.duties[key] {
		if len(due) == 0 || !s.slotTime(slot, s.cfg.AggregateDueMsPQ(d.position)).After(now) {
			due = append(due, d)
		}
	}
	s.mu.Unlock()
	var err error
	for _, d := range slices.Backward(due) {
		select {
		case <-d.done:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		if d.aggregate != nil && d.dataRoot == dataRoot {
			return d.aggregate, nil
		}
		if d.err != nil {
			err = d.err
		}
	}
	return nil, err
}
