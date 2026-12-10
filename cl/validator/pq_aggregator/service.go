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
	"github.com/erigontech/erigon/cl/telemetry"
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
	telemetry  *telemetry.PQ

	mu     sync.Mutex
	duties map[dutyKey][]*duty // sorted by position
}

type dutyKey struct {
	slot, committeeIndex uint64
}

type duty struct {
	position uint64
	// The validator that registered the position; a position made for an unregistered request has none.
	owner  *uint64
	record *telemetry.CommitteeDuty
	done   chan struct{}
	// set before done is closed; aggregate is nil if there was nothing to aggregate
	aggregate *pool.PQAggregate
	dataRoot  common.Hash
	// The operation that proved aggregate, empty when it was not proved locally.
	operation string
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

// SetTelemetry sets the recorder of duties and proofs. It must be called before the first duty.
func (s *Service) SetTelemetry(pq *telemetry.PQ) {
	s.telemetry = pq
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
	var schedule telemetry.CommitteeSchedule
	if err := s.syncedData.ViewHeadState(func(headState *state.CachingBeaconState) error {
		committee, err := state.GetAggregationCommittee(headState, slot, committeeIndex)
		position = slices.Index(committee, validatorIndex)
		if err != nil || s.telemetry == nil {
			return err
		}
		// Without the members the duty is not recorded, which must not stop the aggregation.
		if members, err := headState.GetBeaconCommitee(slot, committeeIndex); err == nil {
			schedule.Members, schedule.CommitteesPerSlot = uint64(len(members)), headState.CommitteeCount(slot/s.cfg.SlotsPerEpoch)
		}
		return nil
	}); err != nil {
		return err
	}
	if position < 0 {
		return fmt.Errorf("%w: validator %d, slot %d, committee %d", ErrNotAggregator, validatorIndex, slot, committeeIndex)
	}
	s.schedule(dutyKey{slot: slot, committeeIndex: committeeIndex}, uint64(position), &validatorIndex, schedule)
	return nil
}

// schedule starts the aggregation of a position. The duty of an owner is recorded with the members and the committee
// count of schedule.
func (s *Service) schedule(key dutyKey, position uint64, owner *uint64, schedule telemetry.CommitteeSchedule) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	current := s.clock.GetSlotByTime(now)
	// A validator client subscribes to its whole epoch again, so a slot that is gone must not come back. Duties are
	// known at most one epoch ahead.
	if key.slot+2 < current || key.slot/s.cfg.SlotsPerEpoch > current/s.cfg.SlotsPerEpoch+1 {
		return
	}
	maps.DeleteFunc(s.duties, func(k dutyKey, duties []*duty) bool {
		if k.slot+2 >= current {
			return false
		}
		for _, d := range duties {
			d.record.Expire()
		}
		return true
	})
	at, found := slices.BinarySearchFunc(s.duties[key], position, func(d *duty, p uint64) int { return cmp.Compare(d.position, p) })
	schedule.Slot, schedule.CommitteeIndex, schedule.Position = key.slot, key.committeeIndex, position
	schedule.Collection = s.slotTime(key.slot, s.cfg.AggregationCutoffMs(position))
	schedule.Broadcast = s.slotTime(key.slot, s.cfg.AggregateDueMsPQ(position))
	if found {
		// A position made for an unregistered request takes the aggregator that registers before its cutoff.
		if d := s.duties[key][at]; d.owner == nil && owner != nil && now.Before(schedule.Collection) {
			d.owner, d.record = owner, s.telemetry.ScheduleCommittee(schedule)
		}
		return
	}
	d := &duty{position: position, owner: owner, done: make(chan struct{})}
	if owner != nil {
		d.record = s.telemetry.ScheduleCommittee(schedule)
	}
	s.duties[key] = slices.Insert(s.duties[key], at, d)
	go s.run(key, d)
}

// run builds the aggregate at the cutoff and installs it for the validator client by closing done.
func (s *Service) run(key dutyKey, d *duty) {
	defer close(d.done)
	d.err = s.waitUntil(s.ctx, s.slotTime(key.slot, s.cfg.AggregationCutoffMs(d.position)))
	// Duties are added in any order, so the position before this one and the owner's record are read at the cutoff.
	s.mu.Lock()
	record := d.record
	var previous *duty
	if at := slices.Index(s.duties[key], d); at > 0 {
		previous = s.duties[key][at-1]
	}
	s.mu.Unlock()
	if d.err != nil {
		record.Complete("cancelled", "shutdown")
		return
	}
	record.CollectionClosed()
	var op *telemetry.Operation
	op, d.err = s.build(key, d, record, previous)
	switch {
	case errors.Is(d.err, context.Canceled):
		record.Complete("cancelled", "shutdown")
	case d.err != nil:
		log.Warn("[PQ aggregator] could not build the aggregate", "slot", key.slot, "committee", key.committeeIndex, "position", d.position, "err", d.err)
		reason := op.Complete(0, d.err)
		switch {
		case reason != "":
		case errors.Is(d.err, synced_data.ErrNotSynced):
			reason = "missing_state"
		default:
			reason = "other"
		}
		record.Unserved("failed", reason)
	case d.aggregate == nil:
		record.Unserved("no_inputs", "no_inputs")
	default:
		op.Complete(len(d.aggregate.Proof), nil)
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

// build sets the aggregate of d. It returns the proving operation when it proved one.
func (s *Service) build(key dutyKey, d *duty, record *telemetry.CommitteeDuty, previous *duty) (*telemetry.Operation, error) {
	data, dataRoot, signaturesByAttester, err := bestVote(s.pool.SingleAttestations(key.slot, key.committeeIndex))
	if err != nil || data == nil {
		return nil, err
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
		return nil, err
	}
	if len(signatures) == 0 {
		return nil, nil
	}
	if previous != nil {
		select {
		case <-previous.done:
		case <-s.ctx.Done():
			return nil, s.ctx.Err()
		}
		if previous.aggregate != nil && previous.dataRoot == dataRoot &&
			utils.IsNonStrictSupersetBitlist(previous.aggregate.Attestation.AggregationBits.Bytes(), att.AggregationBits.Bytes()) {
			d.aggregate, d.dataRoot, d.operation = previous.aggregate, dataRoot, previous.operation
			// A reused aggregate has every local signer, so all of its signers count as available.
			signers := signerCount(d.aggregate.Attestation)
			record.Signers(signers, signers)
			return nil, nil
		}
	}
	covering, err := s.pool.Covering(att)
	if err != nil {
		return nil, err
	}
	if covering != nil {
		d.aggregate, d.dataRoot = covering, dataRoot
		signers := signerCount(covering.Attestation)
		record.Signers(signers, signers)
		return nil, nil
	}
	record.Signers(len(signatures), len(signatures))
	op := record.Prove(len(signatures))
	proof, err := pqcrypto.ProveAggregatesObserved(statements, [][][]byte{signatures}, op)
	if err != nil {
		return op, err
	}
	d.aggregate, d.dataRoot, d.operation = &pool.PQAggregate{Attestation: att, Proof: proof}, dataRoot, op.ID()
	return op, nil
}

func signerCount(att *solid.Attestation) int {
	return utils.BitsOnCount(att.AggregationBits.Bytes()) - 1
}

// Link ties an aggregate that aggregatorIndex signed to the duty that aggregator registered, and to the local operation
// that proved the same aggregate.
func (s *Service) Link(aggregatorIndex uint64, att *solid.Attestation) telemetry.DutyLink {
	if s.telemetry == nil || att.CommitteeBits == nil {
		return telemetry.DutyLink{}
	}
	committees := att.CommitteeBits.GetOnIndices()
	dataRoot, err := att.Data.HashSSZ()
	if len(committees) != 1 || err != nil {
		return telemetry.DutyLink{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var link telemetry.DutyLink
	for _, d := range s.duties[dutyKey{slot: att.Data.Slot, committeeIndex: uint64(committees[0])}] {
		var sameVote bool
		select {
		case <-d.done:
			sameVote = d.aggregate != nil && d.dataRoot == dataRoot
		default:
		}
		if d.owner != nil && *d.owner == aggregatorIndex {
			link.Duty = d.record
			d.record.Submitted(signerCount(att), sameVote)
		}
		if sameVote && d.operation != "" && bytes.Equal(d.aggregate.Attestation.AggregationBits.Bytes(), att.AggregationBits.Bytes()) {
			link.Operation = d.operation
		}
	}
	return link
}

// Aggregate returns the aggregate with the data root of the last position whose broadcast time has come, or nil if
// it has none. A committee with no registered aggregator is served as position 0.
func (s *Service) Aggregate(ctx context.Context, slot, committeeIndex uint64, dataRoot common.Hash) (*pool.PQAggregate, error) {
	key := dutyKey{slot: slot, committeeIndex: committeeIndex}
	s.mu.Lock()
	registered := len(s.duties[key]) > 0
	s.mu.Unlock()
	if !registered {
		s.schedule(key, 0, nil, telemetry.CommitteeSchedule{})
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
