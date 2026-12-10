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
	"fmt"
	"maps"
	"reflect"
	"slices"
	"sync"
	"time"

	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/telemetry"
	"github.com/erigontech/erigon/cl/transition/impl/eth2"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/cl/utils/pqcrypto"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
)

const (
	// Votes older than this earn too little to be worth a proving job.
	lookbackSlots = 5
	// A slot proof costs a merge, so it is only built again for a real gain in voters.
	rebuildGainPercent = 5
	rescanInterval     = time.Second
	// Aggregators publish in the last part of the slot; later aggregates are picked up by the rescans.
	firstBuildBps = 7500
)

// BlockProofs builds the attestations and the proof of local PQ proposals from the network aggregates in the pool. For
// each vote slot before a local proposal it merges the aggregates into one slot proof ahead of time; a proposal joins
// the slot proofs that still earn a reward on its parent.
type BlockProofs struct {
	ctx        context.Context
	cfg        *clparams.BeaconChainConfig
	clock      eth_clock.EthereumClock
	syncedData synced_data.SyncedData
	pool       *pool.PQAttestationPool
	isLocal    func(validatorIndex uint64) bool
	now        func() time.Time
	waitUntil  func(ctx context.Context, at time.Time) error
	telemetry  *telemetry.PQ

	mu         sync.Mutex
	slotProofs map[uint64]*slotProof
}

// slotProof proves the attestations of one vote slot. It is not changed after it is stored.
type slotProof struct {
	slot         uint64
	attestations []*solid.Attestation
	statements   []pqcrypto.Statement
	proof        []byte
	validators   uint64
	// Where the proof comes from: the merge operation that made it, or the one gossip aggregate it is.
	operation string
	reused    []telemetry.Message
}

type vote struct {
	data       *solid.AttestationData
	aggregates []pool.PQAggregate // one per committee, in committee order
	validators uint64
}

func NewBlockProofs(ctx context.Context, cfg *clparams.BeaconChainConfig, clock eth_clock.EthereumClock, syncedData synced_data.SyncedData, pqPool *pool.PQAttestationPool, isLocal func(validatorIndex uint64) bool) *BlockProofs {
	return &BlockProofs{
		ctx:        ctx,
		cfg:        cfg,
		clock:      clock,
		syncedData: syncedData,
		pool:       pqPool,
		isLocal:    isLocal,
		now:        time.Now,
		waitUntil:  waitUntil,
		slotProofs: make(map[uint64]*slotProof),
	}
}

func (b *BlockProofs) SetTelemetry(pq *telemetry.PQ) {
	b.telemetry = pq
}

// mergeObserver is the observer of plan, nil for a nil plan, which tells pqcrypto that nobody observes the merge.
func mergeObserver(plan *telemetry.MergePlan) pqcrypto.MergeObserver {
	if plan == nil {
		return nil
	}
	return plan
}

func (b *BlockProofs) slotProof(slot uint64) *slotProof {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.slotProofs[slot]
}

// Run prepares the slot proof of every slot from the current one, at the start of the slot, until the context ends.
func (b *BlockProofs) Run() {
	for slot := b.clock.GetCurrentSlot(); b.waitUntil(b.ctx, b.clock.GetSlotTime(slot)) == nil; slot++ {
		go b.prepare(slot)
	}
}

// prepare builds the slot proof of voteSlot from three quarters into the slot until its votes can be included, if a
// local validator proposes in the slots that can include them.
func (b *BlockProofs) prepare(voteSlot uint64) {
	if b.cfg.GetCurrentStateVersion(voteSlot/b.cfg.SlotsPerEpoch) < clparams.PQVersion {
		return
	}
	b.mu.Lock()
	maps.DeleteFunc(b.slotProofs, func(slot uint64, _ *slotProof) bool { return slot+lookbackSlots < voteSlot })
	b.mu.Unlock()
	local := false
	if err := b.syncedData.ViewHeadState(func(headState *state.CachingBeaconState) error {
		for slot := voteSlot + b.cfg.MinAttestationInclusionDelayPQ; slot <= voteSlot+lookbackSlots; slot++ {
			if proposer, ok := headState.ProposerIndexFromLookahead(slot); ok && b.isLocal(proposer) {
				local = true
				b.telemetry.ScheduleProposal(slot, b.clock.GetSlotTime(slot))
			}
		}
		return nil
	}); err != nil || !local {
		return
	}
	end := b.clock.GetSlotTime(voteSlot + b.cfg.MinAttestationInclusionDelayPQ)
	start := b.clock.GetSlotTime(voteSlot).Add(time.Duration(b.cfg.BpsToMs(firstBuildBps)) * time.Millisecond)
	for next := start; next.Before(end); next = b.now().Add(rescanInterval) {
		if b.waitUntil(b.ctx, next) != nil {
			return
		}
		if err := b.build(voteSlot); err != nil {
			log.Warn("[PQ block proof] could not build the slot proof", "slot", voteSlot, "err", err)
		}
	}
}

func attesters(att *solid.Attestation) uint64 {
	return uint64(max(utils.BitsOnCount(att.AggregationBits.Bytes())-1, 0)) // the length bit
}

// widestAggregates groups the aggregates of voteSlot by attestation data, keeps the aggregate with the most attesters
// per committee, because proofs of one committee cannot be joined, and returns the limit votes with the most validators.
func widestAggregates(aggregates []pool.PQAggregate, voteSlot, limit uint64) ([]*vote, uint64) {
	byRoot := make(map[common.Hash]map[int]pool.PQAggregate)
	for _, aggregate := range aggregates {
		att := aggregate.Attestation
		committees := att.CommitteeBits.GetOnIndices()
		if att.Data.Slot != voteSlot || len(committees) != 1 {
			continue
		}
		root, err := att.Data.HashSSZ()
		if err != nil {
			continue
		}
		if byRoot[root] == nil {
			byRoot[root] = make(map[int]pool.PQAggregate)
		}
		if best, ok := byRoot[root][committees[0]]; !ok || attesters(att) > attesters(best.Attestation) {
			byRoot[root][committees[0]] = aggregate
		}
	}
	// Sorted roots make the order of votes with as many validators fixed.
	var votes []*vote
	for _, root := range slices.SortedFunc(maps.Keys(byRoot), func(a, b common.Hash) int { return bytes.Compare(a[:], b[:]) }) {
		v := &vote{}
		for _, committee := range slices.Sorted(maps.Keys(byRoot[root])) {
			aggregate := byRoot[root][committee]
			v.data = aggregate.Attestation.Data
			v.aggregates = append(v.aggregates, aggregate)
			v.validators += attesters(aggregate.Attestation)
		}
		votes = append(votes, v)
	}
	slices.SortStableFunc(votes, func(x, y *vote) int { return cmp.Compare(y.validators, x.validators) })
	votes = votes[:min(uint64(len(votes)), limit)]
	total := uint64(0)
	for _, v := range votes {
		total += v.validators
	}
	return votes, total
}

// onChainAggregate is the spec compute_on_chain_aggregate of the aggregates of one vote.
func (b *BlockProofs) onChainAggregate(v *vote) *solid.Attestation {
	committeeBits := solid.NewBitVector(int(b.cfg.MaxCommitteesPerSlotPQ))
	aggregationBits := solid.NewBitSlice()
	for _, aggregate := range v.aggregates {
		att := aggregate.Attestation
		_ = committeeBits.SetBitAt(att.CommitteeBits.GetOnIndices()[0], true)
		for i := range att.AggregationBits.Bits() {
			aggregationBits.AppendBit(att.AggregationBits.GetBitAt(i))
		}
	}
	aggregationBits.AppendBit(true)
	att := &solid.Attestation{
		AggregationBits: solid.BitlistFromBytes(aggregationBits.Bytes(), int(b.cfg.MaxValidatorsPerCommittee*b.cfg.MaxCommitteesPerSlotPQ)),
		Data:            v.data,
		CommitteeBits:   committeeBits,
	}
	att.SetVersion(clparams.PQVersion)
	return att
}

// justifiedCheckpoint is the source that s requires of an attestation with targetEpoch.
func justifiedCheckpoint(s *state.CachingBeaconState, targetEpoch uint64) solid.Checkpoint {
	if targetEpoch == state.Epoch(s) {
		return s.CurrentJustifiedCheckpoint()
	}
	return s.PreviousJustifiedCheckpoint()
}

// build merges the widest aggregates of voteSlot into its slot proof, unless they add too few voters to the one it has.
func (b *BlockProofs) build(voteSlot uint64) error {
	var (
		built    *slotProof
		children []pqcrypto.Proof
		sources  []pool.PQAggregate
		previous string
	)
	// Committees and keys are fixed for the epoch, so the head state serves without advancing it.
	if err := b.syncedData.ViewHeadState(func(headState *state.CachingBeaconState) error {
		// An attestation with another source fails process_attestation, so it would make the whole slot proof unusable.
		aggregates := slices.DeleteFunc(b.pool.Aggregates(), func(a pool.PQAggregate) bool {
			return !a.Attestation.Data.Source.Equal(justifiedCheckpoint(headState, a.Attestation.Data.Target.Epoch))
		})
		votes, validators := widestAggregates(aggregates, voteSlot, b.cfg.MaxAttestationsPQ)
		if validators == 0 {
			return nil
		}
		old := b.slotProof(voteSlot)
		if old != nil && (validators <= old.validators || (validators-old.validators)*100 < old.validators*rebuildGainPercent) {
			return nil
		}
		if old != nil {
			previous = old.operation
		}
		built = &slotProof{slot: voteSlot, validators: validators}
		for _, v := range votes {
			att := b.onChainAggregate(v)
			statements, err := state.GetAttestationStatements(headState, att)
			if err != nil {
				return err
			}
			if len(statements) != len(v.aggregates) {
				return fmt.Errorf("%d statements for %d committees", len(statements), len(v.aggregates))
			}
			for i, aggregate := range v.aggregates {
				children = append(children, pqcrypto.Proof{Statements: statements[i : i+1], Bytes: aggregate.Proof})
				sources = append(sources, aggregate)
			}
			built.attestations = append(built.attestations, att)
			built.statements = append(built.statements, statements...)
		}
		return nil
	}); err != nil || built == nil {
		return err
	}
	plan := b.telemetry.AdmitMerge(telemetry.Merge{VoteSlots: []uint64{voteSlot}, Previous: previous})
	start := b.now()
	proof, err := pqcrypto.MergeProofs(children, mergeObserver(plan))
	if err == nil && uint64(len(proof)) > b.cfg.MaxStarkProofSize {
		err = fmt.Errorf("slot proof of %d bytes, limit %d", len(proof), b.cfg.MaxStarkProofSize)
	}
	if err != nil {
		plan.Complete(0, err)
		return err
	}
	built.proof, built.operation = proof, plan.ID()
	// The proof of a single aggregate is passed on with no merge call.
	if len(sources) == 1 && sources[0].GossipID != "" {
		built.reused = []telemetry.Message{{Topic: sources[0].Topic, GossipID: sources[0].GossipID}}
	}
	b.mu.Lock()
	b.slotProofs[voteSlot] = built
	b.mu.Unlock()
	plan.Complete(built.validators, nil)
	log.Debug("[PQ block proof] built the slot proof", "slot", voteSlot, "attestations", len(built.attestations),
		"committeeProofs", len(children), "validators", built.validators, "bytes", len(proof), "took", b.now().Sub(start))
	return nil
}

// reward is the proposer reward of the new participation flags of the slot proof, counted in flag weights. A slot proof
// whose attestations or statements do not fit s is an error.
func reward(s *state.CachingBeaconState, p *slotProof) (uint64, error) {
	var statements []pqcrypto.Statement
	weights := s.BeaconConfig().ParticipationWeights()
	total := uint64(0)
	for _, att := range p.attestations {
		if err := eth2.IsAttestationApplicable(s, att); err != nil {
			return 0, err
		}
		attestationStatements, err := state.GetAttestationStatements(s, att)
		if err != nil {
			return 0, err
		}
		statements = append(statements, attestationStatements...)
		flags, err := s.GetAttestationParticipationFlagIndicies(att.Data, s.Slot()-att.Data.Slot, s.LatestBlockHeader().Slot, false)
		if err != nil {
			return 0, err
		}
		indices, err := s.GetAttestingIndicies(att, true)
		if err != nil {
			return 0, err
		}
		currentEpoch := att.Data.Target.Epoch == state.Epoch(s)
		for _, index := range indices {
			participation := s.EpochParticipationForValidatorIndex(currentEpoch, int(index))
			for _, flag := range flags {
				if !participation.HasFlag(int(flag)) {
					total += weights[flag]
				}
			}
		}
	}
	if !reflect.DeepEqual(statements, p.statements) {
		return 0, fmt.Errorf("statements of slot %d differ on this chain", p.slot)
	}
	return total, nil
}

type scored struct {
	proof  *slotProof
	reward uint64
}

// selection is the proposal candidate of the slot proofs picks, joined into proof by the merge operation.
func selection(parentRoot common.Hash, picks []scored, proof []byte, operation string) telemetry.Selection {
	sel := telemetry.Selection{ParentRoot: parentRoot, Proof: proof}
	if operation != "" {
		sel.Operations = []string{operation}
	}
	for _, pick := range picks {
		sel.Records += len(pick.proof.attestations)
		sel.Claims = append(sel.Claims, telemetry.SlotClaims{Slot: pick.proof.slot, Claims: pick.proof.validators})
	}
	return sel
}

// alone is the candidate of one slot proof.
func alone(parentRoot common.Hash, pick scored) telemetry.Selection {
	sel := selection(parentRoot, []scored{pick}, pick.proof.proof, pick.proof.operation)
	sel.Reused = pick.proof.reused
	return sel
}

// Pack returns the attestations and the proof for a block at the slot of s, the parent state advanced to that slot.
// It joins the slot proofs that earn a reward; when the join fails, is too large or is not ready by deadline, the slot
// proof with the highest reward goes alone. No slot proof gives no attestations and an empty proof.
func (b *BlockProofs) Pack(s *state.CachingBeaconState, parentRoot common.Hash, deadline time.Time) ([]*solid.Attestation, []byte, error) {
	duty := b.telemetry.ScheduleProposal(s.Slot(), b.clock.GetSlotTime(s.Slot()))
	b.mu.Lock()
	proofs := slices.Collect(maps.Values(b.slotProofs))
	b.mu.Unlock()
	var (
		picks          []scored
		covered, unfit bool
	)
	for _, p := range proofs {
		if p.slot+b.cfg.MinAttestationInclusionDelayPQ > s.Slot() {
			continue
		}
		r, err := reward(s, p)
		if err != nil {
			unfit = true
			log.Debug("[PQ block proof] slot proof does not fit the block", "slot", p.slot, "proposalSlot", s.Slot(), "err", err)
			continue
		}
		if r == 0 {
			covered = true
			continue
		}
		picks = append(picks, scored{proof: p, reward: r})
	}
	if len(picks) == 0 {
		sel := telemetry.Selection{ParentRoot: parentRoot, Outcome: "unavailable", Reason: "no_inputs"}
		switch {
		case covered:
			sel.Outcome, sel.Reason = "empty", telemetry.ReasonAlreadyCovered
		case unfit:
			sel.Reason = "other"
		}
		duty.Select(sel)
		return nil, nil, nil
	}
	slices.SortFunc(picks, func(x, y scored) int {
		if c := cmp.Compare(y.reward, x.reward); c != 0 {
			return c
		}
		return cmp.Compare(y.proof.slot, x.proof.slot)
	})
	best := picks[0]
	var (
		fitting          []scored
		attestationCount uint64
	)
	for _, pick := range picks {
		if count := attestationCount + uint64(len(pick.proof.attestations)); count <= b.cfg.MaxAttestationsPQ {
			attestationCount = count
			fitting = append(fitting, pick)
		}
	}
	// leanVM cannot stop a merge, so no join starts after the deadline.
	if len(fitting) == 1 || !b.now().Before(deadline) {
		duty.Select(alone(parentRoot, best))
		return best.proof.attestations, best.proof.proof, nil
	}
	slices.SortFunc(fitting, func(x, y scored) int { return cmp.Compare(x.proof.slot, y.proof.slot) })
	var (
		attestations []*solid.Attestation
		children     []pqcrypto.Proof
		voteSlots    []uint64
		claims       uint64
	)
	for _, pick := range fitting {
		attestations = append(attestations, pick.proof.attestations...)
		children = append(children, pqcrypto.Proof{Statements: pick.proof.statements, Bytes: pick.proof.proof})
		voteSlots = append(voteSlots, pick.proof.slot)
		claims += pick.proof.validators
	}
	type joined struct {
		proof []byte
		err   error
	}
	plan := b.telemetry.AdmitMerge(telemetry.Merge{Duty: duty, VoteSlots: voteSlots})
	done := make(chan joined, 1)
	go func() {
		proof, err := pqcrypto.MergeProofs(children, mergeObserver(plan))
		if err == nil && uint64(len(proof)) > b.cfg.MaxStarkProofSize {
			err = fmt.Errorf("joined proof of %d bytes, limit %d", len(proof), b.cfg.MaxStarkProofSize)
		}
		done <- joined{proof: proof, err: err}
	}()
	timer := time.NewTimer(deadline.Sub(b.now()))
	defer timer.Stop()
	select {
	case j := <-done:
		if j.err == nil {
			plan.Complete(claims, nil)
			duty.Select(selection(parentRoot, fitting, j.proof, plan.ID()))
			return attestations, j.proof, nil
		}
		plan.Complete(0, j.err)
		log.Warn("[PQ block proof] could not join the slot proofs, packing the best one alone", "proposalSlot", s.Slot(), "err", j.err)
	case <-timer.C:
		go func() {
			if j := <-done; j.err == nil {
				plan.Discard()
			} else {
				plan.Complete(0, j.err)
			}
		}()
		log.Warn("[PQ block proof] joining the slot proofs took too long, packing the best one alone", "proposalSlot", s.Slot())
	}
	duty.Select(alone(parentRoot, best))
	return best.proof.attestations, best.proof.proof, nil
}
