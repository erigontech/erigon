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

package pool

import (
	"fmt"
	"maps"
	"slices"
	"sync"

	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
)

// PQAggregate is a network aggregate of one committee with the proof of its signatures.
type PQAggregate struct {
	Attestation *solid.Attestation
	Proof       []byte
	// The gossip message it came in, empty when not known.
	Topic, GossipID string
}

type pqAggregateKey struct {
	dataRoot  common.Hash
	committee int
}

// PQAttestationPool keeps verified PQ single attestations and network aggregates, which carry no BLS signature to key
// the other pools by. It keeps the target epoch of the newest attestation and the one before it.
type PQAttestationPool struct {
	mu         sync.RWMutex
	minEpoch   uint64
	singles    map[uint64]map[uint64]*solid.SingleAttestation // target epoch -> attester index
	aggregates map[uint64]map[pqAggregateKey][]PQAggregate
}

func NewPQAttestationPool() *PQAttestationPool {
	return &PQAttestationPool{
		singles:    make(map[uint64]map[uint64]*solid.SingleAttestation),
		aggregates: make(map[uint64]map[pqAggregateKey][]PQAggregate),
	}
}

// keepEpoch prunes the epochs before the one preceding epoch and reports whether epoch is still kept.
func (p *PQAttestationPool) keepEpoch(epoch uint64) bool {
	if epoch > p.minEpoch+1 {
		p.minEpoch = epoch - 1
		maps.DeleteFunc(p.singles, func(e uint64, _ map[uint64]*solid.SingleAttestation) bool { return e < p.minEpoch })
		maps.DeleteFunc(p.aggregates, func(e uint64, _ map[pqAggregateKey][]PQAggregate) bool { return e < p.minEpoch })
	}
	return epoch >= p.minEpoch
}

// AddSingle keeps the first attestation of a validator for a target epoch, as a validator signs only one.
func (p *PQAttestationPool) AddSingle(att *solid.SingleAttestation) bool {
	epoch := att.Data.Target.Epoch
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.keepEpoch(epoch) {
		return false
	}
	byAttester, ok := p.singles[epoch]
	if !ok {
		byAttester = make(map[uint64]*solid.SingleAttestation)
		p.singles[epoch] = byAttester
	}
	if _, ok := byAttester[att.AttesterIndex]; ok {
		return false
	}
	byAttester[att.AttesterIndex] = att
	return true
}

func (p *PQAttestationPool) SingleAttestations(slot, committeeIndex uint64) []*solid.SingleAttestation {
	p.mu.RLock()
	defer p.mu.RUnlock()
	var out []*solid.SingleAttestation
	for _, byAttester := range p.singles {
		for _, att := range byAttester {
			if att.Data.Slot == slot && att.CommitteeIndex == committeeIndex {
				out = append(out, att)
			}
		}
	}
	return out
}

func aggregateKey(att *solid.Attestation) (pqAggregateKey, error) {
	committees := att.CommitteeBits.GetOnIndices()
	if len(committees) != 1 {
		return pqAggregateKey{}, fmt.Errorf("PQ aggregate has %d committees, want 1", len(committees))
	}
	root, err := att.Data.HashSSZ()
	if err != nil {
		return pqAggregateKey{}, err
	}
	return pqAggregateKey{dataRoot: root, committee: committees[0]}, nil
}

func covers(a, b *solid.Attestation) bool {
	return utils.IsNonStrictSupersetBitlist(a.AggregationBits.Bytes(), b.AggregationBits.Bytes())
}

func covering(kept []PQAggregate, att *solid.Attestation) *PQAggregate {
	at := slices.IndexFunc(kept, func(a PQAggregate) bool { return covers(a.Attestation, att) })
	if at < 0 {
		return nil
	}
	return &kept[at]
}

// Covering returns a kept aggregate with the data and committee of att that has all of its attesters, or nil. A
// non-nil result is the negation of the spec should_broadcast_aggregate, and the superset IGNORE rule of aggregate
// gossip. Aggregates that were replaced are covered by the ones that replaced them.
func (p *PQAttestationPool) Covering(att *solid.Attestation) (*PQAggregate, error) {
	key, err := aggregateKey(att)
	if err != nil {
		return nil, err
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	found := covering(p.aggregates[att.Data.Target.Epoch][key], att)
	if found == nil {
		return nil, nil
	}
	copied := *found
	return &copied, nil
}

// AddAggregate keeps aggregate unless a kept aggregate covers it, and drops the kept aggregates it covers. A proof cannot
// be split or joined with another proof of the same committee, so aggregates that only overlap are all kept.
func (p *PQAttestationPool) AddAggregate(aggregate PQAggregate) (bool, error) {
	att := aggregate.Attestation
	key, err := aggregateKey(att)
	if err != nil {
		return false, err
	}
	epoch := att.Data.Target.Epoch
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.keepEpoch(epoch) {
		return false, nil
	}
	byKey, ok := p.aggregates[epoch]
	if !ok {
		byKey = make(map[pqAggregateKey][]PQAggregate)
		p.aggregates[epoch] = byKey
	}
	if covering(byKey[key], att) != nil {
		return false, nil
	}
	kept := slices.DeleteFunc(byKey[key], func(a PQAggregate) bool { return covers(att, a.Attestation) })
	byKey[key] = append(kept, aggregate)
	return true, nil
}

func (p *PQAttestationPool) Aggregates() []PQAggregate {
	p.mu.RLock()
	defer p.mu.RUnlock()
	var out []PQAggregate
	for _, byKey := range p.aggregates {
		for _, aggregates := range byKey {
			out = append(out, aggregates...)
		}
	}
	return out
}
