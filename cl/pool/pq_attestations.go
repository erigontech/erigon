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
	"maps"
	"sync"

	"github.com/erigontech/erigon/cl/cltypes/solid"
)

// PQAttestationPool keeps verified PQ single attestations, which carry no BLS signature to key the other pools by. It
// keeps the target epoch of the newest attestation and the one before it.
type PQAttestationPool struct {
	mu       sync.RWMutex
	minEpoch uint64
	singles  map[uint64]map[uint64]*solid.SingleAttestation // target epoch -> attester index
}

func NewPQAttestationPool() *PQAttestationPool {
	return &PQAttestationPool{singles: make(map[uint64]map[uint64]*solid.SingleAttestation)}
}

// keepEpoch prunes the epochs before the one preceding epoch and reports whether epoch is still kept.
func (p *PQAttestationPool) keepEpoch(epoch uint64) bool {
	if epoch > p.minEpoch+1 {
		p.minEpoch = epoch - 1
		maps.DeleteFunc(p.singles, func(e uint64, _ map[uint64]*solid.SingleAttestation) bool { return e < p.minEpoch })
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

func (p *PQAttestationPool) Singles() []*solid.SingleAttestation {
	p.mu.RLock()
	defer p.mu.RUnlock()
	var out []*solid.SingleAttestation
	for _, byAttester := range p.singles {
		for _, att := range byAttester {
			out = append(out, att)
		}
	}
	return out
}
