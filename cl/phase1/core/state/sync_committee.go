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

package state

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/common"
)

// ErrSyncCommitteeNotInState reports a slot whose sync committee is neither the current nor the next one of the state.
var ErrSyncCommitteeNotInState = errors.New("sync committee of the slot is not in the state")

// ErrNoActiveValidators reports an epoch the state has no active validators for.
var ErrNoActiveValidators = errors.New("no active validators")

// SyncCommitteeForMessageSlot returns the committee whose members sign sync committee messages and
// contributions for slot. Members assigned to slot + 1 sign for slot, so the period of slot + 1 decides,
// not the period of the state's slot: the head may still be one slot behind at the last slot of a period.
func SyncCommitteeForMessageSlot(s *CachingBeaconState, slot uint64) (*solid.SyncCommittee, error) {
	if !s.Version().HasSyncCommittee() {
		return nil, ErrSyncCommitteeNotInState
	}
	cfg := s.BeaconConfig()
	statePeriod := cfg.SyncCommitteePeriod(s.Slot())
	switch cfg.SyncCommitteePeriod(slot + 1) {
	case statePeriod:
		return s.CurrentSyncCommittee(), nil
	case statePeriod + 1:
		return s.NextSyncCommittee(), nil
	}
	return nil, ErrSyncCommitteeNotInState
}

func (b *CachingBeaconState) CurrentSyncCommitteeIndices() ([]uint64, error) {
	if !b.Version().HasSyncCommittee() {
		return nil, ErrSyncCommitteeNotInState
	}
	committee := b.CurrentSyncCommittee()
	if committee == nil {
		return nil, errors.New("nil current sync committee in s")
	}
	data := committee.Bytes()
	if m := b.publicKeyIndices.syncCommittee; m != nil && bytes.Equal(m.committee, data) {
		return m.indices, nil
	}
	indices := make([]uint64, committee.CommitteeSize())
	for i := range indices {
		key := committee.PublicKeyAt(i)
		index, ok := b.ValidatorIndexByPubkey(key)
		if !ok {
			return nil, fmt.Errorf("validator public key does not exist in state: %x", key)
		}
		indices[i] = index
	}
	b.publicKeyIndices.syncCommittee = &syncCommitteeIndices{committee: bytes.Clone(data), indices: indices}
	return indices, nil
}

type SyncCommitteeMember struct {
	Index     uint64
	PublicKey common.Bytes48
}

func (b *CachingBeaconState) SyncCommitteeMembers(committee *solid.SyncCommittee) ([]SyncCommitteeMember, error) {
	if !b.Version().HasSyncCommittee() || committee == nil {
		return nil, ErrSyncCommitteeNotInState
	}
	return b.publicKeyIndices.syncCommitteeMembers(committee, b.ValidatorSet())
}

func SyncCommitteeMembersFromValidators(committee *solid.SyncCommittee, validators *solid.ValidatorSet) ([]SyncCommitteeMember, error) {
	if committee == nil || validators == nil {
		return nil, ErrSyncCommitteeNotInState
	}
	indices := newPubkeyIndex(validators)
	return indices.syncCommitteeMembers(committee, validators)
}

func (p *pubkeyIndex) syncCommitteeMembers(committee *solid.SyncCommittee, validators *solid.ValidatorSet) ([]SyncCommitteeMember, error) {
	members := make([]SyncCommitteeMember, committee.CommitteeSize())
	for i := range members {
		key := committee.PublicKeyAt(i)
		index, found := p.get(key, validators)
		if !found {
			return nil, fmt.Errorf("unknown sync committee public key %x", key)
		}
		members[i] = SyncCommitteeMember{Index: index, PublicKey: key}
	}
	return members, nil
}
