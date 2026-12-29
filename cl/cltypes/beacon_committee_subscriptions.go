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

package cltypes

import (
	"encoding/json"
	"errors"
)

type BeaconCommitteeSubscription struct {
	ValidatorIndex   uint64 `json:"validator_index,string"`
	CommitteeIndex   uint64 `json:"committee_index,string"`
	CommitteesAtSlot uint64 `json:"committees_at_slot,string"`
	Slot             uint64 `json:"slot,string"`
	IsAggregator     bool   `json:"is_aggregator"`
}

func (s *BeaconCommitteeSubscription) UnmarshalJSON(data []byte) error {
	var value struct {
		ValidatorIndex   *uint64 `json:"validator_index,string"`
		CommitteeIndex   *uint64 `json:"committee_index,string"`
		CommitteesAtSlot *uint64 `json:"committees_at_slot,string"`
		Slot             *uint64 `json:"slot,string"`
		IsAggregator     *bool   `json:"is_aggregator"`
	}
	if err := json.Unmarshal(data, &value); err != nil {
		return err
	}
	if value.ValidatorIndex == nil || value.CommitteeIndex == nil || value.CommitteesAtSlot == nil || value.Slot == nil || value.IsAggregator == nil {
		return errors.New("beacon committee subscription is missing a required field")
	}
	*s = BeaconCommitteeSubscription{
		ValidatorIndex:   *value.ValidatorIndex,
		CommitteeIndex:   *value.CommitteeIndex,
		CommitteesAtSlot: *value.CommitteesAtSlot,
		Slot:             *value.Slot,
		IsAggregator:     *value.IsAggregator,
	}
	return nil
}
