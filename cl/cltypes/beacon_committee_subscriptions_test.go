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

package cltypes

import (
	"encoding/json"
	"maps"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBeaconCommitteeSubscriptionRequiresEveryField(t *testing.T) {
	complete := map[string]any{"validator_index": "1", "committee_index": "0", "committees_at_slot": "2", "slot": "0", "is_aggregator": false}
	decode := func(t *testing.T, body map[string]any) (*BeaconCommitteeSubscription, error) {
		encoded, err := json.Marshal(body)
		require.NoError(t, err)
		subscription := new(BeaconCommitteeSubscription)
		return subscription, json.Unmarshal(encoded, subscription)
	}

	subscription, err := decode(t, complete)
	require.NoError(t, err)
	require.Equal(t, &BeaconCommitteeSubscription{ValidatorIndex: 1, CommitteesAtSlot: 2}, subscription)

	for field := range complete {
		t.Run(field+" absent", func(t *testing.T) {
			body := maps.Clone(complete)
			delete(body, field)
			_, err := decode(t, body)
			require.ErrorContains(t, err, "missing a required field")
		})
		t.Run(field+" null", func(t *testing.T) {
			body := maps.Clone(complete)
			body[field] = nil
			_, err := decode(t, body)
			require.ErrorContains(t, err, "missing a required field")
		})
	}
}
