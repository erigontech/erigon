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
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
)

func TestValidatorRegistrationRequiresEveryField(t *testing.T) {
	complete := func() map[string]any {
		return map[string]any{
			"message": map[string]any{
				"fee_recipient": common.Address{1},
				"gas_limit":     "0",
				"timestamp":     "0",
				"pubkey":        common.Bytes48{2},
			},
			"signature": common.Bytes96{3},
		}
	}
	decode := func(t *testing.T, body map[string]any) (*ValidatorRegistration, error) {
		encoded, err := json.Marshal(body)
		require.NoError(t, err)
		registration := new(ValidatorRegistration)
		return registration, json.Unmarshal(encoded, registration)
	}

	registration, err := decode(t, complete())
	require.NoError(t, err)
	require.Equal(t, &ValidatorRegistration{
		Message:   ValidatorRegistrationMessage{FeeRecipient: common.Address{1}, GasLimit: "0", Timestamp: "0", PubKey: common.Bytes48{2}},
		Signature: common.Bytes96{3},
	}, registration)

	for _, path := range []string{"message", "signature", "message.fee_recipient", "message.gas_limit", "message.timestamp", "message.pubkey"} {
		parent, field, nested := strings.Cut(path, ".")
		if !nested {
			field = parent
		}
		edit := func(null bool) map[string]any {
			body := complete()
			target := body
			if nested {
				target = body[parent].(map[string]any)
			}
			if null {
				target[field] = nil
			} else {
				delete(target, field)
			}
			return body
		}
		t.Run(path+" absent", func(t *testing.T) {
			_, err := decode(t, edit(false))
			require.ErrorContains(t, err, "missing a required field")
		})
		t.Run(path+" null", func(t *testing.T) {
			_, err := decode(t, edit(true))
			require.ErrorContains(t, err, "missing a required field")
		})
	}
}
