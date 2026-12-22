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

package handler

import (
	"encoding/json"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/common"
)

func TestValidatorResponsesUseValidatorJSON(t *testing.T) {
	for name, validator := range map[string]solid.Validator{"bls": solid.NewValidator(), "pq": solid.NewValidatorPQ()} {
		t.Run(name, func(t *testing.T) {
			var pubkey [48]byte
			for i := range pubkey {
				pubkey[i] = byte(i + 1)
			}
			validator.SetPublicKey(pubkey)
			if name == "pq" {
				validator.SetVersion(1)
				validator.SetVrfRoot(common.Bytes40{0xaa})
				validator.SetExecutionAddress(common.Address{0xcc})
				validator.SetMaxEffectiveBalance(64_000_000_000)
			}
			validator.SetWithdrawalCredentials(common.Hash{0xbb})
			validator.SetEffectiveBalance(32_000_000_000)
			validator.SetExitEpoch(7)
			validator.SetWithdrawableEpoch(9)
			validators := solid.NewValidatorSet(1)
			validators.SetPQLayout(name == "pq")
			validators.Append(validator)
			balances := solid.NewUint64ListSSZ(1)
			balances.Append(32_000_000_000)
			want, err := json.Marshal(validator)
			require.NoError(t, err)

			recorder := httptest.NewRecorder()
			responseValidators(recorder, nil, nil, 0, balances, validators, false, false)
			var list struct {
				Data []struct {
					Validator json.RawMessage `json:"validator"`
				} `json:"data"`
			}
			require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &list))
			require.Len(t, list.Data, 1)
			require.JSONEq(t, string(want), string(list.Data[0].Validator))

			response, err := responseValidator(0, 0, balances, validators, false, false)
			require.NoError(t, err)
			encoded, err := json.Marshal(response)
			require.NoError(t, err)
			var single struct {
				Data struct {
					Validator json.RawMessage `json:"validator"`
				} `json:"data"`
			}
			require.NoError(t, json.Unmarshal(encoded, &single))
			require.JSONEq(t, string(want), string(single.Data.Validator))
		})
	}
}
