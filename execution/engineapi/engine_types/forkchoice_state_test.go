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

package engine_types

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
)

func TestForkChoiceStateUnmarshalJSON(t *testing.T) {
	t.Parallel()

	const (
		hash1 = `"0x1111111111111111111111111111111111111111111111111111111111111111"`
		hash2 = `"0x2222222222222222222222222222222222222222222222222222222222222222"`
		hash3 = `"0x3333333333333333333333333333333333333333333333333333333333333333"`
		zero  = `"0x0000000000000000000000000000000000000000000000000000000000000000"`
		long  = `"0x222222222222222222222222222222222222222222222222222222222222222222"`
	)
	full := ForkChoiceState{
		HeadHash:           common.HexToHash("0x1111111111111111111111111111111111111111111111111111111111111111"),
		SafeBlockHash:      common.HexToHash("0x2222222222222222222222222222222222222222222222222222222222222222"),
		FinalizedBlockHash: common.HexToHash("0x3333333333333333333333333333333333333333333333333333333333333333"),
	}

	for _, test := range []struct {
		name      string
		input     string
		want      ForkChoiceState
		wantError string
	}{
		{name: "all fields", input: `{"headBlockHash":` + hash1 + `,"safeBlockHash":` + hash2 + `,"finalizedBlockHash":` + hash3 + `}`, want: full},
		{name: "any field order", input: `{"finalizedBlockHash":` + hash3 + `,"headBlockHash":` + hash1 + `,"safeBlockHash":` + hash2 + `}`, want: full},
		{name: "unknown field", input: `{"headBlockHash":` + hash1 + `,"safeBlockHash":` + hash2 + `,"finalizedBlockHash":` + hash3 + `,"extra":1}`, want: full},
		{name: "zero safe and finalized", input: `{"headBlockHash":` + hash1 + `,"safeBlockHash":` + zero + `,"finalizedBlockHash":` + zero + `}`, want: ForkChoiceState{HeadHash: full.HeadHash}},
		{name: "all zero", input: `{"headBlockHash":` + zero + `,"safeBlockHash":` + zero + `,"finalizedBlockHash":` + zero + `}`},

		{name: "empty object", input: `{}`, wantError: "missing required field 'headBlockHash'"},
		{name: "head missing", input: `{"safeBlockHash":` + hash2 + `,"finalizedBlockHash":` + hash3 + `}`, wantError: "missing required field 'headBlockHash'"},
		{name: "safe missing", input: `{"headBlockHash":` + hash1 + `,"finalizedBlockHash":` + hash3 + `}`, wantError: "missing required field 'safeBlockHash'"},
		{name: "finalized missing", input: `{"headBlockHash":` + hash1 + `,"safeBlockHash":` + hash2 + `}`, wantError: "missing required field 'finalizedBlockHash'"},
		{name: "safe and finalized missing", input: `{"headBlockHash":` + hash1 + `}`, wantError: "missing required field 'safeBlockHash'"},
		{name: "misspelled field", input: `{"headBlockHash":` + hash1 + `,"safeHash":` + hash2 + `,"finalizedBlockHash":` + hash3 + `}`, wantError: "missing required field 'safeBlockHash'"},
		{name: "head null", input: `{"headBlockHash":null,"safeBlockHash":` + hash2 + `,"finalizedBlockHash":` + hash3 + `}`, wantError: "missing required field 'headBlockHash'"},
		{name: "safe null", input: `{"headBlockHash":` + hash1 + `,"safeBlockHash":null,"finalizedBlockHash":` + hash3 + `}`, wantError: "missing required field 'safeBlockHash'"},
		{name: "finalized null", input: `{"headBlockHash":` + hash1 + `,"safeBlockHash":` + hash2 + `,"finalizedBlockHash":null}`, wantError: "missing required field 'finalizedBlockHash'"},

		{name: "empty string", input: `{"headBlockHash":` + hash1 + `,"safeBlockHash":"","finalizedBlockHash":` + hash3 + `}`, wantError: "hex string"},
		{name: "short hash", input: `{"headBlockHash":` + hash1 + `,"safeBlockHash":"0x22","finalizedBlockHash":` + hash3 + `}`, wantError: "hex string has length 2, want 64"},
		{name: "long hash", input: `{"headBlockHash":` + hash1 + `,"safeBlockHash":` + long + `,"finalizedBlockHash":` + hash3 + `}`, wantError: "hex string has length 66, want 64"},
		{name: "number", input: `{"headBlockHash":` + hash1 + `,"safeBlockHash":0,"finalizedBlockHash":` + hash3 + `}`, wantError: "non-string"},
		{name: "head with other case", input: `{"HeadBlockHash":` + hash1 + `,"safeBlockHash":` + hash2 + `,"finalizedBlockHash":` + hash3 + `}`, wantError: "missing required field 'headBlockHash'"},
		{name: "safe with other case", input: `{"headBlockHash":` + hash1 + `,"SAFEBLOCKHASH":` + hash2 + `,"finalizedBlockHash":` + hash3 + `}`, wantError: "missing required field 'safeBlockHash'"},
		{name: "finalized with other case", input: `{"headBlockHash":` + hash1 + `,"safeBlockHash":` + hash2 + `,"finalizedblockhash":` + hash3 + `}`, wantError: "missing required field 'finalizedBlockHash'"},
		{name: "duplicate field ending in null", input: `{"headBlockHash":` + hash1 + `,"safeBlockHash":` + hash2 + `,"finalizedBlockHash":` + hash3 + `,"safeBlockHash":null}`, wantError: "duplicate"},
		{name: "duplicate field", input: `{"headBlockHash":` + hash1 + `,"safeBlockHash":` + hash2 + `,"finalizedBlockHash":` + hash3 + `,"headBlockHash":` + hash2 + `}`, wantError: "duplicate"},
		{name: "array instead of object", input: `[` + hash1 + `,` + hash2 + `,` + hash3 + `]`, wantError: "array"},
	} {
		t.Run(test.name, func(t *testing.T) {
			var state ForkChoiceState
			err := json.Unmarshal([]byte(test.input), &state)
			if test.wantError != "" {
				require.ErrorContains(t, err, test.wantError)
				return
			}
			require.NoError(t, err)
			require.Equal(t, test.want, state)
		})
	}
}

func TestForkChoiceStateJSONRoundTrip(t *testing.T) {
	t.Parallel()

	for _, state := range []ForkChoiceState{
		{},
		{HeadHash: common.Hash{1}},
		{HeadHash: common.Hash{1}, SafeBlockHash: common.Hash{2}, FinalizedBlockHash: common.Hash{3}},
	} {
		encoded, err := json.Marshal(&state)
		require.NoError(t, err)
		var decoded ForkChoiceState
		require.NoError(t, json.Unmarshal(encoded, &decoded))
		require.Equal(t, state, decoded)
	}
}
