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

package solid

import (
	"encoding/json"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
)

func filled(n int, seed byte) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = seed + byte(i)
	}
	return b
}

func TestPQRegistrationContainerSizes(t *testing.T) {
	validatorRequest := &ValidatorPQRegistrationRequest{}
	copy(validatorRequest.SourceAddress[:], filled(20, 1))
	copy(validatorRequest.ValidatorPubkey[:], filled(48, 2))
	copy(validatorRequest.PQData[:], filled(72, 3))
	builderRequest := &BuilderPQRegistrationRequest{}
	copy(builderRequest.SourceAddress[:], filled(20, 4))
	copy(builderRequest.BuilderPubkey[:], filled(48, 5))
	copy(builderRequest.PQData[:], filled(36, 6))
	validatorRegistration := &ValidatorPQRegistration{ValidatorIndex: 0x0102030405060708}
	copy(validatorRegistration.PQData[:], filled(72, 7))
	builderRegistration := &BuilderPQRegistration{}
	copy(builderRegistration.BuilderPubkey[:], filled(48, 8))
	copy(builderRegistration.PQData[:], filled(36, 9))

	tests := []struct {
		name   string
		size   int
		value  EncodableHashableSSZ
		fresh  EncodableHashableSSZ
		root   common.Hash
		encode []byte
	}{
		{
			"ValidatorPQRegistrationRequest", 140, validatorRequest, &ValidatorPQRegistrationRequest{},
			common.HexToHash("64202aa4c9355f8a8bb131683d701423746f498ffcdb7073a9c7e53626e4da29"),
			slices.Concat(validatorRequest.SourceAddress[:], validatorRequest.ValidatorPubkey[:], validatorRequest.PQData[:]),
		},
		{
			"BuilderPQRegistrationRequest", 104, builderRequest, &BuilderPQRegistrationRequest{},
			common.HexToHash("a17e3871a7e556a9d9ec926d6b70a72e38fb14fcc91251a6121880613ad7f51a"),
			slices.Concat(builderRequest.SourceAddress[:], builderRequest.BuilderPubkey[:], builderRequest.PQData[:]),
		},
		{
			"ValidatorPQRegistration", 80, validatorRegistration, &ValidatorPQRegistration{},
			common.HexToHash("1fd080e950536d53c51bfb60f776eacd1b253b8f31a8c8afca11a18b4162b1a0"),
			slices.Concat([]byte{8, 7, 6, 5, 4, 3, 2, 1}, validatorRegistration.PQData[:]),
		},
		{
			"BuilderPQRegistration", 84, builderRegistration, &BuilderPQRegistration{},
			common.HexToHash("fa74aee37259771ab221011783dfc58eef67621e33330d0f4ad1ff20d446b418"),
			slices.Concat(builderRegistration.BuilderPubkey[:], builderRegistration.PQData[:]),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.size, tt.value.EncodingSizeSSZ())
			encoded, err := tt.value.EncodeSSZ(nil)
			require.NoError(t, err)
			require.Equal(t, tt.encode, encoded)
			require.NoError(t, tt.fresh.DecodeSSZ(encoded, 0))
			require.Equal(t, tt.value, tt.fresh)
			root, err := tt.value.HashSSZ()
			require.NoError(t, err)
			require.Equal(t, tt.root, common.Hash(root))
		})
	}
}

func TestPQRegistrationJSON(t *testing.T) {
	registration := &ValidatorPQRegistration{ValidatorIndex: 7}
	got, err := json.Marshal(registration)
	require.NoError(t, err)
	require.Contains(t, string(got), `"validator_index":"7"`)
	require.Contains(t, string(got), `"pq_data":"0x`)
	var decoded ValidatorPQRegistration
	require.NoError(t, json.Unmarshal(got, &decoded))
	require.Equal(t, *registration, decoded)

	request := &BuilderPQRegistrationRequest{}
	request.PQData[0] = 1
	got, err = json.Marshal(request)
	require.NoError(t, err)
	require.Contains(t, string(got), `"source_address"`)
	require.Contains(t, string(got), `"builder_pubkey"`)
	var decodedRequest BuilderPQRegistrationRequest
	require.NoError(t, json.Unmarshal(got, &decodedRequest))
	require.Equal(t, *request, decodedRequest)
}

func TestPQRegistrationListsHashAsProgressiveLists(t *testing.T) {
	t.Run("validator", func(t *testing.T) {
		list := NewValidatorPQRegistrationList(1 << 20)
		for _, entries := range []int{0, 1} {
			if entries == 1 {
				list.Append(&ValidatorPQRegistration{ValidatorIndex: 7})
			}
			got, err := list.HashSSZ()
			require.NoError(t, err)
			want, err := list.HashSSZProgressive(nil)
			require.NoError(t, err)
			require.Equal(t, want, got, "%d entries", entries)
		}
	})
	t.Run("builder", func(t *testing.T) {
		list := NewBuilderPQRegistrationList(1 << 20)
		for _, entries := range []int{0, 1} {
			if entries == 1 {
				list.Append(&BuilderPQRegistration{PQData: [36]byte{1}})
			}
			got, err := list.HashSSZ()
			require.NoError(t, err)
			want, err := list.HashSSZProgressive(nil)
			require.NoError(t, err)
			require.Equal(t, want, got, "%d entries", entries)
		}
	})
}
