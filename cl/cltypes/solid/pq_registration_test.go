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
	copy(validatorRequest.PQData[:], filled(80, 3))
	validatorRequest.SweepThreshold = 0x0a0b
	builderRequest := &BuilderPQRegistrationRequest{}
	copy(builderRequest.SourceAddress[:], filled(20, 4))
	copy(builderRequest.BuilderPubkey[:], filled(48, 5))
	copy(builderRequest.PQData[:], filled(40, 6))
	validatorRegistration := &ValidatorPQRegistration{ValidatorIndex: 0x0102030405060708, TargetIndex: 0x1112131415161718, SweepThreshold: 0x0c0d, Slot: 0x2122232425262728}
	copy(validatorRegistration.PQData[:], filled(80, 7))
	builderRegistration := &BuilderPQRegistration{Slot: 0x3132333435363738}
	copy(builderRegistration.BuilderPubkey[:], filled(48, 8))
	copy(builderRegistration.PQData[:], filled(40, 9))

	tests := []struct {
		name   string
		size   int
		value  EncodableHashableSSZ
		fresh  EncodableHashableSSZ
		root   common.Hash
		encode []byte
	}{
		{
			"ValidatorPQRegistrationRequest", 150, validatorRequest, &ValidatorPQRegistrationRequest{},
			common.HexToHash("b729ea493f2118dd2e3a8cc83fbfafcad00e91a56f4197a852b2cb14c5f3ee94"),
			slices.Concat(validatorRequest.SourceAddress[:], validatorRequest.ValidatorPubkey[:], validatorRequest.PQData[:], []byte{0x0b, 0x0a}),
		},
		{
			"BuilderPQRegistrationRequest", 108, builderRequest, &BuilderPQRegistrationRequest{},
			common.HexToHash("987464f03150ac433f99c23b9711ca7002c0d9f9fe4f62a83ec67b7d60b28f12"),
			slices.Concat(builderRequest.SourceAddress[:], builderRequest.BuilderPubkey[:], builderRequest.PQData[:]),
		},
		{
			"ValidatorPQRegistration", 106, validatorRegistration, &ValidatorPQRegistration{},
			common.HexToHash("7eed02c0e3230d01650d5498557b42f41b3ba4f8e1dbc9475d166cc86b64c38f"),
			slices.Concat([]byte{8, 7, 6, 5, 4, 3, 2, 1}, validatorRegistration.PQData[:], []byte{0x18, 0x17, 0x16, 0x15, 0x14, 0x13, 0x12, 0x11}, []byte{0x0d, 0x0c}, []byte{0x28, 0x27, 0x26, 0x25, 0x24, 0x23, 0x22, 0x21}),
		},
		{
			"BuilderPQRegistration", 96, builderRegistration, &BuilderPQRegistration{},
			common.HexToHash("90c1af739eb9133726ccf82e441772bba236af38b3bde4388a6a4a865f97d555"),
			slices.Concat(builderRegistration.BuilderPubkey[:], builderRegistration.PQData[:], []byte{0x38, 0x37, 0x36, 0x35, 0x34, 0x33, 0x32, 0x31}),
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
				list.Append(&BuilderPQRegistration{PQData: [40]byte{1}})
			}
			got, err := list.HashSSZ()
			require.NoError(t, err)
			want, err := list.HashSSZProgressive(nil)
			require.NoError(t, err)
			require.Equal(t, want, got, "%d entries", entries)
		}
	})
}
