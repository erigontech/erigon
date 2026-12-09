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
	"fmt"
	"testing"

	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/common"
	"github.com/stretchr/testify/require"
)

type registrationSSZ interface {
	EncodeSSZ([]byte) ([]byte, error)
	DecodeSSZ([]byte, int) error
	HashSSZ() ([32]byte, error)
}

func TestEIP8483RegistrationSSZ(t *testing.T) {
	tests := []struct {
		name string
		item registrationSSZ
		new  func() registrationSSZ
	}{
		{"validator request", &ValidatorPQRegistrationRequest{SourceAddress: patternedAddress(), ValidatorPubkey: patterned48(), PQData: patterned64()}, func() registrationSSZ { return new(ValidatorPQRegistrationRequest) }},
		{"validator registration", &ValidatorPQRegistration{ValidatorIndex: 123456789, PQData: patterned64()}, func() registrationSSZ { return new(ValidatorPQRegistration) }},
		{"builder request", &BuilderPQRegistrationRequest{SourceAddress: patternedAddress(), BuilderPubkey: patterned48(), PQData: patterned32()}, func() registrationSSZ { return new(BuilderPQRegistrationRequest) }},
		{"builder registration", &BuilderPQRegistration{BuilderPubkey: patterned48(), PQData: patterned32()}, func() registrationSSZ { return new(BuilderPQRegistration) }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			encoded, err := tt.item.EncodeSSZ(nil)
			require.NoError(t, err)
			decoded := tt.new()
			require.NoError(t, decoded.DecodeSSZ(encoded, 0))
			require.Equal(t, tt.item, decoded)
			require.Error(t, tt.new().DecodeSSZ(append(encoded, 0), 0))
		})
	}

	checkRegistrationListSSZ(t, NewValidatorPQRegistrationRequests(1), &ValidatorPQRegistrationRequest{SourceAddress: patternedAddress(), ValidatorPubkey: patterned48(), PQData: patterned64()})
	checkRegistrationListSSZ(t, solid.NewStaticProgressiveListSSZWithDecodeLimit[*ValidatorPQRegistration](1, SizeValidatorPQRegistration), &ValidatorPQRegistration{ValidatorIndex: 123456789, PQData: patterned64()})
	checkRegistrationListSSZ(t, NewBuilderPQRegistrationRequests(1), &BuilderPQRegistrationRequest{SourceAddress: patternedAddress(), BuilderPubkey: patterned48(), PQData: patterned32()})
	checkRegistrationListSSZ(t, solid.NewStaticProgressiveListSSZWithDecodeLimit[*BuilderPQRegistration](1, SizeBuilderPQRegistration), &BuilderPQRegistration{BuilderPubkey: patterned48(), PQData: patterned32()})
}

func TestEIP8483RegistrationRoots(t *testing.T) {
	tests := []struct {
		name string
		item registrationSSZ
		root string
	}{
		{"validator request", &ValidatorPQRegistrationRequest{SourceAddress: patternedAddress(), ValidatorPubkey: patterned48(), PQData: patterned64()}, "4f51165260d180fa3cb0a36cbac446b5881012490470665226fcc987dba62245"},
		{"validator registration", &ValidatorPQRegistration{ValidatorIndex: 123456789, PQData: patterned64()}, "0ff3bd6a409002cb357021bd577438512f9824f8ec77dabcd7ea9865ea7974a4"},
		{"builder request", &BuilderPQRegistrationRequest{SourceAddress: patternedAddress(), BuilderPubkey: patterned48(), PQData: patterned32()}, "3223c06242be0e01999c8b0a09714fb52b57f665abcc74fbcdb3460bf91ce40a"},
		{"builder registration", &BuilderPQRegistration{BuilderPubkey: patterned48(), PQData: patterned32()}, "4258da310e84b99560ffe18e1b379ddd55adbc5d491e1c2ac9c96c2fc7ba70e6"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			root, err := tt.item.HashSSZ()
			require.NoError(t, err)
			require.Equal(t, tt.root, fmt.Sprintf("%x", root))
		})
	}

	checkRegistrationListRoot(t, NewValidatorPQRegistrationRequests(1), &ValidatorPQRegistrationRequest{SourceAddress: patternedAddress(), ValidatorPubkey: patterned48(), PQData: patterned64()}, "7fa958620ef9f801ed9102a96b3419fd94401a58b856728d51d25092ef3df289")
	checkRegistrationListRoot(t, solid.NewStaticProgressiveListSSZWithDecodeLimit[*ValidatorPQRegistration](1, SizeValidatorPQRegistration), &ValidatorPQRegistration{ValidatorIndex: 123456789, PQData: patterned64()}, "32acb9bb6bea47d424f9be027aee20dc3de436797a603b1a9b067c1a8f46787b")
	checkRegistrationListRoot(t, NewBuilderPQRegistrationRequests(1), &BuilderPQRegistrationRequest{SourceAddress: patternedAddress(), BuilderPubkey: patterned48(), PQData: patterned32()}, "7d878739e921ce89d55816412db813248678a375a8b0a45871fcec051c581b64")
	checkRegistrationListRoot(t, solid.NewStaticProgressiveListSSZWithDecodeLimit[*BuilderPQRegistration](1, SizeBuilderPQRegistration), &BuilderPQRegistration{BuilderPubkey: patterned48(), PQData: patterned32()}, "9856c4aae449d8297d95554a4be961f57b338efc78ae3ea44bb64625f7c17ead")
}

func checkRegistrationListSSZ[T solid.EncodableHashableSSZ](t *testing.T, list *solid.ListSSZ[T], item T) {
	t.Helper()
	list.Append(item)
	encoded, err := list.EncodeSSZ(nil)
	require.NoError(t, err)
	itemSSZ, err := item.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, itemSSZ, encoded)
	decoded := list.Clone().(*solid.ListSSZ[T])
	require.NoError(t, decoded.DecodeSSZStrict(encoded, 0))
	require.Equal(t, 1, decoded.Len())
	require.Equal(t, item, decoded.Get(0))
}

func checkRegistrationListRoot[T solid.EncodableHashableSSZ](t *testing.T, list *solid.ListSSZ[T], item T, expected string) {
	t.Helper()
	list.Append(item)
	root, err := list.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, expected, fmt.Sprintf("%x", root))
}

func patternedAddress() (out common.Address) {
	for i := range out {
		out[i] = byte(i)
	}
	return
}

func patterned32() (out common.Hash) {
	for i := range out {
		out[i] = byte(i)
	}
	return
}

func patterned48() (out common.Bytes48) {
	for i := range out {
		out[i] = byte(i)
	}
	return
}

func patterned64() (out common.Bytes64) {
	for i := range out {
		out[i] = byte(i)
	}
	return
}
