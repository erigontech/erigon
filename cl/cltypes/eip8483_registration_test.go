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
		})
	}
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
