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

package misc_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/crypto"

	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func TestDequeuePQRegistrationOmitsEmptyResult(t *testing.T) {
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	addr := params.ValidatorPQRegistrationAddress
	require.NoError(t, ts.SetCode(addr, misc.ValidatorPQRegistrationRequestCode, tracing.CodeChangeGenesis))

	syscall := func(accounts.Address, []byte) ([]byte, error) { return []byte{}, nil }
	request, err := misc.DequeuePQRegistrationRequests(syscall, ts, addr, types.ValidatorPQRegistrationRequestType)
	require.NoError(t, err)
	require.Nil(t, request)
}

func TestPQRegistrationContracts(t *testing.T) {
	require.Len(t, misc.ValidatorPQRegistrationRequestCode, 570)
	require.Len(t, misc.BuilderPQRegistrationRequestCode, 504)
	require.Equal(t, "0x24e33823ffd7e6de6b25fcfb75d6d47636953f1ddb3a1b4cb4986cdb3589b05b",
		crypto.Keccak256Hash(misc.ValidatorPQRegistrationRequestCode).Hex())
	require.Equal(t, "0xdbdd2675b1729e4277b58dffda3a9f25bb836da5e583ab6a34f470802f2e8b26",
		crypto.Keccak256Hash(misc.BuilderPQRegistrationRequestCode).Hex())
	require.Len(t, misc.LeanXMSSVerifierCode, 908)
	require.Equal(t, "0x34334d08c800f1af261fec61ad580792487f1113de46147bb9c4587a167972ac",
		crypto.Keccak256Hash(misc.LeanXMSSVerifierCode).Hex())
	require.Equal(t, "0x8874C93c00294137fc7f76089058d1cdf40A8483", params.ValidatorPQRegistrationAddress.Value().Hex())
	require.Equal(t, "0xB02e5E352e1aBbD14eBB6968110CAc90270b8483", params.BuilderPQRegistrationAddress.Value().Hex())
	require.Equal(t, "0x0435CdB9d078c10dD7bf49838f916C1A260c8483", params.LeanXMSSVerifierAddress.Value().Hex())
}
