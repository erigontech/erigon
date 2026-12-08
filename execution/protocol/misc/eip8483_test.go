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
