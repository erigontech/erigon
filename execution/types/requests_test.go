// Copyright 2025 The Erigon Authors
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

package types

import (
	"testing"

	"github.com/erigontech/erigon/common/empty"
)

func TestEmptyRequestsHashCalculation(t *testing.T) {
	reqs := make(FlatRequests, 0)
	h := reqs.Hash()
	testH := empty.RequestsHash
	if *h != testH {
		t.Errorf("Requests Hash calculation error for empty hash, expected: %v, got: %v", testH, h)
	}

	reqs = make(FlatRequests, 3)
	h = reqs.Hash()
	if *h != testH {
		t.Errorf("Requests Hash calculation error for empty hash, expected: %v, got: %v", testH, h)
	}
}

func TestRequestsHashSkipsEmptyPayloads(t *testing.T) {
	requests := FlatRequests{
		{Type: DepositRequestType, RequestData: []byte{0xaa, 0xbb}},
		{Type: WithdrawalRequestType},
		{Type: ConsolidationRequestType, RequestData: []byte{0xcc}},
	}
	const want = "0x9f59a8fbc1af19a5f51373edb7534e2b2e3932210bd5fa3641799e5a7c56c265"
	if got := requests.Hash(); got == nil || got.Hex() != want {
		t.Fatalf("requests hash = %v, want %s", got, want)
	}
}
