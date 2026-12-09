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
	"fmt"
	"testing"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/stretchr/testify/require"
)

func TestEIP8483ExecutionRequests(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	requests := NewExecutionRequestsWithVersion(&cfg, clparams.EIP8483Version)
	requests.ValidatorPQRegistrationRequests.Append(&ValidatorPQRegistrationRequest{
		SourceAddress: patternedAddress(), ValidatorPubkey: patterned48(), PQData: patterned64(),
	})
	requests.BuilderPQRegistrationRequests.Append(&BuilderPQRegistrationRequest{
		SourceAddress: patternedAddress(), BuilderPubkey: patterned48(), PQData: patterned32(),
	})
	encoded, err := requests.EncodeSSZ(nil)
	require.NoError(t, err)
	decoded := NewExecutionRequestsWithVersion(&cfg, clparams.EIP8483Version)
	require.NoError(t, decoded.DecodeSSZStrict(encoded, int(clparams.EIP8483Version)))
	require.Equal(t, requests.ValidatorPQRegistrationRequests.Get(0), decoded.ValidatorPQRegistrationRequests.Get(0))
	require.Equal(t, requests.BuilderPQRegistrationRequests.Get(0), decoded.BuilderPQRegistrationRequests.Get(0))

	root, err := requests.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, "94054f9061027a7f8f1f69861aaec65b78c9c7fdc335aebf4ec3c48b56e6d233", fmt.Sprintf("%x", root))

	requestList := GetExecutionRequestsList(&cfg, requests)
	require.Len(t, requestList, 2)
	require.Equal(t, byte(0x05), requestList[0][0])
	require.Equal(t, byte(0x06), requestList[1][0])
	decodedList, err := DecodeExecutionRequestsList(&cfg, requestList, clparams.EIP8483Version)
	require.NoError(t, err)
	require.Equal(t, requests.ValidatorPQRegistrationRequests.Get(0), decodedList.ValidatorPQRegistrationRequests.Get(0))
	require.Equal(t, requests.BuilderPQRegistrationRequests.Get(0), decodedList.BuilderPQRegistrationRequests.Get(0))

	jsonData, err := json.Marshal(requests)
	require.NoError(t, err)
	require.Contains(t, string(jsonData), `"validator_pq_registrations"`)
	require.Contains(t, string(jsonData), `"builder_pq_registrations"`)
	require.NotContains(t, string(jsonData), `"validator_pq_registration_requests"`)
	require.NotContains(t, string(jsonData), `"builder_pq_registration_requests"`)
	jsonDecoded := NewExecutionRequestsWithVersion(&cfg, clparams.EIP8483Version)
	require.NoError(t, json.Unmarshal(jsonData, jsonDecoded))
	require.Equal(t, 1, jsonDecoded.ValidatorPQRegistrationRequests.Len())
	require.Equal(t, 1, jsonDecoded.BuilderPQRegistrationRequests.Len())

	pq := NewExecutionRequestsWithVersion(&cfg, clparams.PQVersion)
	require.Nil(t, pq.ValidatorPQRegistrationRequests)
	require.Nil(t, pq.BuilderPQRegistrationRequests)
	_, err = DecodeExecutionRequestsList(&cfg, []hexutil.Bytes{requestList[0]}, clparams.PQVersion)
	require.ErrorContains(t, err, "outside eip8483")
}

func TestEIP8483RequestLimits(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	require.Equal(t, uint64(1024), cfg.MaxValidatorPqRegistrationRequestsPerPayload)
	require.Equal(t, uint64(16), cfg.MaxBuilderPqRegistrationRequestsPerPayload)
	for _, tc := range []struct {
		name  string
		limit int
		add   func(*ExecutionRequests, int)
	}{
		{"validator", int(cfg.MaxValidatorPqRegistrationRequestsPerPayload), func(r *ExecutionRequests, count int) {
			for range count {
				r.ValidatorPQRegistrationRequests.Append(&ValidatorPQRegistrationRequest{})
			}
		}},
		{"builder", int(cfg.MaxBuilderPqRegistrationRequestsPerPayload), func(r *ExecutionRequests, count int) {
			for range count {
				r.BuilderPQRegistrationRequests.Append(&BuilderPQRegistrationRequest{})
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			atLimit := NewExecutionRequestsWithVersion(&cfg, clparams.EIP8483Version)
			tc.add(atLimit, tc.limit)
			require.NoError(t, atLimit.validateForConfig(&cfg))
			tooMany := NewExecutionRequestsWithVersion(&cfg, clparams.EIP8483Version)
			tc.add(tooMany, tc.limit+1)
			require.Error(t, tooMany.validateForConfig(&cfg))
		})
	}
}
