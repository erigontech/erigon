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

package cltypes_test

import (
	"encoding/json"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/merkle_tree"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
)

func newFilledRequests(t *testing.T, version clparams.StateVersion) *cltypes.ExecutionRequests {
	t.Helper()
	cfg := &clparams.MainnetBeaconConfig
	r := cltypes.NewExecutionRequestsWithVersion(cfg, version)
	r.Deposits.Append(&solid.DepositRequest{Amount: 1})
	r.Withdrawals.Append(&solid.WithdrawalRequest{Amount: 2})
	r.Consolidations.Append(&solid.ConsolidationRequest{SourceAddress: common.Address{3}})
	if version >= clparams.GloasVersion {
		r.BuilderDeposits.Append(&solid.BuilderDepositRequest{Amount: 4})
		r.BuilderExits.Append(&solid.BuilderExitRequest{SourceAddress: common.Address{5}})
	}
	if version >= clparams.HezeVersion {
		validator := &solid.ValidatorPQRegistrationRequest{SourceAddress: common.Address{6}}
		validator.PQData[0] = 7
		r.ValidatorPQRegistrations.Append(validator)
		builder := &solid.BuilderPQRegistrationRequest{SourceAddress: common.Address{8}}
		builder.PQData[0] = 9
		r.BuilderPQRegistrations.Append(builder)
	}
	return r
}

func TestHezeExecutionRequestsLayout(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	heze := newFilledRequests(t, clparams.HezeVersion)

	encoded, err := heze.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Len(t, encoded, heze.EncodingSizeSSZ())
	for _, decode := range []func(*cltypes.ExecutionRequests, []byte, int) error{
		(*cltypes.ExecutionRequests).DecodeSSZ,
		(*cltypes.ExecutionRequests).DecodeSSZStrict,
	} {
		decoded := cltypes.NewExecutionRequestsWithVersion(cfg, clparams.HezeVersion)
		require.NoError(t, decode(decoded, encoded, int(clparams.HezeVersion)))
		require.Equal(t, 1, decoded.ValidatorPQRegistrations.Len())
		require.Equal(t, heze.BuilderPQRegistrations.Get(0), decoded.BuilderPQRegistrations.Get(0))
		reencoded, err := decoded.EncodeSSZ(nil)
		require.NoError(t, err)
		require.Equal(t, encoded, reencoded)
	}

	hezeJSON, err := json.Marshal(heze)
	require.NoError(t, err)
	fromJSON := cltypes.NewExecutionRequestsWithVersion(cfg, clparams.HezeVersion)
	require.NoError(t, json.Unmarshal(hezeJSON, fromJSON))
	fromJSONEncoded, err := fromJSON.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, encoded, fromJSONEncoded)

	root, err := heze.HashSSZ()
	require.NoError(t, err)
	roots := [][32]byte{
		progressiveRoot(t, heze.Deposits),
		progressiveRoot(t, heze.Withdrawals),
		progressiveRoot(t, heze.Consolidations),
		progressiveRoot(t, heze.BuilderDeposits),
		progressiveRoot(t, heze.BuilderExits),
		progressiveRoot(t, heze.ValidatorPQRegistrations),
		progressiveRoot(t, heze.BuilderPQRegistrations),
	}
	want, err := merkle_tree.ProgressiveContainerRootAll(roots[0][:], roots[1][:], roots[2][:], roots[3][:], roots[4][:], roots[5][:], roots[6][:])
	require.NoError(t, err)
	require.Equal(t, want, root)

	gloas := newFilledRequests(t, clparams.GloasVersion)
	gloasRoot, err := gloas.HashSSZ()
	require.NoError(t, err)
	gloasWant, err := merkle_tree.ProgressiveContainerRootAll(roots[0][:], roots[1][:], roots[2][:], roots[3][:], roots[4][:])
	require.NoError(t, err)
	require.Equal(t, gloasWant, gloasRoot)
	require.NotEqual(t, gloasRoot, root)

	gloasEncoded, err := gloas.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Len(t, gloasEncoded, gloas.EncodingSizeSSZ())
	require.Equal(t, 5*4+solid.SizeDepositRequest+solid.SizeWithdrawalRequest+solid.SizeConsolidationRequest+solid.SizeBuilderDepositRequest+solid.SizeBuilderExitRequest, len(gloasEncoded))

	require.Equal(t, len(gloasEncoded)+2*4, len(encoded)-solid.SizeValidatorPQRegistrationRequest-solid.SizeBuilderPQRegistrationRequest)

	cloned := heze.Clone().(*cltypes.ExecutionRequests)
	clonedRoot, err := cloned.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, root, clonedRoot)

	require.Error(t, json.Unmarshal(hezeJSON, cltypes.NewExecutionRequestsWithVersion(cfg, clparams.GloasVersion)))
	require.NoError(t, json.Unmarshal(mustMarshal(t, gloas), cltypes.NewExecutionRequestsWithVersion(cfg, clparams.GloasVersion)))
}

func progressiveRoot[T solid.EncodableHashableSSZ](t *testing.T, list *solid.ListSSZ[T]) [32]byte {
	t.Helper()
	root, err := list.HashSSZProgressive(nil)
	require.NoError(t, err)
	return root
}

func mustMarshal(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	require.NoError(t, err)
	return b
}

func TestHezeExecutionRequestsRedecodeAcrossLayouts(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	heze := newFilledRequests(t, clparams.HezeVersion)
	hezeEncoded, err := heze.EncodeSSZ(nil)
	require.NoError(t, err)
	gloas := newFilledRequests(t, clparams.GloasVersion)
	gloasEncoded, err := gloas.EncodeSSZ(nil)
	require.NoError(t, err)

	reused := cltypes.NewExecutionRequestsWithVersion(cfg, clparams.GloasVersion)
	require.NoError(t, reused.DecodeSSZ(hezeEncoded, int(clparams.HezeVersion)))
	require.Equal(t, 1, reused.ValidatorPQRegistrations.Len())
	require.NoError(t, reused.DecodeSSZ(gloasEncoded, int(clparams.GloasVersion)))
	require.Nil(t, reused.ValidatorPQRegistrations)
	reencoded, err := reused.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, gloasEncoded, reencoded)
}

func TestHezeExecutionRequestsList(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	heze := newFilledRequests(t, clparams.HezeVersion)

	list := cltypes.GetExecutionRequestsList(cfg, heze)
	var types []byte
	for _, request := range list {
		types = append(types, request[0])
	}
	require.Equal(t, []byte{0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06}, types)

	decoded, err := cltypes.DecodeExecutionRequestsList(cfg, list, clparams.HezeVersion)
	require.NoError(t, err)
	require.Equal(t, list, cltypes.GetExecutionRequestsList(cfg, decoded))

	onlyBuilderPQ := cltypes.NewExecutionRequestsWithVersion(cfg, clparams.HezeVersion)
	onlyBuilderPQ.BuilderPQRegistrations.Append(&solid.BuilderPQRegistrationRequest{})
	list = cltypes.GetExecutionRequestsList(cfg, onlyBuilderPQ)
	require.Len(t, list, 1)
	require.Equal(t, byte(0x06), list[0][0])

	gloasList := cltypes.GetExecutionRequestsList(cfg, newFilledRequests(t, clparams.GloasVersion))
	require.Len(t, gloasList, 5)

	for typ, size := range map[byte]int{0x05: solid.SizeValidatorPQRegistrationRequest, 0x06: solid.SizeBuilderPQRegistrationRequest} {
		_, err := cltypes.DecodeExecutionRequestsList(cfg, []hexutil.Bytes{append([]byte{typ}, make([]byte, size)...)}, clparams.GloasVersion)
		require.ErrorContains(t, err, "before heze")
	}
}

func TestExecutionRequestsJSONRejectsPQRegistrationsBeforeHeze(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	for _, version := range []clparams.StateVersion{clparams.ElectraVersion, clparams.FuluVersion, clparams.GloasVersion} {
		for _, field := range []string{"validator_pq_registrations", "builder_pq_registrations"} {
			for _, value := range []string{"[]", "null"} {
				err := json.Unmarshal([]byte(`{"`+field+`":`+value+`}`), cltypes.NewExecutionRequestsWithVersion(cfg, version))
				require.ErrorContains(t, err, "before heze", "%s %s=%s", version, field, value)
			}
		}
	}
}

func TestHezeExecutionRequestsJSONRejectsNullPQRegistration(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	filled, err := json.Marshal(newFilledRequests(t, clparams.HezeVersion))
	require.NoError(t, err)
	for _, field := range []string{"validator_pq_registrations", "builder_pq_registrations"} {
		t.Run(field, func(t *testing.T) {
			var fields map[string]json.RawMessage
			require.NoError(t, json.Unmarshal(filled, &fields))
			require.Contains(t, fields, field)
			fields[field] = json.RawMessage(`[null]`)
			body, err := json.Marshal(fields)
			require.NoError(t, err)
			decoded := cltypes.NewExecutionRequestsWithVersion(cfg, clparams.HezeVersion)
			require.ErrorContains(t, json.Unmarshal(body, decoded), "null list element")
		})
	}
}

func TestExecutionRequestsJSONRequiresListsOfItsFork(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	electra := []string{"deposits", "withdrawals", "consolidations"}
	gloas := slices.Concat(electra, []string{"builder_deposits", "builder_exits"})
	heze := slices.Concat(gloas, []string{"validator_pq_registrations", "builder_pq_registrations"})
	for version, lists := range map[clparams.StateVersion][]string{
		clparams.ElectraVersion: electra,
		clparams.FuluVersion:    electra,
		clparams.GloasVersion:   gloas,
		clparams.HezeVersion:    heze,
		clparams.PQVersion:      heze,
	} {
		for _, list := range lists {
			t.Run(version.String()+"/"+list, func(t *testing.T) {
				fields := map[string]any{}
				for _, name := range lists {
					fields[name] = []any{}
				}
				decode := func() error {
					return json.Unmarshal(mustMarshal(t, fields), cltypes.NewExecutionRequestsWithVersion(cfg, version))
				}
				require.NoError(t, decode())

				wantErr := version.String() + " execution requests: " + list
				delete(fields, list)
				require.EqualError(t, decode(), wantErr+" is missing")

				fields[list] = nil
				if version < clparams.GloasVersion {
					require.NoError(t, decode())
				} else {
					require.EqualError(t, decode(), wantErr+" is null")
				}
			})
		}
	}
}
