// Copyright 2024 The Erigon Authors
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

package raw

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/common"
)

func newHezeTestState(t *testing.T) *BeaconState {
	t.Helper()
	cfg := clparams.MainnetBeaconConfig
	state := New(&cfg)
	state.SetVersion(clparams.HezeVersion)
	state.slot = 33
	state.latestExecutionPayloadHeader = cltypes.NewEth1Header(clparams.HezeVersion)
	state.latestExecutionPayloadBid = &cltypes.ExecutionPayloadBid{
		BlobKzgCommitments: *solid.NewStaticProgressiveListSSZ[*cltypes.KZGCommitment](cltypes.MaxBlobsCommittmentsPerBlock, 48),
	}
	return state
}

func hezeStateActiveFieldsForTest() []bool {
	active := make([]bool, StateLeafSizeHeze)
	for i := range active {
		active[i] = true
	}
	for _, gap := range []StateLeafIndex{Eth1DataLeafIndex, Eth1DataVotesLeafIndex, Eth1DepositIndexLeafIndex, DepositRequestsStartIndexLeafIndex} {
		active[gap] = false
	}
	return active
}

func TestHezeStateHashSkipsRemovedFields(t *testing.T) {
	state := newHezeTestState(t)
	root, err := state.HashSSZ()
	require.NoError(t, err)

	state.eth1DepositIndex = 5
	state.depositRequestsStartIndex = 6
	state.markLeaf(Eth1DepositIndexLeafIndex, DepositRequestsStartIndexLeafIndex)
	changed, err := state.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, root, changed)
}

func TestHezeStateSSZRoundTrip(t *testing.T) {
	gloas := newHezeTestState(t)
	gloas.SetVersion(clparams.GloasVersion)
	gloasEncoded, err := gloas.EncodeSSZ(nil)
	require.NoError(t, err)

	state := newHezeTestState(t)
	state.eth1DepositIndex = 5
	encoded, err := state.EncodeSSZ(nil)
	require.NoError(t, err)
	// eth1_data, the eth1_data_votes offset, eth1_deposit_index and deposit_requests_start_index are gone,
	// and the two PQ registration list offsets are new.
	require.Equal(t, len(gloasEncoded)-72-4-8-8+4+4, len(encoded))
	require.Equal(t, len(encoded), state.EncodingSizeSSZ())

	decoded := New(state.beaconConfig)
	require.NoError(t, decoded.DecodeSSZ(encoded, int(clparams.HezeVersion)))
	require.Equal(t, uint64(33), decoded.slot)

	want, err := state.HashSSZ()
	require.NoError(t, err)
	got, err := decoded.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, want, got)

	reencoded, err := decoded.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, encoded, reencoded)
}

func TestHezeStateCopyKeepsHash(t *testing.T) {
	state := newHezeTestState(t)
	copied, err := state.Copy()
	require.NoError(t, err)

	want, err := state.HashSSZ()
	require.NoError(t, err)
	got, err := copied.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, want, got)
}

func TestHezeStateJSONOmitsRemovedFields(t *testing.T) {
	state := newHezeTestState(t)
	out, err := json.Marshal(state)
	require.NoError(t, err)
	var fields map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(out, &fields))
	for _, removed := range []string{"eth1_data", "eth1_data_votes", "eth1_deposit_index", "deposit_requests_start_index"} {
		require.NotContains(t, fields, removed)
	}
	require.Contains(t, fields, "latest_execution_payload_bid")
}

func TestHezeStateProofsUseActiveFieldsRoot(t *testing.T) {
	state := newHezeTestState(t)
	var wantActiveRoot common.Hash
	for i, active := range hezeStateActiveFieldsForTest() {
		if active {
			wantActiveRoot[i/8] |= 1 << uint(i%8)
		}
	}
	for name, branch := range map[string]func() ([][32]byte, error){
		"current sync committee": state.CurrentSyncCommitteeBranch,
		"next sync committee":    state.NextSyncCommitteeBranch,
		"finality root":          state.FinalityRootBranch,
	} {
		proof, err := branch()
		require.NoError(t, err, name)
		require.Equal(t, wantActiveRoot, common.Hash(proof[len(proof)-1]), name)
	}
}

func TestHezeStatePQRegistrations(t *testing.T) {
	empty := newHezeTestState(t)
	emptyRoot, err := empty.HashSSZ()
	require.NoError(t, err)
	emptyEncoded, err := empty.EncodeSSZ(nil)
	require.NoError(t, err)

	state := newHezeTestState(t)
	validatorRegistration := &solid.ValidatorPQRegistration{ValidatorIndex: 3}
	validatorRegistration.PQData[0] = 1
	validatorRegistration.PQData[63] = 2
	state.GetValidatorPQRegistrations().Append(validatorRegistration)
	state.SetValidatorPQRegistrations(state.GetValidatorPQRegistrations())
	builderRegistration := &solid.BuilderPQRegistration{BuilderPubkey: common.Bytes48{4}}
	builderRegistration.PQData[0] = 5
	state.GetBuilderPQRegistrations().Append(builderRegistration)
	state.SetBuilderPQRegistrations(state.GetBuilderPQRegistrations())

	encoded, err := state.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, len(emptyEncoded)+solid.SizeValidatorPQRegistration+solid.SizeBuilderPQRegistration, len(encoded))
	require.Equal(t, len(encoded), state.EncodingSizeSSZ())

	root, err := state.HashSSZ()
	require.NoError(t, err)
	require.NotEqual(t, emptyRoot, root)

	decoded := New(state.beaconConfig)
	require.NoError(t, decoded.DecodeSSZ(encoded, int(clparams.HezeVersion)))
	require.Equal(t, validatorRegistration, decoded.GetValidatorPQRegistrations().Get(0))
	require.Equal(t, builderRegistration, decoded.GetBuilderPQRegistrations().Get(0))
	decodedRoot, err := decoded.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, root, decodedRoot)

	copied, err := state.Copy()
	require.NoError(t, err)
	copiedRoot, err := copied.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, root, copiedRoot)

	registrations := copied.GetValidatorPQRegistrations()
	registrations.Set(0, &solid.ValidatorPQRegistration{ValidatorIndex: 9})
	copied.SetValidatorPQRegistrations(registrations)
	require.Equal(t, uint64(3), state.GetValidatorPQRegistrations().Get(0).ValidatorIndex)
	changedRoot, err := copied.HashSSZ()
	require.NoError(t, err)
	require.NotEqual(t, root, changedRoot)

	out, err := json.Marshal(state)
	require.NoError(t, err)
	var fields map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(out, &fields))
	require.Contains(t, fields, "validator_pq_registrations")
	require.Contains(t, fields, "builder_pq_registrations")
}

func TestGloasStateHasNoPQRegistrations(t *testing.T) {
	state := newHezeTestState(t)
	state.SetVersion(clparams.GloasVersion)
	state.GetValidatorPQRegistrations().Append(&solid.ValidatorPQRegistration{ValidatorIndex: 3})
	encoded, err := state.EncodeSSZ(nil)
	require.NoError(t, err)
	clean := newHezeTestState(t)
	clean.SetVersion(clparams.GloasVersion)
	cleanEncoded, err := clean.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, cleanEncoded, encoded)
	root, err := state.HashSSZ()
	require.NoError(t, err)
	cleanRoot, err := clean.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, cleanRoot, root)
}
