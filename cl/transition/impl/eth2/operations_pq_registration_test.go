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

package eth2

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/common"
)

func compoundingCredentials(cfg *clparams.BeaconChainConfig, addr byte) common.Hash {
	wc := eth1Credentials(cfg, addr)
	wc[0] = byte(cfg.CompoundingWithdrawalPrefix)
	return wc
}

func blsCredentials(cfg *clparams.BeaconChainConfig, addr byte) common.Hash {
	wc := eth1Credentials(cfg, addr)
	wc[0] = byte(cfg.BLSWithdrawalPrefixByte)
	return wc
}

var hezeTestSlot = clparams.MainnetBeaconConfig.SlotsPerEpoch * (clparams.MainnetBeaconConfig.ShardCommitteePeriod + 10)

func pqData80(first, last byte) (data common.Bytes80) {
	data[0] = first
	data[79] = last
	return data
}

func pqData40(first byte) (data common.Bytes40) {
	data[0] = first
	return data
}

func hezeStateWith(t testing.TB, cfg *clparams.BeaconChainConfig, vals ...solid.Validator) *state.CachingBeaconState {
	t.Helper()
	s := electraStateWith(t, cfg, vals...)
	s.SetVersion(clparams.HezeVersion)
	return s
}

func validatorRegistrations(s *state.CachingBeaconState) []solid.ValidatorPQRegistration {
	var out []solid.ValidatorPQRegistration
	s.GetValidatorPQRegistrations().Range(func(_ int, r *solid.ValidatorPQRegistration, _ int) bool {
		out = append(out, *r)
		return true
	})
	return out
}

func builderRegistrations(s *state.CachingBeaconState) []solid.BuilderPQRegistration {
	var out []solid.BuilderPQRegistration
	s.GetBuilderPQRegistrations().Range(func(_ int, r *solid.BuilderPQRegistration, _ int) bool {
		out = append(out, *r)
		return true
	})
	return out
}

func TestProcessValidatorPQRegistrations(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	far := cfg.FarFutureEpoch
	validator := func(pubkey byte, wc common.Hash, exitEpoch uint64) solid.Validator {
		return solid.NewValidatorFromParameters([48]byte{pubkey}, wc, 32_000_000_000, false, 0, 0, exitEpoch, far)
	}
	existing := []solid.ValidatorPQRegistration{{ValidatorIndex: 1, PQData: pqData80(7, 1), TargetIndex: 1}}

	tests := []struct {
		name       string
		validators []solid.Validator
		existing   []solid.ValidatorPQRegistration
		request    *solid.ValidatorPQRegistrationRequest
		want       []solid.ValidatorPQRegistration
	}{
		{
			name:       "unknown pubkey",
			validators: []solid.Validator{validator(1, compoundingCredentials(&cfg, 0xaa), far)},
			request:    validatorPQRequest(9, 0xaa, 1, 1),
		},
		{
			name:       "exit initiated",
			validators: []solid.Validator{validator(1, compoundingCredentials(&cfg, 0xaa), 100)},
			request:    validatorPQRequest(1, 0xaa, 1, 1),
		},
		{
			name:       "bls credentials",
			validators: []solid.Validator{validator(1, blsCredentials(&cfg, 0xaa), far)},
			request:    validatorPQRequest(1, 0xaa, 1, 1),
		},
		{
			name:       "eth1 credentials",
			validators: []solid.Validator{validator(1, eth1Credentials(&cfg, 0xaa), far)},
			request:    validatorPQRequest(1, 0xaa, 1, 1),
			want:       []solid.ValidatorPQRegistration{{ValidatorIndex: 0, PQData: pqData80(1, 1), TargetIndex: 0, Slot: hezeTestSlot}},
		},
		{
			name:       "compounding credentials",
			validators: []solid.Validator{validator(1, compoundingCredentials(&cfg, 0xaa), far)},
			request:    validatorPQRequest(1, 0xaa, 1, 1),
			want:       []solid.ValidatorPQRegistration{{ValidatorIndex: 0, PQData: pqData80(1, 1), TargetIndex: 0, Slot: hezeTestSlot}},
		},
		{
			name:       "source address is not the withdrawal address",
			validators: []solid.Validator{validator(1, compoundingCredentials(&cfg, 0xaa), far)},
			request:    validatorPQRequest(1, 0xbb, 1, 1),
		},
		{
			name: "first 40 bytes registered by another validator",
			validators: []solid.Validator{
				validator(0, compoundingCredentials(&cfg, 0xcc), far),
				validator(1, compoundingCredentials(&cfg, 0xaa), far),
			},
			existing: []solid.ValidatorPQRegistration{{ValidatorIndex: 0, PQData: pqData80(1, 1), TargetIndex: 0}},
			request:  validatorPQRequest(1, 0xaa, 1, 2),
			want:     []solid.ValidatorPQRegistration{{ValidatorIndex: 0, PQData: pqData80(1, 1), TargetIndex: 0}},
		},
		{
			name:       "first 40 bytes registered by another validator listed after the own registration",
			validators: []solid.Validator{validator(0, compoundingCredentials(&cfg, 0xcc), far), validator(1, compoundingCredentials(&cfg, 0xaa), far)},
			existing:   []solid.ValidatorPQRegistration{{ValidatorIndex: 1, PQData: pqData80(7, 1), TargetIndex: 1}, {ValidatorIndex: 0, PQData: pqData80(9, 1), TargetIndex: 0}},
			request:    validatorPQRequest(1, 0xaa, 9, 2),
			want:       []solid.ValidatorPQRegistration{{ValidatorIndex: 1, PQData: pqData80(7, 1), TargetIndex: 1}, {ValidatorIndex: 0, PQData: pqData80(9, 1), TargetIndex: 0}},
		},
		{
			name:       "same validator updates the second half of its PQ data",
			validators: []solid.Validator{validator(0, compoundingCredentials(&cfg, 0xcc), far), validator(1, compoundingCredentials(&cfg, 0xaa), far)},
			existing:   existing,
			request:    validatorPQRequest(1, 0xaa, 7, 2),
			want:       []solid.ValidatorPQRegistration{{ValidatorIndex: 1, PQData: pqData80(7, 2), TargetIndex: 1, Slot: hezeTestSlot}},
		},
		{
			name:       "overwrite the registration of the validator",
			validators: []solid.Validator{validator(0, compoundingCredentials(&cfg, 0xcc), far), validator(1, compoundingCredentials(&cfg, 0xaa), far)},
			existing:   existing,
			request:    validatorPQRequest(1, 0xaa, 8, 2),
			want:       []solid.ValidatorPQRegistration{{ValidatorIndex: 1, PQData: pqData80(8, 2), TargetIndex: 1, Slot: hezeTestSlot}},
		},
		{
			name:       "consolidation target has initiated its exit",
			validators: []solid.Validator{validator(1, compoundingCredentials(&cfg, 0xaa), far), validator(2, compoundingCredentials(&cfg, 0xaa), 100_000)},
			existing:   []solid.ValidatorPQRegistration{{ValidatorIndex: 1, PQData: pqData80(7, 1), TargetIndex: 1}},
			request:    consolidationPQRequest(1, 0xaa, 2),
			want:       []solid.ValidatorPQRegistration{{ValidatorIndex: 1, PQData: pqData80(7, 1), TargetIndex: 1}},
		},
		{
			name:       "PQ data of an exited validator stays taken",
			validators: []solid.Validator{validator(0, compoundingCredentials(&cfg, 0xcc), 100), validator(1, compoundingCredentials(&cfg, 0xaa), far)},
			existing:   []solid.ValidatorPQRegistration{{ValidatorIndex: 0, PQData: pqData80(1, 1), TargetIndex: 0}},
			request:    validatorPQRequest(1, 0xaa, 1, 2),
			want:       []solid.ValidatorPQRegistration{{ValidatorIndex: 0, PQData: pqData80(1, 1), TargetIndex: 0}},
		},
		{
			name:       "append",
			validators: []solid.Validator{validator(0, compoundingCredentials(&cfg, 0xcc), far), validator(1, compoundingCredentials(&cfg, 0xaa), far)},
			existing:   []solid.ValidatorPQRegistration{{ValidatorIndex: 0, PQData: pqData80(3, 3), TargetIndex: 0}},
			request:    validatorPQRequest(1, 0xaa, 8, 2),
			want: []solid.ValidatorPQRegistration{
				{ValidatorIndex: 0, PQData: pqData80(3, 3), TargetIndex: 0},
				{ValidatorIndex: 1, PQData: pqData80(8, 2), TargetIndex: 1, Slot: hezeTestSlot},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := hezeStateWith(t, &cfg, tt.validators...)
			for _, registration := range tt.existing {
				s.GetValidatorPQRegistrations().Append(&registration)
			}
			s.SetValidatorPQRegistrations(s.GetValidatorPQRegistrations())
			before, err := s.Copy()
			require.NoError(t, err)

			require.NoError(t, ProcessValidatorPQRegistrations(s, validatorPQBatch(&cfg, tt.request)))
			require.Equal(t, tt.want, validatorRegistrations(s))
			require.Equal(t, validatorRegistrations(before), tt.existing, "the pre-state copy must not observe the update")
		})
	}
}

func hezeStateWithBuilder(t testing.TB, cfg *clparams.BeaconChainConfig, builders ...*cltypes.Builder) *state.CachingBeaconState {
	t.Helper()
	s := state.New(cfg)
	s.SetVersion(clparams.HezeVersion)
	s.SetFinalizedCheckpoint(solid.Checkpoint{Epoch: 1})
	require.NoError(t, s.SetSlot(hezeTestSlot))
	list := solid.NewStaticListSSZ[*cltypes.Builder](int(cfg.BuilderRegistryLimit), new(cltypes.Builder).EncodingSizeSSZ())
	for _, builder := range builders {
		list.Append(builder)
	}
	s.SetBuilders(list)
	return s
}

func TestProcessBuilderPQRegistrations(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	far := cfg.FarFutureEpoch
	builder := func(pubkey, addr byte, withdrawableEpoch uint64) *cltypes.Builder {
		b := &cltypes.Builder{Pubkey: common.Bytes48{pubkey}, Balance: 100, WithdrawableEpoch: withdrawableEpoch}
		b.ExecutionAddress[0] = addr
		return b
	}
	existing := []solid.BuilderPQRegistration{{BuilderPubkey: common.Bytes48{1}, PQData: pqData40(7)}}

	tests := []struct {
		name     string
		builders []*cltypes.Builder
		existing []solid.BuilderPQRegistration
		request  *solid.BuilderPQRegistrationRequest
		want     []solid.BuilderPQRegistration
	}{
		{
			name:     "unknown pubkey",
			builders: []*cltypes.Builder{builder(1, 0xaa, far)},
			request:  builderPQRequest(9, 0xaa, 1),
		},
		{
			name:     "exit initiated",
			builders: []*cltypes.Builder{builder(1, 0xaa, 100)},
			request:  builderPQRequest(1, 0xaa, 1),
		},
		{
			name:     "source address is not the execution address",
			builders: []*cltypes.Builder{builder(1, 0xaa, far)},
			request:  builderPQRequest(1, 0xbb, 1),
		},
		{
			name:     "pq data registered by another builder",
			builders: []*cltypes.Builder{builder(0, 0xcc, far), builder(1, 0xaa, far)},
			existing: []solid.BuilderPQRegistration{{BuilderPubkey: common.Bytes48{0}, PQData: pqData40(1)}},
			request:  builderPQRequest(1, 0xaa, 1),
			want:     []solid.BuilderPQRegistration{{BuilderPubkey: common.Bytes48{0}, PQData: pqData40(1)}},
		},
		{
			name:     "pq data of an exited builder stays taken",
			builders: []*cltypes.Builder{builder(0, 0xcc, 100), builder(1, 0xaa, far)},
			existing: []solid.BuilderPQRegistration{{BuilderPubkey: common.Bytes48{0}, PQData: pqData40(1)}},
			request:  builderPQRequest(1, 0xaa, 1),
			want:     []solid.BuilderPQRegistration{{BuilderPubkey: common.Bytes48{0}, PQData: pqData40(1)}},
		},
		{
			name:     "pq data already registered by the same builder",
			builders: []*cltypes.Builder{builder(1, 0xaa, far)},
			existing: existing,
			request:  builderPQRequest(1, 0xaa, 7),
			want:     existing,
		},
		{
			name:     "overwrite the registration of the builder",
			builders: []*cltypes.Builder{builder(1, 0xaa, far)},
			existing: existing,
			request:  builderPQRequest(1, 0xaa, 8),
			want:     []solid.BuilderPQRegistration{{BuilderPubkey: common.Bytes48{1}, PQData: pqData40(8), Slot: hezeTestSlot}},
		},
		{
			name:     "append",
			builders: []*cltypes.Builder{builder(0, 0xcc, far), builder(1, 0xaa, far)},
			existing: []solid.BuilderPQRegistration{{BuilderPubkey: common.Bytes48{0}, PQData: pqData40(1)}},
			request:  builderPQRequest(1, 0xaa, 2),
			want: []solid.BuilderPQRegistration{
				{BuilderPubkey: common.Bytes48{0}, PQData: pqData40(1)},
				{BuilderPubkey: common.Bytes48{1}, PQData: pqData40(2), Slot: hezeTestSlot},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := hezeStateWithBuilder(t, &cfg, tt.builders...)
			for _, registration := range tt.existing {
				s.GetBuilderPQRegistrations().Append(&registration)
			}
			s.SetBuilderPQRegistrations(s.GetBuilderPQRegistrations())
			before, err := s.Copy()
			require.NoError(t, err)

			require.NoError(t, ProcessBuilderPQRegistrations(s, builderPQBatch(&cfg, tt.request)))
			require.Equal(t, tt.want, builderRegistrations(s))
			require.Equal(t, builderRegistrations(before), tt.existing, "the pre-state copy must not observe the update")
		})
	}
}

func TestPQRegistrationRequestsRejectNil(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	validators := hezeStateWith(t, &cfg, solid.NewValidatorFromParameters([48]byte{1}, compoundingCredentials(&cfg, 0xaa), 32_000_000_000, false, 0, 0, cfg.FarFutureEpoch, cfg.FarFutureEpoch))
	builder := &cltypes.Builder{Pubkey: common.Bytes48{1}, Balance: 100, WithdrawableEpoch: cfg.FarFutureEpoch}
	builder.ExecutionAddress[0] = 0xaa
	builders := hezeStateWithBuilder(t, &cfg, builder)

	validatorErr := "ProcessValidatorPQRegistrations: nil request"
	require.ErrorContains(t, ProcessValidatorPQRegistrations(validators, validatorPQBatch(&cfg, nil)), validatorErr)
	require.ErrorContains(t, ProcessValidatorPQRegistrations(validators, validatorPQBatch(&cfg, validatorPQRequest(1, 0xaa, 1, 1), nil)), validatorErr)
	builderErr := "ProcessBuilderPQRegistrations: nil request"
	require.ErrorContains(t, ProcessBuilderPQRegistrations(builders, builderPQBatch(&cfg, nil)), builderErr)
	require.ErrorContains(t, ProcessBuilderPQRegistrations(builders, builderPQBatch(&cfg, builderPQRequest(1, 0xaa, 1), nil)), builderErr)
	require.Empty(t, validatorRegistrations(validators))
	require.Empty(t, builderRegistrations(builders))
}

func TestValidatorExitKeepsPQRegistration(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	far := cfg.FarFutureEpoch
	newValidator := func(pubkey byte, exitEpoch uint64) solid.Validator {
		return solid.NewValidatorFromParameters([48]byte{pubkey}, compoundingCredentials(&cfg, 0xaa), 32_000_000_000, false, 0, 0, exitEpoch, far)
	}
	registrations := []solid.ValidatorPQRegistration{
		{ValidatorIndex: 0, PQData: pqData80(1, 1), TargetIndex: 0},
		{ValidatorIndex: 1, PQData: pqData80(2, 2), TargetIndex: 1},
	}
	seed := func(s *state.CachingBeaconState) {
		for i := range registrations {
			s.GetValidatorPQRegistrations().Append(&registrations[i])
		}
		s.SetValidatorPQRegistrations(s.GetValidatorPQRegistrations())
	}

	t.Run("initiate exit", func(t *testing.T) {
		s := hezeStateWith(t, &cfg, newValidator(0, far), newValidator(1, far))
		seed(s)
		require.NoError(t, s.InitiateValidatorExit(0))
		require.Equal(t, registrations, validatorRegistrations(s))
	})
	t.Run("consolidation", func(t *testing.T) {
		cfg := cfg
		cfg.ConsolidationChurnLimitQuotient = 1
		s := hezeStateWith(t, &cfg, newValidator(1, far), newValidator(2, far))
		s.GetValidatorPQRegistrations().Append(&solid.ValidatorPQRegistration{ValidatorIndex: 0, PQData: pqData80(1, 1), TargetIndex: 0})
		s.GetValidatorPQRegistrations().Append(&solid.ValidatorPQRegistration{ValidatorIndex: 1, PQData: pqData80(2, 2), TargetIndex: 1})
		s.SetValidatorPQRegistrations(s.GetValidatorPQRegistrations())
		req := &solid.ConsolidationRequest{SourcePubKey: [48]byte{1}, TargetPubKey: [48]byte{2}}
		req.SourceAddress[0] = 0xaa
		require.NoError(t, (&impl{}).ProcessConsolidationRequest(s, req))
		require.Equal(t, 1, s.GetPendingConsolidations().Len())
		require.Equal(t, registrations, validatorRegistrations(s))
	})
}

func TestBuilderExitKeepsPQRegistration(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	newBuilder := func(pubkey byte) *cltypes.Builder {
		b := &cltypes.Builder{Pubkey: common.Bytes48{pubkey}, Balance: 100, WithdrawableEpoch: cfg.FarFutureEpoch}
		b.ExecutionAddress[0] = 0xaa
		return b
	}
	s := hezeStateWithBuilder(t, &cfg, newBuilder(1), newBuilder(2))
	registrations := []solid.BuilderPQRegistration{
		{BuilderPubkey: common.Bytes48{1}, PQData: pqData40(1)},
		{BuilderPubkey: common.Bytes48{2}, PQData: pqData40(2)},
	}
	for i := range registrations {
		s.GetBuilderPQRegistrations().Append(&registrations[i])
	}
	s.SetBuilderPQRegistrations(s.GetBuilderPQRegistrations())

	req := &solid.BuilderExitRequest{PubKey: common.Bytes48{1}}
	req.SourceAddress[0] = 0xaa
	require.NoError(t, (&impl{}).ProcessBuilderExitRequest(s, req))
	require.NotEqual(t, cfg.FarFutureEpoch, s.GetBuilders().Get(0).WithdrawableEpoch)
	require.Equal(t, registrations, builderRegistrations(s))
}

func hezeParentFixture(t *testing.T, cfg *clparams.BeaconChainConfig) *state.CachingBeaconState {
	t.Helper()
	s := hezeStateWithBuilder(t, cfg)
	require.NoError(t, s.SetSlot(65))
	s.SetLatestBlockHeader(&cltypes.BeaconBlockHeader{Slot: 63})
	s.SetLatestExecutionPayloadBid(&cltypes.ExecutionPayloadBid{Slot: 63, BlockHash: common.Hash{1}})
	return s
}

func TestApplyParentExecutionPayloadPQRegistrationLimits(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	for _, tt := range []struct {
		name  string
		limit uint64
		fill  func(*cltypes.ExecutionRequests, uint64)
	}{
		{"validator", cfg.MaxValidatorPQRegistrationRequestsPerPayload, func(r *cltypes.ExecutionRequests, n uint64) {
			for range n {
				r.ValidatorPQRegistrations.Append(&solid.ValidatorPQRegistrationRequest{})
			}
		}},
		{"builder", cfg.MaxBuilderPQRegistrationRequestsPerPayload, func(r *cltypes.ExecutionRequests, n uint64) {
			for range n {
				r.BuilderPQRegistrations.Append(&solid.BuilderPQRegistrationRequest{})
			}
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s := hezeParentFixture(t, &cfg)
			atLimit := cltypes.NewExecutionRequestsWithVersion(&cfg, clparams.HezeVersion)
			tt.fill(atLimit, tt.limit)
			require.NoError(t, (&impl{}).ApplyParentExecutionPayload(s, atLimit))

			s = hezeParentFixture(t, &cfg)
			tooMany := cltypes.NewExecutionRequestsWithVersion(&cfg, clparams.HezeVersion)
			tt.fill(tooMany, tt.limit+1)
			err := (&impl{}).ApplyParentExecutionPayload(s, tooMany)
			require.ErrorContains(t, err, "too many")
			require.False(t, s.GetExecutionPayloadAvailability().GetBitAt(63))
		})
	}
}

func TestApplyParentExecutionPayloadProcessesPQRegistrations(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	builder := &cltypes.Builder{Pubkey: common.Bytes48{5}, Balance: 100, WithdrawableEpoch: cfg.FarFutureEpoch}
	builder.ExecutionAddress[0] = 0xaa
	validator := solid.NewValidatorFromParameters([48]byte{1}, compoundingCredentials(&cfg, 0xaa), 32_000_000_000, false, 0, 0, cfg.FarFutureEpoch, cfg.FarFutureEpoch)
	s := hezeStateWith(t, &cfg, validator)
	list := solid.NewStaticListSSZ[*cltypes.Builder](int(cfg.BuilderRegistryLimit), new(cltypes.Builder).EncodingSizeSSZ())
	list.Append(builder)
	s.SetBuilders(list)
	require.NoError(t, s.SetSlot(65))
	s.SetLatestBlockHeader(&cltypes.BeaconBlockHeader{Slot: 63})
	s.SetLatestExecutionPayloadBid(&cltypes.ExecutionPayloadBid{Slot: 63, BlockHash: common.Hash{1}})

	requests := cltypes.NewExecutionRequestsWithVersion(&cfg, clparams.HezeVersion)
	validatorRequest := &solid.ValidatorPQRegistrationRequest{ValidatorPubkey: [48]byte{1}, PQData: pqData80(4, 4)}
	validatorRequest.SourceAddress[0] = 0xaa
	requests.ValidatorPQRegistrations.Append(validatorRequest)
	builderRequest := &solid.BuilderPQRegistrationRequest{BuilderPubkey: common.Bytes48{5}, PQData: pqData40(6)}
	builderRequest.SourceAddress[0] = 0xaa
	requests.BuilderPQRegistrations.Append(builderRequest)

	require.NoError(t, (&impl{}).ApplyParentExecutionPayload(s, requests))
	require.Equal(t, []solid.ValidatorPQRegistration{{ValidatorIndex: 0, PQData: pqData80(4, 4), TargetIndex: 0, Slot: s.Slot()}}, validatorRegistrations(s))
	require.Equal(t, []solid.BuilderPQRegistration{{BuilderPubkey: common.Bytes48{5}, PQData: pqData40(6), Slot: s.Slot()}}, builderRegistrations(s))
}

func TestProcessParentExecutionPayloadChecksTheCommittedType(t *testing.T) {
	newRequests := func(cfg *clparams.BeaconChainConfig, withPQ bool) *cltypes.ExecutionRequests {
		r := cltypes.NewExecutionRequestsWithVersion(cfg, clparams.HezeVersion)
		r.BuilderExits.Append(&solid.BuilderExitRequest{PubKey: common.Bytes48{9}})
		if withPQ {
			r.ValidatorPQRegistrations.Append(&solid.ValidatorPQRegistrationRequest{ValidatorPubkey: [48]byte{9}})
		}
		return r
	}
	root := func(t *testing.T, r *cltypes.ExecutionRequests) common.Hash {
		h, err := r.HashSSZ()
		require.NoError(t, err)
		return h
	}
	for _, tt := range []struct {
		name         string
		forkEpoch    uint64
		withPQ       bool
		committed    func(*testing.T, *cltypes.ExecutionRequests) common.Hash
		wantErrorMsg string
	}{
		{"pre-fork parent committed to the Gloas type", 2, false, func(t *testing.T, r *cltypes.ExecutionRequests) common.Hash { return root(t, r.ToGloas()) }, ""},
		{"pre-fork parent committed to the Heze type", 2, false, root, "does not match"},
		{"pre-fork parent with PQ requests", 2, true, func(t *testing.T, r *cltypes.ExecutionRequests) common.Hash { return root(t, r.ToGloas()) }, "PQ registration"},
		{"post-fork parent committed to the Heze type", 1, false, root, ""},
		{"post-fork parent committed to the Heze type with PQ requests", 1, true, root, ""},
		{"post-fork parent committed to the Gloas type", 1, false, func(t *testing.T, r *cltypes.ExecutionRequests) common.Hash { return root(t, r.ToGloas()) }, "does not match"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cfg := clparams.MainnetBeaconConfig
			cfg.HezeForkEpoch = tt.forkEpoch
			requests := newRequests(&cfg, tt.withPQ)
			s := hezeStateWithBuilder(t, &cfg)
			require.NoError(t, s.SetSlot(3*cfg.SlotsPerEpoch+1))
			s.SetLatestBlockHeader(&cltypes.BeaconBlockHeader{Slot: 3*cfg.SlotsPerEpoch - 1})
			s.SetLatestExecutionPayloadBid(&cltypes.ExecutionPayloadBid{
				Slot:                  cfg.SlotsPerEpoch + 2,
				BlockHash:             common.Hash{1},
				ExecutionRequestsRoot: tt.committed(t, requests),
			})
			block := cltypes.NewBeaconBlock(&cfg, clparams.HezeVersion)
			block.Body.SignedExecutionPayloadBid.Message.ParentBlockHash = common.Hash{1}
			block.Body.ParentExecutionRequests = requests

			err := (&impl{}).ProcessParentExecutionPayload(s, block)
			if tt.wantErrorMsg != "" {
				require.ErrorContains(t, err, tt.wantErrorMsg)
				return
			}
			require.NoError(t, err)
			require.True(t, s.GetExecutionPayloadAvailability().GetBitAt(int(3*cfg.SlotsPerEpoch-1)))
		})
	}
}

func TestProcessParentExecutionPayloadEmptyParentRejectsPQRegistrations(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	s := hezeStateWithBuilder(t, &cfg)
	s.SetLatestExecutionPayloadBid(&cltypes.ExecutionPayloadBid{BlockHash: common.Hash{1}})
	block := cltypes.NewBeaconBlock(&cfg, clparams.HezeVersion)
	block.Body.SignedExecutionPayloadBid.Message.ParentBlockHash = common.Hash{2}
	require.NoError(t, (&impl{}).ProcessParentExecutionPayload(s, block))

	block.Body.ParentExecutionRequests.BuilderPQRegistrations.Append(&solid.BuilderPQRegistrationRequest{})
	require.ErrorContains(t, (&impl{}).ProcessParentExecutionPayload(s, block), "parent was empty")
}

func TestApplyParentExecutionPayloadIgnoresPQRegistrationAfterExitInTheSamePayload(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	parentSlot := 300 * cfg.SlotsPerEpoch
	prepare := func(s *state.CachingBeaconState) {
		require.NoError(t, s.SetSlot(parentSlot+2))
		s.SetLatestBlockHeader(&cltypes.BeaconBlockHeader{Slot: parentSlot + 1})
		s.SetLatestExecutionPayloadBid(&cltypes.ExecutionPayloadBid{Slot: parentSlot + 1, BlockHash: common.Hash{1}})
	}

	t.Run("builder", func(t *testing.T) {
		builder := &cltypes.Builder{Pubkey: common.Bytes48{5}, Balance: 100, WithdrawableEpoch: cfg.FarFutureEpoch}
		builder.ExecutionAddress[0] = 0xaa
		s := hezeStateWithBuilder(t, &cfg, builder)
		prepare(s)

		requests := cltypes.NewExecutionRequestsWithVersion(&cfg, clparams.HezeVersion)
		exit := &solid.BuilderExitRequest{PubKey: common.Bytes48{5}}
		exit.SourceAddress[0] = 0xaa
		requests.BuilderExits.Append(exit)
		registration := &solid.BuilderPQRegistrationRequest{BuilderPubkey: common.Bytes48{5}, PQData: pqData40(6)}
		registration.SourceAddress[0] = 0xaa
		requests.BuilderPQRegistrations.Append(registration)

		require.NoError(t, (&impl{}).ApplyParentExecutionPayload(s, requests))
		require.NotEqual(t, cfg.FarFutureEpoch, s.GetBuilders().Get(0).WithdrawableEpoch)
		require.Empty(t, builderRegistrations(s))
	})

	t.Run("validator", func(t *testing.T) {
		validator := solid.NewValidatorFromParameters([48]byte{1}, compoundingCredentials(&cfg, 0xaa), 32_000_000_000, false, 0, 0, cfg.FarFutureEpoch, cfg.FarFutureEpoch)
		s := hezeStateWith(t, &cfg, validator)
		prepare(s)

		requests := cltypes.NewExecutionRequestsWithVersion(&cfg, clparams.HezeVersion)
		exit := &solid.WithdrawalRequest{ValidatorPubKey: [48]byte{1}}
		exit.SourceAddress[0] = 0xaa
		requests.Withdrawals.Append(exit)
		registration := &solid.ValidatorPQRegistrationRequest{ValidatorPubkey: [48]byte{1}, PQData: pqData80(4, 4)}
		registration.SourceAddress[0] = 0xaa
		requests.ValidatorPQRegistrations.Append(registration)

		require.NoError(t, (&impl{}).ApplyParentExecutionPayload(s, requests))
		v, err := s.ValidatorForValidatorIndex(0)
		require.NoError(t, err)
		require.NotEqual(t, cfg.FarFutureEpoch, v.ExitEpoch())
		require.Empty(t, validatorRegistrations(s))
	})
}

func TestApplyParentExecutionPayloadKeepsThePQDataOfExitsInTheSamePayloadTaken(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	parentSlot := 300 * cfg.SlotsPerEpoch
	prepare := func(s *state.CachingBeaconState) {
		require.NoError(t, s.SetSlot(parentSlot+2))
		s.SetLatestBlockHeader(&cltypes.BeaconBlockHeader{Slot: parentSlot + 1})
		s.SetLatestExecutionPayloadBid(&cltypes.ExecutionPayloadBid{Slot: parentSlot + 1, BlockHash: common.Hash{1}})
	}

	t.Run("builder", func(t *testing.T) {
		newBuilder := func(pubkey byte) *cltypes.Builder {
			b := &cltypes.Builder{Pubkey: common.Bytes48{pubkey}, Balance: 100, WithdrawableEpoch: cfg.FarFutureEpoch}
			b.ExecutionAddress[0] = 0xaa
			return b
		}
		s := hezeStateWithBuilder(t, &cfg, newBuilder(5), newBuilder(6))
		registrations := solid.NewBuilderPQRegistrationList(cfg.BuilderRegistryLimit)
		registrations.Append(&solid.BuilderPQRegistration{BuilderPubkey: common.Bytes48{5}, PQData: pqData40(7)})
		s.SetBuilderPQRegistrations(registrations)
		prepare(s)

		requests := cltypes.NewExecutionRequestsWithVersion(&cfg, clparams.HezeVersion)
		exit := &solid.BuilderExitRequest{PubKey: common.Bytes48{5}}
		exit.SourceAddress[0] = 0xaa
		requests.BuilderExits.Append(exit)
		registration := &solid.BuilderPQRegistrationRequest{BuilderPubkey: common.Bytes48{6}, PQData: pqData40(7)}
		registration.SourceAddress[0] = 0xaa
		requests.BuilderPQRegistrations.Append(registration)

		require.NoError(t, (&impl{}).ApplyParentExecutionPayload(s, requests))
		require.NotEqual(t, cfg.FarFutureEpoch, s.GetBuilders().Get(0).WithdrawableEpoch)
		require.Equal(t, []solid.BuilderPQRegistration{{BuilderPubkey: common.Bytes48{5}, PQData: pqData40(7)}}, builderRegistrations(s))
	})

	t.Run("validator", func(t *testing.T) {
		newValidator := func(pubkey byte) solid.Validator {
			return solid.NewValidatorFromParameters([48]byte{pubkey}, compoundingCredentials(&cfg, 0xaa), 32_000_000_000, false, 0, 0, cfg.FarFutureEpoch, cfg.FarFutureEpoch)
		}
		s := hezeStateWith(t, &cfg, newValidator(1), newValidator(2))
		registrations := solid.NewValidatorPQRegistrationList(cfg.ValidatorRegistryLimit)
		registrations.Append(&solid.ValidatorPQRegistration{ValidatorIndex: 0, PQData: pqData80(4, 1), TargetIndex: 0})
		s.SetValidatorPQRegistrations(registrations)
		prepare(s)

		requests := cltypes.NewExecutionRequestsWithVersion(&cfg, clparams.HezeVersion)
		exit := &solid.WithdrawalRequest{ValidatorPubKey: [48]byte{1}}
		exit.SourceAddress[0] = 0xaa
		requests.Withdrawals.Append(exit)
		registration := &solid.ValidatorPQRegistrationRequest{ValidatorPubkey: [48]byte{2}, PQData: pqData80(4, 2)}
		registration.SourceAddress[0] = 0xaa
		requests.ValidatorPQRegistrations.Append(registration)

		require.NoError(t, (&impl{}).ApplyParentExecutionPayload(s, requests))
		v, err := s.ValidatorForValidatorIndex(0)
		require.NoError(t, err)
		require.NotEqual(t, cfg.FarFutureEpoch, v.ExitEpoch())
		require.Equal(t, []solid.ValidatorPQRegistration{{ValidatorIndex: 0, PQData: pqData80(4, 1), TargetIndex: 0}}, validatorRegistrations(s))
	})
}
