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
	"bytes"
	"math/rand"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/common"
)

func newPQRequests(cfg *clparams.BeaconChainConfig) *cltypes.ExecutionRequests {
	return cltypes.NewExecutionRequestsWithVersion(cfg, clparams.HezeVersion)
}

func validatorPQRequest(pubkey, addr, first, last byte) *solid.ValidatorPQRegistrationRequest {
	req := &solid.ValidatorPQRegistrationRequest{ValidatorPubkey: [48]byte{pubkey}, PQData: pqData72(first, last)}
	req.SourceAddress[0] = addr
	return req
}

func builderPQRequest(pubkey, addr, data byte) *solid.BuilderPQRegistrationRequest {
	req := &solid.BuilderPQRegistrationRequest{BuilderPubkey: common.Bytes48{pubkey}, PQData: pqData36(data)}
	req.SourceAddress[0] = addr
	return req
}

func validatorPQBatch(cfg *clparams.BeaconChainConfig, reqs ...*solid.ValidatorPQRegistrationRequest) *solid.ListSSZ[*solid.ValidatorPQRegistrationRequest] {
	list := newPQRequests(cfg).ValidatorPQRegistrations
	for _, req := range reqs {
		list.Append(req)
	}
	return list
}

func builderPQBatch(cfg *clparams.BeaconChainConfig, reqs ...*solid.BuilderPQRegistrationRequest) *solid.ListSSZ[*solid.BuilderPQRegistrationRequest] {
	list := newPQRequests(cfg).BuilderPQRegistrations
	for _, req := range reqs {
		list.Append(req)
	}
	return list
}

func pqBatchValidators(cfg *clparams.BeaconChainConfig) []solid.Validator {
	far := cfg.FarFutureEpoch
	validator := func(pubkey byte, wc common.Hash, exitEpoch uint64) solid.Validator {
		return solid.NewValidatorFromParameters([48]byte{pubkey}, wc, 32_000_000_000, false, 0, 0, exitEpoch, far)
	}
	vals := make([]solid.Validator, 0, 8)
	for i := range byte(6) {
		credentials := compoundingCredentials(cfg, 0xaa)
		if i == 3 {
			credentials = eth1Credentials(cfg, 0xaa)
		}
		vals = append(vals, validator(i, credentials, far))
	}
	return append(vals,
		validator(6, compoundingCredentials(cfg, 0xaa), 100),
		validator(7, blsCredentials(cfg, 0xaa), far),
	)
}

func pqBatchBuilders(cfg *clparams.BeaconChainConfig) []*cltypes.Builder {
	builders := make([]*cltypes.Builder, 0, 6)
	for i := range byte(6) {
		b := &cltypes.Builder{Pubkey: common.Bytes48{i}, Balance: 100, WithdrawableEpoch: cfg.FarFutureEpoch}
		b.ExecutionAddress[0] = 0xaa
		builders = append(builders, b)
	}
	builders[5].WithdrawableEpoch = 100
	return builders
}

func TestValidatorPQRegistrationBatchFreesTheOverwrittenPrefix(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	s := hezeStateWith(t, &cfg, pqBatchValidators(&cfg)...)
	requests := newPQRequests(&cfg)
	requests.ValidatorPQRegistrations.Append(validatorPQRequest(1, 0xaa, 1, 1))
	requests.ValidatorPQRegistrations.Append(validatorPQRequest(1, 0xaa, 2, 1))
	requests.ValidatorPQRegistrations.Append(validatorPQRequest(2, 0xaa, 1, 2))

	require.NoError(t, ProcessValidatorPQRegistrations(s, requests.ValidatorPQRegistrations))

	require.Equal(t, []solid.ValidatorPQRegistration{
		{ValidatorIndex: 1, PQData: pqData72(2, 1)},
		{ValidatorIndex: 2, PQData: pqData72(1, 2)},
	}, validatorRegistrations(s))
}

func TestBuilderPQRegistrationBatchFreesTheOverwrittenData(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	s := hezeStateWithBuilder(t, &cfg, pqBatchBuilders(&cfg)...)
	requests := newPQRequests(&cfg)
	requests.BuilderPQRegistrations.Append(builderPQRequest(1, 0xaa, 1))
	requests.BuilderPQRegistrations.Append(builderPQRequest(1, 0xaa, 2))
	requests.BuilderPQRegistrations.Append(builderPQRequest(2, 0xaa, 1))

	require.NoError(t, ProcessBuilderPQRegistrations(s, requests.BuilderPQRegistrations))

	require.Equal(t, []solid.BuilderPQRegistration{
		{BuilderPubkey: common.Bytes48{1}, PQData: pqData36(2)},
		{BuilderPubkey: common.Bytes48{2}, PQData: pqData36(1)},
	}, builderRegistrations(s))
}

// referenceValidatorPQRegistration is the spec's per-request processing: a full scan of the list.
func referenceValidatorPQRegistration(t *testing.T, s *state.CachingBeaconState, req *solid.ValidatorPQRegistrationRequest) {
	validatorIndex, exist := s.ValidatorIndexByPubkey(req.ValidatorPubkey)
	if !exist {
		return
	}
	validator, err := s.ValidatorForValidatorIndex(int(validatorIndex))
	require.NoError(t, err)
	cfg := s.BeaconConfig()
	if validator.ExitEpoch() != cfg.FarFutureEpoch || !state.HasExecutionWithdrawalCredential(validator, cfg) {
		return
	}
	withdrawalCredentials := validator.WithdrawalCredentials()
	if !bytes.Equal(withdrawalCredentials[12:], req.SourceAddress[:]) {
		return
	}
	registrations := s.GetValidatorPQRegistrations()
	overwrite := -1
	duplicate := false
	registrations.Range(func(i int, registration *solid.ValidatorPQRegistration, _ int) bool {
		if registration.ValidatorIndex == validatorIndex {
			overwrite = i
			return true
		}
		if bytes.Equal(registration.PQData[:36], req.PQData[:36]) {
			duplicate = true
			return false
		}
		return true
	})
	if duplicate {
		return
	}
	registration := &solid.ValidatorPQRegistration{ValidatorIndex: validatorIndex, PQData: req.PQData}
	if overwrite >= 0 {
		registrations.Set(overwrite, registration)
	} else {
		registrations.Append(registration)
	}
	s.SetValidatorPQRegistrations(registrations)
}

func referenceBuilderPQRegistration(s *state.CachingBeaconState, req *solid.BuilderPQRegistrationRequest) {
	builderIndex, ok := state.BuilderIndexByPubkey(s, req.BuilderPubkey)
	if !ok {
		return
	}
	builder := s.GetBuilders().Get(builderIndex)
	if builder.WithdrawableEpoch != s.BeaconConfig().FarFutureEpoch || builder.ExecutionAddress != req.SourceAddress {
		return
	}
	registrations := s.GetBuilderPQRegistrations()
	overwrite := -1
	duplicate := false
	registrations.Range(func(i int, registration *solid.BuilderPQRegistration, _ int) bool {
		if registration.PQData == req.PQData {
			duplicate = true
			return false
		}
		if registration.BuilderPubkey == req.BuilderPubkey {
			overwrite = i
		}
		return true
	})
	if duplicate {
		return
	}
	registration := &solid.BuilderPQRegistration{BuilderPubkey: req.BuilderPubkey, PQData: req.PQData}
	if overwrite >= 0 {
		registrations.Set(overwrite, registration)
	} else {
		registrations.Append(registration)
	}
	s.SetBuilderPQRegistrations(registrations)
}

// The batch path must equal the spec's per-request list scan, starting from a list that earlier
// requests built (so it keeps the one-entry-per-key invariant). Small key spaces force overwrites,
// prefix/data duplicates, repeated keys in one batch and ignored requests.
func TestPQRegistrationBatchMatchesSpecReference(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	for seed := range int64(300) {
		rng := rand.New(rand.NewSource(seed))
		address := func() byte {
			if rng.Intn(8) == 0 {
				return 0xbb
			}
			return 0xaa
		}
		validatorRequest := func() *solid.ValidatorPQRegistrationRequest {
			return validatorPQRequest(byte(rng.Intn(10)), address(), byte(rng.Intn(5)), byte(rng.Intn(2)))
		}
		builderRequest := func() *solid.BuilderPQRegistrationRequest {
			return builderPQRequest(byte(rng.Intn(9)), address(), byte(rng.Intn(5)))
		}

		reference := hezeStateWith(t, &cfg, pqBatchValidators(&cfg)...)
		referenceBuilders := hezeStateWithBuilder(t, &cfg, pqBatchBuilders(&cfg)...)
		for range rng.Intn(10) {
			referenceValidatorPQRegistration(t, reference, validatorRequest())
			referenceBuilderPQRegistration(referenceBuilders, builderRequest())
		}
		batched, err := reference.Copy()
		require.NoError(t, err)
		batchedBuilders, err := referenceBuilders.Copy()
		require.NoError(t, err)

		requests := newPQRequests(&cfg)
		for range 2 + rng.Intn(20) {
			requests.ValidatorPQRegistrations.Append(validatorRequest())
			requests.BuilderPQRegistrations.Append(builderRequest())
		}
		requests.ValidatorPQRegistrations.Range(func(_ int, req *solid.ValidatorPQRegistrationRequest, _ int) bool {
			referenceValidatorPQRegistration(t, reference, req)
			return true
		})
		requests.BuilderPQRegistrations.Range(func(_ int, req *solid.BuilderPQRegistrationRequest, _ int) bool {
			referenceBuilderPQRegistration(referenceBuilders, req)
			return true
		})
		require.NoError(t, ProcessValidatorPQRegistrations(batched, requests.ValidatorPQRegistrations))
		require.NoError(t, ProcessBuilderPQRegistrations(batchedBuilders, requests.BuilderPQRegistrations))

		require.Equal(t, validatorRegistrations(reference), validatorRegistrations(batched), "seed %d", seed)
		require.Equal(t, builderRegistrations(referenceBuilders), builderRegistrations(batchedBuilders), "seed %d", seed)
		refRoot, err := reference.HashSSZ()
		require.NoError(t, err)
		batchedRoot, err := batched.HashSSZ()
		require.NoError(t, err)
		require.Equal(t, refRoot, batchedRoot, "seed %d", seed)
		refRoot, err = referenceBuilders.HashSSZ()
		require.NoError(t, err)
		batchedRoot, err = batchedBuilders.HashSSZ()
		require.NoError(t, err)
		require.Equal(t, refRoot, batchedRoot, "seed %d", seed)
	}
}

func TestValidatorPQRegistrationBatchDuplicateCheckCoversFirst36Bytes(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	request := func(pubkey byte, pqIndex int) *solid.ValidatorPQRegistrationRequest {
		req := validatorPQRequest(pubkey, 0xaa, 1, 0)
		req.PQData[pqIndex] = 9
		return req
	}
	tests := []struct {
		name    string
		pqIndex int
		want    int
	}{
		{"differs after byte 36", 36, 1},
		{"differs inside bytes 32 to 35", 35, 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := hezeStateWith(t, &cfg, pqBatchValidators(&cfg)...)
			batch := validatorPQBatch(&cfg, validatorPQRequest(1, 0xaa, 1, 0), request(2, tt.pqIndex))
			require.NoError(t, ProcessValidatorPQRegistrations(s, batch))
			require.Len(t, validatorRegistrations(s), tt.want)
		})
	}
}

// A state that cached its leaf hashes must see the registration lists change after a batch. The
// expected root comes from a state decoded from the encoded post-state, which has no cache.
func TestPQRegistrationBatchInvalidatesCachedRoot(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	independentRoot := func(s *state.CachingBeaconState) common.Hash {
		encoded, err := s.EncodeSSZ(nil)
		require.NoError(t, err)
		decoded := state.New(&cfg)
		require.NoError(t, decoded.DecodeSSZ(encoded, int(s.Version())))
		root, err := decoded.HashSSZ()
		require.NoError(t, err)
		return root
	}
	requireRootMatches := func(t *testing.T, s *state.CachingBeaconState) {
		root, err := s.HashSSZ()
		require.NoError(t, err)
		require.Equal(t, independentRoot(s), common.Hash(root))
	}

	t.Run("validators", func(t *testing.T) {
		s := hezeStateWith(t, &cfg, pqBatchValidators(&cfg)...)
		require.NoError(t, ProcessValidatorPQRegistrations(s, validatorPQBatch(&cfg, validatorPQRequest(1, 0xaa, 1, 1))))
		_, err := s.HashSSZ()
		require.NoError(t, err)

		require.NoError(t, ProcessValidatorPQRegistrations(s, validatorPQBatch(&cfg, validatorPQRequest(1, 0xaa, 2, 1))))
		require.Equal(t, []solid.ValidatorPQRegistration{{ValidatorIndex: 1, PQData: pqData72(2, 1)}}, validatorRegistrations(s))
		requireRootMatches(t, s)

		require.NoError(t, ProcessValidatorPQRegistrations(s, validatorPQBatch(&cfg, validatorPQRequest(2, 0xaa, 3, 1))))
		require.Len(t, validatorRegistrations(s), 2)
		requireRootMatches(t, s)
	})

	t.Run("builders", func(t *testing.T) {
		s := hezeStateWithBuilder(t, &cfg, pqBatchBuilders(&cfg)...)
		require.NoError(t, ProcessBuilderPQRegistrations(s, builderPQBatch(&cfg, builderPQRequest(1, 0xaa, 1))))
		_, err := s.HashSSZ()
		require.NoError(t, err)

		require.NoError(t, ProcessBuilderPQRegistrations(s, builderPQBatch(&cfg, builderPQRequest(1, 0xaa, 2))))
		require.Equal(t, []solid.BuilderPQRegistration{{BuilderPubkey: common.Bytes48{1}, PQData: pqData36(2)}}, builderRegistrations(s))
		requireRootMatches(t, s)

		require.NoError(t, ProcessBuilderPQRegistrations(s, builderPQBatch(&cfg, builderPQRequest(2, 0xaa, 3))))
		require.Len(t, builderRegistrations(s), 2)
		requireRootMatches(t, s)
	})
}
