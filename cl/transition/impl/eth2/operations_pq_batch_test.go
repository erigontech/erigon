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
	"math/rand"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/common"
)

func newPQRequests(cfg *clparams.BeaconChainConfig) *cltypes.ExecutionRequests {
	return cltypes.NewExecutionRequestsWithVersion(cfg, clparams.HezeVersion)
}

func validatorPQRequest(pubkey, addr, first, last byte) *solid.ValidatorPQRegistrationRequest {
	req := &solid.ValidatorPQRegistrationRequest{ValidatorPubkey: [48]byte{pubkey}, PQData: pqData64(first, last)}
	req.SourceAddress[0] = addr
	return req
}

func builderPQRequest(pubkey, addr, data byte) *solid.BuilderPQRegistrationRequest {
	req := &solid.BuilderPQRegistrationRequest{BuilderPubkey: common.Bytes48{pubkey}, PQData: pqData32(data)}
	req.SourceAddress[0] = addr
	return req
}

func pqBatchValidators(cfg *clparams.BeaconChainConfig) []solid.Validator {
	far := cfg.FarFutureEpoch
	validator := func(pubkey byte, wc common.Hash, exitEpoch uint64) solid.Validator {
		return solid.NewValidatorFromParameters([48]byte{pubkey}, wc, 32_000_000_000, false, 0, 0, exitEpoch, far)
	}
	vals := make([]solid.Validator, 0, 8)
	for i := range byte(6) {
		vals = append(vals, validator(i, compoundingCredentials(cfg, 0xaa), far))
	}
	return append(vals,
		validator(6, compoundingCredentials(cfg, 0xaa), 100),
		validator(7, eth1Credentials(cfg, 0xaa), far),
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

	require.NoError(t, processValidatorPQRegistrations(s, requests.ValidatorPQRegistrations))

	require.Equal(t, []solid.ValidatorPQRegistration{
		{ValidatorIndex: 1, PQData: pqData64(2, 1)},
		{ValidatorIndex: 2, PQData: pqData64(1, 2)},
	}, validatorRegistrations(s))
}

func TestBuilderPQRegistrationBatchFreesTheOverwrittenData(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	s := hezeStateWithBuilder(t, &cfg, pqBatchBuilders(&cfg)...)
	requests := newPQRequests(&cfg)
	requests.BuilderPQRegistrations.Append(builderPQRequest(1, 0xaa, 1))
	requests.BuilderPQRegistrations.Append(builderPQRequest(1, 0xaa, 2))
	requests.BuilderPQRegistrations.Append(builderPQRequest(2, 0xaa, 1))

	require.NoError(t, processBuilderPQRegistrations(s, requests.BuilderPQRegistrations))

	require.Equal(t, []solid.BuilderPQRegistration{
		{BuilderPubkey: common.Bytes48{1}, PQData: pqData32(2)},
		{BuilderPubkey: common.Bytes48{2}, PQData: pqData32(1)},
	}, builderRegistrations(s))
}

// The batch result must equal processing the requests one by one with the plain scan, starting
// from a list that earlier requests built (so it keeps the one-entry-per-key invariant).
func TestPQRegistrationBatchMatchesOneByOne(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	for seed := range int64(200) {
		rng := rand.New(rand.NewSource(seed))
		address := func() byte {
			if rng.Intn(8) == 0 {
				return 0xbb
			}
			return 0xaa
		}
		validatorRequest := func() *solid.ValidatorPQRegistrationRequest {
			return validatorPQRequest(byte(rng.Intn(10)), address(), byte(rng.Intn(8)), byte(rng.Intn(3)))
		}
		builderRequest := func() *solid.BuilderPQRegistrationRequest {
			return builderPQRequest(byte(rng.Intn(8)), address(), byte(rng.Intn(8)))
		}

		validators := hezeStateWith(t, &cfg, pqBatchValidators(&cfg)...)
		builders := hezeStateWithBuilder(t, &cfg, pqBatchBuilders(&cfg)...)
		for range rng.Intn(12) {
			require.NoError(t, (&impl{}).ProcessValidatorPQRegistrationRequest(validators, validatorRequest()))
			require.NoError(t, (&impl{}).ProcessBuilderPQRegistrationRequest(builders, builderRequest()))
		}
		batched, err := validators.Copy()
		require.NoError(t, err)
		batchedBuilders, err := builders.Copy()
		require.NoError(t, err)

		requests := newPQRequests(&cfg)
		for range 2 + rng.Intn(30) {
			requests.ValidatorPQRegistrations.Append(validatorRequest())
			requests.BuilderPQRegistrations.Append(builderRequest())
		}
		require.NoError(t, solid.RangeErr[*solid.ValidatorPQRegistrationRequest](requests.ValidatorPQRegistrations, func(_ int, req *solid.ValidatorPQRegistrationRequest, _ int) error {
			return (&impl{}).ProcessValidatorPQRegistrationRequest(validators, req)
		}))
		require.NoError(t, solid.RangeErr[*solid.BuilderPQRegistrationRequest](requests.BuilderPQRegistrations, func(_ int, req *solid.BuilderPQRegistrationRequest, _ int) error {
			return (&impl{}).ProcessBuilderPQRegistrationRequest(builders, req)
		}))
		require.NoError(t, processValidatorPQRegistrations(batched, requests.ValidatorPQRegistrations))
		require.NoError(t, processBuilderPQRegistrations(batchedBuilders, requests.BuilderPQRegistrations))

		require.Equal(t, validatorRegistrations(validators), validatorRegistrations(batched), "seed %d", seed)
		require.Equal(t, builderRegistrations(builders), builderRegistrations(batchedBuilders), "seed %d", seed)
	}
}
