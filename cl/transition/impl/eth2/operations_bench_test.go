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
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/common"
)

func BenchmarkValidatorPQRegistrationBatch(b *testing.B) {
	const existing = 1_000_000
	cfg := clparams.MainnetBeaconConfig
	far := cfg.FarFutureEpoch
	const maxBatch = 1024
	vals := make([]solid.Validator, maxBatch)
	reqs := make([]*solid.ValidatorPQRegistrationRequest, maxBatch)
	for i := range vals {
		var pubkey [48]byte
		binary.LittleEndian.PutUint32(pubkey[:], uint32(i))
		vals[i] = solid.NewValidatorFromParameters(pubkey, compoundingCredentials(&cfg, 0xaa), 32_000_000_000, false, 0, 0, far, far)
		reqs[i] = &solid.ValidatorPQRegistrationRequest{ValidatorPubkey: pubkey}
		reqs[i].SourceAddress[0] = 0xaa
		binary.LittleEndian.PutUint32(reqs[i].PQData[:], uint32(existing+i))
	}
	base := hezeStateWith(b, &cfg, vals...)
	registrations := base.GetValidatorPQRegistrations()
	for i := range existing {
		registration := &solid.ValidatorPQRegistration{ValidatorIndex: uint64(maxBatch + i)}
		binary.LittleEndian.PutUint32(registration.PQData[:], uint32(i))
		registrations.Append(registration)
	}
	base.SetValidatorPQRegistrations(registrations)

	for _, batch := range []int{0, 2, maxBatch} {
		b.Run(fmt.Sprintf("batch=%d", batch), func(b *testing.B) {
			requests := validatorPQBatch(&cfg, reqs[:batch]...)
			for b.Loop() {
				b.StopTimer()
				s, err := base.Copy()
				require.NoError(b, err)
				b.StartTimer()
				require.NoError(b, ProcessValidatorPQRegistrations(s, requests))
			}
		})
	}
}

func BenchmarkBuilderPQRegistrationBatch(b *testing.B) {
	const (
		builders = 100_000
		maxBatch = 1024
	)
	cfg := clparams.MainnetBeaconConfig
	registry := make([]*cltypes.Builder, builders)
	for i := range registry {
		var pubkey common.Bytes48
		binary.LittleEndian.PutUint32(pubkey[:], uint32(i))
		registry[i] = &cltypes.Builder{Pubkey: pubkey, Balance: 100, WithdrawableEpoch: cfg.FarFutureEpoch}
		registry[i].ExecutionAddress[0] = 0xaa
	}
	base := hezeStateWithBuilder(b, &cfg, registry...)
	reqs := make([]*solid.BuilderPQRegistrationRequest, maxBatch)
	for i := range reqs {
		// Every eighth request names an unknown builder.
		known := (i * 97) % builders
		if i%8 == 0 {
			known = builders + i
		}
		reqs[i] = &solid.BuilderPQRegistrationRequest{}
		binary.LittleEndian.PutUint32(reqs[i].BuilderPubkey[:], uint32(known))
		reqs[i].SourceAddress[0] = 0xaa
		binary.LittleEndian.PutUint32(reqs[i].PQData[:], uint32(i))
	}

	for _, batch := range []int{0, 2, maxBatch} {
		b.Run(fmt.Sprintf("batch=%d", batch), func(b *testing.B) {
			requests := builderPQBatch(&cfg, reqs[:batch]...)
			for b.Loop() {
				b.StopTimer()
				s, err := base.Copy()
				require.NoError(b, err)
				b.StartTimer()
				require.NoError(b, ProcessBuilderPQRegistrations(s, requests))
			}
		})
	}
}

func BenchmarkValidatorPQRegistrationBatchIneligible(b *testing.B) {
	const (
		existing = 1_000_000
		batch    = 1024
	)
	cfg := clparams.MainnetBeaconConfig
	base := hezeStateWith(b, &cfg, solid.NewValidatorFromParameters([48]byte{1}, compoundingCredentials(&cfg, 0xaa), 32_000_000_000, false, 0, 0, cfg.FarFutureEpoch, cfg.FarFutureEpoch))
	registrations := base.GetValidatorPQRegistrations()
	for i := range existing {
		registration := &solid.ValidatorPQRegistration{ValidatorIndex: uint64(batch + i)}
		binary.LittleEndian.PutUint32(registration.PQData[:], uint32(i))
		registrations.Append(registration)
	}
	base.SetValidatorPQRegistrations(registrations)

	reqs := make([]*solid.ValidatorPQRegistrationRequest, batch)
	for i := range reqs {
		reqs[i] = &solid.ValidatorPQRegistrationRequest{}
		binary.LittleEndian.PutUint32(reqs[i].ValidatorPubkey[:], uint32(1000+i))
		binary.LittleEndian.PutUint32(reqs[i].PQData[:], uint32(existing+i))
	}
	requests := validatorPQBatch(&cfg, reqs...)
	for b.Loop() {
		b.StopTimer()
		s, err := base.Copy()
		require.NoError(b, err)
		b.StartTimer()
		require.NoError(b, ProcessValidatorPQRegistrations(s, requests))
	}
}

func BenchmarkBuilderPQRegistrationBatchIneligible(b *testing.B) {
	const (
		existing = 1_000_000
		batch    = 1024
	)
	cfg := clparams.MainnetBeaconConfig
	builder := &cltypes.Builder{Pubkey: common.Bytes48{1}, Balance: 100, WithdrawableEpoch: cfg.FarFutureEpoch}
	base := hezeStateWithBuilder(b, &cfg, builder)
	registrations := base.GetBuilderPQRegistrations()
	for i := range existing {
		registration := &solid.BuilderPQRegistration{}
		binary.LittleEndian.PutUint32(registration.BuilderPubkey[:], uint32(batch+i))
		binary.LittleEndian.PutUint32(registration.PQData[:], uint32(i))
		registrations.Append(registration)
	}
	base.SetBuilderPQRegistrations(registrations)

	reqs := make([]*solid.BuilderPQRegistrationRequest, batch)
	for i := range reqs {
		reqs[i] = &solid.BuilderPQRegistrationRequest{}
		binary.LittleEndian.PutUint32(reqs[i].BuilderPubkey[:], uint32(1000+i))
		binary.LittleEndian.PutUint32(reqs[i].PQData[:], uint32(existing+i))
	}
	requests := builderPQBatch(&cfg, reqs...)
	for b.Loop() {
		b.StopTimer()
		s, err := base.Copy()
		require.NoError(b, err)
		b.StartTimer()
		require.NoError(b, ProcessBuilderPQRegistrations(s, requests))
	}
}

func BenchmarkVerifyAttestations(b *testing.B) {
	const count = 51_200
	bls.SetEnabledCaching(true)
	b.Cleanup(func() { bls.SetEnabledCaching(false) })
	cfg := clparams.MainnetBeaconConfig
	keys := slices.Repeat([]*bls.PrivateKey{testBLSKey(b, 0)}, count)
	s := attestationTestState(b, &cfg, keys)
	indices := make([]uint64, count)
	for i, v := range rand.New(rand.NewPCG(1, 2)).Perm(count) {
		indices[i] = uint64(v)
	}
	att := &solid.Attestation{Data: &solid.AttestationData{}}
	att.Signature = signAttestation(b, s, att.Data, keys, indices)
	list := attestationList(att)

	for b.Loop() {
		b.StopTimer()
		attestingIndices := [][]uint64{slices.Clone(indices)}
		b.StartTimer()
		valid, err := verifyAttestations(s, list, attestingIndices)
		require.NoError(b, err)
		require.True(b, valid)
	}
}

// One aggregate that covers every committee of a slot, with a mainnet-sized registry.
func BenchmarkProcessAttestationAllCommittees(b *testing.B) {
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch, cfg.ElectraForkEpoch = 0, 0, 0, 0, 0
	cfg.InitializeForkSchedule()
	vals := make([]solid.Validator, 1<<20)
	for i := range vals {
		vals[i] = solid.NewValidatorFromParameters([48]byte{byte(i), byte(i >> 8), byte(i >> 16)}, common.Hash{}, 32_000_000_000, false, 0, 0, cfg.FarFutureEpoch, cfg.FarFutureEpoch)
	}
	base := electraStateWith(b, &cfg, vals...)
	slot := base.Slot() - 1
	epoch := slot / cfg.SlotsPerEpoch
	committeeBits := solid.NewBitVector(int(cfg.MaxCommitteesPerSlot))
	attesters := 0
	for i := range base.CommitteeCount(epoch) {
		committee, err := base.GetBeaconCommitee(slot, i)
		require.NoError(b, err)
		require.NoError(b, committeeBits.SetBitAt(int(i), true))
		attesters += len(committee)
	}
	aggregationBits := solid.NewBitList(0, attesters+1)
	bits := bytes.Repeat([]byte{0xff}, attesters/8+1)
	bits[attesters/8] = 1<<(attesters%8+1) - 1
	require.NoError(b, aggregationBits.DecodeSSZ(bits, 0))
	att := &solid.Attestation{
		AggregationBits: aggregationBits,
		CommitteeBits:   committeeBits,
		Data:            &solid.AttestationData{Slot: slot, Target: solid.Checkpoint{Epoch: epoch}},
	}
	rewardPerIncrement := base.BaseRewardPerIncrement()

	for b.Loop() {
		b.StopTimer()
		s, err := base.Copy()
		require.NoError(b, err)
		_, err = s.GetBeaconCommitee(slot, s.CommitteeCount(epoch)-1) // a running node has these caches warm
		require.NoError(b, err)
		b.StartTimer()
		indices, err := (&impl{}).processAttestation(s, att, rewardPerIncrement, slot)
		require.NoError(b, err)
		require.Len(b, indices, attesters)
	}
}
