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

package handler

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	leanpq "leanvm.org/go"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/telemetry"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
)

func izarPackingState(t *testing.T, validatorCount int, slot uint64) (*state.CachingBeaconState, []*leanpq.XmssSecretKey) {
	return izarPackingStateWithConfig(t, pqConfig(), validatorCount, slot)
}

func izarPackingStateWithConfig(t *testing.T, cfg *clparams.BeaconChainConfig, validatorCount int, slot uint64) (*state.CachingBeaconState, []*leanpq.XmssSecretKey) {
	t.Helper()
	s := state.New(cfg)
	s.SetVersion(clparams.IzarVersion)
	forkVersion := utils.Uint32ToBytes4(uint32(cfg.IzarForkVersion))
	s.SetFork(&cltypes.Fork{PreviousVersion: forkVersion, CurrentVersion: forkVersion})
	keys := make([]*leanpq.XmssSecretKey, validatorCount)
	for i := range validatorCount {
		key, pubkey := newXMSSKey(t, byte(i+1))
		keys[i] = key
		v := solid.NewValidatorPQ()
		v.SetPublicKey(pubkey)
		v.SetEffectiveBalance(cfg.MaxEffectiveBalance)
		v.SetActivationEpoch(0)
		v.SetExitEpoch(cfg.FarFutureEpoch)
		v.SetWithdrawableEpoch(cfg.FarFutureEpoch)
		require.NoError(t, s.AddValidator(v, cfg.MaxEffectiveBalance))
		s.AddCurrentEpochParticipationFlags(0)
		s.AddPreviousEpochParticipationFlags(0)
		s.AddInactivityScore(0)
	}
	require.NoError(t, state.InitializeAttestingSets(s))
	if slot > 0 {
		require.NoError(t, transition.DefaultMachine.ProcessSlots(s, slot))
	}
	return s, keys
}

func signedSingle(t *testing.T, s *state.CachingBeaconState, key *leanpq.XmssSecretKey, attesterIndex, committeeIndex uint64, data *solid.AttestationData) *solid.SingleAttestation {
	t.Helper()
	cfg := s.BeaconConfig()
	domain, err := fork.ComputeDomainAtEpoch(cfg, cfg.DomainBeaconAttester, data.Target.Epoch, s.GenesisValidatorsRoot())
	require.NoError(t, err)
	root, err := fork.ComputeSigningRoot(data, domain)
	require.NoError(t, err)
	sig := signXMSS(t, key, root)
	single := &solid.SingleAttestation{
		CommitteeIndex: committeeIndex,
		AttesterIndex:  attesterIndex,
		Data:           data,
		XMSSSignature:  sig,
	}
	single.SetVersion(clparams.IzarVersion)
	return single
}

func TestIsValidSingleAttestationForBlockIzar(t *testing.T) {
	cfg := pqConfig()
	// Advance to epoch 1 so both previous epoch (0) and current epoch (1) exist.
	targetSlot := cfg.SlotsPerEpoch + 4
	s, keys := izarPackingState(t, 64, targetSlot)
	curJust := solid.Checkpoint{Epoch: 1, Root: common.Hash{0xaa}}
	prevJust := solid.Checkpoint{Epoch: 0, Root: common.Hash{0xbb}}
	s.SetCurrentJustifiedCheckpoint(curJust)
	s.SetPreviousJustifiedCheckpoint(prevJust)

	attSlot := cfg.SlotsPerEpoch + 1
	committee, err := s.GetBeaconCommitee(attSlot, 0)
	require.NoError(t, err)
	require.NotEmpty(t, committee)
	attester := uint64(committee[0])
	blockRoot, err := s.GetBlockRootAtSlot(attSlot)
	require.NoError(t, err)
	targetRoot, err := state.GetBlockRoot(s, 1)
	require.NoError(t, err)

	validData := func() *solid.AttestationData {
		return &solid.AttestationData{
			Slot:            attSlot,
			CommitteeIndex:  0,
			BeaconBlockRoot: blockRoot,
			Source:          curJust,
			Target:          solid.Checkpoint{Epoch: 1, Root: targetRoot},
		}
	}

	require.True(t, isValidSingleAttestationForBlockIzar(s, signedSingle(t, s, keys[attester], attester, 0, validData())))

	t.Run("wrong source current epoch", func(t *testing.T) {
		d := validData()
		d.Source = prevJust
		require.False(t, isValidSingleAttestationForBlockIzar(s, signedSingle(t, s, keys[attester], attester, 0, d)))
	})

	t.Run("wrong source previous epoch", func(t *testing.T) {
		prevSlot := cfg.SlotsPerEpoch - 1
		prevComm, err := s.GetBeaconCommitee(prevSlot, 0)
		require.NoError(t, err)
		prevAttester := uint64(prevComm[0])
		prevTargetRoot, err := state.GetBlockRoot(s, 0)
		require.NoError(t, err)
		d := &solid.AttestationData{
			Slot:   prevSlot,
			Source: curJust,
			Target: solid.Checkpoint{Epoch: 0, Root: prevTargetRoot},
		}
		require.False(t, isValidSingleAttestationForBlockIzar(s, signedSingle(t, s, keys[prevAttester], prevAttester, 0, d)))
	})

	t.Run("stale target epoch", func(t *testing.T) {
		s2, keys2 := izarPackingState(t, 64, 2*cfg.SlotsPerEpoch+2)
		s2.SetPreviousJustifiedCheckpoint(solid.Checkpoint{Epoch: 0})
		d := &solid.AttestationData{Slot: 0, Target: solid.Checkpoint{Epoch: 0}}
		require.False(t, isValidSingleAttestationForBlockIzar(s2, signedSingle(t, s2, keys2[0], 0, 0, d)))
	})

	t.Run("future target epoch", func(t *testing.T) {
		d := validData()
		d.Target.Epoch = 2
		require.False(t, isValidSingleAttestationForBlockIzar(s, signedSingle(t, s, keys[attester], attester, 0, d)))
	})

	t.Run("target epoch mismatches slot epoch", func(t *testing.T) {
		d := validData()
		d.Target.Epoch = 0
		d.Source = prevJust
		require.False(t, isValidSingleAttestationForBlockIzar(s, signedSingle(t, s, keys[attester], attester, 0, d)))
	})

	t.Run("missing inclusion delay", func(t *testing.T) {
		comm, err := s.GetBeaconCommitee(targetSlot, 0)
		require.NoError(t, err)
		d := validData()
		d.Slot = targetSlot
		require.False(t, isValidSingleAttestationForBlockIzar(s, signedSingle(t, s, keys[comm[0]], uint64(comm[0]), 0, d)))
	})

	t.Run("data index >= 2", func(t *testing.T) {
		d := validData()
		d.CommitteeIndex = 2
		require.False(t, isValidSingleAttestationForBlockIzar(s, signedSingle(t, s, keys[attester], attester, 0, d)))
	})

	t.Run("same slot attestation with data index != 0", func(t *testing.T) {
		s0, keys0 := izarPackingState(t, 64, 2)
		comm0, err := s0.GetBeaconCommitee(0, 0)
		require.NoError(t, err)
		// Slot 0 is always treated as same-slot by IsAttestationSameSlot.
		d := &solid.AttestationData{Slot: 0, CommitteeIndex: 1, Target: solid.Checkpoint{Epoch: 0}}
		require.False(t, isValidSingleAttestationForBlockIzar(s0, signedSingle(t, s0, keys0[comm0[0]], uint64(comm0[0]), 0, d)))
	})

	t.Run("attester not in committee", func(t *testing.T) {
		other := uint64(0)
		for _, candidate := range committee {
			if uint64(candidate) == other {
				other++
			}
		}
		require.False(t, isValidSingleAttestationForBlockIzar(s, signedSingle(t, s, keys[other], other, 0, validData())))
	})

	t.Run("invalid xmss signature", func(t *testing.T) {
		bad := signedSingle(t, s, keys[attester], attester, 0, validData())
		bad.XMSSSignature[0] ^= 0xff
		require.False(t, isValidSingleAttestationForBlockIzar(s, bad))
	})

	t.Run("poisoned single does not drop valid single", func(t *testing.T) {
		poisoned := validData()
		poisoned.Source = prevJust
		bad := signedSingle(t, s, keys[attester], attester, 0, poisoned)
		good := signedSingle(t, s, keys[attester], attester, 0, validData())
		api := &ApiHandler{beaconChainCfg: cfg}
		packed := api.computeBlockAttestationsIzar(s, common.Hash{}, []*solid.SingleAttestation{bad, good}, nil, time.Time{})
		require.Equal(t, 1, packed.Len())
		require.Equal(t, 1, packed.Get(0).XMSSSignatures.Len())
	})
}

func TestComputeBlockAttestationsIzarPriorityAndDedup(t *testing.T) {
	cfg := pqConfig()
	// Advance into epoch 1 slot 12 so slot 12-1=11 (prev slot), 12-4=8 (source-timely),
	// 12-8=4 (rest, prev epoch) are all valid slots.
	const headSlot = uint64(32 + 12)
	s, keys := izarPackingState(t, 128, headSlot)

	prevSlot := headSlot - 1           // tier 0 (prev slot)
	sourceTimelySlot := headSlot - 4   // tier 1 (isqrt(32)=5 >= 4)
	restPrevEpochSlot := uint64(10)    // tier 2 (prev epoch, delay > 5)
	restCurEpochSlot := uint64(32 + 1) // tier 3 (cur epoch, delay 11 > 5)

	makeForSlot := func(slot uint64, blockRoot common.Hash) []*solid.SingleAttestation {
		epoch := slot / cfg.SlotsPerEpoch
		targetRoot, err := state.GetBlockRoot(s, epoch)
		require.NoError(t, err)
		data := &solid.AttestationData{
			Slot:            slot,
			BeaconBlockRoot: blockRoot,
			Target:          solid.Checkpoint{Epoch: epoch, Root: targetRoot},
		}
		comm, err := s.GetBeaconCommitee(slot, 0)
		require.NoError(t, err)
		out := make([]*solid.SingleAttestation, 0, len(comm))
		for _, idx := range comm {
			out = append(out, signedSingle(t, s, keys[idx], uint64(idx), 0, data))
		}
		return out
	}

	rootA := common.Hash{0x01}
	rootB := common.Hash{0x02}
	prevSingles := makeForSlot(prevSlot, rootA)
	timelySingles := makeForSlot(sourceTimelySlot, rootA)
	restPrevSingles := makeForSlot(restPrevEpochSlot, rootA)
	restCurSingles := makeForSlot(restCurEpochSlot, rootA)

	// Mark the first validator in prevSingles as already having all flags so it must be excluded.
	allFlags := cltypes.ParticipationFlags(0)
	for _, f := range []uint8{cfg.TimelySourceFlagIndex, cfg.TimelyTargetFlagIndex, cfg.TimelyHeadFlagIndex} {
		allFlags |= 1 << f
	}
	s.SetEpochParticipationForValidatorIndex(true, int(prevSingles[0].AttesterIndex), allFlags)

	// Within restCurEpochSlot, rootB has 2 attesters while rootA has 1 attester -> rootB must come first.
	restCurRootB := makeForSlot(restCurEpochSlot, rootB)

	input := []*solid.SingleAttestation{
		restCurSingles[0],
		restPrevSingles[0],
		timelySingles[0],
		prevSingles[0], // already flagged -> excluded
		prevSingles[1],
		prevSingles[1], // duplicate -> skipped
		restCurRootB[0],
		restCurRootB[1],
	}

	api := &ApiHandler{beaconChainCfg: cfg}
	packed := api.computeBlockAttestationsIzar(s, common.Hash{}, input, nil, time.Time{})
	require.Equal(t, 5, packed.Len())
	require.Equal(t, prevSlot, packed.Get(0).Data.Slot)
	require.Equal(t, 1, packed.Get(0).XMSSSignatures.Len(), "duplicate and already-flagged must be dropped")
	require.Equal(t, sourceTimelySlot, packed.Get(1).Data.Slot)
	require.Equal(t, restPrevEpochSlot, packed.Get(2).Data.Slot)
	require.Equal(t, restCurEpochSlot, packed.Get(3).Data.Slot)
	require.Equal(t, rootB, packed.Get(3).Data.BeaconBlockRoot, "more attesters within same slot must come first")
	require.Equal(t, restCurEpochSlot, packed.Get(4).Data.Slot)
	require.Equal(t, rootA, packed.Get(4).Data.BeaconBlockRoot)
}

func TestComputeBlockAttestationsIzarBudgetsAndOrbitCap(t *testing.T) {
	cfg := pqConfig()
	cfg.MaxAttestationSignaturesPerBlock = 6
	cfg.MaxOrbitAttestationSignaturesPerBlock = 2
	cfg.MaxAttestationsIzar = 2

	s, keys := izarPackingStateWithConfig(t, cfg, 64, 5)
	// Move first two members of slot 1 committee into Orbit.
	comm1, err := s.GetBeaconCommitee(1, 0)
	require.NoError(t, err)
	require.Len(t, comm1, 2)
	set0, err := state.GetAttestingSet(s, 0)
	require.NoError(t, err)
	core := solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit))
	orbit := solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit))
	for _, idx := range set0.Core.Values() {
		if idx == uint64(comm1[0]) || idx == uint64(comm1[1]) {
			orbit.Append(idx)
		} else {
			core.Append(idx)
		}
	}
	// Also put one member of slot 2 committee into Orbit so we have 3 orbit singles total.
	comm2, err := s.GetBeaconCommitee(2, 0)
	require.NoError(t, err)
	orbit.Append(uint64(comm2[0]))
	filteredCore := solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit))
	for _, idx := range core.Values() {
		if idx != uint64(comm2[0]) {
			filteredCore.Append(idx)
		}
	}
	sets := s.GetAttestingSets()
	sets.Set(0, solid.NewAttestingSet(0, filteredCore, orbit, uint64(orbit.Length())))
	s.SetAttestingSets(sets)

	makeAtt := func(slot uint64, idx uint32) *solid.SingleAttestation {
		return signedSingle(t, s, keys[idx], uint64(idx), 0, &solid.AttestationData{
			Slot:            slot,
			BeaconBlockRoot: common.Hash{byte(slot)},
			Target:          solid.Checkpoint{Epoch: 0},
		})
	}
	comm3, err := s.GetBeaconCommitee(3, 0)
	require.NoError(t, err)
	singles := []*solid.SingleAttestation{
		makeAtt(3, comm3[0]),
		makeAtt(3, comm3[1]),
		makeAtt(2, comm2[0]), // orbit 1
		makeAtt(2, comm2[1]), // core
		makeAtt(1, comm1[0]), // orbit 2, capped by MaxAttestationsIzar = 2
	}

	// Attester slashing consuming 4 signatures reduces attestation signature budget to 2.
	slashing := cltypes.NewAttesterSlashing(clparams.IzarVersion)
	slashing.SetVersionWithConfig(clparams.IzarVersion, cfg)
	slashing.Attestation_1.AttestingIndices.Append(0)
	slashing.Attestation_1.AttestingIndices.Append(1)
	slashing.Attestation_2.AttestingIndices.Append(0)
	slashing.Attestation_2.AttestingIndices.Append(1)
	slashings := solid.NewDynamicListSSZ[*cltypes.AttesterSlashing](int(cfg.MaxAttesterSlashingsIzar))
	slashings.Append(slashing)

	api := &ApiHandler{beaconChainCfg: cfg}
	packed := api.computeBlockAttestationsIzar(s, common.Hash{}, singles, slashings, time.Time{})
	body := cltypes.NewBeaconBody(cfg, clparams.IzarVersion)
	body.AttesterSlashings = slashings
	body.Attestations = packed
	require.True(t, state.HasValidSignatureCounts(cfg, body))
	require.Equal(t, uint64(6), state.GetAttestationSignatureCount(body))
	require.Equal(t, 1, packed.Len())
	require.Equal(t, 2, packed.Get(0).XMSSSignatures.Len())

	// Without slashings: MaxAttestationsIzar = 2 and MaxOrbitAttestationSignaturesPerBlock = 1.
	cfg.MaxAttestationSignaturesPerBlock = 10
	cfg.MaxOrbitAttestationSignaturesPerBlock = 1
	cfg.MaxAttestationsIzar = 2
	packedNoSlash := api.computeBlockAttestationsIzar(s, common.Hash{}, []*solid.SingleAttestation{
		makeAtt(2, comm2[0]), // orbit 1 (included)
		makeAtt(2, comm2[1]), // core (included)
		makeAtt(1, comm1[0]), // orbit 2 (skipped by orbit cap)
		makeAtt(1, comm1[1]), // orbit 3 (skipped by orbit cap)
		makeAtt(3, comm3[0]), // core (included as 2nd group)
	}, nil, time.Time{})
	bodyNoSlash := cltypes.NewBeaconBody(cfg, clparams.IzarVersion)
	bodyNoSlash.Attestations = packedNoSlash
	require.True(t, state.HasValidSignatureCounts(cfg, bodyNoSlash))
	orbitCount, err := state.GetOrbitAttestationSignatureCount(s, bodyNoSlash)
	require.NoError(t, err)
	require.LessOrEqual(t, orbitCount, cfg.MaxOrbitAttestationSignaturesPerBlock)
	require.Equal(t, uint64(1), orbitCount)
	require.Equal(t, 2, packedNoSlash.Len())
}

func rawUint64Values(list *solid.RawUint64List) []uint64 {
	out := make([]uint64, list.Length())
	for i := range list.Length() {
		out[i] = list.Get(i)
	}
	return out
}

func TestPackAttesterSlashingsIzarChunksAndCaps(t *testing.T) {
	cfg := pqConfig()
	cfg.MaxAttesterSlashingSignaturesPerBlock = 4 // max 2 indices per slashing
	cfg.MaxAttesterSlashingsIzar = 2
	s, keys := izarPackingStateWithConfig(t, cfg, 8, 2)

	slashing := cltypes.NewAttesterSlashing(clparams.IzarVersion)
	slashing.SetVersionWithConfig(clparams.IzarVersion, cfg)
	// Shared: 0, 1, 2 (5 is only in att1, 6 is only in att2).
	for _, idx := range []uint64{0, 1, 2, 5} {
		slashing.Attestation_1.AttestingIndices.Append(idx)
		var sig solid.XMSSSignature
		copy(sig[:], signXMSS(t, keys[idx], [32]byte{byte(idx + 1)}))
		slashing.Attestation_1.XMSSSignatures.Append(&sig)
	}
	for _, idx := range []uint64{0, 1, 2, 6} {
		slashing.Attestation_2.AttestingIndices.Append(idx)
		var sig solid.XMSSSignature
		copy(sig[:], signXMSS(t, keys[idx], [32]byte{byte(idx + 11)}))
		slashing.Attestation_2.XMSSSignatures.Append(&sig)
	}

	packed, slashed := packAttesterSlashingsIzar(s, 0, []*cltypes.AttesterSlashing{slashing}, cfg.MaxAttesterSlashingsIzar)
	require.Equal(t, 1, packed.Len(), "budget of 4 signatures fits 2 shared indices in one slashing")
	require.Equal(t, []uint64{0, 1}, rawUint64Values(packed.Get(0).Attestation_1.AttestingIndices))
	require.Equal(t, []uint64{0, 1}, rawUint64Values(packed.Get(0).Attestation_2.AttestingIndices))
	require.Equal(t, []uint64{0, 1}, slashed)
	require.Equal(t, 2, packed.Get(0).Attestation_1.XMSSSignatures.Len())
	require.Equal(t, 2, packed.Get(0).Attestation_2.XMSSSignatures.Len())
}

func TestPackAttesterSlashingsIzarMultiSlashingAndNilData(t *testing.T) {
	cfg := pqConfig()
	cfg.MaxAttesterSlashingSignaturesPerBlock = 8 // max 4 shared indices across block
	cfg.MaxAttesterSlashingsIzar = 2
	s, keys := izarPackingStateWithConfig(t, cfg, 8, 2)

	makeSlashing := func(indices1, indices2 []uint64, seed1, seed2 byte) *cltypes.AttesterSlashing {
		sl := cltypes.NewAttesterSlashing(clparams.IzarVersion)
		sl.SetVersionWithConfig(clparams.IzarVersion, cfg)
		for _, idx := range indices1 {
			sl.Attestation_1.AttestingIndices.Append(idx)
			var sig solid.XMSSSignature
			copy(sig[:], signXMSS(t, keys[idx], [32]byte{seed1, byte(idx + 1)}))
			sl.Attestation_1.XMSSSignatures.Append(&sig)
		}
		for _, idx := range indices2 {
			sl.Attestation_2.AttestingIndices.Append(idx)
			var sig solid.XMSSSignature
			copy(sig[:], signXMSS(t, keys[idx], [32]byte{seed2, byte(idx + 1)}))
			sl.Attestation_2.XMSSSignatures.Append(&sig)
		}
		return sl
	}

	nilData := makeSlashing([]uint64{7}, []uint64{7}, 0x01, 0x02)
	nilData.Attestation_1.Data = nil
	first := makeSlashing([]uint64{0, 1}, []uint64{0, 1}, 0x10, 0x11)
	// Index 1 is already slashed by first; 2, 3, 4 remain, capped to 2 pairs by remaining budget of 4 signatures.
	second := makeSlashing([]uint64{1, 2, 3, 4}, []uint64{1, 2, 3, 4}, 0x20, 0x21)

	packed, slashed := packAttesterSlashingsIzar(s, 0, []*cltypes.AttesterSlashing{nilData, first, second}, cfg.MaxAttesterSlashingsIzar)
	require.Equal(t, 2, packed.Len())
	require.Equal(t, []uint64{0, 1}, rawUint64Values(packed.Get(0).Attestation_1.AttestingIndices))
	require.Equal(t, []uint64{2, 3}, rawUint64Values(packed.Get(1).Attestation_1.AttestingIndices))
	require.Equal(t, []uint64{0, 1, 2, 3}, slashed)
}

func TestValidateSingleAttestationForBlockIzarBounds(t *testing.T) {
	cfg := pqConfig()
	s, keys := izarPackingStateWithConfig(t, cfg, 4, 0)
	single := signedSingle(t, s, keys[0], 0, 0, &solid.AttestationData{
		Slot:   0,
		Target: solid.Checkpoint{Epoch: 0},
	})
	// s.Slot() < cfg.MinAttestationInclusionDelay must reject without uint64 underflow.
	_, ok := validateSingleAttestationForBlockIzarNoSig(s, single)
	require.False(t, ok)

	s2, keys2 := izarPackingStateWithConfig(t, cfg, 4, 2)
	outOfRange := signedSingle(t, s2, keys2[0], uint64(s2.ValidatorLength()), 0, &solid.AttestationData{
		Slot:   0,
		Target: solid.Checkpoint{Epoch: 0},
	})
	_, ok = validateSingleAttestationForBlockIzarNoSig(s2, outOfRange)
	require.False(t, ok)
}

type orbitProposalRecorder struct {
	mu      sync.Mutex
	records []map[string]any
}

func (r *orbitProposalRecorder) Export(_ context.Context, records []sdklog.Record) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := range records {
		if records[i].EventName() != "eth.orbit.proposal_attempt" {
			continue
		}
		m := map[string]any{}
		records[i].WalkAttributes(func(kv attribute.KeyValue) bool {
			m[string(kv.Key)] = attrToAny(kv.Value)
			return true
		})
		r.records = append(r.records, m)
	}
	return nil
}

func attrToAny(v attribute.Value) any {
	switch v.Type() {
	case attribute.MAP:
		m := map[string]any{}
		for _, kv := range v.AsMap() {
			m[string(kv.Key)] = attrToAny(kv.Value)
		}
		return m
	case attribute.INT64:
		return v.AsInt64()
	default:
		return v.AsString()
	}
}

func (*orbitProposalRecorder) Shutdown(context.Context) error   { return nil }
func (*orbitProposalRecorder) ForceFlush(context.Context) error { return nil }

type failSlotSecondCommitteeState struct {
	*state.CachingBeaconState
	failSlot uint64
	calls    map[uint64]int
}

func (f *failSlotSecondCommitteeState) GetBeaconCommitee(slot, committeeIndex uint64) ([]uint32, error) {
	if slot == f.failSlot {
		f.calls[slot]++
		if f.calls[slot] > 1 {
			return nil, errors.New("committee lookup failed")
		}
	}
	return f.CachingBeaconState.GetBeaconCommitee(slot, committeeIndex)
}

func TestComputeBlockAttestationsIzarTelemetry(t *testing.T) {
	for _, name := range []string{"PROTOCOL", "ENDPOINT", "CERTIFICATE", "CLIENT_CERTIFICATE", "CLIENT_KEY"} {
		t.Setenv("OTEL_EXPORTER_OTLP_LOGS_"+name, "")
		t.Setenv("OTEL_EXPORTER_OTLP_"+name, "")
	}
	t.Setenv("OTEL_RESOURCE_ATTRIBUTES", "eth.node.id=node-orbit-test")
	recorder := &orbitProposalRecorder{}
	em, err := telemetry.New(context.Background(), telemetry.Config{Events: telemetry.FamilyOrbit, Exporter: recorder})
	require.NoError(t, err)
	t.Cleanup(func() { _ = em.Shutdown(context.Background()) })

	cfg := pqConfig()
	cfg.MaxAttestationSignaturesPerBlock = 4
	cfg.MaxOrbitAttestationSignaturesPerBlock = 2
	cfg.MaxAttestationsIzar = 4
	orbit := telemetry.NewOrbit(em, telemetry.OrbitContext{
		Chain:        telemetry.Chain{SlotDuration: 12 * time.Second},
		BeaconConfig: cfg,
	})
	api := &ApiHandler{beaconChainCfg: cfg, orbitTelemetry: orbit}

	s, keys := izarPackingStateWithConfig(t, cfg, 64, 5)
	grandparentRoot := common.Hash{0x11}
	parentRoot := common.Hash{0x22}
	s.SetLatestBlockHeader(&cltypes.BeaconBlockHeader{Slot: 4, ParentRoot: grandparentRoot})

	// 1. Slashing-full early return uses passed parentRoot, selectionCut, and eligible.scope == "not_reached".
	slashing := cltypes.NewAttesterSlashing(clparams.IzarVersion)
	slashing.SetVersionWithConfig(clparams.IzarVersion, cfg)
	for i := range uint64(2) {
		slashing.Attestation_1.AttestingIndices.Append(i)
		slashing.Attestation_2.AttestingIndices.Append(i)
	}
	slashings := solid.NewDynamicListSSZ[*cltypes.AttesterSlashing](int(cfg.MaxAttesterSlashingsIzar))
	slashings.Append(slashing)

	cut1 := time.Unix(1800000100, 123)
	out := api.computeBlockAttestationsIzar(s, parentRoot, nil, slashings, cut1)
	require.Equal(t, 0, out.Len())

	// 2. Dropped group where computeAttestationFromGroupIzar fails must not be counted in selected.core/orbit.
	comm2, err := s.GetBeaconCommitee(2, 0)
	require.NoError(t, err)
	comm3, err := s.GetBeaconCommitee(3, 0)
	require.NoError(t, err)
	// Put comm2[0] in Orbit so a dropped group also checks orbit accounting.
	set0, err := state.GetAttestingSet(s, 0)
	require.NoError(t, err)
	core := solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit))
	orbitSet := solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit))
	for _, idx := range set0.Core.Values() {
		if idx == uint64(comm2[0]) {
			orbitSet.Append(idx)
		} else {
			core.Append(idx)
		}
	}
	sets := s.GetAttestingSets()
	sets.Set(0, solid.NewAttestingSet(0, core, orbitSet, uint64(orbitSet.Length())))
	s.SetAttestingSets(sets)

	makeAtt := func(slot uint64, idx uint32) *solid.SingleAttestation {
		return signedSingle(t, s, keys[idx], uint64(idx), 0, &solid.AttestationData{
			Slot:            slot,
			BeaconBlockRoot: common.Hash{byte(slot)},
			Target:          solid.Checkpoint{Epoch: 0},
		})
	}
	singles := []*solid.SingleAttestation{
		makeAtt(3, comm3[0]), // core, succeeds
		makeAtt(2, comm2[0]), // orbit, fails during computeAttestationFromGroupIzar
	}
	wrapped := &failSlotSecondCommitteeState{
		CachingBeaconState: s,
		failSlot:           2,
		calls:              map[uint64]int{},
	}
	cut2 := time.Unix(1800000101, 456)
	out2 := api.computeBlockAttestationsIzar(wrapped, parentRoot, singles, nil, cut2)
	require.Equal(t, 1, out2.Len())

	require.NoError(t, em.Flush(context.Background()))
	recorder.mu.Lock()
	recs := append([]map[string]any(nil), recorder.records...)
	recorder.mu.Unlock()
	require.Len(t, recs, 2)

	require.Equal(t, "0x"+common.Bytes2Hex(parentRoot[:]), recs[0]["eth.orbit.parent_root"])
	p0 := recs[0]["eth.orbit.packing"].(map[string]any)
	require.Equal(t, "not_reached", p0["eligible"].(map[string]any)["scope"])
	require.Equal(t, "1800000100000000123", p0["selection_cut"].(map[string]any)["unix_ns"])

	require.Equal(t, "0x"+common.Bytes2Hex(parentRoot[:]), recs[1]["eth.orbit.parent_root"])
	p1 := recs[1]["eth.orbit.packing"].(map[string]any)
	require.Equal(t, "1800000101000000456", p1["selection_cut"].(map[string]any)["unix_ns"])
	require.Equal(t, int64(1), p1["eligible"].(map[string]any)["core"])
	require.Equal(t, int64(1), p1["eligible"].(map[string]any)["orbit"])
	require.Equal(t, int64(1), p1["selected"].(map[string]any)["core"])
	require.Equal(t, int64(0), p1["selected"].(map[string]any)["orbit"])
}
