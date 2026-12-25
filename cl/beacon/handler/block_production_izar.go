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
	"bytes"
	"cmp"
	"slices"
	"time"

	"github.com/erigontech/erigon/cl/abstract"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/crypto/pq"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/telemetry"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
	log "github.com/erigontech/erigon/common/log/v3"
)

func validateSingleAttestationForBlockIzarNoSig(s abstract.BeaconState, single *solid.SingleAttestation) (pq.XMSSVerifyItem, bool) {
	if s == nil || single == nil || single.Data == nil {
		return pq.XMSSVerifyItem{}, false
	}
	cfg := s.BeaconConfig()
	data := single.Data
	prevEpoch := state.PreviousEpoch(s)
	curEpoch := state.Epoch(s)
	if data.Target.Epoch < prevEpoch || data.Target.Epoch > curEpoch {
		return pq.XMSSVerifyItem{}, false
	}
	if data.Target.Epoch != data.Slot/cfg.SlotsPerEpoch {
		return pq.XMSSVerifyItem{}, false
	}
	if s.Slot() < cfg.MinAttestationInclusionDelay || data.Slot > s.Slot()-cfg.MinAttestationInclusionDelay {
		return pq.XMSSVerifyItem{}, false
	}
	if data.CommitteeIndex >= 2 {
		return pq.XMSSVerifyItem{}, false
	}
	sameSlot, err := state.IsAttestationSameSlot(s, data)
	if err != nil || (sameSlot && data.CommitteeIndex != 0) {
		return pq.XMSSVerifyItem{}, false
	}
	if data.Target.Epoch == curEpoch {
		if !data.Source.Equal(s.CurrentJustifiedCheckpoint()) {
			return pq.XMSSVerifyItem{}, false
		}
	} else if !data.Source.Equal(s.PreviousJustifiedCheckpoint()) {
		return pq.XMSSVerifyItem{}, false
	}
	if single.CommitteeIndex >= s.CommitteeCount(data.Target.Epoch) {
		return pq.XMSSVerifyItem{}, false
	}
	if single.AttesterIndex >= uint64(s.ValidatorLength()) || len(single.XMSSSignature) != clparams.XMSSSignatureSize {
		return pq.XMSSVerifyItem{}, false
	}
	committee, err := s.GetBeaconCommitee(data.Slot, single.CommitteeIndex)
	if err != nil || !slices.Contains(committee, uint32(single.AttesterIndex)) {
		return pq.XMSSVerifyItem{}, false
	}
	domain, err := s.GetDomain(cfg.DomainBeaconAttester, data.Target.Epoch)
	if err != nil {
		return pq.XMSSVerifyItem{}, false
	}
	signingRoot, err := fork.ComputeSigningRoot(data, domain)
	if err != nil {
		return pq.XMSSVerifyItem{}, false
	}
	val, err := s.ValidatorForValidatorIndex(int(single.AttesterIndex))
	if err != nil {
		return pq.XMSSVerifyItem{}, false
	}
	return pq.XMSSVerifyItem{
		PublicKey: val.XMSSPublicKey(),
		Message:   pq.SigningMessage(signingRoot),
		Signature: single.XMSSSignature,
	}, true
}

func isValidSingleAttestationForBlockIzar(s abstract.BeaconState, single *solid.SingleAttestation) bool {
	item, ok := validateSingleAttestationForBlockIzarNoSig(s, single)
	if !ok {
		return false
	}
	return pq.XMSSVerifyCached(item.PublicKey, item.Message, item.Signature) == nil
}

func verifySingleAttestationItems(items []pq.XMSSVerifyItem) []bool {
	valid := make([]bool, len(items))
	if len(items) == 0 {
		return valid
	}
	if err := pq.VerifyBatch(items); err == nil {
		for i := range valid {
			valid[i] = true
		}
		return valid
	}
	for i := range items {
		valid[i] = pq.XMSSVerifyCached(items[i].PublicKey, items[i].Message, items[i].Signature) == nil
	}
	return valid
}

type izarSingleCandidate struct {
	single   *solid.SingleAttestation
	dataRoot common.Hash
	tier     uint8
}

func izarPriorityTier(s abstract.BeaconState, data *solid.AttestationData, prevEpoch uint64) uint8 {
	cfg := s.BeaconConfig()
	if data.Slot+1 == s.Slot() {
		return 0
	}
	if s.Slot()-data.Slot <= utils.IntegerSquareRoot(cfg.SlotsPerEpoch) {
		return 1
	}
	if data.Target.Epoch == prevEpoch {
		return 2
	}
	return 3
}

func orderSingleAttestationsForBlockIzar(s abstract.BeaconState, singles []*solid.SingleAttestation) []izarSingleCandidate {
	if len(singles) == 0 {
		return nil
	}
	curEpoch := state.Epoch(s)
	prevEpoch := state.PreviousEpoch(s)
	parentSlot := s.LatestBlockHeader().Slot

	flagsByDataRoot := make(map[common.Hash][]uint8)
	type dedupKey struct {
		dataRoot common.Hash
		attester uint64
	}
	seen := make(map[dedupKey]struct{}, len(singles))
	countByDataRoot := make(map[common.Hash]int)
	candidates := make([]izarSingleCandidate, 0, len(singles))

	for _, single := range singles {
		data := single.Data
		dataRoot, err := data.HashSSZ()
		if err != nil {
			continue
		}
		key := dedupKey{dataRoot: dataRoot, attester: single.AttesterIndex}
		if _, dup := seen[key]; dup {
			continue
		}
		flags, ok := flagsByDataRoot[dataRoot]
		if !ok {
			flags, err = s.GetAttestationParticipationFlagIndicies(data, s.Slot()-data.Slot, parentSlot, true)
			if err != nil {
				flags = nil
			}
			flagsByDataRoot[dataRoot] = flags
		}
		existing := s.EpochParticipationForValidatorIndex(data.Target.Epoch == curEpoch, int(single.AttesterIndex))
		earnsNewFlag := false
		for _, flagIdx := range flags {
			if !existing.HasFlag(int(flagIdx)) {
				earnsNewFlag = true
				break
			}
		}
		if !earnsNewFlag {
			continue
		}
		seen[key] = struct{}{}
		countByDataRoot[dataRoot]++
		candidates = append(candidates, izarSingleCandidate{
			single:   single,
			dataRoot: dataRoot,
			tier:     izarPriorityTier(s, data, prevEpoch),
		})
	}

	slices.SortFunc(candidates, func(a, b izarSingleCandidate) int {
		if c := cmp.Compare(a.tier, b.tier); c != 0 {
			return c
		}
		if c := cmp.Compare(b.single.Data.Slot, a.single.Data.Slot); c != 0 {
			return c
		}
		if c := cmp.Compare(countByDataRoot[b.dataRoot], countByDataRoot[a.dataRoot]); c != 0 {
			return c
		}
		if c := bytes.Compare(a.dataRoot[:], b.dataRoot[:]); c != 0 {
			return c
		}
		return cmp.Compare(a.single.AttesterIndex, b.single.AttesterIndex)
	})

	return candidates
}

type izarAttestationGroup struct {
	singles []*solid.SingleAttestation
	core    uint64
	orbit   uint64
}

func groupSingleAttestationsFromVerifiedIzarWithCounts(
	s abstract.BeaconState,
	candidates []izarSingleCandidate,
	signatureBudget uint64,
) (groups []izarAttestationGroup, eligibleCore, eligibleOrbit uint64) {
	cfg := s.BeaconConfig()
	orbitByEpoch := make(map[uint64]map[uint64]struct{}, 2)
	for _, epoch := range []uint64{state.PreviousEpoch(s), state.Epoch(s)} {
		if _, exists := orbitByEpoch[epoch]; exists {
			continue
		}
		set, err := state.GetAttestingSet(s, epoch)
		if err != nil {
			continue
		}
		orbit := make(map[uint64]struct{}, set.Orbit.Length())
		for _, idx := range set.Orbit.Values() {
			orbit[idx] = struct{}{}
		}
		orbitByEpoch[epoch] = orbit
	}

	groupIndex := make(map[common.Hash]int)
	groupAttesters := make([]map[uint64]struct{}, 0)
	var sigCount, selectedOrbit uint64

	for _, candidate := range candidates {
		single := candidate.single
		epoch := single.Data.Slot / cfg.SlotsPerEpoch
		_, isOrbit := orbitByEpoch[epoch][single.AttesterIndex]
		if isOrbit {
			eligibleOrbit++
		} else {
			eligibleCore++
		}
		if sigCount == signatureBudget {
			continue
		}
		if isOrbit && selectedOrbit == cfg.MaxOrbitAttestationSignaturesPerBlock {
			continue
		}
		idx, exists := groupIndex[candidate.dataRoot]
		if !exists {
			if uint64(len(groups)) == cfg.MaxAttestationsIzar {
				continue
			}
			idx = len(groups)
			groupIndex[candidate.dataRoot] = idx
			groups = append(groups, izarAttestationGroup{})
			groupAttesters = append(groupAttesters, make(map[uint64]struct{}))
		}
		if _, seen := groupAttesters[idx][single.AttesterIndex]; seen {
			continue
		}
		groupAttesters[idx][single.AttesterIndex] = struct{}{}
		groups[idx].singles = append(groups[idx].singles, single)
		sigCount++
		if isOrbit {
			selectedOrbit++
			groups[idx].orbit++
		} else {
			groups[idx].core++
		}
	}
	return groups, eligibleCore, eligibleOrbit
}

func computeAttestationFromGroupIzar(s abstract.BeaconState, group []*solid.SingleAttestation) (*solid.Attestation, error) {
	cfg := s.BeaconConfig()
	data := group[0].Data

	attesterSet := make(map[uint64]struct{}, len(group))
	committeeSet := make(map[uint64]struct{})
	for _, single := range group {
		attesterSet[single.AttesterIndex] = struct{}{}
		committeeSet[single.CommitteeIndex] = struct{}{}
	}
	committeeIndices := make([]uint64, 0, len(committeeSet))
	for cIdx := range committeeSet {
		committeeIndices = append(committeeIndices, cIdx)
	}
	slices.Sort(committeeIndices)

	committeeBits := solid.NewBitVector(int(cfg.MaxCommitteesPerSlot))
	bitSlice := solid.NewBitSlice()
	for _, cIdx := range committeeIndices {
		if err := committeeBits.SetBitAt(int(cIdx), true); err != nil {
			return nil, err
		}
		committee, err := s.GetBeaconCommitee(data.Slot, cIdx)
		if err != nil {
			return nil, err
		}
		for _, vIdx := range committee {
			_, present := attesterSet[uint64(vIdx)]
			bitSlice.AppendBit(present)
		}
	}
	bitSlice.AppendBit(true)

	sorted := slices.Clone(group)
	slices.SortFunc(sorted, func(a, b *solid.SingleAttestation) int {
		return cmp.Compare(a.AttesterIndex, b.AttesterIndex)
	})
	sigs := solid.NewXMSSSignatures(len(sorted))
	for _, single := range sorted {
		var sig solid.XMSSSignature
		copy(sig[:], single.XMSSSignature)
		sigs.Append(&sig)
	}

	att := &solid.Attestation{
		AggregationBits: solid.BitlistFromBytes(bitSlice.Bytes(), int(cfg.MaxCommitteesPerSlot)*int(cfg.MaxValidatorsPerCommittee)),
		Data:            data,
		XMSSSignatures:  sigs,
		CommitteeBits:   committeeBits,
	}
	att.SetVersion(s.Version())
	return att, nil
}

func (a *ApiHandler) emitOrbitProposalAttempt(s abstract.BeaconState, parentRoot common.Hash, packing telemetry.OrbitPacking) {
	if a == nil || a.orbitTelemetry == nil {
		return
	}
	finished := time.Now()
	packing.Finished = finished
	a.orbitTelemetry.ProposalAttempt(telemetry.OrbitProposalAttempt{
		Slot:          s.Slot(),
		ProposerIndex: proposerIndexOrZero(s),
		ClosedAt:      finished,
		Outcome:       "built",
		Reason:        "none",
		ParentRoot:    &parentRoot,
		Packing:       packing,
	})
}

func (a *ApiHandler) computeBlockAttestationsIzar(
	s abstract.BeaconState,
	parentRoot common.Hash,
	singles []*solid.SingleAttestation,
	attesterSlashings *solid.ListSSZ[*cltypes.AttesterSlashing],
	selectionCut time.Time,
) *solid.ListSSZ[*solid.Attestation] {
	var packStart time.Time
	recordOrbit := a != nil && a.orbitTelemetry != nil
	if recordOrbit {
		packStart = time.Now()
		if selectionCut.IsZero() {
			selectionCut = packStart
		}
	}
	cfg := s.BeaconConfig()
	out := solid.NewDynamicListSSZ[*solid.Attestation](int(cfg.MaxAttestationsIzar))
	var slashingSigCount uint64
	if attesterSlashings != nil {
		attesterSlashings.Range(func(_ int, slashing *cltypes.AttesterSlashing, _ int) bool {
			if slashing == nil {
				return true
			}
			if slashing.Attestation_1 != nil && slashing.Attestation_1.AttestingIndices != nil {
				slashingSigCount += uint64(slashing.Attestation_1.AttestingIndices.Length())
			}
			if slashing.Attestation_2 != nil && slashing.Attestation_2.AttestingIndices != nil {
				slashingSigCount += uint64(slashing.Attestation_2.AttestingIndices.Length())
			}
			return true
		})
	}
	if slashingSigCount >= cfg.MaxAttestationSignaturesPerBlock {
		if recordOrbit {
			a.emitOrbitProposalAttempt(s, parentRoot, telemetry.OrbitPacking{
				SelectionCut:    selectionCut,
				Started:         packStart,
				Outcome:         "completed",
				EligibleScope:   "not_reached",
				HasSelected:     true,
				SlashingSigs:    slashingSigCount,
				HasSlashingSigs: true,
				OrdinaryLimit:   0,
				HasLimit:        true,
			})
		}
		return out
	}
	signatureBudget := cfg.MaxAttestationSignaturesPerBlock - slashingSigCount

	valid := make([]*solid.SingleAttestation, 0, len(singles))
	items := make([]pq.XMSSVerifyItem, 0, len(singles))
	for _, single := range singles {
		item, ok := validateSingleAttestationForBlockIzarNoSig(s, single)
		if !ok {
			continue
		}
		valid = append(valid, single)
		items = append(items, item)
	}
	verified := verifySingleAttestationItems(items)
	kept := make([]*solid.SingleAttestation, 0, len(valid))
	for i, single := range valid {
		if verified[i] {
			kept = append(kept, single)
		}
	}

	ordered := orderSingleAttestationsForBlockIzar(s, kept)
	groups, eligibleCore, eligibleOrbit := groupSingleAttestationsFromVerifiedIzarWithCounts(s, ordered, signatureBudget)
	var selectedCore, selectedOrbit uint64
	for _, group := range groups {
		att, err := computeAttestationFromGroupIzar(s, group.singles)
		if err != nil {
			log.Warn("[Block Production] Failed to build Izar attestation from group", "err", err)
			continue
		}
		out.Append(att)
		selectedCore += group.core
		selectedOrbit += group.orbit
	}
	if recordOrbit {
		a.emitOrbitProposalAttempt(s, parentRoot, telemetry.OrbitPacking{
			SelectionCut:    selectionCut,
			Started:         packStart,
			Outcome:         "completed",
			EligibleScope:   "snapshot",
			EligibleCore:    eligibleCore,
			EligibleOrbit:   eligibleOrbit,
			SelectedCore:    selectedCore,
			SelectedOrbit:   selectedOrbit,
			HasSelected:     true,
			SlashingSigs:    slashingSigCount,
			HasSlashingSigs: true,
			OrdinaryLimit:   signatureBudget,
			HasLimit:        true,
		})
	}
	return out
}

func proposerIndexOrZero(s abstract.BeaconState) uint64 {
	idx, err := s.GetBeaconProposerIndex()
	if err != nil {
		return 0
	}
	return idx
}

type slashingSigPair struct {
	validatorIndex uint64
	sig1           solid.XMSSSignature
	sig2           solid.XMSSSignature
}

func packAttesterSlashingsIzar(
	s *state.CachingBeaconState,
	targetEpoch uint64,
	candidates []*cltypes.AttesterSlashing,
	maxSlashings uint64,
) (*solid.ListSSZ[*cltypes.AttesterSlashing], []uint64) {
	cfg := s.BeaconConfig()
	maxTotalSigs := cfg.MaxAttesterSlashingSignaturesPerBlock
	maxPerSlashing := int(maxTotalSigs / 2)
	out := solid.NewDynamicListSSZ[*cltypes.AttesterSlashing](int(maxSlashings))
	if maxSlashings == 0 || maxPerSlashing == 0 {
		return out, nil
	}

	slashedSet := make(map[uint64]struct{})
	var slashedSlice []uint64
	var totalSigs uint64
	validatorSet := s.ValidatorSet()

	for _, slashing := range candidates {
		if out.Len() >= int(maxSlashings) || maxTotalSigs-totalSigs < 2 {
			break
		}
		if slashing == nil || slashing.Attestation_1 == nil || slashing.Attestation_2 == nil {
			continue
		}
		a1, a2 := slashing.Attestation_1, slashing.Attestation_2
		if a1.Data == nil || a2.Data == nil {
			continue
		}
		if a1.Version() < clparams.IzarVersion || a2.Version() < clparams.IzarVersion {
			continue
		}
		if a1.AttestingIndices == nil || a2.AttestingIndices == nil || a1.XMSSSignatures == nil || a2.XMSSSignatures == nil {
			continue
		}
		if a1.XMSSSignatures.Len() != a1.AttestingIndices.Length() || a2.XMSSSignatures.Len() != a2.AttestingIndices.Length() {
			continue
		}

		pos1 := make(map[uint64]int, a1.AttestingIndices.Length())
		for i := range a1.AttestingIndices.Length() {
			pos1[a1.AttestingIndices.Get(i)] = i
		}
		seen := make(map[uint64]struct{})
		var pairs []slashingSigPair
		for i2 := range a2.AttestingIndices.Length() {
			idx := a2.AttestingIndices.Get(i2)
			if _, dup := seen[idx]; dup {
				continue
			}
			i1, shared := pos1[idx]
			if !shared {
				continue
			}
			if _, alreadySlashed := slashedSet[idx]; alreadySlashed {
				continue
			}
			if int(idx) >= validatorSet.Length() || !validatorSet.Get(int(idx)).IsSlashable(targetEpoch) {
				continue
			}
			seen[idx] = struct{}{}
			pairs = append(pairs, slashingSigPair{
				validatorIndex: idx,
				sig1:           a1.XMSSSignatures.Get(i1),
				sig2:           a2.XMSSSignatures.Get(i2),
			})
		}
		if len(pairs) == 0 {
			continue
		}
		slices.SortFunc(pairs, func(a, b slashingSigPair) int {
			return cmp.Compare(a.validatorIndex, b.validatorIndex)
		})

		for len(pairs) > 0 && out.Len() < int(maxSlashings) {
			fit := int((maxTotalSigs - totalSigs) / 2)
			chunkLen := min(len(pairs), maxPerSlashing, fit)
			if chunkLen == 0 {
				break
			}
			chunk := cltypes.NewAttesterSlashing(clparams.IzarVersion)
			chunk.SetVersionWithConfig(clparams.IzarVersion, cfg)
			chunk.Attestation_1.Data = a1.Data
			chunk.Attestation_2.Data = a2.Data
			for i := range chunkLen {
				p := pairs[i]
				chunk.Attestation_1.AttestingIndices.Append(p.validatorIndex)
				chunk.Attestation_1.XMSSSignatures.Append(&p.sig1)
				chunk.Attestation_2.AttestingIndices.Append(p.validatorIndex)
				chunk.Attestation_2.XMSSSignatures.Append(&p.sig2)
				slashedSet[p.validatorIndex] = struct{}{}
				slashedSlice = append(slashedSlice, p.validatorIndex)
			}
			totalSigs += uint64(2 * chunkLen)
			out.Append(chunk)
			pairs = pairs[chunkLen:]
		}
	}
	return out, slashedSlice
}
