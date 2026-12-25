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

package state

import (
	"github.com/erigontech/erigon/cl/abstract"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
)

func GetAttesterSlashingSignatureCount(body cltypes.GenericBeaconBody) uint64 {
	var count uint64
	body.GetAttesterSlashings().Range(func(_ int, slashing *cltypes.AttesterSlashing, _ int) bool {
		if slashing == nil {
			return true
		}
		if slashing.Attestation_1 != nil && slashing.Attestation_1.AttestingIndices != nil {
			count += uint64(slashing.Attestation_1.AttestingIndices.Length())
		}
		if slashing.Attestation_2 != nil && slashing.Attestation_2.AttestingIndices != nil {
			count += uint64(slashing.Attestation_2.AttestingIndices.Length())
		}
		return true
	})
	return count
}

func GetAttestationSignatureCount(body cltypes.GenericBeaconBody) uint64 {
	count := GetAttesterSlashingSignatureCount(body)
	body.GetAttestations().Range(func(_ int, att *solid.Attestation, _ int) bool {
		if att != nil && att.AggregationBits != nil {
			count += uint64(att.AggregationBits.SetBitCount())
		}
		return true
	})
	return count
}

func GetOrbitAttestationSignatureCount(s abstract.BeaconState, body cltypes.GenericBeaconBody) (uint64, error) {
	var count uint64
	orbitByEpoch := make(map[uint64]map[uint64]struct{}, 2)
	err := solid.RangeErr(body.GetAttestations(), func(_ int, att *solid.Attestation, _ int) error {
		epoch := att.Data.Target.Epoch
		orbit, ok := orbitByEpoch[epoch]
		if !ok {
			set, err := GetAttestingSet(s, epoch)
			if err != nil {
				return err
			}
			orbit = make(map[uint64]struct{}, set.Orbit.Length())
			for _, idx := range set.Orbit.Values() {
				orbit[idx] = struct{}{}
			}
			orbitByEpoch[epoch] = orbit
		}
		indices, err := s.GetAttestingIndicies(att, true)
		if err != nil {
			return err
		}
		for _, idx := range indices {
			if _, inOrbit := orbit[idx]; inOrbit {
				count++
			}
		}
		return nil
	})
	return count, err
}

func HasValidSignatureCounts(cfg *clparams.BeaconChainConfig, body cltypes.GenericBeaconBody) bool {
	return GetAttestationSignatureCount(body) <= cfg.MaxAttestationSignaturesPerBlock &&
		GetAttesterSlashingSignatureCount(body) <= cfg.MaxAttesterSlashingSignaturesPerBlock
}
