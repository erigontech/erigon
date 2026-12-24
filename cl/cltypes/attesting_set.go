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
	"errors"

	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/merkle_tree"
	ssz2 "github.com/erigontech/erigon/cl/ssz"
	"github.com/erigontech/erigon/common/clonable"
)

const (
	attestingSetEpochs = 3
	attestingSetLimit  = 1 << 14
)

type AttestingSet struct {
	Epoch               uint64               `json:"epoch,string"`
	Core                *solid.RawUint64List `json:"core"`
	Orbit               *solid.RawUint64List `json:"orbit"`
	OrbitCandidateCount uint64               `json:"orbit_candidate_count,string"`
}

func NewAttestingSet() *AttestingSet {
	return &AttestingSet{
		Core:  solid.NewRawUint64List(attestingSetLimit, nil),
		Orbit: solid.NewRawUint64List(attestingSetLimit, nil),
	}
}

func NewAttestingSets() *solid.VectorSSZ[*AttestingSet] {
	return solid.NewVectorSSZ[*AttestingSet](attestingSetEpochs)
}

func (a *AttestingSet) UnmarshalJSON(data []byte) error {
	type plain AttestingSet
	decoded := NewAttestingSet()
	if err := json.Unmarshal(data, (*plain)(decoded)); err != nil {
		return err
	}
	if decoded.Core == nil || decoded.Orbit == nil {
		return errors.New("attesting set requires core and orbit")
	}
	*a = *decoded
	return nil
}

func (*AttestingSet) Static() bool { return false }

func (*AttestingSet) Clone() clonable.Clonable { return NewAttestingSet() }

func (a *AttestingSet) EncodingSizeSSZ() int {
	return 24 + a.Core.EncodingSizeSSZ() + a.Orbit.EncodingSizeSSZ()
}

func (a *AttestingSet) EncodeSSZ(buf []byte) ([]byte, error) {
	return ssz2.MarshalSSZ(buf, &a.Epoch, a.Core, a.Orbit, &a.OrbitCandidateCount)
}

func (a *AttestingSet) DecodeSSZ(buf []byte, version int) error {
	*a = *NewAttestingSet()
	return ssz2.UnmarshalSSZStrict(buf, version, &a.Epoch, a.Core, a.Orbit, &a.OrbitCandidateCount)
}

func (a *AttestingSet) HashSSZ() ([32]byte, error) {
	core, err := a.Core.HashSSZProgressive()
	if err != nil {
		return [32]byte{}, err
	}
	orbit, err := a.Orbit.HashSSZProgressive()
	if err != nil {
		return [32]byte{}, err
	}
	return merkle_tree.HashTreeRoot(&a.Epoch, core[:], orbit[:], &a.OrbitCandidateCount)
}
