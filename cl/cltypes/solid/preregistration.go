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

package solid

import (
	"github.com/erigontech/erigon/cl/merkle_tree"
	ssz2 "github.com/erigontech/erigon/cl/ssz"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/clonable"
	"github.com/erigontech/erigon/common/length"
)

const (
	SizeVoluntaryExitRequest = length.Bytes40
)

type VoluntaryExitRequest struct {
	PubKey common.Bytes40 `json:"pubkey"`
}

func (r *VoluntaryExitRequest) EncodingSizeSSZ() int { return SizeVoluntaryExitRequest }

func (r *VoluntaryExitRequest) EncodeSSZ(buf []byte) ([]byte, error) {
	return append(buf, r.PubKey[:]...), nil
}

func (r *VoluntaryExitRequest) DecodeSSZ(buf []byte, version int) error {
	return ssz2.UnmarshalSSZ(buf, version, r.PubKey[:])
}

func (r *VoluntaryExitRequest) HashSSZ() ([32]byte, error) {
	return merkle_tree.HashTreeRoot(r.PubKey[:])
}

func (r *VoluntaryExitRequest) Clone() clonable.Clonable {
	return &VoluntaryExitRequest{}
}

func (r *VoluntaryExitRequest) Static() bool { return true }
