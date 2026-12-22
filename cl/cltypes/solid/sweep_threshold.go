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

const SizeSetSweepThresholdRequest = length.Addr + length.Bytes40 + 8

type SetSweepThresholdRequest struct {
	SourceAddress common.Address `json:"source_address"`
	PubKey        common.Bytes40 `json:"validator_pubkey"`
	Threshold     uint64         `json:"threshold,string"`
}

func (r *SetSweepThresholdRequest) EncodingSizeSSZ() int { return SizeSetSweepThresholdRequest }

func (r *SetSweepThresholdRequest) EncodeSSZ(buf []byte) ([]byte, error) {
	return ssz2.MarshalSSZ(buf, r.SourceAddress[:], r.PubKey[:], &r.Threshold)
}

func (r *SetSweepThresholdRequest) DecodeSSZ(buf []byte, version int) error {
	return ssz2.UnmarshalSSZ(buf, version, r.SourceAddress[:], r.PubKey[:], &r.Threshold)
}

func (r *SetSweepThresholdRequest) HashSSZ() ([32]byte, error) {
	return merkle_tree.HashTreeRoot(r.SourceAddress[:], r.PubKey[:], &r.Threshold)
}

func (r *SetSweepThresholdRequest) Clone() clonable.Clonable {
	return &SetSweepThresholdRequest{}
}

func (r *SetSweepThresholdRequest) Static() bool { return true }
