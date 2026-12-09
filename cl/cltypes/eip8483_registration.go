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
	"fmt"

	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/merkle_tree"
	ssz2 "github.com/erigontech/erigon/cl/ssz"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/clonable"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/ssz"
)

var (
	_ ssz.HashableSSZ     = (*ValidatorPQRegistrationRequest)(nil)
	_ ssz.HashableSSZ     = (*ValidatorPQRegistration)(nil)
	_ ssz.HashableSSZ     = (*BuilderPQRegistrationRequest)(nil)
	_ ssz.HashableSSZ     = (*BuilderPQRegistration)(nil)
	_ ssz2.SizedObjectSSZ = (*ValidatorPQRegistrationRequest)(nil)
	_ ssz2.SizedObjectSSZ = (*ValidatorPQRegistration)(nil)
	_ ssz2.SizedObjectSSZ = (*BuilderPQRegistrationRequest)(nil)
	_ ssz2.SizedObjectSSZ = (*BuilderPQRegistration)(nil)
)

const (
	SizeValidatorPQRegistrationRequest = length.Addr + length.Bytes48 + length.Bytes64
	SizeValidatorPQRegistration        = 8 + length.Bytes64
	SizeBuilderPQRegistrationRequest   = length.Addr + length.Bytes48 + length.Hash
	SizeBuilderPQRegistration          = length.Bytes48 + length.Hash
)

type (
	ValidatorPQRegistrationRequests = solid.ListSSZ[*ValidatorPQRegistrationRequest]
	ValidatorPQRegistrations        = solid.ListSSZ[*ValidatorPQRegistration]
	BuilderPQRegistrationRequests   = solid.ListSSZ[*BuilderPQRegistrationRequest]
	BuilderPQRegistrations          = solid.ListSSZ[*BuilderPQRegistration]
)

func NewValidatorPQRegistrationRequests(decodeLimit int) *ValidatorPQRegistrationRequests {
	return solid.NewStaticProgressiveListSSZWithDecodeLimit[*ValidatorPQRegistrationRequest](decodeLimit, SizeValidatorPQRegistrationRequest)
}

func NewValidatorPQRegistrations(decodeLimit int) *ValidatorPQRegistrations {
	return solid.NewStaticProgressiveListSSZWithDecodeLimit[*ValidatorPQRegistration](decodeLimit, SizeValidatorPQRegistration)
}

func NewBuilderPQRegistrationRequests(decodeLimit int) *BuilderPQRegistrationRequests {
	return solid.NewStaticProgressiveListSSZWithDecodeLimit[*BuilderPQRegistrationRequest](decodeLimit, SizeBuilderPQRegistrationRequest)
}

func NewBuilderPQRegistrations(decodeLimit int) *BuilderPQRegistrations {
	return solid.NewStaticProgressiveListSSZWithDecodeLimit[*BuilderPQRegistration](decodeLimit, SizeBuilderPQRegistration)
}

type ValidatorPQRegistrationRequest struct {
	SourceAddress   common.Address `json:"source_address"`
	ValidatorPubkey common.Bytes48 `json:"validator_pubkey"`
	PQData          common.Bytes64 `json:"pq_data"`
}

func (r *ValidatorPQRegistrationRequest) Clone() clonable.Clonable {
	return &ValidatorPQRegistrationRequest{}
}
func (r *ValidatorPQRegistrationRequest) EncodingSizeSSZ() int {
	return SizeValidatorPQRegistrationRequest
}
func (*ValidatorPQRegistrationRequest) Static() bool { return true }
func (r *ValidatorPQRegistrationRequest) EncodeSSZ(dst []byte) ([]byte, error) {
	return ssz2.MarshalSSZ(dst, r.SourceAddress[:], r.ValidatorPubkey[:], r.PQData[:])
}

func (r *ValidatorPQRegistrationRequest) DecodeSSZ(buf []byte, version int) error {
	if len(buf) != r.EncodingSizeSSZ() {
		return fmt.Errorf("invalid ValidatorPQRegistrationRequest size: got %d, want %d", len(buf), r.EncodingSizeSSZ())
	}
	return ssz2.UnmarshalSSZ(buf, version, r.SourceAddress[:], r.ValidatorPubkey[:], r.PQData[:])
}

func (r *ValidatorPQRegistrationRequest) HashSSZ() ([32]byte, error) {
	return merkle_tree.HashTreeRoot(r.SourceAddress[:], r.ValidatorPubkey[:], r.PQData[:])
}

type ValidatorPQRegistration struct {
	ValidatorIndex uint64         `json:"validator_index,string"`
	PQData         common.Bytes64 `json:"pq_data"`
}

func (r *ValidatorPQRegistration) Clone() clonable.Clonable { return &ValidatorPQRegistration{} }
func (r *ValidatorPQRegistration) EncodingSizeSSZ() int     { return SizeValidatorPQRegistration }
func (*ValidatorPQRegistration) Static() bool               { return true }
func (r *ValidatorPQRegistration) EncodeSSZ(dst []byte) ([]byte, error) {
	return ssz2.MarshalSSZ(dst, r.ValidatorIndex, r.PQData[:])
}

func (r *ValidatorPQRegistration) DecodeSSZ(buf []byte, version int) error {
	if len(buf) != r.EncodingSizeSSZ() {
		return fmt.Errorf("invalid ValidatorPQRegistration size: got %d, want %d", len(buf), r.EncodingSizeSSZ())
	}
	return ssz2.UnmarshalSSZ(buf, version, &r.ValidatorIndex, r.PQData[:])
}

func (r *ValidatorPQRegistration) HashSSZ() ([32]byte, error) {
	return merkle_tree.HashTreeRoot(r.ValidatorIndex, r.PQData[:])
}

type BuilderPQRegistrationRequest struct {
	SourceAddress common.Address `json:"source_address"`
	BuilderPubkey common.Bytes48 `json:"builder_pubkey"`
	PQData        common.Hash    `json:"pq_data"`
}

func (r *BuilderPQRegistrationRequest) Clone() clonable.Clonable {
	return &BuilderPQRegistrationRequest{}
}
func (r *BuilderPQRegistrationRequest) EncodingSizeSSZ() int { return SizeBuilderPQRegistrationRequest }
func (*BuilderPQRegistrationRequest) Static() bool           { return true }
func (r *BuilderPQRegistrationRequest) EncodeSSZ(dst []byte) ([]byte, error) {
	return ssz2.MarshalSSZ(dst, r.SourceAddress[:], r.BuilderPubkey[:], r.PQData[:])
}

func (r *BuilderPQRegistrationRequest) DecodeSSZ(buf []byte, version int) error {
	if len(buf) != r.EncodingSizeSSZ() {
		return fmt.Errorf("invalid BuilderPQRegistrationRequest size: got %d, want %d", len(buf), r.EncodingSizeSSZ())
	}
	return ssz2.UnmarshalSSZ(buf, version, r.SourceAddress[:], r.BuilderPubkey[:], r.PQData[:])
}

func (r *BuilderPQRegistrationRequest) HashSSZ() ([32]byte, error) {
	return merkle_tree.HashTreeRoot(r.SourceAddress[:], r.BuilderPubkey[:], r.PQData[:])
}

type BuilderPQRegistration struct {
	BuilderPubkey common.Bytes48 `json:"builder_pubkey"`
	PQData        common.Hash    `json:"pq_data"`
}

func (r *BuilderPQRegistration) Clone() clonable.Clonable { return &BuilderPQRegistration{} }
func (r *BuilderPQRegistration) EncodingSizeSSZ() int     { return SizeBuilderPQRegistration }
func (*BuilderPQRegistration) Static() bool               { return true }
func (r *BuilderPQRegistration) EncodeSSZ(dst []byte) ([]byte, error) {
	return ssz2.MarshalSSZ(dst, r.BuilderPubkey[:], r.PQData[:])
}

func (r *BuilderPQRegistration) DecodeSSZ(buf []byte, version int) error {
	if len(buf) != r.EncodingSizeSSZ() {
		return fmt.Errorf("invalid BuilderPQRegistration size: got %d, want %d", len(buf), r.EncodingSizeSSZ())
	}
	return ssz2.UnmarshalSSZ(buf, version, r.BuilderPubkey[:], r.PQData[:])
}

func (r *BuilderPQRegistration) HashSSZ() ([32]byte, error) {
	return merkle_tree.HashTreeRoot(r.BuilderPubkey[:], r.PQData[:])
}
