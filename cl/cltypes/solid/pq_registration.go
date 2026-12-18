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

var (
	_ EncodableHashableSSZ = (*ValidatorPQRegistrationRequest)(nil)
	_ ssz2.SizedObjectSSZ  = (*ValidatorPQRegistrationRequest)(nil)

	_ EncodableHashableSSZ = (*BuilderPQRegistrationRequest)(nil)
	_ ssz2.SizedObjectSSZ  = (*BuilderPQRegistrationRequest)(nil)

	_ EncodableHashableSSZ = (*ValidatorPQRegistration)(nil)
	_ ssz2.SizedObjectSSZ  = (*ValidatorPQRegistration)(nil)

	_ EncodableHashableSSZ = (*BuilderPQRegistration)(nil)
	_ ssz2.SizedObjectSSZ  = (*BuilderPQRegistration)(nil)
)

const (
	SizeValidatorPQRegistrationRequest = length.Addr + length.Bytes48 + length.Bytes72
	SizeBuilderPQRegistrationRequest   = length.Addr + length.Bytes48 + length.Bytes36
	SizeValidatorPQRegistration        = 8 + length.Bytes72
	SizeBuilderPQRegistration          = length.Bytes48 + length.Bytes36
)

type ValidatorPQRegistrationRequest struct {
	SourceAddress   common.Address `json:"source_address"`
	ValidatorPubkey common.Bytes48 `json:"validator_pubkey"`
	PQData          common.Bytes72 `json:"pq_data"`
}

func (p *ValidatorPQRegistrationRequest) EncodingSizeSSZ() int {
	return SizeValidatorPQRegistrationRequest
}

func (p *ValidatorPQRegistrationRequest) EncodeSSZ(buf []byte) ([]byte, error) {
	return ssz2.MarshalSSZ(buf, p.SourceAddress[:], p.ValidatorPubkey[:], p.PQData[:])
}

func (p *ValidatorPQRegistrationRequest) DecodeSSZ(buf []byte, version int) error {
	return ssz2.UnmarshalSSZ(buf, version, p.SourceAddress[:], p.ValidatorPubkey[:], p.PQData[:])
}

func (p *ValidatorPQRegistrationRequest) Clone() clonable.Clonable {
	return &ValidatorPQRegistrationRequest{}
}

func (p *ValidatorPQRegistrationRequest) HashSSZ() ([32]byte, error) {
	return merkle_tree.HashTreeRoot(p.SourceAddress[:], p.ValidatorPubkey[:], p.PQData[:])
}

func (p *ValidatorPQRegistrationRequest) Static() bool {
	return true
}

type BuilderPQRegistrationRequest struct {
	SourceAddress common.Address `json:"source_address"`
	BuilderPubkey common.Bytes48 `json:"builder_pubkey"`
	PQData        common.Bytes36 `json:"pq_data"`
}

func (p *BuilderPQRegistrationRequest) EncodingSizeSSZ() int {
	return SizeBuilderPQRegistrationRequest
}

func (p *BuilderPQRegistrationRequest) EncodeSSZ(buf []byte) ([]byte, error) {
	return ssz2.MarshalSSZ(buf, p.SourceAddress[:], p.BuilderPubkey[:], p.PQData[:])
}

func (p *BuilderPQRegistrationRequest) DecodeSSZ(buf []byte, version int) error {
	return ssz2.UnmarshalSSZ(buf, version, p.SourceAddress[:], p.BuilderPubkey[:], p.PQData[:])
}

func (p *BuilderPQRegistrationRequest) Clone() clonable.Clonable {
	return &BuilderPQRegistrationRequest{}
}

func (p *BuilderPQRegistrationRequest) HashSSZ() ([32]byte, error) {
	return merkle_tree.HashTreeRoot(p.SourceAddress[:], p.BuilderPubkey[:], p.PQData[:])
}

func (p *BuilderPQRegistrationRequest) Static() bool {
	return true
}

type ValidatorPQRegistration struct {
	ValidatorIndex uint64         `json:"validator_index,string"`
	PQData         common.Bytes72 `json:"pq_data"`
}

func (p *ValidatorPQRegistration) EncodingSizeSSZ() int {
	return SizeValidatorPQRegistration
}

func (p *ValidatorPQRegistration) EncodeSSZ(buf []byte) ([]byte, error) {
	return ssz2.MarshalSSZ(buf, &p.ValidatorIndex, p.PQData[:])
}

func (p *ValidatorPQRegistration) DecodeSSZ(buf []byte, version int) error {
	return ssz2.UnmarshalSSZ(buf, version, &p.ValidatorIndex, p.PQData[:])
}

func (p *ValidatorPQRegistration) Clone() clonable.Clonable {
	return &ValidatorPQRegistration{}
}

func (p *ValidatorPQRegistration) HashSSZ() ([32]byte, error) {
	return merkle_tree.HashTreeRoot(&p.ValidatorIndex, p.PQData[:])
}

func (p *ValidatorPQRegistration) Static() bool {
	return true
}

type BuilderPQRegistration struct {
	BuilderPubkey common.Bytes48 `json:"builder_pubkey"`
	PQData        common.Bytes36 `json:"pq_data"`
}

func (p *BuilderPQRegistration) EncodingSizeSSZ() int {
	return SizeBuilderPQRegistration
}

func (p *BuilderPQRegistration) EncodeSSZ(buf []byte) ([]byte, error) {
	return ssz2.MarshalSSZ(buf, p.BuilderPubkey[:], p.PQData[:])
}

func (p *BuilderPQRegistration) DecodeSSZ(buf []byte, version int) error {
	return ssz2.UnmarshalSSZ(buf, version, p.BuilderPubkey[:], p.PQData[:])
}

func (p *BuilderPQRegistration) Clone() clonable.Clonable {
	return &BuilderPQRegistration{}
}

func (p *BuilderPQRegistration) HashSSZ() ([32]byte, error) {
	return merkle_tree.HashTreeRoot(p.BuilderPubkey[:], p.PQData[:])
}

func (p *BuilderPQRegistration) Static() bool {
	return true
}

func NewValidatorPQRegistrationList(limit uint64) *ListSSZ[*ValidatorPQRegistration] {
	list := NewStaticProgressiveListSSZWithDecodeLimit[*ValidatorPQRegistration](int(limit), SizeValidatorPQRegistration)
	list.cacheElementRoots = true
	return list
}

func NewBuilderPQRegistrationList(limit uint64) *ListSSZ[*BuilderPQRegistration] {
	list := NewStaticProgressiveListSSZWithDecodeLimit[*BuilderPQRegistration](int(limit), SizeBuilderPQRegistration)
	list.cacheElementRoots = true
	return list
}

// PQRegistrations is the pair of PQ registration lists of a Heze state.
type PQRegistrations struct {
	Validators *ListSSZ[*ValidatorPQRegistration]
	Builders   *ListSSZ[*BuilderPQRegistration]
}

func NewPQRegistrations(validatorLimit, builderLimit uint64) *PQRegistrations {
	return &PQRegistrations{
		Validators: NewValidatorPQRegistrationList(validatorLimit),
		Builders:   NewBuilderPQRegistrationList(builderLimit),
	}
}

func (p *PQRegistrations) EncodeSSZ(buf []byte) ([]byte, error) {
	return ssz2.MarshalSSZ(buf, p.Validators, p.Builders)
}

func (p *PQRegistrations) DecodeSSZ(buf []byte, version int) error {
	return ssz2.UnmarshalSSZStrict(buf, version, p.Validators, p.Builders)
}
