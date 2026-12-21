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
	SizeValidatorPreregistrationRequest = 2*length.Bytes40 + length.Hash
	SizeBuilderPreregistrationRequest   = length.Bytes40 + length.Hash
	SizeVoluntaryExitRequest            = length.Bytes40
)

type ValidatorPreregistrationRequest struct {
	PubKey                common.Bytes40 `json:"pubkey"`
	WithdrawalCredentials common.Hash    `json:"withdrawal_credentials"`
	VrfRoot               common.Bytes40 `json:"vrf_root"`
}

func (r *ValidatorPreregistrationRequest) EncodingSizeSSZ() int {
	return SizeValidatorPreregistrationRequest
}

func (r *ValidatorPreregistrationRequest) EncodeSSZ(buf []byte) ([]byte, error) {
	return ssz2.MarshalSSZ(buf, r.PubKey[:], r.WithdrawalCredentials[:], r.VrfRoot[:])
}

func (r *ValidatorPreregistrationRequest) DecodeSSZ(buf []byte, version int) error {
	return ssz2.UnmarshalSSZ(buf, version, r.PubKey[:], r.WithdrawalCredentials[:], r.VrfRoot[:])
}

func (r *ValidatorPreregistrationRequest) HashSSZ() ([32]byte, error) {
	return merkle_tree.HashTreeRoot(r.PubKey[:], r.WithdrawalCredentials[:], r.VrfRoot[:])
}

func (r *ValidatorPreregistrationRequest) Clone() clonable.Clonable {
	return &ValidatorPreregistrationRequest{}
}

func (r *ValidatorPreregistrationRequest) Static() bool { return true }

type BuilderPreregistrationRequest struct {
	PubKey                common.Bytes40 `json:"pubkey"`
	WithdrawalCredentials common.Hash    `json:"withdrawal_credentials"`
}

func (r *BuilderPreregistrationRequest) EncodingSizeSSZ() int {
	return SizeBuilderPreregistrationRequest
}

func (r *BuilderPreregistrationRequest) EncodeSSZ(buf []byte) ([]byte, error) {
	return ssz2.MarshalSSZ(buf, r.PubKey[:], r.WithdrawalCredentials[:])
}

func (r *BuilderPreregistrationRequest) DecodeSSZ(buf []byte, version int) error {
	return ssz2.UnmarshalSSZ(buf, version, r.PubKey[:], r.WithdrawalCredentials[:])
}

func (r *BuilderPreregistrationRequest) HashSSZ() ([32]byte, error) {
	return merkle_tree.HashTreeRoot(r.PubKey[:], r.WithdrawalCredentials[:])
}

func (r *BuilderPreregistrationRequest) Clone() clonable.Clonable {
	return &BuilderPreregistrationRequest{}
}

func (r *BuilderPreregistrationRequest) Static() bool { return true }

type ValidatorPreregistration struct {
	PubKey                common.Bytes40 `json:"pubkey"`
	WithdrawalCredentials common.Hash    `json:"withdrawal_credentials"`
	VrfRoot               common.Bytes40 `json:"vrf_root"`
	ExpiryEpoch           uint64         `json:"expiry_epoch,string"`
}

func (p *ValidatorPreregistration) EncodingSizeSSZ() int {
	return SizeValidatorPreregistrationRequest + 8
}

func (p *ValidatorPreregistration) EncodeSSZ(buf []byte) ([]byte, error) {
	return ssz2.MarshalSSZ(buf, p.PubKey[:], p.WithdrawalCredentials[:], p.VrfRoot[:], &p.ExpiryEpoch)
}

func (p *ValidatorPreregistration) DecodeSSZ(buf []byte, version int) error {
	return ssz2.UnmarshalSSZ(buf, version, p.PubKey[:], p.WithdrawalCredentials[:], p.VrfRoot[:], &p.ExpiryEpoch)
}

func (p *ValidatorPreregistration) HashSSZ() ([32]byte, error) {
	return merkle_tree.HashTreeRoot(p.PubKey[:], p.WithdrawalCredentials[:], p.VrfRoot[:], &p.ExpiryEpoch)
}

func (p *ValidatorPreregistration) Clone() clonable.Clonable {
	return &ValidatorPreregistration{}
}

func (p *ValidatorPreregistration) Static() bool { return true }

type BuilderPreregistration struct {
	PubKey                common.Bytes40 `json:"pubkey"`
	WithdrawalCredentials common.Hash    `json:"withdrawal_credentials"`
	ExpiryEpoch           uint64         `json:"expiry_epoch,string"`
}

func (p *BuilderPreregistration) EncodingSizeSSZ() int { return SizeBuilderPreregistrationRequest + 8 }

func (p *BuilderPreregistration) EncodeSSZ(buf []byte) ([]byte, error) {
	return ssz2.MarshalSSZ(buf, p.PubKey[:], p.WithdrawalCredentials[:], &p.ExpiryEpoch)
}

func (p *BuilderPreregistration) DecodeSSZ(buf []byte, version int) error {
	return ssz2.UnmarshalSSZ(buf, version, p.PubKey[:], p.WithdrawalCredentials[:], &p.ExpiryEpoch)
}

func (p *BuilderPreregistration) HashSSZ() ([32]byte, error) {
	return merkle_tree.HashTreeRoot(p.PubKey[:], p.WithdrawalCredentials[:], &p.ExpiryEpoch)
}

func (p *BuilderPreregistration) Clone() clonable.Clonable {
	return &BuilderPreregistration{}
}

func (p *BuilderPreregistration) Static() bool { return true }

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
