// Copyright 2024 The Erigon Authors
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
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/merkle_tree"
	ssz2 "github.com/erigontech/erigon/cl/ssz"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/clonable"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/ssz"
)

var (
	_ ssz.HashableSSZ = (*Builder)(nil)
	_ ssz.HashableSSZ = (*BuilderPendingWithdrawal)(nil)
	_ ssz.HashableSSZ = (*BuilderPendingPayment)(nil)

	_ ssz2.SizedObjectSSZ = (*Builder)(nil)
	_ ssz2.SizedObjectSSZ = (*BuilderPendingWithdrawal)(nil)
	_ ssz2.SizedObjectSSZ = (*BuilderPendingPayment)(nil)
)

// Builder represents a builder in the consensus layer. From PQ the pubkey is a 40-byte XMSS key, held in
// Pubkey[8:] after 8 zero bytes, the form validator records use.
type Builder struct {
	Pubkey            common.Bytes48 `json:"pubkey"`
	Version           uint8          `json:"version,string"`
	ExecutionAddress  common.Address `json:"execution_address"`
	Balance           uint64         `json:"balance,string"`
	DepositEpoch      uint64         `json:"deposit_epoch,string"`
	WithdrawableEpoch uint64         `json:"withdrawable_epoch,string"`

	pq bool
}

const builderTailSize = 1 + length.Addr + 8 + 8 + 8

func BuilderEncodingSize(version clparams.StateVersion) int {
	if version >= clparams.IzarVersion {
		return length.Bytes40 + builderTailSize
	}
	return length.Bytes48 + builderTailSize
}

// SetStateVersion sets the SSZ layout of a builder that was not decoded.
func (b *Builder) SetStateVersion(version clparams.StateVersion) {
	b.pq = version >= clparams.IzarVersion
}

func (b *Builder) pubkey() []byte {
	if b.pq {
		return b.Pubkey[length.Bytes48-length.Bytes40:]
	}
	return b.Pubkey[:]
}

func (b *Builder) EncodingSizeSSZ() int {
	return len(b.pubkey()) + builderTailSize
}

func (b *Builder) Static() bool {
	return true
}

func (b *Builder) EncodeSSZ(buf []byte) ([]byte, error) {
	return ssz2.MarshalSSZ(buf, b.pubkey(), []byte{b.Version}, b.ExecutionAddress[:], b.Balance, b.DepositEpoch, b.WithdrawableEpoch)
}

func (b *Builder) DecodeSSZ(buf []byte, version int) error {
	b.pq = version >= int(clparams.IzarVersion)
	b.Pubkey = common.Bytes48{}
	versionBuf := make([]byte, 1)
	if err := ssz2.UnmarshalSSZ(buf, version, b.pubkey(), versionBuf, b.ExecutionAddress[:], &b.Balance, &b.DepositEpoch, &b.WithdrawableEpoch); err != nil {
		return err
	}
	b.Version = versionBuf[0]
	return nil
}

func (b *Builder) Clone() clonable.Clonable {
	return &Builder{}
}

func (b *Builder) HashSSZ() ([32]byte, error) {
	return merkle_tree.HashTreeRoot(b.pubkey(), uint64(b.Version), b.ExecutionAddress[:], b.Balance, b.DepositEpoch, b.WithdrawableEpoch)
}

// BuilderPendingWithdrawal represents a pending withdrawal for a builder.
type BuilderPendingWithdrawal struct {
	FeeRecipient common.Address `json:"fee_recipient"`
	Amount       uint64         `json:"amount,string"`
	BuilderIndex uint64         `json:"builder_index,string"`
}

func (b *BuilderPendingWithdrawal) EncodingSizeSSZ() int {
	return length.Addr + 8 + 8
}

func (b *BuilderPendingWithdrawal) Static() bool {
	return true
}

func (b *BuilderPendingWithdrawal) EncodeSSZ(buf []byte) ([]byte, error) {
	return ssz2.MarshalSSZ(buf, b.FeeRecipient[:], b.Amount, b.BuilderIndex)
}

func (b *BuilderPendingWithdrawal) DecodeSSZ(buf []byte, version int) error {
	return ssz2.UnmarshalSSZ(buf, version, b.FeeRecipient[:], &b.Amount, &b.BuilderIndex)
}

func (b *BuilderPendingWithdrawal) Clone() clonable.Clonable {
	if b == nil {
		return &BuilderPendingWithdrawal{}
	}
	return &BuilderPendingWithdrawal{
		FeeRecipient: b.FeeRecipient,
		Amount:       b.Amount,
		BuilderIndex: b.BuilderIndex,
	}
}

func (b *BuilderPendingWithdrawal) HashSSZ() ([32]byte, error) {
	return merkle_tree.HashTreeRoot(b.FeeRecipient[:], b.Amount, b.BuilderIndex)
}

// BuilderPendingPayment represents a pending payment for a builder.
type BuilderPendingPayment struct {
	Weight        uint64                    `json:"weight,string"`
	Withdrawal    *BuilderPendingWithdrawal `json:"withdrawal"`
	ProposerIndex uint64                    `json:"proposer_index,string"`
}

func (b *BuilderPendingPayment) HashSSZ() ([32]byte, error) {
	return merkle_tree.HashTreeRoot(&b.Weight, b.Withdrawal, b.ProposerIndex)
}

func (b *BuilderPendingPayment) EncodingSizeSSZ() int {
	return 8 + new(BuilderPendingWithdrawal).EncodingSizeSSZ() + 8
}

func (b *BuilderPendingPayment) Static() bool {
	return true
}

func (b *BuilderPendingPayment) EncodeSSZ(buf []byte) ([]byte, error) {
	return ssz2.MarshalSSZ(buf, b.Weight, b.Withdrawal, b.ProposerIndex)
}

func (b *BuilderPendingPayment) DecodeSSZ(buf []byte, version int) error {
	b.Withdrawal = new(BuilderPendingWithdrawal)
	return ssz2.UnmarshalSSZ(buf, version, &b.Weight, b.Withdrawal, &b.ProposerIndex)
}

func (b *BuilderPendingPayment) Clone() clonable.Clonable {
	if b == nil {
		return &BuilderPendingPayment{Withdrawal: &BuilderPendingWithdrawal{}}
	}
	var withdrawal *BuilderPendingWithdrawal
	if b.Withdrawal != nil {
		withdrawal = b.Withdrawal.Clone().(*BuilderPendingWithdrawal)
	} else {
		withdrawal = &BuilderPendingWithdrawal{}
	}
	return &BuilderPendingPayment{
		Weight:        b.Weight,
		Withdrawal:    withdrawal,
		ProposerIndex: b.ProposerIndex,
	}
}
