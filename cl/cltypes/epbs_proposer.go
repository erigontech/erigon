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
	"bytes"
	"encoding/json"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/merkle_tree"
	ssz2 "github.com/erigontech/erigon/cl/ssz"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/clonable"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/ssz"
)

var (
	_ ssz.HashableSSZ = (*ProposerPreferences)(nil)
	_ ssz.HashableSSZ = (*SignedProposerPreferences)(nil)

	_ ssz2.SizedObjectSSZ = (*ProposerPreferences)(nil)
	_ ssz2.SizedObjectSSZ = (*SignedProposerPreferences)(nil)
)

// ProposerPreferences represents the proposer's preferences for a slot.
// This is used in the gossip network to communicate proposer preferences to builders.
// [New in Gloas:EIP7732]
type ProposerPreferences struct {
	DependentRoot  common.Hash    `json:"dependent_root"`
	ProposalSlot   uint64         `json:"proposal_slot,string"`
	ValidatorIndex uint64         `json:"validator_index,string"`
	FeeRecipient   common.Address `json:"fee_recipient"`
	TargetGasLimit uint64         `json:"target_gas_limit,string"`
}

func (p *ProposerPreferences) HashSSZ() ([32]byte, error) {
	return merkle_tree.HashTreeRoot(
		p.DependentRoot[:],
		p.ProposalSlot,
		p.ValidatorIndex,
		p.FeeRecipient[:],
		p.TargetGasLimit,
	)
}

func (p *ProposerPreferences) EncodingSizeSSZ() int {
	return length.Hash + 8 + 8 + length.Addr + 8
}

func (p *ProposerPreferences) Static() bool {
	return true
}

func (p *ProposerPreferences) EncodeSSZ(buf []byte) ([]byte, error) {
	return ssz2.MarshalSSZ(buf, p.DependentRoot[:], p.ProposalSlot, p.ValidatorIndex, p.FeeRecipient[:], p.TargetGasLimit)
}

func (p *ProposerPreferences) DecodeSSZ(buf []byte, version int) error {
	return ssz2.UnmarshalSSZ(buf, version, p.DependentRoot[:], &p.ProposalSlot, &p.ValidatorIndex, p.FeeRecipient[:], &p.TargetGasLimit)
}

func (p *ProposerPreferences) DecodeSSZStrict(buf []byte, version int) error {
	return ssz2.UnmarshalSSZStrict(buf, version, p.DependentRoot[:], &p.ProposalSlot, &p.ValidatorIndex, p.FeeRecipient[:], &p.TargetGasLimit)
}

func (p *ProposerPreferences) Clone() clonable.Clonable {
	return &ProposerPreferences{
		DependentRoot:  p.DependentRoot,
		ProposalSlot:   p.ProposalSlot,
		ValidatorIndex: p.ValidatorIndex,
		FeeRecipient:   p.FeeRecipient,
		TargetGasLimit: p.TargetGasLimit,
	}
}

// SignedProposerPreferences represents a signed proposer preferences message.
// [New in Gloas:EIP7732]
type SignedProposerPreferences struct {
	Message       *ProposerPreferences `json:"message"`
	Signature     common.Bytes96       `json:"signature"`
	XMSSSignature []byte               `json:"-"` // replaces Signature from PQ
	pq            bool
}

func (s *SignedProposerPreferences) MarshalJSON() ([]byte, error) {
	type plain SignedProposerPreferences
	return json.Marshal(struct {
		*plain
		Signature hexutil.Bytes `json:"signature"`
	}{(*plain)(s), solid.SignatureJSON(s.Signature, s.XMSSSignature)})
}

func (s *SignedProposerPreferences) SetVersion(version clparams.StateVersion) {
	s.pq = version >= clparams.IzarVersion
}

// UnmarshalJSON decodes the signature of the version set by SetVersion.
func (s *SignedProposerPreferences) UnmarshalJSON(data []byte) error {
	type plain SignedProposerPreferences
	decoded := struct {
		*plain
		Signature json.RawMessage `json:"signature"`
	}{plain: (*plain)(s)}
	if err := json.Unmarshal(data, &decoded); err != nil {
		return err
	}
	return solid.UnmarshalSignatureJSON(signatureVersion(s.pq), decoded.Signature, &s.Signature, &s.XMSSSignature)
}

func (s *SignedProposerPreferences) Equal(other *SignedProposerPreferences) bool {
	return s != nil && other != nil && s.Message != nil && other.Message != nil && *s.Message == *other.Message &&
		s.Signature == other.Signature && bytes.Equal(s.XMSSSignature, other.XMSSSignature)
}

func (s *SignedProposerPreferences) EncodingSizeSSZ() int {
	messageSize := 0
	if s.Message != nil {
		messageSize = s.Message.EncodingSizeSSZ()
	}
	return messageSize + solid.SignatureSize(signatureVersion(s.pq))
}

func (s *SignedProposerPreferences) Static() bool {
	return true
}

func (s *SignedProposerPreferences) EncodeSSZ(buf []byte) ([]byte, error) {
	sig, err := solid.EncodeSignatureField(signatureVersion(s.pq), &s.Signature, s.XMSSSignature)
	if err != nil {
		return nil, err
	}
	return ssz2.MarshalSSZ(buf, s.Message, sig)
}

func (s *SignedProposerPreferences) DecodeSSZ(buf []byte, version int) error {
	return s.decodeSSZ(buf, version, false)
}

func (s *SignedProposerPreferences) DecodeSSZStrict(buf []byte, version int) error {
	return s.decodeSSZ(buf, version, true)
}

func (s *SignedProposerPreferences) decodeSSZ(buf []byte, version int, strict bool) error {
	s.Message = new(ProposerPreferences)
	s.pq = version >= int(clparams.IzarVersion)
	sig := solid.DecodeSignatureField(clparams.StateVersion(version), &s.Signature, &s.XMSSSignature)
	if strict {
		return ssz2.UnmarshalSSZStrict(buf, version, s.Message, sig)
	}
	return ssz2.UnmarshalSSZ(buf, version, s.Message, sig)
}

func (s *SignedProposerPreferences) HashSSZ() ([32]byte, error) {
	sig, err := solid.EncodeSignatureField(signatureVersion(s.pq), &s.Signature, s.XMSSSignature)
	if err != nil {
		return [32]byte{}, err
	}
	return merkle_tree.HashTreeRoot(s.Message, sig)
}

func (s *SignedProposerPreferences) Clone() clonable.Clonable {
	return &SignedProposerPreferences{
		Message:       s.Message.Clone().(*ProposerPreferences),
		Signature:     s.Signature,
		XMSSSignature: bytes.Clone(s.XMSSSignature),
		pq:            s.pq,
	}
}
