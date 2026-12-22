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
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/merkle_tree"
	ssz2 "github.com/erigontech/erigon/cl/ssz"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/ssz"
)

/*
 * AggregateAndProof contains the index of the aggregator, the attestation
 * to be aggregated and the BLS signature of the attestation.
 */
type AggregateAndProof struct {
	AggregatorIndex uint64             `json:"aggregator_index,string"`
	Aggregate       *solid.Attestation `json:"aggregate"`
	SelectionProof  common.Bytes96     `json:"selection_proof"`
	Proof           *solid.ByteListSSZ `json:"proof,omitempty"` // replaces SelectionProof from PQ
	version         clparams.StateVersion
}

func (a *AggregateAndProof) SetVersion(version clparams.StateVersion) {
	a.version = version
	if version >= clparams.IzarVersion && a.Proof == nil {
		a.Proof = newAttestationProof(nil)
	}
	if a.Aggregate != nil {
		a.Aggregate.SetVersion(version)
	}
}

func (a *AggregateAndProof) MarshalJSON() ([]byte, error) {
	type plain AggregateAndProof
	if a.version < clparams.IzarVersion {
		return json.Marshal((*plain)(a))
	}
	return json.Marshal(struct {
		AggregatorIndex uint64             `json:"aggregator_index,string"`
		Aggregate       *solid.Attestation `json:"aggregate"`
		Proof           *solid.ByteListSSZ `json:"proof"`
	}{a.AggregatorIndex, a.Aggregate, a.Proof})
}

func (a *AggregateAndProof) UnmarshalJSON(data []byte) error {
	decoded := struct {
		AggregatorIndex uint64         `json:"aggregator_index,string"`
		SelectionProof  common.Bytes96 `json:"selection_proof"`
	}{AggregatorIndex: a.AggregatorIndex, SelectionProof: a.SelectionProof}
	if err := json.Unmarshal(data, &decoded); err != nil {
		return err
	}
	fields := make(map[string]json.RawMessage)
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	aggregate := a.Aggregate
	if raw, ok := fields["aggregate"]; ok {
		if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
			aggregate = nil
		} else {
			aggregate = &solid.Attestation{}
			aggregate.SetVersion(a.version)
			if err := json.Unmarshal(raw, aggregate); err != nil {
				return err
			}
		}
	}
	proof := a.Proof
	if raw, ok := fields["proof"]; ok && a.version >= clparams.IzarVersion {
		proof = newAttestationProof(nil)
		if err := json.Unmarshal(raw, proof); err != nil {
			return err
		}
	}
	a.AggregatorIndex = decoded.AggregatorIndex
	a.Aggregate = aggregate
	a.SelectionProof = decoded.SelectionProof
	a.Proof = proof
	if a.Aggregate != nil {
		a.Aggregate.SetVersion(a.version)
	}
	return nil
}

func (a *AggregateAndProof) EncodeSSZ(dst []byte) ([]byte, error) {
	if a.version >= clparams.IzarVersion {
		return ssz2.MarshalSSZ(dst, a.AggregatorIndex, a.Aggregate, a.Proof)
	}
	return ssz2.MarshalSSZ(dst, a.AggregatorIndex, a.Aggregate, a.SelectionProof[:])
}

func (a *AggregateAndProof) Static() bool {
	return false
}

func (a *AggregateAndProof) DecodeSSZ(buf []byte, version int) error {
	a.version = clparams.StateVersion(version)
	a.Aggregate = new(solid.Attestation)
	if a.version >= clparams.IzarVersion {
		a.Proof = newAttestationProof(nil)
		return ssz2.UnmarshalSSZ(buf, version, &a.AggregatorIndex, a.Aggregate, a.Proof)
	}
	return ssz2.UnmarshalSSZ(buf, version, &a.AggregatorIndex, a.Aggregate, a.SelectionProof[:])
}

func (a *AggregateAndProof) EncodingSizeSSZ() int {
	if a.version >= clparams.IzarVersion {
		return 8 + 4 + a.Aggregate.EncodingSizeSSZ() + 4 + a.Proof.EncodingSizeSSZ()
	}
	return 108 + a.Aggregate.EncodingSizeSSZ()
}

func (a *AggregateAndProof) HashSSZ() ([32]byte, error) {
	if a.version >= clparams.IzarVersion {
		return merkle_tree.HashTreeRoot(a.AggregatorIndex, a.Aggregate, a.Proof)
	}
	return merkle_tree.HashTreeRoot(a.AggregatorIndex, a.Aggregate, a.SelectionProof[:])
}

type SignedAggregateAndProof struct {
	Message       *AggregateAndProof `json:"message"`
	Signature     common.Bytes96     `json:"signature"`
	XMSSSignature []byte             `json:"-"` // replaces Signature from PQ
	version       clparams.StateVersion
}

func (a *SignedAggregateAndProof) SetVersion(version clparams.StateVersion) {
	a.version = version
	if a.Message != nil {
		a.Message.SetVersion(version)
	}
}

func (a *SignedAggregateAndProof) MarshalJSON() ([]byte, error) {
	type plain SignedAggregateAndProof
	return json.Marshal(struct {
		*plain
		Signature hexutil.Bytes `json:"signature"`
	}{(*plain)(a), solid.SignatureJSON(a.Signature, a.XMSSSignature)})
}

func (a *SignedAggregateAndProof) UnmarshalJSON(data []byte) error {
	fields := make(map[string]json.RawMessage)
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	signature, xmssSignature := a.Signature, a.XMSSSignature
	if raw, ok := fields["signature"]; ok {
		if err := solid.UnmarshalSignatureJSON(a.version, raw, &signature, &xmssSignature); err != nil {
			return err
		}
	}
	message := a.Message
	if raw, ok := fields["message"]; ok {
		if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
			message = nil
		} else {
			message = &AggregateAndProof{}
			message.SetVersion(a.version)
			if err := json.Unmarshal(raw, message); err != nil {
				return err
			}
		}
	}
	a.Message = message
	a.Signature, a.XMSSSignature = signature, xmssSignature
	if a.Message != nil {
		a.Message.SetVersion(a.version)
	}
	return nil
}

func (a *SignedAggregateAndProof) EncodeSSZ(dst []byte) ([]byte, error) {
	sig, err := solid.EncodeSignatureField(a.version, &a.Signature, a.XMSSSignature)
	if err != nil {
		return nil, err
	}
	return ssz2.MarshalSSZ(dst, a.Message, sig)
}

func (a *SignedAggregateAndProof) DecodeSSZ(buf []byte, version int) error {
	a.version = clparams.StateVersion(version)
	a.Message = new(AggregateAndProof)
	return ssz2.UnmarshalSSZ(buf, version, a.Message, solid.DecodeSignatureField(a.version, &a.Signature, &a.XMSSSignature))
}

func (a *SignedAggregateAndProof) EncodingSizeSSZ() int {
	return 4 + a.Message.EncodingSizeSSZ() + solid.SignatureSize(a.version)
}

func (a *SignedAggregateAndProof) HashSSZ() ([32]byte, error) {
	sig, err := solid.EncodeSignatureField(a.version, &a.Signature, a.XMSSSignature)
	if err != nil {
		return [32]byte{}, err
	}
	return merkle_tree.HashTreeRoot(a.Message, sig)
}

// Default mainnet sync committee bits size in bytes (512 / 8).
const defaultSyncCommitteeBitsSize = 64

/*
 * SyncAggregate, Determines successful committee, bits shows active participants,
 * and signature is the aggregate BLS signature of the committee.
 * The bits length equals SYNC_COMMITTEE_SIZE / 8 (64 bytes for mainnet, 4 bytes for minimal).
 *
 * IMPORTANT: Always construct via NewSyncAggregate() or NewSyncAggregateWithSize().
 * Zero-value (&SyncAggregate{}) is not valid — SSZ methods require initialized bits.
 */
type SyncAggregate struct {
	SyncCommiteeBits      []byte         `json:"-"`
	SyncCommiteeSignature common.Bytes96 `json:"-"`
}

func NewSyncAggregate() *SyncAggregate {
	return NewSyncAggregateWithSize(defaultSyncCommitteeBitsSize)
}

// NewSyncAggregateWithSize creates a SyncAggregate with the given bits size in bytes.
func NewSyncAggregateWithSize(bitsSize int) *SyncAggregate {
	return &SyncAggregate{
		SyncCommiteeBits: make([]byte, bitsSize),
	}
}

func newSyncAggregateForConfig(beaconCfg *clparams.BeaconChainConfig) *SyncAggregate {
	if beaconCfg == nil {
		return NewSyncAggregate()
	}
	return NewSyncAggregateWithSize(int(beaconCfg.SyncCommitteeSize) / 8)
}

// assertBitsInitialized panics if SyncCommiteeBits has not been initialized.
// All SyncAggregate instances must be created via NewSyncAggregate() or
// NewSyncAggregateWithSize(), never as bare &SyncAggregate{} literals.
func (agg *SyncAggregate) assertBitsInitialized() {
	if len(agg.SyncCommiteeBits) == 0 {
		panic("SyncAggregate: SyncCommiteeBits not initialized — use NewSyncAggregate() or NewSyncAggregateWithSize()")
	}
}

// return sum of the committee bits
func (agg *SyncAggregate) Sum() int {
	ret := 0
	for i := range agg.SyncCommiteeBits {
		for bit := 1; bit <= 128; bit *= 2 {
			if agg.SyncCommiteeBits[i]&byte(bit) > 0 {
				ret++
			}
		}
	}
	return ret
}

func (agg *SyncAggregate) IsSet(idx uint64) bool {
	if idx/8 >= uint64(len(agg.SyncCommiteeBits)) {
		return false
	}
	return agg.SyncCommiteeBits[idx/8]&(1<<(idx%8)) > 0
}

func (agg *SyncAggregate) EncodeSSZ(buf []byte) ([]byte, error) {
	agg.assertBitsInitialized()
	return ssz2.MarshalSSZ(buf, agg.SyncCommiteeBits, agg.SyncCommiteeSignature[:])
}

func (*SyncAggregate) Static() bool {
	return true
}

func (agg *SyncAggregate) DecodeSSZ(buf []byte, version int) error {
	agg.assertBitsInitialized()
	bitsSize := len(agg.SyncCommiteeBits)
	if len(buf) < bitsSize+96 {
		return ssz.ErrLowBufferSize
	}
	agg.SyncCommiteeBits = make([]byte, bitsSize)
	copy(agg.SyncCommiteeBits, buf[:bitsSize])
	copy(agg.SyncCommiteeSignature[:], buf[bitsSize:bitsSize+96])
	return nil
}

func (agg *SyncAggregate) EncodingSizeSSZ() int {
	agg.assertBitsInitialized()
	return len(agg.SyncCommiteeBits) + 96
}

func (agg *SyncAggregate) HashSSZ() ([32]byte, error) {
	agg.assertBitsInitialized()
	return merkle_tree.HashTreeRoot(agg.SyncCommiteeBits, agg.SyncCommiteeSignature[:])
}

func (agg *SyncAggregate) MarshalJSON() ([]byte, error) {
	agg.assertBitsInitialized()
	return json.Marshal(struct {
		SyncCommiteeBits      string         `json:"sync_committee_bits"`
		SyncCommiteeSignature common.Bytes96 `json:"sync_committee_signature"`
	}{
		SyncCommiteeBits:      "0x" + hex.EncodeToString(agg.SyncCommiteeBits),
		SyncCommiteeSignature: agg.SyncCommiteeSignature,
	})
}

func (agg *SyncAggregate) UnmarshalJSON(input []byte) error {
	var tmp struct {
		SyncCommiteeBits      string         `json:"sync_committee_bits"`
		SyncCommiteeSignature common.Bytes96 `json:"sync_committee_signature"`
	}
	if err := json.Unmarshal(input, &tmp); err != nil {
		return err
	}
	s := tmp.SyncCommiteeBits
	if len(s) >= 2 && s[:2] == "0x" {
		s = s[2:]
	}
	bits, err := hex.DecodeString(s)
	if err != nil {
		return err
	}
	if len(bits) == 0 {
		return errors.New("sync aggregate is missing sync committee bits")
	}
	if want := len(agg.SyncCommiteeBits); want > 0 && len(bits) != want {
		return fmt.Errorf("sync committee bits are %d bytes, expected %d", len(bits), want)
	}
	agg.SyncCommiteeBits = bits
	agg.SyncCommiteeSignature = tmp.SyncCommiteeSignature
	return nil
}
