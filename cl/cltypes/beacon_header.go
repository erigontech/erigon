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
	"encoding/json"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/merkle_tree"
	ssz2 "github.com/erigontech/erigon/cl/ssz"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/length"
)

/*
 * BeaconBlockHeader is the message we validate in the lightclient.
 * It contains the hash of the block body, and state root data.
 */
type BeaconBlockHeader struct {
	Slot          uint64      `json:"slot,string"`
	ProposerIndex uint64      `json:"proposer_index,string"`
	ParentRoot    common.Hash `json:"parent_root"`
	Root          common.Hash `json:"state_root"`
	BodyRoot      common.Hash `json:"body_root"`
}

func (b *BeaconBlockHeader) Copy() *BeaconBlockHeader {
	copied := *b
	return &copied
}

func (b *BeaconBlockHeader) EncodeSSZ(dst []byte) ([]byte, error) {
	return ssz2.MarshalSSZ(dst, b.Slot, b.ProposerIndex, b.ParentRoot[:], b.Root[:], b.BodyRoot[:])
}

func (b *BeaconBlockHeader) DecodeSSZ(buf []byte, v int) error {
	return ssz2.UnmarshalSSZ(buf, v, &b.Slot, &b.ProposerIndex, b.ParentRoot[:], b.Root[:], b.BodyRoot[:])
}

func (b *BeaconBlockHeader) HashSSZ() ([32]byte, error) {
	return merkle_tree.HashTreeRoot(b.Slot, b.ProposerIndex, b.ParentRoot[:], b.Root[:], b.BodyRoot[:])
}

func (b *BeaconBlockHeader) EncodingSizeSSZ() int {
	return length.Hash*3 + length.BlockNum*2
}

func (*BeaconBlockHeader) Static() bool {
	return true
}

/*
 * SignedBeaconBlockHeader is a beacon block header + validator signature.
 */
type SignedBeaconBlockHeader struct {
	Header        *BeaconBlockHeader `json:"message"`
	Signature     common.Bytes96     `json:"signature"`
	XMSSSignature []byte             `json:"-"` // replaces Signature from PQ
	pq            bool
}

func (b *SignedBeaconBlockHeader) Static() bool {
	return true
}

func (b *SignedBeaconBlockHeader) MarshalJSON() ([]byte, error) {
	type plain SignedBeaconBlockHeader
	return json.Marshal(struct {
		*plain
		Signature hexutil.Bytes `json:"signature"`
	}{(*plain)(b), solid.SignatureJSON(b.Signature, b.XMSSSignature)})
}

// UnmarshalJSON takes the signature scheme from the signature length, as the JSON carries no fork version.
func (b *SignedBeaconBlockHeader) UnmarshalJSON(data []byte) error {
	type plain SignedBeaconBlockHeader
	aux := struct {
		*plain
		Signature json.RawMessage `json:"signature"`
	}{plain: (*plain)(b)}
	if err := json.Unmarshal(data, &aux); err != nil {
		return err
	}
	if aux.Signature == nil {
		return nil
	}
	var sig hexutil.Bytes
	if err := json.Unmarshal(aux.Signature, &sig); err != nil {
		return err
	}
	b.pq = len(sig) == clparams.XMSSSignatureSize
	return solid.UnmarshalSignatureJSON(signatureVersion(b.pq), aux.Signature, &b.Signature, &b.XMSSSignature)
}

func (b *SignedBeaconBlockHeader) EncodeSSZ(dst []byte) ([]byte, error) {
	sig, err := solid.EncodeSignatureField(signatureVersion(b.pq), &b.Signature, b.XMSSSignature)
	if err != nil {
		return nil, err
	}
	return ssz2.MarshalSSZ(dst, b.Header, sig)
}

func (b *SignedBeaconBlockHeader) DecodeSSZ(buf []byte, version int) error {
	b.Header = new(BeaconBlockHeader)
	b.pq = version >= int(clparams.IzarVersion)
	return ssz2.UnmarshalSSZ(buf, version, b.Header, solid.DecodeSignatureField(clparams.StateVersion(version), &b.Signature, &b.XMSSSignature))
}

func (b *SignedBeaconBlockHeader) HashSSZ() ([32]byte, error) {
	sig, err := solid.EncodeSignatureField(signatureVersion(b.pq), &b.Signature, b.XMSSSignature)
	if err != nil {
		return [32]byte{}, err
	}
	return merkle_tree.HashTreeRoot(b.Header, sig)
}

func (b *SignedBeaconBlockHeader) EncodingSizeSSZ() int {
	return b.Header.EncodingSizeSSZ() + solid.SignatureSize(signatureVersion(b.pq))
}
