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
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/clonable"
	"github.com/erigontech/erigon/common/hexutil"
)

// Vectors are computed by an SSZ reference written in Python from the PQ spec containers.
const (
	pqAttestationSSZ  = "0x8600000009000000000000000000000000000000101112131415161718191a1b1c1d1e1f202122232425262728292a2b2c2d2e2f0100000000000000303132333435363738393a3b3c3d3e3f404142434445464748494a4b4c4d4e4f0200000000000000505152535455565758595a5b5c5d5e5f606162636465666768696a6b6c6d6e6f08008204"
	pqAttestationRoot = "0x633f99c2edd7ed1ad791258dcccb3ee3b41b0885ebe4b010b7aadd6679520abf"
)

func TestAttestationPQSSZ(t *testing.T) {
	enc := hexutil.MustDecode(pqAttestationSSZ)
	mainnet := clparams.MainnetBeaconConfig
	for name, cfg := range map[string]*clparams.BeaconChainConfig{"no config": nil, "mainnet": &mainnet} {
		t.Run(name, func(t *testing.T) {
			a := &Attestation{}
			require.NoError(t, a.DecodeSSZStrictWithConfig(enc, int(clparams.IzarVersion), cfg))
			require.Equal(t, 16, a.CommitteeBits.BitCap())
			require.Equal(t, []int{3}, a.CommitteeBits.GetOnIndices())
			require.Equal(t, 10, a.AggregationBits.Bits())
			require.Equal(t, uint64(9), a.Data.Slot)
			require.Equal(t, len(enc), a.EncodingSizeSSZ())

			out, err := a.EncodeSSZ(nil)
			require.NoError(t, err)
			require.Equal(t, enc, out)

			root, err := a.HashSSZ()
			require.NoError(t, err)
			require.Equal(t, common.HexToHash(pqAttestationRoot), common.Hash(root))

			require.NoError(t, a.ValidateForConfig(&mainnet, clparams.IzarVersion))
			require.Equal(t, common.HexToHash(pqAttestationRoot), common.Hash(mustHash(t, a.Copy())))
		})
	}
}

func TestAttestationPQRejectsGloasCommitteeBitsWidth(t *testing.T) {
	enc := hexutil.MustDecode(pqAttestationSSZ)
	mainnet := clparams.MainnetBeaconConfig
	a := &Attestation{}
	require.NoError(t, a.DecodeSSZWithConfig(enc, int(clparams.IzarVersion), &mainnet))
	a.CommitteeBits = NewBitVector(int(mainnet.MaxCommitteesPerSlot))
	require.Error(t, a.ValidateForConfig(&mainnet, clparams.IzarVersion))
}

func mustHash(t *testing.T, o interface{ HashSSZ() ([32]byte, error) }) [32]byte {
	t.Helper()
	root, err := o.HashSSZ()
	require.NoError(t, err)
	return root
}

type pqStaticSSZ interface {
	EncodeSSZ([]byte) ([]byte, error)
	DecodeSSZ([]byte, int) error
	EncodingSizeSSZ() int
	HashSSZ() ([32]byte, error)
	Clone() clonable.Clonable
	Static() bool
}

func TestPQRequestAndPreregistrationSSZ(t *testing.T) {
	tests := []struct {
		name string
		obj  pqStaticSSZ
		ssz  string
		root string
	}{
		{
			name: "ValidatorPreregistrationRequest",
			obj:  &ValidatorPreregistrationRequest{},
			ssz:  "0x0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f404142434445464748494a4b4c4d4e4f505152535455565758595a5b5c5d5e5f606162636465666768696a6b6c6d6e6f70",
			root: "0xe5ce196aa8689e48df5838db49b9f6e547006f1673531e3cf215de8c38c74804",
		},
		{
			name: "BuilderPreregistrationRequest",
			obj:  &BuilderPreregistrationRequest{},
			ssz:  "0x0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f404142434445464748",
			root: "0x95791d637b2c63e241fbcabe1ae842b04b92fa27e0720f58b91d144da816a090",
		},
		{
			name: "ValidatorPreregistration",
			obj:  &ValidatorPreregistration{},
			ssz:  "0x0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f404142434445464748494a4b4c4d4e4f505152535455565758595a5b5c5d5e5f606162636465666768696a6b6c6d6e6f700900040000000000",
			root: "0x77cc73639e7eabd046e3990975b68bb8ea79a6d9ae42573acc95ec05b01bc13e",
		},
		{
			name: "BuilderPreregistration",
			obj:  &BuilderPreregistration{},
			ssz:  "0x0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f4041424344454647480900040000000000",
			root: "0x8573286097af891ad80ecf0a50576a1fe018e0ecf1867d0667cebfb23d10378c",
		},
		{
			name: "VoluntaryExitRequest",
			obj:  &VoluntaryExitRequest{},
			ssz:  "0x0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f202122232425262728",
			root: "0xcec6211f5064bcf55b9905847d1e4356ad6168ff0bc1dd49e8a90cfdae0899a9",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			enc := hexutil.MustDecode(tt.ssz)
			require.True(t, tt.obj.Static())
			require.Equal(t, len(enc), tt.obj.EncodingSizeSSZ())
			require.NoError(t, tt.obj.DecodeSSZ(enc, int(clparams.IzarVersion)))
			out, err := tt.obj.EncodeSSZ(nil)
			require.NoError(t, err)
			require.Equal(t, enc, out)
			require.Equal(t, common.HexToHash(tt.root), common.Hash(mustHash(t, tt.obj)))
			require.Error(t, tt.obj.Clone().(pqStaticSSZ).DecodeSSZ(enc[1:], int(clparams.IzarVersion)))
		})
	}
}

func pqFill(n int, start byte) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = start + byte(i)
	}
	return b
}

func TestSingleAttestationPQSSZ(t *testing.T) {
	data := hexutil.MustDecode(pqAttestationSSZ)[4 : 4+AttestationDataSize]
	enc := binary.LittleEndian.AppendUint64(nil, 5)
	enc = binary.LittleEndian.AppendUint64(enc, 1234)
	enc = append(append(enc, data...), pqFill(clparams.XMSSSignatureSize, 0x90)...)
	require.Equal(t, "19883f95fc8d5524685e5e90a6dc73af96b7e7b8ffdad98f01fdd995af9ee27e", fmt.Sprintf("%x", sha256.Sum256(enc)))

	s := &SingleAttestation{}
	require.NoError(t, s.DecodeSSZ(enc, int(clparams.IzarVersion)))
	require.Equal(t, uint64(5), s.CommitteeIndex)
	require.Equal(t, uint64(1234), s.AttesterIndex)
	require.Equal(t, uint64(9), s.Data.Slot)
	require.Equal(t, len(enc), s.EncodingSizeSSZ())
	out, err := s.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, enc, out)
	require.Equal(t, common.HexToHash("0x261ff8b5a65143d1d18d3169c7a62cdd29556963e1a8900fa1766a8805fc9151"), common.Hash(mustHash(t, s)))

	require.Error(t, s.Clone().(*SingleAttestation).DecodeSSZ(enc[:len(enc)-1], int(clparams.IzarVersion)))

	s.XMSSSignature = s.XMSSSignature[1:]
	_, err = s.EncodeSSZ(nil)
	require.Error(t, err)
}

func TestSingleAttestationPQJSON(t *testing.T) {
	data := hexutil.MustDecode(pqAttestationSSZ)[4 : 4+AttestationDataSize]
	enc := binary.LittleEndian.AppendUint64(nil, 5)
	enc = binary.LittleEndian.AppendUint64(enc, 1234)
	enc = append(append(enc, data...), pqFill(clparams.XMSSSignatureSize, 0x90)...)
	s := &SingleAttestation{}
	require.NoError(t, s.DecodeSSZ(enc, int(clparams.IzarVersion)))
	out, err := json.Marshal(s)
	require.NoError(t, err)
	var got map[string]any
	require.NoError(t, json.Unmarshal(out, &got))
	require.Equal(t, hexutil.Encode(s.XMSSSignature), got["signature"])

	decoded := &SingleAttestation{}
	decoded.SetVersion(clparams.IzarVersion)
	require.NoError(t, json.Unmarshal(out, decoded))
	reencoded, err := decoded.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, enc, reencoded)

	bls := &SingleAttestation{}
	bls.SetVersion(clparams.IzarVersion)
	got["signature"] = hexutil.Encode(make([]byte, 96))
	blsJSON, err := json.Marshal(got)
	require.NoError(t, err)
	require.Error(t, json.Unmarshal(blsJSON, bls))
}

func TestSingleAttestationToAttestationPQ(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch = 0, 0, 0, 0
	cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch, cfg.HezeForkEpoch, cfg.IzarForkEpoch = 0, 0, 0, 0, 0
	single := &SingleAttestation{CommitteeIndex: 15, Data: &AttestationData{}}

	att, err := single.ToAttestation(3, 8, &cfg)
	require.NoError(t, err)
	require.Equal(t, int(cfg.MaxCommitteesPerSlotPQ), att.CommitteeBits.BitCap())
	require.True(t, att.CommitteeBits.GetBitAt(15))
	require.NoError(t, att.ValidateForConfig(&cfg, clparams.IzarVersion))

	single.CommitteeIndex = 16
	_, err = single.ToAttestation(3, 8, &cfg)
	require.Error(t, err)
}
