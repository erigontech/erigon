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
	"github.com/erigontech/erigon/common/hexutil"
)

// Vectors are computed by an independent Python SSZ reference from the Izar spec containers.
const (
	pqAttestationDataHex    = "0x09000000000000000000000000000000101112131415161718191a1b1c1d1e1f202122232425262728292a2b2c2d2e2f0100000000000000303132333435363738393a3b3c3d3e3f404142434445464748494a4b4c4d4e4f0200000000000000505152535455565758595a5b5c5d5e5f606162636465666768696a6b6c6d6e6f"
	pqAttestationSSZSHA256  = "0xebd9aa73d80db5b1a67c0e86a5b6a0b5aec348aceda089766c5ccf2f55842008"
	pqAttestationRoot       = "0xc2ccdc7616d4a50c49bdfb9ddf9dc187a9b76ac3c2a7013dcfed88600f3229f8"
	pqAttestationHeaderTail = "0x08000000000000008204"
)

func pqAttestationSSZBytes() []byte {
	data := hexutil.MustDecode(pqAttestationDataHex)
	tail := hexutil.MustDecode(pqAttestationHeaderTail)
	committeeBits := tail[:8]
	aggBits := tail[8:]
	aggOffset := uint32(4 + len(data) + 4 + len(committeeBits))
	sigOffset := aggOffset + uint32(len(aggBits))
	enc := binary.LittleEndian.AppendUint32(nil, aggOffset)
	enc = append(enc, data...)
	enc = binary.LittleEndian.AppendUint32(enc, sigOffset)
	enc = append(enc, committeeBits...)
	enc = append(enc, aggBits...)
	enc = append(enc, pqFill(clparams.XMSSSignatureSize, 0x21)...)
	enc = append(enc, pqFill(clparams.XMSSSignatureSize, 0x42)...)
	return enc
}

func TestAttestationPQSSZ(t *testing.T) {
	enc := pqAttestationSSZBytes()
	require.Equal(t, 4674, len(enc))
	require.Equal(t, pqAttestationSSZSHA256, hexutil.Encode(func() []byte { s := sha256.Sum256(enc); return s[:] }()))
	mainnet := clparams.MainnetBeaconConfig
	for name, cfg := range map[string]*clparams.BeaconChainConfig{"no config": nil, "mainnet": &mainnet} {
		t.Run(name, func(t *testing.T) {
			a := &Attestation{}
			require.NoError(t, a.DecodeSSZStrictWithConfig(enc, int(clparams.IzarVersion), cfg))
			require.Equal(t, 64, a.CommitteeBits.BitCap())
			require.Equal(t, []int{3}, a.CommitteeBits.GetOnIndices())
			require.Equal(t, 10, a.AggregationBits.Bits())
			require.Equal(t, 2, a.AggregationBits.SetBitCount())
			require.Equal(t, uint64(9), a.Data.Slot)
			require.Equal(t, 2, a.XMSSSignatures.Len())
			require.Equal(t, len(enc), a.EncodingSizeSSZ())

			out, err := a.EncodeSSZ(nil)
			require.NoError(t, err)
			require.Equal(t, enc, out)

			root, err := a.HashSSZ()
			require.NoError(t, err)
			require.Equal(t, common.HexToHash(pqAttestationRoot), common.Hash(root))

			require.NoError(t, a.ValidateForConfig(&mainnet, clparams.IzarVersion))
			require.Equal(t, common.HexToHash(pqAttestationRoot), common.Hash(mustHash(t, a.Copy())))

			jsonBytes, err := json.Marshal(a)
			require.NoError(t, err)
			decoded := &Attestation{}
			decoded.SetVersion(clparams.IzarVersion)
			require.NoError(t, json.Unmarshal(jsonBytes, decoded))
			require.Equal(t, common.HexToHash(pqAttestationRoot), common.Hash(mustHash(t, decoded)))
		})
	}
}

func mustHash(t *testing.T, o interface{ HashSSZ() ([32]byte, error) }) [32]byte {
	t.Helper()
	root, err := o.HashSSZ()
	require.NoError(t, err)
	return root
}

func pqFill(n int, start byte) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = start + byte(i)
	}
	return b
}

func TestSingleAttestationPQSSZ(t *testing.T) {
	data := hexutil.MustDecode(pqAttestationDataHex)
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
	data := hexutil.MustDecode(pqAttestationDataHex)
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
	single := &SingleAttestation{CommitteeIndex: 63, Data: &AttestationData{}}

	att, err := single.ToAttestation(3, 8, &cfg)
	require.NoError(t, err)
	require.Equal(t, int(cfg.MaxCommitteesPerSlot), att.CommitteeBits.BitCap())
	require.True(t, att.CommitteeBits.GetBitAt(63))
	require.NoError(t, att.ValidateForConfig(&cfg, clparams.IzarVersion))

	single.CommitteeIndex = 64
	_, err = single.ToAttestation(3, 8, &cfg)
	require.Error(t, err)
}
