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
	_ "embed"
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
)

// Blocks and an envelope from a PQ network; the expected roots come from its beacon API.
var (
	//go:embed testdata/pq/block_1.ssz
	pqBlock1 []byte
	//go:embed testdata/pq/block_52.ssz
	pqBlock52 []byte
	//go:embed testdata/pq/envelope_1.ssz
	pqEnvelope1 []byte
)

func decodePQBlock(t *testing.T, enc []byte, root, bodyRoot string) *SignedBeaconBlock {
	t.Helper()
	block := NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.PQVersion)
	require.NoError(t, block.DecodeSSZ(enc, int(clparams.PQVersion)))
	got, err := block.Block.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, common.HexToHash(root), common.Hash(got))
	got, err = block.Block.Body.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, common.HexToHash(bodyRoot), common.Hash(got))
	out, err := block.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, enc, out)
	return block
}

func TestSignedBeaconBlockPQ(t *testing.T) {
	block := decodePQBlock(t, pqBlock1, "0xd488013568c30473721c5de50ce43bf0ed7aed035b5ddc2708ade196ec6bef87", "0x22cebdf863e96170954ea2b7303556158ff0a8e1dc2ba5e435854b4cc4fdece6")
	require.Equal(t, 0, block.Block.Body.Proof.Len())

	block = decodePQBlock(t, pqBlock52, "0x5fe555fe5f6e39e47b391ae969415b58ff649bc499f4598acd6e866ac9464454", "0xa413ab51a60df40a287e9c889b57201fa77028450b784512e8bca7595232cad1")
	require.Positive(t, block.Block.Body.Attestations.Len())
	require.Positive(t, block.Block.Body.Proof.Len())
	require.Len(t, block.XMSSSignature, clparams.XMSSSignatureSize)

	header := block.SignedBeaconBlockHeader()
	enc, err := header.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Len(t, enc, 112+clparams.XMSSSignatureSize)
}

func TestSignedExecutionPayloadEnvelopePQ(t *testing.T) {
	block := NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.PQVersion)
	require.NoError(t, block.DecodeSSZ(pqBlock1, int(clparams.PQVersion)))
	blockRoot, err := block.Block.HashSSZ()
	require.NoError(t, err)

	env := &SignedExecutionPayloadEnvelope{Message: NewExecutionPayloadEnvelopeWithVersion(&clparams.MainnetBeaconConfig, clparams.PQVersion)}
	require.NoError(t, env.DecodeSSZ(pqEnvelope1, int(clparams.PQVersion)))
	require.Equal(t, common.Hash(blockRoot), env.Message.BeaconBlockRoot)
	requestsRoot, err := env.Message.ExecutionRequests.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, block.Block.Body.SignedExecutionPayloadBid.Message.ExecutionRequestsRoot, common.Hash(requestsRoot))
	require.Equal(t, len(pqEnvelope1), env.EncodingSizeSSZ())
	out, err := env.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, pqEnvelope1, out)
}

func pqSignedHeaderSSZ(bodyByte byte) []byte {
	enc := binary.LittleEndian.AppendUint64(nil, 7)
	enc = binary.LittleEndian.AppendUint64(enc, 3)
	enc = append(enc, pqFill(32, 0xB0)...)
	enc = append(enc, pqFill(32, 0xC0)...)
	enc = append(enc, pqFill(32, bodyByte)...)
	return append(enc, pqFill(clparams.XMSSSignatureSize, 0x90)...)
}

func TestSignedBeaconBlockHeaderPQSSZ(t *testing.T) {
	checkPQSSZ(t, &SignedBeaconBlockHeader{}, pqSignedHeaderSSZ(0xD0),
		"89a8719ccd15856c7ea9d998c532a238732358dfb697844e8e73c8ac42827308",
		"0x94190842a47e39e9dd2b49e24e74069b58df033d77588208453a03ab25124d72")
}

func TestProposerSlashingPQSSZ(t *testing.T) {
	enc := append(pqSignedHeaderSSZ(0xD0), pqSignedHeaderSSZ(0xE0)...)
	checkPQSSZ(t, &ProposerSlashing{}, enc,
		"5597566a30dc69f6cec4f285628e9db44af6b15730599469f477f0c319d46cc9",
		"0x12dd7494f37e78a7b9a97e2b978b6d67f0e3ebab808408103b58d6e8dfca5d84")
	require.Equal(t, len(enc), proposerSlashingSize(clparams.PQVersion))
}

const pqExecutionRequestsSSZ = "0x20000000200000006c0000006c0000006c0000006c000000cc0000000c01000002030405060708090a0b0c0d0e0f10111213141512131415161718191a1b1c1d1e1f202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f4041ea030000000000000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f404142434445464748494a4b4c4d4e4f505152535455565758595a5b5c5d5e5f6005060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f4041424344090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f202122232425262728999a9b9c9d9e9fa0a1a2a3a4a5a6a7a8a9aaabacadaeafb0b1b2b3b4b5b6b7b8"

func TestExecutionRequestsPQSSZ(t *testing.T) {
	enc := hexutil.MustDecode(pqExecutionRequestsSSZ)
	const root = "0x7a4afdb8ced1df043af8f23230ef52281201efc943446de5151acf5211af4ecb"
	requests := NewExecutionRequestsWithVersion(&clparams.MainnetBeaconConfig, clparams.GloasVersion)
	require.NoError(t, requests.DecodeSSZ(enc, int(clparams.PQVersion)))
	require.Equal(t, len(enc), requests.EncodingSizeSSZ())
	out, err := requests.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, enc, out)
	got, err := requests.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, common.HexToHash(root), common.Hash(got))
	require.Equal(t, 1, requests.ValidatorPreregistrations.Len())
	require.Equal(t, 1, requests.BuilderPreregistrations.Len())
	require.Equal(t, 2, requests.VoluntaryExits.Len())
	require.NoError(t, requests.validateForConfig(&clparams.MainnetBeaconConfig))

	clone := requests.Clone().(*ExecutionRequests)
	got, err = clone.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, common.HexToHash(root), common.Hash(got))

	require.NoError(t, requests.DecodeSSZ(hexutil.MustDecode("0x1400000014000000140000001400000014000000"), int(clparams.GloasVersion)))
	require.Nil(t, requests.VoluntaryExits)

	requests = NewExecutionRequestsWithVersion(&clparams.MainnetBeaconConfig, clparams.PQVersion)
	for range clparams.MainnetBeaconConfig.MaxVoluntaryExitRequestsPerPayload + 1 {
		requests.VoluntaryExits.Append(&solid.VoluntaryExitRequest{})
	}
	require.ErrorContains(t, requests.validateForConfig(&clparams.MainnetBeaconConfig), "voluntary exits")
}

func TestNewPQBodyHasTheEmptySelfBuildBidSignature(t *testing.T) {
	bid := NewBeaconBody(&clparams.MainnetBeaconConfig, clparams.PQVersion).SignedExecutionPayloadBid
	require.Equal(t, make([]byte, clparams.XMSSSignatureSize), bid.XMSSSignature)
	enc, err := bid.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Len(t, enc, 4+clparams.XMSSSignatureSize+bid.Message.EncodingSizeSSZ())
}

func TestBuiltSignedBeaconBlockPQRoundTrip(t *testing.T) {
	block := NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.PQVersion)
	_, err := block.HashSSZ()
	require.NoError(t, err)
	block.XMSSSignature = pqFill(clparams.XMSSSignatureSize, 1)
	block.Block.Body.SignedExecutionPayloadBid.XMSSSignature = pqFill(clparams.XMSSSignatureSize, 2)
	enc, err := block.EncodeSSZ(nil)
	require.NoError(t, err)

	decoded := NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.PQVersion)
	require.NoError(t, decoded.DecodeSSZ(enc, int(clparams.PQVersion)))
	require.Equal(t, block.Block.Body.SignedExecutionPayloadBid.XMSSSignature, decoded.Block.Body.SignedExecutionPayloadBid.XMSSSignature)
	want, err := block.HashSSZ()
	require.NoError(t, err)
	got, err := decoded.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, want, got)

	block.Block.Body.VRFProof = block.Block.Body.VRFProof[1:]
	_, err = block.EncodeSSZ(nil)
	require.ErrorIs(t, err, errVRFProofSize)
	_, err = block.Block.Body.HashSSZ()
	require.ErrorIs(t, err, errVRFProofSize)
}
