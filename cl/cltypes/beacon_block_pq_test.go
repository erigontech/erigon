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
	"encoding/binary"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/merkle_tree"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
)

// newPQTestBlock returns a PQ block with the PQ-only fields set: the XMSS signatures, the VRF proof, the block proof
// and one attestation.
func newPQTestBlock(t *testing.T) *SignedBeaconBlock {
	t.Helper()
	cfg := &clparams.MainnetBeaconConfig
	block := NewSignedBeaconBlock(cfg, clparams.PQVersion)
	block.XMSSSignature = pqFill(clparams.XMSSSignatureSize, 1)
	block.Block.Body.VRFProof = (*VRFProof)(pqFill(clparams.VRFProofSize, 2))
	block.Block.Body.SignedExecutionPayloadBid.XMSSSignature = pqFill(clparams.XMSSSignatureSize, 3)
	require.NoError(t, block.Block.Body.Proof.SetBytes(pqFill(64, 4)))
	attestation := &solid.Attestation{
		AggregationBits: solid.BitlistFromBytes([]byte{1}, int(cfg.MaxCommitteesPerSlotPQ*cfg.MaxValidatorsPerCommittee)),
		Data:            &solid.AttestationData{},
		CommitteeBits:   solid.NewBitVector(int(cfg.MaxCommitteesPerSlotPQ)),
	}
	attestation.SetVersion(clparams.PQVersion)
	block.Block.Body.Attestations.Append(attestation)
	return block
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
		"58a6a6d8080c41975a1df70b559aed4640cf0d6582862f5df4e5d53f6adbae86",
		"0x2fb195b4ede4aacd638c7ef740507a548a43b93773141a16d201bc89eb7e06a5")
}

func TestProposerSlashingPQSSZ(t *testing.T) {
	enc := append(pqSignedHeaderSSZ(0xD0), pqSignedHeaderSSZ(0xE0)...)
	checkPQSSZ(t, &ProposerSlashing{}, enc,
		"d19aeaf02e8b759dd251d69f3bb21a9941bcecc17af98324aa3553cdac5314fe",
		"0xb01bf8e191d4da4d85ce9035d6df79e2777325ef553e9b552aedf0ce672010d6")
	require.Equal(t, len(enc), proposerSlashingSize(clparams.PQVersion))
}

func TestExecutionRequestsPQSSZ(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	requests := NewExecutionRequestsWithVersion(cfg, clparams.PQVersion)
	requests.ValidatorPQRegistrations.Append(&solid.ValidatorPQRegistrationRequest{})
	requests.ValidatorPreregistrations.Append(&solid.ValidatorPreregistrationRequest{PubKey: common.Bytes40{1}, VrfRoot: common.Bytes40{2}})
	requests.BuilderPreregistrations.Append(&solid.BuilderPreregistrationRequest{PubKey: common.Bytes40{3}})
	requests.VoluntaryExits.Append(&solid.VoluntaryExitRequest{PubKey: common.Bytes40{4}})
	requests.VoluntaryExits.Append(&solid.VoluntaryExitRequest{PubKey: common.Bytes40{5}})
	enc, err := requests.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, uint32(10*4), binary.LittleEndian.Uint32(enc), "all ten lists are active at PQ")
	require.Equal(t, len(enc), requests.EncodingSizeSSZ())

	requests = NewExecutionRequestsWithVersion(cfg, clparams.GloasVersion)
	require.NoError(t, requests.DecodeSSZ(enc, int(clparams.PQVersion)))
	out, err := requests.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, enc, out)
	var listRoots []any
	for _, list := range []interface{ HashSSZ() ([32]byte, error) }{
		requests.Deposits, requests.Withdrawals, requests.Consolidations, requests.BuilderDeposits, requests.BuilderExits,
		requests.ValidatorPQRegistrations, requests.BuilderPQRegistrations,
		requests.ValidatorPreregistrations, requests.BuilderPreregistrations, requests.VoluntaryExits,
	} {
		root, err := list.HashSSZ()
		require.NoError(t, err)
		listRoots = append(listRoots, root[:])
	}
	root, err := merkle_tree.ProgressiveContainerRootAll(listRoots...)
	require.NoError(t, err)
	got, err := requests.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, root, got)
	require.Equal(t, 1, requests.ValidatorPQRegistrations.Len())
	require.Equal(t, 1, requests.ValidatorPreregistrations.Len())
	require.Equal(t, 1, requests.BuilderPreregistrations.Len())
	require.Equal(t, 2, requests.VoluntaryExits.Len())
	require.NoError(t, requests.validateForConfig(&clparams.MainnetBeaconConfig))

	clone := requests.Clone().(*ExecutionRequests)
	got, err = clone.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, root, got)

	require.NoError(t, requests.DecodeSSZ(hexutil.MustDecode("0x1400000014000000140000001400000014000000"), int(clparams.GloasVersion)))
	require.Nil(t, requests.VoluntaryExits)

	requests = NewExecutionRequestsWithVersion(&clparams.MainnetBeaconConfig, clparams.PQVersion)
	for range clparams.MainnetBeaconConfig.MaxVoluntaryExitRequestsPerPayload + 1 {
		requests.VoluntaryExits.Append(&solid.VoluntaryExitRequest{})
	}
	require.ErrorContains(t, requests.validateForConfig(&clparams.MainnetBeaconConfig), "voluntary exits")
}

func TestPQBodyRootSkipsRemovedFields(t *testing.T) {
	body := newPQTestBlock(t).Block.Body
	progressiveRoot := func(f func(func(*solid.Attestation) ([32]byte, error)) ([32]byte, error)) []byte {
		root, err := f(func(att *solid.Attestation) ([32]byte, error) { return att.HashSSZProgressive() })
		require.NoError(t, err)
		return root[:]
	}
	proposerSlashings, err := body.ProposerSlashings.HashSSZProgressive(nil)
	require.NoError(t, err)
	attesterSlashings, err := body.AttesterSlashings.HashSSZProgressive(func(s *AttesterSlashing) ([32]byte, error) { return s.HashSSZProgressive() })
	require.NoError(t, err)
	active := make([]bool, 14)
	for i := range active {
		active[i] = !slices.Contains([]int{1, 6, 7, 8, 9, 11}, i)
	}
	revealRoot := hexutil.MustDecode("0x6ef7ae789246a4ea57ebba40f1ed88a7613b8eb57fe2ced28776ee2c74b1569c")
	want, err := merkle_tree.ProgressiveContainerRoot(active,
		revealRoot, body.Graffiti[:], proposerSlashings[:], attesterSlashings[:], progressiveRoot(body.Attestations.HashSSZProgressive),
		body.SignedExecutionPayloadBid, body.ParentExecutionRequests, body.Proof)
	require.NoError(t, err)
	got, err := body.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, want, got)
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
	require.Equal(t, hexutil.MustDecode("0x85bfbd4c05b35179e8616efac125ceb75b9b9bd2de9647ff0a6f0d0b103d79bf"), got[:])
	header, err := block.SignedBeaconBlockHeader().EncodeSSZ(nil)
	require.NoError(t, err)
	require.Len(t, header, 112+clparams.XMSSSignatureSize)
}
