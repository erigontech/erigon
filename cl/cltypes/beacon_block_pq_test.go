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
	"bytes"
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

// newPQTestBlock returns a PQ block with the PQ-only fields set: the XMSS signatures and the VRF proof, and one
// attestation.
func newPQTestBlock(t *testing.T) *SignedBeaconBlock {
	t.Helper()
	cfg := &clparams.MainnetBeaconConfig
	block := NewSignedBeaconBlock(cfg, clparams.IzarVersion)
	block.XMSSSignature = pqFill(clparams.XMSSSignatureSize, 1)
	block.Block.Body.VRFProof = (*VRFProof)(pqFill(clparams.VRFProofSize, 2))
	block.Block.Body.SignedExecutionPayloadBid.XMSSSignature = pqFill(clparams.XMSSSignatureSize, 3)
	attestation := &solid.Attestation{
		AggregationBits: solid.BitlistFromBytes([]byte{1}, int(cfg.MaxCommitteesPerSlot*cfg.MaxValidatorsPerCommittee)),
		Data:            &solid.AttestationData{},
		CommitteeBits:   solid.NewBitVector(int(cfg.MaxCommitteesPerSlot)),
	}
	attestation.SetVersion(clparams.IzarVersion)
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
	require.Equal(t, len(enc), proposerSlashingSize(clparams.IzarVersion))
}

func TestExecutionRequestsPQSSZ(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	requests := NewExecutionRequestsWithVersion(cfg, clparams.IzarVersion)
	requests.ValidatorPQRegistrations.Append(&solid.ValidatorPQRegistrationRequest{})
	requests.ValidatorPreregistrations.Append(&solid.ValidatorPreregistrationRequest{PubKey: common.Bytes40{1}, VrfRoot: common.Bytes40{2}})
	requests.BuilderPreregistrations.Append(&solid.BuilderPreregistrationRequest{PubKey: common.Bytes40{3}})
	requests.VoluntaryExits.Append(&solid.VoluntaryExitRequest{PubKey: common.Bytes40{4}})
	requests.VoluntaryExits.Append(&solid.VoluntaryExitRequest{PubKey: common.Bytes40{5}})
	requests.SweepThresholds.Append(&solid.SetSweepThresholdRequest{PubKey: common.Bytes40{6}, Threshold: 64_000_000_000})
	enc, err := requests.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, uint32(11*4), binary.LittleEndian.Uint32(enc), "all eleven lists are active at Izar")
	require.Equal(t, len(enc), requests.EncodingSizeSSZ())

	requests = NewExecutionRequestsWithVersion(cfg, clparams.GloasVersion)
	require.NoError(t, requests.DecodeSSZ(enc, int(clparams.IzarVersion)))
	out, err := requests.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, enc, out)
	var listRoots []any
	for _, list := range []interface{ HashSSZ() ([32]byte, error) }{
		requests.Deposits, requests.Withdrawals, requests.Consolidations, requests.BuilderDeposits, requests.BuilderExits,
		requests.ValidatorPQRegistrations, requests.BuilderPQRegistrations,
		requests.ValidatorPreregistrations, requests.BuilderPreregistrations, requests.VoluntaryExits, requests.SweepThresholds,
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
	require.Equal(t, 1, requests.SweepThresholds.Len())
	require.NoError(t, requests.validateForConfig(&clparams.MainnetBeaconConfig))

	clone := requests.Clone().(*ExecutionRequests)
	got, err = clone.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, root, got)

	require.NoError(t, requests.DecodeSSZ(hexutil.MustDecode("0x1400000014000000140000001400000014000000"), int(clparams.GloasVersion)))
	require.Nil(t, requests.VoluntaryExits)
	require.Nil(t, requests.SweepThresholds)

	requests = NewExecutionRequestsWithVersion(&clparams.MainnetBeaconConfig, clparams.IzarVersion)
	for range clparams.MainnetBeaconConfig.MaxVoluntaryExitRequestsPerPayload + 1 {
		requests.VoluntaryExits.Append(&solid.VoluntaryExitRequest{})
	}
	require.ErrorContains(t, requests.validateForConfig(&clparams.MainnetBeaconConfig), "voluntary exits")

	requests = NewExecutionRequestsWithVersion(&clparams.MainnetBeaconConfig, clparams.IzarVersion)
	for range clparams.MainnetBeaconConfig.MaxSetSweepThresholdRequestsPerPayload + 1 {
		requests.SweepThresholds.Append(&solid.SetSweepThresholdRequest{})
	}
	require.ErrorContains(t, requests.validateForConfig(&clparams.MainnetBeaconConfig), "sweep thresholds")
}

// The vectors come from the Izar pyspec: ExecutionRequests, get_execution_requests_list and
// compute_pre_fork_execution_requests_root.
func TestExecutionRequestsIzarVectors(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	requests := NewExecutionRequestsWithVersion(cfg, clparams.IzarVersion)
	requests.Deposits.Append(&solid.DepositRequest{PubKey: common.Bytes48(bytes.Repeat([]byte{1}, 48)), Amount: 7, Index: 3})
	requests.ValidatorPreregistrations.Append(&solid.ValidatorPreregistrationRequest{PubKey: common.Bytes40(bytes.Repeat([]byte{2}, 40)), VrfRoot: common.Bytes40(bytes.Repeat([]byte{3}, 40))})
	requests.BuilderPreregistrations.Append(&solid.BuilderPreregistrationRequest{PubKey: common.Bytes40(bytes.Repeat([]byte{4}, 40))})
	requests.VoluntaryExits.Append(&solid.VoluntaryExitRequest{PubKey: common.Bytes40(bytes.Repeat([]byte{5}, 40))})
	requests.SweepThresholds.Append(&solid.SetSweepThresholdRequest{SourceAddress: common.Address(bytes.Repeat([]byte{6}, 20)), PubKey: common.Bytes40(bytes.Repeat([]byte{7}, 40)), Threshold: 64_000_000_000})
	requests.SweepThresholds.Append(&solid.SetSweepThresholdRequest{SourceAddress: common.Address(bytes.Repeat([]byte{8}, 20)), PubKey: common.Bytes40(bytes.Repeat([]byte{9}, 40)), Threshold: 2048_000_000_000})

	enc, err := requests.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, "0x2c000000ec000000ec000000ec000000ec000000ec000000ec000000ec0000005c010000a4010000cc01000001010101010101010101010101010101010101010101010101010101010101010101010101010101010101010101010100000000000000000000000000000000000000000000000000000000000000000700000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000030000000000000002020202020202020202020202020202020202020202020202020202020202020202020202020202000000000000000000000000000000000000000000000000000000000000000003030303030303030303030303030303030303030303030303030303030303030303030303030303040404040404040404040404040404040404040404040404040404040404040404040404040404040000000000000000000000000000000000000000000000000000000000000000050505050505050505050505050505050505050505050505050505050505050505050505050505050606060606060606060606060606060606060606070707070707070707070707070707070707070707070707070707070707070707070707070707070080b2e60e000000080808080808080808080808080808080808080809090909090909090909090909090909090909090909090909090909090909090909090909090909000050d6dc010000", hexutil.Encode(enc))
	root, err := requests.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, "0x3dd0e6dfa741479fe407dfdb059b38c59de8d12ae9c26d7409aca5b2393b9bb9", hexutil.Encode(root[:]))

	list := GetExecutionRequestsList(cfg, requests)
	require.Len(t, list, 5)
	require.Equal(t, "0x0702020202020202020202020202020202020202020202020202020202020202020202020202020202000000000000000000000000000000000000000000000000000000000000000003030303030303030303030303030303030303030303030303030303030303030303030303030303", list[1].String())
	require.Equal(t, "0x08040404040404040404040404040404040404040404040404040404040404040404040404040404040000000000000000000000000000000000000000000000000000000000000000", list[2].String())
	require.Equal(t, "0x0905050505050505050505050505050505050505050505050505050505050505050505050505050505", list[3].String())
	require.Equal(t, "0x0a0606060606060606060606060606060606060606070707070707070707070707070707070707070707070707070707070707070707070707070707070080b2e60e000000080808080808080808080808080808080808080809090909090909090909090909090909090909090909090909090909090909090909090909090909000050d6dc010000", list[4].String())

	decoded, err := DecodeExecutionRequestsList(cfg, list, clparams.IzarVersion)
	require.NoError(t, err)
	decodedRoot, err := decoded.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, root, decodedRoot)
	_, err = DecodeExecutionRequestsList(cfg, list[4:], clparams.HezeVersion)
	require.ErrorContains(t, err, "sweep threshold request before izar")

	preFork := NewExecutionRequestsWithVersion(cfg, clparams.IzarVersion)
	preFork.Deposits.Append(&solid.DepositRequest{PubKey: common.Bytes48(bytes.Repeat([]byte{1}, 48)), Amount: 7, Index: 3})
	hezeRoot, err := preFork.ToHeze().HashSSZ()
	require.NoError(t, err)
	require.Equal(t, "0x3e2f5e2b8d764d079e0e967f1242cf0638092d277503843abfe763d8558f09ea", hexutil.Encode(hezeRoot[:]))
	izarRoot, err := preFork.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, "0x442a93fde059cd1b00b24caf59a2a1a490d3275b0073916af4a2bb6476f1d562", hexutil.Encode(izarRoot[:]))

	hezeRequests := NewExecutionRequestsWithVersion(cfg, clparams.HezeVersion)
	hezeRequests.Deposits.Append(&solid.DepositRequest{PubKey: common.Bytes48(bytes.Repeat([]byte{1}, 48)), Amount: 7, Index: 3})
	upgraded := hezeRequests.ToIzar()
	require.Equal(t, clparams.IzarVersion, upgraded.Version())
	require.Zero(t, upgraded.SweepThresholds.Len())
	upgradedRoot, err := upgraded.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, izarRoot, upgradedRoot)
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
	active := make([]bool, 13)
	for i := range active {
		active[i] = !slices.Contains([]int{1, 6, 7, 8, 9, 11}, i)
	}
	revealRoot := hexutil.MustDecode("0x6ef7ae789246a4ea57ebba40f1ed88a7613b8eb57fe2ced28776ee2c74b1569c")
	want, err := merkle_tree.ProgressiveContainerRoot(active,
		revealRoot, body.Graffiti[:], proposerSlashings[:], attesterSlashings[:], progressiveRoot(body.Attestations.HashSSZProgressive),
		body.SignedExecutionPayloadBid, body.ParentExecutionRequests)
	require.NoError(t, err)
	got, err := body.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, want, got)
}

// The roots come from pyspec: the body is the SSZ encoding of newPQTestBlock's body.
func TestPQBodyRootMatchesPyspec(t *testing.T) {
	body := newPQTestBlock(t).Block.Body
	vrfRoot, err := body.VRFProof.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, "0x6ef7ae789246a4ea57ebba40f1ed88a7613b8eb57fe2ced28776ee2c74b1569c", hexutil.Encode(vrfRoot[:]))
	root, err := body.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, "0x11b528efa8bb514d7299ab9ac8ae5d30569627e37ee2c959be7d4b7810ae0dd8", hexutil.Encode(root[:]))
}

func TestNewPQBodyHasTheEmptySelfBuildBidSignature(t *testing.T) {
	bid := NewBeaconBody(&clparams.MainnetBeaconConfig, clparams.IzarVersion).SignedExecutionPayloadBid
	require.Equal(t, make([]byte, clparams.XMSSSignatureSize), bid.XMSSSignature)
	enc, err := bid.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Len(t, enc, 4+clparams.XMSSSignatureSize+bid.Message.EncodingSizeSSZ())
}

func TestBuiltSignedBeaconBlockPQRoundTrip(t *testing.T) {
	block := NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.IzarVersion)
	_, err := block.HashSSZ()
	require.NoError(t, err)
	block.XMSSSignature = pqFill(clparams.XMSSSignatureSize, 1)
	block.Block.Body.SignedExecutionPayloadBid.XMSSSignature = pqFill(clparams.XMSSSignatureSize, 2)
	enc, err := block.EncodeSSZ(nil)
	require.NoError(t, err)

	decoded := NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.IzarVersion)
	require.NoError(t, decoded.DecodeSSZ(enc, int(clparams.IzarVersion)))
	require.Equal(t, block.Block.Body.SignedExecutionPayloadBid.XMSSSignature, decoded.Block.Body.SignedExecutionPayloadBid.XMSSSignature)
	want, err := block.HashSSZ()
	require.NoError(t, err)
	got, err := decoded.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, want, got)
	require.Equal(t, hexutil.MustDecode("0x246d743da069b435afec53fb50cf6f1db47d5d503aab3920cf489c6becf60a08"), got[:])
	header, err := block.SignedBeaconBlockHeader().EncodeSSZ(nil)
	require.NoError(t, err)
	require.Len(t, header, 112+clparams.XMSSSignatureSize)
}
