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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/common/ssz"
)

func newHezeBid(t *testing.T) *ExecutionPayloadBid {
	t.Helper()
	body := NewBeaconBody(&clparams.MainnetBeaconConfig, clparams.HezeVersion)
	bid := body.SignedExecutionPayloadBid.Message
	require.NotNil(t, bid.InclusionListBits)
	require.NoError(t, bid.InclusionListBits.SetBitAt(3, true))
	bid.Slot = 7
	return bid
}

func TestHezeBidSSZ(t *testing.T) {
	bid := newHezeBid(t)
	encoded, err := bid.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, bid.EncodingSizeSSZ(), len(encoded))
	require.Equal(t, []byte{0x08, 0x00}, encoded[len(encoded)-2:])

	decoded := &ExecutionPayloadBid{}
	require.NoError(t, decoded.DecodeSSZ(encoded, int(clparams.HezeVersion)))
	require.True(t, decoded.InclusionListBits.GetBitAt(3))
	require.Equal(t, uint64(7), decoded.Slot)

	root, err := bid.HashSSZ()
	require.NoError(t, err)
	decodedRoot, err := decoded.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, root, decodedRoot)

	empty := bid.Copy()
	empty.InclusionListBits = solid.NewBitVector(clparams.InclusionListCommitteeSize)
	emptyRoot, err := empty.HashSSZ()
	require.NoError(t, err)
	require.NotEqual(t, root, emptyRoot)

	gloas := bid.Copy()
	gloas.InclusionListBits = nil
	gloasEncoded, err := gloas.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, len(gloasEncoded)+2, len(encoded))
	gloasDecoded := &ExecutionPayloadBid{}
	require.NoError(t, gloasDecoded.DecodeSSZ(gloasEncoded, int(clparams.GloasVersion)))
	require.Nil(t, gloasDecoded.InclusionListBits)
}

func TestHezeBidCopyKeepsInclusionListBits(t *testing.T) {
	bid := newHezeBid(t)
	copied := bid.Copy()
	require.True(t, copied.InclusionListBits.GetBitAt(3))
	require.NoError(t, copied.InclusionListBits.SetBitAt(4, true))
	require.False(t, bid.InclusionListBits.GetBitAt(4))
}

func TestHezeBeaconBodyDropsEth1Fields(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	gloas := NewBeaconBody(cfg, clparams.GloasVersion)
	heze := NewBeaconBody(cfg, clparams.HezeVersion)

	gloasEncoded, err := gloas.EncodeSSZ(nil)
	require.NoError(t, err)
	encoded, err := heze.EncodeSSZ(nil)
	require.NoError(t, err)
	// eth1_data (72 bytes) and the deposits offset (4 bytes) are gone, inclusion_list_bits adds 2 bytes.
	require.Equal(t, len(gloasEncoded)-72-4+2, len(encoded))

	root, err := heze.HashSSZ()
	require.NoError(t, err)
	heze.Eth1Data = &Eth1Data{DepositCount: 5}
	heze.rootCache = nil
	changedRoot, err := heze.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, root, changedRoot)

	gloasRoot, err := gloas.HashSSZ()
	require.NoError(t, err)
	require.NotEqual(t, root, gloasRoot)

	changedEncoded, err := heze.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, encoded, changedEncoded)

	for _, decode := range []func(*BeaconBody) error{
		func(b *BeaconBody) error { return b.DecodeSSZ(encoded, int(clparams.HezeVersion)) },
		func(b *BeaconBody) error { return b.DecodeSSZStrict(encoded, int(clparams.HezeVersion)) },
	} {
		decoded := NewBeaconBody(cfg, clparams.HezeVersion)
		require.NoError(t, decode(decoded))
		decodedRoot, err := decoded.HashSSZ()
		require.NoError(t, err)
		require.Equal(t, root, decodedRoot)
	}
}

func TestHezeBeaconBodyJSON(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	body := NewBeaconBody(cfg, clparams.HezeVersion)
	require.NoError(t, body.SignedExecutionPayloadBid.Message.InclusionListBits.SetBitAt(1, true))

	encoded, err := json.Marshal(body)
	require.NoError(t, err)
	var fields map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(encoded, &fields))
	require.NotContains(t, fields, "eth1_data")
	require.NotContains(t, fields, "deposits")
	require.Contains(t, string(fields["signed_execution_payload_bid"]), `"inclusion_list_bits":"0x0200"`)

	decoded := NewBeaconBody(cfg, clparams.HezeVersion)
	require.NoError(t, json.Unmarshal(encoded, decoded))
	want, err := body.HashSSZ()
	require.NoError(t, err)
	got, err := decoded.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, want, got)

	gloasEncoded, err := json.Marshal(NewBeaconBody(cfg, clparams.GloasVersion))
	require.NoError(t, err)
	require.Contains(t, string(gloasEncoded), `"eth1_data"`)
	require.NotContains(t, string(gloasEncoded), "inclusion_list_bits")
}

func marshalBodyFields(t *testing.T, version clparams.StateVersion) map[string]any {
	t.Helper()
	encoded, err := json.Marshal(NewBeaconBody(&clparams.MainnetBeaconConfig, version))
	require.NoError(t, err)
	var fields map[string]any
	require.NoError(t, json.Unmarshal(encoded, &fields))
	return fields
}

func unmarshalBody(t *testing.T, version clparams.StateVersion, fields map[string]any) error {
	t.Helper()
	encoded, err := json.Marshal(fields)
	require.NoError(t, err)
	return json.Unmarshal(encoded, NewBeaconBody(&clparams.MainnetBeaconConfig, version))
}

func TestBeaconBodyJSONInclusionListBitsFollowFork(t *testing.T) {
	bidMessage := func(fields map[string]any) map[string]any {
		return fields["signed_execution_payload_bid"].(map[string]any)["message"].(map[string]any)
	}

	gloas := marshalBodyFields(t, clparams.GloasVersion)
	require.NoError(t, unmarshalBody(t, clparams.GloasVersion, gloas))
	bidMessage(gloas)["inclusion_list_bits"] = "0x0000"
	require.Error(t, unmarshalBody(t, clparams.GloasVersion, gloas))

	heze := marshalBodyFields(t, clparams.HezeVersion)
	require.NoError(t, unmarshalBody(t, clparams.HezeVersion, heze))
	bidMessage(heze)["inclusion_list_bits"] = nil
	require.Error(t, unmarshalBody(t, clparams.HezeVersion, heze))
	delete(bidMessage(heze), "inclusion_list_bits")
	require.Error(t, unmarshalBody(t, clparams.HezeVersion, heze))
}

func TestHezeBeaconBodyJSONRejectsRemovedFields(t *testing.T) {
	eth1 := marshalBodyFields(t, clparams.GloasVersion)["eth1_data"]
	for _, name := range []string{"eth1_data", "Eth1_Data", "deposits", "DEPOSITS"} {
		for _, value := range []any{eth1, []any{}, nil} {
			fields := marshalBodyFields(t, clparams.HezeVersion)
			fields[name] = value
			require.ErrorContains(t, unmarshalBody(t, clparams.HezeVersion, fields), "removed field", "%s=%v", name, value)
		}
	}
	valid, err := json.Marshal(marshalBodyFields(t, clparams.HezeVersion))
	require.NoError(t, err)
	duplicate := append([]byte(`{"deposits":[],"deposits":null,`), valid[1:]...)
	require.ErrorContains(t, json.Unmarshal(duplicate, NewBeaconBody(&clparams.MainnetBeaconConfig, clparams.HezeVersion)), "removed field")
	require.NoError(t, json.Unmarshal(valid, NewBeaconBody(&clparams.MainnetBeaconConfig, clparams.HezeVersion)))
}

func TestBeaconBodyEncodingSizeMatchesEncoding(t *testing.T) {
	for _, version := range []clparams.StateVersion{clparams.Phase0Version, clparams.ElectraVersion, clparams.GloasVersion, clparams.HezeVersion} {
		t.Run(version.String(), func(t *testing.T) {
			body := NewBeaconBody(&clparams.MainnetBeaconConfig, version)
			encoded, err := body.EncodeSSZ(nil)
			require.NoError(t, err)
			require.Equal(t, len(encoded), body.EncodingSizeSSZ())
		})
	}
}

func TestBeaconBodyDecodeIgnoresThePreviousBodySize(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	for _, version := range []clparams.StateVersion{clparams.Phase0Version, clparams.FuluVersion, clparams.GloasVersion, clparams.HezeVersion} {
		t.Run(version.String(), func(t *testing.T) {
			small, err := NewBeaconBody(cfg, version).EncodeSSZ(nil)
			require.NoError(t, err)
			big := NewBeaconBody(cfg, version)
			big.VoluntaryExits.Append(&SignedVoluntaryExit{VoluntaryExit: &VoluntaryExit{}})
			if version >= clparams.GloasVersion {
				big.SignedExecutionPayloadBid.Message.BlobKzgCommitments.Append(&KZGCommitment{})
			}
			bigEncoded, err := big.EncodeSSZ(nil)
			require.NoError(t, err)
			require.Greater(t, len(bigEncoded), len(small))

			for _, decode := range []func(*BeaconBody, []byte) error{
				func(b *BeaconBody, buf []byte) error { return b.DecodeSSZ(buf, int(version)) },
				func(b *BeaconBody, buf []byte) error { return b.DecodeSSZStrict(buf, int(version)) },
			} {
				receiver := NewBeaconBody(cfg, version)
				require.NoError(t, decode(receiver, bigEncoded))
				require.NoError(t, decode(receiver, small))
			}
		})
	}
}

func TestBeaconBodyShortBufferKeepsTheReceiver(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	for _, version := range []clparams.StateVersion{clparams.FuluVersion, clparams.GloasVersion, clparams.HezeVersion} {
		t.Run(version.String(), func(t *testing.T) {
			body := NewBeaconBody(cfg, version)
			body.VoluntaryExits.Append(&SignedVoluntaryExit{VoluntaryExit: &VoluntaryExit{Epoch: 7}})
			require.ErrorIs(t, body.DecodeSSZ(nil, int(version)), ssz.ErrLowBufferSize)
			require.Equal(t, 1, body.VoluntaryExits.Len())
			require.Equal(t, uint64(7), body.VoluntaryExits.Get(0).VoluntaryExit.Epoch)
		})
	}
}

func TestBidJSONIntoReusedHezeBidDropsInclusionListBits(t *testing.T) {
	gloas := newHezeBid(t).Copy()
	gloas.InclusionListBits = nil
	encoded, err := json.Marshal(gloas)
	require.NoError(t, err)

	reused := newHezeBid(t)
	require.NoError(t, json.Unmarshal(encoded, reused))
	require.Nil(t, reused.InclusionListBits)
}

func TestHezeBodyDecodeIntoReusedGloasBodyDropsRemovedFields(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	newGloasBody := func() *BeaconBody {
		body := NewBeaconBody(cfg, clparams.GloasVersion)
		body.Eth1Data.DepositCount = 9
		body.Deposits.Append(&Deposit{Data: &DepositData{}})
		return body
	}
	heze := NewBeaconBody(cfg, clparams.HezeVersion)
	encoded, err := heze.EncodeSSZ(nil)
	require.NoError(t, err)
	encodedJSON, err := json.Marshal(heze)
	require.NoError(t, err)
	wantRoot, err := heze.HashSSZ()
	require.NoError(t, err)

	for name, decode := range map[string]func(*BeaconBody) error{
		"SSZ":  func(b *BeaconBody) error { return b.DecodeSSZ(encoded, int(clparams.HezeVersion)) },
		"JSON": func(b *BeaconBody) error { b.Version = clparams.HezeVersion; return json.Unmarshal(encodedJSON, b) },
	} {
		t.Run(name, func(t *testing.T) {
			body := newGloasBody()
			require.NoError(t, decode(body))
			require.Zero(t, body.Eth1Data.DepositCount)
			require.Zero(t, body.Deposits.Len())
			root, err := body.HashSSZ()
			require.NoError(t, err)
			require.Equal(t, wantRoot, root)
		})
	}
}

func TestBeaconBodyShortBufferKeepsTheVersion(t *testing.T) {
	body := NewBeaconBody(&clparams.MainnetBeaconConfig, clparams.GloasVersion)
	require.ErrorIs(t, body.DecodeSSZ(nil, int(clparams.HezeVersion)), ssz.ErrLowBufferSize)
	require.Equal(t, clparams.GloasVersion, body.Version)
}

func TestSignedBeaconBlockEncodingSizeMatchesEncoding(t *testing.T) {
	for _, version := range []clparams.StateVersion{clparams.Phase0Version, clparams.FuluVersion, clparams.GloasVersion, clparams.HezeVersion} {
		t.Run(version.String(), func(t *testing.T) {
			blk := NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, version)
			encoded, err := blk.EncodeSSZ(nil)
			require.NoError(t, err)
			require.Equal(t, len(encoded), blk.EncodingSizeSSZ())
			require.Equal(t, len(encoded)-100, blk.Block.EncodingSizeSSZ())
		})
	}
}

func TestBidStrictDecodeRejectsTheOtherForkLayoutWithCommitments(t *testing.T) {
	heze := newHezeBid(t)
	heze.BlobKzgCommitments.Append(&KZGCommitment{1})
	gloas := heze.Copy()
	gloas.InclusionListBits = nil
	hezeEncoded, err := heze.EncodeSSZ(nil)
	require.NoError(t, err)
	gloasEncoded, err := gloas.EncodeSSZ(nil)
	require.NoError(t, err)

	require.Error(t, new(ExecutionPayloadBid).DecodeSSZStrict(gloasEncoded, int(clparams.HezeVersion)))
	require.Error(t, new(ExecutionPayloadBid).DecodeSSZStrict(hezeEncoded, int(clparams.GloasVersion)))
}
