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
	"encoding/binary"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common/ssz"
)

func TestHezeBidMatchesGloas(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	gloas := NewBeaconBody(cfg, clparams.GloasVersion).SignedExecutionPayloadBid
	heze := NewBeaconBody(cfg, clparams.HezeVersion).SignedExecutionPayloadBid
	for _, signed := range []*SignedExecutionPayloadBid{gloas, heze} {
		signed.Message.Slot = 7
		signed.Message.BlobKzgCommitments.Append(&KZGCommitment{1})
	}

	gloasEncoded, err := gloas.EncodeSSZ(nil)
	require.NoError(t, err)
	hezeEncoded, err := heze.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, gloasEncoded, hezeEncoded)

	gloasRoot, err := gloas.HashSSZ()
	require.NoError(t, err)
	hezeRoot, err := heze.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, gloasRoot, hezeRoot)

	decoded := &SignedExecutionPayloadBid{}
	require.NoError(t, decoded.DecodeSSZStrict(gloasEncoded, int(clparams.HezeVersion)))
	require.Equal(t, uint64(7), decoded.Message.Slot)
	decodedRoot, err := decoded.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, hezeRoot, decodedRoot)
}

func TestHezeBeaconBodyDropsEth1Fields(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	gloas := NewBeaconBody(cfg, clparams.GloasVersion)
	heze := NewBeaconBody(cfg, clparams.HezeVersion)

	gloasEncoded, err := gloas.EncodeSSZ(nil)
	require.NoError(t, err)
	encoded, err := heze.EncodeSSZ(nil)
	require.NoError(t, err)
	// eth1_data (72 bytes) and the deposits offset (4 bytes) are gone, and the parent execution
	// requests carry two more list offsets.
	require.Equal(t, len(gloasEncoded)-72-4+2*4, len(encoded))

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
	body.SignedExecutionPayloadBid.Message.Slot = 1

	encoded, err := json.Marshal(body)
	require.NoError(t, err)
	var fields map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(encoded, &fields))
	require.NotContains(t, fields, "eth1_data")
	require.NotContains(t, fields, "deposits")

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

func TestHezeBeaconBodyJSONRejectsRemovedFields(t *testing.T) {
	eth1 := marshalBodyFields(t, clparams.GloasVersion)["eth1_data"]
	for _, name := range []string{"eth1_data", "Eth1_Data", "deposits", "DEPOSITS"} {
		for _, value := range []any{eth1, []any{}, nil} {
			fields := marshalBodyFields(t, clparams.HezeVersion)
			fields[name] = value
			require.ErrorContains(t, unmarshalBody(t, clparams.HezeVersion, fields), "heze beacon body contains "+strings.ToLower(name), "%s=%v", name, value)
		}
	}
	valid, err := json.Marshal(marshalBodyFields(t, clparams.HezeVersion))
	require.NoError(t, err)
	duplicate := append([]byte(`{"deposits":[],"deposits":null,`), valid[1:]...)
	require.ErrorContains(t, json.Unmarshal(duplicate, NewBeaconBody(&clparams.MainnetBeaconConfig, clparams.HezeVersion)), "heze beacon body contains deposits")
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

func TestHezeBidRejectsInclusionListBitsLayout(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	heze := NewBeaconBody(cfg, clparams.HezeVersion).SignedExecutionPayloadBid
	heze.Message.BlobKzgCommitments.Append(&KZGCommitment{1})

	encoded, err := json.Marshal(heze.Message)
	require.NoError(t, err)
	var fields map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(encoded, &fields))
	require.NotContains(t, fields, "inclusion_list_bits")

	const (
		messageStart     = 100 // 4-byte message offset + 96-byte signature
		blobOffsetField  = messageStart + 188
		fixedSectionSize = messageStart + 224
	)
	gloas, err := heze.EncodeSSZ(nil)
	require.NoError(t, err)
	old := slices.Concat(gloas[:fixedSectionSize], []byte{0, 0}, gloas[fixedSectionSize:])
	binary.LittleEndian.PutUint32(old[blobOffsetField:], binary.LittleEndian.Uint32(old[blobOffsetField:])+2)

	require.NoError(t, (&SignedExecutionPayloadBid{}).DecodeSSZStrict(gloas, int(clparams.HezeVersion)))
	require.Error(t, (&SignedExecutionPayloadBid{}).DecodeSSZStrict(old, int(clparams.HezeVersion)))
}
