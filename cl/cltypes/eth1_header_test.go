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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/types"
)

func TestEth1Header(t *testing.T) {
	version := clparams.DenebVersion

	header := NewEth1Header(clparams.BellatrixVersion)
	header = header.Copy()
	assert.True(t, header.IsZero())
	header.Capella()
	header.Deneb()
	// Create sample data
	parentHash := common.Hash{}
	feeRecipient := common.Address{}
	stateRoot := common.Hash{}
	receiptsRoot := common.Hash{}
	logsBloom := types.Bloom{}
	prevRandao := common.Hash{}
	blockNumber := uint64(10)
	gasLimit := uint64(20)
	gasUsed := uint64(30)
	time := uint64(40)
	extra := solid.NewExtraData()
	baseFeePerGas := [32]byte{}
	blockHash := common.Hash{}
	transactionsRoot := common.Hash{}
	withdrawalsRoot := common.Hash{}
	blobGasUsed := uint64(50)
	excessBlobGas := uint64(60)

	// Test Eth1Header
	header = &Eth1Header{
		ParentHash:       parentHash,
		FeeRecipient:     feeRecipient,
		StateRoot:        stateRoot,
		ReceiptsRoot:     receiptsRoot,
		LogsBloom:        logsBloom,
		PrevRandao:       prevRandao,
		BlockNumber:      blockNumber,
		GasLimit:         gasLimit,
		GasUsed:          gasUsed,
		Time:             time,
		Extra:            extra,
		BaseFeePerGas:    baseFeePerGas,
		BlockHash:        blockHash,
		TransactionsRoot: transactionsRoot,
		WithdrawalsRoot:  withdrawalsRoot,
		BlobGasUsed:      blobGasUsed,
		ExcessBlobGas:    excessBlobGas,
		version:          version,
	}

	// Test EncodeSSZ and DecodeSSZ
	encodedData, err := header.EncodeSSZ(nil)
	require.NoError(t, err)
	decodedHeader := NewEth1Header(0)
	err = decodedHeader.DecodeSSZ(encodedData, int(version))
	require.NoError(t, err)
	assert.Equal(t, header, decodedHeader)

	// Test EncodingSizeSSZ
	assert.Equal(t, len(encodedData), header.EncodingSizeSSZ())

	// Test HashSSZ
	root, err := header.HashSSZ()
	require.NoError(t, err)
	assert.Equal(t, common.HexToHash("0x9170a25a0980f07bcb9af2a52ff915262763e0e6a2df26aa205b967bd462a6d3"), common.Hash(root))
}

func TestEth1HeaderJSONRoundTrip(t *testing.T) {
	populated := NewEth1Header(clparams.DenebVersion)
	populated.WithdrawalsRoot[0] = 1
	populated.BlobGasUsed = 2
	populated.ExcessBlobGas = 3
	excessOnly := NewEth1Header(clparams.DenebVersion)
	excessOnly.ExcessBlobGas = 42
	for name, first := range map[string]*Eth1Header{
		"bellatrix":         NewEth1Header(clparams.BellatrixVersion),
		"capella":           NewEth1Header(clparams.CapellaVersion),
		"deneb":             NewEth1Header(clparams.DenebVersion),
		"deneb_excess_only": excessOnly,
	} {
		t.Run(name, func(t *testing.T) {
			var decoded Eth1Header
			for _, want := range []*Eth1Header{first, populated, first} {
				data, err := json.Marshal(want)
				require.NoError(t, err)
				require.NoError(t, json.Unmarshal(data, &decoded))
				got, err := json.Marshal(&decoded)
				require.NoError(t, err)
				assert.JSONEq(t, string(data), string(got))
				assert.Equal(t, requireSSZRoot(t, want), requireSSZRoot(t, &decoded))
				assert.Equal(t, requireEncodedSSZ(t, want), requireEncodedSSZ(t, &decoded))
				assert.Equal(t, want.WithdrawalsRoot, decoded.WithdrawalsRoot)
				assert.Equal(t, want.BlobGasUsed, decoded.BlobGasUsed)
				assert.Equal(t, want.ExcessBlobGas, decoded.ExcessBlobGas)
				var fields map[string]string
				require.NoError(t, json.Unmarshal(got, &fields))
				assert.Equal(t, want.version >= clparams.CapellaVersion, fields["withdrawals_root"] != "")
				assert.Equal(t, want.version >= clparams.DenebVersion, fields["blob_gas_used"] != "")
				assert.Equal(t, want.version >= clparams.DenebVersion, fields["excess_blob_gas"] != "")
			}
		})
	}
}

func TestEth1HeaderJSONCallerVersion(t *testing.T) {
	bellatrix, err := json.Marshal(NewEth1Header(clparams.BellatrixVersion))
	require.NoError(t, err)
	deneb, err := json.Marshal(NewEth1Header(clparams.DenebVersion))
	require.NoError(t, err)
	for version := clparams.BellatrixVersion; version <= clparams.HighestStateVersion; version++ {
		t.Run(version.String(), func(t *testing.T) {
			header := NewEth1Header(version)
			want, err := json.Marshal(header)
			require.NoError(t, err)
			for _, data := range [][]byte{bellatrix, deneb} {
				require.NoError(t, json.Unmarshal(data, header))
				assert.Equal(t, version, header.version)
				assert.Equal(t, requireSSZRoot(t, NewEth1Header(version)), requireSSZRoot(t, header))
				got, err := json.Marshal(header)
				require.NoError(t, err)
				assert.JSONEq(t, string(want), string(got))
			}
		})
	}
	var header Eth1Header
	require.NoError(t, json.Unmarshal(bellatrix, &header))
	copied := header.Copy()
	require.NoError(t, json.Unmarshal(deneb, copied))
	assert.Equal(t, clparams.DenebVersion, copied.version)
	assert.Equal(t, clparams.BellatrixVersion, header.version)

	capella := header.Copy()
	capella.Capella()
	require.NoError(t, json.Unmarshal(deneb, capella))
	assert.Equal(t, clparams.CapellaVersion, capella.version)

	converted := header.Copy()
	converted.Deneb()
	require.NoError(t, json.Unmarshal(bellatrix, converted))
	assert.Equal(t, clparams.DenebVersion, converted.version)

	decoded := header.Copy()
	encoded := requireEncodedSSZ(t, NewEth1Header(clparams.ElectraVersion))
	require.NoError(t, decoded.DecodeSSZ(encoded, int(clparams.ElectraVersion)))
	require.NoError(t, json.Unmarshal(bellatrix, decoded))
	assert.Equal(t, clparams.ElectraVersion, decoded.version)

	header.SetVersion(clparams.FuluVersion)
	require.NoError(t, json.Unmarshal(deneb, &header))
	assert.Equal(t, clparams.FuluVersion, header.version)
}

func TestEth1HeaderJSONNullWithdrawalsRoot(t *testing.T) {
	var header Eth1Header
	require.Error(t, json.Unmarshal([]byte(`{"base_fee_per_gas":"0","withdrawals_root":null}`), &header))
}
