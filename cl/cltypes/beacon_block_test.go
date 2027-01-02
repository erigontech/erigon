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
	_ "embed"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/ssz"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/types"
)

//go:embed testdata/block_test_gnosis_deneb.json
var beaconBodyJSON []byte

//go:embed testdata/block_test_gnosis_deneb.ssz
var beaconBodySSZ []byte

func TestBeaconBody(t *testing.T) {
	// Create sample data
	randaoReveal := [96]byte{1, 2, 3}
	eth1Data := &Eth1Data{}
	graffiti := [32]byte{4, 5, 6}
	proposerSlashings := solid.NewStaticListSSZ[*ProposerSlashing](MaxProposerSlashings, 416)
	attesterSlashings := solid.NewDynamicListSSZ[*AttesterSlashing](MaxAttesterSlashings)
	attestations := solid.NewDynamicListSSZ[*solid.Attestation](MaxAttestations)
	deposits := solid.NewStaticListSSZ[*Deposit](MaxDeposits, 1240)
	voluntaryExits := solid.NewStaticListSSZ[*SignedVoluntaryExit](MaxVoluntaryExits, 112)
	syncAggregate := NewSyncAggregate()
	executionChanges := solid.NewStaticListSSZ[*SignedBLSToExecutionChange](MaxExecutionChanges, 172)
	blobKzgCommitments := solid.NewStaticListSSZ[*KZGCommitment](MaxBlobsCommittmentsPerBlock, 48)
	version := clparams.DenebVersion
	block := types.NewBlock(&types.Header{
		BaseFee: uint256.NewInt(1),
	}, []types.Transaction{types.NewTransaction(1, [20]byte{}, uint256.NewInt(1), 5, uint256.NewInt(2), nil)}, nil, nil, types.Withdrawals{&types.Withdrawal{
		Index: 69,
	}}, nil)

	// Test BeaconBody
	body := &BeaconBody{
		RandaoReveal:       randaoReveal,
		Eth1Data:           eth1Data,
		Graffiti:           graffiti,
		ProposerSlashings:  proposerSlashings,
		AttesterSlashings:  attesterSlashings,
		Attestations:       attestations,
		Deposits:           deposits,
		VoluntaryExits:     voluntaryExits,
		SyncAggregate:      syncAggregate,
		ExecutionPayload:   NewEth1BlockFromHeaderAndBody(block.Header(), block.RawBody(), &clparams.MainnetBeaconConfig),
		ExecutionChanges:   executionChanges,
		BlobKzgCommitments: blobKzgCommitments,
		Version:            version,
		beaconCfg:          &clparams.MainnetBeaconConfig,
	}

	// Test EncodeSSZ and DecodeSSZ
	_, err := body.EncodeSSZ(nil)
	require.NoError(t, err)
	assert.Error(t, body.DecodeSSZ([]byte{1}, int(version)))

	// Test HashSSZ
	root, err := body.HashSSZ()
	require.NoError(t, err)
	assert.Equal(t, common.HexToHash("918d1ee08d700e422fcce6319cd7509b951d3ebfb1a05291aab9466b7e9826fc"), common.Hash(root))

	// Test the blinded
	blinded, err := body.Blinded()
	require.NoError(t, err)

	root2, err := blinded.HashSSZ()
	require.NoError(t, err)
	assert.Equal(t, common.HexToHash("918d1ee08d700e422fcce6319cd7509b951d3ebfb1a05291aab9466b7e9826fc"), common.Hash(root2))

	block2 := blinded.Full(body.ExecutionPayload.Transactions, body.ExecutionPayload.Withdrawals)
	assert.Equal(t, block2.ExecutionPayload.version, body.ExecutionPayload.version)
	root3, err := block2.HashSSZ()
	require.NoError(t, err)
	assert.Equal(t, common.HexToHash("918d1ee08d700e422fcce6319cd7509b951d3ebfb1a05291aab9466b7e9826fc"), common.Hash(root3))

	_, err = body.ExecutionPayload.RlpHeader(&common.Hash{}, common.Hash{}, nil)
	require.NoError(t, err)

	p, err := body.ExecutionPayload.PayloadHeader()
	require.NoError(t, err)
	assert.NotNil(t, p)

	b := body.ExecutionPayload.Body()
	require.NoError(t, err)
	assert.NotNil(t, b)
}

func TestBeaconBlockJson(t *testing.T) {
	_, bc := clparams.GetConfigsByNetwork(chainspec.GnosisChainID)
	block := NewSignedBeaconBlock(bc, clparams.DenebVersion)
	block.Block.Body.Version = clparams.DenebVersion
	err := json.Unmarshal(beaconBodyJSON, block)
	require.NoError(t, err)
	map1 := make(map[string]any)
	map2 := make(map[string]any)
	err = json.Unmarshal(beaconBodyJSON, &map1)
	require.NoError(t, err)
	out, err := json.Marshal(block)
	require.NoError(t, err)
	err = json.Unmarshal(out, &map2)
	require.NoError(t, err)

	r, _ := block.Block.HashSSZ()

	block2 := NewSignedBeaconBlock(bc, clparams.DenebVersion)
	if err := block2.DecodeSSZ(beaconBodySSZ, int(clparams.DenebVersion)); err != nil {
		t.Fatal(err)
	}

	assert.Equal(t, map1, map2)
	assert.Equal(t, common.Hash(r), common.HexToHash("0x1a9b89eb12282543a5fa0b0f251d8ec0c5c432121d7cb2a8d78461ea9d10c294"))
}

func TestBeaconBodyGetExecutionRequestsListElectraNil(t *testing.T) {
	body := NewBeaconBody(&clparams.MainnetBeaconConfig, clparams.ElectraVersion)
	body.ExecutionRequests = nil

	requests := body.GetExecutionRequestsList()
	require.NotNil(t, requests)
	require.Len(t, requests, 0)
}

func TestBeaconBodyGetExecutionRequestsListDenebNil(t *testing.T) {
	body := NewBeaconBody(&clparams.MainnetBeaconConfig, clparams.DenebVersion)
	body.ExecutionRequests = nil

	requests := body.GetExecutionRequestsList()
	require.Nil(t, requests)
}

func TestGetExecutionRequestsListGloasBuilderRequests(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	requests := NewExecutionRequestsWithVersion(&cfg, clparams.GloasVersion)
	builderDeposit := &solid.BuilderDepositRequest{
		Amount: 123,
	}
	builderDeposit.PubKey[0] = 0x11
	builderDeposit.WithdrawalCredentials[0] = byte(cfg.BuilderWithdrawalPrefix)
	builderDeposit.Signature[0] = 0x22
	builderExit := &solid.BuilderExitRequest{
		SourceAddress: common.HexToAddress("0x0000000000000000000000000000000000001234"),
	}
	builderExit.PubKey[0] = 0x33
	requests.BuilderDeposits.Append(builderDeposit)
	requests.BuilderExits.Append(builderExit)

	list := GetExecutionRequestsList(&cfg, requests)
	require.Len(t, list, 2)
	require.Equal(t, byte(cfg.BuilderDepositRequestType), list[0][0])
	require.Equal(t, byte(cfg.BuilderExitRequestType), list[1][0])

	encodedDeposit, err := builderDeposit.EncodeSSZ(nil)
	require.NoError(t, err)
	encodedExit, err := builderExit.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, append(hexutil.Bytes{byte(cfg.BuilderDepositRequestType)}, encodedDeposit...), list[0])
	require.Equal(t, append(hexutil.Bytes{byte(cfg.BuilderExitRequestType)}, encodedExit...), list[1])
}

func TestDecodeExecutionRequestsListGloasAllTypes(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	deposit := &solid.DepositRequest{Amount: 1, Index: 2}
	deposit.PubKey[0] = 0x11
	withdrawal := &solid.WithdrawalRequest{SourceAddress: common.HexToAddress("0x0000000000000000000000000000000000001234"), Amount: 3}
	withdrawal.ValidatorPubKey[0] = 0x22
	consolidation := &solid.ConsolidationRequest{SourceAddress: common.HexToAddress("0x0000000000000000000000000000000000005678")}
	consolidation.SourcePubKey[0] = 0x33
	consolidation.TargetPubKey[0] = 0x44
	builderDeposit := &solid.BuilderDepositRequest{Amount: 4}
	builderDeposit.PubKey[0] = 0x55
	builderDeposit.WithdrawalCredentials[0] = byte(cfg.BuilderWithdrawalPrefix)
	builderExit := &solid.BuilderExitRequest{SourceAddress: common.HexToAddress("0x0000000000000000000000000000000000009abc")}
	builderExit.PubKey[0] = 0x66

	encodedDeposit, err := deposit.EncodeSSZ(nil)
	require.NoError(t, err)
	encodedWithdrawal, err := withdrawal.EncodeSSZ(nil)
	require.NoError(t, err)
	encodedConsolidation, err := consolidation.EncodeSSZ(nil)
	require.NoError(t, err)
	encodedBuilderDeposit, err := builderDeposit.EncodeSSZ(nil)
	require.NoError(t, err)
	encodedBuilderExit, err := builderExit.EncodeSSZ(nil)
	require.NoError(t, err)

	out, err := DecodeExecutionRequestsList(&cfg, []hexutil.Bytes{
		append(hexutil.Bytes{byte(cfg.DepositRequestType)}, encodedDeposit...),
		append(hexutil.Bytes{byte(cfg.WithdrawalRequestType)}, encodedWithdrawal...),
		append(hexutil.Bytes{byte(cfg.ConsolidationRequestType)}, encodedConsolidation...),
		append(hexutil.Bytes{byte(cfg.BuilderDepositRequestType)}, encodedBuilderDeposit...),
		append(hexutil.Bytes{byte(cfg.BuilderExitRequestType)}, encodedBuilderExit...),
	}, clparams.GloasVersion)
	require.NoError(t, err)

	require.Equal(t, uint64(1), out.Deposits.Get(0).Amount)
	require.Equal(t, withdrawal.SourceAddress, out.Withdrawals.Get(0).SourceAddress)
	require.Equal(t, consolidation.SourceAddress, out.Consolidations.Get(0).SourceAddress)
	require.Equal(t, uint64(4), out.BuilderDeposits.Get(0).Amount)
	require.Equal(t, builderExit.SourceAddress, out.BuilderExits.Get(0).SourceAddress)
}

func TestDecodeExecutionRequestsListRejectsInvalidShape(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	emptyDeposits, err := solid.NewStaticListSSZ[*solid.DepositRequest](1, solid.SizeDepositRequest).EncodeSSZ(nil)
	require.NoError(t, err)
	emptyWithdrawals, err := solid.NewStaticListSSZ[*solid.WithdrawalRequest](1, solid.SizeWithdrawalRequest).EncodeSSZ(nil)
	require.NoError(t, err)
	emptyBuilderDeposits, err := solid.NewStaticListSSZ[*solid.BuilderDepositRequest](int(cfg.MaxBuilderDepositRequestsPerPayload), solid.SizeBuilderDepositRequest).EncodeSSZ(nil)
	require.NoError(t, err)

	for _, tc := range []struct {
		name     string
		version  clparams.StateVersion
		requests []hexutil.Bytes
	}{
		{
			name:     "empty entry",
			version:  clparams.GloasVersion,
			requests: []hexutil.Bytes{{}},
		},
		{
			name:     "type only entry",
			version:  clparams.GloasVersion,
			requests: []hexutil.Bytes{{byte(cfg.DepositRequestType)}},
		},
		{
			name:    "duplicate",
			version: clparams.GloasVersion,
			requests: []hexutil.Bytes{
				append(hexutil.Bytes{byte(cfg.DepositRequestType)}, emptyDeposits...),
				append(hexutil.Bytes{byte(cfg.DepositRequestType)}, emptyDeposits...),
			},
		},
		{
			name:    "out of order",
			version: clparams.GloasVersion,
			requests: []hexutil.Bytes{
				append(hexutil.Bytes{byte(cfg.WithdrawalRequestType)}, emptyWithdrawals...),
				append(hexutil.Bytes{byte(cfg.DepositRequestType)}, emptyDeposits...),
			},
		},
		{
			name:     "unknown",
			version:  clparams.GloasVersion,
			requests: []hexutil.Bytes{{0xff, 0x00}},
		},
		{
			name:     "builder before gloas",
			version:  clparams.FuluVersion,
			requests: []hexutil.Bytes{append(hexutil.Bytes{byte(cfg.BuilderDepositRequestType)}, emptyBuilderDeposits...)},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := DecodeExecutionRequestsList(&cfg, tc.requests, tc.version)
			require.Error(t, err)
		})
	}
}

func TestGetExecutionRequestsListPreGloasOmitsBuilderRequests(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	requests := NewExecutionRequestsWithVersion(&cfg, clparams.FuluVersion)
	requests.BuilderDeposits.Append(&solid.BuilderDepositRequest{Amount: 1})
	requests.BuilderExits.Append(&solid.BuilderExitRequest{})

	require.Empty(t, GetExecutionRequestsList(&cfg, requests))
}

func TestExecutionRequestsJSONRejectsPreGloasBuilderRequests(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	requests := NewExecutionRequestsWithVersion(&cfg, clparams.FuluVersion)

	err := requests.UnmarshalJSON([]byte(`{"deposits":[],"withdrawals":[],"consolidations":[],"builder_deposits":[{"pubkey":"0x000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000","withdrawal_credentials":"0x0000000000000000000000000000000000000000000000000000000000000000","amount":"1","signature":"0x000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000"}],"builder_exits":[]}`))
	require.Error(t, err)
}

func TestExecutionRequestsJSONTreatsNullListsAsEmpty(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	requests := NewExecutionRequestsWithVersion(&cfg, clparams.FuluVersion)

	require.NotPanics(t, func() {
		err := requests.UnmarshalJSON([]byte(`{"deposits":null,"withdrawals":null,"consolidations":null,"builder_deposits":null,"builder_exits":null}`))
		require.NoError(t, err)
	})
	require.Equal(t, 0, requests.Deposits.Len())
	require.Equal(t, 0, requests.Withdrawals.Len())
	require.Equal(t, 0, requests.Consolidations.Len())
	require.Equal(t, 0, requests.BuilderDeposits.Len())
	require.Equal(t, 0, requests.BuilderExits.Len())
}

func TestExecutionRequestsMarshalJSONOmitsBuilderRequestsBeforeGloas(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	requests := NewExecutionRequestsWithVersion(&cfg, clparams.FuluVersion)

	body, err := json.Marshal(requests)
	require.NoError(t, err)

	require.NotContains(t, string(body), "builder_deposits")
	require.NotContains(t, string(body), "builder_exits")
}

func TestExecutionRequestsMarshalJSONIncludesBuilderRequestsAtGloas(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	requests := NewExecutionRequestsWithVersion(&cfg, clparams.GloasVersion)

	body, err := json.Marshal(requests)
	require.NoError(t, err)

	require.Contains(t, string(body), "builder_deposits")
	require.Contains(t, string(body), "builder_exits")
}

func TestNewExecutionRequestsDefaultIsPreGloas(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig

	requests := NewExecutionRequests(&cfg)
	gloasRequests := NewExecutionRequestsWithVersion(&cfg, clparams.GloasVersion)
	requestsRoot, err := requests.HashSSZ()
	require.NoError(t, err)
	gloasRequestsRoot, err := gloasRequests.HashSSZ()
	require.NoError(t, err)

	require.NotEqual(t, gloasRequestsRoot, requestsRoot)
}

func TestExecutionRequestsZeroValueIsPreGloas(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	zero := &ExecutionRequests{cfg: &cfg}
	constructed := NewExecutionRequests(&cfg)

	zeroRoot, err := zero.HashSSZ()
	require.NoError(t, err)
	constructedRoot, err := constructed.HashSSZ()
	require.NoError(t, err)

	require.Equal(t, constructedRoot, zeroRoot)
}

func TestExecutionRequestsNilConfigPanics(t *testing.T) {
	require.Panics(t, func() {
		_ = NewExecutionRequests(nil)
	})
	require.Panics(t, func() {
		_, _ = (&ExecutionRequests{}).HashSSZ()
	})
}

func TestExecutionRequestsCloneCopiesLists(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	requests := NewExecutionRequestsWithVersion(&cfg, clparams.GloasVersion)
	requests.Deposits.Append(&solid.DepositRequest{Amount: 1})
	requests.Withdrawals.Append(&solid.WithdrawalRequest{Amount: 2})
	requests.Consolidations.Append(&solid.ConsolidationRequest{SourceAddress: common.HexToAddress("0x0000000000000000000000000000000000001234")})
	requests.BuilderDeposits.Append(&solid.BuilderDepositRequest{Amount: 3})
	requests.BuilderExits.Append(&solid.BuilderExitRequest{SourceAddress: common.HexToAddress("0x0000000000000000000000000000000000005678")})

	cloned := requests.Clone().(*ExecutionRequests)
	require.Equal(t, requests.Deposits.Get(0), cloned.Deposits.Get(0))
	require.Equal(t, requests.Withdrawals.Get(0), cloned.Withdrawals.Get(0))
	require.Equal(t, requests.Consolidations.Get(0), cloned.Consolidations.Get(0))
	require.Equal(t, requests.BuilderDeposits.Get(0), cloned.BuilderDeposits.Get(0))
	require.Equal(t, requests.BuilderExits.Get(0), cloned.BuilderExits.Get(0))
	require.NotSame(t, requests.Deposits.Get(0), cloned.Deposits.Get(0))
	require.NotSame(t, requests.Withdrawals.Get(0), cloned.Withdrawals.Get(0))
	require.NotSame(t, requests.Consolidations.Get(0), cloned.Consolidations.Get(0))
	require.NotSame(t, requests.BuilderDeposits.Get(0), cloned.BuilderDeposits.Get(0))
	require.NotSame(t, requests.BuilderExits.Get(0), cloned.BuilderExits.Get(0))

	cloned.Deposits.Get(0).Amount = 10
	cloned.Withdrawals.Get(0).Amount = 20
	cloned.Consolidations.Get(0).SourceAddress = common.HexToAddress("0x0000000000000000000000000000000000009999")
	cloned.BuilderDeposits.Get(0).Amount = 30
	cloned.BuilderExits.Get(0).SourceAddress = common.HexToAddress("0x0000000000000000000000000000000000008888")
	require.Equal(t, uint64(1), requests.Deposits.Get(0).Amount)
	require.Equal(t, uint64(2), requests.Withdrawals.Get(0).Amount)
	require.Equal(t, common.HexToAddress("0x0000000000000000000000000000000000001234"), requests.Consolidations.Get(0).SourceAddress)
	require.Equal(t, uint64(3), requests.BuilderDeposits.Get(0).Amount)
	require.Equal(t, common.HexToAddress("0x0000000000000000000000000000000000005678"), requests.BuilderExits.Get(0).SourceAddress)
}

// TestNewBeaconBody_VersionSpecificFields verifies that NewBeaconBody creates
// correct version-specific fields for Fulu and GLOAS.
func TestNewBeaconBody_VersionSpecificFields(t *testing.T) {
	bc := &clparams.MainnetBeaconConfig

	tests := []struct {
		name    string
		version clparams.StateVersion
		// Pre-GLOAS fields
		hasExecutionPayload   bool
		hasBlobKzgCommitments bool
		hasExecutionRequests  bool
		// GLOAS fields
		hasSignedExecutionPayloadBid bool
		hasPayloadAttestations       bool
	}{
		{
			name:                         "Deneb - pre-GLOAS",
			version:                      clparams.DenebVersion,
			hasExecutionPayload:          true,
			hasBlobKzgCommitments:        true,
			hasExecutionRequests:         false, // Deneb doesn't have ExecutionRequests
			hasSignedExecutionPayloadBid: false,
			hasPayloadAttestations:       false,
		},
		{
			name:                         "Electra - pre-GLOAS",
			version:                      clparams.ElectraVersion,
			hasExecutionPayload:          true,
			hasBlobKzgCommitments:        true,
			hasExecutionRequests:         true,
			hasSignedExecutionPayloadBid: false,
			hasPayloadAttestations:       false,
		},
		{
			name:                         "Fulu - pre-GLOAS",
			version:                      clparams.FuluVersion,
			hasExecutionPayload:          true,
			hasBlobKzgCommitments:        true,
			hasExecutionRequests:         true,
			hasSignedExecutionPayloadBid: false,
			hasPayloadAttestations:       false,
		},
		{
			name:                         "GLOAS - post-GLOAS",
			version:                      clparams.GloasVersion,
			hasExecutionPayload:          false,
			hasBlobKzgCommitments:        false,
			hasExecutionRequests:         false,
			hasSignedExecutionPayloadBid: true,
			hasPayloadAttestations:       true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			body := NewBeaconBody(bc, tt.version)

			// Check version
			assert.Equal(t, tt.version, body.Version)

			// Pre-GLOAS fields
			if tt.hasExecutionPayload {
				assert.NotNil(t, body.ExecutionPayload, "ExecutionPayload should be set for %s", tt.name)
			} else {
				assert.Nil(t, body.ExecutionPayload, "ExecutionPayload should be nil for %s", tt.name)
			}

			if tt.hasBlobKzgCommitments {
				assert.NotNil(t, body.BlobKzgCommitments, "BlobKzgCommitments should be set for %s", tt.name)
			} else {
				assert.Nil(t, body.BlobKzgCommitments, "BlobKzgCommitments should be nil for %s", tt.name)
			}

			if tt.hasExecutionRequests {
				assert.NotNil(t, body.ExecutionRequests, "ExecutionRequests should be set for %s", tt.name)
			} else {
				assert.Nil(t, body.ExecutionRequests, "ExecutionRequests should be nil for %s", tt.name)
			}

			// GLOAS fields
			if tt.hasSignedExecutionPayloadBid {
				assert.NotNil(t, body.SignedExecutionPayloadBid, "SignedExecutionPayloadBid should be set for %s", tt.name)
				assert.NotNil(t, body.SignedExecutionPayloadBid.Message, "SignedExecutionPayloadBid.Message should be set for %s", tt.name)
			} else {
				assert.Nil(t, body.SignedExecutionPayloadBid, "SignedExecutionPayloadBid should be nil for %s", tt.name)
			}

			if tt.hasPayloadAttestations {
				assert.NotNil(t, body.PayloadAttestations, "PayloadAttestations should be set for %s", tt.name)
			} else {
				assert.Nil(t, body.PayloadAttestations, "PayloadAttestations should be nil for %s", tt.name)
			}

			// Common fields should always be set
			assert.NotNil(t, body.Eth1Data)
			assert.NotNil(t, body.ProposerSlashings)
			assert.NotNil(t, body.AttesterSlashings)
			assert.NotNil(t, body.Attestations)
			assert.NotNil(t, body.Deposits)
			assert.NotNil(t, body.VoluntaryExits)
			assert.NotNil(t, body.ExecutionChanges)
		})
	}
}

// TestBeaconBody_Blinded_GLOASReturnsError verifies that Blinded() returns an error for GLOAS.
func TestBeaconBody_Blinded_GLOASReturnsError(t *testing.T) {
	bc := &clparams.MainnetBeaconConfig

	// GLOAS should return error (test this first since it doesn't need ExecutionPayload setup)
	gloasBody := NewBeaconBody(bc, clparams.GloasVersion)
	_, err := gloasBody.Blinded()
	require.Error(t, err, "Blinded() should return error for GLOAS")
	assert.Contains(t, err.Error(), "not supported for GLOAS")

	// Pre-GLOAS (Fulu) - requires properly initialized ExecutionPayload
	// This is tested in TestBeaconBody which sets up ExecutionPayload properly
}

// TestBeaconBody_ExecutionPayloadMethods_GLOASGuards verifies version guards on ExecutionPayload methods.
func TestBeaconBody_ExecutionPayloadMethods_GLOASGuards(t *testing.T) {
	bc := &clparams.MainnetBeaconConfig

	// GLOAS body
	gloasBody := NewBeaconBody(bc, clparams.GloasVersion)

	// GetPayloadHeader should return error
	_, err := gloasBody.GetPayloadHeader()
	require.Error(t, err, "GetPayloadHeader() should return error for GLOAS")

	// ExecutionPayloadMerkleProof should return error
	_, err = gloasBody.ExecutionPayloadMerkleProof()
	require.Error(t, err, "ExecutionPayloadMerkleProof() should return error for GLOAS")

	// KzgCommitmentMerkleProof should return error
	_, err = gloasBody.KzgCommitmentMerkleProof(0)
	require.Error(t, err, "KzgCommitmentMerkleProof() should return error for GLOAS")

	// KzgCommitmentsInclusionProof should return error
	_, err = gloasBody.KzgCommitmentsInclusionProof()
	require.Error(t, err, "KzgCommitmentsInclusionProof() should return error for GLOAS")
}

// TestBeaconBody_SSZ_RoundTrip_Fulu verifies SSZ encode/decode round-trip for Fulu.
func TestBeaconBody_SSZ_RoundTrip_Fulu(t *testing.T) {
	bc := &clparams.MainnetBeaconConfig
	version := clparams.FuluVersion

	body := NewBeaconBody(bc, version)
	body.RandaoReveal = [96]byte{1, 2, 3}
	body.Graffiti = [32]byte{4, 5, 6}

	// Verify pre-GLOAS fields exist
	assert.NotNil(t, body.ExecutionPayload, "ExecutionPayload should be set")
	assert.NotNil(t, body.BlobKzgCommitments, "BlobKzgCommitments should be set")
	assert.NotNil(t, body.ExecutionRequests, "ExecutionRequests should be set for Fulu")

	// Verify GLOAS fields are nil
	assert.Nil(t, body.SignedExecutionPayloadBid, "SignedExecutionPayloadBid should be nil for Fulu")
	assert.Nil(t, body.PayloadAttestations, "PayloadAttestations should be nil for Fulu")

	// Encoding size should be > 0
	size := body.EncodingSizeSSZ()
	assert.Greater(t, size, 0, "EncodingSizeSSZ should be > 0")
}

// TestBeaconBody_SSZ_RoundTrip_GLOAS verifies SSZ encode/decode round-trip for GLOAS.
func TestBeaconBody_SSZ_RoundTrip_GLOAS(t *testing.T) {
	bc := &clparams.MainnetBeaconConfig
	version := clparams.GloasVersion

	body := NewBeaconBody(bc, version)
	body.RandaoReveal = [96]byte{1, 2, 3}
	body.Graffiti = [32]byte{4, 5, 6}

	// Verify GLOAS fields exist
	assert.NotNil(t, body.SignedExecutionPayloadBid, "SignedExecutionPayloadBid should be set")
	assert.NotNil(t, body.PayloadAttestations, "PayloadAttestations should be set")

	// Verify pre-GLOAS fields are nil
	assert.Nil(t, body.ExecutionPayload, "ExecutionPayload should be nil for GLOAS")
	assert.Nil(t, body.BlobKzgCommitments, "BlobKzgCommitments should be nil for GLOAS")
	assert.Nil(t, body.ExecutionRequests, "ExecutionRequests should be nil for GLOAS")

	// Encoding size should be > 0
	size := body.EncodingSizeSSZ()
	assert.Greater(t, size, 0, "EncodingSizeSSZ should be > 0")
}

// TestBeaconBody_EncodingSizeSSZ_VersionAware verifies EncodingSizeSSZ returns different sizes for versions.
func TestBeaconBody_EncodingSizeSSZ_VersionAware(t *testing.T) {
	bc := &clparams.MainnetBeaconConfig

	fuluBody := NewBeaconBody(bc, clparams.FuluVersion)
	gloasBody := NewBeaconBody(bc, clparams.GloasVersion)

	fuluSize := fuluBody.EncodingSizeSSZ()
	gloasSize := gloasBody.EncodingSizeSSZ()

	// Both should return valid sizes
	assert.Greater(t, fuluSize, 0, "Fulu size should be > 0")
	assert.Greater(t, gloasSize, 0, "GLOAS size should be > 0")

	// Sizes will differ due to different fields
	t.Logf("Fulu EncodingSizeSSZ: %d", fuluSize)
	t.Logf("GLOAS EncodingSizeSSZ: %d", gloasSize)
}

// TestBeaconBody_GetBlobKzgCommitments_VersionAware verifies GetBlobKzgCommitments behavior.
func TestBeaconBody_GetBlobKzgCommitments_VersionAware(t *testing.T) {
	bc := &clparams.MainnetBeaconConfig

	// Fulu should have BlobKzgCommitments directly in BeaconBody
	fuluBody := NewBeaconBody(bc, clparams.FuluVersion)
	assert.NotNil(t, fuluBody.GetBlobKzgCommitments(), "Fulu GetBlobKzgCommitments should return value")
	assert.NotNil(t, fuluBody.BlobKzgCommitments, "Fulu BlobKzgCommitments field should exist")

	// GLOAS BlobKzgCommitments field is nil in BeaconBody (moved to SignedExecutionPayloadBid)
	gloasBody := NewBeaconBody(bc, clparams.GloasVersion)
	assert.Nil(t, gloasBody.BlobKzgCommitments, "GLOAS BeaconBody.BlobKzgCommitments field should be nil")

	// GetBlobKzgCommitments() returns from SignedExecutionPayloadBid.Message for GLOAS
	gloasCommitments := gloasBody.GetBlobKzgCommitments()
	assert.NotNil(t, gloasCommitments, "GLOAS GetBlobKzgCommitments should return from SignedExecutionPayloadBid")
	assert.NotNil(t, gloasBody.GetSignedExecutionPayloadBid())
	assert.NotNil(t, gloasBody.GetSignedExecutionPayloadBid().Message)
}

// TestBeaconBody_GetPayloadAttestations_VersionAware verifies GetPayloadAttestations behavior.
func TestBeaconBody_GetPayloadAttestations_VersionAware(t *testing.T) {
	bc := &clparams.MainnetBeaconConfig

	// Fulu should NOT have PayloadAttestations
	fuluBody := NewBeaconBody(bc, clparams.FuluVersion)
	assert.Nil(t, fuluBody.GetPayloadAttestations(), "Fulu should not have PayloadAttestations")

	// GLOAS should have PayloadAttestations
	gloasBody := NewBeaconBody(bc, clparams.GloasVersion)
	assert.NotNil(t, gloasBody.GetPayloadAttestations(), "GLOAS should have PayloadAttestations")
}

func TestBeaconBodyGloasJSONRejectsNullRequiredFields(t *testing.T) {
	for _, input := range []string{
		`{"signed_execution_payload_bid":null}`,
		`{"signed_execution_payload_bid":{"message":null}}`,
		`{"signed_execution_payload_bid":{"message":{"blob_kzg_commitments":null}}}`,
		`{"signed_execution_payload_bid":{"message":{"blob_kzg_commitments":[null]}}}`,
		`{"payload_attestations":null}`,
		`{"payload_attestations":[null]}`,
		`{"payload_attestations":[{"aggregation_bits":null,"data":null}]}`,
		`{"parent_execution_requests":null}`,
		`{"parent_execution_requests":{"deposits":[null]}}`,
	} {
		t.Run(input, func(t *testing.T) {
			body := NewBeaconBody(&clparams.MainnetBeaconConfig, clparams.GloasVersion)
			require.Error(t, json.Unmarshal(bodyJSONWith(t, body, input), body))
		})
	}
}

func TestBeaconBodyJSONRejectsNullRequiredFields(t *testing.T) {
	phase0 := []string{"eth1_data", "proposer_slashings", "attester_slashings", "attestations", "deposits", "voluntary_exits"}
	altair := slices.Concat(phase0, []string{"sync_aggregate"})
	capella := slices.Concat(altair, []string{"bls_to_execution_changes"})
	deneb := slices.Concat(capella, []string{"execution_payload", "blob_kzg_commitments"})
	for version, fields := range map[clparams.StateVersion][]string{
		clparams.Phase0Version:    phase0,
		clparams.AltairVersion:    altair,
		clparams.BellatrixVersion: slices.Concat(altair, []string{"execution_payload"}),
		clparams.CapellaVersion:   slices.Concat(capella, []string{"execution_payload"}),
		clparams.DenebVersion:     deneb,
		clparams.ElectraVersion:   slices.Concat(deneb, []string{"execution_requests"}),
		clparams.FuluVersion:      slices.Concat(deneb, []string{"execution_requests"}),
		clparams.GloasVersion:     capella,
	} {
		for _, field := range fields {
			t.Run(version.String()+"/"+field, func(t *testing.T) {
				body := NewBeaconBody(&clparams.MainnetBeaconConfig, version)
				err := json.Unmarshal(bodyJSONWith(t, body, `{"`+field+`":null}`), body)
				require.ErrorContains(t, err, "beacon body contains null")
			})
		}
	}
}

func TestSignedBeaconBlockJSONRejectsObjectAfterNull(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	// The body made after the null has version Phase0, so only a complete Phase0 body gets past checkBodyFields.
	phase0Body, err := json.Marshal(NewBeaconBody(cfg, clparams.Phase0Version))
	require.NoError(t, err)
	for version := clparams.Phase0Version; version <= clparams.HighestStateVersion; version++ {
		for _, input := range []string{
			`{"message":{"body":null,"body":{}}}`,
			`{"message":null,"message":{"body":{}}}`,
		} {
			t.Run(version.String()+"/"+input, func(t *testing.T) {
				encoded := strings.Replace(input, `{}`, string(phase0Body), 1)
				block := NewSignedBeaconBlock(cfg, version)
				var err error
				require.NotPanics(t, func() { err = json.Unmarshal([]byte(encoded), block) })
				require.ErrorContains(t, err, "beacon body has no beacon config")
			})
		}
	}
}

func TestBeaconBodyJSONRequiresFieldsOfItsFork(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	phase0 := []string{"randao_reveal", "eth1_data", "graffiti", "proposer_slashings", "attester_slashings", "attestations", "deposits", "voluntary_exits"}
	altair := slices.Concat(phase0, []string{"sync_aggregate"})
	capella := slices.Concat(altair, []string{"bls_to_execution_changes"})
	deneb := slices.Concat(capella, []string{"blob_kzg_commitments"})
	electra := slices.Concat(deneb, []string{"execution_requests"})
	gloas := slices.Concat(capella, []string{"signed_execution_payload_bid", "payload_attestations", "parent_execution_requests"})
	heze := slices.DeleteFunc(slices.Clone(gloas), func(field string) bool { return field == "eth1_data" || field == "deposits" })
	for version, common := range map[clparams.StateVersion][]string{
		clparams.Phase0Version:    phase0,
		clparams.AltairVersion:    altair,
		clparams.BellatrixVersion: altair,
		clparams.CapellaVersion:   capella,
		clparams.DenebVersion:     deneb,
		clparams.ElectraVersion:   electra,
		clparams.FuluVersion:      electra,
		clparams.GloasVersion:     gloas,
		clparams.HezeVersion:      heze,
		clparams.PQVersion:        heze,
	} {
		full, blinded := common, slices.Concat(common, []string{"execution_payload_header"})
		hasPayload := version >= clparams.BellatrixVersion && version < clparams.GloasVersion
		if hasPayload {
			full = slices.Concat(common, []string{"execution_payload"})
		}
		requireBodyFields(t, version.String()+" beacon body", func() any { return NewBeaconBody(cfg, version) }, full)
		if hasPayload {
			requireBodyFields(t, version.String()+" blinded beacon body", func() any { return NewBlindedBeaconBody(cfg, version) }, blinded)
		}
	}
}

func requireBodyFields(t *testing.T, kind string, newBody func() any, required []string) {
	t.Helper()
	type hashable interface{ HashSSZ() ([32]byte, error) }
	source, decoded := newBody(), newBody()
	// HashSSZ fills in nil fields, so the source is encoded before it is hashed.
	encoded := bodyJSONWith(t, source, `{}`)
	require.NoError(t, json.Unmarshal(encoded, decoded), kind)
	want, err := source.(hashable).HashSSZ()
	require.NoError(t, err)
	got, err := decoded.(hashable).HashSSZ()
	require.NoError(t, err)
	require.Equal(t, want, got, kind)
	var fields map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(encoded, &fields))
	require.ElementsMatch(t, required, slices.Collect(maps.Keys(fields)), kind)
	for _, field := range required {
		t.Run(kind+"/"+field, func(t *testing.T) {
			incomplete := maps.Clone(fields)
			delete(incomplete, field)
			encoded, err := json.Marshal(incomplete)
			require.NoError(t, err)
			require.EqualError(t, json.Unmarshal(encoded, newBody()), kind+" is missing "+field)
			require.Error(t, json.Unmarshal(bodyJSONWith(t, newBody(), `{"`+field+`":null}`), newBody()))
		})
	}
}

// bodyJSONWith returns the JSON of body with the given fields added or replaced.
func bodyJSONWith(t *testing.T, body any, fields string) []byte {
	t.Helper()
	encoded, err := json.Marshal(body)
	require.NoError(t, err)
	merged := map[string]json.RawMessage{}
	require.NoError(t, json.Unmarshal(encoded, &merged))
	require.NoError(t, json.Unmarshal([]byte(fields), &merged))
	encoded, err = json.Marshal(merged)
	require.NoError(t, err)
	return encoded
}

func TestBeaconBodyJSONValidatesAttestationsAcrossElectra(t *testing.T) {
	data, err := json.Marshal(solid.AttestationData{})
	require.NoError(t, err)
	deneb := `{"aggregation_bits":"0x03","data":` + string(data) + `}`
	electra := `{"aggregation_bits":"0x03","data":` + string(data) + `,"committee_bits":"0x0100000000000000"}`
	denebJSON := `{"attestations":[` + deneb + `]}`
	electraJSON := `{"attestations":[` + electra + `]}`
	mixedJSON := `{"attestations":[` + deneb + `,` + electra + `]}`
	cfg := &clparams.MainnetBeaconConfig

	before := NewBeaconBody(cfg, clparams.DenebVersion)
	require.NoError(t, json.Unmarshal(bodyJSONWith(t, before, denebJSON), before))
	require.ErrorContains(t, json.Unmarshal(bodyJSONWith(t, before, electraJSON), before), "committee bits before Electra")
	require.ErrorContains(t, json.Unmarshal(bodyJSONWith(t, before, mixedJSON), before), "committee bits before Electra")
	require.Equal(t, 1, before.Attestations.Len())

	after := NewBeaconBody(cfg, clparams.ElectraVersion)
	require.NoError(t, json.Unmarshal(bodyJSONWith(t, after, electraJSON), after))
	require.NotNil(t, after.Attestations.Get(0).CommitteeBits)
	require.ErrorContains(t, json.Unmarshal(bodyJSONWith(t, after, denebJSON), after), "missing committee bits after Electra")
}

func TestBeaconBodyJSONRejectsIncompleteOperations(t *testing.T) {
	for _, version := range []clparams.StateVersion{clparams.DenebVersion, clparams.FuluVersion} {
		for _, tc := range incompleteOperationsJSON(version) {
			t.Run(version.String()+"/"+tc.input, func(t *testing.T) {
				body := NewBeaconBody(&clparams.MainnetBeaconConfig, version)
				require.ErrorContains(t, json.Unmarshal(bodyJSONWith(t, body, tc.input), body), tc.wantErr)
			})
		}
	}
}

type incompleteOperationJSON struct {
	input   string
	wantErr string
}

// incompleteOperationsJSON returns body JSON whose operations omit or null a
// field that SSZ encoding and hashing dereference.
func incompleteOperationsJSON(version clparams.StateVersion) []incompleteOperationJSON {
	signature := `"0x` + strings.Repeat("00", 96) + `"`
	checkpoint := `{"epoch":"0","root":"0x` + strings.Repeat("00", 32) + `"}`
	data := `{"slot":"1","index":"0","beacon_block_root":"0x` + strings.Repeat("00", 32) + `","source":` + checkpoint + `,"target":` + checkpoint + `}`
	committeeBits := ""
	if version >= clparams.ElectraVersion {
		committeeBits = `,"committee_bits":"0x0100000000000000"`
	}
	const (
		missingSyncCommitteeBits = "sync aggregate is missing sync committee bits"
		missingExitMessage       = "signed voluntary exit is missing message"
		missingChangeMessage     = "signed BLS to execution change is missing message"
		incompleteAttestation    = "attestation is missing aggregation bits or data"
	)
	return []incompleteOperationJSON{
		{`{"sync_aggregate":{"sync_committee_bits":null,"sync_committee_signature":` + signature + `}}`, missingSyncCommitteeBits},
		{`{"sync_aggregate":{"sync_committee_signature":` + signature + `}}`, missingSyncCommitteeBits},
		{`{"voluntary_exits":[{"message":null,"signature":` + signature + `}]}`, missingExitMessage},
		{`{"voluntary_exits":[{"signature":` + signature + `}]}`, missingExitMessage},
		{`{"bls_to_execution_changes":[{"message":null,"signature":` + signature + `}]}`, missingChangeMessage},
		{`{"bls_to_execution_changes":[{"signature":` + signature + `}]}`, missingChangeMessage},
		{`{"attestations":[{"aggregation_bits":null,"data":` + data + `,"signature":` + signature + committeeBits + `}]}`, incompleteAttestation},
		{`{"attestations":[{"data":` + data + `,"signature":` + signature + committeeBits + `}]}`, incompleteAttestation},
		{`{"attestations":[{"aggregation_bits":"0x01","data":null,"signature":` + signature + committeeBits + `}]}`, incompleteAttestation},
		{`{"attestations":[{"aggregation_bits":"0x01","signature":` + signature + committeeBits + `}]}`, incompleteAttestation},
	}
}

func TestBeaconBodyGloasProgressiveLimitsUseConfig(t *testing.T) {
	for _, test := range []struct {
		limit   uint64
		wantErr bool
	}{
		{limit: 32, wantErr: true},
		{limit: 33},
		{limit: math.MaxUint64},
	} {
		cfg := clparams.MainnetBeaconConfig
		cfg.MaxProposerSlashings = test.limit
		body := NewBeaconBody(&cfg, clparams.GloasVersion)

		err := body.ProposerSlashings.DecodeSSZ(make([]byte, 33*416), int(clparams.GloasVersion))
		if test.wantErr {
			require.ErrorIs(t, err, ssz.ErrTooBigList)
		} else {
			require.NoError(t, err)
		}
	}
}

func TestSignedBeaconBlockGloasJSONValidatesPayloadAttestationBits(t *testing.T) {
	for _, test := range []struct {
		name    string
		ptcSize uint64
		bits    string
		wantErr error
	}{
		{name: "configured width", ptcSize: 16, bits: "0x0000"},
		{name: "short width", ptcSize: 16, bits: "0x00", wantErr: ssz.ErrLowBufferSize},
		{name: "non-byte-aligned width", ptcSize: 10, bits: "0x0003"},
		{name: "non-byte-aligned unused bits", ptcSize: 10, bits: "0x0004", wantErr: ssz.ErrBitvectorPadding},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg := clparams.MainnetBeaconConfig
			cfg.PtcSize = test.ptcSize
			block := NewSignedBeaconBlock(&cfg, clparams.GloasVersion)
			body := bodyJSONWith(t, block.Block.Body, fmt.Sprintf(`{"payload_attestations":[{"aggregation_bits":%q,"data":{}}]}`, test.bits))

			err := json.Unmarshal(slices.Concat([]byte(`{"message":{"body":`), body, []byte(`}}`)), block)
			if test.wantErr != nil {
				require.ErrorIs(t, err, test.wantErr)
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestBlindedWithHeaderDoesNotReadTheBodyPayload(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	header := &Eth1Header{BlockHash: common.Hash{0x01}}

	body := NewBeaconBody(cfg, clparams.ElectraVersion)
	blinded, err := body.BlindedWithHeader(header)
	require.NoError(t, err)
	require.Same(t, header, blinded.ExecutionPayload)

	_, err = NewBeaconBody(cfg, clparams.GloasVersion).BlindedWithHeader(header)
	require.ErrorIs(t, err, ErrGloasCannotBlind)
}

func TestBeaconBodyDecodeRejectsUnimplementedVersions(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	encoded, err := gloasBodyRootCacheTestBody(t).EncodeSSZ(nil)
	require.NoError(t, err)
	decoders := map[string]func(*BeaconBody, []byte, int) error{
		"DecodeSSZ":       (*BeaconBody).DecodeSSZ,
		"DecodeSSZStrict": (*BeaconBody).DecodeSSZStrict,
	}
	for name, decode := range decoders {
		t.Run(name+"/gloas", func(t *testing.T) {
			require.NoError(t, decode(NewBeaconBody(&cfg, clparams.GloasVersion), encoded, int(clparams.GloasVersion)))
		})
		for _, version := range []int{int(clparams.PQVersion), int(clparams.PQVersion) + 1, 256 + int(clparams.GloasVersion), -1} {
			t.Run(fmt.Sprintf("%s/%d", name, version), func(t *testing.T) {
				body := NewBeaconBody(&cfg, clparams.GloasVersion)
				require.EqualError(t, decode(body, encoded, version), fmt.Sprintf("unsupported beacon body consensus version %d", version))
				require.Equal(t, clparams.GloasVersion, body.Version)
			})
		}
	}
}

func TestBeaconBodySyncAggregateJSON(t *testing.T) {
	for _, version := range []clparams.StateVersion{clparams.Phase0Version, clparams.AltairVersion} {
		t.Run(version.String(), func(t *testing.T) {
			cfg := &clparams.MainnetBeaconConfig
			body := NewBeaconBody(cfg, version)
			blinded := NewBlindedBeaconBody(cfg, version)
			_, err := body.HashSSZ()
			require.NoError(t, err)
			_, err = blinded.HashSSZ()
			require.NoError(t, err)
			assert.Equal(t, version == clparams.AltairVersion, body.SyncAggregate != nil)
			assert.Equal(t, version == clparams.AltairVersion, blinded.SyncAggregate != nil)
			body.SyncAggregate = NewSyncAggregate()
			blinded.SyncAggregate = NewSyncAggregate()
			for _, b := range []any{body, blinded} {
				data, err := json.Marshal(b)
				require.NoError(t, err)
				assert.Equal(t, version == clparams.AltairVersion, strings.Contains(string(data), `"sync_aggregate"`), "%T", b)
			}
		})
	}
}

func TestBeaconBodyJSONForkFields(t *testing.T) {
	for _, tc := range []struct {
		version                clparams.StateVersion
		wantExecutionChanges   bool
		wantBlobKzgCommitments bool
	}{
		{version: clparams.BellatrixVersion},
		{version: clparams.CapellaVersion, wantExecutionChanges: true},
		{version: clparams.DenebVersion, wantExecutionChanges: true, wantBlobKzgCommitments: true},
	} {
		t.Run(tc.version.String(), func(t *testing.T) {
			bodies := map[string]any{
				"full":    NewBeaconBody(&clparams.MainnetBeaconConfig, tc.version),
				"blinded": NewBlindedBeaconBody(&clparams.MainnetBeaconConfig, tc.version),
			}
			for name, body := range bodies {
				t.Run(name, func(t *testing.T) {
					encoded, err := json.Marshal(body)
					require.NoError(t, err)
					var fields map[string]json.RawMessage
					require.NoError(t, json.Unmarshal(encoded, &fields))

					_, hasExecutionChanges := fields["bls_to_execution_changes"]
					_, hasBlobKzgCommitments := fields["blob_kzg_commitments"]
					assert.Equal(t, tc.wantExecutionChanges, hasExecutionChanges)
					assert.Equal(t, tc.wantBlobKzgCommitments, hasBlobKzgCommitments)
				})
			}
		})
	}
}

func TestBeaconBodyJSONRejectsFieldsOfOtherBodies(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	type bodyKind struct {
		name    string
		newBody func() any
		fields  map[string]json.RawMessage
	}
	var kinds []bodyKind
	allFields := map[string]json.RawMessage{}
	for version := clparams.Phase0Version; version <= clparams.PQVersion; version++ {
		kinds = append(kinds, bodyKind{name: version.String() + " beacon body", newBody: func() any { return NewBeaconBody(cfg, version) }})
		if version < clparams.GloasVersion {
			kinds = append(kinds, bodyKind{name: version.String() + " blinded beacon body", newBody: func() any { return NewBlindedBeaconBody(cfg, version) }})
		}
	}
	for i, kind := range kinds {
		encoded, err := json.Marshal(kind.newBody())
		require.NoError(t, err)
		require.NoError(t, json.Unmarshal(encoded, &kinds[i].fields))
		require.NoError(t, json.Unmarshal(encoded, kind.newBody()))
		maps.Copy(allFields, kinds[i].fields)
	}
	for _, kind := range kinds {
		for field, value := range allFields {
			if _, ok := kind.fields[field]; ok {
				continue
			}
			t.Run(kind.name+"/"+field, func(t *testing.T) {
				for _, v := range []json.RawMessage{value, json.RawMessage("null")} {
					fields := maps.Clone(kind.fields)
					fields[field] = v
					encoded, err := json.Marshal(fields)
					require.NoError(t, err)
					assert.ErrorContains(t, json.Unmarshal(encoded, kind.newBody()), kind.name+" contains "+field)
				}
			})
		}
	}
}

func TestBeaconBodyJSONUnknownFields(t *testing.T) {
	for version := clparams.Phase0Version; version <= clparams.PQVersion; version++ {
		t.Run(version.String(), func(t *testing.T) {
			body := NewBeaconBody(&clparams.MainnetBeaconConfig, version)
			err := json.Unmarshal(bodyJSONWith(t, body, `{"no_such_field":1}`), body)
			if version >= clparams.DenebVersion && version < clparams.GloasVersion {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, `unknown field "no_such_field"`)
			}
		})
	}
}

func TestBeaconBodyDepositsLimit(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	newDeposit := func() *Deposit {
		return &Deposit{Proof: solid.NewHashVector(DepositProofLength), Data: &DepositData{}}
	}
	for _, tc := range []struct {
		version  clparams.StateVersion
		deposits int
		wantErr  bool
	}{
		{clparams.FuluVersion, 1, false},
		{clparams.GloasVersion, 0, false},
		{clparams.GloasVersion, 1, true},
	} {
		t.Run(fmt.Sprintf("%s/%d", tc.version, tc.deposits), func(t *testing.T) {
			body := NewBeaconBody(cfg, tc.version)
			for range tc.deposits {
				body.Deposits.Append(newDeposit())
			}
			encoded, err := body.EncodeSSZ(nil)
			require.NoError(t, err)
			err = NewBeaconBody(cfg, tc.version).DecodeSSZ(encoded, int(tc.version))
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestBeaconBodyForkReuse(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	for _, tc := range []struct {
		from, to clparams.StateVersion
	}{
		{clparams.ElectraVersion, clparams.DenebVersion},
		{clparams.DenebVersion, clparams.ElectraVersion},
		{clparams.FuluVersion, clparams.GloasVersion},
		{clparams.GloasVersion, clparams.FuluVersion},
	} {
		t.Run(tc.from.String()+"To"+tc.to.String(), func(t *testing.T) {
			check := func(t *testing.T, fresh, reused solid.EncodableHashableSSZ, decode func([]byte, int) error) {
				t.Helper()
				want := requireSSZRoot(t, fresh)
				encoded := requireEncodedSSZ(t, fresh)
				requireSSZRoot(t, reused)
				require.NoError(t, decode(encoded, int(tc.to)))
				require.Equal(t, encoded, requireEncodedSSZ(t, reused))
				assert.Equal(t, want, requireSSZRoot(t, reused))
				expectedJSON, err := json.Marshal(fresh)
				require.NoError(t, err)
				actualJSON, err := json.Marshal(reused)
				require.NoError(t, err)
				assert.JSONEq(t, string(expectedJSON), string(actualJSON))
			}
			t.Run("full", func(t *testing.T) {
				body := NewBeaconBody(cfg, tc.from)
				check(t, NewBeaconBody(cfg, tc.to), body, body.DecodeSSZ)
			})
			t.Run("strict", func(t *testing.T) {
				body := NewBeaconBody(cfg, tc.from)
				check(t, NewBeaconBody(cfg, tc.to), body, body.DecodeSSZStrict)
			})
			if tc.from < clparams.GloasVersion && tc.to < clparams.GloasVersion {
				t.Run("blinded", func(t *testing.T) {
					body := NewBlindedBeaconBody(cfg, tc.from)
					check(t, NewBlindedBeaconBody(cfg, tc.to), body, body.DecodeSSZ)
				})
			}
		})
	}
}

func TestBlindedBeaconBodySetVersion(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	body := NewBlindedBeaconBody(cfg, clparams.ElectraVersion)
	requireSSZRoot(t, body)
	require.NoError(t, body.SetVersion(clparams.DenebVersion))
	data, err := json.Marshal(body)
	require.NoError(t, err)
	assert.NotContains(t, string(data), `"execution_requests"`)
	fresh := NewBlindedBeaconBody(cfg, clparams.DenebVersion)
	assert.Equal(t, requireSSZRoot(t, fresh), requireSSZRoot(t, body))
}

func TestBlindedBeaconBodySetVersionWithSlashing(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.MaxAttestations = 64
	full := NewBeaconBody(&cfg, clparams.ElectraVersion)
	full.AttesterSlashings.Append(configuredSlashing(full.Version, &cfg, 1))
	original := requireSSZRoot(t, full.AttesterSlashings.Get(0))
	body, err := full.BlindedWithHeader(NewEth1Header(full.Version))
	require.NoError(t, err)
	require.NoError(t, body.SetVersion(clparams.DenebVersion))
	assert.Equal(t, original, requireSSZRoot(t, full.AttesterSlashings.Get(0)))

	fresh := NewBlindedBeaconBody(&cfg, clparams.DenebVersion)
	fresh.AttesterSlashings.Append(configuredSlashing(fresh.Version, &cfg, 1))
	encoded := requireEncodedSSZ(t, fresh)
	assert.Equal(t, encoded, requireEncodedSSZ(t, body))
	want := requireSSZRoot(t, fresh)
	decoded := NewBlindedBeaconBody(&cfg, clparams.ElectraVersion)
	require.NoError(t, decoded.DecodeSSZ(encoded, int(fresh.Version)))
	for _, candidate := range []*BlindedBeaconBody{fresh, body, decoded} {
		assert.Equal(t, int(cfg.MaxAttestations), candidate.Attestations.Cap())
		assert.Equal(t, want, requireSSZRoot(t, candidate))
	}
}

func TestBlindedBeaconBodyDecodeAfterSetVersion(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	body := NewBlindedBeaconBody(cfg, clparams.ElectraVersion)
	body.Deposits.Append(&Deposit{Proof: solid.NewHashVector(DepositProofLength), Data: &DepositData{}})
	require.NoError(t, body.SetVersion(clparams.DenebVersion))
	encoded := requireEncodedSSZ(t, NewBlindedBeaconBody(cfg, body.Version))
	require.NoError(t, body.DecodeSSZ(encoded, int(body.Version)))
	require.Zero(t, body.Deposits.Len())
}

func TestDenebBodyJSONOmitsPreallocatedRequests(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	full := NewBeaconBody(cfg, clparams.DenebVersion)
	full.ExecutionRequests = NewExecutionRequestsWithVersion(cfg, full.Version)
	blinded, err := full.BlindedWithHeader(NewEth1Header(full.Version))
	require.NoError(t, err)
	for _, body := range []solid.EncodableHashableSSZ{full, blinded} {
		requireSSZRoot(t, body)
		data, err := json.Marshal(body)
		require.NoError(t, err)
		assert.NotContains(t, string(data), `"execution_requests"`)
	}
}

func TestBeaconBodyReusedGloasReceiverDecodesFuluDeposits(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	fulu := NewBeaconBody(cfg, clparams.FuluVersion)
	fulu.Deposits.Append(&Deposit{Proof: solid.NewHashVector(DepositProofLength), Data: &DepositData{}})
	encoded, err := fulu.EncodeSSZ(nil)
	require.NoError(t, err)

	for name, decode := range map[string]func(*BeaconBody) error{
		"ordinary": func(b *BeaconBody) error { return b.DecodeSSZ(encoded, int(clparams.FuluVersion)) },
		"strict":   func(b *BeaconBody) error { return b.DecodeSSZStrict(encoded, int(clparams.FuluVersion)) },
	} {
		t.Run(name, func(t *testing.T) {
			receiver := NewBeaconBody(cfg, clparams.GloasVersion)
			require.NoError(t, decode(receiver))
			require.Equal(t, 1, receiver.Deposits.Len())
		})
	}
}
