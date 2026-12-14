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

package execution_client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/erigontech/erigon/common"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/engineapi"
	"github.com/erigontech/erigon/execution/engineapi/engine_types"
	"github.com/erigontech/erigon/execution/execmodule"
	"github.com/erigontech/erigon/execution/execmodule/chainreader"
)

type fcuEngineStub struct {
	engineapi.EngineAPI
	response *engine_types.ForkChoiceUpdatedResponse
	err      error
}

type assembledPayloadIDModule struct {
	execmodule.ExecutionModule
	id    uint64
	calls int
}

func (m *assembledPayloadIDModule) GetAssembledBlock(_ context.Context, id uint64) (execmodule.AssembledBlockResult, error) {
	m.id = id
	m.calls++
	return execmodule.AssembledBlockResult{}, nil
}

func TestLocalEnginePayloadIDRoundTrip(t *testing.T) {
	const id = uint64(0x0102030405060708)
	module := &assembledPayloadIDModule{}
	reader := chainreader.NewChainReaderEth1(chain.AllProtocolChanges, module, time.Second)
	client := &ExecutionClientEngine{
		chainRW: &reader,
		engine: &fcuEngineStub{response: &engine_types.ForkChoiceUpdatedResponse{
			PayloadId: engine_types.ConvertPayloadId(id),
		}},
	}
	payloadID, valid, err := client.ForkChoiceUpdate(t.Context(), common.Hash{}, common.Hash{}, common.Hash{}, &engine_types.PayloadAttributes{}, clparams.DenebVersion)
	require.NoError(t, err)
	require.False(t, valid, "a build ID alone does not confirm the head")
	_, _, _, _, err = client.GetAssembledBlock(t.Context(), payloadID, clparams.DenebVersion)
	require.NoError(t, err)
	require.Equal(t, id, module.id)
}

func TestLocalEngineRejectsMalformedPayloadIDs(t *testing.T) {
	for _, size := range []int{9, 0, 1, 7} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			module := &assembledPayloadIDModule{}
			reader := chainreader.NewChainReaderEth1(chain.AllProtocolChanges, module, time.Second)
			client := &ExecutionClientEngine{chainRW: &reader}
			require.NotPanics(t, func() {
				_, _, _, _, err := client.GetAssembledBlock(t.Context(), make([]byte, size), clparams.DenebVersion)
				require.ErrorContains(t, err, "expected 8 bytes")
			})
			require.Zero(t, module.calls)
		})
	}
}

func (s *fcuEngineStub) ForkchoiceUpdatedV3(context.Context, *engine_types.ForkChoiceState, *engine_types.PayloadAttributes) (*engine_types.ForkChoiceUpdatedResponse, error) {
	return s.response, s.err
}

func (s *fcuEngineStub) ForkchoiceUpdatedV4(context.Context, *engine_types.ForkChoiceState, *engine_types.PayloadAttributes, *engine_types.CustodyColumns) (*engine_types.ForkChoiceUpdatedResponse, error) {
	return s.response, s.err
}

type getPayloadEngineStub struct {
	engineapi.EngineAPI
	response *engine_types.GetPayloadResponse
	called   string
}

func (s *getPayloadEngineStub) GetPayloadV3(context.Context, hexutil.Bytes) (*engine_types.GetPayloadResponse, error) {
	s.called = "V3"
	return s.response, nil
}

func (s *getPayloadEngineStub) GetPayloadV4(context.Context, hexutil.Bytes) (*engine_types.GetPayloadResponse, error) {
	s.called = "V4"
	return s.response, nil
}

func (s *getPayloadEngineStub) GetPayloadV5(context.Context, hexutil.Bytes) (*engine_types.GetPayloadResponse, error) {
	s.called = "V5"
	return s.response, nil
}

func (s *getPayloadEngineStub) GetPayloadV6(context.Context, hexutil.Bytes) (*engine_types.GetPayloadResponse, error) {
	s.called = "V6"
	return s.response, nil
}

func TestGetAssembledBlockRoutesByVersion(t *testing.T) {
	for _, tc := range []struct {
		version clparams.StateVersion
		method  string
	}{
		{clparams.DenebVersion, "V3"},
		{clparams.ElectraVersion, "V4"},
		{clparams.FuluVersion, "V5"},
		{clparams.GloasVersion, "V6"},
	} {
		t.Run(tc.version.String(), func(t *testing.T) {
			cfg := clparams.MainnetBeaconConfig
			stub := &getPayloadEngineStub{response: &engine_types.GetPayloadResponse{
				ExecutionPayload: &engine_types.ExecutionPayload{},
				BlobsBundle:      &engine_types.BlobsBundle{},
			}}
			cc := &ExecutionClientEngine{engine: stub, beaconCfg: &cfg}

			_, _, _, _, err := cc.GetAssembledBlock(t.Context(), []byte{1}, tc.version)

			require.NoError(t, err)
			require.Equal(t, tc.method, stub.called)
		})
	}
}

func TestGetAssembledBlockRejectsMissingBlobsBundle(t *testing.T) {
	for _, version := range []clparams.StateVersion{
		clparams.DenebVersion,
		clparams.ElectraVersion,
		clparams.FuluVersion,
		clparams.GloasVersion,
	} {
		t.Run(version.String(), func(t *testing.T) {
			cfg := clparams.MainnetBeaconConfig
			cc := &ExecutionClientEngine{
				engine: &getPayloadEngineStub{response: &engine_types.GetPayloadResponse{
					ExecutionPayload: &engine_types.ExecutionPayload{},
				}},
				beaconCfg: &cfg,
			}

			payload, bundle, _, _, err := cc.GetAssembledBlock(t.Context(), []byte{1}, version)

			require.Nil(t, payload)
			require.Nil(t, bundle)
			require.ErrorIs(t, err, ErrInvalidGetPayloadResponse)
			require.ErrorContains(t, err, "missing blobs bundle")
		})
	}
}

func TestGetAssembledBlockRejectsMissingExecutionPayload(t *testing.T) {
	for _, version := range []clparams.StateVersion{
		clparams.DenebVersion,
		clparams.ElectraVersion,
		clparams.FuluVersion,
		clparams.GloasVersion,
	} {
		t.Run(version.String(), func(t *testing.T) {
			cfg := clparams.MainnetBeaconConfig
			cc := &ExecutionClientEngine{
				engine: &getPayloadEngineStub{response: &engine_types.GetPayloadResponse{
					BlobsBundle: &engine_types.BlobsBundle{},
				}},
				beaconCfg: &cfg,
			}

			payload, bundle, _, _, err := cc.GetAssembledBlock(t.Context(), []byte{1}, version)

			require.Nil(t, payload)
			require.Nil(t, bundle)
			require.ErrorIs(t, err, ErrInvalidGetPayloadResponse)
			require.ErrorContains(t, err, "nil execution payload")
		})
	}
}

func TestGetAssembledBlockAcceptsEmptyBlobsBundle(t *testing.T) {
	for _, version := range []clparams.StateVersion{
		clparams.DenebVersion,
		clparams.ElectraVersion,
		clparams.FuluVersion,
		clparams.GloasVersion,
	} {
		t.Run(version.String(), func(t *testing.T) {
			cfg := clparams.MainnetBeaconConfig
			bundle := &engine_types.BlobsBundle{}
			cc := &ExecutionClientEngine{
				engine: &getPayloadEngineStub{response: &engine_types.GetPayloadResponse{
					ExecutionPayload: &engine_types.ExecutionPayload{},
					BlobsBundle:      bundle,
				}},
				beaconCfg: &cfg,
			}

			payload, gotBundle, _, _, err := cc.GetAssembledBlock(t.Context(), []byte{1}, version)

			require.NoError(t, err)
			require.NotNil(t, payload)
			require.Same(t, bundle, gotBundle)
		})
	}
}

// A forkchoice update that ran out of time has not been refused: the execution layer may still
// apply it, and no payload id came back. Reporting that as success left every caller to infer a
// timeout from an empty id, which reads identically to an execution layer that is syncing.
func TestForkChoiceUpdateReportsATimeoutRatherThanAnEmptySuccess(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"wrapped context deadline", fmt.Errorf("wrapped: %w", context.DeadlineExceeded)},
		{"grpc deadline", status.Error(codes.DeadlineExceeded, "context deadline exceeded")},
		{"legacy grpc string", errors.New("rpc error: code = DeadlineExceeded desc = context deadline exceeded")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := clparams.MainnetBeaconConfig
			cc := &ExecutionClientEngine{engine: &fcuEngineStub{err: tc.err}, beaconCfg: &cfg}

			id, _, err := cc.ForkChoiceUpdate(t.Context(), common.Hash{}, common.Hash{}, common.Hash{}, nil, clparams.DenebVersion)

			require.Nil(t, id)
			require.ErrorIs(t, err, ErrForkChoiceUpdateTimeout)
		})
	}
}

// A failure that is not a timeout keeps reporting as an ordinary failure, so a caller that retries
// only on timeouts does not retry a rejection forever.
func TestForkChoiceUpdateDoesNotCallEveryFailureATimeout(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cc := &ExecutionClientEngine{engine: &fcuEngineStub{err: errors.New("boom")}, beaconCfg: &cfg}

	_, _, err := cc.ForkChoiceUpdate(t.Context(), common.Hash{}, common.Hash{}, common.Hash{}, nil, clparams.DenebVersion)

	require.Error(t, err)
	require.NotErrorIs(t, err, ErrForkChoiceUpdateTimeout)
}

func TestForkChoiceUpdateRejectsMissingPayloadIDForPayloadBuild(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cc := &ExecutionClientEngine{
		engine: &fcuEngineStub{response: &engine_types.ForkChoiceUpdatedResponse{
			PayloadStatus: &engine_types.PayloadStatus{Status: engine_types.SyncingStatus},
		}},
		beaconCfg: &cfg,
	}

	id, _, err := cc.ForkChoiceUpdate(
		t.Context(), common.Hash{}, common.Hash{}, common.Hash{}, &engine_types.PayloadAttributes{}, clparams.DenebVersion,
	)

	require.ErrorIs(t, err, ErrForkChoiceUpdateNoPayloadID)
	require.Nil(t, id)
}

func TestGloasForkChoiceUpdateValidVerdict(t *testing.T) {
	attributes := &engine_types.PayloadAttributes{}
	payloadID := engine_types.ConvertPayloadId(1)
	for _, tc := range []struct {
		name       string
		attributes *engine_types.PayloadAttributes
		reply      *engine_types.ForkChoiceUpdatedResponse
		wantValid  bool
		wantID     []byte
		wantErr    error
	}{
		{name: "missing build reply", attributes: attributes, wantErr: ErrForkChoiceUpdateNoPayloadID},
		{
			name: "valid head without a build",
			reply: &engine_types.ForkChoiceUpdatedResponse{
				PayloadStatus: &engine_types.PayloadStatus{Status: engine_types.ValidStatus},
			},
			wantValid: true,
		},
		{
			name:       "valid without a payload ID",
			attributes: attributes,
			reply: &engine_types.ForkChoiceUpdatedResponse{
				PayloadStatus: &engine_types.PayloadStatus{Status: engine_types.ValidStatus},
			},
			wantValid: true,
			wantErr:   ErrForkChoiceUpdateNoPayloadID,
		},
		{
			name:       "valid with a payload ID",
			attributes: attributes,
			reply: &engine_types.ForkChoiceUpdatedResponse{
				PayloadStatus: &engine_types.PayloadStatus{Status: engine_types.ValidStatus},
				PayloadId:     payloadID,
			},
			wantValid: true,
			wantID:    *payloadID,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &ExecutionClientEngine{engine: &fcuEngineStub{response: tc.reply}}
			id, valid, err := client.ForkChoiceUpdate(t.Context(), common.Hash{}, common.Hash{}, common.Hash{2}, tc.attributes, clparams.GloasVersion)
			require.Equal(t, tc.wantValid, valid)
			if tc.wantID == nil {
				require.Empty(t, id)
			} else {
				require.Equal(t, tc.wantID, id)
			}
			require.ErrorIs(t, err, tc.wantErr)
		})
	}
}

func TestForkChoiceUpdateWithoutPayloadBuild(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		for _, status := range []engine_types.EngineStatus{engine_types.ValidStatus, engine_types.SyncingStatus, engine_types.InvalidStatus, engine_types.AcceptedStatus, "UNKNOWN"} {
			for _, withID := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/fcr=%t/payloadID=%t", status, enabled, withID), func(t *testing.T) {
					response := &engine_types.ForkChoiceUpdatedResponse{PayloadStatus: &engine_types.PayloadStatus{Status: status}}
					if withID {
						id := hexutil.Bytes{1}
						response.PayloadId = &id
					}
					cc := &ExecutionClientEngine{EnableFastConfirmation: enabled, engine: &fcuEngineStub{response: response}}
					id, _, err := cc.ForkChoiceUpdate(t.Context(), common.Hash{}, common.Hash{}, common.Hash{}, nil, clparams.DenebVersion)
					switch {
					case status == engine_types.InvalidStatus:
						require.ErrorIs(t, err, ErrInvalidEnvelope)
						require.Empty(t, id)
					case !enabled || status == engine_types.ValidStatus && !withID:
						require.NoError(t, err)
						require.Empty(t, id)
					case status == engine_types.SyncingStatus && !withID:
						require.ErrorIs(t, err, ErrForkChoiceUpdateSyncing)
					default:
						require.Error(t, err)
					}
				})
			}
		}
	}
	for name, response := range map[string]*engine_types.ForkChoiceUpdatedResponse{
		"nil response": nil,
		"nil status":   {},
	} {
		t.Run(name, func(t *testing.T) {
			cc := &ExecutionClientEngine{EnableFastConfirmation: true, engine: &fcuEngineStub{response: response}}
			require.NotPanics(t, func() {
				_, _, err := cc.ForkChoiceUpdate(t.Context(), common.Hash{}, common.Hash{}, common.Hash{}, nil, clparams.DenebVersion)
				require.Error(t, err)
			})
		})
	}
}

func TestExecutionPayloadFromSSZBlock_BlockAccessListGloasOnly(t *testing.T) {
	beaconCfg := clparams.MainnetBeaconConfig

	t.Run("pre-Gloas payload omits blockAccessList", func(t *testing.T) {
		block := cltypes.NewEth1Block(clparams.ElectraVersion, &beaconCfg)
		block.Extra = solid.NewExtraData()
		block.Transactions = &solid.TransactionsSSZ{}
		block.Withdrawals = solid.NewStaticListSSZ[*cltypes.Withdrawal](int(beaconCfg.MaxWithdrawalsPerPayload), 44)

		ep := engine_types.ExecutionPayloadFromSSZBlock(block, block.Version())

		raw, err := json.Marshal(ep)
		require.NoError(t, err)

		var m map[string]any
		require.NoError(t, json.Unmarshal(raw, &m))
		_, ok := m["blockAccessList"]
		require.False(t, ok, "blockAccessList must be absent from JSON for pre-Gloas blocks")
	})

	gloasTests := []struct {
		name    string
		block   *cltypes.Eth1Block
		wantHex string
	}{
		{
			name:    "Gloas block with nil ByteListSSZ",
			block:   gloas(&beaconCfg, nil),
			wantHex: "0x",
		},
		{
			name:    "Gloas block with empty ByteListSSZ data",
			block:   gloas(&beaconCfg, []byte{}),
			wantHex: "0x",
		},
		{
			name:    "Gloas block with RLP empty list",
			block:   gloas(&beaconCfg, []byte{0xc0}),
			wantHex: "0xc0",
		},
		{
			name:    "Gloas block with non-empty BAL",
			block:   gloas(&beaconCfg, []byte{0xc1, 0x80}),
			wantHex: "0xc180",
		},
	}

	for _, tt := range gloasTests {
		t.Run(tt.name, func(t *testing.T) {
			ep := engine_types.ExecutionPayloadFromSSZBlock(tt.block, tt.block.Version())

			raw, err := json.Marshal(ep)
			require.NoError(t, err)

			var m map[string]any
			require.NoError(t, json.Unmarshal(raw, &m))

			bal, ok := m["blockAccessList"]
			require.True(t, ok, "blockAccessList must be present in JSON for Gloas+ blocks")
			require.Equal(t, tt.wantHex, bal)
		})
	}
}

func TestExecutionPayloadFromSSZBlock_TransactionsAreJSONArray(t *testing.T) {
	beaconCfg := clparams.MainnetBeaconConfig
	tests := []struct {
		name    string
		version clparams.StateVersion
		json    string
		want    []any
	}{
		{name: "pre-Gloas empty", version: clparams.ElectraVersion, json: "[]", want: []any{}},
		{name: "pre-Gloas non-empty", version: clparams.ElectraVersion, json: `["0x0102"]`, want: []any{"0x0102"}},
		{name: "Gloas empty", version: clparams.GloasVersion, json: "[]", want: []any{}},
		{name: "Gloas non-empty", version: clparams.GloasVersion, json: `["0x0102"]`, want: []any{"0x0102"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			payload := cltypes.NewEth1Block(tt.version, &beaconCfg)
			payload.Extra = solid.NewExtraData()
			payload.Transactions = &solid.TransactionsSSZ{}
			payload.Withdrawals = solid.NewStaticListSSZ[*cltypes.Withdrawal](int(beaconCfg.MaxWithdrawalsPerPayload), 44)
			require.NoError(t, payload.Transactions.UnmarshalJSON([]byte(tt.json)))

			raw, err := json.Marshal(engine_types.ExecutionPayloadFromSSZBlock(payload, tt.version))
			require.NoError(t, err)

			var decoded map[string]any
			require.NoError(t, json.Unmarshal(raw, &decoded))
			require.Equal(t, tt.want, decoded["transactions"])
		})
	}
}

func gloas(cfg *clparams.BeaconChainConfig, balData []byte) *cltypes.Eth1Block {
	block := cltypes.NewEth1Block(clparams.GloasVersion, cfg)
	block.Extra = solid.NewExtraData()
	block.Transactions = &solid.TransactionsSSZ{}
	block.Withdrawals = solid.NewStaticListSSZ[*cltypes.Withdrawal](int(cfg.MaxWithdrawalsPerPayload), 44)
	if balData != nil {
		bal := solid.NewByteListSSZ(cfg.MaxBytesPerTransaction)
		_ = bal.SetBytes(balData)
		block.BlockAccessList = bal
	} else {
		block.BlockAccessList = nil
	}
	return block
}

type newPayloadEngineStub struct {
	engineapi.EngineAPI
	status *engine_types.PayloadStatus
	err    error
}

func (s *newPayloadEngineStub) NewPayloadV4(context.Context, *engine_types.ExecutionPayload, []common.Hash, *common.Hash, []hexutil.Bytes) (*engine_types.PayloadStatus, error) {
	return s.status, s.err
}

func (s *newPayloadEngineStub) NewPayloadV5(context.Context, *engine_types.ExecutionPayload, []common.Hash, *common.Hash, []hexutil.Bytes) (*engine_types.PayloadStatus, error) {
	return s.status, s.err
}

// A timeout of the client's own request is no EL verdict, whatever the fork: the caller must not
// import the payload on it (optimistic sync, "Execution Engine Errors").
func TestNewPayloadReportsAClientTimeoutAsNoVerdict(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	clientTimeout := fmt.Errorf("Post: %w (Client.Timeout exceeded while awaiting headers)", context.DeadlineExceeded)
	electra := cltypes.NewEth1Block(clparams.ElectraVersion, &cfg)
	electra.Extra = solid.NewExtraData()
	electra.Transactions = &solid.TransactionsSSZ{}
	electra.Withdrawals = solid.NewStaticListSSZ[*cltypes.Withdrawal](int(cfg.MaxWithdrawalsPerPayload), 44)
	for _, payload := range []*cltypes.Eth1Block{gloas(&cfg, nil), electra} {
		t.Run(payload.Version().String(), func(t *testing.T) {
			client := &ExecutionClientEngine{engine: &newPayloadEngineStub{err: clientTimeout}, beaconCfg: &cfg}
			status, err := client.NewPayload(t.Context(), payload, nil, nil, nil)
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.EqualValues(t, PayloadStatusNone, status)
		})
	}
}

func TestNewPayloadReportsUnknownEngineStatus(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	reply := &engine_types.PayloadStatus{Status: "UNKNOWN"}
	client := &ExecutionClientEngine{engine: &newPayloadEngineStub{status: reply}, beaconCfg: &cfg}

	status, err := client.NewPayload(t.Context(), gloas(&cfg, nil), nil, nil, nil)

	require.EqualValues(t, PayloadStatusNone, status)
	require.ErrorContains(t, err, "UNKNOWN")

	engineErr := errors.New("engine diagnostic")
	reply.ValidationError = engine_types.NewStringifiedError(engineErr)
	status, err = client.NewPayload(t.Context(), gloas(&cfg, nil), nil, nil, nil)
	require.EqualValues(t, PayloadStatusNone, status)
	require.ErrorContains(t, err, "UNKNOWN")
	require.ErrorIs(t, err, engineErr)
}

func TestNewPayloadCarriesLatestValidHashOfInvalidStatus(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	payload := cltypes.NewEth1Block(clparams.ElectraVersion, &cfg)
	payload.Extra = solid.NewExtraData()
	payload.Transactions = &solid.TransactionsSSZ{}
	payload.Withdrawals = solid.NewStaticListSSZ[*cltypes.Withdrawal](int(cfg.MaxWithdrawalsPerPayload), 44)
	lvh := common.Hash{1}
	for name, tc := range map[string]struct {
		status  *engine_types.PayloadStatus
		wantLVH *common.Hash
	}{
		"invalid with hash":    {&engine_types.PayloadStatus{Status: engine_types.InvalidStatus, LatestValidHash: &lvh}, &lvh},
		"invalid without hash": {&engine_types.PayloadStatus{Status: engine_types.InvalidStatus}, nil},
		"invalid zero hash":    {&engine_types.PayloadStatus{Status: engine_types.InvalidStatus, LatestValidHash: &common.Hash{}}, nil},
		"syncing with hash":    {&engine_types.PayloadStatus{Status: engine_types.SyncingStatus, LatestValidHash: &lvh}, nil},
		"invalid block hash":   {&engine_types.PayloadStatus{Status: engine_types.InvalidBlockHashStatus, LatestValidHash: &lvh}, nil},
	} {
		t.Run(name, func(t *testing.T) {
			client := &ExecutionClientEngine{engine: &newPayloadEngineStub{status: tc.status}, beaconCfg: &cfg}
			_, err := client.NewPayload(t.Context(), payload, nil, nil, nil)
			var invalid *InvalidPayloadError
			if tc.wantLVH == nil {
				require.NotErrorAs(t, err, &invalid)
				return
			}
			require.ErrorAs(t, err, &invalid)
			require.Equal(t, *tc.wantLVH, invalid.LatestValidHash)
		})
	}
}

func TestValidationInterrupted(t *testing.T) {
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()

	require.True(t, ValidationInterrupted(cancelled, PayloadStatusNone, context.Canceled))
	require.False(t, ValidationInterrupted(t.Context(), PayloadStatusNone, errors.New("connection refused")))
	require.False(t, ValidationInterrupted(cancelled, PayloadStatusInvalidated, context.Canceled))
	require.False(t, ValidationInterrupted(cancelled, PayloadStatusNone, nil))
}

func TestGloasNewPayloadDistinguishesNullLatestValidHash(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	payload := gloas(&cfg, []byte{0xc0})
	for _, hash := range []*common.Hash{nil, {}, {1}} {
		reply := &engine_types.PayloadStatus{Status: engine_types.InvalidStatus, LatestValidHash: hash}
		client := &ExecutionClientEngine{engine: &newPayloadEngineStub{status: reply}, beaconCfg: &cfg}
		status, err := client.NewPayload(t.Context(), payload, &common.Hash{}, nil, nil)
		require.EqualValues(t, PayloadStatusInvalidated, status)
		if hash == nil {
			require.ErrorIs(t, err, ErrInvalidEnvelope)
		} else {
			var invalid *InvalidPayloadError
			require.ErrorAs(t, err, &invalid)
			require.Equal(t, *hash, invalid.LatestValidHash)
		}
	}
}

func TestForkChoiceUpdateCarriesInvalidVerdict(t *testing.T) {
	for name, tc := range map[string]struct {
		latestValidHash *common.Hash
		validationError *engine_types.StringifiedError
		payloadID       *hexutil.Bytes
		attributes      *engine_types.PayloadAttributes
	}{
		"null hash": {},
		"zero hash": {latestValidHash: new(common.Hash)},
		"ancestor":  {latestValidHash: &common.Hash{1}},
		"with reason": {
			latestValidHash: &common.Hash{1},
			validationError: engine_types.NewStringifiedErrorFromString("invalid state root"),
		},
		"payload build":         {latestValidHash: &common.Hash{1}, attributes: &engine_types.PayloadAttributes{}},
		"unexpected payload ID": {latestValidHash: &common.Hash{1}, payloadID: engine_types.ConvertPayloadId(1)},
	} {
		status := &engine_types.PayloadStatus{
			Status:          engine_types.InvalidStatus,
			LatestValidHash: tc.latestValidHash,
			ValidationError: tc.validationError,
		}
		for _, version := range []clparams.StateVersion{clparams.FuluVersion, clparams.GloasVersion} {
			for _, fastConfirmation := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/fastConfirmation=%t", version, name, fastConfirmation), func(t *testing.T) {
					client := &ExecutionClientEngine{EnableFastConfirmation: fastConfirmation, engine: &fcuEngineStub{
						response: &engine_types.ForkChoiceUpdatedResponse{PayloadStatus: status, PayloadId: tc.payloadID},
					}}
					id, valid, err := client.ForkChoiceUpdate(t.Context(), common.Hash{}, common.Hash{}, common.Hash{2}, tc.attributes, version)
					require.Empty(t, id)
					require.False(t, valid)
					if status.LatestValidHash == nil {
						require.ErrorIs(t, err, ErrInvalidEnvelope)
					} else {
						var invalid *InvalidPayloadError
						require.ErrorAs(t, err, &invalid)
						require.Equal(t, *status.LatestValidHash, invalid.LatestValidHash)
					}
					if status.ValidationError != nil {
						require.ErrorContains(t, err, "invalid state root")
					}
				})
			}
		}
	}
}

// Only a VALID answer reports the head valid: a syncing or accepted head is still optimistic.
func TestForkChoiceUpdateHeadReportsValidOnlyForValidStatus(t *testing.T) {
	for _, tc := range []struct {
		name      string
		status    *engine_types.PayloadStatus
		err       error
		wantValid bool
		wantErr   error
	}{
		{name: "valid", status: &engine_types.PayloadStatus{Status: engine_types.ValidStatus}, wantValid: true},
		{name: "syncing", status: &engine_types.PayloadStatus{Status: engine_types.SyncingStatus}},
		{name: "accepted", status: &engine_types.PayloadStatus{Status: engine_types.AcceptedStatus}},
		{name: "no payload status"},
		{name: "invalid", status: &engine_types.PayloadStatus{
			Status:          engine_types.InvalidStatus,
			ValidationError: engine_types.NewStringifiedErrorFromString("bad block"),
		}, wantErr: errors.Join(ErrInvalidEnvelope, errors.New("engine payload status error: bad block"))},
		{name: "timeout", err: context.DeadlineExceeded, wantErr: ErrForkChoiceUpdateTimeout},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := clparams.MainnetBeaconConfig
			var response *engine_types.ForkChoiceUpdatedResponse
			if tc.err == nil {
				response = &engine_types.ForkChoiceUpdatedResponse{PayloadStatus: tc.status}
			}
			cc := &ExecutionClientEngine{engine: &fcuEngineStub{response: response, err: tc.err}, beaconCfg: &cfg}

			_, valid, err := cc.ForkChoiceUpdate(t.Context(), common.Hash{}, common.Hash{}, common.Hash{}, nil, clparams.DenebVersion)

			require.Equal(t, tc.wantValid, valid)
			switch {
			case tc.wantErr == nil:
				require.NoError(t, err)
			case errors.Is(tc.wantErr, ErrForkChoiceUpdateTimeout):
				require.ErrorIs(t, err, ErrForkChoiceUpdateTimeout)
			default:
				require.EqualError(t, err, tc.wantErr.Error())
			}
		})
	}
}
