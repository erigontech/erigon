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
	"encoding/binary"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/builder"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/engineapi/engine_types"
	"github.com/erigontech/erigon/execution/execmodule"
	"github.com/erigontech/erigon/execution/execmodule/chainreader"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/types"
)

type payloadBuildModuleStub struct {
	execmodule.ExecutionModule
	forkChoice       execmodule.ForkChoiceState
	forkChoiceResult execmodule.ForkChoiceResult
	assembled        execmodule.AssembleBlockResult
	assembleErr      error
	assembleCalls    int
	forkChoiceCalls  int
}

func (s *payloadBuildModuleStub) GetForkChoice(context.Context) (execmodule.ForkChoiceState, error) {
	return s.forkChoice, nil
}

func (s *payloadBuildModuleStub) GetHeader(context.Context, *common.Hash, *uint64) (*types.Header, error) {
	return nil, nil
}

func (s *payloadBuildModuleStub) UpdateForkChoice(context.Context, common.Hash, common.Hash, common.Hash, ...func(execmodule.ForkChoiceResult)) (execmodule.ForkChoiceResult, error) {
	s.forkChoiceCalls++
	return s.forkChoiceResult, nil
}

func (s *payloadBuildModuleStub) AssembleBlock(context.Context, *builder.Parameters) (execmodule.AssembleBlockResult, error) {
	s.assembleCalls++
	return s.assembled, s.assembleErr
}

func TestDirectStartPayloadBuildDoesNotUpdateForkChoice(t *testing.T) {
	head := common.Hash{0x41}
	module := &payloadBuildModuleStub{
		forkChoice: execmodule.ForkChoiceState{HeadHash: head},
		assembled:  execmodule.AssembleBlockResult{PayloadID: 42},
	}
	client, err := NewExecutionClientDirect(
		chainreader.NewChainReaderEth1(chain.AllProtocolChanges, module, time.Second), nil,
	)
	require.NoError(t, err)

	id, err := client.StartPayloadBuild(t.Context(), head, &engine_types.PayloadAttributes{})

	require.NoError(t, err)
	want := make([]byte, 8)
	binary.LittleEndian.PutUint64(want, 42)
	require.Equal(t, want, id)
	require.Equal(t, 1, module.assembleCalls)
	require.Zero(t, module.forkChoiceCalls)
}

func TestDirectForkChoiceUpdateWithoutPayloadBuild(t *testing.T) {
	for _, tc := range []struct {
		name   string
		result execmodule.ForkChoiceResult
		want   error
	}{
		{"success", execmodule.ForkChoiceResult{Status: execmodule.ExecutionStatusSuccess}, nil},
		{"busy", execmodule.ForkChoiceResult{Status: execmodule.ExecutionStatusBusy}, ErrForkChoiceUpdateBusy},
		{"in progress", execmodule.ForkChoiceResult{Status: execmodule.ExecutionStatusBusy, UpdateInProgress: true}, ErrForkChoiceUpdateTimeout},
		{"missing segment", execmodule.ForkChoiceResult{Status: execmodule.ExecutionStatusMissingSegment}, ErrForkChoiceUpdateSyncing},
		{"too far away", execmodule.ForkChoiceResult{Status: execmodule.ExecutionStatusTooFarAway}, ErrForkChoiceUpdateSyncing},
	} {
		t.Run(tc.name, func(t *testing.T) {
			module := &payloadBuildModuleStub{forkChoiceResult: tc.result}
			client, err := NewExecutionClientDirect(
				chainreader.NewChainReaderEth1(chain.AllProtocolChanges, module, time.Second), nil,
			)
			require.NoError(t, err)
			client.EnableFastConfirmation = true

			id, _, err := client.ForkChoiceUpdate(t.Context(), common.Hash{}, common.Hash{}, common.Hash{}, nil, clparams.ElectraVersion)

			require.ErrorIs(t, err, tc.want)
			require.Nil(t, id)
			require.Zero(t, module.assembleCalls)
		})
	}
}

func TestDirectForkChoiceUpdateRejectsFailedStatuses(t *testing.T) {
	for _, status := range []execmodule.ExecutionStatus{
		execmodule.ExecutionStatusInvalidForkchoice,
		execmodule.ExecutionStatusBadBlock,
		execmodule.ExecutionStatusReorgTooDeep,
		execmodule.ExecutionStatus(-1),
	} {
		t.Run(status.String(), func(t *testing.T) {
			module := &payloadBuildModuleStub{forkChoiceResult: execmodule.ForkChoiceResult{Status: status}}
			client, err := NewExecutionClientDirect(
				chainreader.NewChainReaderEth1(chain.AllProtocolChanges, module, time.Second), nil,
			)
			require.NoError(t, err)
			client.EnableFastConfirmation = true
			_, _, err = client.ForkChoiceUpdate(t.Context(), common.Hash{}, common.Hash{}, common.Hash{}, nil, clparams.ElectraVersion)
			require.Error(t, err)
			require.Zero(t, module.assembleCalls)
		})
	}
}

func TestDirectForkChoiceUpdateKeepsBuildingWithAttributes(t *testing.T) {
	for _, result := range []execmodule.ForkChoiceResult{
		{Status: execmodule.ExecutionStatusSuccess},
		{Status: execmodule.ExecutionStatusBusy},
		{Status: execmodule.ExecutionStatusBusy, UpdateInProgress: true},
		{Status: execmodule.ExecutionStatusMissingSegment},
		{Status: execmodule.ExecutionStatusTooFarAway},
	} {
		t.Run(result.Status.String(), func(t *testing.T) {
			for _, enabled := range []bool{false, true} {
				module := &payloadBuildModuleStub{
					forkChoiceResult: result,
					assembled:        execmodule.AssembleBlockResult{PayloadID: 42},
				}
				client, err := NewExecutionClientDirect(
					chainreader.NewChainReaderEth1(chain.AllProtocolChanges, module, time.Second), nil,
				)
				require.NoError(t, err)
				client.EnableFastConfirmation = enabled

				id, valid, err := client.ForkChoiceUpdate(
					t.Context(), common.Hash{}, common.Hash{}, common.Hash{}, &engine_types.PayloadAttributes{}, clparams.ElectraVersion,
				)

				require.NoError(t, err)
				require.Equal(t, result.Status == execmodule.ExecutionStatusSuccess, valid)
				require.Equal(t, encodeDirectPayloadID(42), id)
				require.Equal(t, 1, module.assembleCalls)
			}
		})
	}
}

func TestDirectPayloadBuildKeepsValidVerdictOnAssemblyError(t *testing.T) {
	module := &payloadBuildModuleStub{
		forkChoiceResult: execmodule.ForkChoiceResult{Status: execmodule.ExecutionStatusSuccess},
		assembleErr:      context.Canceled,
	}
	client, err := NewExecutionClientDirect(chainreader.NewChainReaderEth1(chain.AllProtocolChanges, module, time.Second), nil)
	require.NoError(t, err)
	id, valid, err := client.ForkChoiceUpdate(t.Context(), common.Hash{}, common.Hash{}, common.Hash{2}, &engine_types.PayloadAttributes{}, clparams.GloasVersion)

	require.True(t, valid)
	require.Empty(t, id)
	require.ErrorIs(t, err, module.assembleErr)
}

func TestDirectForkChoiceUpdateRejectsTooDeepReorg(t *testing.T) {
	for _, attr := range []*engine_types.PayloadAttributes{nil, {}} {
		module := &payloadBuildModuleStub{
			forkChoiceResult: execmodule.ForkChoiceResult{Status: execmodule.ExecutionStatusReorgTooDeep},
			assembled:        execmodule.AssembleBlockResult{PayloadID: 42},
		}
		client, err := NewExecutionClientDirect(
			chainreader.NewChainReaderEth1(chain.AllProtocolChanges, module, time.Second), nil,
		)
		require.NoError(t, err)

		id, _, err := client.ForkChoiceUpdate(t.Context(), common.Hash{}, common.Hash{}, common.Hash{}, attr, clparams.ElectraVersion)

		require.EqualError(t, err, "forkchoice reorg is too deep")
		require.Nil(t, id)
		require.Zero(t, module.assembleCalls)
	}
}

func TestStartPayloadBuildRequiresMatchingExecutionHead(t *testing.T) {
	module := &payloadBuildModuleStub{
		forkChoice: execmodule.ForkChoiceState{HeadHash: common.Hash{0x41}},
		assembled:  execmodule.AssembleBlockResult{PayloadID: 42},
	}
	client, err := NewExecutionClientDirect(
		chainreader.NewChainReaderEth1(chain.AllProtocolChanges, module, time.Second), nil,
	)
	require.NoError(t, err)

	_, err = client.StartPayloadBuild(t.Context(), common.Hash{0x42}, &engine_types.PayloadAttributes{})

	require.ErrorIs(t, err, ErrPayloadBuildHeadMismatch)
	require.Zero(t, module.assembleCalls)
}

func TestEngineClientDoesNotExposeDirectPayloadBuild(t *testing.T) {
	_, ok := any(&ExecutionClientEngine{}).(PayloadBuilder)
	require.False(t, ok)
}

func TestDirectPreparationAndForkChoiceReuseTheSameExecutionBuild(t *testing.T) {
	module := execmoduletester.New(t, execmoduletester.WithTxPool(), execmoduletester.WithChainConfig(chain.AllProtocolChanges))
	chainPack, err := module.GenerateChain(1, nil)
	require.NoError(t, err)
	require.NoError(t, module.InsertChain(chainPack))

	chainRW := chainreader.NewChainReaderEth1(module.ChainConfig, module.ExecModule, time.Hour)
	client, err := NewExecutionClientDirect(chainRW, nil)
	require.NoError(t, err)
	head := chainPack.TopBlock.Hash()
	// Parallel state flushing can outlive a successful fork-choice response. Wait for the setup work
	// so this test isolates build reuse from expected execution-module contention.
	module.ExecModule.WaitIdle(t.Context())
	_, _, err = client.ForkChoiceUpdate(t.Context(), head, head, head, nil, clparams.ElectraVersion)
	require.NoError(t, err)
	module.ExecModule.WaitIdle(t.Context())

	timestamp := hexutil.Uint64(time.Now().Add(12 * time.Second).Unix())
	parentRoot := common.Hash{0x41}
	attributes := &engine_types.PayloadAttributes{
		Timestamp:             timestamp,
		PrevRandao:            common.Hash{0x42},
		SuggestedFeeRecipient: common.Address{0x43},
		Withdrawals:           []*types.Withdrawal{},
		ParentBeaconBlockRoot: &parentRoot,
	}
	preparedID, err := client.StartPayloadBuild(t.Context(), head, attributes)
	require.NoError(t, err)
	productionID, _, err := client.ForkChoiceUpdate(
		t.Context(), head, head, head, attributes, clparams.ElectraVersion,
	)
	require.NoError(t, err)

	require.NotEmpty(t, preparedID)
	require.Equal(t, preparedID, productionID)
}

func TestDirectSkipsValidationBelowTracksTheHead(t *testing.T) {
	newClient := func(blocks int) *ExecutionClientDirect {
		module := execmoduletester.New(t, execmoduletester.WithChainConfig(chain.AllProtocolChanges))
		if blocks > 0 {
			chainPack, err := module.GenerateChain(blocks, nil)
			require.NoError(t, err)
			require.NoError(t, module.InsertChain(chainPack))
		}
		client, err := NewExecutionClientDirect(chainreader.NewChainReaderEth1(module.ChainConfig, module.ExecModule, time.Hour), nil)
		require.NoError(t, err)
		return client
	}

	below, known := newClient(0).SkipsValidationBelow(t.Context())
	require.True(t, known)
	require.Zero(t, below, "a head at the first blocks validates every block")
	below, known = newClient(6).SkipsValidationBelow(t.Context())
	require.True(t, known)
	require.Equal(t, uint64(6-reorgTooDeepDepth), below)

	ended, cancel := context.WithCancel(t.Context())
	cancel()
	_, known = newClient(6).SkipsValidationBelow(ended)
	require.False(t, known, "an unreadable head is not a depth of zero")
}

// insertThenCancelModule stores nothing and ends the caller's context once the insert returns, as
// a client that gives up while the payload is being inserted does.
type insertThenCancelModule struct {
	execmodule.ExecutionModule
	cancel context.CancelFunc
}

func (m insertThenCancelModule) InsertBlocks(context.Context, []*types.Block) (execmodule.ExecutionStatus, error) {
	m.cancel()
	return execmodule.ExecutionStatusSuccess, nil
}

// A head read that fails because the caller's context ended is no reason to answer NotValidated.
func TestDirectNewPayloadReportsAnEndedContextAsNoVerdict(t *testing.T) {
	module := execmoduletester.New(t, execmoduletester.WithChainConfig(chain.AllProtocolChanges))
	ctx, cancel := context.WithCancel(t.Context())
	chainRW := chainreader.NewChainReaderEth1(module.ChainConfig, insertThenCancelModule{ExecutionModule: module.ExecModule, cancel: cancel}, time.Hour)
	client, err := NewExecutionClientDirect(chainRW, nil)
	require.NoError(t, err)

	payload := gloas(&clparams.MainnetBeaconConfig, nil)
	parentRoot := common.Hash{}
	payload.BlockHash, err = payload.ComputeBlockHash(&parentRoot, cltypes.ComputeExecutionRequestHash(nil), nil)
	require.NoError(t, err)

	status, err := client.NewPayload(ctx, payload, &parentRoot, []common.Hash{}, nil)

	require.ErrorIs(t, err, context.Canceled)
	require.EqualValues(t, PayloadStatusNone, status)
	require.True(t, ValidationInterrupted(ctx, status, err))
}

func TestDirectForkChoiceUpdateAllowsBusyUpdateInProgress(t *testing.T) {
	module := &payloadBuildModuleStub{forkChoiceResult: execmodule.ForkChoiceResult{Status: execmodule.ExecutionStatusBusy, UpdateInProgress: true}}
	client, err := NewExecutionClientDirect(chainreader.NewChainReaderEth1(chain.AllProtocolChanges, module, time.Second), nil)
	require.NoError(t, err)
	_, _, err = client.ForkChoiceUpdate(t.Context(), common.Hash{}, common.Hash{}, common.Hash{}, nil, clparams.ElectraVersion)
	require.NoError(t, err)
}

type rejectedHeadModule struct {
	payloadBuildModuleStub
	head, parent *types.Header
	parentValid  bool
	lookupErr    error
}

func (m *rejectedHeadModule) GetHeader(_ context.Context, hash *common.Hash, _ *uint64) (*types.Header, error) {
	switch *hash {
	case m.head.Hash():
		return m.head, nil
	case m.parent.Hash():
		return m.parent, m.lookupErr
	}
	return nil, nil
}

func (m *rejectedHeadModule) IsCanonicalHash(context.Context, common.Hash) (bool, error) {
	return false, nil
}

func (m *rejectedHeadModule) IsValidated(hash common.Hash) bool {
	return m.parentValid && hash == m.parent.Hash()
}

func TestDirectGloasForkChoiceUpdateHeadCarriesInvalidVerdict(t *testing.T) {
	parent := &types.Header{}
	parentHash := parent.Hash()
	for _, tc := range []struct {
		name             string
		status           execmodule.ExecutionStatus
		checkpoint       common.Hash
		parentValid      bool
		rejectedAncestor bool
		wantHash         *common.Hash
		lookupErr        error
		reason           string
	}{
		{name: "parent checkpoint", status: execmodule.ExecutionStatusBadBlock, checkpoint: parentHash, wantHash: &parentHash},
		{name: "validated parent", status: execmodule.ExecutionStatusBadBlock, checkpoint: common.Hash{99}, parentValid: true, wantHash: &parentHash},
		{name: "unrelated checkpoint", status: execmodule.ExecutionStatusBadBlock, checkpoint: common.Hash{99}, reason: "invalid state root"},
		{
			name: "rejected ancestor with unverified parent", status: execmodule.ExecutionStatusBadBlock,
			rejectedAncestor: true, checkpoint: common.Hash{99},
		},
		{
			name: "rejected ancestor with validated parent", status: execmodule.ExecutionStatusBadBlock,
			rejectedAncestor: true, checkpoint: common.Hash{99}, parentValid: true, wantHash: &parentHash,
		},
		{
			name: "ancestor read failed after rejection", status: execmodule.ExecutionStatusBadBlock, checkpoint: parentHash,
			lookupErr: context.DeadlineExceeded,
		},
		{name: "invalid forkchoice state", status: execmodule.ExecutionStatusInvalidForkchoice, checkpoint: parentHash, parentValid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := &rejectedHeadModule{head: &types.Header{ParentHash: parentHash}, parent: parent, parentValid: tc.parentValid, lookupErr: tc.lookupErr}
			m.forkChoiceResult = execmodule.ForkChoiceResult{Status: tc.status, LatestValidHash: tc.checkpoint, ValidationError: tc.reason}
			headHash := m.head.Hash()
			if tc.rejectedAncestor {
				m.forkChoiceResult.RejectedBlockHash = headHash
				headHash = (&types.Header{ParentHash: headHash}).Hash()
			}
			client, err := NewExecutionClientDirect(chainreader.NewChainReaderEth1(chain.AllProtocolChanges, m, time.Second), nil)
			require.NoError(t, err)
			_, valid, err := client.ForkChoiceUpdate(t.Context(), common.Hash{}, common.Hash{}, headHash, nil, clparams.GloasVersion)
			require.False(t, valid)
			require.Error(t, err)
			if tc.lookupErr != nil {
				require.ErrorIs(t, err, tc.lookupErr)
			}
			if tc.reason != "" {
				require.ErrorContains(t, err, tc.reason)
			}
			var invalid *InvalidPayloadError
			switch {
			case tc.lookupErr != nil || tc.status == execmodule.ExecutionStatusInvalidForkchoice:
				require.NotErrorAs(t, err, &invalid)
				require.NotErrorIs(t, err, ErrInvalidEnvelope)
			case tc.wantHash == nil:
				require.ErrorIs(t, err, ErrInvalidEnvelope)
			default:
				require.ErrorAs(t, err, &invalid)
				require.Equal(t, *tc.wantHash, invalid.LatestValidHash)
			}
		})
	}
}

// The direct client reports the head valid only when the EL made it its head.
func TestDirectForkChoiceUpdateHeadReportsValidOnlyForSuccess(t *testing.T) {
	for _, tc := range []struct {
		name      string
		result    execmodule.ForkChoiceResult
		wantValid bool
		wantErr   bool
	}{
		{name: "success", result: execmodule.ForkChoiceResult{Status: execmodule.ExecutionStatusSuccess}, wantValid: true},
		{name: "busy, update in progress", result: execmodule.ForkChoiceResult{Status: execmodule.ExecutionStatusBusy, UpdateInProgress: true}},
		{name: "busy, not started", result: execmodule.ForkChoiceResult{Status: execmodule.ExecutionStatusBusy}, wantErr: true},
		{name: "missing segment", result: execmodule.ForkChoiceResult{Status: execmodule.ExecutionStatusMissingSegment}},
		{name: "too far away", result: execmodule.ForkChoiceResult{Status: execmodule.ExecutionStatusTooFarAway}},
		{name: "invalid forkchoice", result: execmodule.ForkChoiceResult{Status: execmodule.ExecutionStatusInvalidForkchoice}, wantErr: true},
		{name: "bad block", result: execmodule.ForkChoiceResult{Status: execmodule.ExecutionStatusBadBlock}, wantErr: true},
		{name: "reorg too deep", result: execmodule.ForkChoiceResult{Status: execmodule.ExecutionStatusReorgTooDeep}, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			module := &payloadBuildModuleStub{forkChoiceResult: tc.result}
			client, err := NewExecutionClientDirect(
				chainreader.NewChainReaderEth1(chain.AllProtocolChanges, module, time.Second), nil,
			)
			require.NoError(t, err)

			_, valid, err := client.ForkChoiceUpdate(t.Context(), common.Hash{}, common.Hash{}, common.Hash{}, nil, clparams.ElectraVersion)

			require.Equal(t, tc.wantValid, valid)
			require.Equal(t, tc.wantErr, err != nil, err)
		})
	}
}
