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
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/execmodule"
	"github.com/erigontech/erigon/execution/execmodule/chainreader"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/protocol/rules/ethash"
	"github.com/erigontech/erigon/execution/protocol/rules/merge"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func TestDirectForkChoiceRetriesPurgedHeaderRejection(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		config                 *chain.Config
		engine                 rules.Engine
		parentValidAtRejection bool
		wantZeroHash           bool
	}{
		{
			name:                   "known proof-of-stake parent",
			config:                 chain.AllProtocolChanges,
			engine:                 merge.NewFaker(ethash.NewFaker()),
			parentValidAtRejection: true,
		},
		{
			name:         "proof-of-work parent validated after cleanup",
			config:       chain.TestChainBerlinConfig,
			engine:       ethash.NewFaker(),
			wantZeroHash: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			resume := make(chan struct{})
			engine := &execmoduletester.RejectingHeaderEngine{Engine: tc.engine, Resume: resume}
			m := execmoduletester.New(t, execmoduletester.WithChainConfig(tc.config), execmoduletester.WithEngine(engine))
			blocks, err := m.GenerateChain(3, nil)
			require.NoError(t, err)
			parent, rejected, head := blocks.Blocks[0], blocks.Blocks[1], blocks.Blocks[2]
			_, err = m.InsertBlocks(ctx, blocks.Blocks)
			require.NoError(t, err)
			validateParent := func() {
				result, err := m.UpdateForkChoice(ctx, parent.Header())
				require.NoError(t, err)
				require.Equal(t, execmodule.ExecutionStatusSuccess, result.Status)
				m.ExecModule.WaitIdle(ctx)
			}
			if tc.parentValidAtRejection {
				validateParent()
			}

			engine.RejectedHash = rejected.Hash()
			release := sync.OnceFunc(func() { close(resume) })
			defer release()
			reader := chainreader.NewChainReaderEth1(m.ChainConfig, m.ExecModule, 0)
			client, err := NewExecutionClientDirect(reader, nil)
			require.NoError(t, err)
			update := func(ctx context.Context, hash common.Hash) error {
				_, err := client.ForkChoiceUpdate(ctx, common.Hash{}, common.Hash{}, hash, nil, clparams.GloasVersion)
				return err
			}
			deadline, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
			defer cancel()
			pending, err := client.updateForkChoice(deadline, common.Hash{}, common.Hash{}, head.Hash(), clparams.GloasVersion)
			require.NoError(t, err)
			require.ErrorIs(t, deadline.Err(), context.DeadlineExceeded)
			require.Equal(t, execmodule.ExecutionStatusBusy, pending.Status)
			require.True(t, pending.UpdateInProgress)
			release()
			m.ExecModule.WaitIdle(ctx)

			branch := [...]common.Hash{head.Hash(), rejected.Hash()}
			for _, hash := range branch {
				header, err := reader.HeaderByHash(ctx, hash)
				require.NoError(t, err)
				require.Nil(t, header)
			}
			result, err := reader.UpdateForkChoiceResult(ctx, head.Hash(), common.Hash{}, common.Hash{})
			require.NoError(t, err)
			require.Equal(t, execmodule.ExecutionStatusBadBlock, result.Status)
			require.Equal(t, rules.ErrInvalidBlock.Error(), result.ValidationError)
			m.ExecModule.WaitIdle(ctx)
			var invalid *InvalidPayloadError
			if tc.parentValidAtRejection {
				require.Equal(t, parent.Hash(), result.LatestValidHash)
				_, err = client.ForkChoiceUpdate(ctx, common.Hash{}, common.Hash{}, head.Hash(), nil, clparams.FuluVersion)
				require.Error(t, err)
				require.NotErrorAs(t, err, &invalid)
				require.NotErrorIs(t, err, ErrInvalidEnvelope)
				m.ExecModule.WaitIdle(ctx)
			} else {
				require.Zero(t, result.LatestValidHash)
				require.ErrorIs(t, update(ctx, head.Hash()), ErrInvalidEnvelope)
				m.ExecModule.WaitIdle(ctx)
				validateParent()
			}

			readErr := errors.New("parent header read failed")
			failingModule := headerErrorExecutionModule{ExecutionModule: m.ExecModule, err: readErr}
			client.chainRW = chainreader.NewChainReaderEth1(m.ChainConfig, failingModule, 0)
			err = update(ctx, head.Hash())
			require.ErrorIs(t, err, readErr)
			require.NotErrorIs(t, err, ErrInvalidEnvelope)
			require.NotErrorAs(t, err, &invalid)
			m.ExecModule.WaitIdle(ctx)

			client.chainRW = reader
			for _, hash := range branch {
				require.ErrorAs(t, update(ctx, hash), &invalid)
				if tc.wantZeroHash {
					require.Zero(t, invalid.LatestValidHash)
				} else {
					require.Equal(t, parent.Hash(), invalid.LatestValidHash)
				}
				m.ExecModule.WaitIdle(ctx)
			}
		})
	}
}

type newPayloadModuleStub struct {
	execmodule.ExecutionModule
	scheduled       []common.Hash
	inserted        []*types.Block
	validationCalls int
	recoveries      map[common.Hash]*exec.SendersRecovery
	validation      execmodule.ValidationResult
	canonicalHash   common.Hash
	validatedHash   common.Hash
	canonicalErr    error
	parent          *types.Header
}

func (s *newPayloadModuleStub) AddSendersRecovery(blockHash common.Hash, r *exec.SendersRecovery) {
	if s.recoveries == nil {
		s.recoveries = map[common.Hash]*exec.SendersRecovery{}
	}
	s.recoveries[blockHash] = r
}

func (s *newPayloadModuleStub) InsertBlocks(_ context.Context, blocks []*types.Block) (execmodule.ExecutionStatus, error) {
	s.inserted = append(s.inserted, blocks...)
	return execmodule.ExecutionStatusSuccess, nil
}

func (s *newPayloadModuleStub) ScheduleBadBlockPurge(hash common.Hash, _ uint64) {
	s.scheduled = append(s.scheduled, hash)
}

func (s *newPayloadModuleStub) CurrentHeader(context.Context) (*types.Header, error) {
	return &types.Header{}, nil
}

func (s *newPayloadModuleStub) GetHeader(_ context.Context, hash *common.Hash, _ *uint64) (*types.Header, error) {
	if hash != nil && s.parent != nil && *hash == s.parent.Hash() {
		return s.parent, nil
	}
	return nil, nil
}

func (s *newPayloadModuleStub) IsCanonicalHash(_ context.Context, hash common.Hash) (bool, error) {
	return hash != (common.Hash{}) && hash == s.canonicalHash, s.canonicalErr
}

func (s *newPayloadModuleStub) IsValidated(hash common.Hash) bool {
	return hash != (common.Hash{}) && hash == s.validatedHash
}

func (s *newPayloadModuleStub) ValidateChain(context.Context, *types.Block) (execmodule.ValidationResult, error) {
	s.validationCalls++
	return s.validation, nil
}

func TestDirectNewPayloadTransactionEncoding(t *testing.T) {
	transactions, err := types.MarshalTransactionsBinary(types.Transactions{
		&types.LegacyTx{},
		&types.DynamicFeeTransaction{},
		&types.DynamicFeeTransaction{CommonTx: types.CommonTx{Data: make([]byte, 64)}},
	})
	require.NoError(t, err)
	wrappedShort, err := rlp.EncodeToBytes(transactions[1])
	require.NoError(t, err)
	wrappedLong, err := rlp.EncodeToBytes(transactions[2])
	require.NoError(t, err)

	for _, tc := range []struct {
		name         string
		transactions [][]byte
		invalid      bool
	}{
		{name: "empty"},
		{name: "legacy", transactions: transactions[:1]},
		{name: "typed", transactions: transactions[1:]},
		{name: "mixed", transactions: transactions},
		{name: "wrapped short", transactions: [][]byte{wrappedShort}, invalid: true},
		{name: "wrapped long", transactions: [][]byte{wrappedLong}, invalid: true},
		{name: "wrapped after canonical", transactions: [][]byte{transactions[0], transactions[1], wrappedLong}, invalid: true},
		{name: "malformed legacy", transactions: [][]byte{{0xc1, 0x80}}, invalid: true},
		{name: "malformed access list", transactions: [][]byte{{types.AccessListTxType, 0xc0}}, invalid: true},
		{name: "malformed dynamic fee", transactions: [][]byte{{types.DynamicFeeTxType, 0xc0}}, invalid: true},
		{name: "malformed set code", transactions: [][]byte{{types.SetCodeTxType, 0xc0}}, invalid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, module := newDirectClientForNewPayload(t)

			payload := cltypes.NewEth1Block(clparams.FuluVersion, &clparams.MainnetBeaconConfig)
			payload.BlockNumber = 1
			payload.Extra = solid.NewExtraData()
			payload.Withdrawals = solid.NewStaticListSSZ[*cltypes.Withdrawal](int(clparams.MainnetBeaconConfig.MaxWithdrawalsPerPayload), 44)
			payload.Transactions = solid.NewTransactionsSSZFromTransactions(tc.transactions)
			parentRoot := common.Hash{}
			payloadHash, err := payload.ComputeBlockHash(&parentRoot, cltypes.ComputeExecutionRequestHash(nil), nil)
			require.NoError(t, err)
			payload.BlockHash = payloadHash

			status, err := client.NewPayload(t.Context(), payload, &parentRoot, []common.Hash{}, nil)
			if tc.invalid {
				require.EqualValues(t, PayloadStatusInvalidated, status)
				require.Error(t, err)
				require.Empty(t, module.inserted)
				require.Zero(t, module.validationCalls)
				return
			}
			require.NoError(t, err)
			require.EqualValues(t, PayloadStatusValidated, status)
			require.Len(t, module.inserted, 1)
			require.Len(t, module.inserted[0].Transactions(), len(tc.transactions))
			require.Equal(t, 1, module.validationCalls)
		})
	}
}

func TestDirectNewPayloadRegistersSendersRecovery(t *testing.T) {
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	payload := cltypes.NewEth1Block(clparams.FuluVersion, &clparams.MainnetBeaconConfig)
	payload.BlockNumber = 1
	payload.Extra = solid.NewExtraData()
	payload.Withdrawals = solid.NewStaticListSSZ[*cltypes.Withdrawal](int(clparams.MainnetBeaconConfig.MaxWithdrawalsPerPayload), 44)
	txn, err := types.SignTx(&types.DynamicFeeTransaction{
		CommonTx: types.CommonTx{GasLimit: 21_000},
		ChainID:  *chain.AllProtocolChanges.ChainID,
	}, *types.MakeSigner(chain.AllProtocolChanges, payload.BlockNumber, payload.Time), key)
	require.NoError(t, err)
	raw, err := types.MarshalTransactionsBinary(types.Transactions{txn})
	require.NoError(t, err)
	payload.Transactions = solid.NewTransactionsSSZFromTransactions(raw)
	parentRoot := common.Hash{}
	payload.BlockHash, err = payload.ComputeBlockHash(&parentRoot, cltypes.ComputeExecutionRequestHash(nil), nil)
	require.NoError(t, err)

	module := &newPayloadModuleStub{}
	client, err := NewExecutionClientDirect(chainreader.NewChainReaderEth1(chain.AllProtocolChanges, module, time.Second), nil)
	require.NoError(t, err)
	_, err = client.NewPayload(t.Context(), payload, &parentRoot, []common.Hash{}, nil)
	require.NoError(t, err)

	r, ok := module.recoveries[payload.BlockHash]
	require.True(t, ok, "Caplin must start the recovery before validation, as Engine API newPayload does")
	senders, err := r.Wait(t.Context())
	require.NoError(t, err)
	require.Equal(t, []accounts.Address{accounts.InternAddress(crypto.PubkeyToAddress(key.PublicKey))}, senders)
}

func TestDirectNewPayloadCarriesLatestValidHash(t *testing.T) {
	posParent := &types.Header{}
	powParent := &types.Header{}
	powParent.Difficulty.SetUint64(1)
	posHash := posParent.Hash()
	powHash := powParent.Hash()
	for _, tc := range []struct {
		name            string
		version         clparams.StateVersion
		status          execmodule.ExecutionStatus
		ancestor        *types.Header
		wantLVH         *common.Hash
		invalidEnvelope bool
	}{
		{name: "Fulu bad block with lvh", version: clparams.FuluVersion, status: execmodule.ExecutionStatusBadBlock, ancestor: posParent, wantLVH: &posHash},
		{name: "Fulu bad block with PoW ancestor", version: clparams.FuluVersion, status: execmodule.ExecutionStatusBadBlock, ancestor: powParent, wantLVH: &powHash},
		{name: "Fulu bad block without lvh", version: clparams.FuluVersion, status: execmodule.ExecutionStatusBadBlock},
		{name: "Fulu invalid forkchoice with lvh", version: clparams.FuluVersion, status: execmodule.ExecutionStatusInvalidForkchoice, ancestor: posParent},
		{name: "Gloas bad block with lvh", version: clparams.GloasVersion, status: execmodule.ExecutionStatusBadBlock, ancestor: posParent, wantLVH: &posHash},
		{name: "Gloas bad block with PoW ancestor", version: clparams.GloasVersion, status: execmodule.ExecutionStatusBadBlock, ancestor: powParent, wantLVH: &powHash},
		{name: "Gloas bad block without lvh", version: clparams.GloasVersion, status: execmodule.ExecutionStatusBadBlock, invalidEnvelope: true},
		{name: "Gloas invalid forkchoice with lvh", version: clparams.GloasVersion, status: execmodule.ExecutionStatusInvalidForkchoice, ancestor: posParent, invalidEnvelope: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			module := &newPayloadModuleStub{parent: tc.ancestor, validation: execmodule.ValidationResult{ValidationStatus: tc.status}}
			if tc.ancestor != nil {
				module.validation.LatestValidHash = tc.ancestor.Hash()
			}
			client, err := NewExecutionClientDirect(chainreader.NewChainReaderEth1(chain.AllProtocolChanges, module, time.Second), nil)
			require.NoError(t, err)

			payload := cltypes.NewEth1Block(tc.version, &clparams.MainnetBeaconConfig)
			if tc.version >= clparams.GloasVersion {
				require.NoError(t, payload.BlockAccessList.SetBytes([]byte{0xc0}))
			}
			payload.BlockNumber = 1
			payload.Extra = solid.NewExtraData()
			payload.Withdrawals = solid.NewStaticListSSZ[*cltypes.Withdrawal](int(clparams.MainnetBeaconConfig.MaxWithdrawalsPerPayload), 44)
			payload.Transactions = solid.NewTransactionsSSZFromTransactions(nil)
			parentRoot := common.Hash{}
			payload.BlockHash, err = payload.ComputeBlockHash(&parentRoot, cltypes.ComputeExecutionRequestHash(nil), nil)
			require.NoError(t, err)

			status, err := client.NewPayload(t.Context(), payload, &parentRoot, []common.Hash{}, nil)
			require.Equal(t, 1, module.validationCalls)
			require.EqualValues(t, PayloadStatusInvalidated, status)
			require.Error(t, err)
			require.Equal(t, tc.invalidEnvelope, errors.Is(err, ErrInvalidEnvelope))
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

func TestRetryAssembleBlockReturnsFirstSuccess(t *testing.T) {
	calls := 0
	id, err := retryAssembleBlock(t.Context(), 3, time.Millisecond, time.Millisecond, func(context.Context) (uint64, error) {
		calls++
		if calls < 3 {
			return 0, chainreader.ErrExecutionBusy
		}
		return 7, nil
	})

	require.NoError(t, err)
	require.Equal(t, uint64(7), id)
	require.Equal(t, 3, calls)
}

func TestRetryAssembleBlockStopsOnRejection(t *testing.T) {
	rejected := errors.New("withdrawals before shanghai")
	calls := 0
	_, err := retryAssembleBlock(t.Context(), 30, time.Hour, time.Hour, func(context.Context) (uint64, error) {
		calls++
		return 0, rejected
	})

	// Only contention settles by waiting; a rejection answers the same way however often it is
	// asked, so retrying it just burns the slot.
	require.ErrorIs(t, err, rejected)
	require.Equal(t, 1, calls)
}

func TestRetryAssembleBlockGivesUpAfterAttempts(t *testing.T) {
	calls := 0
	_, err := retryAssembleBlock(t.Context(), 2, time.Millisecond, time.Millisecond, func(context.Context) (uint64, error) {
		calls++
		return 0, chainreader.ErrExecutionBusy
	})

	require.ErrorIs(t, err, chainreader.ErrExecutionBusy)
	require.Equal(t, 2, calls)
}

func TestRetryAssembleBlockStopsWhenContextIsCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	calls := 0
	_, err := retryAssembleBlock(ctx, 30, time.Hour, time.Hour, func(context.Context) (uint64, error) {
		calls++
		cancel()
		return 0, chainreader.ErrExecutionBusy
	})

	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 1, calls)
}

func TestRetryAssembleBlockDoesNotStartWithCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	calls := 0
	_, err := retryAssembleBlock(ctx, 30, time.Hour, time.Hour, func(context.Context) (uint64, error) {
		calls++
		return 0, chainreader.ErrExecutionBusy
	})

	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, calls)
}

func TestRetryAssembleBlockRejectsNoAttempts(t *testing.T) {
	_, err := retryAssembleBlock(t.Context(), 0, time.Millisecond, time.Millisecond, func(context.Context) (uint64, error) {
		return 1, nil
	})
	require.EqualError(t, err, "assemble block requires at least one attempt")
}

func newDirectClientForNewPayload(t *testing.T) (*ExecutionClientDirect, *newPayloadModuleStub) {
	t.Helper()
	module := &newPayloadModuleStub{}
	client, err := NewExecutionClientDirect(chainreader.NewChainReaderEth1(chain.AllProtocolChanges, module, time.Second), nil)
	require.NoError(t, err)
	return client, module
}

func gloasPayloadWithBlobTx(t *testing.T, blobHashes ...common.Hash) *cltypes.Eth1Block {
	t.Helper()
	txn := &types.BlobTx{
		DynamicFeeTransaction: types.DynamicFeeTransaction{CommonTx: types.CommonTx{GasLimit: 21_000, To: &common.Address{1}}},
		BlobVersionedHashes:   blobHashes,
	}
	raw, err := types.MarshalTransactionsBinary(types.Transactions{txn})
	require.NoError(t, err)
	payload := gloas(&clparams.MainnetBeaconConfig, []byte{0xc0})
	payload.Transactions = solid.NewProgressiveTransactionsSSZFromTransactions(raw)
	payload.BlobGasUsed = misc.GetBlobGasUsed(len(blobHashes))
	bal, err := DecodeAndValidateBlockAccessList(payload)
	require.NoError(t, err)
	payload.BlockHash, err = payload.ComputeBlockHash(&common.Hash{}, cltypes.ComputeExecutionRequestHash(nil), bal)
	require.NoError(t, err)
	return payload
}

func TestDirectNewPayloadRejectsBlobHashesTheBidDidNotCommitTo(t *testing.T) {
	v, w := common.Hash{0x01, 0x0a}, common.Hash{0x01, 0x0b}
	for _, tc := range []struct {
		name      string
		inPayload []common.Hash
		expected  []common.Hash
	}{
		{"missing", []common.Hash{v}, []common.Hash{}},
		{"different", []common.Hash{v}, []common.Hash{w}},
		{"reordered", []common.Hash{v, w}, []common.Hash{w, v}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, module := newDirectClientForNewPayload(t)

			status, err := client.NewPayload(t.Context(), gloasPayloadWithBlobTx(t, tc.inPayload...), &common.Hash{}, tc.expected, nil)

			require.ErrorIs(t, err, misc.ErrMismatchBlobHashes)
			require.EqualValues(t, PayloadStatusInvalidated, status)
			require.Empty(t, module.inserted)
			require.Empty(t, module.scheduled)
		})
	}
}

func TestDirectNewPayloadAcceptsMatchingBlobHashes(t *testing.T) {
	v := common.Hash{0x01, 0x0a}
	client, module := newDirectClientForNewPayload(t)

	status, err := client.NewPayload(t.Context(), gloasPayloadWithBlobTx(t, v), &common.Hash{}, []common.Hash{v}, nil)

	require.NoError(t, err)
	require.EqualValues(t, PayloadStatusValidated, status)
	require.Len(t, module.inserted, 1)
}

func TestDirectNewPayloadDefersPurgeForInvalidBlobHashVersion(t *testing.T) {
	client, module := newDirectClientForNewPayload(t)
	hashes := []common.Hash{{0x02}}
	payload := gloasPayloadWithBlobTx(t, hashes...)

	status, err := client.NewPayload(t.Context(), payload, &common.Hash{}, hashes, nil)
	require.EqualValues(t, PayloadStatusInvalidated, status)
	require.ErrorIs(t, err, misc.ErrInvalidVersionedHash)
	require.Equal(t, []common.Hash{payload.BlockHash}, module.scheduled)
}

func TestDirectNewPayloadDefersPurgeOnHashMismatch(t *testing.T) {
	client, module := newDirectClientForNewPayload(t)
	payload := gloasPayloadWithBlobTx(t, common.Hash{0x01})
	payload.BlobGasUsed = 0
	root := &common.Hash{}
	hash, err := payload.ComputeBlockHash(root, cltypes.ComputeExecutionRequestHash(nil), nil)
	require.NoError(t, err)
	payload.BlockHash = hash

	status, err := client.NewPayload(t.Context(), payload, root, []common.Hash{}, nil)
	require.Equal(t, []common.Hash{hash}, module.scheduled)
	require.ErrorIs(t, err, misc.ErrMismatchBlobHashes)
	require.EqualValues(t, PayloadStatusInvalidated, status)
}

func TestDirectNewPayloadRejectsIncorrectBlobGasUsed(t *testing.T) {
	hashes := []common.Hash{{0x01}}
	posParent := &types.Header{}
	powParent := &types.Header{}
	powParent.Difficulty.SetUint64(1)
	posHash := posParent.Hash()

	for _, tc := range []struct {
		name          string
		parent        *types.Header
		canonicalHash common.Hash
		validatedHash common.Hash
		canonicalErr  error
		wantHash      *common.Hash
	}{
		{name: "stored parent awaiting validation", parent: posParent},
		{name: "canonical parent", parent: posParent, canonicalHash: posHash, wantHash: &posHash},
		{name: "validated side-chain parent", parent: posParent, validatedHash: posHash, wantHash: &posHash},
		{name: "proof-of-work parent", parent: powParent, canonicalHash: powParent.Hash(), wantHash: new(common.Hash)},
		{name: "parent lookup failed", parent: posParent, canonicalErr: context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, module := newDirectClientForNewPayload(t)
			module.parent = tc.parent
			module.canonicalHash = tc.canonicalHash
			module.validatedHash = tc.validatedHash
			module.canonicalErr = tc.canonicalErr
			payload := gloasPayloadWithBlobTx(t, hashes...)
			payload.ParentHash = tc.parent.Hash()
			payload.BlobGasUsed = 0
			blockHash, err := payload.ComputeBlockHash(&common.Hash{}, cltypes.ComputeExecutionRequestHash(nil), nil)
			require.NoError(t, err)
			payload.BlockHash = blockHash

			status, err := client.NewPayload(t.Context(), payload, &common.Hash{}, hashes, nil)
			require.Empty(t, module.inserted)
			require.Equal(t, []common.Hash{blockHash}, module.scheduled)
			if tc.canonicalErr != nil {
				require.ErrorIs(t, err, context.Canceled)
				require.EqualValues(t, PayloadStatusNone, status)
				return
			}
			require.ErrorContains(t, err, "blobGasUsed by execution")
			require.EqualValues(t, PayloadStatusInvalidated, status)
			var invalid *InvalidPayloadError
			if tc.wantHash != nil {
				require.ErrorAs(t, err, &invalid)
				require.Equal(t, *tc.wantHash, invalid.LatestValidHash)
				require.NotErrorIs(t, err, ErrInvalidEnvelope)
			} else {
				require.ErrorIs(t, err, ErrInvalidEnvelope)
				require.NotErrorAs(t, err, &invalid)
			}
		})
	}
}

func TestDirectNewPayloadTreatsNilBlobHashesAsACallerError(t *testing.T) {
	client, module := newDirectClientForNewPayload(t)

	status, err := client.NewPayload(t.Context(), gloasPayloadWithBlobTx(t, common.Hash{0x01}), &common.Hash{}, nil, nil)

	require.ErrorIs(t, err, misc.ErrNilBlobHashes)
	require.EqualValues(t, PayloadStatusNone, status)
	require.Empty(t, module.inserted)
}

// The usual contention is the forkchoice update's own commit, which ends within tens of
// milliseconds, so the first retries come quickly; longer contention backs off to the cap.
func TestAssembleRetryDelayBacksOffToTheCap(t *testing.T) {
	var delays []time.Duration
	for retry := range 7 {
		delays = append(delays, assembleRetryDelay(retry, 10*time.Millisecond, 200*time.Millisecond))
	}
	require.Equal(t, []time.Duration{
		10 * time.Millisecond, 20 * time.Millisecond, 40 * time.Millisecond, 80 * time.Millisecond,
		160 * time.Millisecond, 200 * time.Millisecond, 200 * time.Millisecond,
	}, delays)
}

// One busy answer costs the first, short delay, not the cap.
func TestRetryAssembleBlockRetriesOneBusyAnswerQuickly(t *testing.T) {
	calls := 0
	start := time.Now()
	id, err := retryAssembleBlock(t.Context(), 30, 10*time.Millisecond, 5*time.Second, func(context.Context) (uint64, error) {
		calls++
		if calls == 1 {
			return 0, chainreader.ErrExecutionBusy
		}
		return 7, nil
	})

	require.NoError(t, err)
	require.Equal(t, uint64(7), id)
	require.Less(t, time.Since(start), time.Second)
}
