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

package chainreader

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"time"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/builder"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/engineapi/engine_types"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/execmodule"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/gointerfaces/typesproto"
)

type checkedBlockInserter interface {
	InsertBlockWithCheck(context.Context, *types.Block, func() error) (execmodule.ExecutionStatus, error)
}

type badBlockPurger interface {
	ScheduleBadBlockPurge(common.Hash, uint64)
}

type forkChoiceWithRejections interface {
	UpdateForkChoiceWithRejections(context.Context, common.Hash, common.Hash, common.Hash, func(execmodule.ForkChoiceResult)) (execmodule.ForkChoiceResult, error)
}

var (
	_ checkedBlockInserter     = (*execmodule.ExecModule)(nil)
	_ badBlockPurger           = (*execmodule.ExecModule)(nil)
	_ forkChoiceWithRejections = (*execmodule.ExecModule)(nil)
)

type ChainReaderWriterEth1 struct {
	cfg             *chain.Config
	executionModule execmodule.ExecutionModule

	fcuTimeout time.Duration
}

func NewChainReaderEth1(cfg *chain.Config, executionModule execmodule.ExecutionModule, fcuTimeout time.Duration) ChainReaderWriterEth1 {
	return ChainReaderWriterEth1{
		cfg:             cfg,
		executionModule: executionModule,
		fcuTimeout:      fcuTimeout,
	}
}

func (c ChainReaderWriterEth1) BeginPayload() func() {
	if module, ok := c.executionModule.(interface{ BeginPayload() func() }); ok {
		return module.BeginPayload()
	}
	return func() {}
}

func (c ChainReaderWriterEth1) Config() *chain.Config {
	return c.cfg
}

func (c ChainReaderWriterEth1) CurrentHeader(ctx context.Context) *types.Header {
	h, err := c.executionModule.CurrentHeader(ctx)
	if err != nil {
		log.Warn("[engine] CurrentHeader", "err", err)
		return nil
	}
	return h
}

func (c ChainReaderWriterEth1) GetHeader(ctx context.Context, hash common.Hash, number uint64) *types.Header {
	h, err := c.executionModule.GetHeader(ctx, &hash, &number)
	if err != nil {
		log.Warn("[engine] GetHeader", "err", err)
		return nil
	}
	return h
}

func (c ChainReaderWriterEth1) GetBlockByHash(ctx context.Context, hash common.Hash) *types.Block {
	header := c.GetHeaderByHash(ctx, hash)
	if header == nil {
		return nil
	}

	number := header.Number.Uint64()
	body, err := c.executionModule.GetBody(ctx, &hash, &number)
	if err != nil {
		log.Warn("[engine] GetBlockByHash", "err", err)
		return nil
	}
	if body == nil {
		return nil
	}
	txs, err := types.DecodeTransactions(body.Transactions)
	if err != nil {
		log.Warn("[engine] GetBlockByHash", "err", err)
		return nil
	}
	return types.NewBlock(header, txs, nil, nil, body.Withdrawals, nil)
}

func (c ChainReaderWriterEth1) GetBlockByNumber(ctx context.Context, number uint64) *types.Block {
	header := c.GetHeaderByNumber(ctx, number)
	if header == nil {
		return nil
	}

	body, err := c.executionModule.GetBody(ctx, nil, &number)
	if err != nil {
		log.Warn("[engine] GetBlockByNumber", "err", err)
		return nil
	}
	if body == nil {
		return nil
	}
	txs, err := types.DecodeTransactions(body.Transactions)
	if err != nil {
		log.Warn("[engine] GetBlockByNumber", "err", err)
		return nil
	}
	return types.NewBlock(header, txs, nil, nil, body.Withdrawals, nil)
}

func (c ChainReaderWriterEth1) GetHeaderByHash(ctx context.Context, hash common.Hash) *types.Header {
	h, err := c.HeaderByHash(ctx, hash)
	if err != nil {
		log.Warn("[engine] GetHeaderByHash", "err", err)
		return nil
	}
	return h
}

func (c ChainReaderWriterEth1) HeaderByHash(ctx context.Context, hash common.Hash) (*types.Header, error) {
	return c.executionModule.GetHeader(ctx, &hash, nil)
}

func (c ChainReaderWriterEth1) GetHeaderByNumber(ctx context.Context, number uint64) *types.Header {
	h, err := c.executionModule.GetHeader(ctx, nil, &number)
	if err != nil {
		log.Warn("[engine] GetHeaderByNumber", "err", err)
		return nil
	}
	return h
}

func (c ChainReaderWriterEth1) GetTd(ctx context.Context, hash common.Hash, number uint64) *uint256.Int {
	td, err := c.executionModule.GetTD(ctx, &hash, &number)
	if err != nil {
		log.Warn("[engine] GetTd", "err", err)
		return nil
	}
	return td
}

func (c ChainReaderWriterEth1) GetBodiesByHashes(ctx context.Context, hashes []common.Hash) ([]*types.RawBody, error) {
	return c.executionModule.GetBodiesByHashes(ctx, hashes)
}

func (c ChainReaderWriterEth1) GetBodiesByRange(ctx context.Context, start, count uint64) ([]*types.RawBody, error) {
	return c.executionModule.GetBodiesByRange(ctx, start, count)
}

func (c ChainReaderWriterEth1) GetPayloadBodiesByHash(ctx context.Context, hashes []common.Hash) ([]*engine_types.ExecutionPayloadBodyV2, error) {
	bodies, err := c.executionModule.GetPayloadBodiesByHash(ctx, hashes)
	if err != nil {
		return nil, err
	}
	return convertPayloadBodies(bodies), nil
}

func (c ChainReaderWriterEth1) GetPayloadBodiesByRange(ctx context.Context, start, count uint64) ([]*engine_types.ExecutionPayloadBodyV2, error) {
	bodies, err := c.executionModule.GetPayloadBodiesByRange(ctx, start, count)
	if err != nil {
		return nil, err
	}
	return convertPayloadBodies(bodies), nil
}

func convertPayloadBodies(bodies []*execmodule.PayloadBody) []*engine_types.ExecutionPayloadBodyV2 {
	result := make([]*engine_types.ExecutionPayloadBodyV2, len(bodies))
	for i, body := range bodies {
		if body == nil {
			continue
		}
		txs := make([]hexutil.Bytes, len(body.Transactions))
		for j, tx := range body.Transactions {
			txs[j] = tx
		}
		var blockAccessList *hexutil.Bytes
		if body.BlockAccessList != nil {
			bal := hexutil.Bytes(body.BlockAccessList)
			blockAccessList = &bal
		}
		result[i] = &engine_types.ExecutionPayloadBodyV2{
			Transactions:    txs,
			Withdrawals:     body.Withdrawals,
			BlockAccessList: blockAccessList,
		}
	}
	return result
}

func (c ChainReaderWriterEth1) Ready(ctx context.Context) (bool, error) {
	return c.executionModule.Ready(ctx)
}

func (c ChainReaderWriterEth1) HeaderNumber(ctx context.Context, hash common.Hash) (*uint64, error) {
	return c.executionModule.GetHeaderHashNumber(ctx, hash)
}

func (c ChainReaderWriterEth1) IsCanonicalHash(ctx context.Context, hash common.Hash) (bool, error) {
	return c.executionModule.IsCanonicalHash(ctx, hash)
}

func (c ChainReaderWriterEth1) IsValidated(hash common.Hash) bool {
	return c.executionModule.IsValidated(hash)
}

func (c ChainReaderWriterEth1) IsKnownValid(ctx context.Context, hash common.Hash) (bool, error) {
	canonical, err := c.IsCanonicalHash(ctx, hash)
	if err != nil {
		return false, err
	}
	return canonical || c.IsValidated(hash), nil
}

func (c ChainReaderWriterEth1) KnownValidHash(ctx context.Context, hash common.Hash) (*common.Hash, error) {
	valid, err := c.IsKnownValid(ctx, hash)
	if err != nil || !valid {
		return nil, err
	}
	return c.LatestValidHash(ctx, hash)
}

func (c ChainReaderWriterEth1) LatestValidHash(ctx context.Context, ancestor common.Hash) (*common.Hash, error) {
	if ancestor == (common.Hash{}) {
		return nil, nil
	}
	header, err := c.HeaderByHash(ctx, ancestor)
	if err != nil || header == nil {
		return nil, err
	}
	if !misc.IsPoSHeader(header) {
		return new(common.Hash), nil
	}
	return &ancestor, nil
}

func (c ChainReaderWriterEth1) FrozenBlocks(ctx context.Context) (uint64, bool) {
	frozen, hasGap, err := c.executionModule.FrozenBlocks(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return 0, false
		}
		panic(err)
	}
	return frozen, hasGap
}

func (c ChainReaderWriterEth1) InsertBlocks(ctx context.Context, blocks []*types.Block) error {
	return checkInsertionResult(c.executionModule.InsertBlocks(ctx, blocks))
}

func (c ChainReaderWriterEth1) InsertBlockWithCheck(ctx context.Context, block *types.Block, check func() error) error {
	if module, ok := c.executionModule.(checkedBlockInserter); ok {
		return checkInsertionResult(module.InsertBlockWithCheck(ctx, block, check))
	}
	if err := check(); err != nil {
		return err
	}
	return c.InsertBlock(ctx, block)
}

func checkInsertionResult(status execmodule.ExecutionStatus, err error) error {
	if err != nil {
		return err
	}
	if status != execmodule.ExecutionStatusSuccess {
		return fmt.Errorf("InsertBlocks: invalid code received from execution module: %s", status)
	}
	return nil
}

func (c ChainReaderWriterEth1) StartSendersRecovery(ctx context.Context, blockHash common.Hash, header *types.Header, txns types.Transactions) {
	if len(txns) == 0 {
		return
	}
	c.executionModule.AddSendersRecovery(blockHash, exec.StartSendersRecovery(ctx, types.MakeSigner(c.cfg, header.Number.Uint64(), header.Time), txns))
}

func (c ChainReaderWriterEth1) InsertBlock(ctx context.Context, block *types.Block) error {
	return c.InsertBlocks(ctx, []*types.Block{block})
}

func (c ChainReaderWriterEth1) ScheduleBadBlockPurge(hash common.Hash, number uint64) {
	if module, ok := c.executionModule.(badBlockPurger); ok {
		module.ScheduleBadBlockPurge(hash, number)
	}
}

func (c ChainReaderWriterEth1) ValidateChain(ctx context.Context, block *types.Block) (execmodule.ExecutionStatus, *string, common.Hash, error) {
	result, err := c.executionModule.ValidateChain(ctx, block)
	if err != nil {
		return 0, nil, common.Hash{}, err
	}
	var validationError *string
	if len(result.ValidationError) > 0 {
		validationError = &result.ValidationError
	}
	return result.ValidationStatus, validationError, result.LatestValidHash, nil
}

func (c ChainReaderWriterEth1) UpdateForkChoice(ctx context.Context, headHash, safeHash, finalizeHash common.Hash, timeoutOverride ...uint64) (execmodule.ExecutionStatus, *string, common.Hash, error) {
	result, err := c.UpdateForkChoiceResult(ctx, headHash, safeHash, finalizeHash, timeoutOverride...)
	if err != nil {
		return 0, nil, common.Hash{}, err
	}
	var validationError *string
	if len(result.ValidationError) > 0 {
		validationError = &result.ValidationError
	}
	return result.Status, validationError, result.LatestValidHash, nil
}

func (c ChainReaderWriterEth1) UpdateForkChoiceResult(ctx context.Context, headHash, safeHash, finalizeHash common.Hash, timeoutOverride ...uint64) (execmodule.ForkChoiceResult, error) {
	// Apply timeout via context so the native UpdateForkChoice returns Busy on deadline exceeded.
	timeout := c.fcuTimeout
	if len(timeoutOverride) > 0 {
		timeout = time.Duration(timeoutOverride[0]) * time.Millisecond
	}
	return c.updateForkChoice(ctx, headHash, safeHash, finalizeHash, timeout, nil)
}

func (c ChainReaderWriterEth1) UpdateForkChoiceWithRejections(ctx context.Context, headHash, safeHash, finalizeHash common.Hash, report func(execmodule.ForkChoiceResult)) (execmodule.ForkChoiceResult, error) {
	return c.updateForkChoice(ctx, headHash, safeHash, finalizeHash, c.fcuTimeout, report)
}

func (c ChainReaderWriterEth1) updateForkChoice(ctx context.Context, headHash, safeHash, finalizeHash common.Hash, timeout time.Duration, report func(execmodule.ForkChoiceResult)) (execmodule.ForkChoiceResult, error) {
	callCtx := ctx
	if timeout > 0 {
		var cancel context.CancelFunc
		callCtx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	if module, ok := c.executionModule.(forkChoiceWithRejections); ok && report != nil {
		return module.UpdateForkChoiceWithRejections(callCtx, headHash, safeHash, finalizeHash, report)
	}
	return c.executionModule.UpdateForkChoice(callCtx, headHash, safeHash, finalizeHash)
}

func (c ChainReaderWriterEth1) GetForkChoice(ctx context.Context) (headHash, finalizedHash, safeHash common.Hash, err error) {
	state, err := c.executionModule.GetForkChoice(ctx)
	if err != nil {
		log.Warn("[engine] GetForkChoice", "err", err)
		return
	}
	return state.HeadHash, state.FinalizedHash, state.SafeHash, nil
}

func (c ChainReaderWriterEth1) HasBlock(ctx context.Context, hash common.Hash) (bool, error) {
	return c.executionModule.HasBlock(ctx, &hash, nil)
}

// ErrExecutionBusy reports that the execution module was already occupied, which settles on its
// own, as opposed to a rejection that returns the same answer however many times it is asked.
var ErrExecutionBusy = errors.New("execution module is busy")

// ErrUnknownPayload reports that no builder is held for a payload id, so nothing will ever arrive
// for it. Without it a caller polling that id cannot tell it from a build still running.
var ErrUnknownPayload = errors.New("unknown payload id")

func (c ChainReaderWriterEth1) AssembleBlock(ctx context.Context, baseHash common.Hash, attributes *engine_types.PayloadAttributes) (id uint64, err error) {
	params := &builder.Parameters{
		ParentHash:            baseHash,
		Timestamp:             uint64(attributes.Timestamp),
		PrevRandao:            attributes.PrevRandao,
		SuggestedFeeRecipient: attributes.SuggestedFeeRecipient,
		Withdrawals:           attributes.Withdrawals,
		SlotNumber:            (*uint64)(attributes.SlotNumber),
		TargetGasLimit:        (*uint64)(attributes.TargetGasLimit),
		ParentBeaconBlockRoot: attributes.ParentBeaconBlockRoot,
	}
	result, err := c.executionModule.AssembleBlock(ctx, params)
	if err != nil {
		return 0, err
	}
	if result.Busy {
		return 0, ErrExecutionBusy
	}
	return result.PayloadID, nil
}

func (c ChainReaderWriterEth1) GetAssembledBlock(ctx context.Context, id uint64) (*cltypes.Eth1Block, *engine_types.BlobsBundle, *typesproto.RequestsBundle, *big.Int, error) {
	result, err := c.executionModule.GetAssembledBlock(ctx, id)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	if result.Busy {
		return nil, nil, nil, nil, ErrExecutionBusy
	}
	if result.Unknown {
		return nil, nil, nil, nil, ErrUnknownPayload
	}
	if result.Block == nil {
		return nil, nil, nil, nil, nil
	}

	br := result.Block
	block := br.Block
	payload, err := engine_types.ExecutionPayloadFromBlock(block)
	if err != nil {
		return nil, nil, nil, nil, err
	}

	// The beacon block producer supplies the consensus version.
	eth1Block, err := payload.ToEth1Block(clparams.Phase0Version, &clparams.MainnetBeaconConfig)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	if eth1Block.Extra == nil {
		eth1Block.Extra = solid.NewExtraData()
	}
	if eth1Block.Withdrawals == nil {
		eth1Block.Withdrawals = solid.NewStaticListSSZ[*cltypes.Withdrawal](int(clparams.MainnetBeaconConfig.MaxWithdrawalsPerPayload), 44)
	}

	// Blob bundle
	blobsBundle, err := engine_types.BlobsBundleFromTransactions(block.Transactions())
	if err != nil {
		return nil, nil, nil, nil, err
	}

	// Requests bundle
	var requestsBundle *typesproto.RequestsBundle
	if br.Requests != nil {
		requestsBundle = &typesproto.RequestsBundle{}
		for _, r := range br.Requests {
			requestsBundle.Requests = append(requestsBundle.Requests, r.Encode())
		}
	}

	blockValue := result.BlockValue.ToBig()

	return eth1Block, blobsBundle, requestsBundle, blockValue, nil
}
