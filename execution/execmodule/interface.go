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

package execmodule

import (
	"context"
	"fmt"
	"time"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/builder"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/types"
)

// ExecutionStatus is a native equivalent of the proto ExecutionStatus enum.
// The numeric values intentionally match the proto constants for easy conversion.
type ExecutionStatus int32

const (
	ExecutionStatusSuccess           ExecutionStatus = 0
	ExecutionStatusBadBlock          ExecutionStatus = 1
	ExecutionStatusTooFarAway        ExecutionStatus = 2
	ExecutionStatusMissingSegment    ExecutionStatus = 3
	ExecutionStatusInvalidForkchoice ExecutionStatus = 4
	ExecutionStatusBusy              ExecutionStatus = 5
	ExecutionStatusReorgTooDeep      ExecutionStatus = 6
)

func (s ExecutionStatus) String() string {
	switch s {
	case ExecutionStatusSuccess:
		return "Success"
	case ExecutionStatusBadBlock:
		return "BadBlock"
	case ExecutionStatusTooFarAway:
		return "TooFarAway"
	case ExecutionStatusMissingSegment:
		return "MissingSegment"
	case ExecutionStatusInvalidForkchoice:
		return "InvalidForkchoice"
	case ExecutionStatusBusy:
		return "Busy"
	case ExecutionStatusReorgTooDeep:
		return "ReorgTooDeep"
	default:
		return fmt.Sprintf("ExecutionStatus(%d)", int32(s))
	}
}

// ValidationResult is the native return type for ValidateChain.
type ValidationResult struct {
	ValidationStatus ExecutionStatus
	LatestValidHash  common.Hash
	ValidationError  string
}

// BlockStateView reads a block: blockTx holds the block and its executed state, parentState the latest state of its parent.
type BlockStateView func(blockTx kv.TemporalTx, parentState kv.TemporalGetter) error

// ForkChoiceResult is the native return type for UpdateForkChoice.
type ForkChoiceResult struct {
	Status          ExecutionStatus
	LatestValidHash common.Hash
	ValidationError string
	MissingHash     common.Hash
	RejectedHeaders *RejectedHeaders
	// UpdateInProgress distinguishes admitted asynchronous work from a Busy rejection.
	UpdateInProgress bool
}

// BadHeaderCacheSize bounds the recent rejections kept for forkchoice retries.
const BadHeaderCacheSize = 96

// RejectedHeaders lists consecutive hashes ending at the header that failed verification.
// A fresh rejection starts at the requested head. After cleanup, a retry may identify
// only the failed header. Its parent may still be awaiting validation.
type RejectedHeaders struct {
	Hashes     []common.Hash
	ParentHash common.Hash
}

// ForkChoiceState is the native return type for GetForkChoice.
type ForkChoiceState struct {
	HeadHash      common.Hash
	SafeHash      common.Hash
	FinalizedHash common.Hash
}

// AssembleBlockResult is the native return type for AssembleBlock.
type AssembleBlockResult struct {
	// Busy is true when the execution module is already processing a request
	// and cannot start a new block build immediately.
	Busy      bool
	PayloadID uint64
}

// AssembledBlockResult is the native return type for GetAssembledBlock.
type AssembledBlockResult struct {
	// Busy is true when the module was already occupied, not when the builder is still working:
	// otherwise the call waits for the builder to finish.
	Busy bool
	// Unknown is true when no builder is held for the payload id, so nothing will ever arrive for
	// it. A caller polling that id cannot otherwise tell it from a build still running.
	Unknown bool
	// Block holds the assembled block with receipts and requests.
	// Nil when Busy or Unknown is true, or when the builder produced nothing.
	Block      *types.BlockWithReceipts
	BlockValue *uint256.Int
}

// PayloadBody is a block body in engine-API format.
// Unlike types.RawBody it contains no uncle headers and includes the encoded
// block access list (for Amsterdam+ chains).
type PayloadBody struct {
	Transactions    [][]byte
	Withdrawals     []*types.Withdrawal
	BlockAccessList []byte // RLP-encoded block access list, nil for pre-Amsterdam blocks
}

// ExecutionModule is a plain Go interface for the in-process execution module.
// It replaces the gRPC ExecutionClient/ExecutionServer interfaces for callers
// that communicate with the execution module within the same process.
//
// All methods use native Erigon types (common.Hash, *types.Header, …) rather
// than protobuf-generated types, eliminating the serialisation round-trip and
// the proto↔native conversion layer that previously lived in
// execution/execmodule/moduleutil/grpc.go and node/direct/execution_client.go.
type ExecutionModule interface {
	// --- Block insertion --------------------------------------------------

	// InsertBlocks stores one or more blocks in the execution layer.
	// Returns ExecutionStatusSuccess on success or a non-success status on
	// rejection (e.g. ExecutionStatusTooFarAway).
	InsertBlocks(ctx context.Context, blocks []*types.Block) (ExecutionStatus, error)

	// InsertBlockWithCheck runs check under the execution semaphore before any state changes.
	// If check returns an error, the block is left untouched and the caller receives that error.
	InsertBlockWithCheck(ctx context.Context, block *types.Block, check func() error) (ExecutionStatus, error)

	AddSendersRecovery(blockHash common.Hash, recovery *exec.SendersRecovery)

	SenderCache() *types.SenderCache

	// --- Chain validation -------------------------------------------------

	// ScheduleBadBlockPurge queues removal of a single noncanonical block. Call it only after
	// verifying the block hash and finding an error in the block itself. A full queue or shutdown
	// can skip cleanup. A later insertion can store the block again.
	ScheduleBadBlockPurge(hash common.Hash, number uint64)

	// ValidateChain validates the chain ending at block.
	ValidateChain(ctx context.Context, block *types.Block) (ValidationResult, error)

	// ValidateChainAndView is ValidateChain that, for a VALID block, also returns a view that calls fn with the
	// block's state. The view holds no module lock and must be called once; the caller may first release its own
	// locks. A nil view means fn already ran, for a tip on a side fork whose state the module drops once released,
	// or that there is no state: a committed block whose changesets are pruned. It reads a committed block without
	// the module, waits up to wait for a busy module, and executes again a block whose state is no longer held.
	ValidateChainAndView(ctx context.Context, block *types.Block, wait time.Duration, fn BlockStateView) (ValidationResult, func() error, error)

	// --- Fork choice ------------------------------------------------------

	// UpdateForkChoice updates the canonical head, safe, and finalized block
	// hashes.  The caller may set a deadline on ctx to bound how long to wait
	// synchronously: an admitted update that exceeds the deadline returns Busy
	// with UpdateInProgress set so the caller can poll with GetForkChoice.
	// TooFarAway reports state ahead of the blocks; the canonical chain up to
	// headHash is already committed when it is returned.
	// A fresh header rejection triggers callbacks under the execution semaphore
	// before branch cleanup, even if the caller's deadline has passed. A cached
	// rejection skips both the callbacks and branch cleanup.
	// If the worker cannot read execution progress to check the failed header's
	// parent, callbacks receive the rejection and a waiting caller receives the read error.
	UpdateForkChoice(ctx context.Context, headHash, safeHash, finalizedHash common.Hash, reportRejected ...func(ForkChoiceResult)) (ForkChoiceResult, error)

	// GetForkChoice returns the current fork choice state (head, safe,
	// finalized).
	GetForkChoice(ctx context.Context) (ForkChoiceState, error)

	// --- Block building ---------------------------------------------------

	// AssembleBlock initiates building a block. Busy reports that the execution module is occupied;
	// otherwise PayloadID identifies the new build.
	// Unfinished explicit-list builds (RequireAllTransactions) are discarded when ctx ends.
	// Ordinary payload builds remain available for later retrieval after the requesting call ends.
	AssembleBlock(ctx context.Context, params *builder.Parameters) (AssembleBlockResult, error)

	// GetAssembledBlock stops and waits for payloadID's builder. Busy reports that the execution
	// module is occupied; Unknown reports that no builder is held for payloadID.
	GetAssembledBlock(ctx context.Context, payloadID uint64) (AssembledBlockResult, error)

	// --- Header / body queries --------------------------------------------

	// CurrentHeader returns the canonical head block header.
	CurrentHeader(ctx context.Context) (*types.Header, error)

	// GetHeader returns the header for the block identified by blockHash
	// and/or blockNumber.  Pass nil for either argument to let the
	// implementation resolve the missing value from the database.
	// Returns nil (no error) when the block is not found.
	GetHeader(ctx context.Context, blockHash *common.Hash, blockNumber *uint64) (*types.Header, error)

	// GetHeadersByRange returns canonical headers from one read view,
	// truncated at the latest known block. Unavailable headers within
	// the range are returned as nil entries.
	GetHeadersByRange(ctx context.Context, start, count uint64) ([]*types.Header, error)

	// GetBody returns the raw body for the block identified by blockHash
	// and/or blockNumber.  Pass nil for an unknown argument.
	// Returns nil (no error) when the block is not found.
	GetBody(ctx context.Context, blockHash *common.Hash, blockNumber *uint64) (*types.RawBody, error)

	// HasBlock reports whether a block with the given hash and/or number is
	// stored locally.
	HasBlock(ctx context.Context, blockHash *common.Hash, blockNumber *uint64) (bool, error)

	// GetBodiesByRange returns the raw bodies for the canonical blocks in
	// [start, start+count).
	GetBodiesByRange(ctx context.Context, start, count uint64) ([]*types.RawBody, error)

	// GetBodiesByHashes returns the raw bodies for the given block hashes in
	// the same order.  A nil entry is returned for unknown hashes.
	GetBodiesByHashes(ctx context.Context, hashes []common.Hash) ([]*types.RawBody, error)

	// GetPayloadBodiesByHash returns bodies in engine-API format for the
	// given hashes.  A nil entry is returned for unknown hashes.
	GetPayloadBodiesByHash(ctx context.Context, hashes []common.Hash) ([]*PayloadBody, error)

	// GetPayloadBodiesByRange returns bodies in engine-API format for the
	// canonical blocks in [start, start+count).
	GetPayloadBodiesByRange(ctx context.Context, start, count uint64) ([]*PayloadBody, error)

	// --- Hash / number queries --------------------------------------------

	// IsCanonicalHash reports whether blockHash belongs to the canonical
	// chain and Execution progress has reached its height.
	IsCanonicalHash(ctx context.Context, blockHash common.Hash) (bool, error)

	// IsValidated reports whether a payload with blockHash already passed
	// validation.
	IsValidated(blockHash common.Hash) bool

	// GetHeaderHashNumber returns the block number for blockHash, or nil
	// when the hash is unknown.
	GetHeaderHashNumber(ctx context.Context, blockHash common.Hash) (*uint64, error)

	// GetTD returns the total difficulty for the block identified by
	// blockHash and/or blockNumber.  Pass nil for an unknown argument.
	// Returns nil (no error) when the block is not found.
	GetTD(ctx context.Context, blockHash *common.Hash, blockNumber *uint64) (*uint256.Int, error)

	// --- Module state -----------------------------------------------------

	// Ready reports whether the execution module has finished its startup
	// sequence and is ready to serve requests.
	Ready(ctx context.Context) (bool, error)

	// FrozenBlocks returns the number of blocks stored in read-only snapshots
	// and whether there is a gap between the snapshot tip and the live
	// database.
	FrozenBlocks(ctx context.Context) (frozenBlocks uint64, hasGap bool, err error)

	// IsAdminUnwindInProgress reports whether an admin SetHead (mode B)
	// is currently mid-flight inside Provider.Unwind. EngineServer
	// queries this in newPayload + forkchoiceUpdated and returns
	// SyncingStatus to the CL when true, so Caplin holds off pushing
	// fresh FCU events while the unwind runs.
	IsAdminUnwindInProgress() bool

	// InclusionList builds an inclusion list for EIP-7805 from its view of the mempool.
	InclusionList(ctx context.Context) (types.Transactions, error)
}
