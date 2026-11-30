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

package execution_client

import (
	"context"
	"errors"
	"math/big"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/builder"
	"github.com/erigontech/erigon/execution/engineapi/engine_types"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/gointerfaces/typesproto"
)

// ErrForkChoiceUpdateTimeout reports that the execution layer did not answer a forkchoice update
// in time. The update is not refused by it - the execution layer may still apply it - and no
// payload id came back, so a caller that needed one has to treat this as a failure rather than as
// an empty success.
var ErrForkChoiceUpdateTimeout = errors.New("forkchoice update timed out")

// ErrForkChoiceUpdateBusy reports that the execution module did not start the update.
var ErrForkChoiceUpdateBusy = errors.New("forkchoice update was not started because the execution module is busy")

// ErrForkChoiceUpdateNoPayloadID reports that an attribute-bearing update did not start a payload build.
var ErrForkChoiceUpdateNoPayloadID = errors.New("forkchoice update returned no payload ID")

// legacyGrpcDeadlineMessage is what a deadline used to be recognised by. Kept as a last resort for
// a transport that reports one without a status code or a wrapped context error.
const legacyGrpcDeadlineMessage = "rpc error: code = DeadlineExceeded desc = context deadline exceeded"

// isDeadlineExceeded reports whether err is the execution layer running out of time, by the
// context, by the gRPC status, or by the message a transport that carries neither would produce.
func isDeadlineExceeded(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	if status.Code(err) == codes.DeadlineExceeded {
		return true
	}
	return err.Error() == legacyGrpcDeadlineMessage
}

// ExecutionEngine is used only for syncing up very close to chain tip and to stay in sync.
// It pretty much mimics engine API.

//go:generate mockgen -typed=true -source=./interface.go -destination=./execution_engine_mock.go -package=execution_client . ExecutionEngine
type ExecutionEngine interface {
	NewPayload(ctx context.Context, payload *cltypes.Eth1Block, beaconParentRoot *common.Hash, versionedHashes []common.Hash, executionRequestsList []hexutil.Bytes) (PayloadStatus, error)
	ForkChoiceUpdate(ctx context.Context, finalized, safe, head common.Hash, attributes *engine_types.PayloadAttributes, version clparams.StateVersion) ([]byte, error)
	// NewPayloadAttrs delivers the next block's payload attributes (built per slot from the head beacon state,
	// on every client) to the EL ahead of block production, so a DAG-L2 based rollup can start executing the
	// block early. head is the parent (fork-choice head) execution hash. No-op on engines that don't support it.
	NewPayloadAttrs(ctx context.Context, head common.Hash, attributes *engine_types.PayloadAttributes, proposerIndex uint64) error
	// ProposalLookaheadUpdated replaces the EL's set of upcoming slots this node's validators propose (EIP-8449).
	ProposalLookaheadUpdated(ctx context.Context, proposals []builder.Proposal) error
	SupportInsertion() bool
	InsertBlocks(ctx context.Context, blocks []*types.Block) error
	InsertBlock(ctx context.Context, block *types.Block) error
	CurrentHeader(ctx context.Context) (*types.Header, error)
	GetHeaderByHash(ctx context.Context, hash common.Hash) (*types.Header, error)
	IsCanonicalHash(ctx context.Context, hash common.Hash) (bool, error)
	Ready(ctx context.Context) (bool, error)
	// Range methods
	GetBodiesByRange(ctx context.Context, start, count uint64) ([]*types.RawBody, error)
	GetBodiesByHashes(ctx context.Context, hashes []common.Hash) ([]*types.RawBody, error)
	// Callers must not modify returned block access lists because they may share memory with an EL cache.
	GetPayloadBodiesByHash(ctx context.Context, hashes []common.Hash) ([]*engine_types.ExecutionPayloadBodyV2, error)
	HasBlock(ctx context.Context, hash common.Hash) (bool, error)
	// Snapshots
	FrozenBlocks(ctx context.Context) uint64
	HasGapInSnapshots(ctx context.Context) bool
	// Block production
	GetAssembledBlock(ctx context.Context, id []byte, version clparams.StateVersion) (*cltypes.Eth1Block, *engine_types.BlobsBundle, *typesproto.RequestsBundle, *big.Int, error)

	// Blobs
	GetBlobs(ctx context.Context, versionedHashes []common.Hash, version clparams.StateVersion) (blobs [][]byte, proofs [][][]byte, err error)
	// Client identification
	GetClientVersionV1(ctx context.Context, callerVersion *engine_types.ClientVersionV1) ([]engine_types.ClientVersionV1, error)
}
