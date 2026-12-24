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

var ErrForkChoiceUpdateSyncing = errors.New("forkchoice update is waiting for execution sync")

// ErrForkChoiceUpdateNoPayloadID means the client received no payload ID for the requested build.
// The execution layer may still have validated the head.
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

// ExecutionEngine connects Caplin to the execution layer for sync, fork choice, and block production.
//
//go:generate mockgen -typed=true -source=./interface.go -destination=./execution_engine_mock.go -package=execution_client . ExecutionEngine
type ExecutionEngine interface {
	NewPayload(ctx context.Context, payload *cltypes.Eth1Block, beaconParentRoot *common.Hash, versionedHashes []common.Hash, executionRequestsList []hexutil.Bytes) (PayloadStatus, error)
	// ForkChoiceUpdate sends the selected head to the EL. Non-nil attributes also request a payload build.
	// headValid reports whether the EL returned VALID, even if the build failed. The engine API
	// client returns false for a VALID with a validation error, or, with fast confirmation, with
	// an unrequested payload ID.
	// If headValid is false, check err to distinguish INVALID from a missing verdict.
	// All versions report INVALID with [InvalidPayloadError] when latestValidHash is
	// present and [ErrInvalidEnvelope] when it is null or its lookup failed.
	ForkChoiceUpdate(ctx context.Context, finalized, safe, head common.Hash, attributes *engine_types.PayloadAttributes, version clparams.StateVersion) (payloadID []byte, headValid bool, err error)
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

// OfflineReporter is implemented by execution engines that can lose the connection to their EL.
type OfflineReporter interface {
	IsOffline() bool
}
