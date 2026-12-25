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

package forkchoice

import (
	"context"
	"errors"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/telemetry"
	"github.com/erigontech/erigon/cl/transition/impl/eth2"
)

// SetTelemetry must be called before the first import.
func (f *ForkChoiceStore) SetTelemetry(cl *telemetry.CL) {
	f.telemetry = cl
}

func (f *ForkChoiceStore) SetBlockVerificationObserver(observer eth2.BlockVerificationObserver) {
	if observer == nil {
		f.blockVerificationObserver.Store(nil)
	} else {
		f.blockVerificationObserver.Store(&observer)
	}
	if setter, ok := f.forkGraph.(interface {
		SetBlockVerificationObserver(eth2.BlockVerificationObserver)
	}); ok {
		setter.SetBlockVerificationObserver(observer)
	}
}

func (f *ForkChoiceStore) loadBlockVerificationObserver() eth2.BlockVerificationObserver {
	if p := f.blockVerificationObserver.Load(); p != nil {
		return *p
	}
	return nil
}

// stageFailure gives the stage result of a failed import. ok is false for an error that leaves the work for a retry.
func stageFailure(err, invalid error) (outcome, reason string, ok bool) {
	switch {
	case errors.Is(err, invalid):
		return "error", "invalid_object", true
	case errors.Is(err, ErrExecutionPayloadEnvelopePersistenceFailed):
		return "error", "storage_error", true
	case errors.Is(err, context.Canceled):
		return "cancelled", "cancelled", true
	case errors.Is(err, context.DeadlineExceeded):
		return "error", "timeout", true
	}
	return "", "", false
}

func (f *ForkChoiceStore) recordBlockImportFailure(ctx context.Context, block *cltypes.SignedBeaconBlock, err error) {
	if f.telemetry == nil || err == nil || block == nil || block.Block == nil || block.Block.Body == nil || block.Version() < clparams.GloasVersion {
		return
	}
	outcome, reason, ok := stageFailure(err, ErrBlockInvalid)
	if !ok {
		return
	}
	if root, hashErr := block.Block.HashSSZ(); hashErr == nil {
		f.telemetry.BlockImported(ctx, block.Block, root, outcome, reason)
	}
}

func (f *ForkChoiceStore) recordEnvelopeImport(ctx context.Context, envelope *cltypes.ExecutionPayloadEnvelope, applied bool, err error) {
	outcome, reason, ok := "success", "none", applied && err == nil
	if err != nil {
		outcome, reason, ok = stageFailure(err, ErrInvalidExecutionPayloadEnvelope)
	}
	if ok {
		f.telemetry.EnvelopeStage(ctx, telemetry.StageImport, envelope, outcome, reason)
	}
}

// recordDataAvailability skips a wait for columns: the decision comes with the retry that finds them.
func (f *ForkChoiceStore) recordDataAvailability(ctx context.Context, envelope *cltypes.ExecutionPayloadEnvelope, err error) {
	switch {
	case errors.Is(err, ErrEIP7594ColumnDataNotAvailable):
	case err != nil:
		f.telemetry.EnvelopeStage(ctx, telemetry.StageDataAvailability, envelope, "error", "other")
	default:
		f.telemetry.EnvelopeStage(ctx, telemetry.StageDataAvailability, envelope, "success", "none")
	}
}

// payloadStatusName is the Engine API status of a result from a client that gives no Engine API answer.
func payloadStatusName(status execution_client.PayloadStatus) string {
	switch status {
	case execution_client.PayloadStatusValidated:
		return "VALID"
	case execution_client.PayloadStatusInvalidated:
		return "INVALID"
	case execution_client.PayloadStatusNotValidated:
		return "SYNCING"
	}
	return ""
}
