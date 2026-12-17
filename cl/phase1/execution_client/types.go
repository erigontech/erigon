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

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/engineapi/engine_types"
)

type PayloadStatus int

const (
	PayloadStatusNone = iota
	PayloadStatusNotValidated
	PayloadStatusInvalidated
	PayloadStatusValidated
)

// ErrInvalidEnvelope signals an INVALID forkchoiceUpdated or Gloas newPayload
// verdict without a latestValidHash. Gloas fork choice rejects only the envelope
// on initial import. On a head update or a recheck of an optimistic envelope,
// it invalidates the execution payload and its tracked optimistic descendants.
var ErrInvalidEnvelope = errors.New("execution engine returned INVALID without a latest valid hash")

// InvalidPayloadError carries the latestValidHash from an INVALID verdict.
// For forkchoiceUpdated and Gloas newPayload, this includes an explicit zero hash.
type InvalidPayloadError struct {
	LatestValidHash common.Hash
	Err             error
}

func (e *InvalidPayloadError) Error() string {
	if e.Err == nil {
		return "execution payload is invalid"
	}
	return e.Err.Error()
}

func (e *InvalidPayloadError) Unwrap() error { return e.Err }

func newPayloadRejection(version clparams.StateVersion, latestValidHash *common.Hash, err error) error {
	if version < clparams.GloasVersion && (latestValidHash == nil || *latestValidHash == (common.Hash{})) {
		return err
	}
	return invalidPayloadError(latestValidHash, err)
}

func invalidPayloadError(latestValidHash *common.Hash, err error) error {
	if latestValidHash == nil {
		return errors.Join(ErrInvalidEnvelope, err)
	}
	return &InvalidPayloadError{LatestValidHash: *latestValidHash, Err: err}
}

// ValidationInterrupted reports a NewPayload call that ended with the context instead of an EL
// verdict; such a result must not be recorded as a payload status.
func ValidationInterrupted(ctx context.Context, status PayloadStatus, err error) bool {
	return err != nil && status == PayloadStatusNone && ctx.Err() != nil
}

func newPayloadStatusByEngineStatus(status engine_types.EngineStatus) PayloadStatus {
	switch status {
	case engine_types.SyncingStatus, engine_types.AcceptedStatus:
		return PayloadStatusNotValidated
	case engine_types.InvalidStatus, engine_types.InvalidBlockHashStatus:
		return PayloadStatusInvalidated
	case engine_types.ValidStatus:
		return PayloadStatusValidated
	}
	return PayloadStatusNone
}
