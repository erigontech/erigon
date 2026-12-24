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

package chaos_monkey

import (
	"context"
	"fmt"
	"math/rand/v2"

	"github.com/erigontech/erigon/execution/protocol/rules"
)

const (
	consensusFailureRate = 300
)

func ThrowRandomConsensusError(isInitialCycle bool, txIndex int, badBlockHalt bool, txTaskErr error) error {
	if !isInitialCycle && rand.Int()%consensusFailureRate == 0 && txIndex == 0 && !badBlockHalt {
		return fmt.Errorf("monkey in the datacenter: %w: %v", rules.ErrInvalidBlock, txTaskErr) //nolint:errorlint // txTaskErr is nil on the path the monkey fires on; %w would render %!w(<nil>)
	}
	return nil
}

type Faults struct {
	PreExecutionError error
	WorkerError       error
	TaskPanic         error
	ExecLoopPanic     error
	ApplyLoopPanic    error

	// Returning true drops the final block result of a batch. The apply loop
	// removes pending block state in order. Dropping an earlier result would
	// leave that block's state at the tail of the queue, so the next result
	// would fail the block order check.
	DropLastBlockResult func(blockNum uint64) bool
}

type faultsContextKey struct{}

func WithFaults(ctx context.Context, faults Faults) context.Context {
	return context.WithValue(ctx, faultsContextKey{}, faults)
}

func FaultsFromContext(ctx context.Context) Faults {
	if faults, ok := ctx.Value(faultsContextKey{}).(Faults); ok {
		return faults
	}
	return Faults{}
}
