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
package protocol

import (
	"fmt"

	"github.com/erigontech/erigon/common"
)

// Shape checks of eez-rollupX's system_tx.rs: the execution-table shapes
// both the verifier and the reconstruction admit.

// lowerEntry converts an L1-shaped entry to the EEZL2 table entry with the
// same calls and rows.
func lowerEntry(e *ExecutionEntry) L2ExecutionEntry {
	return L2ExecutionEntry{
		ProxyEntryHash:        e.ProxyEntryHash,
		IncomingCalls:         nonNil(e.L2ToL1Calls),
		ExpectedOutgoingCalls: nonNil(e.ExpectedL1ToL2Calls),
		RollingHash:           e.RollingHash,
		Success:               e.Success,
		ReturnData:            e.ReturnData,
	}
}

func nonNil[T any](s []T) []T {
	if s == nil {
		return []T{}
	}
	return s
}

// checkEntryShape checks an entry's call arrays. Whether a row answers a
// static or a mutable call, and so what its rolling hash commits to, only
// verification in context tells.
func checkEntryShape(e *ExecutionEntry) error {
	if err := checkCallArrayShape(e.L2ToL1Calls); err != nil {
		return err
	}
	for i := range e.ExpectedL1ToL2Calls {
		if err := checkCallArrayShape(e.ExpectedL1ToL2Calls[i].Calls); err != nil {
			return fmt.Errorf("row %d: %w", i, err)
		}
	}
	return nil
}

// checkCallArrayShape rejects call gas, static calls with value, and revert
// spans past the array or crossing an enclosing span; spans may nest and
// share a first call. A span's calls are checked like any other: the call
// hash leaves gas out.
func checkCallArrayShape(calls []CrossChainCall) error {
	var ends []int
	for i := range calls {
		c := &calls[i]
		for len(ends) > 0 && ends[len(ends)-1] == i {
			ends = ends[:len(ends)-1]
		}
		switch {
		case c.Gas != 0:
			return failMaterialize("call %d with call gas", i)
		case c.IsStatic && c.Value.Sign() != 0:
			return failMaterialize("static call %d with value", i)
		}
		if span := int(c.RevertNextNCalls); span != 0 {
			end := i + span
			switch {
			case end > len(calls):
				return failMaterialize("call %d revert span %d exceeds %d calls", i, span, len(calls))
			case len(ends) > 0 && end > ends[len(ends)-1]:
				return failMaterialize("call %d starts a crossing revert span", i)
			}
			ends = append(ends, end)
		}
	}
	return nil
}

// checkL2StaticEntryShape checks a static read: a proxy hash, and callbacks
// that are static, carry no value, revert span or call gas, and fold to its
// rolling hash's zero when there are none.
func checkL2StaticEntryShape(e *L2StaticExecutionEntry) error {
	if e.ProxyEntryHash == (common.Hash{}) {
		return failMaterialize("static entry without a proxy hash")
	}
	if len(e.IncomingCalls) == 0 && e.RollingHash != (common.Hash{}) {
		return failMaterialize("static entry without callbacks has a rolling hash")
	}
	for i := range e.IncomingCalls {
		c := &e.IncomingCalls[i]
		if !c.IsStatic || c.Value.Sign() != 0 || c.RevertNextNCalls != 0 || c.Gas != 0 {
			return failMaterialize("static callback %d is not a plain static call", i)
		}
	}
	return nil
}

// OutboundRootCounts returns how many source cursor slots each outbound
// settlement host carries: one per top-level call, a revert window's calls
// retried in the slots after the window's first.
func OutboundRootCounts(hosts []ExecutionEntry) ([]int, error) {
	counts := make([]int, len(hosts))
	for i := range hosts {
		h := &hosts[i]
		if h.ProxyEntryHash != (common.Hash{}) {
			return nil, fmt.Errorf("%w: outbound host %d with a proxy hash", ErrBinding, i)
		}
		if err := checkCallArrayShape(h.L2ToL1Calls); err != nil {
			return nil, fmt.Errorf("%w: outbound host %d: %w", ErrBinding, i, err)
		}
		cursor, slots := 0, 0
		for j := 0; j < len(h.L2ToL1Calls); {
			span := int(h.L2ToL1Calls[j].RevertNextNCalls)
			n := max(span, 1)
			saved := cursor
			cursor += n
			slots = max(slots, cursor)
			j += n
			if span != 0 {
				cursor = saved
			}
		}
		if slots == 0 {
			return nil, fmt.Errorf("%w: outbound host %d without a root", ErrBinding, i)
		}
		counts[i] = slots
	}
	return counts, nil
}
