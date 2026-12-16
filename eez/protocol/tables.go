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
	"slices"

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

// OutboundRootCounts returns how many source entries each outbound
// settlement host's root calls take: a mutable root takes the first slot at
// or after the cursor with its call, or a new one, and a revert span restores
// the cursor; every static root reads a pool entry of its own. Host calls do
// not show which roots failed, so this bounds a partition rather than fixing
// it.
func OutboundRootCounts(hosts []ExecutionEntry) ([]int, error) {
	counts := make([]int, len(hosts))
	for i := range hosts {
		if err := checkOutboundHost(&hosts[i], i); err != nil {
			return nil, err
		}
		n, err := rootSlots(hosts[i].L2ToL1Calls)
		if err != nil {
			return nil, err
		}
		counts[i] = n
	}
	return counts, nil
}

func checkOutboundHost(h *ExecutionEntry, i int) error {
	switch {
	case h.ProxyEntryHash != (common.Hash{}):
		return fmt.Errorf("%w: outbound host %d with a proxy hash", ErrBinding, i)
	case len(h.L2ToL1Calls) == 0:
		return fmt.Errorf("%w: outbound host %d without a root", ErrBinding, i)
	}
	if err := checkCallArrayShape(h.L2ToL1Calls); err != nil {
		return fmt.Errorf("%w: outbound host %d: %w", ErrBinding, i, err)
	}
	return nil
}

func rootSlots(calls []CrossChainCall) (int, error) {
	var keys []common.Hash
	type scope struct{ end, cursor int }
	var scopes []scope
	cursor, statics := 0, 0
	for i := range calls {
		c := &calls[i]
		if c.RevertNextNCalls != 0 {
			scopes = append(scopes, scope{end: i + int(c.RevertNextNCalls), cursor: cursor})
		}
		if c.IsStatic {
			statics++
		} else {
			key, err := chainCallHash(c, c.SourceRollupID, MainnetRollupID)
			if err != nil {
				return 0, err
			}
			slot := slices.Index(keys[cursor:], key)
			if slot < 0 {
				keys = append(keys, key)
				slot = len(keys) - 1
			} else {
				slot += cursor
			}
			cursor = slot + 1
		}
		for len(scopes) > 0 && scopes[len(scopes)-1].end == i+1 {
			cursor = scopes[len(scopes)-1].cursor
			scopes = scopes[:len(scopes)-1]
		}
	}
	return len(keys) + statics, nil
}

// SourceShape is the source load of an outbound transaction: its entries,
// mutable and static, and whether any is static.
type SourceShape struct {
	Entries int
	Static  bool
}

// OutboundSourceCounts partitions the source entries of the outbound
// transactions groups among their settlement hosts, without splitting a
// transaction. When hosts and transactions pair up, each host takes its
// transaction's whole load. Otherwise a transaction with static reads, whose
// recursive pool entries its root calls do not count, takes one host, and a
// mutable-only one takes consecutive hosts by their root slots.
func OutboundSourceCounts(hosts []ExecutionEntry, groups []SourceShape) ([]int, error) {
	if len(groups) == len(hosts) {
		counts := make([]int, len(groups))
		for i := range hosts {
			if err := checkOutboundHost(&hosts[i], i); err != nil {
				return nil, err
			}
			if groups[i].Entries == 0 {
				return nil, fmt.Errorf("%w: outbound source group %d is empty", ErrBinding, i)
			}
			counts[i] = groups[i].Entries
		}
		return counts, nil
	}
	roots, err := OutboundRootCounts(hosts)
	if err != nil {
		return nil, err
	}
	counts := make([]int, 0, len(roots))
	for i, g := range groups {
		if g.Entries == 0 {
			return nil, fmt.Errorf("%w: outbound source group %d is empty", ErrBinding, i)
		}
		if g.Static {
			if len(counts) >= len(roots) {
				return nil, fmt.Errorf("%w: outbound source group %d without a settlement host", ErrBinding, i)
			}
			counts = append(counts, g.Entries)
			continue
		}
		for remaining := g.Entries; remaining > 0; {
			if len(counts) >= len(roots) {
				return nil, fmt.Errorf("%w: outbound source group %d without a settlement host", ErrBinding, i)
			}
			n := roots[len(counts)]
			if n > remaining {
				return nil, fmt.Errorf("%w: an outbound settlement host splits source group %d", ErrBinding, i)
			}
			remaining -= n
			counts = append(counts, n)
		}
	}
	if len(counts) != len(roots) {
		return nil, fmt.Errorf("%w: outbound settlement hosts exceed the source groups", ErrBinding)
	}
	return counts, nil
}
