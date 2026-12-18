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
	"bytes"
	"errors"
	"fmt"
	"math/big"
	"slices"

	"github.com/erigontech/erigon/common"
)

// ErrTables reports an L1 settlement entry and the L2 tables realizing it
// that do not execute as one another.
var ErrTables = errors.New("settlement and L2 tables differ")

// This file ports entries/verify.rs of eez-rollupX 8ca0bf2346: the inverse of
// the materializer. A call selects the first row at or after its chain's
// cursor whose position key matches it, both chains' rolling hashes advance
// as execution alternates between them, and a static read resolves its
// callbacks at fixed positions without moving a cursor. Rollback restores
// execution state and effects, not the coverage of what was checked.

func failTables(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrTables, fmt.Sprintf(format, args...))
}

// maxSpanReadingRuns bounds the runs spent searching span readings.
const maxSpanReadingRuns = 1 << 10

// spanReadings decides the revert spans that close a call array inside an
// enclosing span of the same chain. A region marks every array its calls
// reach on the other chain, so such a span either covers calls of the
// enclosing region, and the calling chain runs on, or closes an inner
// region, and the calling chain reverts with it; the marked chain's tables
// are the same either way. Each run reads coverage first and the search
// backtracks depth-first; the calling chain's next row key or rolling hash
// check tells the readings apart.
type spanReadings struct {
	taken []bool
	n     int
}

// reverted reports whether the calling chain reverts at the next span read.
func (r *spanReadings) reverted() bool {
	if r.n == len(r.taken) {
		r.taken = append(r.taken, false)
	}
	r.n++
	return r.taken[r.n-1]
}

// advance moves past the readings of a failed run, reporting whether any are
// left.
func (r *spanReadings) advance() bool {
	r.taken = r.taken[:r.n]
	for len(r.taken) > 0 && r.taken[len(r.taken)-1] {
		r.taken = r.taken[:len(r.taken)-1]
	}
	if len(r.taken) == 0 {
		return false
	}
	r.taken[len(r.taken)-1], r.n = true, 0
	return true
}

// withSpanReadings runs verify until a reading of the spans verifies,
// returning the first run's error if none does.
func withSpanReadings(verify func(*spanReadings) (*facts, error)) (*facts, error) {
	r := &spanReadings{}
	f, first := verify(r)
	for runs := 1; first != nil && runs < maxSpanReadingRuns && r.advance(); runs++ {
		if f, err := verify(r); err == nil {
			return f, nil
		}
	}
	return f, first
}

// VerifyInbound checks the settlement entry of an L1 call to rollupID
// against its delivery entry, both carrying the call's hash, and returns
// the calls the delivery makes from the rollup to L1, in order, that
// commit.
func VerifyInbound(l1Entry, delivery *ExecutionEntry, rollupID uint64) ([]common.Hash, error) {
	f, err := verifyInbound(l1Entry, delivery, rollupID)
	if err != nil {
		return nil, err
	}
	return f.outbound, nil
}

func verifyInbound(l1Entry, delivery *ExecutionEntry, rollupID uint64) (*facts, error) {
	return withSpanReadings(func(r *spanReadings) (*facts, error) {
		return verifyInboundReading(l1Entry, delivery, rollupID, r)
	})
}

func verifyInboundReading(l1Entry, delivery *ExecutionEntry, rollupID uint64, r *spanReadings) (*facts, error) {
	if rollupID == MainnetRollupID {
		return nil, failTables("rollup id 0")
	}
	if err := checkEntryShape(l1Entry); err != nil {
		return nil, err
	}
	if err := checkEntryShape(delivery); err != nil {
		return nil, err
	}
	switch {
	case len(l1Entry.RollupUpdates) == 0:
		return nil, failTables("L1 entry without root updates")
	case len(delivery.RollupUpdates) > 0:
		return nil, failTables("delivery with root updates")
	case l1Entry.ProxyEntryHash == (common.Hash{}) || l1Entry.DestinationRollupID != rollupID ||
		delivery.DestinationRollupID != rollupID || l1Entry.ProxyEntryHash != delivery.ProxyEntryHash:
		return nil, failTables("inbound routing differs")
	}
	l1 := newChainState(l1Entry, MainnetRollupID, L1EntrySeed(l1Entry.RollupUpdates, l1Entry.ProxyEntryHash))
	l2 := newChainState(delivery, rollupID, L2EntrySeed(delivery.ProxyEntryHash))
	f := &facts{}
	root, ok := l2.take()
	if !ok {
		return nil, failTables("delivery without a root call")
	}
	h, err := chainCallHash(&root, MainnetRollupID, rollupID)
	if err != nil {
		return nil, err
	}
	if h != l1Entry.ProxyEntryHash {
		return nil, failTables("inbound root differs from the entry's call")
	}
	if err := f.value(MainnetRollupID, root.Value); err != nil {
		return nil, err
	}
	if err := verifyCall(l2, l1, root, l1Entry.Success, l1Entry.ReturnData, f, r, 0); err != nil {
		return nil, err
	}
	matches := delivery.Success && ((l1Entry.Success && bytes.Equal(delivery.ReturnData, l1Entry.ReturnData)) || (!l1Entry.Success && len(delivery.ReturnData) == 0))
	if !matches {
		return nil, failTables("delivery outcome differs from the L1 root's")
	}
	if err := l1.finish(); err != nil {
		return nil, err
	}
	if err := l2.finish(); err != nil {
		return nil, err
	}
	return f.finish()
}

// VerifyOutbound checks an outbound settlement host against the source
// entries of the L2 transaction it settles, mutable ones then static
// reads, and returns the calls the transaction makes from the rollup to L1,
// in order, that commit. A root selects the first source entry at or after
// the cursor with its hash; a static root reads at the cursor and emits no
// call.
func VerifyOutbound(host *ExecutionEntry, mutable []ExecutionEntry, statics []L2StaticExecutionEntry, rollupID uint64) ([]common.Hash, error) {
	f, err := verifyOutbound(host, mutable, statics, rollupID)
	if err != nil {
		return nil, err
	}
	return f.outbound, nil
}

func verifyOutbound(host *ExecutionEntry, mutable []ExecutionEntry, statics []L2StaticExecutionEntry, rollupID uint64) (*facts, error) {
	return withSpanReadings(func(r *spanReadings) (*facts, error) {
		return verifyOutboundReading(host, mutable, statics, rollupID, r)
	})
}

func verifyOutboundReading(host *ExecutionEntry, mutable []ExecutionEntry, statics []L2StaticExecutionEntry, rollupID uint64, r *spanReadings) (*facts, error) {
	if rollupID == MainnetRollupID {
		return nil, failTables("rollup id 0")
	}
	if len(mutable)+len(statics) == 0 {
		return nil, failTables("outbound host without source entries")
	}
	if err := checkEntryShape(host); err != nil {
		return nil, err
	}
	for i := range mutable {
		if err := checkEntryShape(&mutable[i]); err != nil {
			return nil, err
		}
		if len(mutable[i].RollupUpdates) > 0 {
			return nil, failTables("source entry %d with root updates", i)
		}
	}
	if !host.Success {
		return nil, failTables("failed outbound host")
	}
	// EEZL2 answers a lookup key with its first matching entry.
	type key struct {
		index         string
		hash, rolling common.Hash
	}
	results := map[key]*L2StaticExecutionEntry{}
	for i := range statics {
		s := &statics[i]
		if err := checkL2StaticEntryShape(s); err != nil {
			return nil, err
		}
		k := key{s.ExpectedEntryIndex.String(), s.ProxyEntryHash, s.RollingHash}
		if first, ok := results[k]; ok && (first.Success != s.Success || !bytes.Equal(first.ReturnData, s.ReturnData)) {
			return nil, failTables("static reads have conflicting results for one lookup")
		}
		results[k] = s
	}
	switch {
	case len(host.RollupUpdates) == 0:
		return nil, failTables("outbound host without root updates")
	case host.ProxyEntryHash != (common.Hash{}) || host.DestinationRollupID != rollupID:
		return nil, failTables("outbound host routing differs")
	case len(host.ReturnData) > 0:
		return nil, failTables("outbound host with return data")
	case len(host.L2ToL1Calls) == 0:
		return nil, failTables("outbound host without a root call")
	}
	l1 := newChainState(host, MainnetRollupID, L1EntrySeed(host.RollupUpdates, host.ProxyEntryHash))
	f := &facts{}
	cursor, staticCursor := 0, 0
	seen := make([]bool, len(mutable))
	type scope struct {
		end, cursor int
		facts       factsCheckpoint
	}
	var scopes []scope
	for {
		root, ok := l1.take()
		if !ok {
			break
		}
		index := l1.cursors[0] - 1
		// checkEntryShape kept every span inside its array and nested.
		if span := int(root.RevertNextNCalls); span != 0 {
			scopes = append(scopes, scope{end: index + span, cursor: cursor, facts: f.checkpoint()})
			l1.spans++
		}
		h, err := chainCallHash(&root, rollupID, MainnetRollupID)
		if err != nil {
			return nil, err
		}
		if root.IsStatic {
			if staticCursor >= len(statics) {
				return nil, failTables("static root %d without a source read", index)
			}
			s := &statics[staticCursor]
			if !equalIndex(s.ExpectedEntryIndex, cursor) || root.Gas != 0 || root.Value.Sign() != 0 || h != s.ProxyEntryHash {
				return nil, failTables("static root %d differs from its source read", index)
			}
			l1.rolling.CallBegin(h)
			staticCursor++
			if err := resolveStaticCallbacks(l1, s, statics, &staticCursor, cursor, rollupID, 0); err != nil {
				return nil, err
			}
			l1.rolling.CallEnd(s.Success, s.ReturnData)
		} else {
			selected := slices.IndexFunc(mutable[cursor:], func(e ExecutionEntry) bool { return e.ProxyEntryHash == h })
			if selected < 0 {
				return nil, failTables("root %d without a source entry at or after %d", index, cursor)
			}
			selected += cursor
			source := &mutable[selected]
			// Each terminal failure of the networks' first tables kept its own
			// identical slot; one attempt covers one copy.
			covered := selected
			if !source.Success && len(source.L2ToL1Calls) == 0 && len(source.ExpectedL1ToL2Calls) == 0 {
				for i := range mutable {
					if !seen[i] && equalEntry(&mutable[i], source) {
						covered = i
						break
					}
				}
			}
			seen[covered] = true
			if source.DestinationRollupID != MainnetRollupID {
				return nil, failTables("source entry %d routing differs", selected)
			}
			var reverted *factsCheckpoint
			if !source.Success {
				cp := f.checkpoint()
				reverted = &cp
			}
			if err := f.value(rollupID, root.Value); err != nil {
				return nil, err
			}
			f.outbound = append(f.outbound, h)
			state := newChainState(source, rollupID, L2EntrySeed(source.ProxyEntryHash))
			if err := verifyCall(l1, state, root, source.Success, source.ReturnData, f, r, 0); err != nil {
				return nil, err
			}
			if err := state.finish(); err != nil {
				return nil, err
			}
			if reverted != nil {
				f.restore(reverted)
			} else {
				cursor = selected + 1
			}
		}
		for len(scopes) > 0 && scopes[len(scopes)-1].end == index+1 {
			s := scopes[len(scopes)-1]
			scopes = scopes[:len(scopes)-1]
			l1.spans--
			f.restore(&s.facts)
			cursor = s.cursor
		}
	}
	if slices.Contains(seen, false) || staticCursor != len(statics) {
		return nil, failTables("source entries left unused")
	}
	if err := l1.finish(); err != nil {
		return nil, err
	}
	return f.finish()
}

// resolveStaticCallbacks binds a static read's callbacks to the host rows
// that answer them. A row is keyed by its callback and the host's rolling
// hash, which static rows leave unchanged, so repeats resolve to the first
// matching row. A row's own callbacks to the rollup are the read's next
// pool entries, resolved recursively; the rows' results fold to the read's
// rolling hash.
func resolveStaticCallbacks(l1 *chainState, s *L2StaticExecutionEntry, statics []L2StaticExecutionEntry, staticCursor *int, cursor int, rollupID uint64, depth int) error {
	if depth > maxNestingDepth {
		return failTables("static callbacks deeper than %d", maxNestingDepth)
	}
	var results common.Hash
	for i := range s.IncomingCalls {
		c := &s.IncomingCalls[i]
		h, err := chainCallHash(c, MainnetRollupID, rollupID)
		if err != nil {
			return err
		}
		row, ok := l1.nextMatchingRow(positionKey(h, l1.rolling.Sum()))
		if !ok || !c.IsStatic {
			return failTables("static callback %d does not match its host row", i)
		}
		r := &l1.entry.ExpectedL1ToL2Calls[row]
		if _, err := l1.markStaticRow(row); err != nil {
			return err
		}
		l1.cursors[row+1] = 0
		var nested common.Hash
		for j := range r.Calls {
			n := &r.Calls[j]
			if *staticCursor >= len(statics) {
				return failTables("static row %d callback %d without a source read", row, j)
			}
			lookup := &statics[*staticCursor]
			nh, err := chainCallHash(n, rollupID, MainnetRollupID)
			if err != nil {
				return err
			}
			if !n.IsStatic || n.Value.Sign() != 0 || n.Gas != 0 || n.RevertNextNCalls != 0 || !equalIndex(lookup.ExpectedEntryIndex, cursor) || lookup.ProxyEntryHash != nh {
				return failTables("static row %d callback %d differs from its source read", row, j)
			}
			*staticCursor++
			l1.cursors[row+1]++
			if err := resolveStaticCallbacks(l1, lookup, statics, staticCursor, cursor, rollupID, depth+1); err != nil {
				return err
			}
			nested = StaticResult(nested, lookup.Success, lookup.ReturnData)
		}
		if nested != r.RevertedOrStaticRollingHash {
			return failTables("static row callback commitment differs from its source results")
		}
		results = StaticResult(results, r.Success, r.ReturnData)
	}
	if results != s.RollingHash {
		return failTables("static callback results differ from the read's rolling hash")
	}
	return nil
}

func verifyCall(destination, source *chainState, call CrossChainCall, success bool, returnData []byte, f *facts, r *spanReadings, depth int) error {
	if depth > maxNestingDepth {
		return failTables("nesting deeper than %d", maxNestingDepth)
	}
	h, err := chainCallHash(&call, source.chain, destination.chain)
	if err != nil {
		return err
	}
	destination.rolling.CallBegin(h)
	type saved struct {
		end     int
		rolling RollingHash
		next    int
		facts   factsCheckpoint
	}
	var failed saved
	if !success {
		failed = saved{rolling: destination.rolling, next: destination.next, facts: f.checkpoint()}
	}
	slot := source.slot()
	enclosed := source.spans > 0
	var scopes []saved
	for {
		next, ok := source.peek()
		if !ok {
			break
		}
		// checkEntryShape kept every span inside its array and nested.
		if span := int(next.RevertNextNCalls); span != 0 {
			scopes = append(scopes, saved{end: source.cursors[slot] + span, rolling: destination.rolling, next: destination.next, facts: f.checkpoint()})
			source.spans++
		}
		ok, err := verifyNestedCall(destination, source, f, r, depth)
		if err != nil {
			return err
		}
		if !ok {
			if len(scopes) > 0 {
				return failTables("revert span call without its row")
			}
			// A later frame must take the call; finish rejects leftovers.
			break
		}
		for len(scopes) > 0 && scopes[len(scopes)-1].end == source.cursors[slot] {
			s := scopes[len(scopes)-1]
			scopes = scopes[:len(scopes)-1]
			source.spans--
			if !enclosed || len(scopes) > 0 || r.reverted() {
				destination.rolling, destination.next = s.rolling, s.next
			}
			f.restore(&s.facts)
		}
	}
	if len(scopes) > 0 {
		return failTables("call ends inside a revert span")
	}
	if !success {
		destination.rolling, destination.next = failed.rolling, failed.next
		f.restore(&failed.facts)
	}
	destination.rolling.CallEnd(success, returnData)
	return nil
}

func verifyNestedCall(destination, source *chainState, f *facts, readings *spanReadings, depth int) (bool, error) {
	next, ok := source.peek()
	if !ok {
		return false, nil
	}
	// The executing chain makes the call; the other chain's array lists it.
	h, err := chainCallHash(&next, destination.chain, source.chain)
	if err != nil {
		return false, err
	}
	key := positionKey(h, destination.rolling.Sum())
	saved := destination.next
	row, ok := destination.nextMatchingRow(key)
	if !ok {
		return false, nil
	}
	r := &destination.entry.ExpectedL1ToL2Calls[row]
	if next.IsStatic {
		if next.Value.Sign() != 0 || next.Gas != 0 {
			return false, failTables("static row of an unsupported shape")
		}
		source.take()
		source.rolling.CallBegin(h)
		selected, err := resolveStaticRow(destination, source, key, depth+1)
		if err != nil {
			return false, err
		}
		sr := &destination.entry.ExpectedL1ToL2Calls[selected]
		source.rolling.CallEnd(sr.Success, sr.ReturnData)
		return true, nil
	}
	destination.next = row
	destination.openRow(h, saved)
	call, _ := source.take()
	var reverted *factsCheckpoint
	if !r.Success {
		cp := f.checkpoint()
		reverted = &cp
	}
	if err := f.value(destination.chain, call.Value); err != nil {
		return false, err
	}
	if destination.chain != MainnetRollupID {
		f.outbound = append(f.outbound, h)
	}
	if err := verifyCall(source, destination, call, r.Success, r.ReturnData, f, readings, depth+1); err != nil {
		return false, err
	}
	if err := destination.closeRow(row, r.Success); err != nil {
		return false, err
	}
	if reverted != nil {
		f.restore(reverted)
	}
	return true, nil
}

// staticResolver resolves a pending read against fixed host positions:
// static callbacks move neither rolling hashes nor cursors, so the row a
// (side, key) resolves to is fixed for the read and is memoized.
type staticResolver struct {
	entries     [2]*ExecutionEntry
	chains      [2]uint64
	positions   [2]common.Hash
	cursors     [2]int
	resolutions map[resolverKey]resolution
	children    map[[2]int][]int
}

type resolverKey struct {
	side int
	key  common.Hash
}

type resolution struct {
	pending bool
	found   bool
	row     resolvedRow
}

type resolvedRow struct {
	row int
	// height is the longest callback path below the row, which still counts
	// against the depth bound when a cached row is reached again.
	height int
}

func (r *staticResolver) resolve(side int, key common.Hash, depth int) (resolvedRow, bool, error) {
	if depth > maxNestingDepth {
		return resolvedRow{}, false, failTables("static callbacks deeper than %d", maxNestingDepth)
	}
	if res, ok := r.resolutions[resolverKey{side, key}]; ok {
		switch {
		case res.pending:
			return resolvedRow{}, false, failTables("static callbacks resolve in a cycle")
		case res.found && res.row.height > maxNestingDepth-depth:
			return resolvedRow{}, false, failTables("static callbacks deeper than %d", maxNestingDepth)
		}
		return res.row, res.found, nil
	}
	r.resolutions[resolverKey{side, key}] = resolution{pending: true}
	other := 1 - side
	rows := r.entries[side].ExpectedL1ToL2Calls
	for i := r.cursors[side]; i < len(rows); i++ {
		row := &rows[i]
		if row.Hash != key {
			continue
		}
		var results common.Hash
		var children []int
		height := 0
		for j := range row.Calls {
			c := &row.Calls[j]
			if !c.IsStatic || c.Value.Sign() != 0 || c.Gas != 0 || c.RevertNextNCalls != 0 {
				return resolvedRow{}, false, failTables("nested static callback does not match its host row")
			}
			h, err := chainCallHash(c, r.chains[other], r.chains[side])
			if err != nil {
				return resolvedRow{}, false, err
			}
			child, ok, err := r.resolve(other, positionKey(h, r.positions[other]), depth+1)
			if err != nil {
				return resolvedRow{}, false, err
			}
			if !ok {
				return resolvedRow{}, false, failTables("nested static callback without a matching row")
			}
			result := &r.entries[other].ExpectedL1ToL2Calls[child.row]
			results = StaticResult(results, result.Success, result.ReturnData)
			height = max(height, child.height+1)
			children = append(children, child.row)
		}
		if results == row.RevertedOrStaticRollingHash {
			r.children[[2]int{side, i}] = children
			res := resolvedRow{row: i, height: height}
			r.resolutions[resolverKey{side, key}] = resolution{found: true, row: res}
			return res, true, nil
		}
	}
	r.resolutions[resolverKey{side, key}] = resolution{}
	return resolvedRow{}, false, nil
}

// resolveStaticRow resolves a static call of executing answered on lookup at
// key and marks the rows of its callback graph checked.
func resolveStaticRow(lookup, executing *chainState, key common.Hash, depth int) (int, error) {
	r := &staticResolver{
		entries:     [2]*ExecutionEntry{lookup.entry, executing.entry},
		chains:      [2]uint64{lookup.chain, executing.chain},
		positions:   [2]common.Hash{lookup.rolling.Sum(), executing.rolling.Sum()},
		cursors:     [2]int{lookup.next, executing.next},
		resolutions: map[resolverKey]resolution{},
		children:    map[[2]int][]int{},
	}
	selected, ok, err := r.resolve(0, key, depth)
	if err != nil {
		return 0, err
	}
	if !ok {
		return 0, failTables("nested static callback results differ from the row rolling hash")
	}
	states := [2]*chainState{lookup, executing}
	pending := [][2]int{{0, selected.row}}
	visited := map[[2]int]bool{}
	for len(pending) > 0 {
		n := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		covered, err := states[n[0]].markStaticRow(n[1])
		if err != nil {
			return 0, err
		}
		// A reused row resolves its children once per read, and again
		// only for each identical copy it newly covers.
		if visited[n] && !covered {
			continue
		}
		visited[n] = true
		for _, child := range r.children[n] {
			pending = append(pending, [2]int{1 - n[0], child})
		}
	}
	return selected.row, nil
}

// chainState walks one chain's entry: its row cursor, the open rows, and a
// call cursor per call array.
type chainState struct {
	entry         *ExecutionEntry
	chain         uint64
	rolling       RollingHash
	next          int
	spans         int // open revert spans in this entry's call arrays
	frames        []int
	frameCursors  []int
	frameHashes   []RollingHash
	seen          []bool
	cursors       []int
	staticResults map[[2]common.Hash]*ExpectedCall
}

func newChainState(e *ExecutionEntry, chain uint64, rolling RollingHash) *chainState {
	return &chainState{
		entry:         e,
		chain:         chain,
		rolling:       rolling,
		seen:          make([]bool, len(e.ExpectedL1ToL2Calls)),
		cursors:       make([]int, len(e.ExpectedL1ToL2Calls)+1),
		staticResults: map[[2]common.Hash]*ExpectedCall{},
	}
}

func (s *chainState) slot() int {
	if k := len(s.frames); k > 0 {
		return s.frames[k-1] + 1
	}
	return 0
}

func (s *chainState) array() []CrossChainCall {
	if k := len(s.frames); k > 0 {
		return s.entry.ExpectedL1ToL2Calls[s.frames[k-1]].Calls
	}
	return s.entry.L2ToL1Calls
}

func (s *chainState) peek() (CrossChainCall, bool) {
	a, c := s.array(), s.cursors[s.slot()]
	if c >= len(a) {
		return CrossChainCall{}, false
	}
	return a[c], true
}

func (s *chainState) take() (CrossChainCall, bool) {
	c, ok := s.peek()
	if ok {
		s.cursors[s.slot()]++
	}
	return c, ok
}

// nextMatchingRow returns the first row at or after the cursor with key.
func (s *chainState) nextMatchingRow(key common.Hash) (int, bool) {
	rows := s.entry.ExpectedL1ToL2Calls
	for i := s.next; i < len(rows); i++ {
		if rows[i].Hash == key {
			return i, true
		}
	}
	return 0, false
}

func (s *chainState) openRow(callHash common.Hash, savedCursor int) {
	row := s.next
	s.next++
	s.seen[row] = true
	s.cursors[row+1] = 0
	s.frameCursors = append(s.frameCursors, savedCursor)
	s.frameHashes = append(s.frameHashes, s.rolling)
	s.rolling.NestedBegin(callHash)
	s.frames = append(s.frames, row)
}

// markStaticRow records the result of a static row, which every row with
// its key and callback commitment must share across the entry, and marks
// checked the first unchecked identical row, reporting whether it found one.
func (s *chainState) markStaticRow(row int) (bool, error) {
	rows := s.entry.ExpectedL1ToL2Calls
	r := &rows[row]
	k := [2]common.Hash{r.Hash, r.RevertedOrStaticRollingHash}
	if first, ok := s.staticResults[k]; ok && (first.Success != r.Success || !bytes.Equal(first.ReturnData, r.ReturnData)) {
		return false, failTables("static callbacks repeat a lookup with another result")
	}
	s.staticResults[k] = r
	for i := range rows {
		if !s.seen[i] && equalRow(&rows[i], r) {
			s.seen[i] = true
			s.cursors[i+1] = len(rows[i].Calls)
			return true, nil
		}
	}
	return false, nil
}

func (s *chainState) closeRow(row int, success bool) error {
	r := &s.entry.ExpectedL1ToL2Calls[row]
	if s.cursors[row+1] != len(r.Calls) {
		return failTables("chain %d row %d did not run all its calls", s.chain, row)
	}
	k := len(s.frames) - 1
	cursor, hash := s.frameCursors[k], s.frameHashes[k]
	s.frames, s.frameCursors, s.frameHashes = s.frames[:k], s.frameCursors[:k], s.frameHashes[:k]
	if success {
		if r.RevertedOrStaticRollingHash != (common.Hash{}) {
			return failTables("chain %d successful row %d with a reverted rolling hash", s.chain, row)
		}
		s.rolling.NestedEnd()
		return nil
	}
	if s.rolling.Sum() != r.RevertedOrStaticRollingHash {
		return failTables("chain %d failed row %d reverted rolling hash differs", s.chain, row)
	}
	// A terminal revert restores the host's rolling hash and row cursor.
	s.rolling, s.next = hash, cursor
	return nil
}

func (s *chainState) finish() error {
	lengths := make([]int, 0, 1+len(s.entry.ExpectedL1ToL2Calls))
	lengths = append(lengths, len(s.entry.L2ToL1Calls))
	for i := range s.entry.ExpectedL1ToL2Calls {
		lengths = append(lengths, len(s.entry.ExpectedL1ToL2Calls[i].Calls))
	}
	if len(s.frames) > 0 || slices.Contains(s.seen, false) || !slices.Equal(s.cursors, lengths) {
		return failTables("chain %d table not consumed: row cursor %d, call cursors %v of %v", s.chain, s.next, s.cursors, lengths)
	}
	if s.rolling.Sum() != s.entry.RollingHash {
		return failTables("chain %d rolling hash differs", s.chain)
	}
	return nil
}

// facts are what verification accumulates: the committed calls leaving the
// rollup, the value crossing in each direction, and the gross value sent to
// L1, which a rollback does not restore: execution must afford a call before
// its outcome is known.
type facts struct {
	outbound     []common.Hash
	toL2         big.Int
	toL1         big.Int
	executedToL1 big.Int
}

// factsCheckpoint is facts before a frame that may roll back; the frame only
// appends calls.
type factsCheckpoint struct {
	outbound   int
	toL2, toL1 big.Int
}

func (f *facts) checkpoint() factsCheckpoint {
	var c factsCheckpoint
	c.outbound = len(f.outbound)
	c.toL2.Set(&f.toL2)
	c.toL1.Set(&f.toL1)
	return c
}

func (f *facts) restore(c *factsCheckpoint) {
	f.outbound = f.outbound[:c.outbound]
	f.toL2.Set(&c.toL2)
	f.toL1.Set(&c.toL1)
}

// value records value sent from chain source.
func (f *facts) value(source uint64, v *big.Int) error {
	if err := checkUint256(v); err != nil {
		return err
	}
	total := &f.toL2
	if source != MainnetRollupID {
		f.executedToL1.Add(&f.executedToL1, v)
		if f.executedToL1.BitLen() > 256 {
			return failTables("executed value overflows")
		}
		total = &f.toL1
	}
	total.Add(total, v)
	if total.BitLen() > 256 {
		return failTables("value overflows")
	}
	return nil
}

// finish bounds each direction's total to I256, as the ether delta is.
func (f *facts) finish() (*facts, error) {
	if f.toL2.BitLen() > 255 || f.toL1.BitLen() > 255 {
		return nil, failTables("value exceeds I256")
	}
	return f, nil
}

func equalIndex(index *big.Int, n int) bool {
	return index != nil && index.IsInt64() && index.Int64() == int64(n)
}

// chainCallHash is the hash of call made from chain source, which the call
// must name, to chain target.
func chainCallHash(call *CrossChainCall, source, target uint64) (common.Hash, error) {
	if call.SourceRollupID != source {
		return common.Hash{}, failTables("call from rollup %d made on %d", call.SourceRollupID, source)
	}
	return CrossChainCallHash(&CallHashInput{
		IsStatic:       call.IsStatic,
		SourceAddress:  call.SourceAddress,
		SourceRollupID: source,
		TargetAddress:  call.TargetAddress,
		TargetRollupID: target,
		Value:          call.Value,
		Data:           call.Data,
	})
}
