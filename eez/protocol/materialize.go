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
	"maps"
	"math"
	"math/big"
	"slices"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/eez/protocol/da"
)

// ErrMaterialize reports a cross-chain call forest the execution tables of
// eez-rollupX cannot represent.
var ErrMaterialize = errors.New("cross-chain transaction outside the execution-table profile")

// This file ports entries/materialize.rs of eez-rollupX 8ca0bf2346: the
// tables a cross-chain transaction produces on every chain it executes on.
// One entry is active per executing chain; a call to a chain appends to that
// entry's current call array, and a call leaving it opens a row of the
// entry's reentrant table, before its children. A failed call keeps the
// execution of its descendants and rolls it back with its own frame. Each
// pending static read folds its callbacks' results apart from every mutable
// rolling hash and moves no row cursor.

// maxNestingDepth bounds call nesting in the materializer and the verifier.
const maxNestingDepth = 1024

// traceKind is a step of an entry's symbolic execution trace.
type traceKind int

const (
	traceCallBegin traceKind = iota
	traceCallEnd
	traceNestedBegin
	traceNestedEnd
	traceNestedRevert
	traceStaticLookup
	traceRegionBegin
	traceRegionRestore
)

type traceEvent struct {
	kind       traceKind
	row        int
	callHash   common.Hash
	success    bool
	returnData []byte
}

// entryTrace is the execution of one mutable entry. L2 entries fold it at
// once; an L1 entry keeps it until settlement supplies the root updates its
// rolling hash starts from.
type entryTrace struct {
	events []traceEvent
}

func equalTraces(a, b *entryTrace) bool {
	return slices.EqualFunc(a.events, b.events, func(x, y traceEvent) bool {
		return x.kind == y.kind && x.row == y.row && x.callHash == y.callHash && x.success == y.success && bytes.Equal(x.returnData, y.returnData)
	})
}

// constructionPosition is an entry's rolling hash while it is built, seeded
// with its proxy hash alone: it only orders the rows of one entry, and
// finalization recomputes every key from the real seed.
type constructionPosition struct {
	rolling RollingHash
	nested  []RollingHash
	regions []RollingHash
}

func (p *constructionPosition) apply(e *traceEvent) {
	switch e.kind {
	case traceCallBegin:
		p.rolling.CallBegin(e.callHash)
	case traceCallEnd:
		p.rolling.CallEnd(e.success, e.returnData)
	case traceNestedBegin:
		p.nested = append(p.nested, p.rolling)
		p.rolling.NestedBegin(e.callHash)
	case traceNestedEnd:
		p.nested = p.nested[:len(p.nested)-1]
		p.rolling.NestedEnd()
	case traceNestedRevert:
		p.rolling = p.nested[len(p.nested)-1]
		p.nested = p.nested[:len(p.nested)-1]
	case traceRegionBegin:
		p.regions = append(p.regions, p.rolling)
	case traceRegionRestore:
		p.rolling = p.regions[len(p.regions)-1]
		p.regions = p.regions[:len(p.regions)-1]
	}
}

// materializedBatch is one chain's tables and their traces.
type materializedBatch struct {
	entries         []ExecutionEntry
	staticEntries   []StaticExecutionEntry
	l2StaticEntries []L2StaticExecutionEntry
	traces          []entryTrace
	immediateCount  int
	// sourceEntryCount is the prefix of entries the transaction's origin
	// consumes.
	sourceEntryCount int
	// sourceOutboundHashes are the L2-origin proxy calls whose frames
	// committed.
	sourceOutboundHashes []common.Hash
}

func failMaterialize(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrMaterialize, fmt.Sprintf(format, args...))
}

// ensureMaterializable rejects calls the tables cannot represent: calls to
// the calling chain, static calls with value, and mutable calls under a
// static read.
func ensureMaterializable(calls []da.SemanticAction) error {
	for i := range calls {
		c := &calls[i]
		switch {
		case c.SourceRollupID == c.TargetRollupID:
			return failMaterialize("call %d to its own chain", i)
		case c.Static && !c.Value.IsZero():
			return failMaterialize("static call %d carries value", i)
		case !c.Static && c.Parent >= 0 && c.Parent < len(calls) && calls[c.Parent].Static:
			return failMaterialize("static read %d makes a mutable callback %d", c.Parent, i)
		}
	}
	return nil
}

// callForest is the preorder of a transaction's calls: each call's
// children, the end of each subtree, and the revert regions starting at each
// call, outermost first.
type callForest struct {
	roots       []int
	children    [][]int
	subtreeEnds []int
	regions     map[int][]revertRegion
}

// revertRegion is a Snapshot region: whole sibling subtrees under parent,
// -1 at the root level, from its first call to end.
type revertRegion struct {
	end       int
	parent    int
	hostChain uint64
}

func newCallForest(calls []da.SemanticAction, entryRollupID uint64) (*callForest, error) {
	if err := ensureMaterializable(calls); err != nil {
		return nil, err
	}
	f := &callForest{children: make([][]int, len(calls)), regions: map[int][]revertRegion{}}
	depths := make([]int, len(calls))
	for i := range calls {
		c := &calls[i]
		if c.Parent < 0 {
			if c.SourceRollupID != entryRollupID {
				return nil, failMaterialize("root call %d originates on %d, not %d", i, c.SourceRollupID, entryRollupID)
			}
			f.roots = append(f.roots, i)
			continue
		}
		if c.Parent >= i {
			return nil, failMaterialize("call %d parent %d is not earlier", i, c.Parent)
		}
		if depths[i] = depths[c.Parent] + 1; depths[i] > maxNestingDepth {
			return nil, failMaterialize("call %d nests deeper than %d", i, maxNestingDepth)
		}
		if calls[c.Parent].TargetRollupID != c.SourceRollupID {
			return nil, failMaterialize("call %d leaves %d, its parent %d runs on %d", i, c.SourceRollupID, c.Parent, calls[c.Parent].TargetRollupID)
		}
		f.children[c.Parent] = append(f.children[c.Parent], i)
	}
	// The parent links must describe a contiguous preorder.
	next := 0
	pending := slices.Clone(f.roots)
	slices.Reverse(pending)
	for len(pending) > 0 {
		i := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		if i != next {
			return nil, failMaterialize("parent links are not a contiguous preorder")
		}
		next++
		for _, child := range slices.Backward(f.children[i]) {
			pending = append(pending, child)
		}
	}
	f.subtreeEnds = make([]int, len(calls))
	for i := len(calls) - 1; i >= 0; i-- {
		f.subtreeEnds[i] = i + 1
		if k := len(f.children[i]); k > 0 {
			f.subtreeEnds[i] = f.subtreeEnds[f.children[i][k-1]]
		}
	}
	var regionEnds []int
	for i := range calls {
		for len(regionEnds) > 0 && regionEnds[len(regionEnds)-1] <= i {
			regionEnds = regionEnds[:len(regionEnds)-1]
		}
		for _, span := range calls[i].RevertSpans {
			end := i + span
			switch {
			case span <= 0:
				return nil, failMaterialize("call %d has an empty revert span", i)
			case end > len(calls):
				return nil, failMaterialize("call %d revert span ends at %d, beyond %d calls", i, end, len(calls))
			case len(regionEnds) > 0 && end > regionEnds[len(regionEnds)-1]:
				return nil, failMaterialize("call %d starts a crossing revert region", i)
			}
			// A region covers whole sibling subtrees at one level.
			cursor := i
			for cursor < end {
				if calls[cursor].Parent != calls[i].Parent {
					return nil, failMaterialize("call %d revert span does not cover whole sibling subtrees", i)
				}
				cursor = f.subtreeEnds[cursor]
			}
			if cursor != end {
				return nil, failMaterialize("call %d revert span ends inside a subtree", i)
			}
			f.regions[i] = append(f.regions[i], revertRegion{end: end, parent: calls[i].Parent, hostChain: calls[i].SourceRollupID})
			regionEnds = append(regionEnds, end)
		}
	}
	return f, nil
}

// materializeBatches materializes every chain a transaction starting on
// entryRollupID executes on, under span version 0.
func materializeBatches(calls []da.SemanticAction, entryRollupID uint64) (map[uint64]*materializedBatch, error) {
	return materializeBatchesWithVersion(calls, entryRollupID, da.SpanVersionV0)
}

// materializeBatchesWithVersion is materializeBatches under the span version
// the transaction travels with: version 1 lets a static read reuse a row.
func materializeBatchesWithVersion(calls []da.SemanticAction, entryRollupID uint64, version byte) (map[uint64]*materializedBatch, error) {
	f, err := newCallForest(calls, entryRollupID)
	if err != nil {
		return nil, err
	}
	m := &materializer{
		reuseStatic:  version == da.SpanVersionV1,
		calls:        calls,
		children:     f.children,
		subtreeEnds:  f.subtreeEnds,
		regions:      f.regions,
		outputs:      map[uint64]*chainOutput{},
		active:       map[uint64]*activeContext{},
		staticFrames: map[uint64][]*staticFrame{},
	}
	var sourceEntryCount int
	if entryRollupID == MainnetRollupID {
		applied, err := l1AppliedRootMask(calls)
		if err != nil {
			return nil, err
		}
		for _, root := range f.roots {
			if !calls[root].Static {
				sourceEntryCount++
			}
		}
		for _, root := range f.roots {
			c := &calls[root]
			if c.Static {
				if err := m.executeStatic(root, entryRollupID, 0); err != nil {
					return nil, err
				}
				continue
			}
			h, err := sourceCallHash(c)
			if err != nil {
				return nil, err
			}
			m.openEntry(entryRollupID, h, c.TargetRollupID, c)
			if applied[root] {
				m.beginRegion(root)
				if err := m.executeCall(root); err != nil {
					return nil, err
				}
				if err := m.closeRegionAtSubtree(root); err != nil {
					return nil, err
				}
			} else if err := m.executeLookupCall(root); err != nil {
				return nil, err
			}
			m.closeEntry(entryRollupID)
		}
	} else {
		// One L1 host covers every attempt of the transaction's roots.
		m.openHostEntry(MainnetRollupID, entryRollupID)
		for _, root := range f.roots {
			m.beginRegion(root)
			if calls[root].Static {
				err = m.executeStatic(root, entryRollupID, m.originCursor)
			} else {
				err = m.executeSourceRoot(root, entryRollupID)
			}
			if err != nil {
				return nil, err
			}
			if err := m.closeRegionAtSubtree(root); err != nil {
				return nil, err
			}
		}
		if o := m.outputs[entryRollupID]; o != nil {
			sourceEntryCount = len(o.entries)
		}
		m.closeEntry(MainnetRollupID)
	}
	return m.finish(entryRollupID, sourceEntryCount)
}

// l1AppliedRootMask marks the L1-origin roots whose L2 execution applies:
// mutable, successful and outside any root-level revert region. The others
// are lookups, their results in the source entry alone.
func l1AppliedRootMask(calls []da.SemanticAction) ([]bool, error) {
	applied := make([]bool, len(calls))
	revertedUntil := 0
	for i := range calls {
		c := &calls[i]
		if c.Parent >= 0 {
			continue
		}
		reverted := i < revertedUntil
		if len(c.RevertSpans) > 0 {
			span := slices.Max(c.RevertSpans)
			end := i + span
			if end > len(calls) {
				return nil, failMaterialize("root %d revert span %d exceeds %d calls", i, span, len(calls))
			}
			reverted = true
			revertedUntil = max(revertedUntil, end)
		}
		applied[i] = !c.Static && c.Success && !reverted
	}
	return applied, nil
}

type activeContext struct {
	entry     int
	frameRows []int
	nextRow   int
}

type chainOutput struct {
	entries         []ExecutionEntry
	staticEntries   []StaticExecutionEntry
	l2StaticEntries []L2StaticExecutionEntry
	traces          []entryTrace
	positions       []*constructionPosition
	immediateCount  int
}

// callArrayLocation is one call array: an entry's flat calls or a row's.
type callArrayLocation struct {
	chain uint64
	entry int
	row   int // -1 for the flat calls
}

type activeRegion struct {
	revertRegion
	// natural marks the frame of a failed call, which rolls back on both
	// chains by itself.
	natural      bool
	naturalChain uint64
	branched     bool
	savedRow     int
	savedHashes  int
	savedOrigin  int
	savedSlot    int
	// firstCalls holds, per call array, the first call the region appended
	// and how many it covers.
	firstCalls map[callArrayLocation]*[2]int
}

type staticFrameKind int

const (
	staticL1Pool staticFrameKind = iota
	staticL2Pool
	staticRow
)

// staticFrame is a pending static read on its source chain: a pool entry, or
// a row of the active entry. It owns its callbacks' result fold.
type staticFrame struct {
	kind  staticFrameKind
	index int // pool index, or the row's entry
	row   int
	// reused marks a row an equal earlier read completed, its callbacks
	// already in place.
	reused  bool
	results common.Hash
}

type materializer struct {
	reuseStatic          bool
	calls                []da.SemanticAction
	children             [][]int
	subtreeEnds          []int
	regions              map[int][]revertRegion
	outputs              map[uint64]*chainOutput
	active               map[uint64]*activeContext
	activeRegions        []*activeRegion
	sourceOutboundHashes []common.Hash
	staticFrames         map[uint64][]*staticFrame
	// originCursor is the L2 source cursor the VM sees; nextSourceSlot is
	// where serialization allocates, which a terminal failure advances.
	originCursor   int
	nextSourceSlot int
}

func (m *materializer) output(chain uint64) *chainOutput {
	o, ok := m.outputs[chain]
	if !ok {
		o = &chainOutput{}
		m.outputs[chain] = o
	}
	return o
}

func (m *materializer) beginRegion(node int) {
	for _, r := range m.regions[node] {
		// A failed target's frame already rolls back its whole descendant
		// region; a second, forced rollback would add markers.
		repeats := r.parent >= 0 && len(m.children[r.parent]) > 0 && m.children[r.parent][0] == node &&
			slices.ContainsFunc(m.activeRegions, func(a *activeRegion) bool {
				return a.natural && a.parent == r.parent && a.hostChain == r.hostChain && a.end == r.end
			})
		if !repeats {
			m.openRegion(r, false, 0)
		}
	}
}

func (m *materializer) openRegion(r revertRegion, natural bool, naturalChain uint64) {
	host, hostActive := m.active[r.hostChain]
	a := &activeRegion{
		revertRegion: r,
		natural:      natural,
		naturalChain: naturalChain,
		branched:     r.parent >= 0 && hostActive,
		savedHashes:  len(m.sourceOutboundHashes),
		savedOrigin:  m.originCursor,
		savedSlot:    m.nextSourceSlot,
		firstCalls:   map[callArrayLocation]*[2]int{},
	}
	if a.branched {
		a.savedRow = host.nextRow
		m.pushEvent(r.hostChain, traceEvent{kind: traceRegionBegin})
	}
	m.activeRegions = append(m.activeRegions, a)
}

func (m *materializer) closeRegionAtSubtree(node int) error {
	boundary, parent := m.subtreeEnds[node], m.calls[node].Parent
	// A last descendant shares its ancestor's end; only the region's own
	// sibling level closes it.
	for k := len(m.activeRegions); k > 0; k = len(m.activeRegions) {
		r := m.activeRegions[k-1]
		if r.end > boundary || r.parent != parent {
			break
		}
		m.activeRegions = m.activeRegions[:k-1]
		if r.end != boundary {
			return failMaterialize("revert region ending at %d crosses subtree boundary %d", r.end, boundary)
		}
		// Inner regions closed first; skip the prefix they already mark.
		for loc, first := range r.firstCalls {
			from, end := first[0], first[0]+first[1]
			for from < end {
				marker := int(m.callAt(loc, from).RevertNextNCalls)
				if marker == 0 {
					break
				}
				from += marker
			}
			switch {
			case from > end:
				return failMaterialize("inner revert region crosses its outer one")
			case end-from > math.MaxUint16:
				return failMaterialize("revert region exceeds %d calls in one array", math.MaxUint16)
			case from < end:
				m.callAt(loc, from).RevertNextNCalls = uint16(end - from)
			}
		}
		m.sourceOutboundHashes = m.sourceOutboundHashes[:r.savedHashes]
		if r.parent < 0 {
			m.originCursor, m.nextSourceSlot = r.savedOrigin, r.savedSlot
		}
		if r.branched {
			m.active[r.hostChain].nextRow = r.savedRow
			m.pushEvent(r.hostChain, traceEvent{kind: traceRegionRestore})
		}
	}
	return nil
}

func (m *materializer) openHostEntry(chain, destination uint64) {
	o := m.output(chain)
	o.entries = append(o.entries, ExecutionEntry{DestinationRollupID: destination, Success: true, ReturnData: []byte{}})
	o.traces = append(o.traces, entryTrace{})
	o.positions = append(o.positions, &constructionPosition{rolling: L2EntrySeed(common.Hash{})})
	o.immediateCount++
	m.installContext(chain, len(o.entries)-1)
}

func (m *materializer) openEntry(chain uint64, proxyEntryHash common.Hash, destination uint64, outer *da.SemanticAction) int {
	i := m.pushEntry(chain, proxyEntryHash, destination, outer)
	m.output(chain).immediateCount++
	m.installContext(chain, i)
	return i
}

// openDeliveryEntry opens the entry an executeIncomingCrossChainCall runs.
// The delivery commits even when its call fails: the failure is folded into
// the rolling hash, and the entry succeeds with no return data.
func (m *materializer) openDeliveryEntry(chain uint64, proxyEntryHash common.Hash, outer *da.SemanticAction) {
	i := m.openEntry(chain, proxyEntryHash, chain, outer)
	if !outer.Success {
		e := &m.outputs[chain].entries[i]
		e.Success, e.ReturnData = true, []byte{}
	}
}

func (m *materializer) pushEntry(chain uint64, proxyEntryHash common.Hash, destination uint64, outer *da.SemanticAction) int {
	o := m.output(chain)
	o.entries = append(o.entries, ExecutionEntry{
		ProxyEntryHash:      proxyEntryHash,
		DestinationRollupID: destination,
		Success:             outer.Success,
		ReturnData:          slices.Clone(outer.ReturnData),
	})
	o.traces = append(o.traces, entryTrace{})
	o.positions = append(o.positions, &constructionPosition{rolling: L2EntrySeed(proxyEntryHash)})
	return len(o.entries) - 1
}

// executeSourceRoot runs a mutable root of an L2-origin transaction from its
// source entry. The first entry at or after the cursor with its hash is the
// one the VM selects; a retry rebuilds it and must reproduce it. A terminal
// failure takes a slot of its own, as the networks' first tables did.
func (m *materializer) executeSourceRoot(root int, chain uint64) error {
	c := &m.calls[root]
	h, err := sourceCallHash(c)
	if err != nil {
		return err
	}
	o := m.output(chain)
	selected := -1
	for i := m.originCursor; i < len(o.entries); i++ {
		if o.entries[i].ProxyEntryHash == h {
			selected = i
			break
		}
	}
	var prior *ExecutionEntry
	var priorTrace entryTrace
	if selected >= 0 {
		e := o.entries[selected]
		if e.Success != c.Success || !bytes.Equal(e.ReturnData, c.ReturnData) {
			return failMaterialize("source slot %d reused with another outcome", selected)
		}
		prior, priorTrace = &e, o.traces[selected]
	}
	slot := selected
	if selected >= 0 && !c.Success && len(m.children[root]) == 0 {
		slot = -1
		for i := m.nextSourceSlot; i < len(o.entries); i++ {
			if equalEntry(&o.entries[i], prior) {
				slot = i
				break
			}
		}
	}
	if slot < 0 {
		slot = m.pushEntry(chain, h, c.TargetRollupID, c)
	}
	e := &o.entries[slot]
	e.L2ToL1Calls, e.ExpectedL1ToL2Calls = nil, nil
	o.traces[slot] = entryTrace{}
	o.positions[slot] = &constructionPosition{rolling: L2EntrySeed(h)}
	m.installContext(chain, slot)
	if err := m.executeCall(root); err != nil {
		return err
	}
	m.closeEntry(chain)
	if prior != nil && (!equalEntry(prior, &o.entries[slot]) || !equalTraces(&priorTrace, &o.traces[slot])) {
		return failMaterialize("reused source slot %d has another callback program", slot)
	}
	if c.Success {
		m.originCursor = slot + 1
		if selected >= 0 {
			m.originCursor = selected + 1
		}
	}
	m.nextSourceSlot = slot + 1
	if !c.Success && len(m.children[root]) > 0 {
		m.nextSourceSlot = slot
	}
	return nil
}

// executeStatic runs a static read without opening a delivery: the read is
// a row of its source's active entry, or a pool entry when it starts the
// transaction or is read from a static frame of its origin. A callback joins
// the innermost pending read of its destination; only a call its
// destination's mutable entry makes directly moves that entry's hash.
func (m *materializer) executeStatic(node int, origin uint64, cursor int) error {
	c := &m.calls[node]
	source, destination := c.SourceRollupID, c.TargetRollupID
	h, err := sourceCallHash(c)
	if err != nil {
		return err
	}
	var frame *staticFrame
	if ctx, ok := m.active[source]; ok {
		row, reused := -1, false
		if m.reuseStatic {
			row, err = m.reusableStaticRow(node)
			if err != nil {
				return err
			}
			reused = row >= 0
		}
		if !reused {
			if row, _, err = m.pushRow(source, c); err != nil {
				return err
			}
		}
		m.pushEvent(source, traceEvent{kind: traceStaticLookup, row: row, callHash: h})
		frame = &staticFrame{kind: staticRow, index: ctx.entry, row: row, reused: reused}
	} else if source == origin {
		o := m.output(source)
		if source == MainnetRollupID {
			o.staticEntries = append(o.staticEntries, StaticExecutionEntry{
				ProxyEntryHash:      h,
				DestinationRollupID: destination,
				Success:             c.Success,
				ReturnData:          slices.Clone(c.ReturnData),
			})
			frame = &staticFrame{kind: staticL1Pool, index: len(o.staticEntries) - 1}
		} else {
			o.l2StaticEntries = append(o.l2StaticEntries, L2StaticExecutionEntry{
				ExpectedEntryIndex: big.NewInt(int64(cursor)),
				ProxyEntryHash:     h,
				Success:            c.Success,
				ReturnData:         slices.Clone(c.ReturnData),
			})
			frame = &staticFrame{kind: staticL2Pool, index: len(o.l2StaticEntries) - 1}
		}
	}
	if frame != nil {
		m.staticFrames[source] = append(m.staticFrames[source], frame)
	}
	var callback *staticFrame
	if frames := m.staticFrames[destination]; len(frames) > 0 {
		callback = frames[len(frames)-1]
	}
	_, destinationActive := m.active[destination]
	direct := callback == nil && destinationActive
	switch {
	case callback != nil:
		o := m.outputs[destination]
		call := callFromAction(c)
		switch callback.kind {
		case staticL1Pool:
			o.staticEntries[callback.index].L2ToL1Calls = append(o.staticEntries[callback.index].L2ToL1Calls, call)
		case staticL2Pool:
			o.l2StaticEntries[callback.index].IncomingCalls = append(o.l2StaticEntries[callback.index].IncomingCalls, call)
		case staticRow:
			if !callback.reused {
				row := &o.entries[callback.index].ExpectedL1ToL2Calls[callback.row]
				row.Calls = append(row.Calls, call)
			}
		}
		callback.results = StaticResult(callback.results, c.Success, c.ReturnData)
	case direct:
		dh, err := destinationCallHash(c)
		if err != nil {
			return err
		}
		m.appendFlatCall(destination, c)
		m.pushEvent(destination, traceEvent{kind: traceCallBegin, callHash: dh})
	}
	for _, child := range m.children[node] {
		if err := m.executeStatic(child, origin, cursor); err != nil {
			return err
		}
	}
	if direct {
		m.pushEvent(destination, traceEvent{kind: traceCallEnd, success: c.Success, returnData: c.ReturnData})
	}
	if frame != nil {
		frames := m.staticFrames[source]
		m.staticFrames[source] = frames[:len(frames)-1]
		o := m.outputs[source]
		switch frame.kind {
		case staticL1Pool:
			o.staticEntries[frame.index].RollingHash = frame.results
		case staticL2Pool:
			o.l2StaticEntries[frame.index].RollingHash = frame.results
		case staticRow:
			o.entries[frame.index].ExpectedL1ToL2Calls[frame.row].RevertedOrStaticRollingHash = frame.results
		}
	}
	return nil
}

// reusableStaticRow returns the row, at or after the cursor, of an equal
// completed read that static read node may reuse, -1 for none. An equal
// position key is not enough: local writes between the reads can change
// what the callbacks return, so the callbacks and every result must match.
func (m *materializer) reusableStaticRow(node int) (int, error) {
	c := &m.calls[node]
	ctx := m.active[c.SourceRollupID]
	o := m.outputs[c.SourceRollupID]
	h, err := sourceCallHash(c)
	if err != nil {
		return 0, err
	}
	key := positionKey(h, o.positions[ctx.entry].rolling.Sum())
	callbacks := make([]CrossChainCall, len(m.children[node]))
	var results common.Hash
	for i, child := range m.children[node] {
		callbacks[i] = callFromAction(&m.calls[child])
		results = StaticResult(results, m.calls[child].Success, m.calls[child].ReturnData)
	}
	rows := o.entries[ctx.entry].ExpectedL1ToL2Calls
	for i := ctx.nextRow; i < len(rows); i++ {
		r := &rows[i]
		pending := slices.ContainsFunc(m.staticFrames[c.SourceRollupID], func(f *staticFrame) bool {
			return f.kind == staticRow && f.index == ctx.entry && f.row == i
		})
		if !pending && r.Hash == key && r.RevertedOrStaticRollingHash == results && r.Success == c.Success &&
			bytes.Equal(r.ReturnData, c.ReturnData) && slices.EqualFunc(r.Calls, callbacks, equalCall) {
			return i, nil
		}
	}
	return -1, nil
}

func (m *materializer) installContext(chain uint64, entry int) {
	m.active[chain] = &activeContext{entry: entry}
}

func (m *materializer) closeEntry(chain uint64) {
	delete(m.active, chain)
}

// executeLookupCall runs an L1 root that does not apply on L2: its source
// entry keeps the callbacks the root makes before it fails, and its
// destination execution is not delivered.
func (m *materializer) executeLookupCall(root int) error {
	// A successful root reverted later by its caller cannot authorize
	// callbacks that would persist on L1.
	if m.calls[root].Success && len(m.children[root]) > 0 {
		return failMaterialize("successful non-applying L1 root %d has callbacks", root)
	}
	delivered := map[uint64]*chainOutput{}
	for chain, o := range m.outputs {
		if chain != MainnetRollupID {
			delivered[chain] = o
			delete(m.outputs, chain)
		}
	}
	hashes := len(m.sourceOutboundHashes)
	if err := m.executeCall(root); err != nil {
		return err
	}
	for chain := range m.outputs {
		if chain != MainnetRollupID {
			delete(m.outputs, chain)
		}
	}
	maps.Copy(m.outputs, delivered)
	m.sourceOutboundHashes = m.sourceOutboundHashes[:hashes]
	return nil
}

func (m *materializer) executeCall(node int) error {
	c := &m.calls[node]
	destination := c.TargetRollupID
	if !c.Static && c.SourceRollupID != MainnetRollupID && destination == MainnetRollupID && c.Success {
		h, err := sourceCallHash(c)
		if err != nil {
			return err
		}
		m.sourceOutboundHashes = append(m.sourceOutboundHashes, h)
	}
	dh, err := destinationCallHash(c)
	if err != nil {
		return err
	}
	opened := false
	if _, ok := m.active[destination]; !ok {
		if destination == MainnetRollupID {
			return failMaterialize("call %d reaches L1 without an active L1 host entry", node)
		}
		m.openDeliveryEntry(destination, dh, c)
		opened = true
	}
	m.appendFlatCall(destination, c)
	m.pushEvent(destination, traceEvent{kind: traceCallBegin, callHash: dh})
	if !c.Success && len(m.children[node]) > 0 {
		// The failed frame restores its own chain; the caller's resolver
		// frame reverts by itself.
		m.openRegion(revertRegion{end: m.subtreeEnds[node], parent: node, hostChain: destination}, true, c.SourceRollupID)
	}
	for _, child := range m.children[node] {
		m.beginRegion(child)
		if err := m.executeReentrant(destination, child); err != nil {
			return err
		}
		if err := m.closeRegionAtSubtree(child); err != nil {
			return err
		}
	}
	m.pushEvent(destination, traceEvent{kind: traceCallEnd, success: c.Success, returnData: c.ReturnData})
	if opened {
		m.closeEntry(destination)
	}
	return nil
}

func (m *materializer) executeReentrant(source uint64, node int) error {
	c := &m.calls[node]
	if c.Static {
		return m.executeStatic(node, m.calls[0].SourceRollupID, m.originCursor)
	}
	if c.SourceRollupID != source {
		return failMaterialize("nested call %d leaves %d, executing on %d", node, c.SourceRollupID, source)
	}
	ctx := m.active[source]
	saved := ctx.nextRow
	row, reused, err := m.pushRow(source, c)
	if err != nil {
		return err
	}
	h, err := sourceCallHash(c)
	if err != nil {
		return err
	}
	// A retry rebuilds the row's calls and must reproduce them.
	var prior []CrossChainCall
	if reused {
		r := &m.outputs[source].entries[ctx.entry].ExpectedL1ToL2Calls[row]
		prior, r.Calls = r.Calls, nil
	}
	m.pushEvent(source, traceEvent{kind: traceNestedBegin, row: row, callHash: h})
	ctx.frameRows = append(ctx.frameRows, row)
	if err := m.executeCall(node); err != nil {
		return err
	}
	ctx.frameRows = ctx.frameRows[:len(ctx.frameRows)-1]
	if reused && !slices.EqualFunc(prior, m.outputs[source].entries[ctx.entry].ExpectedL1ToL2Calls[row].Calls, equalCall) {
		return failMaterialize("reused reentrant row %d has another callback array", row)
	}
	if c.Success {
		m.pushEvent(source, traceEvent{kind: traceNestedEnd})
	} else {
		m.pushEvent(source, traceEvent{kind: traceNestedRevert, row: row})
		ctx.nextRow = saved
	}
	return nil
}

func (m *materializer) appendFlatCall(chain uint64, c *da.SemanticAction) {
	ctx := m.active[chain]
	frame := -1
	if k := len(ctx.frameRows); k > 0 {
		frame = ctx.frameRows[k-1]
	}
	e := &m.outputs[chain].entries[ctx.entry]
	var index int
	if frame >= 0 {
		row := &e.ExpectedL1ToL2Calls[frame]
		index = len(row.Calls)
		row.Calls = append(row.Calls, callFromAction(c))
	} else {
		index = len(e.L2ToL1Calls)
		e.L2ToL1Calls = append(e.L2ToL1Calls, callFromAction(c))
	}
	// Every chain but the region's host keeps its folds and rolls the
	// region back through revertNextNCalls.
	loc := callArrayLocation{chain: chain, entry: ctx.entry, row: frame}
	for _, r := range m.activeRegions {
		if chain == r.hostChain || (r.natural && chain == r.naturalChain) {
			continue
		}
		first, ok := r.firstCalls[loc]
		if !ok {
			r.firstCalls[loc] = &[2]int{index, 1}
			continue
		}
		end := max(first[0]+first[1], index+1)
		first[0] = min(first[0], index)
		first[1] = end - first[0]
	}
}

func (m *materializer) callAt(loc callArrayLocation, index int) *CrossChainCall {
	e := &m.outputs[loc.chain].entries[loc.entry]
	if loc.row >= 0 {
		return &e.ExpectedL1ToL2Calls[loc.row].Calls[index]
	}
	return &e.L2ToL1Calls[index]
}

// pushRow returns the row answering c on its source's active entry: a new
// row for a static read, else the first row at or after the cursor with c's
// position key, which a reverted call left for its retry.
func (m *materializer) pushRow(chain uint64, c *da.SemanticAction) (int, bool, error) {
	ctx := m.active[chain]
	o := m.outputs[chain]
	h, err := sourceCallHash(c)
	if err != nil {
		return 0, false, err
	}
	key := positionKey(h, o.positions[ctx.entry].rolling.Sum())
	e := &o.entries[ctx.entry]
	row := len(e.ExpectedL1ToL2Calls)
	if !c.Static {
		for i := ctx.nextRow; i < len(e.ExpectedL1ToL2Calls); i++ {
			if e.ExpectedL1ToL2Calls[i].Hash == key {
				row = i
				break
			}
		}
		ctx.nextRow = row + 1
	}
	if row < len(e.ExpectedL1ToL2Calls) {
		r := &e.ExpectedL1ToL2Calls[row]
		if r.Success != c.Success || !bytes.Equal(r.ReturnData, c.ReturnData) {
			return 0, false, failMaterialize("reverted reentrant row %d reused with another outcome", row)
		}
		return row, true, nil
	}
	e.ExpectedL1ToL2Calls = append(e.ExpectedL1ToL2Calls, ExpectedCall{
		Hash:       key,
		Calls:      []CrossChainCall{},
		Success:    c.Success,
		ReturnData: slices.Clone(c.ReturnData),
	})
	return row, false, nil
}

func (m *materializer) pushEvent(chain uint64, e traceEvent) {
	o := m.outputs[chain]
	entry := m.active[chain].entry
	o.positions[entry].apply(&e)
	o.traces[entry].events = append(o.traces[entry].events, e)
}

func (m *materializer) finish(entryRollupID uint64, sourceEntryCount int) (map[uint64]*materializedBatch, error) {
	if len(m.activeRegions) > 0 {
		return nil, failMaterialize("ends inside a revert region")
	}
	out := make(map[uint64]*materializedBatch, len(m.outputs))
	for chain, o := range m.outputs {
		if chain != MainnetRollupID {
			for i := range o.entries {
				if err := finalizeTrace(&o.entries[i], &o.traces[i], L2EntrySeed(o.entries[i].ProxyEntryHash)); err != nil {
					return nil, err
				}
			}
		}
		b := &materializedBatch{
			entries:         o.entries,
			staticEntries:   o.staticEntries,
			l2StaticEntries: o.l2StaticEntries,
			traces:          o.traces,
			immediateCount:  o.immediateCount,
		}
		if chain == entryRollupID {
			b.sourceEntryCount = sourceEntryCount
			b.sourceOutboundHashes = slices.Clone(m.sourceOutboundHashes)
			if chain != MainnetRollupID {
				b.immediateCount = 0
			}
		}
		out[chain] = b
	}
	return out, nil
}

// finalizeL1EntryTraces fixes the position keys and rolling hashes of L1
// entries once settlement has supplied their root updates.
func finalizeL1EntryTraces(entries []ExecutionEntry, traces []entryTrace) error {
	if len(entries) != len(traces) {
		return failMaterialize("%d L1 entries for %d traces", len(entries), len(traces))
	}
	for i := range entries {
		e := &entries[i]
		if len(e.RollupUpdates) == 0 {
			return failMaterialize("L1 entry %d has no root updates", i)
		}
		if err := finalizeTrace(e, &traces[i], L1EntrySeed(e.RollupUpdates, e.ProxyEntryHash)); err != nil {
			return err
		}
	}
	return nil
}

// finalizeTrace replays t from rolling, keying each row by the call it
// answers and the rolling hash it is made at. A mutable row must be the
// first at or after the cursor with its key; a row a reverted call reused
// keeps one key and one reverted rolling hash.
func finalizeTrace(e *ExecutionEntry, t *entryTrace, rolling RollingHash) error {
	rows := e.ExpectedL1ToL2Calls
	for i := range rows {
		rows[i].Hash = common.Hash{}
	}
	nextRow := 0
	seen := make([]bool, len(rows))
	reverted := make([]*common.Hash, len(rows))
	type frame struct {
		row     int
		rolling RollingHash
		cursor  int
	}
	var frames []frame
	type region struct {
		rolling RollingHash
		cursor  int
	}
	var regions []region
	setKey := func(row int, key common.Hash) error {
		seen[row] = true
		if rows[row].Hash != (common.Hash{}) && rows[row].Hash != key {
			return failMaterialize("reused row %d has different position keys", row)
		}
		rows[row].Hash = key
		return nil
	}
	for i := range t.events {
		ev := &t.events[i]
		switch ev.kind {
		case traceCallBegin:
			rolling.CallBegin(ev.callHash)
		case traceCallEnd:
			rolling.CallEnd(ev.success, ev.returnData)
		case traceNestedBegin:
			key := positionKey(ev.callHash, rolling.Sum())
			if ev.row < nextRow || ev.row >= len(rows) || slices.ContainsFunc(rows[nextRow:ev.row], func(r ExpectedCall) bool { return r.Hash == key }) {
				return failMaterialize("trace row %d is not forward ordered at %d", ev.row, nextRow)
			}
			if err := setKey(ev.row, key); err != nil {
				return err
			}
			frames = append(frames, frame{row: ev.row, rolling: rolling, cursor: nextRow})
			rolling.NestedBegin(ev.callHash)
			nextRow = ev.row + 1
		case traceNestedEnd:
			if len(frames) == 0 {
				return failMaterialize("nested end without a frame")
			}
			frames = frames[:len(frames)-1]
			rolling.NestedEnd()
		case traceNestedRevert:
			if len(frames) == 0 {
				return failMaterialize("nested revert without a frame")
			}
			f := frames[len(frames)-1]
			frames = frames[:len(frames)-1]
			if f.row != ev.row {
				return failMaterialize("nested revert closes row %d, open row %d", ev.row, f.row)
			}
			r := &rows[ev.row]
			if r.Success {
				return failMaterialize("reverted row %d is successful", ev.row)
			}
			sum := rolling.Sum()
			if reverted[ev.row] != nil && *reverted[ev.row] != sum {
				return failMaterialize("reused reverted row %d has a different execution commitment", ev.row)
			}
			reverted[ev.row] = &sum
			r.RevertedOrStaticRollingHash = sum
			rolling, nextRow = f.rolling, f.cursor
		case traceStaticLookup:
			if ev.row < nextRow || ev.row >= len(rows) {
				return failMaterialize("static trace row %d is not forward ordered at %d", ev.row, nextRow)
			}
			if err := setKey(ev.row, positionKey(ev.callHash, rolling.Sum())); err != nil {
				return err
			}
		case traceRegionBegin:
			regions = append(regions, region{rolling: rolling, cursor: nextRow})
		case traceRegionRestore:
			if len(regions) == 0 {
				return failMaterialize("region restore without a region")
			}
			r := regions[len(regions)-1]
			regions = regions[:len(regions)-1]
			rolling, nextRow = r.rolling, r.cursor
		}
	}
	switch {
	case len(frames) > 0:
		return failMaterialize("trace ends with open nested frames")
	case len(regions) > 0:
		return failMaterialize("trace ends inside a revert region")
	case slices.Contains(seen, false):
		return failMaterialize("trace leaves reentrant rows unused")
	}
	e.RollingHash = rolling.Sum()
	return nil
}

// positionKey is keccak256(callHash ‖ rollingHash), the key of a reentrant
// row: the call it answers and the host's rolling hash when it is made.
func positionKey(callHash, rolling common.Hash) common.Hash {
	return crypto.Keccak256Hash(append(callHash[:], rolling[:]...))
}

func callFromAction(c *da.SemanticAction) CrossChainCall {
	return CrossChainCall{
		IsStatic:       c.Static,
		SourceAddress:  c.SourceAddress,
		SourceRollupID: c.SourceRollupID,
		TargetAddress:  c.TargetAddress,
		Value:          c.Value.ToBig(),
		Data:           slices.Clone(c.Data),
	}
}

// destinationCallHash is the hash a call's destination executes it under.
func destinationCallHash(c *da.SemanticAction) (common.Hash, error) {
	return CrossChainCallHash(&CallHashInput{
		IsStatic:       c.Static,
		SourceAddress:  c.SourceAddress,
		SourceRollupID: c.SourceRollupID,
		TargetAddress:  c.TargetAddress,
		TargetRollupID: c.TargetRollupID,
		Value:          c.Value.ToBig(),
		Data:           c.Data,
	})
}

// sourceCallHash is the hash a call's source chain keys it by. The L2
// managers of rollupX hash proxy calls with zero call gas, so it is the
// destination hash on every chain.
func sourceCallHash(c *da.SemanticAction) (common.Hash, error) {
	return destinationCallHash(c)
}

// equalEntry reports whether a and b have the same ABI encoding.
func equalEntry(a, b *ExecutionEntry) bool {
	return a.ProxyEntryHash == b.ProxyEntryHash && a.RollingHash == b.RollingHash &&
		a.DestinationRollupID == b.DestinationRollupID && a.Success == b.Success &&
		bytes.Equal(a.ReturnData, b.ReturnData) &&
		slices.EqualFunc(a.RollupUpdates, b.RollupUpdates, func(x, y RollupUpdate) bool {
			return x.RollupID == y.RollupID && x.CurrentRoot == y.CurrentRoot && x.NewRoot == y.NewRoot && equalBig(x.EtherDelta, y.EtherDelta)
		}) &&
		slices.EqualFunc(a.L2ToL1Calls, b.L2ToL1Calls, equalCall) &&
		slices.EqualFunc(a.ExpectedL1ToL2Calls, b.ExpectedL1ToL2Calls, func(x, y ExpectedCall) bool { return equalRow(&x, &y) })
}

// equalRow reports whether a and b have the same ABI encoding.
func equalRow(a, b *ExpectedCall) bool {
	return a.Hash == b.Hash && a.RevertedOrStaticRollingHash == b.RevertedOrStaticRollingHash &&
		a.Success == b.Success && bytes.Equal(a.ReturnData, b.ReturnData) && slices.EqualFunc(a.Calls, b.Calls, equalCall)
}

// equalCall reports whether a and b have the same ABI encoding.
func equalCall(a, b CrossChainCall) bool {
	return a.RevertNextNCalls == b.RevertNextNCalls && a.IsStatic == b.IsStatic && a.Gas == b.Gas &&
		a.SourceAddress == b.SourceAddress && a.SourceRollupID == b.SourceRollupID &&
		a.TargetAddress == b.TargetAddress && equalBig(a.Value, b.Value) && bytes.Equal(a.Data, b.Data)
}

func equalBig(a, b *big.Int) bool {
	if a == nil || b == nil {
		return (a == nil || a.Sign() == 0) && (b == nil || b.Sign() == 0)
	}
	return a.Cmp(b) == 0
}
