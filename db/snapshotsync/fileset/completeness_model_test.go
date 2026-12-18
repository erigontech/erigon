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

package fileset

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// A model of what the producers do to one entity's span set, so the
// completeness predicates can be exercised without an aggregator, a database or
// a running node. Four transitions cover every way the real set changes:
// collate, unwind, merge and prune.

// tailRule is where a collation anchors the span it writes for a step the files
// already cover part of. The two values are the rule in force and the rule
// 9d23a67a14 removed, kept so the model can be driven both ways: a harness that
// cannot reproduce the defect proves nothing by not finding it.
type tailRule int

const (
	tailAtFrontier tailRule = iota
	tailAtStepStart
)

type entity struct {
	stepSize uint64
	spans    []Range
	frontier uint64
	pruned   uint64
}

func newEntity(stepSize uint64) *entity { return &entity{stepSize: stepSize} }

// frontierInStep is V4FrontierEndTxNForStep: the highest span end falling
// strictly inside the step, wherever that span begins.
func (e *entity) frontierInStep(step uint64) (uint64, bool) {
	start, end := step*e.stepSize, (step+1)*e.stepSize
	var best uint64
	var found bool
	for _, s := range e.spans {
		if s.To > start && s.To < end && s.To > best {
			best, found = s.To, true
		}
	}
	return best, found
}

// collateTo brings the set up to the end of `step`, one step at a time. A node
// collates forward from where its files end, so a step is never written with a
// gap below it however far behind the set has fallen.
func (e *entity) collateTo(step uint64, rule tailRule) {
	for s := e.frontier / e.stepSize; s <= step; s++ {
		e.collate(s, rule)
	}
}

func (e *entity) collate(step uint64, rule tailRule) {
	start, end := step*e.stepSize, (step+1)*e.stepSize
	if end <= e.frontier {
		return
	}
	from := start
	if front, ok := e.frontierInStep(step); ok && rule == tailAtFrontier {
		from = front
	}
	if from >= end {
		return
	}
	e.spans = append(e.spans, Range{From: from, To: end})
	SortSpans(e.spans)
	e.frontier = end
}

// unwind cuts coverage back to `to`. widen is how many whole spans below the
// straddler the regeneration absorbs: zero gives the step-anchored narrow shape,
// one or more gives the wide shape that spans several steps and ends mid-step —
// the shape a history regeneration actually emits.
func (e *entity) unwind(to uint64, widen int) bool {
	if to == 0 || to >= e.frontier || to <= e.pruned {
		return false
	}
	var kept []Range
	for _, s := range e.spans {
		if s.To <= to {
			kept = append(kept, s)
		}
	}
	regenFrom := e.spans[0].From
	if len(kept) > 0 {
		regenFrom = kept[len(kept)-1].To
	}
	for i := 0; i < widen && len(kept) > 0; i++ {
		regenFrom = kept[len(kept)-1].From
		kept = kept[:len(kept)-1]
	}
	if regenFrom < to {
		kept = append(kept, Range{From: regenFrom, To: to})
	}
	e.spans, e.frontier = kept, to
	return true
}

// merge replaces the spans lying wholly inside [from, to) with one span. The
// merged span names the extent of what it absorbed, not the range it was asked
// for: a merge combines files that exist and cannot declare coverage past them.
func (e *entity) merge(from, to uint64) bool {
	var kept, absorbed []Range
	for _, s := range e.spans {
		if from <= s.From && s.To <= to {
			absorbed = append(absorbed, s)
			continue
		}
		kept = append(kept, s)
	}
	if len(absorbed) < 2 {
		return false
	}
	kept = append(kept, Range{From: absorbed[0].From, To: absorbed[len(absorbed)-1].To})
	SortSpans(kept)
	e.spans = kept
	return true
}

// prune raises the floor below which the writable store no longer holds the
// records a regeneration would need.
func (e *entity) prune(floor uint64) {
	if floor > e.pruned && floor <= e.frontier {
		e.pruned = floor
	}
}

func (e *entity) tiles() bool { return Tiles(e.spans, e.frontier) }

// TestTheModelFindsTheDefectItWasBuiltFor drives the model with the removed tail
// rule over the sequence the soak took four hours to reach: collate to a step
// boundary, unwind to a mid-step txNum regenerating wide, then collate the step
// the cut landed in. The set stops tiling at the cut, which is the frozen head.
func TestTheModelFindsTheDefectItWasBuiltFor(t *testing.T) {
	t.Parallel()

	const stepSize = 390_625

	build := func(rule tailRule) *entity {
		e := newEntity(stepSize)
		for step := range uint64(400) {
			e.collate(step, rule)
		}
		e.merge(0, 384*stepSize)
		require.True(t, e.unwind(156_147_589, 15), "the cut lands inside step 399")
		e.collate(399, rule)
		return e
	}

	broken := build(tailAtStepStart)
	require.Contains(t, broken.spans, Range{From: 150_000_000, To: 156_147_589},
		"the regeneration spans every step back to the merge boundary")
	require.Contains(t, broken.spans, Range{From: 155_859_375, To: 156_250_000},
		"the step-anchored tail starts below where coverage ends")
	require.False(t, broken.tiles(), "the step-anchored tail overlaps the wide regen")
	end, holed := CoverageEnd(broken.spans)
	require.True(t, holed)
	require.Equal(t, uint64(156_147_589), end, "coverage stops at the cut, as the node reported")

	fixed := build(tailAtFrontier)
	require.Contains(t, fixed.spans, Range{From: 156_147_589, To: 156_250_000},
		"the tail is anchored where coverage ends")
	require.True(t, fixed.tiles(), "anchored at the frontier the tail meets the regen")
	require.Equal(t, uint64(156_250_000), fixed.frontier)
}

// FuzzFileSetCompleteness drives an arbitrary operation sequence against the
// rule in force. Every transition must leave the set tiling to its own frontier:
// a producer that can break that is the class of defect this harness exists for,
// and it costs seconds rather than a soak leg.
func FuzzFileSetCompleteness(f *testing.F) {
	f.Add(uint64(390_625), []byte{1, 0, 2, 7, 1, 1})
	f.Add(uint64(1_000), []byte{1, 1, 1, 2, 3, 1, 1, 4, 9})
	f.Add(uint64(16), []byte{1, 0, 1, 1, 2, 1, 1, 3, 5, 1, 2})

	f.Fuzz(func(t *testing.T, stepSize uint64, ops []byte) {
		stepSize = stepSize%(1<<20) + 1
		e := newEntity(stepSize)
		for i := 0; i+1 < len(ops); i += 2 {
			op, arg := ops[i]%4, uint64(ops[i+1])
			switch op {
			case 0:
				e.collateTo(arg, tailAtFrontier)
			case 1:
				e.collate(e.frontier/stepSize, tailAtFrontier)
			case 2:
				e.unwind(e.frontier-min(e.frontier, arg*7+1), int(arg%3))
			case 3:
				e.merge(0, (arg%64)*stepSize)
			}
			e.prune(e.pruned + arg)

			require.True(t, e.tiles(),
				"op %d(%d) left the set holed: spans=%v frontier=%d", op, arg, e.spans, e.frontier)
		}
	})
}
