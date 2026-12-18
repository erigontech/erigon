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

import "slices"

// Completeness of a file set is three questions, and a coverage end answers
// none of them: it says how far one thing reaches, not whether what reaches
// there is whole. The topology rules above decide which items a set keeps; the
// predicates here decide whether what it kept covers what it claims.
//
// Each is the Go side of a rule in spec/lean/Storage/Coordinates.lean, written
// to mirror it so a proof and a check are the same statement.

// spec:Coordinates.coverageEnd
// spec:Coordinates.coverageEndFrom
//
// CoverageEnd walks the contiguous prefix of an ascending span list and reports
// where it stops, and whether it stopped short of the list's own extent. A span
// must begin exactly where the previous one ended, so one comparison refuses a
// gap and an overlap alike. The first span seeds the walk whatever its start: a
// bounded node's oldest file need not begin at zero.
func CoverageEnd(spans []Range) (end uint64, holed bool) {
	return CoverageEndAt(len(spans), func(i int) Range { return spans[i] })
}

// CoverageEndAt is CoverageEnd over a list the caller indexes, so a caller
// holding its spans in another shape asks without copying them.
func CoverageEndAt(n int, at func(i int) Range) (end uint64, holed bool) {
	for i := range n {
		s := at(i)
		if i > 0 && s.From != end {
			return end, true
		}
		end = s.To
	}
	return end, false
}

// spec:Coordinates.tiles
//
// Tiles reports span completeness: the spans tile up to frontier with no gap
// and no overlap.
func Tiles(spans []Range, frontier uint64) bool {
	end, holed := CoverageEnd(spans)
	return !holed && end == frontier
}

// SortSpans orders spans ascending by start, which is the order CoverageEnd
// reads them in and the order a visible-file list already arrives in.
func SortSpans(spans []Range) {
	slices.SortFunc(spans, func(a, b Range) int {
		if a.From != b.From {
			return int(a.From) - int(b.From) //nolint:gosec // ordering only
		}
		return int(a.To) - int(b.To) //nolint:gosec // ordering only
	})
}

// spec:Coordinates.covers
//
// Contains reports whether r covers the whole of inner.
func (r Range) Contains(inner Range) bool {
	return r.From <= inner.From && inner.To <= r.To
}

// spec:Coordinates.lagsBehind
// spec:Coordinates.a_lagging_set_is_complete_against_its_own_frontier
//
// LagsBehind reports the overlap period: the node holds a sound subset of what
// it has been offered. Every held span sits inside an offered one and the held
// spans tile up to heldFrontier, which is where the node has got to rather than
// where the catalogue reaches.
//
// A rewind produces this state and a merge ends it, so completeness of a held
// set is asked against its own frontier. Asked against the advertised one the
// same sound set reads as holed for as long as the period lasts.
func LagsBehind(held, offered []Range, heldFrontier uint64) bool {
	if !Tiles(held, heldFrontier) {
		return false
	}
	for _, h := range held {
		covered := false
		for _, o := range offered {
			if o.Contains(h) {
				covered = true
				break
			}
		}
		if !covered {
			return false
		}
	}
	return true
}

// spec:Coordinates.staleAgainstHeld
// spec:Coordinates.heldOnly
// spec:Coordinates.an_unheld_span_may_not_supersede_a_held_one
//
// StaleNonMaximalHeld is StaleNonMaximal restricted to superseding spans the
// node holds. Containment alone is not enough to remove a span: a wider span
// that is only offered would cull the pieces the node has in favour of bytes it
// has not fetched, which is the overlap period read as a defect and acted on.
func StaleNonMaximalHeld(items []Tagged) []int {
	held := make([]Tagged, 0, len(items))
	origin := make([]int, 0, len(items))
	for i, it := range items {
		if it.OfferOnly {
			continue
		}
		held = append(held, it)
		origin = append(origin, i)
	}
	stale := StaleNonMaximal(held)
	out := make([]int, 0, len(stale))
	for _, k := range stale {
		out = append(out, origin[k])
	}
	return out
}

// Constituents is a set of the file kinds one span is made of, a bit per kind.
// It mirrors statecfg.Accessors with the data file alongside; the bits are
// named here rather than imported so the rules stay checkable without the
// schema, and a caller maps its own.
type Constituents uint

const (
	ConstituentData Constituents = 1 << iota
	ConstituentBTree
	ConstituentHashMap
	ConstituentExistence
)

// MissingOf is the declared constituents a span does not hold.
func MissingOf(declared, held Constituents) Constituents { return declared &^ held }

// spec:Coordinates.complete
//
// Complete reports type completeness: the span carries every constituent its
// type declares.
func Complete(t Tagged) bool { return t.Missing == 0 }

// spec:Coordinates.visible
//
// VisibleSpans is what a reader is left with. A span missing a constituent
// cannot be read and a span only offered is not there, so both are dropped —
// and dropping is why an incomplete span is reported as a coverage gap several
// layers from its cause. IncompleteSpans keeps the cause nameable.
func VisibleSpans(items []Tagged) []Range {
	out := make([]Range, 0, len(items))
	for _, it := range items {
		if it.OfferOnly || !Complete(it) {
			continue
		}
		out = append(out, it.Range)
	}
	return out
}

// IncompleteSpans are the held spans a reader had to drop, each still carrying
// what it was missing.
func IncompleteSpans(items []Tagged) []Tagged {
	var out []Tagged
	for _, it := range items {
		if !it.OfferOnly && !Complete(it) {
			out = append(out, it)
		}
	}
	return out
}

// spec:Coordinates.boundedBySources
//
// BoundedBySources reports dependency completeness: a derived namespace may
// claim a range only where every namespace it reads covers it. Every source,
// not any — a namespace reading two is bounded by the shorter of them, and the
// range between is derived from data the node does not hold.
//
// reaches are the sources' coverage ends, so a source that is held but reaches
// short of the claim fails here while passing any test of mere presence.
func BoundedBySources(claim uint64, reaches []uint64) bool {
	for _, r := range reaches {
		if r < claim {
			return false
		}
	}
	return true
}

// spec:Coordinates.containedIn
func containedIn(f, g Range) bool {
	return g.From <= f.From && f.To <= g.To
}

// spec:Coordinates.comparable
// spec:Coordinates.a_staggered_pair_is_not_comparable
//
// Staggered reports a pair that overlaps without either nesting the other.
// Disjoint spans tile and nested ones cull, so a staggered pair survives both
// reader rules and is refused later as a gap naming neither file: its producer
// is the last place it can be named for what it is.
func Staggered(f, g Range) bool {
	if f.To <= g.From || g.To <= f.From {
		return false
	}
	return !containedIn(f, g) && !containedIn(g, f)
}

// StaggeredAgainst reports the index of the first span Staggered against the
// incoming one, and -1 when every pair is one a reader rule can resolve.
func StaggeredAgainst(incoming Range, n int, at func(i int) Range) int {
	for i := range n {
		if Staggered(incoming, at(i)) {
			return i
		}
	}
	return -1
}
