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

package storage

import (
	"errors"
	"fmt"
	"slices"

	"github.com/erigontech/erigon/node/components/storage/flow"
	"github.com/erigontech/erigon/node/components/storage/snapshot"
)

// stateFileAction is the verdict the mode-B planner assigns to a
// single state-domain .kv file given a new stepBoundary.
type stateFileAction int

const (
	// actionKeep — file content is entirely valid at the unwind
	// boundary: ToStep <= stepBoundary (file covers steps strictly
	// before the boundary step). No mutation.
	actionKeep stateFileAction = iota

	// actionRegenInPlace — file's [FromStep, ToStep) range ends
	// exactly AT the boundary step (ToStep == stepBoundary, FromStep
	// < stepBoundary). Content reflects state at end of step
	// (ToStep-1) which is past lastTxNum; rewrite content to
	// as-of-lastTxNum but keep the filename.
	actionRegenInPlace

	// actionRegenTruncate — file straddles the boundary (FromStep <
	// stepBoundary AND ToStep > stepBoundary). Truncate the
	// filename's step range to [FromStep, stepBoundary) and rewrite
	// content to as-of-lastTxNum. The original (broad-named) file is
	// removed.
	actionRegenTruncate

	// actionRemove — file's coverage is entirely past the boundary
	// (FromStep >= stepBoundary). Its content reflects state in
	// steps that haven't happened post-unwind. Remove the file
	// outright; the post-unwind forward-exec will rewrite this range
	// into MDBX, and a future retire will produce a fresh canonical
	// file under the same name.
	actionRemove
)

// stateFileRange is the minimal shape the planner needs from a state-
// domain file: its step range. Tests pass synthetic ranges; production
// extracts from snapshot.FileEntry's FromStep/ToStep.
type stateFileRange struct {
	FromStep uint64
	ToStep   uint64
}

// classifyStateFileForUnwind returns the action the mode-B unwind
// planner should take for a single file given a new stepBoundary and
// whether the unwind target lands exactly on a step edge.
//
// stepBoundary = ceil((lastTxNum+1)/stepSize). boundaryAligned is
// true when (lastTxNum+1) is an integer multiple of stepSize — i.e.
// the target is the last txN of the step just below stepBoundary.
// When false, the target is mid-step and the file whose ToStep
// equals stepBoundary spans past the true endTxN of the target;
// treating it as a straddler emits a v4 mid-step file rather than
// overwriting the step-aligned name with content that would lie
// about its coverage (mode-C completeness invariant).
//
// The classification is purely topological — no I/O, no Inventory
// access. The four actions are mutually exclusive and exhaustive over
// all (FromStep, ToStep) pairs with FromStep < ToStep.
//
// Rules (in declaration order; the first matching rule wins):
//
//	ToStep <= stepBoundary - 1   →  actionKeep
//	ToStep == stepBoundary       →  actionRegenInPlace when boundaryAligned,
//	                                 else actionRegenTruncate (mid-step target)
//	FromStep < stepBoundary      →  actionRegenTruncate      (and ToStep > stepBoundary)
//	FromStep >= stepBoundary     →  actionRemove
func classifyStateFileForUnwind(r stateFileRange, stepBoundary uint64, boundaryAligned bool) stateFileAction {
	if r.ToStep < stepBoundary {
		return actionKeep
	}
	if r.ToStep == stepBoundary {
		if boundaryAligned {
			return actionRegenInPlace
		}
		return actionRegenTruncate
	}
	// ToStep > stepBoundary
	if r.FromStep < stepBoundary {
		return actionRegenTruncate
	}
	return actionRemove
}

// stateFileUnwindPlan is what an unwind does with one local .kv file.
type stateFileUnwindPlan struct {
	action stateFileAction
	// fromTxNum is where a regenerated file's content starts.
	fromTxNum uint64
	// splitEmit marks a multi-step straddler of a mid-step target: it is
	// rewritten as an aligned wide file plus a v4 stub for the target step.
	splitEmit bool
	// stepBoundary is the step the unwind lands on, as the classifier read
	// it. Zero for a v4 file, which lies within one step.
	stepBoundary uint64
	// pastTxNum is the first txNum past the file's range, and boundaryTxNum
	// the first the replay produces. A rebuild starts at the boundary and runs
	// forward, so the two together decide whether a removed range can be
	// rebuilt at all — a question no step coordinate answers for a target
	// inside a step.
	pastTxNum     uint64
	boundaryTxNum uint64
}

// planStateFileUnwind decides what an unwind to lastTxNum does with one local
// .kv file. haveAligned reports a mid-step target whose compute produced an
// aligned horizon at alignedTxNum; only then can a straddler split-emit.
func planStateFileUnwind(e *snapshot.FileEntry, stepSize, lastTxNum, alignedTxNum uint64, haveAligned bool) stateFileUnwindPlan {
	if e.IsTxNumNamed() {
		// A v4 file already lies within one step, so it never split-emits.
		return stateFileUnwindPlan{
			action:        classifyV4StateFileForUnwind(e.FromTxNum, e.ToTxNum, lastTxNum),
			fromTxNum:     e.FromTxNum,
			pastTxNum:     e.ToTxNum,
			boundaryTxNum: lastTxNum + 1,
		}
	}
	stepBoundary := lastTxNum/stepSize + 1
	// A mid-step target turns the file whose ToStep equals stepBoundary into
	// a straddler, so it emits a v4 file instead of overwriting the
	// step-aligned name.
	boundaryAligned := (lastTxNum+1)%stepSize == 0
	action := classifyStateFileForUnwind(stateFileRange{FromStep: e.FromStep, ToStep: e.ToStep}, stepBoundary, boundaryAligned)
	var targetStep uint64
	if haveAligned {
		targetStep = (alignedTxNum + 1) / stepSize
	}
	return stateFileUnwindPlan{
		action:        action,
		fromTxNum:     e.FromStep * stepSize,
		stepBoundary:  stepBoundary,
		pastTxNum:     e.ToStep * stepSize,
		boundaryTxNum: lastTxNum + 1,
		splitEmit:     action == actionRegenTruncate && haveAligned && e.FromStep < targetStep,
	}
}

// classifyV4StateFileForUnwind returns the unwind action for a v4 state file
// covering txNums [fromTxNum, toTxNum), given the unwind target lastTxNum.
func classifyV4StateFileForUnwind(fromTxNum, toTxNum, lastTxNum uint64) stateFileAction {
	switch {
	case toTxNum <= lastTxNum+1:
		return actionKeep
	case fromTxNum > lastTxNum:
		return actionRemove
	default:
		return actionRegenTruncate
	}
}

// classifiedFiles partitions a domain's state-domain .kv files by
// action against the given stepBoundary. The returned slices are
// disjoint and their union is the input set.
type classifiedFiles struct {
	keep    []stateFileRange
	regen   []stateFileRange // mixed: in-place + truncate; FinalizeUnwind needs to know which is which
	remove  []stateFileRange
	inPlace []bool // parallel to regen: true if regenInPlace, false if regenTruncate
}

// unwindDecision is what an unwind does with one classified file. Cutting a
// file back and cutting it back for good look the same on disk, so the two are
// told apart here rather than left for the caller to infer: only the second
// turns a namespace off.
type unwindDecision struct {
	action stateFileAction
	refill []snapshot.Step
	// disable names the namespace to turn off, empty when none is.
	disable string
}

// resolveUnwindAction answers what an unwind does with one classified file by
// asking the registry which producer can make the type over the range, instead
// of switching on the domain.
//
// A regen stands only where the plan runs on what the node already has open. A
// plan that reads from elsewhere means the file is cut back to the boundary at
// or below and the range produced again, which is the refill the caller is
// handed. Only an optional type has a producer that runs on a refill, so for a
// core type that cut takes the range away with nothing to bring it back and the
// unwind refuses instead. No plan at all is the same end of the line: a core
// type fails, and an optional one is cut back and its namespace turned off.
func resolveUnwindAction(action stateFileAction, typ string, c snapshot.Conditions) (unwindDecision, error) {
	switch action {
	case actionKeep, actionRemove:
		return unwindDecision{action: action}, nil
	case actionRegenInPlace, actionRegenTruncate:
	default:
		return unwindDecision{}, fmt.Errorf("resolveUnwindAction: unknown stateFileAction %d", action)
	}

	ns := snapshot.QualifyType(typ).Namespace
	plan, ok := snapshot.Resolve(typ, c)
	switch {
	case ok && snapshot.InPlace(plan):
		return unwindDecision{action: action}, nil
	case ok && snapshot.Core(ns):
		return unwindDecision{}, fmt.Errorf("type %s can be produced over the unwind range only by a run that does not restore it: %w", typ, errNoProducerForRange)
	case ok:
		return unwindDecision{action: actionRemove, refill: plan}, nil
	case snapshot.Core(ns):
		return unwindDecision{}, fmt.Errorf("type %s cannot be produced over the unwind range: %w", typ, errNoProducerForRange)
	default:
		return unwindDecision{action: actionRemove, disable: ns}, nil
	}
}

var errNoProducerForRange = errors.New("no registered producer can be run over the range")

// planStateFileActions iterates the input files and returns the
// per-action partition. Used by regenerateBoundaryStepFiles to drive
// the post-mode-B file-set transformation; pure-function shape lets
// it be tested without a Provider or Aggregator.
func planStateFileActions(files []stateFileRange, stepBoundary uint64, boundaryAligned bool) classifiedFiles {
	var out classifiedFiles
	for _, f := range files {
		switch classifyStateFileForUnwind(f, stepBoundary, boundaryAligned) {
		case actionKeep:
			out.keep = append(out.keep, f)
		case actionRegenInPlace:
			out.regen = append(out.regen, f)
			out.inPlace = append(out.inPlace, true)
		case actionRegenTruncate:
			out.regen = append(out.regen, f)
			out.inPlace = append(out.inPlace, false)
		case actionRemove:
			out.remove = append(out.remove, f)
		}
	}
	return out
}

// recoveryOfCutFile says where a removed file's range comes back from, reading
// both the range and the boundary off the plan that classified the file so the
// routing and the classification cannot come to read a different one. The
// caller has already established that a producer can reach the type.
func recoveryOfCutFile(plan stateFileUnwindPlan) Reacquisition {
	return reacquisitionFor(true, plan.pastTxNum, plan.boundaryTxNum)
}

// rangeRefill is one type's range owed after a cut.
type rangeRefill struct {
	typ       string
	name      string
	fromTxNum uint64
	toTxNum   uint64
}

// coalesceRefills turns the cuts of one unwind into a single ask. The run is
// shared because one pass emits every type, and it has to start at the lowest
// cut or the types cut deeper stay short.
func coalesceRefills(refills []rangeRefill) (flow.RangeRefillNeeded, bool) {
	if len(refills) == 0 {
		return flow.RangeRefillNeeded{}, false
	}
	req := flow.RangeRefillNeeded{FromTxNum: refills[0].fromTxNum}
	for _, r := range refills {
		if !slices.Contains(req.Types, r.typ) {
			req.Types = append(req.Types, r.typ)
		}
		if r.name != "" && !slices.Contains(req.Names, r.name) {
			req.Names = append(req.Names, r.name)
		}
		req.FromTxNum = min(req.FromTxNum, r.fromTxNum)
		req.ToTxNum = max(req.ToTxNum, r.toTxNum)
	}
	return req, true
}

// namespacesToDisable reduces the per-file decisions to what the unwind acts
// on. A namespace is the unit: several of its files naming it is one disable,
// because half a namespace off is not a state it can be in. Whatever reads a
// disabled namespace comes with it, or the node keeps files it can no longer
// rebuild; that set is only ever optional because a core namespace may not
// declare an optional source.
func namespacesToDisable(disables []string) []string {
	return snapshot.WithReaders(disables)
}
