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

package snapshotsync

import (
	"path"
	"strings"

	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/snaptype"
)

// Startability is a completeness property of a file set: execution resumes
// inside the block the values frontier lands in and replays that block's
// prefix from state history, so the history of the step below the frontier
// must be readable. `Storage.Startability` states the rule; these are the
// three sets it reads — what a supplier advertises, what a consumer keeps
// of it, and what a node holds.

// ResumeStep is the step the block straddling a values frontier begins in.
// A frontier is a step boundary and a block is far shorter than a step, so
// the block always begins in the step below.
func ResumeStep(frontierStep uint64) uint64 {
	if frontierStep == 0 {
		return 0
	}
	return frontierStep - 1
}

// StateFrontierStep is the highest step the commitment values in names
// reach, which is where execution resumes from this set.
func StateFrontierStep(names []string) uint64 {
	var frontier uint64
	for _, name := range names {
		info, isStateFile, ok := parseMember(name, ".kv")
		if !ok || !isStateFile || info.TypeString != kv.CommitmentDomain.String() {
			continue
		}
		if info.To > frontier {
			frontier = info.To
		}
	}
	return frontier
}

// StartabilityGap reports the step whose state history a set needs to be
// started from and does not hold. A set with no values describes no
// frontier, so there is nothing to resume into and no gap.
func StartabilityGap(names []string) (uint64, bool) {
	frontier := StateFrontierStep(names)
	if frontier == 0 {
		return 0, false
	}
	step := ResumeStep(frontier)
	for _, domain := range resumeReadDomains {
		if !historyCoversStep(names, domain, step) {
			return step, true
		}
	}
	return 0, false
}

// historyCoversStep asks whether one domain's history in names covers a
// step. Covering, not naming: the step is covered by the file whose range
// contains it, which is never the file whose name ends at it.
func historyCoversStep(names []string, domain kv.Domain, step uint64) bool {
	for _, name := range names {
		info, isStateFile, ok := parseMember(name, ".v")
		if !ok || !isStateFile || info.TypeString != domain.String() {
			continue
		}
		if info.From <= step && step < info.To {
			return true
		}
	}
	return false
}

// parseMember reads a name as the member it denotes. One file reaches a
// node under more than one spelling — a bare basename from one catalogue,
// a layout-relative path from another — and a decision that answered two
// ways about one member would be a decision about the spelling.
func parseMember(name, suffix string) (snaptype.FileInfo, bool, bool) {
	base := path.Base(name)
	if !strings.HasSuffix(base, suffix) {
		return snaptype.FileInfo{}, false, false
	}
	return snaptype.ParseFileName("", base)
}
