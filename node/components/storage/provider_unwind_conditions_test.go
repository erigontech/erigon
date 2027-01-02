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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/node/components/storage/snapshot"
)

type stubHistory struct {
	coverageStart map[kv.Domain]uint64
	coverageEnd   map[kv.Domain]uint64
	firstRecord   map[kv.Domain]uint64
	filesEnd      uint64
	recordedInDB  bool
}

func (s stubHistory) HistoryCoverageStart(d kv.Domain) uint64 { return s.coverageStart[d] }
func (s stubHistory) HistoryCoverageEnd(d kv.Domain) uint64   { return s.coverageEnd[d] }
func (s stubHistory) HistoryStartFrom(d kv.Domain) (uint64, error) {
	return s.firstRecord[d], nil
}
func (s stubHistory) TxNumsInFiles(...kv.Domain) uint64 { return s.filesEnd }
func (s stubHistory) HistoryRecordedInDB(kv.Domain, uint64, uint64) (bool, error) {
	return s.recordedInDB, nil
}

// A prune floor sits on a step boundary, and the txNum of the first record
// above it belongs to the step below, so no domain records a change on the
// floor itself. Asking where the first record sits therefore reports the
// target uncovered when the level covers it, and the file is removed instead
// of regenerated.
func TestTheHistoryReadAsksWhatTheLevelCoversNotItsFirstRecord(t *testing.T) {
	t.Parallel()
	const target = 1_000
	probe := stubHistory{
		coverageStart: map[kv.Domain]uint64{kv.AccountsDomain: target - 1},
		firstRecord:   map[kv.Domain]uint64{kv.AccountsDomain: target + 50},
		filesEnd:      target + 1,
	}

	c := unwindConditions(probe, target-1, nil)
	require.NotEqual(t, snapshot.NotHeld, c.Resident(snapshot.Read{Namespace: snapshot.NamespaceDomains, History: true}),
		"the level covers the target even though its first record is above it")
}

// A map that runs as-of reads the state history over the range, and the read is
// answered only when every domain a replay reads covers it: one short leaves the
// re-execution unable to read the state at some position in the range. The
// commitment is not one of them, because no replayed transaction reads it.
func TestTheStateHistoryReadNeedsTheDomainsAReplayReads(t *testing.T) {
	t.Parallel()
	const target = 1_000
	covering := func(domains ...kv.Domain) stubHistory {
		covered := map[kv.Domain]uint64{}
		for _, d := range domains {
			covered[d] = target - 1
		}
		return stubHistory{coverageStart: covered, filesEnd: target + 1}
	}
	stateHistory := snapshot.Read{Namespace: snapshot.NamespaceDomains, History: true}

	c := unwindConditions(covering(kv.StateHistoryDomains...), target-1, nil)
	require.True(t, c.Resident(stateHistory) != snapshot.NotHeld)
	require.True(t, c.Resident(snapshot.Read{Namespace: snapshot.NamespaceBlocks}) != snapshot.NotHeld,
		"a state unwind does not take the blocks away")

	withoutStorage := covering(kv.AccountsDomain, kv.CodeDomain)
	withoutStorage.coverageStart[kv.StorageDomain] = target + 1
	require.False(t, unwindConditions(withoutStorage, target-1, nil).Resident(stateHistory) != snapshot.NotHeld)

	withoutCommitment := covering(kv.StateHistoryDomains...)
	withoutCommitment.coverageStart[kv.CommitmentDomain] = target + 1
	require.True(t, unwindConditions(withoutCommitment, target-1, nil).Resident(stateHistory) != snapshot.NotHeld,
		"no replayed transaction reads the commitment")
}

// An unwind invalidates a range below the tip, which is the one place a
// producer that extends its own frontier cannot reach.
func TestAnUnwindIsNeverAtTheFrontier(t *testing.T) {
	t.Parallel()
	c := unwindConditions(stubHistory{}, 1_000, nil)
	require.False(t, c.AtFrontier)
}

// The coverage start alone does not answer the read. History held only in the
// local database reports the end of the values files as its start, so a range
// above that end passes the start check with no history behind it, and the read
// it cannot answer silently falls through to the latest state. What settles it
// is where the coverage ends: a domain records only where something changed, so
// a range it covers can hold no record at all, and a read refused for want of
// one is a read the node could have served.
func TestHistoryHeldOnlyInTheDatabaseIsAnsweredByWhereItsCoverageEnds(t *testing.T) {
	t.Parallel()
	const target = 1_000
	covered := map[kv.Domain]uint64{}
	for _, d := range kv.StateDomains {
		covered[d] = target - 1
	}
	stateHistory := snapshot.Read{Namespace: snapshot.NamespaceDomains, History: true}

	noFilesNoRecord := stubHistory{coverageStart: covered}
	require.False(t, unwindConditions(noFilesNoRecord, target-1, nil).Resident(stateHistory) != snapshot.NotHeld,
		"the range is above where the files end and the database holds no record for it")

	withRecord := stubHistory{coverageStart: covered, recordedInDB: true}
	require.True(t, unwindConditions(withRecord, target-1, nil).Resident(stateHistory) != snapshot.NotHeld,
		"the local half answers once it holds a record in the range")

	inFiles := stubHistory{coverageStart: covered, filesEnd: target + 1}
	require.True(t, unwindConditions(inFiles, target-1, nil).Resident(stateHistory) != snapshot.NotHeld,
		"and the files answer without the database being asked")

	quiet := map[kv.Domain]uint64{}
	for _, d := range kv.StateDomains {
		quiet[d] = target + 1
	}
	coveredButQuiet := stubHistory{coverageStart: covered, coverageEnd: quiet}
	require.True(t, unwindConditions(coveredButQuiet, target-1, nil).Resident(stateHistory) != snapshot.NotHeld,
		"coverage running past the target answers the read even where nothing changed at it")
}

type stubOffer struct{ covers map[kv.Domain]bool }

func (s stubOffer) OffersHistoryAt(d kv.Domain, _ uint64) bool { return s.covers[d] }

// "May I fetch it?" is a question for the canonical manifest, which is the only
// thing that knows. Answering it with a constant sends a read the network would
// have served to local production instead.
// See Lookup.obtainability_is_what_acquisition_answers.
func TestObtainableReadsTheOfferNotAConstant(t *testing.T) {
	t.Parallel()
	const target = 1_000
	stateHistory := snapshot.Read{Namespace: snapshot.NamespaceDomains, History: true}

	offered := stubOffer{covers: map[kv.Domain]bool{}}
	for _, d := range kv.StateHistoryDomains {
		offered.covers[d] = true
	}
	require.True(t, unwindConditions(stubHistory{}, target-1, offered).Obtainable(stateHistory),
		"the offer covers the history at the target, so a fetch would supply it")

	// A namespace is offered whole: one type short is not a narrower answer.
	short := stubOffer{covers: map[kv.Domain]bool{}}
	for _, d := range kv.StateHistoryDomains {
		short.covers[d] = true
	}
	short.covers[kv.StorageDomain] = false
	require.False(t, unwindConditions(stubHistory{}, target-1, short).Obtainable(stateHistory),
		"an offer missing one type of the namespace cannot satisfy the read")

	require.False(t, unwindConditions(stubHistory{}, target-1, nil).Obtainable(stateHistory),
		"no offer read yet is not an offer of nothing")
}

// An unwind replays the boundary step from history, so a target below what
// state history still covers cannot be served. Reporting that as an anonymous
// read error leaves the caller unable to tell a pruned request from a broken
// node; the answer is ErrPruned.
func TestUnwindRefusesATargetBelowTheHistoryFloor(t *testing.T) {
	t.Parallel()
	const lastTxNum = 1_000
	probe := stubHistory{
		coverageStart: map[kv.Domain]uint64{
			kv.AccountsDomain: lastTxNum + 200,
			kv.StorageDomain:  lastTxNum + 200,
			kv.CodeDomain:     lastTxNum + 200,
		},
		filesEnd: lastTxNum + 500,
	}

	err := requireUnwindHistory(probe, lastTxNum)

	require.ErrorIs(t, err, kv.ErrPruned)
}

// The floor is the question, not the tip: a target the history still covers
// must not be refused because coverage also reaches far above it.
func TestUnwindAcceptsATargetTheHistoryStillCovers(t *testing.T) {
	t.Parallel()
	const lastTxNum = 1_000
	probe := stubHistory{
		coverageStart: map[kv.Domain]uint64{
			kv.AccountsDomain: lastTxNum - 500,
			kv.StorageDomain:  lastTxNum - 500,
			kv.CodeDomain:     lastTxNum - 500,
		},
		filesEnd: lastTxNum + 500,
	}

	require.NoError(t, requireUnwindHistory(probe, lastTxNum))
}
