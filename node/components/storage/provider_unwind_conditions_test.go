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
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/node/components/storage/snapshot"
)

type stubHistory struct {
	coverageStart map[kv.Domain]uint64
	firstRecord   map[kv.Domain]uint64
	filesEnd      uint64
	recordedInDB  bool
}

func (s stubHistory) HistoryCoverageStart(d kv.Domain) uint64 { return s.coverageStart[d] }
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
func TestOwnHistoryAsksWhatTheLevelCoversNotItsFirstRecord(t *testing.T) {
	t.Parallel()
	const target = 1_000
	probe := stubHistory{
		coverageStart: map[kv.Domain]uint64{kv.AccountsDomain: target - 1},
		firstRecord:   map[kv.Domain]uint64{kv.AccountsDomain: target + 50},
		filesEnd:      target + 1,
	}

	c := unwindConditions(probe, target-1, nil)
	require.True(t, c.OwnHistory(kv.AccountsDomain.String()),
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

	c := unwindConditions(covering(state.StateHistoryDomains...), target-1, nil)
	require.True(t, c.Resident(stateHistory) != snapshot.NotHeld)
	require.True(t, c.Resident(snapshot.Read{Namespace: snapshot.NamespaceBlocks}) != snapshot.NotHeld,
		"a state unwind does not take the blocks away")

	withoutStorage := covering(kv.AccountsDomain, kv.CodeDomain)
	withoutStorage.coverageStart[kv.StorageDomain] = target + 1
	require.False(t, unwindConditions(withoutStorage, target-1, nil).Resident(stateHistory) != snapshot.NotHeld)

	withoutCommitment := covering(state.StateHistoryDomains...)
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

// Coverage alone does not answer the read. History held only in the local
// database reports the end of the values files as its coverage start, so a
// range above that end passes the coverage check with no history behind it,
// and the read it cannot answer silently falls through to the latest state.
// Nobody else can supply the local half, so an unwind that deleted its records
// leaves the read unheld rather than merely uncovered.
func TestHistoryHeldOnlyInTheDatabaseMustShowARecordInTheRange(t *testing.T) {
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
}

// OwnHistory restates the residency check with only its lower half, so history
// that starts below the target but is held nowhere at it passes. Both closures
// answer one question in the same constructor, and the survivor must be the
// stricter one: a producer admitted on the loose answer reads a range nothing
// behind it can serve.
func TestOwnHistoryNeedsHistoryAtTheTargetNotOnlyBelowIt(t *testing.T) {
	t.Parallel()
	const target = 1_000
	covered := map[kv.Domain]uint64{}
	for _, d := range kv.StateDomains {
		covered[d] = target - 1
	}
	stateHistory := snapshot.Read{Namespace: snapshot.NamespaceDomains, History: true}

	noFilesNoRecord := unwindConditions(stubHistory{coverageStart: covered}, target-1, nil)
	require.Equal(t, snapshot.NotHeld, noFilesNoRecord.Resident(stateHistory),
		"the residency check already refuses this shape")
	require.False(t, noFilesNoRecord.OwnHistory(kv.AccountsDomain.String()),
		"history starts below the target and nothing holds it at the target")

	withRecord := stubHistory{coverageStart: covered, recordedInDB: true}
	require.True(t, unwindConditions(withRecord, target-1, nil).OwnHistory(kv.AccountsDomain.String()),
		"a record in the range answers it")

	inFiles := stubHistory{coverageStart: covered, filesEnd: target + 1}
	require.True(t, unwindConditions(inFiles, target-1, nil).OwnHistory(kv.AccountsDomain.String()),
		"and so do the files, without the database being asked")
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
	for _, d := range state.StateHistoryDomains {
		offered.covers[d] = true
	}
	require.True(t, unwindConditions(stubHistory{}, target-1, offered).Obtainable(stateHistory),
		"the offer covers the history at the target, so a fetch would supply it")

	// A namespace is offered whole: one type short is not a narrower answer.
	short := stubOffer{covers: map[kv.Domain]bool{}}
	for _, d := range state.StateHistoryDomains {
		short.covers[d] = true
	}
	short.covers[kv.StorageDomain] = false
	require.False(t, unwindConditions(stubHistory{}, target-1, short).Obtainable(stateHistory),
		"an offer missing one type of the namespace cannot satisfy the read")

	require.False(t, unwindConditions(stubHistory{}, target-1, nil).Obtainable(stateHistory),
		"no offer read yet is not an offer of nothing")
}
