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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/node/components/storage/snapshot"
	"github.com/erigontech/erigon/node/components/storage/validation"
)

func TestSupplyForTxNumRange_NilInventoryIsUnknown(t *testing.T) {
	got := supplyForTxNumRange(nil, snapshot.DomainCommitment, 0, testStepSize, testStepSize)
	require.Equal(t, stepSupplyUnknown, got)
}

// A catalogue nobody has read yet and one that names nothing look identical
// from here. Only the second is evidence about what suppliers hold.
func TestSupplyForTxNumRange_NoRemoteEntryAnywhereIsUnknown(t *testing.T) {
	inv := snapshot.NewInventory()
	require.NoError(t, inv.AddFile(&snapshot.FileEntry{
		Domain: snapshot.DomainCommitment, FromStep: 399, ToStep: 400,
		Name: "v3.0-commitment.399-400.kv", Local: true,
	}))

	got := supplyForTxNumRange(inv, snapshot.DomainCommitment,
		399*testStepSize, 400*testStepSize, testStepSize)
	require.Equal(t, stepSupplyUnknown, got)
}

func TestSupplyForTxNumRange_RemoteEntryCoveringTheRangeIsOffered(t *testing.T) {
	inv := snapshot.NewInventory()
	require.NoError(t, inv.AddFile(&snapshot.FileEntry{
		Domain: snapshot.DomainCommitment, FromStep: 399, ToStep: 400,
		Name: "v3.0-commitment.399-400.kv", Local: false,
	}))

	got := supplyForTxNumRange(inv, snapshot.DomainCommitment,
		399*testStepSize, 400*testStepSize, testStepSize)
	require.Equal(t, stepSupplyOffered, got)
}

// A partial overlap still means a supplier is offering bytes inside the range,
// so the wait can still end. Prefer waiting over declaring a wedge.
func TestSupplyForTxNumRange_RemoteEntryPartiallyOverlappingIsOffered(t *testing.T) {
	inv := snapshot.NewInventory()
	require.NoError(t, inv.AddFile(&snapshot.FileEntry{
		Domain: snapshot.DomainCommitment, FromStep: 384, ToStep: 400,
		Name: "v3.0-commitment.384-400.kv", Local: false,
	}))

	got := supplyForTxNumRange(inv, snapshot.DomainCommitment,
		399*testStepSize, 401*testStepSize, testStepSize)
	require.Equal(t, stepSupplyOffered, got)
}

func TestSupplyForTxNumRange_CatalogueReadButNothingNamesTheRangeIsOwnProduction(t *testing.T) {
	inv := snapshot.NewInventory()
	require.NoError(t, inv.AddFile(&snapshot.FileEntry{
		Domain: snapshot.DomainCommitment, FromStep: 0, ToStep: 256,
		Name: "v3.0-commitment.0-256.kv", Local: false,
	}))
	require.NoError(t, inv.AddFile(&snapshot.FileEntry{
		Domain: snapshot.DomainCommitment, FromStep: 399, ToStep: 400,
		Name: "v3.0-commitment.399-400.kv", Local: true,
	}))

	got := supplyForTxNumRange(inv, snapshot.DomainCommitment,
		399*testStepSize, 400*testStepSize, testStepSize)
	require.Equal(t, stepSupplyOwnProduction, got)
}

// The measured frontier shape: a locally-built v4 file stops 31,012 txNums
// short of the step-400 boundary, so the step's tail is in no file. A v4 entry
// carries zero FromStep/ToStep, so a predicate reading Range() would see
// [0, 0) and miss it entirely.
func TestSupplyForTxNumRange_AV4FileEndingInsideTheStepIsOwnProduction(t *testing.T) {
	inv := snapshot.NewInventory()
	require.NoError(t, inv.AddFile(&snapshot.FileEntry{
		Domain: snapshot.DomainCommitment, FromStep: 0, ToStep: 256,
		Name: "v3.0-commitment.0-256.kv", Local: false,
	}))
	require.NoError(t, inv.AddFile(&snapshot.FileEntry{
		Domain: snapshot.DomainCommitment, FromTxNum: 155859375, ToTxNum: 156218988,
		Name: "v4.0-commitment.155859375-156218988.kv", Local: true,
	}))

	got := supplyForTxNumRange(inv, snapshot.DomainCommitment,
		399*testStepSize, 400*testStepSize, testStepSize)
	require.Equal(t, stepSupplyOwnProduction, got)
}

// The same trap on the supply side: a remote v4 entry offering the range must
// count as offered, which only holds if its coverage is read off TxNumRange.
func TestSupplyForTxNumRange_ARemoteV4EntryIsReadByTxNumNotStep(t *testing.T) {
	inv := snapshot.NewInventory()
	require.NoError(t, inv.AddFile(&snapshot.FileEntry{
		Domain: snapshot.DomainCommitment, FromTxNum: 155859375, ToTxNum: 156218988,
		Name: "v4.0-commitment.155859375-156218988.kv", Local: false,
	}))

	got := supplyForTxNumRange(inv, snapshot.DomainCommitment,
		399*testStepSize, 400*testStepSize, testStepSize)
	require.Equal(t, stepSupplyOffered, got)
}

// A remote entry for a different domain proves a catalogue was read, but says
// nothing about this domain's range.
func TestSupplyForTxNumRange_ARemoteEntryInAnotherDomainStillProvesTheRead(t *testing.T) {
	inv := snapshot.NewInventory()
	require.NoError(t, inv.AddFile(&snapshot.FileEntry{
		Domain: snapshot.DomainAccounts, FromStep: 0, ToStep: 256,
		Name: "v2.0-accounts.0-256.kv", Local: false,
	}))
	require.NoError(t, inv.AddFile(&snapshot.FileEntry{
		Domain: snapshot.DomainCommitment, FromStep: 399, ToStep: 400,
		Name: "v3.0-commitment.399-400.kv", Local: true,
	}))

	got := supplyForTxNumRange(inv, snapshot.DomainCommitment,
		399*testStepSize, 400*testStepSize, testStepSize)
	require.Equal(t, stepSupplyOwnProduction, got)
}

// The file's own bytes may be perfectly good — what is missing is coverage of
// the range next to it — so an unreadable step must keep pausing whatever the
// supply answer. Returning a real error here would tick the per-file failure
// counter and quarantine a good file.
func TestAbsentDataPause_OwnProductionStillPauses(t *testing.T) {
	err := absentDataPause(399, 400, errors.New("lookup fell back"), stepSupplyOwnProduction)
	require.ErrorIs(t, err, validation.ErrPause)
}

func TestAbsentDataPause_OwnProductionNamesTheAbsentSupplier(t *testing.T) {
	err := absentDataPause(399, 400, errors.New("lookup fell back"), stepSupplyOwnProduction)
	require.Contains(t, err.Error(), "own-production")
	require.Contains(t, err.Error(), "no supplier offers this range")
}

func TestAbsentDataPause_OfferedDoesNotClaimNothingIsComing(t *testing.T) {
	err := absentDataPause(399, 400, errors.New("lookup fell back"), stepSupplyOffered)
	require.ErrorIs(t, err, validation.ErrPause)
	require.NotContains(t, err.Error(), "no supplier offers this range")
}

func TestAbsentDataPause_UnknownDoesNotClaimNothingIsComing(t *testing.T) {
	err := absentDataPause(399, 400, errors.New("lookup fell back"), stepSupplyUnknown)
	require.ErrorIs(t, err, validation.ErrPause)
	require.NotContains(t, err.Error(), "no supplier offers this range")
}

func TestAbsentDataPause_KeepsTheUnderlyingCause(t *testing.T) {
	cause := errors.New("lookup fell back to [0, 1) below step start 399")
	for _, supply := range []stepSupply{stepSupplyUnknown, stepSupplyOffered, stepSupplyOwnProduction} {
		err := absentDataPause(399, 400, cause, supply)
		require.ErrorIs(t, err, cause, "supply=%s must not swallow the cause", supply)
	}
}
