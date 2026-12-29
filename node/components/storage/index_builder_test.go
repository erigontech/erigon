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
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/node/components/storage/validation"
)

// stubBlockRetire implements only the one method the index builder calls.
// The embedded nil interface makes any other call panic, which is the point:
// the test would rather fail loudly than silently exercise a different path.
type stubBlockRetire struct {
	dbservices.BlockRetire
	err error
}

func (s stubBlockRetire) BuildMissedIndicesIfNeed(_ context.Context, _ string, _ dbservices.DBEventNotifier) error {
	return s.err
}

// failingAggregator is stubAggregator with a BuildMissedAccessors that fails.
type failingAggregator struct {
	stubAggregator
	err error
}

func (f failingAggregator) BuildMissedAccessors(_ context.Context, _ kv.RoDB, _ int, _ ...kv.BuildAccessorsOption) error {
	return f.err
}

// The index salt lands as its own file during bootstrap, so a scan that runs
// before it arrives fails for a reason that resolves itself. Reported as a
// plain error it counts against the per-file quarantine, and a quarantined
// file never advances — that is what left the post-Indexed gate blocked with
// head at 0.
func TestProductionIndexBuilder_SaltNotYetPresentPauses(t *testing.T) {
	b := &productionIndexBuilder{
		blockRetire: stubBlockRetire{err: fmt.Errorf("build indices: %w", snaptype.ErrSaltNotFound)},
	}

	err := b.BuildMissedIndices(context.Background(), nil)
	require.ErrorIs(t, err, validation.ErrPause,
		"a scan that ran before the salt arrived must not count toward quarantine")
}

// The state salt is a second file with the same timing, and the E3 scan reaches
// it through OpenFolder. Same condition, same treatment.
func TestProductionIndexBuilder_StateSaltNotYetPresentPauses(t *testing.T) {
	b := &productionIndexBuilder{
		agg: failingAggregator{err: fmt.Errorf("open folder: %w", state.ErrStateSaltNotFound)},
	}

	err := b.BuildMissedIndices(context.Background(), nil)
	require.ErrorIs(t, err, validation.ErrPause)
}

// A bootstrap scan reaches the index builder long before the segments it would
// index have finished downloading. That failure resolves itself exactly as the
// salt's does, and counting it toward quarantine strands the file for good:
// a quarantined file never advances, so the post-Indexed gate never fires.
func TestProductionIndexBuilder_SegmentsNotYetDownloadedPauses(t *testing.T) {
	b := &productionIndexBuilder{
		blockRetire: stubBlockRetire{err: fmt.Errorf("%w: segments max=0, indices max=0, download ready=false",
			snapshotsync.ErrSegmentsNotReady)},
	}

	err := b.BuildMissedIndices(context.Background(), nil)
	require.ErrorIs(t, err, validation.ErrPause,
		"a scan that ran before the segments arrived must not count toward quarantine")
}

func TestProductionIndexBuilder_RealFailureIsNotAPause(t *testing.T) {
	wantErr := errors.New("corrupt segment")
	b := &productionIndexBuilder{blockRetire: stubBlockRetire{err: wantErr}}

	err := b.BuildMissedIndices(context.Background(), nil)
	require.ErrorIs(t, err, wantErr)
	require.NotErrorIs(t, err, validation.ErrPause)
}

// recordingAggregator notes whether the E3 accessor build was reached.
type recordingAggregator struct {
	stubAggregator
	called *bool
}

func (r recordingAggregator) BuildMissedAccessors(_ context.Context, _ kv.RoDB, _ int, _ ...kv.BuildAccessorsOption) error {
	*r.called = true
	return nil
}

// The two builders scan independently, so a broken block index must not keep
// state accessors from being built. A domain or index file whose accessor is
// missing is invisible, which truncates the visible frontier for every entity
// and stops execution — a cost unrelated to whichever E2 segment is at fault.
func TestProductionIndexBuilder_E2FailureStillBuildsE3(t *testing.T) {
	e2Err := errors.New("index panic: at=v1.1-004000-004020-transactions.seg")
	e3Called := false
	b := &productionIndexBuilder{
		blockRetire: stubBlockRetire{err: e2Err},
		agg:         recordingAggregator{called: &e3Called},
	}
	err := b.BuildMissedIndices(context.Background(), nil)
	require.True(t, e3Called, "E3 accessors must be built even when E2 fails")
	require.ErrorIs(t, err, e2Err, "the E2 failure must still be reported")
}

// Files present but unindexed are a property of the datadir's coverage, not of
// whichever file happened to trigger the sweep. Charged as a per-file failure
// it would quarantine good files on the fifth sweep, and a quarantined file
// stays skipped until a ChangeSet arrives for it. The build this sweep runs is
// what lifts it, so the pause is discharged by the retry it asks for.
func TestAsPause_UnreadableFilesDoNotBlameTheTriggeringFile(t *testing.T) {
	err := asPause(fmt.Errorf("can't build missed indices: %w", state.ErrFilesUnreadable))
	require.ErrorIs(t, err, validation.ErrPause)
	require.ErrorIs(t, err, state.ErrFilesUnreadable, "the cause must survive the pause wrap")
}

// A files-DB gap is the datadir fault no build repairs, so pausing on it asks
// for a retry that can never discharge it. The node stops instead, and the
// decision belongs to the one gate that halts.
func TestAsPause_AFilesDBGapIsNotAPause(t *testing.T) {
	err := asPause(fmt.Errorf("can't build missed indices: %w", state.ErrFilesDBGap))
	require.NotErrorIs(t, err, validation.ErrPause)
	require.ErrorIs(t, err, state.ErrFilesDBGap)
}

func TestAsPause_AnUnrelatedBuildFailureStillCountsAgainstTheFile(t *testing.T) {
	cause := errors.New("recsplit: corrupt index")
	err := asPause(cause)
	require.NotErrorIs(t, err, validation.ErrPause)
	require.ErrorIs(t, err, cause)
}
