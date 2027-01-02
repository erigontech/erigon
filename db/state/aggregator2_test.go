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

package state

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/execution/commitment"
)

// A background build and merge can overlap; editing must stay disabled until
// every lock is released, or Preset* could mutate worker config mid-merge.
func TestWorkersCfgEditingLockIsReentrant(t *testing.T) {
	t.Parallel()
	w := &workersCfg{merge: 1, collateAndBuild: 1}

	editable := func() bool {
		ran := false
		w.trySet(func() { ran = true })
		return ran
	}

	require.True(t, editable(), "editing enabled initially")

	w.lockEditing()
	require.False(t, editable(), "disabled while one op holds the lock")

	w.lockEditing()
	w.unlockEditing()
	require.False(t, editable(), "still disabled while a second op holds it")

	w.unlockEditing()
	require.True(t, editable(), "re-enabled after the last lock is released")

	w.unlockEditing()
	require.True(t, editable(), "extra unlock must not underflow and disable editing")
}

func TestWorkersCfgAppliesRequestDeferredWhilePinned(t *testing.T) {
	t.Parallel()
	w := &workersCfg{merge: 1, collateAndBuild: 1}
	compress := 0

	w.lockEditing()
	w.setMerge(2)
	w.setCollateAndBuild(4)
	w.trySet(func() { compress = 8 })
	require.Equal(t, 1, w.getMerge(), "must not change under a running build or merge")
	require.Equal(t, 1, w.getCollateAndBuild())
	require.Zero(t, compress)

	w.unlockEditing()
	require.Equal(t, 2, w.getMerge(), "held request applies on release")
	require.Equal(t, 4, w.getCollateAndBuild())
	require.Equal(t, 8, compress, "every queued request runs, not just the last")
}

func TestWorkersCfgHoldsRequestUntilLastPinReleases(t *testing.T) {
	t.Parallel()
	w := &workersCfg{merge: 1, collateAndBuild: 1}

	w.lockEditing()
	w.lockEditing()
	w.setMerge(2)
	w.setCollateAndBuild(4)

	w.unlockEditing()
	require.Equal(t, 1, w.getCollateAndBuild(), "one of two overlapping pins released is still pinned")

	w.unlockEditing()
	require.Equal(t, 4, w.getCollateAndBuild())
}

func TestWorkersCfgKeepsOnlyTheNewestRequest(t *testing.T) {
	t.Parallel()
	w := &workersCfg{merge: 1, collateAndBuild: 1}

	w.lockEditing()
	w.setMerge(2)
	w.setCollateAndBuild(4)
	w.setMerge(3)
	w.setCollateAndBuild(6)
	w.unlockEditing()
	require.Equal(t, 3, w.getMerge())
	require.Equal(t, 6, w.getCollateAndBuild())

	// A pin/release cycle with no request in between must not resurrect a stale value.
	w.lockEditing()
	w.unlockEditing()
	require.Equal(t, 6, w.getCollateAndBuild())
}

func TestCheckSnapshotsCompatibilityV3RecordsRejectsLegacyCommitment(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(true))

	dirs := datadir.New(t.TempDir())
	require.NoError(t, os.WriteFile(filepath.Join(dirs.SnapDomain, "v2.0-commitment.0-1.kv"), nil, 0o644))

	require.ErrorContains(t, CheckSnapshotsCompatibility(dirs), "convert the datadir with `integration commitment convert --v3`, or roll back an interrupted conversion with `integration commitment convert --restore`; to build v3 commitment from state instead, remove the commitment files with `erigon seg rm-state --domain=commitment`, then run `integration commitment rebuild --yes` with ERIGON_COMMITMENT_V3=true, adding `--no-history` if the history of accounts, storage, code or commitment was pruned")
}

func TestCheckSnapshotsCompatibilityV3RecordsIgnoresConvertBackups(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(true))

	dirs := datadir.New(t.TempDir())
	backup := filepath.Join(dirs.Snap, "backup", "domains")
	require.NoError(t, os.MkdirAll(backup, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dirs.SnapDomain, "v3.0-commitment.0-1.kv"), nil, 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(backup, "v2.0-commitment.0-1.kv"), nil, 0o644))

	require.NoError(t, CheckSnapshotsCompatibility(dirs))
}

func TestCheckMixedCommitmentFilesRejectsMixedMajors(t *testing.T) {
	for _, test := range []struct {
		name   string
		legacy string
		v3     string
		advice string
	}{
		{name: "domain data", legacy: "v2.0-commitment.0-1.kv", v3: "v3.0-commitment.1-2.kv", advice: "`integration commitment convert --restore`"},
		{name: "history data", legacy: "v2.0-commitment.0-1.v", v3: "v3.0-commitment.1-2.v", advice: "`integration commitment convert --restore`"},
		{name: "legacy domain, v3 history", legacy: "v2.0-commitment.0-1.kv", v3: "v3.0-commitment.1-2.v", advice: "finish the conversion with `integration commitment convert --v3 --no-history`"},
		{name: "v3 domain, legacy history", legacy: "v2.0-commitment.0-1.v", v3: "v3.0-commitment.1-2.kv", advice: "`integration commitment convert --restore`"},
	} {
		t.Run(test.name, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			legacyDir, v3Dir := dirs.SnapDomain, dirs.SnapDomain
			if filepath.Ext(test.legacy) == ".v" {
				legacyDir = dirs.SnapHistory
			}
			if filepath.Ext(test.v3) == ".v" {
				v3Dir = dirs.SnapHistory
			}
			require.NoError(t, os.WriteFile(filepath.Join(legacyDir, test.legacy), nil, 0o644))
			require.NoError(t, os.WriteFile(filepath.Join(v3Dir, test.v3), nil, 0o644))
			require.ErrorContains(t, CheckMixedCommitmentFiles(dirs), "mixed major versions")
			err := CheckSnapshotsCompatibility(dirs)
			require.ErrorContains(t, err, test.advice)
			require.ErrorContains(t, err, "or run `erigon seg reset` and restart erigon")
			require.NotContains(t, err.Error(), "`integration commitment convert --v3`")
		})
	}
}

func TestCheckSnapshotsCompatibilityV3RecordsRequiresFlag(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))

	dirs := datadir.New(t.TempDir())
	require.NoError(t, os.WriteFile(filepath.Join(dirs.SnapDomain, "v3.0-commitment.0-1.kv"), nil, 0o644))

	require.ErrorContains(t, CheckSnapshotsCompatibility(dirs), "run erigon with --experimental.commitment-v3 (other tools: ERIGON_COMMITMENT_V3=true), or roll back an interrupted conversion with `integration commitment convert --restore`")
}

func TestOpenFolderReportsLateCommitmentFiles(t *testing.T) {
	for _, tc := range []struct {
		name string
		v3   bool
		hint string
	}{
		{"v2.0-commitment.0-1.kv", true, "--experimental.commitment-v3=false"},
		{"v2.0-commitment.0-1.v", true, "--experimental.commitment-v3=false"},
		{"v3.0-commitment.0-1.kv", false, "requires commitment v3"},
		{"v3.0-commitment.0-1.v", false, "requires commitment v3"},
		{"v4.0-commitment.0-1.kv", true, "upgrade Erigon"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Cleanup(statecfg.SetCommitmentV3(tc.v3))
			dirs := datadir.New(t.TempDir())
			agg, err := NewTest(dirs).SanityOldNaming().Open(t.Context())
			require.NoError(t, err)
			defer agg.Close()
			folder := dirs.SnapDomain
			if filepath.Ext(tc.name) == ".v" {
				folder = dirs.SnapHistory
			}
			require.NoError(t, os.WriteFile(filepath.Join(folder, tc.name), nil, 0o644))
			err = agg.OpenFolder(nil)
			require.ErrorIs(t, err, version.ErrVersionIsNotSupported)
			require.ErrorContains(t, err, tc.name)
			require.ErrorContains(t, err, tc.hint)
		})
	}
}

func TestReloadFilesDropsClosedFilesOnVersionError(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db, agg := testAggregatorWithStateFilesOnly(t)
	require.NotEmpty(t, agg.Files())
	path := filepath.Join(agg.Dirs().SnapDomain, "v9.0-commitment.0-1.kv")
	require.NoError(t, os.WriteFile(path, nil, 0o644))
	err := agg.ReloadFiles()
	require.ErrorIs(t, err, version.ErrVersionIsNotSupported)
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		at := agg.BeginFilesRo()
		defer at.Close()
		_, _, _, err := at.GetLatest(kv.AccountsDomain, make([]byte, 20), tx, kv.GetLatestOptions{})
		require.Empty(t, at.Files(kv.AccountsDomain))
		return err
	}))
	require.NoError(t, dir.RemoveFile(path))
	require.NoError(t, agg.ReloadFiles())
	require.NotEmpty(t, agg.Files())
}

func TestOpenRefusesMixedCommitmentVersions(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	require.NoError(t, os.WriteFile(filepath.Join(dirs.SnapDomain, "v2.0-commitment.0-1.kv"), nil, 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(dirs.SnapDomain, "v3.0-commitment.1-2.kv"), nil, 0o644))

	agg, err := NewTest(dirs).SanityOldNaming().Open(t.Context())
	if err == nil {
		agg.Close()
	}
	require.ErrorContains(t, err, "mixed major versions")
}

func TestOpenRefusesPendingExecReset(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	require.NoError(t, markExecResetPending(dirs))

	agg, err := NewTest(dirs).SanityOldNaming().Open(t.Context())
	if err == nil {
		agg.Close()
	}
	require.ErrorContains(t, err, "stage_exec --reset")

	require.NoError(t, CompleteExecReset(dirs, log.New()))
	agg, err = NewTest(dirs).SanityOldNaming().Open(t.Context())
	require.NoError(t, err)
	agg.Close()
	require.NoDirExists(t, filepath.Join(dirs.Snap, "backup"))
}

func TestCheckExecResetDoneRecognizesLegacyMarker(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	backupRoot := filepath.Join(dirs.Snap, "backup")
	require.NoError(t, os.MkdirAll(backupRoot, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(backupRoot, ".restore_v3_reset_pending"), nil, 0o644))

	require.ErrorContains(t, CheckExecResetDone(dirs), "stage_exec --reset")
	require.NoError(t, CompleteExecReset(dirs, log.New()))
	require.NoError(t, CheckExecResetDone(dirs))
	require.NoDirExists(t, backupRoot)
}

func TestCheckChaindataTrieRefusesOlderSchema(t *testing.T) {
	db := mdbx.New(dbcfg.ChainDB, log.New()).Path(t.TempDir()).WithTableCfg(mdbxtest.LegacyDomainVals).MustOpen()
	t.Cleanup(db.Close)
	require.ErrorContains(t, CheckChaindataTrie(t.Context(), db, datadir.New(t.TempDir())), "start Erigon once to upgrade it")
}

func TestCheckChaindataTrie(t *testing.T) {
	const (
		selectLegacy = "select the legacy commitment trie with --experimental.commitment-v3=false (erigon seg and the other tools: ERIGON_COMMITMENT_V3=false, or COMMITMENT_V3=false where it is set)"
		selectV3     = "select the commitment v3 trie with --experimental.commitment-v3 (erigon seg and the other tools: ERIGON_COMMITMENT_V3=true, or COMMITMENT_V3=true where it is set)"
		convert      = ", or convert the files with `integration commitment convert --v3` and run `integration stage_exec --reset`"
	)
	for _, tc := range []struct {
		name      string
		v3        bool
		keys      [][]byte
		file      string
		resetMark bool
		wantErr   string
	}{
		{name: "empty under v3", v3: true},
		{name: "empty under legacy"},
		{name: "v3 state under v3", v3: true, keys: [][]byte{commitment.KeyCommitmentV3State}},
		{name: "legacy state under legacy", keys: [][]byte{commitment.KeyCommitmentState}},
		{
			name: "legacy state under v3", v3: true, keys: [][]byte{commitment.KeyCommitmentState},
			wantErr: "chaindata {db} holds legacy commitment state, but the commitment v3 trie is selected: to run with the commitment v3 trie, either run `integration stage_exec --reset` or remove chaindata (`rm -rf '{db}'`); or " + selectLegacy,
		},
		{
			name: "v3 state under legacy", keys: [][]byte{commitment.KeyCommitmentV3State},
			wantErr: "chaindata {db} holds commitment v3 state, but the legacy commitment trie is selected: to run with the legacy commitment trie, either run `integration stage_exec --reset` or remove chaindata (`rm -rf '{db}'`); or " + selectV3,
		},
		{
			name: "both states under v3", v3: true, keys: [][]byte{commitment.KeyCommitmentState, commitment.KeyCommitmentV3State},
			wantErr: "chaindata {db} holds legacy commitment state, but the commitment v3 trie is selected: to run with the commitment v3 trie, either run `integration stage_exec --reset` or remove chaindata (`rm -rf '{db}'`)",
		},
		{
			name: "both states under legacy", keys: [][]byte{commitment.KeyCommitmentState, commitment.KeyCommitmentV3State},
			wantErr: "chaindata {db} holds commitment v3 state, but the legacy commitment trie is selected: to run with the legacy commitment trie, either run `integration stage_exec --reset` or remove chaindata (`rm -rf '{db}'`)",
		},
		{
			name: "legacy state under v3 with v3 files", v3: true, keys: [][]byte{commitment.KeyCommitmentState}, file: "v3.0-commitment.0-1.kv",
			wantErr: "chaindata {db} holds legacy commitment state, but the commitment v3 trie is selected: to run with the commitment v3 trie, either run `integration stage_exec --reset` or remove chaindata (`rm -rf '{db}'`)",
		},
		{
			name: "legacy state under v3 with legacy files", v3: true, keys: [][]byte{commitment.KeyCommitmentState}, file: "v2.0-commitment.0-1.kv",
			wantErr: "chaindata {db} and the commitment files hold legacy commitment state, but the commitment v3 trie is selected: " + selectLegacy + convert,
		},
		{
			name: "v3 state under legacy with v3 files", keys: [][]byte{commitment.KeyCommitmentV3State}, file: "v3.0-commitment.0-1.kv",
			wantErr: "chaindata {db} and the commitment files hold commitment v3 state, but the legacy commitment trie is selected: " + selectV3,
		},
		{
			name: "legacy state under v3 with pending reset", v3: true, keys: [][]byte{commitment.KeyCommitmentState}, resetMark: true,
			wantErr: "commitment files changed format and the execution state was not reset: run `integration stage_exec --reset` first",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Cleanup(statecfg.SetCommitmentV3(tc.v3))
			dirs := datadir.New(t.TempDir())
			if tc.file != "" {
				require.NoError(t, os.WriteFile(filepath.Join(dirs.SnapDomain, tc.file), nil, 0o644))
			}
			if tc.resetMark {
				require.NoError(t, os.MkdirAll(filepath.Join(dirs.Snap, "backup"), 0o755))
				require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, "backup", execResetPendingName), nil, 0o644))
			}
			dbPath := filepath.Join(t.TempDir(), "other-chaindata")
			db := mdbx.New(dbcfg.ChainDB, log.New()).Path(dbPath).MustOpen()
			t.Cleanup(db.Close)
			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				for _, key := range tc.keys {
					if err := tx.Put(kv.TblCommitmentVals, append([]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xfe}, key...), []byte{1}); err != nil {
						return err
					}
				}
				return nil
			}))

			err := CheckChaindataTrie(t.Context(), db, dirs)
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.EqualError(t, err, strings.ReplaceAll(tc.wantErr, "{db}", dbPath))
		})
	}
}

// childTrackingCtx records that a context derived from it was released.
type childTrackingCtx struct {
	context.Context
	done     chan struct{}
	released bool
}

func (c *childTrackingCtx) Done() <-chan struct{} { return c.done }

func (c *childTrackingCtx) AfterFunc(func()) func() bool {
	return func() bool {
		c.released = true
		return true
	}
}

func TestOpenErrorClosesHalfBuiltAggregator(t *testing.T) {
	t.Parallel()
	ctx := &childTrackingCtx{Context: context.Background(), done: make(chan struct{})}
	agg, err := New(datadir.New(t.TempDir())).Logger(log.New()).GenSaltIfNeed(true).StepSize(0).Open(ctx)
	require.ErrorContains(t, err, "stepSize is 0")
	require.Nil(t, agg)
	require.True(t, ctx.released)
}

func TestCloseHalfConfiguredAggregator(t *testing.T) {
	t.Parallel()
	dirs := datadir.New(t.TempDir())
	a, err := newAggregator(t.Context(), dirs, log.New())
	require.NoError(t, err)
	a.stepSize.Store(10)
	a.stepsInFrozenFile.Store(1)
	salt, err := getStateIndicesSalt(dirs, true, true, log.New())
	require.NoError(t, err)
	a.savedSalt = salt
	require.NoError(t, a.RegisterII(statecfg.Schema.TracesFromIdx, salt, dirs, log.New()))
	require.ErrorContains(t, a.ConfigureDomains(), "already registered")
	require.NotNil(t, a.d[kv.AccountsDomain])
	a.Close()
}
