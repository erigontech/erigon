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
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/c2h5oh/datasize"
	mdbx1 "github.com/erigontech/mdbx-go/mdbx"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/state/statecfg"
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

func TestCommitmentV3OfDatadirWithoutCommitmentTable(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	db := mdbx.New(dbcfg.ChainDB, log.Root()).Path(dirs.Chaindata).
		WithTableCfg(func(kv.TableCfg) kv.TableCfg { return kv.TableCfg{} }).MustOpen()
	db.Close()

	v3, found, err := CommitmentV3OfDatadir(t.Context(), dirs, log.Root(), nil)
	require.NoError(t, err)
	require.False(t, v3)
	require.False(t, found)
}

func TestCommitmentV3OfDatadirKeepsChaindataGeometry(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	db := mdbx.New(dbcfg.ChainDB, log.Root()).Path(dirs.Chaindata).MapSize(128 * datasize.MB).GrowthStep(2 * datasize.MB).
		WithTableCfg(func(kv.TableCfg) kv.TableCfg { return kv.ChaindataTablesCfg }).MustOpen()
	db.Close()
	geometry := func() mdbx1.EnvInfoGeo {
		env, err := mdbx1.NewEnv(mdbx1.Default)
		require.NoError(t, err)
		defer env.Close()
		require.NoError(t, env.SetOption(mdbx1.OptMaxDB, 200))
		require.NoError(t, env.Open(dirs.Chaindata, mdbx1.Readonly, 0o644))
		info, err := env.Info(nil)
		require.NoError(t, err)
		return info.Geo
	}
	before := geometry()

	_, found, err := CommitmentV3OfDatadir(t.Context(), dirs, log.Root(), nil)
	require.NoError(t, err)
	require.False(t, found)
	require.Equal(t, before, geometry(), "the commitment probe changed the chaindata geometry")
}

const uncleanChaindataEnv = "ERIGON_TEST_UNCLEAN_CHAINDATA"

func TestCommitmentV3OfDatadirAfterUncleanShutdown(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestCommitmentV3OfDatadirUncleanShutdownHelperProcess$")
	cmd.Env = append(os.Environ(), uncleanChaindataEnv+"="+dirs.Chaindata)
	output, err := cmd.CombinedOutput()
	require.NoError(t, err, string(output))

	v3, found, err := CommitmentV3OfDatadir(t.Context(), dirs, log.Root(), nil)
	require.NoError(t, err)
	require.True(t, found)
	require.True(t, v3)
}

func TestCommitmentV3OfDatadirUncleanShutdownHelperProcess(t *testing.T) {
	path := os.Getenv(uncleanChaindataEnv)
	if path == "" {
		return
	}
	db := mdbx.New(dbcfg.ChainDB, log.New()).Path(path).
		WithTableCfg(func(kv.TableCfg) kv.TableCfg { return kv.ChaindataTablesCfg }).
		SafeNoSync().PollerSyncPeriod(time.Hour).SyncBytes(10 * datasize.GB).SyncInCommitIfUnsyncedFor(time.Hour).
		MustOpen()
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return tx.Put(kv.TblCommitmentVals, commitment.KeyCommitmentV3State, []byte{0, 0, 0, 0, 0, 0, 0, 1, 1})
	}))
	os.Exit(0)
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
