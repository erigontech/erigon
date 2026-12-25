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

package caplin1

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/clparams/devgenesis"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/genesisdb"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/telemetry"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/datadir"
)

const (
	genesisStartDirEnv   = "CAPLIN_TEST_GENESIS_START_DIR"
	genesisStartSentinel = "genesis-start-stop"
)

func TestMain(m *testing.M) {
	dir := os.Getenv(genesisStartDirEnv)
	if dir == "" {
		os.Exit(m.Run())
	}
	err := RunCaplinService(context.Background(), nil, clparams.CaplinConfig{
		CustomConfigPath:       filepath.Join(dir, "config.yaml"),
		CustomGenesisStatePath: filepath.Join(dir, "genesis.ssz"),
		TelemetryEvents:        genesisStartSentinel,
	}, datadir.New(filepath.Join(dir, "datadir")), nil, nil, nil, nil)
	if err := os.WriteFile(filepath.Join(dir, "result"), []byte(fmt.Sprint(err)), 0o600); err != nil {
		panic(err)
	}
	os.Exit(0)
}

func startFromGenesis(t *testing.T, dir, config string, genesis []byte) string {
	t.Helper()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "config.yaml"), []byte(config), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "genesis.ssz"), genesis, 0o600))
	cmd := exec.CommandContext(t.Context(), os.Args[0])
	cmd.Env = append(os.Environ(), genesisStartDirEnv+"="+dir)
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, string(out))
	result, err := os.ReadFile(filepath.Join(dir, "result"))
	require.NoError(t, err)
	return string(result)
}

func stoppedAfterGenesisStorage(t *testing.T) string {
	t.Helper()
	_, err := telemetry.ParseFamilies(genesisStartSentinel)
	require.Error(t, err)
	return err.Error()
}

func genesisConfig(last clparams.StateVersion) string {
	config := "PRESET_BASE: minimal\n"
	for _, fork := range []string{"ALTAIR", "BELLATRIX", "CAPELLA", "DENEB", "ELECTRA", "FULU", "GLOAS", "HEZE", "IZAR"}[:last] {
		config += fork + "_FORK_EPOCH: 0\n"
	}
	return config
}

func loadGenesisConfig(t *testing.T, config string) clparams.BeaconChainConfig {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	require.NoError(t, os.WriteFile(path, []byte(config), 0o600))
	beaconConfig, _, err := clparams.CustomConfig(path)
	require.NoError(t, err)
	return beaconConfig
}

func devGenesis(t *testing.T, config, seed string) (clparams.BeaconChainConfig, []byte) {
	t.Helper()
	beaconConfig := loadGenesisConfig(t, config)
	fuluConfig := loadGenesisConfig(t, genesisConfig(clparams.FuluVersion))
	built, _, err := devgenesis.BuildGenesisState(seed, 64, &fuluConfig, 1, common.Hash{1})
	require.NoError(t, err)
	encoded, err := built.EncodeSSZ(nil)
	require.NoError(t, err)
	genesisState := state.New(&beaconConfig)
	require.NoError(t, genesisState.DecodeSSZ(encoded, int(clparams.FuluVersion)))
	target := beaconConfig.GetCurrentStateVersion(0)
	require.NoError(t, upgradeGenesisState(genesisState, clparams.FuluVersion, min(target, clparams.HezeVersion)))
	if target >= clparams.HezeVersion {
		registrations := genesisState.GetValidatorPQRegistrations()
		for i := range uint64(genesisState.ValidatorLength()) {
			registrations.Append(&solid.ValidatorPQRegistration{ValidatorIndex: i, TargetIndex: i, PQData: common.Bytes80{1, byte(i)}})
		}
		genesisState.SetValidatorPQRegistrations(registrations)
	}
	if target == clparams.IzarVersion {
		require.NoError(t, genesisState.UpgradeToIzar())
	}
	encoded, err = genesisState.EncodeSSZ(nil)
	require.NoError(t, err)
	return beaconConfig, encoded
}

func withForkVersion(genesis []byte, version common.Bytes4) []byte {
	changed := slices.Clone(genesis)
	copy(changed[forkCurrentVersionOffset:forkCurrentVersionOffset+4], version[:])
	return changed
}

func withLaterGenesisTime(genesis []byte) []byte {
	return append([]byte{2}, genesis[1:]...)
}

func storedGenesisPath(dir string) string {
	return filepath.Join(datadir.Open(filepath.Join(dir, "datadir")).CaplinGenesis, "genesis_state.ssz_snappy")
}

func storedGenesis(t *testing.T, dir string) []byte {
	t.Helper()
	compressed, err := os.ReadFile(storedGenesisPath(dir))
	require.NoError(t, err)
	encoded, err := utils.DecompressSnappy(compressed, false)
	require.NoError(t, err)
	return encoded
}

func datadirFiles(t *testing.T, dir string) []string {
	t.Helper()
	var files []string
	require.NoError(t, filepath.WalkDir(filepath.Join(dir, "datadir"), func(_ string, entry fs.DirEntry, err error) error {
		if err == nil && !entry.IsDir() {
			files = append(files, entry.Name())
		}
		return err
	}))
	return files
}

func TestIzarGenesisStartup(t *testing.T) {
	stopped := stoppedAfterGenesisStorage(t)
	config := genesisConfig(clparams.IzarVersion)
	beaconConfig, genesis := devGenesis(t, config, "a")

	t.Run("matching restart", func(t *testing.T) {
		dir := t.TempDir()
		for range 2 {
			require.Equal(t, stopped, startFromGenesis(t, dir, config, genesis))
			require.Equal(t, genesis, storedGenesis(t, dir))
		}
		supplied, err := loadGenesisStateFromSSZ(genesis, &beaconConfig)
		require.NoError(t, err)
		suppliedRoot, err := supplied.HashSSZ()
		require.NoError(t, err)
		stored, err := genesisdb.NewGenesisDB(&beaconConfig, filepath.Dir(storedGenesisPath(dir))).ReadGenesisState()
		require.NoError(t, err)
		require.Equal(t, supplied.Version(), stored.Version())
		storedRoot, err := stored.HashSSZ()
		require.NoError(t, err)
		require.Equal(t, suppliedRoot, storedRoot)
		withLaterBlobFork := config + "BLOB_SCHEDULE:\n  - EPOCH: 4\n    MAX_BLOBS_PER_BLOCK: 12\n"
		require.Equal(t, stopped, startFromGenesis(t, dir, withLaterBlobFork, genesis))
	})

	t.Run("fork version outside the config", func(t *testing.T) {
		dir := t.TempDir()
		got := startFromGenesis(t, dir, config, withForkVersion(genesis, common.Bytes4{0xde, 0xad, 0xbe, 0xef}))
		require.Contains(t, got, "0xdeadbeef")
		require.Contains(t, got, "use the genesis state of this network or correct the fork versions")
		require.Empty(t, datadirFiles(t, dir))
	})

	t.Run("fork version of another fork", func(t *testing.T) {
		for version := range clparams.IzarVersion {
			dir := t.TempDir()
			other := utils.Uint32ToBytes4(beaconConfig.GetForkVersionByVersion(version))
			got := startFromGenesis(t, dir, config, withForkVersion(genesis, other))
			require.Contains(t, got, "could not decode genesis state", version.String())
			require.Empty(t, datadirFiles(t, dir), version.String())
		}
	})

	t.Run("truncated state", func(t *testing.T) {
		dir := t.TempDir()
		require.Contains(t, startFromGenesis(t, dir, config, genesis[:len(genesis)-1]), "could not decode genesis state")
		require.Empty(t, datadirFiles(t, dir))
	})

	t.Run("other genesis in a used data directory", func(t *testing.T) {
		otherTime := withLaterGenesisTime(genesis)
		_, otherValidators := devGenesis(t, config, "b")
		require.Equal(t, genesis[8:40], otherTime[8:40], "genesis validators root")
		require.NotEqual(t, genesis[8:40], otherValidators[8:40], "genesis validators root")
		dir := t.TempDir()
		require.Equal(t, stopped, startFromGenesis(t, dir, config, genesis))
		for _, other := range [][]byte{otherTime, otherValidators} {
			got := startFromGenesis(t, dir, config, other)
			require.Contains(t, got, "differs from the one stored")
			require.Contains(t, got, "Erigon version")
			require.Contains(t, got, "new data directory")
			require.Contains(t, got, filepath.Dir(storedGenesisPath(dir)))
			require.Equal(t, genesis, storedGenesis(t, dir))
			require.Equal(t, []string{"genesis_state.ssz_snappy"}, datadirFiles(t, dir))
		}
	})

	t.Run("corrupt stored genesis", func(t *testing.T) {
		dir := t.TempDir()
		require.Equal(t, stopped, startFromGenesis(t, dir, config, genesis))
		corrupt := []byte{0xff, 0xff, 0xff}
		require.NoError(t, os.WriteFile(storedGenesisPath(dir), corrupt, 0o600))
		got := startFromGenesis(t, dir, config, genesis)
		kept, err := os.ReadFile(storedGenesisPath(dir))
		require.NoError(t, err)
		require.Equal(t, corrupt, kept)
		require.Contains(t, got, "snappy: corrupt input")
		require.Contains(t, got, "initialize the genesis state in "+filepath.Dir(storedGenesisPath(dir))+": ")
		require.Contains(t, got, "delete it and start again")
		require.Contains(t, got, "or use a new data directory")
		_, err = genesisdb.NewGenesisDB(&beaconConfig, filepath.Dir(storedGenesisPath(dir))).ReadGenesisState()
		require.ErrorContains(t, err, "delete it and start again")
	})

	t.Run("upgraded from heze", func(t *testing.T) {
		_, older := devGenesis(t, genesisConfig(clparams.HezeVersion), "a")
		otherOlder := withLaterGenesisTime(older)
		dir := t.TempDir()
		require.Equal(t, stopped, startFromGenesis(t, dir, config, older))
		require.Equal(t, genesis, storedGenesis(t, dir))
		require.Equal(t, stopped, startFromGenesis(t, dir, config, older))
		require.Contains(t, startFromGenesis(t, dir, config, otherOlder), "differs from the one stored")
		require.Equal(t, genesis, storedGenesis(t, dir))
	})

	for _, from := range []clparams.StateVersion{clparams.FuluVersion, clparams.GloasVersion} {
		t.Run("no PQ registrations in "+from.String(), func(t *testing.T) {
			_, older := devGenesis(t, genesisConfig(from), "a")
			dir := t.TempDir()
			require.Contains(t, startFromGenesis(t, dir, config, older), "could not upgrade genesis state")
			require.Empty(t, datadirFiles(t, dir))
		})
	}
}

func TestIzarGenesisStateNeedsIzarAtGenesis(t *testing.T) {
	_, genesis := devGenesis(t, genesisConfig(clparams.IzarVersion), "a")
	for name, config := range map[string]string{
		"izar unscheduled": genesisConfig(clparams.HezeVersion),
		"izar later":       genesisConfig(clparams.HezeVersion) + "IZAR_FORK_EPOCH: 2\n",
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			got := startFromGenesis(t, dir, config, genesis)
			require.Contains(t, got, "does not have izar at genesis")
			require.Contains(t, got, "use the genesis state of this network or correct the fork epochs")
			require.Empty(t, datadirFiles(t, dir))
		})
	}
}

func TestPreIzarGenesisStartupIsUnchanged(t *testing.T) {
	stopped := stoppedAfterGenesisStorage(t)
	for name, config := range map[string]string{
		"fulu":            genesisConfig(clparams.FuluVersion),
		"heze":            genesisConfig(clparams.HezeVersion),
		"izar after heze": genesisConfig(clparams.GloasVersion) + "HEZE_FORK_EPOCH: 1\nIZAR_FORK_EPOCH: 2\n",
	} {
		t.Run(name, func(t *testing.T) {
			_, genesis := devGenesis(t, config, "a")
			other := withLaterGenesisTime(genesis)
			dir := t.TempDir()
			require.Equal(t, stopped, startFromGenesis(t, dir, config, genesis))
			require.Equal(t, stopped, startFromGenesis(t, dir, config, other))
			require.Equal(t, genesis, storedGenesis(t, dir))

			corrupt := []byte{0xff, 0xff, 0xff}
			require.NoError(t, os.WriteFile(storedGenesisPath(dir), corrupt, 0o600))
			require.Equal(t, stopped, startFromGenesis(t, dir, config, genesis))
			kept, err := os.ReadFile(storedGenesisPath(dir))
			require.NoError(t, err)
			require.Equal(t, corrupt, kept)

			unknown := withForkVersion(genesis, common.Bytes4{0xde, 0xad, 0xbe, 0xef})
			fresh := t.TempDir()
			require.Equal(t, stopped, startFromGenesis(t, fresh, config, unknown))
			require.Equal(t, unknown, storedGenesis(t, fresh))
		})
	}
}
