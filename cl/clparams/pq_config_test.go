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

package clparams

import (
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/erigontech/erigon/cl/utils"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
)

func TestIzarVersionFollowsHeze(t *testing.T) {
	require.True(t, IzarVersion.After(HezeVersion))
	require.Equal(t, HighestStateVersion, IzarVersion)
	require.Equal(t, "izar", IzarVersion.String())
	v, err := StringToClVersion("izar")
	require.NoError(t, err)
	require.Equal(t, IzarVersion, v)
}

func TestCustomConfigLoadsPQDevnetConfig(t *testing.T) {
	cfg, _, err := CustomConfig(filepath.Join("testdata", "pq_devnet_config.yaml"))
	require.NoError(t, err)

	require.Equal(t, ConfigForkVersion(0xe0770090), cfg.IzarForkVersion)
	require.Equal(t, uint64(0), cfg.IzarForkEpoch)
	require.Equal(t, uint64(16384), cfg.UnregisteredValidatorWithdrawabilityDelay)
	require.Equal(t, uint64(4096), cfg.MinTransactionGas)
	require.Equal(t, uint64(708091750), cfg.DepositChainID)
	require.Equal(t, uint64(65536), cfg.MinGenesisActiveValidatorCount)

	require.Equal(t, IzarVersion, cfg.GetCurrentStateVersion(0))
	require.Equal(t, uint32(0xe0770090), cfg.GetForkVersionByVersion(IzarVersion))
	require.Equal(t, uint64(0), cfg.GetForkEpochByVersion(IzarVersion))
	require.Equal(t, VersionScheduleEntry{0, IzarVersion}, cfg.ForkVersionSchedule[utils.Uint32ToBytes4(0xe0770090)])
}

func TestPQForkScheduleSharedVersion(t *testing.T) {
	cfg := MainnetBeaconConfig
	cfg.GloasForkEpoch = cfg.FuluForkEpoch + 1
	cfg.HezeForkEpoch = cfg.GloasForkEpoch + 1
	cfg.FarFutureEpoch = cfg.HezeForkEpoch
	cfg.IzarForkVersion = cfg.HezeForkVersion
	cfg.BlobSchedule = nil
	key := utils.Uint32ToBytes4(uint32(cfg.HezeForkVersion))

	t.Run("unscheduled PQ", func(t *testing.T) {
		cfg.InitializeForkSchedule()
		require.Equal(t, VersionScheduleEntry{cfg.HezeForkEpoch, HezeVersion}, cfg.ForkVersionSchedule[key])
	})
	t.Run("simultaneous PQ", func(t *testing.T) {
		cfg.IzarForkEpoch = cfg.HezeForkEpoch
		cfg.InitializeForkSchedule()
		require.Equal(t, VersionScheduleEntry{cfg.IzarForkEpoch, IzarVersion}, cfg.ForkVersionSchedule[key])
	})
}

func TestCurrentStateVersionStopsAtUnscheduledFork(t *testing.T) {
	cfg := MainnetBeaconConfig
	require.Equal(t, FuluVersion, cfg.GetCurrentStateVersion(math.MaxUint64))

	gap, err := loadConfigString(t, "GLOAS_FORK_EPOCH: 5\n")
	require.NoError(t, err)
	require.Equal(t, uint64(math.MaxUint64), gap.AltairForkEpoch)
	require.Equal(t, uint64(5), gap.GloasForkEpoch)
	require.Equal(t, Phase0Version, gap.GetCurrentStateVersion(5))
	require.Equal(t, Phase0Version, gap.GetCurrentStateVersion(math.MaxUint64-1))
	require.Equal(t, Phase0Version, gap.GetCurrentStateVersion(math.MaxUint64))
}

func TestPQPresetDefaults(t *testing.T) {
	cfg := MainnetBeaconConfig
	require.Equal(t, uint64(math.MaxUint64), cfg.IzarForkEpoch)
	require.Equal(t, []uint64{15, 26, 15}, cfg.ParticipationWeightsForVersion(IzarVersion))
	require.Equal(t, []uint64{14, 26, 14}, cfg.ParticipationWeightsForVersion(HezeVersion))
	require.Equal(t, cfg.WeightDenominator, uint64(15+26+15)+cfg.ProposerWeight)
	require.Equal(t, uint64(512), cfg.PtcSizeForVersion(HezeVersion))
	require.Equal(t, uint64(32), cfg.PtcSizeForVersion(IzarVersion))
	require.Equal(t, uint64(7168), cfg.CoreSize)
	require.Equal(t, uint64(1024), cfg.OrbitSize)
	require.Equal(t, uint64(1), cfg.SubnetsPerNodeIzar)
	require.Equal(t, uint64(2), cfg.SubnetsPerNodeForVersion(HezeVersion))
	require.Equal(t, uint64(1), cfg.SubnetsPerNodeForVersion(IzarVersion))
	require.Equal(t, [4]byte{0x12, 0x00, 0x00, 0x00}, [4]byte(cfg.DomainOrbit))

	ApplyMinimalPreset(&cfg)
	require.Equal(t, uint64(16), cfg.PtcSizeForVersion(HezeVersion))
	require.Equal(t, uint64(8), cfg.PtcSizeForVersion(IzarVersion))
	require.Equal(t, uint64(7168), cfg.CoreSize)
	require.Equal(t, uint64(1024), cfg.OrbitSize)
	require.Equal(t, uint64(1), cfg.SubnetsPerNodeIzar)
	require.Equal(t, uint64(2), cfg.SubnetsPerNodeForVersion(HezeVersion))
	require.Equal(t, uint64(1), cfg.SubnetsPerNodeForVersion(IzarVersion))

	for netID, netCfg := range NetworkConfigs {
		require.Equal(t, uint64(1), netCfg.AttestationSubnetCountIzar, "network %v", netID)
		require.Equal(t, netCfg.AttestationSubnetCount, netCfg.AttestationSubnetCountForVersion(HezeVersion), "network %v", netID)
		require.Equal(t, uint64(1), netCfg.AttestationSubnetCountForVersion(IzarVersion), "network %v", netID)
	}
}

func TestBeaconConfigJSONNamesMatchYAML(t *testing.T) {
	for field := range reflect.TypeFor[BeaconChainConfig]().Fields() {
		yamlName, _, _ := strings.Cut(field.Tag.Get("yaml"), ",")
		if yamlName == "" || yamlName == "-" {
			continue
		}
		jsonName, _, _ := strings.Cut(field.Tag.Get("json"), ",")
		require.Equal(t, yamlName, jsonName, field.Name)
	}
}

func TestIzarPresetFiles(t *testing.T) {
	for _, preset := range []string{"mainnet", "minimal"} {
		t.Run(preset, func(t *testing.T) {
			cfg, err := loadConfigString(t, "PRESET_BASE: "+preset+"\n")
			require.NoError(t, err)
			file, err := os.Open(filepath.Join("testdata", "presets", preset, "izar.yaml"))
			require.NoError(t, err)
			defer file.Close()

			want := cfg
			decoder := yaml.NewDecoder(file)
			decoder.KnownFields(true)
			require.NoError(t, decoder.Decode(&want))
			require.Equal(t, want, cfg)
		})
	}
}

func TestCustomConfigIzarSubnetCounts(t *testing.T) {
	cfg, netCfg, err := CustomConfig(filepath.Join("testdata", "pq_devnet_config.yaml"))
	require.NoError(t, err)
	require.Equal(t, uint64(1), cfg.SubnetsPerNodeIzar)
	require.Equal(t, uint64(1), netCfg.AttestationSubnetCountIzar)

	configPath := filepath.Join(t.TempDir(), "config.yaml")
	require.NoError(t, os.WriteFile(configPath, []byte(allForksBeforeIzarAtGenesis+"IZAR_FORK_EPOCH: 0\nATTESTATION_SUBNET_COUNT_IZAR: 1\nSUBNETS_PER_NODE_IZAR: 1\n"), 0o644))
	cfg, netCfg, err = CustomConfig(configPath)
	require.NoError(t, err)
	require.Equal(t, uint64(1), cfg.SubnetsPerNodeIzar)
	require.Equal(t, uint64(1), netCfg.AttestationSubnetCountIzar)
	require.Equal(t, uint64(64), netCfg.AttestationSubnetCountForVersion(HezeVersion))
	require.Equal(t, uint64(1), netCfg.AttestationSubnetCountForVersion(IzarVersion))
}

func TestCustomConfigIzarCommitteeSize(t *testing.T) {
	cfg, err := loadConfigString(t, allForksBeforeIzarAtGenesis+"IZAR_FORK_EPOCH: 0\nPTC_SIZE: 128\nPTC_SIZE_IZAR: 16\n")
	require.NoError(t, err)
	require.Equal(t, uint64(128), cfg.PtcSizeForVersion(GloasVersion))
	require.Equal(t, uint64(16), cfg.PtcSizeForVersion(IzarVersion))
}

func TestCustomConfigAttestingSetLimit(t *testing.T) {
	const izarAtGenesis = allForksBeforeIzarAtGenesis + "IZAR_FORK_EPOCH: 0\n"
	for _, test := range []struct{ name, config, wantErr string }{
		{name: "sum at the limit", config: izarAtGenesis + "CORE_SIZE: 15360\n"},
		{name: "sum above the limit", config: izarAtGenesis + "CORE_SIZE: 15361\n", wantErr: "CORE_SIZE 15361 plus ORBIT_SIZE 1024 exceeds ATTESTING_SET_LIMIT 16384"},
		{name: "core above the limit", config: izarAtGenesis + "CORE_SIZE: 16385\n", wantErr: "CORE_SIZE 16385 plus ORBIT_SIZE 1024 exceeds ATTESTING_SET_LIMIT 16384"},
		{name: "orbit above the limit", config: izarAtGenesis + "ORBIT_SIZE: 16385\n", wantErr: "CORE_SIZE 7168 plus ORBIT_SIZE 16385 exceeds ATTESTING_SET_LIMIT 16384"},
		{name: "sum wraps uint64", config: izarAtGenesis + "CORE_SIZE: 2\nORBIT_SIZE: 18446744073709551615\n", wantErr: "CORE_SIZE 2 plus ORBIT_SIZE 18446744073709551615 exceeds ATTESTING_SET_LIMIT 16384"},
		{name: "another limit", config: izarAtGenesis + "ATTESTING_SET_LIMIT: 8192\n", wantErr: "ATTESTING_SET_LIMIT is 8192, only 16384 is supported"},
		{name: "no epochs", config: izarAtGenesis + "ATTESTING_SET_EPOCHS: 0\n", wantErr: "ATTESTING_SET_EPOCHS is 0, only 3 is supported"},
		{name: "minimal defaults", config: "PRESET_BASE: minimal\n" + izarAtGenesis},
		{name: "izar unscheduled", config: allForksBeforeIzarAtGenesis + "ATTESTING_SET_EPOCHS: 18446744073709551615\n", wantErr: "ATTESTING_SET_EPOCHS is 18446744073709551615, only 3 is supported"},
		{name: "izar unscheduled, core above the limit", config: allForksBeforeIzarAtGenesis + "CORE_SIZE: 16385\n", wantErr: "CORE_SIZE 16385 plus ORBIT_SIZE 1024 exceeds ATTESTING_SET_LIMIT 16384"},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := loadConfigString(t, test.config)
			if test.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.EqualError(t, err, test.wantErr)
		})
	}
}

const allForksBeforeIzarAtGenesis = `
ALTAIR_FORK_EPOCH: 0
BELLATRIX_FORK_EPOCH: 0
CAPELLA_FORK_EPOCH: 0
DENEB_FORK_EPOCH: 0
ELECTRA_FORK_EPOCH: 0
FULU_FORK_EPOCH: 0
GLOAS_FORK_EPOCH: 0
HEZE_FORK_EPOCH: 0
`

func loadConfigString(t *testing.T, content string) (BeaconChainConfig, error) {
	t.Helper()
	configPath := filepath.Join(t.TempDir(), "config.yaml")
	require.NoError(t, os.WriteFile(configPath, []byte(content), 0o644))
	cfg, _, err := CustomConfig(configPath)
	return cfg, err
}

func TestCustomConfigPQRequiresHeze(t *testing.T) {
	throughGloas := strings.TrimSuffix(allForksBeforeIzarAtGenesis, "HEZE_FORK_EPOCH: 0\n")
	_, err := loadConfigString(t, throughGloas+"IZAR_FORK_EPOCH: 5\n")
	require.ErrorContains(t, err, "IZAR_FORK_EPOCH requires HEZE_FORK_EPOCH")
	_, err = loadConfigString(t, strings.TrimSuffix(throughGloas, "GLOAS_FORK_EPOCH: 0\n")+"IZAR_FORK_EPOCH: 5\n")
	require.ErrorContains(t, err, "IZAR_FORK_EPOCH requires GLOAS_FORK_EPOCH")
}

func TestCustomConfigOmittedIzarEpochIsUnscheduled(t *testing.T) {
	mainnet := BeaconConfigs[chainspec.MainnetChainID]
	t.Cleanup(func() { BeaconConfigs[chainspec.MainnetChainID] = mainnet })
	scheduled := mainnet
	scheduled.IzarForkEpoch = 10
	BeaconConfigs[chainspec.MainnetChainID] = scheduled

	cfg, err := loadConfigString(t, allForksBeforeIzarAtGenesis)
	require.NoError(t, err)
	require.Equal(t, uint64(math.MaxUint64), cfg.IzarForkEpoch)
	require.Equal(t, HezeVersion, cfg.GetCurrentStateVersion(math.MaxUint64-1))
}

func TestCustomConfigZeroEpochLength(t *testing.T) {
	_, err := loadConfigString(t, allForksBeforeIzarAtGenesis+"IZAR_FORK_EPOCH: 0\nSLOTS_PER_EPOCH: 0\n")
	require.ErrorContains(t, err, "SLOTS_PER_EPOCH")
}
