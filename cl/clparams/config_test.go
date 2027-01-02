// Copyright 2022 The Erigon Authors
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
	"fmt"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/execution/chain/networkname"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
)

func testConfig(t *testing.T, n NetworkType) {
	network, beacon := GetConfigsByNetwork(n)

	require.Equal(t, *network, NetworkConfigs[n])
	require.Equal(t, *beacon, BeaconConfigs[n])
}

func TestGetConfigsByNetwork(t *testing.T) {
	testConfig(t, chainspec.MainnetChainID)
	testConfig(t, chainspec.SepoliaChainID)
	testConfig(t, chainspec.GnosisChainID)
	testConfig(t, chainspec.ChiadoChainID)
	testConfig(t, chainspec.HoodiChainID)
}

func TestChiadoDoesNotConfigureStaticPeers(t *testing.T) {
	network, _ := GetConfigsByNetwork(chainspec.ChiadoChainID)

	require.NotEmpty(t, network.BootNodes)
	require.Empty(t, network.StaticPeers)
}

func TestGetConfigsByNetworkNameResolvesBloatnet(t *testing.T) {
	network, beacon, id, err := GetConfigsByNetworkName(networkname.Bloatnet)
	require.NoError(t, err)

	require.Equal(t, NetworkType(chainspec.BloatnetNetworkID), id)
	bloatnetNetwork, bloatnetBeacon := GetConfigsByNetwork(chainspec.BloatnetNetworkID)
	require.Equal(t, bloatnetNetwork, network)
	require.Equal(t, bloatnetBeacon, beacon)
}

func TestGnosisNetworksUseConfiguredBlockRequestWindow(t *testing.T) {
	gnosis := BeaconConfigs[chainspec.GnosisChainID]
	chiado := BeaconConfigs[chainspec.ChiadoChainID]
	require.Equal(t, uint64(33_024), gnosis.MinEpochsForBlockRequests())
	require.Equal(t, uint64(33_024), chiado.MinEpochsForBlockRequests())
}

func TestGnosisNetworksUseConfiguredDataColumnRequestWindow(t *testing.T) {
	for _, id := range []NetworkType{chainspec.GnosisChainID, chainspec.ChiadoChainID} {
		cfg := BeaconConfigs[id]
		require.Equal(t, uint64(16_384), cfg.MinEpochsForDataColumnSidecarsRequests, cfg.ConfigName)
		currentSlot := (cfg.FuluForkEpoch + 20_000) * cfg.SlotsPerEpoch
		require.Equal(t, (cfg.FuluForkEpoch+20_000-16_384)*cfg.SlotsPerEpoch, cfg.DataColumnSidecarServeRangeStartSlot(currentSlot), cfg.ConfigName)
	}
}

func TestAttestationDueMs(t *testing.T) {
	for _, test := range []struct {
		name      string
		config    BeaconChainConfig
		preGloas  uint64
		postGloas uint64
	}{
		{name: "mainnet", config: MainnetBeaconConfig, preGloas: 4000, postGloas: 3000},
		{name: "6 second slots", config: BeaconChainConfig{SecondsPerSlot: 6, AttestationDueBps: AttestationDueBps, AttestationDueBpsGloas: AttestationDueBpsGloas}, preGloas: 2000, postGloas: 1500},
		{name: "gnosis", config: BeaconConfigs[chainspec.GnosisChainID], preGloas: 1667, postGloas: 1250},
	} {
		t.Run(test.name, func(t *testing.T) {
			require.Equal(t, test.preGloas, test.config.AttestationDueMs(false))
			require.Equal(t, test.postGloas, test.config.AttestationDueMs(true))
		})
	}
}

func TestCustomConfigReadsMaxPayloadSize(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "config.yaml")
	require.NoError(t, os.WriteFile(configPath, []byte("MAX_PAYLOAD_SIZE: 20971520\n"), 0o644))

	_, networkCfg, err := CustomConfig(configPath)
	require.NoError(t, err)
	require.Equal(t, uint64(20_971_520), networkCfg.GossipMaxSize)
}

func TestCustomConfigHasNoMainnetBootNodes(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "config.yaml")
	require.NoError(t, os.WriteFile(configPath, []byte("PRESET_BASE: mainnet\n"), 0o600))

	_, networkCfg, err := CustomConfig(configPath)
	require.NoError(t, err)
	require.Empty(t, networkCfg.BootNodes)

	CaplinConfig{BootstrapNodes: []string{"boot"}}.ApplyNetworkOverrides(&networkCfg)
	require.Equal(t, []string{"boot"}, networkCfg.BootNodes)

	mainnetCfg, _ := GetConfigsByNetwork(chainspec.MainnetChainID)
	require.Equal(t, MainnetBootstrapNodes, mainnetCfg.BootNodes)
}

func TestDevnetConfigUsesValidatedSettings(t *testing.T) {
	root := t.TempDir()
	cfg := CaplinConfig{
		CustomConfigPath:       filepath.Join(root, "config.yaml"),
		CustomGenesisStatePath: filepath.Join(root, "genesis.ssz"),
	}
	require.NoError(t, os.WriteFile(cfg.CustomConfigPath, []byte(`PRESET_BASE: minimal
MAX_PAYLOAD_SIZE: 20971520
BLOB_SCHEDULE: [{EPOCH: 4, MAX_BLOBS_PER_BLOCK: 9}]
GAS_LIMIT_SCHEDULE: [{EPOCH: 5, GAS_LIMIT: 200000000}]
`), 0o600))
	devnet, err := ReadDevnetConfig(cfg.CustomConfigPath, cfg.CustomGenesisStatePath)
	require.NoError(t, err)
	devnet.network.BootNodes = []string{"boot"}
	devnet.network.StaticPeers = []string{"static"}
	cfg.Devnet = devnet
	require.NoError(t, dir.RemoveFile(cfg.CustomConfigPath))

	beacon, network, err := cfg.LoadDevnetConfig()
	require.NoError(t, err)
	require.Equal(t, "minimal", beacon.PresetBase)
	require.Equal(t, uint64(20_971_520), network.GossipMaxSize)
	beacon.PQForkEpoch = 0
	beacon.ForkVersionSchedule[common.Bytes4{}] = VersionScheduleEntry{StateVersion: PQVersion}
	beacon.BlobSchedule[0].MaxBlobsPerBlock = 0
	beacon.GasLimitSchedule[0].GasLimit = 0
	network.GossipMaxSize = 0
	network.BootNodes[0] = ""
	network.StaticPeers[0] = ""

	beacon, network, err = cfg.LoadDevnetConfig()
	require.NoError(t, err)
	require.NoError(t, beacon.CheckForkSupport())
	require.Equal(t, uint64(20_971_520), network.GossipMaxSize)
	genesis, ok := beacon.ForkVersionSchedule[common.Bytes4{}]
	require.True(t, ok)
	assert.Equal(t, Phase0Version, genesis.StateVersion)
	assert.Equal(t, uint64(9), beacon.BlobSchedule[0].MaxBlobsPerBlock)
	assert.Equal(t, uint64(200_000_000), beacon.GasLimitSchedule[0].GasLimit)
	assert.Equal(t, []string{"boot"}, network.BootNodes)
	assert.Equal(t, []string{"static"}, network.StaticPeers)

	cfg.CustomConfigPath = "testdata/pq.yaml"
	_, _, err = cfg.LoadDevnetConfig()
	require.ErrorContains(t, err, "PQ_FORK_EPOCH is scheduled at 5")
}

func TestCustomConfigRejectsZeroSlotsPerEpoch(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	for _, preset := range []string{"mainnet", "minimal"} {
		t.Run(preset, func(t *testing.T) {
			require.NoError(t, os.WriteFile(path, []byte("PRESET_BASE: "+preset+"\nSLOTS_PER_EPOCH: 0\n"), 0o600))
			_, _, err := CustomConfig(path)
			require.ErrorContains(t, err, "SLOTS_PER_EPOCH must be positive")
		})
	}
}

func TestCustomConfigReadsSlotDuration(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	for _, test := range []struct {
		name, yaml string
		want       uint64
		wantErr    string
	}{
		{name: "mainnet default", yaml: "PRESET_BASE: mainnet\n", want: 12},
		{name: "minimal default", yaml: "PRESET_BASE: minimal\n", want: 6},
		{name: "mainnet milliseconds", yaml: "PRESET_BASE: mainnet\nSLOT_DURATION_MS: 4000\n", want: 4},
		{name: "minimal milliseconds", yaml: "PRESET_BASE: minimal\nSLOT_DURATION_MS: 4000\n", want: 4},
		{name: "seconds", yaml: "SECONDS_PER_SLOT: 4\n", want: 4},
		{name: "equal keys", yaml: "SECONDS_PER_SLOT: 4\nSLOT_DURATION_MS: 4000\n", want: 4},
		{name: "different keys", yaml: "SECONDS_PER_SLOT: 12\nSLOT_DURATION_MS: 4000\n", wantErr: "SLOT_DURATION_MS is 4000, but SECONDS_PER_SLOT is 12"},
		{name: "part of a second", yaml: "SLOT_DURATION_MS: 4500\n", wantErr: "SLOT_DURATION_MS is 4500, want a multiple of 1000"},
		{name: "less than a second", yaml: "SLOT_DURATION_MS: 500\n", wantErr: "SLOT_DURATION_MS is 500, want a multiple of 1000"},
		{name: "zero milliseconds", yaml: "SLOT_DURATION_MS: 0\n", wantErr: "a slot has 0 seconds, want 1 to 3600: check SECONDS_PER_SLOT, SLOT_DURATION_MS and SLOTS_PER_EPOCH"},
		{name: "zero seconds", yaml: "SECONDS_PER_SLOT: 0\n", wantErr: "a slot has 0 seconds, want 1 to 3600: check SECONDS_PER_SLOT, SLOT_DURATION_MS and SLOTS_PER_EPOCH"},
		{name: "fraction of a millisecond", yaml: "SLOT_DURATION_MS: 4000.5\n", wantErr: "SLOT_DURATION_MS must be a non-null YAML integer in the uint64 range"},
		{name: "fraction and part of a second", yaml: "SLOT_DURATION_MS: 4500.5\n", wantErr: "SLOT_DURATION_MS must be a non-null YAML integer in the uint64 range"},
		{name: "fraction below one second", yaml: "SECONDS_PER_SLOT: 0.5\n", wantErr: "SECONDS_PER_SLOT must be a non-null YAML integer in the uint64 range"},
		{name: "fraction below the float precision", yaml: "SLOT_DURATION_MS: 4000.0000000000001\n", wantErr: "SLOT_DURATION_MS must be a non-null YAML integer in the uint64 range"},
		{name: "fraction of a second", yaml: "SECONDS_PER_SLOT: 4.5\n", wantErr: "SECONDS_PER_SLOT must be a non-null YAML integer in the uint64 range"},
		{name: "whole float seconds", yaml: "SECONDS_PER_SLOT: 12.0\n", wantErr: "SECONDS_PER_SLOT must be a non-null YAML integer in the uint64 range"},
		{name: "seconds above the uint64 range", yaml: "SECONDS_PER_SLOT: 18446744073709551616\n", wantErr: "SECONDS_PER_SLOT must be a non-null YAML integer in the uint64 range"},
		{name: "fraction of a second with equal milliseconds", yaml: "SECONDS_PER_SLOT: 4.5\nSLOT_DURATION_MS: 4000\n", wantErr: "SECONDS_PER_SLOT must be a non-null YAML integer in the uint64 range"},
		{name: "blank milliseconds", yaml: "SLOT_DURATION_MS:\n", wantErr: "SLOT_DURATION_MS must be a non-null YAML integer in the uint64 range"},
		{name: "null milliseconds", yaml: "SECONDS_PER_SLOT: 4\nSLOT_DURATION_MS: null\n", wantErr: "SLOT_DURATION_MS must be a non-null YAML integer in the uint64 range"},
		{name: "blank seconds", yaml: "SECONDS_PER_SLOT:\nSLOT_DURATION_MS: 4000\n", wantErr: "SECONDS_PER_SLOT must be a non-null YAML integer in the uint64 range"},
		{name: "longest slot", yaml: "SLOT_DURATION_MS: 3600000\n", want: 3600},
		{name: "too many milliseconds", yaml: "SLOT_DURATION_MS: 3601000\n", wantErr: "a slot has 3601 seconds, want 1 to 3600: check SECONDS_PER_SLOT, SLOT_DURATION_MS and SLOTS_PER_EPOCH"},
		{name: "too many seconds", yaml: "SECONDS_PER_SLOT: 3601\n", wantErr: "a slot has 3601 seconds, want 1 to 3600: check SECONDS_PER_SLOT, SLOT_DURATION_MS and SLOTS_PER_EPOCH"},
		{name: "too many seconds for a long epoch", yaml: "SLOTS_PER_EPOCH: 32768\nSLOTS_PER_HISTORICAL_ROOT: 65536\nSECONDS_PER_SLOT: 3600\n", wantErr: "a slot has 3600 seconds, want 1 to 2814: check SECONDS_PER_SLOT, SLOT_DURATION_MS and SLOTS_PER_EPOCH"},
		{name: "longest epoch", yaml: "SLOTS_PER_EPOCH: 92233720\nSLOTS_PER_HISTORICAL_ROOT: 184467440\nSECONDS_PER_SLOT: 1\n", want: 1},
		{name: "fraction of a slot in an epoch", yaml: "SLOTS_PER_EPOCH: 92233720.5\nSECONDS_PER_SLOT: 1\n", wantErr: "SLOTS_PER_EPOCH must be a non-null YAML integer in the uint64 range"},
		{name: "blank slots", yaml: "SLOTS_PER_EPOCH:\nSECONDS_PER_SLOT: 1\n", wantErr: "SLOTS_PER_EPOCH must be a non-null YAML integer in the uint64 range"},
		{name: "too many slots in an epoch", yaml: "SLOTS_PER_EPOCH: 92233721\nSECONDS_PER_SLOT: 1\n", wantErr: "SLOTS_PER_EPOCH is 92233721, want at most 92233720"},
		{name: "epoch longer than the historical root", yaml: "PRESET_BASE: minimal\nSLOTS_PER_EPOCH: 65\n", wantErr: "SLOTS_PER_HISTORICAL_ROOT is 64, want 2 or more whole epochs of 65 slots"},
		{name: "historical root with a part of an epoch", yaml: "SLOTS_PER_EPOCH: 24\n", wantErr: "SLOTS_PER_HISTORICAL_ROOT is 8192, want 2 or more whole epochs of 24 slots"},
		{name: "zero slots in a historical root", yaml: "SLOTS_PER_HISTORICAL_ROOT: 0\n", wantErr: "SLOTS_PER_HISTORICAL_ROOT is 0, want 2 or more whole epochs of 32 slots"},
		{name: "one epoch in a historical root", yaml: "SLOTS_PER_HISTORICAL_ROOT: 32\n", wantErr: "SLOTS_PER_HISTORICAL_ROOT is 32, want 2 or more whole epochs of 32 slots"},
		{name: "two epochs in a historical root", yaml: "SLOTS_PER_HISTORICAL_ROOT: 64\n", want: 12},
		{name: "fraction of a slot in a historical root", yaml: "SLOTS_PER_HISTORICAL_ROOT: 8192.5\n", wantErr: "SLOTS_PER_HISTORICAL_ROOT must be a non-null YAML integer in the uint64 range"},
		{name: "blank historical root", yaml: "SLOTS_PER_HISTORICAL_ROOT:\n", wantErr: "SLOTS_PER_HISTORICAL_ROOT must be a non-null YAML integer in the uint64 range"},
		{name: "seconds that wrap to the milliseconds", yaml: "SECONDS_PER_SLOT: 2305843009213693956\nSLOT_DURATION_MS: 4000\n", wantErr: "a slot has 2305843009213693956 seconds, want 1 to 3600: check SECONDS_PER_SLOT, SLOT_DURATION_MS and SLOTS_PER_EPOCH"},
	} {
		t.Run(test.name, func(t *testing.T) {
			require.NoError(t, os.WriteFile(path, []byte(test.yaml), 0o600))
			cfg, _, err := CustomConfig(path)
			if test.wantErr != "" {
				require.EqualError(t, err, test.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, test.want, cfg.SecondsPerSlot)
		})
	}
}

func TestCustomConfigBlankGloasEpochIsUnscheduled(t *testing.T) {
	const earlierForks = "ALTAIR_FORK_EPOCH: 0\nBELLATRIX_FORK_EPOCH: 0\nCAPELLA_FORK_EPOCH: 0\nDENEB_FORK_EPOCH: 0\nELECTRA_FORK_EPOCH: 0\nFULU_FORK_EPOCH: 0\n"
	for _, preset := range []string{"mainnet", "minimal"} {
		for _, test := range []struct {
			gloas string
			want  uint64
		}{
			{gloas: "GLOAS_FORK_EPOCH:\n", want: math.MaxUint64},
			{gloas: "GLOAS_FORK_EPOCH: null\n", want: math.MaxUint64},
			{gloas: "GLOAS_FORK_EPOCH: 0\n", want: 0},
			{gloas: "GLOAS_FORK_EPOCH: 7\n", want: 7},
		} {
			t.Run(preset+"/"+test.gloas, func(t *testing.T) {
				configPath := filepath.Join(t.TempDir(), "config.yaml")
				config := "PRESET_BASE: " + preset + "\n" + earlierForks + test.gloas
				require.NoError(t, os.WriteFile(configPath, []byte(config), 0o644))

				beaconCfg, _, err := CustomConfig(configPath)
				require.NoError(t, err)
				require.Equal(t, test.want, beaconCfg.GloasForkEpoch)
			})
		}
	}
}

func TestBlockRequestWindowFallsBackToSpecFormula(t *testing.T) {
	cfg := BeaconChainConfig{MinValidatorWithdrawabilityDelay: 256, ChurnLimitQuotient: 65_536}
	require.Equal(t, uint64(33_024), cfg.MinEpochsForBlockRequests())
}

func TestCustomConfigUsesConfiguredBlockRequestWindow(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "config.yaml")
	require.NoError(t, os.WriteFile(configPath, []byte("MIN_EPOCHS_FOR_BLOCK_REQUESTS: 12345\n"), 0o644))

	beaconCfg, _, err := CustomConfig(configPath)
	require.NoError(t, err)
	require.Equal(t, uint64(12_345), beaconCfg.MinEpochsForBlockRequests())
}

func TestCustomConfigBoundsMaxCommitteesPerSlot(t *testing.T) {
	for _, test := range []struct {
		committees uint64
		wantErr    bool
	}{
		{committees: 64},
		{committees: 65, wantErr: true},
		{committees: 72, wantErr: true},
	} {
		t.Run(fmt.Sprint(test.committees), func(t *testing.T) {
			configPath := filepath.Join(t.TempDir(), "config.yaml")
			yamlContent := fmt.Sprintf("MAX_COMMITTEES_PER_SLOT: %d\n", test.committees)
			require.NoError(t, os.WriteFile(configPath, []byte(yamlContent), 0o644))

			beaconCfg, _, err := CustomConfig(configPath)
			if test.wantErr {
				require.EqualError(t, err, fmt.Sprintf("MAX_COMMITTEES_PER_SLOT exceeds supported limit: %d > 64", test.committees))
				return
			}
			require.NoError(t, err)
			require.Equal(t, test.committees, beaconCfg.MaxCommitteesPerSlot)
		})
	}
}

func TestCustomConfigBoundsMaxValidatorsPerCommittee(t *testing.T) {
	for _, validators := range []uint64{4096, MaxSupportedValidatorsPerCommittee, MaxSupportedValidatorsPerCommittee + 1, math.MaxUint64} {
		t.Run(fmt.Sprint(validators), func(t *testing.T) {
			configPath := filepath.Join(t.TempDir(), "config.yaml")
			require.NoError(t, os.WriteFile(configPath, fmt.Appendf(nil, "MAX_VALIDATORS_PER_COMMITTEE: %d\n", validators), 0o644))

			beaconCfg, _, err := CustomConfig(configPath)
			if validators > MaxSupportedValidatorsPerCommittee {
				require.EqualError(t, err, fmt.Sprintf("MAX_VALIDATORS_PER_COMMITTEE exceeds supported limit: %d > %d", validators, uint64(MaxSupportedValidatorsPerCommittee)))
				return
			}
			require.NoError(t, err)
			require.Equal(t, validators, beaconCfg.MaxValidatorsPerCommittee)
		})
	}
}

const (
	forksThroughDeneb = "ALTAIR_FORK_EPOCH: 0\nBELLATRIX_FORK_EPOCH: 0\nCAPELLA_FORK_EPOCH: 0\nDENEB_FORK_EPOCH: 0\n"
	forksThroughFulu  = forksThroughDeneb + "ELECTRA_FORK_EPOCH: 0\nFULU_FORK_EPOCH: 0\n"
)

func TestCustomConfigRejectsForkEpochsOutOfOrder(t *testing.T) {
	for name, tc := range map[string]struct {
		yaml    string
		wantErr bool
	}{
		"HezeBeforeGloas":     {yaml: forksThroughFulu + "GLOAS_FORK_EPOCH: 10\nHEZE_FORK_EPOCH: 5\n", wantErr: true},
		"HezeWithoutGloas":    {yaml: forksThroughFulu + "HEZE_FORK_EPOCH: 5\n", wantErr: true},
		"HezeWithoutFulu":     {yaml: forksThroughDeneb + "ELECTRA_FORK_EPOCH: 0\nGLOAS_FORK_EPOCH: 0\nHEZE_FORK_EPOCH: 1\n", wantErr: true},
		"HezeWithoutAltair":   {yaml: "GLOAS_FORK_EPOCH: 0\nHEZE_FORK_EPOCH: 1\n", wantErr: true},
		"HezeAtGloas":         {yaml: forksThroughFulu + "GLOAS_FORK_EPOCH: 5\nHEZE_FORK_EPOCH: 5\n"},
		"HezeAfterGloas":      {yaml: forksThroughFulu + "GLOAS_FORK_EPOCH: 5\nHEZE_FORK_EPOCH: 6\n"},
		"ElectraBeforeDeneb":  {yaml: "ALTAIR_FORK_EPOCH: 0\nBELLATRIX_FORK_EPOCH: 0\nCAPELLA_FORK_EPOCH: 0\nDENEB_FORK_EPOCH: 3\nELECTRA_FORK_EPOCH: 2\n", wantErr: true},
		"AllForksUnscheduled": {yaml: "SECONDS_PER_SLOT: 12\n"},
	} {
		t.Run(name, func(t *testing.T) {
			configPath := filepath.Join(t.TempDir(), "config.yaml")
			require.NoError(t, os.WriteFile(configPath, []byte(tc.yaml), 0o644))
			_, _, err := CustomConfig(configPath)
			if tc.wantErr {
				require.ErrorContains(t, err, "FORK_EPOCH")
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestPQStartupGate(t *testing.T) {
	for id, cfg := range BeaconConfigs {
		require.NoError(t, cfg.CheckForkSupport(), id)
		require.Equal(t, uint64(math.MaxUint64), cfg.PQForkEpoch, id)
	}
	cfg, _, err := CustomConfig("testdata/pq.yaml")
	require.NoError(t, err)
	require.EqualError(t, cfg.CheckForkSupport(), "PQ support is incomplete: PQ_FORK_EPOCH is scheduled at 5")
}

func TestCustomConfigNullForkEpoch(t *testing.T) {
	for _, preset := range []string{"mainnet", "minimal"} {
		for _, fork := range []struct {
			name      string
			version   StateVersion
			ancestors string
			next      string
		}{
			{"ALTAIR", AltairVersion, "", "BELLATRIX"},
			{"FULU", FuluVersion, forksThroughDeneb + "ELECTRA_FORK_EPOCH: 0\n", "GLOAS"},
		} {
			for _, value := range []string{"omitted", "null", "0"} {
				t.Run(preset+"/"+fork.name+"/"+value, func(t *testing.T) {
					path := filepath.Join(t.TempDir(), "config.yaml")
					config := "PRESET_BASE: " + preset + "\n" + fork.ancestors
					if value != "omitted" {
						config += fork.name + "_FORK_EPOCH: " + value + "\n"
					}
					require.NoError(t, os.WriteFile(path, []byte(config), 0o644))
					cfg, _, err := CustomConfig(path)
					require.NoError(t, err)
					epoch := cfg.GetForkEpochByVersion(fork.version)
					config += fork.next + "_FORK_EPOCH: 411393\n"
					require.NoError(t, os.WriteFile(path, []byte(config), 0o644))
					_, _, err = CustomConfig(path)
					if value == "0" {
						require.Zero(t, epoch)
						require.NoError(t, err)
						return
					}
					assert.Equal(t, uint64(math.MaxUint64), epoch)
					require.EqualError(t, err, fork.next+"_FORK_EPOCH requires "+fork.name+"_FORK_EPOCH")
				})
			}
		}
	}
}

func TestCustomConfigRejectsForkAfterUnscheduledFork(t *testing.T) {
	for name, tc := range map[string]struct {
		yaml string
		err  string
	}{
		"GloasWithoutFulu":   {forksThroughDeneb + "ELECTRA_FORK_EPOCH: 0\nGLOAS_FORK_EPOCH: 5\n", "GLOAS_FORK_EPOCH requires FULU_FORK_EPOCH"},
		"GloasWithoutAltair": {"GLOAS_FORK_EPOCH: 5\n", "GLOAS_FORK_EPOCH requires ALTAIR_FORK_EPOCH"},
		"FuluWithoutElectra": {forksThroughDeneb + "FULU_FORK_EPOCH: 5\n", "FULU_FORK_EPOCH requires ELECTRA_FORK_EPOCH"},
		"PQWithoutHeze":      {forksThroughFulu + "GLOAS_FORK_EPOCH: 0\nPQ_FORK_EPOCH: 0\n", "PQ_FORK_EPOCH requires HEZE_FORK_EPOCH"},
		"PQBeforeHeze":       {forksThroughFulu + "GLOAS_FORK_EPOCH: 0\nHEZE_FORK_EPOCH: 5\nPQ_FORK_EPOCH: 4\n", "PQ_FORK_EPOCH 4 is before HEZE_FORK_EPOCH 5"},
		"PQWithoutFulu":      {forksThroughDeneb + "ELECTRA_FORK_EPOCH: 0\nPQ_FORK_EPOCH: 0\n", "PQ_FORK_EPOCH requires FULU_FORK_EPOCH"},
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.yaml")
			require.NoError(t, os.WriteFile(path, []byte(tc.yaml), 0o644))
			_, _, err := CustomConfig(path)
			require.EqualError(t, err, tc.err)
		})
	}
}

func requireForkWalkAgreesWithSchedule(t *testing.T, cfg *BeaconChainConfig) {
	t.Helper()
	for _, entry := range cfg.ForkVersionSchedule {
		if entry.Epoch == math.MaxUint64 {
			continue
		}
		for _, epoch := range []uint64{max(entry.Epoch, 1) - 1, entry.Epoch, entry.Epoch + 1} {
			want := Phase0Version
			for _, other := range cfg.ForkVersionSchedule {
				if other.Epoch != math.MaxUint64 && other.Epoch <= epoch {
					want = max(want, other.StateVersion)
				}
			}
			require.Equal(t, want, cfg.GetCurrentStateVersion(epoch), "%s epoch %d", cfg.ConfigName, epoch)
		}
	}
}

func TestForkWalkAgreesWithForkSchedule(t *testing.T) {
	for id, cfg := range BeaconConfigs {
		t.Run(fmt.Sprint(id), func(t *testing.T) {
			requireForkWalkAgreesWithSchedule(t, &cfg)
		})
	}
	configs := map[string]string{
		"AllForksUnscheduled": "SECONDS_PER_SLOT: 12\n",
		"ThroughFulu":         forksThroughFulu,
		"Gloas":               forksThroughFulu + "GLOAS_FORK_EPOCH: 5\n",
		"Heze":                forksThroughFulu + "GLOAS_FORK_EPOCH: 5\nHEZE_FORK_EPOCH: 6\n",
		"GloasAtFulu":         forksThroughDeneb + "ELECTRA_FORK_EPOCH: 0\nFULU_FORK_EPOCH: 5\nGLOAS_FORK_EPOCH: 5\n",
		"PQ":                  forksThroughFulu + "GLOAS_FORK_EPOCH: 5\nHEZE_FORK_EPOCH: 7\nPQ_FORK_EPOCH: 9\n",
		"PQTie":               forksThroughFulu + "GLOAS_FORK_EPOCH: 5\nHEZE_FORK_EPOCH: 7\nPQ_FORK_EPOCH: 7\n",
	}
	for name, yaml := range configs {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.yaml")
			require.NoError(t, os.WriteFile(path, []byte(yaml), 0o644))
			cfg, _, err := CustomConfig(path)
			require.NoError(t, err)
			requireForkWalkAgreesWithSchedule(t, &cfg)
		})
	}
}

func TestUnscheduledPQCannotReplaceGenesis(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	for _, extra := range []string{"", "FAR_FUTURE_EPOCH: 42\n"} {
		require.NoError(t, os.WriteFile(path, []byte("GENESIS_FORK_VERSION: 0x12345678\nPQ_FORK_VERSION: 0x12345678\n"+extra), 0o644))
		cfg, _, err := CustomConfig(path)
		require.NoError(t, err)
		require.Equal(t, uint64(math.MaxUint64), cfg.PQForkEpoch)
		entry, ok := cfg.ForkVersionSchedule[utils.Uint32ToBytes4(0x12345678)]
		require.True(t, ok)
		require.Equal(t, VersionScheduleEntry{StateVersion: Phase0Version, Epoch: 0}, entry)
	}
}

func TestCustomConfigRejectsScheduledForksSharingAVersion(t *testing.T) {
	for name, tc := range map[string]struct {
		yaml    string
		wantErr bool
	}{
		"HezeReusesGloasVersion":        {yaml: forksThroughFulu + "GLOAS_FORK_VERSION: 0x08000000\nGLOAS_FORK_EPOCH: 2\nHEZE_FORK_EPOCH: 3\n", wantErr: true},
		"AltairReusesGenesisVersion":    {yaml: "GENESIS_FORK_VERSION: 0x01000000\nALTAIR_FORK_EPOCH: 1\n", wantErr: true},
		"UnscheduledHezeReusesVersion":  {yaml: forksThroughFulu + "GLOAS_FORK_VERSION: 0x08000000\nGLOAS_FORK_EPOCH: 2\n"},
		"HezeReusesGloasVersionAtGloas": {yaml: forksThroughFulu + "GLOAS_FORK_VERSION: 0x08000000\nGLOAS_FORK_EPOCH: 2\nHEZE_FORK_EPOCH: 2\n"},
		"AltairReusesGenesisVersionAt0": {yaml: "GENESIS_FORK_VERSION: 0x01000000\nALTAIR_FORK_EPOCH: 0\n"},
	} {
		t.Run(name, func(t *testing.T) {
			configPath := filepath.Join(t.TempDir(), "config.yaml")
			require.NoError(t, os.WriteFile(configPath, []byte(tc.yaml), 0o644))
			_, _, err := CustomConfig(configPath)
			if tc.wantErr {
				require.ErrorContains(t, err, "same fork version")
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestCustomConfigGasLimitSchedule(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "config.yaml")
	require.NoError(t, os.WriteFile(configPath, []byte(forksThroughFulu+`GLOAS_FORK_EPOCH: 10
GAS_LIMIT_SCHEDULE:
  - EPOCH: 20
    GAS_LIMIT: 200000000
  - EPOCH: 12
    GAS_LIMIT: 100000000
`), 0o644))
	config, _, err := CustomConfig(configPath)
	require.NoError(t, err)

	for _, test := range []struct {
		epoch    uint64
		gasLimit uint64
		active   bool
	}{
		{epoch: 9},
		{epoch: 10},
		{epoch: 11},
		{epoch: 12, gasLimit: 100_000_000, active: true},
		{epoch: 19, gasLimit: 100_000_000, active: true},
		{epoch: 20, gasLimit: 200_000_000, active: true},
		{epoch: 21, gasLimit: 200_000_000, active: true},
	} {
		gasLimit, active := config.GetScheduledGasLimit(test.epoch)
		require.Equal(t, test.active, active, "epoch %d", test.epoch)
		require.Equal(t, test.gasLimit, gasLimit, "epoch %d", test.epoch)
	}
}

func TestScheduledGasLimitIsInactiveBeforeGloas(t *testing.T) {
	config := BeaconChainConfig{
		GloasForkEpoch: 10,
		GasLimitSchedule: []GasLimitScheduleEntry{
			{Epoch: 9, GasLimit: 60_000_000},
		},
	}

	gasLimit, active := config.GetScheduledGasLimit(9)

	require.False(t, active)
	require.Zero(t, gasLimit)
}

func TestBlobSidecarServeRangeStartSlotUsesEpochBoundary(t *testing.T) {
	cfg := BeaconChainConfig{
		SlotsPerEpoch:                    32,
		MinEpochsForBlobSidecarsRequests: 4_096,
	}

	require.Equal(t, uint64(9_984), cfg.BlobSidecarServeRangeStartSlot(141_087))
}

func TestBlobSidecarServeRangeStartSlotDoesNotCrossDenebFork(t *testing.T) {
	cfg := BeaconChainConfig{
		SlotsPerEpoch:                    32,
		MinEpochsForBlobSidecarsRequests: 4,
		DenebForkEpoch:                   10,
	}

	tests := []struct {
		name         string
		currentEpoch uint64
		wantEpoch    uint64
	}{
		{name: "before Deneb", currentEpoch: 9, wantEpoch: 0},
		{name: "at Deneb", currentEpoch: 10, wantEpoch: 10},
		{name: "after Deneb", currentEpoch: 11, wantEpoch: 10},
		{name: "window reaches Deneb", currentEpoch: 14, wantEpoch: 10},
		{name: "window starts after Deneb", currentEpoch: 15, wantEpoch: 11},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			require.Equal(t, test.wantEpoch*cfg.SlotsPerEpoch, cfg.BlobSidecarServeRangeStartSlot(test.currentEpoch*cfg.SlotsPerEpoch))
		})
	}
}

func TestBlobSidecarServeRangeStartSlotHandlesShortAndInvalidChains(t *testing.T) {
	cfg := BeaconChainConfig{
		SlotsPerEpoch:                    32,
		MinEpochsForBlobSidecarsRequests: math.MaxUint64,
	}

	require.Zero(t, cfg.BlobSidecarServeRangeStartSlot(141_087))
	cfg.SlotsPerEpoch = 0
	require.Zero(t, cfg.BlobSidecarServeRangeStartSlot(math.MaxUint64))
}

func TestBlobBackfillFloor(t *testing.T) {
	cfg := BeaconChainConfig{
		SlotsPerEpoch:                    32,
		MinEpochsForBlobSidecarsRequests: 4,
		DenebForkEpoch:                   10,
	}
	for _, tc := range []struct {
		name     string
		slot     uint64
		sidecars CaplinFloor
		want     uint64
	}{
		{"default window", 513, CaplinFloor{}, 384},
		{"distance above the window", 513, CaplinFloor{Distance: 256}, 384},
		{"archive before the window", 513, CaplinFloor{Archive: true, Slot: 350}, 350},
		{"archive inside the window", 513, CaplinFloor{Archive: true, Slot: 450}, 384},
		{"archive from zero", 513, CaplinFloor{Archive: true}, 0},
		{"before Deneb", 319, CaplinFloor{}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, cfg.BlobBackfillFloor(tc.slot, tc.sidecars))
		})
	}
}

func TestDataColumnSidecarServeRangeStartSlotUsesFuluEpochBoundary(t *testing.T) {
	cfg := BeaconChainConfig{
		SlotsPerEpoch:                          16,
		FuluForkEpoch:                          100,
		MinEpochsForDataColumnSidecarsRequests: 4_096,
	}

	require.Zero(t, cfg.DataColumnSidecarServeRangeStartSlot(99*cfg.SlotsPerEpoch))
	require.Equal(t, uint64(100*16), cfg.DataColumnSidecarServeRangeStartSlot(100*cfg.SlotsPerEpoch))
	require.Equal(t, uint64(904*16), cfg.DataColumnSidecarServeRangeStartSlot(5_000*cfg.SlotsPerEpoch+15))
}

func TestCaplinConfigCanSetStaticPeers(t *testing.T) {
	network := NetworkConfigs[chainspec.ChiadoChainID]

	CaplinConfig{}.ApplyNetworkOverrides(&network)
	require.Empty(t, network.StaticPeers)

	CaplinConfig{StaticPeers: []string{"replacement"}}.ApplyNetworkOverrides(&network)
	require.Equal(t, []string{"replacement"}, network.StaticPeers)
}

// TestCustomConfigMinimalPreset verifies that CustomConfig() correctly loads
// a minimal-preset YAML config with GLOAS parameters. This simulates what
// epbs-devnet-1 will use: SLOTS_PER_EPOCH=8, GLOAS_FORK_EPOCH=1, etc.
func TestCustomConfigMinimalPreset(t *testing.T) {
	// Write a minimal-preset config YAML to a temp file.
	yamlContent := `
PRESET_BASE: minimal
CONFIG_NAME: epbs-devnet-1

# Minimal preset overrides
SLOTS_PER_EPOCH: 8
EPOCHS_PER_HISTORICAL_VECTOR: 64
SLOTS_PER_HISTORICAL_ROOT: 64
EPOCHS_PER_SLASHINGS_VECTOR: 64
SECONDS_PER_SLOT: 6
MIN_SEED_LOOKAHEAD: 1
MAX_SEED_LOOKAHEAD: 4
GENESIS_DELAY: 20

# Fork schedule — GLOAS at epoch 1
PHASE0_FORK_VERSION: 0x10000038
GENESIS_FORK_VERSION: 0x10000038
ALTAIR_FORK_VERSION: 0x20000038
ALTAIR_FORK_EPOCH: 0
BELLATRIX_FORK_VERSION: 0x30000038
BELLATRIX_FORK_EPOCH: 0
CAPELLA_FORK_VERSION: 0x40000038
CAPELLA_FORK_EPOCH: 0
DENEB_FORK_VERSION: 0x50000038
DENEB_FORK_EPOCH: 0
ELECTRA_FORK_VERSION: 0x60000038
ELECTRA_FORK_EPOCH: 0
FULU_FORK_VERSION: 0x70000038
FULU_FORK_EPOCH: 0
GLOAS_FORK_VERSION: 0x80000038
GLOAS_FORK_EPOCH: 1

# GLOAS-specific
PAYLOAD_DUE_BPS: 7500
MAX_PAYLOAD_ATTESTATIONS: 4
BUILDER_REGISTRY_LIMIT: 1099511627776
BUILDER_PENDING_WITHDRAWALS_LIMIT: 1048576
MAX_BUILDERS_PER_WITHDRAWALS_SWEEP: 16384
MIN_BUILDER_WITHDRAWABILITY_DELAY: 8192
`
	dir := t.TempDir()
	configPath := filepath.Join(dir, "config.yaml")
	require.NoError(t, os.WriteFile(configPath, []byte(yamlContent), 0o644))

	beaconCfg, _, err := CustomConfig(configPath)
	require.NoError(t, err)

	// Verify minimal preset values were loaded.
	require.Equal(t, "minimal", beaconCfg.PresetBase)
	require.Equal(t, uint64(8), beaconCfg.SlotsPerEpoch)
	require.Equal(t, uint64(64), beaconCfg.EpochsPerHistoricalVector)
	require.Equal(t, uint64(64), beaconCfg.SlotsPerHistoricalRoot)
	require.Equal(t, uint64(64), beaconCfg.EpochsPerSlashingsVector)
	require.Equal(t, uint64(6), beaconCfg.SecondsPerSlot)
	require.Equal(t, uint64(20), beaconCfg.GenesisDelay)

	// Verify GLOAS fork is at epoch 1.
	require.Equal(t, uint64(1), beaconCfg.GloasForkEpoch)
	require.NotEqual(t, uint64(math.MaxUint64), beaconCfg.GloasForkEpoch)

	// Verify GLOAS-specific parameters.
	require.Equal(t, uint64(7500), beaconCfg.PayloadDueBps)
	require.Equal(t, uint64(4), beaconCfg.MaxPayloadAttestations)
	require.Equal(t, uint64(1099511627776), beaconCfg.BuilderRegistryLimit)
	require.Equal(t, uint64(8192), beaconCfg.MinBuilderWithdrawabilityDelay)

	// Verify MinSeedLookahead is 1 (inherited from mainnet defaults or overridden).
	require.Equal(t, uint64(1), beaconCfg.MinSeedLookahead)

	// Verify ptc_window size calculation:
	// (2 + MIN_SEED_LOOKAHEAD) * SLOTS_PER_EPOCH = (2 + 1) * 8 = 24
	expectedPtcWindowSlots := (2 + beaconCfg.MinSeedLookahead) * beaconCfg.SlotsPerEpoch
	require.Equal(t, uint64(24), expectedPtcWindowSlots)

	// Verify fork schedule was initialized properly.
	// Epoch 0 should be Fulu (last pre-GLOAS fork), epoch 1+ should be GLOAS.
	require.Equal(t, FuluVersion, beaconCfg.GetCurrentStateVersion(0))
	require.Equal(t, GloasVersion, beaconCfg.GetCurrentStateVersion(1))
	require.Equal(t, GloasVersion, beaconCfg.GetCurrentStateVersion(100))
}

func TestCustomConfigRejectsGloasRequestTypeMismatch(t *testing.T) {
	yamlContent := forksThroughFulu + `
PRESET_BASE: minimal
GLOAS_FORK_EPOCH: 1
BUILDER_DEPOSIT_REQUEST_TYPE: 0x09
`
	dir := t.TempDir()
	configPath := filepath.Join(dir, "config.yaml")
	require.NoError(t, os.WriteFile(configPath, []byte(yamlContent), 0o644))

	_, _, err := CustomConfig(configPath)
	require.Error(t, err)
	require.Contains(t, err.Error(), "BUILDER_DEPOSIT_REQUEST_TYPE mismatch")
}

func TestCustomConfigRejectsElectraRequestTypeMismatchWithoutGloas(t *testing.T) {
	yamlContent := forksThroughDeneb + `
PRESET_BASE: minimal
ELECTRA_FORK_EPOCH: 1
DEPOSIT_REQUEST_TYPE: 0x09
`
	dir := t.TempDir()
	configPath := filepath.Join(dir, "config.yaml")
	require.NoError(t, os.WriteFile(configPath, []byte(yamlContent), 0o644))

	_, _, err := CustomConfig(configPath)
	require.Error(t, err)
	require.Contains(t, err.Error(), "DEPOSIT_REQUEST_TYPE mismatch")
}

func TestValidateExecutionRequestTypeConstantsWithOnlyGloasScheduled(t *testing.T) {
	cfg := MainnetBeaconConfig
	ApplyMinimalPreset(&cfg)
	cfg.ElectraForkEpoch = math.MaxUint64
	cfg.FuluForkEpoch = math.MaxUint64
	cfg.GloasForkEpoch = 1
	cfg.DepositRequestType = 0x09
	require.ErrorContains(t, cfg.ValidateExecutionRequestTypeConstants(), "DEPOSIT_REQUEST_TYPE mismatch")
}

func TestCustomConfigRejectsBaseRequestTypeMismatchWithGloas(t *testing.T) {
	yamlContent := forksThroughFulu + `
PRESET_BASE: minimal
GLOAS_FORK_EPOCH: 1
DEPOSIT_REQUEST_TYPE: 0x09
`
	dir := t.TempDir()
	configPath := filepath.Join(dir, "config.yaml")
	require.NoError(t, os.WriteFile(configPath, []byte(yamlContent), 0o644))

	_, _, err := CustomConfig(configPath)
	require.Error(t, err)
	require.Contains(t, err.Error(), "DEPOSIT_REQUEST_TYPE mismatch")
}

// TestCustomConfigUnsetForksAreFarFuture verifies that fork epochs omitted from a
// custom config default to far-future, like other clients, rather than inheriting
// the finite epochs of the mainnet base config.
func TestCustomConfigUnsetForksAreFarFuture(t *testing.T) {
	yamlContent := `
PRESET_BASE: minimal
ALTAIR_FORK_EPOCH: 0
BELLATRIX_FORK_EPOCH: 0
CAPELLA_FORK_EPOCH: 0
DENEB_FORK_EPOCH: 0
ELECTRA_FORK_EPOCH: 100000000
`
	dir := t.TempDir()
	configPath := filepath.Join(dir, "config.yaml")
	require.NoError(t, os.WriteFile(configPath, []byte(yamlContent), 0o644))

	beaconCfg, _, err := CustomConfig(configPath)
	require.NoError(t, err)

	// Explicitly-set forks are preserved.
	require.Equal(t, uint64(0), beaconCfg.DenebForkEpoch)
	require.Equal(t, uint64(100000000), beaconCfg.ElectraForkEpoch)
	// Omitted forks are far-future, not the inherited mainnet epoch (Fulu=411392).
	require.Equal(t, uint64(math.MaxUint64), beaconCfg.FuluForkEpoch)
	require.Equal(t, uint64(math.MaxUint64), beaconCfg.GloasForkEpoch)
}

func TestMaxBlobsPerBlockUpperBound(t *testing.T) {
	// The max is taken across the base fields and every BlobSchedule entry, not just the
	// last (highest-epoch) one — here the peak (48) sits in the middle of the schedule.
	cfg := &BeaconChainConfig{
		MaxBlobsPerBlock:        6,
		MaxBlobsPerBlockElectra: 9,
		BlobSchedule: []BlobParameters{
			{Epoch: 100, MaxBlobsPerBlock: 12},
			{Epoch: 200, MaxBlobsPerBlock: 48},
			{Epoch: 300, MaxBlobsPerBlock: 24},
		},
	}
	require.EqualValues(t, 48, cfg.MaxBlobsPerBlockUpperBound())

	// With no schedule it falls back to the larger of the base limits.
	noSchedule := &BeaconChainConfig{MaxBlobsPerBlock: 6, MaxBlobsPerBlockElectra: 9}
	require.EqualValues(t, 9, noSchedule.MaxBlobsPerBlockUpperBound())
}

func TestMaxRequestBlobSidecarsByVersion(t *testing.T) {
	cfg := BeaconChainConfig{MaxRequestBlobSidecars: 768, MaxRequestBlobSidecarsElectra: 1152}
	for _, tc := range []struct {
		version StateVersion
		want    int
	}{
		{DenebVersion, 768},
		{ElectraVersion, 1152},
		{FuluVersion, 1152},
		{GloasVersion, 1152},
		{HezeVersion, 1152},
	} {
		t.Run(tc.version.String(), func(t *testing.T) {
			require.Equal(t, tc.want, cfg.MaxRequestBlobSidecarsByVersion(tc.version))
		})
	}
	require.Panics(t, func() { cfg.MaxRequestBlobSidecarsByVersion(CapellaVersion) })
}

func TestForkSchemaMatchesSlot(t *testing.T) {
	cfg := MainnetBeaconConfig
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = 1
	cfg.GloasForkEpoch = 2
	cfg.InitializeForkSchedule()
	spe := cfg.SlotsPerEpoch

	for _, tc := range []struct {
		name           string
		slot           uint64
		decodedVersion StateVersion
		want           bool
	}{
		// Schemas diverge only across the Gloas boundary, so a disagreement
		// below it is not a mismatch.
		{"both pre-Gloas", spe, DenebVersion, true},
		{"both Gloas", 2 * spe, GloasVersion, true},
		{"Gloas schema at a pre-Gloas slot", spe, GloasVersion, false},
		{"pre-Gloas schema at a Gloas slot", 2 * spe, FuluVersion, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, cfg.ForkSchemaMatchesSlot(tc.slot, tc.decodedVersion))
		})
	}
}

func TestCurrentStateVersionKeepsScheduledDescendantsAfterGenesis(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "config.yaml")
	yamlContent := forksThroughFulu + "GENESIS_SLOT: 64\nGENESIS_EPOCH: 2\nGLOAS_FORK_EPOCH: 0\n"
	require.NoError(t, os.WriteFile(configPath, []byte(yamlContent), 0o644))
	cfg, _, err := CustomConfig(configPath)
	require.NoError(t, err)
	require.Equal(t, GloasVersion, cfg.GetCurrentStateVersion(1))
	require.Equal(t, GloasVersion, cfg.GetCurrentStateVersion(2))
	require.Equal(t, GloasVersion, cfg.GetCurrentStateVersion(3))
}

func TestCurrentStateVersionSkipsUnscheduledSentinels(t *testing.T) {
	cfg := BeaconConfigs[chainspec.HoodiChainID]
	require.Equal(t, GloasVersion, cfg.GetCurrentStateVersion(math.MaxUint64))
}

func TestForkSchemaMatchesSlotRejectsUnsupportedForkLayouts(t *testing.T) {
	cfg, _, err := CustomConfig("testdata/pq.yaml")
	require.NoError(t, err)
	slot := cfg.PQForkEpoch * cfg.SlotsPerEpoch
	require.True(t, cfg.ForkSchemaMatchesSlot(slot-1, HezeVersion))
	require.False(t, cfg.ForkSchemaMatchesSlot(slot-1, PQVersion))
	require.False(t, cfg.ForkSchemaMatchesSlot(slot, PQVersion))
	require.False(t, cfg.ForkSchemaMatchesSlot(slot, HezeVersion))
	require.False(t, cfg.ForkSchemaMatchesSlot(slot, GloasVersion))
}

// With Gloas at FAR_FUTURE_EPOCH no slot maps to it, so every Gloas-schema
// object is inconsistent whatever slot it claims.
func TestForkSchemaMatchesSlotFarFutureGloas(t *testing.T) {
	cfg := MainnetBeaconConfig
	cfg.InitializeForkSchedule()
	require.Equal(t, uint64(math.MaxUint64), cfg.GloasForkEpoch)

	fuluSlot := cfg.FuluForkEpoch * cfg.SlotsPerEpoch
	require.True(t, cfg.ForkSchemaMatchesSlot(fuluSlot, FuluVersion))
	require.False(t, cfg.ForkSchemaMatchesSlot(fuluSlot, GloasVersion))
	require.False(t, cfg.ForkSchemaMatchesSlot(math.MaxUint64/cfg.SlotsPerEpoch, GloasVersion))
}

func TestSnapshotBlobsFromSlotIgnoresCutoffUnderCustomConfig(t *testing.T) {
	retention := CaplinRetention{Sidecars: CaplinFloor{Archive: true, Slot: 9_000_000}}
	require.Equal(t, uint64(9_000_000), CaplinConfig{Retention: retention}.SnapshotBlobsFromSlot())
	require.Zero(t, CaplinConfig{Retention: retention, CustomConfigPath: "config.yaml"}.SnapshotBlobsFromSlot(),
		"a custom beacon config may widen the serving window the download filter cannot see")
	require.Zero(t, CaplinConfig{Retention: retention, CustomGenesisStatePath: "genesis.ssz"}.SnapshotBlobsFromSlot())
}

func TestCaplinRetentionMayChangeTo(t *testing.T) {
	minimal := CaplinRetention{}
	window := MainnetBeaconConfig.DefaultSidecarWindowSlots()
	require.Equal(t, uint64(131_072), window)
	sidecars := func(slots uint64) CaplinRetention {
		return CaplinRetention{Sidecars: CaplinFloor{Distance: slots}}
	}
	blocks := CaplinRetention{Blocks: true}
	states := CaplinRetention{Blocks: true, States: true}
	distance := func(slots uint64) CaplinRetention {
		return CaplinRetention{Blocks: true, Sidecars: CaplinFloor{Distance: slots}}
	}
	from := func(slot uint64) CaplinRetention {
		return CaplinRetention{Blocks: true, Sidecars: CaplinFloor{Archive: true, Slot: slot}}
	}
	for _, tc := range []struct {
		name          string
		stored, asked CaplinRetention
		allowed       bool
	}{
		{"same minimal", minimal, minimal, true},
		{"minimal to one window", minimal, sidecars(window), true},
		{"minimal beyond the window", minimal, sidecars(window + 1), false},
		{"one window to minimal", sidecars(window), minimal, true},
		{"reduce sidecar distance", sidecars(300_000), sidecars(200_000), true},
		{"increase sidecar distance", sidecars(200_000), sidecars(300_000), false},
		{"reduce stored distance to 150000", sidecars(200_000), sidecars(150_000), true},
		{"increase stored distance by one slot", sidecars(200_000), sidecars(200_001), false},
		{"add blocks", minimal, blocks, false},
		{"drop blocks", blocks, minimal, true},
		{"add states", blocks, states, false},
		{"drop states", states, blocks, true},
		{"trade states for sidecars", states, from(0), false},
		{"trade sidecars for states", from(0), states, false},
		{"window to distance", blocks, distance(window + 10), false},
		{"distance to window", distance(window + 10), blocks, true},
		{"window to fixed", blocks, from(10), false},
		{"fixed to window", from(10), blocks, true},
		{"same distance", distance(window + 10), distance(window + 10), true},
		{"shorter distance", distance(window + 10), distance(window + 9), true},
		{"longer distance", distance(window + 10), distance(window + 11), false},
		{"same slot", from(10), from(10), true},
		{"later slot", from(10), from(11), true},
		{"earlier slot", from(10), from(9), false},
		{"all to fixed", from(0), from(1), true},
		{"fixed to all", from(1), from(0), false},
		{"all to distance", from(0), distance(10), true},
		{"distance to all", distance(10), from(0), false},
		{"fixed to one window", from(9_000_000), distance(window), true},
		{"fixed beyond one window", from(9_000_000), distance(window + 1), false},
		{"distance to fixed", distance(10), from(11), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.allowed, tc.stored.MayChangeTo(tc.asked, window))
		})
	}
}

func TestCaplinRetentionSidecarWindow(t *testing.T) {
	for _, tc := range []struct {
		name           string
		blobs, columns uint64
	}{
		{"shorter column window", 10, 5},
		{"shorter blob window", 5, 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := MainnetBeaconConfig
			cfg.MinEpochsForBlobSidecarsRequests = tc.blobs
			cfg.MinEpochsForDataColumnSidecarsRequests = tc.columns
			window := cfg.DefaultSidecarWindowSlots()
			require.Equal(t, uint64(160), window)
			minimal := CaplinRetention{}
			require.True(t, minimal.MayChangeTo(CaplinRetention{Sidecars: CaplinFloor{Distance: 160}}, window))
			require.False(t, minimal.MayChangeTo(CaplinRetention{Sidecars: CaplinFloor{Distance: 320}}, window))
		})
	}
}

func TestSidecarDistanceFloors(t *testing.T) {
	const head = uint64(1_000_017)
	forked := MainnetBeaconConfig
	forked.DenebForkEpoch, forked.FuluForkEpoch = 0, 0
	beforeDeneb := MainnetBeaconConfig
	beforeDeneb.DenebForkEpoch, beforeDeneb.FuluForkEpoch = math.MaxUint64, math.MaxUint64
	beforeFulu := MainnetBeaconConfig
	beforeFulu.DenebForkEpoch, beforeFulu.FuluForkEpoch = 0, math.MaxUint64
	window := forked.BlobSidecarServeRangeStartSlot(head)

	for _, tc := range []struct {
		name                 string
		beacon               *BeaconChainConfig
		distance             uint64
		wantBlob, wantColumn uint64
	}{
		{"zero distance uses the serving window", &forked, 0, window, window},
		{"above the window", &forked, 300_000, head - 300_000, head - 300_000},
		{"equal to the window", &forked, forked.MinSlotsForBlobsSidecarsRequest(), window, window},
		{"longer than the chain", &forked, 2_000_000, 0, 0},
		{"before Deneb", &beforeDeneb, 300_000, 0, 0},
		{"before Fulu", &beforeFulu, 300_000, head - 300_000, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			caplin := CaplinConfig{Retention: CaplinRetention{Sidecars: CaplinFloor{Distance: tc.distance}}}
			require.Equal(t, tc.wantBlob, caplin.BlobRetentionFloor(tc.beacon, head), "blob floor")
			require.Equal(t, tc.wantColumn, caplin.ColumnRetentionFloor(tc.beacon, head), "column floor")
		})
	}
}

func TestChiadoUsesTheGnosisPartialWithdrawalsSweep(t *testing.T) {
	require.EqualValues(t, 6, chiadoConfig().MaxPendingPartialsPerWithdrawalsSweep)
}

func TestHezeForkConfig(t *testing.T) {
	for _, cfg := range []BeaconChainConfig{MainnetBeaconConfig, BeaconConfigs[chainspec.SepoliaChainID]} {
		require.EqualValues(t, 0x08000000, cfg.HezeForkVersion, cfg.ConfigName)
		require.Equal(t, uint64(math.MaxUint64), cfg.HezeForkEpoch, cfg.ConfigName)
	}
	minimal := MainnetBeaconConfig
	ApplyMinimalPreset(&minimal)
}

func TestPQForkKeys(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	for _, epoch := range []string{"", "PQ_FORK_EPOCH: null\n", "PQ_FORK_EPOCH: 18446744073709551615\n"} {
		require.NoError(t, os.WriteFile(path, []byte("PQ_FORK_VERSION: 0x87654321\n"+epoch), 0o644))
		cfg, _, err := CustomConfig(path)
		require.NoError(t, err)
		require.Equal(t, uint64(math.MaxUint64), cfg.PQForkEpoch)
		require.NoError(t, cfg.CheckForkSupport())
	}
	content := forksThroughFulu + "GLOAS_FORK_EPOCH: 0\nHEZE_FORK_EPOCH: 0\nPQ_FORK_VERSION: 0x87654321\nPQ_FORK_EPOCH: 0\n"
	require.NoError(t, os.WriteFile(path, []byte(content), 0o644))
	cfg, _, err := CustomConfig(path)
	require.NoError(t, err)
	require.Equal(t, PQVersion, cfg.GetCurrentStateVersion(0))
	require.Equal(t, uint32(0x87654321), cfg.GetForkVersionByVersion(PQVersion))
	require.Zero(t, cfg.GetForkEpochByVersion(PQVersion))
	require.Equal(t, VersionScheduleEntry{Epoch: 0, StateVersion: PQVersion}, cfg.ForkVersionSchedule[utils.Uint32ToBytes4(0x87654321)])
	require.EqualError(t, cfg.CheckForkSupport(), "PQ support is incomplete: PQ_FORK_EPOCH is scheduled at 0")
}

func TestHezeForkSchedule(t *testing.T) {
	cfg := MainnetBeaconConfig
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = 0
	cfg.GloasForkEpoch = 5
	cfg.HezeForkEpoch = 10
	cfg.InitializeForkSchedule()

	require.Equal(t, GloasVersion, cfg.GetCurrentStateVersion(9))
	require.Equal(t, HezeVersion, cfg.GetCurrentStateVersion(10))
	require.Equal(t, uint32(cfg.HezeForkVersion), cfg.GetForkVersionByVersion(HezeVersion))
	require.Equal(t, uint64(10), cfg.GetForkEpochByVersion(HezeVersion))

	entry, ok := cfg.ForkVersionSchedule[utils.Uint32ToBytes4(uint32(cfg.HezeForkVersion))]
	require.True(t, ok)
	require.Equal(t, VersionScheduleEntry{Epoch: 10, StateVersion: HezeVersion}, entry)

	require.NotPanics(t, func() {
		cfg.GetMinSlashingPenaltyQuotient(HezeVersion)
		cfg.GetProportionalSlashingMultiplier(HezeVersion)
		cfg.GetPenaltyQuotient(HezeVersion)
		cfg.MaxEffectiveBalanceForVersion(HezeVersion)
		cfg.MaxBlobsPerBlockByVersion(HezeVersion)
		cfg.BlobSidecarSubnetCountByVersion(HezeVersion)
		cfg.MaxRequestBlobSidecarsByVersion(HezeVersion)
	})
}

func TestForkSchemaMatchesSlotAcrossHeze(t *testing.T) {
	cfg := MainnetBeaconConfig
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = 0
	cfg.GloasForkEpoch = 1
	cfg.HezeForkEpoch = 2
	cfg.InitializeForkSchedule()
	spe := cfg.SlotsPerEpoch

	require.True(t, cfg.ForkSchemaMatchesSlot(spe, GloasVersion))
	require.True(t, cfg.ForkSchemaMatchesSlot(2*spe, HezeVersion))
	require.False(t, cfg.ForkSchemaMatchesSlot(2*spe, GloasVersion))
	require.False(t, cfg.ForkSchemaMatchesSlot(spe, HezeVersion))
	require.False(t, cfg.ForkSchemaMatchesSlot(spe, HighestStateVersion+1))
}

func TestCaplinConfigColumnRetentionFloor(t *testing.T) {
	beaconCfg := BeaconChainConfig{SlotsPerEpoch: 16, FuluForkEpoch: 100, MinEpochsForDataColumnSidecarsRequests: 4_096}
	specFloor := beaconCfg.DataColumnSidecarServeRangeStartSlot(5_000 * 16)
	tests := []struct {
		name string
		keep uint64
		head uint64
		want uint64
	}{
		{name: "at the first Fulu slot", head: 100 * 16, want: 100 * 16},
		{name: "unset uses the spec window", head: 5_000 * 16, want: specFloor},
		{name: "one window inside an epoch", keep: 4_096 * 16, head: 5_000*16 + 7, want: specFloor},
		{name: "head below keep", keep: 11, head: 10, want: 0},
		{name: "head equals keep", keep: 11, head: 11, want: 0},
		{name: "keep forever", keep: ^uint64(0), head: 11, want: 0},
		{name: "normal window", keep: 30, head: 100, want: 70},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			require.Equal(t, test.want, CaplinConfig{ColumnKeepSlots: test.keep}.ColumnRetentionFloor(&beaconCfg, test.head))
		})
	}
}

func TestCustomConfigChecksPQRegistrationRequestTypes(t *testing.T) {
	heze := forksThroughFulu + "GLOAS_FORK_EPOCH: 1\nHEZE_FORK_EPOCH: 2\n"
	for name, tc := range map[string]struct {
		yaml    string
		wantErr string
	}{
		"Mainnet values":                  {yaml: heze},
		"Equal":                           {yaml: heze + "VALIDATOR_PQ_REGISTRATION_REQUEST_TYPE: 0x05\nBUILDER_PQ_REGISTRATION_REQUEST_TYPE: 0x05\n", wantErr: "BUILDER_PQ_REGISTRATION_REQUEST_TYPE"},
		"Swapped":                         {yaml: heze + "VALIDATOR_PQ_REGISTRATION_REQUEST_TYPE: 0x06\nBUILDER_PQ_REGISTRATION_REQUEST_TYPE: 0x05\n", wantErr: "VALIDATOR_PQ_REGISTRATION_REQUEST_TYPE"},
		"Validator type is old":           {yaml: heze + "VALIDATOR_PQ_REGISTRATION_REQUEST_TYPE: 0x04\n", wantErr: "VALIDATOR_PQ_REGISTRATION_REQUEST_TYPE"},
		"Builder type is old":             {yaml: heze + "BUILDER_PQ_REGISTRATION_REQUEST_TYPE: 0x04\n", wantErr: "BUILDER_PQ_REGISTRATION_REQUEST_TYPE"},
		"Unscheduled Heze, bad":           {yaml: forksThroughFulu + "GLOAS_FORK_EPOCH: 1\nVALIDATOR_PQ_REGISTRATION_REQUEST_TYPE: 0x06\nBUILDER_PQ_REGISTRATION_REQUEST_TYPE: 0x05\n"},
		"Ascending pair, not execution's": {yaml: heze + "VALIDATOR_PQ_REGISTRATION_REQUEST_TYPE: 0x07\nBUILDER_PQ_REGISTRATION_REQUEST_TYPE: 0x08\n", wantErr: "VALIDATOR_PQ_REGISTRATION_REQUEST_TYPE"},
	} {
		t.Run(name, func(t *testing.T) {
			configPath := filepath.Join(t.TempDir(), "config.yaml")
			require.NoError(t, os.WriteFile(configPath, []byte(tc.yaml), 0o644))
			_, _, err := CustomConfig(configPath)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestAttesterSlashingsDisabledEpochOfBuiltInNetworks(t *testing.T) {
	for name, want := range map[string]uint64{
		networkname.Mainnet:  501248,
		networkname.Sepolia:  373880,
		networkname.Hoodi:    148672,
		networkname.Gnosis:   math.MaxUint64,
		networkname.Chiado:   math.MaxUint64,
		networkname.Bloatnet: math.MaxUint64,
	} {
		t.Run(name, func(t *testing.T) {
			_, cfg, _, err := GetConfigsByNetworkName(name)
			require.NoError(t, err)
			require.Equal(t, want, cfg.AttesterSlashingsDisabledEpoch)
			if want == math.MaxUint64 {
				require.False(t, cfg.AttesterSlashingsDisabled(math.MaxUint64))
				return
			}
			first := want * cfg.SlotsPerEpoch
			require.False(t, cfg.AttesterSlashingsDisabled(first-1))
			require.True(t, cfg.AttesterSlashingsDisabled(first))
		})
	}
}

func TestCustomConfigAttesterSlashingsDisabledEpoch(t *testing.T) {
	gloas := forksThroughFulu + "GLOAS_FORK_EPOCH: 10\n"
	for name, tc := range map[string]struct {
		yaml string
		want uint64
	}{
		"key":                       {yaml: gloas + "ATTESTER_SLASHINGS_DISABLED_EPOCH: 20\n", want: 20},
		"key before Gloas":          {yaml: gloas + "ATTESTER_SLASHINGS_DISABLED_EPOCH: 5\n", want: 5},
		"no key":                    {yaml: gloas, want: 10},
		"no key, Gloas unscheduled": {yaml: forksThroughFulu, want: math.MaxUint64},
		"null":                      {yaml: gloas + "ATTESTER_SLASHINGS_DISABLED_EPOCH: null\n", want: 10},
		"explicit never":            {yaml: forksThroughFulu + "GLOAS_FORK_EPOCH: 0\nATTESTER_SLASHINGS_DISABLED_EPOCH: 18446744073709551615\n", want: math.MaxUint64},
	} {
		t.Run(name, func(t *testing.T) {
			configPath := filepath.Join(t.TempDir(), "config.yaml")
			require.NoError(t, os.WriteFile(configPath, []byte(tc.yaml), 0o644))
			cfg, _, err := CustomConfig(configPath)
			require.NoError(t, err)
			require.Equal(t, tc.want, cfg.AttesterSlashingsDisabledEpoch)
		})
	}
}
