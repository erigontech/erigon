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
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/utils"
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

const devnet2ConfigPath = "testdata/pq-devnet-2/config.yaml"

func TestDevnet2Config(t *testing.T) {
	cfg, _, err := CustomConfig(devnet2ConfigPath)
	require.NoError(t, err)
	require.Equal(t, "mainnet", cfg.PresetBase)
	require.Zero(t, cfg.GloasForkEpoch)
	require.Equal(t, uint64(math.MaxUint64), cfg.HezeForkEpoch)
	require.Equal(t, uint64(math.MaxUint64), cfg.EIP8483ForkEpoch)
	require.Equal(t, ConfigForkVersion(0xa3000000), cfg.EIP8483ForkVersion)
	require.Zero(t, cfg.PQForkEpoch)
	version := cfg.GetCurrentStateVersion(0)
	require.Equal(t, PQVersion, version)
	require.Equal(t, uint32(0xe0770090), cfg.GetForkVersionByVersion(version))
	require.Equal(t, []uint64{1, 2, 4, 8, 16}, cfg.XCommitteeCounts)
}

func TestPQStartupGate(t *testing.T) {
	cfg, _, err := CustomConfig(devnet2ConfigPath)
	require.NoError(t, err)
	require.EqualError(t, cfg.CheckForkSupport(), "PQ support is incomplete")

	cfg.PQForkEpoch = math.MaxUint64
	cfg.EIP8483ForkEpoch = 5
	cfg.InitializeForkSchedule()
	require.EqualError(t, cfg.CheckForkSupport(), "PQ support is incomplete")

	for id, cfg := range BeaconConfigs {
		require.NoError(t, cfg.CheckForkSupport(), id)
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
				if other.Epoch <= epoch {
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
		"PQ":                  forksThroughFulu + "GLOAS_FORK_EPOCH: 5\nEIP8483_FORK_EPOCH: 7\nPQ_FORK_EPOCH: 9\n",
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
	cfg, _, err := CustomConfig(devnet2ConfigPath)
	require.NoError(t, err)
	requireForkWalkAgreesWithSchedule(t, &cfg)
}

func TestPQScheduleRejects(t *testing.T) {
	input, err := os.ReadFile(devnet2ConfigPath)
	require.NoError(t, err)
	const gloas, heze, eip, pq = "GLOAS_FORK_EPOCH", "HEZE_FORK_EPOCH", "EIP8483_FORK_EPOCH", "PQ_FORK_EPOCH"
	for _, tc := range []struct {
		name          string
		epochs        map[string]uint64
		first, second string
	}{
		{"PQWithoutEIP8483AfterGenesis", map[string]uint64{pq: 5}, pq, eip},
		{"PQBeforeEIP8483", map[string]uint64{eip: 5}, pq, eip},
		{"PQWithoutGloas", map[string]uint64{gloas: math.MaxUint64}, pq, gloas},
		{"PQBeforeGloas", map[string]uint64{gloas: 5}, pq, gloas},
		{"HezeWithPQ", map[string]uint64{heze: 0}, heze, pq},
		{"HezeWithEIP8483", map[string]uint64{heze: 0, eip: 0, pq: math.MaxUint64}, heze, eip},
		{"EIP8483WithoutGloas", map[string]uint64{gloas: math.MaxUint64, eip: 0, pq: math.MaxUint64}, eip, gloas},
		{"EIP8483BeforeGloas", map[string]uint64{gloas: 5, eip: 0, pq: math.MaxUint64}, eip, gloas},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lines := strings.Split(string(input), "\n")
			for i, line := range lines {
				key, _, _ := strings.Cut(line, ":")
				if epoch, ok := tc.epochs[key]; ok {
					lines[i] = fmt.Sprintf("%s: %d", key, epoch)
				}
			}
			path := filepath.Join(t.TempDir(), "config.yaml")
			require.NoError(t, os.WriteFile(path, []byte(strings.Join(lines, "\n")), 0o644))
			_, _, err := CustomConfig(path)
			require.ErrorContains(t, err, tc.first)
			require.ErrorContains(t, err, tc.second)
		})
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

func TestCustomConfigRejectsBaseRequestTypeMismatchWhenOnlyGloasScheduled(t *testing.T) {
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

func TestCustomConfigRejectsEIP8483RequestTypeMismatch(t *testing.T) {
	for _, key := range []string{"VALIDATOR_PQ_REGISTRATION_REQUEST_TYPE", "BUILDER_PQ_REGISTRATION_REQUEST_TYPE"} {
		t.Run(key, func(t *testing.T) {
			yamlContent := fmt.Sprintf(`
ALTAIR_FORK_EPOCH: 0
BELLATRIX_FORK_EPOCH: 0
CAPELLA_FORK_EPOCH: 0
DENEB_FORK_EPOCH: 0
ELECTRA_FORK_EPOCH: 0
FULU_FORK_EPOCH: 0
GLOAS_FORK_EPOCH: 0
EIP8483_FORK_EPOCH: 0
%s: 0x00
`, key)
			configPath := filepath.Join(t.TempDir(), "config.yaml")
			require.NoError(t, os.WriteFile(configPath, []byte(yamlContent), 0o644))

			_, _, err := CustomConfig(configPath)
			require.ErrorContains(t, err, key+" mismatch")
		})
	}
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
	yamlContent := `
GENESIS_SLOT: 64
GENESIS_EPOCH: 2
ALTAIR_FORK_EPOCH: 0
BELLATRIX_FORK_EPOCH: 0
CAPELLA_FORK_EPOCH: 0
DENEB_FORK_EPOCH: 0
ELECTRA_FORK_EPOCH: 0
FULU_FORK_EPOCH: 0
GLOAS_FORK_EPOCH: 0
`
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
	cfg := BeaconConfigs[chainspec.HoodiChainID]
	gloasSlot := cfg.GloasForkEpoch * cfg.SlotsPerEpoch
	require.True(t, cfg.ForkSchemaMatchesSlot(gloasSlot, GloasVersion))
	require.False(t, cfg.ForkSchemaMatchesSlot(gloasSlot, EIP8483Version))
	require.False(t, cfg.ForkSchemaMatchesSlot(gloasSlot, PQVersion))
}

// Mainnet keeps Gloas at FAR_FUTURE_EPOCH, so no slot maps to it and every
// Gloas-schema object is inconsistent whatever slot it claims.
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
	require.Equal(t, uint64(9_000_000), CaplinConfig{BlobsArchiveFromSlot: 9_000_000}.SnapshotBlobsFromSlot())
	require.Zero(t, CaplinConfig{BlobsArchiveFromSlot: 9_000_000, CustomConfigPath: "config.yaml"}.SnapshotBlobsFromSlot(),
		"a custom beacon config may widen the serving window the download filter cannot see")
	require.Zero(t, CaplinConfig{BlobsArchiveFromSlot: 9_000_000, CustomGenesisStatePath: "genesis.ssz"}.SnapshotBlobsFromSlot())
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

func TestPQForkSchedule(t *testing.T) {
	for _, tc := range []struct {
		name     string
		eipEpoch uint64
		pqEpoch  uint64
		atEpoch  uint64
		want     StateVersion
	}{
		{name: "gap", eipEpoch: 3, pqEpoch: 5, atEpoch: 2, want: GloasVersion},
		{name: "eip", eipEpoch: 3, pqEpoch: 5, atEpoch: 3, want: EIP8483Version},
		{name: "pq", eipEpoch: 3, pqEpoch: 5, atEpoch: 5, want: PQVersion},
		{name: "tie", eipEpoch: 3, pqEpoch: 3, atEpoch: 3, want: PQVersion},
	} {
		t.Run(tc.name, func(t *testing.T) {
			configPath := filepath.Join(t.TempDir(), "config.yaml")
			yamlContent := fmt.Sprintf(`
ALTAIR_FORK_EPOCH: 0
BELLATRIX_FORK_EPOCH: 0
CAPELLA_FORK_EPOCH: 0
DENEB_FORK_EPOCH: 0
ELECTRA_FORK_EPOCH: 0
FULU_FORK_EPOCH: 0
GLOAS_FORK_EPOCH: 0
EIP8483_FORK_EPOCH: %d
PQ_FORK_EPOCH: %d
`, tc.eipEpoch, tc.pqEpoch)
			require.NoError(t, os.WriteFile(configPath, []byte(yamlContent), 0o644))

			cfg, _, err := CustomConfig(configPath)
			require.NoError(t, err)
			require.Equal(t, tc.want, cfg.GetCurrentStateVersion(tc.atEpoch))
			for _, fork := range []struct {
				version StateVersion
				epoch   uint64
			}{
				{GloasVersion, 0},
				{EIP8483Version, tc.eipEpoch},
				{PQVersion, tc.pqEpoch},
			} {
				entry, ok := cfg.ForkVersionSchedule[utils.Uint32ToBytes4(cfg.GetForkVersionByVersion(fork.version))]
				require.True(t, ok)
				require.Equal(t, VersionScheduleEntry{Epoch: fork.epoch, StateVersion: fork.version}, entry)
			}
		})
	}
}

func TestPQConfigKeys(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "config.yaml")
	yamlContent := `
ALTAIR_FORK_EPOCH: 0
BELLATRIX_FORK_EPOCH: 0
CAPELLA_FORK_EPOCH: 0
DENEB_FORK_EPOCH: 0
ELECTRA_FORK_EPOCH: 0
FULU_FORK_EPOCH: 0
GLOAS_FORK_EPOCH: 0
EIP8483_FORK_VERSION: 0x12345678
EIP8483_FORK_EPOCH: 3
PQ_FORK_VERSION: 0x87654321
PQ_FORK_EPOCH: 5
UNREGISTERED_VALIDATOR_WITHDRAWABILITY_DELAY: 12345
AGGREGATION_CUTOFF_BPS: 4321
AGGREGATE_DUE_BPS_PQ: 5678
AGGREGATOR_DELAY_BPS: 321
X_MAX_COMMITTEE_COUNT_PER_SLOT: 12
X_COMMITTEE_COUNTS: [3, 5]
ATTESTATION_SUBNET_COUNT_PQ: 7
MAX_COMMITTEES_PER_SLOT_PQ: 12
MIN_ATTESTATION_INCLUSION_DELAY_PQ: 3
MAX_STARK_PROOF_SIZE: 999999
MAX_ATTESTATIONS_PQ: 11
MAX_VALIDATOR_PREREGISTRATION_REQUESTS_PER_PAYLOAD: 33
MAX_BUILDER_PREREGISTRATION_REQUESTS_PER_PAYLOAD: 5
PREREGISTRATIONS_LIMIT: 123
PREREGISTRATION_EXPIRY_EPOCHS: 77
MAX_VOLUNTARY_EXIT_REQUESTS_PER_PAYLOAD: 9
MAX_SIGNED_AGGREGATE_AND_PROOF_SIZE_PQ: 1000000
MAX_ATTESTER_SLASHING_SIZE_PQ: 2000000
MAX_SIGNED_EXECUTION_PAYLOAD_BID_SIZE_PQ: 123000
MAX_VALIDATOR_PQ_REGISTRATION_REQUESTS_PER_PAYLOAD: 99
MAX_BUILDER_PQ_REGISTRATION_REQUESTS_PER_PAYLOAD: 8
`
	require.NoError(t, os.WriteFile(configPath, []byte(yamlContent), 0o644))

	cfg, _, err := CustomConfig(configPath)
	require.NoError(t, err)
	require.Equal(t, ConfigForkVersion(0x12345678), cfg.EIP8483ForkVersion)
	require.Equal(t, uint64(3), cfg.EIP8483ForkEpoch)
	require.Equal(t, ConfigForkVersion(0x87654321), cfg.PQForkVersion)
	require.Equal(t, uint64(5), cfg.PQForkEpoch)
	require.Equal(t, uint64(12345), cfg.UnregisteredValidatorWithdrawabilityDelay)
	require.Equal(t, uint64(4321), cfg.AggregationCutoffBps)
	require.Equal(t, uint64(5678), cfg.AggregateDueBpsPq)
	require.Equal(t, uint64(321), cfg.AggregatorDelayBps)
	require.Equal(t, uint64(12), cfg.XMaxCommitteeCountPerSlot)
	require.Equal(t, []uint64{3, 5}, cfg.XCommitteeCounts)
	require.Equal(t, uint64(7), cfg.AttestationSubnetCountPq)
	require.Equal(t, uint64(12), cfg.MaxCommitteesPerSlotPq)
	require.Equal(t, uint64(3), cfg.MinAttestationInclusionDelayPq)
	require.Equal(t, uint64(999999), cfg.MaxStarkProofSize)
	require.Equal(t, uint64(11), cfg.MaxAttestationsPq)
	require.Equal(t, uint64(33), cfg.MaxValidatorPreregistrationRequestsPerPayload)
	require.Equal(t, uint64(5), cfg.MaxBuilderPreregistrationRequestsPerPayload)
	require.Equal(t, uint64(123), cfg.PreregistrationsLimit)
	require.Equal(t, uint64(77), cfg.PreregistrationExpiryEpochs)
	require.Equal(t, uint64(9), cfg.MaxVoluntaryExitRequestsPerPayload)
	require.Equal(t, uint64(1000000), cfg.MaxSignedAggregateAndProofSizePq)
	require.Equal(t, uint64(2000000), cfg.MaxAttesterSlashingSizePq)
	require.Equal(t, uint64(123000), cfg.MaxSignedExecutionPayloadBidSizePq)
	require.Equal(t, uint64(99), cfg.MaxValidatorPqRegistrationRequestsPerPayload)
	require.Equal(t, uint64(8), cfg.MaxBuilderPqRegistrationRequestsPerPayload)

	omittedPath := filepath.Join(t.TempDir(), "config.yaml")
	require.NoError(t, os.WriteFile(omittedPath, []byte("PQ_FORK_VERSION: 0x87654321\n"), 0o644))
	omitted, _, err := CustomConfig(omittedPath)
	require.NoError(t, err)
	require.Equal(t, uint64(math.MaxUint64), omitted.EIP8483ForkEpoch)
	require.Equal(t, uint64(math.MaxUint64), omitted.PQForkEpoch)

	mainnet := MainnetBeaconConfig
	require.Equal(t, ConfigForkVersion(0xe8483000), mainnet.EIP8483ForkVersion)
	require.Equal(t, ConfigForkVersion(0xe0000000), mainnet.PQForkVersion)
	require.Equal(t, uint64(16384), mainnet.UnregisteredValidatorWithdrawabilityDelay)
	require.Equal(t, uint64(4000), mainnet.AggregationCutoffBps)
	require.Equal(t, uint64(6000), mainnet.AggregateDueBpsPq)
	require.Equal(t, uint64(500), mainnet.AggregatorDelayBps)
	require.Equal(t, uint64(16), mainnet.XMaxCommitteeCountPerSlot)
	require.Empty(t, mainnet.XCommitteeCounts)
	require.Equal(t, uint64(16), mainnet.AttestationSubnetCountPq)
	require.Equal(t, uint64(16), mainnet.MaxCommitteesPerSlotPq)
	require.Equal(t, uint64(2), mainnet.MinAttestationInclusionDelayPq)
	require.Equal(t, uint64(1048576), mainnet.MaxStarkProofSize)
	require.Equal(t, uint64(16), mainnet.MaxAttestationsPq)
	require.Equal(t, uint64(64), mainnet.MaxValidatorPreregistrationRequestsPerPayload)
	require.Equal(t, uint64(4), mainnet.MaxBuilderPreregistrationRequestsPerPayload)
	require.Equal(t, uint64(524288), mainnet.PreregistrationsLimit)
	require.Equal(t, uint64(8192), mainnet.PreregistrationExpiryEpochs)
	require.Equal(t, uint64(16), mainnet.MaxVoluntaryExitRequestsPerPayload)
	require.Equal(t, uint64(1055231), mainnet.MaxSignedAggregateAndProofSizePq)
	require.Equal(t, uint64(2621720), mainnet.MaxAttesterSlashingSizePq)
	require.Equal(t, uint64(199240), mainnet.MaxSignedExecutionPayloadBidSizePq)
	require.Equal(t, uint64(1024), mainnet.MaxValidatorPqRegistrationRequestsPerPayload)
	require.Equal(t, uint64(16), mainnet.MaxBuilderPqRegistrationRequestsPerPayload)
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
