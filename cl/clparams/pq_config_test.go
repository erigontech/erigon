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
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/utils"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
)

func TestPQVersionFollowsHeze(t *testing.T) {
	require.True(t, PQVersion.After(HezeVersion))
	require.Equal(t, HighestStateVersion, PQVersion)
	require.Equal(t, "pq", PQVersion.String())
	v, err := StringToClVersion("pq")
	require.NoError(t, err)
	require.Equal(t, PQVersion, v)
}

func TestCustomConfigLoadsPQDevnetConfig(t *testing.T) {
	cfg, _, err := CustomConfig(filepath.Join("testdata", "pq_devnet_config.yaml"))
	require.NoError(t, err)

	require.Equal(t, ConfigForkVersion(0xe0770090), cfg.PQForkVersion)
	require.Equal(t, uint64(0), cfg.PQForkEpoch)
	require.Equal(t, uint64(16384), cfg.UnregisteredValidatorWithdrawabilityDelay)
	require.Equal(t, uint64(16), cfg.AttestationSubnetCountPQ)
	require.Equal(t, uint64(4000), cfg.AggregationCutoffBps)
	require.Equal(t, uint64(6000), cfg.AggregateDueBpsPQ)
	require.Equal(t, uint64(500), cfg.AggregatorDelayBps)
	require.Equal(t, uint64(16), cfg.XMaxCommitteeCountPerSlot)
	require.Equal(t, []uint64{1, 2, 4, 8, 16}, cfg.XCommitteeCounts)
	require.Equal(t, uint64(4096), cfg.MinTransactionGas)
	require.Equal(t, uint64(8192), cfg.PreregistrationExpiryEpochs)
	require.Equal(t, uint64(708091750), cfg.DepositChainID)
	require.Equal(t, uint64(65536), cfg.MinGenesisActiveValidatorCount)

	require.Equal(t, PQVersion, cfg.GetCurrentStateVersion(0))
	require.Equal(t, uint32(0xe0770090), cfg.GetForkVersionByVersion(PQVersion))
	require.Equal(t, uint64(0), cfg.GetForkEpochByVersion(PQVersion))
	require.Equal(t, VersionScheduleEntry{0, PQVersion}, cfg.ForkVersionSchedule[utils.Uint32ToBytes4(0xe0770090)])
}

func TestPQForkScheduleSharedVersion(t *testing.T) {
	cfg := MainnetBeaconConfig
	cfg.GloasForkEpoch = cfg.FuluForkEpoch + 1
	cfg.HezeForkEpoch = cfg.GloasForkEpoch + 1
	cfg.FarFutureEpoch = cfg.HezeForkEpoch
	cfg.PQForkVersion = cfg.HezeForkVersion
	cfg.BlobSchedule = nil
	key := utils.Uint32ToBytes4(uint32(cfg.HezeForkVersion))

	t.Run("unscheduled PQ", func(t *testing.T) {
		cfg.InitializeForkSchedule()
		require.Equal(t, VersionScheduleEntry{cfg.HezeForkEpoch, HezeVersion}, cfg.ForkVersionSchedule[key])
	})
	t.Run("simultaneous PQ", func(t *testing.T) {
		cfg.PQForkEpoch = cfg.HezeForkEpoch
		cfg.InitializeForkSchedule()
		require.Equal(t, VersionScheduleEntry{cfg.PQForkEpoch, PQVersion}, cfg.ForkVersionSchedule[key])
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
	require.Equal(t, uint64(512), cfg.PtcSizeForVersion(HezeVersion))
	require.Equal(t, uint64(32), cfg.PtcSizeForVersion(PQVersion))
	require.Equal(t, uint64(16), cfg.MaxCommitteesPerSlotPQ)
	require.Equal(t, uint64(2), cfg.MinAttestationInclusionDelayPQ)
	require.Equal(t, uint64(1<<20), cfg.MaxStarkProofSize)
	require.Equal(t, uint64(16), cfg.MaxAttestationsPQ)
	require.Equal(t, uint64(64), cfg.MaxValidatorPreregistrationRequestsPerPayload)
	require.Equal(t, uint64(4), cfg.MaxBuilderPreregistrationRequestsPerPayload)
	require.Equal(t, uint64(16), cfg.MaxVoluntaryExitRequestsPerPayload)
	require.Equal(t, uint64(8192), cfg.PreregistrationExpiryEpochs)
	require.Equal(t, uint64(math.MaxUint64), cfg.PQForkEpoch)
	require.Empty(t, cfg.XCommitteeCounts)

	ApplyMinimalPreset(&cfg)
	require.Equal(t, uint64(16), cfg.PtcSizeForVersion(HezeVersion))
	require.Equal(t, uint64(8), cfg.PtcSizeForVersion(PQVersion))
	require.Equal(t, uint64(4), cfg.MaxCommitteesPerSlotPQ)
	require.Equal(t, uint64(4), cfg.XMaxCommitteeCountPerSlot)
	require.Equal(t, uint64(8), cfg.PreregistrationExpiryEpochs)
}

func TestCustomConfigPQCommitteeSize(t *testing.T) {
	cfg, err := loadConfigString(t, pqAtGenesis+"PTC_SIZE: 128\nPTC_SIZE_PQ: 16\n")
	require.NoError(t, err)
	require.Equal(t, uint64(128), cfg.PtcSizeForVersion(GloasVersion))
	require.Equal(t, uint64(16), cfg.PtcSizeForVersion(PQVersion))

	cfg, err = loadConfigString(t, allForksBeforePQAtGenesis+"PQ_FORK_EPOCH: 1\nPTC_SIZE: 16\nPTC_SIZE_PQ: 16\n")
	require.NoError(t, err)
	require.Equal(t, cfg.PtcSize, cfg.PtcSizeForVersion(PQVersion))

	_, err = loadConfigString(t, allForksBeforePQAtGenesis+"PTC_SIZE_PQ: 0\n")
	require.NoError(t, err)
}

const pqAtGenesis = allForksBeforePQAtGenesis + "PQ_FORK_EPOCH: 0\n"

func loadConfigString(t *testing.T, content string) (BeaconChainConfig, error) {
	t.Helper()
	configPath := filepath.Join(t.TempDir(), "config.yaml")
	require.NoError(t, os.WriteFile(configPath, []byte(content), 0o644))
	cfg, _, err := CustomConfig(configPath)
	return cfg, err
}

func TestCustomConfigPQRequiresHeze(t *testing.T) {
	_, err := loadConfigString(t, strings.TrimSuffix(allForksBeforePQAtGenesis, "HEZE_FORK_EPOCH: 0\n")+"PQ_FORK_EPOCH: 5\n")
	require.ErrorContains(t, err, "PQ_FORK_EPOCH requires HEZE_FORK_EPOCH")
}

func TestCustomConfigZeroEpochLength(t *testing.T) {
	_, err := loadConfigString(t, pqAtGenesis+"SLOTS_PER_EPOCH: 0\n")
	require.ErrorContains(t, err, "SLOTS_PER_EPOCH")
}

func TestCustomConfigCommitteeCountsDisabled(t *testing.T) {
	for _, content := range []string{pqAtGenesis, pqAtGenesis + "X_COMMITTEE_COUNTS: []\n"} {
		cfg, err := loadConfigString(t, content)
		require.NoError(t, err)
		require.Empty(t, cfg.XCommitteeCounts)
	}
}

func TestCustomConfigKeepsCommitteeCountsOrder(t *testing.T) {
	cfg, err := loadConfigString(t, pqAtGenesis+"X_COMMITTEE_COUNTS: [16, 1, 4]\n")
	require.NoError(t, err)
	require.Equal(t, []uint64{16, 1, 4}, cfg.XCommitteeCounts)
}

func TestCustomConfigRejectsInvalidCommitteeCounts(t *testing.T) {
	for _, test := range []struct{ name, content, err string }{
		{"zero PQ committee", pqAtGenesis + "PTC_SIZE_PQ: 0\n", "PTC_SIZE_PQ"},
		{"PQ committee exceeds predecessor", allForksBeforePQAtGenesis + "PQ_FORK_EPOCH: 1\nPTC_SIZE: 16\nPTC_SIZE_PQ: 32\n", "PTC_SIZE_PQ"},
		{"not a power of two", pqAtGenesis + "X_COMMITTEE_COUNTS: [2, 3]\n", "power of two"},
		{"zero", pqAtGenesis + "X_COMMITTEE_COUNTS: [0]\n", "power of two"},
		{"duplicate", pqAtGenesis + "X_COMMITTEE_COUNTS: [2, 1, 2]\n", "distinct"},
		{"above cap", pqAtGenesis + "X_MAX_COMMITTEE_COUNT_PER_SLOT: 8\nX_COMMITTEE_COUNTS: [16]\n", "X_MAX_COMMITTEE_COUNT_PER_SLOT"},
		{"negative", pqAtGenesis + "X_COMMITTEE_COUNTS: [-1]\n", ""},
		{"not an integer", pqAtGenesis + "X_COMMITTEE_COUNTS: [a]\n", ""},
		{"not a list", pqAtGenesis + "X_COMMITTEE_COUNTS: 4\n", ""},
		{"pq fork after genesis", allForksBeforePQAtGenesis + "PQ_FORK_EPOCH: 1\nX_COMMITTEE_COUNTS: [1]\n", "PQ_FORK_EPOCH"},
		{"pq fork unscheduled", allForksBeforePQAtGenesis + "X_COMMITTEE_COUNTS: [1]\n", "PQ_FORK_EPOCH"},
		{"zero cap", pqAtGenesis + "X_MAX_COMMITTEE_COUNT_PER_SLOT: 0\n", "X_MAX_COMMITTEE_COUNT_PER_SLOT"},
		{"cap above preset", pqAtGenesis + "X_MAX_COMMITTEE_COUNT_PER_SLOT: 17\n", "MAX_COMMITTEES_PER_SLOT_PQ"},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := loadConfigString(t, test.content)
			require.Error(t, err)
			require.ErrorContains(t, err, test.err)
		})
	}
}

const allForksBeforePQAtGenesis = `
ALTAIR_FORK_EPOCH: 0
BELLATRIX_FORK_EPOCH: 0
CAPELLA_FORK_EPOCH: 0
DENEB_FORK_EPOCH: 0
ELECTRA_FORK_EPOCH: 0
FULU_FORK_EPOCH: 0
GLOAS_FORK_EPOCH: 0
HEZE_FORK_EPOCH: 0
`

func TestCommitteeCountPerSlotRotation(t *testing.T) {
	cfg, err := loadConfigString(t, pqAtGenesis+"X_COMMITTEE_COUNTS: [16, 8, 4, 2, 1]\n")
	require.NoError(t, err)

	const activeValidators = 65536
	for _, tc := range []struct{ epoch, want uint64 }{
		{0, 16}, {7, 16}, {8, 8}, {15, 8}, {16, 4}, {24, 2}, {32, 1}, {39, 1}, {40, 16}, {48, 8},
	} {
		require.Equal(t, tc.want, cfg.CommitteeCountPerSlot(PQVersion, tc.epoch, activeValidators), "epoch %d", tc.epoch)
	}
	require.Equal(t, uint64(64), cfg.CommitteeCountPerSlot(GloasVersion, 32, 64*32*128))
}

func TestCommitteeCountPerSlotStaticCap(t *testing.T) {
	for _, tc := range []struct{ activeValidators, maxCount, want uint64 }{
		{4096, 16, 1}, {16384, 16, 4}, {16384, 1, 1}, {65536, 16, 16}, {65536, 4, 4}, {65536, 1, 1}, {100, 16, 1},
	} {
		cfg := MainnetBeaconConfig
		cfg.XMaxCommitteeCountPerSlot = tc.maxCount
		require.Equal(t, tc.want, cfg.CommitteeCountPerSlot(PQVersion, 5, tc.activeValidators), "%d validators, cap %d", tc.activeValidators, tc.maxCount)
	}
}

func TestValidateCommitteeCountsAtGenesis(t *testing.T) {
	for _, tc := range []struct {
		name             string
		counts           []uint64
		activeValidators uint64
		err              string
	}{
		{"disabled", nil, 1, ""},
		{"devnet-2", []uint64{1, 2, 4, 8, 16}, 65536, ""},
		{"spec example", []uint64{2, 1}, 8192, ""},
		{"above active set limit", []uint64{4}, 8192, "at most 2"},
		{"too few validators", []uint64{1}, 16, "cannot fill"},
		{"committees too large", []uint64{1}, 32*2048 + 1, "MAX_VALIDATORS_PER_COMMITTEE"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := MainnetBeaconConfig
			cfg.XCommitteeCounts = tc.counts
			err := cfg.ValidateCommitteeCountsAtGenesis(tc.activeValidators)
			if tc.err == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.err)
		})
	}
}

func TestAttestationSubnetCountAtEpoch(t *testing.T) {
	network := NetworkConfigs[chainspec.MainnetChainID]
	cfg := MainnetBeaconConfig
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch = 0, 0, 0, 0
	cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch, cfg.HezeForkEpoch, cfg.PQForkEpoch = 0, 0, 0, 1, 5
	require.Equal(t, network.AttestationSubnetCount, cfg.AttestationSubnetCountAtEpoch(4, &network))
	require.Equal(t, uint64(16), cfg.AttestationSubnetCountAtEpoch(5, &network))
}

func TestAggregatorTimesByPosition(t *testing.T) {
	cfg := MainnetBeaconConfig
	// The spec validator.md table for 12-second slots.
	for position, want := range []struct{ cutoff, due uint64 }{{4800, 7200}, {5400, 7800}, {6000, 8400}, {6600, 9000}} {
		require.Equal(t, want.cutoff, cfg.AggregationCutoffMs(uint64(position)))
		require.Equal(t, want.due, cfg.AggregateDueMsPQ(uint64(position)))
	}
}
