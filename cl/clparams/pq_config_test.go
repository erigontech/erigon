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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/utils"
)

func TestPQVersionSitsBetweenGloasAndHeze(t *testing.T) {
	require.True(t, PQVersion.After(GloasVersion))
	require.True(t, PQVersion.Before(HezeVersion))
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
	require.Equal(t, ConfigForkVersion(0xa3000000), cfg.EIP8483ForkVersion)
	require.Equal(t, uint64(math.MaxUint64), cfg.EIP8483ForkEpoch)
	require.Equal(t, uint64(8192), cfg.PreregistrationExpiryEpochs)
	require.Equal(t, uint64(708091750), cfg.DepositChainID)
	require.Equal(t, uint64(65536), cfg.MinGenesisActiveValidatorCount)

	require.Equal(t, PQVersion, cfg.GetCurrentStateVersion(0))
	require.Equal(t, uint32(0xe0770090), cfg.GetForkVersionByVersion(PQVersion))
	require.Equal(t, uint64(0), cfg.GetForkEpochByVersion(PQVersion))
	require.Equal(t, VersionScheduleEntry{0, PQVersion}, cfg.ForkVersionSchedule[utils.Uint32ToBytes4(0xe0770090)])
	require.NotContains(t, cfg.ForkVersionSchedule, utils.Uint32ToBytes4(0xa3000000))
}

func TestPQPresetDefaults(t *testing.T) {
	cfg := MainnetBeaconConfig
	require.Equal(t, uint64(16), cfg.MaxCommitteesPerSlotPQ)
	require.Equal(t, uint64(2), cfg.MinAttestationInclusionDelayPQ)
	require.Equal(t, uint64(1<<20), cfg.MaxStarkProofSize)
	require.Equal(t, uint64(16), cfg.MaxAttestationsPQ)
	require.Equal(t, uint64(64), cfg.MaxValidatorPreregistrationRequestsPerPayload)
	require.Equal(t, uint64(4), cfg.MaxBuilderPreregistrationRequestsPerPayload)
	require.Equal(t, uint64(16), cfg.MaxVoluntaryExitRequestsPerPayload)
	require.Equal(t, uint64(8192), cfg.PreregistrationExpiryEpochs)
	require.Equal(t, uint64(math.MaxUint64), cfg.PQForkEpoch)
	require.Equal(t, ConfigForkVersion(0xe8483000), cfg.EIP8483ForkVersion)
	require.Equal(t, uint64(math.MaxUint64), cfg.EIP8483ForkEpoch)
	require.Empty(t, cfg.XCommitteeCounts)

	ApplyMinimalPreset(&cfg)
	require.Equal(t, uint64(4), cfg.MaxCommitteesPerSlotPQ)
	require.Equal(t, uint64(4), cfg.XMaxCommitteeCountPerSlot)
	require.Equal(t, uint64(8), cfg.PreregistrationExpiryEpochs)
}

const pqAtGenesis = allForksBeforePQAtGenesis + "PQ_FORK_EPOCH: 0\n"

func loadConfigString(t *testing.T, content string) (BeaconChainConfig, error) {
	t.Helper()
	configPath := filepath.Join(t.TempDir(), "config.yaml")
	require.NoError(t, os.WriteFile(configPath, []byte(content), 0o644))
	cfg, _, err := CustomConfig(configPath)
	return cfg, err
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
`

func TestCustomConfigUnsetPQForkIsFarFuture(t *testing.T) {
	cfg, err := loadConfigString(t, allForksBeforePQAtGenesis)
	require.NoError(t, err)
	require.Equal(t, uint64(math.MaxUint64), cfg.PQForkEpoch)
	require.Equal(t, GloasVersion, cfg.GetCurrentStateVersion(0))
}
