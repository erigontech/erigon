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

	require.Equal(t, ConfigForkVersion(0xe0132629), cfg.PQForkVersion)
	require.Equal(t, uint64(0), cfg.PQForkEpoch)
	require.Equal(t, uint64(16384), cfg.UnregisteredValidatorWithdrawabilityDelay)
	require.Equal(t, uint64(16), cfg.AttestationSubnetCountPQ)
	require.Equal(t, uint64(4000), cfg.AggregationCutoffBps)
	require.Equal(t, uint64(6000), cfg.AggregateDueBpsPQ)
	require.Equal(t, uint64(500), cfg.AggregatorDelayBps)
	require.Equal(t, uint64(16), cfg.XMaxCommitteeCountPerSlot)

	require.Equal(t, PQVersion, cfg.GetCurrentStateVersion(0))
	require.Equal(t, uint32(0xe0132629), cfg.GetForkVersionByVersion(PQVersion))
	require.Equal(t, uint64(0), cfg.GetForkEpochByVersion(PQVersion))
	require.Equal(t, VersionScheduleEntry{0, PQVersion}, cfg.ForkVersionSchedule[utils.Uint32ToBytes4(0xe0132629)])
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
	require.Equal(t, uint64(math.MaxUint64), cfg.PQForkEpoch)

	ApplyMinimalPreset(&cfg)
	require.Equal(t, uint64(4), cfg.MaxCommitteesPerSlotPQ)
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
	configPath := filepath.Join(t.TempDir(), "config.yaml")
	require.NoError(t, os.WriteFile(configPath, []byte(allForksBeforePQAtGenesis), 0o644))

	cfg, _, err := CustomConfig(configPath)
	require.NoError(t, err)
	require.Equal(t, uint64(math.MaxUint64), cfg.PQForkEpoch)
	require.Equal(t, GloasVersion, cfg.GetCurrentStateVersion(0))
}
