// Copyright 2024 The Erigon Authors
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

package spectest

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/spectest/consensus_tests"
	"github.com/erigontech/erigon/cl/spectest/spectest"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/common/dbg"
)

func TestMain(m *testing.M) {
	if err := spectest.UsePreset(dbg.EnvString("ERIGON_CL_SPECTEST_PRESET", "mainnet")); err != nil {
		panic(err)
	}
	os.Exit(m.Run())
}

func fixturesDir() string {
	return filepath.Join("..", "..", "test-fixtures-cache", "cl_"+spectest.Preset, "tests")
}

func Test(t *testing.T) {
	// Skip when run as part of the broader test-all sweep; the dedicated
	// test-integration-caplin.yml workflow exercises this suite end-to-end
	// against the cl_mainnet fixtures. Avoids downloading ~677MB of
	// fixtures for every test-all run.
	if dbg.EnvBool("ERIGON_SKIP_CL_SPECTEST", false) {
		t.Skip("ERIGON_SKIP_CL_SPECTEST=true; consensus spec tests are covered by test-integration-caplin")
	}
	if clparams.GetBeaconConfig() == nil {
		clparams.InitGlobalStaticConfig(&clparams.MainnetBeaconConfig)
	}
	t.Run(spectest.Preset+"_config", testPresetConfig)
	if spectest.Preset == "mainnet" {
		t.Run("mainnet_gloas_gossip_time_rewind", testGloasGossipTimeRewind)
		t.Run("mainnet_gloas_gossip_failed_block_floor", testGloasGossipFailedBlockFloor)
	}
	spectest.RunCases(t, consensus_tests.TestFormats, transition.ValidatingMachine, os.DirFS(fixturesDir()))
}
