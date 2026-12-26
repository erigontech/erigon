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

package spectest

import (
	"fmt"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common/dbg"
)

var Preset = dbg.EnvString("ERIGON_CL_SPECTEST_PRESET", "mainnet")

func init() {
	switch Preset {
	case "mainnet":
	case "minimal":
		ApplyMinimalConfig(&clparams.MainnetBeaconConfig)
	default:
		panic(fmt.Sprintf("unknown ERIGON_CL_SPECTEST_PRESET %q", Preset))
	}
}

func ApplyMinimalConfig(cfg *clparams.BeaconChainConfig) {
	clparams.ApplyMinimalPreset(cfg)
	cfg.ConfigName = "minimal"
	cfg.TerminalTotalDifficulty = "115792089237316195423570985008687907853269984665640564039457584007913129638912"
	cfg.MinGenesisTime = 1578009600
	cfg.GenesisForkVersion = 0x00000001
	cfg.AltairForkVersion = 0x01000001
	cfg.BellatrixForkVersion = 0x02000001
	cfg.CapellaForkVersion = 0x03000001
	cfg.DenebForkVersion = 0x04000001
	cfg.ElectraForkVersion = 0x05000001
	cfg.FuluForkVersion = 0x06000001
	cfg.GloasForkVersion = 0x07000001
	cfg.HezeForkVersion = 0x08000001
	cfg.IzarForkVersion = 0x09000001
	cfg.ShardCommitteePeriod = 64
	cfg.MinBuilderWithdrawabilityDelay = 2
	cfg.MinPerEpochChurnLimit = 2
	cfg.ChurnLimitQuotient = 32
	cfg.MaxPerEpochActivationChurnLimit = 4
	cfg.MinPerEpochChurnLimitElectra = 64_000_000_000
	cfg.MaxPerEpochActivationExitChurnLimit = 128_000_000_000
	cfg.ChurnLimitQuotientGloas = 16
	cfg.ConsolidationChurnLimitQuotient = 32
	cfg.MaxPerEpochActivationChurnLimitGloas = 128_000_000_000
	cfg.DepositChainID = 5
	cfg.DepositNetworkID = 5
	cfg.DepositContractAddress = "0x1234567890123456789012345678901234567890"
	cfg.BlobSchedule = []clparams.BlobParameters{}
	cfg.InitializeForkSchedule()
}
