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

package jsonrpc

import (
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cmd/rpcdaemon/cli/httpcfg"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/rpc/gasprice/gaspricecfg"
	"github.com/erigontech/erigon/rpc/rpccfg"
)

// eth_gasPrice must sample with the oracle settings the node was configured
// with (--gpo.blocks, --gpo.percentile), not with the built-in defaults.
// Block i of the test chain holds one transaction paying i GWei.
func TestGasPriceUsesConfiguredOracleSettings(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	withGPO := func(blocks, percentile int) *gaspricecfg.Config {
		gpo := ethconfig.Defaults.GPO
		gpo.Blocks, gpo.Percentile = blocks, percentile
		return &gpo
	}
	cases := []struct {
		name     string
		gpo      *gaspricecfg.Config
		wantGwei uint64
	}{
		// Defaults: 20 blocks (11-30) plus 10 sparse extension blocks (1-10),
		// 30 prices, 60th percentile -> index 17 -> 18 GWei.
		{name: "unset uses defaults", gpo: nil, wantGwei: 18},
		// 2 blocks (30, 29) plus 2 sparse extension blocks (28, 27).
		{name: "blocks 2 percentile 0", gpo: withGPO(2, 0), wantGwei: 27},
		{name: "blocks 2 percentile 100", gpo: withGPO(2, 100), wantGwei: 30},
	}
	m := createGasPriceTestKV(t, chain.TestChainBerlinConfig, 30)
	defer m.DB.Close()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &rpccfg.EthApiConfig{GasCap: 5000000, GasPriceOracle: tc.gpo}
			api := NewEthAPI(newBaseApiForTest(m), m.DB, nil, nil, nil, cfg, log.New())
			price, err := api.GasPrice(t.Context())
			require.NoError(t, err)
			require.Equal(t, uint256.NewInt(tc.wantGwei*common.GWei), (*uint256.Int)(price))
			tip, err := api.MaxPriorityFeePerGas(t.Context())
			require.NoError(t, err)
			require.Equal(t, uint256.NewInt(tc.wantGwei*common.GWei), (*uint256.Int)(tip))
		})
	}
}

func TestNewEthApiConfigCarriesGasPriceOracle(t *testing.T) {
	gpo := ethconfig.Defaults.GPO
	gpo.Blocks, gpo.Percentile = 7, 33
	require.Same(t, &gpo, NewEthApiConfig(&httpcfg.HttpCfg{GasPriceOracle: &gpo}).GasPriceOracle)
	require.Nil(t, NewEthApiConfig(&httpcfg.HttpCfg{}).GasPriceOracle)
}
