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
	"io"
	"math/big"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/ethapi"
	"github.com/erigontech/erigon/rpc/filters"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/rpccfg"
	"github.com/erigontech/erigon/rpc/rpchelper"
)

// TestBlockHashSelectorContracts pins, per endpoint family, the response to an
// unknown block hash and to a known hash that is not canonical.
func TestBlockHashSelectorContracts(t *testing.T) {
	base, m, _ := newOverlayAheadTestAPI(t)
	side := writeNonCanonicalTestBlock(t, m).Hash()
	unknown := common.Hash{0x77}
	eth := newEthApiForTest(base, m.DB, nil, nil)
	debugAPI := NewPrivateDebugAPI(base, m.DB, nil, &rpccfg.DebugApiConfig{})
	traceAPI := NewTraceAPI(base, m.DB, &rpccfg.TraceApiConfig{})

	type check func(t *testing.T, err error)
	var (
		logsNotFound check = func(t *testing.T, err error) { require.ErrorIs(t, err, errBlockHashNotFound) }
		emptyResult  check = func(t *testing.T, err error) {
			require.NoError(t, err, "an unknown hash is an empty result, not an error")
		}
		blockNotFound check = func(t *testing.T, err error) { require.ErrorAs(t, err, &rpc.BlockNotFoundErr{}) }
		nonCanonical  check = func(t *testing.T, err error) { require.ErrorAs(t, err, &rpchelper.NonCanonicalHashError{}) }
	)

	endpoints := []struct {
		name                  string
		call                  func(hash common.Hash) (any, error)
		unknown, nonCanonical check
	}{
		{"eth_getLogs", func(hash common.Hash) (any, error) {
			return logsOf(eth.GetLogs(m.Ctx, filters.FilterCriteria{BlockHash: &hash}))
		}, logsNotFound, logsNotFound},
		{"debug_accountAt", func(hash common.Hash) (any, error) {
			return debugAPI.AccountAt(m.Ctx, hash, 0, m.Address)
		}, emptyResult, func(t *testing.T, err error) { require.EqualError(t, err, "block hash is not canonical") }},
		{"debug_accountInfoAt", func(hash common.Hash) (any, error) {
			return debugAPI.AccountInfoAt(m.Ctx, rpc.BlockNumberOrHashWithHash(hash, false), 0, m.Address)
		}, blockNotFound, nonCanonical},
		{"debug_storageRangeAt", func(hash common.Hash) (any, error) {
			return debugAPI.StorageRangeAt(m.Ctx, rpc.BlockNumberOrHashWithHash(hash, true), 0, m.Address, nil, 1)
		}, emptyResult, nonCanonical},
		{"debug_accountRange", func(hash common.Hash) (any, error) {
			return debugAPI.AccountRange(m.Ctx, rpc.BlockNumberOrHashWithHash(hash, false), m.Address[:], 1, true, true, nil)
		}, blockNotFound, nonCanonical},
		{"trace_call", func(hash common.Hash) (any, error) {
			sel := rpc.BlockNumberOrHashWithHash(hash, false)
			return traceAPI.Call(m.Ctx, TraceCallParam{}, []string{TraceTypeTrace}, &sel, nil, nil)
		}, func(t *testing.T, err error) {
			require.ErrorAs(t, err, new(*rpc.ResourceNotFoundError))
		}, func(t *testing.T, err error) {
			var custom *rpc.CustomError
			require.ErrorAs(t, err, &custom)
			require.Equal(t, 4444, custom.Code)
		}},
		{"debug_traceCall", func(hash common.Hash) (any, error) {
			sel := rpc.BlockNumberOrHashWithHash(hash, false)
			return nil, debugAPI.TraceCall(m.Ctx, ethapi.CallArgs{}, &sel, nil, jsonstream.New(io.Discard))
		}, blockNotFound, nonCanonical},
		{"eth_getProof", func(hash common.Hash) (any, error) {
			sel := rpc.BlockNumberOrHashWithHash(hash, false)
			return eth.GetProof(m.Ctx, m.Address, nil, &sel)
		}, blockNotFound, nonCanonical},
		{"eth_getAccount", func(hash common.Hash) (any, error) {
			sel := rpc.BlockNumberOrHashWithHash(hash, false)
			return eth.GetAccount(m.Ctx, m.Address, &sel)
		}, blockNotFound, nonCanonical},
		{"eth_getAccountInfo", func(hash common.Hash) (any, error) {
			sel := rpc.BlockNumberOrHashWithHash(hash, false)
			return eth.GetAccountInfo(m.Ctx, m.Address, &sel)
		}, blockNotFound, nonCanonical},
		{"eth_getBalance", func(hash common.Hash) (any, error) {
			sel := rpc.BlockNumberOrHashWithHash(hash, false)
			return eth.GetBalance(m.Ctx, m.Address, &sel)
		}, blockNotFound, nonCanonical},
		{"eth_getWitness", func(hash common.Hash) (any, error) {
			return eth.GetWitness(m.Ctx, rpc.BlockNumberOrHashWithHash(hash, false))
		}, blockNotFound, nonCanonical},
		{"debug_executionWitness", func(hash common.Hash) (any, error) {
			tx, err := m.DB.BeginTemporalRo(m.Ctx)
			if err != nil {
				return nil, err
			}
			defer tx.Rollback()
			return debugAPI.resolveWitnessBlock(m.Ctx, tx, rpc.BlockNumberOrHashWithHash(hash, false))
		}, blockNotFound, nonCanonical},
		{"eth_simulateV1", func(hash common.Hash) (any, error) {
			return eth.SimulateV1(m.Ctx, SimulationRequest{BlockStateCalls: []SimulatedBlock{{}}}, new(rpc.BlockNumberOrHashWithHash(hash, false)))
		}, blockNotFound, nonCanonical},
		{"debug_intermediateRoots", func(hash common.Hash) (any, error) {
			return debugAPI.IntermediateRoots(m.Ctx, hash, nil)
		}, blockNotFound, nonCanonical},
	}

	for _, e := range endpoints {
		t.Run(e.name+"/unknown hash", func(t *testing.T) {
			res, err := e.call(unknown)
			e.unknown(t, err)
			if err == nil {
				require.Empty(t, res)
			}
		})
		t.Run(e.name+"/non-canonical hash", func(t *testing.T) {
			_, err := e.call(side)
			e.nonCanonical(t, err)
		})
	}
}

// TestPendingSelectorContracts covers the pending tag on the families that no
// other test pins: logs accept it as the newest block, debug state rejects it.
func TestPendingSelectorContracts(t *testing.T) {
	base, m, _ := newOverlayAheadTestAPI(t)
	pending := big.NewInt(rpc.PendingBlockNumber.Int64())

	t.Run("eth_getLogs", func(t *testing.T) {
		eth := newEthApiForTest(base, m.DB, nil, nil)
		getLogs := func(from, to *big.Int) error {
			_, err := logsOf(eth.GetLogs(m.Ctx, filters.FilterCriteria{FromBlock: from, ToBlock: to}))
			return err
		}
		head := big.NewInt(overlayRaceChainSize)
		require.NoError(t, getLogs(pending, head))
		require.NoError(t, getLogs(head, pending))
		require.ErrorContains(t, getLogs(pending, big.NewInt(overlayRaceChainSize-1)), "invalid block range")
	})

	t.Run("debug_accountInfoAt", func(t *testing.T) {
		debugAPI := NewPrivateDebugAPI(base, m.DB, nil, &rpccfg.DebugApiConfig{})
		_, err := debugAPI.AccountInfoAt(m.Ctx, rpc.BlockNumberOrHashWithNumber(rpc.PendingBlockNumber), 0, m.Address)
		require.ErrorIs(t, err, errPendingStateNotSupported)
	})

	t.Run("debug_accountRange", func(t *testing.T) {
		debugAPI := NewPrivateDebugAPI(base, m.DB, nil, &rpccfg.DebugApiConfig{})
		_, err := debugAPI.AccountRange(m.Ctx, rpc.BlockNumberOrHashWithNumber(rpc.PendingBlockNumber), m.Address[:], 1, true, true, nil)
		require.EqualError(t, err, "accountRange for pending block not supported")
	})
}
