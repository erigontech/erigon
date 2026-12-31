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
	"context"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/rawdb"
	dbstate "github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/internal/commitmenttest"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/ethapi"
	"github.com/erigontech/erigon/rpc/rpchelper"
)

func pbinSimulationCall(n uint64) SimulatedBlock {
	from := common.HexToAddress("0x71562b71999873db5b286df957af199ec94617f7")
	to := common.HexToAddress("0x1000000000000000000000000000000000000001")
	gas := hexutil.Uint64(2_000_000)
	time := hexutil.Uint64(n * 10)
	value := common.BigToHash(uint256.NewInt(n).ToBig())
	data := hexutil.Bytes(value[:])
	return SimulatedBlock{BlockOverrides: &ethapi.BlockOverrides{Time: &time}, Calls: []ethapi.CallArgs{{From: &from, To: &to, Gas: &gas, Value: (*hexutil.U256)(uint256.NewInt(1)), Input: &data}}}
}

func pbinSimulationStorageCall(n uint64) SimulatedBlock {
	return pbinSimulationCall(n)
}

func pbinSimulationNoopCall(n uint64) SimulatedBlock {
	call := pbinSimulationCall(n)
	call.Calls = nil
	return call
}

func TestPBinBinOnlySimulation(t *testing.T) {
	_, m := pbinWitnessFixture(t, 0)
	blocks := []SimulatedBlock{pbinSimulationCall(2), pbinSimulationCall(3), pbinSimulationCall(4)}
	for _, history := range []bool{true, false} {
		require.NoError(t, m.DB.Update(t.Context(), func(tx kv.RwTx) error { return rawdb.WriteDBCommitmentHistoryEnabled(tx, history) }))
		api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
		result, err := api.SimulateV1(t.Context(), SimulationRequest{BlockStateCalls: blocks}, new(rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(1))))
		require.NoError(t, err)
		require.Len(t, result, len(blocks))
		require.NoError(t, m.DB.View(t.Context(), func(tx kv.Tx) error {
			for i, block := range result {
				require.Equal(t, rawdb.ReadHeaderByNumber(tx, uint64(i)+2).Root, block.StateRoot, "commitment history %v, block %d", history, i+2)
			}
			return nil
		}))
	}
	assertPBinEngineIdentity(t, m.DB, kv.CommitmentDomain)
}

type pbinReplayTx struct {
	kv.TemporalTx
	t *testing.T
}

func (tx pbinReplayTx) GetAsOf(d kv.Domain, key []byte, ts uint64) ([]byte, bool, error) {
	tx.t.Helper()
	require.NotEqual(tx.t, kv.CommitmentDomain, d, "replay must read trie branches from its temporary database")
	return tx.TemporalTx.GetAsOf(d, key, ts)
}

func TestPBinReplayFromPlainHistory(t *testing.T) {
	_, m := pbinWitnessFixture(t, 0)
	tx, err := m.DB.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	replay := rpchelper.NewCommitmentReplay(m.Dirs, rawdbv3.TxNums, log.New())
	root, err := replay.ComputeCustomCommitmentFromStateHistory(t.Context(), pbinReplayTx{tx, t}, 2, func(_ context.Context, _ kv.TemporalTx, sd *execctx.SharedDomains) ([]byte, error) {
		return sd.GetCommitmentCtx().Trie().RootHash()
	})
	require.NoError(t, err)
	require.Equal(t, rawdb.ReadHeaderByNumber(tx, 2).Root, common.BytesToHash(root))
}

func TestPBinSimulationStorageReplacement(t *testing.T) {
	contract := accounts.InternAddress(common.HexToAddress("0x1000000000000000000000000000000000000001"))
	for _, chain := range []struct {
		name       string
		activation uint64
	}{{"binary", 0}, {"dual", 30}} {
		t.Run(chain.name, func(t *testing.T) {
			_, m := pbinWitnessFixture(t, chain.activation)
			for _, tc := range []struct {
				name    string
				base    rpc.BlockNumber
				history bool
			}{{"latest", rpc.LatestBlockNumber, true}, {"historical", 3, true}, {"replay", 3, false}} {
				t.Run(tc.name, func(t *testing.T) {
					require.NoError(t, m.DB.Update(t.Context(), func(tx kv.RwTx) error { return rawdb.WriteDBCommitmentHistoryEnabled(tx, tc.history) }))
					api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
					simulate := func(override ethapi.Account) common.Hash {
						block := SimulatedBlock{StateOverrides: &ethapi.StateOverrides{contract: override}}
						result, err := api.SimulateV1(t.Context(), SimulationRequest{BlockStateCalls: []SimulatedBlock{block}}, new(rpc.BlockNumberOrHashWithNumber(tc.base)))
						require.NoError(t, err)
						require.Len(t, result, 1)
						return result[0].StateRoot
					}
					want := simulate(ethapi.Account{StateDiff: &map[common.Hash]common.Hash{{}: {}}})
					require.NotEqual(t, simulate(ethapi.Account{}), want)
					require.Equal(t, want, simulate(ethapi.Account{State: &map[common.Hash]common.Hash{}}))
				})
			}
		})
	}
}

func TestPBinDualSimulation(t *testing.T) {
	_, m := pbinWitnessFixture(t, 30)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	call := pbinSimulationCall
	for _, tc := range []struct {
		name   string
		base   uint64
		blocks []SimulatedBlock
	}{
		{"post_activation", 3, []SimulatedBlock{call(4)}},
		{"cross_activation", 1, []SimulatedBlock{call(2), call(3), call(4)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result, err := api.SimulateV1(t.Context(), SimulationRequest{BlockStateCalls: tc.blocks}, new(rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(tc.base))))
			require.NoError(t, err)
			require.Len(t, result, len(tc.blocks))
			require.NoError(t, m.DB.View(t.Context(), func(tx kv.Tx) error {
				for i, block := range result {
					calls := block.Calls
					require.Equal(t, hexutil.Uint64(1), calls[0].Status)
					require.Equal(t, rawdb.ReadHeaderByNumber(tx, tc.base+uint64(i)+1).Root, block.StateRoot)
				}
				return nil
			}))
		})
	}
	t.Run("without_commitment_history", func(t *testing.T) {
		request := func() SimulationRequest {
			first := call(2)
			recipient := common.HexToAddress("0x2000000000000000000000000000000000000002")
			first.Calls[0].To = &recipient
			first.Calls[0].Input = nil
			return SimulationRequest{BlockStateCalls: []SimulatedBlock{first, call(3)}}
		}
		selector := rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(1))
		expected, err := api.SimulateV1(t.Context(), request(), &selector)
		require.NoError(t, err)
		require.NoError(t, m.DB.Update(t.Context(), func(tx kv.RwTx) error { return rawdb.WriteDBCommitmentHistoryEnabled(tx, false) }))
		t.Cleanup(func() {
			require.NoError(t, m.DB.Update(context.Background(), func(tx kv.RwTx) error { return rawdb.WriteDBCommitmentHistoryEnabled(tx, true) }))
		})
		replayAPI := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
		result, err := replayAPI.SimulateV1(t.Context(), SimulationRequest{BlockStateCalls: []SimulatedBlock{call(4)}}, new(rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(3))))
		require.NoError(t, err)
		require.NoError(t, m.DB.View(t.Context(), func(tx kv.Tx) error {
			require.Equal(t, rawdb.ReadHeaderByNumber(tx, 4).Root, result[0].StateRoot)
			return nil
		}))
		actual, err := replayAPI.SimulateV1(t.Context(), request(), &selector)
		require.NoError(t, err)
		for i := range expected {
			require.Equal(t, expected[i].StateRoot, actual[i].StateRoot)
		}
	})

	t.Run("frozen_hex", func(t *testing.T) {
		cases := []struct {
			name   string
			base   rpc.BlockNumber
			blocks []SimulatedBlock
		}{
			{"latest", rpc.LatestBlockNumber, []SimulatedBlock{call(5)}},
			{"pre_activation", 1, []SimulatedBlock{call(2)}},
			{"cross_activation", 1, []SimulatedBlock{call(2), call(3), call(4)}},
		}
		before := make([]SimulationResult, len(cases))
		for i, tc := range cases {
			var err error
			before[i], err = api.SimulateV1(t.Context(), SimulationRequest{BlockStateCalls: tc.blocks}, new(rpc.BlockNumberOrHashWithNumber(tc.base)))
			require.NoError(t, err)
		}
		_, state := readDualCommittedCommitmentState(t, t.Context(), m.DB)
		_, txNum, _, err := commitment.DecodeCommitmentV3State(state)
		require.NoError(t, err)
		agg := m.DB.(dbstate.HasAgg).Agg().(*dbstate.Aggregator)
		require.NoError(t, agg.FreezeDomain(kv.CommitmentDomain, txNum))
		require.NoError(t, m.DB.Update(t.Context(), func(tx kv.RwTx) error {
			return rawdb.WriteCommitmentDomainStopped(tx, kv.CommitmentDomain)
		}))
		agg.StopCommitmentDomain(kv.CommitmentDomain)
		for i, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				after, err := api.SimulateV1(t.Context(), SimulationRequest{BlockStateCalls: tc.blocks}, new(rpc.BlockNumberOrHashWithNumber(tc.base)))
				require.NoError(t, err)
				require.Equal(t, before[i], after)
			})
		}
		_, current := readDualCommittedCommitmentState(t, t.Context(), m.DB)
		require.Equal(t, state, current)
		frozenAt, frozen := agg.IsDomainFrozen(kv.CommitmentDomain)
		require.True(t, frozen)
		require.Equal(t, txNum, frozenAt)
	})
	assertPBinEngineIdentity(t, m.DB, kv.CommitmentBinDomain)
}

func TestPBinDualSimulationRetainsPreActivationWrite(t *testing.T) {
	_, m := pbinWitnessFixture(t, 30)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	preActivation := pbinSimulationStorageCall(2)
	postActivation := pbinSimulationNoopCall(3)
	selector := new(rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(1)))
	multi, err := api.SimulateV1(t.Context(), SimulationRequest{BlockStateCalls: []SimulatedBlock{preActivation, postActivation}}, selector)
	require.NoError(t, err)
	require.Len(t, multi, 2)
	contract := accounts.InternAddress(common.HexToAddress("0x1000000000000000000000000000000000000001"))
	value := common.BigToHash(uint256.NewInt(2).ToBig())
	stateDiff := map[common.Hash]common.Hash{{}: value}
	independent := postActivation
	independent.StateOverrides = &ethapi.StateOverrides{contract: {StateDiff: &stateDiff}}
	result, err := api.SimulateV1(t.Context(), SimulationRequest{BlockStateCalls: []SimulatedBlock{independent}}, new(rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(2))))
	require.NoError(t, err)
	require.Len(t, result, 1)
	require.Equal(t, multi[1].StateRoot, result[0].StateRoot)
}

func assertPBinEngineIdentity(t *testing.T, db kv.TemporalRoDB, domain kv.Domain) {
	t.Helper()
	tx, err := db.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	require.NoError(t, commitmenttest.ValidateEngineIdentityFromTx(tx, domain))
}

func readDualCommittedCommitmentState(t *testing.T, ctx context.Context, db kv.TemporalRoDB) (uint64, []byte) {
	t.Helper()
	tx, err := db.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	finish, err := stages.GetStageProgress(tx, stages.Finish)
	require.NoError(t, err)
	state, _, err := tx.GetLatest(kv.CommitmentDomain, commitment.KeyCommitmentV3State, kv.GetLatestOptions{})
	require.NoError(t, err)
	return finish, state
}
