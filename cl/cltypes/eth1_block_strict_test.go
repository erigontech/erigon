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

package cltypes

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	commonssz "github.com/erigontech/erigon/common/ssz"
	"github.com/stretchr/testify/require"
)

func eth1StrictDecodeFallbackAllowed(obj commonssz.Unmarshaler) bool {
	switch obj.(type) {
	case *solid.TransactionsSSZ, *solid.ByteListSSZ, *Withdrawal:
		return true
	default:
		return false
	}
}

func TestEth1BlockStrictSchemaCoverage(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	for version := clparams.BellatrixVersion; version <= clparams.GloasVersion; version++ {
		t.Run(version.String(), func(t *testing.T) {
			block := NewEth1Block(version, &cfg)
			schema := block.getSchema()
			if version >= clparams.CapellaVersion {
				schema = append(schema, (*Withdrawal)(nil))
			}
			for _, field := range schema {
				obj, ok := field.(commonssz.Unmarshaler)
				if !ok {
					continue
				}
				if _, ok := obj.(commonssz.StrictUnmarshaler); ok {
					continue
				}
				require.Truef(
					t,
					eth1StrictDecodeFallbackAllowed(obj),
					"%T must implement StrictUnmarshaler or be explicitly allowed",
					obj,
				)
			}
		})
	}
}

func TestEth1BlockTransactionLimitsChangeAtGloas(t *testing.T) {
	decoderCfg := clparams.MainnetBeaconConfig
	decoderCfg.MaxTransactionsPerPayload = 1
	for _, test := range []struct {
		version   clparams.StateVersion
		wantError bool
	}{
		{version: clparams.DenebVersion, wantError: true},
		{version: clparams.GloasVersion, wantError: true},
	} {
		t.Run(test.version.String(), func(t *testing.T) {
			block := NewEth1Block(test.version, &clparams.MainnetBeaconConfig)
			block.Extra = solid.NewExtraData()
			block.Transactions = solid.NewTransactionsSSZFromTransactions([][]byte{{1}, {2}})
			block.Withdrawals = solid.NewStaticListSSZ[*Withdrawal](int(clparams.MainnetBeaconConfig.MaxWithdrawalsPerPayload), 44)
			encoded, err := block.EncodeSSZ(nil)
			require.NoError(t, err)

			decoded := NewEth1Block(test.version, &decoderCfg)
			err = decoded.DecodeSSZStrict(encoded, int(test.version))
			if test.wantError {
				require.ErrorContains(t, err, "expected at most 1 transactions")
				return
			}
			require.NoError(t, err)
			require.Len(t, decoded.Transactions.UnderlyngReference(), 2)
		})
	}
}

func TestEth1BlockGloasTransactionsAtConfiguredLimit(t *testing.T) {
	decoderCfg := clparams.MainnetBeaconConfig
	decoderCfg.MaxTransactionsPerPayload = 2
	block := NewEth1Block(clparams.GloasVersion, &clparams.MainnetBeaconConfig)
	block.Extra = solid.NewExtraData()
	block.Transactions = solid.NewTransactionsSSZFromTransactions([][]byte{{1}, {2}})
	block.Withdrawals = solid.NewStaticListSSZ[*Withdrawal](int(clparams.MainnetBeaconConfig.MaxWithdrawalsPerPayload), 44)
	encoded, err := block.EncodeSSZ(nil)
	require.NoError(t, err)

	decoded := NewEth1Block(clparams.GloasVersion, &decoderCfg)
	require.NoError(t, decoded.DecodeSSZStrict(encoded, int(clparams.GloasVersion)))
	require.Len(t, decoded.Transactions.UnderlyngReference(), 2)
}

func withdrawalsOverPreGloasLimit(cfg *clparams.BeaconChainConfig) []*Withdrawal {
	withdrawals := make([]*Withdrawal, cfg.MaxWithdrawalsPerPayload+1)
	for i := range withdrawals {
		withdrawals[i] = &Withdrawal{Index: uint64(i), Validator: uint64(i), Amount: 1}
	}
	return withdrawals
}

func TestEth1BlockWithdrawalLimit(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	for _, version := range []clparams.StateVersion{clparams.FuluVersion, clparams.GloasVersion} {
		for _, test := range []struct {
			name        string
			withdrawals []*Withdrawal
			wantError   bool
		}{
			{name: "at limit", withdrawals: withdrawalsOverPreGloasLimit(&cfg)[:cfg.MaxWithdrawalsPerPayload]},
			{name: "over limit", withdrawals: withdrawalsOverPreGloasLimit(&cfg), wantError: true},
		} {
			t.Run(version.String()+"/"+test.name, func(t *testing.T) {
				count := len(test.withdrawals)
				block := NewEth1Block(version, &cfg)
				block.Extra = solid.NewExtraData()
				block.Transactions = solid.NewTransactionsSSZFromTransactions(nil)
				block.Withdrawals = solid.NewStaticListSSZFromList(test.withdrawals, count, 44)
				encoded, err := block.EncodeSSZ(nil)
				require.NoError(t, err)

				decoded := NewEth1Block(version, &cfg)
				err = decoded.DecodeSSZ(encoded, int(version))
				if test.wantError {
					require.ErrorContains(t, err, "list too big")
					return
				}
				require.NoError(t, err)
				require.Equal(t, count, decoded.Withdrawals.Len())

				reencoded, err := decoded.EncodeSSZ(nil)
				require.NoError(t, err)
				require.Equal(t, encoded, reencoded)

				want, err := block.HashSSZ()
				require.NoError(t, err)
				got, err := decoded.HashSSZ()
				require.NoError(t, err)
				require.Equal(t, want, got)
			})
		}
	}
}

func TestEth1BlockJSONRejectsGloasWithdrawalsOverLimit(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	withdrawals := withdrawalsOverPreGloasLimit(&cfg)
	count := len(withdrawals)
	block := NewEth1Block(clparams.GloasVersion, &cfg)
	block.Extra = solid.NewExtraData()
	block.Transactions = solid.NewTransactionsSSZFromTransactions(nil)
	block.Withdrawals = solid.NewStaticListSSZFromList(withdrawals, count, 44)
	encoded, err := block.MarshalJSON()
	require.NoError(t, err)

	decoded := NewEth1Block(clparams.GloasVersion, &cfg)
	require.Error(t, decoded.UnmarshalJSON(encoded))
}

func TestUnmarshalJSONWithoutBeaconConfig(t *testing.T) {
	require.ErrorContains(t, json.Unmarshal([]byte(`{}`), &Eth1Block{}), "execution payload is not part of this fork")
	require.ErrorContains(t, json.Unmarshal([]byte(`{}`), &ExecutionRequests{}), "execution requests are not part of this fork")
}

func TestEth1BlockJSONIgnoresWithdrawalsBeforeCapella(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	encoded, err := json.Marshal(NewEth1Block(clparams.CapellaVersion, cfg))
	require.NoError(t, err)
	for _, withdrawals := range []string{`null`, `[null]`, `[{"index":"1","validator_index":"2","address":"0x0000000000000000000000000000000000000003","amount":"4"}]`} {
		t.Run(withdrawals, func(t *testing.T) {
			input := bytes.Replace(encoded, []byte(`"withdrawals":[]`), []byte(`"withdrawals":`+withdrawals), 1)
			require.NotEqual(t, encoded, input)
			payload := NewEth1Block(clparams.BellatrixVersion, cfg)
			require.NoError(t, json.Unmarshal(input, payload))
			require.NotNil(t, payload.Withdrawals)
			require.Zero(t, payload.Withdrawals.Len())
		})
	}
}
