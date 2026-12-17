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

package executiontests

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/execution/tests/testutil"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/vm"
)

// A state test whose transaction emits one LOG0: the logs hash the runner checks
// must cover that log.
const logStateTest = `{"emitsLog": {
  "env": {"currentCoinbase": "b94f5374fce5edbc8e2a8697c15331677e6ebf0b", "currentDifficulty": "0x200000",
    "currentRandom": "0x0000000000000000000000000000000000000000000000000000000000200000",
    "currentGasLimit": "0x26e1f476fe1e22", "currentNumber": "0x1", "currentTimestamp": "0x3e8",
    "previousHash": "0x044852b2a670ade5407e78fb2863c51de9fcb96542a07186fe3aeda6bb8a116d", "currentBaseFee": "0x10"},
  "pre": {
    "0x00000000000000000000000000000000000000f1": {"code": "0x60006000a000", "storage": {}, "balance": "0x0", "nonce": "0x0"},
    "0xa94f5374fce5edbc8e2a8697c15331677e6ebf0b": {"code": "0x", "storage": {}, "balance": "0xffffffffff", "nonce": "0x0"}
  },
  "transaction": {"maxFeePerGas": "0x10", "maxPriorityFeePerGas": "0x10", "nonce": "0x0",
    "to": "0x00000000000000000000000000000000000000f1", "data": ["0x"], "gasLimit": ["0x7a1200"], "value": ["0x0"],
    "secretKey": "0x45a915e4d060149eb4365960e6a7a45f334393093061116b197e3240065ff2d8"},
  "out": "0x",
  "post": {"Prague": [{"hash": "0x0000000000000000000000000000000000000000000000000000000000000000",
    "logs": "0x0000000000000000000000000000000000000000000000000000000000000000",
    "indexes": {"data": 0, "gas": 0, "value": 0}}]}
}}`

func TestStateTestLogsHashCoversEmittedLog(t *testing.T) {
	var tests map[string]*testutil.StateTest
	require.NoError(t, json.Unmarshal([]byte(logStateTest), &tests))
	test := tests["emitsLog"]

	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	tx, err := db.BeginTemporalRw(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()
	sd, err := execctx.NewSharedDomains(context.Background(), tx, log.New())
	require.NoError(t, err)
	defer sd.Close()
	sd.EnableParaTrieDB(db)

	st, _, _, err := test.RunNoVerify(sd, tx, testutil.StateSubtest{Fork: "Prague", Index: 0}, vm.Config{})
	require.NoError(t, err)
	want := types.RlpHashLogs(types.Logs{{Address: common.HexToAddress("0xf1")}})
	require.Equal(t, want, st.LogsRlpHash(), "logs hash of one LOG0 from 0xf1")
}
