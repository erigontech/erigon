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

package engineapitester

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/jwt"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/testlog"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/rpc/rpccfg"
)

func TestEngineApiTesterAcceptsTransactionAtGenesis(t *testing.T) {
	genesis, key, err := DefaultEngineApiTesterGenesis()
	require.NoError(t, err)
	// A zero-cost local transfer can enter the pool before the first block.
	txn := types.MustSignNewTx(key, *types.LatestSignerForChainID(genesis.Config.ChainID), &types.LegacyTx{
		CommonTx: types.CommonTx{To: &genesis.Coinbase, GasLimit: params.TxGas},
	})

	tester, err := InitialiseEngineApiTester(t.Context(), EngineApiTesterInitArgs{
		Logger:        testlog.Logger(t, log.LvlError),
		DataDir:       t.TempDir(),
		Genesis:       genesis,
		NoEmptyBlock1: true,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, tester.Close()) })
	_, err = tester.RpcApiClient.SendTransaction(txn)
	require.NoError(t, err)
}

func TestEngineApiTesterSlowRequest(t *testing.T) {
	defaultTimeouts := rpccfg.DefaultHTTPTimeouts
	rpccfg.DefaultHTTPTimeouts.ReadTimeout = time.Second
	t.Cleanup(func() { rpccfg.DefaultHTTPTimeouts = defaultTimeouts })

	genesis, _, err := DefaultEngineApiTesterGenesis()
	require.NoError(t, err)
	clientTimeout := time.Minute
	tester, err := InitialiseEngineApiTester(t.Context(), EngineApiTesterInitArgs{
		Logger:                 testlog.Logger(t, log.LvlError),
		DataDir:                t.TempDir(),
		Genesis:                genesis,
		NoEmptyBlock1:          true,
		EngineApiClientTimeout: &clientTimeout,
		DisableTxPool:          true,
		DisableSentry:          true,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, tester.Close()) })

	reader, writer := io.Pipe()
	t.Cleanup(func() { _ = reader.Close() })
	go func() {
		defer writer.Close()
		if _, err := io.WriteString(writer, `{"jsonrpc":"2.0",`); err != nil {
			return
		}
		timer := time.NewTimer(2 * time.Second)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-t.Context().Done():
			return
		}
		_, _ = io.WriteString(writer, `"id":1,"method":"engine_exchangeCapabilities","params":[[]]}`)
	}()

	request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, tester.EngineApiUrl, reader)
	require.NoError(t, err)
	request.Header.Set("Content-Type", "application/json")
	transport := &http.Transport{}
	t.Cleanup(transport.CloseIdleConnections)
	client := &http.Client{Timeout: clientTimeout, Transport: jwt.NewHttpRoundTripper(transport, tester.JwtSecret)}
	response, err := client.Do(request)
	require.NoError(t, err)
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, response.StatusCode, string(body))
	var result struct {
		ID     int      `json:"id"`
		Result []string `json:"result"`
	}
	require.NoError(t, json.Unmarshal(body, &result))
	require.Equal(t, 1, result.ID)
	require.Contains(t, result.Result, "engine_newPayloadV5")
}

type endpointOrderHandler struct {
	mu   sync.Mutex
	msgs []string
}

func (h *endpointOrderHandler) Log(r *log.Record) error {
	if r.Msg == "HTTP endpoint opened for Engine API" || r.Msg == "[rpc] endpoint opened" {
		h.mu.Lock()
		h.msgs = append(h.msgs, r.Msg)
		h.mu.Unlock()
	}
	return nil
}

func (h *endpointOrderHandler) Enabled(context.Context, log.Lvl) bool { return true }

func TestEngineApiPortOpensBeforeRpcPort(t *testing.T) {
	genesis, _, err := DefaultEngineApiTesterGenesis()
	require.NoError(t, err)
	// A single start can open the ports in the right order by chance.
	for i := range 10 {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			handler := &endpointOrderHandler{}
			logger := log.New()
			logger.SetHandler(handler)
			tester, err := InitialiseEngineApiTester(t.Context(), EngineApiTesterInitArgs{
				Logger:        logger,
				DataDir:       t.TempDir(),
				Genesis:       genesis,
				NoEmptyBlock1: true,
				DisableTxPool: true,
				DisableSentry: true,
			})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, tester.Close()) })
			msgs := func() []string {
				handler.mu.Lock()
				defer handler.mu.Unlock()
				return slices.Clone(handler.msgs)
			}
			require.Eventually(t, func() bool { return len(msgs()) == 2 }, 10*time.Second, time.Millisecond)
			require.Equal(t, []string{"HTTP endpoint opened for Engine API", "[rpc] endpoint opened"}, msgs())
		})
	}
}

func TestNoGenesisCommitReportsNodeGenesis(t *testing.T) {
	genesis, _, err := DefaultEngineApiTesterGenesis()
	require.NoError(t, err)
	tester, err := InitialiseEngineApiTester(t.Context(), EngineApiTesterInitArgs{
		Logger: testlog.Logger(t, log.LvlError), DataDir: t.TempDir(), Genesis: genesis,
		DisableSentry: true, DisableTxPool: true, NoEmptyBlock1: true, NoGenesisCommit: true,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, tester.Close()) })
	require.NoError(t, tester.ChainDB.View(t.Context(), func(tx kv.Tx) error {
		hash, err := rawdb.ReadCanonicalHash(tx, 0)
		require.NoError(t, err)
		cfg, err := rawdb.ReadChainConfig(tx, hash)
		require.NoError(t, err)
		if got := tester.GenesisBlock.Hash(); got != hash {
			t.Errorf("harness genesis %s, node genesis %s", got, hash)
		}
		if got := tester.ChainConfig.ChainID; !got.Eq(cfg.ChainID) {
			t.Errorf("harness chain ID %s, node chain ID %s", got, cfg.ChainID)
		}
		return nil
	}))
}
