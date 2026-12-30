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
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"math/big"
	"runtime"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cmd/rpcdaemon/cli/httpcfg"
	"github.com/erigontech/erigon/cmd/rpcdaemon/rpcdaemontest"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/prune"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/ethutils"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/program"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/ethapi"
	"github.com/erigontech/erigon/rpc/filters"
	"github.com/erigontech/erigon/rpc/jsonstream"
)

type queryChain struct {
	m        *execmoduletester.ExecModuleTester
	eth      *APIImpl
	query    *QueryAPIImpl
	emitters []common.Address
	topics   []common.Hash
}

// Four of every five blocks carry three transactions. Each emits LOG2 and calls the identity precompile with zero value.
func newQueryChain(t *testing.T) *queryChain {
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	sender := crypto.PubkeyToAddress(key.PublicKey)
	emitterCode := common.FromHex("0x60203560003560006000a26000600060006000600060045af15000")
	emitters := []common.Address{{0xe1}, {0xe2}, {0xe3}}
	alloc := types.GenesisAlloc{sender: {Balance: new(big.Int).Exp(big.NewInt(10), big.NewInt(20), nil)}}
	for _, e := range emitters {
		alloc[e] = types.GenesisAccount{Code: emitterCode, Balance: new(big.Int)}
	}
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(&types.Genesis{Config: chain.AllProtocolChanges, Alloc: alloc}), execmoduletester.WithKey(key))
	topics := []common.Hash{{0x0a}, {0x0b}, {0x0c}}
	signer := types.LatestSignerForChainID(m.ChainConfig.ChainID)
	gasPrice := uint256.NewInt(100 * common.GWei)
	nonce := uint64(0)
	pack, err := m.GenerateChain(20, func(i int, b *blockgen.BlockGen) {
		if i%5 == 3 {
			return
		}
		for j := range 3 {
			t0, t1 := topics[i%3], topics[(2*i+j)%3]
			txn, err := types.SignTx(types.NewTransaction(nonce, emitters[(i+j)%3], uint256.NewInt(uint64(j)), 100_000, gasPrice, slices.Concat(t0[:], t1[:])), *signer, key)
			require.NoError(t, err)
			b.AddTx(txn)
			nonce++
		}
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(pack))
	base := newBaseApiForTest(m)
	return &queryChain{
		m:        m,
		eth:      newEthApiForTest(base, m.DB, nil, nil),
		query:    NewQueryAPI(base, m.DB, true),
		emitters: emitters,
		topics:   topics,
	}
}

type queryCall func(req json.RawMessage) (*QueryResponse, error)

// wireResponse is a QueryResponse as a client receives it.
type wireResponse struct {
	Data        map[string][]json.RawMessage `json:"data"`
	FromBlock   QueryBlockRef                `json:"fromBlock"`
	ToBlock     QueryBlockRef                `json:"toBlock"`
	CursorBlock QueryBlockRef                `json:"cursorBlock"`
}

func wire(t *testing.T, res *QueryResponse) wireResponse {
	t.Helper()
	var buf bytes.Buffer
	s := jsonstream.New(&buf)
	require.NoError(t, res.MarshalFastJSONTo(s))
	require.NoError(t, s.Flush())
	var w wireResponse
	require.NoError(t, json.Unmarshal(buf.Bytes(), &w))
	return w
}

// queryAll follows cursorBlock from page to page and returns every primary object, checking that no
// page splits a block.
func queryAll(t *testing.T, call queryCall, req map[string]any, primary string) []map[string]json.RawMessage {
	t.Helper()
	var all []map[string]json.RawMessage
	desc := req["order"] == "desc"
	blockKey := "blockNumber"
	if primary == "blocks" {
		blockKey = "number"
	}
	for {
		raw, err := json.Marshal(req)
		require.NoError(t, err)
		got, err := call(raw)
		require.NoError(t, err)
		res := wire(t, got)
		page := decodeObjects(t, res.Data[primary])
		if len(all) > 0 && len(page) > 0 {
			require.NotEqual(t, string(all[len(all)-1][blockKey]), string(page[0][blockKey]), "page split a block")
		}
		all = append(all, page...)
		cursor := uint64(res.CursorBlock.Number)
		if cursor == uint64(res.ToBlock.Number) {
			return all
		}
		if desc {
			req["fromBlock"] = hexutil.Uint64(cursor - 1)
		} else {
			req["fromBlock"] = hexutil.Uint64(cursor + 1)
		}
	}
}

func decodeObjects(t *testing.T, raws []json.RawMessage) []map[string]json.RawMessage {
	t.Helper()
	out := make([]map[string]json.RawMessage, len(raws))
	for i, r := range raws {
		require.NoError(t, json.Unmarshal(r, &out[i]))
	}
	return out
}

func objectKeys(objs []map[string]json.RawMessage, fields ...string) []string {
	if len(objs) == 0 {
		return nil
	}
	keys := make([]string, len(objs))
	for i, o := range objs {
		for _, f := range fields {
			keys[i] += string(o[f]) + " "
		}
	}
	return keys
}

func TestQueryLogsPagesMatchGetLogs(t *testing.T) {
	t.Parallel()
	c := newQueryChain(t)
	all, err := logsOf(c.eth.GetLogs(c.m.Ctx, filters.FilterCriteria{FromBlock: big.NewInt(1), ToBlock: big.NewInt(20)}))
	require.NoError(t, err)
	addrSets := [][]common.Address{nil, {c.emitters[0]}, {c.emitters[1], {0xff}}}
	topicSets := [][][]common.Hash{nil, {{c.topics[0]}}, {{}, {c.topics[2]}}, {{c.topics[0], c.topics[1]}, {c.topics[1]}}}
	for _, r := range [][2]int64{{1, 20}, {6, 13}} {
		for ai, addrs := range addrSets {
			for ti, tops := range topicSets {
				for _, order := range []string{"asc", "desc"} {
					for _, target := range []uint64{1, 2, 1000} {
						t.Run(fmt.Sprintf("%d-%d/a%d/t%d/%s/%d", r[0], r[1], ai, ti, order, target), func(t *testing.T) {
							var want []string
							for _, l := range all {
								if uint64(l.BlockNumber) >= uint64(r[0]) && uint64(l.BlockNumber) <= uint64(r[1]) && logMatches(l, addrs, tops) {
									want = append(want, fmt.Sprintf("%q %q ", l.BlockNumber, l.Index))
								}
							}
							if order == "desc" {
								slices.Reverse(want)
							}
							from, to := hexutil.Uint64(r[0]), hexutil.Uint64(r[1])
							if order == "desc" {
								from, to = to, from
							}
							req := map[string]any{"fromBlock": from, "toBlock": to, "order": order, "target": hexutil.Uint64(target)}
							filter := map[string]any{}
							if addrs != nil {
								filter["address"] = addrs
							}
							if tops != nil {
								entries := make([]any, len(tops))
								for i, alt := range tops {
									if len(alt) > 0 {
										entries[i] = alt
									}
								}
								filter["topics"] = entries
							}
							if len(filter) > 0 {
								req["filter"] = filter
							}
							got := queryAll(t, func(b json.RawMessage) (*QueryResponse, error) { return c.query.QueryLogs(c.m.Ctx, b) }, req, "logs")
							require.Equal(t, want, objectKeys(got, "blockNumber", "logIndex"))
						})
					}
				}
			}
		}
	}
}

func TestQueryBlocksPagesMatchHeaders(t *testing.T) {
	t.Parallel()
	c := newQueryChain(t)
	tx, err := c.m.DB.BeginTemporalRo(c.m.Ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	var want []string
	for n := uint64(1); n <= 20; n++ {
		h, err := c.m.BlockReader.HeaderByNumber(c.m.Ctx, tx, n)
		require.NoError(t, err)
		hash, err := json.Marshal(h.Hash())
		require.NoError(t, err)
		want = append(want, fmt.Sprintf("%q %s ", hexutil.Uint64(n), hash))
	}
	for _, order := range []string{"asc", "desc"} {
		for _, target := range []uint64{1, 7, 100} {
			from, to := hexutil.Uint64(1), hexutil.Uint64(20)
			exp := slices.Clone(want)
			if order == "desc" {
				from, to = to, from
				slices.Reverse(exp)
			}
			req := map[string]any{"fromBlock": from, "toBlock": to, "order": order, "target": hexutil.Uint64(target), "fields": map[string]any{"blocks": []string{"number", "hash"}}}
			got := queryAll(t, func(b json.RawMessage) (*QueryResponse, error) { return c.query.QueryBlocks(c.m.Ctx, b) }, req, "blocks")
			require.Equal(t, exp, objectKeys(got, "number", "hash"), "%s/%d", order, target)
			for _, o := range got {
				require.Len(t, o, 2)
			}
		}
	}
}

// The objects of eth_queryBlocks and eth_queryTransactions are those of eth_getBlockByNumber and
// eth_getBlockReceipts: blocks without transactions, uncles and withdrawals, transactions merged with the
// receipt fields they lack, without logs.
func TestQueryObjectsMatchExistingMethods(t *testing.T) {
	t.Parallel()
	c := newQueryChain(t)
	jsonObject := func(v any) map[string]json.RawMessage {
		raw, err := json.Marshal(v)
		require.NoError(t, err)
		var obj map[string]json.RawMessage
		require.NoError(t, json.Unmarshal(raw, &obj))
		return obj
	}
	var blocks, txs []map[string]json.RawMessage
	for n := rpc.BlockNumber(1); n <= 20; n++ {
		block, err := c.eth.GetBlockByNumber(c.m.Ctx, n, false)
		require.NoError(t, err)
		obj := jsonObject(block)
		delete(obj, "transactions")
		delete(obj, "uncles")
		delete(obj, "withdrawals")
		blocks = append(blocks, obj)

		full, err := c.eth.GetBlockByNumber(c.m.Ctx, n, true)
		require.NoError(t, err)
		receipts, err := c.eth.GetBlockReceipts(c.m.Ctx, rpc.BlockNumberOrHashWithNumber(n))
		require.NoError(t, err)
		var bodyTxs []map[string]json.RawMessage
		require.NoError(t, json.Unmarshal(jsonObject(full)["transactions"], &bodyTxs))
		for i, txn := range bodyTxs {
			for name, v := range jsonObject(receipts[i]) {
				if _, ok := txn[name]; !ok && name != "logs" && name != "transactionHash" {
					txn[name] = v
				}
			}
			txs = append(txs, txn)
		}
	}
	readable := func(objs []map[string]json.RawMessage) []map[string]string {
		out := make([]map[string]string, len(objs))
		for i, obj := range objs {
			out[i] = map[string]string{}
			for name, v := range obj {
				out[i][name] = string(v)
			}
		}
		return out
	}
	all := map[string]any{"fromBlock": hexutil.Uint64(1), "toBlock": hexutil.Uint64(20), "target": hexutil.Uint64(1000)}
	require.Equal(t, readable(blocks), readable(queryAll(t, func(b json.RawMessage) (*QueryResponse, error) { return c.query.QueryBlocks(c.m.Ctx, b) }, all, "blocks")))
	require.Equal(t, readable(txs), readable(queryAll(t, func(b json.RawMessage) (*QueryResponse, error) { return c.query.QueryTransactions(c.m.Ctx, b) }, all, "transactions")))
}

func TestQueryRejectsInvalidRequests(t *testing.T) {
	t.Parallel()
	c := newQueryChain(t)
	invalid := []string{
		`{"foo":1}`,
		`{"order":"up"}`,
		`{"target":"0x0"}`,
		`{"fromBlock":null}`,
		`{"toBlock":"null"}`,
		`{"fromBlock":1}`,
		`{"toBlock":"latestExecuted"}`,
		`{"fromBlock":"0x01"}`,
		`{"toBlock":"0X1"}`,
		`{"target":"0X1"}`,
		`{"filter":{"miner":null}}`,
		`{"filter":{"miner":"0X0000000000000000000000000000000000000000"}}`,
		`{"filter":{"miner":[]}}`,
		`{"filter":{"bar":"0x01"}}`,
		`{"fields":{}}`,
		`{"fields":{"blocks":[]}}`,
		`{"fields":{"blocks":["nope"]}}`,
		`{"fields":{"blocks":"all","transactions":"all"}}`,
		`{"fromBlock":"0x5","toBlock":"0x2"}`,
		`{"fromBlock":"0x2","toBlock":"0x5","order":"desc"}`,
	}
	for _, req := range invalid {
		_, err := c.query.QueryBlocks(c.m.Ctx, json.RawMessage(req))
		var invalidParams *rpc.InvalidParamsError
		require.ErrorAs(t, err, &invalidParams, req)
	}
	for _, req := range []string{`{"filter":{"topics":[]}}`, `{"filter":{"topics":[[]]}}`, `{"filter":{"topics":[null,null,null,null,null]}}`} {
		_, err := c.query.QueryLogs(c.m.Ctx, json.RawMessage(req))
		var invalidParams *rpc.InvalidParamsError
		require.ErrorAs(t, err, &invalidParams, req)
	}
	for _, bound := range []string{"0x99", "0x8000000000000000", "0xffffffffffffffff"} {
		req, err := json.Marshal(map[string]string{"fromBlock": "0x1", "toBlock": bound})
		require.NoError(t, err)
		_, err = c.query.QueryBlocks(c.m.Ctx, req)
		var notFound *rpc.ResourceNotFoundError
		require.ErrorAs(t, err, &notFound)
	}
}

func TestQueryPrunedHistory(t *testing.T) {
	t.Parallel()
	c := newQueryChain(t)
	for _, blocks := range []prune.BlockAmount{prune.KeepAllBlocksPruneMode, prune.Distance(2)} {
		c.query._pruneMode.Store(&prune.Mode{Initialised: true, History: prune.Distance(2), Blocks: blocks})
		for _, test := range []struct {
			call   func(context.Context, json.RawMessage) (*QueryResponse, error)
			fields string
			count  int
		}{
			{c.query.QueryBlocks, `"blocks":["number"]`, 1},
			{c.query.QueryTransactions, `"transactions":["hash"]`, 3},
			{c.query.QueryTraces, `"traces":["type"]`, 0},
		} {
			req := fmt.Sprintf(`{"fromBlock":"0x1","toBlock":"0x1","fields":{%s}}`, test.fields)
			got, err := test.call(c.m.Ctx, json.RawMessage(req))
			if blocks == prune.KeepAllBlocksPruneMode && test.count != 0 {
				require.NoError(t, err)
				for _, rows := range wire(t, got).Data {
					require.Len(t, rows, test.count)
				}
			} else {
				var missing *rpc.ResourceNotFoundError
				require.ErrorAs(t, err, &missing)
			}
		}
	}
}

func TestQueryTransactionsPagesMatchBodies(t *testing.T) {
	t.Parallel()
	c := newQueryChain(t)
	tx, err := c.m.DB.BeginTemporalRo(c.m.Ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	type txRow struct {
		key      string
		to       common.Address
		selector string
	}
	var rows []txRow
	for n := uint64(1); n <= 20; n++ {
		b, err := c.m.BlockReader.BlockByNumber(c.m.Ctx, tx, n)
		require.NoError(t, err)
		for i, txn := range b.Transactions() {
			rows = append(rows, txRow{fmt.Sprintf("%q %q ", hexutil.Uint64(n), hexutil.Uint64(i)), *txn.GetTo(), hexutil.Encode(txn.GetData()[:4])})
		}
	}
	sender := common.Address(c.m.Address)
	filterSets := []map[string]any{
		nil,
		{"from": sender},
		{"to": c.emitters[0]},
		{"to": []common.Address{c.emitters[1], c.emitters[2]}},
		{"selector": "0x0a000000"},
		{"from": []common.Address{{0xff}}},
		{"from": sender, "to": c.emitters[2], "selector": []string{"0x0b000000", "0x0c000000"}},
	}
	for fi, filter := range filterSets {
		var want []string
		for _, r := range rows {
			if to, ok := filter["to"]; ok && !slices.Contains(oneOrManyAddrs(to), r.to) {
				continue
			}
			if from, ok := filter["from"]; ok && !slices.Contains(oneOrManyAddrs(from), sender) {
				continue
			}
			if sel, ok := filter["selector"]; ok && !slices.Contains(oneOrManyStrings(sel), r.selector) {
				continue
			}
			want = append(want, r.key)
		}
		for _, order := range []string{"asc", "desc"} {
			for _, target := range []uint64{1, 4, 1000} {
				exp := slices.Clone(want)
				from, to := hexutil.Uint64(1), hexutil.Uint64(20)
				if order == "desc" {
					from, to = to, from
					slices.Reverse(exp)
				}
				req := map[string]any{"fromBlock": from, "toBlock": to, "order": order, "target": hexutil.Uint64(target)}
				if filter != nil {
					req["filter"] = filter
				}
				got := queryAll(t, func(b json.RawMessage) (*QueryResponse, error) { return c.query.QueryTransactions(c.m.Ctx, b) }, req, "transactions")
				require.Equal(t, exp, objectKeys(got, "blockNumber", "transactionIndex"), "filter %d %s %d", fi, order, target)
				for _, o := range got {
					require.Contains(t, o, "status")
					require.NotContains(t, o, "logs")
				}
			}
		}
	}
}

func oneOrManyAddrs(v any) []common.Address {
	if a, ok := v.(common.Address); ok {
		return []common.Address{a}
	}
	return v.([]common.Address)
}

func oneOrManyStrings(v any) []string {
	if s, ok := v.(string); ok {
		return []string{s}
	}
	return v.([]string)
}

// Protected legacy transactions have a body hash and index. Erigon's two extra
// txNums per block are execution boundaries, not additional transactions.
func TestQueryTraceTransactionPositions(t *testing.T) {
	t.Parallel()
	c := newQueryChain(t)
	tx, err := c.m.DB.BeginTemporalRo(c.m.Ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	fields := []string{"blockNumber", "blockHash", "transactionIndex", "transactionHash", "traceAddress"}
	var roots, nested, traces, transfers []map[string]json.RawMessage
	for n := uint64(1); n <= 20; n++ {
		block, err := c.m.BlockReader.BlockByNumber(c.m.Ctx, tx, n)
		require.NoError(t, err)
		first, err := c.query._txNumReader.Min(c.m.Ctx, tx, n)
		require.NoError(t, err)
		last, err := c.query._txNumReader.Max(c.m.Ctx, tx, n)
		require.NoError(t, err)
		require.Equal(t, uint64(len(block.Transactions())+2), last-first+1)
		for i, txn := range block.Transactions() {
			require.Equal(t, byte(types.LegacyTxType), txn.Type())
			require.True(t, txn.Protected())
			raw, err := json.Marshal(map[string]any{
				"blockNumber": hexutil.Uint64(n), "blockHash": block.Hash(),
				"transactionIndex": hexutil.Uint64(i), "transactionHash": txn.Hash(), "traceAddress": []int{},
			})
			require.NoError(t, err)
			root := decodeObjects(t, []json.RawMessage{raw})[0]
			child := maps.Clone(root)
			child["traceAddress"] = json.RawMessage("[0]")
			roots = append(roots, root)
			nested = append(nested, child)
			traces = append(traces, root, child)
			if !txn.GetValue().IsZero() {
				transfers = append(transfers, root)
			}
		}
	}
	for _, test := range []struct {
		primary string
		filter  map[string]any
		want    []map[string]json.RawMessage
	}{
		{"traces", nil, traces},
		{"traces", map[string]any{"from": common.Address(c.m.Address)}, roots},
		{"traces", map[string]any{"to": common.HexToAddress("0x04")}, nested},
		{"transfers", nil, transfers},
		{"transfers", map[string]any{"to": c.emitters}, transfers},
	} {
		method := c.query.QueryTraces
		if test.primary == "transfers" {
			method = c.query.QueryTransfers
		}
		call := func(b json.RawMessage) (*QueryResponse, error) { return method(c.m.Ctx, b) }
		for _, order := range []string{"asc", "desc"} {
			req := map[string]any{"fromBlock": "0x1", "toBlock": "0x14", "target": "0x5", "order": order, "fields": map[string]any{test.primary: fields}}
			if test.filter != nil {
				req["filter"] = test.filter
			}
			want := slices.Clone(test.want)
			if order == "desc" {
				req["fromBlock"], req["toBlock"] = req["toBlock"], req["fromBlock"]
				slices.Reverse(want)
			}
			require.Equal(t, want, queryAll(t, call, req, test.primary))
		}
	}
}

func TestQueryTracesAndTransfersMatchUnfiltered(t *testing.T) {
	t.Parallel()
	c := newQueryChain(t)
	call := func(method func(context.Context, json.RawMessage) (*QueryResponse, error)) queryCall {
		return func(b json.RawMessage) (*QueryResponse, error) { return method(c.m.Ctx, b) }
	}
	base := map[string]any{"fromBlock": hexutil.Uint64(1), "toBlock": hexutil.Uint64(20), "target": hexutil.Uint64(3)}
	withFilter := func(filter map[string]any) map[string]any {
		req := maps.Clone(base)
		if filter != nil {
			req["filter"] = filter
		}
		return req
	}
	all := queryAll(t, call(c.query.QueryTraces), withFilter(nil), "traces")
	require.NotEmpty(t, all)
	var transfers []map[string]json.RawMessage
	for _, tr := range all {
		require.Equal(t, `"CALL"`, string(tr["type"]))
		require.Equal(t, "false", string(tr["reverted"]))
		if string(tr["value"]) != `"0x0"` {
			transfers = append(transfers, tr)
		}
	}
	keys := []string{"blockNumber", "transactionIndex", "traceAddress"}
	require.Equal(t, objectKeys(transfers, keys...), objectKeys(queryAll(t, call(c.query.QueryTransfers), withFilter(nil), "transfers"), keys...))
	for _, to := range c.emitters[:2] {
		var want []map[string]json.RawMessage
		for _, tr := range all {
			var addr common.Address
			require.NoError(t, json.Unmarshal(tr["to"], &addr))
			if addr == to {
				want = append(want, tr)
			}
		}
		got := queryAll(t, call(c.query.QueryTraces), withFilter(map[string]any{"to": to, "from": common.Address(c.m.Address)}), "traces")
		require.Equal(t, objectKeys(want, keys...), objectKeys(got, keys...))
	}
}

func TestQueryLogsJoinTransactions(t *testing.T) {
	t.Parallel()
	c := newQueryChain(t)
	req := map[string]any{
		"fromBlock": hexutil.Uint64(1), "toBlock": hexutil.Uint64(20), "filter": map[string]any{"address": c.emitters[0]},
		"fields": map[string]any{"logs": []string{"blockNumber", "transactionIndex"}, "transactions": []string{"blockNumber", "transactionIndex", "from"}, "blocks": []string{"number"}},
	}
	raw, err := json.Marshal(req)
	require.NoError(t, err)
	got, err := c.query.QueryLogs(c.m.Ctx, raw)
	require.NoError(t, err)
	res := wire(t, got)
	logs, txs, blocks := decodeObjects(t, res.Data["logs"]), decodeObjects(t, res.Data["transactions"]), decodeObjects(t, res.Data["blocks"])
	require.Equal(t, slices.Compact(objectKeys(logs, "blockNumber", "transactionIndex")), objectKeys(txs, "blockNumber", "transactionIndex"))
	require.Equal(t, slices.Compact(objectKeys(logs, "blockNumber")), objectKeys(blocks, "number"))
	for _, tx := range txs {
		var from common.Address
		require.NoError(t, json.Unmarshal(tx["from"], &from))
		require.Equal(t, common.Address(c.m.Address), from)
	}
}

func TestQueryResponseWritesMembersInOrder(t *testing.T) {
	t.Parallel()
	ref := func(n uint64) QueryBlockRef {
		return QueryBlockRef{Number: hexutil.Uint64(n), Hash: common.Hash{byte(n)}, ParentHash: common.Hash{byte(n - 1)}}
	}
	res := &QueryResponse{Data: map[string]queryList{"logs": {}, "blocks": {}}, FromBlock: ref(1), ToBlock: ref(3), CursorBlock: ref(2)}
	block := func(n byte) string {
		return fmt.Sprintf(`{"number":"0x%x","hash":%q,"parentHash":%q}`, n, common.Hash{n}.Hex(), common.Hash{n - 1}.Hex())
	}
	want := `{"data":{"blocks":[],"logs":[]},"fromBlock":` + block(1) + `,"toBlock":` + block(3) + `,"cursorBlock":` + block(2) + `}`
	for range 20 {
		var buf bytes.Buffer
		s := jsonstream.New(&buf)
		require.NoError(t, res.MarshalFastJSONTo(s))
		require.NoError(t, s.Flush())
		require.Equal(t, want, buf.String())
	}
}

func TestQueryPartialFieldsMatchFull(t *testing.T) {
	t.Parallel()
	c := newQueryChain(t)
	call := func(method func(context.Context, json.RawMessage) (*QueryResponse, error)) queryCall {
		return func(b json.RawMessage) (*QueryResponse, error) { return method(c.m.Ctx, b) }
	}
	check := func(method func(context.Context, json.RawMessage) (*QueryResponse, error), primary string, filter map[string]any, subsets [][]string) {
		base := map[string]any{"fromBlock": hexutil.Uint64(1), "toBlock": hexutil.Uint64(20), "target": hexutil.Uint64(1000)}
		if filter != nil {
			base["filter"] = filter
		}
		full := queryAll(t, call(method), maps.Clone(base), primary)
		require.NotEmpty(t, full)
		for _, sub := range subsets {
			req := maps.Clone(base)
			req["fields"] = map[string]any{primary: sub}
			got := queryAll(t, call(method), req, primary)
			want := make([]map[string]json.RawMessage, len(full))
			for i, o := range full {
				want[i] = map[string]json.RawMessage{}
				for _, k := range sub {
					if v, ok := o[k]; ok {
						want[i][k] = v
					}
				}
			}
			require.Equal(t, want, got, "%s fields %v", primary, sub)
		}
	}
	check(c.query.QueryBlocks, "blocks", nil, [][]string{
		{"number", "hash", "miner", "timestamp"},
		{"number", "hash", "size"},
	})
	check(c.query.QueryTransactions, "transactions", nil, [][]string{
		{"hash", "from", "to", "input"},
		{"status", "gasUsed", "transactionIndex", "blockNumber"},
	})
	check(c.query.QueryLogs, "logs", map[string]any{"address": c.emitters[0]}, [][]string{
		{"blockNumber", "transactionIndex", "transactionHash", "topics"},
		{"address", "data", "logIndex", "removed", "blockHash", "blockTimestamp"},
	})
	check(c.query.QueryTraces, "traces", map[string]any{"to": c.emitters[0]}, [][]string{
		{"blockNumber", "transactionIndex", "transactionHash"},
		{"type", "from", "to", "value", "traceAddress", "reverted"},
		{"gas", "gasUsed", "input", "output", "error", "blockHash"},
	})
}

func TestQueryExceptionalHalt(t *testing.T) {
	t.Parallel()
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	sender := crypto.PubkeyToAddress(key.PublicKey)
	cfg := chain.AllProtocolChanges.Copy()
	cfg.AmsterdamTime = nil
	genesis := &types.Genesis{Config: cfg, Alloc: types.GenesisAlloc{sender: {Balance: new(big.Int).Exp(big.NewInt(10), big.NewInt(20), nil)}}}
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(genesis), execmoduletester.WithKey(key))
	pack, err := m.GenerateChain(1, func(_ int, b *blockgen.BlockGen) {
		tx := types.NewContractCreation(0, uint256.NewInt(1), 100_000, uint256.NewInt(100*common.GWei), []byte{0xfe})
		signed, err := types.SignTx(tx, *types.LatestSignerForChainID(cfg.ChainID), key)
		require.NoError(t, err)
		b.AddTx(signed)
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(pack))
	base := newBaseApiForTest(m)
	query := NewQueryAPI(base, m.DB, true)
	for _, filter := range []string{"", fmt.Sprintf(`,"from":%q`, sender.Hex())} {
		req := fmt.Sprintf(`{"fromBlock":"0x1","toBlock":"0x1","filter":{"includeReverted":true%s},"fields":{"traces":["gas","gasUsed","reverted","to","error"]}}`, filter)
		page, err := query.QueryTraces(m.Ctx, json.RawMessage(req))
		require.NoError(t, err)
		rows := wire(t, page).Data["traces"]
		require.Len(t, rows, 1)
		row := decodeObjects(t, rows)[0]
		require.JSONEq(t, fmt.Sprintf(`{"gas":%s,"gasUsed":%s,"reverted":true,"to":null,"error":"Bad instruction"}`, row["gas"], row["gas"]), string(rows[0]))
		page, err = query.QueryTransfers(m.Ctx, json.RawMessage(fmt.Sprintf(`{"fromBlock":"0x1","toBlock":"0x1","filter":{"includeReverted":false%s}}`, filter)))
		require.NoError(t, err)
		require.Empty(t, wire(t, page).Data["transfers"])
	}
}

func TestQueryRevertedCreation(t *testing.T) {
	t.Parallel()
	result := &TraceResult{GasUsed: &hexutil.U256{7}, Output: hexutil.Bytes{0xab}}
	trace := &ParityTrace{Action: &CreateTraceAction{}, Result: result, Error: "Reverted"}
	cf, err := parseCallFilters(&queryRequest{}, 0)
	require.NoError(t, err)
	got := filterTraceFrames(common.Hash{}, 1, common.Hash{}, 0, []*ParityTrace{trace}, nil, false, true, cf.fromOK, cf.toOK, cf.selectorOK, func(*queryFrame) bool { return true })
	require.Equal(t, []queryFrame{{typ: "CREATE", blockNumber: 1, reverted: true, err: trace.Error, output: []byte{0xab}, gasUsed: *result.GasUsed}}, got)
}

func TestQueryTracesParallelAscDesc(t *testing.T) {
	t.Parallel()
	c := newQueryChain(t)
	call := func(method func(context.Context, json.RawMessage) (*QueryResponse, error)) queryCall {
		return func(b json.RawMessage) (*QueryResponse, error) { return method(c.m.Ctx, b) }
	}
	all := queryAll(t, call(c.query.QueryTraces), map[string]any{"fromBlock": hexutil.Uint64(1), "toBlock": hexutil.Uint64(20), "target": hexutil.Uint64(1000)}, "traces")
	require.NotEmpty(t, all)
	for _, to := range []common.Address{c.emitters[0], c.emitters[1], {19: 4}} {
		var want []map[string]json.RawMessage
		for _, tr := range all {
			var addr common.Address
			require.NoError(t, json.Unmarshal(tr["to"], &addr))
			if addr == to {
				want = append(want, tr)
			}
		}
		require.NotEmpty(t, want)
		for _, ord := range []string{"asc", "desc"} {
			for _, target := range []uint64{1, 3, 1000} {
				exp := slices.Clone(want)
				from, end := hexutil.Uint64(1), hexutil.Uint64(20)
				if ord == "desc" {
					from, end = end, from
					slices.Reverse(exp)
				}
				got := queryAll(t, call(c.query.QueryTraces), map[string]any{
					"fromBlock": from, "toBlock": end, "order": ord, "target": hexutil.Uint64(target),
					"filter": map[string]any{"to": to},
				}, "traces")
				require.Equal(t, exp, got, "to %s %s target %d", to, ord, target)
			}
		}
	}
}

func TestQueryTracesReadTxLimitFallback(t *testing.T) {
	prev := runtime.GOMAXPROCS(8)
	t.Cleanup(func() { runtime.GOMAXPROCS(prev) })

	c := newQueryChain(t)
	// Allow only 1 read tx (the callerTx), forcing replayTxnsParallel to return errNoReplayReadTx
	// and fall back cleanly to sequential replay on callerTx.
	db := newReadTxLimitDB(c.m.DB, 1)
	base := newBaseApiForTest(c.m)
	query := NewQueryAPI(base, db, true)
	res, err := query.QueryTraces(c.m.Ctx, json.RawMessage(`{"fromBlock":"0x1","toBlock":"0x2"}`))
	require.NoError(t, err)
	require.Len(t, wire(t, res).Data["traces"], 12)
}

func TestQueryTracesWorkerPanicRecovery(t *testing.T) {
	prev := runtime.GOMAXPROCS(8)
	t.Cleanup(func() { runtime.GOMAXPROCS(prev) })

	c := newQueryChain(t)
	c.query._txnReader = &hookTxnReader{
		TxnReader: c.query._txnReader,
		onLookup: func(_ context.Context, _ uint64, _ int) error {
			panic("simulated replay worker crash")
		},
	}
	raw, err := json.Marshal(map[string]any{
		"fromBlock": "0x1", "toBlock": "0x1",
		"filter": map[string]any{"from": common.Address(c.m.Address)},
	})
	require.NoError(t, err)
	_, err = c.query.QueryTraces(c.m.Ctx, raw)
	require.ErrorIs(t, err, errReplayWorkerPanic)
}

func TestQueryContextCancellation(t *testing.T) {
	t.Parallel()
	c := newQueryChain(t)
	ctx, cancel := context.WithCancel(c.m.Ctx)
	cancel()
	req, err := json.Marshal(map[string]any{"fromBlock": hexutil.Uint64(0), "toBlock": hexutil.Uint64(20)})
	require.NoError(t, err)
	for _, fn := range []func(context.Context, json.RawMessage) (*QueryResponse, error){
		c.query.QueryBlocks,
		c.query.QueryTransactions,
		c.query.QueryLogs,
		c.query.QueryTraces,
	} {
		_, err := fn(ctx, req)
		require.ErrorIs(t, err, context.Canceled)
	}
}

func TestQueryRemotePinnedToCanonicalView(t *testing.T) {
	t.Parallel()
	chain := func(topic byte) (*execmoduletester.ExecModuleTester, remoteproto.ETHBACKENDClient, []*types.Block) {
		m := newLogsTestModule(t)
		blocks, err := m.GenerateChain(2, func(i int, b *blockgen.BlockGen) {
			for j := range 2 {
				logTopicAt(t, -1, common.Hash{topic, byte(j)})(i, b)
			}
		})
		require.NoError(t, err)
		require.NoError(t, m.InsertChain(blocks))
		_, conn := rpcdaemontest.CreateTestGrpcConn(t, m)
		return m, remoteproto.NewETHBACKENDClient(conn), blocks.Blocks
	}
	m, first, blocks := chain(1)
	_, second, other := chain(2)
	require.NotEqual(t, blocks[0].Hash(), other[0].Hash())
	require.NotEqual(t, blocks[1].Hash(), other[1].Hash())

	db, _ := remoteHistoryDB(t, m.DB)
	newQuery := func(client remoteproto.ETHBACKENDClient) *QueryAPIImpl {
		base := remoteLogBase(m, db, client)
		return NewQueryAPI(base, db, true)
	}

	t.Run("pinnedAcrossReorg", func(t *testing.T) {
		client := &logBlockClient{ETHBACKENDClient: first, canonical: second}
		q := newQuery(client)

		res, err := q.QueryBlocks(m.Ctx, json.RawMessage(`{"fromBlock":"0x1","toBlock":"0x2"}`))
		require.NoError(t, err)
		w := wire(t, res)
		require.Equal(t, blocks[0].Hash(), w.FromBlock.Hash)
		require.Equal(t, blocks[1].Hash(), w.ToBlock.Hash)
		gotBlocks := decodeObjects(t, w.Data["blocks"])
		require.Len(t, gotBlocks, 2)
		for i, b := range blocks {
			var hash common.Hash
			require.NoError(t, json.Unmarshal(gotBlocks[i]["hash"], &hash))
			require.Equal(t, b.Hash(), hash)
		}

		res, err = q.QueryTransactions(m.Ctx, json.RawMessage(`{"fromBlock":"0x1","toBlock":"0x2"}`))
		require.NoError(t, err)
		gotTxs := decodeObjects(t, wire(t, res).Data["transactions"])
		require.Len(t, gotTxs, 4)
		for idx, o := range gotTxs {
			b := blocks[idx/2]
			var blockHash, txHash common.Hash
			require.NoError(t, json.Unmarshal(o["blockHash"], &blockHash))
			require.NoError(t, json.Unmarshal(o["hash"], &txHash))
			require.Equal(t, b.Hash(), blockHash)
			require.Equal(t, b.Transactions()[idx%2].Hash(), txHash)
		}

		res, err = q.QueryLogs(m.Ctx, json.RawMessage(`{"fromBlock":"0x1","toBlock":"0x2","fields":{"logs":"all","transactions":"all","blocks":"all"}}`))
		require.NoError(t, err)
		w = wire(t, res)
		gotLogs := decodeObjects(t, w.Data["logs"])
		require.Len(t, gotLogs, 4)
		for idx, o := range gotLogs {
			b := blocks[idx/2]
			var blockHash, txHash common.Hash
			require.NoError(t, json.Unmarshal(o["blockHash"], &blockHash))
			require.NoError(t, json.Unmarshal(o["transactionHash"], &txHash))
			require.Equal(t, b.Hash(), blockHash)
			require.Equal(t, b.Transactions()[idx%2].Hash(), txHash)
		}
		joinedTxs := decodeObjects(t, w.Data["transactions"])
		require.Len(t, joinedTxs, 4)
		for idx, o := range joinedTxs {
			var txHash common.Hash
			require.NoError(t, json.Unmarshal(o["hash"], &txHash))
			require.Equal(t, blocks[idx/2].Transactions()[idx%2].Hash(), txHash)
		}

		for _, req := range []string{
			`{"fromBlock":"0x1","toBlock":"0x2"}`,
			fmt.Sprintf(`{"fromBlock":"0x1","toBlock":"0x2","filter":{"from":%q}}`, m.Address.Hex()),
		} {
			res, err = q.QueryTraces(m.Ctx, json.RawMessage(req))
			require.NoError(t, err)
			gotTraces := decodeObjects(t, wire(t, res).Data["traces"])
			require.Len(t, gotTraces, 4)
			for idx, o := range gotTraces {
				b := blocks[idx/2]
				var blockHash, txHash common.Hash
				require.NoError(t, json.Unmarshal(o["blockHash"], &blockHash))
				require.NoError(t, json.Unmarshal(o["transactionHash"], &txHash))
				require.Equal(t, b.Hash(), blockHash)
				require.Equal(t, b.Transactions()[idx%2].Hash(), txHash)
			}
		}
	})

	t.Run("wrongBlockNotCached", func(t *testing.T) {
		wrong, err := rlp.EncodeToBytes(other[0])
		require.NoError(t, err)
		client := &logBlockClient{ETHBACKENDClient: first, override: &remoteproto.BlockReply{BlockRlp: wrong}}
		q := newQuery(client)

		_, err = q.QueryBlocks(m.Ctx, json.RawMessage(`{"fromBlock":"0x1","toBlock":"0x1"}`))
		require.ErrorContains(t, err, "block hash mismatch")

		client.override = nil
		res, err := q.QueryBlocks(m.Ctx, json.RawMessage(`{"fromBlock":"0x1","toBlock":"0x1"}`))
		require.NoError(t, err)
		require.Equal(t, blocks[0].Hash(), wire(t, res).FromBlock.Hash)
	})
}

func TestQueryPreByzantiumPostState(t *testing.T) {
	t.Parallel()
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	sender := crypto.PubkeyToAddress(key.PublicKey)
	emitter := common.Address{0xe1}
	emitterCode := common.FromHex("0x60203560003560006000a200")
	cfg := byzantiumChainConfig(10)
	alloc := types.GenesisAlloc{
		sender:  {Balance: new(big.Int).Exp(big.NewInt(10), big.NewInt(20), nil)},
		emitter: {Code: emitterCode, Balance: new(big.Int)},
	}
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(&types.Genesis{Config: cfg, Alloc: alloc}), execmoduletester.WithKey(key))
	signer := types.LatestSignerForChainID(cfg.ChainID)
	topic := common.Hash{0xaa}
	pack, err := m.GenerateChain(1, func(_ int, b *blockgen.BlockGen) {
		for nonce := range uint64(2) {
			txn, err := types.SignTx(types.NewTransaction(nonce, emitter, uint256.NewInt(1), 100_000, uint256.NewInt(100*common.GWei), slices.Concat(topic[:], topic[:])), *signer, key)
			require.NoError(t, err)
			b.AddTx(txn)
		}
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(pack))

	base := newBaseApiForTest(m)
	ethAPI := newEthApiForTest(base, m.DB, nil, nil)
	query := NewQueryAPI(base, m.DB, true)

	// Warm the lightweight log receipt cache first.
	logRes, err := query.QueryLogs(m.Ctx, json.RawMessage(`{"fromBlock":"0x1","toBlock":"0x1"}`))
	require.NoError(t, err)
	require.Len(t, wire(t, logRes).Data["logs"], 2)

	wantReceipts, err := ethAPI.GetBlockReceipts(m.Ctx, rpc.BlockNumberOrHashWithNumber(1))
	require.NoError(t, err)
	require.Len(t, wantReceipts, 2)
	for _, r := range wantReceipts {
		require.NotEmpty(t, r.Root)
		require.Nil(t, r.Status)
	}

	txRes, err := query.QueryTransactions(m.Ctx, json.RawMessage(`{"fromBlock":"0x1","toBlock":"0x1"}`))
	require.NoError(t, err)
	gotTxs := decodeObjects(t, wire(t, txRes).Data["transactions"])
	require.Len(t, gotTxs, 2)
	for i, o := range gotTxs {
		require.NotContains(t, o, "status")
		var root hexutil.Bytes
		require.NoError(t, json.Unmarshal(o["root"], &root))
		require.Equal(t, wantReceipts[i].Root, root)
	}

	// Also verify joined transactions on QueryLogs after log cache is populated.
	joinRes, err := query.QueryLogs(m.Ctx, json.RawMessage(`{"fromBlock":"0x1","toBlock":"0x1","fields":{"logs":["logIndex"],"transactions":["root","status","gasUsed"]}}`))
	require.NoError(t, err)
	joinedTxs := decodeObjects(t, wire(t, joinRes).Data["transactions"])
	require.Len(t, joinedTxs, 2)
	for i, o := range joinedTxs {
		require.NotContains(t, o, "status")
		var root hexutil.Bytes
		require.NoError(t, json.Unmarshal(o["root"], &root))
		require.Equal(t, wantReceipts[i].Root, root)
	}
}

type workerPrunedDB struct {
	kv.TemporalRoDB
	calls      atomic.Int32
	startTxNum uint64
}

func (db *workerPrunedDB) BeginTemporalRo(ctx context.Context) (kv.TemporalTx, error) {
	tx, err := db.TemporalRoDB.BeginTemporalRo(ctx) //nolint:gocritic // Ownership passes to the caller.
	if err != nil {
		return nil, err
	}
	if db.calls.Add(1) == 1 {
		return tx, nil
	}
	return historyFloorTx{TemporalTx: tx, startTxNum: db.startTxNum}, nil
}

func TestQueryTracesWorkerChecksPrunedHistory(t *testing.T) {
	prev := runtime.GOMAXPROCS(16)
	t.Cleanup(func() { runtime.GOMAXPROCS(prev) })

	c := newQueryChain(t)
	for name, req := range map[string]string{
		// Use a filter matching >=2 txs in block 1 so replayTxnsParallel spawns worker txs.
		"filtered":   fmt.Sprintf(`{"fromBlock":"0x1","toBlock":"0x14","filter":{"from":%q}}`, common.Address(c.m.Address).Hex()),
		"unfiltered": `{"fromBlock":"0x1","toBlock":"0x14"}`,
	} {
		t.Run(name, func(t *testing.T) {
			db := &workerPrunedDB{TemporalRoDB: c.m.DB, startTxNum: 10_000}
			base := newBaseApiForTest(c.m)
			query := NewQueryAPI(base, db, true)
			_, err := query.QueryTraces(c.m.Ctx, json.RawMessage(req))
			var notFound *rpc.ResourceNotFoundError
			require.ErrorAs(t, err, &notFound)
			require.Greater(t, db.calls.Load(), int32(1))
		})
	}
}

func TestQueryRejectsLatestAboveExecuted(t *testing.T) {
	t.Parallel()
	c := newQueryChain(t)
	h21 := &types.Header{Number: *uint256.NewInt(21)}
	require.NoError(t, c.m.DB.Update(c.m.Ctx, func(rwTx kv.RwTx) error {
		if err := rawdb.WriteHeader(rwTx, h21); err != nil {
			return err
		}
		if err := rawdb.WriteCanonicalHash(rwTx, h21.Hash(), 21); err != nil {
			return err
		}
		rawdb.WriteForkchoiceHead(rwTx, h21.Hash())
		return nil
	}))
	for _, fn := range []func(context.Context, json.RawMessage) (*QueryResponse, error){
		c.query.QueryBlocks,
		c.query.QueryTransactions,
		c.query.QueryLogs,
		c.query.QueryTraces,
	} {
		_, err := fn(c.m.Ctx, json.RawMessage(`{"fromBlock":"0x1","toBlock":"latest"}`))
		var notFound *rpc.ResourceNotFoundError
		require.ErrorAs(t, err, &notFound)
	}
}

func TestQueryLogsEnforcesLogQueryLimit(t *testing.T) {
	t.Parallel()
	c := newQueryChain(t)
	c.query.logQueryLimit = 2

	reqManyAddrs, err := json.Marshal(map[string]any{
		"fromBlock": "0x1", "toBlock": "0x5",
		"filter": map[string]any{"address": c.emitters},
	})
	require.NoError(t, err)
	_, err = c.query.QueryLogs(c.m.Ctx, reqManyAddrs)
	var customErr *rpc.CustomError
	require.ErrorAs(t, err, &customErr)
	require.Equal(t, rpc.ErrCodeInvalidParams, customErr.Code)

	reqManyTopics, err := json.Marshal(map[string]any{
		"fromBlock": "0x1", "toBlock": "0x5",
		"filter": map[string]any{"topics": [][]common.Hash{c.topics}},
	})
	require.NoError(t, err)
	_, err = c.query.QueryLogs(c.m.Ctx, reqManyTopics)
	require.ErrorAs(t, err, &customErr)
	require.Equal(t, rpc.ErrCodeInvalidParams, customErr.Code)

	reqWithinLimit, err := json.Marshal(map[string]any{
		"fromBlock": "0x1", "toBlock": "0x5",
		"filter": map[string]any{"address": c.emitters[:2], "topics": [][]common.Hash{c.topics[:2]}},
	})
	require.NoError(t, err)
	_, err = c.query.QueryLogs(c.m.Ctx, reqWithinLimit)
	require.NoError(t, err)
}

func TestQueryTransactionsGasPriceWithoutReceipts(t *testing.T) {
	t.Parallel()
	c := newQueryChain(t)
	c.query._pruneMode.Store(&prune.Mode{Initialised: true, History: prune.Distance(2), Blocks: prune.KeepAllBlocksPruneMode})

	res, err := c.query.QueryTransactions(c.m.Ctx, json.RawMessage(`{"fromBlock":"0x1","toBlock":"0x1","fields":{"transactions":["hash","gasPrice"]}}`))
	require.NoError(t, err)
	txs := decodeObjects(t, wire(t, res).Data["transactions"])
	require.Len(t, txs, 3)
	for _, o := range txs {
		var gp hexutil.U256
		require.NoError(t, json.Unmarshal(o["gasPrice"], &gp))
		require.Equal(t, uint64(100*common.GWei), (*uint256.Int)(&gp).Uint64())
	}

	// Selecting an actual receipt field still fails when receipts/history are pruned.
	_, err = c.query.QueryTransactions(c.m.Ctx, json.RawMessage(`{"fromBlock":"0x1","toBlock":"0x1","fields":{"transactions":["hash","status"]}}`))
	var notFound *rpc.ResourceNotFoundError
	require.ErrorAs(t, err, &notFound)
}

func TestQueryFrameTransactionRevertBoundaries(t *testing.T) {
	t.Parallel()
	cfg := chain.AllProtocolChanges.Copy()
	cfg.BogotaTime = common.NewUint64(0)
	sender := common.HexToAddress("0x1000")
	reverter := common.HexToAddress("0x2000")
	recipient1 := common.HexToAddress("0x3001")
	rolledBack := common.HexToAddress("0x3002")
	recipient2 := common.HexToAddress("0x3003")

	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(&types.Genesis{
		Config: cfg, GasLimit: 30_000_000, BaseFee: uint256.NewInt(1),
		Alloc: types.GenesisAlloc{
			sender: {
				Balance: new(big.Int).Exp(big.NewInt(10), big.NewInt(20), nil),
				Code:    program.New().Push(types.FrameApproveBoth).Push0().Push0().Op(vm.APPROVE).Bytes(),
			},
			reverter: {
				Code: program.New().Push0().Push0().Op(vm.REVERT).Bytes(),
			},
		},
	}))

	// Tx 0: independent failed frame followed by a committed value transfer.
	tx0 := &types.FrameTransaction{
		ChainID: *cfg.ChainID, SenderAddress: sender,
		Frames: []types.Frame{
			{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 5_000}},
			{Mode: types.FrameSender, Target: &reverter, Limits: mdgas.MdGas{Execution: 10_000}},
			{Mode: types.FrameSender, Target: &recipient1, Value: *uint256.NewInt(1_000), Limits: mdgas.MdGas{Execution: 50_000, State: 200_000}},
		},
	}
	tx0.Fees.MaxFee.SetUint64(2 * tx0.GetGasLimit())

	// Tx 1: atomic batch where frame 1 transfers value and succeeds, frame 2 reverts (rolling back frame 1),
	// and independent frame 3 commits a value transfer.
	tx1 := &types.FrameTransaction{
		ChainID: *cfg.ChainID, SenderAddress: sender, Nonce: 1,
		Frames: []types.Frame{
			{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 5_000}},
			{Mode: types.FrameSender, Flags: types.FrameAtomicBatch, Target: &rolledBack, Value: *uint256.NewInt(2_000), Limits: mdgas.MdGas{Execution: 50_000, State: 200_000}},
			{Mode: types.FrameSender, Target: &reverter, Limits: mdgas.MdGas{Execution: 10_000}},
			{Mode: types.FrameSender, Target: &recipient2, Value: *uint256.NewInt(3_000), Limits: mdgas.MdGas{Execution: 50_000, State: 200_000}},
		},
	}
	tx1.Fees.MaxFee.SetUint64(2 * tx1.GetGasLimit())

	pack, err := m.GenerateChain(1, func(_ int, b *blockgen.BlockGen) {
		b.AddTx(tx0)
		b.AddTx(tx1)
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(pack))
	require.Equal(t, types.ReceiptStatusSuccessful, pack.Receipts[0][0].FrameReceipts[2].Status)
	require.Equal(t, types.ReceiptStatusSuccessful, pack.Receipts[0][1].FrameReceipts[3].Status)

	base := newBaseApiForTest(m)
	ethAPI := newEthApiForTest(base, m.DB, nil, nil)
	query := NewQueryAPI(base, m.DB, true)

	// Default eth_queryTransfers (includeReverted=false) must include committed transfers (recipient1, recipient2)
	// and exclude the rolled-back batch transfer (rolledBack).
	res, err := query.QueryTransfers(m.Ctx, json.RawMessage(`{"fromBlock":"0x1","toBlock":"0x1"}`))
	require.NoError(t, err)
	transfers := decodeObjects(t, wire(t, res).Data["transfers"])
	require.Len(t, transfers, 2)
	var to0, to1 common.Address
	require.NoError(t, json.Unmarshal(transfers[0]["to"], &to0))
	require.NoError(t, json.Unmarshal(transfers[1]["to"], &to1))
	require.Equal(t, recipient1, to0)
	require.Equal(t, recipient2, to1)

	// With includeReverted=true, check reverted flags per frame/batch boundary.
	res, err = query.QueryTraces(m.Ctx, json.RawMessage(`{"fromBlock":"0x1","toBlock":"0x1","filter":{"includeReverted":true},"fields":{"traces":["transactionIndex","traceAddress","to","reverted"]}}`))
	require.NoError(t, err)
	traces := decodeObjects(t, wire(t, res).Data["traces"])
	revertedByKey := map[string]bool{}
	for _, tr := range traces {
		var reverted bool
		require.NoError(t, json.Unmarshal(tr["reverted"], &reverted))
		revertedByKey[string(tr["transactionIndex"])+":"+string(tr["traceAddress"])] = reverted
	}
	// Tx 0: synthetic root accepted; frame 0 ok, frame 1 reverted, frame 2 ok.
	require.False(t, revertedByKey[`"0x0":[]`])
	require.False(t, revertedByKey[`"0x0":[0]`])
	require.True(t, revertedByKey[`"0x0":[1]`])
	require.False(t, revertedByKey[`"0x0":[2]`])
	// Tx 1: synthetic root accepted; frame 0 ok, frame 1 rolled back with atomic batch, frame 2 reverted, frame 3 ok.
	require.False(t, revertedByKey[`"0x1":[]`])
	require.False(t, revertedByKey[`"0x1":[0]`])
	require.True(t, revertedByKey[`"0x1":[1]`])
	require.True(t, revertedByKey[`"0x1":[2]`])
	require.False(t, revertedByKey[`"0x1":[3]`])

	// Also confirm FrameTransaction gasPrice selection still matches eth_getTransactionByHash.
	txRes, err := query.QueryTransactions(m.Ctx, json.RawMessage(`{"fromBlock":"0x1","toBlock":"0x1","fields":{"transactions":["hash","gasPrice"]}}`))
	require.NoError(t, err)
	gotTxs := decodeObjects(t, wire(t, txRes).Data["transactions"])
	require.Len(t, gotTxs, 2)
	for i, wantTx := range []*types.FrameTransaction{tx0, tx1} {
		ethTx, err := ethAPI.GetTransactionByHash(m.Ctx, wantTx.Hash())
		require.NoError(t, err)
		require.NotNil(t, ethTx.GasPrice)
		var gp hexutil.U256
		require.NoError(t, json.Unmarshal(gotTxs[i]["gasPrice"], &gp))
		require.Equal(t, *ethTx.GasPrice, gp)
	}
}

func TestQueryScanBudgetWithoutContextDeadline(t *testing.T) {
	t.Parallel()
	c := newQueryChain(t)
	require.Greater(t, c.query.scanBudget, time.Duration(0))
	c.query.scanBudget = time.Nanosecond

	// Without a context deadline, a non-matching selector scan must still stop early with a block-aligned cursor.
	res, err := c.query.QueryTraces(context.Background(), json.RawMessage(`{"fromBlock":"0x1","toBlock":"0x14","target":"0x1","filter":{"selector":"0xdeadbeef"}}`))
	require.NoError(t, err)
	w := wire(t, res)
	require.Less(t, uint64(w.CursorBlock.Number), uint64(20))
	require.GreaterOrEqual(t, uint64(w.CursorBlock.Number), uint64(1))

	// Following cursorBlock across budget-truncated pages must return every block without gaps or duplicates.
	got := queryAll(t, func(b json.RawMessage) (*QueryResponse, error) { return c.query.QueryBlocks(context.Background(), b) }, map[string]any{
		"fromBlock": "0x1", "toBlock": "0x14", "target": "0x1000", "fields": map[string]any{"blocks": []string{"number"}},
	}, "blocks")
	require.Len(t, got, 20)
}

func TestQueryMultiClauseIndexWindowsCheckpointEmpty(t *testing.T) {
	t.Parallel()
	c := newQueryChain(t)
	c.query.indexWindow = 3
	c.query.scanBudget = time.Nanosecond
	sender := common.Address(c.m.Address)
	unusedAddr := common.Address{0xff}
	unusedTopic := common.Hash{0xff}

	cases := []struct {
		name   string
		method func(context.Context, json.RawMessage) (*QueryResponse, error)
		filter map[string]any
	}{
		{"logs", c.query.QueryLogs, map[string]any{"address": c.emitters[0], "topics": []common.Hash{unusedTopic}}},
		{"transactions", c.query.QueryTransactions, map[string]any{"from": sender, "to": unusedAddr}},
		{"traces", c.query.QueryTraces, map[string]any{"from": sender, "to": unusedAddr}},
	}
	for _, tc := range cases {
		for _, ord := range []string{"asc", "desc"} {
			t.Run(tc.name+"/"+ord, func(t *testing.T) {
				from, to := hexutil.Uint64(1), hexutil.Uint64(20)
				wantCursor := uint64(3)
				if ord == "desc" {
					from, to = to, from
					wantCursor = 18
				}
				raw, err := json.Marshal(map[string]any{
					"fromBlock": from, "toBlock": to, "order": ord, "target": "0x1", "filter": tc.filter,
				})
				require.NoError(t, err)
				res, err := tc.method(context.Background(), raw)
				require.NoError(t, err)
				w := wire(t, res)
				require.Equal(t, wantCursor, uint64(w.CursorBlock.Number))
			})
		}
	}

	// With normal scan budget, multi-clause windowed scans must match unwindowed results across asc/desc.
	c.query.scanBudget = defaultQueryScanBudget
	for _, ord := range []string{"asc", "desc"} {
		from, to := hexutil.Uint64(1), hexutil.Uint64(20)
		if ord == "desc" {
			from, to = to, from
		}
		for _, tc := range []struct {
			primary string
			method  func(context.Context, json.RawMessage) (*QueryResponse, error)
			filter  map[string]any
		}{
			{"logs", c.query.QueryLogs, map[string]any{"address": c.emitters[0], "topics": []common.Hash{c.topics[0]}}},
			{"transactions", c.query.QueryTransactions, map[string]any{"from": sender, "to": c.emitters[0]}},
			{"traces", c.query.QueryTraces, map[string]any{"from": sender, "to": c.emitters[0]}},
		} {
			req := map[string]any{"fromBlock": from, "toBlock": to, "order": ord, "target": "0x1000", "filter": tc.filter}
			c.query.indexWindow = 3
			windowed := queryAll(t, func(b json.RawMessage) (*QueryResponse, error) { return tc.method(c.m.Ctx, b) }, maps.Clone(req), tc.primary)
			c.query.indexWindow = 1000
			single := queryAll(t, func(b json.RawMessage) (*QueryResponse, error) { return tc.method(c.m.Ctx, b) }, maps.Clone(req), tc.primary)
			require.NotEmpty(t, single)
			require.Equal(t, single, windowed, "%s/%s", tc.primary, ord)
		}
	}
}

func TestQueryTracesSystemTxOnlyRespectsScanBudget(t *testing.T) {
	t.Parallel()
	c := newQueryChain(t)
	tx, err := c.m.DB.BeginTemporalRo(c.m.Ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	h1, err := c.m.BlockReader.HeaderByNumber(c.m.Ctx, tx, 1)
	require.NoError(t, err)
	require.NotNil(t, h1)
	coinbase := h1.Coinbase

	// Verify coinbase appears in TracesToIdx (system tx reward) with zero user traces.
	c.query.scanBudget = defaultQueryScanBudget
	fullReq, err := json.Marshal(map[string]any{
		"fromBlock": "0x1", "toBlock": "0x14", "filter": map[string]any{"to": coinbase},
	})
	require.NoError(t, err)
	fullRes, err := c.query.QueryTraces(context.Background(), fullReq)
	require.NoError(t, err)
	require.Empty(t, wire(t, fullRes).Data["traces"])

	// With an expired scan budget, scanning system-tx-only candidates must still checkpoint and return early.
	c.query.scanBudget = time.Nanosecond
	for _, ord := range []string{"asc", "desc"} {
		t.Run(ord, func(t *testing.T) {
			from, to := hexutil.Uint64(1), hexutil.Uint64(20)
			if ord == "desc" {
				from, to = to, from
			}
			raw, err := json.Marshal(map[string]any{
				"fromBlock": from, "toBlock": to, "order": ord, "target": "0x1", "filter": map[string]any{"to": coinbase},
			})
			require.NoError(t, err)
			res, err := c.query.QueryTraces(context.Background(), raw)
			require.NoError(t, err)
			w := wire(t, res)
			if ord == "asc" {
				require.Less(t, uint64(w.CursorBlock.Number), uint64(20))
			} else {
				require.Greater(t, uint64(w.CursorBlock.Number), uint64(1))
			}
		})
	}
}

type hookTxnReader struct {
	dbservices.TxnReader
	reads    atomic.Int64
	onLookup func(ctx context.Context, blockNum uint64, i int) error
}

func (r *hookTxnReader) TxnByIdxInBlock(ctx context.Context, tx kv.Getter, blockNum uint64, i int) (types.Transaction, bool, error) {
	r.reads.Add(1)
	if r.onLookup != nil {
		if err := r.onLookup(ctx, blockNum, i); err != nil {
			return nil, false, err
		}
	}
	return r.TxnReader.TxnByIdxInBlock(ctx, tx, blockNum, i)
}

func TestQueryTracesStopsBatchEarlyOnTarget(t *testing.T) {
	prev := runtime.GOMAXPROCS(4) // procs/4 == 1: deterministic sequential execution
	t.Cleanup(func() { runtime.GOMAXPROCS(prev) })

	c := newQueryChain(t)
	hook := &hookTxnReader{TxnReader: c.query._txnReader}
	c.query._txnReader = hook

	raw, err := json.Marshal(map[string]any{
		"fromBlock": "0x1", "toBlock": "0x14", "target": "0x1",
		"filter": map[string]any{"from": common.Address(c.m.Address)},
	})
	require.NoError(t, err)
	res, err := c.query.QueryTraces(c.m.Ctx, raw)
	require.NoError(t, err)
	w := wire(t, res)
	require.Equal(t, uint64(1), uint64(w.CursorBlock.Number))
	require.Len(t, w.Data["traces"], 3)
	// Block 1 has 3 transactions; must not replay subsequent blocks queued in the same batch.
	require.Equal(t, int64(3), hook.reads.Load())
}

func TestQueryTracesDeadlinePreservesCompletedBlocksInBatch(t *testing.T) {
	prev := runtime.GOMAXPROCS(16)
	t.Cleanup(func() { runtime.GOMAXPROCS(prev) })

	c := newQueryChain(t)
	hook := &hookTxnReader{
		TxnReader: c.query._txnReader,
		onLookup: func(ctx context.Context, blockNum uint64, _ int) error {
			if blockNum >= 2 {
				<-ctx.Done()
				return ctx.Err()
			}
			return nil
		},
	}
	c.query._txnReader = hook
	c.query.scanBudget = 50 * time.Millisecond

	ctx, cancel := context.WithTimeout(c.m.Ctx, 2*time.Second)
	defer cancel()
	raw, err := json.Marshal(map[string]any{
		"fromBlock": "0x1", "toBlock": "0x5", "target": "0x100",
		"filter": map[string]any{"from": common.Address(c.m.Address)},
	})
	require.NoError(t, err)
	res, err := c.query.QueryTraces(ctx, raw)
	require.NoError(t, err)
	w := wire(t, res)
	require.Equal(t, uint64(1), uint64(w.CursorBlock.Number))
	require.Len(t, w.Data["traces"], 3)
}

func TestQueryTracesWorkerErrorPropagates(t *testing.T) {
	prev := runtime.GOMAXPROCS(16)
	t.Cleanup(func() { runtime.GOMAXPROCS(prev) })

	c := newQueryChain(t)
	wantErr := &rpc.ResourceNotFoundError{Message: "pruned history at block 2"}
	c.query._txnReader = &hookTxnReader{
		TxnReader: c.query._txnReader,
		onLookup: func(_ context.Context, blockNum uint64, txIdx int) error {
			if blockNum == 2 && txIdx == 0 {
				return wantErr
			}
			return nil
		},
	}
	raw, err := json.Marshal(map[string]any{
		"fromBlock": "0x1", "toBlock": "0x3",
		"filter": map[string]any{"from": common.Address(c.m.Address)},
	})
	require.NoError(t, err)
	_, err = c.query.QueryTraces(c.m.Ctx, raw)
	require.ErrorIs(t, err, wantErr)
}

func TestQueryTracesAndTransfersOptIn(t *testing.T) {
	t.Parallel()
	c := newQueryChain(t)

	// When tracesEnabled is false, eth_queryTraces and eth_queryTransfers return -32004 while
	// blocks, transactions, and logs remain available.
	disabled := NewQueryAPI(c.query.BaseAPI, c.m.DB, false)
	for _, fn := range []func(context.Context, json.RawMessage) (*QueryResponse, error){
		disabled.QueryTraces,
		disabled.QueryTransfers,
	} {
		_, err := fn(c.m.Ctx, json.RawMessage(`{"fromBlock":"0x1","toBlock":"0x1"}`))
		var customErr *rpc.CustomError
		require.ErrorAs(t, err, &customErr)
		require.Equal(t, rpc.ErrCodeMethodNotSupported, customErr.Code)
	}
	for _, fn := range []func(context.Context, json.RawMessage) (*QueryResponse, error){
		disabled.QueryBlocks,
		disabled.QueryTransactions,
		disabled.QueryLogs,
	} {
		_, err := fn(c.m.Ctx, json.RawMessage(`{"fromBlock":"0x1","toBlock":"0x1"}`))
		require.NoError(t, err)
	}

	// APIList gates eth_queryTraces/eth_queryTransfers on whether "trace" is enabled in cfg.API.
	findQueryAPI := func(apis []rpc.API) *QueryAPIImpl {
		for _, a := range apis {
			if q, ok := a.Service.(*QueryAPIImpl); ok {
				return q
			}
		}
		t.Fatal("QueryAPIImpl not registered under eth namespace")
		return nil
	}
	ethOnly := APIList(c.m.DB, nil, nil, nil, nil, c.m.StateCache, c.m.BlockReader, &httpcfg.HttpCfg{API: []string{"eth"}}, c.m.Engine, log.New(), nil, nil)
	require.False(t, findQueryAPI(ethOnly).tracesEnabled)

	withTrace := APIList(c.m.DB, nil, nil, nil, nil, c.m.StateCache, c.m.BlockReader, &httpcfg.HttpCfg{API: []string{"eth", "trace"}}, c.m.Engine, log.New(), nil, nil)
	require.True(t, findQueryAPI(withTrace).tracesEnabled)
}

func TestQueryFilterLimitsAllMethods(t *testing.T) {
	t.Parallel()
	c := newQueryChain(t)
	c.query.logQueryLimit = 2

	threeAddrs := c.emitters
	threeSelectors := []string{"0x01020304", "0x05060708", "0x090a0b0c"}
	cases := []struct {
		name   string
		fn     func(context.Context, json.RawMessage) (*QueryResponse, error)
		filter map[string]any
	}{
		{"blocks/miner", c.query.QueryBlocks, map[string]any{"miner": threeAddrs}},
		{"txs/from", c.query.QueryTransactions, map[string]any{"from": threeAddrs}},
		{"txs/to", c.query.QueryTransactions, map[string]any{"to": threeAddrs}},
		{"txs/selector", c.query.QueryTransactions, map[string]any{"selector": threeSelectors}},
		{"traces/from", c.query.QueryTraces, map[string]any{"from": threeAddrs}},
		{"traces/to", c.query.QueryTraces, map[string]any{"to": threeAddrs}},
		{"traces/selector", c.query.QueryTraces, map[string]any{"selector": threeSelectors}},
		{"transfers/from", c.query.QueryTransfers, map[string]any{"from": threeAddrs}},
		{"transfers/to", c.query.QueryTransfers, map[string]any{"to": threeAddrs}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := json.Marshal(map[string]any{"fromBlock": "0x1", "toBlock": "0x2", "filter": tc.filter})
			require.NoError(t, err)
			_, err = tc.fn(c.m.Ctx, raw)
			var customErr *rpc.CustomError
			require.ErrorAs(t, err, &customErr)
			require.Equal(t, rpc.ErrCodeInvalidParams, customErr.Code)
		})
	}
}

func TestQueryJoinedObjectsRespectScanBudget(t *testing.T) {
	t.Parallel()
	c := newQueryChain(t)

	// Warm the receipt cache so log scanning itself is fast, then make joined transaction reads
	// slow on block 2+ so the scan budget must cut the page at block 1.
	_, err := c.query.QueryLogs(c.m.Ctx, json.RawMessage(`{"fromBlock":"0x1","toBlock":"0x5"}`))
	require.NoError(t, err)

	var joinedReads atomic.Int64
	c.query._txnReader = &hookTxnReader{
		TxnReader: c.query._txnReader,
		onLookup: func(_ context.Context, blockNum uint64, _ int) error {
			joinedReads.Add(1)
			if blockNum >= 2 {
				time.Sleep(40 * time.Millisecond)
			}
			return nil
		},
	}
	c.query.scanBudget = 30 * time.Millisecond

	res, err := c.query.QueryLogs(context.Background(), json.RawMessage(`{
		"fromBlock": "0x1",
		"toBlock": "0x14",
		"fields": {"logs": ["blockNumber", "transactionIndex"], "transactions": ["blockNumber", "transactionIndex", "from"]}
	}`))
	require.NoError(t, err)
	w := wire(t, res)
	require.Equal(t, uint64(1), uint64(w.CursorBlock.Number))
	require.Len(t, w.Data["logs"], 5)
	require.Len(t, w.Data["transactions"], 3)
	// Must have stopped on block 2 instead of reading all 16 non-empty blocks.
	require.LessOrEqual(t, joinedReads.Load(), int64(5))
}

func TestQueryOmittedAndEarliestLowerBoundOnPrunedHistory(t *testing.T) {
	t.Parallel()
	c := newQueryChain(t)
	// Blocks kept from 0; history pruned before block 18 (head=20, distance=2).
	c.query._pruneMode.Store(&prune.Mode{Initialised: true, History: prune.Distance(2), Blocks: prune.KeepAllBlocksPruneMode})

	// Omitted bounds in desc mode ("latest N") must resolve toBlock to first available block (18)
	// rather than failing at block 0.
	for _, tc := range []struct {
		name        string
		fn          func(context.Context, json.RawMessage) (*QueryResponse, error)
		req         string
		wantToBlock uint64
	}{
		{"traces/desc", c.query.QueryTraces, `{"order":"desc","target":"0x5"}`, 18},
		{"transfers/desc", c.query.QueryTransfers, `{"order":"desc","target":"0x5"}`, 18},
		{"logs/desc/indexed", c.query.QueryLogs, fmt.Sprintf(`{"order":"desc","target":"0x5","filter":{"address":%q}}`, c.emitters[0].Hex()), 18},
		{"txs/desc/default", c.query.QueryTransactions, `{"order":"desc","target":"0x5"}`, 18},
		{"txs/desc/noReceipts", c.query.QueryTransactions, `{"order":"desc","target":"0x5","fields":{"transactions":["hash"]}}`, 0},
		{"blocks/desc", c.query.QueryBlocks, `{"order":"desc","target":"0x5","fields":{"blocks":["number"]}}`, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			res, err := tc.fn(c.m.Ctx, json.RawMessage(tc.req))
			require.NoError(t, err)
			w := wire(t, res)
			require.Equal(t, uint64(20), uint64(w.FromBlock.Number))
			require.Equal(t, tc.wantToBlock, uint64(w.ToBlock.Number))
		})
	}

	// Omitted lower bound and explicit "earliest" in asc mode also resolve to block 18 for traces.
	for _, req := range []string{`{"order":"asc","target":"0x5"}`, `{"fromBlock":"earliest","toBlock":"latest"}`} {
		res, err := c.query.QueryTraces(c.m.Ctx, json.RawMessage(req))
		require.NoError(t, err)
		w := wire(t, res)
		require.Equal(t, uint64(18), uint64(w.FromBlock.Number))
		require.Equal(t, uint64(20), uint64(w.ToBlock.Number))
	}

	// Explicit "0x0" below pruned history must still return -32001 ResourceNotFoundError.
	_, err := c.query.QueryTraces(c.m.Ctx, json.RawMessage(`{"fromBlock":"0x0","toBlock":"latest"}`))
	var notFound *rpc.ResourceNotFoundError
	require.ErrorAs(t, err, &notFound)
}

func TestQueryMaxResultsSingleBlockAndPagination(t *testing.T) {
	t.Parallel()
	c := newQueryChain(t)

	// Each non-empty block has 5 logs (3 emitter logs + 2 transfer logs). With getLogsMaxResults = 7,
	// blocks 1..3 must return only block 1 (5 logs) and stop before block 2 (total 10 > 7).
	c.query.getLogsMaxResults = 7
	res, err := c.query.QueryLogs(c.m.Ctx, json.RawMessage(`{"fromBlock":"0x1","toBlock":"0x3"}`))
	require.NoError(t, err)
	w := wire(t, res)
	require.Equal(t, uint64(1), uint64(w.CursorBlock.Number))
	require.Len(t, w.Data["logs"], 5)

	// When fromBlock itself exceeds getLogsMaxResults (4 < 5), return -32005 with an actionable message.
	c.query.getLogsMaxResults = 4
	_, err = c.query.QueryLogs(c.m.Ctx, json.RawMessage(`{"fromBlock":"0x1","toBlock":"0x3"}`))
	var customErr *rpc.CustomError
	require.ErrorAs(t, err, &customErr)
	require.Equal(t, rpc.ErrCodeServerOverloaded, customErr.Code)
	require.Contains(t, customErr.Message, "narrow your filter")
}

func TestQueryResponseByteBudget(t *testing.T) {
	t.Parallel()
	c := newQueryChain(t)

	// Set a byte budget that fits block 1 (5 logs + 3 joined transactions) but not blocks 1+2.
	c.query.maxResponseBytes = 8192
	res, err := c.query.QueryLogs(c.m.Ctx, json.RawMessage(`{
		"fromBlock": "0x1",
		"toBlock": "0x5",
		"fields": {"logs": "all", "transactions": "all"}
	}`))
	require.NoError(t, err)
	w := wire(t, res)
	require.Equal(t, uint64(1), uint64(w.CursorBlock.Number))
	require.Len(t, w.Data["logs"], 5)
	require.Len(t, w.Data["transactions"], 3)

	// Tightening the budget below block 1's size returns -32005 with an actionable message.
	c.query.maxResponseBytes = 500
	_, err = c.query.QueryLogs(c.m.Ctx, json.RawMessage(`{
		"fromBlock": "0x1",
		"toBlock": "0x5",
		"fields": {"logs": "all", "transactions": "all"}
	}`))
	var customErr *rpc.CustomError
	require.ErrorAs(t, err, &customErr)
	require.Equal(t, rpc.ErrCodeServerOverloaded, customErr.Code)
	require.Contains(t, customErr.Message, "narrow your filter")

	// Selecting minimal fields on the same range fits within the tighter budget.
	res, err = c.query.QueryLogs(c.m.Ctx, json.RawMessage(`{
		"fromBlock": "0x1",
		"toBlock": "0x1",
		"fields": {"logs": ["logIndex"]}
	}`))
	require.NoError(t, err)
	require.Len(t, wire(t, res).Data["logs"], 5)

	// Selecting frameReceipts must charge for nested frame logs in the page byte budget.
	bigLog := &types.Log{
		Topics: []common.Hash{common.HexToHash("0x1"), common.HexToHash("0x2")},
		Data:   make([]byte, 4096),
	}
	frameObj := queryObject{
		parts: [2]jsonstream.Marshaler{
			&ethapi.RPCTransaction{},
			&ethutils.RPCReceipt{
				FrameReceipts: types.FrameReceipts{
					{Status: types.ReceiptStatusSuccessful, Logs: types.Logs{bigLog}},
				},
			},
		},
	}
	onlyFrameReceipts := estimateQueryObjectBytes(frameObj, map[string]bool{"frameReceipts": true})
	withoutFrameReceipts := estimateQueryObjectBytes(frameObj, map[string]bool{"hash": true})
	require.Greater(t, onlyFrameReceipts, 2*len(bigLog.Data))
	require.Less(t, withoutFrameReceipts, 200)
}

type spyBlockReader struct {
	dbservices.FullBlockReader
	blockWithSendersCalls atomic.Int64
	blockTxnHashesCalls   atomic.Int64
}

func (s *spyBlockReader) BlockWithSenders(ctx context.Context, tx kv.Getter, hash common.Hash, blockHeight uint64) (*types.Block, []common.Address, error) {
	s.blockWithSendersCalls.Add(1)
	return s.FullBlockReader.BlockWithSenders(ctx, tx, hash, blockHeight)
}

func (s *spyBlockReader) BlockTxnHashes(ctx context.Context, tx kv.Getter, hash common.Hash, blockHeight uint64) (*types.Block, []common.Hash, uint64, error) {
	s.blockTxnHashesCalls.Add(1)
	return s.FullBlockReader.BlockTxnHashes(ctx, tx, hash, blockHeight)
}

func TestQueryBlocksUsesReadBlockTxnHashesForSize(t *testing.T) {
	t.Parallel()
	c := newQueryChain(t)
	spy := &spyBlockReader{FullBlockReader: c.query._blockReader}
	c.query._blockReader = spy

	res, err := c.query.QueryBlocks(c.m.Ctx, json.RawMessage(`{"fromBlock":"0x1","toBlock":"0x5"}`))
	require.NoError(t, err)
	blocks := decodeObjects(t, wire(t, res).Data["blocks"])
	require.Len(t, blocks, 5)
	for _, b := range blocks {
		require.Contains(t, b, "size")
	}
	require.Equal(t, int64(0), spy.blockWithSendersCalls.Load(), "eth_queryBlocks should not decode full blocks with senders just for size")
	require.Equal(t, int64(5), spy.blockTxnHashesCalls.Load())
}

func TestQueryMultiAddressAndSelectorMapFiltering(t *testing.T) {
	t.Parallel()
	c := newQueryChain(t)

	// Multi-address and multi-selector filters exercise the O(1) map paths.
	raw, err := json.Marshal(map[string]any{
		"fromBlock": "0x1", "toBlock": "0x14",
		"filter": map[string]any{
			"to":       []common.Address{c.emitters[0], c.emitters[2]},
			"selector": []string{"0x0a000000", "0x0c000000"},
		},
	})
	require.NoError(t, err)

	txRes, err := c.query.QueryTransactions(c.m.Ctx, raw)
	require.NoError(t, err)
	txs := decodeObjects(t, wire(t, txRes).Data["transactions"])
	require.NotEmpty(t, txs)

	trRes, err := c.query.QueryTraces(c.m.Ctx, raw)
	require.NoError(t, err)
	traces := decodeObjects(t, wire(t, trRes).Data["traces"])
	require.Equal(t, objectKeys(txs, "blockNumber", "transactionIndex"), objectKeys(traces, "blockNumber", "transactionIndex"))
}
