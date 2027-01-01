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

package graphql

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/erigontech/erigon/cmd/rpcdaemon/cli/httpcfg"
	"github.com/erigontech/erigon/cmd/rpcdaemon/rpcdaemontest"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/direct"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/node/gointerfaces/txpoolproto"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/jsonrpc"
	"github.com/erigontech/erigon/rpc/rpccfg"
	"github.com/erigontech/erigon/rpc/rpchelper"
)

func TestGraphQLRequestBodyLimit(t *testing.T) {
	t.Parallel()

	h := CreateHandler(nil)
	send := func(body io.Reader, contentLength int64) *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, urlPath, body)
		req.Header.Set("Content-Type", "application/json")
		req.ContentLength = contentLength
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	small := `{"query":"{__typename}"}`
	rec := send(strings.NewReader(small), int64(len(small)))
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

	big := small + strings.Repeat(" ", maxRequestBodySize)
	rec = send(strings.NewReader(big), int64(len(big)))
	require.Equal(t, http.StatusRequestEntityTooLarge, rec.Code)

	rec = send(bytes.NewReader([]byte(big)), -1)
	require.NotEqual(t, http.StatusOK, rec.Code, "a body without Content-Length must be cut off at the limit too")
}

type overloadedGraphQLAPI struct{ jsonrpc.GraphQLAPI }

func (overloadedGraphQLAPI) GasPrice(context.Context) (string, error) {
	return "", kv.ErrReadTxLimitExceeded
}

func (overloadedGraphQLAPI) GetChainID(context.Context) (*uint256.Int, error) {
	return nil, kv.ErrReadTxLimitExceeded
}

func TestGraphQLReadTxLimitIsServiceUnavailable(t *testing.T) {
	t.Parallel()

	h := CreateHandler([]rpc.API{{Service: overloadedGraphQLAPI{}}})
	for _, field := range []string{"gasPrice", "chainID"} {
		t.Run(field, func(t *testing.T) {
			query := `{"query":"{` + field + `}"}`
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, urlPath, strings.NewReader(query))
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)

			require.Equal(t, http.StatusServiceUnavailable, rec.Code, rec.Body.String())
			require.Equal(t, "1", rec.Header().Get("Retry-After"))
		})
	}
}

func queryGraphQL(m *execmoduletester.ExecModuleTester, txPool txpoolproto.TxpoolClient) func(t *testing.T, q string) string {
	return queryGraphQLWithBackend(m, nil, txPool)
}

func queryGraphQLWithBackend(m *execmoduletester.ExecModuleTester, backend rpchelper.ApiBackend, txPool txpoolproto.TxpoolClient) func(t *testing.T, q string) string {
	h := CreateHandler(jsonrpc.APIList(context.Background(), m.DB, backend, txPool, nil, nil, m.StateCache, m.BlockReader,
		&httpcfg.HttpCfg{GraphQLEnabled: true, Gascap: rpccfg.DefaultGasCap, Dirs: m.Dirs}, m.Engine, m.Log, nil, nil))
	return func(t *testing.T, q string) string {
		t.Helper()
		body, err := json.Marshal(map[string]string{"query": q})
		require.NoError(t, err)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, urlPath, bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec.Body.String()
	}
}

func byHash(b *types.Block, fields string) string {
	return `{block(hash:"` + b.Hash().Hex() + `"){` + fields + `}}`
}

// State history exists only for the canonical chain, so reading the state of an orphaned block must
// be an error, not the state of the canonical block at the same height.
func TestGraphQLStateOfBlockByHash(t *testing.T) {
	t.Parallel()

	m, chain, orphans := rpcdaemontest.CreateTestExecModule(t)
	query := queryGraphQL(m, nil)

	// Block 3 of the canonical chain deploys a token; its minter is in slot 2.
	canonical, orphan := chain.Blocks[2], orphans[0].Blocks[2]
	require.Equal(t, canonical.NumberU64(), orphan.NumberU64())
	token := types.CreateAddress(m.Address, 2).Hex()
	storage := `storage(slot:"` + common.Hash{31: 2}.Hex() + `")`

	for _, field := range []string{"balance", "transactionCount", "code", storage} {
		fieldName, _, _ := strings.Cut(field, "(")
		account := `account(address:"` + token + `"){` + field + `}`
		for name, q := range map[string]string{
			"account": byHash(orphan, account),
			"miner":   byHash(orphan, `miner{`+field+`}`),
			"parent":  byHash(orphans[0].Blocks[3], `parent{`+account+`}`),
		} {
			t.Run("orphan/"+name+"/"+fieldName, func(t *testing.T) {
				got := query(t, q)
				require.Contains(t, got, orphan.Hash().Hex()[2:]+" is not currently canonical")
				require.Regexp(t, `"data":{"block":(null|{"parent":null})}`, got)
			})
		}
	}

	minter := `(data:{to:"` + token + `" data:"0x07546172"})` // minter()
	for name, field := range map[string]string{"call": `call` + minter + `{data status}`, "estimateGas": `estimateGas` + minter} {
		t.Run("orphan/"+name, func(t *testing.T) {
			got := query(t, byHash(orphan, field))
			require.Contains(t, got, orphan.Hash().Hex()[2:]+" is not currently canonical")
			require.Regexp(t, `"data":{"block":(null|{"call":null})}`, got)
		})
	}

	t.Run("orphan without a state read", func(t *testing.T) {
		require.JSONEq(t, `{"data":{"block":{"number":"0x3","miner":{"address":"0x0000000000000000000000000000000000000000"},"account":{"address":"`+strings.ToLower(token)+`"}}}}`,
			query(t, byHash(orphan, `number miner{address} account(address:"`+token+`"){address}`)))
	})

	t.Run("orphan with an explicit block", func(t *testing.T) {
		require.JSONEq(t, `{"data":{"block":{"miner":{"transactionCount":"0x0"}}}}`, query(t, byHash(orphan, `miner(block:3){transactionCount}`)))
	})

	t.Run("canonical", func(t *testing.T) {
		fields := `token:account(address:"` + token + `"){balance transactionCount code ` + storage + `} sender:account(address:"` + m.Address.Hex() + `"){balance transactionCount} miner{balance}
			call` + minter + `{data status} estimateGas` + minter
		got := query(t, byHash(canonical, fields))
		require.Equal(t, query(t, `{block(number:3){`+fields+`}}`), got)
		require.Contains(t, got, `"token":{"balance":"0x0","transactionCount":"0x1","code":"0x60`)
		require.Contains(t, got, `"sender":{"balance":"0x7c`)
		require.Contains(t, got, `"call":{"data":"0x0000000000000000000000000d3ab14bbad3d99f4203bd7a11acb94882050e7e","status":"0x1"},"estimateGas":"0x`)
	})

	t.Run("genesis", func(t *testing.T) {
		account := `account(address:"` + m.Address.Hex() + `"){balance transactionCount}`
		want := `{"balance":"0x7ce66c50e2840000","transactionCount":"0x0"}`
		require.JSONEq(t, `{"data":{"block":{"account":`+want+`}}}`, query(t, byHash(m.Genesis, account)))
		// The parent of the first orphan is canonical.
		require.JSONEq(t, `{"data":{"block":{"parent":{"account":`+want+`}}}}`, query(t, byHash(orphans[0].Blocks[0], `parent{`+account+`}`)))
	})
}

func TestGraphQLTransactionAccountsOfOrphanedBlock(t *testing.T) {
	t.Parallel()

	m := execmoduletester.New(t)
	to := common.Address{1}
	txn, err := types.SignTx(types.NewTransaction(0, to, uint256.NewInt(1234), params.TxGas, uint256.NewInt(10*common.GWei), nil), *types.LatestSignerForChainID(m.ChainConfig.ChainID), m.Key)
	require.NoError(t, err)
	orphans, err := m.GenerateChain(1, func(_ int, b *blockgen.BlockGen) { b.AddTx(txn) })
	require.NoError(t, err)
	canonical, err := m.GenerateChain(2, func(_ int, b *blockgen.BlockGen) { b.SetExtra([]byte("canonical")) })
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(orphans))
	require.NoError(t, m.InsertChain(canonical))
	query, orphan := queryGraphQL(m, nil), orphans.Blocks[0]

	require.JSONEq(t, `{"data":{"block":{"transactions":[{"from":{"address":"`+strings.ToLower(m.Address.Hex())+`"},"to":{"address":"`+to.Hex()+`"}}]}}}`,
		query(t, byHash(orphan, `transactions{from{address} to{address}}`)))
	for _, account := range []string{"from", "to"} {
		require.Contains(t, query(t, byHash(orphan, `transactions{`+account+`{balance}}`)), orphan.Hash().Hex()[2:]+" is not currently canonical")
	}
}

func TestGraphQLRejectsMalformedHash(t *testing.T) {
	t.Parallel()

	m := execmoduletester.New(t)
	txn, err := types.SignTx(types.NewTransaction(0, common.Address{1}, uint256.NewInt(1234), params.TxGas, uint256.NewInt(10*common.GWei), nil), *types.LatestSignerForChainID(m.ChainConfig.ChainID), m.Key)
	require.NoError(t, err)
	chain, err := m.GenerateChain(1, func(_ int, b *blockgen.BlockGen) { b.AddTx(txn) })
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(chain))
	query := queryGraphQL(m, nil)

	for field, hash := range map[string]string{"transaction": txn.Hash().Hex(), "block": chain.Blocks[0].Hash().Hex()} {
		require.JSONEq(t, `{"data":{"`+field+`":{"hash":"`+hash+`"}}}`, query(t, `{`+field+`(hash:"`+hash+`"){hash}}`))
		for name, malformed := range map[string]string{
			"too long":  "0xff" + hash[2:],
			"too short": "0x" + hash[4:],
			"no prefix": hash[2:],
			"no digits": "0x",
			"empty":     "",
			"not hex":   "0xzz" + hash[4:],
		} {
			t.Run(field+"/"+name, func(t *testing.T) {
				got := query(t, `{`+field+`(hash:"`+malformed+`"){hash}}`)
				require.Contains(t, got, `"message":"invalid `+field+` hash \"`+malformed+`\": `)
				require.Contains(t, got, `"data":{"`+field+`":null}`)
			})
		}
	}
}

func TestGraphQLLogsRejectMalformedTopic(t *testing.T) {
	t.Parallel()

	m, chain, _ := rpcdaemontest.CreateTestExecModule(t)
	query := queryGraphQL(m, nil)

	// Block 10 emits one log.
	block := chain.Blocks[9]
	logs := func(topic string) map[string]string {
		filter := `topics:[["` + topic + `"]]`
		return map[string]string{
			"top level": `{logs(filter:{fromBlock:10,toBlock:10,` + filter + `}){topics}}`,
			"block":     byHash(block, `logs(filter:{`+filter+`}){topics}`),
		}
	}
	var res struct {
		Data struct {
			Block struct{ Logs []struct{ Topics []string } }
		}
	}
	require.NoError(t, json.Unmarshal([]byte(query(t, byHash(block, `logs(filter:{}){topics}`))), &res))
	require.Len(t, res.Data.Block.Logs, 1)
	topic := res.Data.Block.Logs[0].Topics[0]

	for name, q := range logs(topic) {
		got := query(t, q)
		require.Contains(t, got, `"topics":["`+topic+`"`, name)
		require.NotContains(t, got, "errors", name)
	}
	malformed := "0xff" + topic[2:]
	for name, q := range logs(malformed) {
		require.Contains(t, query(t, q), `"message":"invalid topic \"`+malformed+`\": `, name)
	}
}

func TestGraphQLOmmers(t *testing.T) {
	t.Parallel()

	m := execmoduletester.New(t)
	var ommers []*types.Header
	chain, err := m.GenerateChain(3, func(i int, b *blockgen.BlockGen) {
		if i != 2 {
			return
		}
		for num := range 2 {
			ommer := b.PrevBlock(num).Header()
			ommer.Extra = []byte("ommer")
			ommer.Coinbase = common.Address{byte(num + 1)}
			ommers = append(ommers, ommer)
			b.AddUncle(ommer)
		}
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(chain))
	query := queryGraphQL(m, nil)

	const fields = `number hash parent{number hash} nonce transactionsRoot stateRoot receiptsRoot miner{address} extraData gasLimit gasUsed baseFeePerGas
		timestamp logsBloom mixHash difficulty totalDifficulty ommerHash transactionCount transactions{hash} ommerCount ommers{hash} ommerAt(index:0){hash}`
	td := new(uint256.Int).Set(&m.Genesis.HeaderNoCopy().Difficulty)
	want := make([]string, len(ommers))
	for i, h := range ommers {
		// The parent of an ommer is canonical, so only the difficulty of the ommer itself is added.
		ommerTd := new(uint256.Int).Add(td, &h.Difficulty)
		td.Add(td, &chain.Blocks[i].HeaderNoCopy().Difficulty)
		want[i] = fmt.Sprintf(`{"number":"0x%x","hash":"%s","parent":{"number":"0x%x","hash":"%s"},"nonce":"%s","transactionsRoot":"%s","stateRoot":"%s","receiptsRoot":"%s",
			"miner":{"address":"%s"},"extraData":"0x6f6d6d6572","gasLimit":"0x%x","gasUsed":"0x%x","baseFeePerGas":null,"timestamp":"0x%x","logsBloom":"%s","mixHash":"%s",
			"difficulty":"%s","totalDifficulty":"%s","ommerHash":"%s","transactionCount":null,"transactions":null,"ommerCount":null,"ommers":null,"ommerAt":null}`,
			i+1, h.Hash().Hex(), i, h.ParentHash.Hex(), hexutil.Encode(h.Nonce[:]), h.TxHash.Hex(), h.Root.Hex(), h.ReceiptHash.Hex(),
			hexutil.Encode(h.Coinbase[:]), h.GasLimit, h.GasUsed, h.Time, hexutil.Encode(h.Bloom[:]), h.MixDigest.Hex(),
			h.Difficulty.Hex(), ommerTd.Hex(), h.UncleHash.Hex())
	}

	require.JSONEq(t, `{"data":{"block":{"ommerCount":"0x2","ommers":[`+want[0]+`,`+want[1]+`]}}}`, query(t, `{block(number:3){ommerCount ommers{`+fields+`}}}`))
	require.JSONEq(t, `{"data":{"block":{"first":`+want[0]+`,"last":`+want[1]+`,"negative":null,"outOfBounds":null}}}`,
		query(t, byHash(chain.Blocks[2], `first:ommerAt(index:0){`+fields+`} last:ommerAt(index:1){`+fields+`} negative:ommerAt(index:-1){hash} outOfBounds:ommerAt(index:2){hash}`)))
	require.JSONEq(t, `{"data":{"block":{"ommerCount":"0x0","ommers":[],"ommerAt":null}}}`, query(t, `{block(number:2){ommerCount ommers{hash} ommerAt(index:0){hash}}}`))

	require.Contains(t, query(t, `{block(number:3){ommers{miner{balance}}}}`), "block not found")

	// Old total difficulties are pruned. The parent of the second ommer is block 1.
	require.NoError(t, m.DB.Update(t.Context(), func(tx kv.RwTx) error {
		return tx.Delete(kv.HeaderTD, dbutils.HeaderKey(1, chain.Blocks[0].Hash()))
	}))
	require.JSONEq(t, `{"data":{"block":{"ommerAt":{"number":"0x2","totalDifficulty":"0x0"}}}}`, query(t, `{block(number:3){ommerAt(index:1){number totalDifficulty}}}`))
}

func TestGraphQLRawFields(t *testing.T) {
	t.Parallel()

	m := execmoduletester.New(t)
	signer := *types.LatestSignerForChainID(m.ChainConfig.ChainID)
	// The init code emits an empty log, so that the receipt has one.
	logCode := hexutil.MustDecode("0x60006000a000")
	var ommer *types.Header
	chain, err := m.GenerateChain(2, func(i int, b *blockgen.BlockGen) {
		if i != 1 {
			return
		}
		for _, txn := range []types.Transaction{
			types.NewTransaction(0, common.Address{1}, uint256.NewInt(1234), params.TxGas, uint256.NewInt(10*common.GWei), nil),
			&types.AccessListTx{LegacyTx: types.LegacyTx{CommonTx: types.CommonTx{Nonce: 1, GasLimit: 100_000, Data: logCode}, GasPrice: *uint256.NewInt(10 * common.GWei)}, ChainID: *m.ChainConfig.ChainID},
		} {
			signed, err := types.SignTx(txn, signer, m.Key)
			require.NoError(t, err)
			b.AddTx(signed)
		}
		ommer = b.PrevBlock(0).Header()
		ommer.Extra = []byte("ommer")
		b.AddUncle(ommer)
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(chain))
	query, block := queryGraphQL(m, nil), chain.Blocks[1]

	toRLP := func(v any) string {
		encoded, err := rlp.EncodeToBytes(v)
		require.NoError(t, err)
		return hexutil.Encode(encoded)
	}
	raw, rawHeader := toRLP(block), toRLP(block.HeaderNoCopy())
	txns := make([]string, len(block.Transactions()))
	for i, txn := range block.Transactions() {
		var encoded bytes.Buffer
		require.NoError(t, txn.MarshalBinary(&encoded))
		receipt, err := chain.Receipts[1][i].MarshalBinary()
		require.NoError(t, err)
		require.Len(t, chain.Receipts[1][i].Logs, i)
		txns[i] = fmt.Sprintf(`{"raw":"%#x","rawReceipt":"%#x"}`, encoded.Bytes(), receipt)
	}

	const fields = `raw rawHeader transactions{raw rawReceipt} ommers{raw rawHeader}`
	want := `{"data":{"block":{"raw":"` + raw + `","rawHeader":"` + rawHeader + `","transactions":[` + strings.Join(txns, ",") + `],"ommers":[{"raw":"0x","rawHeader":"` + toRLP(ommer) + `"}]}}}`
	require.JSONEq(t, want, query(t, `{block(number:2){`+fields+`}}`))
	require.JSONEq(t, want, query(t, byHash(block, fields)))

	require.JSONEq(t, `{"data":{"block":{"parent":{"raw":"`+toRLP(chain.Blocks[0])+`","rawHeader":"`+toRLP(chain.Blocks[0].HeaderNoCopy())+`"}}}}`,
		query(t, `{block(number:2){parent{raw rawHeader}}}`))
	require.JSONEq(t, `{"data":{"logs":[{"transaction":`+txns[1]+`}]}}`, query(t, `{logs(filter:{fromBlock:2 toBlock:2}){transaction{raw rawReceipt}}}`))
	require.JSONEq(t, `{"data":{"transaction":{"block":{"raw":"`+raw+`","rawHeader":"`+rawHeader+`"}}}}`,
		query(t, `{transaction(hash:"`+block.Transactions()[0].Hash().Hex()+`"){block{raw rawHeader}}}`))
}

func TestGraphQLNextBaseFeeAndEffectiveTip(t *testing.T) {
	t.Parallel()

	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	config := *chain.TestChainBerlinConfig
	config.LondonBlock = common.NewUint64(2)
	// The gas limit doubles in the first London block, so its gas target is the 84000 of the genesis block.
	m := execmoduletester.New(t, execmoduletester.WithKey(key), execmoduletester.WithGenesisSpec(&types.Genesis{
		Config: &config, GasLimit: 4 * params.TxGas,
		Alloc: types.GenesisAlloc{crypto.PubkeyToAddress(key.PublicKey): {Balance: big.NewInt(common.Ether)}},
	}))
	signer := *types.LatestSignerForChainID(config.ChainID)
	var nonce uint64
	commonTx := func() types.CommonTx {
		nonce++
		return types.CommonTx{Nonce: nonce - 1, GasLimit: params.TxGas, To: &common.Address{1}}
	}
	legacy := func(gasPrice uint64) types.Transaction {
		return &types.LegacyTx{CommonTx: commonTx(), GasPrice: *uint256.NewInt(gasPrice)}
	}
	accessList := func(gasPrice uint64) types.Transaction {
		return &types.AccessListTx{LegacyTx: types.LegacyTx{CommonTx: commonTx(), GasPrice: *uint256.NewInt(gasPrice)}, ChainID: *config.ChainID}
	}
	dynamicFee := func(tipCap, feeCap uint64) types.Transaction {
		return &types.DynamicFeeTransaction{
			CommonTx: commonTx(),
			ChainID:  *config.ChainID, TipCap: *uint256.NewInt(tipCap), FeeCap: *uint256.NewInt(feeCap),
		}
	}
	const gwei = common.GWei
	txns := [][]types.Transaction{
		{legacy(3 * gwei)},
		{accessList(10 * gwei), dynamicFee(2*gwei, 5*gwei), dynamicFee(2*gwei, 2.5*gwei)},
		{legacy(10 * gwei), legacy(10 * gwei), legacy(10 * gwei), legacy(10 * gwei), legacy(10 * gwei)},
		{},
	}
	pack, err := m.GenerateChain(len(txns), func(i int, b *blockgen.BlockGen) {
		for _, txn := range txns[i] {
			signed, err := types.SignTx(txn, signer, key)
			require.NoError(t, err)
			b.AddTx(signed)
		}
		if i == 3 {
			ommer := b.PrevBlock(2).Header()
			ommer.GasUsed = ommer.GasLimit / 2
			b.AddUncle(ommer)
		}
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(pack))
	query := queryGraphQL(m, nil)

	const fields = `nextBaseFeePerGas transactions{effectiveTip}`
	blocks := append([]*types.Block{m.Genesis}, pack.Blocks...)
	for number, want := range []struct {
		nextBaseFee string
		tips        []string
	}{
		{`null`, nil},
		{`"0x3b9aca00"`, []string{"0xb2d05e00"}}, // the initial base fee, and the whole gas price
		// Used 63000 of 84000: 1000000000 - 1000000000*21000/84000/8 = 968750000.
		// The last tip is limited by the fee cap: 2.5 - 1 gwei.
		{`"0x39bdf3b0"`, []string{"0x218711a00", "0x77359400", "0x59682f00"}},
		// Used 105000 of 84000: 968750000 + 968750000*21000/84000/8 = 999023437.
		// Each tip is 10000000000 - 968750000 = 9031250000.
		{`"0x3b8be34d"`, []string{"0x21a4df050", "0x21a4df050", "0x21a4df050", "0x21a4df050", "0x21a4df050"}},
	} {
		tips := make([]string, len(want.tips))
		for i, tip := range want.tips {
			tips[i] = `{"effectiveTip":"` + tip + `"}`
		}
		wantBlock := `{"nextBaseFeePerGas":` + want.nextBaseFee + `,"transactions":[` + strings.Join(tips, ",") + `]}`
		require.JSONEq(t, `{"data":{"block":`+wantBlock+`}}`, query(t, fmt.Sprintf(`{block(number:%d){%s}}`, number, fields)))
		require.JSONEq(t, `{"data":{"block":`+wantBlock+`}}`, query(t, byHash(blocks[number], fields)))
		require.JSONEq(t, `{"data":{"block":{"baseFeePerGas":`+want.nextBaseFee+`,"parent":`+wantBlock+`}}}`,
			query(t, fmt.Sprintf(`{block(number:%d){baseFeePerGas parent{%s}}}`, number+1, fields)))
	}

	// The ommer of block 4, at height 3, used exactly its gas target, so its base fee does not change.
	require.JSONEq(t, `{"data":{"block":{"ommers":[{"baseFeePerGas":"0x39bdf3b0","nextBaseFeePerGas":"0x39bdf3b0"}]}}}`,
		query(t, `{block(number:4){ommers{baseFeePerGas nextBaseFeePerGas}}}`))
	require.JSONEq(t, `{"data":{"transaction":{"effectiveTip":"0x59682f00"}}}`,
		query(t, `{transaction(hash:"`+pack.Blocks[1].Transactions()[2].Hash().Hex()+`"){effectiveTip}}`))
}

type syncingBackend struct {
	rpchelper.ApiBackend
	reply *remoteproto.SyncingReply
	err   error
}

func (b syncingBackend) Syncing(context.Context) (*remoteproto.SyncingReply, error) {
	return b.reply, b.err
}

func TestGraphQLSyncing(t *testing.T) {
	t.Parallel()

	m := execmoduletester.New(t)
	const q = `{syncing{startingBlock currentBlock highestBlock}}`
	reply := &remoteproto.SyncingReply{Syncing: true, StartingBlock: proto.Uint64(100), CurrentBlock: 150, LastNewBlockSeen: 500}
	require.JSONEq(t, `{"data":{"syncing":{"startingBlock":"0x64","currentBlock":"0x96","highestBlock":"0x1f4"}}}`,
		queryGraphQLWithBackend(m, syncingBackend{reply: reply}, nil)(t, q))

	synced := &remoteproto.SyncingReply{StartingBlock: proto.Uint64(100), CurrentBlock: 500, LastNewBlockSeen: 500}
	require.JSONEq(t, `{"data":{"syncing":null}}`, queryGraphQLWithBackend(m, syncingBackend{reply: synced}, nil)(t, q))

	got := queryGraphQLWithBackend(m, syncingBackend{err: errors.New("backend error")}, nil)(t, q)
	require.Contains(t, got, `"message":"backend error"`)
	require.Contains(t, got, `"data":{"syncing":null}`)
}

func TestGraphQLTransactionBeforeAndAfterMining(t *testing.T) {
	m := execmoduletester.New(t, execmoduletester.WithTxPool())
	txn, err := types.SignTx(types.NewTransaction(0, common.Address{1}, uint256.NewInt(1234), params.TxGas, uint256.NewInt(10*common.GWei), nil), *types.LatestSignerForChainID(m.ChainConfig.ChainID), m.Key)
	require.NoError(t, err)
	var encoded bytes.Buffer
	require.NoError(t, txn.MarshalBinary(&encoded))
	chain, err := m.GenerateChain(2, func(i int, b *blockgen.BlockGen) {
		if i == 1 {
			b.AddTx(txn)
		}
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(chain.Slice(0, 1))) // starts the txpool
	rawReceipt, err := chain.Receipts[1][0].MarshalBinary()
	require.NoError(t, err)

	query := queryGraphQL(m, direct.NewTxPoolClient(m.TxPoolGrpcServer))

	hash := txn.Hash().Hex()
	byTxnHash := `{transaction(hash:"` + hash + `"){hash value from{address} block{number} index status raw rawReceipt}}`
	want := func(minedFields string) string {
		return `{"data":{"transaction":{"hash":"` + hash + `","raw":"` + hexutil.Encode(encoded.Bytes()) + `","value":"0x4d2","from":{"address":"` + hexutil.Encode(m.Address[:]) + `"},` + minedFields + `}}}`
	}

	require.JSONEq(t, `{"data":{"transaction":null}}`, query(t, byTxnHash))
	require.JSONEq(t, `{"data":{"sendRawTransaction":"`+hash+`"}}`, query(t, `mutation{sendRawTransaction(data:"`+hexutil.Encode(encoded.Bytes())+`")}`))
	require.JSONEq(t, want(`"block":null,"index":null,"status":null,"rawReceipt":"0x"`), query(t, byTxnHash))

	require.NoError(t, m.InsertChain(chain.Slice(1, 2)))
	require.JSONEq(t, want(`"block":{"number":"0x2"},"index":"0x0","status":"0x1","rawReceipt":"`+hexutil.Encode(rawReceipt)+`"`), query(t, byTxnHash))
}
