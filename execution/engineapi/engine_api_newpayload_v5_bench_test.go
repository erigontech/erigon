package engineapi

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/engineapi/engine_types"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/rpc"
)

const benchV5GasLimit = 300_000_000

type benchV5Case struct {
	name                  string
	txs, txDataSize       int
	balAccounts, balSlots int
	balReads, balChanges  int
}

// bal: 2500 × (1 + 40 + 18) = 147,500 BAL items, about gasLimit/BalItemCost. txs: about 10 MB of calldata.
var benchV5Cases = []benchV5Case{
	{name: "bal", txs: 500, txDataSize: 100, balAccounts: 2500, balSlots: 40, balReads: 18, balChanges: 2},
	{name: "txs", txs: 80, txDataSize: 128 << 10, balAccounts: 80, balSlots: 1, balReads: 0, balChanges: 1},
}

func makeBenchV5Payload(b *testing.B, c benchV5Case) *engine_types.ExecutionPayload {
	b.Helper()
	rng := rand.New(rand.NewPCG(1, 2))
	key, err := crypto.GenerateKey()
	if err != nil {
		b.Fatal(err)
	}
	signer := types.LatestSignerForChainID(uint256.NewInt(1))
	to := common.Address{0x11}
	txs := make([]hexutil.Bytes, c.txs)
	for i := range txs {
		data := make([]byte, c.txDataSize)
		for j := range data {
			data[j] = byte(rng.Uint32())
		}
		txn := types.MustSignNewTx(key, *signer, &types.DynamicFeeTransaction{
			CommonTx: types.CommonTx{Nonce: uint64(i), GasLimit: 21000 + uint64(len(data))*40, To: &to, Value: *uint256.NewInt(1), Data: data},
			ChainID:  *uint256.NewInt(1),
			TipCap:   *uint256.NewInt(1_000_000_000),
			FeeCap:   *uint256.NewInt(10_000_000_000),
		})
		var buf bytes.Buffer
		if err := txn.MarshalBinary(&buf); err != nil {
			b.Fatal(err)
		}
		txs[i] = buf.Bytes()
	}

	randHash := func(prefix uint32) common.Hash {
		var h common.Hash
		for i := 0; i < 32; i += 8 {
			binary.BigEndian.PutUint64(h[i:], rng.Uint64())
		}
		binary.BigEndian.PutUint32(h[:4], prefix)
		return h
	}
	bal := make(types.BlockAccessList, c.balAccounts)
	for a := range bal {
		ac := &bal[a]
		binary.BigEndian.PutUint32(ac.Address[:4], uint32(a+1))
		for s := range c.balSlots {
			sc := types.SlotChanges{Slot: accounts.InternKey(randHash(uint32(s + 1)))}
			for ch := range c.balChanges {
				sc.Changes = append(sc.Changes, &types.StorageChange{Index: uint32(1 + ch*c.txs/c.balChanges), Value: uint256.Int{rng.Uint64(), rng.Uint64(), rng.Uint64(), rng.Uint64()}})
			}
			ac.StorageChanges = append(ac.StorageChanges, sc)
		}
		for r := range c.balReads {
			ac.StorageReads = append(ac.StorageReads, randHash(uint32(c.balSlots+r+1)))
		}
		ac.BalanceChanges = []*types.BalanceChange{{Index: 1, Value: *uint256.NewInt(rng.Uint64())}}
		ac.NonceChanges = []*types.NonceChange{{Index: 1, Value: uint64(a)}}
	}
	balBytes, err := types.EncodeBlockAccessListBytes(bal)
	if err != nil {
		b.Fatal(err)
	}
	balHex := hexutil.Bytes(balBytes)

	zero, slot := hexutil.Uint64(0), hexutil.Uint64(1)
	return &engine_types.ExecutionPayload{
		ParentHash:      common.Hash{0x01},
		FeeRecipient:    to,
		StateRoot:       common.Hash{0x02},
		ReceiptsRoot:    common.Hash{0x03},
		LogsBloom:       make([]byte, 256),
		PrevRandao:      common.Hash{0x04},
		BlockNumber:     1,
		GasLimit:        benchV5GasLimit,
		GasUsed:         benchV5GasLimit / 2,
		Timestamp:       1700000000,
		ExtraData:       []byte("benchmark"),
		BaseFeePerGas:   (*hexutil.U256)(uint256.NewInt(1_000_000_000)),
		BlockHash:       common.Hash{0x05},
		Transactions:    txs,
		Withdrawals:     []*types.Withdrawal{},
		BlobGasUsed:     &zero,
		ExcessBlobGas:   &zero,
		SlotNumber:      &slot,
		BlockAccessList: &balHex,
	}
}

type npV5Stub struct{ n int }

func (s *npV5Stub) NewPayloadV5(ctx context.Context, payload *engine_types.ExecutionPayload,
	expectedBlobHashes []common.Hash, parentBeaconBlockRoot *common.Hash, executionRequests []hexutil.Bytes,
) (*engine_types.PayloadStatus, error) {
	s.n = len(payload.Transactions) + len(*payload.BlockAccessList)
	return &engine_types.PayloadStatus{Status: engine_types.ValidStatus}, nil
}

// BenchmarkNewPayloadV5JSON measures the RPC layer: reading the request and decoding its params.
func BenchmarkNewPayloadV5JSON(b *testing.B) {
	for _, c := range benchV5Cases {
		payload := makeBenchV5Payload(b, c)
		enc, err := json.Marshal(payload)
		if err != nil {
			b.Fatal(err)
		}
		body := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"engine_newPayloadV5","params":[%s,[],%q,[]]}`, enc, common.Hash{0x42})
		b.Run(fmt.Sprintf("%s/mb=%d", c.name, len(body)>>20), func(b *testing.B) {
			stub := &npV5Stub{}
			srv := rpc.NewServer(50, false, false, false, log.New(), 0)
			srv.SetTrustContentLength(true)
			srv.SetReuseBodyBuffer()
			if err := srv.RegisterName("engine", stub); err != nil {
				b.Fatal(err)
			}
			defer srv.Stop()
			b.ReportAllocs()
			b.SetBytes(int64(len(body)))
			for b.Loop() {
				r := httptest.NewRequestWithContext(b.Context(), http.MethodPost, "/", strings.NewReader(body))
				r.Header.Set("content-type", "application/json")
				w := httptest.NewRecorder()
				srv.ServeHTTP(w, r)
				if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "VALID") {
					b.Fatalf("status %d: %s", w.Code, w.Body.String())
				}
			}
			b.StopTimer()
			if stub.n != len(payload.Transactions)+len(*payload.BlockAccessList) {
				b.Fatalf("stub saw %d", stub.n)
			}
		})
	}
}

// BenchmarkNewPayloadV5RLP measures what newPayload decodes and hashes from the payload's RLP fields.
func BenchmarkNewPayloadV5RLP(b *testing.B) {
	srv := NewEngineServer(log.New(), allForksChainConfig(), &stubExecutionModule{}, nil, false, false, false, true, nil, nil, 0, 0)
	for _, c := range benchV5Cases {
		payload := makeBenchV5Payload(b, c)
		b.Run(fmt.Sprintf("%s/mb=%d", c.name, (len(*payload.BlockAccessList)+c.txs*c.txDataSize)>>20), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				bal, err := types.DecodeBlockAccessListSidecarForBlock(*payload.BlockAccessList, benchV5GasLimit, len(payload.Transactions), false)
				if err != nil {
					b.Fatal(err)
				}
				if _, err := bal.Hash(); err != nil {
					b.Fatal(err)
				}
				if _, status := srv.decodePayloadTransactions(payload.Transactions, benchV5GasLimit, true); status != nil {
					b.Fatal(status.ValidationError.Error())
				}
				txs := make([][]byte, len(payload.Transactions))
				for i, transaction := range payload.Transactions {
					txs[i] = transaction
				}
				types.DeriveSha(types.BinaryTransactions(txs))
			}
		})
	}
}
