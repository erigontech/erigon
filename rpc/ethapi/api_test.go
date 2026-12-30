package ethapi

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/rpc/jsonstream"
)

func TestNewRPCTransaction_NullSignature(t *testing.T) {
	to := common.HexToAddress("0x1234567890123456789012345678901234567890")

	tx := &types.LegacyTx{
		CommonTx: types.CommonTx{
			Nonce:    1,
			GasLimit: 21000,
			To:       &to,
		},
	}
	result := NewRPCTransaction(tx, common.Hash{}, 0, 0, 0, nil, nil, 0)
	require.Nil(t, result.V)
	require.Nil(t, result.R)
	require.Nil(t, result.S)
}

func TestNewRPCTransaction_SignedLegacy(t *testing.T) {
	to := common.HexToAddress("0x1234567890123456789012345678901234567890")

	tx := &types.LegacyTx{
		CommonTx: types.CommonTx{
			Nonce:    1,
			GasLimit: 21000,
			To:       &to,
			V:        *uint256.NewInt(27),
			R:        *uint256.NewInt(1),
			S:        *uint256.NewInt(2),
		},
	}
	result := NewRPCTransaction(tx, common.Hash{}, 0, 0, 0, nil, nil, 0)
	require.NotNil(t, result.V)
	require.NotNil(t, result.R)
	require.NotNil(t, result.S)
}

func TestNewRPCTransaction_SignedLegacyEIP155(t *testing.T) {
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	from := crypto.PubkeyToAddress(key.PublicKey)
	to := common.HexToAddress("0x1234567890123456789012345678901234567890")
	chainID := uint256.NewInt(1)
	tx, err := types.SignTx(types.NewTransaction(1, to, uint256.NewInt(0), 21000, uint256.NewInt(1), nil), *types.LatestSignerForChainID(chainID), key)
	require.NoError(t, err)
	result := NewRPCTransaction(tx, common.Hash{}, 0, 0, 0, nil, nil, 0)
	// from is recovered with the chain id derived from the EIP-155 v value.
	require.Equal(t, from, result.From)
	require.NotNil(t, result.ChainID)
	require.Equal(t, chainID.ToBig(), result.ChainID.ToInt())
}

func TestNewRPCTransaction_EIP1559_YParityZero(t *testing.T) {
	to := common.HexToAddress("0x1234567890123456789012345678901234567890")
	chainID := uint256.NewInt(1)

	tx := &types.DynamicFeeTransaction{
		CommonTx: types.CommonTx{
			Nonce:    1,
			GasLimit: 21000,
			To:       &to,
			V:        *uint256.NewInt(0), // yParity=0
			R:        *uint256.NewInt(1),
			S:        *uint256.NewInt(2),
		},
		ChainID: *chainID,
	}
	result := NewRPCTransaction(tx, common.Hash{}, 0, 0, 0, nil, nil, 0)
	require.NotNil(t, result.V)
	require.NotNil(t, result.R)
	require.NotNil(t, result.S)
	require.EqualValues(t, 0, result.V.ToInt().Int64())
}

func TestNewRPCTransaction_EIP1559_AllZeroSig(t *testing.T) {
	to := common.HexToAddress("0x1234567890123456789012345678901234567890")
	chainID := uint256.NewInt(1)

	tx := &types.DynamicFeeTransaction{
		CommonTx: types.CommonTx{
			Nonce:    0,
			GasLimit: 21000,
			To:       &to,
		},
		ChainID: *chainID,
	}
	result := NewRPCTransaction(tx, common.Hash{}, 0, 0, 0, nil, nil, 0)
	require.NotNil(t, result.V)
	require.NotNil(t, result.R)
	require.NotNil(t, result.S)
	require.EqualValues(t, 0, result.V.ToInt().Int64())
	require.EqualValues(t, 0, result.R.ToInt().Int64())
	require.EqualValues(t, 0, result.S.ToInt().Int64())
}

func TestRPCMarshalBlockAllocsPerTransaction(t *testing.T) {
	to := common.HexToAddress("0x1234567890123456789012345678901234567890")
	blockAllocs := func(n int) float64 {
		txs := make([]types.Transaction, n)
		for i := range txs {
			tx := &types.DynamicFeeTransaction{
				CommonTx: types.CommonTx{Nonce: uint64(i), GasLimit: 21000, To: &to, V: *uint256.NewInt(1), R: *uint256.NewInt(2), S: *uint256.NewInt(3)},
				ChainID:  *uint256.NewInt(1),
				TipCap:   *uint256.NewInt(2),
				FeeCap:   *uint256.NewInt(100),
			}
			tx.SetSender(accounts.InternAddress(to))
			tx.Hash()
			txs[i] = tx
		}
		block := types.NewBlock(&types.Header{Number: *uint256.NewInt(7), BaseFee: uint256.NewInt(7)}, txs, nil, nil, nil, nil)
		block.Hash()
		return testing.AllocsPerRun(100, func() { RPCMarshalBlock(block, true, true) })
	}
	require.Equal(t, 1.0, blockAllocs(2)-blockAllocs(1))
}

func txFields(t *testing.T, r SignTransactionResult) map[string]json.RawMessage {
	t.Helper()
	data, err := json.Marshal(r)
	require.NoError(t, err)
	var outer struct {
		Tx json.RawMessage `json:"tx"`
	}
	require.NoError(t, json.Unmarshal(data, &outer))
	var fields map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(outer.Tx, &fields))
	return fields
}

func TestSignTransactionResultMarshalJSON_EIP1559(t *testing.T) {
	to := common.HexToAddress("0x1234567890123456789012345678901234567890")
	chainID := uint256.NewInt(1)
	tx := &types.DynamicFeeTransaction{
		CommonTx: types.CommonTx{
			Nonce:    1,
			GasLimit: 21000,
			To:       &to,
		},
		ChainID: *chainID,
		TipCap:  *uint256.NewInt(1e9),
		FeeCap:  *uint256.NewInt(2e9),
	}
	var buf bytes.Buffer
	require.NoError(t, tx.MarshalBinary(&buf))

	fields := txFields(t, SignTransactionResult{Raw: buf.Bytes(), Tx: NewRPCTransaction(tx, common.Hash{}, 0, 0, 0, nil, nil, 0)})

	// EIP-1559 without known baseFee: gasPrice is null (matching Geth).
	require.Equal(t, "null", string(fields["gasPrice"]), "gasPrice must be null when baseFee is unknown")

	// maxFeePerGas and maxPriorityFeePerGas must be set.
	require.NotEqual(t, "null", string(fields["maxFeePerGas"]))
	require.NotEqual(t, "null", string(fields["maxPriorityFeePerGas"]))

	// unsigned tx: v/r/s must be "0x0", not null.
	require.Equal(t, `"0x0"`, string(fields["v"]))
	require.Equal(t, `"0x0"`, string(fields["r"]))
	require.Equal(t, `"0x0"`, string(fields["s"]))

	// block-placement and sender fields must be absent.
	for _, k := range []string{"from", "blockHash", "blockNumber", "blockTimestamp", "transactionIndex"} {
		_, present := fields[k]
		require.False(t, present, "%s must be absent", k)
	}
}

func TestSignTransactionResultMarshalJSON_Legacy(t *testing.T) {
	to := common.HexToAddress("0x1234567890123456789012345678901234567890")
	tx := &types.LegacyTx{
		CommonTx: types.CommonTx{
			Nonce:    1,
			GasLimit: 21000,
			To:       &to,
		},
		GasPrice: *uint256.NewInt(1e9),
	}
	var buf bytes.Buffer
	require.NoError(t, tx.MarshalBinary(&buf))

	fields := txFields(t, SignTransactionResult{Raw: buf.Bytes(), Tx: NewRPCTransaction(tx, common.Hash{}, 0, 0, 0, nil, nil, 0)})

	// Legacy: gasPrice must be set.
	gasPrice, ok := fields["gasPrice"]
	require.True(t, ok, "gasPrice must be present")
	require.NotEqual(t, "null", string(gasPrice))

	// Legacy: maxFeePerGas and maxPriorityFeePerGas are inapplicable and must be null (matching Geth).
	require.Equal(t, "null", string(fields["maxFeePerGas"]), "maxFeePerGas must be null for legacy tx")
	require.Equal(t, "null", string(fields["maxPriorityFeePerGas"]), "maxPriorityFeePerGas must be null for legacy tx")

	// unsigned tx: v/r/s must be "0x0", not null.
	require.Equal(t, `"0x0"`, string(fields["v"]))
	require.Equal(t, `"0x0"`, string(fields["r"]))
	require.Equal(t, `"0x0"`, string(fields["s"]))
}

func TestSignTransactionResultMarshalJSON_NilTx(t *testing.T) {
	_, err := json.Marshal(SignTransactionResult{Tx: nil})
	require.Error(t, err)
	require.Contains(t, err.Error(), "nil transaction")
}

func TestNewRPCTransaction_AccessList_AllZeroSig(t *testing.T) {
	to := common.HexToAddress("0x1234567890123456789012345678901234567890")
	chainID := uint256.NewInt(1)

	tx := &types.AccessListTx{
		LegacyTx: types.LegacyTx{
			CommonTx: types.CommonTx{
				Nonce:    0,
				GasLimit: 21000,
				To:       &to,
			},
		},
		ChainID: *chainID,
	}
	result := NewRPCTransaction(tx, common.Hash{}, 0, 0, 0, nil, nil, 0)
	require.NotNil(t, result.V)
	require.NotNil(t, result.R)
	require.NotNil(t, result.S)
	require.EqualValues(t, 0, result.V.ToInt().Int64())
	require.EqualValues(t, 0, result.R.ToInt().Int64())
	require.EqualValues(t, 0, result.S.ToInt().Int64())
}

// A blob call with no maxFeePerBlobGas (debug_traceCall accepts one) must
// default the cap to zero rather than dereference the missing field.
func TestToTransactionBlobWithoutMaxFeePerBlobGas(t *testing.T) {
	to := common.HexToAddress("0x1234567890123456789012345678901234567890")
	args := CallArgs{
		To:                  &to,
		BlobVersionedHashes: []common.Hash{{1}},
	}

	txn, err := args.ToTransaction(1_000_000, uint256.NewInt(7))
	require.NoError(t, err)
	blobTx, ok := txn.(*types.BlobTx)
	require.True(t, ok)
	require.True(t, blobTx.MaxFeePerBlobGas.IsZero())
}

// A call may name gasPrice or the dynamic fee fields, not both.
func TestToMessageGasPriceWithDynamicFee(t *testing.T) {
	gasPrice := hexutil.U256(*uint256.NewInt(2_000_000_000))
	maxFee := hexutil.U256(*uint256.NewInt(3_000_000_000))
	args := CallArgs{GasPrice: &gasPrice, MaxFeePerGas: &maxFee}

	_, err := args.ToMessage(50_000_000, uint256.NewInt(1_000_000_000))
	require.ErrorContains(t, err, "both gasPrice and (maxFeePerGas or maxPriorityFeePerGas) specified")
}

// The gas price is min(tip + baseFee, maxFeePerGas). When tip + baseFee
// exceeds 2^256 - 1 the sum is above any fee cap, so the fee cap applies.
func TestToMessageGasPriceFeeCapClamp(t *testing.T) {
	maxU256 := new(uint256.Int).SetAllOne()
	maxU256Minus1 := new(uint256.Int).SubUint64(maxU256, 1)
	gwei := uint256.NewInt(1_000_000_000)

	tests := []struct {
		name    string
		baseFee *uint256.Int
		tip     *uint256.Int
		feeCap  *uint256.Int
		want    *uint256.Int
	}{
		{"overflow, fee cap applies", maxU256, uint256.NewInt(1), gwei, gwei},
		{"overflow, fee cap equals base fee", maxU256, uint256.NewInt(1), maxU256, maxU256},
		{"no overflow, fee cap applies", maxU256Minus1, uint256.NewInt(1), gwei, gwei},
		{"no overflow, sum applies", uint256.NewInt(10), uint256.NewInt(2), uint256.NewInt(100), uint256.NewInt(12)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			feeCap := hexutil.U256(*tt.feeCap)
			tip := hexutil.U256(*tt.tip)
			args := CallArgs{MaxFeePerGas: &feeCap, MaxPriorityFeePerGas: &tip}

			msg, err := args.ToMessage(50_000_000, tt.baseFee)
			require.NoError(t, err)
			require.Equal(t, tt.want, msg.GasPrice())
		})
	}
}

// A mined transaction's gas price takes the same clamp as ToMessage: when
// tip + baseFee overflows, the fee cap applies instead of the wrapped sum.
func TestNewRPCTransactionGasPriceFeeCapClamp(t *testing.T) {
	maxU256 := new(uint256.Int).SetAllOne()
	tx := &types.DynamicFeeTransaction{
		CommonTx: types.CommonTx{GasLimit: 21000},
		ChainID:  *uint256.NewInt(1),
		TipCap:   *maxU256,
		FeeCap:   *maxU256,
	}
	result := NewRPCTransaction(tx, common.Hash{1}, 1, 1, 0, uint256.NewInt(1), nil, 0)
	require.NotNil(t, result.GasPrice)
	require.Equal(t, maxU256, (*uint256.Int)(result.GasPrice))
}

// RPCMarshalHeader aliases the header it is given: the U256 quantities, the
// extraData slice and the fields callers may null out all point straight at it.
// RPCMarshalBlock must therefore hand it a copy — the result is mutable and
// exported, and the block keeps its memoized hash, so a caller writing through
// the result would otherwise leave the block describing itself wrongly.
func TestRPCMarshalBlockDoesNotAliasBlockHeader(t *testing.T) {
	header := &types.Header{
		Number:     *uint256.NewInt(7),
		Difficulty: *uint256.NewInt(11),
		BaseFee:    uint256.NewInt(13),
		Extra:      []byte{1, 2, 3},
		Coinbase:   common.HexToAddress("0x1234567890123456789012345678901234567890"),
	}
	block := types.NewBlock(header, nil, nil, nil, nil, nil)
	wantHash := block.Hash()
	wantMiner := block.Coinbase()

	fields := RPCMarshalBlock(block, false, false)

	(*uint256.Int)(fields.Number).SetUint64(99)
	(*uint256.Int)(fields.Difficulty).SetUint64(99)
	(*uint256.Int)(fields.BaseFeePerGas).SetUint64(99)
	fields.ExtraData[0] = 0xff
	fields.Miner[0] = 0xff
	fields.Nonce[0] = 0xff
	fields.LogsBloom[0] = 0xff

	require.Equal(t, uint64(7), block.NumberU64())
	require.Equal(t, uint64(11), block.HeaderNoCopy().Difficulty.Uint64())
	require.Equal(t, uint64(13), block.BaseFee().Uint64())
	require.Equal(t, []byte{1, 2, 3}, block.Extra())
	require.Equal(t, wantMiner, block.Coinbase())
	require.Equal(t, types.BlockNonce{}, block.HeaderNoCopy().Nonce)
	require.Equal(t, types.Bloom{}, block.HeaderNoCopy().Bloom)
	require.Equal(t, wantHash, block.Hash())
}

// TestRPCMarshalBlockTransactionsJSON pins the wire shape of the transactions field
// in each of its three forms, since the field is typed `any` and the element type
// decides both the JSON and the per-transaction allocation count.
func TestRPCMarshalBlockTransactionsJSON(t *testing.T) {
	to := common.HexToAddress("0x1234567890123456789012345678901234567890")
	signer := types.LatestSignerForChainID(nil)
	key, err := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	require.NoError(t, err)
	txn, err := types.SignTx(&types.LegacyTx{
		CommonTx: types.CommonTx{Nonce: 1, GasLimit: 21000, To: &to, Value: *uint256.NewInt(5)},
		GasPrice: *uint256.NewInt(1),
	}, *signer, key)
	require.NoError(t, err)

	header := &types.Header{Number: *uint256.NewInt(7), Difficulty: *uint256.NewInt(11)}
	block := types.NewBlock(header, []types.Transaction{txn}, nil, nil, nil, nil)

	field := func(inclTx, fullTx bool) string {
		b, err := json.Marshal(RPCMarshalBlock(block, inclTx, fullTx))
		require.NoError(t, err)
		var m map[string]json.RawMessage
		require.NoError(t, json.Unmarshal(b, &m))
		return string(m["transactions"])
	}

	require.Equal(t, `["`+txn.Hash().Hex()+`"]`, field(true, false),
		"fullTx=false must emit a flat array of transaction hashes")

	full := field(true, true)
	require.Contains(t, full, `"hash":"`+txn.Hash().Hex()+`"`,
		"fullTx=true must emit transaction objects")
	require.Contains(t, full, `"nonce":"0x1"`)

	require.Equal(t, `[]`, field(false, false),
		"inclTx=false must still emit an empty array, not null and not an absent field")
}

// TestRPCMarshalBlockEmptyKeepsElementType pins the element type an empty block
// carries: ots_getBlockTransactions type-asserts this field, so an empty block must
// hold the same slice type a populated one does.
func TestRPCMarshalBlockEmptyKeepsElementType(t *testing.T) {
	header := &types.Header{Number: *uint256.NewInt(7), Difficulty: *uint256.NewInt(11)}
	block := types.NewBlock(header, nil, nil, nil, nil, nil)

	_, ok := RPCMarshalBlock(block, true, true).Transactions.([]*RPCTransaction)
	require.True(t, ok, "inclTx+fullTx on an empty block must hold []*RPCTransaction")

	_, ok = RPCMarshalBlock(block, true, false).Transactions.([]common.Hash)
	require.True(t, ok, "inclTx without fullTx on an empty block must hold []common.Hash")
}

type jsonSink []byte

func (s *jsonSink) Write(p []byte) (int, error) { *s = append(*s, p...); return len(p), nil }

// fastJSON renders v through MarshalFastJSONTo on a pooled stream, as the server does.
func fastJSON[T interface {
	MarshalFastJSONTo(w *jsonstream.Stream) error
}](t *testing.T, v T) string {
	t.Helper()
	var b jsonSink
	s := jsonstream.Get(&b)
	defer jsonstream.Put(s)
	require.NoError(t, v.MarshalFastJSONTo(s))
	require.NoError(t, s.Flush())
	return string(b)
}

func fullRPCHeader() *RPCHeader {
	num := hexutil.U256(*uint256.NewInt(0x1234))
	diff := hexutil.U256(*uint256.NewInt(0x11))
	baseFee := hexutil.U256(*uint256.NewInt(0x7))
	hash := common.HexToHash("0xaabb")
	miner := common.HexToAddress("0x1234567890123456789012345678901234567890")
	nonce := types.BlockNonce{1, 2, 3, 4, 5, 6, 7, 8}
	bloom := types.Bloom{9, 8, 7}
	quantity := hexutil.Uint64(0x20)
	root := common.HexToHash("0xccdd")
	seal := hexutil.Bytes{0xbe, 0xef}
	return &RPCHeader{
		Number: &num, Hash: &hash, ParentHash: common.HexToHash("0x01"),
		Nonce: &nonce, MixHash: common.HexToHash("0x02"), Sha3Uncles: common.HexToHash("0x03"),
		LogsBloom: &bloom, StateRoot: common.HexToHash("0x04"), Miner: &miner, Difficulty: &diff,
		ExtraData: hexutil.Bytes{0xde, 0xad}, GasLimit: 0x5208, GasUsed: 0x5207, Timestamp: 0x64,
		TransactionsRoot: common.HexToHash("0x05"), ReceiptsRoot: common.HexToHash("0x06"),
		BaseFeePerGas: &baseFee, WithdrawalsRoot: &root, BlobGasUsed: &quantity, ExcessBlobGas: &quantity,
		ParentBeaconBlockRoot: &root, RequestsHash: &root, BlockAccessListHash: &root, SlotNumber: &quantity,
		AuraSeal: &seal, AuraStep: &quantity,
	}
}

// TestRPCHeaderMarshalFastJSONTo requires the streamed encoding to be byte-identical to
// the reflection one; that equality is the only thing that makes it safe to swap in.
func TestRPCHeaderMarshalFastJSONTo(t *testing.T) {
	bare := fullRPCHeader()
	bare.BaseFeePerGas, bare.WithdrawalsRoot, bare.BlobGasUsed, bare.ExcessBlobGas = nil, nil, nil, nil
	bare.ParentBeaconBlockRoot, bare.RequestsHash, bare.BlockAccessListHash, bare.SlotNumber = nil, nil, nil, nil
	bare.AuraSeal, bare.AuraStep = nil, nil

	pending := fullRPCHeader()
	pending.Hash, pending.Nonce, pending.Miner = nil, nil, nil

	emptyExtra := fullRPCHeader()
	emptyExtra.ExtraData = hexutil.Bytes{}

	nilExtra := fullRPCHeader()
	nilExtra.ExtraData = nil

	for _, tc := range []struct {
		name string
		h    *RPCHeader
	}{
		{"all fields set", fullRPCHeader()},
		{"optionals absent", bare},
		{"pending drops hash, nonce and miner", pending},
		{"empty extra data", emptyExtra},
		{"nil extra data", nilExtra},
		{"zero value", &RPCHeader{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want, err := json.Marshal(tc.h)
			require.NoError(t, err)
			require.Equal(t, string(want), fastJSON(t, tc.h))
		})
	}
}

// TestRPCBlockMarshalFastJSONTo guards the whole block, not just the header: RPCBlock
// embeds RPCHeader, so a missing block marshaller would promote the header's and emit a
// block with no transactions at all.
func TestRPCBlockMarshalFastJSONTo(t *testing.T) {
	to := common.HexToAddress("0x1234567890123456789012345678901234567890")
	signer := types.LatestSignerForChainID(nil)
	key, err := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	require.NoError(t, err)
	txn, err := types.SignTx(&types.LegacyTx{
		CommonTx: types.CommonTx{Nonce: 1, GasLimit: 21000, To: &to, Value: *uint256.NewInt(5)},
		GasPrice: *uint256.NewInt(1),
	}, *signer, key)
	require.NoError(t, err)

	header := &types.Header{Number: *uint256.NewInt(7), Difficulty: *uint256.NewInt(11)}
	withTx := types.NewBlock(header, []types.Transaction{txn}, nil, nil, types.Withdrawals{}, nil)
	empty := types.NewBlock(header, nil, nil, nil, nil, nil)

	count := uint64(1)
	for _, tc := range []struct {
		name string
		b    *RPCBlock
	}{
		{"hashes", RPCMarshalBlock(withTx, true, false)},
		{"full transactions", RPCMarshalBlock(withTx, true, true)},
		{"no transactions", RPCMarshalBlock(empty, true, false)},
		{"uncle form", RPCMarshalBlock(empty, false, false)},
		{"pending", func() *RPCBlock { b := RPCMarshalBlock(withTx, true, false); b.MarkPending(); return b }()},
		{"with withdrawals", func() *RPCBlock {
			wb := types.NewBlock(header, []types.Transaction{txn}, nil, nil, types.Withdrawals{
				{Index: 1, Validator: 2, Address: to, Amount: 3},
				{Index: 0, Validator: 0, Address: common.Address{}, Amount: 0},
			}, nil)
			return RPCMarshalBlock(wb, true, false)
		}()},
		{"withdrawals pointer to nil slice", func() *RPCBlock {
			b := RPCMarshalBlock(withTx, true, false)
			var none types.Withdrawals // non-nil pointer, nil slice: renders null, not []
			b.Withdrawals = &none
			return b
		}()},
		{"nil withdrawals", func() *RPCBlock {
			b := RPCMarshalBlock(withTx, true, false)
			b.Withdrawals = nil
			return b
		}()},
		{"typed nil hash slice", func() *RPCBlock {
			b := RPCMarshalBlock(withTx, true, false)
			var none []common.Hash
			b.Transactions = none // typed nil: a non-nil any that json renders as null
			return b
		}()},
		{"nil uncles", func() *RPCBlock {
			b := RPCMarshalBlock(withTx, true, false)
			b.Uncles = nil
			return b
		}()},
		{"otterscan shape", func() *RPCBlock {
			b := RPCMarshalBlock(withTx, true, false)
			b.TransactionCount = &count
			b.LogsBloom = nil
			return b
		}()},
		{"simulate shape", func() *RPCBlock {
			b := RPCMarshalBlock(withTx, true, false)
			b.Calls = []CallResult{
				{ReturnData: "0x01", Logs: []*types.Log{{Topics: []common.Hash{{1}}, Data: []byte{2}}}, GasUsed: 0x5208, MaxUsedGas: 0x5300, Status: 1},
				{ReturnData: "0x", Logs: []*types.Log{}, Error: map[string]any{"code": 3, "message": "execution reverted", "data": "0x<&>"}},
			}
			return b
		}()},
		{"simulate shape, no calls", func() *RPCBlock {
			b := RPCMarshalBlock(empty, true, false)
			b.Calls = []CallResult{}
			return b
		}()},
		{"no transactions, full shape", RPCMarshalBlock(empty, true, true)},
		{"transactions excluded, full shape", RPCMarshalBlock(withTx, false, true)},
		{"typed nil full tx slice", func() *RPCBlock {
			b := RPCMarshalBlock(withTx, true, true)
			b.Transactions = []*RPCTransaction(nil)
			return b
		}()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want, err := json.Marshal(tc.b)
			require.NoError(t, err)
			require.Equal(t, string(want), fastJSON(t, tc.b))
		})
	}
}

func TestRPCTransactionMarshalFastJSONTo(t *testing.T) {
	u := func(v uint64) *hexutil.U256 { n := hexutil.U256(*uint256.NewInt(v)); return &n }
	q := func(v uint64) *hexutil.Uint64 { n := hexutil.Uint64(v); return &n }
	hash := common.HexToHash("0xaabb")
	to := common.HexToAddress("0x1234567890123456789012345678901234567890")
	base := func() *RPCTransaction {
		return &RPCTransaction{
			BlockHash: &hash, BlockNumber: u(0x1234), BlockTimestamp: q(0x64),
			From: to, Gas: 0x5208, GasPrice: u(0x9), Hash: hash,
			Input: hexutil.Bytes{0xde, 0xad}, Nonce: 3, To: &to,
			TransactionIndex: q(2), Value: u(0x100), Type: 0,
			V: u(0x1b), R: u(0xaa), S: u(0xbb),
		}
	}
	dynamic := base()
	dynamic.Type, dynamic.MaxPriorityFeePerGas, dynamic.MaxFeePerGas = 2, u(0x1), u(0x2)
	dynamic.ChainID, dynamic.YParity = u(1), u(0)
	dynamic.Accesses = types.AccessList{
		{Address: to, StorageKeys: []common.Hash{hash, {}}},
		{Address: common.Address{}, StorageKeys: nil},
		{Address: to, StorageKeys: []common.Hash{}},
	}
	blob := base()
	blob.Type, blob.MaxFeePerBlobGas = 3, u(0x7)
	blob.BlobVersionedHashes = []common.Hash{hash}
	// An empty list still writes [], because SetCodeTransaction's decoder requires the key.
	emptyAuths := base()
	emptyAuths.Type = 4
	emptyAuths.Authorizations = types.AuthorizationList{}

	setcode := base()
	setcode.Type = 4
	setcode.Authorizations = types.AuthorizationList{
		{
			ChainID: hexutil.U256(*uint256.NewInt(1)), Address: to, Nonce: 1, YParity: 0,
			R: hexutil.U256(*uint256.NewInt(0xaa)), S: hexutil.U256(*uint256.NewInt(0xbb)),
		},
		{},
	}
	pending := base()
	pending.BlockHash, pending.BlockNumber, pending.BlockTimestamp, pending.TransactionIndex = nil, nil, nil, nil
	noTo := base()
	noTo.To, noTo.Input = nil, nil
	emptyAccesses := base()
	emptyAccesses.Accesses = types.AccessList{}
	emptyBlobs := base()
	emptyBlobs.BlobVersionedHashes = []common.Hash{}

	for name, txn := range map[string]*RPCTransaction{
		"zero": {}, "legacy": base(), "dynamic fee": dynamic, "blob": blob,
		"set code": setcode, "set code empty list": emptyAuths, "pending": pending, "contract creation": noTo,
		"empty access list": emptyAccesses, "empty blob hashes": emptyBlobs,
	} {
		t.Run(name, func(t *testing.T) {
			want, err := json.Marshal(txn)
			require.NoError(t, err)
			require.Equal(t, string(want), fastJSON(t, txn))
		})
	}
	require.Contains(t, fastJSON(t, emptyAuths), `"authorizationList":[]`)
	require.Contains(t, fastJSON(t, emptyAccesses), `"accessList":[]`)
}

// ots_getBlockDetails and ots_getBlockTransactions write transactionCount as a JSON number.
func TestRPCBlockTransactionCountIsANumber(t *testing.T) {
	n := uint64(15)
	require.Contains(t, fastJSON(t, &RPCBlock{TransactionCount: &n}), `"transactionCount":15`)
}

// encoding/json names the decoded type in its errors, and RPC clients see them.
func TestCallArgsUnmarshalErrorNamesCallArgs(t *testing.T) {
	var args CallArgs
	require.ErrorContains(t, args.UnmarshalJSON([]byte(`{"blobs":1}`)), "Go struct field callArgs.blobs")
}

func TestCallArgsUnmarshalMatchesEncodingJSON(t *testing.T) {
	for _, in := range []string{
		`{"to":"0x0000000000000000000000000000000000000001","data":"0x0102","gas":"0x10"}`,
		`{"input":"0x0102","value":"0x1"}`,
		`{"data":"0x0102","input":"0x0102"}`,
		`{"data":"0x0102","input":"0x0103"}`,
		`{"data":null,"input":"0x"}`,
		`{"data":"0x01","data":"0x02"}`,
		`{"Data":"0x01"}`,
		`{"data":"0x0"}`,
		`{"data":"01"}`,
		`{"data":1}`,
		`{"data":"0x01"`,
		`[]`,
		`{"accessList":[{"address":"0x0000000000000000000000000000000000000002","storageKeys":[]}],"data":"0xaa"}`,
		`{"accessList":[{"address":"0x0000000000000000000000000000000000000002","storageKeys":["0x0000000000000000000000000000000000000000000000000000000000000001","0xABCDEF0000000000000000000000000000000000000000000000000000000002"]},{"address":"0x0000000000000000000000000000000000000003"}]}`,
		`{"accessList":[]}`,
		`{"accessList":null}`,
		`{"accessList":[{"address":"0x0000000000000000000000000000000000000002","storageKeys":null}]}`,
		`{"accessList":[{"storageKeys":["0x0000000000000000000000000000000000000000000000000000000000000001"],"other":1}]}`,
		`{"accessList":[{"Address":"0x0000000000000000000000000000000000000002"}]}`,
		`{"accessList":[{"address":"0x0000000000000000000000000000000000000002","StorageKeys":[]}]}`,
		`{"accessList":[{"address":"0x02"}]}`,
		`{"accessList":[{"address":"0000000000000000000000000000000000000002"}]}`,
		`{"accessList":[{"address":2}]}`,
		`{"accessList":[{"storageKeys":["0x01"]}]}`,
		`{"accessList":[{"storageKeys":["0x000000000000000000000000000000000000000000000000000000000000000g"]}]}`,
		`{"accessList":[{"storageKeys":[1]}]}`,
		`{"accessList":[{"storageKeys":{}}]}`,
		`{"accessList":[{"storageKeys":["0x0000000000000000000000000000000000000000000000000000000000000001"],"storageKeys":[]}]}`,
		`{"accessList":[null]}`,
		`{"accessList":[1]}`,
		`{"accessList":{}}`,
		`{"accessList":"0x"}`,
		`{"accessList":[{"address":"0x0000000000000000000000000000000000000002"}],"accessList":[{"storageKeys":[]}]}`,
		`{"accessList":[{"address":"0x0000000000000000000000000000000000000002"}],"accessList":null}`,
		`{"AccessList":[]}`,
		`{"data":"0x01","Data":"0x02"}`,
		`{"Data":"0x02","data":"0x01"}`,
		`{"data":"0x\u0030\u0031"}`,
		`{"from":"0x94fea3ef90b236f6809a8e412cd11ce99fd45933","to":null,"gas":"0x29040","gasPrice":"0x1","maxFeePerGas":"0x2","maxPriorityFeePerGas":"0x3","maxFeePerBlobGas":"0x4","value":"0x0","nonce":"0x7","chainId":"0x1","input":"0xa9059cbb"}`,
		`{"gas":"0x1","gas":null}`,
		`{"gas":16}`,
		`{"value":"0x"}`,
		`{"unknown":{"a":[1,2]},"data":"0x01"}`,
		`{"blobVersionedHashes":["0x0100000000000000000000000000000000000000000000000000000000000000"],"blobs":["0x01"],"commitments":[],"proofs":null}`,
		`{"authorizationList":[{"chainId":"0x1","address":"0x0000000000000000000000000000000000000003","nonce":"0x0","yParity":"0x0","r":"0x1","s":"0x1"}]}`,
		`null`,
	} {
		var got, want CallArgs
		gotErr := got.UnmarshalJSON([]byte(in))
		wantErr := want.unmarshalStd([]byte(in))
		require.Equal(t, wantErr == nil, gotErr == nil, in)
		if wantErr == nil {
			require.Equal(t, want, got, in)
		} else {
			require.Equal(t, wantErr.Error(), gotErr.Error(), in)
		}
	}
}
