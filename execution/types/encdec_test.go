// Copyright 2024 The Erigon Authors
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

package types

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"math/big"
	"math/rand"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/rlp"
)

const RUNS = 1000 // for local tests increase this number

type TRand struct {
	rnd *rand.Rand
}

func NewTRand() *TRand {
	seed := time.Now().UnixNano()
	src := rand.NewSource(seed)
	return &TRand{rnd: rand.New(src)}
}

func (tr *TRand) RandIntInRange(_min, _max int) int {
	return (tr.rnd.Intn(_max-_min) + _min)
}

func (tr *TRand) RandUint64() *uint64 {
	a := tr.rnd.Uint64()
	return &a
}

func (tr *TRand) RandUint256() *uint256.Int {
	a := new(uint256.Int).SetBytes(tr.RandBytes(tr.RandIntInRange(1, 32)))
	return a
}

func (tr *TRand) RandBig() *big.Int {
	return big.NewInt(int64(tr.rnd.Int()))
}

func (tr *TRand) RandBytes(size int) []byte {
	arr := make([]byte, size)
	for i := range size {
		arr[i] = byte(tr.rnd.Intn(256))
	}
	return arr
}

func (tr *TRand) RandAddress() common.Address {
	return common.Address(tr.RandBytes(20))
}

func (tr *TRand) RandHash() common.Hash {
	return common.Hash(tr.RandBytes(32))
}

func (tr *TRand) RandBoolean() bool {
	return tr.rnd.Intn(2) == 0
}

func (tr *TRand) RandBloom() Bloom {
	return Bloom(tr.RandBytes(BloomByteLength))
}

func (tr *TRand) RandWithdrawal() *Withdrawal {
	return &Withdrawal{
		Index:     hexutil.Uint64(tr.rnd.Uint64()),
		Validator: hexutil.Uint64(tr.rnd.Uint64()),
		Address:   tr.RandAddress(),
		Amount:    hexutil.Uint64(tr.rnd.Uint64()),
	}
}

func (tr *TRand) RandHeader() *Header {
	wHash := tr.RandHash()
	pHash := tr.RandHash()
	return &Header{
		ParentHash:            tr.RandHash(),                              // common.Hash
		UncleHash:             tr.RandHash(),                              // common.Hash
		Coinbase:              tr.RandAddress(),                           // common.Address
		Root:                  tr.RandHash(),                              // common.Hash
		TxHash:                tr.RandHash(),                              // common.Hash
		ReceiptHash:           tr.RandHash(),                              // common.Hash
		Bloom:                 tr.RandBloom(),                             // Bloom
		Difficulty:            *tr.RandUint256(),                          // uint256.Int
		Number:                *tr.RandUint256(),                          // uint256.Int
		GasLimit:              *tr.RandUint64(),                           // uint64
		GasUsed:               *tr.RandUint64(),                           // uint64
		Time:                  *tr.RandUint64(),                           // uint64
		Extra:                 tr.RandBytes(tr.RandIntInRange(128, 1024)), // []byte
		MixDigest:             tr.RandHash(),                              // common.Hash
		Nonce:                 BlockNonce(tr.RandBytes(8)),                // BlockNonce
		BaseFee:               tr.RandUint256(),                           // *uint256.Int
		WithdrawalsHash:       &wHash,                                     // *common.Hash
		BlobGasUsed:           tr.RandUint64(),                            // *uint64
		ExcessBlobGas:         tr.RandUint64(),                            // *uint64
		ParentBeaconBlockRoot: &pHash,                                     //*common.Hash
	}
}

func (tr *TRand) RandHeaderReflectAllFields(skipFields ...string) *Header {
	skipSet := make(map[string]struct{}, len(skipFields))
	for _, field := range skipFields {
		skipSet[field] = struct{}{}
	}

	h := &Header{}
	// note unexported fields are skipped in reflection auto-assign as they are not assignable
	h.mutable = tr.RandBoolean()
	headerValue := reflect.ValueOf(h)
	headerElem := headerValue.Elem()
	numField := headerElem.Type().NumField()
	for i := range numField {
		field := headerElem.Field(i)
		if !field.CanSet() {
			continue
		}

		if _, skip := skipSet[headerElem.Type().Field(i).Name]; skip {
			continue
		}

		switch field.Type() {
		case reflect.TypeFor[common.Hash]():
			field.Set(reflect.ValueOf(tr.RandHash()))
		case reflect.TypeFor[*common.Hash]():
			randHash := tr.RandHash()
			field.Set(reflect.ValueOf(&randHash))
		case reflect.TypeFor[common.Address]():
			field.Set(reflect.ValueOf(tr.RandAddress()))
		case reflect.TypeFor[Bloom]():
			field.Set(reflect.ValueOf(tr.RandBloom()))
		case reflect.TypeFor[BlockNonce]():
			field.Set(reflect.ValueOf(BlockNonce(tr.RandBytes(8))))
		case reflect.TypeFor[*big.Int]():
			field.Set(reflect.ValueOf(tr.RandBig()))
		case reflect.TypeFor[uint256.Int]():
			field.Set(reflect.ValueOf(*tr.RandUint256()))
		case reflect.TypeFor[*uint256.Int]():
			field.Set(reflect.ValueOf(tr.RandUint256()))
		case reflect.TypeFor[uint64]():
			field.Set(reflect.ValueOf(*tr.RandUint64()))
		case reflect.TypeFor[*uint64]():
			field.Set(reflect.ValueOf(tr.RandUint64()))
		case reflect.TypeFor[[]byte]():
			field.Set(reflect.ValueOf(tr.RandBytes(tr.RandIntInRange(128, 1024))))
		case reflect.TypeFor[bool]():
			field.Set(reflect.ValueOf(tr.RandBoolean()))
		default:
			panic(fmt.Sprintf("don't know how to generate rand value for Header field type %v - please add handler", field.Type()))
		}
	}
	return h
}

func (tr *TRand) RandAccessTuple() AccessTuple {
	n := tr.RandIntInRange(1, 5)
	sk := make([]common.Hash, n)
	for i := range n {
		sk[i] = tr.RandHash()
	}
	return AccessTuple{
		Address:     tr.RandAddress(),
		StorageKeys: sk,
	}
}

func (tr *TRand) RandAccessList(size int) AccessList {
	al := make([]AccessTuple, size)
	for i := range size {
		al[i] = tr.RandAccessTuple()
	}
	return al
}

func (tr *TRand) RandAuthorizations(size int) []Authorization {
	auths := make([]Authorization, size)
	for i := range size {
		auths[i] = Authorization{
			ChainID: *tr.RandUint256(),
			Address: tr.RandAddress(),
			Nonce:   *tr.RandUint64(),
			YParity: uint8(*tr.RandUint64()),
			R:       *tr.RandUint256(),
			S:       *tr.RandUint256(),
		}
	}
	return auths
}

func (tr *TRand) RandFrameTransaction(withProof bool) *FrameTransaction {
	tx := &FrameTransaction{
		ChainID:       *uint256.NewInt(*tr.RandUint64()),
		Nonce:         *tr.RandUint64(),
		SenderAddress: tr.RandAddress(),
		Fees:          FrameFees{MaxFee: *uint256.NewInt(100), TipCap: *uint256.NewInt(1)},
	}
	if withProof {
		claimKey, claimMsg := tr.RandHash(), tr.RandHash()
		claim := NewFrameClaim(tr.RandAddress(), claimKey[:], claimMsg[:])
		witness := tr.RandBytes(tr.RandIntInRange(1, 100))
		tx.Frames = append(tx.Frames, claim.ProofFrame(witness, 10_000))
	}
	tx.Frames = append(tx.Frames, Frame{
		Mode:   FrameDefault,
		Limits: mdgas.MdGas{Execution: 100_000},
		Data:   tr.RandBytes(tr.RandIntInRange(0, 100)),
	})
	return tx
}

func (tr *TRand) RandTransaction(_type int) Transaction {
	var txType int
	if _type == -1 {
		txType = []int{0, 1, 2, 3, 4, 6}[tr.RandIntInRange(0, 6)]
	} else {
		txType = _type
	}
	if txType == FrameTxType {
		tx := tr.RandFrameTransaction(tr.RandBoolean())
		if tr.RandBoolean() {
			// Non-empty nonce keys are invalid but must survive decoding and copying.
			tx.NonceKeys.raw = &rlp.RawValue{0xc2, 1, 2}
		}
		return tx
	}
	var to *common.Address
	if tr.RandIntInRange(0, 10)%2 == 0 {
		_to := tr.RandAddress()
		to = &_to
	} else {
		to = nil
	}
	commonTx := CommonTx{
		Nonce:    *tr.RandUint64(),
		GasLimit: *tr.RandUint64(),
		To:       to,
		Value:    *uint256.NewInt(*tr.RandUint64()), // wei amount
		Data:     tr.RandBytes(tr.RandIntInRange(128, 1024)),
		V:        *tr.RandUint256(),
		R:        *tr.RandUint256(),
		S:        *tr.RandUint256(),
	}
	switch txType {
	case LegacyTxType:
		return &LegacyTx{
			CommonTx: commonTx.copyData(),
			GasPrice: *uint256.NewInt(*tr.RandUint64()),
		}
	case AccessListTxType:
		return &AccessListTx{
			LegacyTx: LegacyTx{
				CommonTx: commonTx.copyData(),
				GasPrice: *uint256.NewInt(*tr.RandUint64()),
			},
			ChainID:    *uint256.NewInt(*tr.RandUint64()),
			AccessList: tr.RandAccessList(tr.RandIntInRange(1, 5)),
		}
	case DynamicFeeTxType:
		return &DynamicFeeTransaction{
			CommonTx:   commonTx.copyData(),
			ChainID:    *uint256.NewInt(*tr.RandUint64()),
			TipCap:     *uint256.NewInt(*tr.RandUint64()),
			FeeCap:     *uint256.NewInt(*tr.RandUint64()),
			AccessList: tr.RandAccessList(tr.RandIntInRange(1, 5)),
		}
	case BlobTxType:
		r := *tr.RandUint64()
		return &BlobTx{
			DynamicFeeTransaction: DynamicFeeTransaction{
				CommonTx:   commonTx.copyData(),
				ChainID:    *uint256.NewInt(*tr.RandUint64()),
				TipCap:     *uint256.NewInt(*tr.RandUint64()),
				FeeCap:     *uint256.NewInt(*tr.RandUint64()),
				AccessList: tr.RandAccessList(tr.RandIntInRange(1, 5)),
			},
			MaxFeePerBlobGas:    *uint256.NewInt(r),
			BlobVersionedHashes: tr.RandHashes(tr.RandIntInRange(1, 2)),
		}
	case SetCodeTxType:
		return &SetCodeTransaction{
			DynamicFeeTransaction: DynamicFeeTransaction{
				CommonTx:   commonTx.copyData(),
				ChainID:    *uint256.NewInt(*tr.RandUint64()),
				TipCap:     *uint256.NewInt(*tr.RandUint64()),
				FeeCap:     *uint256.NewInt(*tr.RandUint64()),
				AccessList: tr.RandAccessList(tr.RandIntInRange(1, 5)),
			},
			Authorizations: tr.RandAuthorizations(tr.RandIntInRange(0, 5)),
		}
	default:
		fmt.Printf("unexpected txType %v", txType)
		panic("unexpected txType")
	}
}

func (tr *TRand) RandHashes(size int) []common.Hash {
	hashes := make([]common.Hash, size)
	for i := range size {
		hashes[i] = tr.RandHash()
	}
	return hashes
}

func (tr *TRand) RandTransactions(size int) []Transaction {
	txns := make([]Transaction, size)
	for i := range size {
		txns[i] = tr.RandTransaction(-1)
	}
	return txns
}

func (tr *TRand) RandRLPTransactions(size int) [][]byte {
	txns := make([][]byte, size)
	for i := range size {
		txn := make([]byte, 512)
		txSize := tr.RandIntInRange(1, 500)
		encodedSize := rlp.EncodeStringToBuf(tr.RandBytes(txSize), txn)
		txns[i] = txn[:encodedSize]
	}
	return txns
}

func (tr *TRand) RandHeaders(size int) []*Header {
	uncles := make([]*Header, size)
	for i := range size {
		uncles[i] = tr.RandHeader()
	}
	return uncles
}

func (tr *TRand) RandWithdrawals(size int) []*Withdrawal {
	withdrawals := make([]*Withdrawal, size)
	for i := range size {
		withdrawals[i] = tr.RandWithdrawal()
	}
	return withdrawals
}

func (tr *TRand) RandRawBody() *RawBody {
	return &RawBody{
		Transactions: tr.RandRLPTransactions(tr.RandIntInRange(1, 6)),
		Uncles:       tr.RandHeaders(tr.RandIntInRange(1, 6)),
		Withdrawals:  tr.RandWithdrawals(tr.RandIntInRange(1, 6)),
	}
}

func (tr *TRand) RandBody() *Body {
	return &Body{
		Transactions: tr.RandTransactions(tr.RandIntInRange(1, 6)),
		Uncles:       tr.RandHeaders(tr.RandIntInRange(1, 6)),
		Withdrawals:  tr.RandWithdrawals(tr.RandIntInRange(1, 6)),
	}
}

func isEqualBytes(a, b []byte) bool {
	for i := range a {
		if a[i] != b[i] {
			fmt.Printf("%v != %v at %v", a[i], b[i], i)
			return false
		}
	}
	return true
}

func check(t *testing.T, f string, want, got any) {
	t.Helper()

	if !reflect.DeepEqual(want, got) {
		t.Errorf("%s mismatch: want %v, got %v", f, want, got)
	}
}

func checkHeaders(t *testing.T, a, b *Header) {
	t.Helper()

	check(t, "Header.ParentHash", a.ParentHash, b.ParentHash)
	check(t, "Header.UncleHash", a.UncleHash, b.UncleHash)
	check(t, "Header.Coinbase", a.Coinbase, b.Coinbase)
	check(t, "Header.Root", a.Root, b.Root)
	check(t, "Header.TxHash", a.TxHash, b.TxHash)
	check(t, "Header.ReceiptHash", a.ReceiptHash, b.ReceiptHash)
	check(t, "Header.Bloom", a.Bloom, b.Bloom)
	check(t, "Header.Difficulty", a.Difficulty, b.Difficulty)
	check(t, "Header.Number", a.Number, b.Number)
	check(t, "Header.GasLimit", a.GasLimit, b.GasLimit)
	check(t, "Header.GasUsed", a.GasUsed, b.GasUsed)
	check(t, "Header.Time", a.Time, b.Time)
	check(t, "Header.Extra", a.Extra, b.Extra)
	check(t, "Header.MixDigest", a.MixDigest, b.MixDigest)
	check(t, "Header.Nonce", a.Nonce, b.Nonce)
	check(t, "Header.BaseFee", a.BaseFee, b.BaseFee)
	check(t, "Header.WithdrawalsHash", a.WithdrawalsHash, b.WithdrawalsHash)
	check(t, "Header.BlobGasUsed", a.BlobGasUsed, b.BlobGasUsed)
	check(t, "Header.ExcessBlobGas", a.ExcessBlobGas, b.ExcessBlobGas)
	check(t, "Header.ParentBeaconBlockRoot", a.ParentBeaconBlockRoot, b.ParentBeaconBlockRoot)
}

func checkWithdrawals(t *testing.T, a, b *Withdrawal) {
	t.Helper()

	check(t, "Withdrawal.Index", a.Index, b.Index)
	check(t, "Withdrawal.Validator", a.Validator, b.Validator)
	check(t, "Withdrawal.Address", a.Address, b.Address)
	check(t, "Withdrawal.Amount", a.Amount, b.Amount)
}

func compareTransactions(t *testing.T, a, b Transaction) {
	t.Helper()

	v1, r1, s1 := a.RawSignatureValues()
	v2, r2, s2 := b.RawSignatureValues()
	check(t, "Tx.Type", a.Type(), b.Type())
	check(t, "Tx.GetChainID", a.GetChainID(), b.GetChainID())
	check(t, "Tx.GetNonce", a.GetNonce(), b.GetNonce())
	check(t, "Tx.GetTipCap", a.GetTipCap(), b.GetTipCap())
	check(t, "Tx.GetFeeCap", a.GetFeeCap(), b.GetFeeCap())
	check(t, "Tx.GetBlobHashes", a.GetBlobHashes(), b.GetBlobHashes())
	check(t, "Tx.GetGasLimit", a.GetGasLimit(), b.GetGasLimit())
	check(t, "Tx.GetBlobGas", a.GetBlobGas(), b.GetBlobGas())
	check(t, "Tx.GetValue", a.GetValue(), b.GetValue())
	check(t, "Tx.GetTo", a.GetTo(), b.GetTo())
	check(t, "Tx.GetData", a.GetData(), b.GetData())
	check(t, "Tx.GetAccessList", a.GetAccessList(), b.GetAccessList())
	check(t, "Tx.GetAuthorizations", a.GetAuthorizations(), b.GetAuthorizations())
	check(t, "Tx.V", v1, v2)
	check(t, "Tx.R", r1, r2)
	check(t, "Tx.S", s1, s2)
	if frame, ok := a.(*FrameTransaction); ok {
		other := b.(*FrameTransaction)
		check(t, "Tx.SenderAddress", frame.SenderAddress, other.SenderAddress)
		check(t, "Tx.NonceKeys", frame.NonceKeys, other.NonceKeys)
		check(t, "Tx.Frames", frame.Frames, other.Frames)
	}
}

func compareHeaders(t *testing.T, a, b []*Header) error {
	t.Helper()

	auLen, buLen := len(a), len(b)
	if auLen != buLen {
		return fmt.Errorf("uncles len mismatch: expected: %v, got: %v", auLen, buLen)
	}

	for i := range auLen {
		checkHeaders(t, a[i], b[i])
	}
	return nil
}

func compareWithdrawals(t *testing.T, a, b []*Withdrawal) error {
	t.Helper()

	awLen, bwLen := len(a), len(b)
	if awLen != bwLen {
		return fmt.Errorf("withdrawals len mismatch: expected: %v, got: %v", awLen, bwLen)
	}

	for i := range awLen {
		checkWithdrawals(t, a[i], b[i])
	}
	return nil
}

func compareRawBodies(t *testing.T, a, b *RawBody) error {
	t.Helper()

	atLen, btLen := len(a.Transactions), len(b.Transactions)
	if atLen != btLen {
		return fmt.Errorf("transactions len mismatch: expected: %v, got: %v", atLen, btLen)
	}

	for i := range atLen {
		if !isEqualBytes(a.Transactions[i], b.Transactions[i]) {
			return fmt.Errorf("byte transactions are not equal")
		}
	}

	if err := compareHeaders(t, a.Uncles, b.Uncles); err != nil {
		return err
	}
	return compareWithdrawals(t, a.Withdrawals, b.Withdrawals)
}

func compareBodies(t *testing.T, a, b *Body) error {
	t.Helper()

	atLen, btLen := len(a.Transactions), len(b.Transactions)
	if atLen != btLen {
		return fmt.Errorf("txns len mismatch: expected: %v, got: %v", atLen, btLen)
	}

	for i := range atLen {
		compareTransactions(t, a.Transactions[i], b.Transactions[i])
	}

	if err := compareHeaders(t, a.Uncles, b.Uncles); err != nil {
		return err
	}
	return compareWithdrawals(t, a.Withdrawals, b.Withdrawals)
}

func TestTransactionEncodeDecodeRLP(t *testing.T) {
	tr := NewTRand()
	var buf bytes.Buffer
	for range RUNS {
		enc := tr.RandTransaction(-1)
		buf.Reset()
		if err := enc.EncodeRLP(&buf); err != nil {
			if enc.Type() >= BlobTxType && errors.Is(err, ErrNilToFieldTx) {
				continue
			}
			t.Errorf("error: RawBody.EncodeRLP(): %v", err)
		}

		s := rlp.NewStream(bytes.NewReader(buf.Bytes()), 0)

		dec, err := DecodeRLPTransaction(s, false)
		if err != nil {
			t.Errorf("error: DecodeRLPTransaction: %v", err)
		}
		compareTransactions(t, enc, dec)
	}
}

// TestDecodeTransactionDoesNotAliasInput pins the invariant that lets
// DecodeRLPTransaction pass a zero-copy view of the typed-transaction envelope
// to UnmarshalTransactionFromBinary: a decoder must copy out every field it
// keeps, never retain a sub-slice of its input. Decoding happens straight from
// reusable buffers that the caller is free to overwrite afterwards.
func TestDecodeTransactionDoesNotAliasInput(t *testing.T) {
	tr := NewTRand()
	var buf bytes.Buffer
	for range RUNS {
		txn := tr.RandTransaction(-1)
		buf.Reset()
		if err := txn.EncodeRLP(&buf); err != nil {
			if txn.Type() >= BlobTxType && errors.Is(err, ErrNilToFieldTx) {
				continue
			}
			t.Fatalf("error: Transaction.EncodeRLP(): %v", err)
		}
		scribbled, pristine := bytes.Clone(buf.Bytes()), buf.Bytes()

		fromScribbled, err := DecodeTransaction(scribbled)
		if err != nil {
			t.Fatalf("error: DecodeTransaction(): %v", err)
		}
		for i := range scribbled {
			scribbled[i] = 0xFF
		}
		fromPristine, err := DecodeTransaction(pristine)
		if err != nil {
			t.Fatalf("error: DecodeTransaction(): %v", err)
		}
		compareTransactions(t, fromPristine, fromScribbled)
	}
}

func TestHeaderEncodeDecodeRLP(t *testing.T) {
	tr := NewTRand()
	var buf bytes.Buffer
	for range RUNS {
		enc := tr.RandHeader()
		buf.Reset()
		if err := enc.EncodeRLP(&buf); err != nil {
			t.Errorf("error: Header.EncodeRLP(): %v", err)
		}

		s := rlp.NewStream(bytes.NewReader(buf.Bytes()), 0)

		dec := &Header{}
		if err := dec.DecodeRLP(s); err != nil {
			t.Errorf("error: Header.DecodeRLP(): %v", err)
			panic(err)
		}

		checkHeaders(t, enc, dec)
	}
}

func TestRawBodyEncodeDecodeRLP(t *testing.T) {
	tr := NewTRand()
	var buf bytes.Buffer
	for range RUNS {
		enc := tr.RandRawBody()
		buf.Reset()
		if err := enc.EncodeRLP(&buf); err != nil {
			t.Errorf("error: RawBody.EncodeRLP(): %v", err)
		}

		s := rlp.NewStream(bytes.NewReader(buf.Bytes()), 0)

		dec := &RawBody{}
		if err := dec.DecodeRLP(s); err != nil {
			t.Errorf("error: RawBody.DecodeRLP(): %v", err)
			panic(err)
		}

		if err := compareRawBodies(t, enc, dec); err != nil {
			t.Errorf("error: compareRawBodies: %v", err)
		}
	}
}

func TestBodyEncodeDecodeRLP(t *testing.T) {
	tr := NewTRand()
	var buf bytes.Buffer
	for range RUNS {
		enc := tr.RandBody()
		buf.Reset()
		if err := enc.EncodeRLP(&buf); err != nil {
			if errors.Is(err, ErrNilToFieldTx) {
				continue
			}
			t.Errorf("error: RawBody.EncodeRLP(): %v", err)
		}

		s := rlp.NewStream(bytes.NewReader(buf.Bytes()), 0)
		dec := &Body{}
		if err := dec.DecodeRLP(s); err != nil {
			t.Errorf("error: RawBody.DecodeRLP(): %v", err)
			panic(err)
		}

		if err := compareBodies(t, enc, dec); err != nil {
			t.Errorf("error: compareBodies: %v", err)
		}
	}
}

func TestWithdrawalEncodeDecodeRLP(t *testing.T) {
	tr := NewTRand()
	var buf bytes.Buffer
	for range RUNS {
		enc := tr.RandWithdrawal()
		buf.Reset()
		if err := enc.EncodeRLP(&buf); err != nil {
			t.Errorf("error: RawBody.EncodeRLP(): %v", err)
		}

		s := rlp.NewStream(bytes.NewReader(buf.Bytes()), 0)
		dec := &Withdrawal{}
		if err := dec.DecodeRLP(s); err != nil {
			t.Errorf("error: RawBody.DecodeRLP(): %v", err)
			panic(err)
		}

		checkWithdrawals(t, enc, dec)
	}
}

/*
	Benchmarks
*/

func (tr *TRand) RandLog() *Log {
	return &Log{
		Address: tr.RandAddress(),
		Topics:  tr.RandHashes(tr.RandIntInRange(0, 5)),
		Data:    tr.RandBytes(tr.RandIntInRange(0, 128)),
	}
}

// RandLogFixed creates a Log with fixed topic count and data size for deterministic benchmarking
func (tr *TRand) RandLogFixed() *Log {
	return &Log{
		Address: tr.RandAddress(),
		Topics:  tr.RandHashes(3), // Fixed: 3 topics (fast-path for decode)
		Data:    tr.RandBytes(32), // Fixed: 32 bytes of data
	}
}

func (tr *TRand) RandReceipt() *Receipt {
	numLogs := tr.RandIntInRange(1, 5)
	logs := make(Logs, numLogs)
	for i := range numLogs {
		logs[i] = tr.RandLog()
	}
	return tr.randReceiptWithLogs(logs)
}

// RandReceiptFixed creates a Receipt with fixed log count and sizes: contents
// stay random, but benchmark timings/allocations are comparable across runs.
func (tr *TRand) RandReceiptFixed() *Receipt {
	logs := make(Logs, 3)
	for i := range logs {
		logs[i] = tr.RandLogFixed()
	}
	return tr.randReceiptWithLogs(logs)
}

func (tr *TRand) randReceiptWithLogs(logs Logs) *Receipt {
	return &Receipt{
		Type:              LegacyTxType,
		PostState:         tr.RandBytes(32),
		Status:            0,
		CumulativeGasUsed: *tr.RandUint64(),
		Bloom:             tr.RandBloom(),
		Logs:              logs,
		GasUsed:           *tr.RandUint64(),
		ContractAddress:   tr.RandAddress(),
		TransactionIndex:  uint(tr.RandIntInRange(0, 100)),
		TxHash:            tr.RandHash(),
	}
}

// storedReceiptRLP is the storage encoding of a receipt.
type storedReceiptRLP struct {
	Type              uint8
	PostStateOrStatus []byte
	CumulativeGasUsed uint64
	FirstLogIndex     uint32 // Logs have their own incremental Index within block. To allow calc it without re-executing whole block - can store it in Receipt

	Logs []rlpStorageLog

	TransactionIndex uint
	ContractAddress  common.Address
	GasUsed          uint64
}

// TestReceiptEncodersMatchReflection checks the hand-written encoders against the reflection
// encoding: the consensus encoder against receiptRLP, and ReceiptForStorage against storedReceiptRLP,
// the stored layout DecodeRLP reads, whose bytes it also decodes back.
func TestReceiptEncodersMatchReflection(t *testing.T) {
	tr := NewTRand()

	failed := tr.RandReceipt()
	failed.PostState, failed.Status = nil, ReceiptStatusFailed
	success := tr.RandReceipt()
	success.PostState, success.Status = nil, ReceiptStatusSuccessful
	noLogs := tr.RandReceipt()
	noLogs.Logs = nil
	emptyLog := tr.RandReceipt()
	emptyLog.Logs = Logs{{Address: tr.RandAddress()}}
	manyLogs := tr.RandReceipt()
	for range 300 {
		manyLogs.Logs = append(manyLogs.Logs, &Log{Address: tr.RandAddress(), Topics: []common.Hash{tr.RandHash(), tr.RandHash()}, Data: tr.RandBytes(70)})
	}
	zeros := &Receipt{Type: DynamicFeeTxType}
	emptyLogs := tr.RandReceipt()
	emptyLogs.Logs = Logs{}
	emptyLogs.FirstLogIndexWithinBlock = 7
	// RLP prefix edges: short/long strings and lists, integer byte-length boundaries.
	prefixEdges := &Receipt{Type: BlobTxType, Logs: Logs{
		{Address: tr.RandAddress(), Data: tr.RandBytes(55)},
		{Address: tr.RandAddress(), Data: tr.RandBytes(56)},
		{Address: tr.RandAddress(), Topics: []common.Hash{tr.RandHash(), tr.RandHash(), tr.RandHash(), tr.RandHash(), tr.RandHash()}, Data: tr.RandBytes(65536)},
	}}
	cases := []*Receipt{tr.RandReceipt(), failed, success, noLogs, emptyLog, manyLogs, zeros, emptyLogs, prefixEdges}
	for _, v := range []uint64{127, 128, math.MaxUint32, math.MaxUint64} {
		cases = append(cases, &Receipt{
			Type: LegacyTxType, CumulativeGasUsed: v, FirstLogIndexWithinBlock: uint32(min(v, math.MaxUint32)),
			TransactionIndex: uint(v), GasUsed: v, ContractAddress: tr.RandAddress(),
		})
	}

	for i, r := range cases {
		t.Run(fmt.Sprintf("case%d", i), func(t *testing.T) {
			var consensus bytes.Buffer
			data := &receiptRLP{r.statusEncoding(), r.CumulativeGasUsed, *r.LogsBloom(), r.Logs}
			require.NoError(t, data.encode(&consensus))
			wantConsensus, err := rlp.EncodeToBytes(data)
			require.NoError(t, err)
			require.Equal(t, wantConsensus, consensus.Bytes())

			var got bytes.Buffer
			require.NoError(t, (*ReceiptForStorage)(r).EncodeRLP(&got))

			logs := make([]rlpStorageLog, len(r.Logs))
			for j, l := range r.Logs {
				logs[j] = rlpStorageLog{Address: l.Address, Topics: l.Topics, Data: l.Data}
			}
			want, err := rlp.EncodeToBytes(&storedReceiptRLP{
				Type:              r.Type,
				PostStateOrStatus: r.statusEncoding(),
				CumulativeGasUsed: r.CumulativeGasUsed,
				FirstLogIndex:     r.FirstLogIndexWithinBlock,
				Logs:              logs,
				TransactionIndex:  r.TransactionIndex,
				ContractAddress:   r.ContractAddress,
				GasUsed:           r.GasUsed,
			})
			require.NoError(t, err)
			require.Equal(t, want, got.Bytes())

			var dec ReceiptForStorage
			require.NoError(t, rlp.DecodeBytes(got.Bytes(), &dec))
			require.Equal(t, r.Type, dec.Type)
			require.Equal(t, r.PostState, dec.PostState)
			require.Equal(t, r.Status, dec.Status)
			require.Equal(t, r.CumulativeGasUsed, dec.CumulativeGasUsed)
			require.Equal(t, r.FirstLogIndexWithinBlock, dec.FirstLogIndexWithinBlock)
			require.Equal(t, r.TransactionIndex, dec.TransactionIndex)
			require.Equal(t, r.ContractAddress, dec.ContractAddress)
			require.Equal(t, r.GasUsed, dec.GasUsed)
			require.Equal(t, len(r.Logs), len(dec.Logs))
			for j := range r.Logs {
				require.Equal(t, r.Logs[j].Address, dec.Logs[j].Address)
				require.True(t, slices.Equal(r.Logs[j].Topics, dec.Logs[j].Topics), "topics mismatch: log %d: %x != %x", j, r.Logs[j].Topics, dec.Logs[j].Topics)
				require.True(t, bytes.Equal(r.Logs[j].Data, dec.Logs[j].Data), "data mismatch: log %d: %x != %x", j, r.Logs[j].Data, dec.Logs[j].Data)
			}
		})
	}
}
