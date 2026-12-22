// Copyright 2014 The go-ethereum Authors
// (original work)
// Copyright 2024 The Erigon Authors
// (modifications)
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
	"io"
	"sync/atomic"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	libcrypto "github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/math"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types/accounts"
)

var (
	ErrInvalidSig           = errors.New("invalid transaction v, r, s values")
	ErrUnexpectedProtection = errors.New("transaction type does not supported EIP-155 protected signatures")
	ErrInvalidTxType        = errors.New("transaction type not valid in this context")
	ErrTxTypeNotSupported   = errors.New("transaction type not supported")
	errTrailingBytes        = errors.New("trailing bytes after rlp encoded transaction")
)

// Transaction types.
const (
	LegacyTxType = iota
	AccessListTxType
	DynamicFeeTxType
	BlobTxType
	SetCodeTxType
	FrameTxType = 6
)

// Transaction is an Ethereum transaction.
type Transaction interface {
	Type() byte
	GetChainID() *uint256.Int
	GetNonce() uint64
	GetTipCap() *uint256.Int                             // max_priority_fee_per_gas in EIP-1559
	GetEffectiveGasTip(baseFee *uint256.Int) uint256.Int // priority_fee_per_gas in EIP-1559
	GetFeeCap() *uint256.Int                             // max_fee_per_gas in EIP-1559
	GetBlobHashes() []common.Hash
	GetGasLimit() uint64
	GetBlobGas() uint64
	GetValue() *uint256.Int
	GetTo() *common.Address
	AsMessage(s Signer, baseFee *uint256.Int, rules *chain.Rules) (*Message, error)
	WithSignature(signer Signer, sig []byte) (Transaction, error)
	Hash() common.Hash
	SigningHash(chainID *uint256.Int) common.Hash
	GetData() []byte
	GetAccessList() AccessList
	GetAuthorizations() []Authorization // If this is a network wrapper, returns the unwrapped txn. Otherwise returns itself.
	Protected() bool
	RawSignatureValues() (*uint256.Int, *uint256.Int, *uint256.Int)
	EncodingSize() int
	EncodeRLP(w io.Writer) error
	DecodeRLP(s *rlp.Stream) error
	MarshalBinary(w io.Writer) error
	// Sender returns the address derived from the signature (V, R, S) using secp256k1
	// elliptic curve and an error if it failed deriving or upon an incorrect
	// signature.
	//
	// Sender may cache the address, allowing it to be used regardless of
	// signing method. The cache is invalidated if the cached signer does
	// not match the signer used in the current call.
	Sender(Signer) (accounts.Address, error)
	cachedSender() (accounts.Address, bool)
	setCachedHash(*common.Hash)
	GetSender() (accounts.Address, bool)
	SetSender(accounts.Address)
	IsContractDeploy() bool
	Unwrap() Transaction // If this is a network wrapper, returns the unwrapped txn. Otherwise returns itself.
}

// TransactionMisc is collection of miscellaneous fields for transaction that is supposed to be embedded into concrete
// implementations of different transaction types
type TransactionMisc struct {
	// caches
	hash atomic.Pointer[common.Hash]
	from accounts.Address
}

// The sender-cache trio is promoted from the embedding type when it doesn't
// define its own; cachedSender being unexported, this is what lets a
// transaction type outside this package satisfy the Transaction interface.
func (t *TransactionMisc) cachedSender() (sender accounts.Address, ok bool) {
	s := t.from
	if s.IsNil() {
		return sender, false
	}
	return s, true
}

// setCachedHash stores a hash known to match the transaction, so Hash() skips the keccak.
func (t *TransactionMisc) setCachedHash(h *common.Hash) {
	t.hash.Store(h)
}

func (t *TransactionMisc) GetSender() (accounts.Address, bool) {
	return t.cachedSender()
}

func (t *TransactionMisc) SetSender(addr accounts.Address) {
	t.from = addr
}

// CalcEffectiveGasTip computes the effective gas tip given a transaction's tip/fee caps and a base fee.
// Shared logic used by all transaction types that implement GetEffectiveGasTip.
func CalcEffectiveGasTip(baseFee *uint256.Int, getTipCap func() *uint256.Int, getFeeCap func() *uint256.Int) uint256.Int {
	if baseFee == nil {
		return *getTipCap()
	}
	gasFeeCap := getFeeCap()
	if gasFeeCap.Lt(baseFee) {
		var zero uint256.Int
		return zero
	}
	var effectiveFee uint256.Int
	effectiveFee.Sub(gasFeeCap, baseFee)
	if getTipCap().Lt(&effectiveFee) {
		return *getTipCap()
	}
	return effectiveFee
}

// EffectiveGasPrice returns the gas price txn pays in a block with the given
// base fee. A registered type pays min(baseFee+tipCap, feeCap), so a fee-free
// type reports zero; built-in types keep baseFee plus their effective tip.
func EffectiveGasPrice(txn Transaction, baseFee *uint256.Int) uint256.Int {
	var price uint256.Int
	if _, ok := registeredTxType(txn.Type()); ok {
		price.Add(baseFee, txn.GetTipCap())
		if feeCap := txn.GetFeeCap(); feeCap.Lt(&price) {
			price.Set(feeCap)
		}
		return price
	}
	tip := txn.GetEffectiveGasTip(baseFee)
	return *price.Add(baseFee, &tip)
}

// RLP-marshalled legacy transactions and binary-marshalled (not wrapped into an RLP string) typed (EIP-2718) transactions
type BinaryTransactions [][]byte

func (t BinaryTransactions) Len() int {
	return len(t)
}

func (t BinaryTransactions) EncodeIndex(i int, w *bytes.Buffer) {
	w.Write(t[i])
}

func DecodeRLPTransaction(s *rlp.Stream, blobTxnsAreWrappedWithBlobs bool) (Transaction, error) {
	// if the stream is in an enclosing RLP list (transactions list inside a block)
	inBlock := s.MoreDataInList()
	kind, _, err := s.Kind()
	if err != nil {
		return nil, err
	}

	var txn Transaction
	switch kind {
	case rlp.List:
		legacy := &LegacyTx{}
		if err := legacy.DecodeRLP(s); err != nil {
			return nil, err
		}
		txn = legacy
	case rlp.String:
		// Decode the EIP-2718 typed txn envelope. Safe to view: every decoder
		// copies out the fields it keeps.
		var b []byte
		if b, err = s.ViewBytes(); err != nil {
			return nil, err
		}
		if len(b) > 0 && b[0] >= rlp.SingleByteThreshold {
			return nil, ErrInvalidTxType
		}
		if txn, err = UnmarshalTransactionFromBinary(b, blobTxnsAreWrappedWithBlobs); err != nil {
			return nil, err
		}
	default:
		return nil, fmt.Errorf("not an RLP encoded transaction. If this is a canonical encoded transaction, use UnmarshalTransactionFromBinary instead. Got %v for kind, expected String", kind)
	}

	if !inBlock {
		if _, _, peekErr := s.Kind(); peekErr == nil {
			return nil, errTrailingBytes
		} else if !errors.Is(peekErr, io.EOF) && !errors.Is(peekErr, rlp.EOL) {
			return nil, peekErr
		}
	}

	return txn, nil
}

// DecodeWrappedTransaction decodes the network form of a transaction.
// Type-3 transactions require a blob wrapper; frame transactions may be bare
// or use their version-1 wrapper with blobs, commitments and cell proofs.
// See https://eips.ethereum.org/EIPS/eip-4844#networking
func DecodeWrappedTransaction(data []byte) (Transaction, error) {
	blobTxnsAreWrappedWithBlobs := true
	if len(data) == 0 {
		return nil, io.EOF
	}
	if data[0] < 0x80 { // the encoding is canonical, not RLP
		return UnmarshalTransactionFromBinary(data, blobTxnsAreWrappedWithBlobs)
	}
	s := rlp.NewBytesStream(data)
	defer rlp.PutStream(s)
	return DecodeRLPTransaction(s, blobTxnsAreWrappedWithBlobs)
}

// DecodeTransaction decodes a transaction either in RLP or canonical format
func DecodeTransaction(data []byte) (Transaction, error) {
	blobTxnsAreWrappedWithBlobs := false
	if len(data) == 0 {
		return nil, io.EOF
	}
	if data[0] < 0x80 { // the encoding is canonical, not RLP
		return UnmarshalTransactionFromBinary(data, blobTxnsAreWrappedWithBlobs)
	}
	s := rlp.NewBytesStream(data)
	defer rlp.PutStream(s)
	tx, err := DecodeRLPTransaction(s, blobTxnsAreWrappedWithBlobs)
	if err != nil {
		return nil, err
	}
	return tx, nil
}

// Parse transaction without envelope.
func UnmarshalTransactionFromBinary(data []byte, blobTxnsAreWrappedWithBlobs bool) (Transaction, error) {
	if len(data) <= 1 {
		return nil, fmt.Errorf("short input: %v", len(data))
	}
	if data[0] >= 0x80 {
		return DecodeTransaction(data)
	}
	s := rlp.NewBytesStream(data[1:])
	defer rlp.PutStream(s)
	var t Transaction
	switch data[0] {
	case AccessListTxType:
		t = &AccessListTx{}
	case DynamicFeeTxType:
		t = &DynamicFeeTransaction{}
	case BlobTxType:
		if blobTxnsAreWrappedWithBlobs {
			t = &BlobTxWrapper{}
		} else {
			t = &BlobTx{}
		}
	case SetCodeTxType:
		t = &SetCodeTransaction{}
	case FrameTxType:
		t = &FrameTransaction{}
		if blobTxnsAreWrappedWithBlobs {
			content, _, err := rlp.SplitList(data[1:])
			if err != nil {
				return nil, err
			}
			if len(content) > 0 && content[0] >= 0xc0 {
				t = &FrameTxWrapper{}
			}
		}
	default:
		if spec, ok := registeredTxType(data[0]); ok {
			t = spec.New()
			break
		}
		return nil, ErrTxTypeNotSupported
	}
	if err := t.DecodeRLP(s); err != nil {
		return nil, err
	}
	if s.Remaining() != 0 {
		return nil, errTrailingBytes
	}
	return t, nil
}

// UnwrapTxPlayloadRlp removes a blob or frame transaction's sidecar without copying.
// The result shares the input buffer, whose wrapper bytes may be overwritten to
// preserve the transaction type. Unwrapped transactions and other types are unchanged.
func UnwrapTxPlayloadRlp(blobTxRlp []byte) ([]byte, error) {
	if len(blobTxRlp) == 0 || (blobTxRlp[0] != BlobTxType && blobTxRlp[0] != FrameTxType) {
		return blobTxRlp, nil
	}
	txType := blobTxRlp[0]
	dataposPrev, _, isList, err := rlp.Prefix(blobTxRlp[1:], 0)
	if err != nil || dataposPrev < 1 {
		return nil, err
	}
	if !isList { // This is clearly not wrapped txn then
		return blobTxRlp, nil
	}

	_, _, isList, err = rlp.Prefix(blobTxRlp[1:], dataposPrev)
	if err != nil {
		return nil, err
	}
	if !isList {
		return blobTxRlp, nil
	}
	blobTxRlp = blobTxRlp[1:]
	// Get to the wrapper list
	datapos, datalen, err := rlp.ParseList(blobTxRlp, dataposPrev)
	if err != nil {
		return nil, err
	}
	blobTxRlp = blobTxRlp[dataposPrev-1 : datapos+datalen] // seekInFiles left an extra-bit
	blobTxRlp[0] = txType
	// Include the prefix part of the rlp
	return blobTxRlp, nil
}

func MarshalTransactionsBinary(txs Transactions) ([][]byte, error) {
	var err error
	var buf bytes.Buffer
	result := make([][]byte, len(txs))
	for i := range txs {
		if txs[i] == nil {
			result[i] = nil
			continue
		}
		buf.Reset()
		err = txs[i].MarshalBinary(&buf)
		if err != nil {
			return nil, err
		}
		result[i] = bytes.Clone(buf.Bytes())
	}
	return result, nil
}

func DecodeTransactions(txs [][]byte) ([]Transaction, error) {
	result := make([]Transaction, len(txs))
	var err error
	for i := range txs {
		result[i], err = UnmarshalTransactionFromBinary(txs[i], false /* blobTxnsAreWrappedWithBlobs*/)
		if err != nil {
			return nil, err
		}
	}
	return result, nil
}

func BlobHashesFromTransactionsBinary(txs [][]byte) ([]common.Hash, error) {
	var hashes []common.Hash
	for _, raw := range txs {
		// Skip decoding transaction types whose valid encodings cannot carry blob hashes.
		if len(raw) > 0 {
			if raw[0] >= rlp.EmptyListCode {
				continue
			}
			switch raw[0] {
			case AccessListTxType, DynamicFeeTxType, SetCodeTxType:
				continue
			case BlobTxType:
				var err error
				if hashes, err = appendBlobTxHashes(hashes, raw[1:]); err != nil {
					return nil, err
				}
				continue
			}
		}
		tx, err := UnmarshalTransactionFromBinary(raw, false)
		if err != nil {
			return nil, err
		}
		hashes = append(hashes, tx.GetBlobHashes()...)
	}
	return hashes, nil
}

// appendBlobTxHashes reads only the blob hashes of a BlobTx payload. It must not reject
// anything BlobTx.DecodeRLP accepts; the other fields are left to the EL.
func appendBlobTxHashes(hashes []common.Hash, payload []byte) ([]common.Hash, error) {
	fields, rest, err := rlp.SplitList(payload)
	if err != nil {
		return nil, err
	}
	if len(rest) != 0 {
		return nil, errTrailingBytes
	}
	for range 10 { // chainID, nonce, tip, feeCap, gas, to, value, data, accessList, maxFeePerBlobGas
		if _, _, fields, err = rlp.Split(fields); err != nil {
			return nil, err
		}
	}
	list, _, err := rlp.SplitList(fields)
	if err != nil {
		return nil, fmt.Errorf("read BlobVersionedHashes: %w", err)
	}
	for len(list) > 0 {
		var h []byte
		if h, list, err = rlp.SplitString(list); err != nil {
			return nil, err
		}
		if len(h) != length.Hash {
			return nil, fmt.Errorf("wrong size for blob hash: %d", len(h))
		}
		hashes = append(hashes, common.Hash(h))
	}
	return hashes, nil
}

func TypedTransactionMarshalledAsRlpString(data []byte) bool {
	// Unless it's a single byte, serialized RLP strings have their first byte in the [0x80, 0xc0) range
	return len(data) > 0 && 0x80 <= data[0] && data[0] < 0xc0
}

func sanityCheckSignature(v *uint256.Int, r *uint256.Int, s *uint256.Int, maybeProtected bool) error {
	if isProtectedV(v) && !maybeProtected {
		return ErrUnexpectedProtection
	}

	var plainV byte
	switch {
	case isProtectedV(v):
		chainID, err := DeriveChainId(v)
		if err != nil {
			return err
		}
		plainV = byte(v.Uint64() - 35 - 2*chainID.Uint64())
	case maybeProtected:
		// Only EIP-155 signatures can be optionally protected. Since
		// we determined this v value is not protected, it must be a
		// raw 27 or 28.
		plainV = byte(v.Uint64() - 27)
	default:
		// If the signature is not optionally protected, we assume it
		// must already be equal to the recovery id.
		plainV = byte(v.Uint64())
	}
	if !libcrypto.TransactionSignatureIsValid(plainV, r, s, true /* allowPreEip2s */) {
		return ErrInvalidSig
	}

	return nil
}

func isProtectedV(v *uint256.Int) bool {
	if v.BitLen() <= 8 {
		vVal := v.Uint64()
		return vVal != 27 && vVal != 28 && vVal != 1 && vVal != 0
	}
	// anything not 27 or 28 is considered protected
	return true
}

// Transactions implements DerivableList for transactions.
type Transactions []Transaction

// Len returns the length of s.
func (s Transactions) Len() int { return len(s) }

// EncodeIndex encodes the i'th transaction to w. Note that this does not check for errors
// because we assume that *Transaction will only ever contain valid txs that were either
// constructed by decoding or via public API in this package.
func (s Transactions) EncodeIndex(i int, w *bytes.Buffer) {
	if err := s[i].MarshalBinary(w); err != nil {
		panic(err)
	}
}

// TransactionsGroupedBySender - lists of transactions grouped by sender
type TransactionsGroupedBySender []Transactions

// Message is a fully derived transaction and implements core.Message
type Message struct {
	to               accounts.Address
	from             accounts.Address
	nonce            uint64
	amount           uint256.Int
	gasLimit         uint64
	gasPrice         uint256.Int
	feeCap           uint256.Int
	tipCap           uint256.Int
	maxFeePerBlobGas uint256.Int
	data             []byte
	accessList       AccessList
	checkNonce       bool
	checkTransaction bool
	checkGas         bool
	isFree           bool
	blobHashes       []common.Hash
	authorizations   []Authorization
	authorities      *atomic.Pointer[RecoveredAuthorities]
	dynamicFeeArgs   bool
	frameTransaction *FrameTransaction

	skipExecutionGasCap bool

	// txType is set only for registered transaction types.
	txType byte
	// gasFromBlock is set only for registered transaction types.
	gasFromBlock bool
}

func NewMessage(from accounts.Address, to accounts.Address, nonce uint64, amount *uint256.Int, gasLimit uint64,
	gasPrice *uint256.Int, feeCap, tipCap *uint256.Int, data []byte, accessList AccessList, checkNonce bool,
	checkTransaction bool, checkGas bool, isFree bool, maxFeePerBlobGas *uint256.Int,
) *Message {
	m := Message{
		from:             from,
		to:               to,
		nonce:            nonce,
		amount:           *amount,
		gasLimit:         gasLimit,
		data:             data,
		accessList:       accessList,
		checkNonce:       checkNonce,
		checkTransaction: checkTransaction,
		checkGas:         checkGas,
		isFree:           isFree,
	}
	if gasPrice != nil {
		m.gasPrice.Set(gasPrice)
	}
	if tipCap != nil {
		m.tipCap.Set(tipCap)
	}
	if feeCap != nil {
		m.feeCap.Set(feeCap)
	}
	if maxFeePerBlobGas != nil {
		m.maxFeePerBlobGas.Set(maxFeePerBlobGas)
	}
	return &m
}

func (m *Message) From() accounts.Address          { return m.from }
func (m *Message) To() accounts.Address            { return m.to }
func (m *Message) GasPrice() *uint256.Int          { return &m.gasPrice }
func (m *Message) FeeCap() *uint256.Int            { return &m.feeCap }
func (m *Message) TipCap() *uint256.Int            { return &m.tipCap }
func (m *Message) Value() *uint256.Int             { return &m.amount }
func (m *Message) Gas() uint64                     { return m.gasLimit }
func (m *Message) Nonce() uint64                   { return m.nonce }
func (m *Message) Data() []byte                    { return m.data }
func (m *Message) AccessList() AccessList          { return m.accessList }
func (m *Message) Authorizations() []Authorization { return m.authorizations }

// RecoveredAuthorities is the authorization list the block pre-pass recovers for the message's tx, waiting for a
// list it started, or nil when it has not started.
func (m *Message) RecoveredAuthorities() *RecoveredAuthorities {
	if m.authorities == nil {
		return nil
	}
	r := m.authorities.Load()
	if r != nil {
		<-r.done
	}
	return r
}

// Authorities is RecoveredAuthorities, recovering and publishing the list here when the pre-pass has not
// started it, so re-executions and the pre-pass reuse it. Nil for a message without a tx's list.
func (m *Message) Authorities(chainID *uint256.Int) *RecoveredAuthorities {
	if r := m.RecoveredAuthorities(); r != nil || m.authorities == nil {
		return r
	}
	r := &RecoveredAuthorities{done: make(chan struct{})}
	if m.authorities.CompareAndSwap(nil, r) {
		r.Signers, r.Errs = RecoverSigners(m.authorizations, chainID)
		close(r.done)
		return r
	}
	return m.RecoveredAuthorities()
}

func (m *Message) SetData(data []byte) {
	m.data = data
}

func (m *Message) SetBlobVersionedHashes(blobHashes []common.Hash) {
	m.blobHashes = blobHashes
}

func (m *Message) SetAuthorizations(authorizations []Authorization) {
	m.authorizations = authorizations
}
func (m *Message) CheckNonce() bool { return m.checkNonce }
func (m *Message) SetCheckNonce(checkNonce bool) {
	m.checkNonce = checkNonce
}
func (m *Message) CheckTransaction() bool { return m.checkTransaction }
func (m *Message) SetCheckTransaction(checkTransaction bool) {
	m.checkTransaction = checkTransaction
}
func (m *Message) CheckGas() bool { return m.checkGas }
func (m *Message) SetCheckGas(checkGas bool) {
	m.checkGas = checkGas
}
func (m *Message) SkipExecutionGasCap() bool { return m.skipExecutionGasCap }
func (m *Message) SetSkipExecutionGasCap(skip bool) {
	m.skipExecutionGasCap = skip
}

// DynamicFeeArgs reports whether the message was built from call arguments that name
// maxFeePerGas or maxPriorityFeePerGas, even as zero. A transaction is checked against
// its fork by AsMessage instead.
func (m *Message) DynamicFeeArgs() bool { return m.dynamicFeeArgs }

func (m *Message) SetDynamicFeeArgs(dynamicFeeArgs bool) {
	m.dynamicFeeArgs = dynamicFeeArgs
}

// TxType returns the registered transaction type the message was built
// from, or zero.
func (m *Message) TxType() byte { return m.txType }

func (m *Message) SetTxType(txType byte) {
	m.txType = txType
}

// GasFromBlock reports whether the message executes with the gas its block
// has left, at most Gas(), instead of reserving Gas() against the block.
func (m *Message) GasFromBlock() bool { return m.gasFromBlock }

func (m *Message) SetGasFromBlock(gasFromBlock bool) {
	m.gasFromBlock = gasFromBlock
}

func (m *Message) IsFree() bool { return m.isFree }
func (m *Message) SetIsFree(isFree bool) {
	m.isFree = isFree
}

func (m *Message) ChangeGas(globalGasCap, desiredGas uint64) {
	gas := desiredGas
	// Only when no cap is configured does an unset limit mean "no limit": a
	// desired gas of zero is a limit the caller asked for, not a missing value.
	if globalGasCap == 0 && gas == 0 {
		gas = uint64(math.MaxUint64 / 2)
	}
	if globalGasCap != 0 && globalGasCap < gas {
		log.Warn("Caller gas above allowance, capping", "requested", gas, "cap", globalGasCap)
		gas = globalGasCap
	}

	m.gasLimit = gas
}

func (m *Message) BlobGas() uint64 { return params.GasPerBlob * uint64(len(m.blobHashes)) }

func (m *Message) MaxFeePerBlobGas() *uint256.Int {
	return &m.maxFeePerBlobGas
}

func (m *Message) BlobHashes() []common.Hash { return m.blobHashes }

// FrameTransaction retains the full envelope because the single-call message
// fields cannot represent proofs, approvals and per-frame gas budgets.
func (m *Message) FrameTransaction() *FrameTransaction { return m.frameTransaction }
