// Copyright 2021 The Erigon Authors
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
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types/accounts"
)

const DelegateDesignationCodeSize = 23

var (
	ErrSetCodePrePrague           = errors.New("SetCode transaction not allowed before Prague fork")
	ErrSetCodeContractCreation    = errors.New("contract creation not allowed with type4 txs")
	ErrSetCodeEmptyAuthorizations = errors.New("SetCode transaction must have at least one authorization")
)

// ValidateSetCodePrerequisites checks that SetCode is active and the transaction
// has a recipient and at least one authorization. Callers must first identify
// the transaction as SetCode because a nil authorization list counts as empty.
func ValidateSetCodePrerequisites(auths []Authorization, contractCreation, isPrague bool) error {
	if !isPrague {
		return ErrSetCodePrePrague
	}
	if contractCreation {
		return ErrSetCodeContractCreation
	}
	if len(auths) == 0 {
		return ErrSetCodeEmptyAuthorizations
	}
	return nil
}

type SetCodeTransaction struct {
	DynamicFeeTransaction
	Authorizations []Authorization
	// authorities is set by the block pre-pass when it starts a list, so the executor waits for it rather than
	// recovering the same list again; it is read and written atomically.
	authorities atomic.Pointer[RecoveredAuthorities]
}

// RecoveredAuthorities is RecoverSigners of a tx's authorization list; Signers and Errs are set once done is closed.
type RecoveredAuthorities struct {
	done    chan struct{}
	Signers []common.Address
	Errs    []error
}

// WarmAuthorities recovers the authorization list on several goroutines for the tx's Message.
func (tx *SetCodeTransaction) WarmAuthorities(chainID *uint256.Int) {
	r := &RecoveredAuthorities{done: make(chan struct{})}
	if tx.authorities.Load() == nil && tx.authorities.CompareAndSwap(nil, r) {
		r.Signers, r.Errs = RecoverSigners(tx.Authorizations, chainID)
		close(r.done)
	}
}

func (tx *SetCodeTransaction) Unwrap() Transaction {
	return tx
}

func (tx *SetCodeTransaction) Type() byte {
	return SetCodeTxType
}

func (tx *SetCodeTransaction) GetBlobHashes() []common.Hash {
	return []common.Hash{}
}

func (tx *SetCodeTransaction) GetAuthorizations() []Authorization {
	return tx.Authorizations
}

// SetCodeAuthorizationCount counts entries in a raw or RLP-wrapped SetCode
// transaction's authorization list. It returns zero for other types or if it
// cannot locate the list. It uses RLP item lengths and stops at the first
// incomplete entry. Complete entries may still contain invalid fields.
func SetCodeAuthorizationCount(encoded []byte) int {
	if TypedTransactionMarshalledAsRlpString(encoded) {
		var err error
		if encoded, _, err = rlp.SplitString(encoded); err != nil {
			return 0
		}
	}
	if len(encoded) == 0 || encoded[0] != SetCodeTxType {
		return 0
	}
	payload := encoded[1:]
	pos, _, err := rlp.ParseList(payload, 0)
	if err != nil {
		return 0
	}
	// chainID, nonce, tip, feeCap, gas, to, value, data and accessList precede the authorization list.
	for range 9 {
		dataPos, dataLen, _, err := rlp.Prefix(payload, pos)
		if err != nil {
			return 0
		}
		pos = dataPos + dataLen
	}
	dataPos, dataLen, err := rlp.ParseList(payload, pos)
	if err != nil {
		return 0
	}
	return rlp.CountItems(payload[dataPos : dataPos+dataLen])
}

func (tx *SetCodeTransaction) copy() *SetCodeTransaction {
	cpy := &SetCodeTransaction{}
	cpy.DynamicFeeTransaction = *tx.DynamicFeeTransaction.copy()

	cpy.Authorizations = make([]Authorization, len(tx.Authorizations))

	for i := range tx.Authorizations {
		cpy.Authorizations[i] = *tx.Authorizations[i].copy()
	}

	return cpy
}

func (tx *SetCodeTransaction) EncodingSize() int {
	payloadSize, _, _ := tx.payloadSize()
	// Add envelope size and type size
	return 1 + rlp.ListPrefixLen(payloadSize) + payloadSize
}

func (tx *SetCodeTransaction) payloadSize() (payloadSize, accessListLen, authorizationsLen int) {
	payloadSize, accessListLen = tx.DynamicFeeTransaction.payloadSize()
	// size of Authorizations
	authorizationsLen = authorizationsSize(tx.Authorizations)
	payloadSize += rlp.ListPrefixLen(authorizationsLen) + authorizationsLen

	return
}

func (tx *SetCodeTransaction) WithSignature(signer Signer, sig []byte) (Transaction, error) {
	cpy := tx.copy()
	r, s, v, err := signer.SignatureValues(tx, sig)
	if err != nil {
		return nil, err
	}

	cpy.R.Set(r)
	cpy.S.Set(s)
	cpy.V.Set(v)
	cpy.ChainID = *signer.ChainID()
	return cpy, nil
}

func (tx *SetCodeTransaction) MarshalBinary(w io.Writer) error {
	if tx.To == nil {
		return ErrNilToFieldTx
	}
	payloadSize, accessListLen, authorizationsLen := tx.payloadSize()
	b := rlp.NewEncodingBuf()
	defer b.Release()
	// encode TxType
	b[0] = SetCodeTxType
	if _, err := w.Write(b[:1]); err != nil {
		return err
	}
	if err := tx.encodePayload(w, b[:], payloadSize, accessListLen, authorizationsLen); err != nil {
		return err
	}
	return nil
}

func (tx *SetCodeTransaction) AsMessage(s Signer, baseFee *uint256.Int, rules *chain.Rules) (*Message, error) {
	var to accounts.Address
	if tx.To == nil {
		to = accounts.NilAddress
	} else {
		to = accounts.InternAddress(*tx.To)
	}
	msg := Message{
		nonce:            tx.Nonce,
		gasLimit:         tx.GasLimit,
		gasPrice:         tx.FeeCap,
		tipCap:           tx.TipCap,
		feeCap:           tx.FeeCap,
		to:               to,
		amount:           tx.Value,
		data:             tx.Data,
		accessList:       tx.AccessList,
		checkNonce:       true,
		checkTransaction: true,
		checkGas:         true,
	}
	if !rules.IsPrague {
		return nil, errors.New("SetCodeTransaction is only supported in Prague")
	}
	if baseFee != nil {
		msg.gasPrice.Set(baseFee)
	}
	msg.gasPrice.Add(&msg.gasPrice, &tx.TipCap)
	if msg.gasPrice.Gt(&tx.FeeCap) {
		msg.gasPrice.Set(&tx.FeeCap)
	}

	if len(tx.Authorizations) == 0 {
		return nil, errors.New("SetCodeTransaction without authorizations is invalid")
	}
	msg.authorizations = tx.Authorizations
	msg.authorities = &tx.authorities

	var err error
	if msg.from, err = tx.Sender(s); err != nil {
		return nil, err
	}
	return &msg, nil
}

func (tx *SetCodeTransaction) Sender(signer Signer) (accounts.Address, error) {
	if from := tx.from; !from.IsNil() && !from.IsZero() {
		// Sender address can never be zero in a transaction with a valid signer
		return from, nil
	}
	addr, err := signer.Sender(tx)
	if err != nil {
		return accounts.ZeroAddress, err
	}
	tx.from = addr
	return addr, nil
}

func (tx *SetCodeTransaction) Hash() common.Hash {
	if hash := tx.hash.Load(); hash != nil {
		return *hash
	}
	payloadSize, accessListLen, authorizationsLen := tx.payloadSize()
	hash := prefixedPayloadHash(SetCodeTxType, func(w io.Writer, b []byte) error {
		return tx.encodePayload(w, b, payloadSize, accessListLen, authorizationsLen)
	})
	tx.hash.Store(&hash)
	return hash
}

type setCodeTxSigHash struct {
	ChainID    *uint256.Int
	Nonce      uint64
	GasTipCap  *uint256.Int
	GasFeeCap  *uint256.Int
	Gas        uint64
	To         *common.Address
	Value      *uint256.Int
	Data       []byte
	AccessList AccessList
	AuthList   []Authorization
}

func (tx *SetCodeTransaction) SigningHash(chainID *uint256.Int) common.Hash {
	return prefixedRlpHash(
		SetCodeTxType,
		&setCodeTxSigHash{
			ChainID:    chainID,
			Nonce:      tx.Nonce,
			GasTipCap:  &tx.TipCap,
			GasFeeCap:  &tx.FeeCap,
			Gas:        tx.GasLimit,
			To:         tx.To,
			Value:      &tx.Value,
			Data:       tx.Data,
			AccessList: tx.AccessList,
			AuthList:   tx.Authorizations,
		},
	)
}

func (tx *SetCodeTransaction) EncodeRLP(w io.Writer) error {
	if tx.To == nil {
		return ErrNilToFieldTx
	}
	payloadSize, accessListLen, authorizationsLen := tx.payloadSize()
	envelopSize := 1 + rlp.ListPrefixLen(payloadSize) + payloadSize
	b := rlp.NewEncodingBuf()
	defer b.Release()
	// encode envelope size
	if err := rlp.EncodeStringPrefix(envelopSize, w, b[:]); err != nil {
		return err
	}
	// encode TxType
	b[0] = SetCodeTxType
	if _, err := w.Write(b[:1]); err != nil {
		return err
	}

	return tx.encodePayload(w, b[:], payloadSize, accessListLen, authorizationsLen)
}

func (tx *SetCodeTransaction) DecodeRLP(s *rlp.Stream) error {
	_, err := s.List()
	if err != nil {
		return err
	}
	if err := s.ReadUint256(&tx.ChainID); err != nil {
		return err
	}
	if tx.Nonce, err = s.Uint64(); err != nil {
		return err
	}
	if err := s.ReadUint256(&tx.TipCap); err != nil {
		return err
	}
	if err := s.ReadUint256(&tx.FeeCap); err != nil {
		return err
	}
	if tx.GasLimit, err = s.Uint64(); err != nil {
		return err
	}
	if kind, size, err := s.Kind(); err != nil {
		return err
	} else if kind == rlp.Byte {
		return errors.New("wrong size for To: 1")
	} else if size != length.Addr {
		return fmt.Errorf("wrong size for To: %d", size)
	}
	to, err := s.Addr()
	if err != nil {
		return err
	}
	tx.To = &to
	if err := s.ReadUint256(&tx.Value); err != nil {
		return err
	}
	if tx.Data, err = s.Bytes(); err != nil {
		return err
	}
	// decode AccessList
	tx.AccessList = AccessList{}
	if err := decodeAccessList(&tx.AccessList, s); err != nil {
		return err
	}

	// decode authorizations
	tx.Authorizations = make([]Authorization, 0)
	if err := decodeAuthorizations(&tx.Authorizations, s); err != nil {
		return err
	}

	// decode V
	if err := s.ReadUint256(&tx.V); err != nil {
		return err
	}
	if err := s.ReadUint256(&tx.R); err != nil {
		return err
	}
	if err := s.ReadUint256(&tx.S); err != nil {
		return err
	}
	return s.ListEnd()
}

func (tx *SetCodeTransaction) encodePayload(w io.Writer, b []byte, payloadSize, accessListLen, authorizationsLen int) error {
	// prefix
	if err := rlp.EncodeListPrefix(payloadSize, w, b); err != nil {
		return err
	}
	// encode ChainID
	if err := rlp.EncodeUint256(tx.ChainID, w, b); err != nil {
		return err
	}
	// encode Nonce
	if err := rlp.EncodeU64(tx.Nonce, w, b); err != nil {
		return err
	}
	// encode MaxPriorityFeePerGas
	if err := rlp.EncodeUint256(tx.TipCap, w, b); err != nil {
		return err
	}
	// encode MaxFeePerGas
	if err := rlp.EncodeUint256(tx.FeeCap, w, b); err != nil {
		return err
	}
	// encode GasLimit
	if err := rlp.EncodeU64(tx.GasLimit, w, b); err != nil {
		return err
	}
	// encode To
	if err := EncodeOptionalAddress(tx.To, w, b); err != nil {
		return err
	}
	// encode Value
	if err := rlp.EncodeUint256(tx.Value, w, b); err != nil {
		return err
	}
	// encode Data
	if err := rlp.EncodeString(tx.Data, w, b); err != nil {
		return err
	}
	// prefix
	if err := rlp.EncodeListPrefix(accessListLen, w, b); err != nil {
		return err
	}
	// encode AccessList
	if err := encodeAccessList(tx.AccessList, w, b); err != nil {
		return err
	}
	// prefix
	if err := rlp.EncodeListPrefix(authorizationsLen, w, b); err != nil {
		return err
	}
	// encode Authorizations
	if err := encodeAuthorizations(tx.Authorizations, w, b); err != nil {
		return err
	}
	// encode V
	if err := rlp.EncodeUint256(tx.V, w, b); err != nil {
		return err
	}
	// encode R
	if err := rlp.EncodeUint256(tx.R, w, b); err != nil {
		return err
	}
	// encode S
	if err := rlp.EncodeUint256(tx.S, w, b); err != nil {
		return err
	}
	return nil
}

// ParseECDSAEnabledDelegation recognizes the EIP-7702 indicator that permits ECDSA authorization.
func ParseECDSAEnabledDelegation(code []byte) (accounts.Address, bool) {
	return ParseDelegationForExecution(code, false)
}

// ParseDelegationForExecution accepts the EIP-7702 delegation indicator.
// It also accepts the EIP-7851 indicator when allowECDSADisabled is true.
func ParseDelegationForExecution(code []byte, allowECDSADisabled bool) (accounts.Address, bool) {
	if len(code) != DelegateDesignationCodeSize || !(bytes.HasPrefix(code, params.DelegatedDesignationPrefix) ||
		allowECDSADisabled && bytes.HasPrefix(code, params.ECDSADisabledDelegationPrefix)) {
		return accounts.NilAddress, false
	}
	var addr common.Address
	copy(addr[:], code[len(params.DelegatedDesignationPrefix):])
	return accounts.InternAddress(addr), true
}

func EcrecoverCodeAllowed(code []byte) bool {
	_, delegated := ParseECDSAEnabledDelegation(code)
	return len(code) == 0 || delegated
}

// AddressToDelegation encodes an EIP-7702 delegation indicator with ECDSA enabled.
func AddressToDelegation(addr accounts.Address) []byte {
	addrVal := addr.Value()
	return append(params.DelegatedDesignationPrefix, addrVal[:]...)
}

// AddressToECDSADisabledDelegation encodes an EIP-7851 delegation indicator with ECDSA disabled.
func AddressToECDSADisabledDelegation(addr accounts.Address) []byte {
	addrVal := addr.Value()
	return append(params.ECDSADisabledDelegationPrefix, addrVal[:]...)
}
