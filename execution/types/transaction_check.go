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

package types

import (
	"errors"
	"fmt"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/execution/rlp"
)

// CheckTransactionBinary returns an error if UnmarshalTransactionFromBinary(data, false) fails, or if data is a frame
// transaction whose GasLimits fail. It passes each blob versioned hash to blobHash in order. Legacy transactions and
// the built-in typed transactions are checked without allocating; any other type is decoded.
func CheckTransactionBinary(data []byte, blobHash func(common.Hash)) error {
	if len(data) <= 1 {
		return fmt.Errorf("short input: %v", len(data))
	}
	txType, body := byte(LegacyTxType), data
	if data[0] < 0x80 {
		txType, body = data[0], data[1:]
		switch txType {
		case AccessListTxType, DynamicFeeTxType, BlobTxType, SetCodeTxType:
		default:
			return checkDecodedTransaction(data, blobHash)
		}
	}
	top := rlpReader{rest: body}
	txn := top.list()
	switch txType {
	case LegacyTxType:
		checkLegacyTx(&txn)
	case AccessListTxType:
		checkAccessListTx(&txn)
	case DynamicFeeTxType:
		checkDynamicFeeTx(&txn)
	case BlobTxType:
		checkBlobTx(&txn, blobHash)
	case SetCodeTxType:
		checkSetCodeTx(&txn)
	}
	top.end(&txn)
	if top.err != nil {
		return top.err
	}
	if len(top.rest) != 0 {
		return errTrailingBytes
	}
	return nil
}

func checkDecodedTransaction(data []byte, blobHash func(common.Hash)) error {
	txn, err := UnmarshalTransactionFromBinary(data, false /* blobTxnsAreWrappedWithBlobs */)
	if err != nil {
		return err
	}
	if frame, ok := txn.Unwrap().(*FrameTransaction); ok {
		if _, _, _, err := frame.GasLimits(); err != nil {
			return err
		}
	}
	for _, h := range txn.GetBlobHashes() {
		blobHash(h)
	}
	return nil
}

var errTooManyElements = errors.New("rlp: input list has too many elements")

func checkLegacyTx(r *rlpReader) {
	r.uint(8)                    // nonce
	r.uint(32)                   // gas price
	r.uint(8)                    // gas limit
	r.optionalFixed(length.Addr) // to
	r.uint(32)                   // value
	r.bytes()                    // data
	checkSignatureValues(r)
}

func checkAccessListTx(r *rlpReader) {
	r.uint(32) // chain id
	r.uint(8)  // nonce
	r.uint(32) // gas price
	r.uint(8)  // gas limit
	r.optionalFixed(length.Addr)
	r.uint(32) // value
	r.bytes()  // data
	checkAccessList(r)
	checkSignatureValues(r)
}

func checkDynamicFeeTx(r *rlpReader) {
	checkDynamicFeeFields(r, true)
	checkAccessList(r)
	checkSignatureValues(r)
}

func checkBlobTx(r *rlpReader, blobHash func(common.Hash)) {
	checkDynamicFeeFields(r, false)
	checkAccessList(r)
	r.uint(32) // max fee per blob gas
	checkBlobHashes(r, blobHash)
	checkSignatureValues(r)
}

func checkSetCodeTx(r *rlpReader) {
	checkDynamicFeeFields(r, false)
	checkAccessList(r)
	authorizations := r.list()
	for r.err == nil && authorizations.more() {
		auth := authorizations.list()
		auth.uint(32) // chain id
		auth.fixed(length.Addr)
		auth.uint(8) // nonce
		auth.uint(1) // y parity
		auth.uint(32)
		auth.uint(32)
		authorizations.end(&auth)
	}
	r.end(&authorizations)
	checkSignatureValues(r)
}

// checkDynamicFeeFields checks the fields up to the data, which a blob or set code transaction must send to an address.
func checkDynamicFeeFields(r *rlpReader, mayCreate bool) {
	r.uint(32) // chain id
	r.uint(8)  // nonce
	r.uint(32) // tip cap
	r.uint(32) // fee cap
	r.uint(8)  // gas limit
	if mayCreate {
		r.optionalFixed(length.Addr)
	} else {
		r.fixed(length.Addr)
	}
	r.uint(32) // value
	r.bytes()  // data
}

func checkAccessList(r *rlpReader) {
	tuples := r.list()
	for r.err == nil && tuples.more() {
		tuple := tuples.list()
		tuple.fixed(length.Addr)
		keys := tuple.list()
		for tuple.err == nil && keys.more() {
			keys.fixed(length.Hash)
		}
		tuple.end(&keys)
		tuples.end(&tuple)
	}
	r.end(&tuples)
}

func checkBlobHashes(r *rlpReader, blobHash func(common.Hash)) {
	hashes := r.list()
	for r.err == nil && hashes.more() {
		if h := hashes.fixed(length.Hash); hashes.err == nil {
			blobHash(common.Hash(h))
		}
	}
	r.end(&hashes)
}

func checkSignatureValues(r *rlpReader) {
	r.uint(32) // v
	r.uint(32) // r
	r.uint(32) // s
}

// rlpReader walks the values of an RLP list body with the checks of rlp.Stream, without allocating. The first error
// sticks, and a nested list reports its error to its parent through end.
type rlpReader struct {
	rest []byte
	err  error
}

func (r *rlpReader) more() bool { return r.err == nil && len(r.rest) > 0 }

func (r *rlpReader) next() (rlp.Kind, []byte) {
	if r.err != nil {
		return 0, nil
	}
	if len(r.rest) == 0 {
		r.err = rlp.EOL
		return 0, nil
	}
	kind, content, rest, err := rlp.Split(r.rest)
	if err != nil {
		r.err = err
		return 0, nil
	}
	r.rest = rest
	return kind, content
}

// list returns a reader over the body of the next value, which must be a list.
func (r *rlpReader) list() rlpReader {
	kind, content := r.next()
	if r.err == nil && kind != rlp.List {
		r.err = rlp.ErrExpectedList
	}
	if r.err != nil {
		return rlpReader{err: r.err}
	}
	return rlpReader{rest: content}
}

// end closes a list returned by list. Its values must all have been read.
func (r *rlpReader) end(inner *rlpReader) {
	if r.err != nil {
		return
	}
	if inner.err != nil {
		r.err = inner.err
	} else if len(inner.rest) != 0 {
		r.err = errTooManyElements
	}
}

// uint returns the content of a canonical integer of at most size bytes.
func (r *rlpReader) uint(size int) []byte {
	kind, content := r.next()
	switch {
	case r.err != nil:
		return nil
	case kind == rlp.List:
		r.err = rlp.ErrExpectedString
	case len(content) > size:
		r.err = fmt.Errorf("rlp: integer of %d bytes, want at most %d", len(content), size)
	case len(content) > 0 && content[0] == 0:
		r.err = rlp.ErrCanonInt
	default:
		return content
	}
	return nil
}

func (r *rlpReader) uint64() uint64 {
	var v uint64
	for _, b := range r.uint(8) {
		v = v<<8 | uint64(b)
	}
	return v
}

func (r *rlpReader) bytes() []byte {
	kind, content := r.next()
	if r.err == nil && kind == rlp.List {
		r.err = rlp.ErrExpectedString
	}
	if r.err != nil {
		return nil
	}
	return content
}

// fixed returns a string of exactly size bytes, size > 1.
func (r *rlpReader) fixed(size int) []byte {
	kind, content := r.next()
	switch {
	case r.err != nil:
		return nil
	case kind != rlp.String:
		r.err = rlp.ErrExpectedString
	case len(content) != size:
		r.err = fmt.Errorf("rlp: input value has wrong size %d, want %d", len(content), size)
	default:
		return content
	}
	return nil
}

// optionalFixed is fixed, but returns nil for an empty string.
func (r *rlpReader) optionalFixed(size int) []byte {
	if r.err == nil && len(r.rest) > 0 && r.rest[0] == rlp.EmptyStringCode {
		r.rest = r.rest[1:]
		return nil
	}
	return r.fixed(size)
}
