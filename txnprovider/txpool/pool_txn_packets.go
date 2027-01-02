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

package txpool

import (
	"errors"
	"fmt"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/execution/rlp"
)

const maxTransactionsPerPacket = 5000

// maxRemoteAuthorizations limits how many authorization tuples the txpool decodes per packet.
// The pending remote queue uses the same limit across packets to bound signature
// recovery. The limit allows for Erigon's send target plus one final full-size
// SetCode transaction. Each EIP-7702 tuple takes at least 27 RLP bytes.
const maxRemoteAuthorizations = (p2pTxPacketLimit + txnMaxSize) / 27

// ParseHashesCount looks at the RLP length Prefix for list of 32-byte hashes
// and returns number of hashes in the list to expect
func ParseHashesCount(payload []byte, pos int) (count int, dataPos int, err error) {
	dataPos, dataLen, err := rlp.ParseList(payload, pos)
	if err != nil {
		return 0, 0, fmt.Errorf("%s: hashes len: %w", parseHashErrorPrefix, err)
	}
	if dataLen%33 != 0 {
		return 0, 0, fmt.Errorf("%s: hashes len must be multiple of 33", parseHashErrorPrefix)
	}
	return dataLen / 33, dataPos, nil
}

// EncodeHashes produces RLP encoding of given number of hashes, as RLP list
// It appends encoding to the given given slice (encodeBuf), reusing the space
// there is enough capacity.
// The first returned value is the slice where encodinfg
func EncodeHashes(hashes []byte, encodeBuf []byte) []byte {
	hashesLen := len(hashes) / length.Hash * 33
	dataLen := hashesLen
	encodeBuf = common.EnsureEnoughSize(encodeBuf, rlp.ListPrefixLen(hashesLen)+dataLen)
	encodeHashList(hashes, encodeBuf)
	return encodeBuf
}

// ParseHash extracts the next hash from the RLP encoding (payload) from a given position.
// It appends the hash to the given slice, reusing the space if there is enough capacity
// The first returned value is the slice where hash is appended to.
// The second returned value is the new position in the RLP payload after the extraction
// of the hash.
func ParseHash(payload []byte, pos int, hashbuf []byte) ([]byte, int, error) {
	hashbuf = common.EnsureEnoughSize(hashbuf, length.Hash)
	pos, err := parseRLPHash(payload, pos, hashbuf)
	if err != nil {
		return nil, 0, err
	}
	return hashbuf, pos, nil
}

// EncodeGetPooledTransactions66 produces encoding of GetPooledTransactions66 packet
func EncodeGetPooledTransactions66(hashes []byte, requestID uint64, encodeBuf []byte) ([]byte, error) {
	pos := 0
	hashesLen := len(hashes) / length.Hash * 33
	dataLen := rlp.ListPrefixLen(hashesLen) + hashesLen + rlp.U64Len(requestID)
	encodeBuf = common.EnsureEnoughSize(encodeBuf, rlp.ListPrefixLen(dataLen)+dataLen)
	// Length Prefix for the entire structure
	pos += rlp.EncodeListPrefixToBuf(dataLen, encodeBuf[pos:])
	pos += rlp.EncodeU64ToBuf(requestID, encodeBuf[pos:])
	pos += encodeHashList(hashes, encodeBuf[pos:])
	_ = pos
	return encodeBuf, nil
}

func ParseGetPooledTransactions66(payload []byte, pos int, hashbuf []byte) (requestID uint64, hashes []byte, newPos int, err error) {
	pos, _, err = rlp.ParseList(payload, pos)
	if err != nil {
		return 0, hashes, 0, err
	}

	pos, requestID, err = rlp.ParseU64(payload, pos)
	if err != nil {
		return 0, hashes, 0, err
	}
	var hashesCount int
	hashesCount, pos, err = ParseHashesCount(payload, pos)
	if err != nil {
		return 0, hashes, 0, err
	}
	hashes = common.EnsureEnoughSize(hashbuf, length.Hash*hashesCount)

	for i := 0; i < hashesCount; i++ {
		pos, err = parseRLPHash(payload, pos, hashes[i*length.Hash:])
		if err != nil {
			return 0, hashes, 0, err
		}
	}
	return requestID, hashes, pos, nil
}

// == Pooled transactions ==

// TODO(eip-4844) wrappedWithBlobs = true?
func EncodePooledTransactions66(txnsRlp [][]byte, requestID uint64, encodeBuf []byte) []byte {
	pos := 0
	txnsRlpLen := 0
	for i := range txnsRlp {
		_, _, isLegacy, _ := rlp.Prefix(txnsRlp[i], 0)
		if isLegacy {
			txnsRlpLen += len(txnsRlp[i])
		} else {
			txnsRlpLen += rlp.StringLen(txnsRlp[i])
		}
	}
	dataLen := rlp.U64Len(requestID) + rlp.ListPrefixLen(txnsRlpLen) + txnsRlpLen

	encodeBuf = common.EnsureEnoughSize(encodeBuf, rlp.ListPrefixLen(dataLen)+dataLen)

	// Length Prefix for the entire structure
	pos += rlp.EncodeListPrefixToBuf(dataLen, encodeBuf[pos:])
	pos += rlp.EncodeU64ToBuf(requestID, encodeBuf[pos:])
	pos += rlp.EncodeListPrefixToBuf(txnsRlpLen, encodeBuf[pos:])
	for i := range txnsRlp {
		_, _, isLegacy, _ := rlp.Prefix(txnsRlp[i], 0)
		if isLegacy {
			copy(encodeBuf[pos:], txnsRlp[i])
			pos += len(txnsRlp[i])
		} else {
			pos += rlp.EncodeStringToBuf(txnsRlp[i], encodeBuf[pos:])
		}
	}
	_ = pos
	return encodeBuf
}

// TODO(eip-4844) wrappedWithBlobs = false?
func EncodeTransactions(txnsRlp [][]byte, encodeBuf []byte) []byte {
	pos := 0
	dataLen := 0
	for i := range txnsRlp {
		_, _, isLegacy, _ := rlp.Prefix(txnsRlp[i], 0)
		if isLegacy {
			dataLen += len(txnsRlp[i])
		} else {
			dataLen += rlp.StringLen(txnsRlp[i])
		}
	}

	encodeBuf = common.EnsureEnoughSize(encodeBuf, rlp.ListPrefixLen(dataLen)+dataLen)
	// Length Prefix for the entire structure
	pos += rlp.EncodeListPrefixToBuf(dataLen, encodeBuf[pos:])
	for i := range txnsRlp {
		_, _, isLegacy, _ := rlp.Prefix(txnsRlp[i], 0)
		if isLegacy {
			copy(encodeBuf[pos:], txnsRlp[i])
			pos += len(txnsRlp[i])
		} else {
			pos += rlp.EncodeStringToBuf(txnsRlp[i], encodeBuf[pos:])
		}
	}
	_ = pos
	return encodeBuf
}

// ParseTransactions reads the transaction list at pos in wire order. After any
// configured RLP check, it skips a SetCode transaction that exceeds the packet's
// remaining authorization budget and continues with the next transaction.
// Once a transaction reaches the decoder, its authorizations count against the
// budget even if the transaction is later rejected.
func ParseTransactions(payload []byte, pos int, ctx *TxnParseContext, txnSlots *TxnSlots, validateHash func([]byte) error) (newPos int, err error) {
	pos, _, err = rlp.ParseList(payload, pos)
	if err != nil {
		return 0, err
	}

	for p, count := pos, 0; p < len(payload); count++ {
		if count == maxTransactionsPerPacket {
			return 0, fmt.Errorf("%w: too many transactions (limit %d)", ErrParseTxn, maxTransactionsPerPacket)
		}
		var dataPos, dataLen int
		dataPos, dataLen, _, err = rlp.Prefix(payload, p)
		if err != nil {
			return 0, err
		}
		p = dataPos + dataLen
	}

	remainingAuthorizations := maxRemoteAuthorizations
	opts := txnParseOptions{
		hasEnvelope:             true,
		wrappedWithBlobs:        true,
		validateHash:            validateHash,
		remainingAuthorizations: &remainingAuthorizations,
	}
	accepted := 0
	for pos < len(payload) {
		txnSlots.Resize(uint(accepted + 1))
		txnSlots.Txns[accepted] = &TxnSlot{}
		pos, err = ctx.parseTransaction(payload, pos, txnSlots.Txns[accepted], txnSlots.Senders.At(accepted), opts)
		switch {
		case err == nil:
			accepted++
		case errors.Is(err, ErrRejected):
			txnSlots.Resize(uint(accepted))
		default:
			return 0, err
		}
	}
	return pos, nil
}

// pooledTransactions66RequestID reads a reply's request id without decoding its transactions.
func pooledTransactions66RequestID(payload []byte) (uint64, error) {
	p, _, err := rlp.ParseList(payload, 0)
	if err != nil {
		return 0, err
	}
	_, requestID, err := rlp.ParseU64(payload, p)
	return requestID, err
}

func ParsePooledTransactions66(payload []byte, pos int, ctx *TxnParseContext, txnSlots *TxnSlots, validateHash func([]byte) error) (requestID uint64, newPos int, err error) {
	p, _, err := rlp.ParseList(payload, pos)
	if err != nil {
		return requestID, 0, err
	}
	p, requestID, err = rlp.ParseU64(payload, p)
	if err != nil {
		return requestID, 0, err
	}
	newPos, err = ParseTransactions(payload, p, ctx, txnSlots, validateHash)
	return requestID, newPos, err
}
