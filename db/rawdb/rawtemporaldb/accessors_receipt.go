package rawtemporaldb

import (
	"bytes"
	"encoding/binary"
	"fmt"

	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types"
)

var (
	CumulativeGasUsedInBlockKey     = []byte{0x0}
	CumulativeBlobGasUsedInBlockKey = []byte{0x1}
	LogIndexAfterTxKey              = []byte{0x2}
)

// CumulativeGasUsedAsOf reads the block's cumulative gas usage before txNum.
// Callers that need an exact total must check that receipt history covers txNum.
// A read below the retention floor can return a later total without an error.
func CumulativeGasUsedAsOf(tx kv.TemporalTx, txNum uint64) (uint64, error) {
	v, ok, err := tx.GetAsOf(kv.ReceiptDomain, CumulativeGasUsedInBlockKey, txNum)
	if err != nil || !ok {
		return 0, err
	}
	return uvarint(v), nil
}

/**
logIndexAfterTx- log index to be used by next transaction's first log.

rationale:

1. before this firstLogIdx was used -- but for scenario where execution begins from middle of a block,
   it was difficult to find the logIdx to use for the first executing tx. (ReceiptDomain doesn't have logs,
   so can't find prevTx.FirstLogIdx + len(logs)).

2. lastLogIndex (of current tx) was considered -- but it's tricky to handle the case where tx has no logs.
   i.e. should the next tx's first log be lastLogIdx+1 or lastLogIdx?
**/

func ReceiptAsOf(tx kv.TemporalTx, txNum uint64) (cumGasUsed uint64, cumBlobGasused uint64, logIndexAfterTx uint32, err error) {
	cumGasUsed, err = CumulativeGasUsedAsOf(tx, txNum)
	if err != nil {
		return
	}

	v, ok, err := tx.GetAsOf(kv.ReceiptDomain, CumulativeBlobGasUsedInBlockKey, txNum)
	if err != nil {
		return
	}
	if ok && v != nil {
		cumBlobGasused = uvarint(v)
	}

	v, ok, err = tx.GetAsOf(kv.ReceiptDomain, LogIndexAfterTxKey, txNum)
	if err != nil {
		return
	}
	if ok && v != nil {
		logIndexAfterTx = uint32(uvarint(v))
	}
	return
}

// ReceiptGasAsOf returns the cumulative gas and blob gas of the receipt of the
// txn before the one at txNum and txIndex in its block, and whether the receipt
// domain holds it, rather than an earlier block's record. A block's first txn
// that left the cumulative gas unchanged has no record: it counts as held only
// where the second's record is persisted, or in a block overlay batch holding
// the block before.
func ReceiptGasAsOf(tx kv.TemporalTx, txNum uint64, txIndex int) (cumGasUsed, cumBlobGasUsed uint64, ok bool, err error) {
	if txIndex < 1 || txNum == 0 {
		return 0, 0, false, nil
	}
	v, ok, err := tx.GetAsOf(kv.ReceiptDomain, CumulativeGasUsedInBlockKey, txNum)
	if err != nil || !ok || len(v) == 0 {
		return 0, 0, false, err
	}
	// Equal values are not written, and every txn after a block's first adds
	// gas, so the record of txNum-1 shows as a change of value unless it is the
	// block's first, left unchanged.
	var prev []byte
	if prev, _, err = tx.GetAsOf(kv.ReceiptDomain, CumulativeGasUsedInBlockKey, txNum-1); err != nil {
		return 0, 0, false, err
	}
	if bytes.Equal(prev, v) {
		if txIndex > 1 {
			return 0, 0, false, nil
		}
		// Then the second txn's record must be there, persisted or in a batch that
		// holds one before the first, so ran it: HistorySeek(txNum-1) finds a
		// persisted record from txNum-1 on, and from the in-memory batch a block
		// overlay reads first, any before txNum-1. A persisted domain resumed at
		// the second txn past the first's lost receipt passes too.
		var next []byte
		if next, _, err = tx.GetAsOf(kv.ReceiptDomain, CumulativeGasUsedInBlockKey, txNum+1); err != nil || bytes.Equal(v, next) {
			return 0, 0, false, err
		}
		if _, ok, err = tx.HistorySeek(kv.ReceiptDomain, CumulativeGasUsedInBlockKey, txNum-1); err != nil || !ok {
			return 0, 0, false, err
		}
	}
	// It is never zero after a block's first txn; a zero is the record of a
	// block's start or end, which the custom trace stage writes.
	if cumGasUsed = uvarint(v); cumGasUsed == 0 {
		return 0, 0, false, nil
	}
	if v, ok, err = tx.GetAsOf(kv.ReceiptDomain, CumulativeBlobGasUsedInBlockKey, txNum); err != nil || !ok || len(v) == 0 {
		return 0, 0, false, err
	}
	return cumGasUsed, uvarint(v), true, nil
}

// FirstLogIndex returns the block-wide index the first log of the txn at txNum
// takes. Which record holds it depends on the receipt domain version, so this is
// the one place that knows: before V1_1 the txn's own record holds it, from V1_1
// on it is the count the previous txn left, and the first txn of a block has no
// predecessor record to read.
func FirstLogIndex(tx kv.TemporalTx, txNum uint64, txIndex int) (uint32, error) {
	at := txNum
	if ReceiptStoresFirstLogIdx(tx) {
		at++
	} else if txIndex == 0 {
		return 0, nil
	}
	v, ok, err := tx.GetAsOf(kv.ReceiptDomain, LogIndexAfterTxKey, at)
	if err != nil {
		return 0, err
	}
	if !ok {
		return 0, fmt.Errorf("rawtemporaldb.FirstLogIndex: receipt domain has no record for txNum %d", txNum)
	}
	return uint32(uvarint(v)), nil
}

// ReceiptCacheKey is the single RCacheDomain key; the value is the encoded receipt.
var ReceiptCacheKey = []byte{0x0}

// ReceiptWriter is a reusable, single-goroutine encoder for the receipt domains.
// It hands its own scratch to DomainPut, which does not borrow it - see
// kv.TemporalPutDel.
type ReceiptWriter struct {
	buf          [binary.MaxVarintLen64]byte
	rlpEncodeBuf bytes.Buffer
}

// Append stores the receipt in RCacheDomain.
func (w *ReceiptWriter) Append(tx kv.TemporalPutDel, receipt *types.Receipt, txNum uint64) error {
	var toWrite []byte

	if receipt != nil {
		if len(receipt.Logs) > 0 && int(receipt.FirstLogIndexWithinBlock) != int(receipt.Logs[0].Index) {
			panic(fmt.Sprintf("assert: FirstLogIndexWithinBlock is wrong: %d %d, blockNum=%d", receipt.FirstLogIndexWithinBlock, receipt.Logs[0].Index, receipt.BlockNumber.Uint64()))
		}

		storageReceipt := (*types.ReceiptForStorage)(receipt)
		w.rlpEncodeBuf.Reset()
		if err := rlp.Encode(&w.rlpEncodeBuf, storageReceipt); err != nil {
			return fmt.Errorf("ReceiptWriter.Append: encode: %w", err)
		}
		toWrite = w.rlpEncodeBuf.Bytes()
		if dbg.AssertEnabled {
			storageReceipt2 := &types.ReceiptForStorage{}
			if err := rlp.DecodeBytes(toWrite, storageReceipt2); err != nil {
				panic(fmt.Sprintf("assert: receipt encode/decode round-trip: %v", err))
			}
			if storageReceipt.ContractAddress != storageReceipt2.ContractAddress {
				panic(fmt.Sprintf("assert: %x, %x\n", storageReceipt.ContractAddress, storageReceipt2.ContractAddress))
			}
			if storageReceipt.FirstLogIndexWithinBlock != storageReceipt2.FirstLogIndexWithinBlock {
				panic(fmt.Sprintf("assert: %x, %x\n", storageReceipt.FirstLogIndexWithinBlock, storageReceipt2.FirstLogIndexWithinBlock))
			}
			if storageReceipt.TransactionIndex != storageReceipt2.TransactionIndex {
				panic(fmt.Sprintf("assert: TransactionIndex mismatch: %d, %d\n", storageReceipt.TransactionIndex, storageReceipt2.TransactionIndex))
			}
		}
	} else {
		toWrite = []byte{}
	}

	if err := tx.DomainPut(kv.RCacheDomain, ReceiptCacheKey, toWrite, txNum, nil); err != nil {
		return fmt.Errorf("ReceiptWriter.Append: %w", err)
	}
	return nil
}

func (w *ReceiptWriter) AppendMetadata(tx kv.TemporalPutDel, logIndexAfterTx uint32, cumGasUsedInBlock, cumBlobGasUsed uint64, txNum uint64) error {
	i := binary.PutUvarint(w.buf[:], cumGasUsedInBlock)
	if err := tx.DomainPut(kv.ReceiptDomain, CumulativeGasUsedInBlockKey, w.buf[:i], txNum, nil); err != nil {
		return err
	}
	i = binary.PutUvarint(w.buf[:], cumBlobGasUsed)
	if err := tx.DomainPut(kv.ReceiptDomain, CumulativeBlobGasUsedInBlockKey, w.buf[:i], txNum, nil); err != nil {
		return err
	}
	i = binary.PutUvarint(w.buf[:], uint64(logIndexAfterTx))
	if err := tx.DomainPut(kv.ReceiptDomain, LogIndexAfterTxKey, w.buf[:i], txNum, nil); err != nil {
		return err
	}
	return nil
}

func AppendReceiptMetadata(tx kv.TemporalPutDel, logIndexAfterTx uint32, cumGasUsedInBlock, cumBlobGasUsed uint64, txNum uint64) error {
	var w ReceiptWriter
	return w.AppendMetadata(tx, logIndexAfterTx, cumGasUsedInBlock, cumBlobGasUsed, txNum)
}

func uvarint(in []byte) (res uint64) {
	res, _ = binary.Uvarint(in)
	return res
}

func ReceiptStoresFirstLogIdx(tx kv.TemporalTx) bool {
	// this stored firstLogIdx;
	// latter versions (v2_0 onwards) stores lastLogIdx
	// this check allows to put some ifchecks to handle
	// both cases and maintain backward compatibility of
	// snapshots.
	return tx.Debug().CurrentDomainVersion(kv.ReceiptDomain).Less(version.V1_1)
}
