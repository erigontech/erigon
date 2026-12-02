package integrity

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/rawdb/rawtemporaldb"
)

// CheckReceiptsNoDups performs integrity checks on receipts to ensure no duplicates exist.
// This function uses parallel processing for improved performance.
func CheckReceiptsNoDups(ctx context.Context, sc SamplerCfg, db kv.TemporalRoDB, blockReader dbservices.FullBlockReader, failFast bool) (err error) {
	defer func() {
		log.Info("[integrity] ReceiptsNoDups: done", "err", err)
	}()

	txNumsReader := blockReader.TxnumReader()

	if err := ValidateDomainProgress(ctx, db, kv.ReceiptDomain, txNumsReader); err != nil {
		return err
	}

	tx, err := db.BeginTemporalRo(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	receiptProgress := tx.Debug().DomainProgress(kv.ReceiptDomain)
	fromBlock := uint64(1)
	toBlock, ok, err := txNumsReader.FindBlockNum(ctx, tx, receiptProgress)
	if err != nil {
		return fmt.Errorf("findBlockNum(%d) fails: %w", receiptProgress, err)
	}
	if !ok {
		return fmt.Errorf("findBlockNum(%d) not found", receiptProgress)
	}

	log.Info("[integrity] ReceiptsNoDups starting", "fromBlock", fromBlock, "toBlock", toBlock)
	return parallelChunkCheck(ctx, sc.NewSampler(), fromBlock, toBlock, db, blockReader, failFast, string(ReceiptsNoDups), receiptsNoDupsRange)
}

func checkCumGas(ctx context.Context, fromBlock, toBlock uint64, tx kv.TemporalTx, blockReader dbservices.FullBlockReader, failFast bool, probs *problems) (err error) {
	txNumsReader := blockReader.TxnumReader()
	fromTxNum, err := txNumsReader.Min(ctx, tx, fromBlock)
	if err != nil {
		return err
	}

	toTxNum, err := txNumsReader.Max(ctx, tx, toBlock)
	if err != nil {
		return err
	}

	prevCumGasUsed := -1
	blockNum := fromBlock
	var _min, _max uint64
	_min = fromTxNum
	_max, _ = txNumsReader.Max(ctx, tx, fromBlock)

	cumGasIt, err := tx.Debug().TraceKey(kv.ReceiptDomain, rawtemporaldb.CumulativeGasUsedInBlockKey, fromTxNum, toTxNum)
	if err != nil {
		return err
	}
	defer cumGasIt.Close()

	for cumGasIt.HasNext() {
		txNum, v, err := cumGasIt.Next()
		if err != nil {
			return err
		}
		cumGasUsed := uvarint(v)
		blockChanged := false

		for txNum >= _max {
			blockNum++
			_min = _max + 1
			_max, _ = txNumsReader.Max(ctx, tx, blockNum)
			blockChanged = true
		}
		//fmt.Println("txNum:", txNum, "cumGasUsed:", cumGasUsed)
		if blockChanged {
			prevCumGasUsed = 0
		}

		strongMonotonicCumGasUsed := int(cumGasUsed) > prevCumGasUsed
		if !strongMonotonicCumGasUsed && !blockChanged { // system tx can be skipped
			if err := probs.report(failFast, fmt.Errorf("%w: CheckReceiptsNoDups: non-monotonic cumGasUsed at txnum: %d, block: %d(%d-%d), cumGasUsed=%d, prevCumGasUsed=%d", ErrIntegrity, txNum, blockNum, _min, _max, cumGasUsed, prevCumGasUsed)); err != nil {
				return err
			}
		}

		if !blockChanged {
			prevCumGasUsed = int(cumGasUsed)
		}

		if txNum%1000 == 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			default:
			}
		}
	}
	return nil
}

func checkLogIdx(ctx context.Context, fromBlock, toBlock uint64, tx kv.TemporalTx, blockReader dbservices.FullBlockReader, failFast bool, probs *problems) (err error) {
	txNumsReader := blockReader.TxnumReader()
	fromTxNum, err := txNumsReader.Min(ctx, tx, fromBlock)
	if err != nil {
		return err
	}

	toTxNum, err := txNumsReader.Max(ctx, tx, toBlock)
	if err != nil {
		return err
	}

	prevLogIdxAfterTx := uint32(0)
	blockNum := fromBlock
	var _min, _max uint64
	_min = fromTxNum
	_max, _ = txNumsReader.Max(ctx, tx, fromBlock)

	logIdxAfterTxIt, err := tx.Debug().TraceKey(kv.ReceiptDomain, rawtemporaldb.LogIndexAfterTxKey, fromTxNum, toTxNum)
	if err != nil {
		return err
	}
	defer logIdxAfterTxIt.Close()
	for logIdxAfterTxIt.HasNext() {
		txNum, v, err := logIdxAfterTxIt.Next()
		if err != nil {
			return err
		}
		logIdxAfterTx := uint32(uvarint(v))
		blockChanged := false

		for txNum >= _max {
			blockNum++
			_min, _ = txNumsReader.Min(ctx, tx, blockNum)
			_max, _ = txNumsReader.Max(ctx, tx, blockNum)
			blockChanged = true
		}

		if blockChanged {
			prevLogIdxAfterTx = 0
		}

		monotonicLogIdx := logIdxAfterTx >= prevLogIdxAfterTx
		if !monotonicLogIdx && !blockChanged {
			if err := probs.report(failFast, fmt.Errorf("%w: CheckReceiptsNoDups: non-monotonic logIndex at txnum: %d, block: %d(%d-%d), logIdxAfterTx=%d, prevLogIdxAfterTx=%d", ErrIntegrity, txNum, blockNum, _min, _max, logIdxAfterTx, prevLogIdxAfterTx)); err != nil {
				return err
			}
		}

		if !blockChanged {
			prevLogIdxAfterTx = logIdxAfterTx
		}

		if txNum%1000 == 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			default:
			}
		}
	}
	return nil
}

// ReceiptsNoDupsRange checks complete blocks in [fromBlock, toBlock).
func ReceiptsNoDupsRange(ctx context.Context, fromBlock, toBlock uint64, db kv.TemporalRoDB, blockReader dbservices.FullBlockReader, failFast bool) error {
	if toBlock <= fromBlock {
		return nil
	}
	return db.ViewTemporal(ctx, func(tx kv.TemporalTx) error {
		return ReceiptsNoDupsRangeTx(ctx, fromBlock, toBlock, tx, blockReader, failFast)
	})
}

// ReceiptsNoDupsRangeTx also accepts a write transaction containing freshly flushed receipts.
func ReceiptsNoDupsRangeTx(ctx context.Context, fromBlock, toBlock uint64, tx kv.TemporalTx, blockReader dbservices.FullBlockReader, failFast bool) error {
	if toBlock <= fromBlock {
		return nil
	}
	var probs problems
	err := checkReceiptRange(ctx, fromBlock, toBlock-1, tx, blockReader, failFast, &probs)
	return errors.Join(err, probs.verdict(string(ReceiptsNoDups)))
}

func receiptsNoDupsRange(ctx context.Context, fromBlock, toBlock uint64, db kv.TemporalRoDB, blockReader dbservices.FullBlockReader, failFast bool, probs *problems) error {
	return db.ViewTemporal(ctx, func(tx kv.TemporalTx) error {
		return checkReceiptRange(ctx, fromBlock, toBlock, tx, blockReader, failFast, probs)
	})
}

func checkReceiptRange(ctx context.Context, fromBlock, toBlock uint64, tx kv.TemporalTx, blockReader dbservices.FullBlockReader, failFast bool, probs *problems) error {
	if err := checkCumGas(ctx, fromBlock, toBlock, tx, blockReader, failFast, probs); err != nil {
		return err
	}
	return checkLogIdx(ctx, fromBlock, toBlock, tx, blockReader, failFast, probs)
}

func ValidateDomainProgress(ctx context.Context, db kv.TemporalRoDB, domain kv.Domain, txNumsReader rawdbv3.TxNumsReader) (err error) {
	tx, err := db.BeginTemporalRo(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	receiptProgress := tx.Debug().DomainProgress(domain)
	accProgress := tx.Debug().DomainProgress(kv.AccountsDomain)
	if accProgress > receiptProgress {
		e1, _, _ := txNumsReader.FindBlockNum(ctx, tx, receiptProgress)
		e2, _, _ := txNumsReader.FindBlockNum(ctx, tx, accProgress)

		// accProgress can be greater than domainProgress in some scenarios..
		// e.g. account vs receipt
		// like systemTx can update accounts, but no receipt is added for those tx.
		// Similarly a series of empty blocks towards the end can cause big gaps...
		// The message is kept because it might also happen due to problematic cases
		// like StageCustomTrace execution not having gone through to the end leading to missing data in receipt/rcache.
		msg := fmt.Sprintf("[integrity] %s=%d (%d) is behind AccountDomain=%d(%d); this might be okay, please check", domain.String(), receiptProgress, e1, accProgress, e2)
		log.Warn(msg)
		return nil
	}
	// else if accProgress < receiptProgress {
	// 	// something very wrong
	// 	e1, _, _ := txNumsReader.FindBlockNum(tx, receiptProgress)
	// 	e2, _, _ := txNumsReader.FindBlockNum(tx, accProgress)

	// 	err := fmt.Errorf("[integrity] %s=%d (%d) is ahead of AccountDomain=%d(%d)", domain.String(), receiptProgress, e1, accProgress, e2)
	// 	log.Error(err.Error())
	// 	return err

	// }
	return nil
}

func uvarint(in []byte) (res uint64) {
	res, _ = binary.Uvarint(in)
	return res
}
