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

package integrity

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/types"
)

func NoGapsInCanonicalHeaders(ctx context.Context, db kv.RoDB, br dbservices.FullBlockReader, failFast bool) error {
	var probs problems
	tx, err := db.BeginRo(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	logEvery := time.NewTicker(10 * time.Second)
	defer logEvery.Stop()

	if err := br.Integrity(ctx, tx); err != nil {
		return err
	}

	firstBlockInDB := br.FrozenBlocks() + 1
	lastBlockNum, err := stages.GetStageProgress(tx, stages.Headers)
	if err != nil {
		return fmt.Errorf("read Headers stage progress: %w", err)
	}

	for i := firstBlockInDB; i < lastBlockNum; i++ {
		select {
		case <-ctx.Done():
			return errors.Join(ctx.Err(), probs.verdict(string(HeaderNoGaps)))
		case <-logEvery.C:
			log.Info("[integrity] HeaderNoGaps", "progress", fmt.Sprintf("%s/%s", common.PrettyExact(i), common.PrettyExact(lastBlockNum)))
		default:
		}

		hash, ok, err := br.CanonicalHash(ctx, tx, i)
		if err != nil {
			return errors.Join(err, probs.verdict(string(HeaderNoGaps)))
		}
		if !ok || hash == (common.Hash{}) {
			if err := probs.report(failFast, fmt.Errorf("canonical marker not found: %d", i)); err != nil {
				return err
			}
			// Without a hash there is nothing to read the header and body with; reading them anyway
			// reports the same gap again.
			continue
		}
		report := func(problem error) error { return probs.report(failFast, problem) }
		if err := checkBlock(tx, hash, i, report); err != nil {
			return errors.Join(err, probs.verdict(string(HeaderNoGaps)))
		}
	}
	return probs.verdict(string(HeaderNoGaps))
}

func checkBlock(tx kv.Tx, hash common.Hash, blockNum uint64, report func(problem error) error) error {
	header, err := readHeader(tx, hash, blockNum, report)
	if err != nil {
		return err
	}

	key := dbutils.BlockBodyKey(blockNum, hash)
	bodyRLP, err := tx.GetOne(kv.BlockBody, key)
	if err != nil {
		return fmt.Errorf("read body %d: %w", blockNum, err)
	}
	if len(bodyRLP) == 0 {
		return report(fmt.Errorf("body not found: %d", blockNum))
	}
	var body types.BodyForStorage
	if err := rlp.DecodeBytes(bodyRLP, &body); err != nil {
		if err := report(fmt.Errorf("body not decodable: %d: %w", blockNum, err)); err != nil {
			return err
		}
		var txnFields types.BodyOnlyTxn
		if txnFields.DecodeRLPBytes(bodyRLP) != nil {
			return nil
		}
		body.BaseTxnID, body.TxCount = txnFields.BaseTxnID, txnFields.TxCount
	}
	if body.TxCount < 2 {
		return report(fmt.Errorf("body txn count %d is below the 2 system txns: %d", body.TxCount, blockNum))
	}
	count := body.TxCount - 2

	if err := checkBodyTxns(tx, header, body.BaseTxnID, count, blockNum, report); err != nil {
		return err
	}

	senders, err := tx.GetOne(kv.Senders, key)
	if err != nil {
		return fmt.Errorf("read senders %d: %w", blockNum, err)
	}
	if len(senders) != 0 && len(senders) != int(count)*length.Addr {
		return report(fmt.Errorf("senders do not match body txns: %d (%d sender bytes, %d txns)", blockNum, len(senders), count))
	}
	return nil
}

func readHeader(tx kv.Tx, hash common.Hash, blockNum uint64, report func(problem error) error) (*types.Header, error) {
	headerRLP, err := tx.GetOne(kv.Headers, dbutils.HeaderKey(blockNum, hash))
	if err != nil {
		return nil, fmt.Errorf("read header %d: %w", blockNum, err)
	}
	if len(headerRLP) == 0 {
		return nil, report(fmt.Errorf("header not found: %d", blockNum))
	}
	var header types.Header
	if err := rlp.DecodeBytes(headerRLP, &header); err != nil {
		return nil, report(fmt.Errorf("header not decodable: %d: %w", blockNum, err))
	}
	return &header, nil
}

func checkBodyTxns(tx kv.Tx, header *types.Header, base types.BaseTxnID, count uint32, blockNum uint64, report func(problem error) error) error {
	first := base.First()
	end := first + uint64(count)
	txns, next, err := walkBodyTxns(tx, first, end, blockNum, header != nil, report)
	if err != nil {
		return err
	}
	if next != end {
		if err := report(fmt.Errorf("txns %d..%d not found: %d", next, end-1, blockNum)); err != nil {
			return err
		}
	}
	if header != nil && len(txns) == int(count) && types.DeriveSha(txns) != header.TxHash {
		return report(fmt.Errorf("body txns do not match header TxHash: %d", blockNum))
	}
	return nil
}

func walkBodyTxns(tx kv.Tx, first, end, blockNum uint64, keep bool, report func(problem error) error) (txns types.Transactions, next uint64, err error) {
	if end <= first {
		return nil, first, nil
	}
	problem := func(p error) error {
		keep, txns = false, nil
		return report(p)
	}
	rows, err := tx.Range(kv.EthTx, hexutil.EncodeTs(first), hexutil.EncodeTs(end), order.Asc, kv.Unlim)
	if err != nil {
		return nil, first, fmt.Errorf("read txns %d: %w", blockNum, err)
	}
	defer rows.Close()
	next = first
	for rows.HasNext() {
		k, v, err := rows.Next()
		if err != nil {
			return nil, next, fmt.Errorf("read txns %d: %w", blockNum, err)
		}
		if len(k) != length.BlockNum {
			if err := problem(fmt.Errorf("txn key %x is not %d bytes: %d", k, length.BlockNum, blockNum)); err != nil {
				return nil, next, err
			}
			continue
		}
		id := binary.BigEndian.Uint64(k)
		if id != next {
			if err := problem(fmt.Errorf("txns %d..%d not found: %d", next, id-1, blockNum)); err != nil {
				return nil, next, err
			}
		}
		next = id + 1
		txn, err := types.DecodeTransaction(v)
		if err != nil {
			if err := problem(fmt.Errorf("txn %d not decodable: %d: %w", id, blockNum, err)); err != nil {
				return nil, next, err
			}
			continue
		}
		if keep {
			txns = append(txns, txn)
		}
	}
	return txns, next, nil
}
