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
	"github.com/erigontech/erigon/db/rawdb"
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
		panic(err)
	}

	firstBlockInDB := br.FrozenBlocks() + 1
	lastBlockNum, err := stages.GetStageProgress(tx, stages.Headers)
	if err != nil {
		panic(err)
	}

	for i := firstBlockInDB; i <= lastBlockNum; i++ {
		select {
		case <-ctx.Done():
			return errors.Join(ctx.Err(), probs.verdict(string(HeaderNoGaps)))
		case <-logEvery.C:
			log.Info("[integrity] HeaderNoGaps", "progress", fmt.Sprintf("%s/%s", common.PrettyExact(i), common.PrettyExact(lastBlockNum)))
		default:
		}

		hash, ok, err := br.CanonicalHash(ctx, tx, i)
		if err != nil {
			panic(err)
		}
		if !ok || hash == (common.Hash{}) {
			if err := probs.report(failFast, fmt.Errorf("canonical marker not found: %d", i)); err != nil {
				return err
			}
			// Without a hash there is nothing to read the header and body with, and reading them
			// anyway ends the run on the first gap it was asked to carry on past.
			continue
		}
		header := rawdb.ReadHeader(tx, hash, i)
		if header == nil {
			if err := probs.report(failFast, fmt.Errorf("header not found: %d", i)); err != nil {
				return err
			}
			continue
		}
		problem, err := checkBodyTxns(tx, header, hash, i)
		if err != nil {
			return errors.Join(err, probs.verdict(string(HeaderNoGaps)))
		}
		if problem != nil {
			if err := probs.report(failFast, problem); err != nil {
				return err
			}
		}
	}
	return probs.verdict(string(HeaderNoGaps))
}

func checkBodyTxns(tx kv.Tx, header *types.Header, hash common.Hash, blockNum uint64) (problem, err error) {
	key := dbutils.BlockBodyKey(blockNum, hash)
	body, err := rawdb.ReadBodyForStorageByKey(tx, key)
	if err != nil {
		return fmt.Errorf("body not readable: %d: %w", blockNum, err), nil
	}
	if body == nil {
		return fmt.Errorf("body not found: %d", blockNum), nil
	}
	if body.TxCount < 2 {
		return fmt.Errorf("body txn count %d is below the 2 system txns: %d", body.TxCount, blockNum), nil
	}
	count := body.TxCount - 2
	var txns types.Transactions
	next := body.BaseTxnID.First()
	err = tx.ForAmount(kv.EthTx, hexutil.EncodeTs(next), count, func(k, v []byte) error {
		if id := binary.BigEndian.Uint64(k); id != next {
			problem = fmt.Errorf("txn %d not found, next stored txn is %d: %d", next, id, blockNum)
			return problem
		}
		txn, err := types.DecodeTransaction(v)
		if err != nil {
			problem = fmt.Errorf("txn %d not decodable: %d: %w", next, blockNum, err)
			return problem
		}
		txns = append(txns, txn)
		next++
		return nil
	})
	if problem != nil {
		return problem, nil
	}
	if err != nil {
		return nil, err
	}
	if len(txns) != int(count) {
		return fmt.Errorf("txn %d not found: %d", next, blockNum), nil
	}
	if types.DeriveSha(txns) != header.TxHash {
		return fmt.Errorf("body txns do not match header TxHash: %d", blockNum), nil
	}
	senders, err := tx.GetOne(kv.Senders, key)
	if err != nil {
		return nil, fmt.Errorf("read senders %d: %w", blockNum, err)
	}
	if len(senders) != 0 && len(senders) != len(txns)*length.Addr {
		return fmt.Errorf("senders do not match body txns: %d (%d sender bytes, %d txns)", blockNum, len(senders), len(txns)), nil
	}
	return nil, nil
}
