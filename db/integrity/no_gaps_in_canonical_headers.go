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
		if err := checkBlock(tx, hash, i); err != nil {
			if err := probs.report(failFast, fmt.Errorf("block %d: %w", i, err)); err != nil {
				return err
			}
		}
	}
	return probs.verdict(string(HeaderNoGaps))
}

func checkBlock(tx kv.Tx, hash common.Hash, blockNum uint64) error {
	header := rawdb.ReadHeader(tx, hash, blockNum)
	if header == nil {
		return errors.New("header not found")
	}
	key := dbutils.BlockBodyKey(blockNum, hash)
	body, err := rawdb.ReadBodyForStorageByKey(tx, key)
	if err != nil {
		return err
	}
	if body == nil {
		return errors.New("body not found")
	}
	if body.TxCount < 2 {
		return fmt.Errorf("body txn count %d is below the 2 system txns", body.TxCount)
	}

	for _, id := range []uint64{body.BaseTxnID.U64(), body.BaseTxnID.LastSystemTx(body.TxCount)} {
		v, err := tx.GetOne(kv.EthTx, hexutil.EncodeTs(id))
		if err != nil {
			return err
		}
		if v != nil {
			return fmt.Errorf("txn %d is in a system txn slot", id)
		}
	}
	var txns types.BinaryTransactions
	for i := range int(body.TxCount - 2) {
		id := body.BaseTxnID.At(i)
		v, err := tx.GetOne(kv.EthTx, hexutil.EncodeTs(id))
		if err != nil {
			return err
		}
		if v == nil {
			return fmt.Errorf("txn %d not found", id)
		}
		txn, err := types.BinaryFromStoredTxn(v)
		if err != nil {
			return fmt.Errorf("txn %d: %w", id, err)
		}
		txns = append(txns, txn)
	}
	if types.DeriveSha(txns) != header.TxHash {
		return errors.New("body txns do not match header TxHash")
	}

	senders, err := tx.GetOne(kv.Senders, key)
	if err != nil {
		return err
	}
	if len(senders) != 0 && len(senders) != len(txns)*length.Addr {
		return fmt.Errorf("%d sender bytes for %d txns", len(senders), len(txns))
	}
	return nil
}
