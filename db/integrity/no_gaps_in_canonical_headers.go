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
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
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
			err = fmt.Errorf("header not found: %d", i)
			panic(err)
		}
		body, err := rawdb.ReadBodyWithTransactions(tx, hash, i)
		if err != nil {
			if err := probs.report(failFast, fmt.Errorf("body txns not readable: %d: %w", i, err)); err != nil {
				return err
			}
			continue
		}
		if body == nil {
			if err := probs.report(failFast, fmt.Errorf("body not found: %d", i)); err != nil {
				return err
			}
			continue
		}
		if types.DeriveSha(types.Transactions(body.Transactions)) != header.TxHash {
			if err := probs.report(failFast, fmt.Errorf("body txns do not match header TxHash: %d", i)); err != nil {
				return err
			}
		}
		senders, err := rawdb.ReadSenders(tx, hash, i)
		if err != nil {
			return fmt.Errorf("read senders %d: %w", i, err)
		}
		if len(senders) > 0 && len(senders) != len(body.Transactions) {
			if err := probs.report(failFast, fmt.Errorf("senders do not match body txns: %d (%d senders, %d txns)", i, len(senders), len(body.Transactions))); err != nil {
				return err
			}
		}
	}
	return probs.verdict(string(HeaderNoGaps))
}
