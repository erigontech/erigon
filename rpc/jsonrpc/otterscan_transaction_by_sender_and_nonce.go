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

package jsonrpc

import (
	"context"
	"fmt"
	"sort"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func (api *OtterscanAPIImpl) GetTransactionBySenderAndNonce(ctx context.Context, addr common.Address, nonce uint64) (*common.Hash, error) {
	tx, err := api.db.BeginTemporalRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	txn, _, _, err := api.txnBySenderAndNonce(ctx, tx, addr, nonce)
	if err != nil || txn == nil {
		return nil, err
	}
	txHash := txn.Hash()
	return &txHash, nil
}

// txnBySenderAndNonce returns the mined transaction that addr sent with nonce, and its block and index; txn is nil
// when there is none, which includes a nonce consumed by an EIP-7702 authorization or by a contract creation.
func (api *BaseAPI) txnBySenderAndNonce(ctx context.Context, tx kv.TemporalTx, addr common.Address, nonce uint64) (types.Transaction, uint64, int, error) {
	var acc accounts.Account
	// The history scan below only stops at a later nonce, so a nonce not used yet ends here instead.
	latest, _, err := tx.GetLatest(kv.AccountsDomain, addr[:], kv.GetLatestOptions{})
	if err != nil {
		return nil, 0, 0, err
	}
	if len(latest) == 0 {
		return nil, 0, 0, nil
	}
	if err := accounts.DeserialiseV3(&acc, latest); err != nil {
		return nil, 0, 0, err
	}
	if acc.Nonce <= nonce {
		return nil, 0, 0, nil
	}
	// The account history kept starts here: a nonce the account had already used by then can't be looked up.
	start, err := tx.Debug().HistoryStartFrom(kv.AccountsDomain)
	if err != nil {
		return nil, 0, 0, err
	}
	if start > 0 {
		v, _, err := tx.GetAsOf(kv.AccountsDomain, addr[:], start)
		if err != nil {
			return nil, 0, 0, err
		}
		if len(v) > 0 {
			if err := accounts.DeserialiseV3(&acc, v); err != nil {
				return nil, 0, 0, err
			}
			if acc.Nonce > nonce {
				return nil, 0, 0, fmt.Errorf("%w: account history starts at txNum %d", state.ErrPruned, start)
			}
		}
	}
	it, err := tx.IndexRange(kv.AccountsHistoryIdx, addr[:], -1, -1, order.Asc, kv.Unlim)
	if err != nil {
		return nil, 0, 0, err
	}
	defer it.Close()

	var prevTxnID, nextTxnID uint64
	for i := 0; it.HasNext(); i++ {
		txnID, err := it.Next()
		if err != nil {
			return nil, 0, 0, err
		}

		if i%4096 != 0 { // probe history periodically, not on every change
			nextTxnID = txnID
			continue
		}

		v, ok, err := tx.HistorySeek(kv.AccountsDomain, addr[:], txnID)
		if err != nil {
			log.Error("Unexpected error, couldn't find changeset", "txNum", i, "addr", addr)
			return nil, 0, 0, err
		}
		if !ok {
			err = fmt.Errorf("couldn't find history txnID=%v addr=%v", txnID, addr)
			log.Error("[rpc] Unexpected error", "err", err)
			return nil, 0, 0, err
		}

		if len(v) == 0 { // creation, but maybe not our Incarnation
			prevTxnID = txnID
			continue
		}

		if err := accounts.DeserialiseV3(&acc, v); err != nil {
			return nil, 0, 0, err
		}
		// Desired nonce was found in this chunk
		if acc.Nonce > nonce {
			break
		}
		prevTxnID = txnID
	}

	var nonceTxnID uint64
	var searchErr error

	if nextTxnID == 0 {
		nextTxnID = prevTxnID + 1
	}
	// Binary search in [prevTxnID, nextTxnID + 1] range; get first block where desired nonce appears
	// can be replaced by full-scan over ttx.HistoryRange([prevTxnID, nextTxnID + 1])?
	idx := sort.Search(int(nextTxnID-prevTxnID+1), func(i int) bool {
		txnID := uint64(i) + prevTxnID
		v, ok, err := tx.HistorySeek(kv.AccountsDomain, addr[:], txnID)
		if err != nil {
			log.Error("[rpc] Unexpected error, couldn't find changeset", "txNum", i, "addr", addr)
			searchErr = err
			return false
		}
		if !ok {
			return false
		}
		if len(v) == 0 {
			nonceTxnID = max(nonceTxnID, txnID)
			return false
		}

		if err := accounts.DeserialiseV3(&acc, v); err != nil {
			searchErr = err
			return false
		}

		// Since the state contains the nonce BEFORE the block changes, we look for
		// the block when the nonce changed to be > the desired once, which means the
		// previous history block contains the actual change; it may contain multiple
		// nonce changes.
		if acc.Nonce <= nonce {
			nonceTxnID = max(nonceTxnID, txnID)
			return false
		}
		return true
	})

	if searchErr != nil {
		return nil, 0, 0, searchErr
	}
	if nonceTxnID == 0 {
		return nil, 0, 0, nil
	}
	bn, ok, err := api._txNumReader.FindBlockNum(ctx, tx, nonceTxnID)
	if err != nil {
		return nil, 0, 0, err
	}
	if !ok {
		return nil, 0, 0, fmt.Errorf("block not found by txnID=%d", nonceTxnID)
	}
	minTxNum, err := api._txNumReader.Min(ctx, tx, bn)
	if err != nil {
		return nil, 0, 0, err
	}
	txIndex := int(nonceTxnID) - int(minTxNum) - 1 /* system-tx */
	if txIndex == -1 {
		txIndex = (idx + int(prevTxnID)) - int(minTxNum) - 1
	}
	if err := api.checkPruneBlocks(ctx, tx, bn); err != nil {
		return nil, 0, 0, err
	}
	txn, ok, err := api._txnReader.TxnByIdxInBlock(ctx, tx, bn, txIndex)
	if err != nil {
		return nil, 0, 0, err
	}
	if !ok {
		log.Warn("[rpc] txn is nil", "blockNum", bn, "txIndex", txIndex)
		return nil, 0, 0, nil
	}
	if txn.GetNonce() != nonce {
		return nil, 0, 0, nil
	}
	header, err := api._blockReader.HeaderByNumber(ctx, tx, bn)
	if err != nil {
		return nil, 0, 0, err
	}
	if header == nil {
		return nil, 0, 0, fmt.Errorf("header not found for block %d", bn)
	}
	chainConfig, err := api.chainConfig(ctx, tx)
	if err != nil {
		return nil, 0, 0, err
	}
	sender, err := txn.Sender(*types.MakeSigner(chainConfig, bn, header.Time))
	if err != nil {
		return nil, 0, 0, err
	}
	if sender.Value() != addr {
		return nil, 0, 0, nil
	}
	return txn, bn, txIndex, nil
}
