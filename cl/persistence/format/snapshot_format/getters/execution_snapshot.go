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

package getters

import (
	"context"
	"fmt"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/format/snapshot_format"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/types"
)

type ExecutionSnapshotReader struct {
	ctx context.Context

	blockReader dbservices.FullBlockReader
	beaconCfg   *clparams.BeaconChainConfig

	db kv.RoDB
}

func NewExecutionSnapshotReader(ctx context.Context, blockReader dbservices.FullBlockReader, db kv.RoDB) *ExecutionSnapshotReader {
	return &ExecutionSnapshotReader{ctx: ctx, blockReader: blockReader, db: db}
}

func (r *ExecutionSnapshotReader) SetBeaconChainConfig(beaconCfg *clparams.BeaconChainConfig) {
	r.beaconCfg = beaconCfg
}

func (r *ExecutionSnapshotReader) TransactionsAndWithdrawals(number uint64, hash common.Hash) (*solid.TransactionsSSZ, *solid.ListSSZ[*cltypes.Withdrawal], error) {
	tx, err := r.db.BeginRo(r.ctx)
	if err != nil {
		return nil, nil, err
	}
	defer tx.Rollback()
	body, err := r.blockReader.BodyWithTransactions(r.ctx, tx, hash, number)
	if err != nil {
		return nil, nil, err
	}
	if body == nil {
		return nil, nil, fmt.Errorf("%w for block %d (%x)", snapshot_format.ErrExecutionBodyNotFound, number, hash)
	}
	txs, err := types.MarshalTransactionsBinary(body.Transactions)
	if err != nil {
		return nil, nil, err
	}
	return solid.NewTransactionsSSZFromTransactions(txs), withdrawalsSSZ(body.Withdrawals, r.beaconCfg), nil
}

func (r *ExecutionSnapshotReader) CacheBody(blockNumber uint64, blockHash common.Hash, transactions [][]byte, withdrawals []*types.Withdrawal) {
	// No-op: local snapshot reader doesn't need caching — EL data is always available.
}
