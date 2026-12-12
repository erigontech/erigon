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

package migrations

import (
	"context"
	"encoding/binary"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/etl"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/rawdb"
)

// HasLegacyTxLookup reports whether kv.TxLookup has keys from before schema 7.3, which are only a transaction hash.
func HasLegacyTxLookup(db kv.RoDB) (bool, error) {
	var legacy bool
	err := db.View(context.Background(), func(tx kv.Tx) error {
		k, err := kv.FirstKey(tx, kv.TxLookup)
		legacy = len(k) == length.Hash
		return err
	})
	return legacy, err
}

func upgradeTxLookup(tx kv.RwTx, tmpDir string, logger log.Logger) error {
	rows := etl.NewCollector(kv.TxLookup, tmpDir, etl.NewSortableBuffer(etl.BufferOptimalSize), logger)
	defer rows.Close()
	if err := tx.ForEach(kv.TxLookup, nil, func(k, v []byte) error {
		if len(v) != 16 { // readers ignore it
			return nil
		}
		return rows.Collect(rawdb.TxLookupKey(binary.BigEndian.Uint64(v), common.BytesToHash(k)), v)
	}); err != nil {
		return err
	}
	if err := tx.ClearTable(kv.TxLookup); err != nil {
		return err
	}
	return rows.Load(tx, kv.TxLookup, etl.IdentityLoadFunc, etl.TransformArgs{})
}
