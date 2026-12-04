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
	"bytes"
	"context"
	"encoding/binary"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/rawdb"
)

var txLookupByBlock = Migration{
	Name: "tx_lookup_by_block",
	Up: func(db kv.RwDB, _ datadir.Dirs, _ []byte, BeforeCommit Callback, _ log.Logger) error {
		return db.Update(context.Background(), func(tx kv.RwTx) error {
			if err := upgradeTxLookup(tx); err != nil {
				return err
			}
			return BeforeCommit(tx, nil, true)
		})
	},
}

// upgradeTxLookup replaces keys from before schema 7.3, which are only a transaction hash.
func upgradeTxLookup(tx kv.RwTx) error {
	c, err := tx.RwCursor(kv.TxLookup)
	if err != nil {
		return err
	}
	defer c.Close()
	k, v, err := c.First()
	if err != nil || len(k) != length.Hash { // the first key is an old one if there are any
		return err
	}
	for ; k != nil; k, v, err = c.Next() {
		if err != nil {
			return err
		}
		if len(k) != length.Hash {
			continue
		}
		hash, row := common.BytesToHash(k), bytes.Clone(v) // k and v are not valid after a write
		if err := c.DeleteCurrent(); err != nil {
			return err
		}
		if len(row) != 16 { // readers ignore it
			continue
		}
		if err := tx.Put(kv.TxLookup, rawdb.TxLookupKey(binary.BigEndian.Uint64(row), hash), row); err != nil {
			return err
		}
	}
	return err
}
