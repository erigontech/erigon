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
	"errors"
	"fmt"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/etl"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/state/statecfg"
)

// upgradeDomainVals moves the step of domain values to the front of the key and
// drops the DupSort flag, which tells that a chaindata still needs this upgrade.
func upgradeDomainVals(tx kv.RwTx, tmpDir string, logger log.Logger) error {
	for d := range kv.DomainLen {
		cfg := statecfg.Schema.GetDomainCfg(d)
		logger.Info("[migration] step-first domain values", "table", cfg.ValuesTable)
		if err := upgradeDomainValsTable(tx, cfg, tmpDir, logger); err != nil {
			return fmt.Errorf("upgrade table %s: %w", cfg.ValuesTable, err)
		}
	}
	return nil
}

func upgradeDomainValsTable(tx kv.RwTx, cfg statecfg.DomainCfg, tmpDir string, logger log.Logger) error {
	c, err := tx.Cursor(cfg.ValuesTable)
	if err != nil {
		return err
	}
	defer c.Close()
	_, isDupSort := c.(kv.CursorDupSort)
	c.Close() // the table can't be re-created with an open cursor
	rows := etl.NewCollector(cfg.ValuesTable, tmpDir, etl.NewSortableBuffer(etl.BufferOptimalSize), logger)
	defer rows.Close()
	var newKey, prevKey []byte
	if err := tx.ForEach(cfg.ValuesTable, nil, func(k, v []byte) error {
		if !isDupSort && !cfg.LargeValues {
			return errors.New("already has step-first keys, but other domain tables do not")
		}
		var step []byte
		if cfg.LargeValues {
			k, step = k[:len(k)-8], k[len(k)-8:]
		} else {
			step, v = v[:8], v[8:]
		}
		newKey = append(append(newKey[:0], step...), k...)
		if bytes.Equal(newKey, prevKey) { // an old unwind could leave more rows of one step: the first is the valid one
			return nil
		}
		prevKey = append(prevKey[:0], newKey...)
		return rows.Collect(newKey, v)
	}); err != nil {
		return err
	}
	if err := tx.(*mdbx.MdbxTx).RecreateTable(cfg.ValuesTable); err != nil {
		return err
	}
	return rows.Load(tx, cfg.ValuesTable, etl.IdentityLoadFunc, etl.TransformArgs{EmptyVals: true})
}
