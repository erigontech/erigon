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
	"fmt"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/etl"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/state/statecfg"
)

// upgradeDomainVals moves the step of domain values to the front of the key. A
// second run would corrupt the tables, so the caller writes the schema version in
// the same tx. The migrations DB can't guard it: it outlives chaindata.
func upgradeDomainVals(tx kv.RwTx, tmpDir string, logger log.Logger) error {
	if legacy, err := rawdb.HasLegacyDomainVals(tx); err != nil || !legacy {
		return err
	}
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
	rows := etl.NewCollector(cfg.ValuesTable, tmpDir, etl.NewSortableBuffer(etl.BufferOptimalSize), logger)
	defer rows.Close()
	var newKey []byte
	if err := tx.ForEach(cfg.ValuesTable, nil, func(k, v []byte) error {
		var step []byte
		if cfg.LargeValues {
			k, step = k[:len(k)-8], k[len(k)-8:]
		} else {
			step, v = v[:8], v[8:]
		}
		newKey = append(append(newKey[:0], step...), k...)
		return rows.Collect(newKey, v)
	}); err != nil {
		return err
	}
	if err := tx.ClearTable(cfg.ValuesTable); err != nil {
		return err
	}
	return rows.Load(tx, cfg.ValuesTable, etl.IdentityLoadFunc, etl.TransformArgs{EmptyVals: true})
}
