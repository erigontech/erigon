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

package state

import (
	"context"
	"fmt"

	"github.com/erigontech/erigon/common/background"
	"github.com/erigontech/erigon/db/datastruct/btindex"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/state/statecfg"
)

// domainAccessorPaths names where each accessor of one domain set would live.
// Which of them the set actually contains is the entity's own schema, read by
// buildAccessorSet and nowhere else.
type domainAccessorPaths struct {
	bt   string
	kvei string
	kvi  string
}

func (d *Domain) accessorPathsForItem(item *FilesItem) domainAccessorPaths {
	return domainAccessorPaths{
		bt:   d.kvBtAccessorPathForItem(item),
		kvei: d.kvExistenceIdxPathForItem(item),
		kvi:  d.kviAccessorPathForItem(item),
	}
}

func (d *Domain) accessorPathsForStep(fromStep, toStep kv.Step) domainAccessorPaths {
	return domainAccessorPaths{
		bt:   d.kvBtAccessorNewFilePath(fromStep, toStep),
		kvei: d.kvExistenceIdxNewFilePath(fromStep, toStep),
		kvi:  d.kviAccessorNewFilePath(fromStep, toStep),
	}
}

func (d *Domain) accessorPathsIn(baseDir string, fromStep, toStep kv.Step) domainAccessorPaths {
	return domainAccessorPaths{
		bt:   d.kvBtAccessorNewFilePathIn(baseDir, fromStep, toStep),
		kvei: d.kvExistenceIdxNewFilePathIn(baseDir, fromStep, toStep),
		kvi:  d.kviAccessorNewFilePathIn(baseDir, fromStep, toStep),
	}
}

func (d *Domain) accessorPathsV4(fromTxN, toTxN uint64) domainAccessorPaths {
	return domainAccessorPaths{
		bt:   d.kvBtAccessorNewFilePathV4(fromTxN, toTxN),
		kvei: d.kvExistenceIdxNewFilePathV4(fromTxN, toTxN),
		kvi:  d.kviAccessorNewFilePathV4(fromTxN, toTxN),
	}
}

// buildAccessorSet writes every accessor this domain declares for one primary,
// each at a staging path, and returns them as one set for the caller to
// publish or discard. It is the only place a domain accessor is created, so
// the set's membership is decided once rather than per caller. A failed build
// takes the members already written with it.
func (d *Domain) buildAccessorSet(ctx context.Context, paths domainAccessorPaths, data *seg.Decompressor, ps *background.ProgressSet) (stagedAccessors, error) {
	var staged stagedAccessors
	if d.Accessors.Has(statecfg.AccessorBTree) {
		if err := btindex.BuildBtreeIndexWithDecompressor(stagedAccessorPath(paths.bt), stagedAccessorPath(paths.kvei), d.dataReader(data), ps, d.dirs.Tmp, *d.salt.Load(), d.logger, d.noFsync, d.Accessors); err != nil {
			discardStagedAccessors(paths.bt, paths.kvei)
			return nil, fmt.Errorf("build %s btree accessor: %w", d.FilenameBase, err)
		}
		staged = append(staged, paths.bt)
		if d.Accessors.Has(statecfg.AccessorExistence) {
			staged = append(staged, paths.kvei)
		}
	}
	if d.Accessors.Has(statecfg.AccessorHashMap) {
		if err := d.buildHashMapAccessorAt(ctx, stagedAccessorPath(paths.kvi), data, ps); err != nil {
			staged.Discard()
			discardStagedAccessors(paths.kvi)
			return nil, fmt.Errorf("build %s hash-map accessor: %w", d.FilenameBase, err)
		}
		staged = append(staged, paths.kvi)
	}
	return staged, nil
}
