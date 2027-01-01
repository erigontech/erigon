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

package pbt

import (
	"fmt"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/commitment/eip8297"
)

type bucketDescriptor struct {
	form        RootForm
	leaf        Cell
	self        eip8297.Bitpath
	left, right common.Hash
	split       int16
	row         *rowNode
}

func (d bucketDescriptor) record() Record {
	switch d.form {
	case LeafRoot:
		return Record{Form: LeafRoot, Cells: [maxCells]Cell{0: d.leaf}}
	case ExtRoot:
		return Record{Form: ExtRoot, SelfExt: d.self, Left: d.left, Right: d.right}
	case RowRoot:
		return d.row.record()
	default:
		return Record{}
	}
}

func bucketKeyForStorage(key []byte) ([]byte, error) {
	if len(key) != eip8297.StorageKeyLength || key[0] != eip8297.StorageZone {
		return nil, errInsertKey
	}
	return bucketKeyForPrefix(key[:33])
}

func bucketKeyForPrefix(prefix []byte) ([]byte, error) {
	if len(prefix) != 33 || prefix[0] != eip8297.StorageZone {
		return nil, errInsertKey
	}
	path := eip8297.PathFromBits(prefix, 264)
	return EncodeRowKey(&path)
}

func bucketPathForKey(key []byte) (eip8297.Bitpath, error) {
	path, err := eip8297.DecodeBitPath(key)
	if err != nil {
		return eip8297.Bitpath{}, err
	}
	if path.BitLen != 264 || pathByte(&path) != eip8297.StorageZone {
		return eip8297.Bitpath{}, errInsertKey
	}
	return path, nil
}

func pathHasPrefix(path, prefix *eip8297.Bitpath) bool {
	return path.BitLen >= prefix.BitLen && eip8297.CommonPrefixBitsAt(path, 0, prefix) == prefix.BitLen
}

func (t *Trie) bucketDescriptor(key []byte) (bucketDescriptor, bool, error) {
	bucketPath, err := bucketPathForKey(key)
	if err != nil {
		return bucketDescriptor{}, false, err
	}
	return t.descriptorAtPrefixMode(&bucketPath, true)
}

func (t *Trie) bucketRecordPrevious(key []byte) ([]byte, error) {
	if data, ok := t.roundPrev[string(key)]; ok {
		return data, nil
	}
	data, _, err := t.verifyBranch(key)
	if err != nil {
		return nil, err
	}
	t.rememberPrev(key, data)
	return t.roundPrev[string(key)], nil
}

func (t *Trie) bucketKeysFromRecord(key []byte, visit func(key []byte) error) error {
	data, _, err := t.verifyBranch(key)
	if err != nil {
		return err
	}
	t.rememberPrev(key, data)
	if len(data) == 0 {
		return nil
	}
	record, err := DecodeRecord(key, data)
	if err != nil {
		return err
	}
	path, err := bucketPathForKey(key)
	if err != nil {
		return err
	}
	var row *rowNode
	switch record.Form {
	case LeafRoot:
		return visit(record.Cells[0].Key)
	case RowRoot:
		row = t.rowFromRecord(path, key, data, &record)
		t.rows[string(key)] = row
	case ExtRoot:
		window := ((path.BitLen + record.SelfExt.BitLen) / 4) * 4
		childPath := path
		part := record.SelfExt.Slice(0, window-path.BitLen)
		childPath.Append(&part)
		row, err = t.loadRow(childPath)
		if err != nil {
			return err
		}
	default:
		return fmt.Errorf("unknown bucket form %d", record.Form)
	}
	return t.rowKeys(row, visit)
}

func (t *Trie) keysUnderPrefix(prefix []byte, visit func(key []byte) error) error {
	if len(prefix) != 33 {
		return errInsertKey
	}
	if prefix[0] == eip8297.StorageZone {
		bucketKey, err := bucketKeyForPrefix(prefix)
		if err != nil {
			return err
		}
		return t.bucketKeysFromRecord(bucketKey, visit)
	}
	if prefix[0] != eip8297.AccountZone {
		return errInsertKey
	}
	path := eip8297.PathFromBits(prefix, 264)
	root, err := t.loadRoot()
	if err != nil {
		return err
	}
	switch root.form {
	case LeafRoot:
		keyPath, err := keyPath(root.leaf.Key)
		if err != nil {
			return err
		}
		if pathHasPrefix(&keyPath, &path) {
			return visit(root.leaf.Key)
		}
		return nil
	case ExtRoot:
		if !pathHasPrefix(&root.self, &path) && !pathHasPrefix(&path, &root.self) {
			return nil
		}
		row, err := t.extTopRow(root)
		if err != nil {
			return err
		}
		if pathHasPrefix(&root.self, &path) {
			return t.rowKeys(row, visit)
		}
		return t.keysUnderRow(row, &path, visit)
	case RowRoot:
		if root.row == nil {
			return nil
		}
		return t.keysUnderRow(root.row, &path, visit)
	default:
		return fmt.Errorf("unknown root form %d", root.form)
	}
}

func (t *Trie) keysUnderRow(row *rowNode, prefix *eip8297.Bitpath, visit func(key []byte) error) error {
	if row.path.BitLen >= prefix.BitLen {
		if pathHasPrefix(&row.path, prefix) {
			return t.rowKeys(row, visit)
		}
		return nil
	}
	if !pathHasPrefix(prefix, &row.path) {
		return nil
	}
	slot := slotAt(prefix, row.path.BitLen)
	cell := row.cell(slot)
	switch cell.Kind {
	case EmptyCell:
		return nil
	case LeafCell:
		keyPath, err := keyPath(cell.Key)
		if err != nil {
			return err
		}
		if pathHasPrefix(&keyPath, prefix) {
			return visit(cell.Key)
		}
		return nil
	case BranchCell:
		full := branchPath(row, slot, cell)
		if !pathHasPrefix(&full, prefix) && !pathHasPrefix(prefix, &full) {
			return nil
		}
		child, err := t.loadBranchChild(row, slot)
		if err != nil {
			return err
		}
		if pathHasPrefix(&full, prefix) {
			return t.rowKeys(child, visit)
		}
		return t.keysUnderRow(child, prefix, visit)
	default:
		return errInsertKey
	}
}

func (t *Trie) rowKeys(row *rowNode, visit func(key []byte) error) error {
	for slot := range row.cells {
		cell := row.cell(slot)
		switch cell.Kind {
		case LeafCell:
			if err := visit(cell.Key); err != nil {
				return err
			}
		case BranchCell:
			child, err := t.loadBranchChild(row, slot)
			if err != nil {
				return err
			}
			if err := t.rowKeys(child, visit); err != nil {
				return err
			}
		}
	}
	return nil
}
