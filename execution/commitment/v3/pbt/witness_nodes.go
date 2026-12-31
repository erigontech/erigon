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
	"bytes"
	"encoding/binary"
	"fmt"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/commitment/eip8297"
	"github.com/erigontech/erigon/execution/commitment/eip8297/witness"
)

type PBinWitnessResolver struct {
	read         func([]byte) ([]byte, error)
	records      map[string]pbinResolverRecord
	expectedRoot common.Hash
}

type pbinParentBranchContext interface {
	ParentBranch([]byte) ([]byte, kv.Step, error)
}

type pbinResolverRecord struct {
	record *Record
	err    error
}

func NewPBinWitnessResolver(ctx commitment.PatriciaContext, expectedRoot common.Hash) *PBinWitnessResolver {
	resolver := &PBinWitnessResolver{records: make(map[string]pbinResolverRecord), expectedRoot: expectedRoot}
	if parent, ok := ctx.(pbinParentBranchContext); ok {
		resolver.read = func(key []byte) ([]byte, error) {
			data, _, err := parent.ParentBranch(key)
			return data, err
		}
	} else if ctx != nil {
		resolver.read = func(key []byte) ([]byte, error) {
			data, _, err := ctx.Branch(key)
			return data, err
		}
	}
	return resolver
}

func (r *PBinWitnessResolver) Resolve(path []byte) (blob []byte, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			blob = nil
			err = fmt.Errorf("pbin witness: invalid record path: %v", recovered)
		}
	}()
	walk, err := pbinDecodeWitnessPath(path)
	if err != nil {
		return nil, err
	}
	root, err := r.rootRecord()
	if err != nil || root == nil {
		return nil, err
	}
	blob, err = r.resolveRecord(eip8297.Bitpath{}, root, eip8297.Bitpath{}, walk, nil)
	if err != nil || blob == nil {
		return nil, err
	}
	if err := pbinValidateWitnessBlob(path, blob); err != nil {
		return nil, err
	}
	return blob, nil
}

func (r *PBinWitnessResolver) RootHash() (common.Hash, error) {
	if _, err := r.rootRecord(); err != nil {
		return common.Hash{}, err
	}
	return r.expectedRoot, nil
}

func (r *PBinWitnessResolver) rootRecord() (*Record, error) {
	key := GlobalRootKey()
	record, err := r.readRecord(key)
	if err != nil {
		return nil, err
	}
	if record == nil && r.expectedRoot != eip8297.EmptyTreeHash {
		return nil, fmt.Errorf("pbin witness: global root record is missing, want root %x", r.expectedRoot)
	}
	hash, err := Fold(key, record)
	if err != nil {
		return nil, err
	}
	if hash != r.expectedRoot {
		return nil, fmt.Errorf("pbin witness: global root does not match expected root: got %x want %x", hash, r.expectedRoot)
	}
	return record, nil
}

func (r *PBinWitnessResolver) readRecord(key []byte) (*Record, error) {
	if cached, ok := r.records[string(key)]; ok {
		return cached.record, cached.err
	}
	if r.read == nil {
		return nil, fmt.Errorf("pbin witness: nil Patricia context")
	}
	data, err := r.read(key)
	result := pbinResolverRecord{err: err}
	if err == nil && len(data) != 0 {
		record, decodeErr := DecodeRecord(key, data)
		if decodeErr != nil {
			result.err = decodeErr
		} else {
			result.record = &record
		}
	}
	r.records[string(key)] = result
	return result.record, result.err
}

func (r *PBinWitnessResolver) resolveRecord(path eip8297.Bitpath, record *Record, node, target eip8297.Bitpath, expected *common.Hash) ([]byte, error) {
	var split eip8297.Bitpath
	var left, right common.Hash
	switch record.Form {
	case LeafRoot:
		return resolveLeaf(&record.Cells[0], node, target, expected)
	case ExtRoot:
		split = path
		split.Append(&record.SelfExt)
		if !split.HasPrefix(&node) {
			return nil, fmt.Errorf("pbin witness: extension %x does not contain node %x", witness.PBinPath(&split), witness.PBinPath(&node))
		}
		left, right = record.Left, record.Right
	case RowRoot:
		var buf [maxCells]int
		slots := witnessRowSlots(buf[:0], record, &path, &node)
		switch len(slots) {
		case 0:
			return nil, fmt.Errorf("pbin witness: authenticated child at %x is empty", node)
		case 1:
			cell := &record.Cells[slots[0]]
			if cell.Kind == LeafCell {
				return resolveLeaf(cell, node, target, expected)
			}
			split = branchPathFrom(path, slots[0], &cell.Prefix)
			left, right = cell.Left, cell.Right
		default:
			folded, err := foldRange(path, record, slots, 0, len(slots), nil, nil)
			if err != nil {
				return nil, err
			}
			split = rowPrefix(&path, slots[0], 0, folded.split)
			left, right = folded.left, folded.right
		}
	default:
		return nil, fmt.Errorf("pbin witness: unknown record form %d", record.Form)
	}

	prefix := split.Slice(node.BitLen, split.BitLen)
	blob, err := witness.PBinEncodeBranch(&prefix, &left, &right)
	if err != nil {
		return nil, err
	}
	if err := pbinCheckPointer(blob, expected); err != nil {
		return nil, err
	}
	if keyLen, ok := eip8297.ZoneKeyLength(pathByte(&split)); ok && split.BitLen >= int16((keyLen-1)*8) {
		group, err := r.resolveGroup(split, keyLen-1, node.BitLen, blob)
		if err != nil || node != target {
			return nil, err
		}
		return group, nil
	}
	if node == target {
		return blob, nil
	}
	if target.BitLen <= split.BitLen || !target.HasPrefix(&split) {
		return nil, nil
	}
	edge := target.Bit(split.BitLen)
	child := split
	child.AppendBit(edge)
	if edge != 0 {
		left = right
	}
	if split.BitLen >= path.BitLen+4 {
		path = split
		path.Truncate(split.BitLen / 4 * 4)
		record, err = r.readChildRecord(path, child, &left)
		if err != nil {
			return nil, err
		}
	}
	return r.resolveRecord(path, record, child, target, &left)
}

func resolveLeaf(cell *Cell, node, target eip8297.Bitpath, expected *common.Hash) ([]byte, error) {
	blob, err := witness.PBinEncodeLeaf(cell.Key, cell.Value[:])
	if err != nil {
		return nil, err
	}
	if err := pbinCheckPointer(blob, expected); err != nil {
		return nil, err
	}
	if node != target {
		return nil, nil
	}
	return blob, nil
}

func witnessRowSlots(slots []int, record *Record, path, node *eip8297.Bitpath) []int {
	count := min(node.BitLen-path.BitLen, 4)
	prefix := 0
	for offset := range count {
		prefix = prefix<<1 | int(node.Bit(path.BitLen+offset))
	}
	width := 1 << (4 - count)
	for slot := prefix * width; slot < (prefix+1)*width; slot++ {
		if record.Cells[slot].Kind != EmptyCell {
			slots = append(slots, slot)
		}
	}
	return slots
}

func (r *PBinWitnessResolver) readChildRecord(rowPath, node eip8297.Bitpath, expected *common.Hash) (*Record, error) {
	if rowPath.BitLen >= 264 && pathByte(&rowPath) == eip8297.StorageZone {
		bucketPath := rowPath.Slice(0, 264)
		bucketKey, err := EncodeRowKey(&bucketPath)
		if err != nil {
			return nil, err
		}
		bucket, err := r.readRecord(bucketKey)
		if err != nil {
			return nil, err
		}
		if bucket == nil {
			return nil, fmt.Errorf("pbin witness: bucket descriptor %x is missing", witness.PBinPath(&bucketPath))
		}
		if rowPath.BitLen == bucketPath.BitLen {
			return bucket, pbinCheckBucketDescriptor(bucketPath, bucket, node, expected)
		}
	}
	key, err := rowKeyForPath(&rowPath)
	if err != nil {
		return nil, err
	}
	record, err := r.readRecord(key)
	if err == nil && record == nil {
		return nil, fmt.Errorf("pbin witness: row %x is missing", rowPath)
	}
	return record, err
}

func pbinCheckPointer(blob []byte, expected *common.Hash) error {
	if expected == nil {
		return nil
	}
	hash, err := witness.PBinHashBlob(blob)
	if err != nil {
		return err
	}
	if hash != *expected {
		return fmt.Errorf("pbin witness: stored pointer does not match resolved blob: got %x want %x", hash, *expected)
	}
	return nil
}

func pbinCheckBucketDescriptor(path eip8297.Bitpath, record *Record, node eip8297.Bitpath, expected *common.Hash) error {
	if expected == nil || record.Form != ExtRoot {
		return nil
	}
	absolute := path
	absolute.Append(&record.SelfExt)
	if !node.HasPrefix(&absolute) || node.BitLen <= absolute.BitLen {
		return fmt.Errorf("pbin witness: bucket descriptor does not contain node %x", witness.PBinPath(&node))
	}
	child := record.Left
	if node.Bit(absolute.BitLen) != 0 {
		child = record.Right
	}
	if child != *expected {
		return fmt.Errorf("pbin witness: bucket descriptor pointer does not match stored child")
	}
	return nil
}

func (r *PBinWitnessResolver) resolveGroup(split eip8297.Bitpath, stemBytes int, position int16, branch []byte) ([]byte, error) {
	stem := split.Slice(0, int16(stemBytes*8))
	group := witness.PBinGroup{Position: uint16(position), Stem: stem.AppendPackedBits(nil)}
	if err := r.collectGroup(&group, split); err != nil {
		return nil, err
	}
	blob, err := witness.PBinEncodeGroup(group)
	if err != nil {
		return nil, err
	}
	groupHash, err := witness.PBinHashBlob(blob)
	if err != nil {
		return nil, err
	}
	if groupHash != eip8297.HashBytes(branch) {
		return nil, fmt.Errorf("pbin witness: stored pointer does not match group blob at position %d", position)
	}
	return blob, nil
}

func (r *PBinWitnessResolver) collectGroup(group *witness.PBinGroup, split eip8297.Bitpath) error {
	path := split
	path.Truncate(split.BitLen / 4 * 4)
	record, err := r.readChildRecord(path, split, nil)
	if err != nil {
		return err
	}
	var buf [maxCells]int
	slots := witnessRowSlots(buf[:0], record, &path, &split)
	if len(slots) < 2 {
		return fmt.Errorf("pbin witness: group row %x has fewer than two children", path)
	}
	for _, slot := range slots {
		cell := &record.Cells[slot]
		if cell.Kind == BranchCell {
			if err := r.collectGroup(group, branchPathFrom(path, slot, &cell.Prefix)); err != nil {
				return err
			}
			continue
		}
		if !bytes.Equal(cell.Key[:len(cell.Key)-1], group.Stem) {
			return fmt.Errorf("pbin witness: leaf %x has the wrong group stem", cell.Key)
		}
		group.Subs = append(group.Subs, cell.Key[len(cell.Key)-1])
		group.Values = append(group.Values, cell.Value[:])
	}
	return nil
}

func pbinDecodeWitnessPath(path []byte) (eip8297.Bitpath, error) {
	if len(path) == 0 {
		return eip8297.Bitpath{}, nil
	}
	if len(path) < 2 {
		return eip8297.Bitpath{}, fmt.Errorf("pbin witness: path is truncated")
	}
	bitLen := int(binary.BigEndian.Uint16(path[:2]))
	packedLen := (bitLen + 7) / 8
	if bitLen > eip8297.MaxPathBits || len(path) != 2+packedLen {
		return eip8297.Bitpath{}, fmt.Errorf("pbin witness: invalid path length")
	}
	if bitLen%8 != 0 && path[len(path)-1]&((1<<uint(8-bitLen%8))-1) != 0 {
		return eip8297.Bitpath{}, fmt.Errorf("pbin witness: non-canonical path padding")
	}
	return eip8297.PathFromBits(path[2:], int16(bitLen)), nil
}

func pbinValidateWitnessBlob(path, blob []byte) error {
	walk, err := pbinDecodeWitnessPath(path)
	if err != nil {
		return err
	}
	decoded, err := witness.PBinDecodeBlob(blob)
	if err != nil {
		return err
	}
	if decoded.Group != nil && decoded.Group.Position != uint16(walk.BitLen) {
		return fmt.Errorf("pbin witness: group position %d does not match path length %d", decoded.Group.Position, walk.BitLen)
	}
	return nil
}
