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

package state_accessors

import (
	"bytes"
	"encoding/binary"
	"fmt"

	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/common/length"
)

const (
	validatorPQKeySize = 8
	builderPQKeySize   = length.Bytes48
)

// EncodePQRegistrationsDiff encodes the changes from pre to post, both the SSZ of solid.PQRegistrations: per list, the
// removed keys, then the entries to set. It reports false when applying the diff to pre would not reproduce post
// exactly, for example when an entry moved. Both lists must be unique by key.
func EncodePQRegistrationsDiff(pre, post []byte) ([]byte, bool, error) {
	preV, preB, err := splitPQRegistrations(pre)
	if err != nil {
		return nil, false, err
	}
	postV, postB, err := splitPQRegistrations(post)
	if err != nil {
		return nil, false, err
	}
	validators, ok := encodePQListDiff(preV, postV, solid.SizeValidatorPQRegistration, validatorPQKeySize)
	if !ok {
		return nil, false, nil
	}
	builders, ok := encodePQListDiff(preB, postB, solid.SizeBuilderPQRegistration, builderPQKeySize)
	if !ok {
		return nil, false, nil
	}
	return append(validators, builders...), true, nil
}

func encodePQListDiff(pre, post []byte, size, keySize int) ([]byte, bool) {
	removed, set, ok := diffPQEntries(pre, post, size, keySize)
	if !ok {
		return nil, false
	}
	return appendPQEntries(appendPQEntries(nil, removed), set), true
}

// ApplyPQRegistrationsDiffs applies the diffs, in order, to the SSZ of solid.PQRegistrations and decodes the result
// into out. The entries stay encoded until the end, so the lists are decoded once, not once per diff. out is
// unchanged on a diff error.
func ApplyPQRegistrationsDiffs(full []byte, diffs [][]byte, out *solid.PQRegistrations) error {
	if len(diffs) == 0 {
		if err := out.DecodeSSZ(full, 0); err != nil {
			return rebuildRequired("invalid full PQ registrations: %v", err)
		}
		return nil
	}
	validators, builders, err := splitPQRegistrations(full)
	if err != nil {
		return rebuildRequired("invalid full PQ registrations: %v", err)
	}
	if nv, nb := len(validators)/solid.SizeValidatorPQRegistration, len(builders)/solid.SizeBuilderPQRegistration; nv > out.Validators.Limit() || nb > out.Builders.Limit() {
		return rebuildRequired("full PQ registrations hold %d validators and %d builders, limits %d and %d", nv, nb, out.Validators.Limit(), out.Builders.Limit())
	}
	lists := [2]*pqList{
		newPQList(splitPQEntries(validators, solid.SizeValidatorPQRegistration), validatorPQKeySize, out.Validators.Limit()),
		newPQList(splitPQEntries(builders, solid.SizeBuilderPQRegistration), builderPQKeySize, out.Builders.Limit()),
	}
	sizes := [2]int{solid.SizeValidatorPQRegistration, solid.SizeBuilderPQRegistration}
	for _, row := range diffs {
		for i, l := range lists {
			var removed, set [][]byte
			if removed, row, err = readPQEntries(row, l.keySize); err != nil {
				return err
			}
			if set, row, err = readPQEntries(row, sizes[i]); err != nil {
				return err
			}
			if err := l.apply(removed, set); err != nil {
				return err
			}
		}
		if len(row) != 0 {
			return rebuildRequired("PQ registrations diff has %d trailing bytes", len(row))
		}
	}
	v, b := lists[0].live(), lists[1].live()
	buf := make([]byte, 0, 8+len(v)*solid.SizeValidatorPQRegistration+len(b)*solid.SizeBuilderPQRegistration)
	buf = binary.LittleEndian.AppendUint32(buf, 8)
	buf = binary.LittleEndian.AppendUint32(buf, uint32(8+len(v)*solid.SizeValidatorPQRegistration))
	for _, e := range v {
		buf = append(buf, e...)
	}
	for _, e := range b {
		buf = append(buf, e...)
	}
	return out.DecodeSSZ(buf, 0)
}

// splitPQRegistrations returns the encoded entries of both lists in the SSZ of solid.PQRegistrations, without copying them.
func splitPQRegistrations(ssz []byte) (validators, builders []byte, err error) {
	if len(ssz) < 8 || binary.LittleEndian.Uint32(ssz) != 8 {
		return nil, nil, fmt.Errorf("invalid PQ registrations encoding")
	}
	mid := uint64(binary.LittleEndian.Uint32(ssz[4:]))
	if mid < 8 || mid > uint64(len(ssz)) {
		return nil, nil, fmt.Errorf("invalid PQ registrations offset %d", mid)
	}
	validators, builders = ssz[8:mid], ssz[mid:]
	if len(validators)%solid.SizeValidatorPQRegistration != 0 || len(builders)%solid.SizeBuilderPQRegistration != 0 {
		return nil, nil, fmt.Errorf("invalid PQ registrations list lengths %d and %d", len(validators), len(builders))
	}
	return validators, builders, nil
}

func splitPQEntries(b []byte, size int) [][]byte {
	entries := make([][]byte, len(b)/size)
	for i := range entries {
		entries[i] = b[i*size : (i+1)*size : (i+1)*size]
	}
	return entries
}

func appendPQEntries(out []byte, entries [][]byte) []byte {
	out = binary.LittleEndian.AppendUint32(out, uint32(len(entries)))
	for _, e := range entries {
		out = append(out, e...)
	}
	return out
}

func readPQEntries(row []byte, size int) ([][]byte, []byte, error) {
	if len(row) < 4 {
		return nil, nil, rebuildRequired("PQ registrations diff is truncated")
	}
	count := uint64(binary.LittleEndian.Uint32(row))
	row = row[4:]
	if count*uint64(size) > uint64(len(row)) {
		return nil, nil, rebuildRequired("PQ registrations diff declares %d entries of %d bytes, has %d bytes", count, size, len(row))
	}
	entries := make([][]byte, count)
	for i := range entries {
		entries[i], row = row[:size], row[size:]
	}
	return entries, row, nil
}

// diffPQEntries walks pre and post once, both the concatenated entries of a list. Both lists must be unique by key. It
// reports false unless post is pre minus the removed keys, with in-place overwrites, then appended new keys, which is
// exactly what applying the diff yields.
func diffPQEntries(pre, post []byte, size, keySize int) (removed, set [][]byte, ok bool) {
	j := 0
	for i := 0; i < len(pre); i += size {
		e := pre[i : i+size]
		if j < len(post) && bytes.Equal(e[:keySize], post[j:j+keySize]) {
			if p := post[j : j+size]; !bytes.Equal(e, p) {
				set = append(set, p)
			}
			j += size
		} else {
			removed = append(removed, e[:keySize])
		}
	}
	appended := splitPQEntries(post[j:], size)
	if len(removed) > 0 && len(appended) > 0 {
		removedKeys := make(map[pqKey]struct{}, len(removed))
		for _, k := range removed {
			removedKeys[pqKey(k)] = struct{}{}
		}
		for _, e := range appended {
			if _, moved := removedKeys[newPQKey(e, keySize)]; moved {
				return nil, nil, false
			}
		}
	}
	return removed, append(set, appended...), true
}

// pqKey is the key bytes of an entry.
type pqKey string

func newPQKey(entry []byte, keySize int) pqKey {
	return pqKey(entry[:keySize])
}

// pqList is a list of encoded entries unique by key, indexed by key. Removed entries leave a nil hole that live skips,
// so a diff costs time proportional to its size.
type pqList struct {
	keySize int
	limit   int
	entries [][]byte
	index   map[pqKey]int
}

func newPQList(entries [][]byte, keySize, limit int) *pqList {
	l := &pqList{keySize: keySize, limit: limit, entries: entries, index: make(map[pqKey]int, len(entries))}
	for i, e := range entries {
		l.index[newPQKey(e, keySize)] = i
	}
	return l
}

// apply drops the removed keys, then overwrites entries with the same key in place or appends new ones.
func (l *pqList) apply(removed, set [][]byte) error {
	for _, k := range removed {
		key := newPQKey(k, l.keySize)
		pos, found := l.index[key]
		if !found {
			return rebuildRequired("PQ registrations diff removes a key that is not in the list")
		}
		l.entries[pos] = nil
		delete(l.index, key)
	}
	seen := make(map[pqKey]struct{}, len(set))
	for _, e := range set {
		key := newPQKey(e, l.keySize)
		if _, dup := seen[key]; dup {
			return rebuildRequired("PQ registrations diff sets a key twice")
		}
		seen[key] = struct{}{}
		if pos, found := l.index[key]; found {
			l.entries[pos] = e
		} else {
			l.index[key] = len(l.entries)
			l.entries = append(l.entries, e)
		}
	}
	if len(l.index) > l.limit {
		return rebuildRequired("PQ registrations diff yields %d entries, limit %d", len(l.index), l.limit)
	}
	return nil
}

// live returns the entries that were not removed, in order.
func (l *pqList) live() [][]byte {
	out := make([][]byte, 0, len(l.index))
	for _, e := range l.entries {
		if e != nil {
			out = append(out, e)
		}
	}
	return out
}
