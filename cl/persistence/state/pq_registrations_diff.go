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

	"github.com/erigontech/erigon/cl/cltypes/solid"
)

// EncodePQRegistrationsDiff encodes the changes from pre to post. Per list, validators then builders, it holds the
// new length, the number of entries written and each written entry as its position and bytes, in increasing
// position order.
//
// An entry that is the same pointer in both lists is unchanged, so code that changes a list must put a new pointer in
// it and never edit an entry in place.
func EncodePQRegistrationsDiff(pre, post *solid.PQRegistrations) ([]byte, error) {
	out, err := encodePQListDiff(nil, pre.Validators, post.Validators)
	if err != nil {
		return nil, err
	}
	return encodePQListDiff(out, pre.Builders, post.Builders)
}

func encodePQListDiff[E comparable, T interface {
	*E
	solid.EncodableHashableSSZ
}](out []byte, pre, post *solid.ListSSZ[T]) ([]byte, error) {
	var writes []byte
	var count uint32
	for p := range post.Len() {
		entry := post.Get(p)
		if p < pre.Len() {
			if old := pre.Get(p); old == entry || *old == *entry {
				continue
			}
		}
		var err error
		if writes, err = entry.EncodeSSZ(binary.LittleEndian.AppendUint32(writes, uint32(p))); err != nil {
			return nil, err
		}
		count++
	}
	out = binary.LittleEndian.AppendUint32(out, uint32(post.Len()))
	out = binary.LittleEndian.AppendUint32(out, count)
	return append(out, writes...), nil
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
	validators, builders, err := solid.SplitPQRegistrations(full, uint64(out.Validators.Limit()), uint64(out.Builders.Limit()))
	if err != nil {
		return rebuildRequired("invalid full PQ registrations: %v", err)
	}
	validators, builders = bytes.Clone(validators), bytes.Clone(builders)
	for _, row := range diffs {
		if validators, row, err = applyPQListDiff(validators, row, solid.SizeValidatorPQRegistration, out.Validators.Limit()); err != nil {
			return err
		}
		if builders, row, err = applyPQListDiff(builders, row, solid.SizeBuilderPQRegistration, out.Builders.Limit()); err != nil {
			return err
		}
		if len(row) != 0 {
			return rebuildRequired("PQ registrations diff has %d trailing bytes", len(row))
		}
	}
	buf := make([]byte, 0, 8+len(validators)+len(builders))
	buf = binary.LittleEndian.AppendUint32(buf, 8)
	buf = binary.LittleEndian.AppendUint32(buf, uint32(8+len(validators)))
	buf = append(append(buf, validators...), builders...)
	return out.DecodeSSZ(buf, 0)
}

// applyPQListDiff applies the list part at the start of row to the encoded entries and returns the new entries and the
// rest of row.
func applyPQListDiff(entries, row []byte, size, limit int) ([]byte, []byte, error) {
	newLen, writes, rest, err := solid.ParsePQListDiff(row, size, limit)
	if err != nil {
		return nil, nil, rebuildRequired("%v", err)
	}
	oldLen := uint64(len(entries) / size)
	if count := uint64(len(writes) / (4 + size)); newLen > oldLen+count {
		return nil, nil, rebuildRequired("PQ registrations diff grows the list to %d entries from %d with %d writes", newLen, oldLen, count)
	}
	if newLen <= oldLen {
		entries = entries[:newLen*uint64(size)]
	} else {
		entries = append(entries, make([]byte, (newLen-oldLen)*uint64(size))...)
	}
	var grown uint64
	for ; len(writes) > 0; writes = writes[4+size:] {
		pos := uint64(binary.LittleEndian.Uint32(writes))
		copy(entries[pos*uint64(size):], writes[4:4+size])
		if pos >= oldLen {
			grown++
		}
	}
	if grown != newLen-min(newLen, oldLen) {
		return nil, nil, rebuildRequired("PQ registrations diff leaves a hole in the grown list")
	}
	return entries, rest, nil
}
