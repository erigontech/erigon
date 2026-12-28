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

package base_encoding

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/erigontech/erigon/cl/cltypes/solid"
)

// ErrHistoryRebuildRequired marks a stored history row that cannot be used and must be rebuilt.
var ErrHistoryRebuildRequired = errors.New("historical state row needs a rebuild")

func rebuildRequired(reason string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrHistoryRebuildRequired, fmt.Sprintf(reason, args...))
}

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

// PQRegistrationsDiff is a stored PQ registrations row. The slot only names the row in errors.
type PQRegistrationsDiff struct {
	Slot    uint64
	Payload []byte
}

// ApplyPQRegistrationsRows applies the stored rows, in order, to the SSZ of solid.PQRegistrations and decodes the
// result into out. Each row is decompressed only when it is applied, so a bad row fails before the later rows are
// decompressed. The entries stay encoded until the end, so the lists are decoded once, not once per row. out is
// unchanged on a row error.
func ApplyPQRegistrationsRows(full []byte, rows []PQRegistrationsDiff, out *solid.PQRegistrations) error {
	validators, builders, err := SplitPQRegistrations(full, uint64(out.Validators.Cap()), uint64(out.Builders.Cap()))
	if err != nil {
		return rebuildRequired("invalid full PQ registrations: %v", err)
	}
	if len(rows) > 0 {
		validators, builders = bytes.Clone(validators), bytes.Clone(builders)
	}
	for _, row := range rows {
		if validators, builders, err = ApplyPQRegistrationsDiffRow(validators, builders, row, out.Validators.Cap(), out.Builders.Cap()); err != nil {
			return err
		}
	}
	if err := out.Validators.DecodeSSZStrict(validators, 0); err != nil {
		return rebuildRequired("invalid PQ validator registrations: %v", err)
	}
	if err := out.Builders.DecodeSSZStrict(builders, 0); err != nil {
		return rebuildRequired("invalid PQ builder registrations: %v", err)
	}
	return nil
}

// ApplyPQRegistrationsDiffRow decompresses a stored diff row and applies it to the encoded validator and builder
// entries. It may change the entries in place, so the caller must own them.
func ApplyPQRegistrationsDiffRow(validators, builders []byte, stored PQRegistrationsDiff, validatorLimit, builderLimit int) (_, _ []byte, err error) {
	row, err := DecompressPQRegistrationsRow(stored.Payload)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: PQ registrations diff row at slot %d: %w", ErrHistoryRebuildRequired, stored.Slot, err)
	}
	if validators, builders, err = applyPQDiffPayload(validators, builders, row, validatorLimit, builderLimit); err != nil {
		return nil, nil, fmt.Errorf("PQ registrations diff row at slot %d: %w", stored.Slot, err)
	}
	return validators, builders, nil
}

func applyPQDiffPayload(validators, builders, row []byte, validatorLimit, builderLimit int) (_, _ []byte, err error) {
	if validators, row, err = applyPQListDiff(validators, row, solid.SizeValidatorPQRegistration, validatorLimit); err != nil {
		return nil, nil, err
	}
	if builders, row, err = applyPQListDiff(builders, row, solid.SizeBuilderPQRegistration, builderLimit); err != nil {
		return nil, nil, err
	}
	if len(row) != 0 {
		return nil, nil, rebuildRequired("PQ registrations diff has %d trailing bytes", len(row))
	}
	return validators, builders, nil
}

// applyPQListDiff applies the list part at the start of row to the encoded entries and returns the new entries and the
// rest of row.
func applyPQListDiff(entries, row []byte, size, limit int) ([]byte, []byte, error) {
	newLen, writes, rest, err := ParsePQListDiff(row, size, limit)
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
