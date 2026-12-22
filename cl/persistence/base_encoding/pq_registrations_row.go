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
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"github.com/erigontech/erigon/cl/cltypes/solid"
)

// A PQRegistrations table row is the kind byte, the slot of the previous row written to the table (4 bytes, the
// encoding of the table key) and the zstd-compressed payload.
const (
	// PQRegistrationsRowFull holds the SSZ of both lists.
	PQRegistrationsRowFull byte = 3
	// PQRegistrationsRowDiff holds the changes against the previous row.
	PQRegistrationsRowDiff byte = 4

	pqRegistrationsRowHeaderSize = 5
)

// PQRegistrationsNoPreviousRow is the previous-row slot of the first row.
//
// The previous-row slots link the rows into a chain, so a lost row breaks the chain. The last row of the newest
// interval has no row after it that points to it, so its loss is not detectable.
const PQRegistrationsNoPreviousRow uint64 = math.MaxUint32

// AppendPQRegistrationsRowHeader appends the kind byte and the previous-row slot of a row to dst.
func AppendPQRegistrationsRowHeader(dst []byte, kind byte, previousSlot uint64) []byte {
	return append(append(dst, kind), Encode64ToBytes4(previousSlot)...)
}

// ParsePQRegistrationsRow returns the kind, the previous-row slot and the compressed payload of a stored row.
func ParsePQRegistrationsRow(row []byte) (kind byte, previousSlot uint64, compressed []byte, err error) {
	if len(row) < pqRegistrationsRowHeaderSize {
		return 0, 0, nil, fmt.Errorf("PQ registrations row has %d bytes, want at least %d", len(row), pqRegistrationsRowHeaderSize)
	}
	if kind = row[0]; kind != PQRegistrationsRowFull && kind != PQRegistrationsRowDiff {
		return 0, 0, nil, fmt.Errorf("unknown PQ registrations row kind %d", kind)
	}
	return kind, Decode64FromBytes4(row[1:pqRegistrationsRowHeaderSize]), row[pqRegistrationsRowHeaderSize:], nil
}

// DecompressPQRegistrationsRow returns the payload of a stored row, without its header.
func DecompressPQRegistrationsRow(row []byte) ([]byte, error) {
	_, _, compressed, err := ParsePQRegistrationsRow(row)
	if err != nil {
		return nil, err
	}
	return DecompressZstd(compressed)
}

// ParsePQListDiff splits the list part at the start of a PQ registrations diff payload into the new list length, the
// writes (position and entry bytes each) and the rest of the payload. It checks the layout only, not the base list.
func ParsePQListDiff(row []byte, size, limit int) (newLen uint64, writes, rest []byte, err error) {
	if len(row) < 8 {
		return 0, nil, nil, errors.New("PQ registrations diff is truncated")
	}
	newLen, count := uint64(binary.LittleEndian.Uint32(row)), uint64(binary.LittleEndian.Uint32(row[4:]))
	row = row[8:]
	if newLen > uint64(limit) {
		return 0, nil, nil, fmt.Errorf("PQ registrations diff yields %d entries, limit %d", newLen, limit)
	}
	if count*uint64(4+size) > uint64(len(row)) {
		return 0, nil, nil, fmt.Errorf("PQ registrations diff declares %d entries of %d bytes, has %d bytes", count, 4+size, len(row))
	}
	writes, rest = row[:count*uint64(4+size)], row[count*uint64(4+size):]
	for i := range count {
		pos := uint64(binary.LittleEndian.Uint32(writes[i*uint64(4+size):]))
		if pos >= newLen {
			return 0, nil, nil, fmt.Errorf("PQ registrations diff writes position %d of %d", pos, newLen)
		}
		if i > 0 && pos <= uint64(binary.LittleEndian.Uint32(writes[(i-1)*uint64(4+size):])) {
			return 0, nil, nil, errors.New("PQ registrations diff positions are not increasing")
		}
	}
	return newLen, writes, rest, nil
}

// CheckPQRegistrationsRow reports whether the stored row is readable on its own: empty, a full row that decodes within
// the limits, or a diff row with a valid layout. A diff row is not checked against its base.
func CheckPQRegistrationsRow(row []byte, validatorLimit, builderLimit uint64) error {
	if len(row) == 0 {
		return nil
	}
	kind, _, _, err := ParsePQRegistrationsRow(row)
	if err != nil {
		return err
	}
	if kind == PQRegistrationsRowFull {
		return CheckFullPQRegistrationsRow(row, validatorLimit, builderLimit)
	}
	return checkPQRegistrationsDiffRow(row, validatorLimit, builderLimit)
}

func checkPQRegistrationsDiffRow(row []byte, validatorLimit, builderLimit uint64) error {
	payload, err := DecompressPQRegistrationsRow(row)
	if err != nil {
		return fmt.Errorf("decompress PQ registrations diff row: %w", err)
	}
	_, _, rest, err := ParsePQListDiff(payload, solid.SizeValidatorPQRegistration, int(validatorLimit))
	if err != nil {
		return err
	}
	if _, _, rest, err = ParsePQListDiff(rest, solid.SizeBuilderPQRegistration, int(builderLimit)); err != nil {
		return err
	}
	if len(rest) != 0 {
		return fmt.Errorf("PQ registrations diff has %d trailing bytes", len(rest))
	}
	return nil
}

// CheckFullPQRegistrationsRow reports whether the stored row is a full row that decompresses and decodes as
// PQRegistrations within the limits, the strict decode the history reader applies to a full row.
func CheckFullPQRegistrationsRow(row []byte, validatorLimit, builderLimit uint64) error {
	if len(row) == 0 || row[0] != PQRegistrationsRowFull {
		return errors.New("not a full PQ registrations row")
	}
	ssz, err := DecompressPQRegistrationsRow(row)
	if err != nil {
		return fmt.Errorf("decompress full PQ registrations row: %w", err)
	}
	_, _, err = SplitPQRegistrations(ssz, validatorLimit, builderLimit)
	return err
}

// SplitPQRegistrations returns the encoded entries of both lists in the SSZ of PQRegistrations, without copying them.
// It accepts exactly the payloads that solid.NewPQRegistrations(validatorLimit, builderLimit).DecodeSSZ accepts.
func SplitPQRegistrations(ssz []byte, validatorLimit, builderLimit uint64) (validators, builders []byte, err error) {
	if len(ssz) < 8 || binary.LittleEndian.Uint32(ssz) != 8 {
		return nil, nil, errors.New("invalid PQ registrations encoding")
	}
	mid := uint64(binary.LittleEndian.Uint32(ssz[4:]))
	if mid < 8 || mid > uint64(len(ssz)) {
		return nil, nil, fmt.Errorf("invalid PQ registrations offset %d", mid)
	}
	validators, builders = ssz[8:mid], ssz[mid:]
	if len(validators)%solid.SizeValidatorPQRegistration != 0 || len(builders)%solid.SizeBuilderPQRegistration != 0 {
		return nil, nil, fmt.Errorf("invalid PQ registrations list lengths %d and %d", len(validators), len(builders))
	}
	if nv, nb := uint64(len(validators)/solid.SizeValidatorPQRegistration), uint64(len(builders)/solid.SizeBuilderPQRegistration); nv > validatorLimit || nb > builderLimit {
		return nil, nil, fmt.Errorf("PQ registrations hold %d validators and %d builders, limits %d and %d", nv, nb, validatorLimit, builderLimit)
	}
	return validators, builders, nil
}
