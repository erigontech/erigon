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

package solid

import (
	"encoding/binary"
	"errors"
	"fmt"
	"sync"

	"github.com/klauspost/compress/zstd"

	"github.com/erigontech/erigon/cl/merkle_tree"
	ssz2 "github.com/erigontech/erigon/cl/ssz"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/clonable"
	"github.com/erigontech/erigon/common/length"
)

var (
	_ EncodableHashableSSZ = (*ValidatorPQRegistrationRequest)(nil)
	_ ssz2.SizedObjectSSZ  = (*ValidatorPQRegistrationRequest)(nil)

	_ EncodableHashableSSZ = (*BuilderPQRegistrationRequest)(nil)
	_ ssz2.SizedObjectSSZ  = (*BuilderPQRegistrationRequest)(nil)

	_ EncodableHashableSSZ = (*ValidatorPQRegistration)(nil)
	_ ssz2.SizedObjectSSZ  = (*ValidatorPQRegistration)(nil)

	_ EncodableHashableSSZ = (*BuilderPQRegistration)(nil)
	_ ssz2.SizedObjectSSZ  = (*BuilderPQRegistration)(nil)
)

const (
	SizeValidatorPQRegistrationRequest = length.Addr + length.Bytes48 + length.Bytes72
	SizeBuilderPQRegistrationRequest   = length.Addr + length.Bytes48 + length.Bytes36
	SizeValidatorPQRegistration        = 8 + length.Bytes72
	SizeBuilderPQRegistration          = length.Bytes48 + length.Bytes36
)

type ValidatorPQRegistrationRequest struct {
	SourceAddress   common.Address `json:"source_address"`
	ValidatorPubkey common.Bytes48 `json:"validator_pubkey"`
	PQData          common.Bytes72 `json:"pq_data"`
}

func (p *ValidatorPQRegistrationRequest) EncodingSizeSSZ() int {
	return SizeValidatorPQRegistrationRequest
}

func (p *ValidatorPQRegistrationRequest) EncodeSSZ(buf []byte) ([]byte, error) {
	return ssz2.MarshalSSZ(buf, p.SourceAddress[:], p.ValidatorPubkey[:], p.PQData[:])
}

func (p *ValidatorPQRegistrationRequest) DecodeSSZ(buf []byte, version int) error {
	return ssz2.UnmarshalSSZ(buf, version, p.SourceAddress[:], p.ValidatorPubkey[:], p.PQData[:])
}

func (p *ValidatorPQRegistrationRequest) Clone() clonable.Clonable {
	return &ValidatorPQRegistrationRequest{}
}

func (p *ValidatorPQRegistrationRequest) HashSSZ() ([32]byte, error) {
	return merkle_tree.HashTreeRoot(p.SourceAddress[:], p.ValidatorPubkey[:], p.PQData[:])
}

func (p *ValidatorPQRegistrationRequest) Static() bool {
	return true
}

type BuilderPQRegistrationRequest struct {
	SourceAddress common.Address `json:"source_address"`
	BuilderPubkey common.Bytes48 `json:"builder_pubkey"`
	PQData        common.Bytes36 `json:"pq_data"`
}

func (p *BuilderPQRegistrationRequest) EncodingSizeSSZ() int {
	return SizeBuilderPQRegistrationRequest
}

func (p *BuilderPQRegistrationRequest) EncodeSSZ(buf []byte) ([]byte, error) {
	return ssz2.MarshalSSZ(buf, p.SourceAddress[:], p.BuilderPubkey[:], p.PQData[:])
}

func (p *BuilderPQRegistrationRequest) DecodeSSZ(buf []byte, version int) error {
	return ssz2.UnmarshalSSZ(buf, version, p.SourceAddress[:], p.BuilderPubkey[:], p.PQData[:])
}

func (p *BuilderPQRegistrationRequest) Clone() clonable.Clonable {
	return &BuilderPQRegistrationRequest{}
}

func (p *BuilderPQRegistrationRequest) HashSSZ() ([32]byte, error) {
	return merkle_tree.HashTreeRoot(p.SourceAddress[:], p.BuilderPubkey[:], p.PQData[:])
}

func (p *BuilderPQRegistrationRequest) Static() bool {
	return true
}

type ValidatorPQRegistration struct {
	ValidatorIndex uint64         `json:"validator_index,string"`
	PQData         common.Bytes72 `json:"pq_data"`
}

func (p *ValidatorPQRegistration) EncodingSizeSSZ() int {
	return SizeValidatorPQRegistration
}

func (p *ValidatorPQRegistration) EncodeSSZ(buf []byte) ([]byte, error) {
	return ssz2.MarshalSSZ(buf, &p.ValidatorIndex, p.PQData[:])
}

func (p *ValidatorPQRegistration) DecodeSSZ(buf []byte, version int) error {
	return ssz2.UnmarshalSSZ(buf, version, &p.ValidatorIndex, p.PQData[:])
}

func (p *ValidatorPQRegistration) Clone() clonable.Clonable {
	return &ValidatorPQRegistration{}
}

func (p *ValidatorPQRegistration) HashSSZ() ([32]byte, error) {
	return merkle_tree.HashTreeRoot(&p.ValidatorIndex, p.PQData[:])
}

func (p *ValidatorPQRegistration) Static() bool {
	return true
}

type BuilderPQRegistration struct {
	BuilderPubkey common.Bytes48 `json:"builder_pubkey"`
	PQData        common.Bytes36 `json:"pq_data"`
}

func (p *BuilderPQRegistration) EncodingSizeSSZ() int {
	return SizeBuilderPQRegistration
}

func (p *BuilderPQRegistration) EncodeSSZ(buf []byte) ([]byte, error) {
	return ssz2.MarshalSSZ(buf, p.BuilderPubkey[:], p.PQData[:])
}

func (p *BuilderPQRegistration) DecodeSSZ(buf []byte, version int) error {
	return ssz2.UnmarshalSSZ(buf, version, p.BuilderPubkey[:], p.PQData[:])
}

func (p *BuilderPQRegistration) Clone() clonable.Clonable {
	return &BuilderPQRegistration{}
}

func (p *BuilderPQRegistration) HashSSZ() ([32]byte, error) {
	return merkle_tree.HashTreeRoot(p.BuilderPubkey[:], p.PQData[:])
}

func (p *BuilderPQRegistration) Static() bool {
	return true
}

func NewValidatorPQRegistrationList(limit uint64) *ListSSZ[*ValidatorPQRegistration] {
	return NewStaticProgressiveListSSZWithDecodeLimit[*ValidatorPQRegistration](int(limit), SizeValidatorPQRegistration)
}

func NewBuilderPQRegistrationList(limit uint64) *ListSSZ[*BuilderPQRegistration] {
	return NewStaticProgressiveListSSZWithDecodeLimit[*BuilderPQRegistration](int(limit), SizeBuilderPQRegistration)
}

// PQRegistrations is the pair of PQ registration lists of a Heze state.
type PQRegistrations struct {
	Validators *ListSSZ[*ValidatorPQRegistration]
	Builders   *ListSSZ[*BuilderPQRegistration]
}

func NewPQRegistrations(validatorLimit, builderLimit uint64) *PQRegistrations {
	return &PQRegistrations{
		Validators: NewValidatorPQRegistrationList(validatorLimit),
		Builders:   NewBuilderPQRegistrationList(builderLimit),
	}
}

func (p *PQRegistrations) EncodeSSZ(buf []byte) ([]byte, error) {
	return ssz2.MarshalSSZ(buf, p.Validators, p.Builders)
}

func (p *PQRegistrations) DecodeSSZ(buf []byte, version int) error {
	return ssz2.UnmarshalSSZStrict(buf, version, p.Validators, p.Builders)
}

// First byte of a PQRegistrations table row; the rest of the row is zstd-compressed.
const (
	// PQRegistrationsRowFull holds the SSZ of both lists.
	PQRegistrationsRowFull byte = 1
	// PQRegistrationsRowDiff holds the changes against the previous row.
	PQRegistrationsRowDiff byte = 2
)

// The decoder keeps the zstd checksum check on: compress.DecodeZstdIfNeed ignores checksums and would accept rows
// with flipped bits.
var pqRegistrationsRowDecoder = sync.OnceValue(func() *zstd.Decoder {
	d, err := zstd.NewReader(nil, zstd.WithDecoderMaxMemory(1<<30))
	if err != nil {
		panic(err)
	}
	return d
})

// DecompressPQRegistrationsRow returns the payload of a stored row, without its kind byte.
func DecompressPQRegistrationsRow(row []byte) ([]byte, error) {
	if len(row) == 0 {
		return nil, errors.New("empty PQ registrations row")
	}
	return pqRegistrationsRowDecoder().DecodeAll(row[1:], nil)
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
	switch row[0] {
	case PQRegistrationsRowFull:
		return CheckFullPQRegistrationsRow(row, validatorLimit, builderLimit)
	case PQRegistrationsRowDiff:
		return checkPQRegistrationsDiffRow(row, validatorLimit, builderLimit)
	default:
		return fmt.Errorf("unknown PQ registrations row kind %d", row[0])
	}
}

func checkPQRegistrationsDiffRow(row []byte, validatorLimit, builderLimit uint64) error {
	payload, err := DecompressPQRegistrationsRow(row)
	if err != nil {
		return fmt.Errorf("decompress PQ registrations diff row: %w", err)
	}
	_, _, rest, err := ParsePQListDiff(payload, SizeValidatorPQRegistration, int(validatorLimit))
	if err != nil {
		return err
	}
	if _, _, rest, err = ParsePQListDiff(rest, SizeBuilderPQRegistration, int(builderLimit)); err != nil {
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
// It accepts exactly the payloads that NewPQRegistrations(validatorLimit, builderLimit).DecodeSSZ accepts.
func SplitPQRegistrations(ssz []byte, validatorLimit, builderLimit uint64) (validators, builders []byte, err error) {
	if len(ssz) < 8 || binary.LittleEndian.Uint32(ssz) != 8 {
		return nil, nil, errors.New("invalid PQ registrations encoding")
	}
	mid := uint64(binary.LittleEndian.Uint32(ssz[4:]))
	if mid < 8 || mid > uint64(len(ssz)) {
		return nil, nil, fmt.Errorf("invalid PQ registrations offset %d", mid)
	}
	validators, builders = ssz[8:mid], ssz[mid:]
	if len(validators)%SizeValidatorPQRegistration != 0 || len(builders)%SizeBuilderPQRegistration != 0 {
		return nil, nil, fmt.Errorf("invalid PQ registrations list lengths %d and %d", len(validators), len(builders))
	}
	if nv, nb := uint64(len(validators)/SizeValidatorPQRegistration), uint64(len(builders)/SizeBuilderPQRegistration); nv > validatorLimit || nb > builderLimit {
		return nil, nil, fmt.Errorf("PQ registrations hold %d validators and %d builders, limits %d and %d", nv, nb, validatorLimit, builderLimit)
	}
	return validators, builders, nil
}
