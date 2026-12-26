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
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"

	"github.com/erigontech/erigon/cl/merkle_tree"
	"github.com/erigontech/erigon/common/clonable"
	commonmath "github.com/erigontech/erigon/common/math"
	"github.com/erigontech/erigon/common/ssz"
)

const (
	DefaultAttestingSetEpochs = 3
	DefaultAttestingSetLimit  = 16384

	attestingSetFixedSize = 8 + 4 + 4 + 8
)

type AttestingSetIndices struct {
	indices []uint64
	limit   int
}

func NewAttestingSetIndices(limit int, values ...uint64) *AttestingSetIndices {
	return &AttestingSetIndices{
		indices: slices.Clone(values),
		limit:   limit,
	}
}

func (a *AttestingSetIndices) Length() int {
	if a == nil {
		return 0
	}
	return len(a.indices)
}

func (a *AttestingSetIndices) Limit() int {
	if a == nil || a.limit == 0 {
		return DefaultAttestingSetLimit
	}
	return a.limit
}

func (a *AttestingSetIndices) Get(index int) uint64 {
	return a.indices[index]
}

func (a *AttestingSetIndices) Set(index int, value uint64) {
	a.indices[index] = value
}

func (a *AttestingSetIndices) Append(value uint64) {
	a.indices = append(a.indices, value)
}

func (a *AttestingSetIndices) Values() []uint64 {
	if a == nil {
		return nil
	}
	return a.indices
}

func (a *AttestingSetIndices) Contains(value uint64) bool {
	if a == nil {
		return false
	}
	return slices.Contains(a.indices, value)
}

func (a *AttestingSetIndices) Clear() {
	a.indices = a.indices[:0]
}

func (a *AttestingSetIndices) Copy() *AttestingSetIndices {
	if a == nil {
		return NewAttestingSetIndices(DefaultAttestingSetLimit)
	}
	return &AttestingSetIndices{
		indices: slices.Clone(a.indices),
		limit:   a.Limit(),
	}
}

func (a *AttestingSetIndices) CopyTo(dst *AttestingSetIndices) {
	dst.indices = append(dst.indices[:0], a.indices...)
	dst.limit = a.Limit()
}

func (a *AttestingSetIndices) Static() bool {
	return false
}

func (a *AttestingSetIndices) EncodingSizeSSZ() int {
	return a.Length() * 8
}

func (a *AttestingSetIndices) EncodeSSZ(buf []byte) ([]byte, error) {
	if a.Length() > a.Limit() {
		return nil, fmt.Errorf("attesting set indices length %d exceeds limit %d", a.Length(), a.Limit())
	}
	for _, v := range a.indices {
		buf = binary.LittleEndian.AppendUint64(buf, v)
	}
	return buf, nil
}

func (a *AttestingSetIndices) DecodeSSZ(buf []byte, _ int) error {
	if len(buf)%8 != 0 {
		return fmt.Errorf("invalid attesting set indices byte length %d", len(buf))
	}
	count := len(buf) / 8
	if count > a.Limit() {
		return fmt.Errorf("attesting set indices length %d exceeds limit %d", count, a.Limit())
	}
	a.indices = make([]uint64, count)
	for i := range a.indices {
		a.indices[i] = binary.LittleEndian.Uint64(buf[i*8:])
	}
	return nil
}

func (a *AttestingSetIndices) HashSSZ() ([32]byte, error) {
	if a.Length() > a.Limit() {
		return [32]byte{}, fmt.Errorf("attesting set indices length %d exceeds limit %d", a.Length(), a.Limit())
	}
	packed := make([]byte, a.Length()*8)
	for i, v := range a.indices {
		binary.LittleEndian.PutUint64(packed[i*8:], v)
	}
	return merkle_tree.ProgressiveBasicListRoot(packed, uint64(a.Length()))
}

func (a *AttestingSetIndices) Clone() clonable.Clonable {
	return NewAttestingSetIndices(a.Limit())
}

func (a *AttestingSetIndices) MarshalJSON() ([]byte, error) {
	strs := make([]string, a.Length())
	for i, v := range a.indices {
		strs[i] = strconv.FormatUint(v, 10)
	}
	return json.Marshal(strs)
}

func (a *AttestingSetIndices) UnmarshalJSON(data []byte) error {
	values, err := unmarshalUint64StringsJSON(data)
	if err != nil {
		return err
	}
	if len(values) > a.Limit() {
		return fmt.Errorf("attesting set indices length %d exceeds limit %d", len(values), a.Limit())
	}
	a.indices = values
	return nil
}

type AttestingSet struct {
	Epoch               uint64               `json:"epoch,string"`
	Core                *AttestingSetIndices `json:"core"`
	Orbit               *AttestingSetIndices `json:"orbit"`
	OrbitCandidateCount uint64               `json:"orbit_candidate_count,string"`
}

func NewAttestingSet(epoch uint64, core, orbit *AttestingSetIndices, orbitCandidateCount uint64) *AttestingSet {
	if core == nil {
		core = NewAttestingSetIndices(DefaultAttestingSetLimit)
	}
	if orbit == nil {
		orbit = NewAttestingSetIndices(DefaultAttestingSetLimit)
	}
	return &AttestingSet{
		Epoch:               epoch,
		Core:                core,
		Orbit:               orbit,
		OrbitCandidateCount: orbitCandidateCount,
	}
}

func (a *AttestingSet) coreList() *AttestingSetIndices {
	if a.Core == nil {
		return NewAttestingSetIndices(DefaultAttestingSetLimit)
	}
	return a.Core
}

func (a *AttestingSet) orbitList() *AttestingSetIndices {
	if a.Orbit == nil {
		return NewAttestingSetIndices(DefaultAttestingSetLimit)
	}
	return a.Orbit
}

func (a *AttestingSet) Copy() *AttestingSet {
	if a == nil {
		return NewAttestingSet(0, nil, nil, 0)
	}
	return &AttestingSet{
		Epoch:               a.Epoch,
		Core:                a.Core.Copy(),
		Orbit:               a.Orbit.Copy(),
		OrbitCandidateCount: a.OrbitCandidateCount,
	}
}

func (a *AttestingSet) Static() bool {
	return false
}

func (a *AttestingSet) EncodingSizeSSZ() int {
	return attestingSetFixedSize + a.Core.EncodingSizeSSZ() + a.Orbit.EncodingSizeSSZ()
}

func (a *AttestingSet) EncodeSSZ(buf []byte) ([]byte, error) {
	core := a.coreList()
	orbit := a.orbitList()
	coreSize := core.EncodingSizeSSZ()
	if coreSize > math.MaxUint32-attestingSetFixedSize {
		return nil, fmt.Errorf("attesting set core size %d overflows offset", coreSize)
	}
	coreOffset := uint32(attestingSetFixedSize)
	orbitOffset := coreOffset + uint32(coreSize)

	buf = binary.LittleEndian.AppendUint64(buf, a.Epoch)
	buf = binary.LittleEndian.AppendUint32(buf, coreOffset)
	buf = binary.LittleEndian.AppendUint32(buf, orbitOffset)
	buf = binary.LittleEndian.AppendUint64(buf, a.OrbitCandidateCount)

	var err error
	buf, err = core.EncodeSSZ(buf)
	if err != nil {
		return nil, err
	}
	return orbit.EncodeSSZ(buf)
}

func (a *AttestingSet) DecodeSSZ(buf []byte, version int) error {
	if len(buf) < attestingSetFixedSize {
		return ssz.ErrLowBufferSize
	}
	epoch := binary.LittleEndian.Uint64(buf[0:8])
	coreOffset := uint64(binary.LittleEndian.Uint32(buf[8:12]))
	orbitOffset := uint64(binary.LittleEndian.Uint32(buf[12:16]))
	orbitCandidateCount := binary.LittleEndian.Uint64(buf[16:24])

	if coreOffset != attestingSetFixedSize || orbitOffset < coreOffset || orbitOffset > uint64(len(buf)) {
		return ssz.ErrBadOffset
	}

	core := NewAttestingSetIndices(a.Core.Limit())
	if err := core.DecodeSSZ(buf[coreOffset:orbitOffset], version); err != nil {
		return err
	}
	orbit := NewAttestingSetIndices(a.Orbit.Limit())
	if err := orbit.DecodeSSZ(buf[orbitOffset:], version); err != nil {
		return err
	}

	a.Epoch = epoch
	a.Core = core
	a.Orbit = orbit
	a.OrbitCandidateCount = orbitCandidateCount
	return nil
}

func (a *AttestingSet) HashSSZ() ([32]byte, error) {
	return merkle_tree.HashTreeRoot(a.Epoch, a.coreList(), a.orbitList(), a.OrbitCandidateCount)
}

func (a *AttestingSet) Clone() clonable.Clonable {
	return NewAttestingSet(0, NewAttestingSetIndices(a.Core.Limit()), NewAttestingSetIndices(a.Orbit.Limit()), 0)
}

func (a *AttestingSet) UnmarshalJSON(data []byte) error {
	var raw struct {
		Epoch               *uint64  `json:"epoch,string"`
		Core                []string `json:"core"`
		Orbit               []string `json:"orbit"`
		OrbitCandidateCount *uint64  `json:"orbit_candidate_count,string"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	if raw.Epoch == nil || raw.Core == nil || raw.Orbit == nil || raw.OrbitCandidateCount == nil {
		return errors.New("attesting set needs epoch, core, orbit and orbit_candidate_count")
	}
	coreJSON, err := json.Marshal(raw.Core)
	if err != nil {
		return err
	}
	orbitJSON, err := json.Marshal(raw.Orbit)
	if err != nil {
		return err
	}
	core := NewAttestingSetIndices(a.Core.Limit())
	if err := core.UnmarshalJSON(coreJSON); err != nil {
		return err
	}
	orbit := NewAttestingSetIndices(a.Orbit.Limit())
	if err := orbit.UnmarshalJSON(orbitJSON); err != nil {
		return err
	}
	a.Epoch = *raw.Epoch
	a.Core = core
	a.Orbit = orbit
	a.OrbitCandidateCount = *raw.OrbitCandidateCount
	return nil
}

type AttestingSets struct {
	sets  []*AttestingSet
	limit int
}

func NewAttestingSets(epochs, limit int) *AttestingSets {
	sets := make([]*AttestingSet, epochs)
	for i := range sets {
		sets[i] = NewAttestingSet(0, NewAttestingSetIndices(limit), NewAttestingSetIndices(limit), 0)
	}
	return &AttestingSets{sets: sets, limit: limit}
}

func (a *AttestingSets) Length() int {
	if a == nil {
		return 0
	}
	return len(a.sets)
}

func (a *AttestingSets) Limit() int {
	if a == nil || a.limit == 0 {
		return DefaultAttestingSetLimit
	}
	return a.limit
}

func (a *AttestingSets) Get(index int) *AttestingSet {
	return a.sets[index]
}

func (a *AttestingSets) Set(index int, set *AttestingSet) {
	a.sets[index] = set
}

func (a *AttestingSets) Copy() *AttestingSets {
	if a == nil {
		return NewAttestingSets(DefaultAttestingSetEpochs, DefaultAttestingSetLimit)
	}
	out := make([]*AttestingSet, len(a.sets))
	for i, set := range a.sets {
		out[i] = set.Copy()
	}
	return &AttestingSets{sets: out, limit: a.Limit()}
}

func (a *AttestingSets) CopyTo(dst *AttestingSets) {
	if len(dst.sets) != len(a.sets) {
		dst.sets = make([]*AttestingSet, len(a.sets))
	}
	dst.limit = a.Limit()
	for i, set := range a.sets {
		dst.sets[i] = set.Copy()
	}
}

func (a *AttestingSets) Static() bool {
	return false
}

func (a *AttestingSets) EncodingSizeSSZ() int {
	size := len(a.sets) * 4
	for _, set := range a.sets {
		size += set.EncodingSizeSSZ()
	}
	return size
}

func (a *AttestingSets) EncodeSSZ(buf []byte) ([]byte, error) {
	offset := uint64(len(a.sets) * 4)
	for _, set := range a.sets {
		if offset > math.MaxUint32 {
			return nil, fmt.Errorf("attesting sets offset %d overflows uint32", offset)
		}
		buf = binary.LittleEndian.AppendUint32(buf, uint32(offset))
		offset += uint64(set.EncodingSizeSSZ())
	}
	var err error
	for _, set := range a.sets {
		buf, err = set.EncodeSSZ(buf)
		if err != nil {
			return nil, err
		}
	}
	return buf, nil
}

func (a *AttestingSets) DecodeSSZ(buf []byte, version int) error {
	headerSize := uint64(len(a.sets) * 4)
	if uint64(len(buf)) < headerSize {
		return ssz.ErrLowBufferSize
	}
	if len(a.sets) == 0 {
		if len(buf) != 0 {
			return ssz.ErrTrailingBytes
		}
		return nil
	}
	offsets := make([]uint64, len(a.sets))
	for i := range offsets {
		offsets[i] = uint64(binary.LittleEndian.Uint32(buf[i*4:]))
	}
	if offsets[0] != headerSize {
		return ssz.ErrBadOffset
	}
	limit := a.Limit()
	decoded := make([]*AttestingSet, len(a.sets))
	for i := range a.sets {
		start := offsets[i]
		end := uint64(len(buf))
		if i+1 < len(offsets) {
			end = offsets[i+1]
		}
		if start > end || end > uint64(len(buf)) {
			return ssz.ErrBadOffset
		}
		set := NewAttestingSet(0, NewAttestingSetIndices(limit), NewAttestingSetIndices(limit), 0)
		if err := set.DecodeSSZ(buf[start:end], version); err != nil {
			return err
		}
		decoded[i] = set
	}
	a.sets = decoded
	return nil
}

func (a *AttestingSets) HashSSZ() ([32]byte, error) {
	chunks := make([][32]byte, len(a.sets))
	for i, set := range a.sets {
		root, err := set.HashSSZ()
		if err != nil {
			return [32]byte{}, err
		}
		chunks[i] = root
	}
	return merkle_tree.MerkleizeVector(chunks, commonmath.NextPowerOfTwo(uint64(len(a.sets))))
}

func (a *AttestingSets) Clone() clonable.Clonable {
	return NewAttestingSets(len(a.sets), a.Limit())
}

func (a *AttestingSets) MarshalJSON() ([]byte, error) {
	return json.Marshal(a.sets)
}

func (a *AttestingSets) UnmarshalJSON(data []byte) error {
	var rawSets []json.RawMessage
	if err := json.Unmarshal(data, &rawSets); err != nil {
		return err
	}
	if len(rawSets) != len(a.sets) {
		return fmt.Errorf("attesting sets length %d does not match expected %d", len(rawSets), len(a.sets))
	}
	limit := a.Limit()
	decoded := make([]*AttestingSet, len(a.sets))
	for i, rawSet := range rawSets {
		set := NewAttestingSet(0, NewAttestingSetIndices(limit), NewAttestingSetIndices(limit), 0)
		if err := set.UnmarshalJSON(rawSet); err != nil {
			return fmt.Errorf("attesting set %d: %w", i, err)
		}
		decoded[i] = set
	}
	a.sets = decoded
	return nil
}
