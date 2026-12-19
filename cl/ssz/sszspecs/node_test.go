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

package sszspecs

import (
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"math/big"
	"slices"
	"strconv"

	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/merkle_tree"
	ssz2 "github.com/erigontech/erigon/cl/ssz"
	"github.com/erigontech/erigon/common/clonable"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/ssz"
)

type typeDescriptor struct {
	Kind         string            `json:"kind"`
	Bits         int               `json:"bits"`
	Length       int               `json:"length"`
	Limit        *uint64           `json:"limit"`
	ElementType  *typeDescriptor   `json:"elementType"`
	Fields       []fieldDescriptor `json:"fields"`
	ActiveFields []int             `json:"activeFields"`
	Options      []unionOption     `json:"options"`
}

type fieldDescriptor struct {
	Name string         `json:"name"`
	Type typeDescriptor `json:"type"`
}

type unionOption struct {
	Selector int            `json:"selector"`
	Type     typeDescriptor `json:"type"`
}

func (d *typeDescriptor) isBasic() bool {
	switch d.Kind {
	case "Boolean", "Byte", "Uint8", "Uint16", "Uint32", "Uint64", "Uint128", "Uint256":
		return true
	}
	return false
}

func (d *typeDescriptor) isStatic() bool {
	switch d.Kind {
	case "BitVector", "ByteVector":
		return true
	case "Vector":
		return d.ElementType.isStatic()
	case "Container", "ProgressiveContainer":
		for i := range d.Fields {
			if !d.Fields[i].Type.isStatic() {
				return false
			}
		}
		return true
	}
	return d.isBasic()
}

func (d *typeDescriptor) fixedSize() int {
	switch d.Kind {
	case "Boolean":
		return 1
	case "BitVector":
		return (d.Length + 7) / 8
	case "ByteVector":
		return d.Length
	case "Vector":
		return d.Length * d.ElementType.fixedSize()
	case "Container", "ProgressiveContainer":
		size := 0
		for i := range d.Fields {
			size += d.Fields[i].Type.fixedSize()
		}
		return size
	}
	return d.Bits / 8
}

func (d *typeDescriptor) limitOr(fallback uint64) uint64 {
	if d.Limit == nil {
		return fallback
	}
	return *d.Limit
}

// node is a runtime-typed SSZ value whose codec and hashing delegate to
// Erigon's SSZ building blocks wherever Erigon has one for the kind.
type node interface {
	ssz2.HashableSizedObjectSSZ
	ssz.StrictUnmarshaler
	jsonValue() any
}

func newNode(d *typeDescriptor) (node, error) {
	switch d.Kind {
	case "Boolean":
		return &boolNode{}, nil
	case "Uint64":
		return &uint64Node{}, nil
	case "Byte", "Uint8", "Uint16", "Uint32", "Uint128", "Uint256":
		return &uintNode{desc: d, data: make([]byte, d.Bits/8)}, nil
	case "BitVector":
		return &bitVectorNode{desc: d, bits: solid.NewBitVector(d.Length)}, nil
	case "BitList":
		return &bitListNode{limit: d.limitOr(0)}, nil
	case "ProgressiveBitList":
		return &bitListNode{limit: d.limitOr(math.MaxInt), progressive: true}, nil
	case "ByteVector":
		return &byteVectorNode{data: make([]byte, d.Length)}, nil
	case "ByteList":
		return &byteListNode{list: solid.NewByteListSSZ(d.limitOr(0))}, nil
	case "Vector":
		if d.Length == 0 {
			return nil, errors.New("zero-length vector")
		}
		return &vectorNode{desc: d}, nil
	case "List":
		if d.ElementType.Kind == "Byte" {
			return &byteListNode{list: solid.NewByteListSSZ(d.limitOr(0))}, nil
		}
		return &listNode{desc: d, limit: d.limitOr(0)}, nil
	case "ProgressiveList":
		if d.ElementType.Kind == "Byte" {
			return &byteListNode{list: solid.NewByteListSSZ(d.limitOr(math.MaxUint64)), progressive: true}, nil
		}
		return &listNode{desc: d, limit: d.limitOr(math.MaxUint64), progressive: true}, nil
	case "Container", "ProgressiveContainer":
		return newContainerNode(d)
	case "CompatibleUnion":
		return &unionNode{desc: d}, nil
	}
	return nil, fmt.Errorf("unsupported kind %q", d.Kind)
}

func mustNewNode(d *typeDescriptor) node {
	n, err := newNode(d)
	if err != nil {
		panic(err)
	}
	return n
}

func hexValue(b []byte) string {
	return "0x" + hex.EncodeToString(b)
}

type boolNode struct{ value bool }

func (*boolNode) Static() bool               { return true }
func (*boolNode) EncodingSizeSSZ() int       { return 1 }
func (n *boolNode) Clone() clonable.Clonable { return &boolNode{} }
func (n *boolNode) jsonValue() any           { return n.value }

func (n *boolNode) EncodeSSZ(dst []byte) ([]byte, error) {
	return ssz2.MarshalSSZ(dst, n.value)
}

func (n *boolNode) DecodeSSZ(buf []byte, version int) error {
	return ssz2.UnmarshalSSZ(buf, version, &n.value)
}

func (n *boolNode) DecodeSSZStrict(buf []byte, version int) error {
	return ssz2.UnmarshalSSZStrict(buf, version, &n.value)
}

func (n *boolNode) HashSSZ() ([32]byte, error) {
	var root [32]byte
	if n.value {
		root[0] = 1
	}
	return root, nil
}

type uintNode struct {
	desc *typeDescriptor
	data []byte
}

func (*uintNode) Static() bool               { return true }
func (n *uintNode) EncodingSizeSSZ() int     { return len(n.data) }
func (n *uintNode) Clone() clonable.Clonable { return mustNewNode(n.desc) }

func (n *uintNode) EncodeSSZ(dst []byte) ([]byte, error) {
	return ssz2.MarshalSSZ(dst, n.data)
}

func (n *uintNode) DecodeSSZ(buf []byte, version int) error {
	return ssz2.UnmarshalSSZ(buf, version, n.data)
}

func (n *uintNode) DecodeSSZStrict(buf []byte, version int) error {
	return ssz2.UnmarshalSSZStrict(buf, version, n.data)
}

func (n *uintNode) HashSSZ() ([32]byte, error) {
	var root [32]byte
	copy(root[:], n.data)
	return root, nil
}

func (n *uintNode) jsonValue() any {
	if n.desc.Kind == "Byte" {
		return hexValue(n.data)
	}
	bigEndian := slices.Clone(n.data)
	slices.Reverse(bigEndian)
	return new(big.Int).SetBytes(bigEndian).String()
}

// uint64Node uses the uint64 schema branches that Caplin's containers use.
type uint64Node struct{ value uint64 }

func (*uint64Node) Static() bool                 { return true }
func (*uint64Node) EncodingSizeSSZ() int         { return 8 }
func (*uint64Node) Clone() clonable.Clonable     { return &uint64Node{} }
func (n *uint64Node) HashSSZ() ([32]byte, error) { return merkle_tree.Uint64Root(n.value), nil }
func (n *uint64Node) jsonValue() any             { return strconv.FormatUint(n.value, 10) }

func (n *uint64Node) EncodeSSZ(dst []byte) ([]byte, error) {
	return ssz2.MarshalSSZ(dst, n.value)
}

func (n *uint64Node) DecodeSSZ(buf []byte, version int) error {
	return ssz2.UnmarshalSSZ(buf, version, &n.value)
}

func (n *uint64Node) DecodeSSZStrict(buf []byte, version int) error {
	return ssz2.UnmarshalSSZStrict(buf, version, &n.value)
}

type bitVectorNode struct {
	desc *typeDescriptor
	bits *solid.BitVector
}

func (*bitVectorNode) Static() bool                 { return true }
func (n *bitVectorNode) EncodingSizeSSZ() int       { return n.bits.EncodingSizeSSZ() }
func (n *bitVectorNode) Clone() clonable.Clonable   { return mustNewNode(n.desc) }
func (n *bitVectorNode) HashSSZ() ([32]byte, error) { return n.bits.HashSSZ() }

func (n *bitVectorNode) EncodeSSZ(dst []byte) ([]byte, error) {
	enc, err := n.bits.EncodeSSZ(nil)
	if err != nil {
		return nil, err
	}
	return append(dst, enc...), nil
}

func (n *bitVectorNode) DecodeSSZ(buf []byte, version int) error {
	return n.bits.DecodeSSZ(buf, version)
}

func (n *bitVectorNode) DecodeSSZStrict(buf []byte, version int) error {
	return n.DecodeSSZ(buf, version)
}

func (n *bitVectorNode) jsonValue() any {
	enc, _ := n.bits.EncodeSSZ(nil)
	return hexValue(enc)
}

type bitListNode struct {
	limit       uint64
	progressive bool
	bits        *solid.BitList
}

func (*bitListNode) Static() bool { return false }

func (n *bitListNode) Clone() clonable.Clonable {
	return &bitListNode{limit: n.limit, progressive: n.progressive}
}

func (n *bitListNode) EncodingSizeSSZ() int { return n.bits.EncodingSizeSSZ() }

func (n *bitListNode) EncodeSSZ(dst []byte) ([]byte, error) {
	return n.bits.EncodeSSZ(dst)
}

func (n *bitListNode) DecodeSSZ(buf []byte, version int) error {
	n.bits = solid.NewBitList(0, int(min(n.limit, math.MaxInt)))
	return n.bits.DecodeSSZ(buf, version)
}

func (n *bitListNode) DecodeSSZStrict(buf []byte, version int) error {
	return n.DecodeSSZ(buf, version)
}

func (n *bitListNode) HashSSZ() ([32]byte, error) {
	if n.progressive {
		return n.bits.HashSSZProgressive()
	}
	return n.bits.HashSSZ()
}

func (n *bitListNode) jsonValue() any { return hexValue(n.bits.Bytes()) }

type byteVectorNode struct{ data []byte }

func (*byteVectorNode) Static() bool           { return true }
func (n *byteVectorNode) EncodingSizeSSZ() int { return len(n.data) }
func (n *byteVectorNode) Clone() clonable.Clonable {
	return &byteVectorNode{data: make([]byte, len(n.data))}
}
func (n *byteVectorNode) jsonValue() any { return hexValue(n.data) }

func (n *byteVectorNode) EncodeSSZ(dst []byte) ([]byte, error) {
	return ssz2.MarshalSSZ(dst, n.data)
}

func (n *byteVectorNode) DecodeSSZ(buf []byte, version int) error {
	return ssz2.UnmarshalSSZ(buf, version, n.data)
}

func (n *byteVectorNode) DecodeSSZStrict(buf []byte, version int) error {
	return ssz2.UnmarshalSSZStrict(buf, version, n.data)
}

func (n *byteVectorNode) HashSSZ() ([32]byte, error) {
	if len(n.data) <= 32 {
		var root [32]byte
		copy(root[:], n.data)
		return root, nil
	}
	return merkle_tree.BytesRoot(n.data)
}

type byteListNode struct {
	list        *solid.ByteListSSZ
	progressive bool
}

func (*byteListNode) Static() bool           { return false }
func (n *byteListNode) EncodingSizeSSZ() int { return n.list.EncodingSizeSSZ() }
func (n *byteListNode) jsonValue() any       { return hexValue(n.list.Bytes()) }

func (n *byteListNode) Clone() clonable.Clonable {
	return &byteListNode{list: n.list.Clone().(*solid.ByteListSSZ), progressive: n.progressive}
}

func (n *byteListNode) EncodeSSZ(dst []byte) ([]byte, error) {
	return n.list.EncodeSSZ(dst)
}

func (n *byteListNode) DecodeSSZ(buf []byte, version int) error {
	return n.list.DecodeSSZ(buf, version)
}

func (n *byteListNode) DecodeSSZStrict(buf []byte, version int) error {
	return n.list.DecodeSSZ(buf, version)
}

func (n *byteListNode) HashSSZ() ([32]byte, error) {
	if n.progressive {
		return n.list.HashSSZProgressive()
	}
	return n.list.HashSSZ()
}

// sequence holds the elements shared by vectors and lists.
type sequence struct {
	elem  *typeDescriptor
	items []node
}

func (s *sequence) schema() []any {
	schema := make([]any, len(s.items))
	for i, item := range s.items {
		schema[i] = item
	}
	return schema
}

func (s *sequence) encodingSize() int {
	size := 0
	for _, item := range s.items {
		size += item.EncodingSizeSSZ()
		if !s.elem.isStatic() {
			size += 4
		}
	}
	return size
}

func (s *sequence) decode(buf []byte, version int, count int) error {
	s.items = make([]node, count)
	for i := range s.items {
		s.items[i] = mustNewNode(s.elem)
	}
	return ssz2.UnmarshalSSZStrict(buf, version, s.schema()...)
}

func (s *sequence) encode(dst []byte) ([]byte, error) {
	if len(s.items) == 0 {
		return dst, nil
	}
	return ssz2.MarshalSSZ(dst, s.schema()...)
}

func (s *sequence) chunks() ([][32]byte, error) {
	if s.elem.isBasic() {
		packed := make([]byte, 0, len(s.items)*s.elem.fixedSize())
		for _, item := range s.items {
			var err error
			if packed, err = item.EncodeSSZ(packed); err != nil {
				return nil, err
			}
		}
		chunks := make([][32]byte, (len(packed)+31)/32)
		for i := range packed {
			chunks[i/32][i%32] = packed[i]
		}
		return chunks, nil
	}
	chunks := make([][32]byte, len(s.items))
	for i, item := range s.items {
		var err error
		if chunks[i], err = item.HashSSZ(); err != nil {
			return nil, err
		}
	}
	return chunks, nil
}

func (s *sequence) chunkLimit(count uint64) uint64 {
	if s.elem.isBasic() {
		return (count*uint64(s.elem.fixedSize()) + 31) / 32
	}
	return count
}

func (s *sequence) jsonValue() any {
	values := make([]any, len(s.items))
	for i, item := range s.items {
		values[i] = item.jsonValue()
	}
	return values
}

type vectorNode struct {
	desc *typeDescriptor
	sequence
}

func (n *vectorNode) Static() bool                         { return n.desc.isStatic() }
func (n *vectorNode) Clone() clonable.Clonable             { return mustNewNode(n.desc) }
func (n *vectorNode) EncodeSSZ(dst []byte) ([]byte, error) { return n.encode(dst) }

func (n *vectorNode) EncodingSizeSSZ() int {
	if n.desc.isStatic() {
		return n.desc.fixedSize()
	}
	return n.encodingSize()
}

func (n *vectorNode) DecodeSSZ(buf []byte, version int) error {
	return n.DecodeSSZStrict(buf, version)
}

func (n *vectorNode) DecodeSSZStrict(buf []byte, version int) error {
	n.elem = n.desc.ElementType
	return n.decode(buf, version, n.desc.Length)
}

func (n *vectorNode) HashSSZ() ([32]byte, error) {
	chunks, err := n.chunks()
	if err != nil {
		return [32]byte{}, err
	}
	return merkle_tree.MerkleizeVector(chunks, n.chunkLimit(uint64(n.desc.Length)))
}

type listNode struct {
	desc        *typeDescriptor
	limit       uint64
	progressive bool
	sequence
}

func (*listNode) Static() bool                           { return false }
func (n *listNode) EncodingSizeSSZ() int                 { return n.encodingSize() }
func (n *listNode) Clone() clonable.Clonable             { return mustNewNode(n.desc) }
func (n *listNode) EncodeSSZ(dst []byte) ([]byte, error) { return n.encode(dst) }

func (n *listNode) DecodeSSZ(buf []byte, version int) error {
	return n.DecodeSSZStrict(buf, version)
}

func (n *listNode) DecodeSSZStrict(buf []byte, version int) error {
	n.elem = n.desc.ElementType
	var raw []*rawElement
	var err error
	if n.elem.isStatic() {
		raw, err = ssz.DecodeStaticListStrict[*rawElement](buf, 0, uint32(len(buf)), uint32(n.elem.fixedSize()), n.limit, version)
	} else {
		raw, err = ssz.DecodeDynamicListStrict[*rawElement](buf, 0, uint32(len(buf)), n.limit, version)
	}
	if err != nil {
		return err
	}
	n.items = make([]node, len(raw))
	for i := range raw {
		n.items[i] = mustNewNode(n.elem)
		if err := n.items[i].DecodeSSZStrict(raw[i].data, version); err != nil {
			return err
		}
	}
	return nil
}

// rawElement keeps an element's bytes, so a list's offsets and limit are checked by
// common/ssz before the runner decodes the element into its runtime type.
type rawElement struct{ data []byte }

func (*rawElement) Clone() clonable.Clonable { return &rawElement{} }

func (e *rawElement) DecodeSSZ(buf []byte, _ int) error {
	e.data = buf
	return nil
}

func (n *listNode) HashSSZ() ([32]byte, error) {
	if !n.progressive && !n.elem.isBasic() {
		return merkle_tree.ListObjectSSZRoot(n.items, n.limit)
	}
	chunks, err := n.chunks()
	if err != nil {
		return [32]byte{}, err
	}
	if n.progressive {
		return merkle_tree.ProgressiveListRoot(chunks, uint64(len(n.items)))
	}
	root, err := merkle_tree.MerkleizeVector(chunks, n.chunkLimit(n.limit))
	if err != nil {
		return [32]byte{}, err
	}
	length := merkle_tree.Uint64Root(uint64(len(n.items)))
	return crypto.Sha256(root[:], length[:]), nil
}

type containerNode struct {
	desc   *typeDescriptor
	fields []node
}

func newContainerNode(d *typeDescriptor) (*containerNode, error) {
	if len(d.Fields) == 0 {
		return nil, errors.New("container without fields")
	}
	n := &containerNode{desc: d, fields: make([]node, len(d.Fields))}
	for i := range d.Fields {
		var err error
		if n.fields[i], err = newNode(&d.Fields[i].Type); err != nil {
			return nil, err
		}
	}
	return n, nil
}

func (n *containerNode) Static() bool             { return n.desc.isStatic() }
func (n *containerNode) Clone() clonable.Clonable { return mustNewNode(n.desc) }

func (n *containerNode) schema() []any {
	schema := make([]any, len(n.fields))
	for i, field := range n.fields {
		schema[i] = field
	}
	return schema
}

func (n *containerNode) EncodingSizeSSZ() int {
	size := 0
	for i, field := range n.fields {
		size += field.EncodingSizeSSZ()
		if !n.desc.Fields[i].Type.isStatic() {
			size += 4
		}
	}
	return size
}

func (n *containerNode) EncodeSSZ(dst []byte) ([]byte, error) {
	return ssz2.MarshalSSZ(dst, n.schema()...)
}

func (n *containerNode) DecodeSSZ(buf []byte, version int) error {
	return ssz2.UnmarshalSSZ(buf, version, n.schema()...)
}

func (n *containerNode) DecodeSSZStrict(buf []byte, version int) error {
	return ssz2.UnmarshalSSZStrict(buf, version, n.schema()...)
}

func (n *containerNode) HashSSZ() ([32]byte, error) {
	if n.desc.Kind == "ProgressiveContainer" {
		active := make([]bool, len(n.desc.ActiveFields))
		for i, bit := range n.desc.ActiveFields {
			active[i] = bit == 1
		}
		return merkle_tree.ProgressiveContainerRoot(active, n.schema()...)
	}
	return merkle_tree.HashTreeRoot(n.schema()...)
}

func (n *containerNode) jsonValue() any {
	values := make(map[string]any, len(n.fields))
	for i, field := range n.fields {
		values[n.desc.Fields[i].Name] = field.jsonValue()
	}
	return values
}

var (
	errNoSelector      = errors.New("union without selector")
	errUnknownSelector = errors.New("unknown union selector")
)

// unionNode implements EIP-8016 CompatibleUnion, which Erigon has no type for.
type unionNode struct {
	desc     *typeDescriptor
	selector int
	data     node
}

func (*unionNode) Static() bool               { return false }
func (n *unionNode) Clone() clonable.Clonable { return &unionNode{desc: n.desc} }
func (n *unionNode) EncodingSizeSSZ() int     { return 1 + n.data.EncodingSizeSSZ() }

func (n *unionNode) EncodeSSZ(dst []byte) ([]byte, error) {
	return n.data.EncodeSSZ(append(dst, byte(n.selector)))
}

func (n *unionNode) DecodeSSZ(buf []byte, version int) error {
	return n.DecodeSSZStrict(buf, version)
}

func (n *unionNode) DecodeSSZStrict(buf []byte, version int) error {
	if len(buf) == 0 {
		return errNoSelector
	}
	n.selector = int(buf[0])
	for i := range n.desc.Options {
		if n.desc.Options[i].Selector != n.selector {
			continue
		}
		data, err := newNode(&n.desc.Options[i].Type)
		if err != nil {
			return err
		}
		n.data = data
		return data.DecodeSSZStrict(buf[1:], version)
	}
	return fmt.Errorf("%w %d", errUnknownSelector, n.selector)
}

func (n *unionNode) HashSSZ() ([32]byte, error) {
	root, err := n.data.HashSSZ()
	if err != nil {
		return [32]byte{}, err
	}
	var selector [32]byte
	selector[0] = byte(n.selector)
	return crypto.Sha256(root[:], selector[:]), nil
}

func (n *unionNode) jsonValue() any {
	return map[string]any{"selector": fmt.Sprint(n.selector), "data": n.data.jsonValue()}
}
