// Copyright 2024 The Erigon Authors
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
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/erigontech/erigon/cl/merkle_tree"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/clonable"
	"github.com/erigontech/erigon/common/ssz"
)

type EncodableHashableSSZ interface {
	ssz.EncodableSSZ
	ssz.HashableSSZ
}

type progressiveRootCache[T EncodableHashableSSZ] struct {
	owner *ListSSZ[T]
	root  atomic.Pointer[[32]byte]
	// elements is nil unless the list opted in with cacheElementRoots.
	elements *elementRoots
}

// elementRoots is shared by a list and its shallow copies until one of them
// mutates. A zero root means unknown.
type elementRoots struct {
	mu     sync.Mutex
	roots  [][32]byte
	shared bool
}

type ListSSZ[T EncodableHashableSSZ] struct {
	list []T

	limit      int
	configured bool
	// static means elements have fixed-size encodings and bytesPerElement is
	// valid. The list itself remains variable-size.
	static          bool
	bytesPerElement int
	progressive     bool
	// cacheElementRoots keeps per-element roots so a progressive hash only
	// rehashes changed elements. Elements must not be mutated after insertion.
	// A zero cached root means unknown, so cached element types must never
	// have an all-zero root: a concurrent copy would otherwise race.
	cacheElementRoots bool
	// root caches the hash-tree root computed by HashSSZ.
	root common.Hash
	// The holder is used only by its owner, so value copies cannot share a cached root.
	progressiveRoot *progressiveRootCache[T]
}

func NewDynamicListSSZ[T EncodableHashableSSZ](limit int) *ListSSZ[T] {
	return &ListSSZ[T]{
		list:       make([]T, 0),
		limit:      limit,
		configured: true,
	}
}

func NewStaticListSSZ[T EncodableHashableSSZ](limit int, bytesPerElement int) *ListSSZ[T] {
	return &ListSSZ[T]{
		list:            make([]T, 0),
		limit:           limit,
		configured:      true,
		static:          true,
		bytesPerElement: bytesPerElement,
	}
}

func NewDynamicProgressiveListSSZ[T EncodableHashableSSZ](limit int) *ListSSZ[T] {
	return &ListSSZ[T]{list: make([]T, 0), limit: progressiveDecodeLimit(limit), configured: true, progressive: true}
}

func NewStaticProgressiveListSSZ[T EncodableHashableSSZ](limit int, bytesPerElement int) *ListSSZ[T] {
	return &ListSSZ[T]{list: make([]T, 0), limit: progressiveDecodeLimit(limit), configured: true, static: true, bytesPerElement: bytesPerElement, progressive: true}
}

// NewStaticProgressiveListSSZWithDecodeLimit creates a progressive list with an explicit resource guard.
func NewStaticProgressiveListSSZWithDecodeLimit[T EncodableHashableSSZ](decodeLimit int, bytesPerElement int) *ListSSZ[T] {
	return &ListSSZ[T]{list: make([]T, 0), limit: decodeLimit, configured: true, static: true, bytesPerElement: bytesPerElement, progressive: true}
}

func (l *ListSSZ[T]) EnsureStaticProgressive(limit int, bytesPerElement int) {
	l.configured = true
	if l.progressive && l.static && l.bytesPerElement == bytesPerElement {
		return
	}
	if l.static && l.limit > 0 && l.bytesPerElement == bytesPerElement {
		l.limit = progressiveDecodeLimit(l.limit)
	} else {
		l.limit = progressiveDecodeLimit(limit)
		l.static = true
		l.bytesPerElement = bytesPerElement
	}
	l.progressive = true
	l.invalidateRoots()
}

// Progressive lists are semantically unbounded, so decode limits are resource guards rather than protocol maxima.
func progressiveDecodeLimit(semanticLimit int) int {
	const minimum = 16
	if semanticLimit <= minimum/2 {
		return minimum
	}
	maxInt := int(^uint(0) >> 1)
	if semanticLimit > maxInt/2 {
		return maxInt
	}
	return semanticLimit * 2
}

func (l ListSSZ[T]) MarshalJSON() ([]byte, error) {
	return json.Marshal(l.list)
}

func (l *ListSSZ[T]) UnmarshalJSON(data []byte) error {
	if !l.configured {
		return errors.New("list is not configured for decoding")
	}
	if bytes.Equal(bytes.TrimSpace(data), []byte("null")) {
		l.list = nil
		l.resetElementRoots()
		return nil
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	if delimiter, ok := token.(json.Delim); !ok || delimiter != '[' {
		return errors.New("expected JSON array")
	}
	list := make([]T, 0, min(l.limit, 16))
	for decoder.More() {
		if len(list) >= l.limit {
			return fmt.Errorf("list exceeds decoder resource limit %d", l.limit)
		}
		var raw json.RawMessage
		if err := decoder.Decode(&raw); err != nil {
			return err
		}
		if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
			return errors.New("null list element")
		}
		var element T
		if err := json.Unmarshal(raw, &element); err != nil {
			return err
		}
		list = append(list, element)
	}
	if _, err := decoder.Token(); err != nil {
		return err
	}
	if err := requireJSONEOF(decoder); err != nil {
		return err
	}
	l.list = list
	l.resetElementRoots()
	return nil
}

func requireJSONEOF(decoder *json.Decoder) error {
	var trailing json.RawMessage
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		if err == nil {
			return errors.New("unexpected trailing JSON value")
		}
		return err
	}
	return nil
}

func NewDynamicListSSZFromList[T EncodableHashableSSZ](list []T, limit int) *ListSSZ[T] {
	return &ListSSZ[T]{
		list:       list,
		limit:      limit,
		configured: true,
	}
}

func NewStaticListSSZFromList[T EncodableHashableSSZ](list []T, limit int, bytesPerElement int) *ListSSZ[T] {
	return &ListSSZ[T]{
		list:            list,
		limit:           limit,
		configured:      true,
		static:          true,
		bytesPerElement: bytesPerElement,
	}
}

func (l *ListSSZ[T]) Static() bool {
	return false
}

func (l *ListSSZ[T]) EncodeSSZ(buf []byte) (dst []byte, err error) {
	if !l.static {
		return ssz.EncodeDynamicList(buf, l.list)
	}
	dst = buf
	for _, element := range l.list {
		if dst, err = element.EncodeSSZ(dst); err != nil {
			return
		}
	}
	return
}

func (l *ListSSZ[T]) DecodeSSZ(buf []byte, version int) error {
	return l.decodeSSZ(buf, version, false)
}

// DecodeSSZStrict decodes the list using canonical SSZ rules.
func (l *ListSSZ[T]) DecodeSSZStrict(buf []byte, version int) error {
	return l.decodeSSZ(buf, version, true)
}

func (l *ListSSZ[T]) decodeSSZ(buf []byte, version int, strict bool) (err error) {
	limit := uint64(l.limit)
	switch {
	case l.static && strict:
		l.list, err = ssz.DecodeStaticListStrict[T](buf, 0, uint32(len(buf)), uint32(l.bytesPerElement), limit, version)
	case l.static:
		l.list, err = ssz.DecodeStaticList[T](buf, 0, uint32(len(buf)), uint32(l.bytesPerElement), limit, version)
	case strict:
		l.list, err = ssz.DecodeDynamicListStrict[T](buf, 0, uint32(len(buf)), limit, version)
	default:
		l.list, err = ssz.DecodeDynamicList[T](buf, 0, uint32(len(buf)), limit, version)
	}
	l.resetElementRoots()
	return
}

// DecodeDynamicSSZWithDecoder decodes a dynamic list with a context-aware
// element decoder, preserving the list's configured limit and hashing mode.
func (l *ListSSZ[T]) DecodeDynamicSSZWithDecoder(buf []byte, version int, strict bool, decode func(T, []byte, int) error) (err error) {
	if l.static {
		return errors.New("custom dynamic decoder used for static list")
	}
	l.list, err = ssz.DecodeDynamicListWithDecoder[T](buf, 0, uint32(len(buf)), uint64(l.limit), version, strict, decode)
	l.resetElementRoots()
	return
}

func (l *ListSSZ[T]) EncodingSizeSSZ() (size int) {
	if l.static {
		return len(l.list) * l.bytesPerElement
	}
	size = len(l.list) * 4
	for _, element := range l.list {
		size += element.EncodingSizeSSZ()
	}
	return
}

func (l *ListSSZ[T]) HashSSZ() ([32]byte, error) {
	if (l.root != common.Hash{}) {
		return l.root, nil
	}
	var err error
	if l.progressive {
		l.root, err = l.HashSSZProgressive(nil)
	} else {
		l.root, err = merkle_tree.ListObjectSSZRoot(l.list, uint64(l.limit))
	}
	return l.root, err
}

func (l *ListSSZ[T]) HashSSZProgressive(hashElement func(T) ([32]byte, error)) ([32]byte, error) {
	var cache *progressiveRootCache[T]
	if hashElement == nil {
		cache = l.ownedProgressiveRoot()
		if cache != nil {
			if root := cache.root.Load(); root != nil {
				return *root, nil
			}
		}
	}
	roots, err := l.fillElementRoots(cache, hashElement)
	if err != nil {
		return [32]byte{}, err
	}
	root, err := merkle_tree.ProgressiveListRoot(roots, uint64(len(l.list)))
	if err != nil {
		return [32]byte{}, err
	}
	if cache != nil {
		cache.root.CompareAndSwap(nil, &root)
	}
	return root, nil
}

// fillElementRoots returns the element roots of the list, hashing the missing
// ones. The shared roots mutex is held only here, not during the Merkle step:
// siblings clone before they write, so the returned slice is not written again.
func (l *ListSSZ[T]) fillElementRoots(cache *progressiveRootCache[T], hashElement func(T) ([32]byte, error)) ([][32]byte, error) {
	var roots [][32]byte
	if cache != nil && cache.elements != nil {
		cache.elements.mu.Lock()
		defer cache.elements.mu.Unlock()
		if len(cache.elements.roots) != len(l.list) {
			cache.elements.roots = make([][32]byte, len(l.list))
		}
		roots = cache.elements.roots
	} else {
		roots = make([][32]byte, len(l.list))
	}
	for i, element := range l.list {
		if roots[i] != ([32]byte{}) {
			continue
		}
		var err error
		if hashElement == nil {
			roots[i], err = element.HashSSZ()
		} else {
			roots[i], err = hashElement(element)
		}
		if err != nil {
			return nil, err
		}
	}
	return roots, nil
}

func (l *ListSSZ[T]) ownedProgressiveRoot() *progressiveRootCache[T] {
	if l.progressiveRoot == nil || l.progressiveRoot.owner != l {
		return nil
	}
	return l.progressiveRoot
}

func (l *ListSSZ[T]) Clone() clonable.Clonable {
	if !l.configured {
		return &ListSSZ[T]{}
	}
	if l.progressive {
		return &ListSSZ[T]{
			list:              make([]T, 0),
			limit:             l.limit,
			configured:        true,
			static:            l.static,
			bytesPerElement:   l.bytesPerElement,
			progressive:       true,
			cacheElementRoots: l.cacheElementRoots,
		}
	}
	if l.static {
		return NewStaticListSSZ[T](l.limit, l.bytesPerElement)
	}
	return NewDynamicListSSZ[T](l.limit)
}

func (l *ListSSZ[T]) CloneTo(dst *ListSSZ[T]) {
	*dst = *l.Clone().(*ListSSZ[T])
	dst.invalidateRoots()
}

func (l *ListSSZ[T]) Get(index int) T {
	return l.list[index]
}

func (l *ListSSZ[T]) Range(fn func(index int, value T, length int) bool) {
	for idx, element := range l.list {
		cont := fn(idx, element, len(l.list))
		if !cont {
			break
		}
	}
}

func (l *ListSSZ[T]) Len() int {
	return len(l.list)
}

// Cap returns the configured limit. A progressive list is not bounded by it when hashed or grown, so Len can exceed it,
// but ElementProof sizes its leaves by it and panics on a longer list.
func (l *ListSSZ[T]) Cap() int {
	return l.limit
}

// ValidateBounds checks that the list does not exceed the configured limit.
func (l *ListSSZ[T]) ValidateBounds(limit int) error {
	if len(l.list) > limit {
		return fmt.Errorf("list has %d elements, max %d", len(l.list), limit)
	}
	return nil
}

func (l *ListSSZ[T]) Set(index int, value T) {
	if e := l.privateElementRoots(); e != nil && len(e.roots) == len(l.list) {
		e.roots[index] = [32]byte{}
	}
	l.list[index] = value
	l.invalidateRoots()
}

func (l *ListSSZ[T]) Append(obj T) {
	if e := l.privateElementRoots(); e != nil && len(e.roots) == len(l.list) {
		e.roots = append(e.roots, [32]byte{})
	}
	l.list = append(l.list, obj)
	l.invalidateRoots()
}

func (l *ListSSZ[T]) Clear() {
	l.list = nil
	l.resetElementRoots()
}

func (l *ListSSZ[T]) Truncate(length int) {
	n := len(l.list)
	l.list = l.list[:length]
	if e := l.privateElementRoots(); e != nil {
		if len(e.roots) == n && length <= n {
			e.roots = e.roots[:length]
		} else {
			e.roots = nil
		}
	}
	l.invalidateRoots()
}

func (l *ListSSZ[T]) Cut(length int) {
	if length >= len(l.list) {
		l.list = make([]T, 0)
	} else {
		l.list = l.list[length:]
	}
	l.resetElementRoots()
}

func (l *ListSSZ[T]) invalidateRoots() {
	l.root = common.Hash{}
	if cache := l.ownedProgressiveRoot(); cache != nil {
		cache.root.Store(nil)
		return
	}
	l.progressiveRoot = l.newProgressiveRootCache(nil)
}

func (l *ListSSZ[T]) newProgressiveRootCache(elements *elementRoots) *progressiveRootCache[T] {
	if elements == nil && l.cacheElementRoots {
		elements = &elementRoots{}
	}
	return &progressiveRootCache[T]{owner: l, elements: elements}
}

// privateElementRoots returns the element roots to update before a mutation,
// cloning them if shallow copies share them. It returns nil when there is nothing to keep.
func (l *ListSSZ[T]) privateElementRoots() *elementRoots {
	cache := l.ownedProgressiveRoot()
	if cache == nil || cache.elements == nil {
		return nil
	}
	old := cache.elements
	old.mu.Lock()
	defer old.mu.Unlock()
	if !old.shared {
		return old
	}
	cache.elements = &elementRoots{roots: slices.Clone(old.roots)}
	return cache.elements
}

func (l *ListSSZ[T]) resetElementRoots() {
	if cache := l.ownedProgressiveRoot(); cache != nil && cache.elements != nil {
		cache.elements = &elementRoots{}
	}
	l.invalidateRoots()
}

func (l *ListSSZ[T]) ElementProof(i int) [][32]byte {
	leaves := make([]any, l.limit)
	for i := range leaves {
		leaves[i] = make([]byte, 32)
	}
	for i, element := range l.list {
		root, err := element.HashSSZ()
		if err != nil {
			panic(err)
		}
		leaves[i] = root[:]
	}
	d := GetDepth(uint64(l.limit))
	branch, err := merkle_tree.MerkleProof(int(d), i, leaves...)
	if err != nil {
		panic(err)
	}
	return append(branch, merkle_tree.Uint64Root(uint64(len(l.list))))
}

func (l *ListSSZ[T]) ShallowCopy() *ListSSZ[T] {
	cpy := new(ListSSZ[T])
	l.ShallowCopyTo(cpy)
	return cpy
}

// CopyWithoutRoots returns a list with the same elements and no cached roots. Unlike ShallowCopy it does not mark the
// element roots of l as shared, so the next change of l does not clone them.
func (l *ListSSZ[T]) CopyWithoutRoots() *ListSSZ[T] {
	cpy := l.Clone().(*ListSSZ[T])
	cpy.list = slices.Clone(l.list)
	return cpy
}

func (l *ListSSZ[T]) ShallowCopyTo(cpy *ListSSZ[T]) {
	cache := l.ownedProgressiveRoot()
	source := *l
	*cpy = ListSSZ[T]{
		list:              make([]T, len(source.list), cap(source.list)),
		limit:             source.limit,
		configured:        source.configured,
		static:            source.static,
		bytesPerElement:   source.bytesPerElement,
		progressive:       source.progressive,
		root:              source.root,
		cacheElementRoots: source.cacheElementRoots,
	}
	var elements *elementRoots
	if cache != nil && cache.elements != nil {
		cache.elements.mu.Lock()
		cache.elements.shared = true
		cache.elements.mu.Unlock()
		elements = cache.elements
	}
	cpy.progressiveRoot = cpy.newProgressiveRootCache(elements)
	if cache != nil {
		cpy.progressiveRoot.root.Store(cache.root.Load())
	}
	copy(cpy.list, source.list)
}
