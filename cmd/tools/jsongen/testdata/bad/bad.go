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

// Package bad holds one struct per way a declaration can leave the generator no choice.
package bad

import (
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/rpc/jsonstream"
)

type MissingForm struct {
	Hash common.Hash `json:"hash"`
}

type UnknownForm struct {
	Bytes []byte `json:"bytes" ethjson:"bytes32"`
}

type Named struct {
	Hash common.Hash `json:"hash" ethjson:"data"`
}

type DuplicateName struct {
	Named
	Hash common.Hash `json:"hash" ethjson:"data"`
}

type TaggedEmbedded struct {
	Named `json:"named"`
}

type PointerEmbedded struct {
	*Named
}

type UnknownOption struct {
	Count uint64 `json:"count,omitzero" ethjson:"quantity"`
}

// A struct writes itself, and nothing can say whether encoding/json would have left it out.
type OmitemptyObjects struct {
	Body selfWriter `json:"body,omitempty" ethjson:"objects"`
}

type selfWriter struct{}

func (selfWriter) MarshalFastJSONTo(*jsonstream.Stream) error { return nil }

// A string has no length bound, so its group could not be held in a fixed buffer.
type SharedString struct {
	Name string `json:"name" ethjson:"string,shared"`
}

type SharedStrings []*SharedString

type UnknownFormOption struct {
	Count uint64 `json:"count" ethjson:"quantity,cached"`
}

// Without -slice nothing would read the shared option.
type SharedWithoutSlice struct {
	Count uint64 `json:"count" ethjson:"quantity,shared"`
}

// The slice method has to be able to hand each element to the struct's encoder.
type SliceOfValues struct {
	Count uint64 `json:"count" ethjson:"quantity,shared"`
}

type SlicesOfValues []SliceOfValues

// A method needs a named type of its own as its receiver.
type AliasedSlice = []*SliceOfValues

var SliceVariable []*SliceOfValues

// The generated receiver carries no type parameters.
type GenericSlice[T any] []*SliceOfValues

// encoding/json calls a string type's own marshaler, which ethjson.String would bypass.
type StringWithMarshalJSON struct {
	Name jsonName `json:"name" ethjson:"string"`
}

type jsonName string

func (*jsonName) MarshalJSON() ([]byte, error) { return []byte(`"x"`), nil }

type StringWithMarshalText struct {
	Name textName `json:"name" ethjson:"string"`
}

type textName string

func (textName) MarshalText() ([]byte, error) { return []byte("x"), nil }
