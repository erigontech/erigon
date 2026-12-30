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

package chainidentity

import (
	"reflect"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/chain"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
)

type Kind uint8

const (
	Empty Kind = iota
	Known
	Custom
)

type Identity struct {
	Hash common.Hash
	Name string
	Kind Kind
}

func New(hash common.Hash, name string) Identity {
	id := Identity{Hash: hash, Name: name}
	if hash == (common.Hash{}) {
		return id
	}
	id.Kind = Custom
	if spec, err := chainspec.ChainSpecByName(name); err == nil && spec.GenesisHash == hash {
		id.Kind = Known
	}
	return id
}

func SameConfigExceptName(a, b *chain.Config) bool {
	if a == nil || b == nil {
		return false
	}
	c := a.Copy()
	c.ChainName = b.ChainName
	return reflect.DeepEqual(c, b)
}

func (id Identity) WithName(name string, stored *chain.Config) Identity {
	if id.Kind != Custom || id.Name != "" {
		return id
	}
	spec, err := chainspec.ChainSpecByName(name)
	if err != nil || spec.GenesisHash != id.Hash || (stored != nil && !SameConfigExceptName(stored, spec.Config)) {
		return id
	}
	return Identity{Hash: id.Hash, Name: name, Kind: Known}
}

func (id Identity) PublicName() string {
	if id.Kind == Known {
		return id.Name
	}
	return ""
}
