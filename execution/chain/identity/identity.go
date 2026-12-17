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
	"github.com/erigontech/erigon/common"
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

func (id Identity) WithExplicitName(name string) Identity {
	if id.Kind == Custom && id.Name == "" {
		if named := New(id.Hash, name); named.Kind == Known {
			return named
		}
	}
	return id
}

func (id Identity) PublicName() string {
	if id.Kind == Known {
		return id.Name
	}
	return ""
}
