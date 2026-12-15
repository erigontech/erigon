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
	Unreadable
)

type Identity struct {
	Hash common.Hash
	Name string
	Kind Kind
}

func New(hash common.Hash, name string) Identity {
	return Identity{Hash: hash, Name: name, Kind: Resolve(hash, name)}
}

func (id Identity) PublicName() string {
	if id.Kind == Known {
		return id.Name
	}
	return ""
}

func Resolve(storedHash common.Hash, storedName string) Kind {
	if storedHash == (common.Hash{}) {
		return Empty
	}

	storedSpec, err := chainspec.ChainSpecByName(storedName)
	if err != nil || storedSpec.GenesisHash == (common.Hash{}) || storedSpec.GenesisHash != storedHash {
		return Custom
	}
	return Known
}
