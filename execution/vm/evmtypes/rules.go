// Copyright 2025 The Erigon Authors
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

package evmtypes

import (
	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/execution/chain"
)

// Rules ensures c's ChainID is not nil and returns a new Rules instance
func (bc *BlockContext) Rules(c *chain.Config) *chain.Rules {
	chainID := c.ChainID
	if chainID == nil {
		chainID = new(uint256.Int)
	}

	r := &chain.Rules{
		ChainID:            new(uint256.Int).Set(chainID),
		IsHomestead:        c.IsHomestead(bc.BlockNumber),
		IsTangerineWhistle: c.IsTangerineWhistle(bc.BlockNumber),
		IsSpuriousDragon:   c.IsSpuriousDragon(bc.BlockNumber),
		IsByzantium:        c.IsByzantium(bc.BlockNumber),
		IsConstantinople:   c.IsConstantinople(bc.BlockNumber),
		IsPetersburg:       c.IsPetersburg(bc.BlockNumber),
		IsIstanbul:         c.IsIstanbul(bc.BlockNumber),
		IsBerlin:           c.IsBerlin(bc.BlockNumber),
		IsLondon:           c.IsLondon(bc.BlockNumber),
		IsShanghai:         c.IsShanghai(bc.Time),
		IsCancun:           c.IsCancun(bc.Time),
		IsPrague:           c.IsPrague(bc.Time),
		IsOsaka:            c.IsOsaka(bc.Time),
		IsAmsterdam:        c.IsAmsterdam(bc.Time),
		DisabledEIPs:       c.DisabledEIPs,
		IsAura:             c.Aura != nil,
		IsParlia:           c.Parlia != nil,
		IsNano:             c.IsNano(bc.BlockNumber),
		IsMoran:            c.IsMoran(bc.BlockNumber),
		IsPlanck:           c.IsPlanck(bc.BlockNumber),
		IsLuban:            c.IsLuban(bc.BlockNumber),
		IsPlato:            c.IsPlato(bc.BlockNumber),
		IsHertz:            c.IsHertz(bc.BlockNumber),
		IsFeynman:          c.IsFeynman(bc.BlockNumber, bc.Time),
		IsHaber:            c.IsHaber(bc.BlockNumber, bc.Time),
		IsPasteur:          c.IsPasteur(bc.BlockNumber, bc.Time),
		IsJenner:           c.IsJenner(bc.BlockNumber, bc.Time),
		IsHooke:            c.IsHooke(bc.BlockNumber, bc.Time),
	}

	if c.L2 != nil {
		c.L2.ResolveRules(bc.L2Version, bc.BlockNumber, bc.Time, r)
	}

	return r
}
