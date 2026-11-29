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

package fetch

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestWantBlocksOverlappingTheRange(t *testing.T) {
	w := Want{Blocks: BlockRange{From: 150_000, To: 250_000}}
	for name, wanted := range map[string]bool{
		"v1.1-000100-000200-headers.seg":               true,
		"v1.1-000200-000300-bodies.idx":                true,
		"v1.1-000200-000300-transactions-to-block.idx": true,
		"v1.1-000000-000100-headers.seg":               false,
		"v1.1-000250-000300-transactions.seg":          false,
		"v1.0-000146-000147-transactions-ep.seg":       true,
		"v1.0-000245-000246-headers-ep.seg":            false,
		"salt-blocks.txt":                              true,
		"salt-state.txt":                               true,
		"erigondb.toml":                                true,
		"domain/v3.1-rcache.0-256.kv":                  false,
		"v1.1-000100-000200-beaconblocks.seg":          false,
	} {
		require.Equal(t, wanted, w.Wanted(name), name)
	}
}

func TestWantReceiptsAndLogIndexesOverlappingTheTxNums(t *testing.T) {
	w := Want{Blocks: BlockRange{From: 0, To: 1}, TxNums: &TxNumRange{From: 395 * 1000, To: 395*1000 + 1}, StepSize: 1000}
	for name, wanted := range map[string]bool{
		"history/v3.1-rcache.395-396.v":       true,
		"accessor/v1.1-rcache.395-396.vi":     true,
		"idx/v3.0-logaddrs.395-396.ef":        true,
		"accessor/v2.1-logtopics.395-396.efi": true,
		"domain/v3.1-rcache.394-395.kv":       false,
		"idx/v3.0-tracesfrom.395-396.ef":      false,
		"domain/v1.0-accounts.395-396.kv":     false,
		"v4.0-rcache.395000-395100.v":         true,
		"v4.0-rcache.395100-395200.v":         false,
	} {
		require.Equal(t, wanted, w.Wanted(name), name)
	}
}
