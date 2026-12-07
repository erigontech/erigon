// Copyright 2022 The Erigon Authors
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

package kv

import (
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDomainDiffKeepsFirstValueAndOwnsItsBytes(t *testing.T) {
	var d DomainDiff
	key, val := make([]byte, 20), make([]byte, 32)
	const n = 4096 // spans many arena chunks
	for i := range n {
		binary.BigEndian.PutUint32(key, uint32(i))
		binary.BigEndian.PutUint32(val, uint32(i))
		d.DomainUpdate(key, 7, val)
		binary.BigEndian.PutUint32(val, ^uint32(i))
		d.DomainUpdate(key, 7, val) // a later value of the same key and step is not kept
	}
	binary.BigEndian.PutUint32(key, n)
	d.DomainUpdate(key, 7, nil)

	diff := d.GetDiffSet()
	require.Len(t, diff, n+1)
	for i, e := range diff[:n] {
		require.Equal(t, uint32(i), binary.BigEndian.Uint32([]byte(e.Key)))
		require.Equal(t, ^uint64(7), binary.BigEndian.Uint64([]byte(e.Key[20:])))
		require.Equal(t, uint32(i), binary.BigEndian.Uint32(e.Value))
	}
	require.NotNil(t, diff[n].Value, "a key with no previous value is recorded as absent, not as a legacy delete")
	require.Empty(t, diff[n].Value)
}

func TestDomainDiffAllocatesPerChunkNotPerEntry(t *testing.T) {
	key, val := make([]byte, 20), make([]byte, 32)
	const n = 1000
	allocs := testing.AllocsPerRun(10, func() {
		var d DomainDiff
		for i := range n {
			binary.BigEndian.PutUint32(key, uint32(i))
			d.DomainUpdate(key, 7, val)
		}
	})
	require.Less(t, allocs, float64(n/10))
}
