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

package app_test

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/node/app"
)

func TestCreateDomains(t *testing.T) {
	var start uint64
	for i := range 10 {
		d, err := app.NewDomain[int]()
		require.NoError(t, err)
		require.NotNil(t, d)
		if i == 0 {
			start, err = strconv.ParseUint(d.Id().String(), 10, 64)
			require.NoError(t, err)
		}
		require.Equal(t, strconv.FormatUint(start+uint64(i), 10), d.Id().String())
	}

	d, err := app.NewNamedDomain[int]("test")
	require.NoError(t, err)
	require.NotNil(t, d)
	require.Equal(t, "test", d.Id().String())
	d1, err := app.NewNamedDomain[int]("test")
	require.NoError(t, err)
	require.NotNil(t, d1)
	require.Equal(t, "test", d1.Id().String())
	require.True(t, d == d1)
}
