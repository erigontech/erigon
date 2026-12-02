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

package dbg

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestEnvReadsThePrefixedNameWhenTheShortNameIsEmpty(t *testing.T) {
	const name = "DBG_ENV_TEST_EMPTY_SHORT"
	t.Setenv(name, "")
	t.Setenv(ErigonEnvPrefix+name, "true")
	require.True(t, EnvBool(name, false))
	require.Equal(t, "true", EnvString(name, "default"))

	t.Setenv(ErigonEnvPrefix+name, "")
	require.False(t, EnvBool(name, false))
	require.Equal(t, "default", EnvString(name, "default"))
}
