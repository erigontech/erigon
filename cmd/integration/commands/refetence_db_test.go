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

package commands

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
)

func TestFToMdbxRefusesDumpWithOtherTableFlags(t *testing.T) {
	defer func(prev string) { file = prev }(file)
	for header, ok := range map[string]bool{
		"database=ReceiptVals\ntype=btree\n":            true,
		"database=ReceiptVals\ntype=btree\ndupsort=1\n": false,
		"database=AccountIdx\ntype=btree\ndupsort=1\n":  true,
		"database=AccountIdx\ntype=btree\n":             false,
	} {
		file = filepath.Join(t.TempDir(), "dump.txt")
		require.NoError(t, os.WriteFile(file, []byte("VERSION=3\nformat=bytevalue\n"+header+"HEADER=END\n 00\n fffffffffffffffe2a\n"), 0o600))
		err := fToMdbx(t.Context(), log.New(), t.TempDir())
		if ok {
			require.NoError(t, err, header)
		} else {
			require.ErrorContains(t, err, "other flags", header)
		}
	}
}
