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

package testfixtures

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// Every file the SHA-256 table of SOURCES.md lists has its listed digest.
func TestSourcesChecksums(t *testing.T) {
	doc, err := os.ReadFile(Path("SOURCES.md"))
	require.NoError(t, err)
	_, table, ok := strings.Cut(string(doc), "\n## SHA-256\n")
	require.True(t, ok, "SOURCES.md has no SHA-256 table")
	if end := strings.Index(table, "\n## "); end >= 0 {
		table = table[:end]
	}
	rows := regexp.MustCompile("(?m)^\\| `([^`]+)` \\| `([0-9a-f]{64})` \\|$").FindAllStringSubmatch(table, -1)
	require.Len(t, rows, strings.Count(table, "\n| `"))
	for _, r := range rows {
		data, err := os.ReadFile(Path(r[1]))
		require.NoError(t, err)
		sum := sha256.Sum256(data)
		require.Equal(t, r[2], hex.EncodeToString(sum[:]), r[1])
	}
}
