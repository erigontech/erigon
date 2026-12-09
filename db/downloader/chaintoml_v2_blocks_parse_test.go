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

package downloader

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// The typed [[blocks]] form is decoded by hand out of an untyped value, so
// the strict decode that covers every other section does not reach it. These
// pin the two properties that strictness gives the rest of the manifest.

func TestParseV2TypedBlockEntryKeepsPendingReplacement(t *testing.T) {
	data := `version = 2

[[blocks]]
name = "v1.0-000256-000260-headers.seg"
hash = "aa"
range = [256, 260]
pending_replacement = true
`
	m, err := ParseV2([]byte(data))
	require.NoError(t, err)
	require.Len(t, m.Blocks, 1)
	require.True(t, m.Blocks[0].PendingReplacement,
		"a jagged block entry parsed without its flag counts as a canonical vote")
}

func TestParseV2TypedBlockEntryRejectsUnknownKey(t *testing.T) {
	data := `version = 2

[[blocks]]
name = "v1.0-000256-000260-headers.seg"
hash = "aa"
surprise = "value"
`
	_, err := ParseV2([]byte(data))
	require.Error(t, err)
	require.Contains(t, err.Error(), "surprise")
}
