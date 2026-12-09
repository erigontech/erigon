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
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const (
	testRoot       = "1111111111111111111111111111111111111111111111111111111111111111"
	testParityRoot = "2222222222222222222222222222222222222222222222222222222222222222"
)

// byteDescribingFields are the entry fields that say something about the
// file's bytes. Each is voted on under the (name, root) key, so without a
// root there is nothing to check them against.
var byteDescribingFields = map[string]string{
	"size":         "size = 4096",
	"piece_length": "piece_length = 16384",
	"encoding":     `encoding = "none"`,
	"salt":         `salt = "cafe"`,
	"da":           daBlockLines,
}

// A sub-table has to follow the entry's scalars, so this always goes last.
const daBlockLines = "\n[blocks.da]\nparity_root = \"" + testParityRoot + "\"\nparity_size = 2048\nk = 4\nm = 4\nfield = \"gf2^8\""

func blockManifest(lines ...string) []byte {
	var b strings.Builder
	b.WriteString("version = 2\n\n[[blocks]]\nname = \"v1.0-000256-000260-headers.seg\"\nhash = \"aa\"\nrange = [256, 260]\n")
	for _, l := range lines {
		b.WriteString(l)
		b.WriteString("\n")
	}
	return []byte(b.String())
}

// Every subset of the byte-describing fields is legal with a root and
// refused without one. Enumerated rather than sampled: the format makes
// each field independently optional, so the rule has to hold for all 32
// combinations, not for the five the author happened to think of.
func TestParseV2RequiresARootForEveryByteDescribingField(t *testing.T) {
	names := make([]string, 0, len(byteDescribingFields))
	for name := range byteDescribingFields {
		names = append(names, name)
	}
	for mask := 0; mask < 1<<len(names); mask++ {
		var present, lines []string
		var trailing []string
		for i, name := range names {
			if mask&(1<<i) == 0 {
				continue
			}
			present = append(present, name)
			if name == "da" {
				trailing = append(trailing, byteDescribingFields[name])
				continue
			}
			lines = append(lines, byteDescribingFields[name])
		}
		lines = append(lines, trailing...)
		label := "none"
		if len(present) > 0 {
			label = strings.Join(present, "+")
		}

		t.Run("rooted/"+label, func(t *testing.T) {
			_, err := ParseV2(blockManifest(append([]string{`root = "` + testRoot + `"`}, lines...)...))
			require.NoError(t, err)
		})

		t.Run("rootless/"+label, func(t *testing.T) {
			_, err := ParseV2(blockManifest(lines...))
			if len(present) == 0 {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			for _, name := range present {
				require.Contains(t, err.Error(), name)
			}
		})
	}
}

// A locator is not a claim about the bytes - it says where to fetch them,
// and a v2-only torrent is located by hash_v2 alone. Neither needs a root.
func TestParseV2AcceptsLocatorsWithoutARoot(t *testing.T) {
	_, err := ParseV2(blockManifest(`hash_v2 = "bb"`))
	require.NoError(t, err)
}

// The chain anchor is checkable against the chain with no reference to the
// file's bytes, so it stands on its own.
func TestParseV2AcceptsAChainAnchorWithoutARoot(t *testing.T) {
	data := `version = 2

[[domains.accounts.files]]
name = "v2.0-accounts.0-64.kv"
range = [0, 64]
kind = "kv"
hash = "aa"
proof_root = "0x3333333333333333333333333333333333333333333333333333333333333333"
at_block = 1000
at_tx_num = 2000
`
	_, err := ParseV2([]byte(data))
	require.NoError(t, err)
}

func TestParseV2RefusesAMalformedRoot(t *testing.T) {
	for _, bad := range []string{"r1", "11", strings.Repeat("1", 63), strings.Repeat("1", 65), strings.Repeat("z", 64)} {
		t.Run(bad, func(t *testing.T) {
			_, err := ParseV2(blockManifest(`root = "`+bad+`"`, "size = 4096"))
			require.Error(t, err)
			require.Contains(t, err.Error(), "root")
		})
	}
}

// Section 6: a power of two, at least the 16 KiB block the root is built from.
func TestParseV2RefusesAPieceLengthThatIsNotAPowerOfTwoBlock(t *testing.T) {
	for _, bad := range []uint64{1, 1024, 16383, 16385, 24576, 100000} {
		t.Run(fmt.Sprint(bad), func(t *testing.T) {
			_, err := ParseV2(blockManifest(`root = "`+testRoot+`"`, fmt.Sprintf("piece_length = %d", bad)))
			require.Error(t, err)
			require.Contains(t, err.Error(), "piece_length")
		})
	}
	for _, ok := range []uint64{16384, 32768, 65536, 1 << 24} {
		t.Run(fmt.Sprint(ok), func(t *testing.T) {
			_, err := ParseV2(blockManifest(`root = "`+testRoot+`"`, fmt.Sprintf("piece_length = %d", ok)))
			require.NoError(t, err)
		})
	}
}

// A sampler takes k, m and the field from the entry and assumes nothing from
// the file's class, so a da block missing any of them describes no code.
func TestParseV2RefusesAnIncompleteDABlock(t *testing.T) {
	full := map[string]string{
		"parity_root": `parity_root = "` + testParityRoot + `"`,
		"parity_size": "parity_size = 2048",
		"k":           "k = 4",
		"m":           "m = 4",
		"field":       `field = "gf2^8"`,
	}
	for omitted := range full {
		t.Run("without_"+omitted, func(t *testing.T) {
			lines := []string{`root = "` + testRoot + `"`, "", "[blocks.da]"}
			for name, line := range full {
				if name != omitted {
					lines = append(lines, line)
				}
			}
			_, err := ParseV2(blockManifest(lines...))
			require.Error(t, err)
			require.Contains(t, err.Error(), omitted)
		})
	}
}
