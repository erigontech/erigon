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

package sszspecs

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/ssz"
)

type sszCase struct {
	Valid           bool            `json:"valid"`
	TypeDescriptor  typeDescriptor  `json:"typeDescriptor"`
	Serialized      string          `json:"serialized"`
	Value           json.RawMessage `json:"value"`
	Root            string          `json:"root"`
	RejectionReason string          `json:"rejectionReason"`
}

// rejectionErrors maps each rejectionReason of the ssz format to the errors Erigon refuses
// it with, and it reports a wrong fixed width as too short or as trailing bytes.
var rejectionErrors = map[string][]error{
	"EMPTY_ENCODING":     {ssz.ErrBitlistEmpty},
	"FIRST_OFFSET":       {ssz.ErrFirstOffset},
	"LIMIT":              {ssz.ErrTooBigList},
	"NOT_A_BIT":          {ssz.ErrInvalidBool},
	"NO_DELIMITER":       {ssz.ErrBitlistNoDelimiter},
	"NO_SELECTOR":        {errNoSelector},
	"OFFSET_BELOW_TABLE": {ssz.ErrOffsetBelowTable},
	"OFFSET_PAST_SCOPE":  {ssz.ErrOffsetPastEnd},
	"OFFSET_UNALIGNED":   {ssz.ErrOffsetUnaligned},
	"OFFSET_UNORDERED":   {ssz.ErrOffsetOrder},
	"PADDING_BITS":       {ssz.ErrBitvectorPadding},
	"SCOPE":              {ssz.ErrLowBufferSize, ssz.ErrTrailingBytes},
	"SCOPE_TOO_SMALL":    {ssz.ErrLowBufferSize},
	"SCOPE_UNDIVIDED":    {ssz.ErrBufferNotRounded},
	"TRAILING_ZEROS":     {ssz.ErrBitlistTrailingZeros},
	"UNKNOWN_SELECTOR":   {errUnknownSelector},
}

func fixturesDir(t *testing.T) string {
	root := filepath.Join("..", "..", "..", "test-fixtures-cache", "ssz_specs")
	// Go's test cache keys opened files by size and mtime. The vectors keep the tarball's
	// mtimes, so reading the sentinel that each extraction rewrites ties a cached result to it.
	if _, err := os.ReadFile(filepath.Join(root, ".sha256")); err != nil {
		t.Fatalf("ssz-specs fixtures not found, run `make test-fixtures-ssz`: %v", err)
	}
	return filepath.Join(root, "fixtures")
}

func decodeHex(t *testing.T, s string) []byte {
	b, err := hex.DecodeString(strings.TrimPrefix(s, "0x"))
	require.NoError(t, err)
	return b
}

func TestSSZFormat(t *testing.T) {
	root := fixturesDir(t)
	sszDir := filepath.Join(root, "ssz")
	files, err := filepath.Glob(filepath.Join(sszDir, "*", "*", "*.json"))
	require.NoError(t, err)
	require.Equal(t, 384, len(files), "ssz vector count")
	for _, file := range files {
		rel, _ := filepath.Rel(sszDir, file)
		t.Run(filepath.ToSlash(strings.TrimSuffix(rel, ".json")), func(t *testing.T) {
			raw, err := os.ReadFile(file)
			require.NoError(t, err)
			var c sszCase
			require.NoError(t, json.Unmarshal(raw, &c))
			runSSZCase(t, &c)
		})
	}
}

func runSSZCase(t *testing.T, c *sszCase) {
	serialized := decodeHex(t, c.Serialized)
	n, err := newNode(&c.TypeDescriptor)
	require.NoError(t, err)

	err = n.DecodeSSZStrict(serialized, 0)
	if !c.Valid {
		wants, ok := rejectionErrors[c.RejectionReason]
		require.Truef(t, ok, "unknown rejectionReason %q", c.RejectionReason)
		require.Errorf(t, err, "decoder accepted input that must be refused with %s", c.RejectionReason)
		for _, want := range wants {
			if errors.Is(err, want) {
				return
			}
		}
		t.Fatalf("refused with %v, want %s", err, c.RejectionReason)
	}
	require.NoError(t, err)

	var want any
	require.NoError(t, json.Unmarshal(c.Value, &want))
	if got := n.jsonValue(); !reflect.DeepEqual(got, want) {
		t.Fatalf("value mismatch\n got: %v\nwant: %v", got, want)
	}

	encoded, err := n.EncodeSSZ(nil)
	require.NoError(t, err)
	require.True(t, bytes.Equal(serialized, encoded), "re-encoding mismatch\n got: %x\nwant: %x", encoded, serialized)
	require.Equal(t, len(serialized), n.EncodingSizeSSZ())

	root, err := n.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, c.Root, hexValue(root[:]))
}
