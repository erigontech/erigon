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

	"github.com/pelletier/go-toml/v2"
	"github.com/stretchr/testify/require"
)

// Derived data is trusted through its provenance, not through quorum, so an
// auxiliary entry must never reach either items view: not the canonical one,
// which quorum counts, nor the plain one, which says what this node offers as
// chain data.
func TestAuxiliaryEntriesNeverBecomeItems(t *testing.T) {
	t.Parallel()

	m := &ChainTomlV2{
		Version: 2,
		Blocks:  []BlockFileEntry{{Name: "v1.1-000000-000100-headers.seg", Hash: "b1"}},
		Auxiliary: []AuxiliaryFileEntry{{
			Name: "aux/holder-balances.0-1000.parquet",
			Hash: "a1",
			Provenance: &Provenance{
				Transform: "otto.balances",
				Version:   "1",
				Deriver:   "0xdeadbeef",
				Inputs: []ProvenanceInput{
					{Name: "domain/v2.0-accounts.256-384.kv", Root: "r1"},
				},
			},
		}},
	}

	for _, items := range []struct {
		what string
		got  int
	}{
		{"offer", len(ChainTomlV2ToItems(m))},
		{"canonical", len(ChainTomlV2ToCanonicalItems(m))},
	} {
		require.Equal(t, 1, items.got, "%s view must hold the block entry and nothing auxiliary", items.what)
	}
}

func TestAuxiliaryEntryRoundTrips(t *testing.T) {
	t.Parallel()

	in := &ChainTomlV2{
		Version: 2,
		Auxiliary: []AuxiliaryFileEntry{{
			Name: "aux/x.parquet",
			Hash: "a1",
			Root: "root1",
			Size: 42,
			Provenance: &Provenance{
				Transform: "otto.x",
				Version:   "2",
				Inputs:    []ProvenanceInput{{Name: "n", Root: "r"}},
			},
		}},
	}
	enc, err := toml.Marshal(in)
	require.NoError(t, err)

	var out ChainTomlV2
	require.NoError(t, toml.Unmarshal(enc, &out))
	require.Len(t, out.Auxiliary, 1)
	require.Equal(t, in.Auxiliary[0].Name, out.Auxiliary[0].Name)
	require.Equal(t, uint64(42), out.Auxiliary[0].Size)
	require.NotNil(t, out.Auxiliary[0].Provenance)
	require.Equal(t, "otto.x", out.Auxiliary[0].Provenance.Transform)
	require.Equal(t, "r", out.Auxiliary[0].Provenance.Inputs[0].Root)
}

// Records that the manifest decoder is lenient: it accepts a section the
// reader's struct does not declare. This is current behaviour, not a property
// to rely on - every manifest is ours, so a field or section we do not know is
// a fault to report rather than one to skip, and strict decoding is under
// consideration.
func TestManifestDecodingIsCurrentlyLenient(t *testing.T) {
	t.Parallel()

	data := []byte("version = 2\n\n[[auxiliary]]\nname = \"x\"\nhash = \"y\"\n\n[[blocks]]\nname = \"b\"\nhash = \"h\"\n")

	var reader struct {
		Version int              `toml:"version"`
		Blocks  []BlockFileEntry `toml:"blocks"`
	}
	require.NoError(t, toml.Unmarshal(data, &reader))
	require.Equal(t, 2, reader.Version)
	require.Len(t, reader.Blocks, 1)
}

// ParseV2 is the real parse path, and it decodes through an intermediate
// struct: a section the intermediate does not declare is dropped silently
// rather than surfacing. Tested here because the round-trip test above
// exercises the type, not the path.
func TestParseV2PreservesAuxiliary(t *testing.T) {
	t.Parallel()

	data := []byte("version = 2\n\n[[blocks]]\nname = \"v1.1-000000-000100-headers.seg\"\nhash = \"b1\"\n\n" +
		"[[auxiliary]]\nname = \"aux/x.parquet\"\nhash = \"a1\"\n\n[auxiliary.provenance]\ntransform = \"otto.x\"\n")

	m, err := ParseV2(data)
	require.NoError(t, err)
	require.Len(t, m.Blocks, 1)
	require.Len(t, m.Auxiliary, 1, "the parse path must not drop an auxiliary entry")
	require.Equal(t, "aux/x.parquet", m.Auxiliary[0].Name)
}

// Every manifest is ours, so a key we do not recognise is a producer we do not
// control or a version skew - both faults to report, not to read past.
func TestParseV2RejectsUnknownKeys(t *testing.T) {
	t.Parallel()

	t.Run("unknown top-level key", func(t *testing.T) {
		_, err := ParseV2([]byte("version = 2\nnot_a_real_field = 7\n"))
		require.Error(t, err)
	})

	t.Run("unknown section", func(t *testing.T) {
		_, err := ParseV2([]byte("version = 2\n\n[[not_a_real_section]]\nname = \"x\"\n"))
		require.Error(t, err)
	})

	t.Run("a well-formed manifest still parses", func(t *testing.T) {
		m, err := ParseV2([]byte("version = 2\n\n[[blocks]]\nname = \"n\"\nhash = \"h\"\n"))
		require.NoError(t, err)
		require.Equal(t, 2, m.Version)
		require.Len(t, m.Blocks, 1)
	})
}
