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
	"time"

	"github.com/pelletier/go-toml/v2"
	"github.com/stretchr/testify/require"
)

// spec:Lookup.an_extension_in_the_core_document_breaks_the_core_reader
//
// An extension's files travel in their own document, named by the capability
// segment that grants them. The core document carries core only: a reader
// validates strictly, so a section it does not know rejects the document it
// arrived in, and an extension carried here would make every reader lacking
// that extension's schema refuse the core data with it.
func TestTheCoreDocumentRefusesAnExtensionSection(t *testing.T) {
	t.Parallel()

	_, err := ParseV2([]byte("version = 2\n\n[[auxiliary]]\nname = \"aux/x.parquet\"\nhash = \"a1\"\n"))
	require.Error(t, err, "the core document must not carry an extension section")
}

// The core manifest having no way to express an extension entry is what makes
// "an extension never counts as chain data" structural rather than a filter
// somebody has to remember to write.
func TestTheCoreItemsViewsSeeOnlyChainData(t *testing.T) {
	t.Parallel()

	m := &ChainTomlV2{
		Version: 2,
		Blocks:  []BlockFileEntry{{Name: "v1.1-000000-000100-headers.seg", Hash: "b1"}},
	}
	require.Len(t, ChainTomlV2ToItems(m), 1)
	require.Len(t, ChainTomlV2ToCanonicalItems(m), 1)
}

func TestExtensionDocumentRoundTrips(t *testing.T) {
	t.Parallel()

	in := &ExtensionToml{
		Version:     ExtensionTomlVersion,
		Namespace:   "rcache",
		DerivedFrom: "blocks",
		Files: []ExtensionFileEntry{{
			Name: "domain/v2.0-rcache.0-64.kv",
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

	out, err := ParseExtensionToml(enc)
	require.NoError(t, err)
	require.Equal(t, "rcache", out.Namespace)
	require.Len(t, out.Files, 1)
	require.Equal(t, in.Files[0].Name, out.Files[0].Name)
	require.Equal(t, uint64(42), out.Files[0].Size)
	require.NotNil(t, out.Files[0].Provenance)
	require.Equal(t, "otto.x", out.Files[0].Provenance.Transform)
	require.Equal(t, "r", out.Files[0].Provenance.Inputs[0].Root)
}

// A document that names no type cannot be matched to a grant, and one of an
// unknown version cannot be read safely — both are refusals rather than
// defaults.
func TestExtensionDocumentNeedsAVersionAndANamespace(t *testing.T) {
	t.Parallel()

	_, err := ParseExtensionToml([]byte("version = 1\n"))
	require.ErrorContains(t, err, "names no namespace")

	_, err = ParseExtensionToml([]byte("version = 99\nnamespace = \"rcache\"\nderived_from = \"blocks\"\n"))
	require.ErrorContains(t, err, "is not 1")

	_, err = ParseExtensionToml([]byte("version = 1\nnamespace = \"rcache\"\nnot_a_field = 3\n"))
	require.Error(t, err, "an extension document is decoded as strictly as the core manifest")
}

// spec:Lookup.two_extensions_do_not_share_a_document
func TestExtensionFileNameCarriesTheNamespace(t *testing.T) {
	t.Parallel()

	name, err := ChainExtensionFileName("rcache", "a1b2c3d4e5f60718", "00000000000000ff")
	require.NoError(t, err)
	require.Equal(t, "chain.ext.rcache.a1b2c3d4e5f60718.00000000000000ff.toml", name)

	typ, enrFP, genID, ok := ParseChainExtensionFileName(name)
	require.True(t, ok)
	require.Equal(t, "rcache", typ)
	require.Equal(t, "a1b2c3d4e5f60718", enrFP)
	require.Equal(t, "00000000000000ff", genID)

	// A core manifest is not an extension document and must not read as one.
	_, _, _, ok = ParseChainExtensionFileName("chain.v2.a1b2c3d4e5f60718.00000000000000ff.toml")
	require.False(t, ok)

	// Nor the other way round.
	_, _, ok = ParseChainTomlV2FileName(name)
	require.False(t, ok)
}

// The token is snaptype's TypeString, the token the file names already carry,
// and those contain hyphens. A builder that can emit a name its own parser
// rejects is a name that does not determine what reads it.
func TestEveryNamespaceRoundTripsThroughTheDocumentName(t *testing.T) {
	t.Parallel()

	for _, typ := range []string{"rcache", "logaddrs", "tracesfrom", "txnum", "transactions-to-block"} {
		name, err := ChainExtensionFileName(typ, "a1b2c3d4e5f60718", "00000000000000ff")
		require.NoError(t, err, "namespace %q", typ)
		got, _, _, ok := ParseChainExtensionFileName(name)
		require.True(t, ok, "emitted %q but cannot parse it back", name)
		require.Equal(t, typ, got)
	}
}

// A type token the parser could not read back is refused at the point of naming
// rather than emitted and discovered later.
func TestADocumentNameRefusesANamespaceItCannotReadBack(t *testing.T) {
	t.Parallel()

	for _, typ := range []string{"", "RCache", "has.dot", "trailing-", "-leading", "under_score"} {
		_, err := ChainExtensionFileName(typ, "a1b2c3d4e5f60718", "00000000000000ff")
		require.Error(t, err, "namespace %q should be refused", typ)
	}
}

// An extension is an optimization: derived by re-processing another namespace's
// data. A document that does not say what it reads leaves a consumer unable to
// tell what else it needs, and leaves a holder unable to tell whether it could
// rebuild what it holds.
func TestAnExtensionDocumentSaysWhatItReads(t *testing.T) {
	t.Parallel()
	doc, err := ParseExtensionToml([]byte("version = 1\nnamespace = \"logs\"\nderived_from = \"blocks\"\n"))
	require.NoError(t, err)
	require.Equal(t, "blocks", doc.DerivedFrom)

	_, err = ParseExtensionToml([]byte("version = 1\nnamespace = \"logs\"\n"))
	require.ErrorContains(t, err, "says nothing about what it reads")
}

// An auxiliary holding is a bounded availability guarantee: the same coverage
// offered for a month is a different offer from the same coverage offered
// indefinitely. The window is the document's, so it covers the namespace.
func TestAWindowBoundsTheOffer(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)

	unbounded := &ExtensionToml{Version: 1, Namespace: "logs", DerivedFrom: "blocks"}
	require.True(t, unbounded.OfferStands(now), "no window is the offer with no end")

	deadline := now.Add(time.Hour)
	standing := &ExtensionToml{Version: 1, Namespace: "logs", DerivedFrom: "blocks", AvailableUntil: &deadline}
	require.True(t, standing.OfferStands(now))
	require.True(t, standing.OfferStands(deadline), "the deadline is included")
	require.False(t, standing.OfferStands(deadline.Add(time.Nanosecond)),
		"past the deadline the offer is withdrawn")
}

// The window round-trips through the document, since a consumer planning around
// it has only what the document says.
func TestTheWindowRoundTripsThroughTheDocument(t *testing.T) {
	t.Parallel()
	doc, err := ParseExtensionToml([]byte(
		"version = 1\nnamespace = \"logs\"\nderived_from = \"blocks\"\n" +
			"available_until = 2027-01-15T00:00:00Z\n"))
	require.NoError(t, err)
	require.NotNil(t, doc.AvailableUntil)
	require.Equal(t, 2027, doc.AvailableUntil.Year())
}
