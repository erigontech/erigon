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

package manifest_exchange

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/node/components/cidstore"
)

// A document is named by its content, so the copy one peer referred is the
// copy every peer referring it means. Fetching it once per peer is what would
// make addressing by CID strictly worse than inlining the bytes in every
// bundle.
func TestSidecar_FetchesADocumentOnceEver(t *testing.T) {
	store, err := cidstore.New(t.TempDir())
	require.NoError(t, err)

	body := []byte("a delegation two peers both refer")
	id, err := cidstore.CIDOf(body)
	require.NoError(t, err)

	fetches := 0
	fetch := func() ([]byte, error) { fetches++; return body, nil }

	first, err := sidecar(store, "proof bundle", id.String(), fetch)
	require.NoError(t, err)
	assert.Equal(t, body, first)
	assert.Equal(t, 1, fetches)

	second, err := sidecar(store, "proof bundle", id.String(), fetch)
	require.NoError(t, err)
	assert.Equal(t, body, second)
	assert.Equal(t, 1, fetches, "the second reference must be answered from the store")
}

// Bytes the CID does not name are neither returned nor kept — keeping them
// would poison every later reference to that name.
func TestSidecar_DoesNotKeepBytesTheCIDDoesNotName(t *testing.T) {
	store, err := cidstore.New(t.TempDir())
	require.NoError(t, err)

	id, err := cidstore.CIDOf([]byte("what was asked for"))
	require.NoError(t, err)

	_, err = sidecar(store, "proof bundle", id.String(), func() ([]byte, error) {
		return []byte("what arrived"), nil
	})
	require.Error(t, err)
	assert.False(t, store.Has(id))
}

// A manifest from before the CID names none. There is nothing to check and
// nothing to key a copy by, so the bytes come from the swarm each time.
func TestSidecar_WithoutACIDNothingIsKept(t *testing.T) {
	store, err := cidstore.New(t.TempDir())
	require.NoError(t, err)

	fetches := 0
	for range 2 {
		got, err := sidecar(store, "proof bundle", "", func() ([]byte, error) {
			fetches++
			return []byte("an unnamed document"), nil
		})
		require.NoError(t, err)
		assert.Equal(t, []byte("an unnamed document"), got)
	}
	assert.Equal(t, 2, fetches)
}

// A malformed content id is a refusal, not something to shrug at: it means the
// publisher's reference cannot be checked at all.
func TestSidecar_RefusesAMalformedContentID(t *testing.T) {
	_, err := sidecar(nil, "proof bundle", "not-a-cid", func() ([]byte, error) {
		return []byte("anything"), nil
	})
	require.ErrorContains(t, err, "malformed content id")
}
