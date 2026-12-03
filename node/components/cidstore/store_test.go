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

package cidstore

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/ipfs/go-cid"
	mh "github.com/multiformats/go-multihash"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newStore(t *testing.T) *Store {
	t.Helper()
	s, err := New(t.TempDir())
	require.NoError(t, err)
	return s
}

func TestStore_PutThenGet(t *testing.T) {
	s := newStore(t)
	body := []byte("a delegation envelope")

	id, err := s.Put(body)
	require.NoError(t, err)
	assert.True(t, s.Has(id))

	got, err := s.Get(id)
	require.NoError(t, err)
	assert.Equal(t, body, got)
}

// One document has one name, so storing it twice is storing it once.
func TestStore_PutIsIdempotent(t *testing.T) {
	s := newStore(t)
	body := []byte("the same bytes")

	first, err := s.Put(body)
	require.NoError(t, err)
	second, err := s.Put(body)
	require.NoError(t, err)
	assert.Equal(t, first, second)

	entries, err := os.ReadDir(s.Dir())
	require.NoError(t, err)
	assert.Len(t, entries, 1)
}

func TestStore_GetUnknownCID(t *testing.T) {
	s := newStore(t)
	id, err := CIDOf([]byte("never stored"))
	require.NoError(t, err)
	assert.False(t, s.Has(id))
	_, err = s.Get(id)
	require.Error(t, err)
}

// The store does not trust its own disk. A CID's whole job is integrity, so a
// file edited underneath it has to be caught on the way out, not served.
func TestStore_GetRefusesTamperedBytes(t *testing.T) {
	s := newStore(t)
	id, err := s.Put([]byte("original"))
	require.NoError(t, err)

	path := filepath.Join(s.Dir(), id.String())
	require.NoError(t, os.WriteFile(path, []byte("substituted"), 0o644))

	_, err = s.Get(id)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "does not match")
}

// Verify is what makes a locator safe to get wrong: bytes from any route are
// checked against the CID before anything uses them.
func TestVerify_RejectsBytesThatAreNotTheDocument(t *testing.T) {
	id, err := CIDOf([]byte("the document"))
	require.NoError(t, err)
	require.NoError(t, Verify(id, []byte("the document")))
	require.Error(t, Verify(id, []byte("not the document")))
}

// The store is addressed by whatever a CID names, not by one fixed codec, so
// it is reusable for anything content-addressed rather than UCAN-specific.
func TestVerify_HonoursTheCodecAndHashTheCIDNames(t *testing.T) {
	body := []byte("raw bytes, not dag-cbor")
	sum, err := mh.Sum(body, mh.SHA2_512, -1)
	require.NoError(t, err)
	raw512 := cid.NewCidV1(cid.Raw, sum)

	require.NoError(t, Verify(raw512, body))
	require.Error(t, Verify(raw512, []byte("different")))
}

// A CID is the filename, so a name that is not a CID must not reach the
// filesystem as a path.
func TestStore_RefusesAnUndecodableName(t *testing.T) {
	s := newStore(t)
	_, err := s.GetByName("../../etc/passwd")
	require.Error(t, err)
	_, err = s.GetByName("")
	require.Error(t, err)
}
