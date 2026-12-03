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
	"context"
	"errors"
	"testing"

	"github.com/anacrolix/torrent/metainfo"
	"github.com/ipfs/go-cid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeFetcher struct {
	body  []byte
	err   error
	calls int
}

func (f *fakeFetcher) FetchByInfoHash(_ context.Context, _ metainfo.Hash, _ string) ([]byte, error) {
	f.calls++
	if f.err != nil {
		return nil, f.err
	}
	return f.body, nil
}

// A document's locator has to be stable: the same bytes must always yield the
// same info-hash, or a republish would rename a document that did not change.
func TestMetaInfo_InfoHashIsStableForTheSameBytes(t *testing.T) {
	body := []byte("a delegation envelope worth addressing")

	first, err := New(t.TempDir())
	require.NoError(t, err)
	idA, err := first.Put(body)
	require.NoError(t, err)
	refA, err := first.Describe(idA, nil)
	require.NoError(t, err)

	second, err := New(t.TempDir())
	require.NoError(t, err)
	idB, err := second.Put(body)
	require.NoError(t, err)
	refB, err := second.Describe(idB, nil)
	require.NoError(t, err)

	assert.Equal(t, refA.CID, refB.CID)
	assert.Equal(t, refA.InfoHash, refB.InfoHash, "same bytes must give the same locator")
}

// The announce list is metadata about where to announce, not about the
// document, so it must not change the document's name.
func TestMetaInfo_TrackersDoNotChangeTheCID(t *testing.T) {
	s, err := New(t.TempDir())
	require.NoError(t, err)
	id, err := s.Put([]byte("body"))
	require.NoError(t, err)

	bare, err := s.Describe(id, nil)
	require.NoError(t, err)
	tracked, err := s.Describe(id, [][]string{{"udp://203.0.113.7:42070/announce"}})
	require.NoError(t, err)

	assert.Equal(t, bare.CID, tracked.CID)
	assert.Equal(t, bare.InfoHash, tracked.InfoHash)
}

func TestFetch_StoresWhatMatchesTheCID(t *testing.T) {
	s, err := New(t.TempDir())
	require.NoError(t, err)
	body := []byte("fetched over the swarm")
	id, err := CIDOf(body)
	require.NoError(t, err)

	f := &fakeFetcher{body: body}
	got, err := Fetch(context.Background(), s, f, Ref{CID: id, InfoHash: metainfo.Hash{1}})
	require.NoError(t, err)
	assert.Equal(t, body, got)
	assert.True(t, s.Has(id), "a verified document is kept, so it is fetched once ever")
}

// The locator is a hint. Bytes that do not match the name are refused and not
// kept, so a wrong or hostile locator costs a retry and never a wrong answer.
func TestFetch_RefusesAndDoesNotStoreTheWrongDocument(t *testing.T) {
	s, err := New(t.TempDir())
	require.NoError(t, err)
	id, err := CIDOf([]byte("what was asked for"))
	require.NoError(t, err)

	f := &fakeFetcher{body: []byte("what the peer sent instead")}
	_, err = Fetch(context.Background(), s, f, Ref{CID: id, InfoHash: metainfo.Hash{2}})
	require.Error(t, err)
	assert.False(t, s.Has(id), "unverified bytes must not be kept under the name")
}

// Paying per document rather than per presentation is the whole point, so a
// document already held is not fetched again.
func TestFetch_SkipsTheSwarmWhenAlreadyHeld(t *testing.T) {
	s, err := New(t.TempDir())
	require.NoError(t, err)
	body := []byte("already here")
	id, err := s.Put(body)
	require.NoError(t, err)

	f := &fakeFetcher{body: body}
	got, err := Fetch(context.Background(), s, f, Ref{CID: id, InfoHash: metainfo.Hash{3}})
	require.NoError(t, err)
	assert.Equal(t, body, got)
	assert.Zero(t, f.calls, "a held document must not go to the swarm")
}

func TestFetch_PropagatesASwarmFailure(t *testing.T) {
	s, err := New(t.TempDir())
	require.NoError(t, err)
	id, err := CIDOf([]byte("not reachable"))
	require.NoError(t, err)

	f := &fakeFetcher{err: errors.New("no peers")}
	_, err = Fetch(context.Background(), s, f, Ref{CID: id, InfoHash: metainfo.Hash{4}})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no peers")
}

func TestRef_RequiresADefinedCID(t *testing.T) {
	s, err := New(t.TempDir())
	require.NoError(t, err)
	_, err = Fetch(context.Background(), s, &fakeFetcher{}, Ref{CID: cid.Undef})
	require.Error(t, err)
}
