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
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/downloader"
)

func residencyBody(t *testing.T, name, root string, expires time.Time) []byte {
	t.Helper()
	body, err := downloader.MarshalResidency(&downloader.ResidencyDoc{
		Version: downloader.ResidencyVersion,
		Seq:     1,
		Entries: []downloader.ResidencyEntry{
			{Name: name, Root: root, Data: [][2]uint64{{0, 4}}, Expires: expires},
		},
	})
	require.NoError(t, err)
	return body
}

func TestObserveResidencyKeepsAPeersClaim(t *testing.T) {
	now := time.Unix(1_700_000_000, 0).UTC()
	hash := [20]byte{7}
	fetcher := newMockFetcher()
	fetcher.registerSidecar(hash, residencyBody(t, "a.kv", "r1", now.Add(time.Hour)))

	p := &Provider{log: log.New()}
	view := downloader.NewResidencyView()
	require.NoError(t, p.observeResidency(context.Background(), fetcher, view, "peer-a", hash, nil, 0))
	require.Equal(t, []string{"peer-a"}, view.Holders("a.kv", "r1", 2, now))
}

// Naming a document is a claim that it exists and is readable.
func TestObserveResidencyRefusesADocumentThePeerCannotDeliver(t *testing.T) {
	p := &Provider{log: log.New()}
	view := downloader.NewResidencyView()
	err := p.observeResidency(context.Background(), newMockFetcher(), view, "peer-a", [20]byte{9}, nil, 0)
	require.Error(t, err)
	require.Empty(t, view.Holders("a.kv", "r1", 0, time.Now()))
}

func TestObserveResidencyRefusesAnUnreadableDocument(t *testing.T) {
	hash := [20]byte{7}
	fetcher := newMockFetcher()
	fetcher.registerSidecar(hash, []byte("this is not a residency document"))

	p := &Provider{log: log.New()}
	view := downloader.NewResidencyView()
	require.Error(t, p.observeResidency(context.Background(), fetcher, view, "peer-a", hash, nil, 0))
}

// A lease with no end would count forever. The document's own validation
// refuses it, and the consumer must not take it in regardless.
func TestObserveResidencyRefusesALeaseWithNoEnd(t *testing.T) {
	hash := [20]byte{7}
	body, err := downloader.MarshalResidency(&downloader.ResidencyDoc{
		Version: downloader.ResidencyVersion,
		Seq:     1,
		Entries: []downloader.ResidencyEntry{{Name: "a.kv", Root: "r1", Data: [][2]uint64{{0, 4}}}},
	})
	require.NoError(t, err)
	fetcher := newMockFetcher()
	fetcher.registerSidecar(hash, body)

	p := &Provider{log: log.New()}
	view := downloader.NewResidencyView()
	require.Error(t, p.observeResidency(context.Background(), fetcher, view, "peer-a", hash, nil, 0))
	require.Empty(t, view.Holders("a.kv", "r1", 0, time.Now()))
}

// A fetcher with no residency route is a node that does not collect it, not a
// peer at fault.
func TestObserveResidencyIgnoresAFetcherThatCannotFetchIt(t *testing.T) {
	p := &Provider{log: log.New()}
	require.NoError(t, p.observeResidency(context.Background(), struct{}{}, downloader.NewResidencyView(), "peer-a", [20]byte{1}, nil, 0))
}
