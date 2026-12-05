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
	"fmt"
	"io"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/ipfs/go-cid"
)

// MaxDocumentLen bounds what a peer can make us download for one document.
// An operational document is kilobytes; a peer choosing the metainfo must not
// be able to advertise a snapshot-sized file as one.
const MaxDocumentLen = 1 << 20

// TorrentSwarm fetches documents through a torrent client it does not own.
//
// The client is injected because a process already running one must not need a
// second: two clients cannot share a listen port, and binding a second one
// would widen the port footprint for no gain.
type TorrentSwarm struct {
	Client *torrent.Client
	// Store is where a published document's bytes are read from and where a
	// fetched one is kept.
	Store *Store
	// Peers are added directly to each torrent, so a document can be had from
	// the peer that referred it without waiting on a tracker or the DHT.
	Peers []torrent.PeerInfo
}

var _ Fetcher = TorrentSwarm{}

// Publish registers a document the store holds so the client serves it, and
// returns the Ref a referrer should carry. Registering is the whole publish
// step: the client announces to the trackers in the metainfo.
func (f TorrentSwarm) Publish(id cid.Cid, announce [][]string) (Ref, error) {
	mi, err := f.Store.MetaInfo(id, announce)
	if err != nil {
		return Ref{}, err
	}
	if _, err := f.Client.AddTorrent(mi); err != nil {
		return Ref{}, fmt.Errorf("cidstore: publishing %s: %w", id, err)
	}
	return Ref{CID: id, InfoHash: mi.HashInfoBytes()}, nil
}

// validateInfo checks what a peer says is behind an info-hash before any of it
// is read.
func validateInfo(info *metainfo.Info, wantName string, maxLen int64) error {
	if info == nil {
		return fmt.Errorf("cidstore: torrent has no info")
	}
	if len(info.Files) != 0 {
		return fmt.Errorf("cidstore: torrent is multi-file (%d files), want one document", len(info.Files))
	}
	if info.Name != wantName {
		return fmt.Errorf("cidstore: torrent names %q, want %q", info.Name, wantName)
	}
	if info.Length <= 0 || info.Length > maxLen {
		return fmt.Errorf("cidstore: torrent is %d bytes, want 1 to %d", info.Length, maxLen)
	}
	return nil
}

// FetchByInfoHash joins the swarm for one document and reads it.
//
// The metainfo comes from the swarm, so only the info-hash has to be known in
// advance; nothing has to serve a .torrent file by name.
func (f TorrentSwarm) FetchByInfoHash(ctx context.Context, ih metainfo.Hash, name string) ([]byte, error) {
	t, _ := f.Client.AddTorrentInfoHash(ih)
	defer t.Drop()
	if len(f.Peers) > 0 {
		t.AddPeers(f.Peers)
	}

	select {
	case <-t.GotInfo():
	case <-ctx.Done():
		return nil, fmt.Errorf("cidstore: waiting for %s info: %w", name, ctx.Err())
	}
	if err := validateInfo(t.Info(), name, MaxDocumentLen); err != nil {
		return nil, err
	}

	t.DownloadAll()
	reader := t.NewReader()
	defer reader.Close()
	body, err := io.ReadAll(reader)
	if err != nil {
		return nil, fmt.Errorf("cidstore: reading %s: %w", name, err)
	}
	return body, nil
}
