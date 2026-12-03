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
	"bytes"
	"context"
	"fmt"
	"time"

	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/ipfs/go-cid"
)

// pieceLength is one piece for any document this store holds. A UCAN is a few
// kilobytes, so splitting it buys nothing and costs a piece table.
const pieceLength = 1 << 18

// Ref names a document and says where to look for it.
//
// Both are needed and neither substitutes for the other: an info-hash cannot
// be computed from a CID, and a CID cannot be computed from an info-hash. The
// CID decides whether the bytes are right; the info-hash only decides where to
// ask.
type Ref struct {
	CID      cid.Cid
	InfoHash metainfo.Hash
}

// Fetcher gets a torrent's single file by info-hash. The torrent client
// implements it; the store never holds one, so a client can be shared with
// whatever else in the process already has one.
type Fetcher interface {
	FetchByInfoHash(ctx context.Context, ih metainfo.Hash, name string) ([]byte, error)
}

// MetaInfo renders the torrent for a document the store holds. announce is
// where to announce it and is deliberately outside the info dict, so adding a
// tracker does not rename the document.
func (s *Store) MetaInfo(id cid.Cid, announce [][]string) (*metainfo.MetaInfo, error) {
	body, err := s.Get(id)
	if err != nil {
		return nil, err
	}
	info := metainfo.Info{
		Name:        id.String(),
		Length:      int64(len(body)),
		PieceLength: pieceLength,
	}
	info.Pieces, err = metainfo.GeneratePieces(bytes.NewReader(body), info.PieceLength, nil)
	if err != nil {
		return nil, fmt.Errorf("cidstore: pieces for %s: %w", id, err)
	}
	infoBytes, err := bencode.Marshal(info)
	if err != nil {
		return nil, fmt.Errorf("cidstore: %w", err)
	}
	return &metainfo.MetaInfo{
		CreationDate: time.Now().Unix(),
		CreatedBy:    "erigon",
		InfoBytes:    infoBytes,
		AnnounceList: announce,
	}, nil
}

// Describe is the Ref a publisher hands out for a document it holds.
func (s *Store) Describe(id cid.Cid, announce [][]string) (Ref, error) {
	mi, err := s.MetaInfo(id, announce)
	if err != nil {
		return Ref{}, err
	}
	return Ref{CID: id, InfoHash: mi.HashInfoBytes()}, nil
}

// Fetch returns a document, going to the swarm only if the store does not
// already hold it.
//
// What comes back is checked against the CID before it is kept, so a locator
// that is wrong, stale or hostile costs a retry rather than producing a wrong
// answer.
func Fetch(ctx context.Context, store *Store, from Fetcher, ref Ref) ([]byte, error) {
	if !ref.CID.Defined() {
		return nil, fmt.Errorf("cidstore: fetch needs a cid")
	}
	if store.Has(ref.CID) {
		return store.Get(ref.CID)
	}
	body, err := from.FetchByInfoHash(ctx, ref.InfoHash, ref.CID.String())
	if err != nil {
		return nil, fmt.Errorf("cidstore: fetching %s: %w", ref.CID, err)
	}
	if err := store.PutVerified(ref.CID, body); err != nil {
		return nil, err
	}
	return body, nil
}
