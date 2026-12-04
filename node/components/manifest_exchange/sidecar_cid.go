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
	"fmt"

	"github.com/ipfs/go-cid"

	"github.com/erigontech/erigon/node/components/cidstore"
)

// sidecar returns the document a manifest referred, from the store when it is
// already held and from the swarm otherwise.
//
// The info-hash the bytes travel under is a torrent v1 digest, so SHA-1, and
// it is only a locator. The CID is what says these are the bytes the
// publisher meant, and it is checked before they are kept or used.
//
// A manifest from before the CID names none. Then there is nothing to check
// and nothing to key a stored copy by, so the bytes are taken at the word of
// the locator alone — saying nothing is not the same as naming something
// false.
//
// Because a document is named by its content, the copy one peer referred is
// the copy every peer referring it means: it is fetched once ever rather than
// once per peer, which is what makes addressing by CID cheaper than inlining
// the bytes in every bundle.
func sidecar(store *cidstore.Store, what, cidText string, fetch func() ([]byte, error)) ([]byte, error) {
	if cidText == "" {
		return fetch()
	}
	id, err := cid.Decode(cidText)
	if err != nil {
		return nil, fmt.Errorf("%s names a malformed content id %q: %w", what, cidText, err)
	}
	if store != nil {
		if body, getErr := store.Get(id); getErr == nil {
			return body, nil
		}
	}
	body, err := fetch()
	if err != nil {
		return nil, err
	}
	if err := cidstore.Verify(id, body); err != nil {
		return nil, fmt.Errorf("%s: %w", what, err)
	}
	if store != nil {
		if err := store.PutVerified(id, body); err != nil {
			return nil, fmt.Errorf("keeping %s: %w", what, err)
		}
	}
	return body, nil
}

// documentStore is where this node keeps content-named sidecars, or nil when
// trust is not configured and nothing is fetched on its behalf.
func documentStore(cfg *TrustConfig) *cidstore.Store {
	if cfg == nil {
		return nil
	}
	return cfg.Documents
}
