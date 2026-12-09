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
	"sort"
	"sync"
	"time"
)

// ResidencyView is what this node has been told about where pieces are. It
// holds no belief: whether an artefact is canonical is the catalogue's
// business, and a peer holding one piece believes exactly as much as one
// holding all of them.
//
// One document per issuer, the highest sequence it has sent. A claim is
// replaced whole rather than merged, because the document states what its
// issuer holds now - not what it has ever held.
type ResidencyView struct {
	mu     sync.Mutex
	byPeer map[string]*ResidencyDoc
}

func NewResidencyView() *ResidencyView {
	return &ResidencyView{byPeer: map[string]*ResidencyDoc{}}
}

// Observe records an issuer's residency document, ignoring one that is older
// than what the issuer has already said.
func (v *ResidencyView) Observe(peerID string, doc *ResidencyDoc) {
	if v == nil || doc == nil || peerID == "" {
		return
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if held, ok := v.byPeer[peerID]; ok && held.Seq > doc.Seq {
		return
	}
	v.byPeer[peerID] = doc
}

// Forget drops an issuer's claims, for a peer that has gone away.
func (v *ResidencyView) Forget(peerID string) {
	if v == nil {
		return
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	delete(v.byPeer, peerID)
}

// spec:Residency.pieceResident
// Holders names the peers claiming a data piece of a generation at a given
// time, sorted. A lapsed lease is not a holding.
func (v *ResidencyView) Holders(name, root string, piece uint64, at time.Time) []string {
	return v.holders(name, root, piece, at, false)
}

// ParityHolders is Holders for a parity piece. A peer holding parity holds
// something of the artefact, but not the data piece at that index.
func (v *ResidencyView) ParityHolders(name, root string, piece uint64, at time.Time) []string {
	return v.holders(name, root, piece, at, true)
}

func (v *ResidencyView) holders(name, root string, piece uint64, at time.Time, parity bool) []string {
	if v == nil {
		return nil
	}
	v.mu.Lock()
	defer v.mu.Unlock()

	var out []string
	for peerID, doc := range v.byPeer {
		held := doc.HoldsPiece(name, root, piece, at)
		if parity {
			held = doc.HoldsParityPiece(name, root, piece, at)
		}
		if held {
			out = append(out, peerID)
		}
	}
	sort.Strings(out)
	return out
}
