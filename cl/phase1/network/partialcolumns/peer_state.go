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

package partialcolumns

import (
	"bytes"
	"errors"
	"fmt"
	"time"

	"github.com/OffchainLabs/go-bitfield"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
)

const (
	// The node repeats its requests while a column is incomplete, because an RPC can be lost and Lighthouse forgets the
	// requests of a peer after 5 heartbeats. It repeats them sooner once and if the peer has a cell that the node misses.
	// The intervals are a bit shorter than full refreshes, so that a refresh does not come just before the end of one.
	repeatInterval      = 3*refreshInterval - 100*time.Millisecond
	quickRepeatInterval = refreshInterval - 100*time.Millisecond
	// A peer that still requests a cell this long after it was sent did not get it. Then the cell is sent again, at most
	// maxResends times.
	resendAfter = time.Second
	maxResends  = 2
)

var errNonCanonicalSSZ = errors.New("non-canonical SSZ")

// outboundStream identifies one outbound stream to a peer.
type outboundStream struct{ _ byte }

// peerState is what the node knows about a peer for one column. It is only used on the pubsub loop. A bitlist has one
// bit for each blob and is nil before the first message.
type peerState struct {
	stream *outboundStream

	available bitfield.Bitlist // every cell that the peer said it has
	requests  bitfield.Bitlist // from its last message

	sent    bitfield.Bitlist // cells that were sent to the peer and that it did not confirm
	sentAt  time.Time        // when the oldest of them was sent
	resends int

	told    bitfield.Bitlist // the cells that the peer knows the node has
	toldAt  time.Time
	repeats int
}

// update takes new metadata of the peer. A peer only adds to its available cells.
func (p *peerState) update(available, requests bitfield.Bitlist, now time.Time) {
	if p.available.Len() == available.Len() {
		available, _ = available.Or(p.available)
	}
	p.available, p.requests = available, requests

	lost := false
	for _, blob := range p.sent.BitIndices() {
		if available.BitAt(uint64(blob)) {
			p.sent.SetBitAt(uint64(blob), false)
		} else if requests.BitAt(uint64(blob)) {
			lost = true
		}
	}
	if lost && now.Sub(p.sentAt) >= resendAfter && p.resends < maxResends {
		p.resends++
		p.sent = nil
	}
}

// wantedCells returns the cells of the column that the peer requests and did not get yet.
func (p *peerState) wantedCells(column *columnSnapshot) bitfield.Bitlist {
	wanted := bitfield.NewBitlist(uint64(len(column.cells)))
	if p.requests.Len() != wanted.Len() {
		return wanted
	}
	for i, cell := range column.cells {
		blob := uint64(i)
		if cell != nil && p.requests.BitAt(blob) && !p.available.BitAt(blob) && !p.sent.BitAt(blob) {
			wanted.SetBitAt(blob, true)
		}
	}
	return wanted
}

// needsMetadata reports whether the peer has to be told which cells the node has and misses.
func (p *peerState) needsMetadata(column *columnSnapshot, have bitfield.Bitlist, now time.Time) bool {
	if !bytes.Equal(p.told, have) {
		return true
	}
	if column.missing == 0 {
		return false
	}
	interval := repeatInterval
	if p.repeats == 0 || p.offers(column) {
		interval = quickRepeatInterval
	}
	return now.Sub(p.toldAt) >= interval
}

// offers reports whether the peer has a cell that the node misses.
func (p *peerState) offers(column *columnSnapshot) bool {
	for blob, cell := range column.cells {
		if cell == nil && p.available.BitAt(uint64(blob)) {
			return true
		}
	}
	return false
}

// delivered notes a message with the metadata and the given cells that is on its way to the peer.
func (p *peerState) delivered(have, cells bitfield.Bitlist, now time.Time) {
	if bytes.Equal(p.told, have) {
		p.repeats++
	}
	p.told, p.toldAt = have, now
	if cells.Count() == 0 {
		return
	}
	if p.sent.Len() != cells.Len() || p.sent.Count() == 0 {
		p.sent, p.sentAt = bitfield.NewBitlist(cells.Len()), now
	}
	p.sent, _ = p.sent.Or(cells)
}

func (c *columnSnapshot) have() bitfield.Bitlist {
	have := bitfield.NewBitlist(uint64(len(c.cells)))
	for blob, cell := range c.cells {
		have.SetBitAt(uint64(blob), cell != nil)
	}
	return have
}

// encodeCells encodes the given cells of the column as a partial message.
func (c *columnSnapshot) encodeCells(cells bitfield.Bitlist) ([]byte, error) {
	sidecar := cltypes.NewPartialDataColumnSidecar(c.version)
	sidecar.CellsPresentBitmap = toBitList(cells)
	for _, blob := range cells.BitIndices() {
		sidecar.PartialColumn.Append(c.cells[blob])
		sidecar.KzgProofs.Append(c.proofs[blob])
	}
	return sidecar.EncodeSSZ(nil)
}

// encodeMetadata tells a peer which cells the node has. It requests all cells: a peer sends only the ones that are not
// available, and Lighthouse expects that a request is never withdrawn.
func encodeMetadata(version clparams.StateVersion, have bitfield.Bitlist) ([]byte, error) {
	metadata := cltypes.NewPartialDataColumnPartsMetadata(version)
	metadata.Available = toBitList(have)
	metadata.Requests = toBitList(bitfield.NewBitlist(have.Len()).Not())
	return metadata.EncodeSSZ(nil)
}

func decodeMetadata(data []byte, maxBlobs uint64) (available, requests bitfield.Bitlist, err error) {
	metadata := cltypes.NewPartialDataColumnPartsMetadata(clparams.GloasVersion)
	if err := decodeCanonicalSSZ(metadata, data, clparams.GloasVersion); err != nil {
		return nil, nil, err
	}
	available, requests = metadata.Available.Bytes(), metadata.Requests.Bytes()
	if blobs := available.Len(); blobs == 0 || blobs > maxBlobs || requests.Len() != blobs {
		return nil, nil, fmt.Errorf("parts metadata has %d available and %d requests bits, want 1 to %d", blobs, requests.Len(), maxBlobs)
	}
	return available, requests, nil
}

func toBitList(bits bitfield.Bitlist) *solid.BitList {
	return solid.BitlistFromBytes(bits, len(bits)*8)
}

type sszObject interface {
	DecodeSSZ(buf []byte, version int) error
	EncodeSSZ(buf []byte) ([]byte, error)
}

func decodeCanonicalSSZ(obj sszObject, data []byte, version clparams.StateVersion) error {
	if err := obj.DecodeSSZ(data, int(version)); err != nil {
		return err
	}
	canonical, err := obj.EncodeSSZ(make([]byte, 0, len(data)))
	if err != nil {
		return err
	}
	if !bytes.Equal(canonical, data) {
		return errNonCanonicalSSZ
	}
	return nil
}
