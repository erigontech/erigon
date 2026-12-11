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

// Package compose carries compose.v1, the link between a sequencer and the
// composers that build its blocks.
package compose

import (
	"context"

	"github.com/erigontech/erigon/eez/compose/composepb"
)

// Composer is a composer as the sequencer's settlement sees it: compose.v1's
// tickets, outcome and dispose frames, without their transport.
type Composer interface {
	// Ticket answers t within its time left.
	Ticket(ctx context.Context, t *composepb.Ticket) *composepb.Answer
	// Outcome applies what became of a rich Sync block the sequencer took,
	// and returns another rich Sync block to take in its place, nil for
	// none.
	Outcome(o *composepb.Outcome) *composepb.RichSyncBlock
	// Dispose applies recovery's decisions on the held transactions of
	// settled or failed batches. It may run while a ticket is answered.
	Dispose(d *composepb.Dispose)
}
