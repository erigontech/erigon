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

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/eez/compose/composepb"
	"github.com/erigontech/erigon/eez/seqsig"
)

// Composer answers a settlement's rich Sync tickets, by itself or through
// remote composers.
type Composer interface {
	// Ticket answers t within its time left.
	Ticket(ctx context.Context, t *composepb.Ticket) *composepb.Answer
	// Outcome takes what became of the rich Sync block Ticket or Outcome
	// answered last, and returns another to take in its place, nil for none.
	Outcome(o SyncOutcome) *composepb.RichSyncBlock
	// Dispose applies recovery's charges on the held transactions of the
	// batches it names, each named once. It may run while a ticket is
	// answered.
	Dispose(d *composepb.Dispose)
}

// OutcomeKind is what became of a rich Sync block the settlement took.
type OutcomeKind uint8

const (
	// NotPosted: its batch could not be built or posted in time.
	NotPosted OutcomeKind = iota
	// Staged: its batch is signed and staged.
	Staged
	// ProverFailed: the provers could not finish its proof.
	ProverFailed
	// Rejected: the provers rejected it.
	Rejected
	// BlockRefused: the node refused to import its block.
	BlockRefused
)

func (k OutcomeKind) String() string {
	switch k {
	case Staged:
		return "staged"
	case ProverFailed:
		return "prover_failed"
	case Rejected:
		return "rejected"
	case BlockRefused:
		return "block_refused"
	}
	return "not_posted"
}

// SyncOutcome is what became of the rich Sync block Block.
type SyncOutcome struct {
	Block seqsig.BlockID
	Kind  OutcomeKind
	// Batch is the staged batch, by its posting's hash.
	Batch common.Hash
	// Charge reports a provers' failure each of the block's transactions is
	// charged for.
	Charge bool
	// Culprit is the held transaction a rejection names, zero for none.
	Culprit common.Hash
}

// Frame returns the outcome frame of o for its composer's ticket, nil when o
// charges none of the block's transactions: the composer reads from the
// chain whether the block joined it.
func (o SyncOutcome) Frame(ticket uint64) *composepb.Outcome {
	f := &composepb.Outcome{TicketId: &ticket, Block: &composepb.BlockRef{Number: &o.Block.Number, Hash: o.Block.Hash[:]}}
	switch o.Kind {
	case ProverFailed:
		f.Kind = &composepb.Outcome_ProverFailed{ProverFailed: &composepb.ProverFailed{ChargeAttempt: &o.Charge}}
	case Rejected:
		r := &composepb.Rejected{}
		if o.Culprit != (common.Hash{}) {
			r.Culprit = o.Culprit[:]
		}
		f.Kind = &composepb.Outcome_Rejected{Rejected: r}
	case BlockRefused:
		f.Kind = &composepb.Outcome_BlockRefused{BlockRefused: &composepb.Unit{}}
	default:
		return nil
	}
	return f
}

// InProcess is the composer of the settlement's own process.
type InProcess struct{ RichComposer }

var _ Composer = InProcess{}

// Outcome passes o on when it charges transactions; no other block takes its
// place.
func (c InProcess) Outcome(o SyncOutcome) *composepb.RichSyncBlock {
	if f := o.Frame(0); f != nil {
		c.RichComposer.Outcome(f)
	}
	return nil
}
