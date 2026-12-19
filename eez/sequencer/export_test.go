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

package sequencer

import (
	"context"
	"time"

	"github.com/erigontech/erigon/eez/l1"
)

// PendingHead takes the head waiting for the schedule.
func (s *Service) PendingHead() l1.Header { return <-s.heads }

// Dropped returns the number of envelopes dropped before the publisher took
// them.
func (s *HeadSigner) Dropped() uint64 { return s.dropped.Load() }

// SetClock makes now the sequencer's clock.
func (s *Sequencer) SetClock(now func() time.Time) { s.now = now }

// LiveBlock handles the Live tick at the timestamp of the head's child, which
// alone is due. A sequencer yet to have a trigger takes one at genesis.
func (s *Sequencer) LiveBlock(ctx context.Context) error {
	head, err := s.committer.Head(ctx)
	if err != nil {
		return err
	}
	if s.latest == nil {
		s.latest = &SyncSlot{}
	}
	now := s.now
	defer func() { s.now = now }()
	s.now = func() time.Time { return time.Unix(int64(head.Time+s.l2.BlockInterval), 0) }
	return s.Handle(ctx, LiveTick{})
}
