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

package attester

import (
	"context"
	"errors"
	"time"

	"google.golang.org/grpc/codes"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/eez/l1"
)

// L1 reads the L1 the rollup settles on.
type L1 interface {
	l1.StateReader
	Head(ctx context.Context) (*l1.Header, error)
}

const (
	// provenanceWait bounds the L1 reads of a Finalize, and its wait for
	// this L1 node to reach the block the composer already sees.
	provenanceWait = 3 * time.Second
	provenancePoll = 200 * time.Millisecond
)

// provenance checks what no witness shows: the block L1 settled the rollup
// at, and what the rollup's manager registers.
type provenance struct {
	l1       L1
	registry common.Address
}

// check requires s to extend the block L1 settled the rollup at: an attester
// must not sign a candidate whose parent is only an unsafe or proposed block
// (Rollup0 §6.2). L1's state is read after the parent the posting context
// names, and after the head for a timeless batch. The manager must key the
// proof system with the configured key and sg's address, else the signature
// counts for nothing; without sg, in shadow mode, the manager is not asked.
func (p *provenance) check(ctx context.Context, s *settlement, sg *signer) error {
	ctx, cancel := context.WithTimeout(ctx, provenanceWait)
	defer cancel()
	var last error
	for {
		behind, err := p.read(ctx, s, sg)
		if err == nil || !behind {
			if ctx.Err() != nil && last != nil {
				// The deadline cut this read off: the last whole one answers.
				return last
			}
			return err
		}
		last = err
		select {
		case <-ctx.Done():
			return last
		case <-time.After(provenancePoll):
		}
	}
}

// read checks s once; behind reports a failure this L1 node may clear by
// catching up with the composer's.
func (p *provenance) read(ctx context.Context, s *settlement, sg *signer) (behind bool, err error) {
	at := s.parent
	if !s.live {
		head, err := p.l1.Head(ctx)
		if err != nil {
			return false, refuse(codes.Unavailable, "L1 head: %w", err)
		}
		at = head.Hash
	}
	record, err := l1.ReadRecord(ctx, p.l1, p.registry, s.profile.rollupID, at)
	if err != nil {
		return p.unread(at, err)
	}
	if record.RollupContract == (common.Address{}) {
		return false, refuse(codes.FailedPrecondition, "L1 block %x: %w: rollup %d", at, l1.ErrNoManager, s.profile.rollupID)
	}
	if record.Root != s.pre {
		return !s.live, refuse(codes.FailedPrecondition, "parent %x is not the settled block %x at L1 block %x", s.pre, record.Root, at)
	}
	if sg == nil {
		return false, nil
	}
	ps := s.profile.proofSystem
	key, err := l1.ReadKey(ctx, p.l1, record.RollupContract, ps, at)
	switch {
	case err != nil:
		return p.unread(at, err)
	case key.VKey == (common.Hash{}):
		return false, refuse(codes.FailedPrecondition, "proof system %x is not registered on the manager", ps)
	case key.VKey != s.profile.vkey:
		return false, refuse(codes.FailedPrecondition, "the manager keys proof system %x with %x, not %x", ps, key.VKey, s.profile.vkey)
	case key.Signer != sg.address:
		return false, refuse(codes.FailedPrecondition, "proof system %x accepts %x, not %x", ps, key.Signer, sg.address)
	}
	return false, nil
}

// unread classifies a failed read at L1 block at.
func (p *provenance) unread(at common.Hash, err error) (behind bool, _ error) {
	switch {
	case errors.Is(err, l1.ErrNotCanonical):
		return false, refuse(codes.FailedPrecondition, "L1 block %x: %w", at, err)
	case errors.Is(err, l1.ErrNotFound):
		return true, refuse(codes.Unavailable, "L1 block %x: %w", at, err)
	case errors.Is(err, l1.ErrNotRollups), errors.Is(err, l1.ErrNotManager), errors.Is(err, l1.ErrReverted):
		return false, refuse(codes.FailedPrecondition, "L1 block %x: %w", at, err)
	}
	return false, refuse(codes.Unavailable, "L1 block %x: %w", at, err)
}
