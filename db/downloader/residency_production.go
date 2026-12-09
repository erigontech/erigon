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
	"context"
	"time"

	"github.com/erigontech/erigon/common/log/v3"
)

// residencyCarry is the residency state that has to outlive a publish round.
// The sequence in particular: a consumer keeps the highest it has seen, so a
// round that restarted from zero would publish a document nobody adopts.
type residencyCarry struct {
	seq   uint64
	rev   string
	hash  [20]byte
	input *residencyInput
}

func (d *Downloader) takeResidencyCarry(pub *RollingV2Publisher) {
	if d == nil || pub == nil {
		return
	}
	pub.mu.Lock()
	carry := residencyCarry{seq: pub.residencySeq, rev: pub.residencyRev, hash: pub.residencyHash, input: pub.residency}
	pub.mu.Unlock()

	d.lock.Lock()
	d.residency = carry
	d.lock.Unlock()
}

func (d *Downloader) giveResidencyCarry(pub *RollingV2Publisher) {
	if d == nil || pub == nil {
		return
	}
	d.lock.RLock()
	carry := d.residency
	d.lock.RUnlock()

	pub.mu.Lock()
	defer pub.mu.Unlock()
	pub.residencySeq = carry.seq
	pub.residencyRev = carry.rev
	pub.residencyHash = carry.hash
	if carry.input != nil {
		pub.residency = carry.input
	}
}

// startResidencyLoop renews this node's lease on its own cadence, because a
// quiet node publishes no manifest and a lapsed lease stops counting toward
// availability. Reports whether this call started it.
func (d *Downloader) startResidencyLoop() bool {
	if d == nil {
		return false
	}
	d.lock.Lock()
	if d.residencyLoopRunning {
		d.lock.Unlock()
		return false
	}
	d.residencyLoopRunning = true
	d.lock.Unlock()

	ctx := d.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	go func() {
		ticker := time.NewTicker(ResidencyRenewal / 4)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := d.renewResidency(ctx); err != nil {
					d.log(log.LvlWarn, "[chaintoml] renewing residency failed", "err", err)
				}
			}
		}
	}()
	return true
}

// renewResidency re-emits the standing claim with a fresh lease. The round's
// publisher is gone by now, so this builds one and hands it the carry; an
// unchanged claim serialises identically and keeps its sequence.
func (d *Downloader) renewResidency(ctx context.Context) error {
	d.lock.RLock()
	hasClaim := d.residency.input != nil
	d.lock.RUnlock()
	if !hasClaim {
		return nil
	}
	pub, err := NewRollingV2Publisher(d.snapDir(), d.torrentFS, d)
	if err != nil {
		return err
	}
	d.giveResidencyCarry(pub)
	if err := pub.PublishResidency(ctx, time.Now()); err != nil {
		return err
	}
	d.takeResidencyCarry(pub)
	return nil
}
