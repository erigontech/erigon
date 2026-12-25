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

package telemetry

import (
	"sync"
	"time"
)

const (
	dedupSlots  = 64
	maxReceipts = 4096
)

// receiptWindow keeps the first receipt of each gossip message for dedupSlots, at most maxReceipts at a time.
type receiptWindow struct {
	chain       Chain
	event       string
	dedupSlots  uint64
	maxReceipts int

	mu sync.Mutex
	// An empty receipt marks a withheld message.
	observations map[string]*observation
	lastSlot     uint64
	// After a delivery found the budget full, a copy seen before this slot may not be the first one.
	withheldUntil uint64
}

type observation struct {
	receipt string
	slot    uint64
}

func newReceiptWindow(chain Chain, event string, windowSlots uint64, capacity int) *receiptWindow {
	observationLosses.WithLabelValues(event, lossCapacity)
	return &receiptWindow{
		chain:        chain,
		event:        event,
		dedupSlots:   windowSlots,
		maxReceipts:  capacity,
		observations: make(map[string]*observation),
	}
}

// slotAt is the slot on this node's clock; it never goes back.
func (w *receiptWindow) slotAt(now time.Time) uint64 {
	var slot uint64
	if since := now.Sub(w.chain.GenesisTime); since > 0 && w.chain.SlotDuration > 0 {
		slot = uint64(since / w.chain.SlotDuration)
	}
	return max(slot, w.lastSlot)
}

// observe gives the receipt of a delivery and whether it is the first delivery of its message in the window. newReceipt
// is called only for a first delivery.
func (w *receiptWindow) observe(key string, now time.Time, newReceipt func() string) (string, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	slot := w.slotAt(now)
	if slot > w.lastSlot {
		w.lastSlot = slot
		for k, o := range w.observations {
			if slot >= o.slot+w.dedupSlots {
				delete(w.observations, k)
			}
		}
	}
	o := w.observations[key]
	switch {
	case o != nil && o.receipt != "":
		return o.receipt, false
	case o != nil:
		o.slot = slot
	case len(w.observations) >= w.maxReceipts:
		w.withheldUntil = max(w.withheldUntil, slot+w.dedupSlots)
		observationLosses.WithLabelValues(w.event, lossCapacity).Inc()
	case slot < w.withheldUntil:
		w.observations[key] = &observation{slot: slot}
	default:
		receipt := newReceipt()
		w.observations[key] = &observation{receipt: receipt, slot: slot}
		return receipt, true
	}
	return "", false
}
