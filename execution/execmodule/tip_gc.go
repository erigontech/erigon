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

package execmodule

import (
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"strings"
	"sync/atomic"
	"time"

	"github.com/erigontech/erigon/common/dbg"
)

const tipGCABWindowSeconds = 1200

var logNpPhases = dbg.EnvBool("NEWPAYLOAD_PHASES", false)

type tipGC struct {
	running      atomic.Bool
	lastNumGC    uint64
	hasTriggered bool
}

func (g *tipGC) shouldTrigger(mode string, every time.Duration, now func() time.Time, lastGC func() time.Time, activePayloads int32) bool {
	if mode == "" {
		return false
	}
	t := now()
	switch {
	case strings.EqualFold(mode, "on"):
	case strings.EqualFold(mode, "ab"):
		if (t.Unix()/tipGCABWindowSeconds)%2 != 0 {
			return false
		}
	default:
		return false
	}
	if activePayloads > 0 || g.running.Load() {
		return false
	}
	if last := lastGC(); !last.IsZero() && t.Sub(last) < every {
		return false
	}
	return g.running.CompareAndSwap(false, true)
}

func (g *tipGC) recordTriggeredGC(numGCBefore, numGCAfter uint64) uint64 {
	base := numGCBefore
	if g.hasTriggered {
		base = g.lastNumGC
	}
	var foreign uint64
	if numGCAfter > base+1 {
		foreign = numGCAfter - base - 1
	}
	g.lastNumGC = numGCAfter
	g.hasTriggered = true
	return foreign
}

func readLastGCTime() time.Time {
	var stats debug.GCStats
	debug.ReadGCStats(&stats)
	if stats.NumGC == 0 {
		return time.Time{}
	}
	return stats.LastGC
}

func readHeapInuseAndNumGC() (heapInuse, numGC uint64) {
	s := []metrics.Sample{
		{Name: "/memory/classes/heap/objects:bytes"},
		{Name: "/memory/classes/heap/unused:bytes"},
		{Name: "/gc/cycles/total:gc-cycles"},
	}
	metrics.Read(s)
	return s[0].Value.Uint64() + s[1].Value.Uint64(), s[2].Value.Uint64()
}

func (e *ExecModule) maybeTriggerTipGC() {
	if dbg.TipGCAfterFCU == "" {
		return
	}
	if e.backgroundCtx != nil && e.backgroundCtx.Err() != nil {
		return
	}
	if !e.tipGC.shouldTrigger(dbg.TipGCAfterFCU, dbg.TipGCAfterFCUEvery, time.Now, readLastGCTime, e.activePayloads.Load()) {
		return
	}
	go e.runTipGC()
}

func (e *ExecModule) runTipGC() {
	defer e.tipGC.running.Store(false)
	if e.activePayloads.Load() > 0 {
		return
	}
	if !logNpPhases || e.logger == nil {
		runtime.GC()
		return
	}
	heapInuseBefore, numGCBefore := readHeapInuseAndNumGC()
	start := time.Now()
	runtime.GC()
	took := time.Since(start)
	heapInuseAfter, numGCAfter := readHeapInuseAndNumGC()
	foreign := e.tipGC.recordTriggeredGC(numGCBefore, numGCAfter)
	e.logger.Info("[np-phase] gc",
		"start", start.UnixMilli(),
		"took", took,
		"heapInuseBefore", heapInuseBefore,
		"heapInuseAfter", heapInuseAfter,
		"numGC", numGCAfter,
		"foreign", foreign,
	)
}
