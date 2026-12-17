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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A first start holds the storage gate shut for as long as the initial set
// takes to download, so the bound is on the gate's report standing still
// rather than on how long the gate has been shut.
func TestTheStorageGateWatchdogResetsOnAChangedReport(t *testing.T) {
	t.Parallel()
	tick := time.Minute
	stalled, last, action := gateWatchdogStep(initialStateStallAbort-tick, "phase1 indexed 3/9", "phase1 indexed 4/9", tick)
	require.Equal(t, time.Duration(0), stalled)
	require.Equal(t, "phase1 indexed 4/9", last)
	require.Equal(t, gateContinue, action)
}

func TestTheStorageGateWatchdogAbortsWhenTheReportStandsStill(t *testing.T) {
	t.Parallel()
	tick := time.Minute
	const report = "statePending=2"
	var stalled time.Duration
	last := report
	warns, aborts := 0, 0
	for elapsed := time.Duration(0); elapsed <= initialStateStallAbort; elapsed += tick {
		var action gateWatchdogAction
		stalled, last, action = gateWatchdogStep(stalled, last, report, tick)
		switch action {
		case gateWarn:
			warns++
		case gateAbort:
			aborts++
		}
	}
	require.Equal(t, 1, warns, "the warning fires once, not every tick")
	require.Positive(t, aborts, "an unchanged report must end in an abort, not a wait")
	require.Equal(t, report, last)
}
