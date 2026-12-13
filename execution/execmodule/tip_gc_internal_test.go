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

func TestTipGCShouldTrigger(t *testing.T) {
	t.Parallel()

	every := 90 * time.Second
	evenNow := time.Unix(2400, 0)
	staleLastGC := func() time.Time { return evenNow.Add(-every) }

	t.Run("switch value", func(t *testing.T) {
		t.Parallel()
		for _, tc := range []struct {
			mode string
			want bool
		}{
			{mode: "", want: false},
			{mode: "off", want: false},
			{mode: "false", want: false},
			{mode: "invalid", want: false},
			{mode: "on", want: true},
			{mode: "ON", want: true},
			{mode: "ab", want: true},
			{mode: "AB", want: true},
		} {
			var g tipGC
			lastGCCalled := false
			got := g.shouldTrigger(tc.mode, every, func() time.Time { return evenNow }, func() time.Time {
				lastGCCalled = true
				return staleLastGC()
			}, 0)
			require.Equal(t, tc.want, got, "mode=%q", tc.mode)
			require.Equal(t, tc.want, g.running.Load(), "mode=%q running", tc.mode)
			require.Equal(t, tc.want, lastGCCalled, "mode=%q lastGC called", tc.mode)
		}
	})

	t.Run("window parity", func(t *testing.T) {
		t.Parallel()
		for _, tc := range []struct {
			unixSec int64
			want    bool
		}{
			{unixSec: 0, want: true},
			{unixSec: 1199, want: true},
			{unixSec: 1200, want: false},
			{unixSec: 2399, want: false},
			{unixSec: 2400, want: true},
			{unixSec: 3599, want: true},
			{unixSec: 3600, want: false},
		} {
			var g tipGC
			now := time.Unix(tc.unixSec, 0)
			lastGCCalled := false
			got := g.shouldTrigger("ab", every, func() time.Time { return now }, func() time.Time {
				lastGCCalled = true
				return now.Add(-every)
			}, 0)
			require.Equal(t, tc.want, got, "unixSec=%d", tc.unixSec)
			require.Equal(t, tc.want, lastGCCalled, "unixSec=%d lastGC called", tc.unixSec)
		}
	})

	t.Run("interval", func(t *testing.T) {
		t.Parallel()
		for _, tc := range []struct {
			name   string
			lastGC time.Time
			want   bool
		}{
			{name: "below interval", lastGC: evenNow.Add(-every + time.Millisecond), want: false},
			{name: "at interval", lastGC: evenNow.Add(-every), want: true},
			{name: "above interval", lastGC: evenNow.Add(-every - time.Second), want: true},
			{name: "zero lastGC", lastGC: time.Time{}, want: true},
			{name: "clock behind lastGC", lastGC: evenNow.Add(time.Second), want: false},
		} {
			var g tipGC
			got := g.shouldTrigger("on", every, func() time.Time { return evenNow }, func() time.Time { return tc.lastGC }, 0)
			require.Equal(t, tc.want, got, tc.name)
			require.Equal(t, tc.want, g.running.Load(), tc.name)
		}
	})

	t.Run("payload in flight", func(t *testing.T) {
		t.Parallel()
		var g tipGC
		lastGCCalled := false
		got := g.shouldTrigger("on", every, func() time.Time { return evenNow }, func() time.Time {
			lastGCCalled = true
			return staleLastGC()
		}, 1)
		require.False(t, got)
		require.False(t, lastGCCalled)
		require.False(t, g.running.Load())

		got = g.shouldTrigger("on", every, func() time.Time { return evenNow }, staleLastGC, 0)
		require.True(t, got)
		require.True(t, g.running.Load())
	})

	t.Run("single flight", func(t *testing.T) {
		t.Parallel()
		var g tipGC
		require.True(t, g.shouldTrigger("on", every, func() time.Time { return evenNow }, staleLastGC, 0))
		require.True(t, g.running.Load())

		lastGCCalled := false
		require.False(t, g.shouldTrigger("on", every, func() time.Time { return evenNow }, func() time.Time {
			lastGCCalled = true
			return staleLastGC()
		}, 0))
		require.False(t, lastGCCalled)

		g.running.Store(false)
		require.True(t, g.shouldTrigger("on", every, func() time.Time { return evenNow }, staleLastGC, 0))
	})
}

func TestTipGCRecordTriggeredGCForeignCount(t *testing.T) {
	t.Parallel()

	var g tipGC
	require.Equal(t, uint64(0), g.recordTriggeredGC(10, 11))
	require.Equal(t, uint64(0), g.recordTriggeredGC(11, 12))
	require.Equal(t, uint64(2), g.recordTriggeredGC(14, 15))
	require.Equal(t, uint64(1), g.recordTriggeredGC(15, 17))
}

func TestBeginPayloadTracksActiveWithoutMempoolWarmup(t *testing.T) {
	t.Parallel()

	module := &ExecModule{}
	require.Equal(t, int32(0), module.activePayloads.Load())
	end1 := module.BeginPayload()
	require.Equal(t, int32(1), module.activePayloads.Load())
	end2 := module.BeginPayload()
	require.Equal(t, int32(2), module.activePayloads.Load())
	end1()
	require.Equal(t, int32(1), module.activePayloads.Load())
	end2()
	require.Equal(t, int32(0), module.activePayloads.Load())
}
