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

package rpc

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestWaitHeadWithoutHeadsSubscriptionDoesNotWait(t *testing.T) {
	var o headOrder
	start := time.Now()
	o.waitHead(10, time.Minute)
	require.Less(t, time.Since(start), time.Second)
}

func TestWaitHeadReturnsWhenTheHeadIsWritten(t *testing.T) {
	var o headOrder
	o.track()
	go func() {
		time.Sleep(10 * time.Millisecond)
		o.headWritten(9)
		o.headWritten(10)
	}()
	start := time.Now()
	o.waitHead(10, time.Minute)
	require.Less(t, time.Since(start), 30*time.Second)
}

func TestWaitHeadReturnsAtOnceForAWrittenHead(t *testing.T) {
	var o headOrder
	o.track()
	o.headWritten(11)
	start := time.Now()
	o.waitHead(10, time.Minute)
	require.Less(t, time.Since(start), time.Second)
}

func TestWaitHeadGivesUpAfterMaxWait(t *testing.T) {
	var o headOrder
	o.track()
	start := time.Now()
	o.waitHead(10, 20*time.Millisecond)
	require.GreaterOrEqual(t, time.Since(start), 20*time.Millisecond)
}

func TestWaitHeadStopsWaitingOnceTheHeadsSubscriptionIsGone(t *testing.T) {
	var o headOrder
	untrack := o.track()
	untrack()
	untrack()
	start := time.Now()
	o.waitHead(10, time.Minute)
	require.Less(t, time.Since(start), time.Second)
}
