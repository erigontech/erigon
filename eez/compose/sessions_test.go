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

package compose

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/erigontech/erigon/eez/compose/composepb"
)

// The session tests are ported from eez-rollup0
// crates/eez-compose-rpc/src/sessions.rs and outbox.rs at 4e99732.

func instance(b byte) Instance {
	var i Instance
	for j := range i {
		i[j] = b
	}
	return i
}

// TestStrikeRanksLastForTheNextTickets: a strike ranks a composer's blocks
// last for the next StrikeTickets tickets and no longer.
func TestStrikeRanksLastForTheNextTickets(t *testing.T) {
	var s sessions
	_, err := s.subscribe(instance(1), "", 1)
	require.NoError(t, err)
	s.strike(instance(1), 10)
	require.Equal(t, Struck, s.standing(instance(1), 11))
	require.Equal(t, Struck, s.standing(instance(1), 10+StrikeTickets))
	require.NotEqual(t, Struck, s.standing(instance(1), 11+StrikeTickets))
}

// TestReconnectKeepsItsSessionsFirstTicket: a session ranks as newly joined
// for its first tickets. Its process reconnecting keeps its first ticket; a
// new process starts its own, and one without a session ranks as newly
// joined.
func TestReconnectKeepsItsSessionsFirstTicket(t *testing.T) {
	var s sessions
	_, err := s.subscribe(instance(1), "", 5)
	require.NoError(t, err)
	lastNew := uint64(5 + NewlyJoinedTickets - 1)
	require.Equal(t, NewlyJoined, s.standing(instance(1), lastNew))
	require.Equal(t, Established, s.standing(instance(1), lastNew+1))
	again, err := s.subscribe(instance(1), "", 50)
	require.NoError(t, err)
	require.False(t, again.fresh)
	require.NotNil(t, again.replaced, "the older subscription is ended")
	_, err = s.subscribe(instance(2), "", 50)
	require.NoError(t, err)
	require.Equal(t, Established, s.standing(instance(1), 50))
	require.Equal(t, NewlyJoined, s.standing(instance(2), 50))
	require.Equal(t, Established, s.standing(instance(2), 50+NewlyJoinedTickets))
	require.Equal(t, NewlyJoined, s.standing(instance(3), 90))
}

// TestOlderTicketsResultKeepsThePace: the result of an older ticket, landing
// after a newer ticket's, leaves the pace the newer one set; block and rich
// Sync tickets are paced apart.
func TestOlderTicketsResultKeepsThePace(t *testing.T) {
	var s sessions
	_, err := s.subscribe(instance(1), "", 1)
	require.NoError(t, err)
	behind := func() bool { return s.get(instance(1)).blockPace.behind }
	s.keptUp(instance(1), 2, false)
	_, fell := s.fellBehind(instance(1), 1, false)
	require.False(t, fell)
	require.False(t, behind())
	_, fell = s.fellBehind(instance(1), 3, false)
	require.True(t, fell)
	s.keptUp(instance(1), 2, false)
	require.True(t, behind())
	require.False(t, s.get(instance(1)).richPace.behind)
}

// TestSessionsTableFull: a ninth process takes the place of the oldest
// disconnected session, and is refused RESOURCE_EXHAUSTED while all eight
// are connected.
func TestSessionsTableFull(t *testing.T) {
	var s sessions
	ids := make([]uint64, MaxComposers)
	for i := range MaxComposers {
		j, err := s.subscribe(instance(byte(i+1)), "", 0)
		require.NoError(t, err)
		ids[i] = j.id
	}
	_, err := s.subscribe(instance(100), "", 0)
	require.Equal(t, codes.ResourceExhausted, status.Code(err))
	s.unsubscribe(ids[5])
	s.unsubscribe(ids[2])
	j, err := s.subscribe(instance(100), "", 0)
	require.NoError(t, err)
	require.Equal(t, instance(3), j.evicted.instance, "the oldest disconnected")
	require.Len(t, s.table, MaxComposers)
	require.Nil(t, s.get(instance(3)))
	require.NotNil(t, s.get(instance(6)))
}

// TestRefusedProcessStaysRefused: a process refused for its unacknowledged
// frames is refused FAILED_PRECONDITION when it subscribes again; a new
// process gets a new numbering.
func TestRefusedProcessStaysRefused(t *testing.T) {
	var s sessions
	first, err := s.subscribe(instance(1), "", 0)
	require.NoError(t, err)
	require.NotNil(t, s.refuse(instance(1)))
	_, err = s.subscribe(instance(1), "", 0)
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	other, err := s.subscribe(instance(2), "", 0)
	require.NoError(t, err)
	require.Greater(t, other.numbering, first.numbering)
}

// TestLogName: a composer is logged by its name, capped and with control
// characters replaced, or by its instance's first four bytes.
func TestLogName(t *testing.T) {
	require.Equal(t, "01010101", logName(" ", instance(1)))
	require.Equal(t, "a�b", logName("a\nb", instance(1)))
	require.Len(t, []rune(logName(strings.Repeat("é", 100), instance(1))), maxNameChars)
}

// TestOutbox: frames are numbered from 1 and kept until acknowledged in their
// numbering; an acknowledgement in another numbering drops nothing, and one
// past MaxUnacknowledged is refused.
func TestOutbox(t *testing.T) {
	o := outbox{numbering: 3}
	for range 3 {
		_, ok := o.push(1, &composepb.Frame{Kind: &composepb.Frame_Dispose{Dispose: &composepb.Dispose{}}})
		require.True(t, ok)
	}
	require.False(t, o.acknowledge(2, 1))
	require.Len(t, o.frames, 3)
	require.True(t, o.acknowledge(3, 1))
	after := o.after(2)
	require.Len(t, after, 1)
	require.Equal(t, uint64(3), after[0].GetSeq())
	require.Equal(t, uint64(1), after[0].GetRollupId())
	for len(o.frames) < MaxUnacknowledged {
		_, ok := o.push(1, &composepb.Frame{})
		require.True(t, ok)
	}
	_, ok := o.push(1, &composepb.Frame{})
	require.False(t, ok)
}
