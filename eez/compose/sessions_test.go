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
)

// The session tests are ported from eez-rollup0
// crates/eez-compose-rpc/src/sessions.rs at 4c29db4.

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
// for its first tickets. Its process reconnecting keeps its id and first
// ticket; a new process starts its own, and one without a session ranks as
// newly joined.
func TestReconnectKeepsItsSessionsFirstTicket(t *testing.T) {
	var s sessions
	first, err := s.subscribe(instance(1), "", 5)
	require.NoError(t, err)
	lastNew := uint64(5 + NewlyJoinedTickets - 1)
	require.Equal(t, NewlyJoined, s.standing(instance(1), lastNew))
	require.Equal(t, Established, s.standing(instance(1), lastNew+1))
	again, err := s.subscribe(instance(1), "", 50)
	require.NoError(t, err)
	require.False(t, again.fresh)
	require.NotNil(t, again.replaced, "the older subscription is ended")
	require.Equal(t, first.session, again.session)
	other, err := s.subscribe(instance(2), "", 50)
	require.NoError(t, err)
	require.NotEqual(t, first.session, other.session)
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
	s.unsubscribe(ids[0])
	back, err := s.subscribe(instance(3), "", 0)
	require.NoError(t, err)
	require.NotEqual(t, j.evicted.id, back.session, "the process came back in a new session")
	require.Nil(t, s.in(instance(3), j.evicted.id))
	require.NotNil(t, s.in(instance(3), back.session))
}

// TestSessionsKeepTheOwnComposersPlace: the composer in the sequencer's
// process joins a full table, takes no other's place, and keeps its own while
// disconnected.
func TestSessionsKeepTheOwnComposersPlace(t *testing.T) {
	own := instance(200)
	s := sessions{own: &own}
	for i := range MaxComposers {
		_, err := s.subscribe(instance(byte(i+1)), "", 0)
		require.NoError(t, err)
	}
	j, err := s.subscribe(own, "", 0)
	require.NoError(t, err)
	require.Nil(t, j.evicted)
	require.Len(t, s.connected(), MaxComposers+1)
	s.unsubscribe(j.id)
	_, err = s.subscribe(instance(100), "", 0)
	require.Equal(t, codes.ResourceExhausted, status.Code(err))
	back, err := s.subscribe(own, "", 0)
	require.NoError(t, err)
	require.Equal(t, j.session, back.session)
	require.False(t, back.fresh)

	s = sessions{own: &own}
	for _, i := range []byte{200, 1, 2, 3, 4, 5, 6, 7, 8} {
		_, err := s.subscribe(instance(i), "", 0)
		require.NoError(t, err, "composer %d", i)
	}
}

// TestLogName: a composer is logged by its name, capped and with control
// characters replaced, or by its instance's first four bytes.
func TestLogName(t *testing.T) {
	require.Equal(t, "01010101", logName(" ", instance(1)))
	require.Equal(t, "a�b", logName("a\nb", instance(1)))
	require.Len(t, []rune(logName(strings.Repeat("é", 100), instance(1))), maxNameChars)
}

// TestQueueFrame: frames queue in order for a connected session's writer, up
// to frameQueue; one for a full queue or a disconnected session is dropped.
func TestQueueFrame(t *testing.T) {
	var s sessions
	j, err := s.subscribe(instance(1), "", 0)
	require.NoError(t, err)
	for b := range byte(frameQueue) {
		require.Empty(t, s.get(instance(1)).queueFrame(disposing(b)))
	}
	require.Contains(t, s.get(instance(1)).queueFrame(disposing(0xff)), "full")
	for b := range byte(frameQueue) {
		require.Equal(t, disposing(b), <-j.frames)
	}
	s.unsubscribe(j.id)
	require.Contains(t, s.get(instance(1)).queueFrame(disposing(1)), "disconnected")
}
