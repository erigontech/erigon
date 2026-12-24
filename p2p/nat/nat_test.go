// Copyright 2015 The go-ethereum Authors
// (original work)
// Copyright 2024 The Erigon Authors
// (modifications)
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

package nat

import (
	"errors"
	"math/rand/v2"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
)

// This test checks that autodisc doesn't hang and returns
// consistent results when multiple goroutines call its methods
// concurrently.
func TestAutoDiscRace(t *testing.T) {
	if testing.Short() {
		t.Skip("too slow for testing.Short")
	}

	ad := startautodisc("thing", func() Interface {
		time.Sleep(500 * time.Millisecond)
		return ExtIP{33, 44, 55, 66}
	})

	// Spawn a few concurrent calls to ad.ExternalIP.
	type rval struct {
		ip  net.IP
		err error
	}
	results := make(chan rval, 50)
	for i := 0; i < cap(results); i++ {
		go func() {
			ip, err := ad.ExternalIP()
			results <- rval{ip, err}
		}()
	}

	// Check that they all return the correct result within the deadline.
	deadline := time.After(2 * time.Second)
	for i := 0; i < cap(results); i++ {
		select {
		case <-deadline:
			t.Fatal("deadline exceeded")
		case rval := <-results:
			if rval.err != nil {
				t.Errorf("result %d: unexpected error: %v", i, rval.err)
			}
			wantIP := net.IP{33, 44, 55, 66}
			if !rval.ip.Equal(wantIP) {
				t.Errorf("result %d: got IP %v, want %v", i, rval.ip, wantIP)
			}
		}
	}
}

func TestPMPStopsWaitingForSilentGateway(t *testing.T) {
	t.Parallel()

	const natPMPPort = 5351
	loopback := net.IPv4(127, byte(1+rand.IntN(254)), byte(rand.IntN(256)), 1)
	gateway, err := net.ListenUDP("udp4", &net.UDPAddr{IP: loopback, Port: natPMPPort})
	if err != nil {
		loopback = net.IPv4(127, 0, 0, 1)
		gateway, err = net.ListenUDP("udp4", &net.UDPAddr{IP: loopback, Port: natPMPPort})
	}
	require.NoError(t, err)
	defer gateway.Close()

	m, err := Parse("pmp:" + loopback.String())
	require.NoError(t, err)
	failed := make(chan error, 1)
	go func() {
		_, err := m.ExternalIP()
		failed <- err
	}()
	select {
	case err := <-failed:
		require.Error(t, err)
	case <-time.After(2 * pmpRequestTimeout):
		t.Fatal("a silent gateway must not block the caller")
	}
}

type lateGateway struct {
	ExtIP
	failures int
	attempts []time.Time
}

func (g *lateGateway) SupportsMapping() bool { return true }

func (g *lateGateway) AddMapping(string, int, int, string, time.Duration) error {
	g.attempts = append(g.attempts, time.Now())
	if len(g.attempts) <= g.failures {
		return errors.New("no answer")
	}
	return nil
}

func TestMapRetriesSoonAfterFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gateway := &lateGateway{failures: 2}
		quit := make(chan struct{})
		start := time.Now()
		go Map(gateway, quit, "tcp", 30303, 30303, "test", log.New())
		time.Sleep(12 * time.Minute)
		close(quit)
		synctest.Wait()

		var attempts []time.Duration
		for _, at := range gateway.attempts {
			attempts = append(attempts, at.Sub(start))
		}
		require.Equal(t, []time.Duration{0, 30 * time.Second, 90 * time.Second, 11*time.Minute + 30*time.Second}, attempts)
	})
}
