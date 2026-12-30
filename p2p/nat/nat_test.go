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
	"encoding/binary"
	"errors"
	"math/rand/v2"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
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

type flakyDevice struct {
	ExtIP
	failing bool
}

func (d *flakyDevice) AddMapping(string, int, int, string, time.Duration) (uint16, error) {
	if d.failing {
		return 0, errors.New("timeout")
	}
	return 1, nil
}

func mapPort(ad Interface) error {
	_, err := ad.AddMapping("udp", 1, 1, "test", time.Minute)
	return err
}

func TestAutoDiscReplacesFailingDevice(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls int
		ad := startautodisc("thing", func() Interface {
			if calls++; calls == 1 {
				return &flakyDevice{failing: true}
			}
			return ExtIP{33, 44, 55, 66}
		})

		require.Error(t, mapPort(ad))
		time.Sleep(mapRefreshInterval)
		require.NoError(t, mapPort(ad))
	})
}

func TestAutoDiscBacksOff(t *testing.T) {
	for name, device := range map[string]Interface{"no router": nil, "refusing router": &flakyDevice{failing: true}} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var calls int
				ad := startautodisc("thing", func() Interface { calls++; return device })

				for range 24 * 60 {
					require.Error(t, mapPort(ad))
					time.Sleep(time.Minute)
				}
				require.Greater(t, calls, 20)
				require.Less(t, calls, 35)
			})
		})
	}
}

func TestAutoDiscConcurrentCallersShareRetry(t *testing.T) {
	var calls atomic.Int32
	ad := startautodisc("thing", func() Interface {
		if calls.Add(1) == 1 {
			return nil
		}
		time.Sleep(50 * time.Millisecond)
		return ExtIP{33, 44, 55, 66}
	})

	_, err := ad.ExternalIP()
	require.Error(t, err)
	ad.(*autodisc).retryAt = time.Time{}
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			ip, err := ad.ExternalIP()
			assert.NoError(t, err)
			assert.Equal(t, net.IP{33, 44, 55, 66}, ip)
			_ = ad.String()
		})
	}
	wg.Wait()
	require.EqualValues(t, 2, calls.Load())
}

func TestAutoDiscKeepsWorkingDevice(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls int
		device := new(flakyDevice)
		ad := startautodisc("thing", func() Interface {
			if calls++; calls == 1 {
				return device
			}
			return nil
		})

		require.NoError(t, mapPort(ad))
		device.failing = true
		require.Error(t, mapPort(ad))
		device.failing = false
		require.NoError(t, mapPort(ad))
		time.Sleep(2 * maxDiscoveryBackoff)
		require.NoError(t, mapPort(ad))
		require.Equal(t, 1, calls, "a device that works again must not be discovered again")

		device.failing = true
		require.Error(t, mapPort(ad))
		device.failing = false
		time.Sleep(mapRefreshInterval)
		require.NoError(t, mapPort(ad), "a discovery that finds nothing must keep the known device")
		require.Equal(t, 2, calls)
	})
}

func TestAutoDiscQuietTimeResetsBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls int
		device := new(flakyDevice)
		ad := startautodisc("thing", func() Interface {
			if calls++; calls < 10 {
				return nil
			}
			return device
		})

		for range 10 {
			_ = mapPort(ad)
			time.Sleep(maxDiscoveryBackoff)
		}
		require.Equal(t, 10, calls)
		time.Sleep(maxDiscoveryBackoff + time.Second)
		device.failing = true
		require.Error(t, mapPort(ad))
		require.Error(t, mapPort(ad))
		require.Equal(t, 11, calls)
		time.Sleep(minDiscoveryBackoff)
		require.Error(t, mapPort(ad))
		require.Equal(t, 12, calls, "a router that worked for long must be looked for again after the shortest wait")
	})
}

type udpRefusingDevice struct{ ExtIP }

func (udpRefusingDevice) AddMapping(protocol string, _, _ int, _ string, _ time.Duration) (uint16, error) {
	if protocol == "udp" {
		return 0, errors.New("ConflictInMappingEntry")
	}
	return 1, nil
}

func TestAutoDiscBacksOffWhenOneMappingWorks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls int
		ad := startautodisc("thing", func() Interface { calls++; return udpRefusingDevice{} })

		for range 24 * 6 {
			_, err := ad.AddMapping("udp", 1, 1, "discovery", mapRefreshInterval)
			require.Error(t, err)
			_, err = ad.AddMapping("tcp", 1, 1, "p2p", mapRefreshInterval)
			require.NoError(t, err)
			time.Sleep(mapRefreshInterval)
		}
		require.Greater(t, calls, 10)
		require.Less(t, calls, 35)
	})
}

func TestAutoDiscAnswersDuringDiscovery(t *testing.T) {
	var calls atomic.Int32
	release := make(chan struct{})
	defer close(release)
	ad := startautodisc("thing", func() Interface {
		if calls.Add(1) > 1 {
			<-release
		}
		return &flakyDevice{failing: true}
	})
	require.Error(t, mapPort(ad))
	ad.(*autodisc).retryAt = time.Time{}
	go func() { _ = mapPort(ad) }()
	require.Eventually(t, func() bool { return calls.Load() == 2 }, 5*time.Second, time.Millisecond)

	answered := make(chan struct{})
	go func() {
		_ = ad.String()
		_ = ad.DeleteMapping("udp", 1, 1)
		close(answered)
	}()
	select {
	case <-answered:
	case <-time.After(time.Second):
		t.Fatal("a running discovery must not block String and DeleteMapping")
	}
}

func TestAutoDiscDeleteMappingDoesNotDiscover(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls int
		ad := startautodisc("thing", func() Interface { calls++; return nil })

		require.Error(t, ad.DeleteMapping("udp", 1, 1))
		require.Zero(t, calls)
	})
}

func listenNATPMP(t *testing.T) (*net.UDPConn, net.IP) {
	t.Helper()
	const natPMPPort = 5351
	loopback := net.IPv4(127, byte(1+rand.IntN(254)), byte(rand.IntN(256)), 1)
	gateway, err := net.ListenUDP("udp4", &net.UDPAddr{IP: loopback, Port: natPMPPort})
	if err != nil {
		loopback = net.IPv4(127, 0, 0, 1)
		gateway, err = net.ListenUDP("udp4", &net.UDPAddr{IP: loopback, Port: natPMPPort})
	}
	require.NoError(t, err)
	t.Cleanup(func() { _ = gateway.Close() })
	return gateway, loopback
}

func TestPMPStopsWaitingForSilentGateway(t *testing.T) {
	const callerLimit = 5 * time.Second
	require.Positive(t, pmpRequestTimeout)
	require.Less(t, pmpRequestTimeout, callerLimit)
	previous := pmpRequestTimeout
	pmpRequestTimeout = 400 * time.Millisecond
	t.Cleanup(func() { pmpRequestTimeout = previous })

	_, loopback := listenNATPMP(t)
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
	case <-time.After(callerLimit):
		t.Fatal("a silent gateway must not block the caller")
	}
}

type lateGateway struct {
	ExtIP
	failures int
	attempts []time.Time
}

func (g *lateGateway) SupportsMapping() bool { return true }

func (g *lateGateway) AddMapping(_ string, extport, _ int, _ string, _ time.Duration) (uint16, error) {
	g.attempts = append(g.attempts, time.Now())
	if len(g.attempts) <= g.failures {
		return 0, errors.New("no answer")
	}
	return uint16(extport), nil
}

func TestMapRetriesSoonAfterFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gateway := &lateGateway{failures: 2}
		quit := make(chan struct{})
		start := time.Now()
		go Map(gateway, quit, "tcp", 30303, 30303, "test", log.New(), nil)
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

func TestPMPReturnsAssignedPort(t *testing.T) {
	addMapping := func(t *testing.T, assigned uint16) (uint16, error) {
		gateway, loopback := listenNATPMP(t)
		go func() {
			request := make([]byte, 12)
			if _, client, err := gateway.ReadFromUDP(request); err == nil {
				response := make([]byte, 16)
				response[1] = request[1] | 0x80
				binary.BigEndian.PutUint16(response[10:], assigned)
				_, _ = gateway.WriteToUDP(response, client)
			}
		}()
		m, err := Parse("pmp:" + loopback.String())
		require.NoError(t, err)
		return m.AddMapping("tcp", 30303, 30303, "test", time.Minute)
	}
	t.Run("other port", func(t *testing.T) {
		port, err := addMapping(t, 40000)
		require.NoError(t, err)
		require.EqualValues(t, 40000, port)
	})
	t.Run("port 0", func(t *testing.T) {
		_, err := addMapping(t, 0)
		require.ErrorContains(t, err, "external port 0")
	})
}

type leasingRouter struct {
	ExtIP
	assigned uint16
	failing  int
	expires  time.Time
	lapses   int
	asked    []int
	deleted  []int
}

func (r *leasingRouter) SupportsMapping() bool { return true }

func (r *leasingRouter) AddMapping(_ string, extport, _ int, _ string, lifetime time.Duration) (uint16, error) {
	time.Sleep(time.Second)
	r.asked = append(r.asked, extport)
	if len(r.asked) == r.failing {
		return 0, errors.New("no answer")
	}
	if !r.expires.IsZero() && !time.Now().Before(r.expires) {
		r.lapses++
	}
	r.expires = time.Now().Add(lifetime)
	return r.assigned, nil
}

func (r *leasingRouter) DeleteMapping(_ string, extport, _ int) error {
	r.deleted = append(r.deleted, extport)
	return nil
}

func TestMapKeepsLeaseAndAssignedPort(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		router := &leasingRouter{assigned: 40000, failing: 3}
		var told []uint16
		quit := make(chan struct{})
		go Map(router, quit, "tcp", 30303, 30303, "test", log.New(), func(port uint16) { told = append(told, port) })
		time.Sleep(45 * time.Minute)
		close(quit)
		synctest.Wait()

		require.Zero(t, router.lapses, "the router dropped the mapping before it was renewed")
		require.Equal(t, []uint16{40000}, told)
		require.Equal(t, []int{30303, 40000, 40000, 40000, 40000, 40000}, router.asked)
		require.Equal(t, []int{40000}, router.deleted)
	})
}
