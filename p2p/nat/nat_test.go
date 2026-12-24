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
	"net"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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

type deadDevice struct{ ExtIP }

func (deadDevice) ExternalIP() (net.IP, error) { return nil, errors.New("device gone") }

func (deadDevice) AddMapping(string, int, int, string, time.Duration) error {
	return errors.New("device gone")
}

func TestAutoDiscRetriesFailedDiscovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls int
		ad := startautodisc("thing", func() Interface {
			if calls++; calls == 1 {
				return nil
			}
			return ExtIP{33, 44, 55, 66}
		})

		_, err := ad.ExternalIP()
		require.Error(t, err)
		time.Sleep(mapTimeout)
		ip, err := ad.ExternalIP()
		require.NoError(t, err)
		require.Equal(t, net.IP{33, 44, 55, 66}, ip)
	})
}

func TestAutoDiscReplacesFailingDevice(t *testing.T) {
	ops := map[string]func(Interface) error{
		"ExternalIP": func(ad Interface) error { _, err := ad.ExternalIP(); return err },
		"AddMapping": func(ad Interface) error { return ad.AddMapping("udp", 1, 1, "test", time.Minute) },
	}
	for name, op := range ops {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var calls int
				ad := startautodisc("thing", func() Interface {
					if calls++; calls == 1 {
						return deadDevice{}
					}
					return ExtIP{33, 44, 55, 66}
				})

				require.Error(t, op(ad))
				time.Sleep(mapTimeout)
				require.NoError(t, op(ad))
			})
		})
	}
}

func TestAutoDiscBacksOff(t *testing.T) {
	for name, device := range map[string]Interface{"no router": nil, "refusing router": deadDevice{}} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var calls int
				ad := startautodisc("thing", func() Interface { calls++; return device })

				for range 24 * 60 {
					require.Error(t, ad.AddMapping("udp", 1, 1, "test", time.Minute))
					time.Sleep(time.Minute)
				}
				require.Greater(t, calls, 20)
				require.Less(t, calls, 35)
			})
		})
	}
}

func TestAutoDiscConcurrentCallersShareRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls int
		ad := startautodisc("thing", func() Interface {
			if calls++; calls == 1 {
				return nil
			}
			return ExtIP{33, 44, 55, 66}
		})

		_, err := ad.ExternalIP()
		require.Error(t, err)
		time.Sleep(mapTimeout)
		var wg sync.WaitGroup
		for range 10 {
			wg.Go(func() {
				_, err := ad.ExternalIP()
				assert.NoError(t, err)
				_ = ad.String()
			})
		}
		wg.Wait()
		require.Equal(t, 2, calls)
	})
}

func TestAutoDiscDeleteMappingDoesNotDiscover(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls int
		ad := startautodisc("thing", func() Interface { calls++; return nil })

		require.Error(t, ad.DeleteMapping("udp", 1, 1))
		require.Zero(t, calls)
	})
}
