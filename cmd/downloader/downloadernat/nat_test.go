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

package downloadernat

import (
	"net"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
)

type slowRouter struct{ release chan struct{} }

func (r slowRouter) AddMapping(string, int, int, string, time.Duration) error { return nil }
func (r slowRouter) DeleteMapping(string, int, int) error                     { return nil }
func (r slowRouter) SupportsMapping() bool                                    { return true }
func (r slowRouter) String() string                                           { return "slow" }
func (r slowRouter) ExternalIP() (net.IP, error) {
	<-r.release
	return net.IPv4(1, 2, 3, 4), nil
}

func TestDoNatDoesNotBlockOnSlowRouter(t *testing.T) {
	router := slowRouter{release: make(chan struct{})}
	cfg := &torrent.ClientConfig{}
	waits := make(chan func(), 1)
	go func() { waits <- DoNat(router, cfg, log.New()) }()
	var wait func()
	select {
	case wait = <-waits:
	case <-time.After(5 * time.Second):
		close(router.release)
		t.Fatal("DoNat blocked on the router lookup")
	}
	close(router.release)
	wait()
	require.True(t, cfg.PublicIp4.Equal(net.IPv4(1, 2, 3, 4)), "PublicIp4=%v", cfg.PublicIp4)
}
