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

// Package nat provides access to common network port mapping protocols.
package nat

import (
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/erigontech/erigon/common/log/v3"

	natpmp "github.com/jackpal/go-nat-pmp"
)

// An implementation of nat.Interface can map local ports to ports
// accessible from the Internet.
type Interface interface {
	// These methods manage a mapping between a port on the local
	// machine to a port that can be connected to from the internet.
	//
	// protocol is "UDP" or "TCP". Some implementations allow setting
	// a display name for the mapping. The mapping may be removed by
	// the gateway when its lifetime ends.
	AddMapping(protocol string, extport, intport int, name string, lifetime time.Duration) (uint16, error)
	DeleteMapping(protocol string, extport, intport int) error
	SupportsMapping() bool

	// This method should return the external (Internet-facing)
	// address of the gateway device.
	ExternalIP() (net.IP, error)

	// Should return name of the method. This is used for logging.
	String() string
}

// Parse parses a NAT interface description.
// The following formats are currently accepted.
// Note that mechanism names are not case-sensitive.
//
//	"" or "none"         return nil
//	"extip:77.12.33.4"   will assume the local machine is reachable on the given IP
//	"any"                uses the first auto-detected mechanism
//	"upnp"               uses the Universal Plug and Play protocol
//	"pmp"                uses NAT-PMP with an auto-detected gateway address
//	"pmp:192.168.0.1"    uses NAT-PMP with the given gateway address
//	"stun"               uses STUN to detect an external IP using a default server
//	"stun:<server>"      uses STUN to detect an external IP using the given server (host:port)
func Parse(spec string) (Interface, error) {
	mech, arg, hasArg := strings.Cut(spec, ":")
	switch strings.ToLower(mech) {
	case "", "none", "off":
		return nil, nil
	case "any", "auto", "on":
		return Any(), nil
	case "extip", "ip":
		if !hasArg {
			return nil, errors.New("missing IP address")
		}
		ip := net.ParseIP(arg)
		if ip == nil {
			return nil, errors.New("invalid IP address")
		}
		return ExtIP(ip), nil
	case "upnp":
		return UPnP(), nil
	case "pmp", "natpmp", "nat-pmp":
		var ip net.IP
		if hasArg {
			ip = net.ParseIP(arg)
			if ip == nil {
				return nil, errors.New("invalid IP address")
			}
		}
		return PMP(ip), nil
	case "stun":
		return NewSTUN(arg), nil
	default:
		return nil, fmt.Errorf("unknown mechanism %q", mech)
	}
}

const (
	mapRefreshInterval = 10 * time.Minute
	mapLifetime        = 2 * mapRefreshInterval
	mapRetryInterval   = 30 * time.Second

	minDiscoveryBackoff = time.Minute
	maxDiscoveryBackoff = time.Hour
)

// Map adds a port mapping on m and keeps it alive until c is closed.
// This function is typically invoked in its own goroutine.
func Map(m Interface, c <-chan struct{}, protocol string, extport, intport int, name string, logger log.Logger, assigned func(port uint16)) {
	if !m.SupportsMapping() {
		panic("Port mapping is not supported")
	}

	logger1 := logger.New("proto", protocol, "extport", extport, "intport", intport, "interface", m)
	port := extport
	refresh := time.NewTimer(mapRefreshInterval)
	defer func() {
		refresh.Stop()
		logger1.Trace("Deleting port mapping")
		if err := m.DeleteMapping(protocol, port, intport); err != nil {
			logger1.Debug("Couldn't delete port mapping", "err", err)
		}
	}()
	mapped, retry := false, mapRetryInterval
	addMapping := func() {
		got, err := m.AddMapping(protocol, port, intport, name, mapLifetime)
		if err != nil {
			logger1.Debug("Couldn't add port mapping", "err", err)
			refresh.Reset(retry)
			mapped, retry = false, min(2*retry, mapRefreshInterval)
			return
		}
		changed := int(got) != port
		port = int(got)
		if changed && assigned != nil {
			assigned(got)
		}
		if changed || !mapped {
			logger1.Info("Mapped network port", "assigned", port)
		}
		refresh.Reset(mapRefreshInterval)
		mapped, retry = true, mapRetryInterval
	}
	addMapping()
	for {
		select {
		case _, ok := <-c:
			if !ok {
				return
			}
		case <-refresh.C:
			logger1.Trace("Refreshing port mapping")
			addMapping()
		}
	}
}

// ExtIP assumes that the local machine is reachable on the given
// external IP address, and that any required ports were mapped manually.
// Mapping operations will not return an error but won't actually do anything.
type ExtIP net.IP

func (n ExtIP) ExternalIP() (net.IP, error) { return net.IP(n), nil }
func (n ExtIP) String() string              { return fmt.Sprintf("ExtIP(%v)", net.IP(n)) }

// These do nothing.

func (ExtIP) AddMapping(_ string, extport, _ int, _ string, _ time.Duration) (uint16, error) {
	return uint16(extport), nil
}
func (ExtIP) DeleteMapping(string, int, int) error { return nil }
func (ExtIP) SupportsMapping() bool                { return false }

// Any returns a port mapper that tries to discover any supported
// mechanism on the local network.
func Any() Interface {
	// TODO: attempt to discover whether the local machine has an
	// Internet-class address. Return ExtIP in this case.
	return startautodisc("UPnP or NAT-PMP", func() Interface {
		found := make(chan Interface, 2)
		go func() { found <- discoverUPnP() }()
		go func() { found <- discoverPMP() }()
		for i := 0; i < cap(found); i++ {
			if c := <-found; c != nil {
				return c
			}
		}
		return nil
	})
}

// UPnP returns a port mapper that uses UPnP. It will attempt to
// discover the address of your router using UDP broadcasts.
func UPnP() Interface {
	return startautodisc("UPnP", discoverUPnP)
}

// PMP returns a port mapper that uses NAT-PMP. The provided gateway
// address should be the IP of your router. If the given gateway
// address is nil, PMP will attempt to auto-discover the router.
func PMP(gateway net.IP) Interface {
	if gateway != nil {
		return &pmp{gw: gateway, c: natpmp.NewClientWithTimeout(gateway, pmpRequestTimeout)}
	}
	return startautodisc("NAT-PMP", discoverPMP)
}

// autodisc represents a port mapping mechanism that is still being
// auto-discovered.
//
// This type is useful because discovery can take a while but we
// want return an Interface value from UPnP, PMP and Auto immediately.
type autodisc struct {
	what string // type of interface being autodiscovered
	doit func() Interface

	found atomic.Pointer[discoveredDevice]

	discoveryMu sync.Mutex
	retryAt     time.Time
	backoff     time.Duration
}

type discoveredDevice struct {
	Interface
	failed atomic.Bool
}

func startautodisc(what string, doit func() Interface) Interface {
	// TODO: monitor network configuration and rerun doit when it changes.
	return &autodisc{what: what, doit: doit}
}

func (n *autodisc) AddMapping(protocol string, extport, intport int, name string, lifetime time.Duration) (uint16, error) {
	found, err := n.discover()
	if err != nil {
		return 0, err
	}
	port, err := found.AddMapping(protocol, extport, intport, name, lifetime)
	found.failed.Store(err != nil)
	return port, err
}

func (n *autodisc) DeleteMapping(protocol string, extport, intport int) error {
	found := n.found.Load()
	if found == nil {
		return n.notFound()
	}
	return found.DeleteMapping(protocol, extport, intport)
}

func (n *autodisc) SupportsMapping() bool {
	return true
}

func (n *autodisc) ExternalIP() (net.IP, error) {
	found, err := n.discover()
	if err != nil {
		return nil, err
	}
	return found.ExternalIP()
}

func (n *autodisc) String() string {
	if found := n.found.Load(); found != nil {
		return found.String()
	}
	return n.what
}

func (n *autodisc) discover() (*discoveredDevice, error) {
	if found := n.found.Load(); found != nil && !found.failed.Load() {
		return found, nil
	}
	n.discoveryMu.Lock()
	defer n.discoveryMu.Unlock()
	found := n.found.Load()
	if (found == nil || found.failed.Load()) && !time.Now().Before(n.retryAt) {
		if time.Since(n.retryAt) > maxDiscoveryBackoff {
			n.backoff = 0
		}
		if device := n.doit(); device != nil {
			found = &discoveredDevice{Interface: device}
			n.found.Store(found)
		}
		n.backoff = min(max(2*n.backoff, minDiscoveryBackoff), maxDiscoveryBackoff)
		n.retryAt = time.Now().Add(n.backoff)
	}
	if found == nil {
		return nil, n.notFound()
	}
	return found, nil
}

func (n *autodisc) notFound() error {
	return fmt.Errorf("no %s router discovered", n.what)
}
