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

package downloader

import (
	"net"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/p2p/enode"
	"github.com/erigontech/erigon/p2p/enr"
)

// permitAll stands in where the test is about the URL, not the grant.
func permitAll(enode.ID) bool { return true }

func trackerNode(t *testing.T, ip net.IP, entries ...enr.Entry) *enode.Node {
	t.Helper()
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	var r enr.Record
	if ip4 := ip.To4(); ip4 != nil {
		r.Set(enr.IPv4(ip4))
	} else if ip != nil {
		r.Set(enr.IPv6(ip))
	}
	r.Set(enr.UDP(30303))
	for _, e := range entries {
		r.Set(e)
	}
	require.NoError(t, enode.SignV4(&r, key))
	n, err := enode.New(enode.ValidSchemes, &r)
	require.NoError(t, err)
	return n
}

func TestDiscoveredTrackers_AnnounceURL(t *testing.T) {
	nodes := []*enode.Node{
		trackerNode(t, net.IPv4(203, 0, 113, 7), enr.Tracker(42070)),
	}
	assert.Equal(t, []string{"udp://203.0.113.7:42070/announce"}, DiscoveredTrackers(nodes, permitAll))
}

// An IPv6 host must be bracketed or the port parses as part of the address.
func TestDiscoveredTrackers_BracketsIPv6(t *testing.T) {
	nodes := []*enode.Node{
		trackerNode(t, net.ParseIP("2001:db8::1"), enr.Tracker(42070)),
	}
	assert.Equal(t, []string{"udp://[2001:db8::1]:42070/announce"}, DiscoveredTrackers(nodes, permitAll))
}

// Most peers run no tracker, so the common case is no entry at all.
func TestDiscoveredTrackers_SkipsNodesWithoutTheEntry(t *testing.T) {
	nodes := []*enode.Node{
		trackerNode(t, net.IPv4(203, 0, 113, 7)),
		trackerNode(t, net.IPv4(203, 0, 113, 8), enr.Tracker(42070)),
	}
	assert.Equal(t, []string{"udp://203.0.113.8:42070/announce"}, DiscoveredTrackers(nodes, permitAll))
}

// A zero port is an entry that says nothing, not a tracker on port 0.
func TestDiscoveredTrackers_SkipsZeroPort(t *testing.T) {
	nodes := []*enode.Node{trackerNode(t, net.IPv4(203, 0, 113, 7), enr.Tracker(0))}
	assert.Empty(t, DiscoveredTrackers(nodes, permitAll))
}

// Two nodes behind one address would otherwise announce the same tracker twice
// and double every announce.
func TestDiscoveredTrackers_Deduplicates(t *testing.T) {
	nodes := []*enode.Node{
		trackerNode(t, net.IPv4(203, 0, 113, 7), enr.Tracker(42070)),
		trackerNode(t, net.IPv4(203, 0, 113, 7), enr.Tracker(42070)),
	}
	assert.Len(t, DiscoveredTrackers(nodes, permitAll), 1)
}

// A tracker learned from a record is only useful once the torrents actually
// announce to it.
func TestPublishDiscoveredTrackers_AnnouncesToWhatItFound(t *testing.T) {
	nodes := []*enode.Node{
		trackerNode(t, net.IPv4(203, 0, 113, 7), enr.Tracker(42070)),
		trackerNode(t, net.IPv4(203, 0, 113, 8)),
	}
	var got [][][]string
	n := publishDiscoveredTrackers(nodes, permitAll, func(announce [][]string) { got = append(got, announce) })

	assert.Equal(t, 1, n)
	require.Len(t, got, 1)
	assert.Equal(t, [][]string{{"udp://203.0.113.7:42070/announce"}}, got[0])
}

// Nothing found means nothing to say, not an announce to an empty list.
func TestPublishDiscoveredTrackers_SilentWhenNoneAdvertise(t *testing.T) {
	nodes := []*enode.Node{trackerNode(t, net.IPv4(203, 0, 113, 8))}
	called := false
	n := publishDiscoveredTrackers(nodes, permitAll, func([][]string) { called = true })

	assert.Zero(t, n)
	assert.False(t, called)
}

// Announcing to a tracker tells whoever runs it every info-hash this node
// holds, so a node may only be used as one if a trust root said it may.
func TestDiscoveredTrackers_SkipsANodeWithoutAGrant(t *testing.T) {
	granted := trackerNode(t, net.IPv4(203, 0, 113, 7), enr.Tracker(42070))
	ungranted := trackerNode(t, net.IPv4(203, 0, 113, 8), enr.Tracker(42071))

	permit := func(id enode.ID) bool { return id == granted.ID() }

	assert.Equal(t,
		[]string{"udp://203.0.113.7:42070/announce"},
		DiscoveredTrackers([]*enode.Node{granted, ungranted}, permit))
}

// A nil predicate permits nothing: a caller that has no trust context must
// not be the reason an ungranted tracker is used.
func TestDiscoveredTrackers_NoPredicatePermitsNothing(t *testing.T) {
	nodes := []*enode.Node{trackerNode(t, net.IPv4(203, 0, 113, 7), enr.Tracker(42070))}
	assert.Empty(t, DiscoveredTrackers(nodes, nil))
}
