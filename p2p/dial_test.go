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

package p2p

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"net/netip"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/mclock"
	"github.com/erigontech/erigon/common/testlog"
	"github.com/erigontech/erigon/p2p/enode"
	"github.com/erigontech/erigon/p2p/enr"
	"github.com/erigontech/erigon/p2p/netutil"
)

// This test checks that dynamic dials are launched from discovery results.
func TestDialSchedDynDial(t *testing.T) {
	if testing.Short() {
		t.Skip("too slow for testing.Short")
	}
	synctest.Test(t, func(t *testing.T) {
		config := dialConfig{
			maxActiveDials: 5,
			maxDialPeers:   4,
		}
		runDialTest(t, config, []dialTestRound{
			// 3 out of 4 peers are connected, leaving 2 dial slots.
			// 9 nodes are discovered, but only 2 are dialed.
			{
				peersAdded: []*conn{
					{flags: staticDialedConn, node: newNode(uintID(0x00), "")},
					{flags: dynDialedConn, node: newNode(uintID(0x01), "")},
					{flags: dynDialedConn, node: newNode(uintID(0x02), "")},
				},
				discovered: []*enode.Node{
					newNode(uintID(0x00), "127.0.0.1:30303"), // not dialed because already connected as static peer
					newNode(uintID(0x02), "127.0.0.1:30303"), // ...
					newNode(uintID(0x03), "127.0.0.1:30303"),
					newNode(uintID(0x04), "127.0.0.1:30303"),
					newNode(uintID(0x05), "127.0.0.1:30303"), // not dialed because there are only two slots
					newNode(uintID(0x06), "127.0.0.1:30303"), // ...
					newNode(uintID(0x07), "127.0.0.1:30303"), // ...
					newNode(uintID(0x08), "127.0.0.1:30303"), // ...
				},
				wantNewDials: []*enode.Node{
					newNode(uintID(0x03), "127.0.0.1:30303"),
					newNode(uintID(0x04), "127.0.0.1:30303"),
				},
			},

			// One dial completes, freeing one dial slot.
			{
				failed: []enode.ID{
					uintID(0x04),
				},
				wantNewDials: []*enode.Node{
					newNode(uintID(0x05), "127.0.0.1:30303"),
				},
			},

			// Dial to 0x03 completes, filling the last remaining peer slot.
			{
				succeeded: []enode.ID{
					uintID(0x03),
				},
				failed: []enode.ID{
					uintID(0x05),
				},
				discovered: []*enode.Node{
					newNode(uintID(0x09), "127.0.0.1:30303"), // not dialed because there are no free slots
				},
			},

			// 3 peers drop off, creating 6 dial slots. Check that 5 of those slots
			// (i.e. up to maxActiveDialTasks) are used.
			{
				peersRemoved: []enode.ID{
					uintID(0x00),
					uintID(0x01),
					uintID(0x02),
				},
				discovered: []*enode.Node{
					newNode(uintID(0x0a), "127.0.0.1:30303"),
					newNode(uintID(0x0b), "127.0.0.1:30303"),
					newNode(uintID(0x0c), "127.0.0.1:30303"),
					newNode(uintID(0x0d), "127.0.0.1:30303"),
					newNode(uintID(0x0f), "127.0.0.1:30303"),
				},
				wantNewDials: []*enode.Node{
					newNode(uintID(0x06), "127.0.0.1:30303"),
					newNode(uintID(0x07), "127.0.0.1:30303"),
					newNode(uintID(0x08), "127.0.0.1:30303"),
					newNode(uintID(0x09), "127.0.0.1:30303"),
					newNode(uintID(0x0a), "127.0.0.1:30303"),
				},
			},
		})
	})
}

// This test checks that candidates that do not match the netrestrict list are not dialed.
func TestDialSchedNetRestrict(t *testing.T) {
	t.Parallel()

	nodes := []*enode.Node{
		newNode(uintID(0x01), "127.0.0.1:30303"),
		newNode(uintID(0x02), "127.0.0.2:30303"),
		newNode(uintID(0x03), "127.0.0.3:30303"),
		newNode(uintID(0x04), "127.0.0.4:30303"),
		newNode(uintID(0x05), "127.0.2.5:30303"),
		newNode(uintID(0x06), "127.0.2.6:30303"),
		newNode(uintID(0x07), "127.0.2.7:30303"),
		newNode(uintID(0x08), "127.0.2.8:30303"),
	}
	config := dialConfig{
		netRestrict:    new(netutil.Netlist),
		maxActiveDials: 10,
		maxDialPeers:   10,
	}
	config.netRestrict.Add("127.0.2.0/24")
	runDialTest(t, config, []dialTestRound{
		{
			discovered:   nodes,
			wantNewDials: nodes[4:8],
		},
		{
			succeeded: []enode.ID{
				nodes[4].ID(),
				nodes[5].ID(),
				nodes[6].ID(),
				nodes[7].ID(),
			},
		},
	})
}

// This test checks that static dials work and obey the limits.
func TestDialSchedStaticDial(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	synctest.Test(t, func(t *testing.T) {
		config := dialConfig{
			maxActiveDials: 5,
			maxDialPeers:   4,
		}
		runDialTest(t, config, []dialTestRound{
			// Static dials are launched for the nodes that
			// aren't yet connected.
			{
				peersAdded: []*conn{
					{flags: dynDialedConn, node: newNode(uintID(0x01), "127.0.0.1:30303")},
					{flags: dynDialedConn, node: newNode(uintID(0x02), "127.0.0.2:30303")},
				},
				update: func(d *dialScheduler) {
					// These two are not dialed because they're already connected
					// as dynamic peers.
					d.addStatic(newNode(uintID(0x01), "127.0.0.1:30303"))
					d.addStatic(newNode(uintID(0x02), "127.0.0.2:30303"))
					// These nodes will be dialed:
					d.addStatic(newNode(uintID(0x03), "127.0.0.3:30303"))
					d.addStatic(newNode(uintID(0x04), "127.0.0.4:30303"))
					d.addStatic(newNode(uintID(0x05), "127.0.0.5:30303"))
					d.addStatic(newNode(uintID(0x06), "127.0.0.6:30303"))
					d.addStatic(newNode(uintID(0x07), "127.0.0.7:30303"))
				},
				wantNewDials: []*enode.Node{
					newNode(uintID(0x03), "127.0.0.3:30303"),
					newNode(uintID(0x04), "127.0.0.4:30303"),
					newNode(uintID(0x05), "127.0.0.5:30303"),
					newNode(uintID(0x06), "127.0.0.6:30303"),
					newNode(uintID(0x07), "127.0.0.7:30303"),
				},
			},
			// Dial to 0x03 completes, filling a peer slot. One slot remains,
			// two dials are launched to attempt to fill it.
			{
				update: func(d *dialScheduler) {
					d.addStatic(newNode(uintID(0x08), "127.0.0.8:30303"))
					d.addStatic(newNode(uintID(0x09), "127.0.0.9:30303"))
				},
				succeeded: []enode.ID{
					uintID(0x03),
				},
				failed: []enode.ID{
					uintID(0x04),
					uintID(0x05),
					uintID(0x06),
				},
				wantResolves: map[enode.ID]*enode.Node{
					uintID(0x04): nil,
					uintID(0x05): nil,
					uintID(0x06): nil,
				},
				wantNewDials: []*enode.Node{
					newNode(uintID(0x08), "127.0.0.8:30303"),
					newNode(uintID(0x09), "127.0.0.9:30303"),
				},
			},
			// Peer 0x01 drops and 0x07 connects as inbound peer.
			// Only 0x01 is dialed.
			{
				peersAdded: []*conn{
					{flags: inboundConn, node: newNode(uintID(0x07), "127.0.0.7:30303")},
				},
				peersRemoved: []enode.ID{
					uintID(0x01),
				},
				wantNewDials: []*enode.Node{
					newNode(uintID(0x01), "127.0.0.1:30303"),
				},
			},
		})
	})
}

// TestDialSchedPreAddStatic guards the invariant of preAddStatic: the
// static-peer lookup table gets the node so setupConn's inbound branch
// resolves it to its full ENR, but no dial is scheduled. A follow-up
// addStatic call then triggers the dial normally.
func TestDialSchedPreAddStatic(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	t.Parallel()

	config := dialConfig{
		maxActiveDials: 3,
		maxDialPeers:   3,
	}
	runDialTest(t, config, []dialTestRound{
		// Round 1 — preAddStatic three nodes. The lookup table must
		// carry them, but no dial goes out.
		{
			update: func(d *dialScheduler) {
				d.preAddStatic(newNode(uintID(0x01), "127.0.0.1:30303"))
				d.preAddStatic(newNode(uintID(0x02), "127.0.0.2:30303"))
				d.preAddStatic(newNode(uintID(0x03), "127.0.0.3:30303"))
			},
			// wantNewDials is empty: preAddStatic must not schedule a dial.
		},
		// Round 2 — same nodes via addStatic now trigger the dials.
		{
			update: func(d *dialScheduler) {
				d.addStatic(newNode(uintID(0x01), "127.0.0.1:30303"))
				d.addStatic(newNode(uintID(0x02), "127.0.0.2:30303"))
				d.addStatic(newNode(uintID(0x03), "127.0.0.3:30303"))
			},
			wantNewDials: []*enode.Node{
				newNode(uintID(0x01), "127.0.0.1:30303"),
				newNode(uintID(0x02), "127.0.0.2:30303"),
				newNode(uintID(0x03), "127.0.0.3:30303"),
			},
		},
	})
}

// TestDialSchedPreAddStaticLookup guards the lookupStatic mapping after
// preAddStatic: setupConn's inbound branch calls lookupStatic to
// recover the dialer's full ENR, and preAddStatic must make that
// lookup succeed even before the dial-scheduler loop has processed
// anything.
func TestDialSchedPreAddStaticLookup(t *testing.T) {
	t.Parallel()

	d := &dialScheduler{}
	d.ctx, d.cancel = context.WithCancel(context.Background())
	defer d.cancel()

	n := newNode(uintID(0xab), "127.0.0.1:30303")
	if got := d.lookupStatic(n.ID()); got != nil {
		t.Fatalf("lookupStatic returned %v before preAddStatic; want nil", got)
	}
	d.preAddStatic(n)
	if got := d.lookupStatic(n.ID()); got == nil || got.ID() != n.ID() {
		t.Fatalf("lookupStatic returned %v after preAddStatic; want the node", got)
	}
}

// This test checks that removing static nodes stops connecting to them.
func TestDialSchedRemoveStatic(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}
	synctest.Test(t, func(t *testing.T) {
		config := dialConfig{
			maxActiveDials: 1,
			maxDialPeers:   1,
		}
		runDialTest(t, config, []dialTestRound{
			// Add static nodes. Ignore maxActiveDials config
			{
				update: func(d *dialScheduler) {
					d.addStatic(newNode(uintID(0x01), "127.0.0.1:30303"))
					d.addStatic(newNode(uintID(0x02), "127.0.0.2:30303"))
					d.addStatic(newNode(uintID(0x03), "127.0.0.3:30303"))
				},
				wantNewDials: []*enode.Node{
					newNode(uintID(0x01), "127.0.0.1:30303"),
					newNode(uintID(0x02), "127.0.0.2:30303"),
					newNode(uintID(0x03), "127.0.0.3:30303"),
				},
			},
			// Dial to 0x01 fails.
			{
				update: func(d *dialScheduler) {
					d.addStatic(newNode(uintID(0x04), "127.0.0.4:30303"))
				},
				failed: []enode.ID{
					uintID(0x01),
				},
				wantResolves: map[enode.ID]*enode.Node{
					uintID(0x01): nil,
				},
				wantNewDials: []*enode.Node{
					newNode(uintID(0x04), "127.0.0.4:30303"),
				},
			},
			// All static nodes are removed. 0x01 is in history, 0x02 is being
			// dialed, 0x03 is in staticPool.
			{
				update: func(d *dialScheduler) {
					d.removeStatic(newNode(uintID(0x01), "127.0.0.1:30303"))
					d.removeStatic(newNode(uintID(0x02), "127.0.0.2:30303"))
					d.removeStatic(newNode(uintID(0x03), "127.0.0.3:30303"))
					d.removeStatic(newNode(uintID(0x04), "127.0.0.4:30303"))
				},
				failed: []enode.ID{
					uintID(0x02),
				},
				wantResolves: map[enode.ID]*enode.Node{
					uintID(0x02): nil,
				},
			},
			// Since all static nodes are removed, they should not be dialed again.
			{},
			{},
			{},
		})
	})
}

// This test checks that adding a static node again with a changed record moves the
// following dials to the new endpoint.
func TestDialSchedStaticReAdd(t *testing.T) {
	var (
		key      = &newkey().PublicKey
		id       = enode.PubkeyToIDV4(key)
		noAddr   = newNode(id, "")
		noPort   = newNode(id, "127.0.0.1:0")
		old      = newNode(id, "127.0.0.1:30303")
		moved    = newNode(id, "127.0.0.2:30303")
		newPort  = newNode(id, "127.0.0.1:30304")
		found    = newNode(id, "127.0.0.3:30303")
		host     = func(ip net.IP) *enode.Node { return enode.NewV4(key, ip, 30303, 30303).WithHostname("node.example") }
		oldHost  = host(net.IP{127, 0, 0, 1})
		newHost  = host(net.IP{127, 0, 0, 2})
		add      = func(n *enode.Node) func(*dialScheduler) { return func(d *dialScheduler) { d.addStatic(n) } }
		dials    = func(n *enode.Node) []*enode.Node { return []*enode.Node{n} }
		resolves = func(n *enode.Node) map[enode.ID]*enode.Node { return map[enode.ID]*enode.Node{id: n} }
		ids      = []enode.ID{id}
	)
	// A round takes 16s, so the dial history blocks a node for the two rounds after its dial.
	tests := []struct {
		name   string
		rounds []dialTestRound
	}{
		{"after failed dial", []dialTestRound{
			{update: add(old), wantNewDials: dials(old)},
			{failed: ids, wantResolves: resolves(nil)},
			{update: add(moved)},
			{wantNewDials: dials(moved)},
		}},
		{"only port changed", []dialTestRound{
			{update: add(old), wantNewDials: dials(old)},
			{failed: ids, wantResolves: resolves(nil)},
			{update: add(newPort)},
			{wantNewDials: dials(newPort)},
		}},
		{"only IP behind the hostname changed", []dialTestRound{
			{update: add(oldHost), wantNewDials: dials(oldHost)},
			{failed: ids, wantResolves: resolves(nil)},
			{update: add(newHost)},
			{wantNewDials: dials(newHost)},
		}},
		{"while dialing", []dialTestRound{
			{update: add(old), wantNewDials: dials(old)},
			{update: add(moved)},
			{failed: ids, wantResolves: resolves(found), wantNewDials: dials(found)},
			{failed: ids, wantNewDials: dials(moved)},
		}},
		{"while connected", []dialTestRound{
			{update: add(old), wantNewDials: dials(old)},
			{succeeded: ids},
			{update: add(moved)},
			{},
			{peersRemoved: ids, wantNewDials: dials(moved)},
		}},
		{"endpoint was missing a port", []dialTestRound{
			{update: add(noPort)},
			{update: add(old), wantNewDials: dials(old)},
		}},
		{"unchanged record keeps resolved endpoint", []dialTestRound{
			{update: add(old), wantNewDials: dials(old)},
			{failed: ids, wantResolves: resolves(found), wantNewDials: dials(found)},
			{failed: ids, update: add(newNode(id, "127.0.0.1:30303"))},
			{wantNewDials: dials(found)},
		}},
		{"unchanged record with hostname keeps resolved endpoint", []dialTestRound{
			{update: add(oldHost), wantNewDials: dials(oldHost)},
			{failed: ids, wantResolves: resolves(found), wantNewDials: dials(found)},
			{failed: ids, update: add(host(net.IP{127, 0, 0, 1}))},
			{wantNewDials: dials(found)},
		}},
		{"record without address keeps known endpoint", []dialTestRound{
			{update: add(old), wantNewDials: dials(old)},
			{failed: ids, wantResolves: resolves(nil)},
			{update: add(noAddr)},
			{wantNewDials: dials(old)},
		}},
		{"record without port keeps known endpoint", []dialTestRound{
			{update: add(old), wantNewDials: dials(old)},
			{failed: ids, wantResolves: resolves(nil)},
			{update: add(noPort)},
			{wantNewDials: dials(old)},
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				runDialTest(t, dialConfig{maxActiveDials: 1, maxDialPeers: 1}, test.rounds)
			})
		})
	}
}

// This test checks that a static node keeps its endpoint when it is added again with one
// that netRestrict forbids.
func TestDialSchedStaticReAddNetRestrict(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		id := uintID(0x01)
		allowed, forbidden := newNode(id, "127.0.2.1:30303"), newNode(id, "127.0.0.1:30303")
		config := dialConfig{
			netRestrict:    new(netutil.Netlist),
			maxActiveDials: 1,
			maxDialPeers:   1,
		}
		config.netRestrict.Add("127.0.2.0/24")
		runDialTest(t, config, []dialTestRound{
			{
				update:       func(d *dialScheduler) { d.addStatic(allowed) },
				wantNewDials: []*enode.Node{allowed},
			},
			{
				failed:       []enode.ID{id},
				wantResolves: map[enode.ID]*enode.Node{id: nil},
			},
			{
				update: func(d *dialScheduler) { d.addStatic(forbidden) },
			},
			{
				wantNewDials: []*enode.Node{allowed},
			},
		})
	})
}

// This test checks that inbound connections and dials use the same record of a static
// node after it is added again.
func TestDialSchedLookupStaticAfterReAdd(t *testing.T) {
	t.Parallel()

	key := &newkey().PublicKey
	id := enode.PubkeyToIDV4(key)
	known := enode.NewV4(key, net.IP{127, 0, 2, 1}, 30303, 30303).WithHostname("node.example")
	newIP := enode.NewV4(key, net.IP{127, 0, 2, 2}, 30303, 30303).WithHostname("node.example")
	var mappedRecord enr.Record
	mappedRecord.Set(enr.IPv6(net.ParseIP("127.0.2.2").To16()))
	mappedRecord.Set(enr.TCP(30303))
	mapped := enode.SignNull(&mappedRecord, id)
	config := dialConfig{netRestrict: new(netutil.Netlist), dialer: newDialTestDialer()}
	config.netRestrict.Add("127.0.2.0/24")
	for name, test := range map[string]struct{ added, want *enode.Node }{
		"moved":       {newNode(id, "127.0.2.2:30303"), newNode(id, "127.0.2.2:30303")},
		"same host":   {newIP, newIP},
		"mapped IPv4": {mapped, mapped},
		"no address":  {newNode(id, ""), known},
		"no port":     {newNode(id, "127.0.2.2:0"), known},
		"forbidden":   {newNode(id, "127.0.0.1:30303"), known},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			d := newDialScheduler(config, newDialTestIterator(), nil, 66)
			defer d.stop()

			d.addStatic(known)
			d.addStatic(test.added)
			require.Equal(t, test.want, d.lookupStatic(id))
		})
	}
}

// This test checks that addStatic and removeStatic hold the lock until the dial loop has
// the node, so that concurrent calls reach staticByID and the dial loop in the same order.
func TestDialSchedStaticLockHeldDuringSend(t *testing.T) {
	t.Parallel()

	node := newNode(uintID(0x01), "127.0.0.1:30303")
	for name, test := range map[string]struct {
		call          func(*dialScheduler, *enode.Node)
		before, after *enode.Node
	}{
		"add":    {(*dialScheduler).addStatic, nil, node},
		"remove": {(*dialScheduler).removeStatic, node, nil},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				ch := make(chan *enode.Node)
				d := &dialScheduler{
					ctx:         t.Context(),
					addStaticCh: ch,
					remStaticCh: ch,
					staticByID:  map[enode.ID]*enode.Node{node.ID(): test.before},
				}
				go test.call(d, node)
				synctest.Wait()
				if d.staticByIDMu.TryRLock() {
					d.staticByIDMu.RUnlock()
					t.Fatal("lock is not held while the dial loop does not have the node")
				}
				require.Equal(t, node, <-ch)
				synctest.Wait()
				require.Equal(t, test.after, d.lookupStatic(node.ID()))
			})
		})
	}
}

func TestDialSchedStaticDNS(t *testing.T) {
	var (
		key        = &newkey().PublicKey
		id         = enode.PubkeyToIDV4(key)
		host       = func(name string) *enode.Node { return enode.NewV4(key, nil, 30303, 30303).WithHostname(name) }
		configured = host("node.example")
		renamed    = host("new.example")
		byIP       = newNode(id, "127.0.0.9:30303")
		withBoth   = newNode(id, "127.0.0.1:30303").WithHostname("node.example")
		found      = newNode(id, "127.0.0.3:30303")
		add        = func(n *enode.Node) func(*dialScheduler) { return func(d *dialScheduler) { d.addStatic(n) } }
		dials      = func(n *enode.Node, ip string) []*enode.Node { return []*enode.Node{withIP(n, ip)} }
		resolves   = func(n *enode.Node) map[enode.ID]*enode.Node { return map[enode.ID]*enode.Node{id: n} }
		ids        = []enode.ID{id}
	)
	local := new(netutil.Netlist)
	local.Add("127.0.2.0/24")
	private := new(netutil.Netlist)
	private.Add("10.0.0.0/8")
	tests := []struct {
		name        string
		netRestrict *netutil.Netlist
		answers     []string
		rounds      []dialTestRound
	}{
		{"new address is used for the next dial", nil, []string{"127.0.0.1", "127.0.0.2"}, []dialTestRound{
			{update: add(configured), wantNewDials: dials(configured, "127.0.0.1")},
			{failed: ids, wantResolves: resolves(nil)},
			{},
			{wantNewDials: dials(configured, "127.0.0.2")},
		}},
		{"failed lookup keeps the last address", nil, []string{"127.0.0.1", ""}, []dialTestRound{
			{update: add(configured), wantNewDials: dials(configured, "127.0.0.1")},
			{failed: ids, wantResolves: resolves(nil)},
			{},
			{wantNewDials: dials(configured, "127.0.0.1")},
		}},
		{"first lookup fails", nil, []string{"", "127.0.0.1"}, []dialTestRound{
			{update: add(configured), wantResolves: resolves(configured)},
			{},
			{},
			{wantNewDials: dials(configured, "127.0.0.1")},
		}},
		{"discovery result does not stop the lookups", nil, []string{"127.0.0.1", "127.0.0.2"}, []dialTestRound{
			{update: add(configured), wantNewDials: dials(configured, "127.0.0.1")},
			{failed: ids, wantResolves: resolves(found), wantNewDials: []*enode.Node{found}},
			{failed: ids},
			{wantNewDials: dials(configured, "127.0.0.2")},
		}},
		{"known by IP, added again by name", nil, []string{"127.0.0.1"}, []dialTestRound{
			{update: add(byIP), wantNewDials: []*enode.Node{byIP}},
			{failed: ids, wantResolves: resolves(nil)},
			{update: add(configured)},
			{wantNewDials: dials(configured, "127.0.0.1")},
		}},
		{"added again by a new name", nil, []string{"127.0.0.1", "127.0.0.2"}, []dialTestRound{
			{update: add(configured), wantNewDials: dials(configured, "127.0.0.1")},
			{failed: ids, wantResolves: resolves(nil)},
			{update: add(renamed)},
			{wantNewDials: dials(renamed, "127.0.0.2")},
		}},
		{"node with a name and an IP is not looked up", nil, nil, []dialTestRound{
			{update: add(withBoth), wantNewDials: []*enode.Node{withBoth}},
		}},
		{"address outside netrestrict is not dialed", local, []string{"127.0.0.1", "127.0.2.1"}, []dialTestRound{
			{update: add(configured), wantResolves: resolves(nil)},
			{},
			{},
			{wantNewDials: dials(configured, "127.0.2.1")},
		}},
		{"allowed address of the answer is dialed", private, []string{"2001:4860:4860::8888 10.0.0.1"}, []dialTestRound{
			{update: add(configured), wantNewDials: dials(configured, "10.0.0.1")},
		}},
		{"IPv4 address in IPv6 form is dialed as IPv4", local, []string{"::ffff:127.0.2.1"}, []dialTestRound{
			{update: add(configured), wantNewDials: dials(configured, "127.0.2.1")},
		}},
		{"unspecified address does not replace the last address", nil, []string{"127.0.0.1", "0.0.0.0"}, []dialTestRound{
			{update: add(configured), wantNewDials: dials(configured, "127.0.0.1")},
			{failed: ids, wantResolves: resolves(nil)},
			{},
			{wantNewDials: dials(configured, "127.0.0.1")},
		}},
		{"unspecified address of the answer is skipped", nil, []string{"0.0.0.0 127.0.0.5"}, []dialTestRound{
			{update: add(configured), wantNewDials: dials(configured, "127.0.0.5")},
		}},
		{"multicast address does not replace the last address", nil, []string{"127.0.0.1", "224.0.0.1"}, []dialTestRound{
			{update: add(configured), wantNewDials: dials(configured, "127.0.0.1")},
			{failed: ids, wantResolves: resolves(nil)},
			{},
			{wantNewDials: dials(configured, "127.0.0.1")},
		}},
		{"multicast address of the answer is skipped", nil, []string{"224.0.0.1 127.0.0.5"}, []dialTestRound{
			{update: add(configured), wantNewDials: dials(configured, "127.0.0.5")},
		}},
		{"discovery result outside netrestrict is not kept", local, []string{"127.0.2.1", "127.0.2.2"}, []dialTestRound{
			{update: add(configured), wantNewDials: dials(configured, "127.0.2.1")},
			{failed: ids, wantResolves: resolves(found)},
			{},
			{wantNewDials: dials(configured, "127.0.2.2")},
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				config := dialConfig{
					maxActiveDials: 1,
					maxDialPeers:   1,
					netRestrict:    test.netRestrict,
					lookupIP:       dialTestLookup(t, test.answers...),
				}
				runDialTest(t, config, test.rounds)
			})
		})
	}
}

// This test checks that past dials are not retried for some time.
func TestDialSchedHistory(t *testing.T) {
	if testing.Short() {
		t.Skip("too slow for testing.Short")
	}
	synctest.Test(t, func(t *testing.T) {
		config := dialConfig{
			maxActiveDials: 3,
			maxDialPeers:   3,
		}
		runDialTest(t, config, []dialTestRound{
			{
				update: func(d *dialScheduler) {
					d.addStatic(newNode(uintID(0x01), "127.0.0.1:30303"))
					d.addStatic(newNode(uintID(0x02), "127.0.0.2:30303"))
					d.addStatic(newNode(uintID(0x03), "127.0.0.3:30303"))
				},
				wantNewDials: []*enode.Node{
					newNode(uintID(0x01), "127.0.0.1:30303"),
					newNode(uintID(0x02), "127.0.0.2:30303"),
					newNode(uintID(0x03), "127.0.0.3:30303"),
				},
			},
			// No new tasks are launched in this round because all static
			// nodes are either connected or still being dialed.
			{
				succeeded: []enode.ID{
					uintID(0x01),
					uintID(0x02),
				},
				failed: []enode.ID{
					uintID(0x03),
				},
				wantResolves: map[enode.ID]*enode.Node{
					uintID(0x03): nil,
				},
			},
			// Nothing happens in this round because we're waiting for
			// node 0x3's history entry to expire.
			{},
			// The cache entry for node 0x03 has expired and is retried.
			{
				wantNewDials: []*enode.Node{
					newNode(uintID(0x03), "127.0.0.3:30303"),
				},
			},
		})
	})
}

func TestDialSchedResolve(t *testing.T) {
	t.Parallel()

	config := dialConfig{
		maxActiveDials: 1,
		maxDialPeers:   1,
	}
	node := newNode(uintID(0x01), "")
	resolved := newNode(uintID(0x01), "127.0.0.1:30303")
	resolved2 := newNode(uintID(0x01), "127.0.0.55:30303")
	runDialTest(t, config, []dialTestRound{
		{
			update: func(d *dialScheduler) {
				d.addStatic(node)
			},
			wantResolves: map[enode.ID]*enode.Node{
				uintID(0x01): resolved,
			},
			wantNewDials: []*enode.Node{
				resolved,
			},
		},
		{
			failed: []enode.ID{
				uintID(0x01),
			},
			wantResolves: map[enode.ID]*enode.Node{
				uintID(0x01): resolved2,
			},
			wantNewDials: []*enode.Node{
				resolved2,
			},
		},
	})
}

// This test checks that nodes with pending inbound connections are not dialed.
func TestDialSchedPendingInbound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		config := dialConfig{
			maxActiveDials: 5,
			maxDialPeers:   4,
		}
		runDialTest(t, config, []dialTestRound{
			// 2 peers are connected, leaving 2 dial slots.
			// Node 0x03 has a pending inbound connection.
			// Discovered nodes 0x03, 0x04, 0x05 but only 0x04 and 0x05 should be dialed.
			{
				peersAdded: []*conn{
					{flags: dynDialedConn, node: newNode(uintID(0x01), "127.0.0.1:30303")},
					{flags: dynDialedConn, node: newNode(uintID(0x02), "127.0.0.2:30303")},
				},
				update: func(d *dialScheduler) {
					d.inboundPending(uintID(0x03))
				},
				discovered: []*enode.Node{
					newNode(uintID(0x03), "127.0.0.3:30303"), // not dialed because pending inbound
					newNode(uintID(0x04), "127.0.0.4:30303"),
					newNode(uintID(0x05), "127.0.0.5:30303"),
				},
				wantNewDials: []*enode.Node{
					newNode(uintID(0x04), "127.0.0.4:30303"),
					newNode(uintID(0x05), "127.0.0.5:30303"),
				},
			},
			// Pending inbound connection for 0x03 completes successfully.
			// Node 0x03 becomes a connected peer.
			// One dial slot remains, node 0x06 is dialed.
			{
				update: func(d *dialScheduler) {
					// Pending inbound completes
					d.inboundCompleted(uintID(0x03))
				},
				peersAdded: []*conn{
					{flags: inboundConn, node: newNode(uintID(0x03), "127.0.0.3:30303")},
				},
				succeeded: []enode.ID{
					uintID(0x04),
				},
				failed: []enode.ID{
					uintID(0x05),
				},
				discovered: []*enode.Node{
					newNode(uintID(0x03), "127.0.0.3:30303"), // not dialed, now connected
					newNode(uintID(0x06), "127.0.0.6:30303"),
				},
				wantNewDials: []*enode.Node{
					newNode(uintID(0x06), "127.0.0.6:30303"),
				},
			},
			// Inbound peer 0x03 disconnects.
			// Another pending inbound starts for 0x07.
			// Only 0x03 should be dialed, not 0x07.
			{
				peersRemoved: []enode.ID{
					uintID(0x03),
				},
				update: func(d *dialScheduler) {
					d.inboundPending(uintID(0x07))
				},
				discovered: []*enode.Node{
					newNode(uintID(0x03), "127.0.0.3:30303"),
					newNode(uintID(0x07), "127.0.0.7:30303"), // not dialed because pending inbound
				},
				wantNewDials: []*enode.Node{
					newNode(uintID(0x03), "127.0.0.3:30303"),
				},
			},
		})
	})
}

func withIP(n *enode.Node, ip string) *enode.Node {
	rec := n.Record()
	rec.Set(enr.IPv4Addr(netip.MustParseAddr(ip)))
	rec.SetSeq(n.Seq())
	return enode.SignNull(rec, n.ID()).WithHostname(n.Hostname())
}

func dialTestLookup(t *testing.T, answers ...string) func(context.Context, string, string) ([]netip.Addr, error) {
	return func(_ context.Context, _, host string) ([]netip.Addr, error) {
		if len(answers) == 0 {
			t.Errorf("unexpected DNS lookup of %q", host)
			return nil, errors.New("unexpected")
		}
		answer := answers[0]
		answers = answers[1:]
		if answer == "" {
			return nil, errors.New("no such host")
		}
		var ips []netip.Addr
		for ip := range strings.FieldsSeq(answer) {
			ips = append(ips, netip.MustParseAddr(ip))
		}
		return ips, nil
	}
}

// -------
// Code below here is the framework for the tests above.

type dialTestRound struct {
	peersAdded   []*conn
	peersRemoved []enode.ID
	update       func(*dialScheduler) // called at beginning of round
	discovered   []*enode.Node        // newly discovered nodes
	succeeded    []enode.ID           // dials which succeed this round
	failed       []enode.ID           // dials which fail this round
	wantResolves map[enode.ID]*enode.Node
	wantNewDials []*enode.Node // dials that should be launched in this round
}

func runDialTest(t *testing.T, config dialConfig, rounds []dialTestRound) {
	var (
		clock    = new(mclock.Simulated)
		iterator = newDialTestIterator()
		dialer   = newDialTestDialer()
		resolver = new(dialTestResolver)
		peers    = make(map[enode.ID]*conn)
		setupCh  = make(chan *conn)
	)

	// Override config.
	config.clock = clock
	config.dialer = dialer
	config.resolver = resolver
	config.log = testlog.Logger(t, log.LvlError)
	config.rand = rand.New(rand.NewSource(0x1111))

	// Set up the dialer. The setup function below runs on the dialTask
	// goroutine and adds the peer.
	var dialsched *dialScheduler
	setup := func(fd net.Conn, f connFlag, node *enode.Node) error {
		conn := &conn{flags: f, node: node}
		dialsched.peerAdded(conn)
		setupCh <- conn
		return nil
	}
	dialsched = newDialScheduler(config, iterator, setup, 66)
	defer dialsched.stop()

	for i := range rounds {
		round := &rounds[i]
		// Apply peer set updates.
		for _, c := range round.peersAdded {
			if peers[c.node.ID()] != nil {
				t.Fatalf("round %d: peer %v already connected", i, c.node.ID())
			}
			dialsched.peerAdded(c)
			peers[c.node.ID()] = c
		}
		for _, id := range round.peersRemoved {
			c := peers[id]
			if c == nil {
				t.Fatalf("round %d: can't remove non-existent peer %v", i, id)
			}
			dialsched.peerRemoved(c)
		}

		// Init round.
		t.Logf("round %d (%d peers)", i, len(peers))
		resolver.setAnswers(round.wantResolves)
		if round.update != nil {
			round.update(dialsched)
		}
		iterator.addNodes(round.discovered)

		// Unblock dialTask goroutines.
		if err := dialer.completeDials(round.succeeded, nil); err != nil {
			t.Fatalf("round %d: %v", i, err)
		}
		for range round.succeeded {
			conn := <-setupCh
			peers[conn.node.ID()] = conn
		}
		if err := dialer.completeDials(round.failed, errors.New("oops")); err != nil {
			t.Fatalf("round %d: %v", i, err)
		}

		// Wait for new tasks.
		if err := dialer.waitForDials(round.wantNewDials); err != nil {
			t.Fatalf("round %d: %v", i, err)
		}
		require.Eventually(t, resolver.allCalled, 10*time.Second, time.Millisecond,
			"round %d: missing calls to Resolve", i)
		if !resolver.checkCalls() {
			t.Fatalf("unexpected calls to Resolve: %v", resolver.calls)
		}

		clock.Run(16 * time.Second)
	}
}

// dialTestIterator is the input iterator for dialer tests. This works a bit like a channel
// with infinite buffer: nodes are added to the buffer with addNodes, which unblocks Next
// and returns them from the iterator.
type dialTestIterator struct {
	cur *enode.Node

	mu     sync.Mutex
	buf    []*enode.Node
	cond   *sync.Cond
	closed bool
}

func newDialTestIterator() *dialTestIterator {
	it := &dialTestIterator{}
	it.cond = sync.NewCond(&it.mu)
	return it
}

// addNodes adds nodes to the iterator buffer and unblocks Next.
func (it *dialTestIterator) addNodes(nodes []*enode.Node) {
	it.mu.Lock()
	defer it.mu.Unlock()

	it.buf = append(it.buf, nodes...)
	it.cond.Signal()
}

// Node returns the current node.
func (it *dialTestIterator) Node() *enode.Node {
	return it.cur
}

// Next moves to the next node.
func (it *dialTestIterator) Next() bool {
	it.mu.Lock()
	defer it.mu.Unlock()

	it.cur = nil
	for len(it.buf) == 0 && !it.closed {
		it.cond.Wait()
	}
	if it.closed {
		return false
	}
	it.cur = it.buf[0]
	copy(it.buf, it.buf[1:])
	it.buf = it.buf[:len(it.buf)-1]
	return true
}

// Close ends the iterator, unblocking Next.
func (it *dialTestIterator) Close() {
	it.mu.Lock()
	defer it.mu.Unlock()

	it.closed = true
	it.buf = nil
	it.cond.Signal()
}

// dialTestDialer is the NodeDialer used by runDialTest.
type dialTestDialer struct {
	init    chan *dialTestReq
	blocked map[enode.ID]*dialTestReq
}

type dialTestReq struct {
	n       *enode.Node
	unblock chan error
}

func newDialTestDialer() *dialTestDialer {
	return &dialTestDialer{
		init:    make(chan *dialTestReq),
		blocked: make(map[enode.ID]*dialTestReq),
	}
}

// Dial implements NodeDialer.
func (d *dialTestDialer) Dial(ctx context.Context, n *enode.Node) (net.Conn, error) {
	req := &dialTestReq{n: n, unblock: make(chan error, 1)}
	select {
	case d.init <- req:
		select {
		case err := <-req.unblock:
			pipe, _ := net.Pipe()
			return pipe, err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// waitForDials waits for calls to Dial with the given nodes as argument.
// Those calls will be held blocking until completeDials is called with the same nodes.
func (d *dialTestDialer) waitForDials(nodes []*enode.Node) error {
	waitset := make(map[enode.ID]*enode.Node)
	for _, n := range nodes {
		waitset[n.ID()] = n
	}
	timeout := time.NewTimer(1 * time.Second)
	defer timeout.Stop()

	for len(waitset) > 0 {
		select {
		case req := <-d.init:
			want, ok := waitset[req.n.ID()]
			if !ok {
				return fmt.Errorf("attempt to dial unexpected node %v", req.n.ID())
			}
			if !reflect.DeepEqual(req.n, want) {
				return fmt.Errorf("ENR of dialed node %v does not match test", req.n.ID())
			}
			delete(waitset, req.n.ID())
			d.blocked[req.n.ID()] = req
		case <-timeout.C:
			var waitlist []enode.ID
			for id := range waitset {
				waitlist = append(waitlist, id)
			}
			return fmt.Errorf("timed out waiting for dials to %v", waitlist)
		}
	}

	return d.checkUnexpectedDial()
}

var dialTestDialerUnexpectedDialTimeout = time.Millisecond

func (d *dialTestDialer) checkUnexpectedDial() error {
	select {
	case req := <-d.init:
		return fmt.Errorf("attempt to dial unexpected node %v", req.n.ID())
	case <-time.After(dialTestDialerUnexpectedDialTimeout):
		return nil
	}
}

// completeDials unblocks calls to Dial for the given nodes.
func (d *dialTestDialer) completeDials(ids []enode.ID, err error) error {
	for _, id := range ids {
		req := d.blocked[id]
		if req == nil {
			return fmt.Errorf("can't complete dial to %v", id)
		}
		req.unblock <- err
	}
	return nil
}

// dialTestResolver tracks calls to resolve.
type dialTestResolver struct {
	mu      sync.Mutex
	calls   []enode.ID
	answers map[enode.ID]*enode.Node
}

func (t *dialTestResolver) setAnswers(m map[enode.ID]*enode.Node) {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.answers = m
	t.calls = nil
}

// allCalled reports whether Resolve was called for every node that has an answer.
func (t *dialTestResolver) allCalled() bool {
	t.mu.Lock()
	defer t.mu.Unlock()

	for id := range t.answers {
		if !slices.Contains(t.calls, id) {
			return false
		}
	}
	return true
}

func (t *dialTestResolver) checkCalls() bool {
	t.mu.Lock()
	defer t.mu.Unlock()

	for _, id := range t.calls {
		if _, ok := t.answers[id]; !ok {
			return false
		}
	}
	return true
}

func (t *dialTestResolver) Resolve(n *enode.Node) *enode.Node {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.calls = append(t.calls, n.ID())
	return t.answers[n.ID()]
}
