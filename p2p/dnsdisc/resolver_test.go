// Copyright 2024 The Erigon Authors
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

package dnsdisc

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/net/dns/dnsmessage"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/mclock"
)

// The net package keeps the system DNS configuration in global state, which must not be created inside a synctest bubble.
func init() {
	offline := func(context.Context, string, string) (net.Conn, error) { return nil, net.ErrClosed }
	_, _ = (&net.Resolver{PreferGo: true, Dial: offline}).LookupHost(context.Background(), "example.org")
}

type nameserver func(q dnsmessage.Question) (dnsmessage.RCode, dnsmessage.ResourceBody)

// testResolver sends the n-th attempt of each question to servers[n]. A nil server never replies.
func testResolver(servers ...nameserver) (*net.Resolver, *atomic.Int32) {
	var (
		mu       sync.Mutex
		attempts = map[dnsmessage.Question]int{}
		queries  atomic.Int32
	)
	return &net.Resolver{PreferGo: true, Dial: func(context.Context, string, string) (net.Conn, error) {
		client, server := net.Pipe()
		go func() {
			defer server.Close()
			var size uint16
			if binary.Read(server, binary.BigEndian, &size) != nil {
				return
			}
			buf := make([]byte, size)
			if _, err := io.ReadFull(server, buf); err != nil {
				return
			}
			var msg dnsmessage.Message
			if msg.Unpack(buf) != nil {
				return
			}
			queries.Add(1)
			q := msg.Questions[0]
			mu.Lock()
			n := attempts[q]
			attempts[q]++
			mu.Unlock()
			if n >= len(servers) || servers[n] == nil {
				_, _ = server.Read(buf) // until the client gives up
				return
			}
			rcode, body := servers[n](q)
			msg.Header.Response, msg.Header.RecursionAvailable, msg.Header.RCode = true, true, rcode
			msg.Additionals = nil
			if body != nil {
				msg.Answers = []dnsmessage.Resource{{Header: dnsmessage.ResourceHeader{Name: q.Name, Class: q.Class}, Body: body}}
			}
			packed, err := msg.Pack()
			if err != nil {
				return
			}
			_, _ = server.Write(append(binary.BigEndian.AppendUint16(nil, uint16(len(packed))), packed...))
		}()
		return client, nil
	}}, &queries
}

func respondCode(rcode dnsmessage.RCode) nameserver {
	return func(dnsmessage.Question) (dnsmessage.RCode, dnsmessage.ResourceBody) { return rcode, nil }
}

// respondTXT splits long records, because one character-string holds at most 255 bytes.
func respondTXT(records map[string]string) nameserver {
	return func(q dnsmessage.Question) (dnsmessage.RCode, dnsmessage.ResourceBody) {
		record, ok := records[strings.TrimSuffix(q.Name.String(), ".")]
		if !ok {
			return dnsmessage.RCodeNameError, nil
		}
		var parts []string
		for len(record) > 255 {
			parts, record = append(parts, record[:255]), record[255:]
		}
		return dnsmessage.RCodeSuccess, &dnsmessage.TXTResource{TXT: append(parts, record)}
	}
}

func TestClientUsesSystemResolver(t *testing.T) {
	require.Same(t, net.DefaultResolver, NewClient(Config{}).cfg.Resolver)
}

func TestClientSyncTreeTriesNextNameserver(t *testing.T) {
	nodes := testNodes(testKeys(30))
	tree, url := makeTestTree("nodes.example.org", nodes, nil)
	healthy := respondTXT(tree.ToTXT("nodes.example.org"))

	for name, first := range map[string]nameserver{
		"servfail": respondCode(dnsmessage.RCodeServerFailure),
		"refused":  respondCode(dnsmessage.RCodeRefused),
		"silent":   nil,
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				resolver, _ := testResolver(first, healthy)

				synced, err := NewClient(Config{Resolver: resolver, Logger: log.New()}).SyncTree(url)
				require.NoError(t, err)
				require.ElementsMatch(t, nodes, synced.Nodes())
			})
		})
	}
}

// The client caches a missing name for longer than a failure, so it must tell them apart.
func TestClientMissingNameAndFailure(t *testing.T) {
	_, url := makeTestTree("nodes.example.org", nil, nil)
	for name, tc := range map[string]struct {
		rcode     dnsmessage.RCode
		notFound  bool
		cachedFor time.Duration
	}{
		"nxdomain":       {dnsmessage.RCodeNameError, true, 5 * time.Minute},
		"no txt records": {dnsmessage.RCodeSuccess, true, 5 * time.Minute},
		"servfail":       {dnsmessage.RCodeServerFailure, false, 30 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				resolver, queries := testResolver(respondCode(tc.rcode), respondCode(tc.rcode))
				clock := new(mclock.Simulated)
				c := NewClient(Config{Resolver: resolver, Logger: log.New()})
				c.clock = clock

				_, err := c.SyncTree(url)
				require.Error(t, err)
				require.Equal(t, tc.notFound, isNXDomain(err), "got %v", err)

				before := queries.Load()
				clock.Run(tc.cachedFor - time.Second)
				_, err = c.SyncTree(url)
				require.Error(t, err)
				require.Equal(t, before, queries.Load(), "the failure was not cached")

				clock.Run(time.Second)
				_, err = c.SyncTree(url)
				require.Error(t, err)
				require.Greater(t, queries.Load(), before, "the failure did not expire")
			})
		})
	}
}

func TestClientUnrelatedTXTRecord(t *testing.T) {
	tree, url := makeTestTree("n", testNodes(testKeys(1)), nil)
	records := tree.ToTXT("n")
	for name, want := range map[string]error{
		"n":                    errNoRoot,
		tree.root.eroot + ".n": errNoEntry,
	} {
		t.Run(want.Error(), func(t *testing.T) {
			r := newMapResolver(records, map[string]string{name: "v=spf1 -all"})
			_, err := NewClient(Config{Resolver: r, Logger: log.New()}).SyncTree(url)
			require.Equal(t, nameError{name, want}, err)
		})
	}
}
