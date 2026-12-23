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

package jsonrpc

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/cmd/rpcdaemon/rpcservices"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/notifications"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/direct"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/node/privateapi"
	"github.com/erigontech/erigon/node/shards"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/rpchelper"
)

// idleHeadsBackend keeps the backend's header stream idle: serving it needs a
// database, and the benchmark feeds headers to the filters itself.
type idleHeadsBackend struct{ *rpcservices.RemoteBackend }

func (idleHeadsBackend) Subscribe(ctx context.Context, _ func(*remoteproto.SubscribeReply)) error {
	<-ctx.Done()
	return ctx.Err()
}

type wsArrival struct {
	at       time.Time
	head     bool
	logIndex uint
}

type wsClassConn struct {
	conn     *websocket.Conn
	headSub  string
	arrivals chan wsArrival
	wantLogs int
}

func (c *wsClassConn) subscribe(ctx context.Context, b *testing.B, id int, params string) string {
	req := fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"eth_subscribe","params":%s}`, id, params)
	if err := c.conn.Write(ctx, websocket.MessageText, []byte(req)); err != nil {
		b.Fatal(err)
	}
	_, msg, err := c.conn.Read(ctx)
	if err != nil {
		b.Fatal(err)
	}
	var resp struct {
		Result string `json:"result"`
	}
	if err := json.Unmarshal(msg, &resp); err != nil || resp.Result == "" {
		b.Fatalf("subscribe %s: %s %v", params, msg, err)
	}
	return resp.Result
}

func (c *wsClassConn) read(ctx context.Context) {
	for {
		_, msg, err := c.conn.Read(ctx)
		if err != nil {
			return
		}
		at := time.Now()
		var n struct {
			Params struct {
				Subscription string `json:"subscription"`
				Result       struct {
					LogIndex hexutil.Uint `json:"logIndex"`
				} `json:"result"`
			} `json:"params"`
		}
		if json.Unmarshal(msg, &n) != nil {
			continue
		}
		c.arrivals <- wsArrival{at: at, head: n.Params.Subscription == c.headSub, logIndex: uint(n.Params.Result.LogIndex)}
	}
}

// BenchmarkWebsocketSubscribeClasses replays the client classes of the RPC load
// test over real WebSocket connections: wallets follow the heads, dapps also one
// address, indexers also every log. Each connection's subscriptions share its
// socket, as in production. It reports the spread of each event across the
// connections of a class and how long a dapp log trails the first head.
func BenchmarkWebsocketSubscribeClasses(b *testing.B) {
	for _, logsPerBlock := range []int{200, 1000} {
		b.Run(fmt.Sprintf("logs=%d", logsPerBlock), func(b *testing.B) {
			benchWebsocketSubscribeClasses(b, logsPerBlock)
		})
	}
}

func benchWebsocketSubscribeClasses(b *testing.B, logsPerBlock int) {
	const (
		wallets     = 450
		dapps       = 45
		indexers    = 5
		dappAddrs   = 10
		logsPerAddr = 5
	)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	logger := log.New()
	logger.SetHandler(log.DiscardHandler())

	notifs := shards.NewNotifications(nil)
	backendServer := privateapi.NewEthBackendServer(ctx, nil, nil, notifs, nil, logger, nil, &chain.Config{})
	backend := idleHeadsBackend{rpcservices.NewRemoteBackend(direct.NewEthBackendClientDirect(backendServer), nil, nil)}
	ff := rpchelper.New(ctx, rpchelper.DefaultFiltersConfig, backend, nil, nil, func() {}, logger, notifs.Events)
	api := &APIImpl{BaseAPI: &BaseAPI{filters: ff}, SubscribeLogsChannelSize: 8192}

	server := rpc.NewServer(50, false, false, true, logger, 100)
	if err := server.RegisterName("eth", api); err != nil {
		b.Fatal(err)
	}
	defer server.Stop()
	httpsrv := httptest.NewServer(server.WebsocketHandler([]string{"*"}, nil, false, logger))
	defer httpsrv.Close()
	url := "ws:" + strings.TrimPrefix(httpsrv.URL, "http:")

	dappAddr := func(i int) common.Address { return common.Address{0xda, byte(i)} }
	block := make([]*notifications.LogNotification, logsPerBlock)
	stride := logsPerBlock / (dappAddrs * logsPerAddr)
	dappLog := map[uint]bool{}
	for i := range block {
		addr := common.Address{0xee, byte(i >> 8), byte(i)}
		if i%stride == stride/2 && i/stride < dappAddrs*logsPerAddr {
			addr = dappAddr((i / stride) % dappAddrs)
			dappLog[uint(i)] = true
		}
		block[i] = &notifications.LogNotification{Log: &types.Log{
			Address: addr,
			Topics:  []common.Hash{{byte(i)}, {0x01}},
			Data:    make([]byte, 64),
			Index:   hexutil.Uint(i),
			TxIndex: hexutil.Uint(i / 4),
		}}
	}
	headerRLP, err := rlp.EncodeToBytes(&types.Header{Number: *uint256.NewInt(1), Extra: make([]byte, 32)})
	if err != nil {
		b.Fatal(err)
	}
	headerEvent := &remoteproto.SubscribeReply{Type: remoteproto.Event_HEADER, Data: headerRLP}

	newConn := func(logsParams string, wantLogs int) *wsClassConn {
		conn, resp, err := websocket.Dial(ctx, url, nil)
		if err != nil {
			b.Fatal(err)
		}
		if resp.Body != nil {
			resp.Body.Close()
		}
		conn.SetReadLimit(-1)
		c := &wsClassConn{conn: conn, arrivals: make(chan wsArrival, 2*logsPerBlock+16), wantLogs: wantLogs}
		c.headSub = c.subscribe(ctx, b, 1, `["newHeads"]`)
		if logsParams != "" {
			c.subscribe(ctx, b, 2, logsParams)
		}
		go c.read(ctx)
		return c
	}
	var walletConns, dappConns, idxConns []*wsClassConn
	for range wallets {
		walletConns = append(walletConns, newConn("", 0))
	}
	for i := range dapps {
		dappConns = append(dappConns, newConn(fmt.Sprintf(`["logs",{"address":%q}]`, dappAddr(i%dappAddrs).Hex()), logsPerAddr))
	}
	for range indexers {
		idxConns = append(idxConns, newConn(`["logs",{}]`, logsPerBlock))
	}
	all := slices.Concat(walletConns, dappConns, idxConns)
	defer func() {
		for _, c := range all {
			c.conn.CloseNow() //nolint:errcheck
		}
	}()

	type got struct {
		head time.Time
		logs map[uint]time.Time
	}
	collect := func(c *wsClassConn) got {
		g := got{logs: make(map[uint]time.Time, c.wantLogs)}
		timeout := time.After(10 * time.Second)
		for g.head.IsZero() || len(g.logs) < c.wantLogs {
			select {
			case a := <-c.arrivals:
				if a.head {
					g.head = a.at
				} else {
					g.logs[a.logIndex] = a.at
				}
			case <-timeout:
				b.Fatalf("connection got head=%v and %d of %d logs", !g.head.IsZero(), len(g.logs), c.wantLogs)
			}
		}
		return g
	}
	spread := func(gs []got, at func(got) (time.Time, bool)) (first, last time.Time) {
		for _, g := range gs {
			t, ok := at(g)
			if !ok {
				continue
			}
			if first.IsZero() || t.Before(first) {
				first = t
			}
			if t.After(last) {
				last = t
			}
		}
		return first, last
	}
	headAt := func(g got) (time.Time, bool) { return g.head, true }

	var headFanout, walletHeadLag, dappHeadLag, idxHeadLag []time.Duration
	var dappLogFanout, idxLogFanout, dappLogVsFirstHead, idxLogVsFirstHead []time.Duration
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		go ff.OnNewEvent(headerEvent)
		notifs.Events.OnLogs(block)
		var walletGot, dappGot, idxGot []got
		for _, c := range walletConns {
			walletGot = append(walletGot, collect(c))
		}
		for _, c := range dappConns {
			dappGot = append(dappGot, collect(c))
		}
		for _, c := range idxConns {
			idxGot = append(idxGot, collect(c))
		}
		b.StopTimer()
		firstHead, lastHead := spread(slices.Concat(walletGot, dappGot, idxGot), headAt)
		headFanout = append(headFanout, lastHead.Sub(firstHead))
		_, lw := spread(walletGot, headAt)
		walletHeadLag = append(walletHeadLag, lw.Sub(firstHead))
		_, ld := spread(dappGot, headAt)
		dappHeadLag = append(dappHeadLag, ld.Sub(firstHead))
		_, li := spread(idxGot, headAt)
		idxHeadLag = append(idxHeadLag, li.Sub(firstHead))
		for i := range block {
			idx := uint(i)
			at := func(g got) (time.Time, bool) { t, ok := g.logs[idx]; return t, ok }
			if dappLog[idx] {
				f, l := spread(dappGot, at)
				dappLogFanout = append(dappLogFanout, l.Sub(f))
				dappLogVsFirstHead = append(dappLogVsFirstHead, f.Sub(firstHead))
			}
			f, l := spread(idxGot, at)
			idxLogFanout = append(idxLogFanout, l.Sub(f))
			idxLogVsFirstHead = append(idxLogVsFirstHead, f.Sub(firstHead))
		}
		time.Sleep(5 * time.Millisecond) // every connection idles before the next block, as between real blocks
		b.StartTimer()
	}
	b.StopTimer()
	pct := func(d []time.Duration, p float64) float64 {
		slices.Sort(d)
		return float64(d[int(p*float64(len(d)-1))].Microseconds())
	}
	b.ReportMetric(pct(headFanout, 0.5), "head-fanout-p50-us")
	b.ReportMetric(pct(headFanout, 0.9), "head-fanout-p90-us")
	b.ReportMetric(pct(walletHeadLag, 0.5), "head-last-wallet-p50-us")
	b.ReportMetric(pct(dappHeadLag, 0.5), "head-last-dapp-p50-us")
	b.ReportMetric(pct(idxHeadLag, 0.5), "head-last-idx-p50-us")
	b.ReportMetric(pct(dappLogFanout, 0.5), "dapp-fanout-p50-us")
	b.ReportMetric(pct(dappLogFanout, 0.9), "dapp-fanout-p90-us")
	b.ReportMetric(pct(idxLogFanout, 0.5), "idx-fanout-p50-us")
	b.ReportMetric(pct(idxLogFanout, 0.9), "idx-fanout-p90-us")
	b.ReportMetric(pct(dappLogVsFirstHead, 0.5), "dapp-vs-head-p50-us")
	b.ReportMetric(pct(dappLogVsFirstHead, 0.9), "dapp-vs-head-p90-us")
	b.ReportMetric(pct(idxLogVsFirstHead, 0.5), "idx-vs-head-p50-us")
	b.ReportMetric(pct(idxLogVsFirstHead, 0.9), "idx-vs-head-p90-us")
}
