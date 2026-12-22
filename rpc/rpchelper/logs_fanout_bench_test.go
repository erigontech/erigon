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

package rpchelper_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/erigontech/erigon/cmd/rpcdaemon/rpcservices"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/notifications"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/direct"
	"github.com/erigontech/erigon/node/privateapi"
	"github.com/erigontech/erigon/node/shards"
	"github.com/erigontech/erigon/rpc/filters"
	"github.com/erigontech/erigon/rpc/rpchelper"
)

// BenchmarkEmbeddedLogsFanout measures how far apart the connections that
// subscribed to the same log receive it. Every subscription has its own
// reader that encodes each log, standing for the WebSocket writer of its
// connection. Dapps share a few addresses, so each dapp log reaches several
// connections; indexers take every log.
func BenchmarkEmbeddedLogsFanout(b *testing.B) {
	for _, logsPerBlock := range []int{200, 1000} {
		b.Run(fmt.Sprintf("logs=%d", logsPerBlock), func(b *testing.B) {
			benchEmbeddedLogsFanout(b, logsPerBlock)
		})
	}
}

type fanoutSub struct {
	ch      <-chan *types.Log
	indexer bool
	want    int
	got     []time.Time // receive time by position in the block
	idx     []int
}

func benchEmbeddedLogsFanout(b *testing.B, logsPerBlock int) {
	const (
		dapps        = 90
		dappAddrs    = 10 // dapps per address: dapps/dappAddrs
		logsPerAddr  = 5
		indexers     = 10
		dappLogCount = dappAddrs * logsPerAddr
	)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	logger := log.New()
	logger.SetHandler(log.DiscardHandler())

	notifs := shards.NewNotifications(nil)
	server := privateapi.NewEthBackendServer(ctx, nil, nil, notifs, nil, logger, nil, &chain.Config{})
	backend := logsOnlyBackend{rpcservices.NewRemoteBackend(direct.NewEthBackendClientDirect(server), nil, nil)}
	ff := rpchelper.New(ctx, rpchelper.DefaultFiltersConfig, backend, nil, nil, func() {}, logger, notifs.Events)

	dappAddr := func(i int) common.Address { return common.Address{0xda, byte(i)} }

	// The dapp logs are spread over the block, as in a real one.
	block := make([]*notifications.LogNotification, logsPerBlock)
	stride := logsPerBlock / dappLogCount
	isDapp := map[int]common.Address{}
	for k := range dappLogCount {
		isDapp[k*stride+stride/2] = dappAddr(k % dappAddrs)
	}
	for i := range block {
		addr, ok := isDapp[i]
		if !ok {
			addr = common.Address{0xee, byte(i >> 8), byte(i)}
		}
		block[i] = &notifications.LogNotification{Log: &types.Log{
			Address: addr,
			Topics:  []common.Hash{{byte(i)}, {0x01}},
			Data:    make([]byte, 64),
			Index:   hexutil.Uint(i),
			TxIndex: hexutil.Uint(i / 4),
		}}
	}

	var subs []*fanoutSub
	for i := range dapps {
		ch, _, err := ff.SubscribeLogs(1<<16, filters.FilterCriteria{Addresses: []common.Address{dappAddr(i % dappAddrs)}}, rpchelper.ProtocolWS)
		if err != nil {
			b.Fatal(err)
		}
		subs = append(subs, &fanoutSub{ch: ch, want: logsPerAddr})
	}
	for range indexers {
		ch, _, err := ff.SubscribeLogs(1<<16, filters.FilterCriteria{}, rpchelper.ProtocolWS)
		if err != nil {
			b.Fatal(err)
		}
		subs = append(subs, &fanoutSub{ch: ch, indexer: true, want: logsPerBlock})
	}

	var dappSpread, idxSpread, firstLat, lastLat, idxLast []time.Duration
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		var wg sync.WaitGroup
		for _, s := range subs {
			s.got, s.idx = s.got[:0], s.idx[:0]
			wg.Go(func() {
				for range s.want {
					lg := <-s.ch
					enc, err := json.Marshal(lg) // the connection's writer
					if err != nil {
						b.Error(err)
						return
					}
					_, _ = io.Discard.Write(enc)
					s.got = append(s.got, time.Now())
					s.idx = append(s.idx, int(lg.Index))
				}
			})
		}
		start := time.Now()
		notifs.Events.OnLogs(block)
		wg.Wait()

		// The spread of a log is taken within each class, as the fan-out of
		// the RPC load test is: dapps against dapps, indexers against indexers.
		type span struct{ first, last time.Time }
		spans := [2]map[int]*span{{}, {}}
		for _, s := range subs {
			c := 0
			if s.indexer {
				c = 1
			}
			for j, t := range s.got {
				i := s.idx[j]
				sp, ok := spans[c][i]
				if !ok {
					spans[c][i] = &span{t, t}
					continue
				}
				if t.Before(sp.first) {
					sp.first = t
				}
				if t.After(sp.last) {
					sp.last = t
				}
			}
		}
		for _, sp := range spans[0] {
			dappSpread = append(dappSpread, sp.last.Sub(sp.first))
			firstLat = append(firstLat, sp.first.Sub(start))
			lastLat = append(lastLat, sp.last.Sub(start))
		}
		for _, sp := range spans[1] {
			idxSpread = append(idxSpread, sp.last.Sub(sp.first))
			idxLast = append(idxLast, sp.last.Sub(start))
		}
	}
	b.StopTimer()
	pct := func(d []time.Duration, p float64) float64 {
		slices.Sort(d)
		return float64(d[int(p*float64(len(d)-1))].Nanoseconds())
	}
	b.ReportMetric(pct(dappSpread, 0.5), "dapp-fanout-p50-ns")
	b.ReportMetric(pct(dappSpread, 0.9), "dapp-fanout-p90-ns")
	b.ReportMetric(pct(idxSpread, 0.5), "idx-fanout-p50-ns")
	b.ReportMetric(pct(idxSpread, 0.9), "idx-fanout-p90-ns")
	b.ReportMetric(pct(firstLat, 0.5), "dapp-first-p50-ns")
	b.ReportMetric(pct(lastLat, 0.9), "dapp-last-p90-ns")
	b.ReportMetric(pct(idxLast, 0.9), "idx-last-p90-ns")
}
