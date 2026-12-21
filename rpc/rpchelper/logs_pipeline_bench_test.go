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
	"fmt"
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
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/node/privateapi"
	"github.com/erigontech/erigon/node/shards"
	"github.com/erigontech/erigon/rpc/filters"
	"github.com/erigontech/erigon/rpc/rpchelper"
)

// logsOnlyBackend keeps the header stream idle: the backend server needs a
// database to serve it, and this benchmark only drives logs.
type logsOnlyBackend struct{ *rpcservices.RemoteBackend }

func (logsOnlyBackend) Subscribe(ctx context.Context, _ func(*remoteproto.SubscribeReply)) error {
	<-ctx.Done()
	return ctx.Err()
}

// BenchmarkEmbeddedLogsPipeline measures one block of logs from the execution
// notifier to the subscription channels of an embedded RPC daemon: an indexer
// subscribed to every log and dapps subscribed to one address each. The
// dapps' logs sit at the end of the block, so first-dapp-ns is the wait a
// dapp has behind the logs nobody else asked for.
func BenchmarkEmbeddedLogsPipeline(b *testing.B) {
	for _, logsPerBlock := range []int{200, 1000} {
		for _, indexer := range []bool{false, true} {
			b.Run(fmt.Sprintf("logs=%d/indexer=%t", logsPerBlock, indexer), func(b *testing.B) {
				benchEmbeddedLogsPipeline(b, logsPerBlock, indexer)
			})
		}
	}
}

func benchEmbeddedLogsPipeline(b *testing.B, logsPerBlock int, withIndexer bool) {
	const dapps = 50
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	logger := log.New()
	logger.SetHandler(log.DiscardHandler())

	notifs := shards.NewNotifications(nil)
	server := privateapi.NewEthBackendServer(ctx, nil, nil, notifs, nil, logger, nil, &chain.Config{})
	backend := logsOnlyBackend{rpcservices.NewRemoteBackend(direct.NewEthBackendClientDirect(server), nil, nil)}
	ff := rpchelper.New(ctx, rpchelper.DefaultFiltersConfig, backend, nil, nil, func() {}, logger, notifs.Events)

	dappAddr := func(i int) common.Address { return common.Address{0xda, byte(i)} }
	var dappChs []<-chan *types.Log
	for i := range dapps {
		ch, _, err := ff.SubscribeLogs(1<<16, filters.FilterCriteria{Addresses: []common.Address{dappAddr(i)}}, rpchelper.ProtocolWS)
		if err != nil {
			b.Fatal(err)
		}
		dappChs = append(dappChs, ch)
	}
	var indexerCh <-chan *types.Log
	if withIndexer {
		ch, _, err := ff.SubscribeLogs(1<<16, filters.FilterCriteria{}, rpchelper.ProtocolWS)
		if err != nil {
			b.Fatal(err)
		}
		indexerCh = ch
	}

	block := make([]*notifications.LogNotification, logsPerBlock)
	for i := range block {
		addr := common.Address{0xee, byte(i >> 8), byte(i)}
		if j := i - (logsPerBlock - dapps); j >= 0 {
			addr = dappAddr(j)
		}
		block[i] = &notifications.LogNotification{Log: &types.Log{
			Address: addr,
			Topics:  []common.Hash{{byte(i)}, {0x01}},
			Data:    make([]byte, 64),
			Index:   hexutil.Uint(i),
			TxIndex: hexutil.Uint(i / 4),
		}}
	}

	var firstDapp, allDapps, allIndexer time.Duration
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		start := time.Now()
		notifs.Events.OnLogs(block)
		<-dappChs[0]
		firstDapp += time.Since(start)
		for _, ch := range dappChs[1:] {
			<-ch
		}
		allDapps += time.Since(start)
		if indexerCh != nil {
			for range logsPerBlock {
				<-indexerCh
			}
			allIndexer += time.Since(start)
		}
	}
	n := float64(b.N)
	b.ReportMetric(float64(firstDapp.Nanoseconds())/n, "first-dapp-ns")
	b.ReportMetric(float64(allDapps.Nanoseconds())/n, "all-dapps-ns")
	if withIndexer {
		b.ReportMetric(float64(allIndexer.Nanoseconds())/n, "indexer-ns")
	}
}
