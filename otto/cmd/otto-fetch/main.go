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

// otto-fetch downloads the files of a block range from one peer and prints what they hold.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/snapshotsync/snapread"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/otto/fetch"
	"github.com/erigontech/erigon/p2p"
	"github.com/erigontech/erigon/p2p/enode"
)

func main() {
	var (
		dataDir = flag.String("datadir", "", "directory the files are fetched into")
		chain   = flag.String("chain", "hoodi", "network of the peer")
		peer    = flag.String("peer", "", "enode of the peer to fetch from")
		from    = flag.Uint64("from", 0, "first block")
		to      = flag.Uint64("to", 0, "block after the last")
		timeout = flag.Duration("timeout", 30*time.Minute, "give up after")
		verb    = flag.String("verbosity", "info", "log level")
	)
	flag.Parse()
	lvl, err := log.LvlFromString(*verb)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	log.Root().SetHandler(log.LvlFilterHandler(lvl, log.StreamHandler(os.Stderr, log.TerminalFormat())))
	if err = run(*dataDir, *chain, *peer, fetch.BlockRange{From: *from, To: *to}, *timeout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(dataDir, chain, peer string, blocks fetch.BlockRange, timeout time.Duration) error {
	if dataDir == "" || peer == "" || blocks.To <= blocks.From {
		return fmt.Errorf("need --datadir, --peer and --from < --to")
	}
	spec, err := chainspec.ChainSpecByName(chain)
	if err != nil {
		return err
	}
	node, err := enode.Parse(enode.ValidSchemes, peer)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	dirs := datadir.New(dataDir)
	start := time.Now()
	err = fetch.Ensure(ctx, fetch.Options{
		Dirs:  dirs,
		Chain: spec,
		P2P: p2p.Config{
			MaxPeers:        4,
			MaxPendingPeers: 4,
			NoDiscovery:     true,
			ListenAddr:      "127.0.0.1:0",
			StaticNodes:     []*enode.Node{node},
		},
		Logger: log.Root(),
	}, blocks)
	if err != nil {
		return err
	}
	fmt.Printf("fetched in %s\n", time.Since(start).Round(time.Millisecond))

	r, err := snapread.Open(ctx, snapread.Options{Dirs: dirs, Snap: ethconfig.BlocksFreezing{ChainName: chain}, DBReadConcurrency: 1}, log.Root())
	if err != nil {
		return err
	}
	defer r.Close()
	fmt.Printf("served head %d, receipts %v, log index %v\n", r.Served.Head.Number.Uint64(), r.Served.Receipts, r.Served.LogIndex)
	txNums, err := r.TxNums(ctx, snapread.BlockNum(blocks.From), snapread.BlockNum(blocks.To))
	if err != nil {
		return err
	}
	fmt.Printf("txNums [%d, %d), steps [%d, %d]\n", txNums.From, txNums.To, txNums.From/r.DB.StepSize(), (txNums.To-1)/r.DB.StepSize())
	for b, err := range r.Bundles(ctx, snapread.BlockNum(blocks.From), snapread.BlockNum(blocks.To)) {
		if err != nil {
			return err
		}
		logs := 0
		for _, rc := range b.Receipts {
			logs += len(rc.Logs)
		}
		fmt.Printf("block %d %x txs=%d receipts=%d logs=%d\n", b.Block.NumberU64(), b.Block.Hash(), len(b.Block.Transactions()), len(b.Receipts), logs)
	}
	return nil
}
