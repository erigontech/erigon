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
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/db/snapshotsync/snapread"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/otto/extract"
	"github.com/erigontech/erigon/otto/fetch"
	"github.com/erigontech/erigon/otto/mapreduce"
	"github.com/erigontech/erigon/otto/sink/parquet"
	"github.com/erigontech/erigon/p2p"
	"github.com/erigontech/erigon/p2p/enode"
)

func main() {
	var (
		dataDir = flag.String("datadir", "", "directory the files are fetched into")
		chain   = flag.String("chain", "hoodi", "network of the peer")
		peer    = flag.String("peer", "", "enode of a peer to fetch from; optional in transition, where trackers and webseeds find seeders")
		from    = flag.Uint64("from", 0, "first block")
		to      = flag.Uint64("to", 0, "block after the last")
		timeout = flag.Duration("timeout", 30*time.Minute, "give up after")
		verb    = flag.String("verbosity", "info", "log level")
		mapBin  = flag.String("map", "", "map binary to run over the range")
		outDir  = flag.String("out", "", "directory for the map's partial")
		pqFile  = flag.String("parquet", "", "write the range's blocks, transactions and logs to this Parquet file")
		roots   = flag.String("trust-roots", "", "roots a publisher's grant must chain to, as --snapshot.trust-roots; required unless --trust=auto on a chain in transition")
		posture = flag.String("trust", "strict", "trust posture, as --snapshot.trust: auto or strict")
		public  = flag.String("public-trackers", "auto", "public trackers, as --torrent.trackers.public: auto, trust or off")
		seeds   = flag.String("webseeds", "", "comma-separated webseeds as --webseed takes them; empty is the chain's, none is no webseed")
		quorum  = flag.Int("quorum", 0, "quorum floor; 0 keeps the chain's")
		logDir  = flag.String("identity-logs", "", "directory holding the logs of did:scid trust roots")
		genesis = flag.String("genesis", "", "canonical genesis v0 (canonical.v0.toml) to pin into a fresh datadir")
	)
	flag.Parse()
	lvl, err := log.LvlFromString(*verb)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	log.Root().SetHandler(log.LvlFilterHandler(lvl, log.StreamHandler(os.Stderr, log.TerminalFormat())))
	trustPosture, err := snapcfg.ParseTrustPosture(*posture)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	trust := trustOptions{roots: *roots, quorum: *quorum, logDir: *logDir, genesis: *genesis,
		posture: trustPosture, publicTrackers: *public, webseeds: webseedList(*seeds)}
	if err = run(*dataDir, *chain, *peer, fetch.BlockRange{From: *from, To: *to}, *timeout, *mapBin, *outDir, *pqFile, trust); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

type trustOptions struct {
	roots          string
	quorum         int
	logDir         string
	genesis        string
	posture        snapcfg.TrustPosture
	publicTrackers string
	webseeds       []string
}

func webseedList(flagValue string) []string {
	switch flagValue {
	case "":
		return nil
	case "none":
		return []string{}
	}
	return strings.Split(flagValue, ",")
}

func run(dataDir, chain, peer string, blocks fetch.BlockRange, timeout time.Duration, mapBin, outDir, pqFile string, trust trustOptions) error {
	if dataDir == "" || blocks.To <= blocks.From {
		return fmt.Errorf("need --datadir and --from < --to")
	}
	spec, err := chainspec.ChainSpecByName(chain)
	if err != nil {
		return err
	}
	var static []*enode.Node
	if peer != "" {
		node, err := enode.Parse(enode.ValidSchemes, peer)
		if err != nil {
			return err
		}
		static = append(static, node)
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
			StaticNodes:     static,
		},
		TrustRoots:     trust.roots,
		QuorumFloor:    trust.quorum,
		IdentityLogDir: trust.logDir,
		Trust:          trust.posture,
		PublicTrackers: trust.publicTrackers,
		Webseeds:       trust.webseeds,
		Genesis:        trust.genesis,
		Logger:         log.Root(),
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
	fmt.Printf("served head %d, receipts %v, log index %v\n", r.Served().Head.Number.Uint64(), r.Served().Receipts, r.Served().LogIndex)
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
	if pqFile != "" {
		err = writeParquet(ctx, r, blocks, pqFile)
		if err != nil {
			return err
		}
		fmt.Println("parquet", pqFile)
	}
	if mapBin == "" {
		return nil
	}
	partial, err := extract.MapRange(ctx, r, mapreduce.Subprocess{Path: mapBin}, mapreduce.Range(blocks), outDir)
	if err != nil {
		return err
	}
	fmt.Println("partial", partial)
	return summarise(partial)
}

func writeParquet(ctx context.Context, r *snapread.Reader, blocks fetch.BlockRange, path string) (err error) {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	pr, pw := io.Pipe()
	go func() {
		pw.CloseWithError(extract.Stream(ctx, r, snapread.BlockNum(blocks.From), snapread.BlockNum(blocks.To), pw))
	}()
	err = parquet.Write(pr, f)
	return errors.Join(err, pr.Close())
}

// summarise prints the rows and summed gas_used of a partial per value of its bucket column.
func summarise(partial string) error {
	f, err := os.Open(partial)
	if err != nil {
		return err
	}
	defer f.Close()
	rd, err := ipc.NewReader(f)
	if err != nil {
		return err
	}
	defer rd.Release()
	bucketCol, gasCol := rd.Schema().FieldIndices("bucket"), rd.Schema().FieldIndices("gas_used")
	if len(bucketCol) != 1 || len(gasCol) != 1 {
		return nil
	}
	rows, gas := map[string]int{}, map[string]uint64{}
	for rd.Next() {
		rec := rd.RecordBatch()
		buckets, gases := rec.Column(bucketCol[0]).(*array.String), rec.Column(gasCol[0]).(*array.Uint64)
		for i := range int(rec.NumRows()) {
			rows[buckets.Value(i)]++
			gas[buckets.Value(i)] += gases.Value(i)
		}
	}
	for _, b := range slices.Sorted(maps.Keys(rows)) {
		fmt.Printf("%-18s txs=%-5d gas=%d\n", b, rows[b], gas[b])
	}
	return rd.Err()
}
