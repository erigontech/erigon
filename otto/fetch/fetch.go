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

// Package fetch downloads, from the peers of a network, the snapshot files that hold a block
// range's blocks and receipts.
package fetch

import (
	"context"
	"fmt"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/snapshotsync/snapread"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/node/components/snapfetch"
	"github.com/erigontech/erigon/node/components/storage/snapshot"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/p2p"
)

type Options struct {
	Dirs datadir.Dirs
	// Chain is the network the peers are on.
	Chain  chainspec.Spec
	P2P    p2p.Config
	Logger log.Logger
}

// Ensure leaves in opts.Dirs the files a snapread.Reader needs to serve blocks with their
// receipts: first the block segments, from which the blocks' txNums are learnt, then the
// receipt cache and log indexes covering those txNums.
func Ensure(ctx context.Context, opts Options, blocks BlockRange) error {
	err := fetch(ctx, opts, Want{Blocks: blocks})
	if err != nil {
		return fmt.Errorf("fetch block files: %w", err)
	}
	txNums, stepSize, err := txNumsOf(ctx, opts, blocks)
	if err != nil {
		return err
	}
	err = fetch(ctx, opts, Want{Blocks: blocks, TxNums: &txNums, StepSize: stepSize})
	if err != nil {
		return fmt.Errorf("fetch receipt files: %w", err)
	}
	return nil
}

func fetch(ctx context.Context, opts Options, want Want) error {
	node, err := snapfetch.Start(ctx, snapfetch.Config{
		Dirs:   opts.Dirs,
		Chain:  opts.Chain,
		P2P:    opts.P2P,
		Wanted: func(e *snapshot.FileEntry) bool { return want.Wanted(e.Name) },
		Logger: opts.Logger,
	})
	if err != nil {
		return err
	}
	defer node.Close()
	select {
	case <-node.InitialStateReady:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func txNumsOf(ctx context.Context, opts Options, blocks BlockRange) (TxNumRange, uint64, error) {
	logger := opts.Logger
	if logger == nil {
		logger = log.Root()
	}
	r, err := snapread.Open(ctx, snapread.Options{Dirs: opts.Dirs, Snap: ethconfig.BlocksFreezing{ChainName: opts.Chain.Name}, DBReadConcurrency: 1}, logger)
	if err != nil {
		return TxNumRange{}, 0, err
	}
	defer r.Close()
	txNums, err := r.TxNums(ctx, snapread.BlockNum(blocks.From), snapread.BlockNum(blocks.To))
	if err != nil {
		return TxNumRange{}, 0, err
	}
	return TxNumRange(txNums), r.DB.StepSize(), nil
}
