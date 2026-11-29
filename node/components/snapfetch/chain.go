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

package snapfetch

import (
	"context"
	"os"
	"slices"

	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/kv/temporal"
	"github.com/erigontech/erigon/db/snapshotsync/blocksnapshots"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	dbstate "github.com/erigontech/erigon/db/state"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/state/genesiswrite"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/ethconfig"
)

// Chain is a chain that holds its genesis only, which is all a node fetching files announces to
// its peers.
type Chain struct {
	DB      kv.TemporalRwDB
	Genesis *types.Block
	Blocks  *freezeblocks.BlockReader

	closers []func()
}

// OpenChain opens the chain in memory and in a directory of its own under dirs.Tmp, so that it
// never reads or locks the files being fetched. Close removes it.
func OpenChain(ctx context.Context, dirs datadir.Dirs, spec chainspec.Spec, logger log.Logger) (_ *Chain, err error) {
	c := &Chain{}
	defer func() {
		if err != nil {
			c.Close()
		}
	}()
	err = os.MkdirAll(dirs.Tmp, 0o755)
	if err != nil {
		return nil, err
	}
	tmp, err := os.MkdirTemp(dirs.Tmp, "snapfetch-chain-")
	if err != nil {
		return nil, err
	}
	c.closers = append(c.closers, func() { _ = dir.RemoveAll(tmp) })
	own := datadir.New(tmp)
	_, err = dbstate.GetStateIndicesSalt(own, true, logger)
	if err != nil {
		return nil, err
	}

	snapshots := blocksnapshots.NewRoSnapshots(ethconfig.BlocksFreezing{ChainName: spec.Name}, own.Snap, logger)
	c.closers = append(c.closers, snapshots.Close)
	c.Blocks = freezeblocks.NewBlockReader(snapshots)
	if c.DB, err = openDB(ctx, own, snapshots, logger); err != nil {
		return nil, err
	}
	c.closers = append(c.closers, c.DB.Close)
	_, c.Genesis, err = genesiswrite.CommitGenesisBlock(c.DB, spec.Genesis, spec.Name, own, logger)
	if err != nil {
		return nil, err
	}
	return c, nil
}

func openDB(ctx context.Context, dirs datadir.Dirs, snapshots *blocksnapshots.RoSnapshots, logger log.Logger) (kv.TemporalRwDB, error) {
	raw, err := mdbx.New(dbcfg.ChainDB, logger).InMem(dirs.Tmp).Open(ctx)
	if err != nil {
		return nil, err
	}
	settings, err := dbstate.ResolveErigonDBSettings(dirs, logger, true)
	if err != nil {
		raw.Close()
		return nil, err
	}
	agg, err := dbstate.New(dirs).Logger(logger).WithErigonDBSettings(settings).Open(ctx)
	if err != nil {
		raw.Close()
		return nil, err
	}
	db, err := temporal.New(raw, agg, snapshots)
	if err != nil {
		agg.Close()
		raw.Close()
		return nil, err
	}
	return db, nil
}

func (c *Chain) Close() {
	for _, closeFn := range slices.Backward(c.closers) {
		closeFn()
	}
	c.closers = nil
}
