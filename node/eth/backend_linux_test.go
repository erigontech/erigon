// Copyright 2027 The Erigon Authors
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

package eth

import (
	"net"
	"os"
	"path/filepath"
	"testing"

	"github.com/c2h5oh/datasize"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/semaphore"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/snaptype2"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/node"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/node/nodecfg"
)

// dirsWithSegment returns a datadir with one block segment, whose path is segment, and a finished snapshot download.
func dirsWithSegment(t *testing.T, logger log.Logger) (dirs datadir.Dirs, segment string) {
	realDir, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	dirs = datadir.New(realDir)
	segment = filepath.Join(dirs.Snap, snaptype.SegmentFileName(version.V1_1, 0, 1000, snaptype2.Headers.Enum()))
	c, err := seg.NewCompressor(t.Context(), "test", segment, dirs.Tmp, seg.DefaultCfg, log.LvlDebug, logger)
	require.NoError(t, err)
	defer c.Close()
	require.NoError(t, c.AddWord([]byte{1}))
	require.NoError(t, c.Compress())

	db := mdbx.New(dbcfg.ChainDB, logger).Path(dirs.Chaindata).MapSize(datasize.GB).MustOpen()
	defer db.Close()
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error { return stages.SaveStageProgress(tx, stages.Snapshots, 1) }))
	return dirs, segment
}

func requireUnmapped(t *testing.T, segment string) {
	maps, err := os.ReadFile("/proc/self/maps")
	require.NoError(t, err)
	require.NotContains(t, string(maps), segment)
}

func TestSetUpBlockReaderErrorUnmapsBlockSnapshots(t *testing.T) {
	logger := log.New()
	dirs, segment := dirsWithSegment(t, logger)
	require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, "erigondb.toml"), []byte("="), 0o644))
	db := mdbx.New(dbcfg.ChainDB, logger).Path(dirs.Chaindata).MapSize(datasize.GB).MustOpen()
	defer db.Close()
	cfg := ethconfig.Defaults
	cfg.Snapshot.NoDownloader = true
	_, _, _, _, err := SetUpBlockReader(t.Context(), db, dirs, &cfg, chain.AllProtocolChanges, logger, semaphore.NewWeighted(1))
	require.ErrorContains(t, err, "toml")
	requireUnmapped(t, segment)
}

func TestNewErrorUnmapsBlockSnapshots(t *testing.T) {
	busy, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer busy.Close()
	logger := log.New()
	dirs, segment := dirsWithSegment(t, logger)

	stack, err := node.New(t.Context(), &nodecfg.Config{
		Dirs: dirs, MdbxDBSizeLimit: datasize.GB, DisableSentry: true, PrivateApiAddr: busy.Addr().String(),
	}, logger)
	require.NoError(t, err)
	defer stack.Close()
	cfg := ethconfig.Defaults
	cfg.Dirs = dirs
	cfg.Snapshot.NoDownloader = true
	cfg.WarmupKzgCtxOnInit = false
	cfg.StateCacheBudget = datasize.MB
	cfg.TxPool.DBDir = dirs.TxPool
	cfg.TxPool.MdbxDBSizeLimit = datasize.GB
	_, err = New(t.Context(), stack, &cfg, nil, logger, nil)
	require.ErrorContains(t, err, "private api")
	requireUnmapped(t, segment)
}
