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

package fetch

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	dl "github.com/erigontech/erigon/db/downloader"
	"github.com/erigontech/erigon/db/snapshotsync/snapread"
	"github.com/erigontech/erigon/db/snapshotsync/snapread/snapreadtest"
	"github.com/erigontech/erigon/execution/chain/networkname"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/node/components/integration/snapshot/harness"
	"github.com/erigontech/erigon/node/components/storage/snapshot"
	"github.com/erigontech/erigon/node/direct"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/p2p"
	"github.com/erigontech/erigon/p2p/enode"
	"github.com/erigontech/erigon/p2p/enr"
)

func TestEnsureFetchesTheBlocksAndReceiptsOfARange(t *testing.T) {
	src := snapreadtest.EraImport(t, true)
	blocks, want := lastBlocks(t, src, 3)
	publisher := harness.NewP2PNode(t, quiet())
	publish(t, publisher, src.Snap, src.EraReceipts().Snap)

	dirs := datadir.New(t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	spec, err := chainspec.ChainSpecByName(networkname.Test)
	require.NoError(t, err)
	err = Ensure(ctx, Options{
		Dirs:  dirs,
		Chain: spec,
		P2P: p2p.Config{
			MaxPeers:        4,
			MaxPendingPeers: 4,
			NoDiscovery:     true,
			ListenAddr:      "127.0.0.1:0",
			StaticNodes:     []*enode.Node{publisher.DevP2PSelf()},
			ProtocolVersion: []uint{direct.ETH68},
		},
		Logger: quiet(),
	}, blocks)
	require.NoError(t, err)

	require.Equal(t, want, bundlesOf(t, dirs, blocks))
	require.NoFileExists(t, filepath.Join(dirs.Snap, "v1.1-000000-000008-headers-ep.seg"), "a block file outside the range")
	require.NoFileExists(t, filepath.Join(dirs.Snap, "domain", "v3.1-rcache.0-4.kv"), "a receipt file outside the range")
}

type bundleDigest struct {
	Hash     [32]byte
	Receipts []receiptDigest
}

type receiptDigest struct {
	TxHash            [32]byte
	CumulativeGasUsed uint64
	Logs              int
}

// lastBlocks returns the last n blocks src serves, with what they hold.
func lastBlocks(t *testing.T, src datadir.Dirs, n uint64) (BlockRange, []bundleDigest) {
	t.Helper()
	r, err := snapread.Open(t.Context(), snapread.Options{Dirs: src, DBReadConcurrency: 1}, quiet())
	require.NoError(t, err)
	head := r.Served.Head.Number.Uint64()
	r.Close()
	blocks := BlockRange{From: head + 1 - n, To: head + 1}
	return blocks, bundlesOf(t, src, blocks)
}

func bundlesOf(t *testing.T, dirs datadir.Dirs, blocks BlockRange) []bundleDigest {
	t.Helper()
	named := snapread.Options{Dirs: dirs, Snap: ethconfig.BlocksFreezing{ChainName: snapreadtest.ChainName}, DBReadConcurrency: 1}
	r, err := snapread.Open(t.Context(), named, quiet())
	require.NoError(t, err)
	defer r.Close()
	var out []bundleDigest
	for b, err := range r.Bundles(t.Context(), snapread.BlockNum(blocks.From), snapread.BlockNum(blocks.To)) {
		require.NoError(t, err)
		d := bundleDigest{Hash: b.Block.Hash()}
		for _, rc := range b.Receipts {
			d.Receipts = append(d.Receipts, receiptDigest{TxHash: rc.TxHash, CumulativeGasUsed: rc.CumulativeGasUsed, Logs: len(rc.Logs)})
		}
		out = append(out, d)
	}
	return out
}

// publish copies the snapshot files under each of snapDirs into the publisher's snapshot directory
// at the same relative path, seeds them, and advertises them on its ENR.
func publish(t *testing.T, publisher *harness.P2PNode, snapDirs ...string) {
	t.Helper()
	for _, from := range snapDirs {
		err := filepath.WalkDir(from, func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() || !published(d.Name()) {
				return err
			}
			rel, err := filepath.Rel(from, path)
			if err != nil {
				return err
			}
			seed(t, publisher, path, rel)
			return nil
		})
		require.NoError(t, err)
	}
	_, btPort := publisher.LocalTorrentAddr()
	publisher.SetDevP2PENREntry(enr.Manifest{InfoHash: publisher.PublishV2Manifest(), DomainSteps: 2048, MergeDepth: 2048})
	publisher.SetDevP2PENREntry(enr.BT(btPort))
}

func published(name string) bool {
	switch filepath.Ext(name) {
	case ".seg", ".idx", ".kv", ".kvi", ".v", ".vi", ".ef", ".efi", ".txt", ".toml":
		return true
	}
	return false
}

func seed(t *testing.T, publisher *harness.P2PNode, path, rel string) {
	t.Helper()
	content, err := os.ReadFile(path)
	require.NoError(t, err)
	dst := filepath.Join(publisher.Dirs.Snap, rel)
	require.NoError(t, os.MkdirAll(filepath.Dir(dst), 0o755))
	require.NoError(t, os.WriteFile(dst, content, 0o644))
	require.NoError(t, publisher.DownloaderCore().AddNewSeedableFile(t.Context(), rel))
	spec, err := dl.NewAtomicTorrentFS(publisher.Dirs.Snap).LoadByName(rel + ".torrent")
	require.NoError(t, err)
	e := &snapshot.FileEntry{Name: filepath.Base(rel), Size: int64(len(content)), TorrentHash: [20]byte(spec.InfoHash), Local: true, Trust: snapshot.TrustVerified}
	snapshot.PopulateFromName(e)
	require.NoError(t, publisher.Inventory.AddFile(e))
}

func quiet() log.Logger {
	logger := log.New()
	logger.SetHandler(log.DiscardHandler())
	return logger
}
