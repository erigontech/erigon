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

package snapfetch_test

import (
	"bytes"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	dl "github.com/erigontech/erigon/db/downloader"
	"github.com/erigontech/erigon/execution/chain/networkname"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/node/components/integration/snapshot/harness"
	"github.com/erigontech/erigon/node/components/snapfetch"
	"github.com/erigontech/erigon/node/components/storage/snapshot"
	"github.com/erigontech/erigon/node/direct"
	"github.com/erigontech/erigon/node/nodecfg"
	"github.com/erigontech/erigon/p2p"
	"github.com/erigontech/erigon/p2p/enode"
	"github.com/erigontech/erigon/p2p/enr"
)

func TestStartFetchesWhatAStaticPeerOffers(t *testing.T) {
	publisher, offered := publish(t, "v1.0-accounts.0-2048.kv")
	dirs := datadir.New(t.TempDir())
	node := start(t, dirs, publisher, nil)

	awaitReady(t, node)
	got := node.Inventory.LocalFiles(snapshot.DomainAccounts)
	require.Len(t, got, 1)
	require.Equal(t, offered[0].name, got[0].Name)
	require.Equal(t, offered[0].hash, got[0].TorrentHash)
	onDisk, err := os.ReadFile(filepath.Join(dirs.Snap, offered[0].name))
	require.NoError(t, err)
	require.Equal(t, offered[0].content, onDisk)
}

func TestStartFetchesOnlyWhatIsWanted(t *testing.T) {
	publisher, offered := publish(t, "v1.0-accounts.0-2048.kv", "v1.0-accounts.2048-4096.kv")
	dirs := datadir.New(t.TempDir())
	node := start(t, dirs, publisher, func(e *snapshot.FileEntry) bool { return e.FromStep >= 2048 })

	awaitReady(t, node)
	got := node.Inventory.LocalFiles(snapshot.DomainAccounts)
	require.Len(t, got, 1)
	require.Equal(t, offered[1].name, got[0].Name)
	require.NoFileExists(t, filepath.Join(dirs.Snap, offered[0].name))
}

func TestStartFetchesTheReceiptCacheAndLogIndexes(t *testing.T) {
	publisher := harness.NewP2PNode(t, quiet())
	files := []string{
		"domain/v3.1-rcache.0-1.kv", "domain/v3.1-rcache.0-1.kvi", "history/v3.1-rcache.0-1.v",
		"accessor/v3.1-rcache.0-1.vi", "idx/v3.1-rcache.0-1.ef", "accessor/v3.1-rcache.0-1.efi",
		"idx/v3.0-logaddrs.0-1.ef", "accessor/v3.0-logaddrs.0-1.efi",
		"idx/v3.0-logtopics.0-1.ef", "accessor/v3.0-logtopics.0-1.efi",
	}
	for _, rel := range files {
		seedAt(t, publisher, rel, bytes.Repeat([]byte(rel), 10_000))
	}
	advertise(publisher)
	dirs := datadir.New(t.TempDir())
	node := start(t, dirs, publisher, nil)

	awaitReady(t, node)
	for _, rel := range files {
		require.FileExists(t, filepath.Join(dirs.Snap, rel))
	}
}

// seedAt seeds a file at its production path under the snapshot directory, with the bare name
// the inventory holds.
func seedAt(t *testing.T, n *harness.P2PNode, rel string, content []byte) {
	t.Helper()
	path := filepath.Join(n.Dirs.Snap, rel)
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
	require.NoError(t, os.WriteFile(path, content, 0o644))
	require.NoError(t, n.DownloaderCore().AddNewSeedableFile(t.Context(), rel))
	spec, err := dl.NewAtomicTorrentFS(n.Dirs.Snap).LoadByName(rel + ".torrent")
	require.NoError(t, err)
	require.NoError(t, n.Inventory.AddFile(&snapshot.FileEntry{
		Name: filepath.Base(rel), Size: int64(len(content)), TorrentHash: [20]byte(spec.InfoHash), Local: true, Trust: snapshot.TrustVerified,
	}))
}

func TestStartKnowsTheFilesItAlreadyHolds(t *testing.T) {
	publisher, offered := publish(t, "v1.0-accounts.0-2048.kv")
	dirs := datadir.New(t.TempDir())
	first := start(t, dirs, publisher, nil)
	awaitReady(t, first)
	first.Close()
	publisher.Close()

	again := start(t, dirs, nil, nil)
	got := again.Inventory.LocalFiles(snapshot.DomainAccounts)
	require.Len(t, got, 1, "a held file is known before any peer offers it")
	require.Equal(t, offered[0].name, got[0].Name)
	require.Equal(t, offered[0].hash, got[0].TorrentHash)
}

func TestStartSpeaksTheNodesDefaultProtocols(t *testing.T) {
	node := start(t, datadir.New(t.TempDir()), nil, nil)
	versions := map[uint]bool{}
	for _, srv := range node.Sentry.Servers {
		for _, p := range srv.GetP2PServer().Protocols {
			if p.Name == "eth" {
				versions[p.Version] = true
			}
		}
	}
	require.ElementsMatch(t, nodecfg.DefaultConfig.P2P.ProtocolVersion, slices.Collect(maps.Keys(versions)))
}

type offeredFile struct {
	name    string
	content []byte
	hash    [20]byte
}

// publish seeds accounts files named FROM-TO in steps and advertises them on the publisher's ENR.
func publish(t *testing.T, names ...string) (*harness.P2PNode, []offeredFile) {
	t.Helper()
	publisher := harness.NewP2PNode(t, quiet())
	offered := make([]offeredFile, len(names))
	for i, name := range names {
		var from, to uint64
		_, err := fmt.Sscanf(name, "v1.0-accounts.%d-%d.kv", &from, &to)
		require.NoError(t, err)
		content := bytes.Repeat([]byte(name), 100_000)
		offered[i] = offeredFile{name: name, content: content, hash: publisher.SeedFile(name, content, snapshot.DomainAccounts, from, to)}
	}
	advertise(publisher)
	return publisher, offered
}

func advertise(publisher *harness.P2PNode) {
	_, btPort := publisher.LocalTorrentAddr()
	publisher.SetDevP2PENREntry(enr.Manifest{InfoHash: publisher.PublishV2Manifest(), DomainSteps: 2048, MergeDepth: 2048})
	publisher.SetDevP2PENREntry(enr.BT(btPort))
}

func start(t *testing.T, dirs datadir.Dirs, publisher *harness.P2PNode, wanted func(*snapshot.FileEntry) bool) *snapfetch.Node {
	t.Helper()
	spec, err := chainspec.ChainSpecByName(networkname.Test)
	require.NoError(t, err)
	node, err := snapfetch.Start(t.Context(), snapfetch.Config{
		Dirs:  dirs,
		Chain: spec,
		P2P: p2p.Config{
			MaxPeers:        4,
			MaxPendingPeers: 4,
			NoDiscovery:     true,
			ListenAddr:      "127.0.0.1:0",
			StaticNodes:     staticNodes(publisher),
			ProtocolVersion: protocols(publisher),
		},
		Wanted: wanted,
		Logger: quiet(),
	})
	require.NoError(t, err)
	t.Cleanup(node.Close)
	return node
}

// protocols is what the harness publisher speaks, or the default without one.
func protocols(publisher *harness.P2PNode) []uint {
	if publisher == nil {
		return nil
	}
	return []uint{direct.ETH68}
}

func staticNodes(publisher *harness.P2PNode) []*enode.Node {
	if publisher == nil {
		return nil
	}
	return []*enode.Node{publisher.DevP2PSelf()}
}

func awaitReady(t *testing.T, node *snapfetch.Node) {
	t.Helper()
	select {
	case <-node.InitialStateReady:
	case <-time.After(45 * time.Second):
		t.Fatal("the offered files were not fetched")
	}
}

func quiet() log.Logger {
	logger := log.New()
	logger.SetHandler(log.DiscardHandler())
	return logger
}
