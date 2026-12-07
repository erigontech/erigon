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
	"context"
	"encoding/hex"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/anacrolix/torrent/tracker/shared"
	"github.com/anacrolix/torrent/tracker/udp"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	dl "github.com/erigontech/erigon/db/downloader"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/execution/chain/networkname"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/node/components/integration/snapshot/harness"
	"github.com/erigontech/erigon/node/components/snapfetch"
	"github.com/erigontech/erigon/node/components/snapshotauth"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
	"github.com/erigontech/erigon/node/components/storage/snapshot"
	"github.com/erigontech/erigon/node/components/tracker"
	"github.com/erigontech/erigon/node/direct"
	"github.com/erigontech/erigon/node/nodecfg"
	"github.com/erigontech/erigon/p2p"
	"github.com/erigontech/erigon/p2p/enode"
	"github.com/erigontech/erigon/p2p/enr"
)

func TestStartFetchesWhatAStaticPeerOffers(t *testing.T) {
	publisher, offered := publish(t, "v1.0-accounts.0-2048.kv")
	dirs := datadir.New(t.TempDir())
	node := start(t, dirs, publisher)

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
	node := start(t, dirs, publisher, func(c *snapfetch.Config) { c.Wanted = func(e *snapshot.FileEntry) bool { return e.FromStep >= 2048 } })

	awaitReady(t, node)
	got := node.Inventory.LocalFiles(snapshot.DomainAccounts)
	require.Len(t, got, 1)
	require.Equal(t, offered[1].name, got[0].Name)
	require.NoFileExists(t, filepath.Join(dirs.Snap, offered[0].name))
}

func TestStartFetchesTheReceiptCacheAndLogIndexes(t *testing.T) {
	publisher := harness.NewP2PNode(t, quiet())
	publisher.PublishUnderIdentity()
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
	node := start(t, dirs, publisher)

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
	first := start(t, dirs, publisher)
	awaitReady(t, first)
	first.Close()
	publisher.Close()

	again := start(t, dirs, nil)
	got := again.Inventory.LocalFiles(snapshot.DomainAccounts)
	require.Len(t, got, 1, "a held file is known before any peer offers it")
	require.Equal(t, offered[0].name, got[0].Name)
	require.Equal(t, offered[0].hash, got[0].TorrentHash)
}

func TestStartSpeaksTheNodesDefaultProtocols(t *testing.T) {
	node := start(t, datadir.New(t.TempDir()), nil)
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

func TestStartRequiresATrustRoot(t *testing.T) {
	_, err := snapfetch.Start(t.Context(), config(t, datadir.New(t.TempDir()), nil, func(c *snapfetch.Config) { c.TrustRoots = "" }))
	require.Error(t, err)
}

func TestStartRefusesAPublisherWithoutAnIdentity(t *testing.T) {
	publisher := harness.NewP2PNode(t, quiet())
	const name = "v1.0-accounts.0-2048.kv"
	hash := publisher.SeedFile(name, []byte("unattested"), snapshot.DomainAccounts, 0, 2048)
	publisher.PublishAndAdvertise()
	dirs := datadir.New(t.TempDir())
	pin(t, dirs, name, hash)
	node := start(t, dirs, publisher)

	requireRefused(t, node, "claims no identity")
}

func TestStartRefusesAPublisherRootedElsewhere(t *testing.T) {
	publisher, offered := publish(t, "v1.0-accounts.0-2048.kv")
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	other, _, err := snapshotauth.EnsureNodeIdentity(t.Context(), t.TempDir(), "", key, nil, log.New())
	require.NoError(t, err)
	logs := t.TempDir()
	raw, err := scid.MarshalLog(other.Log)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(logs, other.SCID+".json"), raw, 0o644))
	dirs := datadir.New(t.TempDir())
	pin(t, dirs, offered[0].name, offered[0].hash)
	node := start(t, dirs, publisher, func(c *snapfetch.Config) { c.TrustRoots, c.IdentityLogDir = other.DID, logs })

	requireRefused(t, node, "no configured trust root")
}

func TestStartFetchesOnlyThePinnedFilesBelowQuorum(t *testing.T) {
	publisher, offered := publish(t, "v1.0-accounts.0-2048.kv", "v1.0-accounts.2048-4096.kv")
	dirs := datadir.New(t.TempDir())
	pin(t, dirs, offered[0].name, offered[0].hash)
	node := start(t, dirs, publisher, func(c *snapfetch.Config) { c.QuorumFloor = 2 })

	awaitReady(t, node)
	got := node.Inventory.LocalFiles(snapshot.DomainAccounts)
	require.Len(t, got, 1, "one trusted publisher is below a quorum of two")
	require.Equal(t, offered[0].name, got[0].Name)
}

func TestStartInTransitionFetchesACanonicalFileNobodyOffers(t *testing.T) {
	snapcfg.EmbeddedTrustRoots[networkname.Test] = ""
	t.Cleanup(func() { delete(snapcfg.EmbeddedTrustRoots, networkname.Test) })
	seeder := harness.NewP2PNode(t, quiet())
	const name = "v1.0-accounts.0-2048.kv"
	hash := seeder.SeedFile(name, bytes.Repeat([]byte(name), 100_000), snapshot.DomainAccounts, 0, 2048)
	_, btPort := seeder.LocalTorrentAddr()
	seeder.SetDevP2PENREntry(enr.BT(btPort))
	dirs := datadir.New(t.TempDir())
	pin(t, dirs, name, hash)
	node := start(t, dirs, seeder, func(c *snapfetch.Config) { c.Trust = snapcfg.TrustPostureAuto })

	awaitReady(t, node)
	got := node.Inventory.LocalFiles(snapshot.DomainAccounts)
	require.Len(t, got, 1)
	require.Equal(t, name, got[0].Name)
}

func TestStartInTransitionFindsASeederThroughATracker(t *testing.T) {
	snapcfg.EmbeddedTrustRoots[networkname.Test] = ""
	t.Cleanup(func() { delete(snapcfg.EmbeddedTrustRoots, networkname.Test) })
	trk, err := tracker.Start(t.Context(), "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = trk.Close() })
	public := dl.Trackers
	dl.Trackers = [][]string{{trk.AnnounceURL()}}
	t.Cleanup(func() { dl.Trackers = public })

	seeder := harness.NewP2PNode(t, quiet())
	const name = "v1.0-accounts.0-2048.kv"
	hash := seeder.SeedFile(name, bytes.Repeat([]byte(name), 100_000), snapshot.DomainAccounts, 0, 2048)
	_, btPort := seeder.LocalTorrentAddr()
	announced := udp.AnnounceRequest{InfoHash: hash, Port: btPort, Event: shared.Started}
	require.NoError(t, trk.Registry().TrackAnnounce(t.Context(), announced, netip.AddrPortFrom(netip.AddrFrom4([4]byte{127, 0, 0, 1}), btPort)))
	dirs := datadir.New(t.TempDir())
	pin(t, dirs, name, hash)
	node := start(t, dirs, nil, func(c *snapfetch.Config) { c.Trust, c.PublicTrackers = snapcfg.TrustPostureAuto, "auto" })

	awaitReady(t, node)
	got := node.Inventory.LocalFiles(snapshot.DomainAccounts)
	require.Len(t, got, 1)
	require.Equal(t, name, got[0].Name)
}

func TestStartFetchesACanonicalFileFromAWebseed(t *testing.T) {
	snapcfg.EmbeddedTrustRoots[networkname.Test] = ""
	t.Cleanup(func() { delete(snapcfg.EmbeddedTrustRoots, networkname.Test) })
	seeder := harness.NewP2PNode(t, quiet())
	const name = "v1.0-accounts.0-2048.kv"
	hash := seeder.SeedFile(name, bytes.Repeat([]byte(name), 100_000), snapshot.DomainAccounts, 0, 2048)
	webseed := httptest.NewServer(http.FileServer(http.Dir(seeder.Dirs.Snap)))
	t.Cleanup(webseed.Close)
	dirs := datadir.New(t.TempDir())
	pin(t, dirs, name, hash)
	node := start(t, dirs, nil, func(c *snapfetch.Config) {
		c.Trust, c.Webseeds = snapcfg.TrustPostureAuto, []string{"v1:" + webseed.URL}
	})

	awaitReady(t, node)
	got := node.Inventory.LocalFiles(snapshot.DomainAccounts)
	require.Len(t, got, 1)
	require.Equal(t, name, got[0].Name)
}

// pin makes a file canonical from genesis, so that only the trust gate stands between it and a
// node fetching it.
func pin(t *testing.T, dirs datadir.Dirs, name string, hash [20]byte) {
	t.Helper()
	require.NoError(t, snapcfg.WritePinnedGenesis(dirs.Snap, snapcfg.PreverifiedItems{{Name: name, Hash: hex.EncodeToString(hash[:])}}))
}

// requireRefused checks that waiting on the node reports why its one peer was refused, well before
// the wait's own deadline, and that nothing was taken from the peer.
func requireRefused(t *testing.T, node *snapfetch.Node, reason string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	err := node.Wait(ctx)
	require.ErrorContains(t, err, reason)
	require.NotErrorIs(t, err, context.DeadlineExceeded)
	require.Empty(t, node.Inventory.LocalFiles(snapshot.DomainAccounts))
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
	publisher.PublishUnderIdentity()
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

func advertise(publisher *harness.P2PNode) { publisher.PublishAndAdvertise() }

// start runs a node trusting the development root with a quorum of one, over a ledger whose
// genesis pins nothing unless the test pinned it first.
func start(t *testing.T, dirs datadir.Dirs, publisher *harness.P2PNode, opts ...func(*snapfetch.Config)) *snapfetch.Node {
	t.Helper()
	node, err := snapfetch.Start(t.Context(), config(t, dirs, publisher, opts...))
	require.NoError(t, err)
	t.Cleanup(node.Close)
	return node
}

func config(t *testing.T, dirs datadir.Dirs, publisher *harness.P2PNode, opts ...func(*snapfetch.Config)) snapfetch.Config {
	t.Helper()
	spec, err := chainspec.ChainSpecByName(networkname.Test)
	require.NoError(t, err)
	if _, err = os.Stat(filepath.Join(dirs.Snap, snapcfg.GenesisFileName)); os.IsNotExist(err) {
		require.NoError(t, snapcfg.WritePinnedGenesis(dirs.Snap, nil))
	}
	cfg := snapfetch.Config{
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
		TrustRoots:     snapshotauth.DevRootSpec,
		QuorumFloor:    1,
		PublicTrackers: "off",
		Webseeds:       []string{},
		Logger:         quiet(),
	}
	for _, o := range opts {
		o(&cfg)
	}
	return cfg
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
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	require.NoError(t, node.Wait(ctx))
}

func quiet() log.Logger {
	logger := log.New()
	logger.SetHandler(log.DiscardHandler())
	return logger
}
