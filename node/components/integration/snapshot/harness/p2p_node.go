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

package harness

import (
	"context"
	"crypto/ecdsa"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"

	g "github.com/anacrolix/generics"
	anatorrent "github.com/anacrolix/torrent"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	dl "github.com/erigontech/erigon/db/downloader"
	"github.com/erigontech/erigon/db/downloader/downloadercfg"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/rawdb/blockio"
	"github.com/erigontech/erigon/db/snapshotsync/blocksnapshots"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/execution/chain/networkname"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	execp2p "github.com/erigontech/erigon/execution/p2p"
	"github.com/erigontech/erigon/execution/state/genesiswrite"
	"github.com/erigontech/erigon/node/app/event"
	"github.com/erigontech/erigon/node/app/workerpool"
	"github.com/erigontech/erigon/node/components/downloader"
	"github.com/erigontech/erigon/node/components/manifest_exchange"
	sentrycomp "github.com/erigontech/erigon/node/components/sentry"
	"github.com/erigontech/erigon/node/components/snapshotauth"
	storagecomp "github.com/erigontech/erigon/node/components/storage"
	"github.com/erigontech/erigon/node/components/storage/flow"
	"github.com/erigontech/erigon/node/components/storage/snapshot"
	"github.com/erigontech/erigon/node/components/storage/validation"
	"github.com/erigontech/erigon/node/components/swarmauth"
	"github.com/erigontech/erigon/node/direct"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/p2p"
	"github.com/erigontech/erigon/p2p/enode"
	"github.com/erigontech/erigon/p2p/enr"
)

// harnessENRFP is the deterministic 16-hex ENR fingerprint stamped on
// every harness node's RollingV2Publisher. Production resolves this from
// the node's discv5 ID; the harness skips discv5, so a fixed value keeps
// chain.v2.<fp>.<seq>.toml filenames stable and discoverable across the
// manual + auto publish paths.
const harnessENRFP = "a1b2c3d4e5f60718"

// P2PNode wires a real anacrolix/torrent client through the production
// downloader.Provider, manifest_exchange, flow.Orchestrator, plus a real
// sentry.Provider running the eth/68 protocol on a live DevP2P listener.
//
// This exercises the entire production lifecycle: real RLPx handshake,
// real eth status exchange, real peer-event auto-wire into
// flow.PeerManifestReceived, real chain.toml.v2 fetch via BitTorrent,
// real piece-hashed transfer. The only thing test-side is the static-peer
// plumbing — we skip discv5 so peer wiring is deterministic.
type P2PNode struct {
	T          *testing.T
	Bus        *CapturedBus
	Storage    *MockStorage // nil when the node was built with real storage
	Inventory  *snapshot.Inventory
	Downloader *downloader.Provider
	Sentry     *sentrycomp.Provider
	Mx         *manifest_exchange.Provider
	Orch       *flow.Orchestrator
	Dirs       datadir.Dirs

	// InitialStateReady is non-nil for real-storage nodes (built via
	// NewP2PNodeWithRealStorage or NewP2PNodeWithStorageProvider). It
	// closes when the orchestrator's minimal-state-domain set is
	// downloaded + recorded — the signal production wiring feeds into
	// OtterSync's wait gate.
	InitialStateReady <-chan struct{}

	dCore        *dl.Downloader
	cfg          *downloadercfg.Cfg
	pool         *testPool
	workers      *workerpool.WorkerPool
	unregPeer    execp2p.UnregisterFunc
	v2Publisher  *dl.RollingV2Publisher // lazy — constructed on first PublishV2Manifest
	perNodeENRFP string                 // set by UsePerNodeENRFingerprint; empty ⇒ use shared harnessENRFP default
	ctx          context.Context
	cancel       context.CancelFunc

	// storageProvider is non-nil only for storageModeProvider nodes: the
	// real storage.Provider that owns the bus, orchestrator, lifecycle
	// driver and initial-validation watcher.
	storageProvider *storagecomp.Provider

	logger    log.Logger
	privKey   *ecdsa.PrivateKey
	identity  *snapshotauth.NodeIdentity
	mode      storageMode
	swarmAuth bool
	swarmSock *swarmauth.Socket
	publicTCP *swarmauth.PublicTCP
	closeOnce sync.Once
}

// storageMode selects which storage backend a P2PNode's orchestrator
// runs against.
type storageMode int

const (
	// storageModeMock — the harness MockStorage stand-in.
	storageModeMock storageMode = iota
	// storageModeInventory — flow.InventoryStorage: real RecordFile +
	// Stage-1 validation with files resolved on disk, but the
	// orchestrator is still constructed by the harness.
	storageModeInventory
	// storageModeProvider — the real storage.Provider owns the bus,
	// orchestrator, lifecycle driver and initial-validation watcher.
	storageModeProvider
)

// LocalTorrentAddr returns the BT endpoint the underlying torrent client
// is listening on, usable for AddStaticPeer on a peer node or for
// populating the enr.BT entry on this node's ENR.
func (n *P2PNode) LocalTorrentAddr() (net.IP, uint16) {
	port := uint16(n.dCore.TorrentClient().LocalPort())
	return net.IPv4(127, 0, 0, 1), port
}

// DownloaderCore returns the underlying anacrolix-wrapping Downloader for
// tests that need to inspect or drive torrent-level state directly.
func (n *P2PNode) DownloaderCore() *dl.Downloader {
	return n.dCore
}

// AddSeederPeer registers another P2PNode as a BitTorrent peer so new
// torrents this node creates can fetch from it. BitTorrent peering is
// separate from DevP2P peering — production derives BT peers from the
// DevP2P ENR, but in tests we plumb them directly.
func (n *P2PNode) AddSeederPeer(other *P2PNode) {
	ip, port := other.LocalTorrentAddr()
	n.dCore.AddStaticPeer(anatorrent.PeerInfo{
		Addr:    &net.TCPAddr{IP: ip, Port: int(port)},
		Trusted: true,
	})
}

// DevP2PSelf returns the local enode.Node from the first sentry server.
// Use this to hand out our address to peers via AddDevP2PPeer.
func (n *P2PNode) DevP2PSelf() *enode.Node {
	for _, srv := range n.Sentry.Servers {
		if p2pServer := srv.GetP2PServer(); p2pServer != nil {
			return p2pServer.Self()
		}
	}
	return nil
}

// AddDevP2PPeer instructs this node's sentry servers to dial and
// maintain a connection to the given peer. The server adds it as a
// static peer — no discovery involved.
func (n *P2PNode) AddDevP2PPeer(node *enode.Node) {
	for _, srv := range n.Sentry.Servers {
		if p2pServer := srv.GetP2PServer(); p2pServer != nil {
			p2pServer.AddPeer(node)
		}
	}
}

// PreRegisterDevP2PPeer records the given peer in every sentry
// server's static-peer table without scheduling a dial. Bidirectional
// mesh setups must call this on every pair BEFORE any AddDevP2PPeer:
// otherwise a dial completing early on one side races the registration
// on the other side, and setupConn's inbound branch has to fall back
// to a stub enode — stripping ENR entries (manifest, bt) that
// downstream subscribers depend on.
func (n *P2PNode) PreRegisterDevP2PPeer(node *enode.Node) {
	for _, srv := range n.Sentry.Servers {
		if p2pServer := srv.GetP2PServer(); p2pServer != nil {
			p2pServer.RegisterStaticPeer(node)
		}
	}
}

// RemoveDevP2PPeer removes the given peer from this node's static set
// and disconnects any active connection to it. The peer may be
// re-added later via AddDevP2PPeer — soak / churn scenarios use this
// pair to exercise connect/disconnect lifecycle events without
// destroying and rebuilding whole nodes.
func (n *P2PNode) RemoveDevP2PPeer(node *enode.Node) {
	for _, srv := range n.Sentry.Servers {
		if p2pServer := srv.GetP2PServer(); p2pServer != nil {
			p2pServer.RemovePeer(node)
		}
	}
}

// SetDevP2PENREntry installs a custom entry on every sentry server's
// LocalNode. Takes effect immediately — the node re-signs its ENR on
// each mutation and peers see the new version on next handshake.
func (n *P2PNode) SetDevP2PENREntry(entry enr.Entry) {
	for _, srv := range n.Sentry.Servers {
		if p2pServer := srv.GetP2PServer(); p2pServer != nil {
			p2pServer.LocalNode().Set(entry)
		}
	}
}

// EnableAutoPublishV2 wires the downloader's auto-republish loop: every
// time the orchestrator promotes a file to TrustVerified (download
// complete), the rolling V2 publisher writes the next chain.v2.<seq>.toml
// generation, the new info-hash is written into the local ENR, and the
// new torrent is registered as seedable. Debounced — a burst of
// completions coalesces to one publish.
//
// Reuses the harness's own rolling publisher when one already exists
// (typically from a startup PublishV2Manifest call) so the rolling
// history is consistent across the manual + auto paths.
//
// Required for staggered-entry scenarios so a late joiner sees the
// CURRENT inventory of peers it dials, not the inventory those peers
// had at startup.
func (n *P2PNode) EnableAutoPublishV2(debounce time.Duration) {
	n.T.Helper()
	require.NoError(n.T, n.Downloader.BindAutoPublish(n.ctx, downloader.AutoPublishOpts{
		Bus:       n.Bus,
		Inventory: n.Inventory,
		Debounce:  debounce,
		Publisher: n.v2Publisher,
		ENRUpdater: func(ct enr.Manifest) {
			n.SetDevP2PENREntry(ct)
		},
	}))
}

// EnableGatedAutoPublishV2 binds the auto-publisher with the first-
// publish gate ON: the first chain.v2 generation is held back until
// BOTH flow.InitialDownloadsComplete and flow.InitialValidationComplete
// have fired on the bus. Exercises the publisher startup pre-flight gate
// (docs/plans/20260522-publisher-startup-preflight.md). The publisher is
// constructed up front so V2Publisher().History() observes the gated
// publish.
func (n *P2PNode) EnableGatedAutoPublishV2(debounce time.Duration) {
	n.T.Helper()
	require.NoError(n.T, n.Downloader.BindAutoPublish(n.ctx, downloader.AutoPublishOpts{
		Bus:              n.Bus,
		Inventory:        n.Inventory,
		Debounce:         debounce,
		Publisher:        n.ensureV2Publisher(),
		GateFirstPublish: true,
		ENRUpdater: func(ct enr.Manifest) {
			n.SetDevP2PENREntry(ct)
		},
	}))
}

// Close tears down every subcomponent. Cancels the context up front so
// sentry / downloader background goroutines can exit, then waits for
// them via their respective Close methods. Idempotent — Restart calls
// it explicitly and t.Cleanup calls it again at test end.
func (n *P2PNode) Close() {
	n.closeOnce.Do(func() {
		if n.unregPeer != nil {
			n.unregPeer()
		}
		if n.cancel != nil {
			n.cancel()
		}
		_ = n.Mx.UnbindBus()
		_ = n.Downloader.UnbindAutoPublish()
		if n.storageProvider != nil {
			n.storageProvider.Close()
		} else {
			_ = n.Orch.Close()
		}
		n.Downloader.Close()
		_ = n.Sentry.Close()
		if n.cfg != nil {
			_ = n.cfg.CloseTorrentLogFile()
		}
		n.Bus.WaitAsync()
		if n.pool != nil {
			n.pool.wg.Wait()
		}
		if n.workers != nil {
			n.workers.StopWait()
		}
	})
}

// Restart simulates a process restart: it tears the node down and
// rebuilds a fresh one over the SAME data directory. The snap dir — its
// snapshot files, chain.v2.<fp>.<genID>.toml generations and .torrent
// sidecars — survives, so the rebuilt node exercises the on-disk
// discovery paths (RollingV2Publisher generation recovery, torrent
// re-registration).
//
// In-memory state does NOT survive: the rebuilt node has a fresh empty
// inventory and a fresh torrent client. A caller that needs the
// inventory repopulated must re-seed the on-disk files (e.g. via
// SeedExistingFile), exactly as production's startup disk scan does.
//
// Returns the new node; the old handle is closed and must not be used
// again.
func (n *P2PNode) Restart() *P2PNode {
	n.T.Helper()
	n.Close()
	return newP2PNodeAtWithSwarm(n.T, n.Dirs.DataDir, n.logger, n.mode, nil, n.swarmAuth)
}

// SeedFile writes real content to the node's snap directory, registers it
// with the torrent client as a seedable file, and adds a matching entry
// to the node's inventory at TrustVerified / Local=true. Returns the
// infohash the torrent client computed.
//
// fileName may include a leading subdirectory (e.g. "domain/v1.1-..."
// or "caplin/v1.1-...") — the parent dir is created on demand.
func (n *P2PNode) SeedFile(fileName string, content []byte, domain snapshot.Domain, fromStep, toStep uint64) [20]byte {
	n.T.Helper()
	path := filepath.Join(n.Dirs.Snap, fileName)
	require.NoError(n.T, os.MkdirAll(filepath.Dir(path), 0o755))
	require.NoError(n.T, os.WriteFile(path, content, 0o644))
	return n.registerSeedable(fileName, int64(len(content)), &snapshot.FileEntry{
		Domain:   domain,
		FromStep: fromStep,
		ToStep:   toStep,
		Name:     fileName,
	})
}

// SeedExistingFile registers a file that's already on disk under the
// node's Dirs.Snap (e.g. hardlinked or copied in by the test) as
// seedable, and adds it to the inventory with the supplied entry
// fields. Returns the infohash the torrent client computes.
//
// Handles primary kinds (kv, history, idx, block .seg, caplin .seg)
// plus meta and salt files. The caller fills in Domain / FromStep /
// ToStep / Kind appropriately on entryTemplate; Name / Size / Local /
// Trust / TorrentHash are filled in by this method.
func (n *P2PNode) SeedExistingFile(fileName string, entryTemplate *snapshot.FileEntry) [20]byte {
	n.T.Helper()
	path := filepath.Join(n.Dirs.Snap, fileName)
	info, err := os.Stat(path)
	require.NoError(n.T, err, "SeedExistingFile: %s missing on disk", path)
	tpl := *entryTemplate
	tpl.Name = fileName
	return n.registerSeedable(fileName, info.Size(), &tpl)
}

// registerSeedable is the shared tail of SeedFile / SeedExistingFile.
// Tells the downloader to compute the torrent for fileName, captures
// the infohash, and adds the finalised inventory entry.
func (n *P2PNode) registerSeedable(fileName string, size int64, entryTemplate *snapshot.FileEntry) [20]byte {
	n.T.Helper()
	require.NoError(n.T, n.dCore.AddNewSeedableFile(n.ctx, fileName))

	// The downloader's own, so the metainfo this node renders carries the
	// tracker list its config asked for and not the built-in public one.
	torrentFS := n.dCore.TorrentFS()
	spec, err := torrentFS.LoadByName(fileName + ".torrent")
	require.NoError(n.T, err)

	entry := *entryTemplate
	entry.Size = size
	entry.TorrentHash = [20]byte(spec.InfoHash)
	entry.Local = true
	entry.Trust = snapshot.TrustVerified
	_ = n.Inventory.AddFile(&entry)
	return [20]byte(spec.InfoHash)
}

// ensureV2Publisher lazily constructs the rolling V2 publisher — its
// directory scan rediscovers any on-disk generations — and returns it.
func (n *P2PNode) ensureV2Publisher() *dl.RollingV2Publisher {
	n.T.Helper()
	if n.v2Publisher == nil {
		pub, err := dl.NewRollingV2Publisher(n.Dirs.Snap, n.dCore.TorrentFS(), n.dCore)
		require.NoError(n.T, err)
		fp := harnessENRFP
		if n.perNodeENRFP != "" {
			fp = n.perNodeENRFP
		}
		pub.SetENRFingerprint(fp)
		n.v2Publisher = pub
	}
	return n.v2Publisher
}

// UsePerNodeENRFingerprint switches this node from the shared
// harnessENRFP default to a per-node fingerprint derived from its
// own live sentry LocalNode enode ID (mirroring production, where
// backend.go feeds Downloader.SetSelfENRFingerprint from
// p2p.LocalNode().Node().ID()). Call it BEFORE PublishV2Manifest to
// exercise the multi-node "each per-node V2 sidecar has its own
// infohash" invariant real deployments hit. Restart tests + tests
// that assert stable infohashes across nodes leave this OFF and
// keep the shared default.
func (n *P2PNode) UsePerNodeENRFingerprint() {
	n.T.Helper()
	if n.Sentry == nil {
		n.T.Fatal("UsePerNodeENRFingerprint: sentry not initialised (mockSentry mode?)")
	}
	for _, srv := range n.Sentry.Servers {
		if p2pServer := srv.GetP2PServer(); p2pServer != nil {
			if ln := p2pServer.LocalNode(); ln != nil {
				n.perNodeENRFP = dl.ENRFingerprint([32]byte(ln.Node().ID()))
				n.dCore.SetSelfENRFingerprint(n.perNodeENRFP)
				return
			}
		}
	}
	n.T.Fatal("UsePerNodeENRFingerprint: no p2p server available")
}

// SetPublisherDelegationSource wires a delegation source onto the rolling
// V2 publisher so every PublishV2Manifest also writes the Authority UCAN
// sidecar (chain.ucan.authority.<fp>.<rev>.bin) and stamps the manifest's
// AuthorityUCANHash. Call it before the first PublishV2Manifest — and
// again after Restart, mirroring production reloading the delegation at
// startup.
func (n *P2PNode) SetPublisherDelegationSource(src dl.DelegationSource) {
	n.T.Helper()
	n.ensureV2Publisher().SetDelegationSource(src)
}

// PublishV2Manifest writes the next chain.v2.<seq>.toml generation
// from the node's inventory via a long-lived RollingV2Publisher, builds
// + seeds its .torrent, and returns the new V2 infohash suitable for
// the peer's ENR manifest entry. Subsequent calls advance seq. Older
// generations stay seedable as long as their name-sets remain a subset
// of the current inventory (validity rule, see RollingV2Publisher).
//
// The publisher is constructed lazily on first call so tests that
// never publish don't pay for it.
func (n *P2PNode) PublishV2Manifest() [20]byte {
	n.T.Helper()
	hash, err := n.ensureV2Publisher().Publish(n.ctx, n.Inventory, 0, nil)
	require.NoError(n.T, err)
	return [20]byte(hash)
}

// V2Publisher exposes the lazily-constructed rolling V2 publisher so
// callers (e.g. EnableAutoPublishV2) can subscribe to its republish
// loop instead of constructing a parallel publisher that wouldn't
// share the rolling history.
func (n *P2PNode) V2Publisher() *dl.RollingV2Publisher { return n.v2Publisher }

// StorageProvider returns the real storage.Provider — non-nil only for
// nodes built with NewP2PNodeWithStorageProvider. Scenarios use it to
// drive Provider entry points (e.g. RunStagedAdoption) directly.
func (n *P2PNode) StorageProvider() *storagecomp.Provider { return n.storageProvider }

// ResumePublisherSeeding constructs the rolling V2 publisher if it does
// not yet exist — its directory scan rediscovers on-disk generations —
// and re-registers every retained generation's torrents with the
// downloader. This mirrors the post-restart re-seed step production
// runs at BindAutoPublish time; a restart test calls it before
// PublishV2Manifest so old generations stay fetchable.
func (n *P2PNode) ResumePublisherSeeding() {
	n.T.Helper()
	require.NoError(n.T, n.ensureV2Publisher().ResumeSeeding(n.ctx))
}

// NewP2PNode constructs a fully wired P2P node for real-stack integration
// tests. Uses an ephemeral BT port on loopback with DHT and trackers
// disabled, and a real sentry.Provider running eth/68 on an ephemeral
// DevP2P listener.
func NewP2PNode(t *testing.T, logger log.Logger) *P2PNode {
	t.Helper()
	return NewP2PNodeAt(t, t.TempDir(), logger)
}

// NewP2PNodeWithRealStorage builds a P2PNode whose orchestrator runs
// against the production flow.InventoryStorage (real RecordFile +
// validation chain, files resolved on disk) instead of MockStorage.
// Use this for the consumer side of publisher→consumer e2e tests so the
// download → RecordFile → InitialStateReady path exercises the same code
// production does. The node's InitialStateReady channel is wired.
func NewP2PNodeWithRealStorage(t *testing.T, logger log.Logger) *P2PNode {
	t.Helper()
	return newP2PNodeAt(t, t.TempDir(), logger, storageModeInventory)
}

// NewP2PNodeWithStorageProvider builds a P2PNode whose bus, orchestrator,
// lifecycle driver and initial-validation watcher are all owned by a real
// storage.Provider — the same component production runs. Use this for
// publisher-side scenarios that must exercise the Provider's own event
// flow end-to-end (e.g. the first-publish gate). The Provider's E3 index
// builds run against a mock aggregator, so synthetic fixtures don't have
// to be real state files; meta/salt fixtures take the no-index
// OnMetaReady path and reach Advertisable on their infohash check alone.
func NewP2PNodeWithStorageProvider(t *testing.T, logger log.Logger) *P2PNode {
	t.Helper()
	return newP2PNodeAt(t, t.TempDir(), logger, storageModeProvider)
}

// NewP2PNodeAt is NewP2PNode with an explicit base directory. Use when
// the test needs the node's data to live on a specific filesystem —
// e.g. so hardlinks from a fixture directory on the same filesystem
// work for cheap content sharing across peers. Cleans up at test end
// the same way TempDir does.
func NewP2PNodeAt(t *testing.T, baseDir string, logger log.Logger) *P2PNode {
	return newP2PNodeAt(t, baseDir, logger, storageModeMock)
}

// NewP2PNodeWithTrust builds a node whose manifest gate verifies every peer
// against the given roots, the way a production node does. SetTrust has to
// precede BindBus, so it cannot be done to a node that already exists.
//
// Scenarios that do not ask for trust keep an inert gate, which is what they
// have always had.
func NewP2PNodeWithTrust(t *testing.T, logger log.Logger, trust *manifest_exchange.TrustConfig) *P2PNode {
	t.Helper()
	return newP2PNodeAtWithTrust(t, t.TempDir(), logger, storageModeMock, trust)
}

// NewP2PNodeWithRealStorageAndTrust is the consumer side of a trust-gated
// publisher-to-consumer scenario: production storage behind a real gate.
func NewP2PNodeWithRealStorageAndTrust(t *testing.T, logger log.Logger, trust *manifest_exchange.TrustConfig) *P2PNode {
	t.Helper()
	return newP2PNodeAtWithTrust(t, t.TempDir(), logger, storageModeInventory, trust)
}

// NewP2PNodeWithSwarmAuth is a node on a closed swarm: its torrent client has
// no sockets of its own, and peers reach it only with a /swarm/join grant
// under the development root.
func NewP2PNodeWithSwarmAuth(t *testing.T, logger log.Logger) *P2PNode {
	t.Helper()
	return newP2PNodeAtWithSwarm(t, t.TempDir(), logger, storageModeInventory, nil, true)
}

func newP2PNodeAt(t *testing.T, baseDir string, logger log.Logger, mode storageMode) *P2PNode {
	return newP2PNodeAtWithTrust(t, baseDir, logger, mode, nil)
}

func newP2PNodeAtWithTrust(t *testing.T, baseDir string, logger log.Logger, mode storageMode, trust *manifest_exchange.TrustConfig) *P2PNode {
	return newP2PNodeAtWithSwarm(t, baseDir, logger, mode, trust, false)
}

// newP2PNodeAtWithSwarm builds a node whose torrent client reaches peers only
// over an authenticated socket when swarmAuth is set.
func newP2PNodeAtWithSwarm(t *testing.T, baseDir string, logger log.Logger, mode storageMode, trust *manifest_exchange.TrustConfig, swarmAuth bool) *P2PNode {
	t.Helper()
	if logger == nil {
		logger = log.New()
		logger.SetHandler(log.DiscardHandler())
	}

	dirs := datadir.New(baseDir)
	ctx, cancel := context.WithCancel(context.Background())

	// --- Downloader (anacrolix/torrent) -----------------------------------
	cfg, err := downloadercfg.New(
		ctx, dirs, "", log.LvlInfo,
		0,   // ListenPort — 0 = OS-assigned
		20,  // EstablishedConnsPerTorrent
		nil, // webseeds
		"testnet",
		false, // verify torrent data
		downloadercfg.NewCfgOpts{SwarmAuth: g.Some(swarmAuth)},
	)
	require.NoError(t, err)
	cfg.ClientConfig.NoDHT = true
	cfg.ClientConfig.DisableTrackers = true
	cfg.ClientConfig.Seed = true
	cfg.ClientConfig.ListenPort = 0
	cfg.ClientConfig.MaxUnverifiedBytes = 16 << 20
	if runtime.GOOS == "windows" {
		cfg.ClientConfig.DisableUTP = true
	}

	d, err := dl.New(ctx, cfg, logger)
	require.NoError(t, err)
	bts, err := dl.NewGrpcServer(d)
	require.NoError(t, err)
	client := dl.NewRpcClient(dl.DirectGrpcServerClient(bts), dirs.Snap)

	dlProvider := &downloader.Provider{Downloader: d, Client: client}
	dlProvider.Configure(cfg, ethconfig.BlocksFreezing{}, dirs, logger, nil)

	// --- Chain stack ------------------------------------------------------
	chainDB := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	spec, err := chainspec.ChainSpecByName(networkname.Test)
	require.NoError(t, err)

	_, genesisBlock, err := genesiswrite.CommitGenesisBlock(chainDB, spec.Genesis(), spec.Name, dirs, logger)
	require.NoError(t, err)

	// Empty snapshots registry — genesis-only state, no frozen files.
	allSnapshots := blocksnapshots.NewRoSnapshots(ethconfig.BlocksFreezing{}, dirs.Snap, logger)
	blockReader := freezeblocks.NewBlockReader(allSnapshots)

	// --- Event bus and storage / orchestrator -----------------------------
	var (
		mockStorage       *MockStorage
		inv               *snapshot.Inventory
		orch              *flow.Orchestrator
		bus               *CapturedBus
		initialStateReady <-chan struct{}
		storageProvider   *storagecomp.Provider
		workers           *workerpool.WorkerPool
		pool              *testPool
	)
	if mode == storageModeProvider {
		// The real Provider creates the bus + orchestrator + lifecycle
		// driver + initial-validation watcher inside Initialize.
		inv = snapshot.NewInventory()
		// Production sets this once P2P is up; the harness skips discv5,
		// so stamp the fixed fingerprint here — without it the
		// downloader's PublishLocalChainTomlV2 (invoked e.g. by the
		// adoption cutover) fails "ENR fingerprint not set".
		d.SetSelfENRFingerprint(harnessENRFP)
		storageProvider = &storagecomp.Provider{}
		ethCfg := &ethconfig.Config{Dirs: dirs}
		ethCfg.Snapshot.LifecycleDrivenByStorage = true
		require.NoError(t, storageProvider.Initialize(storagecomp.Deps{
			Ctx:              ctx,
			ChainDB:          chainDB,
			BlockReader:      blockReader,
			BlockWriter:      blockio.NewBlockWriter(),
			AllSnapshots:     allSnapshots,
			ChainConfig:      spec.Config,
			Genesis:          genesisBlock,
			Config:           ethCfg,
			DBEventNotifier:  noopDBEventNotifier{},
			DownloaderClient: client,
			Inventory:        inv,
			Aggregator:       mockAggregator{},
			Logger:           logger,
		}))
		bus = NewCapturedBus(storageProvider.Bus())
		orch = storageProvider.Orchestrator
		initialStateReady = storageProvider.InitialStateReady
	} else {
		workers = workerpool.New(perNodePoolSize)
		pool = &testPool{workers: workers}
		bus = NewCapturedBus(event.NewEventBus(pool))
		var orchStorage flow.Storage
		if mode == storageModeInventory {
			inv = snapshot.NewInventory()
			orchStorage = flow.NewInventoryStorage(inv, validation.DefaultStage1ChainWithDisk(dirs.Snap), dirs.Snap)
			initialStateReady = flow.InitialStateReadyChannel(bus)
		} else {
			mockStorage = NewMockStorage()
			orchStorage = mockStorage
			inv = mockStorage.Inventory()
		}
		orch = flow.NewWithStorage(bus, orchStorage, logger)
	}

	// --- Sentry (real eth/68, ephemeral DevP2P listener) ------------------
	privKey, err := crypto.GenerateKey()
	require.NoError(t, err)

	sp := &sentrycomp.Provider{}
	sp.Configure(sentrycomp.Config{
		SentryCtx: ctx,
		P2P: p2p.Config{
			PrivateKey: privKey,
			// Harness caps sized for a fully-meshed swarm — every
			// peer holds a bidirectional connection to every other
			// peer, unlike production where a node connects to a
			// subset of the wider network. DialRatio=2 splits the
			// slots evenly between outbound and inbound so an
			// arbitrary assignment of "who dials whom" in the mesh
			// setup still leaves inbound room for the peers we
			// didn't dial ourselves. MaxPendingPeers keeps the
			// concurrent-dial ceiling above N-1 for the N we
			// exercise in scenarios/.
			MaxPeers:        64,
			MaxPendingPeers: 32,
			DialRatio:       2,
			NoDiscovery:     true,
			ListenAddr:      "127.0.0.1:0",
			ProtocolVersion: []uint{direct.ETH68},
			NodeDatabase:    t.TempDir(),
			DiscoveryV4:     false,
			DiscoveryV5:     false,
		},
		ChainDB:     chainDB,
		ChainConfig: spec.Config,
		GenesisHash: spec.GenesisHash,
		NetworkID:   spec.Config.ChainID.Uint64(),
		Genesis:     genesisBlock,
		BlockReader: blockReader,
		ChainName:   spec.Name,
		NodesDir:    t.TempDir(),
		Logger:      logger,
	})
	require.NoError(t, sp.Initialize(ctx))
	require.NoError(t, sp.BindBus(bus))

	// Start background goroutines + p2p listeners.
	require.NoError(t, sp.Start(ctx))

	// Push an initial status so each sentry GrpcServer starts its
	// underlying p2p.Server — SetStatus is the lazy trigger. Build the
	// status via the production StatusDataProvider so the fork digest
	// lines up with what peers expect during eth/68 handshake.
	statusData, err := sp.StatusDataProvider.GetStatusData(ctx)
	require.NoError(t, err)
	for _, srv := range sp.Servers {
		_, setStatusErr := srv.SetStatus(ctx, statusData)
		require.NoError(t, setStatusErr)
	}

	// Enable peer-event auto-wire now that the servers are live.
	unregPeer, err := sp.EnablePeerEventAutoWire(ctx)
	require.NoError(t, err)

	d.SetNodeSourceFn(func() dl.NodeSource {
		return &dl.PeerNodeSource{PeersFn: func() []*enode.Node {
			var nodes []*enode.Node
			for _, srv := range sp.Servers {
				if p2pSrv := srv.GetP2PServer(); p2pSrv != nil {
					for _, p := range p2pSrv.Peers() {
						nodes = append(nodes, p.Node())
					}
				}
			}
			return nodes
		}}
	})
	d.StartTorrentPeerManager(ctx)

	// Wire the rest of the stack.
	require.NoError(t, dlProvider.BindBus(ctx, bus))
	mx := &manifest_exchange.Provider{}
	if trust != nil {
		// The gate fetches sidecars over the same route the manifest travels,
		// so the node's own provider is the fetcher.
		if trust.Fetcher == nil {
			trust.Fetcher = dlProvider
		}
		require.NoError(t, mx.SetTrust(trust))
	}
	require.NoError(t, mx.BindBus(ctx, bus, dlProvider, logger))
	// The Provider already started its own orchestrator inside Initialize.
	if mode != storageModeProvider {
		require.NoError(t, orch.Start(ctx))
	}

	n := &P2PNode{
		T:                 t,
		Bus:               bus,
		Storage:           mockStorage,
		Inventory:         inv,
		InitialStateReady: initialStateReady,
		Downloader:        dlProvider,
		Sentry:            sp,
		Mx:                mx,
		privKey:           privKey,
		Orch:              orch,
		Dirs:              dirs,
		dCore:             d,
		cfg:               cfg,
		pool:              pool,
		workers:           workers,
		unregPeer:         unregPeer,
		ctx:               ctx,
		cancel:            cancel,
		storageProvider:   storageProvider,
		logger:            logger,
		mode:              mode,
		swarmAuth:         swarmAuth,
	}
	if swarmAuth {
		n.attachSwarmSocket()
	}
	t.Cleanup(n.Close)
	return n
}
