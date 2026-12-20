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

// Package downloader provides the DownloaderComponent — the first component
// extracted from backend.go as part of the Erigon componentization effort.
//
// The Downloader manages BitTorrent-based snapshot distribution. It supports
// two modes:
//   - Local: in-process torrent client (default)
//   - Remote: connects to external downloader via gRPC
//
// Consumers access it through the dbservices.DownloaderClient interface, which abstracts
// both modes behind Download/Seed/Delete operations.
package downloader

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/dbservices"
	dl "github.com/erigontech/erigon/db/downloader"
	"github.com/erigontech/erigon/db/downloader/downloadercfg"
	"github.com/erigontech/erigon/db/downloader/downloadergrpc"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/node/app/event"
	"github.com/erigontech/erigon/node/components/storage/flow"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/node/gointerfaces/downloaderproto"
)

// Provider holds the Downloader's runtime state. It implements the component
// lifecycle: Configure → Initialize → Activate → Deactivate.
//
// After Initialize, the Client field is ready for consumers to use.
type Provider struct {
	// Public fields — accessible by consumers via the component dependency graph.
	Downloader *dl.Downloader              // nil when using external downloader
	Client     dbservices.DownloaderClient // always set after Initialize (local or remote)

	// Configuration
	cfg         *downloadercfg.Cfg
	snapshotCfg ethconfig.BlocksFreezing
	dirs        datadir.Dirs
	logger      log.Logger
	debugMux    *http.ServeMux // for debug handler registration

	// Internal state
	grpcClient downloaderproto.DownloaderClient // raw gRPC client before wrapping

	// Event-bus wiring. Installed by BindBus, torn down by UnbindBus.
	// busHandler is stored once so Subscribe and Unsubscribe see the same
	// reflect.Value.Pointer(); it closes over the bus and context it was
	// bound with rather than reading the fields below, which UnbindBus may
	// clear while a download is still in flight.
	bus        event.EventBus
	busCtx     context.Context
	busHandler func(flow.DownloadRequested)

	// downloadStallTimeout bounds how long a bus-driven download may go
	// without a byte landing on disk. Zero means defaultDownloadStallTimeout.
	downloadStallTimeout time.Duration

	// peerManifestInflight deduplicates FetchPeerManifestV2 calls by
	// infohash. Multiple peers advertising the same chain.toml.v2 all
	// receive the same fetched bytes from a single underlying torrent,
	// avoiding anacrolix's per-infohash dedup silently dropping the
	// second caller's Storage.
	peerManifestInflight sync.Map // [20]byte → *peerManifestFetch

	// Auto-publish wiring. Installed by BindAutoPublish, torn down by
	// UnbindAutoPublish. Re-publishes chain.toml.v2 + updates ENR
	// whenever the local inventory grows (a TrustPromoted event arrives).
	autoPublishHandler func(flow.TrustPromoted)
	autoPublishCancel  context.CancelFunc
	autoPublishDone    chan struct{}

	// activated tracks the Activate → Close edge so a second Activate
	// call is idempotent and Close can no-op the background-work
	// shutdown when Activate never ran.
	activated bool
}

// peerManifestFetch holds the result of a de-duplicated FetchPeerManifestV2
// call so concurrent callers for the same infohash share one fetch.
type peerManifestFetch struct {
	done chan struct{}
	data []byte
	err  error
}

// Configure applies configuration. Call before Initialize.
func (p *Provider) Configure(
	cfg *downloadercfg.Cfg,
	snapshotCfg ethconfig.BlocksFreezing,
	dirs datadir.Dirs,
	logger log.Logger,
	debugMux *http.ServeMux,
) {
	p.cfg = cfg
	p.snapshotCfg = snapshotCfg
	p.dirs = dirs
	p.logger = logger
	p.debugMux = debugMux
}

// Initialize creates the downloader (local or remote) and wraps it as a Client.
// After this call, p.Client is ready for use.
func (p *Provider) Initialize(ctx context.Context) error {
	if p.snapshotCfg.NoDownloader {
		p.logger.Info("[downloader] disabled via config")
		return nil
	}

	// Load snapshot hashes
	if p.cfg != nil && p.cfg.ChainName != "" {
		if err := downloadercfg.LoadSnapshotsHashes(ctx, p.cfg.Dirs, p.cfg.ChainName, p.snapshotCfg.ChainTomlURL); err != nil {
			return fmt.Errorf("load snapshot hashes: %w", err)
		}
	}

	// Create the downloader (local or remote)
	grpcClient, err := p.initDownloader(ctx)
	if err != nil {
		return fmt.Errorf("init downloader: %w", err)
	}

	if grpcClient != nil {
		p.grpcClient = grpcClient
		p.Client = dl.NewRpcClient(grpcClient, p.dirs.Snap)
	}

	return nil
}

// initDownloader creates either a local in-process downloader or connects
// to an external one via gRPC.
func (p *Provider) initDownloader(ctx context.Context) (downloaderproto.DownloaderClient, error) {
	// External downloader
	if p.snapshotCfg.DownloaderAddr != "" {
		p.logger.Info("[downloader] connecting to external", "addr", p.snapshotCfg.DownloaderAddr)
		return downloadergrpc.NewClient(ctx, p.snapshotCfg.DownloaderAddr)
	}

	// No config or no chain name — skip
	if p.cfg == nil || p.cfg.ChainName == "" {
		return nil, nil
	}

	// Local in-process downloader
	d, err := dl.New(ctx, p.cfg, p.logger)
	if err != nil {
		return nil, err
	}
	p.Downloader = d

	// Always call: HandleTorrentClientStatus registers the status handler on
	// http.DefaultServeMux (reachable via GOPPROF=http) regardless of whether
	// debugMux is nil. Guarding on p.debugMux != nil drops the default-mux
	// registration when --metrics/--pprof are disabled.
	d.HandleTorrentClientStatus(p.debugMux)

	bittorrentServer, err := dl.NewGrpcServer(d)
	if err != nil {
		return nil, fmt.Errorf("new grpc server: %w", err)
	}
	d.InitBackgroundLogger()

	return dl.DirectGrpcServerClient(bittorrentServer), nil
}

// Activate starts the downloader's background goroutines. Fourth phase of the
// component lifecycle (Configure → Initialize → Activate → Close), called after
// Initialize AND the per-deployment setters (SetInventory, SetChainIdentity,
// SetForkCutBlock, SetDelegationSource, etc.). Idempotent; NoDownloader builds
// short-circuit.
func (p *Provider) Activate(ctx context.Context) error {
	if p == nil {
		return fmt.Errorf("downloader.Activate: nil provider")
	}
	if p.activated {
		return nil
	}
	if p.Downloader == nil {
		p.activated = true
		return nil
	}

	if p.snapshotCfg.P2PManifest {
		p.Downloader.EnableP2PManifest()
		p.Downloader.StartChainTomlDiscovery(ctx, p.snapshotCfg.ChainName)
	}
	p.Downloader.StartTorrentPeerManager(ctx)

	p.activated = true
	return nil
}

// AddTorrentsFromDisk adds completed on-disk torrents via the local downloader.
// No-op returning (0, nil) when no local downloader is present (remote/disabled
// downloader, or already-closed during shutdown).
func (p *Provider) AddTorrentsFromDisk(ctx context.Context) (incompleteTorrents int, err error) {
	d := p.Downloader
	if d == nil {
		return 0, nil
	}
	return d.AddTorrentsFromDisk(ctx)
}

// Close shuts down the downloader. Safe to call multiple times.
func (p *Provider) Close() {
	_ = p.UnbindBus()
	if p.Downloader != nil {
		p.Downloader.Close()
		p.Downloader = nil
	}
	if p.cfg != nil {
		_ = p.cfg.CloseTorrentLogFile()
	}
	p.activated = false
}

// IsEnabled returns true if the downloader is configured and active.
func (p *Provider) IsEnabled() bool {
	return p.Client != nil
}

// Reconfigure is the ChainConfigReconfigurable hook. The Downloader's
// chain identity lives in p.cfg.ChainName + its preverified list; a
// real fork transition needs both re-derived from the new chain and
// the local torrent client informed so downloads target the fork's
// files, not the parent's. Full rebuild of the torrent client on a
// live process is expensive and requires care (in-flight torrents,
// piece cache, connection pool); it lands with Phase 2 wiring in
// backend.go, which owns the ChainName registry.
//
// For now this method updates p.cfg.ChainName so subsequent
// downloadercfg-consuming paths see the new identity. The orchestrator
// treats non-nil chain-config swaps that require a torrent-client
// rebuild as a component-external operation until that work lands.
func (p *Provider) Reconfigure(_ context.Context, newCfg *chain.Config) error {
	if newCfg == nil {
		return fmt.Errorf("downloader.Reconfigure: nil chain.Config")
	}
	if p.cfg != nil && newCfg.ChainName != "" {
		p.cfg.ChainName = newCfg.ChainName
	}
	return nil
}
