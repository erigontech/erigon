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

// Package snapfetch runs the part of a node that fetches snapshot files from its peers: sentry,
// manifest exchange, downloader and the flow orchestrator over an inventory, without execution.
package snapfetch

import (
	"context"
	"fmt"
	"path/filepath"
	"runtime"
	"slices"

	g "github.com/anacrolix/generics"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	dl "github.com/erigontech/erigon/db/downloader"
	"github.com/erigontech/erigon/db/downloader/downloadercfg"
	"github.com/erigontech/erigon/db/snapcfg"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/node/app/event"
	"github.com/erigontech/erigon/node/app/workerpool"
	"github.com/erigontech/erigon/node/components/downloader"
	"github.com/erigontech/erigon/node/components/manifest_exchange"
	sentrycomp "github.com/erigontech/erigon/node/components/sentry"
	"github.com/erigontech/erigon/node/components/storage/flow"
	"github.com/erigontech/erigon/node/components/storage/snapshot"
	"github.com/erigontech/erigon/node/components/storage/validation"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/node/nodecfg"
	"github.com/erigontech/erigon/p2p"
	"github.com/erigontech/erigon/p2p/enode"
)

type Config struct {
	Dirs  datadir.Dirs
	Chain chainspec.Spec
	// P2P is used as given, except that a missing private key is generated and missing protocol
	// versions default to the node's.
	P2P p2p.Config
	// Wanted, when set, limits the files fetched to those it reports true for.
	Wanted func(*snapshot.FileEntry) bool
	// TrustRoots names the roots a publisher's grant must chain to, as --snapshot.trust-roots
	// does. Required unless Trust is auto on a chain in transition: a node that verifies nothing
	// otherwise takes any offer at face value.
	TrustRoots string
	// Trust is the posture, as --snapshot.trust: auto lets a chain whose release ships a preverified
	// set run without TrustRoots. Empty is strict.
	Trust snapcfg.TrustPosture
	// Webseeds are the webseed URLs, as --webseed takes them. Nil is the chain's known webseeds;
	// empty is none.
	Webseeds []string
	// PublicTrackers is --torrent.trackers.public: auto, trust or off. Empty is auto.
	PublicTrackers string
	// QuorumFloor overrides the chain's quorum floor when positive.
	QuorumFloor int
	// IdentityLogDir holds the logs of did:scid trust roots.
	IdentityLogDir string
	Logger         log.Logger
}

type Node struct {
	Bus               event.EventBus
	Inventory         *snapshot.Inventory
	Downloader        *Downloader
	Sentry            *sentrycomp.Provider
	InitialStateReady <-chan struct{}

	refused <-chan error
	cancel  context.CancelFunc
	closers []func()
}

// Start runs a node that fetches into cfg.Dirs every file a publisher trusted under cfg.TrustRoots
// offers and the ledger holds canonical; in transition, every canonical file, whoever seeds it.
// Close stops it.
func Start(ctx context.Context, cfg Config) (_ *Node, err error) {
	logger := cfg.Logger
	if logger == nil {
		logger = log.Root()
	}
	n := &Node{}
	defer func() {
		if err != nil {
			n.Close()
		}
	}()
	ctx, n.cancel = context.WithCancel(ctx)

	chain, err := OpenChain(ctx, cfg.Dirs, cfg.Chain, logger)
	if err != nil {
		return nil, err
	}
	n.closers = append(n.closers, chain.Close)
	withholdPublic, err := snapcfg.WithholdPublicTrackers(cfg.PublicTrackers, cfg.Chain.Name, cfg.Trust, false)
	if err != nil {
		return nil, err
	}
	if n.Downloader, err = NewDownloader(ctx, cfg.Dirs, cfg.Chain.Name, TorrentConfig{Trackers: !withholdPublic, Webseeds: webseedsFor(ctx, cfg)}, logger); err != nil {
		return nil, err
	}
	n.closers = append(n.closers, n.Downloader.Close)
	if n.Inventory, err = n.Downloader.Holdings(ctx); err != nil {
		return nil, err
	}

	workers := workerpool.New(runtime.NumCPU())
	n.closers = append(n.closers, workers.StopWait)
	n.Bus = event.NewEventBus(pool{workers})
	n.closers = append(n.closers, n.Bus.WaitAsync)

	storage := flow.NewInventoryStorage(n.Inventory, validation.DefaultStage1ChainWithDisk(cfg.Dirs.Snap), cfg.Dirs.Snap)
	orch := flow.NewWithStorage(n.Bus, storage, logger)
	err = orch.SetWanted(cfg.Wanted)
	if err != nil {
		return nil, err
	}
	n.InitialStateReady = flow.InitialStateReadyChannel(n.Bus)
	if cfg.P2P.NoDiscovery {
		n.refused, err = allRefused(n.Bus, cfg.P2P.StaticNodes)
		if err != nil {
			return nil, err
		}
	}
	trust, err := manifest_exchange.TrustConfigFor(cfg.Chain.Name, cfg.TrustRoots, cfg.Trust, cfg.IdentityLogDir,
		filepath.Join(cfg.Dirs.DataDir, "snapshot-logs.ratchet"), filepath.Join(cfg.Dirs.DataDir, "snapshot-documents"),
		n.Downloader.Provider, cfg.Chain.Config.CutBlock)
	if err != nil {
		return nil, err
	}
	ledger, err := openLedger(cfg.Dirs, cfg.Chain.Name, cfg.Trust, cfg.QuorumFloor)
	if err != nil {
		return nil, err
	}
	n.closers = append(n.closers, func() {
		if saveErr := saveLedger(cfg.Dirs, ledger); saveErr != nil {
			logger.Warn("[snapfetch] the ledger was not saved", "err", saveErr)
		}
	})
	orch.SetCanonicalOracle(ledger.IsCanonical)
	if snapcfg.InTransition(cfg.Chain.Name, cfg.Trust) {
		err = orch.SetCanonicalSource(func() []*snapshot.FileEntry { return canonicalEntries(ledger) })
		if err != nil {
			return nil, err
		}
	}

	sentry, unregister, err := StartSentry(ctx, SentryConfig{P2P: cfg.P2P, Chain: chain, Spec: cfg.Chain, NodesDir: cfg.Dirs.Nodes, Bus: n.Bus, Logger: logger})
	if err != nil {
		return nil, err
	}
	n.Sentry = sentry
	n.closers = append(n.closers, func() { _ = sentry.Close() }, unregister)

	err = n.Downloader.Provider.BindBus(ctx, n.Bus)
	if err != nil {
		return nil, err
	}
	mx := &manifest_exchange.Provider{}
	err = mx.SetTrust(trust)
	if err != nil {
		return nil, err
	}
	mx.SetCanonicalValidator(manifest_exchange.CanonicalValidator(ledger, logger))
	err = mx.BindBus(ctx, n.Bus, n.Downloader.Provider, logger)
	if err != nil {
		return nil, err
	}
	n.closers = append(n.closers, func() { _ = mx.UnbindBus() })
	n.Downloader.TorrentPeersFrom(ctx, sentry)
	err = n.Downloader.Provider.Activate(ctx)
	if err != nil {
		return nil, err
	}
	err = orch.Start(ctx)
	if err != nil {
		return nil, err
	}
	n.closers = append(n.closers, func() { _ = orch.Close() })
	return n, nil
}

// Wait returns once everything wanted is fetched, or with the reasons once every static peer of a
// node without discovery was refused, as no other peer can then offer anything.
func (n *Node) Wait(ctx context.Context) error {
	select {
	case <-n.InitialStateReady:
		return nil
	case err := <-n.refused:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close stops the node; the files it fetched stay in its datadir.
func (n *Node) Close() {
	// Background loops of the downloader and sentry stop only on cancellation, and their Close
	// waits for them.
	n.cancel()
	for _, c := range slices.Backward(n.closers) {
		c()
	}
	n.closers = nil
}

type TorrentConfig struct {
	ListenPort int
	// MaxUnverifiedBytes caps the bytes downloaded ahead of piece verification; zero keeps the
	// client's default.
	MaxUnverifiedBytes int
	SwarmAuth          g.Option[bool]
	// Trackers announces to the public trackers, except under swarm auth.
	Trackers bool
	Webseeds []string
}

func webseedsFor(ctx context.Context, cfg Config) []string {
	if cfg.Webseeds != nil {
		return cfg.Webseeds
	}
	known, _ := snapcfg.Webseeds(ctx, cfg.Chain.Name)
	return known
}

type Downloader struct {
	Core     *dl.Downloader
	Cfg      *downloadercfg.Cfg
	Provider *downloader.Provider
}

// NewDownloader returns a downloader that finds its torrent peers among the node's devp2p peers,
// and through trackers when tc asks for them. The DHT is off.
func NewDownloader(ctx context.Context, dirs datadir.Dirs, chainName string, tc TorrentConfig, logger log.Logger) (*Downloader, error) {
	cfg, err := downloadercfg.New(ctx, dirs, "", log.LvlInfo, tc.ListenPort, 20, tc.Webseeds, chainName, false, downloadercfg.NewCfgOpts{SwarmAuth: tc.SwarmAuth})
	if err != nil {
		return nil, err
	}
	cfg.ClientConfig.NoDHT = true
	cfg.ClientConfig.DisableTrackers = !tc.Trackers
	cfg.ClientConfig.Seed = true
	if tc.MaxUnverifiedBytes > 0 {
		cfg.ClientConfig.MaxUnverifiedBytes = int64(tc.MaxUnverifiedBytes)
	}
	if runtime.GOOS == "windows" {
		cfg.ClientConfig.DisableUTP = true
	}
	core, err := dl.New(ctx, cfg, logger)
	if err != nil {
		_ = cfg.CloseTorrentLogFile()
		return nil, err
	}
	server, err := dl.NewGrpcServer(core)
	if err != nil {
		core.Close()
		_ = cfg.CloseTorrentLogFile()
		return nil, err
	}
	provider := &downloader.Provider{Downloader: core, Client: dl.NewRpcClient(dl.DirectGrpcServerClient(server), dirs.Snap)}
	provider.Configure(cfg, ethconfig.BlocksFreezing{}, dirs, logger, nil)
	return &Downloader{Core: core, Cfg: cfg, Provider: provider}, nil
}

// TorrentPeersFrom makes every connected devp2p peer that advertises a torrent port in its ENR a
// torrent peer, and keeps offering them to incomplete torrents: a torrent client dials an added
// peer once and never again.
func (d *Downloader) TorrentPeersFrom(ctx context.Context, sentry *sentrycomp.Provider) {
	d.Core.SetNodeSourceFn(func() dl.NodeSource {
		var sources dl.CompositeNodeSource
		for _, srv := range sentry.Servers {
			p2pSrv := srv.GetP2PServer()
			if p2pSrv == nil {
				continue
			}
			if selfIP := p2pSrv.LocalNode().Node().IP(); selfIP != nil {
				d.Core.SetSelfIP(selfIP)
			}
			sources.Sources = append(sources.Sources, &dl.PeerNodeSource{PeersFn: func() []*enode.Node {
				peers := p2pSrv.Peers()
				nodes := make([]*enode.Node, len(peers))
				for i, p := range peers {
					nodes[i] = p.Node()
				}
				return nodes
			}})
		}
		return &sources
	})
	d.Core.StartTorrentPeerManager(ctx)
}

// Holdings returns an inventory of the files already downloaded into the datadir.
func (d *Downloader) Holdings(ctx context.Context) (*snapshot.Inventory, error) {
	_, err := d.Provider.AddTorrentsFromDisk(ctx)
	if err != nil {
		return nil, err
	}
	inv := snapshot.NewInventory()
	for _, t := range d.Core.TorrentClient().Torrents() {
		if t.Info() == nil || !t.Complete().Bool() {
			continue
		}
		e := &snapshot.FileEntry{Name: filepath.Base(t.Name()), Size: t.Length(), TorrentHash: t.InfoHash(), Local: true, Trust: snapshot.TrustVerified}
		snapshot.PopulateFromName(e)
		err = inv.AddFile(e)
		if err != nil {
			return nil, err
		}
	}
	return inv, nil
}

func (d *Downloader) Close() {
	d.Provider.Close()
	_ = d.Cfg.CloseTorrentLogFile()
}

type SentryConfig struct {
	P2P      p2p.Config
	Chain    *Chain
	Spec     chainspec.Spec
	NodesDir string
	Bus      event.EventBus
	Logger   log.Logger
}

// StartSentry starts the devp2p servers announcing the chain's genesis as head and publishes
// their peer events on the bus.
func StartSentry(ctx context.Context, cfg SentryConfig) (_ *sentrycomp.Provider, _ func(), err error) {
	p2pCfg := cfg.P2P
	if p2pCfg.PrivateKey == nil {
		if p2pCfg.PrivateKey, err = crypto.GenerateKey(); err != nil {
			return nil, nil, err
		}
	}
	if len(p2pCfg.ProtocolVersion) == 0 {
		p2pCfg.ProtocolVersion = nodecfg.DefaultConfig.P2P.ProtocolVersion
	}
	sp := &sentrycomp.Provider{}
	sp.Configure(sentrycomp.Config{
		SentryCtx:   ctx,
		P2P:         p2pCfg,
		ChainDB:     cfg.Chain.DB,
		ChainConfig: cfg.Spec.Config,
		GenesisHash: cfg.Spec.GenesisHash,
		NetworkID:   cfg.Spec.Config.ChainID.Uint64(),
		Genesis:     cfg.Chain.Genesis,
		BlockReader: cfg.Chain.Blocks,
		ChainName:   cfg.Spec.Name,
		NodesDir:    cfg.NodesDir,
		Logger:      cfg.Logger,
	})
	defer func() {
		if err != nil {
			_ = sp.Close()
		}
	}()
	err = sp.Initialize(ctx)
	if err != nil {
		return nil, nil, err
	}
	err = sp.BindBus(cfg.Bus)
	if err != nil {
		return nil, nil, err
	}
	err = sp.Start(ctx)
	if err != nil {
		return nil, nil, err
	}
	status, err := sp.StatusDataProvider.GetStatusData(ctx)
	if err != nil {
		return nil, nil, err
	}
	// A server starts listening on its first status.
	for _, srv := range sp.Servers {
		_, err = srv.SetStatus(ctx, status)
		if err != nil {
			return nil, nil, fmt.Errorf("set sentry status: %w", err)
		}
	}
	unregister, err := sp.EnablePeerEventAutoWire(ctx)
	if err != nil {
		return nil, nil, err
	}
	return sp, unregister, nil
}

type pool struct{ wp *workerpool.WorkerPool }

func (p pool) Exec(task func()) { p.wp.Submit(task) }
func (p pool) PoolSize() int    { return p.wp.Size() }
func (p pool) QueueSize() int   { return p.wp.WaitingQueueSize() }
