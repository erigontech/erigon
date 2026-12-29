// Copyright 2021 The Erigon Authors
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

package downloader

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"iter"
	"math"
	"net"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/c2h5oh/datasize"
	"github.com/klauspost/compress/gzhttp"
	"github.com/quic-go/quic-go/http3"
	"golang.org/x/net/http2"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"
	"golang.org/x/time/rate"

	g "github.com/anacrolix/generics"
	// Make Go expvars available to Prometheus for diagnostics.
	_ "github.com/anacrolix/missinggo/v2/expvar-prometheus"
	"github.com/anacrolix/missinggo/v2/panicif"
	"github.com/anacrolix/sync"
	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/anacrolix/torrent/storage"
	"github.com/anacrolix/torrent/webseed"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/concurrent"
	"github.com/erigontech/erigon/common/dbg"
	dir "github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/downloader/downloadercfg"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/db/snaptype"
	storagesnapshot "github.com/erigontech/erigon/node/components/storage/snapshot"
	"github.com/erigontech/erigon/p2p/enr"
)

var debugWebseed = false

const TorrentClientStatusPath = "/downloader/torrentClientStatus"

func init() {
	_, debugWebseed = os.LookupEnv("DOWNLOADER_DEBUG_WEBSEED")
	webseed.PrintDebug = debugWebseed
}

type snapshotName = string

// Just a pair of name and known infohash.
type snapshot struct {
	InfoHash metainfo.Hash
	Name     string
}

// Snapshot pair with valid name.
type preverifiedSnapshot = snapshot

// Downloader - component which downloading historical files. Can use BitTorrent, or other protocols
type Downloader struct {
	addWebSeedOpts     []torrent.AddWebSeedsOpt
	metainfoHttpClient *http.Client
	cfg                *downloadercfg.Cfg
	logger             log.Logger
	torrentFS          *AtomicTorrentFS

	ctx  context.Context
	stop context.CancelFunc

	// The background logger only runs when there are no active downloads.
	activeDownloadRequestsLock sync.Mutex
	activeDownloadRequests     int
	zeroActiveDownloadRequests sync.Cond

	// Caps concurrent whole-file hashing by kept-snapshot seeding across all batches.
	seedSem *semaphore.Weighted

	// Synchronizes state-sensitive changes to things affected by Downloader.Close.
	lock           sync.RWMutex
	torrentClient  *torrent.Client
	swarmSocket    SwarmSocket
	publicSocket   SwarmSocket
	torrentStorage regularFilesStorage

	// Mirrors can resolve after startup, so the set is mutable.
	webSeedLock sync.Mutex
	webSeeds    []string

	// sweepOrphansEvery paces the running-node orphan sidecar sweep.
	// Zero means defaultSweepOrphansEvery.
	sweepOrphansEvery time.Duration
	// Tasks with lifetimes attached to Downloader.
	wg                     sync.WaitGroup
	initedBackgroundLogger bool
	torrentsByName         map[snapshotName]*torrent.Torrent
	rejections             map[*torrent.Torrent]chan error
	// Torrents that were added for download. The first time a torrent is added here, the adder is
	// responsible for fetching metainfo and executing after-add handlers.
	downloads map[*torrent.Torrent]struct{}

	// Temporary manifest torrents must be dropped before local seeding can reuse their info hashes.
	chainTomlTorrentLock sync.Mutex
	chainTomlSeedPending atomic.Bool
	chainTomlCache       *cachedChainToml

	// enrUpdater is an optional callback to advertise chain.toml info-hash via discv5 ENR.
	// Set via SetENRUpdater after P2P is available.
	enrUpdater func(enr.Manifest)

	// inventory is an optional reference to the storage component's
	// inventory. When set, PublishLocalChainToml also emits the V2
	// chain.v2.<seq>.toml sidecar so consumer-side manifest_exchange
	// can fetch the V2 manifest by info-hash from the ENR. Set via
	// SetInventory by production wiring (backend.go).
	inventory *storagesnapshot.Inventory

	// lastV2InfoHash is the info-hash of the most recent V2 sidecar
	// generation. PublishLocalChainToml re-asserts this on the ENR
	// even when content didn't change so the V1 enrUpdater call
	// inside PublishChainToml doesn't leave the ENR pointing at V1.
	lastV2InfoHash [20]byte

	// lastEmittedENRManifest records the exact enr.Manifest struct most
	// recently passed to enrUpdater by a successful V2 publish, so a
	// re-assert can re-emit it verbatim rather than rebuild a bare struct
	// that would drop AttestationHash, DomainSteps and MergeDepth and leave
	// a peer looking as though it attested nothing. Nothing re-asserts
	// today: an identical entry is one LocalNode already holds.
	lastEmittedENRManifest enr.Manifest

	// lastServableCount is the torrent count the last advertisement was
	// built from; growth past it means there is more to say.
	lastServableCount int

	// lastPublishInputs fingerprints the set the last publish described,
	// so an OnFilesChange that changed no file does not re-read every
	// .torrent on disk to arrive at the generation already advertised.
	lastPublishInputs [32]byte

	// Single-flight + pending-follow-up for PublishLocalChainToml so
	// concurrent DownloadSnapshots completions coalesce onto one publish;
	// a pending flag makes the running publish loop once more if another
	// caller arrived. Replaces an earlier serialising mutex that could
	// deadlock when the downstream publish path took d.lock.
	publishStateMu sync.Mutex
	publishRunning bool
	publishPending bool

	// manifestSelfCheck is the producer-side fail-loud callback wired
	// by external setup code (which has access to both this package
	// and snapshotsync — db/snapshotsync imports db/downloader, so the
	// reverse import is a cycle we route around via this callback).
	// nil disables the check (default; safe for tests). Production
	// wires it via SetManifestSelfCheck so RollingV2Publisher.Publish
	// can validate each generation against canonical before any file
	// is written.
	manifestSelfCheck ManifestSelfCheckFn

	// contentMinter mints the publisher's attestation over the manifest
	// bytes. Same rationale as manifestSelfCheck (cycle avoidance via
	// callback). Production wires snapshotauth.MintAttestation under the
	// node's identity; tests/harness leave it nil.
	// RollingV2Publisher.Publish persists what it returns as
	// chain.v2.<enr-fp>.<seq>.ucan and registers it as seedable.
	contentMinter ContentUCANMinterFn

	// replacementHandler is asked to replace a file whose local bytes back
	// no metainfo. The downloader must not do it itself: the torrent client
	// completes a file in place, truncating an inode the aggregator may have
	// mapped. The handler stages the canonical bytes, verifies them, and
	// swaps them in by rename. Nil leaves the stale file in place.
	replacementHandler ReplacementHandler

	// delegationSource is the producer-side proof-bundle source. Same
	// cycle-avoidance rationale as manifestSigner. Production wires a
	// closure over snapshotauth.BundleSource; tests/harness leave it nil
	// (V2-only publication, manifests carry no AuthorityUCANHash).
	// RollingV2Publisher.Publish writes the paired sidecar and stamps the
	// manifest's AuthorityUCANHash.
	delegationSource DelegationSource

	// identityLogSource is the producer-side SCID log source, stamped
	// into every manifest's IdentityLogHash.
	identityLogSource IdentityLogSource

	// chainIdentity{GenesisFork,Forks} hold this node's chain-identity
	// fields, stamped into every chain.v2 manifest generation. Set once
	// at startup via SetChainIdentity from the chain config + genesis
	// hash; empty means the manifest carries no identity (legacy
	// behaviour for callers that do not wire it). See fork-spec.md
	// § Identification and docs/plans/20260522-fork-identification-impl.md.
	chainIdentityGenesisFork string
	chainIdentityForks       []ForkActivation

	// forkCutBlock + forkStepToBlock configure the fork-publisher
	// post-cut-only filter (see RollingV2Publisher.SetForkCutBlock).
	// Set once at startup via SetForkCutBlock from chain.Config when
	// the node is configured as a shadow-fork publisher
	// (chain.Config.Parent != ""). Zero means root chain → no filter.
	forkCutBlock    uint64
	forkStepToBlock StepToBlock

	// retentionFloor is the prune-window floor in step units passed
	// through to RollingV2Publisher.SetRetentionFloor. Set by
	// SetRetentionFloor; zero is the full-history default.
	retentionFloor uint64

	// parentSection is the manifest [parent] section a fork publisher
	// stamps onto every emitted manifest. Nil on root chains. Set once
	// at startup via SetParentSection.
	parentSection *ParentSection

	// v2PublishGate{Enabled,Open} implement the chain.v2 first-publish
	// gate — see EnableV2PublishGate. Default: both false → ungated.
	v2PublishGateEnabled atomic.Bool
	v2PublishGateOpen    atomic.Bool

	// resumeSeedingOnce bounds the per-restart RollingV2Publisher.ResumeSeeding
	// to one run — PublishLocalChainTomlV2 builds a fresh publisher per call.
	resumeSeedingOnce sync.Once

	// contentRoots hashes the files this node advertises. It lives here rather
	// than on the publisher for the same reason as resumeSeedingOnce: a
	// per-round publisher would discard the work before it finished.
	contentRootsOnce sync.Once
	contentRoots     *ContentRootIndex

	// residency and residencyLoopRunning are guarded by lock. Same reason as
	// contentRoots: the claim and its sequence have to outlive the round.
	residency            residencyCarry
	residencyLoopRunning bool

	// onPeerWithChainTomlDiscovered is called whenever the legacy
	// chain.toml discovery loop finds a peer advertising a manifest
	// ENR entry. Production wiring (backend.go) plugs in a function
	// that publishes sentry.PeerConnected on the shared bus, so
	// manifest_exchange (which subscribes to PeerConnected) can fetch
	// the peer's V2 manifest. Without this hook, the orchestrator
	// only sees the FIRST PeerConnected for each peer — fired before
	// the peer's ENR has the manifest extension propagated, so
	// manifest_exchange's ENR check returns empty and silently skips.
	onPeerWithChainTomlDiscovered func(*ChainTomlPeer)

	// onManifestDiscoveryComplete is called the first time the legacy
	// P2P manifest discovery loop completes a successful
	// discovery+download+apply cycle — the same moment
	// manifestReady is closed. Production wiring (downloader
	// component's BindBus) plugs in a closure that publishes
	// flow.ManifestDiscoveryComplete on the storage event bus so
	// subscribers see the signal as a typed event in addition to the
	// channel close that stage_snapshots already waits on. Fired at
	// most once per Downloader lifetime; nil by default.
	onManifestDiscoveryComplete func()

	// trackerPermit answers whether a discovered node may be used as one of
	// the swarm's trackers. Nil permits none.
	trackerPermit TrackerPermit

	// nodeSourceFn lazily resolves the P2P node source for chain.toml discovery.
	// Returns nil if P2P is not yet available. Called each discovery iteration.
	nodeSourceFn func() NodeSource

	// peerManager synchronizes torrent peers with the DevP2P peer set.
	peerManager atomic.Pointer[TorrentPeerManager]

	// staticPeers is a list of torrent peers applied to every new torrent
	// the Downloader creates, in addition to DHT / tracker / TorrentPeerManager
	// sources. Used by integration tests to wire known seeder/leecher pairs
	// without waiting for the periodic TorrentPeerManager sync.
	staticPeersMu sync.Mutex
	staticPeers   []torrent.PeerInfo

	// manifestReady is closed after the first successful P2P manifest discovery.
	// Non-nil only when --snap.p2p-manifest is enabled.
	manifestReady chan struct{}

	// selfIP is this node's externally-advertised IP (the discv5 ENR
	// "ip" entry), kept fresh by production wiring. Used to detect when
	// a peer's advertised BT endpoint shares our outbound IP — i.e. the
	// peer is on the same host without hairpin NAT — so the peer-sidecar
	// fetch can add a loopback dial candidate. nil until set / when P2P
	// hasn't resolved an external IP yet. Guarded by lock.
	selfIP net.IP

	// selfENRFP is this node's ENR fingerprint — 16 lowercase hex chars,
	// the first 8 bytes of the discv5 node ID. Stable across ENR-record
	// updates (the node ID is keccak(pubkey), not the mutable record),
	// so it identifies the node, not a record version. RollingV2Publisher
	// uses it in the per-node advertisement filename
	// (chain.v2.<enr-fp>.<seq>.toml). Empty until production wiring calls
	// SetSelfENRFingerprint once P2P is up. Guarded by lock.
	selfENRFP string
	// Latest aggregated stats snapshot, published by the download logging loop
	// so eth_syncing can report download progress. Samples carry no batch
	// identity, which is why downloadBatchLock keeps batches from overlapping.
	lastStats atomic.Pointer[AggStats]

	// Serializes download batches: overlapping batches would blend progress over
	// disjoint file sets into one sample.
	downloadBatchLock sync.Mutex
}

// Completed reports the latest snapshot-download progress in bytes; total is 0
// when it is unknown.
func (d *Downloader) Completed() (done, total uint64) {
	s := d.lastStats.Load()
	// Torrents still missing their metainfo are excluded from both counters, so
	// until every one has arrived the already-complete files are measured against
	// a partial total and progress reads far too high.
	if s == nil || s.MetadataReady != s.NumTorrents {
		return 0, 0
	}
	return s.BytesCompleted, s.BytesTotal
}

func (d *Downloader) ResetProgress() {
	d.lastStats.Store(nil)
}

// storeStats publishes an immutable snapshot of the current stats: s is a fresh
// copy, so the stored pointer never aliases the loop buffer being overwritten.
// BytesCompleted counts dirty bytes and can go back down; it is held at the
// previous sample's level so reported progress stays monotonic.
func (d *Downloader) storeStats(s AggStats) {
	if prev := d.lastStats.Load(); prev != nil {
		s.BytesCompleted = max(s.BytesCompleted, prev.BytesCompleted)
	}
	d.lastStats.Store(&s)
}

type AggStats struct {
	// When these stats were generated.
	When time.Time

	MetadataReady, FilesTotal int
	NumTorrents               int
	PeersUnique               int32
	ConnectionsTotal          uint64

	TorrentsCompleted int

	// BytesCompleted is calculated from Torrent.BytesCompleted which counts dirty bytes which can
	// be failed and so go back down... We're not just using download speed because there are other
	// bottlenecks like hashing.
	BytesCompleted, BytesTotal uint64
	CompletionRate             uint64

	BytesDownload, BytesUpload                                 uint64
	ClientWebseedBytesDownload, ClientWebseedBytesDownloadRate uint64
	PeerConnBytesDownload, PeerConnBytesDownloadRate           uint64
	UploadRate, DownloadRate                                   uint64

	BytesHashed, BytesFlushed uint64
	HashRate, FlushRate       uint64
}

type requestHandler struct {
	// Separated this rather than embedded it to ensure our wrapper RoundTrip is called.
	rt http.RoundTripper
}

// TODO(anacrolix): Upstream any logic that works reliably.
func (r *requestHandler) RoundTrip(req *http.Request) (resp *http.Response, err error) {
	snapcfg.InsertCloudflareHeaders(req)

	resp, err = r.rt.RoundTrip(req)
	if err != nil {
		return
	}

	switch resp.StatusCode {
	// the first two statuses here have been observed from cloudflare
	// during testing.  The remainder are generally understood to be
	// retry-able http responses, calcBackoff will use the Retry-After
	// header if it's available
	case http.StatusInternalServerError, http.StatusBadGateway,
		http.StatusRequestTimeout, http.StatusTooEarly,
		http.StatusTooManyRequests, http.StatusServiceUnavailable,
		http.StatusGatewayTimeout:

		if debugWebseed {
			// An interesting error that the torrent lib should probably handle.
			fmt.Printf("got webseed response status %v\n", resp.Status)
		}
	default:
	}

	return resp, err
}

var (
	httpDialer = net.Dialer{
		Timeout: time.Minute,
	}
	httpReadBufferSize = initIntFromEnv("DOWNLOADER_HTTP_READ_BUFFER_SIZE", 2<<20, 0)
	maxConnsPerHost    = initIntFromEnv("DOWNLOADER_MAX_CONNS_PER_HOST", 10, 0)
	tcpReadBufferSize  = initIntFromEnv("DOWNLOADER_TCP_READ_BUFFER_SIZE", 0, 0)
	useHttp3           = os.Getenv("DOWNLOADER_HTTP3") != ""
	forceIpv4          = os.Getenv("DOWNLOADER_FORCE_IPV4") != ""
)

// Configure a downloader transport (requests and metainfo sources). These now use common settings.
func makeTransport() http.RoundTripper {
	if useHttp3 {
		return &http3.Transport{}
	}
	t := &http.Transport{
		ReadBufferSize: httpReadBufferSize,
		// Big hammer to achieve one request per connection.
		DisableKeepAlives:     os.Getenv("DOWNLOADER_DISABLE_KEEP_ALIVES") != "",
		ResponseHeaderTimeout: time.Minute,
		MaxConnsPerHost:       maxConnsPerHost,
		IdleConnTimeout:       10 * time.Second,
		DialContext: func(ctx context.Context, network, addr string) (conn net.Conn, err error) {
			if forceIpv4 {
				switch network {
				case "tcp", "tcp6":
					network = "tcp4"
				case "tcp4":
				default:
					panic(network)
				}
			}
			conn, err = httpDialer.DialContext(ctx, network, addr)
			if err != nil {
				return
			}
			if tcpReadBufferSize != 0 {
				err = conn.(*net.TCPConn).SetReadBuffer(tcpReadBufferSize)
				panicif.Err(err)
			}
			return
		},
	}
	configureHttp2(t)
	return t
}

// Configures "Downloader" Transport HTTP2.
func configureHttp2(t *http.Transport) {
	if os.Getenv("DOWNLOADER_DISABLE_HTTP2") != "" {
		// Disable h2 being added automatically.
		g.MakeMap(&t.TLSNextProto)
		return
	}
	// Don't set the http2.Transport as the RoundTripper. It's hooked into the http.Transport by
	// this call. Need to use external http2 library to get access to some config fields that
	// aren't in std.
	h2t, err := http2.ConfigureTransports(t)
	panicif.Err(err)
	// Some of these are the defaults, but I really don't trust Go HTTP2 at this point.

	// Will this fix pings from not timing out?
	h2t.WriteByteTimeout = 15 * time.Second
	// If we don't read for this long, send a ping.
	h2t.ReadIdleTimeout = 15 * time.Second
	h2t.PingTimeout = 15 * time.Second
	h2t.MaxReadFrameSize = 1 << 20 // Same as net/http.Transport.ReadBufferSize?
}

func MakeWebseedRoundTripper() http.RoundTripper {
	requestHandler := &requestHandler{}
	requestHandler.rt = makeTransport()
	return requestHandler
}

func New(ctx context.Context, cfg *downloadercfg.Cfg, logger log.Logger) (*Downloader, error) {
	cfg.ClientConfig.WebTransport = MakeWebseedRoundTripper()
	metainfoSourcesHttpClient := func() *http.Client {
		// Separate transport so webseed requests and metainfo fetching don't block each other.
		return &http.Client{
			Transport: MakeWebseedRoundTripper(),
		}
	}()
	cfg.ClientConfig.MetainfoSourcesClient = metainfoSourcesHttpClient

	db, err := openMdbx(ctx, cfg.Dirs.Downloader, cfg.MdbxWriteMap)
	if err != nil {
		err = fmt.Errorf("opening downloader mdbx: %w", err)
		return nil, err
	}
	defer db.Close()

	var addWebSeedOpts []torrent.AddWebSeedsOpt //nolint:prealloc

	for value := range cfg.SeparateWebseedDownloadRateLimit.Iter {
		addWebSeedOpts = append(
			addWebSeedOpts,
			torrent.WebSeedResponseBodyRateLimiter(rate.NewLimiter(value, 0)),
		)
		if value == 0 {
			cfg.ClientConfig.DisableWebseeds = true
		}
	}

	if cfg.WaitPublicIp != nil {
		cfg.WaitPublicIp()
	}
	m, torrentClient, err := newTorrentClient(cfg.Dirs.Snap, cfg.ClientConfig)
	if err != nil {
		return nil, fmt.Errorf("newTorrentClient: %w", err)
	}

	peerID, err := readPeerID(db)
	if err != nil {
		return nil, fmt.Errorf("get peer id: %w", err)
	}
	cfg.ClientConfig.PeerID = string(peerID)
	if len(peerID) == 0 {
		if err = savePeerID(db, torrentClient.PeerID()); err != nil {
			return nil, fmt.Errorf("save peer id: %w", err)
		}
	}

	d := &Downloader{
		metainfoHttpClient: metainfoSourcesHttpClient,
		cfg:                cfg,
		torrentStorage:     m,
		torrentClient:      torrentClient,
		addWebSeedOpts:     addWebSeedOpts,
		logger:             logger,
		torrentFS:          &AtomicTorrentFS{dir: cfg.Dirs.Snap, announce: publicTrackersFor(cfg)},
	}

	d.zeroActiveDownloadRequests.L = &d.activeDownloadRequestsLock

	d.logConfig()

	d.ctx, d.stop = context.WithCancel(context.Background())
	d.seedSem = semaphore.NewWeighted(int64(defaultSeedConcurrency()))
	d.spawn(func() { d.resolveWebSeedsInBackground(d.ctx) })

	// Recover from an ungraceful previous shutdown. The clean-shutdown
	// marker is written by Close() after all cleanup completes and is
	// removed here at boot. If it's absent at boot the previous exit
	// didn't run cleanup (crash, kill -9, hardware) — sweep orphan
	// sidecars so the running process starts on the same clean footing
	// a graceful restart would leave.
	if wasClean := consumeCleanShutdownMarker(cfg.Dirs.Snap); !wasClean {
		removed, err := sweepOrphanTorrentSidecars(cfg.Dirs.Snap)
		if err != nil {
			logger.Warn("[downloader] boot: orphan torrent sidecar sweep encountered errors", "err", err)
		}
		if removed > 0 {
			logger.Info("[downloader] boot: recovered from ungraceful shutdown, removed orphan torrent sidecars", "count", removed)
		}
	}

	d.startOrphanSidecarSweeper()

	return d, nil
}

// defaultSweepOrphansEvery paces the running-node orphan sweep. It is a
// whole-snapDir walk, so it runs rarely; the window it closes is a peer
// asking for a payload the node no longer has, which costs that peer a
// stalled request rather than anything worse.
const defaultSweepOrphansEvery = 5 * time.Minute

// startOrphanSidecarSweeper keeps the orphan-free invariant true while
// the node runs. Close and boot already sweep, which leaves the datadir
// clean at rest but says nothing about the hours in between: a merge or
// unwind that drops a payload without its sidecar leaves the node
// advertising bytes it cannot serve until it next stops.
func (d *Downloader) startOrphanSidecarSweeper() {
	every := d.sweepOrphansEvery
	if every <= 0 {
		every = defaultSweepOrphansEvery
	}
	go d.spawn(func() {
		ticker := time.NewTicker(every)
		defer ticker.Stop()
		for {
			select {
			case <-d.ctx.Done():
				return
			case <-ticker.C:
				removed, err := sweepOrphanTorrentSidecars(d.snapDir())
				if err != nil {
					d.log(log.LvlDebug, "orphan torrent sidecar sweep", "err", err)
				}
				if removed > 0 {
					d.log(log.LvlInfo, "removed orphan torrent sidecars", "count", removed)
				}
			}
		}
	})
}

const cleanShutdownMarkerName = ".downloader-clean-shutdown"

// consumeCleanShutdownMarker returns true iff a marker written by a
// prior graceful Close() is present, and removes it. Absence at boot
// means the prior process exited without running Close cleanup.
func consumeCleanShutdownMarker(snapDir string) bool {
	path := filepath.Join(snapDir, cleanShutdownMarkerName)
	_, err := os.Stat(path)
	if err != nil {
		return false
	}
	_ = dir.RemoveFile(path)
	return true
}

// writeCleanShutdownMarker records that Close() completed all cleanup
// steps. Best-effort — a failure here downgrades the next boot to the
// dirty-shutdown recovery path, which is idempotent.
func writeCleanShutdownMarker(snapDir string) {
	path := filepath.Join(snapDir, cleanShutdownMarkerName)
	_ = os.WriteFile(path, nil, 0o644)
}

// Add completed torrents from disk. It's assumed that torrents should be completed, and if they're
// partial they will be requested soon. We don't add incomplete files in case they are failures from
// previous sync attempts. These probably should be cleaned up somewhere, we'll assume the node
// knows to delete or ignore stuff that's not complete.
func (d *Downloader) AddTorrentsFromDisk(ctx context.Context) (incompleteTorrents int, err error) {
	isPrivate, err := snaptype.PrivateNames(d.snapDir())
	if err != nil {
		return 0, err
	}
	d.log(log.LvlInfo, "Adding torrents from disk")
	var newTorrents []*torrent.Torrent
	var refused []error
	defer func() {
		d.log(log.LvlInfo, "Finished adding torrents from disk", "new", len(newTorrents))
		go func() {
			for _, t := range newTorrents {
				d.afterAdd(t)
			}
		}()
	}()
	// The fs module should use forward slash style paths only. We need this guarantee for how we use
	// the metainfo.Info.Name field for nested snapshot names.
	snapFS := os.DirFS(d.snapDir())
	var visitedDirs []fs.FileInfo
	walkErr := func(path string, err error) {
		d.log(log.LvlWarn, "error walking snapshots dir", "path", path, "err", err)
		if d.cfg.ManualDataVerification {
			refused = append(refused, fmt.Errorf("%w: snapshot path %q: %w", errRefusedSnapshotPath, path, err))
		}
	}
	var walkFn fs.WalkDirFunc
	walkFn = func(path string, de fs.DirEntry, err error) error {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		if err != nil {
			walkErr(path, err)
			return nil
		}
		if de.IsDir() {
			fi, err := fs.Stat(snapFS, path)
			if err != nil {
				walkErr(path, err)
				return fs.SkipDir
			}
			if slices.ContainsFunc(visitedDirs, func(v fs.FileInfo) bool { return os.SameFile(v, fi) }) {
				return fs.SkipDir
			}
			visitedDirs = append(visitedDirs, fi)
			return nil
		}
		if !de.Type().IsRegular() && !strings.HasSuffix(path, ".torrent") {
			fi, err := fs.Stat(snapFS, path)
			switch {
			case err == nil && fi.IsDir():
				return fs.WalkDir(snapFS, path, walkFn)
			case err != nil && filepath.Ext(path) == "":
				walkErr(path, err)
			}
			return nil
		}
		// Don't need relative file path here because we did it with os.DirFS.
		name, ok := strings.CutSuffix(path, ".torrent")
		if !ok {
			return nil
		}
		// chain.toml and its siblings are not snapshot torrents: the info-hash
		// arrives over ENR and the body is fetched on demand, so adding them
		// here collides with that path.
		if name == ChainTomlFileName || strings.HasPrefix(name, "chain.v2.") ||
			strings.HasPrefix(name, "chain.ucan.") || strings.HasPrefix(name, ChainExtensionBaseName+".") {
			return nil
		}
		if isPrivate(name) {
			return nil
		}
		t, complete, new, err := d.addTorrentIfComplete(name)
		if err != nil {
			if d.cfg.ManualDataVerification && errors.Is(err, errRefusedSnapshotPath) {
				refused = append(refused, err)
			}
			d.log(log.LvlWarn, "add torrents from disk: skipping malformed torrent", "path", path, "err", err)
			return nil
		}
		if !complete {
			d.log(log.LvlDebug, "add torrents from disk: skipping incomplete torrent",
				"name", name)
			incompleteTorrents++
		}
		if new {
			newTorrents = append(newTorrents, t)
		}
		return nil
	}
	err = fs.WalkDir(snapFS, ".", walkFn)
	if len(refused) > 0 {
		err = errors.Join(append(refused, err)...)
	}
	if markerErr := d.dropPrivateTorrents(); markerErr != nil {
		err = errors.Join(err, markerErr)
	}
	return
}

func (d *Downloader) dropPrivateTorrents() error {
	marked, err := snaptype.HasPrivateMarker(d.snapDir())
	if err != nil || !marked {
		return err
	}
	d.lock.Lock()
	defer d.lock.Unlock()
	for name, t := range d.torrentsByName {
		if mi := t.Metainfo(); snaptype.IsPrivateName(name) || NamesPrivateData(snaptype.IsPrivateName, &mi) {
			d.dropPrivateTorrentLocked(name)
		}
	}
	return nil
}

func (d *Downloader) InitBackgroundLogger() {
	d.lock.Lock()
	defer d.lock.Unlock()
	if d.initedBackgroundLogger {
		return
	}
	d.initedBackgroundLogger = true
	// This go is actually intended. We hold the downloader lock but spawn also takes it. But
	// Downloader.spawn checks that the Downloader isn't closed so it's fine.
	go d.spawn(d.backgroundLogger)
}

func (d *Downloader) snapDir() string { return d.cfg.Dirs.Snap }

// SetENRUpdater sets the callback used to advertise chain.toml info-hash via discv5 ENR.
// Should be called after P2P servers are available. The stored updater
// is a shim that caches the last-emitted ChainToml struct in
// d.lastEmittedENRManifest before invoking the caller's fn — the
// defensive re-assert path in publishLocalChainTomlInner reads that
// cache to re-emit verbatim rather than reconstructing a bare struct
// that would drop AttestationHash / DomainSteps / MergeDepth.

func (d *Downloader) SetENRUpdater(fn func(enr.Manifest)) {
	d.lock.Lock()
	defer d.lock.Unlock()
	if fn == nil {
		d.enrUpdater = nil
		return
	}
	d.enrUpdater = func(ct enr.Manifest) {
		d.lock.Lock()
		d.lastEmittedENRManifest = ct
		d.lock.Unlock()
		fn(ct)
	}
}

// EnableV2PublishGate closes the chain.v2 first-publish gate:
// PublishLocalChainTomlV2 becomes a no-op until OpenV2PublishGate is
// called. Production calls this at startup and opens the gate when the
// orchestrator fires flow.InitialDownloadsComplete, so the node's first
// chain.v2 advertisement reflects a complete download set. Tests and
// non-orchestrator nodes never call it → publication is ungated.
func (d *Downloader) EnableV2PublishGate() {
	d.v2PublishGateEnabled.Store(true)
}

// OpenV2PublishGate opens the gate closed by EnableV2PublishGate.
// Idempotent; a no-op if the gate was never enabled.
func (d *Downloader) OpenV2PublishGate() {
	d.v2PublishGateOpen.Store(true)
}

// SetManifestSelfCheck installs the producer-side self-check callback
// used by RollingV2Publisher.Publish to validate each generation
// before any file is written. Wired from outside this package (which
// can't import snapshotsync due to a cycle), typically from
// node-construction code that has access to both downloader and
// snapshotsync.CheckOwnAdvertisement. Pass nil to disable (default).
func (d *Downloader) SetManifestSelfCheck(fn ManifestSelfCheckFn) {
	d.lock.Lock()
	defer d.lock.Unlock()
	d.manifestSelfCheck = fn
}

// SetContentUCANMinter installs the producer-side Content UCAN minting
// callback used by RollingV2Publisher.Publish to mint each
// generation's chain.v2.<enr-fp>.<seq>.ucan sidecar. Wired from
// outside this package (which holds the node's secp256k1 key
// material), typically at node startup. Pass nil to disable (default).
func (d *Downloader) SetContentUCANMinter(fn ContentUCANMinterFn) {
	d.lock.Lock()
	defer d.lock.Unlock()
	d.contentMinter = fn
}

// SetOnManifestDiscoveryComplete installs the callback fired at most
// once per Downloader lifetime — at the same moment the
// manifestReady channel is closed (first successful P2P manifest
// discovery+download+apply cycle). The component-layer BindBus wires
// this to publish flow.ManifestDiscoveryComplete on the storage event
// bus so subscribers see the signal as a typed event in addition to
// the channel close. Pass nil to disable (default).
func (d *Downloader) SetOnManifestDiscoveryComplete(fn func()) {
	d.lock.Lock()
	defer d.lock.Unlock()
	d.onManifestDiscoveryComplete = fn
}

// SetDelegationSource installs the producer-side proof-bundle source used
// by RollingV2Publisher.Publish to pair each generation with the chain a
// consumer walks to a trust root. Wired at node startup from
// snapshotauth.BundleSource. Pass nil to disable (default; V2-only
// publication, manifests carry no AuthorityUCANHash).
// ReplacementHandler is asked to replace the named file with the bytes the
// given info-hash names, by staging and verifying them and swapping them in
// by rename. It is called off the downloader's lock and must not block.
type ReplacementHandler func(name string, want metainfo.Hash)

// SetReplacementHandler installs the callback that replaces a file whose
// local bytes back no metainfo. It runs off the downloader's lock and must
// not block.
func (d *Downloader) SetReplacementHandler(fn ReplacementHandler) {
	d.lock.Lock()
	defer d.lock.Unlock()
	d.replacementHandler = fn
}

func (d *Downloader) SetDelegationSource(src DelegationSource) {
	d.lock.Lock()
	defer d.lock.Unlock()
	d.delegationSource = src
}

// SetIdentityLogSource installs the producer-side SCID log source whose
// info-hash every published manifest stamps into IdentityLogHash.
func (d *Downloader) SetIdentityLogSource(src IdentityLogSource) {
	d.lock.Lock()
	defer d.lock.Unlock()
	d.identityLogSource = src
}

// SetChainIdentity installs the chain-identity fields stamped into every
// chain.v2 manifest generation. Compute via BuildChainIdentity from the
// chain config + genesis hash + genesis time. Call once at node startup
// after the chain config is available; passing an empty genesisFork
// disables stamping (the manifest carries no identity, legacy
// behaviour). See docs/plans/20260522-fork-identification-impl.md.
func (d *Downloader) SetChainIdentity(genesisFork string, forks []ForkActivation) {
	d.lock.Lock()
	defer d.lock.Unlock()
	d.chainIdentityGenesisFork = genesisFork
	d.chainIdentityForks = forks
}

// SetForkCutBlock configures the fork-publisher post-cut-only filter
// (see RollingV2Publisher.SetForkCutBlock). Production wires this from
// backend.go when chain.Config.Parent is non-empty; the cutBlock is the
// fork's divergence point. Zero is the root-chain default (no filter).
// stepToBlock is the parent's step→block mapping at cut; empty map
// drops state files conservatively, which is the right semantics for a
// fork publisher's first generations.
func (d *Downloader) SetForkCutBlock(cutBlock uint64, stepToBlock StepToBlock) {
	d.lock.Lock()
	defer d.lock.Unlock()
	d.forkCutBlock = cutBlock
	d.forkStepToBlock = stepToBlock
}

// SetRetentionFloor configures the prune-window floor in step units the
// V2 publisher applies before writing each generation. Minimal-mode
// callers wire this from the storage component's view of what's
// actually held (smallest live Coverage[0]); a full-history publisher
// leaves it zero.
func (d *Downloader) SetRetentionFloor(floor uint64) {
	d.lock.Lock()
	defer d.lock.Unlock()
	d.retentionFloor = floor
}

// SetParentSection installs the manifest [parent] section a fork
// publisher stamps onto every emitted manifest. Wired from backend.go
// at startup when chain.Config.Parent != "". Nil clears (root chain
// default).
func (d *Downloader) SetParentSection(section *ParentSection) {
	d.lock.Lock()
	defer d.lock.Unlock()
	d.parentSection = section
}

// SetSelfIP records this node's externally-advertised IP. Production
// wiring keeps it fresh from the discv5 ENR. Passing nil clears it.
// Also forwards to the TorrentPeerManager so the same-host loopback
// fallback applies to general torrent-peer connections too — not just
// the per-fetch peer-sidecar path.
func (d *Downloader) SetSelfIP(ip net.IP) {
	d.lock.Lock()
	d.selfIP = ip
	pm := d.peerManager.Load()
	d.lock.Unlock()
	if pm != nil {
		pm.SetSelfIP(ip)
	}
}

// SetSelfENRFingerprint records this node's ENR fingerprint — 16
// lowercase hex chars (the first 8 bytes of the discv5 node ID).
// Production wiring calls this once P2P is up; RollingV2Publisher reads
// it to name per-node advertisements chain.v2.<enr-fp>.<seq>.toml.
func (d *Downloader) SetSelfENRFingerprint(fp string) {
	d.lock.Lock()
	d.selfENRFP = fp
	d.lock.Unlock()
}

// SelfENRFingerprint returns this node's ENR fingerprint, or "" if not
// yet set (P2P not up).
func (d *Downloader) SelfENRFingerprint() string {
	d.lock.RLock()
	defer d.lock.RUnlock()
	return d.selfENRFP
}

// SelfIP returns this node's externally-advertised IP, or nil if not
// yet known. The peer-sidecar fetch uses it to spot same-host peers.
func (d *Downloader) SelfIP() net.IP {
	d.lock.RLock()
	defer d.lock.RUnlock()
	return d.selfIP
}

// PublishLocalChainToml generates chain.toml from local torrents + preverified registry,
// builds its .torrent, and advertises the info-hash via ENR with AuthoritativeBlocks/KnownBlocks
// derived from the preverified registry's ExpectBlocks.
// It also adds the chain.toml torrent to the client for seeding so other nodes can download it.
//
// PublishLocalChainToml coalesces concurrent callers onto a single
// in-flight publish; late arrivals set publishPending and the running
// publish loops once more so the latest state ships.
// It also schedules seeding so other nodes can download the manifest.
func (d *Downloader) PublishLocalChainToml() error {
	d.publishStateMu.Lock()
	if d.publishRunning {
		// Another publish is in flight; record that we want a
		// follow-up so it doesn't miss our changes, then return.
		d.publishPending = true
		d.publishStateMu.Unlock()
		return nil
	}
	d.publishRunning = true
	d.publishStateMu.Unlock()

	var firstErr error
	for {
		err := d.publishLocalChainTomlInner()
		if firstErr == nil {
			firstErr = err
		}

		d.publishStateMu.Lock()
		if !d.publishPending {
			d.publishRunning = false
			d.publishStateMu.Unlock()
			return firstErr
		}
		// Another publish was requested while this one ran. Reset
		// the flag and loop so the next iteration captures changes
		// the running one missed.
		d.publishPending = false
		d.publishStateMu.Unlock()
	}
}

// publishLocalChainTomlInner is the actual chain.toml regeneration
// body. The exported PublishLocalChainToml wraps this with the
// single-flight + pending-follow-up coordination so concurrent
// callers don't queue, and one final pass runs to capture any
// state-changes that happened during a previous pass.
func (d *Downloader) publishLocalChainTomlInner() error {
	d.lock.RLock()
	inv := d.inventory
	d.lock.RUnlock()
	if inv == nil {
		return nil
	}
	if !d.shouldPublish(inv) {
		return nil
	}
	if err := d.PublishLocalChainTomlV2(inv); err != nil {
		d.logger.Warn("[chaintoml] publish failed", "err", err)
	}

	if !d.chainTomlSeedPending.CompareAndSwap(false, true) {
		return nil
	}
	if !d.spawn(func() {
		if err := d.seedChainTomlTorrent(); err != nil {
			d.logger.Debug("[chaintoml] could not seed chain.toml torrent", "err", err)
		}
	}) {
		d.chainTomlSeedPending.Store(false)
	}
	return nil
}

// shouldPublish reports whether the set a publish would describe differs from
// the one the last publish described, recording the new set when it does.
//
// OnFilesChange fires every slot and most slots change no file. A generation
// is named by a hash of its own content, so an unchanged set reproduces the
// same sidecar at the same info-hash; what the repeat costs is the work of
// getting there, which re-reads every .torrent in the snapshot directories.
//
// A set still missing a torrent hash always answers true: the hash is read off
// disk by the publish itself, so there is something left to pick up.
func (d *Downloader) shouldPublish(inv *storagesnapshot.Inventory) bool {
	if !d.v2PublishCanShip() {
		return true
	}
	fp, complete := publishInputsFingerprint(inv, d.ownTorrentNames())
	if !complete {
		return true
	}
	d.lock.Lock()
	defer d.lock.Unlock()
	if d.lastPublishInputs == fp {
		return false
	}
	d.lastPublishInputs = fp
	return true
}

// v2PublishCanShip reports whether a V2 publish would reach the wire.
//
// First-publish gate: while enabled and not yet open, hold back the chain.v2
// advertisement — the node is still completing its initial download set. See
// docs/plans/20260522-publisher-startup-preflight.md. And the publisher names
// advertisements chain.v2.<enr-fp>.<seq>.toml, so without a fingerprint
// RollingV2Publisher.Publish errors.
//
// A set seen while this is false was never advertised, so shouldPublish must
// not record it as published.
func (d *Downloader) v2PublishCanShip() bool {
	if d.v2PublishGateEnabled.Load() && !d.v2PublishGateOpen.Load() {
		return false
	}
	return d.SelfENRFingerprint() != ""
}

// ownTorrentNames is the servable set by name. The manifest is filtered down
// to it, so a file becoming servable changes the generation even when the
// inventory did not move.
func (d *Downloader) ownTorrentNames() []string {
	own := d.ownTorrents()
	names := make([]string, 0, len(own))
	for _, t := range own {
		names = append(names, torrentSnapshotName(t))
	}
	return names
}

// publishInputsFingerprint digests what a publish would describe: every local
// file entry in full, plus the servable names the manifest is filtered to.
// complete is false while any file still lacks a torrent hash.
//
// Whole entries, not chosen fields. What reaches the manifest is not only
// which files exist: a file becoming advertisable, a trust promotion and a
// stamped anchor each change the generation while leaving every name and hash
// alone, and a field added later would be missed by any list written today.
// A needless republish costs one pass; a missed one withholds data.
func publishInputsFingerprint(inv *storagesnapshot.Inventory, servable []string) (fp [32]byte, complete bool) {
	if inv == nil {
		return fp, false
	}
	files := inv.AllLocalFiles()
	lines := make([]string, 0, len(files)+len(servable))
	complete = true
	for _, e := range files {
		if e == nil {
			continue
		}
		if e.TorrentHash == ([20]byte{}) {
			complete = false
		}
		lines = append(lines, fmt.Sprintf("f %+v", *e))
	}
	for _, name := range servable {
		lines = append(lines, "s "+name)
	}
	slices.Sort(lines)
	h := sha256.New()
	for _, l := range lines {
		h.Write([]byte(l))
		h.Write([]byte{0})
	}
	copy(fp[:], h.Sum(nil))
	return fp, complete
}

// servableCount is how many of our files the torrent client can currently
// serve, and so how many the next advertisement can carry.
func (d *Downloader) servableCount() int {
	return len(d.ownTorrents())
}

// republishOnServableGrowth advertises the set once the torrent client can
// serve more of it than last time.
//
// Only servable files are advertised, and a node that bootstrapped from
// preverified holds a complete set for minutes before the client finishes
// registering it — after the startup publishes have already run. Without this
// the node stays silent until it builds a file of its own, which is a step
// boundary away and unrelated to when it became able to serve.
func (d *Downloader) republishOnServableGrowth() {
	servable := d.servableCount()
	d.lock.Lock()
	grew := servable > d.lastServableCount
	d.lastServableCount = servable
	d.lock.Unlock()
	if !grew {
		return
	}
	if err := d.PublishLocalChainToml(); err != nil {
		d.logger.Debug("[chaintoml] publish after servable set grew", "servable", servable, "err", err)
	}
}

// seedChainTomlTorrent adds the chain.toml torrent to the client for seeding.
func (d *Downloader) seedChainTomlTorrent() error {
	d.chainTomlTorrentLock.Lock()
	defer d.chainTomlTorrentLock.Unlock()
	// Clear before loading so later publications can queue another task with updated metadata.
	d.chainTomlSeedPending.Store(false)

	d.lock.RLock()
	defer d.lock.RUnlock()
	if err := d.ctx.Err(); err != nil {
		return err
	}

	spec, err := d.torrentFS.LoadByName(ChainTomlFileName)
	if err != nil {
		return fmt.Errorf("loading chain.toml torrent: %w", err)
	}
	t, _, err := d.torrentClient.AddTorrentSpec(spec)
	if err != nil {
		return fmt.Errorf("adding chain.toml torrent: %w", err)
	}
	// Verify we have the data and can seed it.
	if !t.Complete().Bool() {
		t.DownloadAll()
	}
	return nil
}

// SetInventory wires the storage component's inventory so that every
// PublishLocalChainToml call also emits a V2 chain.v2.<seq>.toml
// sidecar. Call once after Storage.Initialize.
func (d *Downloader) SetInventory(inv *storagesnapshot.Inventory) {
	d.lock.Lock()
	defer d.lock.Unlock()
	d.inventory = inv
}

// SetOnPeerWithChainTomlDiscovered installs the callback the discovery
// loop fires whenever it finds a peer advertising a manifest ENR
// entry. Production wiring uses this to (re-)publish sentry.PeerConnected
// for that peer so manifest_exchange can fetch its V2 manifest.
func (d *Downloader) SetOnPeerWithChainTomlDiscovered(fn func(*ChainTomlPeer)) {
	d.lock.Lock()
	defer d.lock.Unlock()
	d.onPeerWithChainTomlDiscovered = fn
}

// PublishLocalChainTomlV2 emits the next chain.v2.<seq>.toml generation
// from the supplied inventory and updates the ENR ChainToml entry to
// the V2 info-hash. Required so consumers running the V2 manifest
// exchange path (manifest_exchange.Provider → flow.PeerManifestReceived
// → orchestrator → InitialStateReady) can fetch a peer manifest by
// its V2 sidecar info-hash. Without this, peers' ENRs only point to
// the legacy chain.toml info-hash whose torrent is named "chain.toml"
// (V1) and manifest_exchange rejects with "not a chain.v2.<seq>.toml
// sidecar".
//
// nil-safe: no-ops with nil inventory or nil downloader.
func (d *Downloader) PublishLocalChainTomlV2(inv *storagesnapshot.Inventory) error {
	if d == nil || inv == nil {
		return nil
	}
	if !d.v2PublishCanShip() {
		return nil
	}
	d.lock.RLock()
	updater := d.enrUpdater
	d.lock.RUnlock()
	authoritativeBlocks := uint64(0)
	if cfg, known := snapcfg.KnownCfg(d.cfg.ChainName); known {
		authoritativeBlocks = cfg.ExpectBlocks
	}
	// Wire the rolling publisher to this Downloader so the new
	// chain.v2.<seq>.toml sidecar is added to the live torrent client
	// for seeding (AddNewSeedableFile). The free PublishChainTomlV2
	// helper passes a nil downloader — fine for tests, but in
	// production it would leave the sidecar on disk + advertised in the
	// ENR yet unseeded, so peers' GotInfo on its infohash never fires.
	pub, err := NewRollingV2Publisher(d.snapDir(), d.torrentFS, d)
	if err != nil {
		return fmt.Errorf("publishing chain.toml.v2: %w", err)
	}
	pub.SetContentRootIndex(d.ContentRootIndex())
	// Wire the producer-side self-check + Content UCAN minter +
	// Authority UCAN source (if configured externally). The self-check
	// fail-loud halts the publish (caller logs Warn; node continues
	// running); the content minter produces the
	// chain.v2.<enr-fp>.<seq>.ucan attestation; the delegation source
	// pairs the Authority UCAN. See
	// docs/plans/20260520-chaintoml-ucan-flow-spec.md.
	d.lock.RLock()
	selfCheck := d.manifestSelfCheck
	contentMinter := d.contentMinter
	delegationSource := d.delegationSource
	identityLogSource := d.identityLogSource
	chainIdentityGenesisFork := d.chainIdentityGenesisFork
	chainIdentityForks := d.chainIdentityForks
	forkCutBlock := d.forkCutBlock
	forkStepToBlock := d.forkStepToBlock
	retentionFloor := d.retentionFloor
	parentSection := d.parentSection
	d.lock.RUnlock()
	if selfCheck != nil {
		pub.SetSelfCheck(selfCheck)
	}
	if contentMinter != nil {
		pub.SetContentUCANMinter(contentMinter)
	}
	if delegationSource != nil {
		pub.SetDelegationSource(delegationSource)
	}
	if identityLogSource != nil {
		pub.SetIdentityLogSource(identityLogSource)
	}
	if chainIdentityGenesisFork != "" {
		pub.SetChainIdentity(chainIdentityGenesisFork, chainIdentityForks)
	}
	if forkCutBlock > 0 {
		pub.SetForkCutBlock(forkCutBlock, forkStepToBlock)
	}
	if retentionFloor > 0 {
		pub.SetRetentionFloor(retentionFloor)
	}
	// Validate before advertise: sample the torrent client's loaded
	// info-hashes at publish time so the manifest never lists a file
	// this node cannot serve. V1 has had this gate since the rule was
	// written; see FilterManifestByServable for why the inventory alone
	// is not sufficient.
	pub.SetServableSource(func() map[metainfo.Hash]struct{} {
		own := d.ownTorrents()
		if own == nil {
			return nil
		}
		servable := make(map[metainfo.Hash]struct{}, len(own))
		for _, t := range own {
			servable[t.InfoHash()] = struct{}{}
		}
		return servable
	})
	if parentSection != nil {
		pub.SetParentSection(parentSection)
	}
	// Re-seed the generations a fresh publisher recovered from disk
	// (see RollingV2Publisher.ResumeSeeding), once.
	d.resumeSeedingOnce.Do(func() {
		if rerr := pub.ResumeSeeding(context.Background()); rerr != nil {
			d.log(log.LvlWarn, "resume-seeding retained chain.v2 generations failed", "err", rerr)
		}
	})
	d.giveResidencyCarry(pub)
	hash, err := pub.Publish(context.Background(), inv, authoritativeBlocks, updater)
	if err != nil {
		return fmt.Errorf("publishing chain.toml.v2: %w", err)
	}
	d.takeResidencyCarry(pub)
	d.startResidencyLoop()
	d.lock.Lock()
	changed := hash != d.lastV2InfoHash
	d.lastV2InfoHash = hash
	d.lock.Unlock()
	// Publish runs per slot while the generation changes only when a file
	// becomes servable, so an Info line per call would read as a stream of
	// generations that never happened.
	if changed {
		d.logger.Info("[chaintoml] published v2 manifest", "infoHash", hash.HexString())
	} else {
		d.logger.Debug("[chaintoml] republished v2 manifest unchanged", "infoHash", hash.HexString())
	}

	// Canary: if the inventory has Local files but the manifest we just
	// wrote is essentially empty ("version = 2" is 12 bytes), something
	// upstream lost the torrent hashes — that's the gap-D2 failure mode
	// and it silently starves every V2 consumer. Surface it loudly
	// rather than letting consumers infer it from a 12-byte fetch.
	if genID, ok := pub.LatestGenID(); ok && d.localInventoryFileCount(inv) > 0 {
		p := filepath.Join(d.snapDir(), ChainTomlV2FileName(d.SelfENRFingerprint(), genID))
		if fi, statErr := os.Stat(p); statErr == nil && fi.Size() < 32 {
			d.logger.Warn("[chaintoml] published an effectively empty v2 manifest while the inventory has local files — torrent hashes missing?",
				"file", filepath.Base(p), "bytes", fi.Size())
		}
	}
	return nil
}

// localInventoryFileCount counts FileEntries the inventory marks Local
// across the state domains + block/meta/salt/caplin sets. Used only by
// the empty-manifest canary; cheap enough for the content-change-gated
// publish path.
func (d *Downloader) localInventoryFileCount(inv *storagesnapshot.Inventory) int {
	if inv == nil {
		return 0
	}
	n := 0
	count := func(es []*storagesnapshot.FileEntry) {
		for _, e := range es {
			if e != nil && e.Local {
				n++
			}
		}
	}
	for _, dom := range inv.Domains() {
		count(inv.LocalFiles(dom))
	}
	count(inv.BlockFiles())
	count(inv.MetaFiles())
	count(inv.SaltFiles())
	count(inv.CaplinFiles())
	return n
}

// SetNodeSourceFn sets a lazy resolver for the P2P node source.
// The function is called each discovery iteration, returning nil if P2P isn't ready yet.
func (d *Downloader) SetNodeSourceFn(fn func() NodeSource) {
	d.lock.Lock()
	defer d.lock.Unlock()
	d.nodeSourceFn = fn
}

// SetTrackerPermit supplies the answer to "may this node be one of our
// trackers", which only the trust layer can give. Until it is set nothing is
// permitted, so a node without a gate announces to no discovered tracker.
func (d *Downloader) SetTrackerPermit(permit TrackerPermit) {
	d.lock.Lock()
	defer d.lock.Unlock()
	d.trackerPermit = permit
}

func (d *Downloader) trackerPermitFn() TrackerPermit {
	d.lock.RLock()
	defer d.lock.RUnlock()
	return d.trackerPermit
}

// EnableP2PManifest enables P2P manifest mode. When enabled, the snapshot stage
// will wait for the first chain.toml discovery before building download requests.
func (d *Downloader) EnableP2PManifest() {
	d.manifestReady = make(chan struct{})
}

// ManifestReady returns a channel that is closed after the first successful P2P
// manifest discovery. Returns nil if P2P manifest mode is not enabled.
func (d *Downloader) ManifestReady() <-chan struct{} {
	return d.manifestReady
}

// StartChainTomlDiscovery launches the background chain.toml discovery loop.
// It discovers chain.toml from P2P peers and either merges new entries (acquiring mode)
// or verifies against local entries (verify mode after initial sync).
func (d *Downloader) StartChainTomlDiscovery(ctx context.Context, networkName string) {
	d.wg.Go(func() {
		d.chainTomlDiscoveryLoop(ctx, networkName)
	})
}

// StartTorrentPeerManager launches the background torrent peer manager that
// synchronizes torrent peers with the DevP2P peer set. It does not run when the
// client does not dial peers: its reachability check would dial them anyway.
func (d *Downloader) StartTorrentPeerManager(ctx context.Context) {
	d.lock.RLock()
	fn := d.nodeSourceFn
	d.lock.RUnlock()

	if fn == nil || !d.cfg.ClientConfig.DialForPeerConns {
		return
	}

	pm := NewTorrentPeerManager(d.torrentClient, fn, d.logger)
	pm.trackerPermit = d.trackerPermitFn
	d.peerManager.Store(pm)
	d.wg.Go(func() {
		pm.Run(ctx)
	})
}

// preverified.toml is written once the initial snapshot set completes, pinning the local hash set.
// Read on every call: the snapshot stage writes the file mid-run, and from that moment local data
// must be kept.
// nodeEstablished reports whether this node's own record vouches for a name.
// The storage orchestrator owns that record and the inventory is where it keeps
// it, so a name this node advertises, holds indexed, or built is not the
// manifest's to replace — a divergence there belongs to the replacement path,
// which stages and renames, rather than to a discard that leaves a hole. A name
// the record does not vouch for falls back to the phase marker, the only record
// a node without the orchestrator has.
func (d *Downloader) nodeEstablished(name string) (bool, error) {
	if inv := d.inventory; inv != nil {
		key := filepath.Base(filepath.ToSlash(name))
		if state, ok := inv.LifecycleState(key); ok && state >= storagesnapshot.LifecycleIndexed {
			return true, nil
		}
		if entry, ok := inv.GetByName(key); ok && entry.ProducedBy.Built() {
			return true, nil
		}
	}
	return d.initialDownloadComplete()
}

func (d *Downloader) initialDownloadComplete() (bool, error) {
	complete, err := dir.FileExist(d.cfg.Dirs.PreverifiedPath())
	if err != nil {
		return false, fmt.Errorf("checking %v: %w", d.cfg.Dirs.PreverifiedPath(), err)
	}
	return complete, nil
}

func (d *Downloader) snapshotDataSizesMatch(info *metainfo.Info) bool {
	for f := range info.UpvertedFilesIter() {
		pathParts := append([]string{info.BestName()}, f.BestPath()...)
		slashPath := path.Join(pathParts...)
		expectedLength := f.Length
		// Technically this works, we're preemptively handling multifile torrents here.
		fp := d.filePathForName(slashPath)
		fi, err := os.Stat(fp)
		if err != nil {
			return false
		}
		if fi.Size() != expectedLength {
			return false
		}
	}
	return true
}

// Log the names of torrents missing metainfo. We can pass a level in to scale the urgency of the
// situation.
func (d *Downloader) logNoMetadata(lvl log.Lvl, torrents []snapshot) {
	noMetadata := make([]string, 0, len(torrents))

	for _, ps := range torrents {
		t, ok := d.resolveSnapshotTorrent(ps)
		if !ok {
			// Don't report missing metainfo, because we haven't even added it yet.
			continue
		}
		if t.Info() != nil {
			continue
		}
		noMetadata = append(noMetadata, ps.Name)
	}

	if len(noMetadata) == 0 {
		return
	}
	amount := len(noMetadata)
	if len(noMetadata) > 5 {
		noMetadata = append(noMetadata[:5], "...")
	}
	d.log(lvl, "No metadata yet", "files", amount, "list", noMetadata)
}

// resolveSnapshotTorrent resolves a requested snapshot to its live torrent: by
// the requested infohash, or by name for a same-name torrent retained under a
// different infohash, which never resolves by the requested hash.
func (d *Downloader) resolveSnapshotTorrent(ps snapshot) (*torrent.Torrent, bool) {
	if t, ok := d.torrentClient.Torrent(ps.InfoHash); ok {
		return t, true
	}
	d.lock.RLock()
	t, ok := d.torrentsByName[ps.Name]
	d.lock.RUnlock()
	return t, ok
}

// We take preverifiedSnapshot because it's convenient. We want to log torrents that potentially
// aren't initialized yet.
func (d *Downloader) newStats(prevStats AggStats, torrents []snapshot) AggStats {
	peers := make(map[torrent.PeerID]struct{}, 16)
	stats := prevStats

	// Call these methods outside `lock` critical section, because they have own locks with contention.
	connStats := d.torrentClient.Stats()

	stats.BytesUpload = uint64(connStats.BytesWrittenData.Int64())
	stats.BytesHashed = uint64(connStats.BytesHashed.Int64())
	stats.BytesDownload = uint64(connStats.BytesReadData.Int64())
	stats.ClientWebseedBytesDownload = uint64(connStats.WebSeeds.BytesReadData.Int64())
	stats.PeerConnBytesDownload = uint64(connStats.PeerConns.BytesReadData.Int64())

	stats.BytesCompleted = 0
	stats.BytesTotal, stats.ConnectionsTotal, stats.MetadataReady = 0, 0, 0
	stats.TorrentsCompleted = 0
	stats.NumTorrents = len(torrents)

	for _, ps := range torrents {
		t, ok := d.resolveSnapshotTorrent(ps)
		if !ok {
			// Don't report missing metainfo, because we haven't even added it yet.
			continue
		}
		if t.Info() == nil {
			continue
		}

		stats.BytesCompleted += uint64(t.BytesCompleted())
		torrentComplete := t.Complete().Bool()
		stats.MetadataReady++

		// call methods once - to reduce internal mutex contention
		peersOfThisFile := t.PeerConns()

		tLen := t.Length()

		if torrentComplete {
			stats.TorrentsCompleted++
		}

		stats.BytesTotal += uint64(tLen)

		for _, peer := range peersOfThisFile {
			stats.ConnectionsTotal++
			peers[peer.PeerID] = struct{}{}
		}
	}

	stats.When = time.Now()
	interval := stats.When.Sub(prevStats.When)
	calculateRate := func(counter func(*AggStats) uint64, rate func(*AggStats) *uint64) {
		*rate(&stats) = calculateRate(counter(&stats), counter(&prevStats), interval)
	}
	calculateRate(func(s *AggStats) uint64 { return s.BytesDownload }, func(s *AggStats) *uint64 { return &s.DownloadRate })
	calculateRate(func(s *AggStats) uint64 { return s.BytesHashed }, func(s *AggStats) *uint64 { return &s.HashRate })
	calculateRate(func(s *AggStats) uint64 { return s.BytesFlushed }, func(s *AggStats) *uint64 { return &s.FlushRate })
	calculateRate(func(s *AggStats) uint64 { return s.BytesUpload }, func(s *AggStats) *uint64 { return &s.UploadRate })
	calculateRate(func(s *AggStats) uint64 { return s.BytesCompleted }, func(s *AggStats) *uint64 { return &s.CompletionRate })
	calculateRate(func(s *AggStats) uint64 { return s.ClientWebseedBytesDownload }, func(s *AggStats) *uint64 { return &s.ClientWebseedBytesDownloadRate })
	calculateRate(func(s *AggStats) uint64 { return s.PeerConnBytesDownload }, func(s *AggStats) *uint64 { return &s.PeerConnBytesDownloadRate })

	stats.PeersUnique = int32(len(peers))
	stats.FilesTotal = len(torrents)

	return stats
}

// calculateRate returns the byte rate between two cumulative counters over interval.
func calculateRate(current, previous uint64, interval time.Duration) uint64 {
	if interval == 0 {
		return math.MaxUint64
	}
	if current > previous {
		// Well shit I was overflowing uint64, switching to float.
		return uint64(float64(current-previous) / interval.Seconds())
	}
	// TODO: Probably assert and find out what is wrong.
	return 0
}

// Check all loaded torrents by forcing a new verification then checking if the client considers
// them complete. If whitelist is not empty, torrents are verified if their name contains any
// whitelist entry as a prefix, suffix, or total match. TODO: This is too coupled to cmd/Downloader.
func (d *Downloader) VerifyData(
	ctx context.Context,
	whiteList []string,
	failFast bool,
) error {
	var totalBytes int64
	allTorrents := d.ownTorrents()
	toVerify := make([]*torrent.Torrent, 0, len(allTorrents))
	for _, t := range allTorrents {
		if t.Info() == nil {
			return fmt.Errorf("%v: missing torrent info", t.Name())
		}
		if len(whiteList) > 0 {
			name := snapshotFileName(t.Info())
			exactOrPartialMatch := slices.ContainsFunc(whiteList, func(s string) bool {
				return name == s || strings.HasSuffix(name, s) || strings.HasPrefix(name, s)
			})
			if !exactOrPartialMatch {
				continue
			}
		}
		toVerify = append(toVerify, t)
		totalBytes += t.Length()
	}

	d.log(log.LvlInfo, "Verify start")
	defer d.log(log.LvlInfo, "Verify done", "files", len(toVerify), "whiteList", whiteList)

	var (
		verifiedBytes  atomic.Int64
		completedFiles atomic.Uint64
	)

	if failFast {
		var completedBytes atomic.Uint64
		g, ctx := errgroup.WithContext(ctx)

		{
			logEvery := time.NewTicker(10 * time.Second)
			defer logEvery.Stop()
			go func() {
				for {
					select {
					case <-ctx.Done():
						return
					case <-logEvery.C:
						d.log(
							log.LvlInfo, "Verify",
							"progress", fmt.Sprintf("%.2f%%", 100*float64(completedBytes.Load())/float64(totalBytes)),
							"files", fmt.Sprintf("%d/%d", completedFiles.Load(), len(toVerify)),
							"sz_gib", completedBytes.Load()>>30,
						)
					}
				}
			}()
		}

		// torrent lib internally limiting amount of hashers per file
		// set limit here just to make load predictable, not to control Disk/CPU consumption
		g.SetLimit(runtime.GOMAXPROCS(-1) * 4)
		for _, t := range toVerify {
			g.Go(func() error {
				defer completedFiles.Add(1)
				return VerifyFileFailFast(ctx, t, d.snapDir(), &completedBytes)
			})
		}

		if err := g.Wait(); err != nil {
			return err
		}
		return nil
	}

	{
		logEvery := time.NewTicker(20 * time.Second)
		// Make sure this routine stops after we return from this function.
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		defer logEvery.Stop()
		d.spawn(func() {
			for {
				// d.ctx?
				select {
				case <-ctx.Done():
					return
				case <-logEvery.C:
					d.log(
						log.LvlInfo, "Verify",
						"progress", fmt.Sprintf("%.2f%%", 100*float64(verifiedBytes.Load())/float64(totalBytes)),
						"files", fmt.Sprintf("%d/%d", completedFiles.Load(), len(toVerify)),
						// GB not GiB?
						"sz_gb", verifiedBytes.Load()>>30,
					)
				}
			}
		})
	}

	eg, ctx := errgroup.WithContext(ctx)
	// We're hashing multiple torrents and the torrent library limits hash concurrency per-torrent.
	// We trigger torrent verification ourselves to make the load more predictable. This will only
	// work if the hashing concurrency is per-torrent (which it is for now). anacrolix/torrent
	// should provide a synchronous hashing mechanism that supports v1/v2. TODO: The multiplier is
	// probably too high now that we don't iterate though pieces.
	eg.SetLimit(runtime.GOMAXPROCS(-1) * 4)
	for _, t := range toVerify {
		verifyTorrentComplete(ctx, eg, t, &verifiedBytes)
		// Technically this requires the pieces for a given torrent to be completed, but I took a
		// shortcut after I realised. I don't think it's necessary for it to be super accurate since
		// we also have a pieces counter.
		completedFiles.Add(1)
	}

	return eg.Wait()
}

// AddNewSeedableFile decides what we do depending on whether we have the .seg file or the .torrent file
// have .torrent no .seg => get .seg file from .torrent
// have .seg no .torrent => get .torrent from .seg
//
// d.lock is held across addCompleteTorrent so the map write to d.torrentsByName
// is synchronised with other callers (addPreverifiedSnapshotForDownload,
// addTorrentIfComplete) and with allActiveSnapshots' read. BuildTorrentIfNeed
// is the slow file-I/O step and runs before the lock is taken; addCompleteTorrent
// itself does another loadMetainfoFromDisk + applyMetainfo under the lock,
// matching the existing convention in addTorrentIfComplete.
func (d *Downloader) AddNewSeedableFile(ctx context.Context, name string) error {
	return d.addNewSeedableFile(ctx, name, metainfo.Hash{})
}

func (d *Downloader) addNewSeedableFile(ctx context.Context, name string, published metainfo.Hash) error {
	ff, isStateFile, ok := snaptype.ParseFileName("", name)
	if ok {
		// An unregistered caplin table name leaves ff.Type nil but populates
		// CaplinTypeString; those stay seedable by name.
		if !isStateFile && ff.Type == nil && ff.CaplinTypeString == "" {
			return fmt.Errorf("nil ptr after parsing file: %s", name)
		}
	}

	if err := checkSnapshotFilePath(d.snapDir(), d.filePathForName(name)); err != nil {
		return err
	}
	isPrivate, err := snaptype.PrivateNames(d.snapDir())
	if err != nil {
		return err
	}
	if isPrivate(name) {
		d.lock.Lock()
		defer d.lock.Unlock()
		d.dropPrivateTorrentLocked(name)
		return nil
	}

	// A file rebuilt in place keeps its name, so its sidecar survives and
	// goes on measuring bytes the file no longer holds. Nothing downstream
	// catches that on its own: BuildTorrentIfNeed declines to re-mint while
	// any sidecar exists, and the registration below is rebuilt from that
	// same stale metainfo, so the new bytes are never read.
	if describes, dErr := metainfoDescribesFile(d.snapDir(), name); dErr == nil && !describes {
		d.log(log.LvlWarn, "re-minting metainfo for a file whose content changed", "name", name)
		if err := d.torrentFS.Delete(name); err != nil {
			return fmt.Errorf("dropping stale metainfo: %w", err)
		}
	}
	// if we don't have the torrent file we build it if we have the .seg file
	_, err = BuildTorrentIfNeed(ctx, name, d.snapDir(), d.torrentFS)
	if err != nil {
		return fmt.Errorf("building metainfo for new seedable file: %w", err)
	}
	// Do NOT hold d.lock here — addCompleteTorrent takes it itself and
	// sync.Mutex is not reentrant. See the invariant comment on
	// addCompleteTorrent.
	t, isNew, err := d.addCompleteTorrent(name)
	if errors.Is(err, ErrInfoHashMismatch) {
		// The live registration describes bytes this file no longer holds, so
		// it answers peer requests against the wrong piece layout — a request
		// past the new end reads out of bounds and takes the process down.
		// Replacing it is the only way to stop that; retrying the add without
		// dropping it fails identically forever.
		d.log(log.LvlWarn, "re-registering snapshot whose content changed under it", "name", name, "err", err)
		d.lock.Lock()
		d.dropTorrentByNameLocked(name)
		d.lock.Unlock()
		t, isNew, err = d.addCompleteTorrent(name)
	}
	if err != nil {
		return fmt.Errorf("adding torrent: %w", err)
	}
	// addTorrent starts every torrent with DisallowDataUpload, so a seedable file
	// that never reaches afterAdd is registered and still cannot upload a byte.
	// AddTorrentsFromDisk runs afterAdd over its own new torrents; this is the
	// other path that adds one.
	if isNew {
		d.afterAdd(t)
	}
	return nil
}

func (d *Downloader) loadMetainfoFromDisk(name string) (mi *metainfo.MetaInfo, err error) {
	miPath := d.metainfoFilePathForName(name)
	return metainfo.LoadFromFile(miPath)
}

// Loads metainfo from disk. Returns Some metainfo if it's valid, None if it is missing. An invalid
// metainfo is returned as an error and left on disk.
func (d *Downloader) maybeLoadMetainfoFromDisk(name string) (localMetainfo g.Option[*metainfo.MetaInfo], err error) {
	miPath := d.metainfoFilePathForName(name)
	mi, err := metainfo.LoadFromFile(miPath)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			err = nil
		}
		return
	}
	localMetainfo.Set(mi)
	return
}

func (d *Downloader) webSeedUrlStrs() iter.Seq[string] {
	return slices.Values(d.webSeedUrls())
}

// sortItemsLatestFirst orders the download batch so files for higher
// step ranges are added to the torrent client FIRST. The torrent
// client parallelizes downloads, but the order we add torrents
// affects when each starts fetching — getting the latest-step
// torrents in first gives them a head-start, which matters for
// time-to-tip (per docs/plans/20260502-min-time-to-tip-target.md:
// phase 0 = order + trigger, not gating set).
//
// Sort key: (IsMinimum desc, ToStep desc, FromStep desc). The
// IsMinimum tier prioritises files that constitute a step's minimum
// publishable subset (headers+index for blocks, domain primary +
// accessor for state) — see docs/plans/20260504-step-and-minimum-
// unified.md. Within each minimum/extras tier, latest steps come
// first. Items the parser can't understand go to the end with their
// relative order preserved (sort is stable). Common cause of
// unparseable: chain metadata files like erigondb.toml, salt-*.txt
// — these are tiny and don't dominate time-to-tip regardless of when
// they're added.
func sortItemsLatestFirst(items []preverifiedSnapshot) {
	sort.SliceStable(items, func(i, j int) bool {
		iInfo, _, iOk := snaptype.ParseFileName("", items[i].Name)
		jInfo, _, jOk := snaptype.ParseFileName("", items[j].Name)
		switch {
		case !iOk && !jOk:
			return false // both unparseable; preserve relative order
		case !iOk:
			return false // unparseable goes to end
		case !jOk:
			return true // parseable comes before unparseable
		}
		// Minimum-first within parseable items. The IsMinimum
		// classification is name-pattern-based and shared with the
		// lifecycle's per-step batch validation — one source of truth.
		iMin := storagesnapshot.IsMinimumByName(items[i].Name)
		jMin := storagesnapshot.IsMinimumByName(items[j].Name)
		if iMin != jMin {
			return iMin // minimum files come before extras
		}
		switch {
		case iInfo.To != jInfo.To:
			return iInfo.To > jInfo.To // higher To = more recent first
		default:
			return iInfo.From > jInfo.From // tiebreak by From descending
		}
	})
}

// Download the provided snapshots in their entirety. No consumers should do this asynchronously.
// Logging is bound specific and bound to the lifetime of the call. Target is a name for what we're
// syncing.
func (d *Downloader) DownloadSnapshots(ctx context.Context, items []preverifiedSnapshot, target string) (err error) {
	d.downloadBatchLock.Lock()
	defer d.downloadBatchLock.Unlock()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	// Latest-first ordering: sort the batch by step descending so recent
	// files have their downloads INITIATED first. The torrent client
	// downloads in parallel once added; getting recent torrents into the
	// client first gives them a head-start. Per docs/plans/20260502-app-
	// integration-completion.md §5d. Items unparseable by snaptype go
	// to the end of the batch (lowest initiation priority); their
	// relative order is preserved.
	sortItemsLatestFirst(items)
	wait, err := d.startSnapshotsDownload(ctx, items, target)
	if err != nil {
		return
	}
	if err = wait(ctx); err != nil {
		return
	}

	// After downloads complete, regenerate chain.toml with all available torrents.
	// Only republish when P2P manifest mode is opt-in (matches the gate in backend.go);
	// manifestReady is non-nil iff EnableP2PManifest was called by the backend.
	if d.manifestReady != nil {
		if pubErr := d.PublishLocalChainToml(); pubErr != nil {
			d.logger.Warn("[Downloader] failed to publish chain.toml after download", "err", pubErr)
		}
	}
	return
}

// Starts downloading, returns a function to wait for completion. Wait or err are returned. Wait
// must be called, even with an expired Context in order to clean up resources.
func (d *Downloader) startSnapshotsDownload(
	ctx context.Context,
	items []preverifiedSnapshot,
	target string,
) (wait func(context.Context) error, err error) {
	// Before we start logging the download, this will block/sleep the idle logger.
	d.incDownloadRequests()
	batch := downloadBatch{
		d: d,
	}
	g.MakeSliceWithCap(&batch.torrents, len(items))
	g.MakeChanWithLen(&batch.afterTasks, len(items))
	var batchCtx context.Context
	batchCtx, batch.cancel = context.WithCancelCause(d.ctx)
	batch.seedCtx, batch.seedCancel = context.WithCancelCause(d.ctx)

	batch.all.Go(func() {
		d.logDownload(
			batchCtx,
			items,
			target,
			func() log.Lvl {
				if batch.finishedMetadataTasks.Load() {
					// If we've finished synchronously fetching webseeds directly, then missing
					// metainfos are a potential problem: We must now rely on fetching metainfo from
					// peers, which usually indicates there's an issue with webseeds.
					return log.LvlWarn
				} else {
					// We used to log this at info. There's a warning for each failed webseed fetch,
					// and then only after that's all done does it become interesting.
					return log.LvlDebug
				}
			},
		)
	})

	defer func() {
		if err != nil {
			err = batch.end(ctx, err)
		}
	}()
	err = batch.addAllItems(ctx, items)
	wait = batch.wait
	return
}

func (d *Downloader) incDownloadRequests() {
	d.activeDownloadRequestsLock.Lock()
	d.activeDownloadRequests++
	d.activeDownloadRequestsLock.Unlock()
}

func (d *Downloader) decDownloadRequests() {
	d.activeDownloadRequestsLock.Lock()
	defer d.activeDownloadRequestsLock.Unlock()
	d.activeDownloadRequests--
	if d.activeDownloadRequests == 0 {
		d.zeroActiveDownloadRequests.Broadcast()
	}
}

// Returns all torrents, with names, because if a Torrent info isn't available, we can't just yank
// the name from there.
//
// Takes d.lock.RLock to read d.torrentsByName — concurrent map iteration races
// with writes from addTorrent (e.g. AddNewSeedableFile → addCompleteTorrent
// while backgroundLogging runs in its own goroutine). The "no active download
// requests" check in the caller is racy: activeDownloadRequests can flip from
// 0 to 1 between the check and the map read.
func (d *Downloader) allActiveSnapshots() (ret []snapshot) {
	d.lock.RLock()
	defer d.lock.RUnlock()
	for name, t := range d.torrentsByName {
		ret = append(ret, snapshot{
			Name:     name,
			InfoHash: t.InfoHash(),
		})
	}
	return
}

func (d *Downloader) backgroundLogger() {
	ctx := d.ctx
	for ctx.Err() == nil {
		d.activeDownloadRequestsLock.Lock()
		for d.activeDownloadRequests > 0 {
			// This goes to zero when Downloader closes, so we won't get stuck.
			d.zeroActiveDownloadRequests.Wait()
		}
		d.activeDownloadRequestsLock.Unlock()
		d.backgroundLogging(ctx)
	}
}

func (d *Downloader) backgroundLogging(ctx context.Context) {
	// Reset stats when we start background logging.
	stats := d.newStats(AggStats{}, d.allActiveSnapshots())
	interval := time.Minute
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(interval):
			interval = min(interval*2, 5*time.Minute)
		}
		// Ensure no download requests start while we log, it looks spammy in the logs.
		d.activeDownloadRequestsLock.Lock()
		if d.activeDownloadRequests > 0 {
			d.activeDownloadRequestsLock.Unlock()
			return
		}
		allActiveSnapshots := d.allActiveSnapshots()
		if d.logger.Enabled(ctx, log.LvlDebug) {
			stats = d.newStats(stats, allActiveSnapshots)
			// Flexibility to add seeding and warn on unexpected behaviour in torrent client here. We
			// should probably change the status message if downloading but nobody is actively waiting
			// on sync. We can also report seeding if we see upload activity and everything is synced.
			d.logStatsInner(log.LvlDebug, stats, "Idle", nil, false)
		}
		// There are missing torrent infos but nobody is waiting on a download request to complete.
		// Let me (anacrolix) know why this should happen.
		d.logNoMetadata(log.LvlError, allActiveSnapshots)
		d.activeDownloadRequestsLock.Unlock()
	}
}

// We take preverifiedSnapshot because it's convenient. We want to log torrents that potentially
// aren't initialized yet.
func (d *Downloader) logDownload(
	ctx context.Context,
	ts []preverifiedSnapshot,
	target string,
	getNoMetadataLvl func() log.Lvl,
) {
	startTime := time.Now()
	stats := d.newStats(AggStats{}, ts)

	// Log initial sync stats immediately so the user sees that a download has started.
	// Don't log "No metadata yet" on the first pass — metadata tasks haven't had time to
	// complete, so it would always fire and produce noisy (and potentially duplicate) output
	// when sequential download batches each start their own logging goroutine.
	stats = d.newStats(stats, ts)
	d.storeStats(stats)
	d.logSyncStats(startTime, stats, target)

	interval := time.Second
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(interval):
		}
		stats = d.newStats(stats, ts)
		d.storeStats(stats)
		d.logSyncStats(startTime, stats, target)
		d.logNoMetadata(getNoMetadataLvl(), ts)
		interval = min(interval*2, 15*time.Second)
	}
}

// testStartSingleDownloadNoWait Starts a snapshot download bug doesn't care about waiting.
func (d *Downloader) testStartSingleDownload(
	ctx context.Context,
	infoHash metainfo.Hash,
	name string,
) (func(context.Context) error, error) {
	return d.startSnapshotsDownload(ctx, []preverifiedSnapshot{
		{infoHash, name},
	}, "testing")
}

// testStartSingleDownloadNoWait Starts a snapshot download bug doesn't care about waiting.
func (d *Downloader) testStartSingleDownloadNoWait(
	ctx context.Context,
	infoHash metainfo.Hash,
	name string,
) error {
	wait, err := d.startSnapshotsDownload(ctx, []preverifiedSnapshot{
		{infoHash, name},
	}, "testing")
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancelCause(ctx)
	die := errors.New("testStartSingleDownloadNoWait")
	cancel(die)
	err = wait(ctx)
	if errors.Is(err, die) {
		err = nil
	}
	return err
}

// Discards data so a download can't reuse it. Only legal while the initial download is
// incomplete: after that the local files are what this node built or restored, and nothing may
// remove them.
func (d *Downloader) invalidateData(name snapshotName, preverifiedInfoHash metainfo.Hash) (err error) {
	if err := checkSnapshotFilePath(d.snapDir(), d.filePathForName(string(name))); err != nil {
		return err
	}
	established, err := d.nodeEstablished(string(name))
	if err != nil {
		return err
	}
	if established {
		return fmt.Errorf("refusing to invalidate %q: this node established it", name)
	}
	_, ok := d.torrentClient.Torrent(preverifiedInfoHash)
	// Torrent in use, bad idea to proceed. This shouldn't happen since we should have found
	// the existing name earlier.
	panicif.True(ok)
	// Unlink rather than move aside: the client downloads into "<name>.part", so parking the
	// data there hands the client its inode and the new bytes land in place. Readers that
	// already mapped it — the aggregator, holding accessors built for the old layout — would
	// then decode foreign bytes. Unlinking keeps their mapping valid on the detached inode
	// until they reopen.
	var discarded bool
	switch rmErr := dir.RemoveFile(d.filePathForName(name)); {
	case rmErr == nil:
		discarded = true
	case !errors.Is(rmErr, os.ErrNotExist):
		return rmErr
	}
	// The metainfo hashes the bytes just discarded, so it goes with them — and
	// goes even when there were none, because a sidecar left behind condemns
	// the replacement and is itself what stops a new one being minted.
	if rmErr := d.torrentFS.Delete(string(name)); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
		return rmErr
	}
	// Accessors go only when the primary's own bytes did. Before a first
	// download there are none, and an accessor already on disk arrived by a
	// download of its own, so sweeping it would discard canonical data to make
	// way for a file that was never there.
	if !discarded {
		return nil
	}
	for _, member := range d.accessorsOf(string(name)) {
		if rmErr := dir.RemoveFile(d.filePathForName(snapshotName(member))); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
			return rmErr
		}
		if rmErr := d.torrentFS.Delete(member); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
			return rmErr
		}
		// An accessor that arrived by download owns its bytes through a
		// torrent that now reports complete over nothing. Dropping it is what
		// makes the name fetchable again; left registered, only a local
		// rebuild fills the hole, and a rebuild is not the canonical file.
		d.dropTorrentByNameLocked(member)
	}
	d.log(log.LvlWarn, "invalidated local snapshot data, will re-download",
		"name", name, "preverified", preverifiedInfoHash)
	return
}

// moveDataAside parks a file the download must not reuse, so a non-partial file of the
// right size is not mistaken for a complete one.
func (d *Downloader) moveDataAside(name snapshotName, preverifiedInfoHash metainfo.Hash) (err error) {
	from := d.filePathForName(name)
	to := d.filePathForName(name + ".part")
	if err = checkSnapshotFilePath(d.snapDir(), from); err != nil {
		return
	}
	err = os.Rename(from, to)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			err = nil
		}
		return
	}
	d.log(log.LvlWarn, "moved local snapshot data aside, will re-download",
		"name", name, "renamed_to", to, "preverified", preverifiedInfoHash)
	return
}

// accessorsOf names the accessors built from a primary. An accessor's offsets
// only mean anything against the bytes it was built from, so whatever ends a
// primary's life ends theirs.
func (d *Downloader) accessorsOf(name string) []string {
	return storagesnapshot.AccessorsOnDisk(d.snapDir(), snapshotNameKey(name))
}

// Download a preverified file. That means it has a published manifest (metainfo), and a known info
// hash. Caller is responsible for flushing missing metainfos to disk when complete.
func (d *Downloader) addPreverifiedSnapshotForDownload(
	preverifiedInfoHash metainfo.Hash,
	name string,
) (
	// None when local data wins.
	snapshotTorrent g.Option[*torrent.Torrent],
	firstDownloader bool, // First add of this Torrent that asked to download. The caller is responsible for adding download tasks.
	localMetainfo g.Option[*metainfo.MetaInfo],
	// Local data was kept and no torrent is registered for it. The caller seeds it, off d.lock:
	// deriving a metainfo hashes the whole file.
	keptLocal bool,
	err error,
) {
	// Prevent anyone else from trying to add a torrent in the meanwhile, so we can do data
	// invalidation, and identify the first downloader.
	d.lock.Lock()
	defer d.lock.Unlock()
	isPrivate, err := snaptype.PrivateNames(d.snapDir())
	if err != nil {
		return
	}
	if isPrivate(name) {
		d.dropPrivateTorrentLocked(name)
	} else if loaded, ok := d.torrentsByName[name]; ok {
		if mi := loaded.Metainfo(); len(d.rejections[loaded]) > 0 || NamesPrivateData(isPrivate, &mi) {
			d.dropTorrentLocked(name)
		}
	}
	t, ok, err := d.getExistingSnapshotTorrent(name, preverifiedInfoHash)
	if err != nil {
		// If a torrent for this name is already loaded with a different infohash, keep the
		// existing local torrent and skip the preverified download. This handles the case where
		// a node already has a valid local snapshot (e.g. re-compressed release with new hash,
		// or a file rebuilt by background recsplit) — the existing file is usable.
		//
		// NOTE: The root cause of infohash mismatches on restart (stale .torrent files loaded
		// by AddTorrentsFromDisk before initial sync runs) is tracked separately. The proper fix
		// is to run initial sync before AddTorrentsFromDisk so the preverified TOML hashes can
		// always take precedence. See: https://github.com/erigontech/erigon/issues/19435
		if existingT, nameOk := d.torrentsByName[name]; nameOk && existingT.InfoHash() != preverifiedInfoHash {
			d.log(log.LvlWarn, "snapshot already loaded with different infohash, keeping existing local torrent (preverified skipped)",
				"name", name,
				"existing_infohash", existingT.InfoHash().HexString(),
				"preverified_infohash", preverifiedInfoHash.HexString())
			if err = d.checkUnopenedSnapshotPath(existingT, name); err == nil {
				snapshotTorrent.Set(existingT)
			}
			return
		}
		return
	}
	// We can invalidate data if a torrent isn't yet loaded.
	if !ok {
		var isNew bool
		var addedTorrent g.Option[*torrent.Torrent]
		addedTorrent, isNew, localMetainfo, keptLocal, err = d.addTorrentForPreverifiedSnapshot(preverifiedInfoHash, name, isPrivate)
		if err != nil || !addedTorrent.Ok {
			return
		}
		panicif.False(isNew)
		t = addedTorrent.Value
	} else if err = d.checkUnopenedSnapshotPath(t, name); err != nil {
		return
	}
	g.MakeMapIfNil(&d.downloads)
	firstDownloader = !g.MapInsert(d.downloads, t, struct{}{}).Ok
	snapshotTorrent.Set(t)
	return
}

func (d *Downloader) checkUnopenedSnapshotPath(t *torrent.Torrent, name string) error {
	if t.Info() != nil {
		return nil
	}
	return checkSnapshotFilePath(d.snapDir(), d.filePathForName(name))
}

func (d *Downloader) addTorrentForPreverifiedSnapshot(
	preverifiedInfoHash metainfo.Hash,
	name string,
	isPrivate func(string) bool,
) (
	// None when local data wins.
	addedTorrent g.Option[*torrent.Torrent],
	isNew bool,
	localMetainfo g.Option[*metainfo.MetaInfo],
	keptLocal bool,
	err error,
) {
	if isPrivate(name) {
		data := beaconSegmentName(name)
		keptLocal, err = existsInAnyVersion(d.filePathForName(data))
		if err != nil || keptLocal {
			return
		}
		if data != name {
			if err = d.moveDataAside(name, preverifiedInfoHash); err != nil {
				return
			}
		}
	}
	var download bool
	localMetainfo, download, err = d.prepareLocalDataForDownload(preverifiedInfoHash, name)
	if err != nil || !download {
		keptLocal = err == nil
		return
	}
	if !isPrivate(name) && localMetainfo.Ok && NamesPrivateData(isPrivate, localMetainfo.Value) {
		err = fmt.Errorf("refusing %s: it names private Caplin data", d.metainfoFilePathForName(name))
		return
	}
	t, isNew, err := d.addTorrent(name, preverifiedInfoHash)
	if err != nil {
		return
	}
	addedTorrent.Set(t)
	return
}

// Reports whether the preverified download should go ahead. Data that backs no matching metainfo is
// invalidated, but only while the manifest is still authoritative.
func (d *Downloader) prepareLocalDataForDownload(
	preverifiedInfoHash metainfo.Hash,
	name string,
) (
	localMetainfo g.Option[*metainfo.MetaInfo],
	download bool,
	err error,
) {
	// A path that is not a regular file is refused before anything decides what
	// to do with the bytes behind it: keeping, seeding and invalidating all act
	// on the link's target.
	if err := checkSnapshotFilePath(d.snapDir(), d.filePathForName(name)); err != nil {
		return localMetainfo, false, err
	}
	// An unreadable metainfo is logged and then treated as missing: it says nothing about the data.
	localMetainfo, loadErr := d.maybeLoadMetainfoFromDisk(name)
	if loadErr != nil {
		d.log(log.LvlWarn, "error loading metainfo from disk", "err", loadErr, "name", name)
	}
	localMetainfoUnbacked := false
	// A metainfo that disagrees with the manifest is a verdict on the data. One
	// that is merely absent is not: the seeder mints them asynchronously, which
	// is why OnValidation pauses on the same absence instead of condemning the
	// file.
	contradicted := false
	if localMetainfo.Ok {
		localInfoHash := localMetainfo.Value.HashInfoBytes()
		if localInfoHash == preverifiedInfoHash {
			return localMetainfo, true, nil
		}
		d.log(log.LvlWarn, "preverified snapshot hash has changed",
			"preverified", preverifiedInfoHash,
			"local", localInfoHash,
			"name", name)
		info, infoErr := localMetainfo.Value.UnmarshalInfo()
		if infoErr != nil {
			d.log(log.LvlWarn, "error unmarshalling local metainfo", "err", infoErr, "name", name)
		}
		localMetainfoUnbacked = infoErr == nil && !d.snapshotDataSizesMatch(&info)
		contradicted = true
		// Forget the metainfo we loaded, it's wrong (probably changed hash but not name...)
		localMetainfo.SetNone()
	} else {
		d.log(log.LvlDebug, "snapshot metainfo missing", "name", name)
	}

	established, err := d.nodeEstablished(name)
	if err != nil {
		return localMetainfo, false, err
	}
	if established {
		// Local data outranks the manifest from here on: keep whatever we have, download the rest.
		exists, err := d.snapshotDataExists(name)
		if err != nil {
			return localMetainfo, false, err
		}
		if !exists {
			return localMetainfo, true, nil
		}
		if localMetainfoUnbacked {
			// The data backs neither manifest, so it has to be replaced — but
			// not here. Handing it to the client completes the file in place,
			// truncating an inode the aggregator may have mapped. The handler
			// fetches the wanted bytes elsewhere, verifies them, and swaps
			// them in by rename, which is how a local merge replaces a file.
			d.log(log.LvlWarn, "local snapshot does not match its own metainfo, replacing",
				"name", name)
			if d.replacementHandler != nil {
				go d.replacementHandler(name, preverifiedInfoHash)
			}
			return localMetainfo, false, nil
		}
		d.log(log.LvlWarn, "keeping local snapshot, skipping preverified download", "name", name)
		return localMetainfo, false, nil
	}

	if !contradicted {
		// Nothing has judged these bytes yet. Keep them and let the caller seed
		// them: that derives the metainfo this pass lacked, so the next one
		// decides on evidence rather than on silence.
		exists, err := d.snapshotDataExists(name)
		if err != nil {
			return localMetainfo, false, err
		}
		if exists {
			return localMetainfo, false, nil
		}
	}

	if err := d.invalidateData(name, preverifiedInfoHash); err != nil {
		return localMetainfo, false, fmt.Errorf("invalidating old snapshot data: %w", err)
	}
	return localMetainfo, true, nil
}

// seedKeptSnapshot registers a kept local snapshot so it is seeded, deriving the metainfo when
// none is on disk. Must run without d.lock: addCompleteTorrent takes it and the lock is not
// reentrant, so calling this under it deadlocks. Deriving also hashes the whole file. A ctx-caused
// failure is returned but not logged; the batch counts those into one drop total.
func (d *Downloader) seedKeptSnapshot(ctx context.Context, name string) error {
	if err := d.removeMalformedMetainfo(name); err != nil {
		d.log(log.LvlWarn, "cannot remove malformed metainfo", "err", err, "name", name)
		return err
	}
	err := d.AddNewSeedableFile(ctx, name)
	if err != nil && ctx.Err() == nil {
		d.log(log.LvlWarn, "cannot seed kept local snapshot", "err", err, "name", name)
	}
	return err
}

// BuildTorrentIfNeed only checks that the .torrent path exists, so metainfo that cannot be parsed
// suppresses the derivation the kept data would otherwise supply.
func (d *Downloader) removeMalformedMetainfo(name string) error {
	name, err := ensureCantLeaveDir(name, d.snapDir())
	if err != nil {
		return err
	}
	removed, err := d.torrentFS.DeleteMalformed(d.metainfoFilePathForName(name))
	if err != nil {
		return err
	}
	if removed {
		d.log(log.LvlWarn, "removed malformed metainfo, deriving a new one from kept data", "name", name)
	}
	return nil
}

func (d *Downloader) snapshotDataExists(name string) (bool, error) {
	exists, err := dir.FileExist(d.filePathForName(name))
	if err != nil {
		return false, fmt.Errorf("checking snapshot data for %q: %w", name, err)
	}
	return exists, nil
}

func (d *Downloader) addedFirstDownloader(
	ctx context.Context,
	t *torrent.Torrent,
	localMetainfo g.Option[*metainfo.MetaInfo],
	name string,
	infoHash metainfo.Hash,
) (afterAdd func()) {
	// Try again, we would have invalidated data for changed infohashes now.
	fetchedFromWebseed := false
	if !localMetainfo.Ok {
		mi, err := d.fetchMetainfoFromWebseeds(ctx, name, infoHash)
		if err == nil {
			localMetainfo.Set(mi)
			fetchedFromWebseed = true
		} else if !errors.Is(err, context.Canceled) {
			d.log(log.LvlWarn, "error fetching metainfo from webseeds", "err", err, "name", name, "infohash", infoHash)
		}
	}

	if localMetainfo.Ok {
		// Good case: We have a metainfo with the right infohash, either just fetched from a
		// webseed, or it was cached on disk.
		err := d.applyMetainfo(localMetainfo.Value, t)
		if err != nil {
			d.log(log.LvlError, "error applying metainfo", "err", err, "name", name)
		}
	}

	// Defer these actions to not compete with downloading metainfos directly from webseed first.
	if t.Info() == nil {
		return func() { d.afterAddForDownloadMissingMetainfo(t, name) }
	} else {
		afterAdd := func() { d.afterAddForDownloadHadMetainfo(t) }
		if fetchedFromWebseed {
			// Persist the .torrent sidecar only once the payload
			// arrives. Metainfo cached on disk from a prior run
			// already has its sidecar and needs no further save.
			return func() {
				afterAdd()
				d.spawn(func() { d.waitAndSaveMetainfoOnComplete(t) })
			}
		}
		return afterAdd
	}
}

func (d *Downloader) addTorrentFromMetainfo(
	mi *metainfo.MetaInfo,
	name string,
	infoHash metainfo.Hash,
) (
	t *torrent.Torrent,
	new bool,
	err error,
) {
	t, new, err = d.addTorrent(name, infoHash)
	if err != nil {
		return
	}
	err = d.applyMetainfo(mi, t)
	return
}

func (d *Downloader) applyMetainfo(
	mi *metainfo.MetaInfo,
	t *torrent.Torrent,
) (
	err error,
) {
	err = t.SetInfoBytes(mi.InfoBytes)
	if err != nil {
		return
	}
	// The only field which can be verified, and isn't erigon-wide configuration (for now).
	for _, layerErr := range t.AddPieceLayers(mi.PieceLayers) {
		d.logger.Warn("[Downloader] invalid piece layer in metainfo", "name", t.Name(), "err", layerErr)
	}
	return
}

func (d *Downloader) webseedMetainfoUrls(snapshotName string) iter.Seq[string] {
	return func(yield func(string) bool) {
		for base := range d.webSeedUrlStrs() {
			if !yield(webseedMetainfoUrl(base, snapshotName)) {
				return
			}
		}
	}
}

// fetchMetainfoFromWebseeds returns the fetched metainfo without
// persisting it to disk. Persisting happens only after the payload
// download completes (see waitAndSaveMetainfoOnComplete), so a
// mid-flight abort leaves no orphan .torrent sidecar behind.
func (d *Downloader) fetchMetainfoFromWebseeds(ctx context.Context, name string, ih metainfo.Hash) (mi *metainfo.MetaInfo, err error) {
	err = errors.New("no webseed urls")
	var buf bytes.Buffer
	for base := range d.webSeedUrlStrs() {
		buf.Reset()
		var got metainfo.MetaInfo
		var w io.Writer = &buf
		got, err = GetMetainfoFromWebseed(ctx, base, name, d.metainfoHttpClient, w)
		if err != nil {
			d.log(log.LvlDebug, "error fetching metainfo from webseed", "err", err, "name", name, "webseed", base)
			// Whither error?
			continue
		}
		actualIh := got.HashInfoBytes()
		if actualIh != ih {
			// Mirrors are offered as a set and hold whatever generation they
			// were filled with, so a mismatch means this one does not have the
			// file asked for, not that anything is wrong.
			err = fmt.Errorf("webseed %q holds another %q: wanted %v, got %v", base, name, ih, actualIh)
			d.log(log.LvlDebug, "webseed infohash mismatch",
				"expected", ih,
				"actual", actualIh,
				"name", name,
				"webseed", base)
			continue
		}
		return &got, nil
	}
	err = fmt.Errorf("all webseed urls failed. last error: %w", err)
	return nil, err
}

// waitAndSaveMetainfoOnComplete blocks until t completes downloading
// its payload, then persists its metainfo to disk. Exits without
// writing if t closes first (Delete, shutdown, filter change). The
// invariant "sidecar exists iff payload complete" holds regardless
// of which write path (webseed fetch, delayed-got-info) queued it.
func (d *Downloader) waitAndSaveMetainfoOnComplete(t *torrent.Torrent) {
	select {
	case <-t.Closed():
		return
	case <-t.Complete().On():
	}
	if err := d.persistMetainfo(t); err != nil {
		d.log(log.LvlWarn, "error saving metainfo post-complete",
			"name", t.Name(),
			"infohash", t.InfoHash(),
			"err", err)
	}
}

// persistMetainfo writes a completed torrent's metainfo unless it is already
// on disk. A download is reported finished only after this, because what
// follows verifies the file against that metainfo.
func (d *Downloader) persistMetainfo(t *torrent.Torrent) error {
	d.lock.RLock()
	defer d.lock.RUnlock()
	select {
	case <-t.Closed():
		return nil
	default:
	}
	if err := d.saveMetainfoFromTorrent(t); err != nil && !errors.Is(err, fs.ErrExist) {
		return err
	}
	return nil
}

func webseedMetainfoUrl(webseedUrlBase, snapshotName string) string {
	return webseedUrlBase + snapshotName + ".torrent"
}

func GetMetainfoFromWebseed(
	ctx context.Context,
	webseedUrlBase string,
	name string,
	httpClient *http.Client,
	w io.Writer, // Receives the serialized metainfo
) (
	mi metainfo.MetaInfo,
	err error,
) {
	url := webseedMetainfoUrl(webseedUrlBase, name)
	defer func() {
		if err != nil {
			err = fmt.Errorf("fetching from %q: %w", url, err)
		}
	}()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		err = fmt.Errorf("unexpected http response status code: %v", resp.StatusCode)
		return
	}
	tr := io.TeeReader(resp.Body, w)
	dec := bencode.NewDecoder(tr)
	err = dec.Decode(&mi)
	if err != nil {
		err = fmt.Errorf("decoding metainfo response body: %w", err)
		return
	}
	// Do we want dec.ReadEOF here? Answer: Yes. If we get a response that replies incorrectly with
	// valid bencoding and then more stuff we're doing the wrong thing.
	err = dec.ReadEOF()
	return
}

// Add a torrent with a known info hash. Either someone else made it, or it was on disk. This might
// be two functions now, the infoHashHint is getting a bit heavy.
func (d *Downloader) addTorrentIfComplete(
	name string,
) (t *torrent.Torrent, complete, new bool, err error) {
	d.lock.Lock()
	defer d.lock.Unlock()
	mi, err := d.loadMetainfoFromDisk(name)
	if err != nil {
		err = fmt.Errorf("loading metainfo from disk: %w", err)
		return
	}
	info, err := mi.UnmarshalInfo()
	if err != nil {
		err = fmt.Errorf("unmarshalling info from metainfo: %w", err)
		return
	}
	if !d.snapshotDataSizesMatch(&info) {
		err = nil
		return
	}
	if infoName, err := ensureCantLeaveDir(info.Name, d.snapDir()); err == nil {
		if infoName = path.Clean(infoName); infoName != name {
			walked, walkedErr := os.Stat(d.metainfoFilePathForName(name))
			named, namedErr := os.Stat(d.metainfoFilePathForName(infoName))
			if walkedErr == nil && namedErr == nil && os.SameFile(walked, named) {
				name = infoName
			}
		}
	}
	t, new, err = d.addCompleteTorrentFromMetainfo(name, mi)
	complete = err == nil
	return
}

// Add a complete snapshot file. The metainfo .torrent file should be present alongside.
func (d *Downloader) addCompleteTorrent(
	name string,
) (t *torrent.Torrent, new bool, err error) {
	mi, err := d.loadMetainfoFromDisk(name)
	if err != nil {
		err = fmt.Errorf("loading metainfo from disk: %w", err)
		return
	}
	// Hold d.lock only for the torrentsByName mutation, like the download add paths do,
	// so it cannot race allActiveSnapshots' iteration (which holds only RLock). This is
	// the sole caller path that reaches addTorrent without the caller already holding it.
	d.lock.Lock()
	defer d.lock.Unlock()
	return d.addCompleteTorrentFromMetainfo(name, mi)
}

func (d *Downloader) addCompleteTorrentFromMetainfo(
	name string,
	mi *metainfo.MetaInfo,
) (t *torrent.Torrent, new bool, err error) {
	isPrivate, err := snaptype.PrivateNames(d.snapDir())
	if err != nil {
		return
	}
	if NamesPrivateData(isPrivate, mi) {
		d.dropTorrentLocked(name)
		return
	}
	t, new, err = d.addTorrentFromMetainfo(mi, name, mi.HashInfoBytes())
	if err != nil {
		return
	}
	if !d.cfg.VerifyTorrentData && !d.cfg.ManualDataVerification && !t.Complete().Bool() {
		d.log(log.LvlWarn, "expected completed snapshot but torrent client disagrees",
			"snapshot name", name,
			"infohash", t.InfoHash())
	}
	return
}

func (d *Downloader) saveMetainfoFromTorrent(t *torrent.Torrent) error {
	mi := t.Metainfo()
	mi.AnnounceList = Trackers
	// This checks for existence last I checked, which isn't really what we want.
	created, err := d.torrentFS.Create(t.Info().Name, &mi)
	if err == nil && !created {
		err = fs.ErrExist
	}
	if err != nil {
		return fmt.Errorf("error creating metainfo file: %w", err)
	}
	return nil
}

func SeedableFiles(dirs datadir.Dirs, chainName string, all bool) ([]string, error) {
	isPrivate, err := snaptype.PrivateNames(dirs.Snap)
	if err != nil {
		return nil, err
	}
	files, err := seedableSegmentFiles(dirs.Snap, chainName, all)
	if err != nil {
		return nil, fmt.Errorf("seedableSegmentFiles: %w", err)
	}
	l1, err := seedableStateFilesBySubDir(dirs.Snap, "idx", all)
	if err != nil {
		return nil, err
	}
	l2, err := seedableStateFilesBySubDir(dirs.Snap, "history", all)
	if err != nil {
		return nil, err
	}
	l3, err := seedableStateFilesBySubDir(dirs.Snap, "domain", all)
	if err != nil {
		return nil, err
	}
	var l4, l5 []string
	if all {
		l4, err = seedableStateFilesBySubDir(dirs.Snap, "accessor", all)
		if err != nil {
			return nil, err
		}
	}
	// check if dirs.SnapCaplin exists
	if _, err := os.Stat(dirs.SnapCaplin); !os.IsNotExist(err) {
		l5, err = seedableSegmentFiles(dirs.SnapCaplin, chainName, all)
		if err != nil {
			return nil, err
		}
	}

	return slices.DeleteFunc(slices.Concat(files, l1, l2, l3, l4, l5), isPrivate), nil
}

func (d *Downloader) Close() {
	d.log(log.LvlInfo, "Stopping", "files", len(d.torrentClient.Torrents()))
	d.lockingClose()
	d.wg.Wait()
	// Post-close disk sweep: any .torrent metainfo sidecar without a
	// primary payload on disk is an orphan the running downloader
	// couldn't complete (peer stall, filter change, aborted mid-add).
	// Distributable-datadir invariant requires the stopped state to be
	// orphan-free, so remove them here rather than leaving them for a
	// next-boot sweep that would inflate the disk image handed off to
	// consumers of a stopped-erigon datadir.
	removed, err := sweepOrphanTorrentSidecars(d.snapDir())
	if err != nil {
		d.log(log.LvlWarn, "close: orphan torrent sidecar sweep encountered errors", "err", err)
	}
	if removed > 0 {
		d.log(log.LvlInfo, "close: removed orphan torrent sidecars", "count", removed)
	}
	writeCleanShutdownMarker(d.snapDir())
	d.log(log.LvlInfo, "Stopped")
}

// sweepOrphanTorrentSidecars walks snapDir and removes every .torrent
// file whose stripped-suffix primary payload does not exist on disk.
// Returns the count of removed sidecars and joins any per-file walk
// errors (walking continues past individual errors). Never removes
// files that don't end in .torrent; never traverses symlinks outside
// snapDir.
func sweepOrphanTorrentSidecars(snapDir string) (removed int, err error) {
	walkErr := filepath.WalkDir(snapDir, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			err = errors.Join(err, walkErr)
			return nil
		}
		if entry.IsDir() {
			return nil
		}
		if !strings.HasSuffix(entry.Name(), ".torrent") {
			return nil
		}
		primary := strings.TrimSuffix(path, ".torrent")
		if _, statErr := os.Stat(primary); statErr == nil {
			return nil
		} else if !errors.Is(statErr, fs.ErrNotExist) {
			err = errors.Join(err, statErr)
			return nil
		}
		if rmErr := dir.RemoveFile(path); rmErr != nil && !errors.Is(rmErr, fs.ErrNotExist) {
			err = errors.Join(err, rmErr)
			return nil
		}
		removed++
		return nil
	})
	if walkErr != nil {
		err = errors.Join(err, walkErr)
	}
	return removed, err
}

func (d *Downloader) lockingClose() {
	d.lock.Lock()
	defer d.lock.Unlock()
	d.stop()
	d.log(log.LvlDebug, "Closing torrents")
	d.torrentClient.Close()
	if d.swarmSocket != nil {
		if err := d.swarmSocket.Close(); err != nil {
			d.log(log.LvlWarn, "Error closing the swarm socket", "err", err)
		}
	}
	if d.publicSocket != nil {
		if err := d.publicSocket.Close(); err != nil {
			d.log(log.LvlWarn, "Error closing the public socket", "err", err)
		}
	}
	if err := d.torrentStorage.Close(); err != nil {
		d.log(log.LvlWarn, "Error closing torrent storage", "err", err)
	}
}

func (d *Downloader) PeerID() []byte {
	peerID := d.torrentClient.PeerID()
	return peerID[:]
}

func (d *Downloader) TorrentClient() *torrent.Client { return d.torrentClient }

// TorrentFS is where this node renders and reads its .torrent sidecars.
//
// Callers that publish take this one rather than building their own: it
// carries the tracker policy this node was configured with, and a second
// instance would quietly announce to the defaults.
func (d *Downloader) TorrentFS() *AtomicTorrentFS { return d.torrentFS }

// publicTrackersFor is the tracker list this node stamps on the torrents it
// renders.
//
// A closed swarm gets none: announcing there tells whoever runs those trackers
// every info-hash this node holds, and on a private chain those name its
// state. It is the same disclosure that keeps the DHT off, and the swarm still
// finds its own trackers from the records its peers publish. NoPublicTrackers
// asks for the same on an open swarm.
func publicTrackersFor(cfg *downloadercfg.Cfg) [][]string {
	if cfg != nil && (cfg.SwarmAuth || cfg.NoPublicTrackers) {
		return nil
	}
	return Trackers
}

// SwarmSocket is an authenticated transport the torrent client reaches peers
// over in place of its own sockets.
type SwarmSocket interface {
	torrent.Listener
	torrent.Dialer
	io.Closer
}

// AttachSwarmSocket gives the torrent client its only way in and out.
//
// It arrives after the client because this node's identity is settled later.
// Until then the client holds no socket at all, so there is no window in
// which it could serve ungated.
func (d *Downloader) AttachSwarmSocket(s SwarmSocket) {
	d.lock.Lock()
	d.swarmSocket = s
	d.lock.Unlock()
	d.torrentClient.AddDialer(s)
	d.torrentClient.AddListener(s)
}

// AttachPublicSocket adds a socket for the torrents anyone may have, beside a
// closed swarm's own.
func (d *Downloader) AttachPublicSocket(s SwarmSocket) {
	d.lock.Lock()
	d.publicSocket = s
	d.lock.Unlock()
	d.torrentClient.AddDialer(s)
	d.torrentClient.AddListener(s)
}

// TorrentPort returns the local port the torrent client is listening on.
func (d *Downloader) TorrentPort() int { return d.torrentClient.LocalPort() }

// For the downloader only.
func openMdbx(
	ctx context.Context,
	dbDir string,
	writeMap bool,
) (
	db kv.RwDB,
	err error,
) {
	dbCfg := mdbx.New(dbcfg.DownloaderDB, log.New()).
		WithTableCfg(func(defaultBuckets kv.TableCfg) kv.TableCfg { return kv.DownloaderTablesCfg }).
		GrowthStep(16 * datasize.MB).
		MapSize(16 * datasize.GB).
		PageSize(4 * datasize.KB).
		RoTxsLimiter(concurrent.NewSemaphore(9_000)).
		Path(dbDir).
		WriteMap(writeMap)
	return dbCfg.Open(ctx)
}

type regularFilesStorage struct {
	storage.ClientImplCloser
	dir      string
	name     string
	rejected chan error
}

func snapshotFilePath(opts storage.FilePathMakerOpts) string {
	var parts []string
	if name := opts.Info.BestName(); name != metainfo.NoName {
		parts = append(parts, name)
	}
	return filepath.Join(append(parts, opts.File.BestPath()...)...)
}

func NamesPrivateData(isPrivate func(string) bool, mi *metainfo.MetaInfo) bool {
	info, err := mi.UnmarshalInfo()
	if err != nil {
		return false
	}
	for f := range info.UpvertedFilesIter() {
		if isPrivate(snapshotFilePath(storage.FilePathMakerOpts{Info: &info, File: &f})) {
			return true
		}
	}
	return false
}

func beaconSegmentName(name string) string {
	if base, isIndex := strings.CutSuffix(name, ".idx"); isIndex {
		return base + ".seg"
	}
	return name
}

func existsInAnyVersion(path string) (bool, error) {
	if exists, err := dir.FileExist(path); err != nil || exists {
		return exists, err
	}
	want, _, ok := snaptype.ParseFileName("", filepath.Base(path))
	if !ok || want.Type == nil {
		return false, nil
	}
	entries, err := os.ReadDir(filepath.Dir(path))
	if err != nil {
		return false, err
	}
	for _, entry := range entries {
		if !entry.Type().IsRegular() {
			continue
		}
		file, _, ok := snaptype.ParseFileName("", entry.Name())
		if !ok || file.Ext != ".seg" || file.Type == nil {
			continue
		}
		if file.From <= want.From && file.To >= want.To && file.Type.Enum() == want.Type.Enum() {
			return true, nil
		}
	}
	return false, nil
}

func (s regularFilesStorage) OpenTorrent(ctx context.Context, info *metainfo.Info, infoHash metainfo.Hash) (_ storage.TorrentImpl, err error) {
	defer func() {
		if err != nil {
			select {
			case s.rejected <- err:
			default:
			}
			return
		}
		select {
		case <-s.rejected:
		default:
		}
	}()
	isPrivate, err := snaptype.PrivateNames(s.dir)
	if err != nil {
		return storage.TorrentImpl{}, err
	}
	for f := range info.UpvertedFilesIter() {
		p := filepath.Join(s.dir, snapshotFilePath(storage.FilePathMakerOpts{Info: info, File: &f}))
		if err := checkSnapshotFilePath(s.dir, p); err != nil {
			return storage.TorrentImpl{}, err
		}
		if !isPrivate(p) {
			continue
		}
		exists, err := dir.FileExist(p)
		if err != nil {
			return storage.TorrentImpl{}, err
		}
		if !exists && p != filepath.Join(s.dir, s.name) {
			if exists, err = existsInAnyVersion(beaconSegmentName(p)); err != nil {
				return storage.TorrentImpl{}, err
			}
		}
		if exists {
			return storage.TorrentImpl{}, fmt.Errorf("refusing to open private Caplin file %s", p)
		}
	}
	return s.ClientImplCloser.OpenTorrent(ctx, info, infoHash)
}

func checkSnapshotFilePath(dir, p string) error {
	rel, err := filepath.Rel(dir, p)
	if err != nil {
		return err
	}
	parent := dir
	for comp := range strings.SplitSeq(rel, string(filepath.Separator)) {
		if exists, err := checkSnapshotDir(parent); err != nil || !exists {
			return err
		}
		parent = filepath.Join(parent, comp)
	}
	for _, path := range []string{p, p + ".part"} {
		fi, err := os.Lstat(path)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return fmt.Errorf("checking snapshot file %q: %w", path, err)
		}
		if !fi.Mode().IsRegular() {
			return fmt.Errorf("snapshot file %q is not a regular file: symlink its directory instead", path)
		}
	}
	return nil
}

func checkSnapshotDir(path string) (exists bool, err error) {
	fi, err := os.Lstat(path)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("checking snapshot dir %q: %w", path, err)
	}
	if !fi.IsDir() {
		fi, err = os.Stat(path)
		if err != nil {
			return false, fmt.Errorf("resolving snapshot dir symlink %q: %w", path, err)
		}
	}
	if !fi.IsDir() {
		return false, fmt.Errorf("snapshot dir %q is not a directory", path)
	}
	return true, nil
}

// This used to return the MDBX database. Instead, that's opened separately now and should be passed
// in if it's revived.
func newTorrentClient(
	snapDir string,
	cfg *torrent.ClientConfig,
) (
	m regularFilesStorage,
	torrentClient *torrent.Client,
	err error,
) {
	// Possibly File storage needs more optimization for handles, will test. Should reduce GC
	// pressure and improve scheduler handling.
	// See also: https://github.com/erigontech/erigon/pull/10074
	// We're using part-file-only piece completion. This requires hashing incomplete files at
	// start-up, but the expectation is that files should not be partial. Also managing separate
	// piece completion complicates user management of snapshots.
	m = regularFilesStorage{
		ClientImplCloser: storage.NewFileOpts(storage.NewFileClientOpts{
			ClientBaseDir:                 snapDir,
			UsePartFiles:                  g.Some(true),
			Logger:                        cfg.Slogger.With("names", "storage"),
			FilePathMaker:                 snapshotFilePath,
			FollowSymlinksOutOfTorrentDir: true,
		}),
		dir: snapDir,
	}
	cfg.DefaultStorage = m

	defer func() {
		if err != nil {
			err = errors.Join(err, m.Close())
		}
	}()

	dnsDialer := downloadercfg.NewTTLDNSDialer()
	cfg.TrackerDialContext = dnsDialer.DialContext

	torrentClient, err = torrent.NewClient(cfg)
	if err != nil {
		err = fmt.Errorf("creating torrent client: %w", err)
		return
	}

	return
}

// Moved from EthConfig to be as close to torrent client init as possible. Logs important torrent
// parameters.
func (d *Downloader) logConfig() {
	cfg := d.cfg.ClientConfig
	d.log(
		log.LvlInfo,
		"Torrent config",
		"ipv6-enabled", !cfg.DisableIPv6,
		"ipv4-enabled", !cfg.DisableIPv4,
		"download.rate", rateLimitString(torrent.EffectiveDownloadRateLimit(cfg.DownloadRateLimiter)),
		"webseed-download-rate", func() string {
			opt := d.cfg.SeparateWebseedDownloadRateLimit
			if opt.Ok {
				return rateLimitString(opt.Value)
			}
			return "shared with p2p"
		}(),
		"upload.rate", rateLimitString(cfg.UploadRateLimiter.Limit()),
		"webseed-urls", d.webSeedUrls(),
	)
}

func rateLimitString(rateLimit rate.Limit) string {
	if rateLimit == rate.Inf {
		return "∞"
	}
	// Use the same type for human-readable bytes as elsewhere.
	return datasize.ByteSize(rateLimit).String()
}

func (d *Downloader) logSyncStats(startTime time.Time, stats AggStats, target string) {
	bytesDone := stats.BytesCompleted
	remainingBytes := stats.BytesTotal - bytesDone

	var logCtx []any

	addCtx := func(ctx ...any) {
		logCtx = append(logCtx, ctx...)
	}

	addCtx(
		"eta", calculateTime(remainingBytes, stats.CompletionRate),
		"elapsed", time.Since(startTime).Truncate(time.Second).String(),
	)

	d.logStatsInner(log.LvlInfo, stats, fmt.Sprintf("Syncing %v", target), logCtx, true)
}

// TODO: Determine the message from the stats, which has everything we need to know to determine a
// good message.
func (d *Downloader) logStatsInner(
	level log.Lvl,
	stats AggStats,
	msg string,
	logCtx []any,
	zeroDownload bool, // Log if download rates are zero.
) {
	bytesDone := stats.BytesCompleted
	percentDone := float32(100) * (float32(bytesDone) / float32(stats.BytesTotal))

	haveAllMetadata := stats.MetadataReady == stats.NumTorrents

	addCtx := func(ctx ...any) {
		logCtx = append(logCtx, ctx...)
	}

	if stats.PeersUnique == 0 {
		ips := d.TorrentClient().BadPeerIPs()
		if len(ips) > 0 {
			addCtx("banned peers", len(ips))
		}
	}
	addCtx(
		"metadata", fmt.Sprintf("%d/%d", stats.MetadataReady, stats.NumTorrents),
		"files", fmt.Sprintf(
			"%d/%d",
			// For now it's 1:1 files:torrents.
			stats.TorrentsCompleted,
			stats.NumTorrents,
		),
		"data", func() string {
			if haveAllMetadata {
				return fmt.Sprintf(
					"%.2f%%,%s/%s",
					percentDone,
					common.ByteCount(bytesDone),
					common.ByteCount(stats.BytesTotal),
				)
			} else {
				return common.ByteCount(bytesDone)
			}
		}(),
		"hashing-rate", fmt.Sprintf("%s/s", common.ByteCount(stats.HashRate)),
	)

	if zeroDownload || (stats.ClientWebseedBytesDownloadRate != 0 || stats.PeerConnBytesDownloadRate != 0) {
		// If these were happening without active download requests it would be unusual.
		addCtx(
			"webseed-download", fmt.Sprintf("%s/s", common.ByteCount(stats.ClientWebseedBytesDownloadRate)),
			"peer-download", fmt.Sprintf("%s/s", common.ByteCount(stats.PeerConnBytesDownloadRate)),
		)
	}

	alloc, sys := dbg.MemUsage()

	addCtx(
		"peers", stats.PeersUnique,
		"conns", stats.ConnectionsTotal,
		"upload", fmt.Sprintf("%s/s", common.ByteCount(stats.UploadRate)),
		"alloc", common.ByteCount(alloc),
		"sys", common.ByteCount(sys),
	)

	d.log(level, msg, logCtx...)
}

func calculateTime(amountLeft, rate uint64) string {
	if rate == 0 {
		return "∞"
	}
	return time.Duration(float64(amountLeft) / float64(rate) * float64(time.Second)).Truncate(time.Second).String()
}

// Expose torrent client status to HTTP on the public/default serve mux used by GOPPROF=http, and
// the provided "debug" mux if non-nil. Only do this if you have a single instance of a Downloader.
func (d *Downloader) HandleTorrentClientStatus(debugMux *http.ServeMux) {
	h := torrentClientStatusHandler(d.torrentClient.WriteStatus)

	// This is for gopprof.
	defaultMux := http.DefaultServeMux
	defaultMux.Handle(TorrentClientStatusPath, h)
	if debugMux != nil && debugMux != defaultMux {
		debugMux.Handle(TorrentClientStatusPath, h)
	}
}

func torrentClientStatusHandler(writeStatus func(io.Writer)) http.Handler {
	return gzhttp.GzipHandler(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		// WriteStatus holds the client read lock. Collect the text before compressing or sending it.
		var status bytes.Buffer
		writeStatus(&status)
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		_, _ = status.WriteTo(w)
	}))
}

func (d *Downloader) spawn(f func()) bool {
	d.lock.Lock()
	defer d.lock.Unlock()
	if d.ctx.Err() != nil {
		return false
	}
	d.wg.Go(f)
	return true
}

// DropTorrentByName drops the torrent registered under name from the
// torrent client and clears it from the Downloader's bookkeeping, but
// leaves both the data file and the .torrent sidecar in place. Used by
// callers that re-publish a manifest in place — chain.toml.v2 grows
// over the lifetime of a node, and each republish swaps to a new
// infohash for the same on-disk filename. Without dropping the old
// registration first, addTorrent rejects the new infohash with
// "snapshot already loaded with different infohash".
//
// No-op if no torrent is registered under name.
// ComingByName reports whether this file is one the downloader is managing.
//
// Deliberately not "and has not finished yet": a torrent completes before the
// file is visible at its final path, so a completion test has a window where
// the answer is "nothing is coming" and the file is not there either. That
// window is exactly when an index build decides it is needed.
//
// Index building decides what is missing by looking at the disk, which cannot
// see that a canonical copy is in flight. A file that is coming is not
// missing, and building it anyway produces a different file under the same
// name — whichever of the two lands second is the one the node keeps.
func (d *Downloader) ComingByName(name string) bool {
	d.lock.RLock()
	defer d.lock.RUnlock()
	// Keyed by the path relative to the snapshots root, which is what a
	// torrent's own metadata name holds: bare for a top-level file,
	// subdir-prefixed for one that lives in a subdirectory.
	t, ok := d.torrentsByName[snapshotNameKey(name)]
	if !ok {
		return false
	}
	// A closed torrent delivers nothing. Callers defer to the download
	// instead of producing the file themselves, so a registration that
	// outlives its fetch leaves the name to be filled by nobody.
	select {
	case <-t.Closed():
		return false
	default:
		return true
	}
}

func (d *Downloader) DropTorrentByName(name string) {
	d.lock.Lock()
	defer d.lock.Unlock()
	d.dropTorrentByNameLocked(name)
}

func (d *Downloader) dropTorrentByNameLocked(name string) {
	t, ok := d.torrentsByName[snapshotNameKey(name)]
	if !ok {
		return
	}
	t.Drop()
	g.MustDelete(d.torrentsByName, snapshotNameKey(name))
	delete(d.downloads, t)
}

// DropRebuiltByName prepares a file whose producer rebuilt it in place —
// same name, new info-hash — to be fetched again.
//
// Beyond DropTorrentByName's registration drop this removes the metainfo
// sidecar, which otherwise still describes the previous generation and would
// be loaded in preference to the new info-hash. Removing it restores the
// "sidecar exists iff the payload is complete" invariant for a payload that
// is now stale. The data file is left for the torrent client to verify
// piece-wise against the new metainfo and refetch what differs.
func (d *Downloader) DropRebuiltByName(name string) {
	d.lock.Lock()
	defer d.lock.Unlock()
	d.dropTorrentByNameLocked(name)
	if err := dir.RemoveFile(d.metainfoFilePathForName(name)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		d.log(log.LvlWarn, "could not remove metainfo of rebuilt snapshot", "name", name, "err", err)
	}
}

// Delete - stop seeding, remove file, remove .torrent. TODO: Double check the usage of this.
func (d *Downloader) Delete(name string) error {
	name = snapshotNameKey(name)
	// The merge moves a superseded file's bytes into the merged directory
	// before reporting it deleted, so their presence is what distinguishes
	// "consolidated away" from "gone". The former stays fetchable for peers
	// still holding the previous manifest generation.
	if _, err := os.Stat(filepath.Join(d.snapDir(), snaptype.MergedDirName, filepath.FromSlash(name))); err == nil {
		return d.Supersede(name)
	}

	d.lock.Lock()
	defer d.lock.Unlock()
	// The ordering here no longer matters. As long as the .torrent file is deleted and torrent
	// dropped while the lock is held.
	err := d.torrentFS.Delete(name)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			err = nil
		}
		// Return the error, but try to remove everything from the client anyway.
	}
	// Stop seeding. Erigon will remove data-file and .torrent by self
	// But we also can delete .torrent: earlier is better (`kill -9` may come at any time)
	d.dropTorrentLocked(name)
	// Return torrent file deletion error.
	return err
}

// Supersede retires name from the canonical set without making its bytes
// unfetchable. A peer that handshaked on an earlier manifest generation
// asks for the file by info-hash, and that hash comes from the .torrent
// metadata rather than the file's location, so the torrent is re-added
// against a storage root in the merged directory — where the merge moved
// the bytes. The canonical name is dropped, so nothing advertises it.
//
// A file whose metainfo is not loaded cannot be re-registered; it is
// simply unseeded.
func (d *Downloader) Supersede(name string) error {
	name = snapshotNameKey(name)
	d.lock.Lock()
	defer d.lock.Unlock()

	t, ok := d.torrentsByName[name]
	if !ok {
		return nil
	}
	infoHash := t.InfoHash()
	infoBytes := t.Metainfo().InfoBytes

	t.Drop()
	g.MustDelete(d.torrentsByName, name)
	delete(d.downloads, t)

	if len(infoBytes) == 0 {
		return nil
	}

	opts := d.makeAddTorrentOpts(infoHash)
	opts.InfoBytes = infoBytes
	opts.Storage = storage.NewFileOpts(storage.NewFileClientOpts{
		ClientBaseDir: filepath.Join(d.snapDir(), snaptype.MergedDirName),
	})
	held, _ := d.torrentClient.AddTorrentOpt(opts)
	held.SetDisplayName(name)
	d.afterAdd(held)
	return nil
}

// Names reach the downloader both as a bare basename, from the aggregator's
// merge and unwind callbacks, and as the layout-relative path the flow and the
// publisher's torrents use. They name one file, so both must resolve to one
// path and one registration key.
func snapshotNameKey(name string) string {
	return filepath.ToSlash(storagesnapshot.RelPathForName(filepath.ToSlash(name)))
}

// dropIfPrivate removes any registration for a name this node must not offer.
// Holding the bytes in full says nothing about that: a private name is never
// seeded whether or not its download would be skipped.
func (d *Downloader) dropIfPrivate(name string) error {
	isPrivate, err := snaptype.PrivateNames(d.snapDir())
	if err != nil {
		return err
	}
	if !isPrivate(name) {
		return nil
	}
	d.lock.Lock()
	defer d.lock.Unlock()
	d.dropPrivateTorrentLocked(name)
	return nil
}

func (d *Downloader) dropTorrent(name string) {
	d.lock.Lock()
	defer d.lock.Unlock()
	d.dropTorrentLocked(name)
}

func (d *Downloader) dropPrivateTorrentLocked(name string) {
	t := d.torrentsByName[name]
	if _, downloading := d.downloads[t]; downloading && !t.Complete().Bool() && len(d.rejections[t]) == 0 {
		held, err := dir.FileExist(d.filePathForName(name))
		if err == nil && !held {
			held, err = existsInAnyVersion(d.filePathForName(beaconSegmentName(name)))
		}
		if err == nil && !held {
			return
		}
	}
	d.dropTorrentLocked(name)
}

func (d *Downloader) dropTorrentLocked(name string) {
	t, ok := d.torrentsByName[name]
	if !ok {
		return
	}
	t.Drop()
	g.MustDelete(d.torrentsByName, name)
	delete(d.rejections, t)
	delete(d.downloads, t)
}

func (d *Downloader) filePathForName(name string) string {
	return storagesnapshot.ResolveExistingPath(d.snapDir(), filepath.ToSlash(name))
}

func (d *Downloader) metainfoFilePathForName(name string) string {
	return d.filePathForName(name) + ".torrent"
}

// ErrInfoHashMismatch reports that a name is already registered under a
// different info-hash than the one being added — the file's bytes changed
// under a live registration.
var ErrInfoHashMismatch = errors.New("snapshot already loaded with different infohash")

// This does all the checks: Valid name, no overlaps on infohash and names.
func (d *Downloader) getExistingSnapshotTorrent(name string, infoHash metainfo.Hash) (t *torrent.Torrent, ok bool, err error) {
	name = snapshotNameKey(name)
	if !IsSnapNameAllowed(name) {
		err = errors.New("invalid snapshot name")
		return
	}
	t, ok = d.torrentsByName[name]
	if ok {
		if t.InfoHash() != infoHash {
			err = fmt.Errorf("%w: %v", ErrInfoHashMismatch, t.InfoHash().HexString())
		}
		return
	}
	t, ok = d.torrentClient.Torrent(infoHash)
	if ok {
		// Two legitimate non-error sources of a same-infohash-different-name
		// collision: (1) a SHA1 collision (cryptographically infeasible),
		// (2) a state-file naming-convention bump that produces the same
		// bytes under a renamed file (e.g. v1.0-accounts.0-1.kv ↔
		// v4.0-accounts.0-1000.kv per the v4.0 cutover — see
		// .claude/plans/20260526-statefile-naming-cleanup.md). Either
		// way the bytes are already loaded under the existing name;
		// surfacing both names lets the operator decide whether to rename
		// the legacy file on disk or accept the duplication.
		err = fmt.Errorf("snapshot exists with a different name: existing=%q requested=%q (possible naming-convention drift — see statefile-naming-cleanup plan)", t.Name(), name)
	}
	return
}

var errRefusedSnapshotPath = errors.New("refused snapshot path")

// Central function through which all must pass. Does name and infoHash validation (in
// getExistingSnapshotTorrent).
func (d *Downloader) addTorrent(name string, infoHash metainfo.Hash) (t *torrent.Torrent, new bool, err error) {
	name = snapshotNameKey(name)
	t, ok, err := d.getExistingSnapshotTorrent(name, infoHash)
	if err != nil || ok {
		return
	}
	if err = checkSnapshotFilePath(d.snapDir(), d.filePathForName(name)); err != nil {
		err = fmt.Errorf("%w: %w", errRefusedSnapshotPath, err)
		return
	}
	opts := d.makeAddTorrentOpts(infoHash)
	store := d.torrentStorage
	store.name = name
	store.rejected = make(chan error, 1)
	opts.Storage = store
	t, new = d.torrentClient.AddTorrentOpt(opts)
	if !new {
		return
	}
	t.SetDisplayName(name)
	g.MakeMapIfNil(&d.torrentsByName)
	g.MapMustAssignNew(d.torrentsByName, name, t)
	g.MakeMapIfNil(&d.rejections)
	d.rejections[t] = store.rejected

	// Apply any static peers configured via AddStaticPeer. Runs on every
	// new torrent so late-added static peers reach new torrents too.
	d.staticPeersMu.Lock()
	if len(d.staticPeers) > 0 {
		peers := make([]torrent.PeerInfo, len(d.staticPeers))
		copy(peers, d.staticPeers)
		d.staticPeersMu.Unlock()
		t.AddPeers(peers)
	} else {
		d.staticPeersMu.Unlock()
	}
	// Without this a torrent waits for the peer manager's next sync for its first peer.
	if pm := d.peerManager.Load(); pm != nil {
		t.AddPeers(pm.Peers())
	}
	return
}

// AddStaticPeer registers a torrent peer that will be added to every
// torrent the Downloader creates, and immediately to all torrents it
// currently has. Intended for integration tests and tightly-controlled
// deployments where peer discovery (DHT, trackers, TorrentPeerManager)
// is not usable.
func (d *Downloader) AddStaticPeer(addr torrent.PeerInfo) {
	d.staticPeersMu.Lock()
	d.staticPeers = append(d.staticPeers, addr)
	d.staticPeersMu.Unlock()

	// Apply to all current torrents immediately. Protected by the
	// torrent-client's own locking; no Downloader.lock needed because
	// AddPeers is safe to call concurrently with other torrent ops.
	for _, t := range d.torrentClient.Torrents() {
		t.AddPeers([]torrent.PeerInfo{addr})
	}
}

// StaticPeers returns a copy of the static peers registered via
// AddStaticPeer. Code that adds torrents directly to the torrent client
// (bypassing addTorrent) uses this to apply the same peer set.
func (d *Downloader) StaticPeers() []torrent.PeerInfo {
	d.staticPeersMu.Lock()
	defer d.staticPeersMu.Unlock()
	if len(d.staticPeers) == 0 {
		return nil
	}
	peers := make([]torrent.PeerInfo, len(d.staticPeers))
	copy(peers, d.staticPeers)
	return peers
}

func (d *Downloader) makeAddTorrentOpts(
	infoHash metainfo.Hash,
) (ts torrent.AddTorrentOpts) {
	ts.InfoHash = infoHash
	ts.ChunkSize = downloadercfg.NetworkChunkSize
	ts.DisallowDataDownload = true
	ts.DisallowDataUpload = true
	// I wonder how this should be handled for AddNewSeedableFile. What if there's bad piece
	// completion data? We might want to clobber any piece completion and force the client to accept
	// what we provide, assuming we trust our own metainfo generation more.
	ts.IgnoreUnverifiedPieceCompletion = d.cfg.VerifyTorrentData
	ts.DisableInitialPieceCheck = d.cfg.ManualDataVerification
	return
}

// After adding a new torrent that we want to download.
func (d *Downloader) afterAddForDownload(t *torrent.Torrent) {
	d.afterAdd(t)
	// add webseed first - otherwise opts will be ignored
	t.AddWebSeeds(d.webSeedUrls(), d.addWebSeedOpts...)
	t.AllowDataDownload()
}

// After adding a new torrent that we want to download.
func (d *Downloader) afterAddForDownloadHadMetainfo(t *torrent.Torrent) {
	d.afterAddForDownload(t)
	t.DownloadAll()
}

func (d *Downloader) afterAddForDownloadMissingMetainfo(t *torrent.Torrent, name string) {
	// A direct request for the metainfo already failed if we're here. Now we fall back to getting
	// it from the peers or using the sources mechanism in the torrent client.
	t.AddSources(slices.Collect(d.webseedMetainfoUrls(name)))
	d.afterAddForDownload(t)
	d.spawn(func() {
		d.delayedGotInfoHandler(t, name)
	})
}

// infoBytesMatchInfoHash reports whether the info a torrent ended up with is
// the info its infohash names. Metainfo reaches a torrent as an input, from
// peers and from sources, and carries the piece hashes the payload is then
// verified against — so info from a peer holding another generation completes
// that generation under the infohash we asked for.
func infoBytesMatchInfoHash(t *torrent.Torrent) bool {
	mi := t.Metainfo()
	return mi.HashInfoBytes() == t.InfoHash()
}

// This is a workaround for a minor edge case: We have no existing way to wait for infos for
// multiple Torrents, but we rarely add Torrents when the metainfo isn't available.
//
// Ordering: start payload download first, persist metainfo only after
// the payload lands. Writing the sidecar eagerly (pre-fix ordering)
// left an orphan .torrent whenever the payload never completed —
// peer stall, filter change, Delete during download.
// Sidecar-exists-iff-payload-complete keeps the datadir orphan-free
// without a background sweep.
func (d *Downloader) delayedGotInfoHandler(t *torrent.Torrent, name string) {
	select {
	// Make sure this handler stops if Downloader.Delete is called on it.
	case <-t.Closed():
		return
	case <-t.GotInfo():
	}
	if !infoBytesMatchInfoHash(t) {
		received := t.Metainfo()
		d.log(log.LvlError, "dropping snapshot whose metainfo is not the one it was requested at",
			"name", name,
			"requested", t.InfoHash().HexString(),
			"received", received.HashInfoBytes().HexString())
		d.DropTorrentByName(name)
		return
	}
	d.log(log.LvlDebug, "got metainfo from network", "name", name, "infohash", t.InfoHash())
	t.DownloadAll()
	d.waitAndSaveMetainfoOnComplete(t)
}

// After adding a new torrent that should already be completed. This is safe to call without
// Downloader.lock.
func (d *Downloader) afterAdd(t *torrent.Torrent) {
	// Should be disabled by no download rate or the disable trackers flag.
	t.AddTrackers(publicTrackersFor(d.cfg))
	t.AllowDataUpload()
}

func (d *Downloader) log(level log.Lvl, msg string, ctx ...any) {
	d.logger.Log(level, d.cfg.LogPrefix+msg, ctx...)
}

// ContentRootIndex returns this node's content-root index, hashing started.
// One per Downloader: each publish round gets the roots earlier rounds
// finished rather than an index that starts empty.
func (d *Downloader) ContentRootIndex() *ContentRootIndex {
	d.contentRootsOnce.Do(func() {
		d.contentRoots = NewContentRootIndex()
		ctx := d.ctx
		if ctx == nil {
			ctx = context.Background()
		}
		d.contentRoots.Start(ctx)
	})
	return d.contentRoots
}
