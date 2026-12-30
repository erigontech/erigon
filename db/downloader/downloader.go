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
	"errors"
	"fmt"
	"io"
	"io/fs"
	"iter"
	"math"
	"net"
	"net/http"
	"net/http/httptrace"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"slices"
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
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/downloader/downloadercfg"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/db/snaptype"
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
	torrentStorage regularFilesStorage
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
	enrUpdater func(enr.ChainToml)

	// nodeSourceFn lazily resolves the P2P node source for chain.toml discovery.
	// Returns nil if P2P is not yet available. Called each discovery iteration.
	nodeSourceFn func() NodeSource

	// peerManager synchronizes torrent peers with the DevP2P peer set.
	peerManager *TorrentPeerManager

	// manifestReady is closed after the first successful P2P manifest discovery.
	// Non-nil only when --snap.p2p-manifest is enabled.
	manifestReady chan struct{}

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
		torrentFS:          &AtomicTorrentFS{dir: cfg.Dirs.Snap},
	}

	d.zeroActiveDownloadRequests.L = &d.activeDownloadRequestsLock

	d.logConfig()

	d.ctx, d.stop = context.WithCancel(context.Background())
	d.seedSem = semaphore.NewWeighted(int64(defaultSeedConcurrency()))

	return d, nil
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
// Should be called after P2P servers are available.
func (d *Downloader) SetENRUpdater(fn func(enr.ChainToml)) {
	d.lock.Lock()
	defer d.lock.Unlock()
	d.enrUpdater = fn
}

// PublishLocalChainToml generates chain.toml from local torrents + preverified registry,
// builds its .torrent, and advertises the info-hash via ENR with AuthoritativeBlocks/KnownBlocks
// derived from the preverified registry's ExpectBlocks.
// It also schedules seeding so other nodes can download the manifest.
func (d *Downloader) PublishLocalChainToml() error {
	d.lock.RLock()
	updater := d.enrUpdater
	d.lock.RUnlock()

	if err := PublishChainToml(d.snapDir(), d.torrentFS, d.cfg.ChainName, updater); err != nil {
		return err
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

// SetNodeSourceFn sets a lazy resolver for the P2P node source.
// The function is called each discovery iteration, returning nil if P2P isn't ready yet.
func (d *Downloader) SetNodeSourceFn(fn func() NodeSource) {
	d.lock.Lock()
	defer d.lock.Unlock()
	d.nodeSourceFn = fn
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

	d.peerManager = NewTorrentPeerManager(d.torrentClient, fn, d.logger)
	d.wg.Go(func() {
		d.peerManager.Run(ctx)
	})
}

// preverified.toml is written once the initial snapshot set completes, pinning the local hash set.
// Read on every call: the snapshot stage writes the file mid-run, and from that moment local data
// must be kept.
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
	allTorrents := d.torrentClient.Torrents()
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
func (d *Downloader) AddNewSeedableFile(ctx context.Context, name string) error {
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
	// if we don't have the torrent file we build it if we have the .seg file
	_, err = BuildTorrentIfNeed(ctx, name, d.snapDir(), d.torrentFS)
	if err != nil {
		return fmt.Errorf("building metainfo for new seedable file: %w", err)
	}
	// The above BuildTorrentIfNeed should put the metainfo in the right place for name.
	t, isNew, err := d.addCompleteTorrent(name)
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
	return slices.Values(d.cfg.WebSeedUrls)
}

// Download the provided snapshots in their entirety. No consumers should do this asynchronously.
// Logging is bound specific and bound to the lifetime of the call. Target is a name for what we're
// syncing.
func (d *Downloader) DownloadSnapshots(ctx context.Context, items []preverifiedSnapshot, target string) (err error) {
	d.downloadBatchLock.Lock()
	defer d.downloadBatchLock.Unlock()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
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

func (d *Downloader) invalidateData(name snapshotName, preverifiedInfoHash metainfo.Hash) (err error) {
	complete, err := d.initialDownloadComplete()
	if err != nil {
		return err
	}
	if complete {
		return fmt.Errorf("refusing to invalidate %q: initial download is complete", name)
	}
	_, ok := d.torrentClient.Torrent(preverifiedInfoHash)
	// Torrent in use, bad idea to proceed. This shouldn't happen since we should have found
	// the existing name earlier.
	panicif.True(ok)
	return d.moveDataAside(name, preverifiedInfoHash)
}

func (d *Downloader) moveDataAside(name snapshotName, preverifiedInfoHash metainfo.Hash) (err error) {
	// Ensure the data isn't reused. We're presuming the storage in use, but we can't afford
	// to wait until another torrent is fetched, and then we mistake a non-partial file with
	// the correct size as being complete.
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
	d.log(log.LvlWarn, "invalidated local snapshot data, will re-download",
		"name", name, "renamed_to", to, "preverified", preverifiedInfoHash)
	return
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
	if d.peerManager != nil {
		d.peerManager.addReachablePeers(t)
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
	// An unreadable metainfo is logged and then treated as missing: it says nothing about the data.
	localMetainfo, loadErr := d.maybeLoadMetainfoFromDisk(name)
	if loadErr != nil {
		d.log(log.LvlWarn, "error loading metainfo from disk", "err", loadErr, "name", name)
	}
	localMetainfoUnbacked := false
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
		// Forget the metainfo we loaded, it's wrong (probably changed hash but not name...)
		localMetainfo.SetNone()
	} else {
		d.log(log.LvlDebug, "snapshot metainfo missing", "name", name)
	}

	complete, err := d.initialDownloadComplete()
	if err != nil {
		return localMetainfo, false, err
	}
	if complete {
		// Local data outranks the manifest from here on: keep whatever we have, download the rest.
		exists, err := d.snapshotDataExists(name)
		if err != nil {
			return localMetainfo, false, err
		}
		if !exists {
			return localMetainfo, true, nil
		}
		if localMetainfoUnbacked {
			// The data backs neither manifest. Downloading hands it to the client, which
			// completes the file by length, so a wrong length is re-fetched while
			// same-length-different-bytes is not.
			d.log(log.LvlWarn, "local snapshot does not match its own metainfo, downloading",
				"name", name)
			return localMetainfo, true, nil
		}
		d.log(log.LvlWarn, "keeping local snapshot, skipping preverified download", "name", name)
		return localMetainfo, false, nil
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
	if !localMetainfo.Ok {
		// Yes I mean for this error to be scoped here.
		err := d.fetchMetainfoFromWebseeds(ctx, name, infoHash)
		if err == nil {
			// Always reuse code paths to ensure no surprises later. I.e. load the metainfo again
			// through the same path that is used on a good run.
			localMetainfo, err = d.maybeLoadMetainfoFromDisk(name)
			if err != nil {
				// Should this error be returned instead?
				d.log(log.LvlError, "error loading metainfo from disk", "err", err, "name", name)
			}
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
		return func() { d.afterAddForDownloadHadMetainfo(t) }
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

func (d *Downloader) fetchMetainfoFromWebseeds(ctx context.Context, name string, ih metainfo.Hash) (err error) {
	err = errors.New("no webseed urls")
	var buf bytes.Buffer
	for base := range d.webSeedUrlStrs() {
		buf.Reset()
		var mi metainfo.MetaInfo
		var w io.Writer = &buf
		mi, err = GetMetainfoFromWebseed(ctx, base, name, d.metainfoHttpClient, w)
		if err != nil {
			d.log(log.LvlDebug, "error fetching metainfo from webseed", "err", err, "name", name, "webseed", base)
			// Whither error?
			continue
		}
		actualIh := mi.HashInfoBytes()
		if actualIh != ih {
			d.log(log.LvlWarn, "webseed infohash mismatch",
				"expected", ih,
				"actual", mi.HashInfoBytes(),
				"name", name,
				"webseed", base)
			continue
		}
		return os.WriteFile(d.metainfoFilePathForName(name), buf.Bytes(), 0o666)
	}
	err = fmt.Errorf("all webseed urls failed. last error: %w", err)
	return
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
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	// The timeout starts once a connection is obtained, so time queued for a connection doesn't
	// count. Not every transport reports GotConn, so it also starts once headers arrive.
	timer := time.AfterFunc(metainfoFetchTimeout, func() { cancel(errMetainfoFetchTimeout) })
	timer.Stop()
	defer timer.Stop()
	var timerStarted atomic.Bool
	startFetchTimeout := func() {
		if timerStarted.CompareAndSwap(false, true) {
			timer.Reset(metainfoFetchTimeout)
		}
	}
	defer func() {
		if err != nil && errors.Is(context.Cause(ctx), errMetainfoFetchTimeout) {
			err = errMetainfoFetchTimeout
		}
	}()
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GotConn: func(httptrace.GotConnInfo) { startFetchTimeout() },
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return
	}
	startFetchTimeout()
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		err = fmt.Errorf("unexpected http response status code: %v", resp.StatusCode)
		return
	}
	if resp.ContentLength > maxWebseedMetainfoSize {
		err = fmt.Errorf("content length %v: %w", resp.ContentLength, errWebseedMetainfoTooLarge)
		return
	}
	// One byte over the cap tells an oversized body from one that ends exactly at it.
	body := &countingReader{r: io.LimitReader(resp.Body, maxWebseedMetainfoSize+1)}
	tr := io.TeeReader(body, w)
	dec := bencode.NewDecoder(tr)
	err = dec.Decode(&mi)
	if err == nil {
		// Do we want dec.ReadEOF here? Answer: Yes. If we get a response that replies incorrectly with
		// valid bencoding and then more stuff we're doing the wrong thing.
		err = dec.ReadEOF()
	} else {
		err = fmt.Errorf("decoding metainfo response body: %w", err)
	}
	if body.n > maxWebseedMetainfoSize {
		err = errors.Join(errWebseedMetainfoTooLarge, err)
	}
	return
}

var (
	// Bounds the whole request, body included: the transport only bounds the wait for headers.
	// Matches the anacrolix/torrent default for metainfo sources.
	metainfoFetchTimeout = time.Minute
	// Matches the cap anacrolix/torrent applies to metainfo sources.
	maxWebseedMetainfoSize int64 = 64 << 20
)

var (
	errWebseedMetainfoTooLarge = errors.New("webseed metainfo response too large")
	// Wraps DeadlineExceeded rather than surfacing the cancellation, which callers treat as shutdown.
	errMetainfoFetchTimeout = fmt.Errorf("webseed metainfo fetch timed out: %w", context.DeadlineExceeded)
)

type countingReader struct {
	r io.Reader
	n int64
}

func (me *countingReader) Read(b []byte) (n int, err error) {
	n, err = me.r.Read(b)
	me.n += int64(n)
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
	d.log(log.LvlInfo, "Stopped")
}

func (d *Downloader) lockingClose() {
	d.lock.Lock()
	defer d.lock.Unlock()
	d.stop()
	d.log(log.LvlDebug, "Closing torrents")
	d.torrentClient.Close()
	if err := d.torrentStorage.Close(); err != nil {
		d.log(log.LvlWarn, "Error closing torrent storage", "err", err)
	}
}

func (d *Downloader) PeerID() []byte {
	peerID := d.torrentClient.PeerID()
	return peerID[:]
}

func (d *Downloader) TorrentClient() *torrent.Client { return d.torrentClient }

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
		"webseed-urls", d.cfg.WebSeedUrls,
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

// Delete - stop seeding, remove file, remove .torrent. TODO: Double check the usage of this.
func (d *Downloader) Delete(name string) error {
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
	return filepath.Join(d.snapDir(), filepath.FromSlash(name))
}

func (d *Downloader) metainfoFilePathForName(name string) string {
	return d.filePathForName(name) + ".torrent"
}

// This does all the checks: Valid name, no overlaps on infohash and names.
func (d *Downloader) getExistingSnapshotTorrent(name string, infoHash metainfo.Hash) (t *torrent.Torrent, ok bool, err error) {
	if !IsSnapNameAllowed(name) {
		err = errors.New("invalid snapshot name")
		return
	}
	t, ok = d.torrentsByName[name]
	if ok {
		if t.InfoHash() != infoHash {
			err = fmt.Errorf("snapshot already loaded with different infohash: %v", t.InfoHash().HexString())
		}
		return
	}
	t, ok = d.torrentClient.Torrent(infoHash)
	if ok {
		// This is *really* unlikely. You would have to get the name wrong somehow, or generate a
		// SHA1 collision.
		err = fmt.Errorf("snapshot exists with a different name: %q", t.Name())
	}
	return
}

var errRefusedSnapshotPath = errors.New("refused snapshot path")

// Central function through which all must pass. Does name and infoHash validation (in
// getExistingSnapshotTorrent).
func (d *Downloader) addTorrent(name string, infoHash metainfo.Hash) (t *torrent.Torrent, new bool, err error) {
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
	return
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
	t.AddWebSeeds(d.cfg.WebSeedUrls, d.addWebSeedOpts...)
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
		d.delayedGotInfoHandler(t)
	})
}

// This is a workaround for a minor edge case: We have no existing way to wait for infos for
// multiple Torrents, but we rarely add Torrents when the metainfo isn't available.
func (d *Downloader) delayedGotInfoHandler(t *torrent.Torrent) {
	select {
	// Make sure this handler stops if Downloader.Delete is called on it.
	case <-t.Closed():
		return
	case <-t.GotInfo():
	}
	d.log(log.LvlDebug, "got metainfo from network", "name", t.Name(), "infohash", t.InfoHash())
	// Make sure the Torrent isn't closed while we're saving the metainfo.
	d.lock.RLock()
	defer d.lock.RUnlock()
	// Don't save the metainfo in case Downloader.Delete was called. TODO: Why doesn't
	// chansync.SetOnce have a read-only form, or events.Done have a helper?
	select {
	case <-t.Closed():
		return
	default:
	}
	if err := d.saveMetainfoFromTorrent(t); err != nil {
		d.log(log.LvlWarn, "error saving delayed metainfo",
			"name", t.Name(),
			"infohash", t.InfoHash(),
			"err", err)
	}
	t.DownloadAll()
}

// After adding a new torrent that should already be completed. This is safe to call without
// Downloader.lock.
func (d *Downloader) afterAdd(t *torrent.Torrent) {
	// Should be disabled by no download rate or the disable trackers flag.
	t.AddTrackers(Trackers)
	t.AllowDataUpload()
}

func (d *Downloader) log(level log.Lvl, msg string, ctx ...any) {
	d.logger.Log(level, d.cfg.LogPrefix+msg, ctx...)
}
