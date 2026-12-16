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

package downloadercfg

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/anacrolix/torrent/metainfo"
	"golang.org/x/time/rate"

	g "github.com/anacrolix/generics"
	analog "github.com/anacrolix/log"
	"github.com/anacrolix/missinggo/v2/panicif"
	"github.com/anacrolix/torrent"
	pp "github.com/anacrolix/torrent/peer_protocol"

	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/snapcfg"
)

// DefaultPieceSize is the default piece length of metainfo that Erigon creates. Torrent client memory grows
// with the number of pieces, and snapshot files reach hundreds of GiB.
const DefaultPieceSize = 16 << 20

const LegacyPieceSize = 2 << 20

// PieceSize is the piece length used for new metainfo. Override it with DOWNLOADER_PIECE_SIZE. A
// different piece length gives a different infohash for the same file.
var PieceSize = pieceSizeFromEnv()

// BEP 52 requires a power of two of at least 16 KiB. The upper bound is the largest power of two
// that libtorrent (which loads pieces under 512 MiB) accepts.
func pieceSizeFromEnv() int64 {
	size := int64(dbg.EnvDataSize("DOWNLOADER_PIECE_SIZE", DefaultPieceSize))
	if size < 16<<10 || size > 256<<20 || size&(size-1) != 0 {
		panic(fmt.Sprintf("DOWNLOADER_PIECE_SIZE must be a power of two from 16KB to 256MB, got %d bytes", size))
	}
	return size
}

// DefaultNetworkChunkSize - how much data request per 1 network call to peer.
// BitTorrent client default: 16Kb
var NetworkChunkSize pp.Integer = 256 << 10 // 256 KiB

func init() {
	s := os.Getenv("DOWNLOADER_NETWORK_CHUNK_SIZE")
	if s == "" {
		return
	}
	i64, err := strconv.ParseInt(s, 10, 0)
	panicif.Err(err)
	NetworkChunkSize = pp.Integer(i64)
}

// safeWriter wraps an io.WriteCloser and silently discards writes after Close.
// This prevents panics from the torrent client's background goroutines (e.g.
// forwardPort) that may attempt to log after the file has been closed.
type safeWriter struct {
	mu     sync.Mutex
	w      io.WriteCloser
	closed bool
}

func (s *safeWriter) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return len(p), nil
	}
	return s.w.Write(p)
}

func (s *safeWriter) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	return s.w.Close()
}

type Cfg struct {
	Dirs datadir.Dirs
	// Separate rate limit for webseeds.
	SeparateWebseedDownloadRateLimit g.Option[rate.Limit]
	// These are WebSeed URLs conforming to the requirements in anacrolix/torrent.
	WebSeedUrls []string

	// TODO: Can we get rid of this?
	ChainName string

	ClientConfig *torrent.ClientConfig
	// WaitPublicIp, if set, blocks until ClientConfig.PublicIp4/6 are final.
	WaitPublicIp   func()
	TorrentLogFile io.Closer

	MdbxWriteMap bool
	// Don't trust any existing piece completion. Revalidate all pieces when added.
	VerifyTorrentData bool
	// Disable automatic data verification in the torrent client. We want to call VerifyData
	// ourselves.
	ManualDataVerification bool

	// BootstrapFromPreverified marks this node as a bootstrap publisher.
	// When true, ApplyDiscoveredChainToml uses preverified.toml as the
	// merge base and the downloader publishes preverified ∪ local-files
	// in its chain.toml. When false (default), V2 discovery REPLACES
	// preverified — the published chain.toml contains only local files
	// and the discovery merge base is empty.
	//
	// See docs/plans/20260502-app-integration-completion.md §5b for the
	// architectural rule. Set on bootstrap publishers (initial chain
	// rollout / recovery); leave default for regular V2 nodes.
	BootstrapFromPreverified bool

	// SwarmAuth records that this node runs a closed swarm, so parts of the
	// downloader that must not disclose what it holds can see it.
	SwarmAuth bool

	// NoPublicTrackers withholds the built-in public tracker list without
	// disabling trackers outright, so a test fleet announces only to the
	// trackers its own peers serve.
	NoPublicTrackers bool

	LogPrefix string
}

func (cfg *Cfg) CloseTorrentLogFile() error {
	if cfg.TorrentLogFile != nil {
		return cfg.TorrentLogFile.Close()
	}
	return nil
}

// Before options/flags applied.
func defaultTorrentClientConfig() *torrent.ClientConfig {
	// TODO: Add config dump in client status writer output...
	torrentConfig := torrent.NewDefaultClientConfig()
	// better don't increase because erigon periodically producing "new seedable files" - and adding them to downloader.
	// it must not impact chain tip sync - so, limit resources to minimum by default.
	// but when downloader is started as a separated process - rise it to max
	// torrentConfig.PieceHashersPerTorrent = dbg.EnvInt("DL_HASHERS", min(16, max(2, runtime.NumCPU()-2)))

	torrentConfig.MinDialTimeout = 6 * time.Second    // default: 3s
	torrentConfig.HandshakesTimeout = 8 * time.Second // default: 4s

	// This needs to be at least the chunk size of requests we expect to service for peers. This has
	// been as high as 8 MiB unintentionally, but the piece size for all previous torrents has been
	// 2 MiB. Therefore, 2 MiB is required to service those nodes. TODO: Reevaluate this in Erigon
	// 3.2 when there are no 3.0 users.
	torrentConfig.MaxAllocPeerRequestDataPerConn = max(torrentConfig.MaxAllocPeerRequestDataPerConn, LegacyPieceSize)

	// Off unless the operator asks: see applyCfgOpts.
	torrentConfig.NoDHT = true

	torrentConfig.Seed = true
	torrentConfig.UpnpID += " leecher"

	return torrentConfig
}

// applyCfgOpts puts the operator's choices onto a default config.
func applyCfgOpts(torrentConfig *torrent.ClientConfig, opts NewCfgOpts) error {
	if opts.UploadRateLimit.Ok {
		torrentConfig.UploadRateLimiter = rate.NewLimiter(opts.UploadRateLimit.Value, 0)
	}
	for value := range opts.DownloadRateLimit.Iter {
		switch value {
		case rate.Inf:
			torrentConfig.DownloadRateLimiter = nil
		case 0:
			torrentConfig.DialForPeerConns = false
			torrentConfig.AcceptPeerConnections = false
			fallthrough
		default:
			torrentConfig.DownloadRateLimiter = rate.NewLimiter(value, 0)
		}
	}

	// Override value set by download rate-limit.
	for value := range opts.DisableTrackers.Iter {
		torrentConfig.DisableTrackers = value
	}

	for value := range opts.DisableTCP.Iter {
		torrentConfig.DisableTCP = value
	}

	// A DHT announce tells anyone who asks which info-hashes this node holds,
	// so for a private chain turning it on is a disclosure rather than a
	// default.
	for value := range opts.EnableDHT.Iter {
		torrentConfig.NoDHT = !value
	}

	// An authorized swarm is reached over one QUIC socket this node owns, so
	// the client's own sockets are taken away: a peer that cannot show a
	// chain to a trust root is left with nothing to connect to, and a node
	// that never attaches the socket serves nothing rather than falling back
	// to open TCP.
	for value := range opts.SwarmAuth.Iter {
		if !value {
			continue
		}
		if !torrentConfig.NoDHT {
			return errors.New("an authorized swarm cannot use the DHT: a DHT announce tells " +
				"anyone who asks which info-hashes this node holds, which is the disclosure " +
				"authorization exists to prevent")
		}
		torrentConfig.DisableTCP = true
		torrentConfig.DisableUTP = true
		torrentConfig.HeaderObfuscationPolicy = PlaintextHandshakes
	}
	return nil
}

// PlaintextHandshakes keeps the torrent a connection is for readable, so a
// node holding private torrents can refuse one before it is served.
var PlaintextHandshakes = torrent.HeaderObfuscationPolicy{Preferred: false, RequirePreferred: true}

// Typed abstraction to make it easier to get config parameters in. Can't pull flags directly due to
// import cycles. cmd/util calls us... Move stuff into this struct as the crazy number of arguments
// annoys you.
type NewCfgOpts struct {
	// If set, clobber the default torrent config value.
	DisableTrackers g.Option[bool]
	EnableDHT       g.Option[bool]
	DisableTCP      g.Option[bool]
	// SwarmAuth closes the swarm: peers reach this node only over an
	// authenticated QUIC socket, and only with a grant from a trust root.
	SwarmAuth g.Option[bool]
	// NoPublicTrackers withholds the built-in public tracker list. Unlike
	// DisableTrackers it leaves the swarm's own trackers in use.
	NoPublicTrackers         g.Option[bool]
	Verify                   bool
	UploadRateLimit          g.Option[rate.Limit]
	DownloadRateLimit        g.Option[rate.Limit]
	WebseedDownloadRateLimit g.Option[rate.Limit]
}

func New(
	ctx context.Context,
	dirs datadir.Dirs,
	version string,
	verbosity log.Lvl,
	port, connsPerFile int,
	webseeds []string,
	chainName string,
	mdbxWriteMap bool,
	opts NewCfgOpts,
) (_ *Cfg, err error) {
	torrentConfig := defaultTorrentClientConfig()

	torrentConfig.MaxUnverifiedBytes = 0

	torrentConfig.MetainfoSourcesMerger = func(t *torrent.Torrent, info *metainfo.MetaInfo) error {
		// A metainfo source is an untrusted peer like any other, and may hold
		// a different generation of the file under the same name. Info bytes
		// are an input here: whatever is installed becomes the torrent's own
		// piece hashes, so the payload that completes is the one they
		// describe, whatever infohash was asked for.
		if got := info.HashInfoBytes(); got != t.InfoHash() {
			return fmt.Errorf("metainfo source has infohash %v, torrent is %v", got, t.InfoHash())
		}
		return t.SetInfoBytes(info.InfoBytes)
	}

	//torrentConfig.PieceHashersPerTorrent = runtime.NumCPU()
	torrentConfig.DataDir = dirs.Snap // `DataDir` of torrent-client-lib is different from Erigon's `DataDir`. Just same naming.

	torrentConfig.ExtendedHandshakeClientVersion = version

	// We would-like to reduce amount of goroutines in Erigon, so reducing next params
	torrentConfig.EstablishedConnsPerTorrent = connsPerFile // default: 50

	torrentConfig.ListenPort = port
	// check if ipv6 is enabled
	torrentConfig.DisableIPv6 = !getIpv6Enabled()

	if cfgErr := applyCfgOpts(torrentConfig, opts); cfgErr != nil {
		return nil, cfgErr
	}

	var analogLevel analog.Level
	analogLevel, torrentConfig.Debug, err = erigonToAnalogLevel(verbosity)
	if err != nil {
		panic(err)
	}
	slogLevel := erigonToSlogLevel(verbosity)

	// This handler routes messages deemed worth sending to regular Erigon logging machinery, which
	// has filter levels that don't play nice with debugging subsystems with different levels.
	torrentSlogToErigonHandler := slogHandler{
		enabled: func(level slog.Level, names []string) bool {
			return level >= slogLevel
		},
		// We modify the level because otherwise we apply torrent verbosity in the Enabled check,
		// and then downstream Erigon filters with dir or console.
		modifyLevel: func(level *slog.Level, names []string) {
			// Demote tracker messages one whole level.
			//if slices.Contains(names, "tracker") {
			//	*level -= 4
			//}
		},
	}

	torrentSloggerHandlers := multiHandler{&torrentSlogToErigonHandler}

	var torrentLogCloser io.Closer
	torrentLogFile, err := os.OpenFile(
		filepath.Join(dirs.DataDir, "logs", "torrent.log"),
		os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644,
	)
	if err == nil {
		sw := &safeWriter{w: torrentLogFile}
		torrentLogCloser = sw
		torrentSloggerHandlers = append(
			torrentSloggerHandlers,
			slog.NewJSONHandler(sw, &slog.HandlerOptions{
				AddSource:   true,
				Level:       min(erigonToSlogLevel(verbosity), slog.LevelWarn),
				ReplaceAttr: nil,
			}),
		)
	} else {
		log.Error("error opening torrent log file", "err", err)
	}

	torrentConfig.Slogger = slog.New(torrentSloggerHandlers)

	// Check torrent slogger levels and how they route through to erigon log, and anywhere else.
	for _, level := range []slog.Level{
		slog.LevelDebug,
		// slog.LevelInfo,
		// slog.LevelWarn,
		// slog.LevelError,
	} {
		err = torrentConfig.Slogger.Handler().Handle(ctx, slog.NewRecord(time.Now(), level, "test torrent config slogger level", 0))
		if err != nil {
			log.Crit("error testing torrent config slogger level", "err", err, "level", level)
		}
	}
	// Previously this used a logger passed to the callers of this function. Do we need it here?
	log.Info(
		"Downloader torrent verbosity",
		"erigon", verbosity,
		// Only for deprecated analog.Logger stuff, if it comes up.
		"anacrolix", analogLevel.LogString(),
		// This should be the one applied to more modern logging in anacrolix/torrent.
		"slog", slogLevel,
	)

	cfg := Cfg{
		Dirs:              dirs,
		ChainName:         chainName,
		ClientConfig:      torrentConfig,
		TorrentLogFile:    torrentLogCloser,
		MdbxWriteMap:      mdbxWriteMap,
		VerifyTorrentData: opts.Verify,
		LogPrefix:         "[Downloader] ",
		SwarmAuth:         opts.SwarmAuth.UnwrapOr(false),
		NoPublicTrackers:  opts.NoPublicTrackers.UnwrapOr(false),
	}

	cfg.WebSeedUrls = make([]string, 0, len(webseeds))
	for _, webseed := range webseeds {
		var after string
		after, err = snapcfg.WebseedToUrl(webseed)
		if err != nil {
			return
		}
		// WebSeed URLs must have a trailing slash if the implementation should append the file
		// name. In Erigon they don't, in anacrolix/torrent they do for our use case.
		cfg.WebSeedUrls = append(cfg.WebSeedUrls, after+"/")
	}

	for value := range opts.WebseedDownloadRateLimit.Iter {
		cfg.SeparateWebseedDownloadRateLimit.Set(value)
	}

	return &cfg, nil
}

// LoadSnapshotsHashes checks local preverified.toml. If file exists, used local hashes.
// If there are no such file, try to fetch hashes from the web and create local file.
//
// forceChainTomlURL is forwarded to snapcfg.LoadRemotePreverified — see its docstring.
func LoadSnapshotsHashes(ctx context.Context, dirs datadir.Dirs, chainName string, forceChainTomlURL string) error {
	cfg, known := snapcfg.KnownCfg(chainName)
	if !known {
		log.Root().Warn("No snapshot hashes for chain", "chain", chainName)
		return nil
	}

	preverifiedPath := dirs.PreverifiedPath()
	initialDownloadComplete, err := dir.FileExist(preverifiedPath)
	if err != nil {
		return err
	}
	if initialDownloadComplete {
		// Load hashes from local preverified.toml
		haveToml, err := os.ReadFile(preverifiedPath)
		if err != nil {
			return err
		}
		if err := snapcfg.SetToml(chainName, haveToml, true); err != nil {
			return fmt.Errorf("%s: %w", preverifiedPath, err)
		}
	} else {
		// Fetch the snapshot hashes from the web
		err := snapcfg.LoadRemotePreverified(ctx, chainName, forceChainTomlURL)
		if err != nil {
			log.Root().Crit("Snapshot hashes for supported networks was not loaded. Please check your network connection and/or GitHub status here https://www.githubstatus.com/", "chain", chainName, "err", err)
			return fmt.Errorf("failed to fetch remote snapshot hashes for chain %s: %w", chainName, err)
		}
	}
	cfg.Local = initialDownloadComplete
	return nil
}

// Saves snapshot hashes. This is done only after the full set of snapshots is completed so that
// clients that don't complete are able to restart from a newer snapshot in case files go missing
// from the network. Should only occur when full preverified snapshot is complete. Probably doesn't
// belong in this package, and neither does LoadSnapshotHashes.
func SaveSnapshotHashes(dirs datadir.Dirs, chainName string) (err error) {
	// TODO: Should the file data be checked to match?
	err = dir.WriteExclusiveFileWithFsync(dirs.PreverifiedPath(), snapcfg.GetToml(chainName), 0o444)
	if errors.Is(err, os.ErrExist) {
		err = nil
	}
	return
}

func getIpv6Enabled() bool {
	if runtime.GOOS == "linux" {
		file, err := os.ReadFile("/sys/module/ipv6/parameters/disable")
		if err != nil {
			log.Warn("could not read /sys/module/ipv6/parameters/disable for ipv6 detection")
			return false
		}
		fileContent := strings.TrimSpace(string(file))
		return fileContent == "0"
	}

	// TODO hotfix: for platforms other than linux disable ipv6
	return false
}
