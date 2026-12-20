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

package downloader

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"time"

	anatorrent "github.com/anacrolix/torrent"
	anastorage "github.com/anacrolix/torrent/storage"

	dl "github.com/erigontech/erigon/db/downloader"
	"github.com/erigontech/erigon/node/app/event"
	"github.com/erigontech/erigon/node/components/storage/flow"
	"github.com/erigontech/erigon/node/components/storage/snapshot"
	"github.com/erigontech/erigon/node/gointerfaces"
	downloaderproto "github.com/erigontech/erigon/node/gointerfaces/downloaderproto"
)

// BindBus wires the Provider to the framework event bus. It subscribes a
// handler for flow.DownloadRequested that invokes Client.Download and
// publishes flow.DownloadComplete on success or flow.DownloadFailed on
// error.
//
// The subscription is asynchronous: Client.Download blocks until the
// transfer completes, so running in the publisher's goroutine would
// serialise the entire gap-fill pipeline. SubscribeAsync uses the
// Provider's execPool to run each handler on its own worker.
//
// Returns an error if the Provider is not initialised or is already bound.
func (p *Provider) BindBus(ctx context.Context, bus event.EventBus) error {
	if p == nil {
		return fmt.Errorf("downloader.BindBus: nil provider")
	}
	if bus == nil {
		return fmt.Errorf("downloader.BindBus: nil bus")
	}
	if p.Client == nil {
		return fmt.Errorf("downloader.BindBus: provider not initialised (nil Client)")
	}
	if p.busHandler != nil {
		return fmt.Errorf("downloader.BindBus: already bound")
	}

	p.busCtx = ctx
	p.bus = bus
	// The handler outlives the binding: a download may still be running when
	// UnbindBus clears these fields, and a handler reading them then would
	// drop the very failure the flow layer is waiting for.
	p.busHandler = func(req flow.DownloadRequested) { p.onDownloadRequested(ctx, bus, req) }
	if err := bus.SubscribeAsync(p.busHandler); err != nil {
		p.busHandler = nil
		p.bus = nil
		p.busCtx = nil
		return fmt.Errorf("subscribe flow.DownloadRequested: %w", err)
	}

	// Bridge the legacy manifestReady channel-close onto the bus. The
	// legacy stage_snapshots gate still receives on the channel; new
	// component-layer subscribers see a typed event without owning a
	// channel-receive site. Idempotent on the Downloader side
	// (callback fires exactly once per lifetime).
	if p.Downloader != nil {
		p.Downloader.SetOnManifestDiscoveryComplete(func() {
			bus.Publish(flow.ManifestDiscoveryComplete{})
		})
	}
	return nil
}

// UnbindBus removes the subscription installed by BindBus. Idempotent: a
// second call with no prior bind returns nil.
func (p *Provider) UnbindBus() error {
	if p == nil || p.busHandler == nil {
		return nil
	}
	err := p.bus.Unsubscribe(p.busHandler)
	p.busHandler = nil
	p.bus = nil
	p.busCtx = nil
	if p.Downloader != nil {
		p.Downloader.SetOnManifestDiscoveryComplete(nil)
	}
	return err
}

// FetchPeerManifestV2 downloads a peer's chain.v2.<seq>.toml into a
// per-peer-scoped storage directory and returns the file bytes. See
// fetchPeerSidecar for shared semantics.
func (p *Provider) FetchPeerManifestV2(ctx context.Context, peerID string, infoHash [20]byte, peerIP net.IP, peerPort uint16) ([]byte, error) {
	return p.fetchPeerSidecar(ctx, peerID, infoHash, peerIP, peerPort, sidecarV2Manifest)
}

// FetchPeerUCAN downloads a peer's Authority UCAN sidecar — the
// snapshotauth delegation that roots the publisher's authority. The
// infohash comes from the V2 manifest's AuthorityUCANHash field;
// callers parse the V2 first. Same per-peer-scoped storage + inflight
// dedup as FetchPeerManifestV2.
func (p *Provider) FetchPeerUCAN(ctx context.Context, peerID string, infoHash [20]byte, peerIP net.IP, peerPort uint16) ([]byte, error) {
	return p.fetchPeerSidecar(ctx, peerID, infoHash, peerIP, peerPort, sidecarUCAN)
}

// FetchPeerContentUCAN downloads a peer's Content UCAN sidecar — the
// per-generation attestation binding the V2 manifest's bytes. The
// infohash comes from the peer's ENR manifest entry
// (enr.Manifest.AttestationHash). Same per-peer-scoped storage + inflight
// dedup as FetchPeerManifestV2; the fetched torrent's file name is not
// predicate-checked — the Content UCAN's identity is its info-hash plus
// the consumer's cryptographic verification, not its filename.
func (p *Provider) FetchPeerContentUCAN(ctx context.Context, peerID string, infoHash [20]byte, peerIP net.IP, peerPort uint16) ([]byte, error) {
	return p.fetchPeerSidecar(ctx, peerID, infoHash, peerIP, peerPort, sidecarContentUCAN)
}

// FetchPeerIdentityLog downloads a peer's SCID log sidecar, by the
// infohash in the V2 manifest's IdentityLogHash. The bytes are
// untrusted: the log certifies itself, so where it came from does not
// matter and is not checked.
func (p *Provider) FetchPeerIdentityLog(ctx context.Context, peerID string, infoHash [20]byte, peerIP net.IP, peerPort uint16) ([]byte, error) {
	return p.fetchPeerSidecar(ctx, peerID, infoHash, peerIP, peerPort, sidecarIdentityLog)
}

// FetchPeerResidency downloads a peer's residency document, by the infohash
// in its ENR manifest entry. The document says which pieces that peer holds,
// which is a claim about itself and verified as such - not against the
// catalogue, which is a different axis.
func (p *Provider) FetchPeerResidency(ctx context.Context, peerID string, infoHash [20]byte, peerIP net.IP, peerPort uint16) ([]byte, error) {
	return p.fetchPeerSidecar(ctx, peerID, infoHash, peerIP, peerPort, sidecarResidency)
}

// peerSidecarKind identifies which sidecar artefact a fetch is
// requesting so the file-name predicate matches and error messages
// say what they're looking for.
type peerSidecarKind int

const (
	sidecarV2Manifest peerSidecarKind = iota
	sidecarUCAN
	sidecarContentUCAN
	sidecarIdentityLog
	sidecarResidency
)

func (k peerSidecarKind) label() string {
	switch k {
	case sidecarV2Manifest:
		return "chain.v2.<genID>.toml"
	case sidecarUCAN:
		return "chain.ucan.authority.<rev>.bin"
	case sidecarContentUCAN:
		return "chain.v2.<genID>.ucan"
	case sidecarIdentityLog:
		return "chain.identity.log.<rev>.bin"
	case sidecarResidency:
		return "chain.residency.<fp>.<rev>.bin"
	}
	return "?"
}

func (k peerSidecarKind) parseName(name string) bool {
	switch k {
	case sidecarV2Manifest:
		_, _, ok := dl.ParseChainTomlV2FileName(name)
		return ok
	case sidecarUCAN:
		_, _, ok := dl.ParseChainAuthorityUCANFileName(name)
		return ok
	case sidecarContentUCAN:
		// The Content UCAN's filename is not enforced: it is fetched
		// by info-hash and its authenticity is established by the
		// consumer's signature + capability checks, not its name.
		return true
	case sidecarIdentityLog:
		kind, _, _, ok := dl.ParseChainSidecarFileName(name)
		return ok && kind == dl.SidecarKindIdentityLog
	case sidecarResidency:
		kind, _, _, ok := dl.ParseChainSidecarFileName(name)
		return ok && kind == dl.SidecarKindResidency
	}
	return false
}

// fetchPeerSidecar is the shared implementation of FetchPeerManifestV2
// and FetchPeerUCAN. It fetches a single-file torrent into a per-peer
// scoped storage directory and returns the file bytes. Uses a fresh
// torrent with isolated storage so concurrent peer fetches do not
// collide with each other or with locally-seeded artefacts. The
// torrent is dropped after completion — sidecar fetches are one-shot.
//
// peerIP and peerPort are the seeder's BT endpoint from their ENR;
// passing a zero peerPort means "no direct peer" (relies on other
// static peers or DHT). The underlying torrent client must have at
// least one way to reach the seeder — tests pass both via
// AddStaticPeer and via this call.
func (p *Provider) fetchPeerSidecar(ctx context.Context, peerID string, infoHash [20]byte, peerIP net.IP, peerPort uint16, kind peerSidecarKind) ([]byte, error) {
	if p == nil {
		return nil, fmt.Errorf("downloader.fetchPeerSidecar(%s): provider nil", kind.label())
	}
	// Capture the Downloader pointer once. Provider.Close clears p.Downloader
	// concurrently with no synchronization; if we re-read on every access a
	// late-starting fetch can pass the nil check and then segfault inside
	// TorrentClient() once Close races through. The captured d stays valid
	// even after Close calls d.Close() — torrent.Client.Close returns errors
	// rather than freeing the pointer.
	d := p.Downloader
	if d == nil {
		return nil, fmt.Errorf("downloader.fetchPeerSidecar(%s): downloader nil", kind.label())
	}

	// Deduplicate by infohash. anacrolix keys torrents by infohash, so
	// concurrent callers with the same hash but different per-peer
	// Storage options would have the second caller's Storage silently
	// ignored — only the first caller's peerDir receives bytes. Share
	// one fetch across callers; each gets the same data and can publish
	// downstream events independently under its own peerID.
	newFetch := &peerManifestFetch{done: make(chan struct{})}
	v, loaded := p.peerManifestInflight.LoadOrStore(infoHash, newFetch)
	fetch := v.(*peerManifestFetch)
	if loaded {
		// Another call is fetching this infohash; wait for its result.
		select {
		case <-fetch.done:
			return fetch.data, fetch.err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	// We are the fetcher. Record the result for waiters.
	defer func() {
		close(fetch.done)
		p.peerManifestInflight.Delete(infoHash)
	}()

	client := d.TorrentClient()
	if client == nil {
		fetch.err = fmt.Errorf("downloader.fetchPeerSidecar(%s): torrent client nil", kind.label())
		return nil, fetch.err
	}

	// Local-seed short-circuit. anacrolix keys torrents by infohash; if
	// a peer advertises a sidecar whose content is byte-identical to a
	// generation we are already seeding (same content → same infohash),
	// AddTorrentOpt would return our existing torrent and silently
	// ignore the per-peer Storage we pass below — bytes stay in the
	// local snap-dir while ReadFile(peerDir/...) returns ENOENT.
	// Detect that case up front and read the local file directly.
	//
	// Non-blocking on purpose: a locally-seeded torrent has its info
	// available immediately (we built the .torrent from the on-disk
	// file). A torrent that's registered-but-info-pending is some other
	// code path's in-flight magnet fetch (e.g. the legacy chain.toml
	// discovery loop's AddTorrentInfoHash) — NOT a local seed — so we
	// must not block on its GotInfo(); fall through to the normal path
	// with its own bounded timeout instead.
	if existing, ok := client.Torrent(infoHash); ok {
		if info := existing.Info(); info != nil && len(info.Files) == 0 && kind.parseName(info.Name) {
			if data, rerr := os.ReadFile(filepath.Join(p.dirs.Snap, info.Name)); rerr == nil { //nolint:gocritic // sidecars live at the root
				fetch.data = data
				return data, nil
			}
		}
	}

	peerDir := filepath.Join(p.dirs.Snap, ".peers", peerID)
	if err := os.MkdirAll(peerDir, 0o755); err != nil {
		fetch.err = fmt.Errorf("creating peer dir: %w", err)
		return nil, fetch.err
	}

	peerStorage := anastorage.NewFileOpts(anastorage.NewFileClientOpts{
		ClientBaseDir: peerDir,
	})
	defer func() { _ = peerStorage.Close() }()

	t, _ := client.AddTorrentOpt(anatorrent.AddTorrentOpts{
		InfoHash: infoHash,
		Storage:  peerStorage,
	})
	defer t.Drop()

	var addedPeers []anatorrent.PeerInfo
	if peerIP != nil && peerPort != 0 {
		for _, dialIP := range dl.PeerDialIPs(peerIP, d.SelfIP()) {
			addedPeers = append(addedPeers, anatorrent.PeerInfo{
				Addr:    &net.TCPAddr{IP: dialIP, Port: int(peerPort)},
				Trusted: true,
			})
		}
		t.AddPeers(addedPeers)
	}
	if p.logger != nil {
		p.logger.Info("[downloader] fetching peer sidecar", "kind", kind.label(), "peer", peerID[:min(16, len(peerID))],
			"infoHash", fmt.Sprintf("%x", infoHash[:8]), "peerIP", peerIP, "peerPort", peerPort, "peerCandidates", len(addedPeers))
	}

	dlCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	select {
	case <-t.GotInfo():
	case <-dlCtx.Done():
		fetch.err = fmt.Errorf("waiting for %s info from peer %s: %w", kind.label(), peerID, dlCtx.Err())
		if p.logger != nil {
			p.logger.Warn("[downloader] peer sidecar: no torrent info", "kind", kind.label(), "peer", peerID[:min(16, len(peerID))], "err", fetch.err)
		}
		return nil, fetch.err
	}

	info := t.Info()
	if info == nil {
		fetch.err = fmt.Errorf("peer %s %s torrent info missing", peerID, kind.label())
		return nil, fetch.err
	}
	if len(info.Files) != 0 {
		fetch.err = fmt.Errorf("peer %s %s torrent is multi-file (%d)", peerID, kind.label(), len(info.Files))
		return nil, fetch.err
	}
	// info.Name is the filename the publisher used for this generation.
	// The seq is opaque to the consumer — we just need the shape match
	// so we know we're not pointed at a different torrent that happens
	// to share an infohash collision.
	if !kind.parseName(info.Name) {
		fetch.err = fmt.Errorf("peer %s torrent name %q is not a %s sidecar", peerID, info.Name, kind.label())
		return nil, fetch.err
	}

	t.DownloadAll()
	select {
	case <-t.Complete().On():
	case <-dlCtx.Done():
		fetch.err = fmt.Errorf("downloading %s from peer %s: %w", info.Name, peerID, dlCtx.Err())
		return nil, fetch.err
	}

	data, err := os.ReadFile(filepath.Join(peerDir, info.Name))
	if err != nil {
		fetch.err = fmt.Errorf("reading downloaded %s from peer %s: %w", info.Name, peerID, err)
		return nil, fetch.err
	}
	fetch.data = data
	return data, nil
}

func (p *Provider) onDownloadRequested(ctx context.Context, bus event.EventBus, req flow.DownloadRequested) {
	if p.logger != nil {
		p.logger.Debug("[downloader-bus] onDownloadRequested", "file", req.FileName, "rebuilt", req.Rebuilt)
	}
	// The torrent client refuses a second info-hash under a name it already
	// knows, so a file rebuilt in place is unreachable until the old
	// registration goes.
	if d := p.Downloader; req.Rebuilt && d != nil {
		d.DropRebuiltByName(req.FileName)
	}
	protoReq := &downloaderproto.DownloadRequest{
		Items: []*downloaderproto.DownloadItem{{
			Path:        req.FileName,
			TorrentHash: gointerfaces.ConvertAddressToH160(req.InfoHash),
		}},
		LogTarget: "snapshot-flow",
	}

	if err := p.downloadUntilStalled(ctx, req.FileName, protoReq); err != nil {
		if p.logger != nil {
			p.logger.Warn("[downloader-bus] Client.Download failed", "file", req.FileName, "err", err)
		}
		bus.Publish(flow.DownloadFailed{
			FileName: req.FileName,
			Reason:   err.Error(),
		})
		return
	}

	// Bare basename from the flow layer: state files live under domain/,
	// history/, idx/ or accessor/, so joining it to the root stats a path
	// that never exists and reports a completed download as failed.
	localPath := snapshot.ResolveExistingPath(p.dirs.Snap, req.FileName)
	fi, statErr := os.Stat(localPath)
	if statErr != nil || fi.Size() == 0 {
		var reason string
		if statErr != nil {
			reason = fmt.Sprintf("post-download stat: %v", statErr)
		} else {
			reason = "download produced zero-byte file"
		}
		if p.logger != nil {
			p.logger.Warn("[downloader-bus] Client.Download returned but file not on disk; publishing DownloadFailed",
				"file", req.FileName, "reason", reason)
		}
		bus.Publish(flow.DownloadFailed{
			FileName: req.FileName,
			Reason:   reason,
		})
		return
	}
	if p.logger != nil {
		p.logger.Info("[downloader-bus] publishing DownloadComplete", "file", req.FileName, "size", fi.Size())
	}
	bus.Publish(flow.DownloadComplete{
		FileName:  req.FileName,
		InfoHash:  req.InfoHash,
		LocalPath: localPath,
		Size:      fi.Size(),
	})
}

// A download makes no progress either because the transfer is genuinely
// slow to start or because the file is gone — merged away by the
// publisher between advertising it and this request. Only the second
// case is recoverable, and only once the failure is published, so the
// bound is on a lack of progress rather than on total duration: a large
// segment may take arbitrarily long as long as bytes keep arriving.
const defaultDownloadStallTimeout = 20 * time.Minute

func (p *Provider) downloadUntilStalled(ctx context.Context, fileName string, protoReq *downloaderproto.DownloadRequest) error {
	stallTimeout := p.downloadStallTimeout
	if stallTimeout <= 0 {
		stallTimeout = defaultDownloadStallTimeout
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	done := make(chan error, 1)
	go func() { done <- p.Client.Download(ctx, protoReq) }()

	localPath := snapshot.ResolveExistingPath(p.dirs.Snap, fileName)
	ticker := time.NewTicker(stallTimeout / 10)
	defer ticker.Stop()

	var lastSize int64
	lastProgress := time.Now()
	for {
		select {
		case err := <-done:
			return err
		case <-ticker.C:
			size := int64(0)
			if fi, err := os.Stat(localPath); err == nil {
				size = fi.Size()
			}
			if size > lastSize {
				lastSize, lastProgress = size, time.Now()
				continue
			}
			if time.Since(lastProgress) < stallTimeout {
				continue
			}
			cancel()
			<-done
			return fmt.Errorf("no progress for %s (%d bytes)", stallTimeout, lastSize)
		}
	}
}
