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

// Package manifest_exchange is the consumer side of chain.toml v2: on
// every peer-connect event from sentry it reads the peer's manifest
// ENR entry, fetches the peer's V2 manifest via the downloader
// (BitTorrent), parses it, and publishes flow.PeerManifestReceived so the
// flow orchestrator can compute gap-fill downloads.
//
// Nodes wired to a real P2P network drive manifest exchange through this
// component. The sentry.AnnouncePeerManifest direct-publish path remains
// available for harness tests that don't exercise the full lifecycle.
package manifest_exchange

import (
	"context"
	"crypto/ecdsa"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/mr-tron/base58"

	dirutil "github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/downloader"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/node/app/event"
	"github.com/erigontech/erigon/node/components/sentry"
	"github.com/erigontech/erigon/node/components/snapshotauth"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
	"github.com/erigontech/erigon/node/components/snapshotauth/ucan"
	"github.com/erigontech/erigon/node/components/storage/flow"
	"github.com/erigontech/erigon/node/components/storage/snapshot"
	"github.com/erigontech/erigon/p2p/enode"
	"github.com/erigontech/erigon/p2p/enr"
)

// ManifestFetcher abstracts the "fetch a peer's chain.toml.v2 by
// infohash" operation so manifest_exchange doesn't depend on a concrete
// torrent client. Production wires the downloader.Provider's
// FetchPeerManifestV2 method; tests wire a canned-bytes stub.
type ManifestFetcher interface {
	FetchPeerManifestV2(ctx context.Context, peerID string, infoHash [20]byte, peerIP net.IP, peerPort uint16) ([]byte, error)
}

// Provider is the manifest_exchange component's runtime state. It owns a
// bus binding and a ManifestFetcher for fetching peer chain.toml.v2
// manifests.
type Provider struct {
	mu        sync.Mutex
	bus       event.EventBus
	fetcher   ManifestFetcher
	ctx       context.Context
	cancelCtx context.CancelFunc
	log       log.Logger

	// trust gates which peers' manifests reach the orchestrator. Nil
	// means "trust everyone" — preserves the pre-UCAN behaviour. When
	// non-nil, fetchAndPublish runs the UCAN verification flow before
	// publishing PeerManifestReceived; failures are warn-logged and
	// the peer is blacklisted for trust.BlacklistDuration.
	trust      *TrustConfig
	trustState *trustState

	// Materialised handlers — stable reflect.Value.Pointer() for
	// Subscribe/Unsubscribe, same pattern used in downloader/bus.go.
	hConnected        func(sentry.PeerConnected)
	hDisconnected     func(sentry.PeerDisconnected)
	hForkBootstrapReq func(flow.ForkBootstrapRequired)

	parentFilesPublic func(...[20]byte)

	// inflight tracks peer IDs whose manifest fetch is still in progress
	// so concurrent PeerConnected events for the same peer don't stack.
	inflight map[string]struct{}

	// fetchWG tracks active fetchAndPublish goroutines so UnbindBus can
	// cancel them via ctx and then wait for them to return. Without this,
	// a slow or hung peer download would outlive the component.
	fetchWG sync.WaitGroup

	// nowFn is overridable for tests that want deterministic time
	// evaluation (blacklist expiry, UCAN time-window checks). Defaults
	// to time.Now.
	nowFn func() time.Time

	// canonicalValidator is invoked on every received peer manifest
	// before it's published to the orchestrator. Per the three-layer
	// model (docs/plans/20260515-three-layer-snapshot-distribution.md)
	// the consumer-side rule is "an advertisement entry survives iff
	// its (name, hash) matches at least one accepted canonical
	// version's entry for the same name." The callback (typically
	// wraps snapshotsync.ValidateAdvertisement) returns the filtered
	// subset; the Provider replaces the manifest's content with that
	// subset before publishing. Nil disables the check (default).
	canonicalValidator CanonicalValidatorFn

	// residency records what peers say they hold. Separate from the
	// catalogue: holding a piece is not a claim about what is canonical.
	residency *downloader.ResidencyView

	// anchorValidator drops entries whose published state root contradicts
	// this node's chain. Nil means the check is not configured.
	anchorValidator AnchorValidatorFn

	// cacheDir, if set, is the directory where Provider writes each
	// validated peer manifest as chain.<peer_id>.toml on disk. Lets
	// peers persist for re-seeding and lets the node survive restarts
	// without re-fetching every peer's manifest from scratch.
	// Empty string disables the cache (default).
	cacheDir string

	// forkIDFilter, if set, is the cheapest reject gate applied to each
	// received peer manifest: returning an error drops the manifest
	// before any UCAN or canonical-validator work. Phase 1 of fork
	// identification (docs/plans/20260522-fork-identification-impl.md);
	// see fork-spec.md § Identification.
	forkIDFilter ForkIDFilterFn

	// forkPostCutValidator, if set, rejects peer manifests carrying
	// pre-cut or straddle entries — a fork publisher may only speak
	// about post-cut files. Nil on root chains.
	forkPostCutValidator ForkPostCutValidatorFn
}

// CanonicalValidatorFn is invoked on each received peer manifest to
// filter its entries against the current canonical set. Returns the
// validated subset (entries whose (name, hash) appear in at least one
// canonical version). Production wires this to a closure calling
// snapshotsync.ValidateAdvertisement; tests/harness leave it nil.
//
// issuer is the manifest publisher's trust-verified UCAN issuer pubkey
// — the Sybil boundary the Layer 1 quorum view counts distinct
// publishers by. It is empty when the trust gate is not configured (no
// verified issuer), in which case the callback cannot feed the quorum
// view and falls back to the static canonical set.
type CanonicalValidatorFn func(issuer []byte, adv *downloader.ChainTomlV2) *downloader.ChainTomlV2

// SetCanonicalValidator installs the consumer-side validation
// callback called on every received peer manifest. The callback
// returns the validated subset; non-matching entries are silently
// dropped before the manifest is published to the orchestrator.
// Pass nil to disable (default; not recommended in production).
func (p *Provider) SetCanonicalValidator(fn CanonicalValidatorFn) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.canonicalValidator = fn
}

// SetAnchorValidator attaches the acceptance-time anchor check.
func (p *Provider) SetAnchorValidator(fn AnchorValidatorFn) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.anchorValidator = fn
}

// SetResidencyView attaches the view that collects what peers hold. Without
// one, residency documents are not fetched at all.
func (p *Provider) SetResidencyView(v *downloader.ResidencyView) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.residency = v
}

// ForkIDFilterFn validates whether a received peer manifest is on a
// chain compatible with the local node's. Returning a non-nil error
// rejects the manifest before any other validation (UCAN, canonical
// quorum) runs — the cheapest early-reject. See fork-spec.md
// § Identification (the consumer-stream-selection rule).
type ForkIDFilterFn func(*downloader.ChainTomlV2) error

// SetForkIDFilter installs the consumer-side fork-ID compatibility
// gate. Wired at node startup from the chain config: a manifest whose
// genesis-fork or derived EIP-2124 fork ID is incompatible with the
// local node is dropped before quorum or trust work. Pass nil to
// disable (default; Phase-1 back-compat for manifests published
// before chain-identity fields were stamped).
func (p *Provider) SetForkIDFilter(fn ForkIDFilterFn) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.forkIDFilter = fn
}

// ForkPostCutValidatorFn validates that a received peer manifest
// carries only entries a fork publisher can legitimately speak about
// (post-cut only). Returning a non-nil error rejects the manifest;
// the peer is blacklisted like any other UCAN-gate rejection. Used
// only by fork followers; root-chain followers pass nil.
type ForkPostCutValidatorFn func(*downloader.ChainTomlV2) error

// SetForkPostCutValidator installs the consumer-side pre-cut rejection
// gate for fork chains. A fork publisher must not advertise pre-cut
// files (they belong to parent canonicity); this validator enforces
// that on the consumer side. Pass nil to disable (root chains, or
// fork chains that opt out). Build with BuildForkPostCutValidator.
func (p *Provider) SetForkPostCutValidator(fn ForkPostCutValidatorFn) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.forkPostCutValidator = fn
}

// SetParentFilesPublic receives the files a fork's pinned parent manifest
// lists, before any of them is requested.
func (p *Provider) SetParentFilesPublic(fn func(...[20]byte)) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.parentFilesPublic = fn
}

// SetCacheDir configures the on-disk cache directory for validated
// peer manifests. Each peer's chain.toml is persisted as
// chain.<peer_id>.toml inside this directory. Empty string disables
// the cache. Call before BindBus or while unbound.
func (p *Provider) SetCacheDir(dir string) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.cacheDir = dir
}

// SetTrust configures the UCAN verification gate. Call before BindBus
// (or while unbound) — modifying trust mid-flight is not supported.
// Passing nil disables the gate (trust-everyone). When trust is
// non-nil, the same Fetcher must support FetchPeerUCAN — typically
// the production downloader.Provider satisfies both ManifestFetcher
// and SidecarFetcher.
func (p *Provider) SetTrust(cfg *TrustConfig) error {
	if p == nil {
		return fmt.Errorf("manifest_exchange.SetTrust: nil provider")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.hConnected != nil {
		return fmt.Errorf("manifest_exchange.SetTrust: cannot reconfigure while bound")
	}
	if cfg != nil {
		if cfg.Verifier == nil {
			return fmt.Errorf("manifest_exchange.SetTrust: TrustConfig.Verifier required")
		}
		if cfg.Fetcher == nil {
			return fmt.Errorf("manifest_exchange.SetTrust: TrustConfig.Fetcher required")
		}
		if cfg.RequiredCommand == "" {
			return fmt.Errorf("manifest_exchange.SetTrust: TrustConfig.RequiredCommand is empty (would reject every peer)")
		}
		p.trust = cfg
		p.trustState = newTrustState()
	} else {
		p.trust = nil
		p.trustState = nil
	}
	return nil
}

// TrackerPermit answers whether a peer may be used as one of the swarm's
// trackers, for the downloader to consult before it announces. Without a
// trust gate nothing is permitted: announcing names every info-hash this node
// holds, and an ungated node cannot tell who is asking.
func (p *Provider) TrackerPermit(id enode.ID) bool {
	p.mu.Lock()
	state := p.trustState
	p.mu.Unlock()
	if state == nil {
		return false
	}
	return state.mayTrack(id.String(), time.Now())
}

// BindBus wires the component to the framework event bus. After this
// call, peer-connect events trigger manifest fetches via the
// ManifestFetcher and peer-disconnect events publish flow.PeerDeparted.
//
// ctx is the component's lifetime context — used as the context for
// underlying fetch calls.
func (p *Provider) BindBus(ctx context.Context, bus event.EventBus, fetcher ManifestFetcher, logger log.Logger) error {
	if p == nil {
		return fmt.Errorf("manifest_exchange.BindBus: nil provider")
	}
	if bus == nil {
		return fmt.Errorf("manifest_exchange.BindBus: nil bus")
	}
	if fetcher == nil {
		return fmt.Errorf("manifest_exchange.BindBus: nil manifest fetcher")
	}
	if logger == nil {
		logger = log.Root()
	}

	p.mu.Lock()
	if p.hConnected != nil {
		p.mu.Unlock()
		return fmt.Errorf("manifest_exchange.BindBus: already bound")
	}
	// Derive a child context so UnbindBus can cancel in-flight fetches
	// without disturbing the caller's ctx.
	childCtx, cancel := context.WithCancel(ctx)
	p.bus = bus
	p.fetcher = fetcher
	p.ctx = childCtx
	p.cancelCtx = cancel
	p.log = logger
	p.inflight = make(map[string]struct{})
	if p.nowFn == nil {
		p.nowFn = time.Now
	}
	p.hConnected = p.onPeerConnected
	p.hDisconnected = p.onPeerDisconnected
	p.hForkBootstrapReq = p.onForkBootstrapRequired
	p.mu.Unlock()

	if err := bus.Subscribe(p.hConnected); err != nil {
		p.unbindNoLock()
		return fmt.Errorf("subscribe sentry.PeerConnected: %w", err)
	}
	if err := bus.Subscribe(p.hDisconnected); err != nil {
		_ = bus.Unsubscribe(p.hConnected)
		p.unbindNoLock()
		return fmt.Errorf("subscribe sentry.PeerDisconnected: %w", err)
	}
	if err := bus.Subscribe(p.hForkBootstrapReq); err != nil {
		_ = bus.Unsubscribe(p.hConnected)
		_ = bus.Unsubscribe(p.hDisconnected)
		p.unbindNoLock()
		return fmt.Errorf("subscribe flow.ForkBootstrapRequired: %w", err)
	}
	return nil
}

// UnbindBus removes subscriptions installed by BindBus. Cancels the
// component's context to unblock in-flight fetches, waits for them, then
// unsubscribes. Idempotent.
func (p *Provider) UnbindBus() error {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	bus := p.bus
	hC := p.hConnected
	hD := p.hDisconnected
	hF := p.hForkBootstrapReq
	cancel := p.cancelCtx
	if bus == nil || hC == nil {
		p.mu.Unlock()
		return nil
	}
	// Nil out the shutdown-observable state before releasing mu — new
	// handler invocations (onPeerConnected, onForkBootstrapRequired)
	// re-check these under the same mu and bail without calling
	// fetchWG.Add(1) after fetchWG.Wait returns.
	p.inflight = nil
	p.ctx = nil
	p.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	bus.WaitAsync()
	p.fetchWG.Wait()

	var firstErr error
	if err := bus.Unsubscribe(hC); err != nil {
		firstErr = err
	}
	if err := bus.Unsubscribe(hD); err != nil && firstErr == nil {
		firstErr = err
	}
	if hF != nil {
		if err := bus.Unsubscribe(hF); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	p.mu.Lock()
	p.bus = nil
	p.fetcher = nil
	p.cancelCtx = nil
	p.hConnected = nil
	p.hDisconnected = nil
	p.hForkBootstrapReq = nil
	p.mu.Unlock()
	return firstErr
}

func (p *Provider) unbindNoLock() {
	p.mu.Lock()
	p.bus = nil
	p.fetcher = nil
	p.ctx = nil
	p.cancelCtx = nil
	p.hConnected = nil
	p.hDisconnected = nil
	p.hForkBootstrapReq = nil
	p.inflight = nil
	p.mu.Unlock()
}

// Reconfigure is the ChainConfigReconfigurable hook. manifest_exchange
// doesn't hold *chain.Config on the Provider itself — its chain-config
// coupling lives entirely in the closures the caller installs via
// SetForkIDFilter / SetCanonicalValidator / SetForkPostCutValidator.
// The debug_setFork orchestrator drives the actual swap by calling
// those setters directly with fresh closures bound to the new chain
// config; this method exists so the Provider still type-checks as
// ChainConfigReconfigurable and the orchestrator can walk its captor
// list uniformly.
func (p *Provider) Reconfigure(_ context.Context, newCfg *chain.Config) error {
	if newCfg == nil {
		return fmt.Errorf("manifest_exchange.Reconfigure: nil chain.Config")
	}
	return nil
}

// ForkBootstrapParentPeerID is the sentinel PeerID used on
// flow.PeerManifestReceived events synthesised from a successful
// fork-bootstrap parent-manifest fetch. Routes downstream consumers'
// "where do I download pre-cut file X" queries through a stable
// identifier that doesn't collide with any real peer.
const ForkBootstrapParentPeerID = "fork-bootstrap-parent"

// onForkBootstrapRequired fetches the parent's V2 manifest by
// ParentManifestHash and re-publishes it under
// ForkBootstrapParentPeerID as a synthetic peer manifest. Info-hash
// equality is the sole authenticity check; the fork's authority UCAN
// vouches for the pin. Runs on fetchWG so a slow swarm doesn't block
// the bus handler.
func (p *Provider) onForkBootstrapRequired(e flow.ForkBootstrapRequired) {
	if e.ParentManifestHash == ([20]byte{}) {
		p.mu.Lock()
		logger := p.log
		p.mu.Unlock()
		if logger != nil {
			logger.Info("[manifest_exchange] fork bootstrap: zero parent manifest hash — skipping parent-manifest fetch (legitimate for forks off pre-Phase-1 roots)",
				"parent", e.Parent, "cut_block", e.CutBlock)
		}
		return
	}

	// Snapshot state + Add(1) atomically so UnbindBus's inflight-nil-before-Wait
	// sequence never observes Add-after-Wait on this WG.
	p.mu.Lock()
	fetcher := p.fetcher
	bus := p.bus
	ctx := p.ctx
	logger := p.log
	parentFilesPublic := p.parentFilesPublic
	if fetcher == nil || bus == nil || ctx == nil {
		p.mu.Unlock()
		return
	}
	p.fetchWG.Add(1)
	p.mu.Unlock()

	go func() {
		defer p.fetchWG.Done()
		if logger != nil {
			logger.Info("[manifest_exchange] fork bootstrap: fetching parent manifest",
				"parent", e.Parent, "cut_block", e.CutBlock,
				"parent_manifest_hash", fmt.Sprintf("%x", e.ParentManifestHash))
		}
		data, err := fetcher.FetchPeerManifestV2(ctx, ForkBootstrapParentPeerID, e.ParentManifestHash, nil, 0)
		if err != nil {
			if logger != nil {
				logger.Warn("[manifest_exchange] fork bootstrap: fetch parent manifest", "err", err)
			}
			return
		}
		manifest, err := downloader.ParseV2(data)
		if err != nil {
			if logger != nil {
				logger.Warn("[manifest_exchange] fork bootstrap: parse parent manifest", "err", err)
			}
			return
		}
		out := v2ToPeerManifest(ForkBootstrapParentPeerID, "fork-bootstrap", manifest)
		if parentFilesPublic != nil {
			parentFilesPublic(torrentHashes(out)...)
		}
		if logger != nil {
			logger.Info("[manifest_exchange] fork bootstrap: publishing parent manifest as synthetic peer event",
				"parent", e.Parent,
				"blocks", len(out.Blocks),
				"caplin", len(out.Caplin),
				"meta", len(out.Meta),
				"salt", len(out.Salt),
				"domains", len(out.Domains))
		}
		bus.Publish(out)
	}()
}

// onPeerConnected reads the peer's manifest ENR entry and kicks off a
// manifest fetch in a goroutine. If the peer has no ENR entry or the
// advertised InfoHash is zero, the event is silently dropped — the peer
// doesn't advertise a V2 manifest.
//
// When a TrustConfig is set, peers currently on the blacklist are
// skipped here without spending a fetch. Trust-cached peers proceed
// through fetchAndPublish; the cache is consulted again there to
// short-circuit the UCAN re-verification path.
func (p *Provider) onPeerConnected(e sentry.PeerConnected) {
	if e.Peer == nil {
		return
	}
	peerID := e.Peer.ID().String()

	var ct enr.Manifest
	if err := e.Peer.Record().Load(&ct); err != nil {
		if p.log != nil {
			p.log.Debug("[manifest_exchange] onPeerConnected: no manifest in ENR", "peer", peerID[:16], "err", err)
		}
		return
	}
	if ct.InfoHash == ([20]byte{}) {
		if p.log != nil {
			p.log.Debug("[manifest_exchange] onPeerConnected: zero info-hash", "peer", peerID[:16])
		}
		return
	}
	if p.log != nil {
		p.log.Info("[manifest_exchange] onPeerConnected: triggering fetch", "peer", peerID[:16], "infoHash", fmt.Sprintf("%x", ct.InfoHash[:8]))
	}

	// Extract BT endpoint from the ENR so the fetcher can add the peer
	// as a direct torrent peer. Falls back to zero if absent — the
	// fetcher will rely on static peers or discovery in that case.
	var btPort enr.BT
	_ = e.Peer.Record().Load(&btPort)
	// Absent for a peer that advertises no identity, which leaves the
	// claim empty and the identity check inert.
	var claimedSCID enr.SCID
	_ = e.Peer.Record().Load(&claimedSCID)
	peerIP := e.Peer.IP()

	p.mu.Lock()
	if p.inflight == nil || p.ctx == nil {
		p.mu.Unlock()
		return
	}
	if _, exists := p.inflight[peerID]; exists {
		p.mu.Unlock()
		return
	}
	// Claim the inflight slot BEFORE releasing mu for the blacklist
	// probe. Two concurrent onPeerConnected for the same peerID can
	// otherwise both pass the exists-check, both release mu, both run
	// the probe, and — if this call's fetchAndPublish completes + fires
	// clearInflight before the peer arrives back at the second lock
	// (which happens under scheduler pressure when the fetcher is fast) —
	// the second call sees an empty slot and launches a duplicate fetch.
	// clearInflight is a safe no-op if UnbindBus has since nil'd the map.
	p.inflight[peerID] = struct{}{}
	state := p.trustState
	now := p.nowFn
	p.mu.Unlock()

	if state != nil && now != nil && state.blacklisted(peerID, now()) {
		p.clearInflight(peerID)
		return
	}

	p.mu.Lock()
	if p.inflight == nil || p.ctx == nil {
		p.mu.Unlock()
		return
	}
	ctx := p.ctx
	peerPub := e.Peer.Pubkey()
	p.fetchWG.Add(1)
	p.mu.Unlock()

	go func() {
		defer p.fetchWG.Done()
		p.fetchAndPublish(ctx, peerID, ct.InfoHash, ct.AttestationHash, ct.ResidencyHash, claimedSCID, peerIP, uint16(btPort), peerPub)
	}()
}

// onPeerDisconnected publishes flow.PeerDeparted so the orchestrator can
// release per-peer state.
//
// When TrustConfig.ReverifyOnReconnect is set, the peer's cached trust
// is also evicted so the next reconnect re-runs the UCAN check. This
// is the takeover-protection path — operators in adversarial
// environments accept the re-verification cost to defend against a
// compromised peer rotating keys between issuance and abuse.
func (p *Provider) onPeerDisconnected(e sentry.PeerDisconnected) {
	p.mu.Lock()
	bus := p.bus
	state := p.trustState
	cfg := p.trust
	residency := p.residency
	p.mu.Unlock()
	// A residency claim is about now, and a peer that has gone says nothing
	// about now. Unlike its manifest, which other peers also advertise, only
	// this peer could speak for its own holdings.
	residency.Forget(e.PeerID)
	if bus == nil {
		return
	}
	if state != nil && cfg != nil && cfg.ReverifyOnReconnect {
		state.forgetVerified(e.PeerID)
	}
	bus.Publish(flow.PeerDeparted{PeerID: e.PeerID})
}

// fetchAndPublish runs the full fetch → parse → (verify) → publish
// pipeline for a single peer. Runs in its own goroutine so multiple
// peer-connects can proceed in parallel without serialising on the
// bus handler.
//
// When TrustConfig is set, the pipeline gains a verification step
// between parse and publish (gateOnBundle): fetch the proof bundle the
// manifest names, walk it to a configured trust root, and only publish
// PeerManifestReceived on success. Failures are warn-logged and the
// peer is added to the in-memory blacklist for
// trust.BlacklistDuration.
func (p *Provider) fetchAndPublish(ctx context.Context, peerID string, infoHash, attestationHash, residencyHash [20]byte, claimed enr.SCID, peerIP net.IP, peerPort uint16, peerPub *ecdsa.PublicKey) {
	defer p.clearInflight(peerID)

	p.mu.Lock()
	fetcher := p.fetcher
	logger := p.log
	bus := p.bus
	cfg := p.trust
	state := p.trustState
	now := p.nowFn
	validator := p.canonicalValidator
	anchorValidator := p.anchorValidator
	residency := p.residency
	cacheDir := p.cacheDir
	p.mu.Unlock()
	if fetcher == nil || bus == nil {
		return
	}
	refuse := func(reason string) { bus.Publish(flow.PeerManifestRefused{PeerID: peerID, Reason: reason}) }

	data, err := fetcher.FetchPeerManifestV2(ctx, peerID, infoHash, peerIP, peerPort)
	if err != nil {
		logger.Warn("[manifest_exchange] fetch peer manifest", "peer", peerID, "err", err)
		return
	}

	manifest, err := downloader.ParseV2(data)
	if err != nil {
		logger.Warn("[manifest_exchange] parse peer manifest", "peer", peerID, "err", err)
		return
	}

	// A peer that claims an identity must be in that identity's binding
	// set. Inert for a peer that claims none.
	logFetcher, _ := fetcher.(identityLogFetcher)
	peerLog, err := verifyPeerIdentity(ctx, logFetcher, peerID, claimed, manifest.IdentityLogHash,
		manifest.IdentityLogCID, documentStore(cfg), peerIP, peerPort, peerPub, now())
	if err != nil {
		logger.Warn("[manifest_exchange] peer manifest dropped — identity claim", "err", err)
		refuse("identity claim: " + err.Error())
		return
	}

	// The publisher's own word about these exact bytes, checked against the
	// bytes rather than against whatever delivered them. It is per-manifest,
	// so it is never cached with the peer's trust verdict.
	attestFetcher, _ := fetcher.(attestationFetcher)
	if attestErr := verifyManifestAttestation(ctx, attestFetcher, peerID, claimed, attestationHash,
		data, peerLog, peerIP, peerPort, now()); attestErr != nil {
		logger.Warn("[manifest_exchange] peer manifest dropped — attestation", "err", attestErr)
		refuse("attestation: " + attestErr.Error())
		return
	}

	// Fork-ID early-reject: drop the peer manifest before any other
	// validation when its declared chain identity is incompatible with
	// the local node's. Cheapest gate; see fork-spec.md § Identification.
	p.mu.Lock()
	forkIDFilter := p.forkIDFilter
	forkPostCutValidator := p.forkPostCutValidator
	p.mu.Unlock()
	if forkIDFilter != nil {
		if forkIDFilterErr := forkIDFilter(manifest); forkIDFilterErr != nil {
			logger.Warn("[manifest_exchange] peer manifest dropped — fork-ID incompatible",
				"peer", peerID, "forkIDFilterErr", forkIDFilterErr)
			refuse("fork ID: " + forkIDFilterErr.Error())
			return
		}
	}

	// Fork post-cut reject: a fork publisher must not advertise pre-cut
	// files (they belong to parent canonicity). Runs before the trust
	// gate so a malformed manifest costs no UCAN work.
	if forkPostCutValidator != nil {
		if forkPostCutValidatorErr := forkPostCutValidator(manifest); forkPostCutValidatorErr != nil {
			logger.Warn("[manifest_exchange] peer manifest dropped — fork post-cut violation",
				"peer", peerID, "forkPostCutValidatorErr", forkPostCutValidatorErr)
			refuse("fork post-cut: " + forkPostCutValidatorErr.Error())
			return
		}
	}

	// Anchor check before the trust gate: it needs no fetch and no UCAN work,
	// and an entry contradicting the chain is wrong whoever published it.
	if anchorValidator != nil {
		manifest = anchorValidator(manifest)
		if manifest == nil {
			refuse("anchor: nothing left after the anchor check")
			return
		}
	}

	// Trust gate. Skipped entirely when trust is unconfigured, and then
	// nothing votes — canonicity is not something an unverified peer can
	// contribute to. On success the gate yields the authority the Layer 1
	// quorum view counts this advertisement under.
	var issuer []byte
	if cfg != nil {
		issuer, err = p.gateOnBundle(ctx, peerID, claimed, manifest, peerIP, peerPort, peerPub, cfg, state, now, logger)
		switch {
		case err != nil && cfg.Transition:
			logger.Debug("[manifest_exchange] unproven peer supplies without a vote (transition)", "peer", peerID, "err", err)
			issuer = nil
		case err != nil:
			refuse("trust gate: " + err.Error())
			return
		}
	}

	// Consumer-side canonical validation per the three-layer model
	// (docs/plans/20260515-three-layer-snapshot-distribution.md).
	// Drops entries whose (name, hash) doesn't match any accepted
	// canonical version. The peer's other valid entries pass through;
	// only mismatches are filtered.
	if validator != nil {
		manifest = validator(issuer, manifest)
		if manifest == nil {
			logger.Warn("[manifest_exchange] peer manifest fully filtered against canonical",
				"peer", peerID)
			refuse("no entry is canonical")
			return
		}
	}

	// Disk cache of validated peer manifests. Lets the node survive
	// restarts without re-fetching every peer's manifest, and lets us
	// re-seed peers' manifests so peer A going offline doesn't mean
	// peer A's content set disappears from the swarm.
	if cacheDir != "" {
		if err := writePeerManifestCache(cacheDir, peerID, data); err != nil {
			// Log but continue — caching is best-effort; the bus
			// publish is the load-bearing path.
			logger.Warn("[manifest_exchange] cache peer manifest",
				"peer", peerID, "err", err)
		}
	}

	// Residency last: it is worth a fetch only for a peer whose
	// advertisement is being kept, and a peer that names no document says
	// nothing about what it holds rather than saying it holds nothing.
	if residency != nil && residencyHash != ([20]byte{}) {
		if resErr := p.observeResidency(ctx, fetcher, residency, peerID, residencyHash, peerIP, peerPort); resErr != nil {
			logger.Warn("[manifest_exchange] peer manifest dropped — residency", "peer", peerID, "err", resErr)
			refuse("residency: " + resErr.Error())
			return
		}
	}

	bus.Publish(v2ToPeerManifest(peerID, hex.EncodeToString(infoHash[:]), manifest))
}

// residencyFetcher fetches a peer's residency document by the locator in its
// record.
type residencyFetcher interface {
	FetchPeerResidency(ctx context.Context, peerID string, infoHash [20]byte, peerIP net.IP, peerPort uint16) ([]byte, error)
}

// observeResidency takes in a peer's account of what it holds. A document it
// named but cannot deliver, or one that does not parse, is a fault in the
// peer: naming a document is a claim that it exists and is readable.
func (p *Provider) observeResidency(
	ctx context.Context,
	fetcher any,
	view *downloader.ResidencyView,
	peerID string,
	hash [20]byte,
	peerIP net.IP,
	peerPort uint16,
) error {
	resFetcher, ok := fetcher.(residencyFetcher)
	if !ok {
		return nil
	}
	body, err := resFetcher.FetchPeerResidency(ctx, peerID, hash, peerIP, peerPort)
	if err != nil {
		return fmt.Errorf("fetch: %w", err)
	}
	doc, err := downloader.ParseResidency(body)
	if err != nil {
		return err
	}
	view.Observe(peerID, doc)
	return nil
}

// writePeerManifestCache atomically writes a peer's chain.toml bytes
// to cacheDir/chain.<peer_id>.toml. Existing files are overwritten —
// peers' manifests can be refreshed on every reconnect, and the disk
// cache is best-effort recovery state, not authoritative storage.
//
// Atomic via write-temp-then-rename so a crash mid-write doesn't
// leave partial content visible.
func writePeerManifestCache(cacheDir, peerID string, data []byte) error {
	if err := os.MkdirAll(cacheDir, 0o755); err != nil {
		return fmt.Errorf("mkdir cache dir: %w", err)
	}
	final := filepath.Join(cacheDir, "chain."+peerID+".toml")
	tmp := final + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return fmt.Errorf("write tmp: %w", err)
	}
	if err := os.Rename(tmp, final); err != nil {
		_ = dirutil.RemoveFile(tmp)
		return fmt.Errorf("rename: %w", err)
	}
	return nil
}

// gateOnBundle decides whether a peer's advertisement counts, by walking the
// proof bundle it publishes alongside its manifest.
//
// The bundle is addressed to the peer's identity, so a peer that claims none
// is refused here: there is no audience to match a delegation against, and an
// advertisement nobody can be held to is not an advertisement. The identity
// itself was settled before this ran, against the peer's devp2p key.
//
// Returns the principal the advertisement votes under, which is the one the
// trust root named — not the peer. On any failure the peer is blacklisted for
// cfg.BlacklistDuration. Success caches the verdict until the chain's
// earliest expiry, so a reconnect short-circuits.
func (p *Provider) gateOnBundle(
	ctx context.Context,
	peerID string,
	claimed enr.SCID,
	manifest *downloader.ChainTomlV2,
	peerIP net.IP,
	peerPort uint16,
	peerPub *ecdsa.PublicKey,
	cfg *TrustConfig,
	state *trustState,
	nowFn func() time.Time,
	logger log.Logger,
) ([]byte, error) {
	if identity, ok := state.trusted(peerID, nowFn()); ok {
		return identity, nil
	}

	now := nowFn()
	reject := func(msg string, err error, args ...any) ([]byte, error) {
		args = append([]any{"peer", peerID}, args...)
		if err != nil {
			args = append(args, "err", err)
		}
		logger.Warn("[manifest_exchange] trust gate: "+msg, args...)
		state.markBlacklisted(peerID, now.Add(cfg.blacklistDuration()))
		if err != nil {
			return nil, fmt.Errorf("%s: %w", msg, err)
		}
		return nil, errors.New(msg)
	}

	if peerPub == nil {
		return reject("peer has no pubkey", nil)
	}
	if claimed == (enr.SCID{}) {
		return reject("peer claims no identity, and a grant is addressed to one", nil)
	}
	audience := scid.DIDPrefix + base58.Encode(claimed[:])

	if manifest.AuthorityUCANHash == "" {
		return reject("manifest names no proof bundle", nil)
	}
	bundleHashBytes, err := hex.DecodeString(manifest.AuthorityUCANHash)
	if err != nil || len(bundleHashBytes) != 20 {
		return reject("malformed bundle hash", nil, "bundle_hash", manifest.AuthorityUCANHash)
	}
	var bundleHash [20]byte
	copy(bundleHash[:], bundleHashBytes)
	raw, err := sidecar(cfg.Documents, "proof bundle", manifest.AuthorityUCANCID, func() ([]byte, error) {
		return cfg.Fetcher.FetchPeerUCAN(ctx, peerID, bundleHash, peerIP, peerPort)
	})
	if err != nil {
		return reject("proof bundle", err)
	}
	bundle, err := snapshotauth.ParseBundle(raw)
	if err != nil {
		return reject("parse proof bundle", err)
	}

	resolve, err := bundle.Resolver(cfg.Verifier.RootLogs())
	if err != nil {
		return reject("proof bundle logs", err)
	}
	if cfg.Ratchet != nil {
		resolve = snapshotauth.Ratcheted(resolve, cfg.Ratchet)
	}

	accepted, err := snapshotauth.AcceptBundle(bundle.Delegations, cfg.Verifier.RootDIDs(),
		audience, cfg.RequiredCommand, now, resolve, cfg.Revocations)
	votes := err == nil
	if err != nil && cfg.ServeCommand != "" {
		if served, serveErr := snapshotauth.AcceptBundle(bundle.Delegations, cfg.Verifier.RootDIDs(),
			audience, cfg.ServeCommand, now, resolve, cfg.Revocations); serveErr == nil {
			accepted, err = served, nil
		}
	}
	if err != nil {
		return reject("proof bundle verification", err)
	}

	if err := snapshotauth.ChainCutAgrees(accepted.Chain, cfg.CutBlock, resolve); err != nil {
		return reject("fork point", err)
	}
	if err := snapshotauth.ChainEdgeAgrees(accepted.Chain, resolve); err != nil {
		return reject("fork parent", err)
	}

	var identity []byte
	if votes {
		identity = []byte(accepted.Voter)
	}
	// Admission says the peer is worth downloading from; it does not say the
	// peer is worth telling what we hold. The tracker command is its own
	// grant, so it is asked for separately and a refusal is not a rejection.
	mayTrack := false
	if cfg.TrackCommand != "" {
		if _, trackErr := snapshotauth.AcceptBundle(bundle.Delegations, cfg.Verifier.RootDIDs(),
			audience, cfg.TrackCommand, now, resolve, cfg.Revocations); trackErr == nil {
			mayTrack = true
		}
	}
	state.markVerified(peerID, chainExpiry(accepted.Chain), identity, mayTrack)
	logger.Debug("[manifest_exchange] trust gate: peer trusted",
		"peer", peerID, "root", accepted.Root, "voter", accepted.Voter)
	return identity, nil
}

// chainExpiry is when the weakest link in a chain runs out, which is when the
// whole chain does. The zero time means no link expires.
func chainExpiry(chain []*ucan.Delegation) time.Time {
	var earliest time.Time
	for _, d := range chain {
		if d.Expires == nil {
			continue
		}
		at := time.Unix(*d.Expires, 0)
		if earliest.IsZero() || at.Before(earliest) {
			earliest = at
		}
	}
	return earliest
}

func (p *Provider) clearInflight(peerID string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.inflight == nil {
		return
	}
	delete(p.inflight, peerID)
}

func torrentHashes(m flow.PeerManifestReceived) [][20]byte {
	var out [][20]byte
	add := func(entries []*snapshot.FileEntry) {
		for _, e := range entries {
			out = append(out, e.TorrentHash)
		}
	}
	add(m.Blocks)
	add(m.Caplin)
	add(m.Meta)
	add(m.Salt)
	for _, entries := range m.Domains {
		add(entries)
	}
	return out
}
