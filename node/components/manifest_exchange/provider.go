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
// every peer-connect event from sentry it reads the peer's chain-toml
// ENR entry, fetches the peer's V2 manifest via the downloader
// (BitTorrent), parses it, and publishes flow.PeerManifestReceived so the
// flow orchestrator can compute gap-fill downloads.
//
// Nodes wired to a real P2P network drive manifest exchange through this
// component. The sentry.AnnouncePeerManifest direct-publish path remains
// available for harness tests that don't exercise the full lifecycle.
package manifest_exchange

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	dirutil "github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/downloader"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/node/app/event"
	"github.com/erigontech/erigon/node/components/sentry"
	"github.com/erigontech/erigon/node/components/snapshotauth"
	"github.com/erigontech/erigon/node/components/storage/flow"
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

	// unauthenticatedVoting counts a peer's advertisement under its own key
	// when no trust gate is configured. See SetUnauthenticatedVoting.
	unauthenticatedVoting bool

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

// SetUnauthenticatedVoting makes each peer its own authority when no trust
// gate is configured (--snapshot.trust-roots=any). Credentials are not
// checked, so the only identity available is the peer's own key and the
// quorum is Sybil-open. Off by default: a node with no trust root refuses to
// start rather than reaching this.
func (p *Provider) SetUnauthenticatedVoting(enabled bool) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.unauthenticatedVoting = enabled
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
		if len(cfg.RequiredCapabilities) == 0 {
			return fmt.Errorf("manifest_exchange.SetTrust: TrustConfig.RequiredCapabilities is empty (would reject every peer)")
		}
		p.trust = cfg
		p.trustState = newTrustState()
	} else {
		p.trust = nil
		p.trustState = nil
	}
	return nil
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

// onPeerConnected reads the peer's chain-toml ENR entry and kicks off a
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

	var ct enr.ChainToml
	if err := e.Peer.Record().Load(&ct); err != nil {
		if p.log != nil {
			p.log.Debug("[manifest_exchange] onPeerConnected: no chain-toml in ENR", "peer", peerID[:16], "err", err)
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
		p.fetchAndPublish(ctx, peerID, ct.InfoHash, ct.ContentUCANHash, claimedSCID, peerIP, uint16(btPort), peerPub)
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
	p.mu.Unlock()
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
// When TrustConfig is set, the pipeline gains the two-UCAN
// verification step between parse and publish (gateOnUCAN): fetch the
// Content UCAN by the ENR's ContentUCANHash and the Authority UCAN by
// the manifest's AuthorityUCANHash, run the full chain, and only
// publish PeerManifestReceived on success. Failures are warn-logged
// and the peer is added to the in-memory blacklist for
// trust.BlacklistDuration.
func (p *Provider) fetchAndPublish(ctx context.Context, peerID string, infoHash, contentUCANHash [20]byte, claimed enr.SCID, peerIP net.IP, peerPort uint16, peerPub *ecdsa.PublicKey) {
	defer p.clearInflight(peerID)

	p.mu.Lock()
	fetcher := p.fetcher
	logger := p.log
	bus := p.bus
	cfg := p.trust
	state := p.trustState
	now := p.nowFn
	validator := p.canonicalValidator
	unauthenticatedVoting := p.unauthenticatedVoting
	cacheDir := p.cacheDir
	p.mu.Unlock()
	if fetcher == nil || bus == nil {
		return
	}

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
	if err := verifyPeerIdentity(ctx, logFetcher, peerID, claimed, manifest.IdentityLogHash,
		peerIP, peerPort, peerPub, now()); err != nil {
		logger.Warn("[manifest_exchange] peer manifest dropped — identity claim", "err", err)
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
		if err := forkIDFilter(manifest); err != nil {
			logger.Warn("[manifest_exchange] peer manifest dropped — fork-ID incompatible",
				"peer", peerID, "err", err)
			return
		}
	}

	// Fork post-cut reject: a fork publisher must not advertise pre-cut
	// files (they belong to parent canonicity). Runs before the trust
	// gate so a malformed manifest costs no UCAN work.
	if forkPostCutValidator != nil {
		if err := forkPostCutValidator(manifest); err != nil {
			logger.Warn("[manifest_exchange] peer manifest dropped — fork post-cut violation",
				"peer", peerID, "err", err)
			return
		}
	}

	// Trust gate. Skipped entirely when trust is unconfigured, and then
	// nothing votes — canonicity is not something an unauthenticated peer
	// can contribute to. On success the gate yields the authority the
	// Layer 1 quorum view counts this advertisement under.
	var issuer []byte
	switch {
	case cfg != nil:
		var ok bool
		issuer, ok = p.gateOnUCAN(ctx, peerID, data, manifest, contentUCANHash, peerIP, peerPort, peerPub, cfg, state, now, logger)
		if !ok {
			return
		}
	case unauthenticatedVoting && peerPub != nil:
		issuer = compressedFromECDSA(peerPub)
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

	bus.Publish(v2ToPeerManifest(peerID, hex.EncodeToString(infoHash[:]), manifest))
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

// gateOnUCAN runs the consumer's two-UCAN verification chain for a
// peer (docs/plans/20260520-chaintoml-ucan-flow-spec.md). Returns true
// iff the peer is trusted — a cache hit, or a fresh pass of the full
// chain — in which case fetchAndPublish proceeds to the orchestrator
// publication.
//
// On any failure the peer is blacklisted for cfg.BlacklistDuration and
// the function returns false. Success caches the verified-until time,
// bounded by the earlier of the two UCANs' expiries, so the next
// reconnect short-circuits (unless ReverifyOnReconnect cleared it).
//
// The chain:
//  1. Fetch the Content UCAN by contentUCANHash (from the peer's ENR).
//  2. Decode it; verify its signature against its own issuer.
//  3. It must be self-issued by this peer (issuer == peer pubkey) — a
//     peer cannot present another operator's Content UCAN.
//  4. It must carry the capability chain.v2:hash:<sha256(manifest)> —
//     i.e. it attests THESE manifest bytes, not some other manifest.
//  5. Its NotBefore/Expires window must cover now.
//  6. Fetch the Authority UCAN by manifest.AuthorityUCANHash and bind
//     it: sha256(authority CBOR) must equal the Content UCAN's
//     ParentHash, so the Content UCAN names this exact Authority UCAN.
//  7. Verifier.Verify traces the Authority UCAN to a configured trust
//     root, with audience == the Content UCAN's issuer (the Authority
//     UCAN must delegate to the key that self-issued the Content UCAN)
//     and the required capabilities. A nil parent resolver supports a
//     root or single-link Authority UCAN; a multi-hop re-delegation
//     fails closed.
func (p *Provider) gateOnUCAN(
	ctx context.Context,
	peerID string,
	manifestBytes []byte,
	manifest *downloader.ChainTomlV2,
	contentUCANHash [20]byte,
	peerIP net.IP,
	peerPort uint16,
	peerPub *ecdsa.PublicKey,
	cfg *TrustConfig,
	state *trustState,
	nowFn func() time.Time,
	logger log.Logger,
) ([]byte, bool) {
	if identity, ok := state.trusted(peerID, nowFn()); ok {
		// Cache hit — chain previously verified, still in its validity
		// window. Skip the re-fetch + re-verify.
		return identity, true
	}

	now := nowFn()
	reject := func(msg string, args ...any) ([]byte, bool) {
		logger.Warn("[manifest_exchange] UCAN gate: "+msg, args...)
		state.markBlacklisted(peerID, now.Add(cfg.blacklistDuration()))
		return nil, false
	}

	if peerPub == nil {
		return reject("peer has no pubkey", "peer", peerID)
	}
	if contentUCANHash == ([20]byte{}) {
		return reject("peer ENR carries no Content UCAN hash", "peer", peerID)
	}

	// 1-2. Fetch + decode + signature.
	cuBytes, err := cfg.Fetcher.FetchPeerContentUCAN(ctx, peerID, contentUCANHash, peerIP, peerPort)
	if err != nil {
		return reject("fetch Content UCAN", "peer", peerID, "err", err)
	}
	cu, err := snapshotauth.Decode(cuBytes)
	if err != nil {
		return reject("decode Content UCAN", "peer", peerID, "err", err)
	}
	if err := cu.VerifySignature(); err != nil {
		return reject("Content UCAN signature", "peer", peerID, "err", err)
	}

	// 3. Self-issued by this peer.
	if !bytes.Equal(cu.Issuer, compressedFromECDSA(peerPub)) {
		return reject("Content UCAN not issued by this peer", "peer", peerID)
	}

	// 4. Attests THESE manifest bytes.
	sum := sha256.Sum256(manifestBytes)
	wantCap := snapshotauth.ContentHashCapability(hex.EncodeToString(sum[:]))
	if !containsCapability(cu.Capabilities, wantCap) {
		return reject("Content UCAN does not attest this manifest", "peer", peerID)
	}

	// 5. Content UCAN time window.
	if !delegationTimeValid(cu, now) {
		return reject("Content UCAN outside its validity window", "peer", peerID)
	}

	// 6. Resolve + bind the Authority UCAN.
	if len(cu.ParentHash) == 0 {
		return reject("Content UCAN has no Authority parent", "peer", peerID)
	}
	if manifest.AuthorityUCANHash == "" {
		return reject("manifest carries no AuthorityUCANHash", "peer", peerID)
	}
	authHashBytes, err := hex.DecodeString(manifest.AuthorityUCANHash)
	if err != nil || len(authHashBytes) != 20 {
		return reject("malformed AuthorityUCANHash", "peer", peerID, "authority_ucan_hash", manifest.AuthorityUCANHash)
	}
	var authHash [20]byte
	copy(authHash[:], authHashBytes)
	authBytes, err := cfg.Fetcher.FetchPeerUCAN(ctx, peerID, authHash, peerIP, peerPort)
	if err != nil {
		return reject("fetch Authority UCAN", "peer", peerID, "err", err)
	}
	if !bytes.Equal(snapshotauth.HashOf(authBytes), cu.ParentHash) {
		return reject("Authority UCAN does not match the Content UCAN's ParentHash", "peer", peerID)
	}

	// 7. Authority UCAN traces to a configured trust root.
	res, err := cfg.Verifier.Verify(authBytes, cu.Issuer, cfg.RequiredCapabilities, now, nil)
	if err != nil {
		return reject("Authority UCAN verification", "peer", peerID, "err", err)
	}

	// Trusted. Cache until the earlier of the two UCANs' expiries.
	identity := voterIdentity(res)
	state.markVerified(peerID, earliestExpiry(cu.Expires, res.Leaf.Expires), identity)
	logger.Debug("[manifest_exchange] UCAN gate: peer trusted (two-UCAN chain)",
		"peer", peerID, "root", res.MatchedRoot.SCID)
	return identity, true
}

// voterIdentity is the principal a vote counts under: the one the trust root
// delegated to. Every node below it in the chain shares it, so an operator
// running several nodes is one voter and cannot satisfy the quorum floor
// alone. A root that delegates straight to a node makes that node the
// authority, which is the root's choice to make.
func voterIdentity(res *snapshotauth.VerifyResult) []byte {
	if res == nil || len(res.Chain) == 0 {
		return nil
	}
	return res.Chain[0].Audience
}

// containsCapability reports whether caps includes want.
func containsCapability(caps []string, want string) bool {
	return slices.Contains(caps, want)
}

// delegationTimeValid reports whether now is within d's
// [NotBefore, Expires] window. Zero NotBefore means effective
// immediately; zero Expires means indefinite.
func delegationTimeValid(d *snapshotauth.Delegation, now time.Time) bool {
	unix := now.Unix()
	if d.NotBefore != 0 && unix < d.NotBefore {
		return false
	}
	if d.Expires != 0 && unix > d.Expires {
		return false
	}
	return true
}

// earliestExpiry returns the earlier of two unix-second expiry
// timestamps as a time.Time, treating 0 as "indefinite". When both are
// indefinite the result is the zero time — markVerified reads that as
// never-expires.
func earliestExpiry(a, b int64) time.Time {
	switch {
	case a == 0 && b == 0:
		return time.Time{}
	case a == 0:
		return time.Unix(b, 0)
	case b == 0:
		return time.Unix(a, 0)
	case a < b:
		return time.Unix(a, 0)
	default:
		return time.Unix(b, 0)
	}
}

// compressedFromECDSA returns the 33-byte compressed encoding of an
// ECDSA pubkey. Mirrors the helper in snapshotauth without re-exporting
// it (small enough that duplication beats a public dependency for a
// single internal call site).
func compressedFromECDSA(pub *ecdsa.PublicKey) []byte {
	if pub == nil || pub.X == nil || pub.Y == nil {
		return nil
	}
	return elliptic.MarshalCompressed(pub.Curve, pub.X, pub.Y)
}

func (p *Provider) clearInflight(peerID string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.inflight == nil {
		return
	}
	delete(p.inflight, peerID)
}
