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

package flow

import (
	"context"
	"encoding/hex"
	"fmt"
	"maps"
	"path"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/preverified"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/node/app/event"
	"github.com/erigontech/erigon/node/components/storage/snapshot"
	"github.com/erigontech/erigon/node/components/storage/validation"
)

// Storage is the narrow interface the Orchestrator needs from the storage
// layer. Production wires the real storage.Provider; tests wire MockStorage.
//
//   - Inventory exposes the current in-memory inventory for coverage and
//     membership queries. Callers must treat the returned value as read-only
//     with respect to orchestrator semantics — writes go through RecordFile
//     so storage can synchronise side effects (disk move, inventory bump,
//     notifications).
//   - RecordFile registers a newly downloaded file as locally present. The
//     implementation is responsible for making the file discoverable via
//     Inventory() on return.
type Storage interface {
	Inventory() *snapshot.Inventory
	RecordFile(*snapshot.FileEntry) error
}

// inventoryStorage adapts a bare *snapshot.Inventory to the Storage
// interface so the legacy New(bus, inv, logger) constructor keeps working
// without rippling through every caller.
//
// Optional fields (chain, snapDir) wire the validation phase. When
// chain is non-empty, RecordFile runs every validator before adding
// the file to the inventory. snapDir is the on-disk root the
// validator's ContentSource resolves against — only used when a
// validator in the chain actually reads bytes.
type inventoryStorage struct {
	inv     *snapshot.Inventory
	chain   validation.Chain
	snapDir string
}

func (s *inventoryStorage) Inventory() *snapshot.Inventory { return s.inv }

func (s *inventoryStorage) RecordFile(e *snapshot.FileEntry) error {
	if len(s.chain) > 0 {
		var content validation.ContentSource
		if s.snapDir != "" && e != nil && e.Name != "" {
			// ResolveExistingPath, not filepath.Join(snapDir, e.Name):
			// inventory entry names are bare basenames, but the file on
			// disk lives wherever the downloader wrote it — the kind
			// subdir (domain/, history/, …) in production (the publisher's
			// torrent info.Name carries the RelPathForName-prefixed form),
			// or the top level for legacy/preverified/flat-layout cases.
			// Joining the bare name unconditionally looks at the top level
			// and ContentNotEmpty reports "marked Local but not present on
			// disk", which fails RecordFile, leaves statePending stuck,
			// and never fires InitialStateReady.
			content = validation.FileContent{Path: snapshot.ResolveExistingPath(s.snapDir, e.Name)}
		}
		if err := s.chain.Validate(e, content); err != nil {
			return fmt.Errorf("validation: %w", err)
		}
	}
	_ = s.inv.AddFile(e)
	return nil
}

// NewInventoryStorage returns a Storage that wraps inv with an
// optional validation chain. snapDir is where on-disk validators
// resolve ContentSource paths — pass "" if no chain validator reads
// bytes (stage-1 metadata-only validators don't).
//
// An empty chain produces a passthrough adapter equivalent to the
// pre-validation behaviour. NewWithStorage(bus, NewInventoryStorage(
// inv, nil, ""), logger) is identical to New(bus, inv, logger).
func NewInventoryStorage(inv *snapshot.Inventory, chain validation.Chain, snapDir string) Storage {
	return &inventoryStorage{inv: inv, chain: chain, snapDir: snapDir}
}

// Orchestrator mediates between the Storage, the event bus, and the
// Downloader / Execution components. It subscribes to external signals
// (BlocksFlushed, PeerManifestReceived, DownloadComplete) and translates
// them into storage mutations or outbound event publications.
type Orchestrator struct {
	bus     event.EventBus
	storage Storage
	log     log.Logger

	// actor is the identity this orchestrator records its work under. Bytes it
	// registers came from a peer, so it acts as the downloader.
	actor snapshot.ActorID

	mu               sync.Mutex
	started          bool
	lastFlushedBlock atomic.Uint64

	// cutBlockBoundary and cutStepBoundary are where a cut's target sits on
	// each axis. Everything at or above them this node produces by replaying
	// forward, so no peer supplies it. Zero is no cut. Read while peerMu is
	// held, hence atomics.
	cutBlockBoundary atomic.Uint64
	cutStepBoundary  atomic.Uint64

	// peerFiles remembers peer-advertised entries by name so DownloadComplete
	// can reconstruct the file shape (domain, step range) without requiring
	// the download-side to echo it back. Keyed by file name.
	//
	// Each entry tracks the set of peer IDs currently advertising it. On
	// PeerDeparted we remove the peer from each entry's set; an entry whose
	// set becomes empty AND is not in `pending` is dropped. This is what
	// future UCAN peer-selection consumes (which trusted peers offer file
	// X) and what bounds the cache after long churn.
	//
	// pending tracks in-flight downloads so coverage queries include them —
	// this is how merge-divergence handling avoids redundantly downloading
	// unmerged equivalents of a range already being served by a merged file.
	peerMu    sync.RWMutex
	peerFiles map[string]*peerFileClaim
	pending   map[string]*snapshot.FileEntry

	// releasedNames are names a local decision gave up on rebuilding. They
	// are the only names reconsiderWants acts on. Guarded by peerMu.
	releasedNames map[string]struct{}

	// A failed download cannot tell "gone for good" — merged away by
	// the publisher — from "canonical but not served yet",
	// so a file a peer still claims is re-requested on a widening
	// backoff instead of being abandoned. Guarded by peerMu.
	redownloadBackoff  time.Duration
	redownloadTimers   map[string]*time.Timer
	redownloadAttempts map[string]int

	// peerManifests records the CURRENT file set each trusted peer
	// advertises — keyed by peerID, valued by (filename → entry). Each
	// PeerManifestReceived replaces the peer's entry (peers publish
	// self-contained snapshots, not diffs). Untrusted peers do not
	// enter this map. PeerDeparted removes the peer's entry.
	peerManifests map[string]map[string]*snapshot.FileEntry

	// canonicalOracle answers whether a (name, hex hash) binding belongs to
	// the chain's history, per the node's ledger — genesis v0 plus the
	// entries quorum has promoted. Canonicity is never derived from the
	// connected peers, which are only ever a sample of the network. Nil
	// only where no ledger is configured, and then a trusted peer's offer
	// stands on its own.
	canonicalOracle func(name, hash string) bool

	// catalogue lists the same ledger. The oracle only judges a binding
	// already in hand, so a node needing a coordinate no connected peer
	// offers has nothing left to ask; the listing is what lets it fetch
	// one by name. Nil where no ledger is configured.
	catalogue func() snapcfg.PreverifiedItems

	// offered is what some trusted peer currently serves AND the ledger
	// accepts. Recomputed via recomputeOffered (debounced by
	// offeredDebounce after each PeerManifestReceived / PeerDeparted).
	// OfferedChanged fires with the diff on transition.
	offered         map[string]*snapshot.FileEntry
	offeredDebounce time.Duration
	offeredTimer    *time.Timer

	// Phased scheduling: state-domain files are requested first; block
	// files are held in blocksQueued until the last state download
	// completes, at which point InitialStateReady fires and the queued
	// block requests are published. Execution can then replay blocks
	// forward while subsequent block transfers continue in parallel.
	//
	// statePending counts the state-domain downloads still in flight;
	// when it reaches zero after having been positive (or when we
	// initially observe a manifest with no state gap to fill),
	// InitialStateReady fires exactly once per orchestrator lifetime.
	//
	// stateDomainsSeen records which domains contributed to phase 1 so
	// the InitialStateReady payload can list them.
	statePending     int
	stateReadyFired  bool
	stateDomainsSeen map[snapshot.Domain]struct{}
	blocksQueued     []queuedBlock

	// initialDownloadsCompleteFired guards the one-shot
	// InitialDownloadsComplete event — fired the first time `pending`
	// is empty after stateReadyFired (all phase-1 and phase-2 downloads
	// drained). Guarded by peerMu, like stateReadyFired.
	initialDownloadsCompleteFired bool

	// phase1Files records the names of every file that contributes to
	// InitialStateReady's "ready" condition: state-domain + meta + salt +
	// block-header files. Populated by the request* paths AND by the
	// haveLocally branches there so a locally-present file at startup
	// still counts toward the indexing gate (its lifecycle still has to
	// advance through BuildMissedIndices → LifecycleIndexed before
	// downstream consumers can open it).
	//
	// Only used when postIndexed is non-nil — when nil (test harness,
	// legacy callers), InitialStateReady fires on statePending == 0 alone,
	// preserving pre-(C) behaviour.
	phase1Files map[string]struct{}

	// awaitingBootstrap blocks tryFireInitialStateReady until the
	// bootstrap-from-preverified synthetic manifest has been processed.
	// Set via MarkAwaitingBootstrap before Start when the Provider was
	// configured with --snap.bootstrap-from-preverified. Cleared by
	// onPeerManifestReceived when it sees PeerID == "bootstrap-preverified".
	//
	// Without this gate, the inventory ChangeSet watcher can fire
	// tryFireInitialStateReady on the first ChangeSet before
	// BootstrapFromPreverified has published its synthetic manifest —
	// phase1Files is empty in that window, so the gate opens on a
	// partial inventory view and execution fails on the next block
	// past the truncated tip.
	//
	// Read/written under peerMu (same as stateReadyFired).
	awaitingBootstrap bool

	// postIndexed is invoked once after every name in phase1Files has
	// reached LifecycleIndexed in the inventory AND statePending == 0
	// — i.e. all phase-1 downloads complete AND their accessors built.
	// On nil return: orchestrator fires InitialStateReady. On error:
	// orchestrator logs and waits for the next inventory ChangeSet to
	// retry. nil = no-op (skip the post-Indexed step; fire on the older
	// statePending == 0 gate alone). Production wires this via
	// SetPostIndexed to a closure that runs Snapshots.OpenFolder() +
	// agg.OpenFolder() + (future) FillDBFromSnapshots — the migration
	// path from the OtterSync-owned post-download bookkeeping. See
	// docs/plans/20260518-storage-owns-post-download-pipeline.md.
	postIndexed     func(ctx context.Context) error
	postIndexedDone bool

	// postIndexedErr is the last error postIndexed returned. Kept so the
	// gate can say why it is shut: the retry is driven by the next
	// inventory ChangeSet and reports nothing on its own.
	postIndexedErr error

	// postIndexedRecheck is how often the gate is re-evaluated without a
	// ChangeSet. Zero means defaultPostIndexedRecheck; tests shorten it.
	postIndexedRecheck time.Duration

	watchCancel context.CancelFunc
	watchDone   chan struct{}

	// refreshOwedFor names the late-arrived file whose reader refresh failed,
	// or is empty when none is owed.
	refreshOwedFor string

	// ctx is captured at Start() so async re-checks triggered from the
	// inventory ChangeSet subscription can call postIndexed with the
	// orchestrator's lifecycle ctx.
	ctx context.Context

	// Handlers are materialised once so Subscribe and Unsubscribe see the
	// same reflect.Value.Pointer(). Re-referencing a method value
	// (o.onXxx) allocates a fresh closure whose pointer the event bus
	// cannot reliably match against the one it recorded at Subscribe time.
	hBlocksFlushed        func(BlocksFlushed)
	hPeerManifestReceived func(PeerManifestReceived)
	hDownloadComplete     func(DownloadComplete)
	hDownloadFailed       func(DownloadFailed)
	hPeerDeparted         func(PeerDeparted)

	// trust gates DownloadRequested publication. Nil means trust-
	// everyone (default). Set via SetTrust before Start; mid-flight
	// reconfiguration is not supported.
	trust  TrustFilter
	wanted Wanted

	// proofVerifier re-checks a downloaded file's content against the
	// manifest's claimed ProofRoot before the orchestrator promotes the
	// file to TrustVerified. Nil means no re-verification (existing
	// behaviour); set via SetProofRootVerifier before Start.
	proofVerifier ProofRootVerifier
}

// defaultOfferedDebounce batches bursts of peer manifests within a
// rotation window into a single recompute. Long enough to absorb
// sub-second inter-peer skew; short enough to track the swarm under
// normal cadence.
const defaultOfferedDebounce = 3 * time.Second

// defaultPostIndexedRecheck bounds how long a dropped inventory ChangeSet can
// delay the post-Indexed gate.
const defaultPostIndexedRecheck = 5 * time.Second

// watchExitBound caps how long Close waits for the inventory watcher; a
// watcher past it is reported rather than waited on, since Close is on the
// node's shutdown path.
const watchExitBound = 5 * time.Second

// SetOfferedDebounce overrides the default recompute debounce. Must be
// called before Start. Tests use tiny values (tens of milliseconds) for
// fast convergence; production leaves the default.
func (o *Orchestrator) SetOfferedDebounce(d time.Duration) {
	if o == nil {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if d > 0 {
		o.offeredDebounce = d
	}
}

// SetCanonicalOracle installs the ledger the download gate asks. Without
// one the orchestrator cannot tell canonical from merely offered, and
// takes a trusted peer's offer at face value.
func (o *Orchestrator) SetCanonicalOracle(fn func(name, hash string) bool) {
	o.peerMu.Lock()
	defer o.peerMu.Unlock()
	o.canonicalOracle = fn
}

// SetCatalogue installs the ledger's own listing, which says what exists
// rather than whether one binding is canonical.
func (o *Orchestrator) SetCatalogue(fn func() snapcfg.PreverifiedItems) {
	o.peerMu.Lock()
	defer o.peerMu.Unlock()
	o.catalogue = fn
}

// CatalogueEntries returns every coordinate the ledger names, keyed by name,
// as entries a fetch can be built from. Reachability is not consulted: an
// entry here may need a supplier this node has yet to reach, which costs
// latency and is not the same as the coordinate not existing. Empty when no
// ledger is configured.
func (o *Orchestrator) CatalogueEntries() map[string]*snapshot.FileEntry {
	o.peerMu.RLock()
	catalogue := o.catalogue
	o.peerMu.RUnlock()
	if catalogue == nil {
		return nil
	}
	items := catalogue()
	out := make(map[string]*snapshot.FileEntry, len(items))
	for _, item := range items {
		hash, err := hex.DecodeString(item.Hash)
		if err != nil || len(hash) != len(snapshot.FileEntry{}.TorrentHash) {
			continue
		}
		entry := &snapshot.FileEntry{Name: item.Name}
		copy(entry.TorrentHash[:], hash)
		out[item.Name] = entry
	}
	return out
}

// Offered returns the file entries some trusted peer currently serves and
// the ledger accepts. The returned map is a clone; callers may mutate it
// without affecting orchestrator state. Empty means no trusted peer is
// advertising anything this node is allowed to fetch.
func (o *Orchestrator) Offered() map[string]*snapshot.FileEntry {
	o.peerMu.RLock()
	defer o.peerMu.RUnlock()
	return maps.Clone(o.offered)
}

// IsPublished reports whether the swarm has already agreed which bytes this
// name carries, so that a producer fetches it rather than answering a settled
// question a second time. The ledger naming it is enough: an agreed name stays
// the downloader's while no peer serves it, which is a stall rather than a
// licence to produce it.
func (o *Orchestrator) IsPublished(name string) bool {
	o.peerMu.RLock()
	_, offered := o.offered[name]
	catalogue := o.catalogue
	o.peerMu.RUnlock()
	if offered {
		return true
	}
	if catalogue == nil {
		return false
	}
	for _, item := range catalogue() {
		if item.Name == name {
			return true
		}
	}
	return false
}

// AgreedHash answers the hash the ledger has bound to a name, and whether it
// has bound one at all. Only the catalogue is asked: what a peer offers is a
// fact about that peer's disk, and which bytes a name stands for is the
// quorum's, so an offer must not be able to settle it.
func (o *Orchestrator) AgreedHash(name string) (string, bool) {
	if o == nil {
		return "", false
	}
	o.peerMu.RLock()
	catalogue := o.catalogue
	o.peerMu.RUnlock()
	if catalogue == nil {
		return "", false
	}
	for _, item := range catalogue() {
		if item.Name == name {
			return item.Hash, item.Hash != ""
		}
	}
	return "", false
}

// scheduleOfferedRecomputeLocked (re)arms the debounce timer. On fire it
// runs recomputeOffered. Timer is reset on each subsequent call so a
// burst of peer manifests batches into one recompute. Must be called
// with peerMu held.
func (o *Orchestrator) scheduleOfferedRecomputeLocked() {
	if o.offeredTimer != nil {
		o.offeredTimer.Stop()
	}
	o.offeredTimer = time.AfterFunc(o.offeredDebounce, o.recomputeOffered)
}

// recomputeOffered re-derives what the swarm serves and the ledger
// accepts. Publishes OfferedChanged on a transition, and
// DownloadSuperseded for each removed file that was still pending, so the
// Downloader drops the torrent rather than retrying against peers that no
// longer serve it.
func (o *Orchestrator) recomputeOffered() {
	o.peerMu.Lock()
	next := o.computeOfferedLocked()
	prev := o.offered
	added, removed := diffEntries(prev, next)
	o.offered = next
	cancels := collectSupersededPendingLocked(o.pending, next)
	for _, name := range cancels {
		delete(o.pending, name)
		if o.statePending > 0 {
			o.statePending--
		}
	}
	// After cancels have freed the coverage those narrower files held,
	// re-request newly offered files that a fresh requestGapsFor
	// would now admit. Handles the merge-transition case where the
	// added wider file was previously skipped as covered by the
	// narrower files sitting in pending.
	inv := o.storage.Inventory()
	offeredEntries := slices.Collect(maps.Values(next))
	offer := offeredFrom(offeredEntries)
	var toRequest []*snapshot.FileEntry
	for _, name := range added {
		entry := next[name]
		if entry == nil {
			continue
		}
		if _, already := o.pending[name]; already {
			continue
		}
		if o.haveLocally(entry.Domain, name) {
			continue
		}
		if inv != nil && inv.IsProducing(name) {
			continue
		}
		if !o.Wants(entry, offer) {
			continue
		}
		role := fileRole(name)
		if o.coverageForRoleLocked(entry.Domain, role).IsComplete(entry.FromStep, entry.ToStep) ||
			o.coveredByHeldBlockFile(entry) {
			continue
		}
		o.pending[name] = entry
		o.statePending++
		toRequest = append(toRequest, entry)
	}
	o.peerMu.Unlock()

	if len(added) > 0 || len(removed) > 0 {
		if merges := detectMergeTransitions(added, removed, next, prev); len(merges) > 0 {
			o.log.Info("[flow] merge-transition detected", "count", len(merges), "first", merges[0])
		}
		o.bus.Publish(OfferedChanged{Added: added, Removed: removed})
	}
	for _, name := range cancels {
		o.bus.Publish(DownloadSuperseded{FileName: name, Reason: "no-longer-offered"})
	}
	for _, entry := range toRequest {
		o.bus.Publish(DownloadRequested{
			FileName: entry.Name,
			InfoHash: entry.TorrentHash,
			Domain:   entry.Domain,
			Range:    entry.Range(),
		})
	}
}

// detectMergeTransitions finds cases where one or more removed files
// fit inside a newly-added wider file by step-range containment — a
// structural merge on the publisher side, not divergence. Returns the
// added file names that subsume ≥1 removed file for observability.
func detectMergeTransitions(
	added, removed []string,
	nextEntries, prevEntries map[string]*snapshot.FileEntry,
) []string {
	if len(added) == 0 || len(removed) == 0 {
		return nil
	}
	var merges []string
	for _, addedName := range added {
		wider := nextEntries[addedName]
		if wider == nil {
			continue
		}
		for _, removedName := range removed {
			narrower := prevEntries[removedName]
			if narrower == nil {
				continue
			}
			if wider.Kind != narrower.Kind {
				continue
			}
			if narrower.FromStep >= wider.FromStep && narrower.ToStep <= wider.ToStep &&
				(narrower.ToStep-narrower.FromStep) < (wider.ToStep-wider.FromStep) {
				merges = append(merges, addedName)
				break
			}
		}
	}
	return merges
}

// collectSupersededPendingLocked returns the names of pending files no
// longer offered. Continuing to fetch a file nobody serves wastes work and
// blocks statePending from draining.
func collectSupersededPendingLocked(
	pending map[string]*snapshot.FileEntry,
	offered map[string]*snapshot.FileEntry,
) []string {
	if len(pending) == 0 {
		return nil
	}
	var cancels []string
	for name := range pending {
		if _, ok := offered[name]; !ok {
			cancels = append(cancels, name)
		}
	}
	sort.Strings(cancels)
	return cancels
}

// isCanonicalForDownloadLocked asks the ledger whether this binding belongs
// to the chain's history. The entry reached us from a trusted peer's manifest,
// so availability is already answered; canonicity never is, by anything the
// connected peers can be made to say. Where no ledger is configured there is
// nothing to ask and a trusted peer's offer stands on its own.
func (o *Orchestrator) isCanonicalForDownloadLocked(entry *snapshot.FileEntry) bool {
	if entry == nil {
		return false
	}
	if o.canonicalOracle == nil {
		return true
	}
	return o.canonicalOracle(entry.Name, hex.EncodeToString(entry.TorrentHash[:]))
}

// computeOfferedLocked is what some trusted peer still serves and the ledger
// still accepts. A claim kept alive only by an in-flight download has no
// advertiser left and is not offered.
func (o *Orchestrator) computeOfferedLocked() map[string]*snapshot.FileEntry {
	out := make(map[string]*snapshot.FileEntry, len(o.peerFiles))
	for name, claim := range o.peerFiles {
		if claim == nil || claim.entry == nil || len(claim.peers) == 0 {
			continue
		}
		if !o.isCanonicalForDownloadLocked(claim.entry) {
			continue
		}
		out[name] = claim.entry
	}
	return out
}

// diffEntries returns names added and removed between the prior and next
// entry maps. Sorted for deterministic event payloads.
func diffEntries(prev, next map[string]*snapshot.FileEntry) (added, removed []string) {
	for name := range next {
		if _, ok := prev[name]; !ok {
			added = append(added, name)
		}
	}
	for name := range prev {
		if _, ok := next[name]; !ok {
			removed = append(removed, name)
		}
	}
	sort.Strings(added)
	sort.Strings(removed)
	return added, removed
}

// SetTrust attaches a TrustFilter that gates which peers the
// orchestrator will route DownloadRequested events to. Must be called
// before Start. Pass nil to clear (trust-everyone). A non-nil filter
// is consulted at the entry to every gap-fill request path; manifests
// from untrusted peers update peerFiles attribution but do not
// trigger downloads.
func (o *Orchestrator) SetTrust(t TrustFilter) error {
	if o == nil {
		return fmt.Errorf("flow.SetTrust: nil orchestrator")
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.started {
		return fmt.Errorf("flow.SetTrust: orchestrator already started")
	}
	o.trust = t
	return nil
}

// SetProofRootVerifier attaches a re-verifier that runs after each
// download completes — when the manifest claimed an Anchors block for
// the file (ProofRoot + AtBlock + AtTxNum). On verification failure
// the file stays at TrustNone, TrustPromoted is suppressed, and the
// orchestrator logs the mismatch.
//
// Must be called before Start. nil disables re-verification.
func (o *Orchestrator) SetProofRootVerifier(v ProofRootVerifier) error {
	if o == nil {
		return fmt.Errorf("flow.SetProofRootVerifier: nil orchestrator")
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.started {
		return fmt.Errorf("flow.SetProofRootVerifier: orchestrator already started")
	}
	o.proofVerifier = v
	return nil
}

// SetPostIndexed attaches a callback invoked AFTER every phase-1 file
// has reached LifecycleIndexed in the inventory AND statePending == 0,
// but BEFORE InitialStateReady fires. The callback owns the
// post-download "open files + seed MDBX" work that previously lived in
// stage_snapshots.go (OpenFolder, agg.OpenFolder, eventually
// FillDBFromSnapshots).
//
// Must be called before Start. nil disables the step (pre-(C) behaviour:
// fire on statePending == 0 alone).
//
// Idempotent: if the callback succeeds and InitialStateReady has been
// queued/fired, subsequent re-checks (triggered by inventory ChangeSets)
// will NOT re-invoke the callback.
//
// On error: logged at Warn; the orchestrator waits for the next inventory
// ChangeSet and retries. Persistent errors block InitialStateReady — a
// fail-loud signal that the caller's pipeline (e.g. OpenFolder) has a
// real problem to fix, NOT a hidden hang for the rest of the system.
//
// See docs/plans/20260518-storage-owns-post-download-pipeline.md for the
// destination architecture this hook supports.
func (o *Orchestrator) SetPostIndexed(fn func(ctx context.Context) error) error {
	if o == nil {
		return fmt.Errorf("flow.SetPostIndexed: nil orchestrator")
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.started {
		return fmt.Errorf("flow.SetPostIndexed: orchestrator already started")
	}
	o.postIndexed = fn
	return nil
}

// queuedBlock is a held-back block-file DownloadRequested that will be
// published after InitialStateReady fires.
type queuedBlock struct {
	entry  *snapshot.FileEntry
	peerID string
}

// TrustFilter gates which peers the orchestrator will route
// DownloadRequested events to. Production wires manifest_exchange's
// trust state (post-UCAN-verification); tests can use a stub. A nil
// filter on Orchestrator means trust-everyone — preserves the
// pre-UCAN behaviour.
//
// Trusted is consulted at gap-fill time. If a peer that earlier
// passed UCAN verification has since fallen out of trust (UCAN
// expired, or ReverifyOnReconnect cleared the cache on disconnect),
// the orchestrator skips publishing DownloadRequested even though
// the peer's prior manifest is still cached in peerFiles.
type TrustFilter interface {
	Trusted(peerID string) bool
}

// peerFileClaim is the orchestrator's per-file-name record of which
// peers currently advertise that file. The file shape (entry) is
// captured from the first advertiser; subsequent advertisers add to
// peers but never overwrite the shape — every honest advertiser of the
// same file name agrees on its (domain, range, infohash). When peers
// disagree, validation lives at a different layer (per
// feature-pluggable-validation-phase).
type peerFileClaim struct {
	entry *snapshot.FileEntry
	peers map[string]struct{}
	// generation is the manifest this claim's hash came from. Members of one
	// coordinate must come from the same generation: an accessor built from a
	// different primary indexes past the end of the one it is paired with.
	generation string
}

// warnOnMixedGenerationLocked reports every set whose members are claimed from
// more than one manifest generation. The pairing only breaks later, when a
// reader follows an accessor into a primary built from different bytes, so
// name it here where both sources are still known.
//
// Ask only once a manifest has been applied in full: it is recorded entry by
// entry, so mid-pass a set holds new members beside ones the same pass is
// about to replace.
func (o *Orchestrator) warnOnMixedGenerationLocked() {
	if o.log == nil {
		return
	}
	namesByGeneration := map[snapshot.SetKey]map[string]string{}
	for name, claim := range o.peerFiles {
		if claim == nil || claim.generation == "" {
			continue
		}
		set, ok := snapshot.SetKeyOf(name)
		if !ok {
			continue
		}
		if namesByGeneration[set] == nil {
			namesByGeneration[set] = map[string]string{}
		}
		namesByGeneration[set][claim.generation] = name
	}
	for set, names := range namesByGeneration {
		if len(names) < 2 {
			continue
		}
		generations := make([]string, 0, len(names))
		for generation := range names {
			generations = append(generations, generation)
		}
		slices.Sort(generations)
		o.log.Warn("[flow] coordinate spans manifest generations",
			"coordinate", fmt.Sprintf("%s.%d-%d", set.Type, set.From, set.To),
			"file", names[generations[0]], "generation", generations[0],
			"sibling", names[generations[1]], "siblingGeneration", generations[1])
	}
}

// New creates a flow orchestrator bound to the given bus and inventory.
// Neither is owned — the caller manages their lifecycles.
//
// Uses an adapter so the inventory is treated as the backing Storage; use
// NewWithStorage to plug in a richer storage implementation (e.g. MockStorage
// or the production storage.Provider).
func New(bus event.EventBus, inv *snapshot.Inventory, logger log.Logger) *Orchestrator {
	return NewWithStorage(bus, &inventoryStorage{inv: inv}, logger)
}

// NewWithStorage creates a flow orchestrator bound to the given bus and
// Storage. The orchestrator routes inventory reads through Storage.Inventory
// and newly downloaded files through Storage.RecordFile, so callers can
// intercept the "file landed" moment (e.g. to fire side effects or fail tests
// on unexpected files).
func NewWithStorage(bus event.EventBus, storage Storage, logger log.Logger) *Orchestrator {
	if logger == nil {
		logger = log.Root()
	}
	o := &Orchestrator{
		bus:                bus,
		storage:            storage,
		log:                logger,
		peerFiles:          make(map[string]*peerFileClaim),
		pending:            make(map[string]*snapshot.FileEntry),
		redownloadTimers:   make(map[string]*time.Timer),
		redownloadAttempts: make(map[string]int),
		peerManifests:      make(map[string]map[string]*snapshot.FileEntry),
		offered:            make(map[string]*snapshot.FileEntry),
		offeredDebounce:    defaultOfferedDebounce,
		stateDomainsSeen:   make(map[snapshot.Domain]struct{}),
		phase1Files:        make(map[string]struct{}),
	}
	if storage != nil {
		if inv := storage.Inventory(); inv != nil {
			o.actor = inv.IssueActor(snapshot.Downloader, "flow-orchestrator")
		}
	}
	o.hBlocksFlushed = o.onBlocksFlushed
	o.hPeerManifestReceived = o.onPeerManifestReceived
	o.hDownloadComplete = o.onDownloadComplete
	o.hDownloadFailed = o.onDownloadFailed
	o.hPeerDeparted = o.onPeerDeparted
	return o
}

// Start performs the startup sequence:
//  1. Registers subscriptions for inbound events.
//  2. Publishes InventoryLoaded with the current inventory state.
//
// Safe to call once per lifecycle. Returns an error on double-start.
func (o *Orchestrator) Start(ctx context.Context) error {
	o.mu.Lock()
	if o.started {
		o.mu.Unlock()
		return fmt.Errorf("flow orchestrator already started")
	}
	subs := []any{
		o.hBlocksFlushed,
		o.hPeerManifestReceived,
		o.hDownloadComplete,
		o.hDownloadFailed,
		o.hPeerDeparted,
	}
	for i, sub := range subs {
		if err := o.bus.Subscribe(sub); err != nil {
			// Roll back the subscriptions that did succeed.
			for j := range i {
				_ = o.bus.Unsubscribe(subs[j])
			}
			o.mu.Unlock()
			return fmt.Errorf("subscribe handler %d: %w", i, err)
		}
	}
	o.ctx = ctx
	o.started = true
	postIndexedWired := o.postIndexed != nil
	o.mu.Unlock()

	o.log.Info("[flow] orchestrator started", "handlers", len(subs), "postIndexed_wired", postIndexedWired)

	// Inventory ChangeSet subscription: re-evaluate the post-Indexed
	// gate on every inventory state transition (specifically, when a
	// phase-1 file reaches LifecycleIndexed). The orchestrator does NOT
	// use the inventory to learn about file arrivals — `DownloadComplete`
	// on the bus is the sole authoritative signal for that, per the
	// architectural contract that the downloader is the source of truth
	// for "the file is ready" (see
	// docs/plans/20260518-storage-owns-post-download-pipeline.md). The
	// inventory may discover files on disk via its own scan, but those
	// discoveries are "in an unknown state" until the downloader
	// confirms via DownloadComplete; the orchestrator deliberately
	// ignores Local=true that isn't backed by a DownloadComplete it
	// processed. The watcher runs on a context Close owns, because the one
	// Start is given outlives the orchestrator in production.
	if inv := o.storage.Inventory(); inv != nil {
		sub, unsub := inv.Subscribe()
		watchCtx, watchCancel := context.WithCancel(ctx)
		watchDone := make(chan struct{})
		o.mu.Lock()
		o.watchCancel, o.watchDone = watchCancel, watchDone
		o.mu.Unlock()
		go func() {
			defer close(watchDone)
			o.watchInventory(watchCtx, sub, unsub)
		}()
	}

	// Publish without holding the lock — handlers may re-enter the orchestrator.
	o.bus.Publish(InventoryLoaded{Inventory: o.storage.Inventory()})
	return nil
}

// watchInventory re-evaluates the post-Indexed gate on
// every inventory ChangeSet. Stops when ctx is done or the subscription
// closes. The retry-on-error semantics for postIndexed live in
// tryFireInitialStateReady — the watcher just triggers re-checks.
//
// File-arrival accounting is intentionally NOT done here: the
// orchestrator learns about file arrivals exclusively via the bus
// `DownloadComplete` path (onDownloadComplete). Disk-scan discoveries
// in the inventory are not authoritative.
func (o *Orchestrator) watchInventory(ctx context.Context, sub <-chan snapshot.ChangeSet, unsub func()) {
	defer unsub()
	// Inventory.notify drops a ChangeSet to any subscriber whose buffer is
	// full, so the edge that would re-open the gate can be lost — and losing
	// the last one leaves the node at head 0 with nothing to re-check it.
	// Re-check on a timer too, which bounds a dropped notification to a tick.
	recheck := o.postIndexedRecheck
	if recheck <= 0 {
		recheck = defaultPostIndexedRecheck
	}
	ticker := time.NewTicker(recheck)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			o.tryFireInitialStateReady(ctx)
			o.retryOwedReaderRefresh()
			o.reconsiderWants()
		case _, ok := <-sub:
			if !ok {
				return
			}
			o.tryFireInitialStateReady(ctx)
			o.reconsiderWants()
		}
	}
}

// Close drains any in-flight async handlers, unsubscribes, and marks the
// orchestrator stopped.
func (o *Orchestrator) Close() error {
	o.mu.Lock()
	if !o.started {
		o.mu.Unlock()
		return nil
	}
	o.started = false
	watchCancel, watchDone := o.watchCancel, o.watchDone
	o.watchCancel, o.watchDone = nil, nil
	o.mu.Unlock()

	if watchCancel != nil {
		watchCancel()
		select {
		case <-watchDone:
		case <-time.After(watchExitBound):
			o.log.Warn("[flow] inventory watcher did not exit", "bound", watchExitBound)
		}
	}

	o.peerMu.Lock()
	for name, t := range o.redownloadTimers {
		t.Stop()
		delete(o.redownloadTimers, name)
	}
	o.peerMu.Unlock()

	// Drain async handlers before unsubscribing so handlers can't be racing
	// with our teardown.
	o.bus.WaitAsync()
	for _, sub := range []any{
		o.hBlocksFlushed,
		o.hPeerManifestReceived,
		o.hDownloadComplete,
		o.hDownloadFailed,
		o.hPeerDeparted,
	} {
		if err := o.bus.Unsubscribe(sub); err != nil {
			o.log.Warn("[flow] unsubscribe", "err", err)
		}
	}
	return nil
}

// onBlocksFlushed enforces ordering invariant O3 (monotonically non-decreasing
// LatestBlock). Out-of-order events produce a warning and are dropped.
func (o *Orchestrator) onBlocksFlushed(e BlocksFlushed) {
	prev := o.lastFlushedBlock.Load()
	if e.LatestBlock < prev {
		o.log.Warn("[flow] out-of-order BlocksFlushed dropped", "prev", prev, "got", e.LatestBlock)
		return
	}
	o.lastFlushedBlock.Store(e.LatestBlock)
	if b := o.cutBlockBoundary.Load(); b > 0 && e.LatestBlock >= b {
		o.cutBlockBoundary.Store(0)
		o.cutStepBoundary.Store(0)
		o.log.Info("[flow] the node has produced past the cut, so its range is fetchable again", "boundary", b, "latest", e.LatestBlock)
	}
}

// onPeerManifestReceived computes the gap between local inventory and the
// peer's advertised coverage, then publishes a DownloadRequested for each
// file the peer has that we don't.
//
// Phased scheduling: state-domain gaps publish immediately and increment
// statePending; block-file gaps are held in blocksQueued until the state
// phase completes (InitialStateReady fires). If the manifest produces no
// state gap at all — either we already have all the state, or the peer
// only advertises blocks — InitialStateReady fires immediately at the
// end of this call so the queue drains.
func (o *Orchestrator) onPeerManifestReceived(e PeerManifestReceived) {
	totalEntries := len(e.Blocks) + len(e.Meta) + len(e.Salt) + len(e.Caplin)
	for _, d := range e.Domains {
		totalEntries += len(d)
	}
	o.log.Info("[flow] onPeerManifestReceived", "peer", e.PeerID, "entries", totalEntries,
		"domains", len(e.Domains), "blocks", len(e.Blocks), "meta", len(e.Meta), "salt", len(e.Salt), "caplin", len(e.Caplin))

	// Record the peer's current view — self-replacing snapshot semantics.
	// Untrusted peers are excluded so an untrusted advertiser cannot
	// pollute what this node believes the swarm serves.
	if o.trust == nil || o.trust.Trusted(e.PeerID) {
		files := make(map[string]*snapshot.FileEntry, totalEntries)
		for _, entries := range e.Domains {
			for _, entry := range entries {
				if entry != nil && entry.Name != "" {
					files[entry.Name] = entry
				}
			}
		}
		for _, entry := range e.Blocks {
			if entry != nil && entry.Name != "" {
				files[entry.Name] = entry
			}
		}
		for _, entry := range e.Caplin {
			if entry != nil && entry.Name != "" {
				files[entry.Name] = entry
			}
		}
		for _, entry := range e.Meta {
			if entry != nil && entry.Name != "" {
				files[entry.Name] = entry
			}
		}
		for _, entry := range e.Salt {
			if entry != nil && entry.Name != "" {
				files[entry.Name] = entry
			}
		}
		o.peerMu.Lock()
		o.peerManifests[e.PeerID] = files
		o.dropStaleClaimsLocked(e.PeerID, files)
		o.scheduleOfferedRecomputeLocked()
		o.peerMu.Unlock()
	}

	for domain, peerEntries := range e.Domains {
		o.requestGapsFor(domain, peerEntries, e.PeerID, e.Generation)
	}
	// Block files use zero Domain — handle separately.
	o.requestGapsFor("", e.Blocks, e.PeerID, e.Generation)

	// Non-ranged categories. Meta + salt are phase-1 prerequisites (the
	// EL can't start without the chain config / salts), so they count
	// toward statePending and gate initialStateReady. Caplin is phase 2
	// (EL doesn't need it to start exec, CL pulls it in the background).
	o.requestSimpleGaps(e.Meta, e.PeerID, e.Generation, true /* phase1 */)
	o.requestSimpleGaps(e.Salt, e.PeerID, e.Generation, true /* phase1 */)
	o.requestSimpleGaps(e.Caplin, e.PeerID, e.Generation, false /* phase1 */)

	o.peerMu.Lock()
	o.warnOnMixedGenerationLocked()
	o.peerMu.Unlock()

	// Clear awaitingBootstrap when the bootstrap-from-preverified
	// synthetic manifest finishes processing — by this point
	// phase1Files has been populated, so a subsequent gate evaluation
	// will see the right "phase1 not all Indexed" state instead of
	// the empty-and-firing-prematurely state. The PeerID sentinel
	// is set by Provider.bootstrapFromPreverified.
	if e.PeerID == "bootstrap-preverified" {
		o.peerMu.Lock()
		o.awaitingBootstrap = false
		o.peerMu.Unlock()
	}

	// If the state phase has nothing pending and hasn't fired yet, open
	// phase 2 now. Handles the all-local and blocks-only cases.
	o.peerMu.Lock()
	shouldFire := !o.stateReadyFired && o.statePending == 0
	o.peerMu.Unlock()
	if shouldFire {
		o.tryFireInitialStateReady(o.ctx)
	}
}

// MarkAwaitingBootstrap tells the orchestrator that a synthetic
// bootstrap-from-preverified manifest will arrive shortly and that
// tryFireInitialStateReady must not fire until that manifest has been
// processed. Must be called BEFORE Start — calling after Start is
// allowed but leaves a race window equal to the time between Start
// and the call.
//
// The orchestrator clears the flag automatically when it sees a
// PeerManifestReceived with PeerID == "bootstrap-preverified" (the
// sentinel set by Provider.bootstrapFromPreverified).
func (o *Orchestrator) MarkAwaitingBootstrap() {
	o.peerMu.Lock()
	o.awaitingBootstrap = true
	o.peerMu.Unlock()
}

// requestSimpleGaps emits DownloadRequested for non-ranged peer entries
// (caplin .seg, meta, salt) that aren't already local. Bypasses
// coverage logic since these files don't carry step semantics.
//
// phase1 controls participation in the initialStateReady gate:
//   - phase1=true  → request immediately AND count toward statePending,
//     so initialStateReady waits for these files. Use for meta and salt:
//     they are prerequisites for state to be *usable* (ReloadSalt needs
//     salt on disk before exec can start; meta carries the chain config).
//     Without this the gate releases before salt lands and OtterSync's
//     post-download bookkeeping errors with "salt not found on ReloadSalt".
//   - phase1=false → queue behind stateReadyFired (current "blocks gate"
//     behaviour). Use for caplin — the EL doesn't need it to start exec.
func (o *Orchestrator) requestSimpleGaps(peerEntries []*snapshot.FileEntry, peerID, generation string, phase1 bool) {
	if len(peerEntries) == 0 {
		return
	}

	// Always record peer-attribution (informational); skip downstream
	// only if the trust filter rejects the peer.
	o.peerMu.Lock()
	for _, entry := range peerEntries {
		o.recordPeerClaimLocked(entry, peerID, generation)
	}
	o.peerMu.Unlock()

	if o.trust != nil && !o.trust.Trusted(peerID) {
		return
	}

	offer := offeredFrom(peerEntries)
	toRequest := make([]*snapshot.FileEntry, 0, len(peerEntries))
	o.peerMu.Lock()
	for _, entry := range peerEntries {
		if !o.Wants(entry, offer) {
			continue
		}
		// Track phase-1 file names regardless of locality so the
		// post-Indexed gate in tryFireInitialStateReady waits for the
		// lifecycle to advance EVERY known phase-1 file to Indexed —
		// including ones that were locally present at startup but
		// haven't yet been indexed by the lifecycle driver.
		if phase1 {
			o.phase1Files[entry.Name] = struct{}{}
		}
		if o.haveLocally("", entry.Name) {
			continue
		}
		if _, pending := o.pending[entry.Name]; pending {
			continue
		}
		o.pending[entry.Name] = entry
		toRequest = append(toRequest, entry)
	}
	// Phase-1 entries (meta/salt) count toward statePending so
	// initialStateReady doesn't fire until they land on disk.
	if phase1 && len(toRequest) > 0 {
		o.statePending += len(toRequest)
	}
	holdForPhase2 := !phase1 && !o.stateReadyFired
	if holdForPhase2 {
		for _, entry := range toRequest {
			o.blocksQueued = append(o.blocksQueued, queuedBlock{entry: entry, peerID: peerID})
		}
	}
	o.peerMu.Unlock()

	if holdForPhase2 {
		return
	}

	for _, entry := range toRequest {
		o.bus.Publish(DownloadRequested{
			FileName:  entry.Name,
			InfoHash:  entry.TorrentHash,
			FromPeers: []string{peerID},
		})
	}
}

// requestGapsFor iterates peer entries for a single domain (or "" for blocks)
// and emits DownloadRequested for any file whose (domain, role, range) is not
// already served by a local or pending download.
//
// Matching is role-scoped: different file roles under the same range (.kv
// vs .kvi) are non-interchangeable, so coverage is checked per role. Within
// a role, a larger merged file subsumes smaller unmerged files — this is how
// merge-divergent peer manifests are rationalised without duplicate work.
func (o *Orchestrator) requestGapsFor(domain snapshot.Domain, peerEntries []*snapshot.FileEntry, peerID, generation string) {
	o.peerMu.Lock()
	for _, entry := range peerEntries {
		o.recordPeerClaimLocked(entry, peerID, generation)
	}
	o.peerMu.Unlock()

	if o.trust != nil && !o.trust.Trusted(peerID) {
		return
	}

	// Drop peer block entries that overlap what we already hold: a
	// peer's manifest may still list pre-unwind wide files we
	// deliberately trimmed, and re-fetching them re-materialises the
	// visible-set drift that InsertBlocks's frozen-skip check depends on
	// staying stable. Entries disjoint from local coverage are kept —
	// that is the peer-driven catch-up this path exists to serve, and it
	// is why this filter is not the publish-side filterDiscoveredByLocalTip
	// rule inverted: one decides what we can advertise, this one what we
	// still need to fetch.
	if domain == "" {
		peerEntries = filterPeerBlockEntriesByLocalCoverage(peerEntries, o.storage.Inventory())
	}

	// First pass: decide which entries to request and mark them pending under
	// a single lock, so subsequent coverage checks in the same manifest see
	// their own earlier selections. Phase-1 file tracking is folded into the
	// same pass: an entry is phase-1-eligible only when it will be present
	// on disk (already local, or scheduled for download). Manifest entries
	// that get deduped out — a smaller (un-merged) step range subsumed by a
	// larger merged sibling — are NOT eligible: the downloader skips them,
	// so the lifecycle never advances them to Indexed, and adding them to
	// phase1Files would deadlock tryFireInitialStateReady waiting for a
	// LifecycleIndexed signal that can never arrive.
	//
	// Phase-1 covers state-domain files AND every block file kind
	// (headers + bodies + transactions). Caplin .seg flows through
	// requestSimpleGaps (phase1=false) and is intentionally excluded from
	// the gate. InitialStateReady fires only after the full phase-1 set
	// is Indexed: postIndexed's FillDBFromSnapshots uses
	// blockReader.FrozenBlocks() with alignMin=true (min of headers,
	// bodies, transactions), so a missing block-kind collapses the
	// count to 0 and the seed becomes a no-op. Caplin's "headers only"
	// path uses BlockHeadersReady, an earlier signal — unaffected.
	toRequest := make([]*snapshot.FileEntry, 0, len(peerEntries))
	inv := o.storage.Inventory()
	// A coordinate whose members we hold at mixed generations must be
	// re-fetched whole, so holding the name is not enough to skip it.
	stale := staleCoordinates(peerEntries, o.heldHashes(domain))
	offer := offeredFrom(peerEntries)
	o.peerMu.Lock()
	for _, entry := range peerEntries {
		eligibleForPhase1 := domain != "" || entry.Kind != snapshot.KindCaplin
		if o.haveLocally(domain, entry.Name) && !coordinateIsStale(stale, entry.Name) {
			if eligibleForPhase1 {
				o.phase1Files[entry.Name] = struct{}{}
			}
			continue
		}
		// Local production is authoritative — skip files we removed
		// with intent to rebuild. A concurrent downloader .part → final
		// rename over an open reader mmap surfaces as a decompressor
		// SIGSEGV mid-recovery-exec (retire-race fix).
		if inv != nil && inv.IsProducing(entry.Name) {
			continue
		}
		if !o.Wants(entry, offer) {
			continue
		}
		if !o.isCanonicalForDownloadLocked(entry) {
			continue
		}
		role := fileRole(entry.Name)
		// A stale coordinate supplies its own coverage, so the range has
		// to be asked only once the generation is settled.
		if !coordinateIsStale(stale, entry.Name) &&
			(o.coverageForRoleLocked(domain, role).IsComplete(entry.FromStep, entry.ToStep) ||
				o.coveredByHeldBlockFile(entry)) {
			// Subsumed by a larger merged sibling already scheduled (or
			// locally present). Do not gate on this entry — it won't be
			// fetched and won't be indexed.
			continue
		}
		o.pending[entry.Name] = entry
		toRequest = append(toRequest, entry)
		if eligibleForPhase1 {
			o.phase1Files[entry.Name] = struct{}{}
		}
	}
	o.peerMu.Unlock()

	// Schedule later files first. Manifest-derived entries put both
	// state-step ranges and block-number ranges in FromStep / ToStep
	// (manifest_exchange/convert.go:parseBlockFileRange stores block
	// numbers there for block files — disk-scan entries use the
	// FromBlock/ToBlock axis but the orchestrator only ever sees
	// manifest-derived inputs here). Higher ToStep = more recent,
	// regardless of axis interpretation. Tip-first matters for blocks
	// specifically: Caplin's DownloadHistoricalBlocks targets the
	// latest header segment as its lowestBlockToReach, so landing the
	// highest-range *-headers.seg first collapses Caplin's wait.
	sort.SliceStable(toRequest, func(i, j int) bool {
		if toRequest[i].ToStep != toRequest[j].ToStep {
			return toRequest[i].ToStep > toRequest[j].ToStep
		}
		if toRequest[i].FromStep != toRequest[j].FromStep {
			return toRequest[i].FromStep > toRequest[j].FromStep
		}
		return toRequest[i].Name > toRequest[j].Name
	})

	// State-domain files and every block-file kind gate InitialStateReady
	// via the phase-1 set. Caplin .seg is phase 2 and routed elsewhere.
	phase1 := toRequest

	o.peerMu.Lock()
	if len(phase1) > 0 {
		o.statePending += len(phase1)
		if domain != "" {
			o.stateDomainsSeen[domain] = struct{}{}
		}
	}
	o.peerMu.Unlock()

	for _, entry := range phase1 {
		o.bus.Publish(DownloadRequested{
			FileName:  entry.Name,
			InfoHash:  entry.TorrentHash,
			FromPeers: []string{peerID},
			Domain:    domain,
			Range:     entry.Range(),
			Rebuilt:   coordinateIsStale(stale, entry.Name),
		})
	}
}

// fireInitialStateReady publishes InitialStateReady exactly once and
// drains any block-file DownloadRequested events queued while the state
// tryFireInitialStateReady evaluates all gates and, if every gate passes,
// runs postIndexed (once) and then fireInitialStateReady. Safe to call
// from any goroutine and at any time — re-entrant invocations are
// no-ops when the signal has already fired or gates are unsatisfied.
//
// Gate stack (all must hold before InitialStateReady fires):
//  1. !stateReadyFired                  — fire-once
//  2. statePending == 0                  — all phase-1 downloads done
//  3. every name in phase1Files is at LifecycleIndexed in the inventory
//     — accessors built, files openable
//  4. postIndexed(ctx) returns nil       — post-download bookkeeping done
//
// Gates 3 and 4 are skipped when postIndexed is nil (pre-(C) callers).
// In that mode, statePending == 0 alone triggers the fire, matching the
// historical semantics.
func (o *Orchestrator) tryFireInitialStateReady(ctx context.Context) {
	o.peerMu.Lock()
	if o.stateReadyFired {
		o.peerMu.Unlock()
		return
	}
	if o.awaitingBootstrap {
		o.log.Debug("[flow] tryFireInitialStateReady: blocked", "reason", "awaitingBootstrap")
		o.peerMu.Unlock()
		return
	}
	statePending := o.statePending
	if statePending > 0 {
		o.log.Debug("[flow] tryFireInitialStateReady: blocked", "reason", "statePending>0", "statePending", statePending)
		o.peerMu.Unlock()
		return
	}
	postIndexed := o.postIndexed
	postIndexedDone := o.postIndexedDone
	phase1 := o.phase1Files
	phase1Count := len(phase1)
	o.peerMu.Unlock()

	// Path A — no postIndexed wired: preserve the older semantics
	// (fire on statePending == 0). Tests + harness that don't set
	// postIndexed see no behaviour change.
	if postIndexed == nil {
		o.fireInitialStateReady()
		return
	}

	// Path B — postIndexed wired. Require all phase-1 files at
	// LifecycleIndexed before running postIndexed.
	indexedCount := 0
	var firstNotIndexed string
	if inv := o.storage.Inventory(); inv != nil {
		for name := range phase1 {
			e, ok := inv.GetByName(name)
			if !ok || e.State < snapshot.LifecycleIndexed {
				if firstNotIndexed == "" {
					firstNotIndexed = name
				}
				continue
			}
			indexedCount++
		}
		if indexedCount < phase1Count {
			o.log.Debug("[flow] tryFireInitialStateReady: blocked", "reason", "phase1 not all Indexed",
				"phase1_total", phase1Count, "phase1_indexed", indexedCount, "first_not_indexed", firstNotIndexed)
			return // not yet — next ChangeSet will re-trigger
		}
	}

	o.log.Info("[flow] tryFireInitialStateReady: gate open, invoking postIndexed", "phase1_total", phase1Count, "postIndexedDone", postIndexedDone)

	if !postIndexedDone {
		if err := postIndexed(ctx); err != nil {
			o.log.Warn("[flow] postIndexed failed; will retry on next ChangeSet", "err", err)
			o.peerMu.Lock()
			o.postIndexedErr = err
			o.peerMu.Unlock()
			return
		}
		o.peerMu.Lock()
		o.postIndexedDone = true
		o.postIndexedErr = nil
		o.peerMu.Unlock()
	}

	o.fireInitialStateReady()
}

// InitialStateGateReport names the gate holding InitialStateReady shut,
// with the counts that move while it progresses, and is empty once the
// signal has fired. Mirrors the stack in tryFireInitialStateReady. A
// caller watching the text for change can tell a start that is working
// from one that has stopped.
func (o *Orchestrator) InitialStateGateReport() string {
	if o == nil {
		return "nil orchestrator"
	}
	o.peerMu.Lock()
	fired := o.stateReadyFired
	awaiting := o.awaitingBootstrap
	statePending := o.statePending
	postIndexed := o.postIndexed
	postIndexedDone := o.postIndexedDone
	postIndexedErr := o.postIndexedErr
	phase1 := make([]string, 0, len(o.phase1Files))
	for name := range o.phase1Files {
		phase1 = append(phase1, name)
	}
	o.peerMu.Unlock()

	switch {
	case fired:
		return ""
	case awaiting:
		return "awaitingBootstrap: the bootstrap manifest has not been processed"
	case statePending > 0:
		return fmt.Sprintf("statePending=%d", statePending)
	case postIndexed == nil:
		return gateOpenReport
	}

	indexed, firstNotIndexed := 0, ""
	if o.storage != nil {
		if inv := o.storage.Inventory(); inv != nil {
			slices.Sort(phase1)
			for _, name := range phase1 {
				e, ok := inv.GetByName(name)
				if !ok || e.State < snapshot.LifecycleIndexed {
					if firstNotIndexed == "" {
						firstNotIndexed = name
					}
					continue
				}
				indexed++
			}
		}
	}
	if indexed < len(phase1) {
		return fmt.Sprintf("phase1 indexed %d/%d, waiting on %s", indexed, len(phase1), firstNotIndexed)
	}
	if !postIndexedDone {
		if postIndexedErr != nil {
			return fmt.Sprintf("postIndexed failed: %v", postIndexedErr)
		}
		return "postIndexed has not completed"
	}
	return gateOpenReport
}

// gateOpenReport marks a gate with nothing outstanding that has still not
// fired — the signal is on its way rather than blocked.
const gateOpenReport = "(gate open)"

// phase was in flight. Safe to call concurrently — the state-ready flag
// serialises.
func (o *Orchestrator) fireInitialStateReady() {
	o.peerMu.Lock()
	if o.stateReadyFired {
		o.peerMu.Unlock()
		return
	}
	o.stateReadyFired = true
	domains := make([]snapshot.Domain, 0, len(o.stateDomainsSeen))
	for d := range o.stateDomainsSeen {
		domains = append(domains, d)
	}
	slices.Sort(domains)
	queue := o.blocksQueued
	o.blocksQueued = nil
	o.peerMu.Unlock()

	o.bus.Publish(InitialStateReady{StateDomains: domains})
	for _, qb := range queue {
		// Defensive re-check: a peer that was trusted at queue time
		// may have fallen out of trust by drain time (UCAN expired,
		// peer disconnected with ReverifyOnReconnect=true). Drop the
		// queued request and clear pending so a future trusted
		// advertiser of the same file is free to request it.
		if o.trust != nil && !o.trust.Trusted(qb.peerID) {
			o.peerMu.Lock()
			delete(o.pending, qb.entry.Name)
			o.peerMu.Unlock()
			continue
		}
		o.bus.Publish(DownloadRequested{
			FileName:  qb.entry.Name,
			InfoHash:  qb.entry.TorrentHash,
			FromPeers: []string{qb.peerID},
			// Blocks carry zero Domain.
			Range: qb.entry.Range(),
		})
	}

	// Covers the no-phase-2 case: if there were no queued blocks (or none
	// survived the trust re-check) and nothing else is pending, the
	// initial sync is already fully drained the moment stateReadyFired is
	// set.
	o.maybeFireInitialDownloadsComplete()
}

// maybeFireInitialDownloadsComplete publishes InitialDownloadsComplete
// the first time the initial sync has fully drained — InitialStateReady
// has fired AND the in-flight `pending` set is empty (every phase-1 and
// phase-2 download done). Fire-once and idempotent; safe to call from
// any path that can empty `pending` or set stateReadyFired. Caller must
// NOT hold peerMu.
func (o *Orchestrator) maybeFireInitialDownloadsComplete() {
	o.peerMu.Lock()
	if o.initialDownloadsCompleteFired {
		o.peerMu.Unlock()
		return
	}
	if !o.stateReadyFired {
		pendingLen := len(o.pending)
		o.peerMu.Unlock()
		o.log.Debug("[flow] maybeFireInitialDownloadsComplete: blocked", "reason", "stateReadyFired=false", "pending", pendingLen)
		return
	}
	if len(o.pending) != 0 {
		pending := make([]string, 0, len(o.pending))
		for name := range o.pending {
			pending = append(pending, name)
			if len(pending) >= 5 {
				break
			}
		}
		pendingLen := len(o.pending)
		o.peerMu.Unlock()
		// Debug — fires on every DownloadComplete decrement (thousands
		// on a cold archive publisher). Info-level would drown the log.
		o.log.Debug("[flow] maybeFireInitialDownloadsComplete: blocked", "reason", "pending>0", "pending", pendingLen, "sample", strings.Join(pending, ","))
		return
	}
	o.initialDownloadsCompleteFired = true
	o.peerMu.Unlock()
	o.log.Info("[flow] InitialDownloadsComplete published")
	o.bus.Publish(InitialDownloadsComplete{})
}

// onDownloadFailed removes the failed download from the pending map so a
// retry (from this or another peer) isn't silently suppressed by the
// role-coverage check, decrements statePending so a failed phase-1
// file doesn't leave the InitialStateReady statePending gate held
// forever, and evicts it from phase1Files so the LifecycleIndexed
// gate doesn't wait for a file that will never land.
func (o *Orchestrator) onDownloadFailed(e DownloadFailed) {
	o.log.Warn("[flow] onDownloadFailed", "file", e.FileName, "reason", e.Reason)
	o.peerMu.Lock()
	entry, wasPending := o.pending[e.FileName]
	delete(o.pending, e.FileName)
	delete(o.phase1Files, e.FileName)
	var shouldFireStateReady bool
	if wasPending && entry.Kind != snapshot.KindCaplin && o.statePending > 0 {
		o.statePending--
		if o.statePending == 0 && !o.stateReadyFired {
			shouldFireStateReady = true
		}
	}
	o.peerMu.Unlock()

	if shouldFireStateReady {
		o.tryFireInitialStateReady(o.ctx)
	}
	// A failure that drains the last in-flight download settles the
	// initial set as far as it will go — fire the completion check so
	// the publish gate is not held shut forever on an un-retried file.
	o.maybeFireInitialDownloadsComplete()
	o.scheduleRedownload(e.FileName)
}

const (
	defaultRedownloadBackoff = time.Minute
	redownloadBackoffMax     = 30 * time.Minute
)

// scheduleRedownload re-issues a failed download after a backoff that
// widens with each attempt, for as long as a peer still claims the file.
func (o *Orchestrator) scheduleRedownload(name string) {
	backoff := o.redownloadBackoff
	if backoff <= 0 {
		backoff = defaultRedownloadBackoff
	}

	o.peerMu.Lock()
	defer o.peerMu.Unlock()
	if _, claimed := o.peerFiles[name]; !claimed {
		return
	}
	if _, scheduled := o.redownloadTimers[name]; scheduled {
		return
	}
	for i := 0; i < o.redownloadAttempts[name] && backoff < redownloadBackoffMax; i++ {
		backoff *= 2
	}
	backoff = min(backoff, redownloadBackoffMax)
	o.redownloadAttempts[name]++

	o.log.Info("[flow] scheduling re-download after failure", "file", name, "in", backoff)
	o.redownloadTimers[name] = time.AfterFunc(backoff, func() {
		o.peerMu.Lock()
		delete(o.redownloadTimers, name)
		o.peerMu.Unlock()

		o.mu.Lock()
		running := o.started
		o.mu.Unlock()
		if !running {
			return
		}
		o.RequeueForDownload(name)
	})
}

// RequeueForDownload re-issues a DownloadRequested for a file the node
// already holds locally but that failed startup re-validation (a bad
// infohash drove the lifecycle to quarantine it). The downloader
// re-adds the torrent; the torrent client piece-verifies the on-disk
// data and re-fetches the corrupt pieces, healing the file in place.
// Used by the storage Provider's settle-watcher under the `redownload`
// revalidation policy (docs/plans/20260522-publisher-startup-preflight.md).
//
// Returns false when no peer (or bootstrap manifest) is on record as
// offering the file — it cannot be re-fetched and the caller excludes
// it from the first manifest. Re-fetching is keyed by the recorded
// info-hash, so no trust re-check is needed: a peer cannot serve bytes
// that hash to a different value.
// ReleasedForRefetch names files a local decision gave up on rebuilding, so a
// peer's copy is theirs to take again. Only a name this node held and lost
// belongs here: a name it never held is ordinary gap-fill, which applies the
// merge-subsumption rules this path deliberately does not.
func (o *Orchestrator) ReleasedForRefetch(names ...string) {
	if o == nil || len(names) == 0 {
		return
	}
	o.peerMu.Lock()
	if o.releasedNames == nil {
		o.releasedNames = make(map[string]struct{}, len(names))
	}
	for _, name := range names {
		o.releasedNames[name] = struct{}{}
	}
	o.peerMu.Unlock()
	o.reconsiderWants()
}

// reconsiderWants asks again for the released names. A peer announces what it
// offers; nothing announces what this node stopped holding, so a file a cut
// took away is wanted again only if the node asks itself. It also runs on the
// inventory watcher's tick, because a name released while its range still sat
// above the recovered frontier is wanted only once the frontier is back.
func (o *Orchestrator) reconsiderWants() {
	if o == nil {
		return
	}
	inv := o.storage.Inventory()
	if inv == nil {
		return
	}

	type ask struct {
		entry *snapshot.FileEntry
		peers []string
	}
	o.peerMu.Lock()
	if len(o.releasedNames) == 0 {
		o.peerMu.Unlock()
		return
	}
	entries := make([]*snapshot.FileEntry, 0, len(o.peerFiles))
	for _, claim := range o.peerFiles {
		if claim != nil && claim.entry != nil && len(claim.peers) > 0 {
			entries = append(entries, claim.entry)
		}
	}
	offer := offeredFrom(entries)

	// A cut rebuilds the block file straddling its target as a narrower
	// replacement and releases the wide original. Taking the original back
	// from a peer overlaps the replacement, and the overlap takes the whole
	// range out of the visible set. Same rule the peer-offer path applies;
	// a name held out here stays released, so a later coverage change can
	// still bring it back.
	askableBlocks := make(map[string]struct{}, len(o.releasedNames))
	releasedBlockEntries := make([]*snapshot.FileEntry, 0, len(o.releasedNames))
	for name := range o.releasedNames {
		if claim, ok := o.peerFiles[name]; ok && claim != nil && claim.entry != nil && claim.entry.Domain == "" {
			releasedBlockEntries = append(releasedBlockEntries, claim.entry)
		}
	}
	for _, e := range filterPeerBlockEntriesByLocalCoverage(releasedBlockEntries, inv) {
		askableBlocks[e.Name] = struct{}{}
	}

	toRequest := make([]ask, 0, len(o.releasedNames))
	for name := range o.releasedNames {
		claim, ok := o.peerFiles[name]
		if !ok || claim == nil || claim.entry == nil || len(claim.peers) == 0 {
			continue
		}
		if claim.entry.Domain == "" {
			if _, askable := askableBlocks[claim.entry.Name]; !askable {
				continue
			}
		}
		if _, inFlight := o.pending[name]; inFlight {
			continue
		}
		if o.haveLocally(claim.entry.Domain, name) {
			delete(o.releasedNames, name)
			continue
		}
		if !o.Wants(claim.entry, offer) || inv.IsProducing(name) {
			continue
		}
		peers := make([]string, 0, len(claim.peers))
		for p := range claim.peers {
			if o.trust != nil && !o.trust.Trusted(p) {
				continue
			}
			peers = append(peers, p)
		}
		if len(peers) == 0 {
			continue
		}
		delete(o.releasedNames, name)
		o.pending[name] = claim.entry
		toRequest = append(toRequest, ask{entry: claim.entry, peers: peers})
	}
	o.peerMu.Unlock()

	for _, a := range toRequest {
		o.log.Info("[flow] asking again for a file the node no longer holds", "file", a.entry.Name)
		o.bus.Publish(DownloadRequested{
			FileName:  a.entry.Name,
			InfoHash:  a.entry.TorrentHash,
			FromPeers: a.peers,
			Domain:    a.entry.Domain,
			Range:     a.entry.Range(),
		})
	}
}

func (o *Orchestrator) RequeueForDownload(name string) bool {
	if o == nil {
		return false
	}
	// A name the inventory holds in flux was removed locally with intent to
	// rebuild, so the local producer owns it. A peer still advertising it
	// does not make it ours to fetch: the refetch lands a member whose
	// siblings have already moved to another range.
	if inv := o.storage.Inventory(); inv != nil && inv.IsProducing(name) {
		o.log.Debug("[flow] not re-fetching a file the node is producing", "file", name)
		return false
	}
	o.peerMu.Lock()
	if _, inFlight := o.pending[name]; inFlight {
		o.peerMu.Unlock()
		return true
	}
	claim, ok := o.peerFiles[name]
	if !ok {
		o.peerMu.Unlock()
		return false
	}
	entry := claim.entry
	peers := make([]string, 0, len(claim.peers))
	for p := range claim.peers {
		peers = append(peers, p)
	}
	o.pending[name] = entry
	o.peerMu.Unlock()

	o.log.Info("[flow] re-queueing file for download after re-validation failure",
		"file", name, "peers", len(peers))
	o.bus.Publish(DownloadRequested{
		FileName:  name,
		InfoHash:  entry.TorrentHash,
		FromPeers: peers,
		Domain:    entry.Domain,
		Range:     entry.Range(),
	})
	return true
}

// fileRole extracts a role token that distinguishes non-interchangeable
// files at the same (domain, range). Rules, by filename shape:
//
//   - Domain files (e.g. "v1.0-accounts.0-256.kv"): the extension is
//     sufficient — "kv" and "kvi" are the only roles, and the range
//     precedes the extension as "<from>-<to>.<ext>".
//   - Block files (e.g. "v1.0-000000-000500-headers.seg"): the range and
//     the role both sit in dash-separated segments; "headers.seg" and
//     "bodies.seg" share extension but are distinct roles. So if the
//     segment immediately before the extension is alphabetic, it is part
//     of the role.
func fileRole(name string) string {
	base, ext, ok := strings.CutLast(name, ".")
	if !ok {
		return name
	}

	// State names put the type before the dotted range
	// (v3.0-logaddrs.330-331.ef), so the dash scan below reads a range
	// digit and degrades to the bare extension. Everything the inventory
	// cannot attribute to a domain shares one coverage bucket, where that
	// makes each standalone index indistinguishable from every other.
	if info, _, _ := snaptype.ParseFileName("", name); info.TypeString != "" && info.To > 0 {
		return info.TypeString + "." + ext
	}

	_, lastSeg, ok := strings.CutLast(base, "-")
	if !ok {
		return ext
	}
	if isAlphabetic(lastSeg) {
		return lastSeg + "." + ext
	}
	return ext
}

func isAlphabetic(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if !((r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z')) {
			return false
		}
	}
	return true
}

// coveredByHeldBlockFile reports whether a held block file of the same role
// already covers part of entry's range. Both sides are read on the block axis:
// an offered entry also carries its range in FromStep/ToStep, and reading that
// against a held FromBlock compares thousands with blocks, so the gate never
// fires for an offered file.
//
// Overlap, not containment, and any overlap that is not the identical range.
// A cut rebuilds the file straddling its target as a narrower replacement, and
// the wide original a peer still lists contains nothing it holds yet overlaps
// what it does. Taking it back puts two files over one range, which takes the
// range out of the visible set entirely — the node then reports a head whose
// block it cannot read. An identical range is a rebuild, not an overlap, so
// re-fetching a repaired or re-versioned file still works.
func (o *Orchestrator) coveredByHeldBlockFile(entry *snapshot.FileEntry) bool {
	if ext := path.Ext(entry.Name); entry.Domain != "" || (ext != ".seg" && ext != ".idx") {
		return false
	}
	role := fileRole(entry.Name)
	local := make([]*snapshot.FileEntry, 0, 8)
	for _, f := range o.storage.Inventory().BlockFiles() {
		if f.Local && f.ToBlock > f.FromBlock && fileRole(f.Name) == role {
			local = append(local, f)
		}
	}
	return blockRangeOverlapsAny(entry, local)
}

// coverageForRoleLocked is the body of coverageForRole. The caller must hold
// peerMu (read or write) for the duration of the call. Used on the
// request-gaps hot path where peerMu is already held to batch pending
// inserts.
func (o *Orchestrator) coverageForRoleLocked(domain snapshot.Domain, role string) snapshot.StepRanges {
	inv := o.storage.Inventory()
	var entries []*snapshot.FileEntry
	if domain == "" {
		entries = inv.BlockFiles()
	} else {
		entries = inv.AllDomainFiles(domain)
	}
	var ranges snapshot.StepRanges
	for _, f := range entries {
		if f.Local && fileRole(f.Name) == role {
			ranges = append(ranges, f.Range())
		}
	}
	for _, p := range o.pending {
		if p.Domain == domain && fileRole(p.Name) == role {
			ranges = append(ranges, p.Range())
		}
	}
	return ranges.Normalize()
}

// PendingCount returns the number of in-flight downloads the orchestrator is
// currently tracking. Exposed for soak-style tests that need to observe
// whether the state bounded correctly across long scenarios.
func (o *Orchestrator) PendingCount() int {
	o.peerMu.RLock()
	defer o.peerMu.RUnlock()
	return len(o.pending)
}

// PeerFilesCount returns the number of distinct peer-advertised file names
// cached. Same observability role as PendingCount.
func (o *Orchestrator) PeerFilesCount() int {
	o.peerMu.RLock()
	defer o.peerMu.RUnlock()
	return len(o.peerFiles)
}

// recordPeerClaimLocked adds peerID's claim for entry. Caller must hold
// o.peerMu. The first claim wires up the file shape and subsequent claims
// only add to the peer set, since two honest advertisers of one name agree
// on its shape. Where they do not, the ledger breaks the tie: a canonical
// binding replaces a shape the ledger does not accept, so the first peer to
// advertise a divergent copy cannot keep the real one from being fetched.
func (o *Orchestrator) recordPeerClaimLocked(entry *snapshot.FileEntry, peerID, generation string) {
	claim, ok := o.peerFiles[entry.Name]
	if !ok {
		claim = &peerFileClaim{entry: entry, peers: map[string]struct{}{}, generation: generation}
		o.peerFiles[entry.Name] = claim
	} else if claim.entry.TorrentHash != entry.TorrentHash &&
		!o.isCanonicalForDownloadLocked(claim.entry) && o.isCanonicalForDownloadLocked(entry) {
		claim.entry = entry
	}
	if generation != "" {
		claim.generation = generation
	}
	if peerID != "" {
		claim.peers[peerID] = struct{}{}
	}
}

// dropStaleClaimsLocked removes peerID from the claims for files its latest
// manifest no longer advertises. Manifests replace rather than accumulate, so
// a name the peer dropped is a name it no longer serves; a claim left behind
// would keep a file offered that nobody holds. A claim whose last advertiser
// goes while a download is in flight is kept so onDownloadComplete can still
// resolve the file shape.
func (o *Orchestrator) dropStaleClaimsLocked(peerID string, current map[string]*snapshot.FileEntry) {
	for name, claim := range o.peerFiles {
		if _, still := current[name]; still {
			continue
		}
		if _, had := claim.peers[peerID]; !had {
			continue
		}
		delete(claim.peers, peerID)
		if len(claim.peers) > 0 {
			continue
		}
		if _, inflight := o.pending[name]; inflight {
			continue
		}
		delete(o.peerFiles, name)
	}
}

// onPeerDeparted removes the departing peer from each peerFiles claim's
// advertiser set. A claim whose advertiser set drops to empty AND that
// has no in-flight download is evicted; entries with an in-flight
// download are kept so onDownloadComplete can still resolve the file
// shape when the bytes arrive.
func (o *Orchestrator) onPeerDeparted(e PeerDeparted) {
	if e.PeerID == "" {
		return
	}
	o.peerMu.Lock()
	defer o.peerMu.Unlock()
	if _, existed := o.peerManifests[e.PeerID]; existed {
		delete(o.peerManifests, e.PeerID)
		o.scheduleOfferedRecomputeLocked()
	}
	for name, claim := range o.peerFiles {
		if _, had := claim.peers[e.PeerID]; !had {
			continue
		}
		delete(claim.peers, e.PeerID)
		if len(claim.peers) > 0 {
			continue
		}
		if _, inflight := o.pending[name]; inflight {
			continue
		}
		delete(o.peerFiles, name)
	}
}

// PeersOffering returns the set of peer IDs currently advertising the
// named file. Used by future UCAN peer-selection — given a trusted-peer
// filter, the orchestrator can pick a fetch source from the
// intersection of advertisers and trusted peers. Returns nil if no peer
// has advertised the file.
func (o *Orchestrator) PeersOffering(name string) []string {
	o.peerMu.RLock()
	defer o.peerMu.RUnlock()
	claim, ok := o.peerFiles[name]
	if !ok {
		return nil
	}
	out := make([]string, 0, len(claim.peers))
	for id := range claim.peers {
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}

// AdvertisedEntries returns the union of what trusted peers advertise,
// one entry per file name. This answers availability — what some peer
// will serve — and deliberately not canonicity, which is decided from
// accumulated quorum and does not shrink when a holder goes away.
func (o *Orchestrator) AdvertisedEntries() map[string]*snapshot.FileEntry {
	o.peerMu.RLock()
	defer o.peerMu.RUnlock()
	out := make(map[string]*snapshot.FileEntry, len(o.peerFiles))
	for name, claim := range o.peerFiles {
		if claim == nil || claim.entry == nil {
			continue
		}
		out[name] = claim.entry
	}
	return out
}

// PeerManifestFiles returns a snapshot of the file entries the given
// trusted peer's latest manifest advertised, keyed by file name. Returns
// nil if the peer has never sent a manifest (or was untrusted and
// filtered out at receive time). The returned map is a clone; callers
// may mutate it without affecting orchestrator state.
func (o *Orchestrator) PeerManifestFiles(peerID string) map[string]*snapshot.FileEntry {
	o.peerMu.RLock()
	defer o.peerMu.RUnlock()
	files, ok := o.peerManifests[peerID]
	if !ok {
		return nil
	}
	return maps.Clone(files)
}

// haveLocally reports whether the local inventory has a file with the given
// name and Local=true. Used by gap-fill to skip files we already hold.
//
// When domain is empty the caller may be looking for a block, caplin,
// meta, or salt file — they all live outside the per-domain map. Scan
// every flat slice rather than make the caller pre-classify by Kind.
func (o *Orchestrator) haveLocally(domain snapshot.Domain, name string) bool {
	for _, f := range o.localEntriesFor(domain) {
		if f.Local && path.Base(f.Name) == path.Base(name) {
			return true
		}
	}
	return false
}

func (o *Orchestrator) localEntriesFor(domain snapshot.Domain) []*snapshot.FileEntry {
	inv := o.storage.Inventory()
	if domain != "" {
		return inv.AllDomainFiles(domain)
	}
	blocks, caplin, meta, salt := inv.BlockFiles(), inv.CaplinFiles(), inv.MetaFiles(), inv.SaltFiles()
	entries := make([]*snapshot.FileEntry, 0, len(blocks)+len(caplin)+len(meta)+len(salt))
	entries = append(entries, blocks...)
	entries = append(entries, caplin...)
	entries = append(entries, meta...)
	entries = append(entries, salt...)
	return entries
}

// heldHashes maps the names we hold locally to the generation we hold them
// at, so gap-fill can tell "we have this name" from "we have what the peer is
// advertising".
func (o *Orchestrator) heldHashes(domain snapshot.Domain) map[string][20]byte {
	entries := o.localEntriesFor(domain)
	held := make(map[string][20]byte, len(entries))
	for _, f := range entries {
		if f.Local {
			held[f.Name] = f.TorrentHash
		}
	}
	return held
}

// onDownloadComplete promotes the file to the local inventory at TrustVerified
// and publishes TrustPromoted to signal the transition from peer-claim trust
// to locally-verified content.
// recordExternalDownload is called when a DownloadComplete fires for
// a file the orchestrator never explicitly requested — typically a
// preverified entry that requestGapsFor subsumed under a wider
// merged sibling, but that SyncSnapshots' ReconcilePreverifiedAgainstDisk
// requested via the parallel-path. The bytes are on disk now; the
// Inventory must track them so Provider.unwindSnapshotsPastBlock's
// trim path catches them. Phase-1 accounting and peer-claim
// bookkeeping are intentionally skipped — this file was never part
// of the InitialStateReady gate.
func (o *Orchestrator) recordExternalDownload(e DownloadComplete) {
	entry := &snapshot.FileEntry{
		Name:        e.FileName,
		Size:        e.Size,
		TorrentHash: e.InfoHash,
		Trust:       snapshot.TrustVerified,
		Local:       true,
		ProducedBy:  o.actor,
	}
	snapshot.PopulateFromName(entry)
	if err := o.storage.RecordFile(entry); err != nil {
		o.log.Warn("[flow] recordExternalDownload: storage.RecordFile failed (file on disk but Inventory drift; subsequent Mode-B unwind preflight will refuse)",
			"file", e.FileName, "err", err)
		return
	}
	o.log.Info("[flow] recordExternalDownload: registered post-hoc",
		"file", e.FileName, "reason", "preverified-subsumed-by-merged-sibling")
}

func (o *Orchestrator) onDownloadComplete(e DownloadComplete) {
	o.log.Debug("[flow] onDownloadComplete", "file", e.FileName, "size", e.Size)
	o.peerMu.Lock()
	claim, ok := o.peerFiles[e.FileName]
	delete(o.redownloadAttempts, e.FileName)
	if t := o.redownloadTimers[e.FileName]; t != nil {
		t.Stop()
		delete(o.redownloadTimers, e.FileName)
	}
	o.peerMu.Unlock()
	if !ok {
		// Parallel-request artifact: SyncSnapshots'
		// ReconcilePreverifiedAgainstDisk requests every preverified
		// item regardless of orchestrator coverage dedup, so 1k stubs
		// subsumed by a wider merged chunk (e.g. 002990-002991-*.seg
		// vs the merged 002900-003000-*.seg) land on disk without a
		// peerFiles entry. Register them in Inventory anyway — the
		// trim path (Provider.unwindSnapshotsPastBlock + the post-
		// unwind orphan verifier) iterates Inventory and would
		// otherwise refuse the unwind. Skip phase-1 accounting:
		// these files aren't part of the InitialStateReady gate.
		o.recordExternalDownload(e)
		return
	}
	peerEntry := claim.entry

	localEntry := peerEntry.Clone()
	localEntry.Size = e.Size
	localEntry.TorrentHash = e.InfoHash
	localEntry.Trust = snapshot.TrustVerified
	localEntry.Local = true
	localEntry.ProducedBy = o.actor

	// Consumer-side proof-root re-verification: when the manifest
	// claimed a ProofRoot (Anchors non-zero) AND a verifier is wired,
	// recompute the file's commitment against the claim. On mismatch
	// the file stays at TrustNone, RecordFile still happens (the bytes
	// are on disk and the inventory must track them) but TrustPromoted
	// is suppressed so downstream consumers never see it as verified.
	// A manifest root names the bytes, where the info-hash only says where to
	// fetch them. Checked before the entry is recorded, so a file is never
	// visible as verified against a root it does not match.
	if localEntry.ContentRoot != "" && e.LocalPath != "" {
		root, _, rootErr := snapshot.ContentRootFile(e.LocalPath)
		switch {
		case rootErr != nil:
			o.log.Warn("[flow] content root unreadable; file demoted to TrustNone",
				"file", e.FileName, "err", rootErr)
			localEntry.Trust = snapshot.TrustNone
		case root != localEntry.ContentRoot:
			o.log.Warn("[flow] content root does not match the advertised root; file demoted to TrustNone",
				"file", e.FileName, "advertised", localEntry.ContentRoot, "own", root)
			localEntry.Trust = snapshot.TrustNone
		}
	}

	if o.proofVerifier != nil && !localEntry.Anchors.IsZero() {
		if err := o.proofVerifier.VerifyProofRoot(localEntry); err != nil {
			o.log.Warn("[flow] proof-root re-verification failed; file demoted to TrustNone",
				"file", e.FileName, "err", err)
			localEntry.Trust = snapshot.TrustNone
		}
	}

	if err := o.storage.RecordFile(localEntry); err != nil {
		o.log.Warn("[flow] storage.RecordFile failed; treating as functional download failure", "file", e.FileName, "err", err)
		o.peerMu.Lock()
		delete(o.pending, e.FileName)
		delete(o.phase1Files, e.FileName)
		isStatePhase := peerEntry.Kind != snapshot.KindCaplin
		var shouldFireStateReady bool
		if isStatePhase && o.statePending > 0 {
			o.statePending--
			if o.statePending == 0 && !o.stateReadyFired {
				shouldFireStateReady = true
			}
		}
		o.peerMu.Unlock()
		o.bus.Publish(DownloadFailed{FileName: e.FileName, Reason: err.Error()})
		if shouldFireStateReady {
			o.tryFireInitialStateReady(o.ctx)
		}
		o.maybeFireInitialDownloadsComplete()
		return
	}

	o.peerMu.Lock()
	delete(o.pending, e.FileName)
	// Evict orphan claims: if every advertiser departed while this
	// download was in flight, the claim was retained on PeerDeparted
	// (because pending was set). Now that pending is clear and there
	// are no peers, drop it.
	if len(claim.peers) == 0 {
		delete(o.peerFiles, e.FileName)
	}
	// Decrement state-phase pending count for state-phase completions.
	// Phase-1 = state-domain files (Domain != "") + the non-ranged
	// entries Meta and Salt + ALL block file types (headers + bodies +
	// transactions). InitialStateReady gates stages 2-6 which run
	// FillDBFromSnapshots — that's a no-op when blockReader.FrozenBlocks
	// (alignMin=true) collapses to 0 due to any block type being
	// missing. Phase-2 = Caplin only; it has its own BlockHeadersReady
	// signal and doesn't gate the EL.
	// Phase-1 = NOT Caplin. Everything else (state-domain, meta, salt,
	// block headers/bodies/transactions) must complete before
	// InitialStateReady fires.
	isStatePhase := peerEntry.Kind != snapshot.KindCaplin
	var shouldFireStateReady bool
	if isStatePhase {
		if o.statePending > 0 {
			o.statePending--
		}
		if o.statePending == 0 && !o.stateReadyFired {
			shouldFireStateReady = true
		}
	}
	o.peerMu.Unlock()

	// Skip TrustPromoted when re-verification demoted us — emitting it
	// would falsely advertise a file the verifier rejected.
	if localEntry.Trust == snapshot.TrustVerified {
		o.bus.Publish(TrustPromoted{
			FileName: e.FileName,
			OldTrust: snapshot.TrustNone,
			NewTrust: snapshot.TrustVerified,
		})
	}

	if shouldFireStateReady {
		o.tryFireInitialStateReady(o.ctx)
	} else if isStatePhase {
		o.refreshReadersForLateArrival(e.FileName)
	}

	// Covers the phase-2 case: this completion may have drained the last
	// caplin (or any post-stateReady) download.
	o.maybeFireInitialDownloadsComplete()
}

// refreshReadersForLateArrival re-runs the post-index refresh for a state file
// that landed after the initial gate. Readers open files only when something
// tells them to, and the gate's own flag records that the initial set has been
// refreshed — a question a later arrival does not ask. Without this the file
// stays on disk and nothing ever opens it.
func (o *Orchestrator) refreshReadersForLateArrival(name string) {
	o.peerMu.Lock()
	postIndexed, fired := o.postIndexed, o.stateReadyFired
	o.peerMu.Unlock()
	if postIndexed == nil || !fired {
		return
	}
	if err := postIndexed(o.ctx); err != nil {
		o.log.Warn("[flow] reader refresh after late file arrival failed", "file", name, "err", err)
		o.peerMu.Lock()
		o.refreshOwedFor = name
		o.peerMu.Unlock()
		return
	}
	o.peerMu.Lock()
	o.refreshOwedFor = ""
	o.peerMu.Unlock()
	o.log.Info("[flow] refreshed readers after late file arrival", "file", name)
}

// retryOwedReaderRefresh re-runs a late-arrival refresh that failed. State
// files land one at a time, so a refresh can be taken while the set still has
// a hole and fail on it; the arrival that closes the hole may be the one whose
// refresh failed, leaving no later arrival to drive another attempt. Readers
// would then stay on the view taken during the hole, which reads as if no file
// were there at all.
func (o *Orchestrator) retryOwedReaderRefresh() {
	o.peerMu.Lock()
	name := o.refreshOwedFor
	o.peerMu.Unlock()
	if name == "" {
		return
	}
	o.refreshReadersForLateArrival(name)
}

// filterPeerBlockEntriesByLocalCoverage drops peer block-file entries whose
// range overlaps a block file of the same kind we already hold — pre-unwind
// wide files a peer still lists, which would re-materialise into the
// aggregator's visible set. Ranges are half-open and coverage is per file
// kind, so holding the headers for a range says nothing about its bodies.
// An entry disjoint from local coverage is a range we lack, whether it sits
// above our tip or in a hole below it. Cold-start pass-through (no local
// block files) so first-time bootstrap can still fetch everything.
//
// Both sides are read on the block axis. Block files carry no step range
// (snapshot.FileEntry documents FromStep/ToStep as zero for them until a
// commitment binding establishes one), so reading FromStep here would see
// every entry as 0.
func filterPeerBlockEntriesByLocalCoverage(peerEntries []*snapshot.FileEntry, inv *snapshot.Inventory) []*snapshot.FileEntry {
	if inv == nil {
		return peerEntries
	}
	localByRole := make(map[string][]*snapshot.FileEntry)
	for _, f := range inv.BlockFiles() {
		if !f.Local || f.ToBlock <= f.FromBlock {
			continue
		}
		role := fileRole(f.Name)
		localByRole[role] = append(localByRole[role], f)
	}
	if len(localByRole) == 0 {
		return peerEntries
	}
	out := make([]*snapshot.FileEntry, 0, len(peerEntries))
	for _, e := range peerEntries {
		if e == nil {
			continue
		}
		if blockRangeOverlapsAny(e, localByRole[fileRole(e.Name)]) {
			continue
		}
		out = append(out, e)
	}
	return out
}

// blockRangeOverlapsAny reports whether e's block range conflicts with one of
// local. An identical range is not a conflict: that is the same coordinate
// under another name, version or hash, which replaces rather than overlaps,
// and healing a corrupt file depends on still being able to ask for it.
func blockRangeOverlapsAny(e *snapshot.FileEntry, local []*snapshot.FileEntry) bool {
	for _, f := range local {
		if f.FromBlock == e.FromBlock && f.ToBlock == e.ToBlock {
			continue
		}
		if e.FromBlock < f.ToBlock && f.FromBlock < e.ToBlock {
			return true
		}
	}
	return false
}

// Offer is what an offer says about its own reach. A node's retention windows
// are placed against a tip, and before it syncs the offer carries the only tips
// it has.
type Offer struct {
	// BlockTip is the highest block the offer reaches.
	BlockTip uint64
	// FrontierStep is the step the offered state ends at, which is where a node
	// taking the offer resumes execution.
	FrontierStep uint64
}

// Wanted answers whether the node fetches an offered file.
type Wanted func(e *snapshot.FileEntry, offer Offer) bool

// SetWanted limits the files the orchestrator requests to those wanted reports true for. Peers'
// offers are recorded whole. Must be called before Start.
func (o *Orchestrator) SetWanted(wanted Wanted) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.started {
		return fmt.Errorf("flow.SetWanted: orchestrator already started")
	}
	o.wanted = wanted
	return nil
}

// Wants reports whether an offered file is one this node fetches. The cut's
// boundary is asked before the node's own narrowing, which is a policy and
// could be absent: a range the cut disowned is refused either way.
func (o *Orchestrator) Wants(e *snapshot.FileEntry, offer Offer) bool {
	if o.aboveTheCut(e) {
		return false
	}
	return o.wanted == nil || o.wanted(e, offer)
}

// DisownAbove records the target a cut committed to. Re-execution starts there
// and runs forward, so the range past it is this node's to produce; a peer's
// copy of it is what the node is about to make, under a name whose bytes the
// rebuild will not reproduce. Lifted once the node's own flushed blocks reach
// the target.
func (o *Orchestrator) DisownAbove(block, step uint64) {
	if o == nil {
		return
	}
	o.cutBlockBoundary.Store(block)
	o.cutStepBoundary.Store(step)
}

// aboveTheCut reports a coordinate the cut disowned. The range comes off the
// name: the two axes reach the orchestrator in whichever field pair the sender
// filled, so reading a field would see zero for the other sender and place the
// boundary nowhere.
func (o *Orchestrator) aboveTheCut(e *snapshot.FileEntry) bool {
	if e == nil || e.Name == "" {
		return false
	}
	blockBoundary, stepBoundary := o.cutBlockBoundary.Load(), o.cutStepBoundary.Load()
	if blockBoundary == 0 && stepBoundary == 0 {
		return false
	}
	info, isStateFile, ok := snaptype.ParseFileName("", e.Name)
	if !ok {
		return false
	}
	boundary := blockBoundary
	if isStateFile {
		boundary = stepBoundary
	}
	return boundary > 0 && info.From >= boundary
}

// Unwanted re-asks the narrowing for names the node already declared, against
// the tips every peer currently claims rather than the offer that admitted
// each. The tips move as the fleet advances, so a range admitted while it sat
// above this node's floor can fall below it later.
//
// Asked for the whole set at once: the tips are one derivation for every name,
// and per-name derivation would walk the claims again for each.
//
// A name no peer claims is not reported: silence is not a refusal, and the
// node declares names of its own that no offer carried.
func (o *Orchestrator) Unwanted(names []string) []string {
	if o == nil || len(names) == 0 {
		return nil
	}
	o.peerMu.RLock()
	defer o.peerMu.RUnlock()
	entries := make([]*snapshot.FileEntry, 0, len(o.peerFiles))
	for _, claim := range o.peerFiles {
		if claim != nil && claim.entry != nil && len(claim.peers) > 0 {
			entries = append(entries, claim.entry)
		}
	}
	offer := offeredFrom(entries)

	unwanted := make([]string, 0, len(names))
	for _, name := range names {
		claim, ok := o.peerFiles[name]
		if !ok || claim == nil || claim.entry == nil {
			continue
		}
		if !o.Wants(claim.entry, offer) {
			unwanted = append(unwanted, name)
		}
	}
	return unwanted
}

// offeredFrom reads the tips an offer reaches. The derivation belongs to the
// manifest, not to the orchestrator: a tip read off entry fields is zero for
// whichever sender puts the range in the other pair, and a beacon-block name
// measures slots that run far past the execution tip.
func offeredFrom(entries []*snapshot.FileEntry) Offer {
	items := make(snapcfg.PreverifiedItems, 0, len(entries))
	for _, e := range entries {
		if e == nil || e.Name == "" {
			continue
		}
		items = append(items, preverified.Item{Name: e.Name})
	}
	tips := snapshotsync.DeriveManifestTips(items)
	return Offer{BlockTip: tips.BlockTip, FrontierStep: tips.StateTipStep}
}

// Narrow returns the entries of m that wanted admits, taking the offer
// from m itself — the same derivation the orchestrator applies to a peer's
// manifest. A caller that must know which of a manifest's files this node
// will fetch asks through this rather than narrowing the list a second
// way. A nil wanted narrows nothing, matching SetWanted.
func Narrow(m PeerManifestReceived, wanted Wanted) PeerManifestReceived {
	if wanted == nil {
		return m
	}
	all := make([]*snapshot.FileEntry, 0, len(m.Blocks)+len(m.Caplin)+len(m.Meta)+len(m.Salt))
	all = append(all, m.Blocks...)
	all = append(all, m.Caplin...)
	all = append(all, m.Meta...)
	all = append(all, m.Salt...)
	for _, list := range m.Domains {
		all = append(all, list...)
	}
	offer := offeredFrom(all)

	keep := func(list []*snapshot.FileEntry) []*snapshot.FileEntry {
		out := make([]*snapshot.FileEntry, 0, len(list))
		for _, e := range list {
			if e != nil && wanted(e, offer) {
				out = append(out, e)
			}
		}
		return out
	}
	out := PeerManifestReceived{
		PeerID:     m.PeerID,
		Generation: m.Generation,
		Blocks:     keep(m.Blocks),
		Caplin:     keep(m.Caplin),
		Meta:       keep(m.Meta),
		Salt:       keep(m.Salt),
	}
	if m.Domains != nil {
		out.Domains = make(map[snapshot.Domain][]*snapshot.FileEntry, len(m.Domains))
		for domain, list := range m.Domains {
			out.Domains[domain] = keep(list)
		}
	}
	return out
}
