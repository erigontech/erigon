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

// Package storage provides the Storage Provider — the component extracted from
// backend.go responsible for owning the chain database, snapshot reader/writer,
// genesis state, block retirement, and file-change callbacks.
//
// Notifications (state-change events) are NOT owned by storage — they are an
// execution-layer concern and will move to the execution component. Storage
// receives Notifications as a dep for BlockRetire and snapshot event forwarding.
//
// Sequencing: Initialize must be called early in backend.New(), after
// OpenDatabase and SetUpBlockReader, and before any component that needs
// ChainDB or BlockReader.
package storage

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/gammazero/workerpool"
	"golang.org/x/sync/semaphore"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/downloader"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/prune"
	"github.com/erigontech/erigon/db/preverified"
	"github.com/erigontech/erigon/db/rawdb/blockio"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snapshotsync/blocksnapshots"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	snaptypelib "github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/snaptype2"
	dbstate "github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/app/event"
	"github.com/erigontech/erigon/node/components/storage/flow"
	"github.com/erigontech/erigon/node/components/storage/lifecycle"
	"github.com/erigontech/erigon/node/components/storage/snapshot"
	"github.com/erigontech/erigon/node/components/storage/validation"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/spec/ruletrace"
)

// Provider holds the storage component runtime state.
//
// After Initialize, all public fields are ready for consumers.
type Provider struct {
	// Public outputs — available after Initialize.
	ChainDB              kv.TemporalRwDB
	BlockReader          *freezeblocks.BlockReader
	BlockWriter          *blockio.BlockWriter
	AllSnapshots         *blocksnapshots.RoSnapshots
	ChainConfig          *chain.Config
	Genesis              *types.Block
	GenesisHash          common.Hash
	CurrentBlockNumber   uint64
	SegmentsBuildLimiter *semaphore.Weighted
	BlockRetire          dbservices.BlockRetire

	// Aggregator is the state Aggregator. Stored from Deps.Aggregator so
	// the staged-adoption cutover (adoption.go) can take its commit
	// barrier and OpenFolder it after swapping files. May be nil for
	// tools / tests that construct a Provider without state.
	Aggregator StateAggregator

	// Inventory is the storage component's metadata registry of all
	// known snapshot files (local + remote, per the snapshot-flow PR).
	// Optional — nil for tools and tests that don't run the full
	// snapshot-flow component. Populated by Deps.Inventory in
	// Initialize. See node/components/storage/snapshot/inventory.go.
	Inventory *snapshot.Inventory

	// LifecycleDriver runs the storage-owned import lifecycle. Created
	// and started in Initialize ONLY when both Deps.Inventory is non-nil
	// AND Config.Snapshot.LifecycleDrivenByStorage is true. Stopped via
	// Provider.Close. Nil otherwise.
	LifecycleDriver *lifecycle.Driver

	// restartDeps captures the subset of Initialize inputs
	// SetChainConfig needs to rebuild BlockRetire when chain.Config is
	// swapped for a fork transition. Populated in Initialize.
	restartDeps *storageRestartDeps

	// started tracks the ChainConfigRestartable state — true from
	// Initialize until Stop; SetChainConfig requires false.
	started bool

	// reconcileMu guards the unwind window's state. It is never held across
	// a reconciler — those re-enter (see reconcile). owed holds the work a
	// window deferred, keyed so repeats of one reconciler collapse into a
	// single replay.
	reconcileMu sync.Mutex
	unwinding   bool
	owed        map[string]func(ctx context.Context) error

	// eventBus + Orchestrator + InitialStateReady are constructed
	// together in Initialize when storage owns the lifecycle. The
	// channel is exposed so backend.go can plumb it into
	// cfg.Snapshot.InitialStateReady; the bus + orchestrator stay
	// internal.
	eventBus          event.EventBus
	eventPool         *workerpool.WorkerPool
	Orchestrator      *flow.Orchestrator
	InitialStateReady <-chan struct{}

	// BlockHeadersReady closes the first time the storage component
	// observes the tip *-headers.seg reach LifecycleIndexed (i.e. the
	// .seg + .idx are on disk and BlockReader can serve headers from
	// them). At that point the Provider calls OpenSegments(Headers)
	// on the EL's blockReader and publishes flow.BlockHeadersReady on
	// the storage event bus.
	//
	// Caplin's RunCaplinService waits on this channel before starting
	// its clstages loop so the historical-blocks download stage reads
	// a meaningful FrozenBlocks() tip and doesn't race the EL's
	// snapshot-open by walking back to Bellatrix epoch.
	//
	BlockHeadersReady <-chan struct{}

	// bootstrapChainName is set in Initialize when
	// --snap.bootstrap-from-preverified is configured. The actual
	// synthetic-manifest publish is deferred until backend.go calls
	// BootstrapFromPreverified() — after BindBus wires the downloader
	// to the bus. Without the deferral, DownloadRequested events fire
	// into a bus whose downloader-side subscriber doesn't yet exist
	// and the wedge symptom is the same as the gap the bootstrap is
	// meant to fix. Empty string disables the bootstrap publish.
	bootstrapChainName string

	// bootstrapPruneMode is the prune.Mode passed in via Deps.Config.Prune.
	// Used to filter the preverified manifest down to the subset this
	// node will actually download — without this, a --prune.mode=minimal
	// publisher pulls the full archive (~1.9 TB of state history) it
	// would just prune anyway. See bug N in
	// docs/plans/time-to-get-back-generic-mist.md.
	bootstrapPruneMode prune.Mode

	// pausedCommitmentCache is the partial-block-pause cache shared
	// by CommitmentDomainValidator. Held here so the ChangeSet
	// subscriber can drop entries for files that get retired before
	// the cache map accumulates dead names.
	pausedCommitmentCache *PausedCommitmentCache

	// indexBuilder is the productionIndexBuilder constructed alongside
	// LifecycleDriver. The watchTipHeaderForOpenSegments goroutine
	// invokes it before OpenSegments(Headers) so block-file .idx
	// accessors are produced — block files arrive in the inventory
	// with empty Dependencies, so BuildOnIndexing's deps-already-local
	// short-circuit advances them straight to LifecycleIndexed without
	// ever invoking the builder. Without this, headers .seg downloads
	// land but no .idx is built, RecalcVisibleSegments skips them
	// (IsIndexed()==false), and FrozenBlocks() stays at 0.
	indexBuilder lifecycle.IndexBuilder

	// blockAlignedBoundaries mirrors Config.Snapshot.BlockAlignedBoundaries
	// from Deps.Config; exposed via BlockAligned(). Used by SetHead (via
	// the Unwinder interface) to decide whether mode B (past-diffset
	// admin unwind) is engagable on this chain.
	blockAlignedBoundaries bool

	// snapTmpDir is config.Dirs.Tmp — passed to seg writers /
	// recsplit builders during mode-B's straddle-file rebuild.
	// Stored at Initialize time so the rebuild path doesn't need
	// the full Config.
	snapTmpDir string

	// builder is the identity this node's own builds are recorded under. An
	// unissued one claims nothing, which is what a Provider with no inventory
	// must do.
	builder snapshot.ActorID

	// snapDir is the snapshot directory root (config.Dirs.Snap). Stored
	// so Provider.Unwind's snapshot-trim sub-op can construct absolute
	// file paths from Inventory entry names (which may include subdirs
	// like "domain/", "history/", "idx/" — the inventory Name is
	// relative-from-snapDir).
	snapDir string

	// downloaderClient is the BitTorrent downloader handle. Stored
	// from Deps so Provider.Unwind's snapshot-trim sub-op can call
	// Delete to stop seeding files being removed. May be nil for
	// tools / tests / nodes started with --no-downloader; trim
	// still removes inventory + disk in that case.
	downloaderClient dbservices.DownloaderClient

	// republishChainToml is the publisher's manifest republish hook.
	// Stored from Deps.RepublishChainToml so Provider.Unwind's
	// snapshot-trim sub-op can refresh chain.toml after the file set
	// shrinks. May be nil; trim runs without it for non-publishing
	// nodes.
	republishChainToml func() error

	// pendingTrim holds the FS-side mutations that mode B's
	// snapshot-trim sub-op deferred to post-commit: inventory
	// removal, file unlink, downloader notify, chain.toml republish.
	// Populated by unwindSnapshotsPastBlock during Provider.Unwind;
	// drained either by FinalizeUnwind (executes the ops, called by
	// setHeadModeB after tx.Commit succeeds) or AbortUnwind (drops
	// the list with no FS / network mutations, called on every
	// error path). The Unwind/Finalize/Abort lifecycle is invariant:
	// exactly one of Finalize or Abort follows each Unwind.
	//
	// Guarded by pendingTrimLock; Provider.Unwind is single-flight
	// per the setHeadModeB semaphore so contention is structural,
	// but the lock makes the field safe for any future caller.
	pendingTrimLock sync.Mutex
	pendingTrim     *pendingTrimState

	// pendingRebuild tracks block-snapshot files that were rebuilt
	// from a straddle file during mode-B's snapshot-trim sub-op. The
	// new files are written to disk INSIDE the tx (writing files
	// isn't tx-bound) and their paths are recorded here so
	// AbortUnwind can delete them on the error/rollback path. On
	// FinalizeUnwind, no FS action is needed for these files — they
	// stay in place; the corresponding OLD straddle file is deleted
	// via the regular pendingTrim machinery.
	//
	// Guarded by pendingTrimLock — the two pending lists share a
	// lifecycle (both populated by unwindSnapshotsPastBlock, both
	// drained by Finalize / Abort).
	pendingRebuild *pendingRebuildState

	// pendingRegen lists the boundary-step state-domain regenerations
	// mode-B staged for atomic post-commit execution. FinalizeUnwind
	// renames each .regen → .kv + rebuilds accessors against the new
	// content + refreshes the snapshot view. AbortUnwind unlinks the
	// .regen files on tx rollback. Guarded by pendingTrimLock (shared
	// with the other two pending slots — Provider.Unwind is
	// single-flight so the lock is purely a memory-ordering fence).
	pendingRegen *pendingRegenState

	logger log.Logger

	// spec reports which rules this component exercises. Held on the
	// Provider rather than read from a context, because the contexts an
	// unwind arrives on come from an admin RPC and carry none.
	spec *ruletrace.Tracer
}

// storageRestartDeps holds the Initialize inputs SetChainConfig
// re-uses when it rebuilds BlockRetire on a chain.Config swap. Every
// other rebuild input already lives on the Provider itself (BlockReader,
// BlockWriter, ChainDB, HeimdallStore, BridgeStore, SegmentsBuildLimiter,
// logger); these are the ones that only reach BlockRetire via Deps /
// Config and would otherwise be lost after Initialize returns.
type storageRestartDeps struct {
	config          *ethconfig.Config
	dbEventNotifier dbservices.DBEventNotifier
}

// pendingTrimState is the deferred set of FS / inventory / network
// ops staged by Provider.unwindSnapshotsPastBlock for execution after
// the mode-B tx commits. See Provider.pendingTrim.
type pendingTrimState struct {
	names   []string // inventory names (relative to snapDir)
	paths   []string // absolute paths on disk
	toBlock uint64   // unwind target; FinalizeUnwind sweeps orphan files with FromBlock > toBlock
	// stepBoundary is the same target on the state axis, as
	// computeStepBoundaryForBlock read it. The two travel together so the
	// cut's reach can be stated on whichever axis a file's name carries.
	stepBoundary uint64
}

// pendingRebuildState lists the absolute paths of every NEW file
// (.seg + .idx) that mode-B's snapshot-trim rebuild produced from a
// straddle file. Used by AbortUnwind to delete those files when the
// mode-B tx rolls back; FinalizeUnwind drops the list since the new
// files are the post-commit canonical state.
type pendingRebuildState struct {
	paths []string // absolute paths to all new files (.seg + .idx + .idx variants)
}

// pendingRegen field is added to Provider alongside pendingTrim /
// pendingRebuild; see Provider struct above. The state lives in
// provider_unwind_state_regen_wire.go (pendingRegenState) so the
// regen orchestrator can populate it without circular imports.

// Deps holds all external dependencies needed by Initialize.
// backend.go calls SetUpBlockReader and passes the results here.
type Deps struct {
	Ctx context.Context

	// Outputs from SetUpBlockReader (called in backend.go).
	ChainDB      kv.TemporalRwDB
	BlockReader  *freezeblocks.BlockReader
	BlockWriter  *blockio.BlockWriter
	AllSnapshots *blocksnapshots.RoSnapshots

	// Genesis and chain config (resolved in backend.go).
	ChainConfig *chain.Config
	Genesis     *types.Block

	// Config for snapshot and downloader settings.
	Config *ethconfig.Config

	// DBEventNotifier — NOT owned by storage. Passed in so BlockRetire and
	// file-change callbacks can forward snapshot events. Currently backed by
	// shards.Events; will migrate to the framework event bus.
	DBEventNotifier dbservices.DBEventNotifier

	// Downloader client for file-change callbacks (may be nil).
	DownloaderClient dbservices.DownloaderClient

	// RepublishChainToml is called after retire/merge produces new
	// snapshot files (via OnFilesChange) so the publisher's
	// chain.toml manifest reflects the freshest local files. V2
	// consumers connecting after the re-publish see the larger /
	// fresher manifest and can skip executing blocks the publisher
	// has already retired into snapshots.
	//
	// Without this, the publisher's chain.toml stays at whatever
	// state was generated by the initial 30-s post-startup publish
	// + the post-DownloadSnapshots publish, even as retire produces
	// fresher files. Consumers connecting later get a stale manifest
	// and have to re-execute the same blocks the publisher already
	// did.
	//
	// Production wiring: backend.go passes
	// `backend.components.Downloader.Downloader.PublishLocalChainToml`
	// here. May be nil for tests / tools / non-publishing nodes —
	// the OnFilesChange callback null-checks before invoking.
	RepublishChainToml func() error

	// Inventory is the storage component's metadata registry (per the
	// snapshot-flow PR). Optional — nil for tools and tests that
	// don't run the snapshot-flow component. When non-nil AND
	// Config.Snapshot.LifecycleDrivenByStorage is true, Initialize
	// constructs and starts a lifecycle.Driver.
	Inventory *snapshot.Inventory

	// Aggregator is the state Aggregator (db/state). Optional;
	// productionIndexBuilder uses it to build E3 (state) accessors
	// when the lifecycle driver runs. nil → only E2 (block) indexes
	// are built via the storage-driven path; E3 stays on the stage
	// path until this is wired.
	Aggregator StateAggregator

	// IndexWorkers is the parallelism for accessor builds. Sourced
	// from estimate.IndexSnapshot.Workers() in production. Zero →
	// productionIndexBuilder skips the E3 build (Aggregator's
	// BuildMissedAccessors interprets workers strictly).
	IndexWorkers int

	// PostIndexedSeed, when set, runs as part of the orchestrator's
	// postIndexed pipeline AFTER snapshots.OpenFolder +
	// aggregator.OpenFolder and BEFORE InitialStateReady fires. The
	// callback owns its own RW tx; the storage component is agnostic to
	// what gets seeded. Production wires this from backend.go to a
	// closure invoking rawdbreset.FillDBFromSnapshots, which populates
	// kv.HeaderTD, canonical-hash pointers, etc. from frozen headers —
	// without it, Caplin's BlockCollector.Flush fails with "parent's
	// total difficulty not found" for blocks at the snapshot tip. See
	// docs/plans/20260518-storage-owns-post-download-pipeline.md (C
	// Step 3). nil → no-op (tests / tools that don't need MDBX seeding).
	PostIndexedSeed func(ctx context.Context) error

	// SnapshotSeedExtend, when set, runs whenever the on-disk file set
	// changes, to seed MDBX rows for frozen blocks that arrived since
	// the last seed. PostIndexedSeed covers FrozenBlocks() as of the one
	// moment it fires; downloads keep extending coverage afterwards and
	// those blocks never pass through InsertBlocks, so without this they
	// keep no TD at all. Cheap to call: a no-op when coverage has not
	// grown. nil → no-op.
	SnapshotSeedExtend func(ctx context.Context) error

	SegmentsBuildLimiter *semaphore.Weighted
	Logger               log.Logger
}

// Initialize wires up file-change callbacks, reads the current block number,
// and creates the block retire service.
func (p *Provider) Initialize(deps Deps) error {
	ctx := deps.Ctx
	config := deps.Config
	logger := deps.Logger
	p.logger = logger
	// Conferred by the component, not built here: a provider the framework did
	// not build gets the disabled tracer. See spec/lean/Composition/Faculties.lean.
	p.spec = ruletrace.FromContext(deps.Ctx)

	// Store direct references.
	p.ChainDB = deps.ChainDB
	p.BlockReader = deps.BlockReader
	p.BlockWriter = deps.BlockWriter
	p.AllSnapshots = deps.AllSnapshots
	p.ChainConfig = deps.ChainConfig
	p.Genesis = deps.Genesis
	p.GenesisHash = deps.Genesis.Hash()
	p.SegmentsBuildLimiter = deps.SegmentsBuildLimiter
	p.Inventory = deps.Inventory
	p.Aggregator = deps.Aggregator
	p.blockAlignedBoundaries = config.Snapshot.BlockAlignedBoundaries
	p.snapDir = config.Dirs.Snap
	p.snapTmpDir = config.Dirs.Tmp
	p.downloaderClient = deps.DownloaderClient
	p.republishChainToml = deps.RepublishChainToml

	// Fork-config datadir guards: refuse pre-merge cut or a datadir
	// already populated with parent-lineage post-cut files. Runs
	// before any disk handle opens (beyond ChainDB which is passed
	// in via Deps) so the failure mode is "abort startup with a
	// clear hint" rather than corrupting an existing datadir. No-op
	// for non-fork chains (Parent == "").
	//
	// For fork chains, build a step→block map from rawdbv3.TxNums so
	// state files whose step range provably resolves to a pre-cut
	// block don't get flagged as "straddle" by the classifier's
	// conservative empty-map default. Without this, an in-process
	// debug_setFork's mode-B trim leaves the datadir in a state
	// that ValidateForkDatadir rejects on the very next
	// --chain=<fork-name> restart — the shipped fallback path fails.
	var stepToBlock downloader.StepToBlock
	if p.ChainConfig.Parent != "" && deps.Aggregator != nil {
		if err := p.ChainDB.View(ctx, func(tx kv.Tx) error {
			var berr error
			stepToBlock, berr = downloader.BuildStepToBlockFromMaxTxNum(ctx, tx, deps.Aggregator.StepSize())
			return berr
		}); err != nil {
			return fmt.Errorf("storage: build step→block map for fork validation: %w", err)
		}
	}
	if err := downloader.ValidateForkDatadirWithStepMap(p.ChainConfig, config.Dirs.Snap, stepToBlock); err != nil {
		return fmt.Errorf("storage: fork datadir validation: %w", err)
	}

	// Read current block number. Use deps.Ctx so cancellation/shutdown
	// propagates into this lookup instead of masking it with Background.
	var currentBlock *types.Block
	if err := p.ChainDB.View(ctx, func(tx kv.Tx) error {
		var viewErr error
		currentBlock, viewErr = p.BlockReader.CurrentBlock(tx)
		return viewErr
	}); err != nil {
		return fmt.Errorf("storage: read current block: %w", err)
	}
	if currentBlock != nil {
		p.CurrentBlockNumber = currentBlock.NumberU64()
	}

	p.restartDeps = &storageRestartDeps{
		config:          config,
		dbEventNotifier: deps.DBEventNotifier,
	}
	p.BlockRetire = freezeblocks.NewBlockRetire(ctx, 1, config.Dirs, p.BlockReader, p.BlockWriter, p.ChainDB, p.ChainConfig, config, deps.DBEventNotifier, p.SegmentsBuildLimiter, logger)

	// Serialize retirement's chain-DB reads against Aggregator commit+prune.
	// Without this, retirement's db.View RO txs can overlap a commit and pin
	// MDBX freelist pages, preventing reclamation (observed as openTxs>1 at
	// commit time).
	if hasAgg, ok := p.ChainDB.(dbstate.HasAgg); ok {
		if agg, ok := hasAgg.Agg().(*dbstate.Aggregator); ok && agg != nil {
			p.BlockRetire.(*freezeblocks.BlockRetire).SetCommitGate(agg.CommitGate())
		}
	}

	// Wire file-change callbacks so completed snapshots are seeded and
	// deleted snapshots are removed from the swarm.
	notifications := deps.DBEventNotifier
	downloaderClient := deps.DownloaderClient
	inv := deps.Inventory // may be nil for tools/tests
	if inv != nil {
		p.builder = inv.IssueActor(snapshot.Builder, "storage-provider")
	}
	p.ChainDB.OnFilesChange(
		func(frozenFileNames []string) {
			p.logger.Debug("files changed...sending notification")
			notifications.OnNewSnapshot()

			// Frozen coverage may have grown; seed MDBX for whatever
			// arrived since the last seed. No-op when unchanged.
			// seedExtend opens its own write tx, and this callback fires
			// from inside the unwind's own OpenFolder, which already holds
			// one. Deferring it keeps the re-entrant BeginRw out of the
			// window instead of losing the extend to MDBX_BUSY.
			if seedExtend := deps.SnapshotSeedExtend; seedExtend != nil {
				if err := p.reconcile(ctx, "seed-extend", seedExtend); err != nil {
					p.logger.Warn("[storage] snapshot seed extend failed — will retry on next file change", "err", err)
				}
			}

			// Reflect the post-build / post-recalc state into Inventory:
			// OnFilesChange fires AFTER recalcVisibleFiles, so by the time
			// we see these names they are local AND indexed AND visible —
			// the lifecycle's "Advertisable" condition. Drives the
			// storage-component import-lifecycle state machine; harmless
			// no-op when Inventory is nil.
			if inv != nil {
				for _, name := range frozenFileNames {
					// Aggregator's NotifyOnFilesChange passes basePath-
					// relative paths (e.g. "domain/v2.0-accounts.0-256.kv");
					// the bootstrap path adds via filepath.Base (bare
					// basename). Inventory keys entries by exact Name match,
					// so the two paths would deposit two entries for the
					// same file. Normalize to bare basename here so both
					// producers converge on the same key — a double-entry
					// on state files makes regenerateBoundaryStepFiles fire
					// WriteCommitmentBoundaryFileV4 twice on the same
					// regenBranches collector, and the second Load panics
					// on the exhausted providers.
					name = filepath.Base(name)
					if state, ok := inv.LifecycleState(name); ok {
						if state < snapshot.LifecycleAdvertisable {
							inv.AdvanceTo(name, snapshot.LifecycleAdvertisable)
						}
					} else {
						_ = inv.AddFile(p.builtFileEntry(name))
					}
				}
			}

			// Re-publish chain.toml so V2 consumers see the freshly
			// retired/aggregated files. Runs unconditionally on every
			// OnFilesChange (fires for retire output AND aggregator
			// state files); the inner generator-and-save path is
			// idempotent when nothing's changed. Skipped only when
			// the callback isn't wired (consumer-only nodes,
			// tests/tools).
			//
			// Placed BEFORE the downloader-specific early returns
			// because state-aggregation events can fire OnFilesChange
			// with empty frozenFileNames; those events still produce
			// new local files that should be reflected in the
			// advertised chain.toml. The downloader.Seed call below
			// remains gated on frozenFileNames non-empty (no point
			// telling the downloader to seed nothing).
			if deps.RepublishChainToml != nil {
				if err := deps.RepublishChainToml(); err != nil {
					p.logger.Warn("[snapshots] re-publish chain.toml after retire", "err", err)
				}
			}

			if config.Snapshot.NoDownloader || downloaderClient == nil || len(frozenFileNames) == 0 {
				return
			}
			if err := downloaderClient.Seed(ctx, frozenFileNames); err != nil {
				p.logger.Warn("[snapshots] downloader.Seed", "err", err)
			}
		},
		func(deletedFiles []string) {
			// Drop consolidated files from Inventory. RetireFile defers
			// the drop when held views still reference the file, so reads
			// in flight stay coherent, and marks the name so the disk
			// scan leaves it alone until the merger unlinks it —
			// otherwise the scan re-adds the file it is about to delete,
			// and the manifest advertises what nobody can serve.
			if inv != nil {
				for _, name := range deletedFiles {
					inv.RetireFile(name)
				}
			}

			// Re-publish chain.toml after deletions too — files that
			// got merged out of existence shouldn't appear in the
			// advertised manifest.
			if deps.RepublishChainToml != nil {
				if err := deps.RepublishChainToml(); err != nil {
					p.logger.Warn("[snapshots] re-publish chain.toml after merge", "err", err)
				}
			}

			if config.Snapshot.NoDownloader || downloaderClient == nil || len(deletedFiles) == 0 {
				return
			}
			if err := downloaderClient.Delete(ctx, deletedFiles); err != nil {
				p.logger.Warn("[snapshots] downloader.Delete", "err", err)
			}
		},
	)

	// When the lifecycle driver advances files to Advertisable
	// (LifecycleDrivenByStorage path), the legacy ChainDB.OnFilesChange
	// callback above doesn't fire — those files came in via the disk
	// scan + lifecycle handlers, not via retire's old "frozen files"
	// notification. Without something firing Seed for them, the
	// downloader never builds .torrent metadata for the new
	// retire/merge output, GenerateChainToml has nothing to add to
	// chain.toml, and V2 consumers don't see the publisher's fresh
	// files.
	//
	// Subscribe to inventory ChangeSets to bridge the gap: when files
	// reach LifecycleAdvertisable, call Seed (which builds the
	// .torrent + adds the torrent to the client for seeding) and then
	// re-publish chain.toml so consumers see the entry. This is the
	// last-mile wiring that makes the V2 architectural advantage
	// visible — without it, chain.toml stays at the
	// post-DownloadSnapshots size while retire silently produces files
	// that never make it into the advertised manifest.
	if inv != nil && downloaderClient != nil {
		sub, unsub := inv.Subscribe()
		go func() {
			defer unsub()

			// scanAndSeed walks the inventory and Seeds every entry
			// with Local=true that hasn't yet been handed to the
			// downloader. The architectural rule (per docs) is that
			// every node seeds every file it knows about; the
			// inventory is the authoritative source of truth for what
			// the node knows, so the bridge enumerates it directly
			// rather than relying on ChangeSet replay alone.
			//
			// ChangeSet-driven seeding alone is insufficient because
			// the inventory's Subscribe() channel is buffered at 16,
			// and discoverNewFiles fires hundreds of AddFile events
			// in a startup burst — the overflow drops silently. The
			// periodic re-scan catches anything ChangeSets dropped
			// AND covers the startup ordering case where the bridge
			// goroutine starts before discoverNewFiles populates the
			// inventory.
			scanAndSeed := func() (republished bool) {
				if config.Snapshot.NoDownloader {
					return
				}
				snapDir := config.Dirs.Snap
				var toSeed []string
				queued := make(map[string]struct{})
				visit := func(e *snapshot.FileEntry) {
					action, relPath := seedDecision(inv, snapDir, e, queued)
					switch action {
					case seedForget:
						p.logger.Debug("[snapshots] inventory entry missing on disk; removing", "name", e.Name)
						inv.ForgetFile(e.Name)
					case seedQueue:
						if e.State == snapshot.LifecycleAdvertisable {
							p.logger.Warn("[snapshots] advertised file has no metainfo; re-seeding", "name", relPath)
						}
						queued[relPath] = struct{}{}
						toSeed = append(toSeed, relPath)
					}
				}
				for _, domain := range snapshot.AllDomains {
					for _, e := range inv.AllDomainFiles(domain) {
						visit(e)
					}
				}
				for _, e := range inv.BlockFiles() {
					visit(e)
				}
				for _, e := range inv.MetaFiles() {
					visit(e)
				}
				for _, e := range inv.SaltFiles() {
					visit(e)
				}
				// Caplin .seg files are seeded here like every other
				// Local file — not only via the Advertisable-triggered
				// ChangeSet path below. The InfoHashValidator gates a
				// file's promotion to Advertisable on its .torrent
				// existing; deferring caplin seeding (and so .torrent
				// creation) to Advertisable would deadlock caplin
				// validation.
				for _, e := range inv.CaplinFiles() {
					visit(e)
				}
				if len(toSeed) == 0 {
					return
				}
				p.logger.Info("[snapshots] inventory scan seed", "count", len(toSeed))
				if err := downloaderClient.Seed(ctx, toSeed); err != nil {
					p.logger.Warn("[snapshots] inventory scan seed", "err", err, "count", len(toSeed))
					return
				}
				if deps.RepublishChainToml != nil {
					if err := deps.RepublishChainToml(); err != nil {
						p.logger.Warn("[snapshots] re-publish chain.toml after scan seed", "err", err)
					}
				}
				return true
			}

			// Periodic ticker re-scans the inventory every 10s. This
			// is the safety-net for the buffered-ChangeSet drop case
			// AND the timing case where this goroutine started before
			// the lifecycle driver populated the inventory. 10s
			// matches the chaintoml discovery cadence — V2 startup
			// is dominated by what these tickers do.
			ticker := time.NewTicker(10 * time.Second)
			defer ticker.Stop()

			scanAndSeed()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					scanAndSeed()
				case cs, ok := <-sub:
					if !ok {
						return
					}
					var toSeed []string
					queued := make(map[string]struct{})
					for _, name := range cs.Files {
						state, exists := inv.LifecycleState(name)
						if !exists {
							p.pausedCommitmentCache.Forget(name)
							continue
						}
						if state == snapshot.LifecycleAdvertisable {
							// Translate inventory basename into the
							// snap-dir-relative form the downloader
							// expects (e.g. "domain/foo.kv"). Without
							// this BuildTorrentIfNeed joins root +
							// basename and fails to find state files
							// that live in subdirs.
							relPath := snapshot.RelPathForName(name)
							if alreadySeeded(config.Dirs.Snap, relPath, queued) {
								continue
							}
							queued[relPath] = struct{}{}
							toSeed = append(toSeed, relPath)
						}
					}
					if len(toSeed) == 0 {
						continue
					}
					if config.Snapshot.NoDownloader {
						continue
					}
					if err := downloaderClient.Seed(ctx, toSeed); err != nil {
						p.logger.Warn("[snapshots] post-advance Seed", "err", err)
						continue
					}
					// Positive-confirmation signal — without this the only
					// way to know the bridge subscriber actually fired (vs
					// the legacy retire callback) is to grep Debug-level
					// torrent logs. Critical for the multi-day fleet test.
					p.logger.Info("[snapshots] post-advance seeded", "files", len(toSeed), "names", toSeed)
					if deps.RepublishChainToml != nil {
						if err := deps.RepublishChainToml(); err != nil {
							p.logger.Warn("[snapshots] re-publish chain.toml after seed", "err", err)
						}
					}
				}
			}
		}()
	}

	// Lifecycle driver — owns the import state machine when storage
	// drives. Construct + start only when both Inventory is provided
	// AND the operator has flipped the LifecycleDrivenByStorage flag.
	// Otherwise the existing stage-driven path remains authoritative;
	// see execution/stagedsync/stage_snapshots.go.
	//
	// OnIndexing wraps a productionIndexBuilder that coalesces
	// per-file calls into BlockRetire.BuildMissedIndicesIfNeed and
	// Aggregator.BuildMissedAccessors invocations.
	//
	// OnValidation runs PER-STEP batch validation: when an entry
	// reaches LifecycleIndexed the handler waits until every file in
	// its step group is also at Indexed, then runs the StepChain,
	// then atomically advances the whole step to Advertisable. The
	// default chain is just AllFilesPresent — a stat-level check
	// that every file is actually on disk. Heavier checks (Tier 2
	// content shape, Tier 3 format integrity) plug in via separate
	// flag-gated chains, not yet wired.
	//
	// Bootstrap files entry state depends on LifecycleDrivenByStorage:
	//   - flag OFF (legacy): files enter at LifecycleAdvertisable —
	//     no driver means no async validation path; back-compat with
	//     callers that don't run the validator chain at all.
	//   - flag ON (storage-driven): files enter at LifecycleIndexed
	//     so the lifecycle driver's OnValidation handler runs the
	//     cryptographic validator chain on them (HeaderChain, TxRoot,
	//     CommitmentDomain, ReceiptRoot). Catches the publisher-side
	//     gap-f class: commitment files inherited from preverified
	//     (or merged in place) whose internal KeyCommitmentState
	//     record encodes a (blockNum, txNum) pair the current
	//     txnum_index can't reconcile. Without this gate those files
	//     reached Advertisable on the assumption "visible-in-aggregator
	//     implies fully validated" — true for files this node retired
	//     under a working validator chain, NOT true for files we just
	//     downloaded from upstream / inherited across schema or chain
	//     shifts.
	//
	// Bootstrap Inventory with files already on disk so the lifecycle
	// driver doesn't start blind. Both AllSnapshots (block) and the
	// Aggregator (state) expose visible-file enumeration. Runs whenever
	// Inventory is set, regardless of LifecycleDrivenByStorage, because
	// non-driver consumers (manifest exchange, snapshot-flow) also
	// benefit from a populated registry.
	if deps.Inventory != nil {
		bootstrapInLifecycle := config.Snapshot.LifecycleDrivenByStorage
		addBootstrapFile := func(name string) {
			entry := &snapshot.FileEntry{
				Name:  filepath.Base(name),
				Local: true,
				// Advertisable depends on whether the lifecycle
				// driver is running. When it's on, files enter at
				// Indexed (the driver picks them up + validates);
				// when it's off, files enter at Advertisable
				// directly (no driver to advance them).
				Advertisable: !bootstrapInLifecycle,
			}
			// Populate step + domain + kind so cross-component
			// queries (per-step grouping, IsMinimum sort) work.
			snapshot.PopulateFromName(entry)
			_ = deps.Inventory.AddFile(entry)
			if bootstrapInLifecycle {
				// AddFile with (Local=true, Advertisable=false)
				// lands at LifecycleDownloaded. Advance to
				// LifecycleIndexed: the file is on disk AND
				// indexed (visibility in aggregator/AllSnapshots
				// implies indexes built). The driver's next
				// sweep dispatches OnValidation on it.
				deps.Inventory.AdvanceTo(entry.Name, snapshot.LifecycleIndexed)
			}
		}
		if p.AllSnapshots != nil {
			for _, name := range p.AllSnapshots.Files() {
				addBootstrapFile(name)
			}
		}
		if deps.Aggregator != nil {
			for _, fullpath := range deps.Aggregator.Files() {
				addBootstrapFile(fullpath)
			}
		}

		// Pre-register a (step, block) binding from the latest
		// bootstrap commitment file so the block-step wait gate
		// in BuildOnBatchValidation has something to anchor against
		// before the lifecycle driver's first async sweep completes.
		//
		// Under LifecycleDrivenByStorage=true, bootstrap commitment
		// files now enter at LifecycleIndexed and go through the
		// driver's OnValidation handler — which also registers
		// bindings on success. The seed call here is the fast-path
		// equivalent: it registers one binding synchronously so
		// block files don't have to wait for the first sweep.
		//
		// Under LifecycleDrivenByStorage=false (legacy), bootstrap
		// files go straight to Advertisable without any validator
		// running — the seed call is the ONLY thing registering a
		// binding for them. Failure to seed (e.g. partial-block tip
		// pause without a matching block .seg) means block files
		// stay un-bound until a future retire produces a commitment
		// that does seed; not blocking, just degraded.
		//
		// BlockToStep returns the smallest covering boundary, so a
		// single binding for the latest commitment step covers every
		// block range below it.
		if p.ChainDB != nil && p.BlockReader != nil {
			// Bootstrap anchor extraction: walk EVERY commitment file
			// in the inventory and run Phase A (ExtractCommitmentRecord)
			// to populate (step, block) bindings + Anchors on each.
			// Phase A only reads the file's KeyCommitmentState record
			// — no header, no body, no segment open required — so it
			// runs cleanly at startup before EL execution has opened
			// segments and regardless of prune mode (bodies < prune
			// horizon are intentionally absent under minimal mode).
			//
			// Why all files, not just the latest: the V2 manifest the
			// publisher will generate carries per-file ProofRoot /
			// AtBlock / AtTxNum anchors (see chaintoml_v2.go
			// DomainFileEntry) precisely so consumers can verify
			// without needing all files. To populate those anchors at
			// publish time, the inventory must hold them — which
			// requires running Phase A on every bootstrap commitment
			// file. The lifecycle driver then runs Phase B (header
			// check) + Phase C (body cross-check, may skip under
			// minimal mode) asynchronously while execution proceeds.
			//
			// EL execution and historical anchor extraction work in
			// opposite directions: execution moves forward from the
			// snapshot tip, anchor extraction works on every preverified
			// commitment file independently — they don't contend.
			extractBootstrapCommitmentAnchors(ctx, deps.Inventory,
				p.ChainDB, p.BlockReader, p.snapDir, logger)
			probeBootstrapDomainFiles(deps.Inventory, p.snapDir, logger)
			sweepIncompleteBlockTriples(p.snapDir,
				config.Prune.Initialised && config.Prune.Blocks.Enabled(), logger)
		}
	}

	// Bus + worker pool always initialize, regardless of
	// LifecycleDrivenByStorage. The bus is the cross-component event
	// substrate (storage publishes flow events, downloader/CL/manifest
	// components subscribe). The lifecycle-driver-only gating below
	// only covers the orchestrator pieces that consume the bus; the
	// bus itself must exist for non-orchestrator subscribers (e.g. the
	// CL component reacting to flow.UnwindCompleted on user-initiated
	// SetHead) regardless of which mode storage is in. See
	// docs/plans/20260609-mode-b-cl-rewind-gap.md.
	p.eventPool = workerpool.New(runtime.NumCPU())
	p.eventBus = event.NewEventBus(execPoolAdapter{p.eventPool})

	if deps.Inventory != nil && config.Snapshot.LifecycleDrivenByStorage {
		builder := &productionIndexBuilder{
			blockRetire:  p.BlockRetire,
			agg:          deps.Aggregator,
			chainDB:      p.ChainDB,
			notifier:     deps.DBEventNotifier,
			logger:       logger,
			indexWorkers: deps.IndexWorkers,
		}
		p.indexBuilder = builder
		snapDir := config.Dirs.Snap
		batchChain := validation.DefaultStepChain(snapDir)
		// Startup pre-flight infohash check: re-verify every file's
		// content against its .torrent before it reaches Advertisable
		// (docs/plans/20260522-publisher-startup-preflight.md). Ordered
		// ahead of the semantic validators so a byte-corrupt file is
		// caught before the more expensive structural checks run. The
		// same instance is reused for the meta path below so its
		// piece-hash memo is shared.
		infoHashValidator := &InfoHashValidator{SnapDir: snapDir}
		// A file agreeing with its own .torrent says only that the node
		// holds what it minted. Whether those are the bytes the name
		// stands for is the ledger's answer, asked by SwarmHashValidator so
		// a rebuild that reproduced the name but not the generation is held
		// local and unadvertised rather than offered. It reads
		// p.Orchestrator at call time, which Initialize assigns after this
		// point.
		batchChain = append(batchChain, infoHashValidator, &SwarmHashValidator{
			SnapDir: snapDir,
			Agreed:  func(name string) (string, bool) { return p.Orchestrator.AgreedHash(name) },
			Logger:  logger,
		})
		// Stage-2 commitment-domain validator: opens commitment.kv on
		// commitment-step batches, asserts state is at end of block,
		// registers (step, block) binding. No-op for non-commitment
		// steps. Runs only when the underlying ChainDB + BlockReader
		// are available (tools / tests may construct a Provider
		// without them).
		if p.ChainDB != nil && p.BlockReader != nil {
			// State-domain validators (commitment, receipt) must not run
			// until the aggregator has finished OpenFolder and the state
			// domain is queryable — otherwise they read a half-loaded
			// domain and fail spuriously toward quarantine. The signal is
			// InitialStateReady; the closure reads p.InitialStateReady at
			// call time (it is assigned later in Initialize, before any
			// lifecycle sweep runs).
			stateReady := func() bool {
				ch := p.InitialStateReady
				if ch == nil {
					return false
				}
				select {
				case <-ch:
					return true
				default:
					return false
				}
			}
			// Order matters: header chain runs before commitment so the
			// commitment partial-block pause's blockNum lookup is on a
			// chain whose continuity is already verified.
			p.pausedCommitmentCache = NewPausedCommitmentCache()
			batchChain = append(batchChain,
				HeaderChainValidator{DB: p.ChainDB, BlockReader: p.BlockReader},
				TxRootValidator{DB: p.ChainDB, BlockReader: p.BlockReader},
				CommitmentDomainValidator{
					DB:          p.ChainDB,
					BlockReader: p.BlockReader,
					Inventory:   deps.Inventory,
					Logger:      logger,
					PausedCache: p.pausedCommitmentCache,
					StateReady:  stateReady,
					// PruneMode lets the validator classify
					// integrity.ErrAnchorBodyMissing: under minimal mode
					// the body for an anchor below
					// (BlockTip - 100K) is intentionally absent, so
					// Phase C (txnum-range cross-check) is skipped with
					// a logged warning. Phase A (file-internal record)
					// + Phase B (header.Root cross-check) still run.
					PruneMode: config.Prune,
				},
				ReceiptRootValidator{
					DB:          p.ChainDB,
					BlockReader: p.BlockReader,
					ChainConfig: p.ChainConfig,
					Logger:      logger,
					StateReady:  stateReady,
					// Same prune-mode treatment as
					// CommitmentDomainValidator: skip Phase C cleanly
					// when AtBlock body is intentionally absent under
					// minimal mode, rather than letting
					// CheckRCacheRootAtBlkRange's
					// TxnumReader.Min/Max fall back to the chain tip
					// and produce 5 spurious failures + quarantine.
					PruneMode: config.Prune,
				},
			)
		}
		metaInv := deps.Inventory
		p.LifecycleDriver = &lifecycle.Driver{
			Inv:     deps.Inventory,
			Logger:  logger,
			SnapDir: snapDir,
			OnValidation: lifecycle.BuildOnBatchValidationWithHook(batchChain, deps.Inventory, logger,
				// Single fire-path for "this file is now ready to be
				// part of the public set." Triggered when the lifecycle
				// driver advances a file (state or block) into
				// LifecycleAdvertisable — i.e. all bytes verified, the
				// accessor exists, no half-written cross-file state.
				// Goes through the same SnapshotNotifier surface the
				// Aggregator uses for its own files; the Provider's
				// OnFilesChange handler (above) republishes chain.toml
				// and exercises the downloader seed path.
				func(names []string) {
					if notifier, ok := p.ChainDB.(kv.SnapshotNotifier); ok {
						notifier.NotifyOnFilesChange(names)
					}
				}),
			// Meta / salt / caplin files skip the step-validation chain
			// (they take the dispatch's meta path, not OnValidation), so
			// the InfoHashValidator above never sees a meta/salt/caplin
			// file that was downloaded this session. Run the same
			// pre-flight infohash check on them here, then advance — the
			// auto-advance the driver does for a nil OnMetaReady.
			OnMetaReady: func(ctx context.Context, e *snapshot.FileEntry) error {
				if err := infoHashValidator.checkFile(ctx, e.Name); err != nil {
					return err
				}
				metaInv.AdvanceTo(e.Name, snapshot.LifecycleAdvertisable)
				return nil
			},
		}
		p.LifecycleDriver.OnIndexing = lifecycle.BuildOnIndexing(
			builder, deps.Inventory, snapDir, p.LifecycleDriver.SweepEpoch, logger)
		if err := p.LifecycleDriver.Start(ctx); err != nil {
			return fmt.Errorf("storage: start lifecycle driver: %w", err)
		}

		// Bus + worker pool are initialised earlier in this Initialize
		// (above the LifecycleDrivenByStorage gate) so non-orchestrator
		// subscribers (e.g. the CL component) can attach regardless of
		// mode. Below uses the already-constructed p.eventBus.
		p.InitialStateReady = flow.InitialStateReadyChannel(p.eventBus)
		// BlockHeadersReady channel closes when the storage component
		// publishes flow.BlockHeadersReady (see
		// watchTipHeaderForOpenSegments below). Caplin's RunCaplinService
		// receives this channel and blocks on it before starting its
		// clstages loop.
		blockHeadersReadyCh, _ := flow.BlockHeadersReadyChannel(p.eventBus)
		p.BlockHeadersReady = blockHeadersReadyCh
		p.Orchestrator = flow.NewWithStorage(
			p.eventBus,
			flow.NewInventoryStorage(deps.Inventory, validation.DefaultStage1ChainWithDisk(snapDir), snapDir),
			logger,
		)
		wanted := consumerRetention(config.Prune, p.ChainConfig)
		if wanted != nil {
			if err := p.Orchestrator.SetWanted(wanted); err != nil {
				p.LifecycleDriver.Stop()
				return fmt.Errorf("storage: orchestrator.SetWanted: %w", err)
			}
			// The floor rises as the fleet advances, so the same narrowing
			// has to be re-asked for what the node already declared.
			p.LifecycleDriver.Unretained = p.Orchestrator.Unwanted
			logger.Info("[storage] fetching only what this node's retention lets it read",
				"prune.mode", config.Prune.String())
		}

		// (C) Step 2: wire the post-Indexed callback. Storage now owns
		// the file-open work that previously lived in
		// stage_snapshots.go (lines 339-350) — running it as a callback
		// The orchestrator invokes this AFTER every phase-1 file reaches
		// LifecycleIndexed and BEFORE InitialStateReady fires — so the
		// stage_snapshots.go OpenFolder call sees fully-built .idx files
		// instead of racing the lifecycle-driver's Indexing transition.
		blockReader := p.BlockReader
		aggregator := deps.Aggregator
		postIndexedSeed := deps.PostIndexedSeed
		// Wire the Phase-1 proof-root re-verification stub. The hook
		// runs on every DownloadComplete whose manifest carried an
		// Anchors record; on rejection the file stays at TrustNone.
		// The stub no-ops today — the real qmtree/PMT verifier
		// replaces it once the segment-proof scheme is selected. See
		// .claude/plans/20260526-phase1-closing-plan.md § Group B #4.
		if err := p.Orchestrator.SetProofRootVerifier(flow.HashProofVerifierStub{}); err != nil {
			p.LifecycleDriver.Stop()
			return fmt.Errorf("storage: orchestrator.SetProofRootVerifier: %w", err)
		}

		postIndexedBody := func(ctx context.Context) error {
			if blockReader != nil {
				if err := blockReader.Snapshots().OpenFolder(); err != nil {
					return fmt.Errorf("storage.postIndexed: snapshots.OpenFolder: %w", err)
				}
			}
			if aggregator != nil {
				if err := aggregator.OpenFolder(p.ChainDB); err != nil {
					return fmt.Errorf("storage.postIndexed: aggregator.OpenFolder: %w", err)
				}
			}
			if postIndexedSeed != nil {
				if err := postIndexedSeed(ctx); err != nil {
					return fmt.Errorf("storage.postIndexed: seed: %w", err)
				}
			}
			logger.Info("[storage] postIndexed: OpenFolder + aggregator.OpenFolder + seed done")
			return nil
		}
		if err := p.Orchestrator.SetPostIndexed(func(ctx context.Context) error {
			return p.reconcile(ctx, "post-indexed", postIndexedBody)
		}); err != nil {
			p.LifecycleDriver.Stop()
			return fmt.Errorf("storage: orchestrator.SetPostIndexed: %w", err)
		}

		// Have the orchestrator wait for the synthetic bootstrap-from-
		// preverified manifest before firing InitialStateReady. Without
		// this gate, its inventory ChangeSet watcher fires on the first
		// tick with phase1Files empty and postIndexed runs against a
		// partial snapshot view.
		if config.Snapshot.BootstrapFromPreverified {
			p.Orchestrator.MarkAwaitingBootstrap()
		}

		if err := p.Orchestrator.Start(ctx); err != nil {
			p.LifecycleDriver.Stop() // unwind partial init
			return fmt.Errorf("storage: start orchestrator: %w", err)
		}

		// Startup pre-flight settle-watcher: gates the first chain.v2
		// advertisement on the initial file set having settled through
		// the validator chain (infohash check included). See
		// docs/plans/20260522-publisher-startup-preflight.md. Launched
		// below, after the bootstrap chain/prune fields are recorded —
		// the watcher needs them to scope itself to the fixed
		// initial-download set.
		revalPolicy, perr := snapshotsync.ParseRevalidationPolicy(config.Snapshot.RevalidationPolicy)
		if perr != nil {
			logger.Warn("[storage] invalid --snapshot.revalidation-policy; defaulting to redownload", "err", perr)
		}

		// Watch the inventory for the tip *-headers.seg reaching
		// LifecycleIndexed; open EL header segments and publish
		// flow.BlockHeadersReady so Caplin's stage_history_download
		// reads a meaningful FrozenBlocks() tip on first call.
		if p.BlockReader != nil {
			go p.watchTipHeaderForOpenSegments(ctx, deps.Inventory)
		}

		// Record chain name + prune.Mode so BootstrapFromPreverified,
		// invoked later by backend.go after BindBus wires the
		// downloader, knows which preverified registry to read and how
		// to filter it. Bootstrap can't fire here — the downloader-side
		// bus subscriber doesn't exist until BindBus runs. Prune mode
		// gates archive-only entries the running mode would immediately
		// prune away.
		if config.Snapshot.BootstrapFromPreverified {
			p.bootstrapChainName = config.Snapshot.ChainName
			p.bootstrapPruneMode = config.Prune
		}

		// Scope the settle-watcher to the fixed initial-download set.
		// bootstrap-from-preverified downloads a deterministic file set
		// (the prune-filtered preverified registry); files a publisher
		// builds locally at the tip afterwards are NOT part of it and
		// must not gate the first publish — a tip-region partial-block
		// commitment legitimately stays paused until the next step
		// retires, which would otherwise wedge the gate indefinitely.
		// Absent bootstrap (a pure peer-download consumer has no
		// locally-built files) the watcher falls back to all local files.
		var initialSet map[string]struct{}
		if config.Snapshot.BootstrapFromPreverified {
			if cfg, known := snapcfg.KnownCfg(config.Snapshot.ChainName); known {
				initialSet = manifestFileNames(
					flow.Narrow(buildBootstrapManifest(cfg.Preverified.Items, nil), wanted))
			}
		}
		go p.watchInitialValidation(ctx, flow.InitialDownloadsCompleteChannel(p.eventBus), revalPolicy, initialSet)
	}

	// DownloadSuperseded → downloader.Delete: the orchestrator's
	// canonical-recompute publishes this event when a pending file falls
	// out of canonical (peer manifest rotation, unanimous drop). Without
	// telling anacrolix to drop the torrent, it retries indefinitely
	// against peers that no longer serve the file.
	if p.eventBus != nil && !config.Snapshot.NoDownloader && downloaderClient != nil {
		p.subscribeDownloadSuperseded(ctx, downloaderClient)
	}

	// Unconditional startup scan for pre-existing block-snapshot files.
	// The lifecycle.Driver's discoverNewFiles runs only when
	// LifecycleDrivenByStorage is on; on the legacy path nothing else
	// feeds already-on-disk block files into Inventory at startup, and
	// Provider.Unwind's orphan-past-toBlock precondition refuses every
	// deeper SetHead. Idempotent alongside the driver-on path — AddFile
	// short-circuits duplicates.
	if deps.Inventory != nil && p.snapDir != "" {
		p.scanLocalBlockFilesAtStartup(deps.Inventory)
	}

	// Sweep any orphan .regen / .old sidecars left by a previous
	// process's mid-Unwind or mid-FinalizeUnwind crash. The pair of
	// transient suffixes are produced ONLY during an active mode-B
	// unwind tx — finding either at startup means the prior tx didn't
	// finish cleanly. See provider_unwind_recovery.go for the
	// per-case recovery rule.
	p.recoverOrphanRegenSidecars()

	// After the sidecar rollback, because that leaves the datadir in the shape
	// a committed-but-unfinalised cut has, and before the forward-only reset
	// reads the frontier: the resume is what makes that frontier right.
	if err := p.resumeRecordedUnwind(ctx); err != nil {
		return err
	}

	p.started = true
	return nil
}

// scanLocalBlockFilesAtStartup walks the snapshots dir for top-level
// v1.1-*.seg block-snapshot files and registers each one with
// Inventory if it isn't already present. FromBlock/ToBlock are
// populated from the filename via PopulateFromName (called inside
// AddFile), keeping range-based queries — straddleBlockFileForType,
// findInventoryOrphansPastBlock — accurate from the first sweep.
//
// State / domain files (v2.0-*) live in subdirs and don't reach this
// scan; the Aggregator's OnFilesChange callback path fills the
// Inventory entry for those at boot when the temporal DB opens.
func (p *Provider) scanLocalBlockFilesAtStartup(inv *snapshot.Inventory) {
	entries, err := os.ReadDir(p.snapDir)
	if err != nil {
		if p.logger != nil {
			p.logger.Warn("[snapshots] startup block-file scan: read snapDir failed",
				"snapDir", p.snapDir, "err", err)
		}
		return
	}
	added := 0
	for _, de := range entries {
		if de.IsDir() {
			continue
		}
		name := de.Name()
		if !strings.HasSuffix(name, ".seg") {
			continue
		}
		if !strings.HasPrefix(name, "v1.1-") {
			continue
		}
		if _, exists := inv.LifecycleState(name); exists {
			continue
		}
		_ = inv.AddFile(&snapshot.FileEntry{
			Name:         name,
			Local:        true,
			Advertisable: true,
		})
		added++
	}
	if added > 0 && p.logger != nil {
		p.logger.Info("[snapshots] startup block-file scan: registered local files",
			"count", added, "snapDir", p.snapDir)
	}
}

// InitialStateGateReport reports why the orchestrator has not signalled
// InitialStateReady yet, for a waiter that must tell a slow start from a
// stalled one.
func (p *Provider) InitialStateGateReport() string {
	if p == nil || p.Orchestrator == nil {
		return "storage provider not initialised"
	}
	return p.Orchestrator.InitialStateGateReport()
}

// BootstrapFromPreverified seeds the orchestrator with a synthetic
// peer-manifest derived from preverified.toml so a fresh publisher can
// drive its initial download even when no V2-advertising peer is
// reachable on the swarm. Without this, the orchestrator only fires
// DownloadRequested on PeerManifestReceived events — and a bootstrap
// publisher (first publisher on a chain, or one restarting in a network
// whose V2 peers have all churned) has no such event to react to.
//
// Must be called AFTER all bus subscribers are wired (in particular,
// after downloader.BindBus). Backend.go owns the sequencing: it calls
// this method right after sentry/downloader BindBus completes.
//
// No-op when --snap.bootstrap-from-preverified wasn't set (the chain
// name is empty), the storage component isn't running an orchestrator
// (eventBus is nil), or the preverified registry doesn't know about
// the configured chain.
//
// Idempotent: re-firing the manifest is safe — requestGapsFor dedups
// against existing pending/local entries via haveLocally +
// coverageForRoleLocked. The intended call site fires exactly once,
// but no harm if backend.go invokes it again on resume.
// watchTipHeaderForOpenSegments subscribes to the inventory's ChangeSet
// stream and waits until the highest-range *-headers.seg file is at
// LifecycleIndexed (its .idx accessor is built and the EL's
// BlockReader can serve headers from it). When that happens, it calls
// OpenSegments(Headers) on the EL's BlockReader so FrozenBlocks()
// returns a meaningful tip, then publishes flow.BlockHeadersReady on
// the storage event bus.
//
// Caplin's RunCaplinService waits on Provider.BlockHeadersReady before
// starting clstages. Once published, Caplin's
// stage_history_download reads FrozenBlocks() = tip and the loop's
// destinationSlotForEL is computed against the real frozen tip instead
// of falling back to Bellatrix-fork-epoch — eliminating the 273h
// "Downloading Execution History" wedge.
//
// Single-fire: the goroutine exits once it has fired once, since the
// flow.BlockHeadersReady event uses sync.Once-guarded close
// (BlockHeadersReadyChannel). Later retire-driven tip advances are
// handled by the running EL's own snapshot reopens, not by this
// startup-bootstrap signal.
func (p *Provider) watchTipHeaderForOpenSegments(ctx context.Context, inv *snapshot.Inventory) {
	if inv == nil || p.BlockReader == nil || p.eventBus == nil {
		return
	}
	sub, unsubscribe := inv.Subscribe()
	defer unsubscribe()

	// Trigger once immediately in case the tip is already present on
	// disk at startup (e.g. on a resume where the EL just needs the
	// segments re-opened). Otherwise wait for ChangeSets as files land.
	if p.tryFireBlockHeadersReady(ctx, inv) {
		return
	}

	// inv.notify drops a ChangeSet to a subscriber whose buffer is full, which
	// a startup burst does routinely. Losing the one that carries the tip
	// headers would leave BlockHeadersReady unfired — and Caplin gated behind
	// it — so re-check on a timer as well.
	ticker := time.NewTicker(blockHeadersReadyRecheck)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if p.tryFireBlockHeadersReady(ctx, inv) {
				return
			}
		case _, ok := <-sub:
			if !ok {
				return
			}
			if p.tryFireBlockHeadersReady(ctx, inv) {
				return
			}
		}
	}
}

// blockHeadersReadyRecheck bounds how long a dropped ChangeSet can delay
// BlockHeadersReady.
var blockHeadersReadyRecheck = 5 * time.Second

// tryFireBlockHeadersReady inspects the inventory for the highest-range
// *-headers.seg file. If it's at LifecycleDownloaded or beyond (i.e.
// the .seg is on disk), builds any missing block-file .idx accessors,
// calls OpenSegments(Headers) on the EL's BlockReader, and publishes
// flow.BlockHeadersReady. Returns true once the event has been fired
// (signalling the watcher goroutine to exit).
//
// Why the explicit BuildMissedIndices: header .seg files arrive in the
// bootstrap-from-preverified inventory with empty Dependencies. The
// lifecycle's BuildOnIndexing handler's deps-already-local short-circuit
// then advances them straight to LifecycleIndexed *without* invoking
// the index builder. RecalcVisibleSegments excludes any DirtySegment
// where !IsIndexed(), so a header.seg without its .idx is not in the
// visible set — FrozenBlocks() returns 0 and Caplin walks from genesis.
// OpenSegments does NOT build .idx files (it only opens existing ones
// via OpenIdxIfNeed), so we must invoke the builder ourselves. This
// mirrors what stage_snapshots.go does in the non-storage-driven path
// (`cfg.blockRetire.BuildMissedIndicesIfNeed` before OpenFolder).
//
// The builder is invoked unconditionally — BuildMissedIndicesIfNeed
// scans the snap dir and is a no-op when nothing needs building, so
// repeated calls from the ChangeSet loop are safe.
func (p *Provider) tryFireBlockHeadersReady(ctx context.Context, inv *snapshot.Inventory) bool {
	var tipHeader *snapshot.FileEntry
	for _, e := range inv.BlockFiles() {
		if !strings.HasSuffix(e.Name, "-headers.seg") {
			continue
		}
		if tipHeader == nil || e.ToBlock > tipHeader.ToBlock {
			tipHeader = e
		}
	}
	if tipHeader == nil || tipHeader.State < snapshot.LifecycleDownloaded {
		return false
	}

	// Two-step sequence required to expose headers to FrozenBlocks():
	//
	// 1. OpenFolder() to set SegmentsReady=true. BuildMissedIndices
	//    checks SegmentsReady() and returns "not all snapshot segments
	//    are available" if OpenFolder has never been called. OpenFolder
	//    is tolerant of missing .idx (OpenIdxIfNeed silently returns
	//    nil on os.ErrNotExist), so calling it with only .seg files on
	//    disk just flips the ready flag.
	//
	// 2. After BuildMissedIndices produces the headers .idx, call
	//    OpenSegments(Headers, allowGaps=true, alignMin=false). This
	//    is the bug Y fix: OpenFolder uses s.alignMin (default true),
	//    which calls RecalcVisibleSegments and then aligns the visible
	//    set across ALL types to the minimum max-block among them. With
	//    piece A landing block-header files in phase 1 alongside state
	//    domains, bodies/transactions arrive later (phase 2). During
	//    phase 1 they have 0 segments visible, so alignMin collapses
	//    EVERY type's visible set to empty — including headers — and
	//    FrozenBlocks() returns 0.
	//
	//    OpenSegments(Headers, true, false) opens only headers with
	//    alignMin=false, so headers become visible independent of
	//    body/tx state. This was the behaviour before the OpenFolder
	//    change; OpenFolder is still needed for SegmentsReady but
	//    we layer OpenSegments back on top to recover headers visibility.
	if err := p.BlockReader.Snapshots().OpenFolder(); err != nil {
		p.logger.Warn("[storage] OpenFolder failed — will retry on next inventory ChangeSet",
			"file", tipHeader.Name, "err", err)
		return false
	}

	if p.indexBuilder != nil {
		// Salt-arrival gate: BuildMissedIndices → GetIndexSalt reads
		// salt-blocks.txt. During bootstrap, headers .seg can arrive
		// before salt-blocks.txt; wait silently and pick up on the next
		// ChangeSet.
		saltPath := filepath.Join(p.AllSnapshots.Dir(), "salt-blocks.txt")
		if _, err := os.Stat(saltPath); os.IsNotExist(err) {
			p.logger.Debug("[storage] BuildMissedIndices: waiting for salt to arrive", "file", tipHeader.Name)
			return false
		}
		if err := p.indexBuilder.BuildMissedIndices(ctx, tipHeader); err != nil {
			p.logger.Warn("[storage] BuildMissedIndices failed — will retry on next inventory ChangeSet",
				"file", tipHeader.Name, "err", err)
			return false
		}
	}

	if err := p.BlockReader.Snapshots().OpenSegments([]snaptypelib.Type{snaptype2.Headers}, true); err != nil {
		p.logger.Warn("[storage] OpenSegments(Headers, alignMin=false) failed — will retry on next inventory ChangeSet",
			"file", tipHeader.Name, "err", err)
		return false
	}

	tip := p.BlockReader.FrozenBlocks()
	if tip == 0 {
		// .idx still not on disk for the tip header (e.g. the builder's
		// scan was scheduled but a co-required .seg file from the same
		// build batch hasn't landed yet). Wait for the next ChangeSet.
		return false
	}
	p.logger.Info("[storage] tip header readable: OpenSegments(Headers) done, publishing BlockHeadersReady",
		"file", tipHeader.Name, "tip_block", tip)
	p.eventBus.Publish(flow.BlockHeadersReady{TipBlock: tip})
	return true
}

func (p *Provider) BootstrapFromPreverified() {
	if p == nil || p.bootstrapChainName == "" || p.eventBus == nil {
		return
	}
	if err := p.bootstrapFromPreverified(p.bootstrapChainName); err != nil {
		p.logger.Warn("[storage] bootstrap from preverified failed", "err", err)
	}
}

// EmitForkBootstrap publishes ForkBootstrapRequired on the storage
// event bus when the running chain.Config carries a non-empty Parent
// (i.e. the node is a shadow-fork follower). No-op for root chains.
// Called by backend.go at the same lifecycle point as
// BootstrapFromPreverified — after BindBus has wired sentry +
// downloader + manifest_exchange subscribers, so the
// manifest_exchange subscriber is guaranteed to receive the event.
//
// Failure modes:
//   - Malformed fork config (Parent set but CutBlock zero) →
//     log Warn and skip. Startup continues; the fork-follower
//     simply never bootstraps from the parent's swarm. The
//     ValidateForkDatadir call in Initialize would normally
//     surface the same upstream config error earlier; this is the
//     defensive second check.
//   - eventBus nil (component not running its own orchestrator) →
//     silent no-op. Storage-driven lifecycle is the only mode that
//     wires the bus today.
func (p *Provider) EmitForkBootstrap() {
	if p == nil || p.eventBus == nil {
		return
	}
	plan, err := downloader.BuildForkBootstrapPlan(p.ChainConfig)
	if err != nil {
		if p.logger != nil {
			p.logger.Warn("[storage] fork bootstrap plan", "err", err)
		}
		return
	}
	if plan == nil {
		return // root chain — no fork bootstrap required
	}
	if p.logger != nil {
		p.logger.Info("[storage] publishing ForkBootstrapRequired",
			"parent", plan.Parent,
			"cut_block", plan.CutBlock,
			"parent_manifest_hash", fmt.Sprintf("%x", plan.ParentManifestHash),
		)
	}
	p.eventBus.Publish(flow.ForkBootstrapRequired{
		Parent:             plan.Parent,
		ParentManifestHash: plan.ParentManifestHash,
		CutBlock:           plan.CutBlock,
	})
}

// bootstrapFromPreverified builds a synthetic flow.PeerManifestReceived
// from preverified.toml entries and publishes it on the storage event
// bus. The orchestrator processes it as a peer-claim manifest, dedups
// against the local inventory, and fires DownloadRequested for the
// gaps — exactly the same flow a real V2 peer would trigger, with no
// V2 peer required.
//
// Translation rules per entry:
//   - Hash parsed from hex; entries with malformed hashes are skipped
//     (preverified-toml-format invariant).
//   - Name + Kind + Domain + step/block range are populated via
//     snapshot.PopulateFromName so the orchestrator's role-coverage
//     check sees the same shape it would from a peer's V2 manifest.
//   - Trust is set to TrustNone — the orchestrator promotes to
//     TrustVerified on DownloadComplete, same path as for peer-fed
//     entries.
//   - Bucket routing mirrors manifest_exchange/convert.go's V2→peer
//     conversion: Domain != "" → Domains[domain], KindCaplin → Caplin,
//     KindMeta → Meta, KindSalt → Salt, else → Blocks.
//
// PeerID is the fixed sentinel "bootstrap-preverified" so peer-attribution
// (orchestrator.peerFiles) records the bootstrap source explicitly. A
// PeerDeparted for this ID is never fired — the bootstrap manifest is a
// once-per-lifetime seed.
func (p *Provider) bootstrapFromPreverified(chainName string) error {
	cfg, known := snapcfg.KnownCfg(chainName)
	if !known {
		return fmt.Errorf("no preverified config for chain %q", chainName)
	}

	manifest := buildBootstrapManifest(cfg.Preverified.Items, p.logger)

	totalEntries := len(manifest.Blocks) + len(manifest.Meta) + len(manifest.Salt) + len(manifest.Caplin)
	for _, d := range manifest.Domains {
		totalEntries += len(d)
	}
	p.logger.Info("[storage] bootstrap-from-preverified: seeding synthetic manifest",
		"chain", chainName,
		"total", totalEntries,
		"domains", len(manifest.Domains),
		"blocks", len(manifest.Blocks),
		"caplin", len(manifest.Caplin),
		"meta", len(manifest.Meta),
		"salt", len(manifest.Salt),
	)
	p.eventBus.Publish(manifest)
	return nil
}

// buildBootstrapManifest produces the synthetic
// flow.PeerManifestReceived for the bootstrap-from-preverified path,
// routing each item to its bucket (KindMeta → Meta, KindSalt → Salt,
// KindCaplin → Caplin, Domain != "" → Domains[d], else → Blocks).
//
// It narrows nothing. The preverified list reaches the orchestrator as a
// manifest and is narrowed there by the node's retention, like any other
// manifest; narrowing here as well would be the same rule applied twice to
// the same data.
func buildBootstrapManifest(
	items snapcfg.PreverifiedItems,
	logger log.Logger,
) flow.PeerManifestReceived {
	if logger != nil {
		logger.Info("[storage] bootstrap-from-preverified: seeding the orchestrator", "entries", len(items))
	}

	manifest := flow.PeerManifestReceived{
		PeerID:  "bootstrap-preverified",
		Domains: make(map[snapshot.Domain][]*snapshot.FileEntry),
	}
	for _, item := range items {
		entry := entryFromPreverifiedItem(item)
		if entry == nil {
			continue
		}
		switch {
		case entry.Kind == snapshot.KindMeta:
			manifest.Meta = append(manifest.Meta, entry)
		case entry.Kind == snapshot.KindSalt:
			manifest.Salt = append(manifest.Salt, entry)
		case entry.Kind == snapshot.KindCaplin:
			manifest.Caplin = append(manifest.Caplin, entry)
		case entry.Domain != "":
			manifest.Domains[entry.Domain] = append(manifest.Domains[entry.Domain], entry)
		default:
			manifest.Blocks = append(manifest.Blocks, entry)
		}
	}
	return manifest
}

// manifestFileNames collects the file names from every bucket of a
// flow.PeerManifestReceived into a set. Used to derive the fixed
// initial-download file set the startup settle-watcher gates on.
func manifestFileNames(m flow.PeerManifestReceived) map[string]struct{} {
	set := make(map[string]struct{})
	add := func(entries []*snapshot.FileEntry) {
		for _, e := range entries {
			if e != nil {
				set[e.Name] = struct{}{}
			}
		}
	}
	add(m.Blocks)
	add(m.Meta)
	add(m.Salt)
	add(m.Caplin)
	for _, d := range m.Domains {
		add(d)
	}
	return set
}

// entryFromPreverifiedItem translates a preverified.Item (name + hex
// hash) into a snapshot.FileEntry suitable for inclusion in a
// flow.PeerManifestReceived. Returns nil for entries whose hash is
// malformed.
func entryFromPreverifiedItem(item preverified.Item) *snapshot.FileEntry {
	hashBytes, err := hex.DecodeString(item.Hash)
	if err != nil || len(hashBytes) != 20 {
		return nil
	}
	var hash [20]byte
	copy(hash[:], hashBytes)

	entry := &snapshot.FileEntry{
		Name:        item.Name,
		TorrentHash: hash,
		Trust:       snapshot.TrustNone,
	}
	// Populate Kind, Domain, FromStep/ToStep (state) or
	// FromBlock/ToBlock (block) from the filename. Returns silently for
	// unrecognised patterns; the entry still gets through with whatever
	// fields we set above.
	snapshot.PopulateFromName(entry)

	// Block files (Domain=="" with a parsed FromBlock/ToBlock range)
	// MUST also carry the range in FromStep/ToStep — the orchestrator's
	// requestGapsFor coverage check uses FromStep/ToStep (see
	// flow/orchestrator.go:coverageForRoleLocked + IsComplete). Without
	// this copy, the entry's range is (0, 0), IsComplete(0, 0) returns
	// true (vacuously covered), and the file is silently dropped before
	// any DownloadRequested fires. This is why the bootstrap path used
	// to download state files but not block .seg files — block entries
	// were silently coverage-skipped, the publisher's chain.v2.toml
	// emerged with zero block entries, and Caplin never saw a tip
	// header on disk. The manifest_exchange/convert.go V2-to-peer
	// translator handles this for peer-fed manifests via
	// parseBlockFileRange; the bootstrap-side path needs the same
	// shape.
	if entry.Domain == "" && entry.FromStep == 0 && entry.ToStep == 0 && entry.ToBlock > 0 {
		entry.FromStep = entry.FromBlock
		entry.ToStep = entry.ToBlock
	}
	return entry
}

// execPoolAdapter wraps a *workerpool.WorkerPool so it satisfies
// app/util.ExecPool (the interface event.NewEventBus expects). The
// framework's componentDomain and the integration harness both wrap a
// workerpool the same way; this is the storage component's local copy
// since it constructs its own bus rather than going through a
// componentDomain.
type execPoolAdapter struct{ wp *workerpool.WorkerPool }

func (a execPoolAdapter) Exec(task func()) { a.wp.Submit(task) }
func (a execPoolAdapter) PoolSize() int    { return a.wp.Size() }
func (a execPoolAdapter) QueueSize() int   { return a.wp.WaitingQueueSize() }

// Bus returns the storage component's event bus, or nil when storage
// isn't running its own orchestrator (LifecycleDrivenByStorage=false
// or pre-Initialize). Production wiring (backend.go) hands this to
// sentry.Provider.BindBus and downloader.Provider.BindBus so all
// three components share one bus and the orchestrator's
// InitialStateReady can fire on real peer events.
func (p *Provider) Bus() event.EventBus { return p.eventBus }

// BlockAligned reports whether this chain was configured with
// --snap.block-aligned-boundaries (i.e.
// Config.Snapshot.BlockAlignedBoundaries == true at Initialize). The
// admin SetHead path uses this to decide whether mode B (past-diffset
// arbitrary-block unwind) is engagable on this chain — see
// docs/plans/20260525-admin-sethead-unwind-design.md.
func (p *Provider) BlockAligned() bool {
	if p == nil {
		return false
	}
	return p.blockAlignedBoundaries
}

// SetUnwindInProgress opens or closes the window in which an unwind owns both
// the snapshot files and the DB. It gates background build+merge and every
// reconciler; closing it replays the work the window deferred.
func (p *Provider) SetUnwindInProgress(v bool) {
	if p == nil {
		return
	}
	if p.Aggregator != nil {
		p.Aggregator.SetUnwindInProgress(v)
	}
	p.reconcileMu.Lock()
	p.unwinding = v
	var replay map[string]func(context.Context) error
	if !v {
		replay, p.owed = p.owed, nil
	}
	p.reconcileMu.Unlock()

	// Outside the lock: a reconciler re-enters reconcile (see there).
	for name, fn := range replay {
		if err := fn(context.Background()); err != nil && p.logger != nil {
			p.logger.Warn("[storage] reconcile deferred by the unwind failed", "reconciler", name, "err", err)
		}
	}
}

// reconcile runs a reconciler that reads the snapshot files and the DB
// together. An unwind holds those two out of step until it commits, so one
// started inside that window reads one side before the cut and the other
// after, and may re-enter the DB while the unwind holds its write tx. Remember
// it under name and replay when the window closes — dropping it would strand
// the files that arrived meanwhile, since nothing else opens them.
//
// The lock covers the decision, never the reconciler. Aggregator.OpenFolder
// fires OnFilesChange synchronously and that callback re-enters the Provider,
// so a reconciler runs another reconciler on the same goroutine and a lock
// held across the body is a deadlock. A window opening against a reconciler
// already running is harmless: the unwind declares itself before it opens its
// write transaction, long before it touches either side.
// builtFileEntry describes a file the inventory has never heard of. Nothing but
// this node's own build writes bytes at a visible name without recording itself
// on the way in, so the entry claims them for the builder — the download path
// has to tell "we made this" from "a peer sent it" before it may discard
// anything.
//
// Block snapshots get FromBlock/ToBlock parsed from the name so range queries
// see a complete entry; without it a freshly published merged chunk sits at
// 0-0 and the straddle-finder drops it, letting stale sub-chunks win the
// widest-range race. State and domain files land minimally and are filled in by
// the disk scan.
func (p *Provider) builtFileEntry(name string) *snapshot.FileEntry {
	entry := &snapshot.FileEntry{
		Name:         name,
		Local:        true,
		Advertisable: true,
		ProducedBy:   p.builder,
	}
	if info, _, ok := snaptypelib.ParseFileName(p.snapDir, name); ok {
		entry.FromBlock = info.From
		entry.ToBlock = info.To
	}
	return entry
}

func (p *Provider) reconcile(ctx context.Context, name string, fn func(context.Context) error) error {
	if fn == nil {
		return nil
	}
	p.reconcileMu.Lock()
	if p.unwinding {
		if p.owed == nil {
			p.owed = map[string]func(context.Context) error{}
		}
		p.owed[name] = fn
		p.reconcileMu.Unlock()
		return nil
	}
	p.reconcileMu.Unlock()
	return fn(ctx)
}

// WaitForBuildAndMergeQuiescence blocks until in-flight build/merge
// goroutines exit. No-op without aggregator.
func (p *Provider) WaitForBuildAndMergeQuiescence(timeout time.Duration) error {
	if p == nil || p.Aggregator == nil {
		return nil
	}
	return p.Aggregator.WaitForBuildAndMergeQuiescence(timeout)
}

// RestartOpts configures a Provider.Restart cycle. Reason is a
// short free-form diagnostic string carried in the RestartBegin
// event (e.g. "adoption-cutover", "fork-from-bootstrap").
type RestartOpts struct {
	Reason string
}

// Restart drains the in-memory Inventory in place, re-scans the snap
// dir, and notifies external components via the bus so they can close
// + reopen any cached file handles. Used when an out-of-band mutation
// (adoption cutover renamed files; fork-from utility populated the
// dir; offline tooling injected snapshot bytes) made the on-disk
// state diverge from what the in-memory model holds.
//
// Sequence:
//  1. Validate state — fails fast if the Provider isn't running its
//     own lifecycle (Inventory + LifecycleDriver + eventBus all
//     required).
//  2. Publish RestartBegin synchronously. By the time Publish returns,
//     every synchronous subscriber has quiesced (closed OpenFolder
//     readers, dropped file-keyed caches). WaitAsync drains async
//     subscribers too.
//  3. Stop the lifecycle driver so an in-flight Sweep doesn't race
//     the drain.
//  4. Drain the Inventory — preserves the pointer, fires a single
//     ChangeSet for the removals so existing subscribers see them.
//  5. Re-scan disk via Sweep so the inventory reflects current
//     on-disk state.
//  6. Restart the lifecycle driver.
//  7. Publish RestartEnd synchronously. Subscribers re-open against
//     the new file set. WaitAsync drains async subscribers.
//
// Multi-call safe but serialised via the lifecycle driver's
// Stop/Start sequencing; concurrent callers will run one at a time.
// Callers (orchestrator adoption-cutover, future fork-from bootstrap)
// hold a reference to the same *Inventory pointer across the call —
// it is the same object, drained and repopulated in place.
func (p *Provider) Restart(ctx context.Context, opts RestartOpts) error {
	if p == nil {
		return fmt.Errorf("storage.Provider.Restart: nil provider")
	}
	if p.Inventory == nil {
		return fmt.Errorf("storage.Provider.Restart: no inventory (provider not running its own lifecycle)")
	}
	if p.LifecycleDriver == nil {
		return fmt.Errorf("storage.Provider.Restart: no lifecycle driver")
	}
	if p.eventBus == nil {
		return fmt.Errorf("storage.Provider.Restart: no event bus")
	}

	p.eventBus.Publish(flow.RestartBegin{Reason: opts.Reason})
	p.eventBus.WaitAsync()

	p.LifecycleDriver.Stop()

	drained := p.Inventory.Drain()
	if p.logger != nil {
		p.logger.Info("[storage] restart: drained inventory", "reason", opts.Reason, "entries", len(drained))
	}

	// Re-scan disk before restarting the driver so the inventory is
	// repopulated synchronously — the RestartEnd subscribers can read
	// a complete view rather than racing the first post-restart Sweep.
	p.LifecycleDriver.Sweep(ctx, p.logger)

	if err := p.LifecycleDriver.Start(ctx); err != nil {
		// Driver failed to restart — the inventory has been rescanned,
		// but ongoing sweeps won't happen. Surface as an error so the
		// caller can decide what to do; do NOT publish RestartEnd
		// because subscribers shouldn't reopen against a stopped driver.
		return fmt.Errorf("storage.Provider.Restart: lifecycle driver failed to restart: %w", err)
	}

	p.eventBus.Publish(flow.RestartEnd{})
	p.eventBus.WaitAsync()
	return nil
}

// Close releases the storage component's runtime resources for node
// exit: BlockRetire drain, lifecycle driver, flow orchestrator, and
// the internal event pool all need explicit shutdown. Multi-call safe.
// Use Stop (not Close) for a mid-process pause.
func (p *Provider) Close() {
	if p.BlockRetire != nil {
		p.BlockRetire.Close()
	}
	if p.LifecycleDriver != nil {
		p.LifecycleDriver.Stop()
	}
	if p.Orchestrator != nil {
		_ = p.Orchestrator.Close()
	}
	if p.eventPool != nil {
		p.eventPool.Stop()
	}
	p.started = false
}

// Stop is the ChainConfigRestartable pause: LifecycleDriver + Orchestrator
// halt so SetChainConfig can swap chain.Config safely, then Start resumes
// them. The event pool + bus stay warm — other components' subscribers
// (e.g. CL) survive the cycle. Idempotent when already stopped.
func (p *Provider) Stop() error {
	if !p.started {
		return nil
	}
	if p.LifecycleDriver != nil {
		p.LifecycleDriver.Stop()
	}
	if p.Orchestrator != nil {
		if err := p.Orchestrator.Close(); err != nil {
			return fmt.Errorf("storage.Provider.Stop: orchestrator close: %w", err)
		}
	}
	p.started = false
	return nil
}

// SetChainConfig swaps the captured chain.Config and rebuilds
// BlockRetire against it (NewBlockRetire captures chain.Config at
// construction). Must be called between Stop and Start; panics if
// invoked while the Provider is running.
func (p *Provider) SetChainConfig(cfg *chain.Config) {
	if p.started {
		panic("storage.Provider: SetChainConfig called while Provider is started")
	}
	p.ChainConfig = cfg
	if p.restartDeps == nil {
		return
	}
	rd := p.restartDeps
	p.BlockRetire = freezeblocks.NewBlockRetire(
		context.Background(), 1, rd.config.Dirs, p.BlockReader, p.BlockWriter, p.ChainDB,
		p.ChainConfig, rd.config,
		rd.dbEventNotifier, p.SegmentsBuildLimiter, p.logger,
	)
	if hasAgg, ok := p.ChainDB.(dbstate.HasAgg); ok {
		if agg, ok := hasAgg.Agg().(*dbstate.Aggregator); ok && agg != nil {
			p.BlockRetire.(*freezeblocks.BlockRetire).SetCommitGate(agg.CommitGate())
		}
	}
}

// Start resumes the storage component after Stop: it re-launches the
// LifecycleDriver and Orchestrator on their existing instances (both
// support Stop/Close → Start cycles internally). Idempotent when
// already started. Safe to call as the first lifecycle action too —
// Initialize sets started=true directly, so an unpaired Start after
// Initialize is a no-op.
func (p *Provider) Start(ctx context.Context) error {
	if p.started {
		return nil
	}
	if p.LifecycleDriver != nil {
		if err := p.LifecycleDriver.Start(ctx); err != nil {
			return fmt.Errorf("storage.Provider.Start: lifecycle driver: %w", err)
		}
	}
	if p.Orchestrator != nil {
		if err := p.Orchestrator.Start(ctx); err != nil {
			return fmt.Errorf("storage.Provider.Start: orchestrator: %w", err)
		}
	}
	p.started = true
	return nil
}
