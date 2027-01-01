// Copyright 2022 The Erigon Authors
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

package state

import (
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/erigontech/erigon/db/kv/prune"
	"github.com/erigontech/erigon/execution/commitment/v2/branch"
	"github.com/erigontech/erigon/execution/commitment/v2/branchcache"

	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/background"
	"github.com/erigontech/erigon/common/concurrent"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/estimate"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/mmap"
	"github.com/erigontech/erigon/db/config3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/db/kv/stream"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/state/kvmetrics"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/node/components/storage/views"
)

type Aggregator struct {
	d        [kv.DomainLen]*Domain
	iis      [kv.StandaloneIdxLen]*InvertedIndex
	iisCount int
	dirs     datadir.Dirs
	stepSize atomic.Uint64
	// downloadable answers whether a name is one the downloader owns, so a
	// local build defers to the copy whose bytes the name already names.
	downloadable      atomic.Pointer[func(name string) bool]
	stepsInFrozenFile atomic.Uint64
	// erigondbDomainStepsInFrozenFile overrides stepsInFrozenFile for the domain merge cap only
	// (history/II keep using stepsInFrozenFile). Set once at construction via AggOpts. Semantics:
	//   0                             → no override (default)
	//   config3.UnboundedDomainMerge  → domain merge is unbounded (no cap)
	//   other                         → use this value instead of stepsInFrozenFile as the domain cap
	//
	// Note: this is a SOFT limit applied during the merge process. If you apply a smaller limit to
	// an existing datadir, the existing domain files containing more steps will be unaffected.
	erigondbDomainStepsInFrozenFile uint64

	dirtyFilesLock sync.Mutex
	// commitmentRefsMu guards the runtime-mutable commitment ReferencesInCommitmentBranches
	// flag: ReloadErigonDBSettings writes it while background merges read it.
	commitmentRefsMu sync.RWMutex
	// visible is CoW field updated only by `recalcVisibleFiles`.
	visible atomic.Pointer[aggregatorVisible]
	// oldestVisible head of linked-list of visibleFiles objects (oldest still-have-reader object). Mutated only under dirtyFilesLock.
	oldestVisible *aggregatorVisible
	// unaligned entities are left out of the shared visible-file ceiling while tooling
	// regenerates them. Guarded by dirtyFilesLock.
	unalignedDomain [kv.DomainLen]bool
	unalignedIdx    [kv.StandaloneIdxLen]bool
	// visibilityLoweringForbidden: a fill-enabled StateCache is wired over
	// this aggregator, and its fill admission relies on view frontiers never
	// decreasing. recalcVisibleFiles refuses to lower the cached state
	// domains' visible ends while set; Close clears it (shutdown is not a
	// fill window).
	visibilityLoweringForbidden atomic.Bool
	// visibilityLoweringHandler: what to do about a lowering instead of
	// asserting. A download delivers an entity's index files in whatever order
	// peers supply them, so one can land for a range the values already cover
	// and be unreadable until its accessor is built; the frontier then falls
	// until the build lands. The holder of the monotone assumption drops what
	// it holds above the new end, which is what an unwind does by another
	// route. Nil keeps the assert, for a holder that cannot be reached.
	visibilityLoweringHandler atomic.Pointer[func(uint64)]
	// visibilityLoweringPermits: open unwind windows. An unwind lowers the
	// frontier in phases - the trim stages it, finalisation makes it visible -
	// so the permit is counted and spans them all.
	visibilityLoweringPermits atomic.Int32
	snapshotBuildSema         *semaphore.Weighted

	branchCacheDisabled            bool
	skipFilesDBGapCheck            bool
	buildsMissedAccessorsAfterOpen bool
	workers                        workersCfg

	// quarantineDir, when non-empty, redirects file deletions on merge
	// completion to a rename-into-quarantine-instead-of-delete. Consumers
	// on a slightly-older canonical view can still be served from this
	// dir by the downloader; primary snapshots dir advertises the new
	// authoritative wide file. Empty (default) preserves the existing
	// delete-in-place semantics.
	quarantineDir string

	// To keep DB small - need move data to small files ASAP.
	// It means goroutine which creating small files - can't be locked by merge or indexing.
	// A build that starts a merge sets mergingFiles before it clears buildingFiles, so
	// WaitForBuildAndMerge never sees both flags clear while a merge is still to start.
	buildingFiles atomic.Bool
	mergingFiles  atomic.Bool

	// unwindInProgress gates buildFilesInBackground + mergeLoop during a
	// mode-B unwind tx: locally-produced files at overlapping ranges would
	// pollute the visibility set against the pre-unwind boundary file.
	unwindInProgress atomic.Bool

	// warmupWorking          atomic.Bool
	ctx       context.Context
	ctxCancel context.CancelFunc

	// commitGate serializes background db.View() txs against commit+prune, so no
	// background RO tx is open during an MDBX commit and the GC can reclaim the
	// freed pages. Background readers hold RLock, commit+prune holds Lock.
	commitGate sync.RWMutex

	background         concurrent.ClosingWaitGroup // background goroutines
	backgroundProgress *background.ProgressSet     // progress of background goroutines

	// metricsCollector is the process-level KV-read metrics aggregate. Every read
	// path (exec, commitment, warmup, RPC, engine) hands its finished per-worker
	// metrics here; one goroutine folds them grouped by source and self-publishes
	// the source-labelled Prometheus gauges. Aggregator-scoped (process lifetime),
	// exposed to SharedDomains via the duck-typed kvmetrics.MetricsCollectorProvider.
	metricsCollector *kvmetrics.Collector

	onFilesChange       kv.OnFilesChange
	onFilesDelete       kv.OnFilesChange
	maintenanceObserver atomic.Pointer[MaintenanceObserver]
	observerCtx         context.Context
	observerCancel      context.CancelFunc
	closed              atomic.Bool

	// next fields are set only if agg.doTraceCtx is true. can enable by env: TRACE_AGG=true
	leakDetector *dbg.LeakDetector
	logger       log.Logger

	produce bool

	checker *DependencyIntegrityChecker

	// Domain configuration state: ConfigureDomains() is a no-op once configured is true.
	configured             bool
	savedSalt              *uint32
	disableFsync           bool
	commitmentRefsOverride *bool
	// awaiter — optional dependency for wait-on-miss read behaviour;
	// set via SetAwaiter by production wiring (storage.Provider). nil
	// for tools/tests.
	awaiterMu sync.RWMutex
	awaiter   views.Awaiter
}

// SetAwaiter wires the wait-on-miss dependency. Safe to call concurrently
// with reads.
func (a *Aggregator) SetAwaiter(awaiter views.Awaiter) {
	a.awaiterMu.Lock()
	a.awaiter = awaiter
	a.awaiterMu.Unlock()
}

// Awaiter returns the currently-configured Awaiter, or nil if not set.
func (a *Aggregator) Awaiter() views.Awaiter {
	a.awaiterMu.RLock()
	defer a.awaiterMu.RUnlock()
	return a.awaiter
}

func newAggregator(ctx context.Context, dirs datadir.Dirs, logger log.Logger) (*Aggregator, error) {
	ctx, ctxCancel := context.WithCancel(ctx)
	observerCtx, observerCancel := context.WithCancel(ctx)
	a := &Aggregator{
		ctx:                ctx,
		ctxCancel:          ctxCancel,
		observerCtx:        observerCtx,
		observerCancel:     observerCancel,
		onFilesChange:      func(frozenFileNames []string) {},
		onFilesDelete:      func(frozenFileNames []string) {},
		dirs:               dirs,
		leakDetector:       dbg.NewLeakDetector("agg", dbg.SlowTx()),
		backgroundProgress: background.NewProgressSet(),
		logger:             logger,
		workers:            workersCfg{merge: dbg.MergeWorkers, collateAndBuild: dbg.CollateWorkers},

		produce: true,
	}
	if err := discardStagedLeftovers(dirs); err != nil {
		ctxCancel()
		return nil, err
	}
	empty := &aggregatorVisible{}
	a.visible.Store(empty)
	a.oldestVisible = empty

	// Only when KV-read metrics are enabled, matching every producer (which
	// no-ops on dbg.KVReadLevelledMetrics). Otherwise the collector's goroutine
	// and buffered channel are dead weight, and harnesses that build one
	// Aggregator per fixture (eest blocktests: thousands × workers) accumulate
	// them until the runner OOMs. All collector access is nil-safe.
	if dbg.KVReadLevelledMetrics {
		a.metricsCollector = kvmetrics.NewCollector()
		a.metricsCollector.Start()
	}
	return a, nil
}

type HasAgg interface {
	Agg() any
}

// GetStateIndicesSalt - try read salt for all indices from DB. Or fall-back to new salt creation.
// if db is Read-Only (for example remote RPCDaemon or utilities) - we will not create new indices -
// and existing indices have salt in metadata.
func GetStateIndicesSalt(dirs datadir.Dirs, genNew bool, logger log.Logger) (salt *uint32, _ error) {
	return getStateIndicesSalt(dirs, genNew, false, logger)
}

func getStateIndicesSalt(dirs datadir.Dirs, genNew, noFsync bool, logger log.Logger) (salt *uint32, _ error) {
	baseDir := dirs.Snap
	saltExists, err := dir.FileExist(filepath.Join(baseDir, "salt.txt"))
	if err != nil {
		return nil, err
	}

	saltStateExists, err := dir.FileExist(filepath.Join(baseDir, "salt-state.txt"))
	if err != nil {
		return nil, err
	}

	if saltExists && !saltStateExists {
		_ = os.Rename(filepath.Join(baseDir, "salt.txt"), filepath.Join(baseDir, "salt-state.txt"))
	}

	fpath := filepath.Join(baseDir, "salt-state.txt")
	fexists, err := dir.FileExist(fpath)
	if err != nil {
		return nil, err
	}
	var saltBytes []byte
	if fexists {
		if saltBytes, err = os.ReadFile(fpath); err != nil {
			return nil, err
		}
		// WriteFileWithFsync truncates before writing, so an interrupted write leaves a
		// wrong-sized file behind. It carries no usable salt, so treat it as missing.
		if fexists = len(saltBytes) == 4; !fexists {
			logger.Warn("discarding malformed state-salt file, accessors built under the previous salt no longer match", "file", fpath, "len", len(saltBytes))
		}
	}

	// Initialize salt if it doesn't exist
	if !fexists {
		if !genNew {
			logger.Debug("not generating new state-salt file as genNew=false")
			// Using nil salt for now, actual value should be injected when salt file is downloaded
			return nil, nil
		}
		logger.Info("generating new salt file")

		saltV := rand.Uint32()
		salt = &saltV
		newSalt := make([]byte, 4)
		binary.BigEndian.PutUint32(newSalt, *salt)
		writeFile := dir.WriteFileWithFsync
		if noFsync {
			writeFile = os.WriteFile
		}
		if err := writeFile(fpath, newSalt, os.ModePerm); err != nil {
			return nil, err
		}
		return salt, nil // Return the newly created salt directly
	}

	saltV := binary.BigEndian.Uint32(saltBytes)
	salt = &saltV
	return salt, nil
}

func (a *Aggregator) RegisterDomain(cfg statecfg.DomainCfg, salt *uint32, dirs datadir.Dirs, logger log.Logger) (err error) {
	a.d[cfg.Name], err = NewDomain(cfg, a.stepSize.Load(), a.stepsInFrozenFile.Load(), dirs, logger)
	if err != nil {
		return err
	}
	a.d[cfg.Name].salt.Store(salt)
	a.AddDependencyBtwnHistoryII(cfg.Name)
	a.applyEnvCompressWorkers()
	return nil
}

func (a *Aggregator) RegisterII(cfg statecfg.InvIdxCfg, salt *uint32, dirs datadir.Dirs, logger log.Logger) error {
	if ii := a.searchII(cfg.Name); ii != nil {
		return fmt.Errorf("inverted index %s already registered", cfg.Name)
	}
	ii, err := NewInvertedIndex(cfg, a.stepSize.Load(), a.stepsInFrozenFile.Load(), dirs, logger)
	if err != nil {
		return err
	}
	ii.salt.Store(salt)
	if a.iisCount >= kv.StandaloneIdxLen {
		return fmt.Errorf("too many standalone inverted indices: max %d", kv.StandaloneIdxLen)
	}
	a.iis[a.iisCount] = ii
	a.iisCount++
	a.applyEnvCompressWorkers()
	return nil
}

// standaloneIIs returns a slice of the registered standalone inverted indices.
func (a *Aggregator) standaloneIIs() []*InvertedIndex { return a.iis[:a.iisCount] }

func (a *Aggregator) OnFilesChange(onChange, onDel kv.OnFilesChange) {
	a.onFilesChange = onChange
	a.onFilesDelete = onDel
}

// NotifyOnFilesChange fires the registered onChange callback with the
// given names. Panics if names is nil or empty — the notification
// contract requires the CREATOR of the on-disk file(s) to hand the
// paths to the callback so Inventory can register them synchronously.
// A silent nil fire orphans files on disk (they never enter Inventory,
// downstream consumers miss them). All in-tree callers now derive
// names from the built/merged files (StaticFiles.FilePaths /
// MergeResult.FilePaths); the panic guards against future silent
// regressions. nil-safe only in the "no callback registered" sense.
func (a *Aggregator) NotifyOnFilesChange(names []string) {
	if a.onFilesChange == nil {
		return
	}
	if len(names) == 0 {
		panic("NotifyOnFilesChange: empty names — Inventory is authoritative, every notification must carry the paths of the files it announces")
	}
	a.onFilesChange(names)
}

// NotifyOnFilesDelete fires the registered onDelete callback. nil-safe.
func (a *Aggregator) NotifyOnFilesDelete(names []string) {
	if a.onFilesDelete != nil {
		a.onFilesDelete(names)
	}
}

func (a *Aggregator) StepSize() uint64          { return a.stepSize.Load() }
func (a *Aggregator) Dirs() datadir.Dirs        { return a.dirs }
func (a *Aggregator) StepsInFrozenFile() uint64 { return a.stepsInFrozenFile.Load() }
func (a *Aggregator) Logger() log.Logger        { return a.logger }

// SetErigondbDomainStepsInFrozenFile applies a domain-only merge cap override at runtime.
// Intended for one-shot tools (e.g. `erigon seg retire`) that construct the aggregator
// via openAgg and need to override the cap after construction. Must be called before any
// merge work begins.
func (a *Aggregator) SetErigondbDomainStepsInFrozenFile(steps uint64) {
	a.erigondbDomainStepsInFrozenFile = steps
}

func (a *Aggregator) ForTestReferencesInCommitmentBranches(domain kv.Domain, v bool) {
	a.commitmentRefsMu.Lock()
	defer a.commitmentRefsMu.Unlock()
	a.d[domain].ReferencesInCommitmentBranches = v
}

// referencesInCommitmentBranches reads the live commitment flag under the lock; merge and
// squeeze paths must use it instead of touching the field directly.
func (a *Aggregator) referencesInCommitmentBranches() bool {
	a.commitmentRefsMu.RLock()
	defer a.commitmentRefsMu.RUnlock()
	d := a.d[kv.CommitmentDomain]
	return d.ReferencesInCommitmentBranches && !d.CommitmentV3Records
}

// applyReferencesInCommitmentBranches stores the resolved flag pre-configure (ConfigureDomains
// consumes it via a local Schema copy) and updates the live commitment domain post-configure.
func (a *Aggregator) applyReferencesInCommitmentBranches(refs bool) {
	if !a.configured {
		a.commitmentRefsOverride = &refs
		return
	}
	a.commitmentRefsMu.Lock()
	defer a.commitmentRefsMu.Unlock()
	if a.d[kv.CommitmentDomain] != nil {
		a.d[kv.CommitmentDomain].ReferencesInCommitmentBranches = refs
	}
}

// SetDomainStepsInFrozenFile sets the domain merge cap from a flag spec: empty means
// no override (the domain uses the erigondb.toml cap), "Inf" means unbounded, otherwise
// a positive integer step count.
func (a *Aggregator) SetDomainStepsInFrozenFile(spec string) error {
	var v uint64 // 0 = no override
	if spec != "" {
		if strings.EqualFold(spec, "inf") {
			v = config3.UnboundedDomainMerge
		} else {
			parsed, err := strconv.ParseUint(spec, 10, 64)
			if err != nil || parsed == 0 {
				return fmt.Errorf("invalid domain steps-in-frozen-file %q: must be a positive integer or \"Inf\"", spec)
			}
			v = parsed
		}
	}
	a.SetErigondbDomainStepsInFrozenFile(v)
	return nil
}

func (a *Aggregator) Cfg(domain kv.Domain) statecfg.DomainCfg { return a.d[domain].DomainCfg }

// DomainCompression returns the seg.FileCompression used for the
// domain's .kv primary files. Mode-B's boundary-step regeneration
// in node/components/storage needs this to write replacement .kv
// files in the same wire format as the originals.
func (a *Aggregator) DomainCompression(domain kv.Domain) seg.FileCompression {
	return a.d[domain].Compression
}

// HistoryCompressions returns the (.ef, .v) compression settings for the
// domain's inverted-index and history files, in that order — matching the
// (efPath, vPath) ordering the mode-C v4 filter-copy primitive
// (TruncateStraddlerHistoryFile) and the visible-file ordering in
// EFFilePathV4 + HistoryFilePathV4 use. Keeping the return order
// consistent with those call sites removes a silent hazard: an
// accidental `a, b := HistoryCompressions(...)` then passed as
// `(a, b)` to the truncate function would otherwise swap the pair with
// no compile-time warning.
func (a *Aggregator) HistoryCompressions(domain kv.Domain) (efComp, vComp seg.FileCompression) {
	if int(domain) >= len(a.d) || a.d[domain] == nil || a.d[domain].History == nil {
		return seg.CompressNone, seg.CompressNone
	}
	return a.d[domain].History.InvertedIndex.Compression, a.d[domain].History.Compression
}

// ErrStateSaltNotFound reports that the state salt file is absent and this
// caller may not create one. During bootstrap it arrives as a file of its own,
// so a caller that races it can retry rather than treat the failure as final.
var ErrStateSaltNotFound = errors.New("salt not found on ReloadSalt")

func (a *Aggregator) reloadSalt() error {
	salt, err := GetStateIndicesSalt(a.dirs, false, a.logger)
	if err != nil {
		return err
	}

	if salt == nil {
		return ErrStateSaltNotFound
	}

	for _, d := range a.d {
		if d != nil {
			d.salt.Store(salt)
		}
	}

	for _, ii := range a.standaloneIIs() {
		if ii != nil {
			ii.salt.Store(salt)
		}
	}

	return nil
}

// ReloadErigonDBSettings re-reads erigondb.toml from disk and updates the in-memory stepSize.
// If domains are already configured and stepSize changed, it propagates the new value to all
// Domain/InvertedIndex instances.
func (a *Aggregator) ReloadErigonDBSettings(noDownloader bool) error {
	oldStepSize := a.stepSize.Load()
	oldStepsInFrozenFile := a.stepsInFrozenFile.Load()

	settings, err := ResolveErigonDBSettings(a.dirs, a.logger, noDownloader)
	if err != nil {
		return err
	}
	a.stepSize.Store(settings.StepSize)
	a.stepsInFrozenFile.Store(settings.StepsInFrozenFile)
	a.applyReferencesInCommitmentBranches(settings.RefsInCommitmentBranches())

	if a.configured && (settings.StepSize != oldStepSize || settings.StepsInFrozenFile != oldStepsInFrozenFile) {
		a.logger.Info("erigondb stepSize changed, propagating to domains/IIs",
			"old_step_size", oldStepSize, "new_step_size", settings.StepSize,
			"old_steps_in_frozen_file", oldStepsInFrozenFile, "new_steps_in_frozen_file", settings.StepsInFrozenFile)
		// stepSize lives only on InvertedIndex; Domain and History access it through embedding.
		// Update the InvertedIndex embedded in each domain's History, plus standalone IIs.
		for _, d := range a.d {
			if d != nil && d.History != nil && d.History.InvertedIndex != nil {
				d.History.InvertedIndex.setStepSize(settings.StepSize, settings.StepsInFrozenFile)
			}
		}
		for _, ii := range a.standaloneIIs() {
			if ii != nil {
				ii.setStepSize(settings.StepSize, settings.StepsInFrozenFile)
			}
		}
	}
	return nil
}

// ConfigureDomains creates all Domain and InvertedIndex instances. This is a no-op if domains
// are already configured. It requires stepSize > 0 (which NewInvertedIndex enforces via panic).
func (a *Aggregator) ConfigureDomains() error {
	if a.configured {
		return nil
	}
	if a.stepSize.Load() == 0 {
		return fmt.Errorf("cannot configure domains: stepSize is 0")
	}
	// AdjustReceipt mutates the global statecfg.Schema; must run before Configure().
	if err := statecfg.AdjustReceiptCurrentVersionIfNeeded(a.dirs, a.logger); err != nil {
		return err
	}
	// Local Schema copy with the per-datadir override: avoids racing global mutation
	// with concurrent opens that resolve a different erigondb.toml value.
	schema := statecfg.Schema
	if a.commitmentRefsOverride != nil {
		schema.CommitmentDomain.ReferencesInCommitmentBranches = *a.commitmentRefsOverride
	}
	if err := statecfg.Configure(schema, a, a.dirs, a.savedSalt, a.logger); err != nil {
		return err
	}
	a.configured = true

	// Attach the aggregator-lifetime BranchCache to the commitment domain; gated
	// by USE_STATE_CACHE, nil = disabled. Skipped for ephemeral aggregators that
	// opt out (e.g. one-shot genesis processing has no cross-block reuse).
	if dbg.UseStateCache && !a.branchCacheDisabled {
		if cd := a.d[kv.CommitmentDomain]; cd != nil && cd.branchCache == nil {
			cd.branchCache = branchcache.NewBranchCache(branchcache.DefaultBranchCacheTailCapacity)
			if !dbg.DisableAdaptivePin {
				cd.adaptivePinController = branchcache.NewAdaptivePinController(
					cd.branchCache, branchcache.DefaultAdaptivePinControllerConfig(), a.logger,
				)
			}
		}
	}

	if a.disableFsync {
		for _, d := range a.d {
			if d != nil {
				d.DisableFsync()
			}
		}
		for _, ii := range a.standaloneIIs() {
			if ii != nil {
				ii.DisableFsync()
			}
		}
	}

	func() {
		a.dirtyFilesLock.Lock()
		defer a.dirtyFilesLock.Unlock()
		a.recalcVisibleFiles(nil)
	}()
	return nil
}

func (a *Aggregator) AddDependencyBtwnDomains(dependency kv.Domain, dependent kv.Domain) {
	dd := a.d[dependent]
	if !dd.Enabled || !a.d[dependency].Enabled {
		a.logger.Debug("skipping dependency between disabled domains", "dependency", dependency, "dependent", dependent)
		return
	}
	// "hard alignment":
	// only corresponding files should be included. e.g. commitment + account -
	// cannot have merged account visibleFile, and unmerged commitment visibleFile for same step range.
	if a.checker == nil {
		a.checker = NewDependencyIntegrityChecker(a.logger)
	}

	a.checker.AddDependency(FromDomain(dependency), &DependentInfo{
		entity:      FromDomain(dependent),
		filesGetter: func() *DirtyFiles { return dd.dirtyFiles },
		accessors:   &dd.Accessors,
	})
	a.d[dependency].SetChecker(a.checker)
}

func (a *Aggregator) AddDependencyBtwnHistoryII(domain kv.Domain) {
	// ii has checker on history dirtyFiles (same domain)
	dd := a.d[domain]
	if dd.HistCfg.SnapshotsDisabled || dd.HistCfg.HistoryDisabled || !dd.Enabled {
		a.logger.Debug("history or ii disabled, can't register dependency", "domain", domain.String())
		return
	}

	if a.checker == nil {
		a.checker = NewDependencyIntegrityChecker(a.logger)
	}

	h := dd.History
	ue := FromII(dd.InvertedIndex.InvIdxCfg.Name)
	a.checker.AddDependency(ue, &DependentInfo{
		entity: ue,
		filesGetter: func() *DirtyFiles {
			return h.dirtyFiles
		},
		accessors: &h.Accessors,
	})
	h.InvertedIndex.SetChecker(a.checker)
}

func (a *Aggregator) EnableAllDependencies() {
	if a.checker == nil {
		return
	}
	a.dirtyFilesLock.Lock()
	defer a.dirtyFilesLock.Unlock()
	a.checker.Enable()
	a.recalcVisibleFiles(nil)
}

func (a *Aggregator) DisableAllDependencies() {
	if a.checker == nil {
		return
	}
	a.dirtyFilesLock.Lock()
	defer a.dirtyFilesLock.Unlock()
	a.checker.Disable()
	a.recalcVisibleFiles(nil)
}

// mayLagAlignedEnd reports a domain that never clamps the shared visible-file ceiling.
// rcache is a cache, and nothing rebuilds its coverage at an unwind target: the target is
// mid-step and only the domains the unwind walks get a file there, so holding the others to
// rcache's coverage would hide the state the unwind just rebuilt. It stays capped by the
// ceiling, so it may lag the others and never lead them.
func mayLagAlignedEnd(d kv.Domain) bool { return d == kv.RCacheDomain }

// clampsAlignedEnd reports whether this domain's coverage bounds every other list's.
func (a *Aggregator) clampsAlignedEnd(id int, d *Domain) bool {
	return d != nil && d.Enabled && !a.unalignedDomain[id] && !mayLagAlignedEnd(kv.Domain(id))
}

// Unalign leaves a domain out of the shared visible-file ceiling while tooling regenerates
// it: it stops clamping the others and stays clamped by them, so it can lag them and never
// lead. Not persisted - an interrupted rebuild reopens aligned.
//
// Accounts, storage and code hold the state a rebuild reads: unaligning one panics.
func (a *Aggregator) Unalign(d kv.Domain) (realign func()) {
	switch d {
	case kv.AccountsDomain, kv.StorageDomain, kv.CodeDomain:
		panic(fmt.Sprintf("assert: %s holds the state a rebuild reads, it can not lag it", d))
	}
	a.setUnalignedDomain(d, true)
	return func() { a.setUnalignedDomain(d, false) }
}

// UnalignIdx is Unalign for a standalone index.
func (a *Aggregator) UnalignIdx(name kv.InvertedIdx) (realign func()) {
	for id, ii := range a.standaloneIIs() {
		if ii.Name == name {
			a.setUnalignedIdx(id, true)
			return func() { a.setUnalignedIdx(id, false) }
		}
	}
	return func() {}
}

// ForbidVisibilityLowering marks this aggregator as backing a fill-enabled
// StateCache: from then on recalcVisibleFiles panics instead of lowering a
// cached state domain's visible end, whichever entry point caused it.
// Serialized with recalcVisibleFiles via dirtyFilesLock so "from then on"
// holds against a recalculation already in flight.
func (a *Aggregator) ForbidVisibilityLowering() {
	a.dirtyFilesLock.Lock()
	defer a.dirtyFilesLock.Unlock()
	a.visibilityLoweringForbidden.Store(true)
}

// OnVisibilityLowering registers what to do about a lowering the forbid would
// otherwise assert on, called with the lowest new visible end before the view
// is published so no reader sees the new frontier over stale content.
func (a *Aggregator) OnVisibilityLowering(handle func(uint64)) {
	a.dirtyFilesLock.Lock()
	defer a.dirtyFilesLock.Unlock()
	a.visibilityLoweringHandler.Store(&handle)
}

// PermitVisibilityLowering lifts the forbid assert until the returned function
// is called: an unwind is the one legitimate lowering. The caller must
// invalidate the cache the forbid was raised for - nothing here can reach it.
func (a *Aggregator) PermitVisibilityLowering() func() {
	a.visibilityLoweringPermits.Add(1)
	var once sync.Once
	return func() { once.Do(func() { a.visibilityLoweringPermits.Add(-1) }) }
}

func (a *Aggregator) setUnalignedDomain(d kv.Domain, v bool) {
	a.dirtyFilesLock.Lock()
	defer a.dirtyFilesLock.Unlock()
	a.unalignedDomain[d] = v
	a.recalcVisibleFiles(nil)
}

func (a *Aggregator) setUnalignedIdx(id int, v bool) {
	a.dirtyFilesLock.Lock()
	defer a.dirtyFilesLock.Unlock()
	a.unalignedIdx[id] = v
	a.recalcVisibleFiles(nil)
}

func (a *Aggregator) DisableInterDomainDependencies() {
	if a.checker == nil {
		return
	}
	a.dirtyFilesLock.Lock()
	defer a.dirtyFilesLock.Unlock()
	a.checker.DisableInterDomain()
	a.recalcVisibleFiles(nil)
}

// Unwind is the aggregator's contribution to an unwind: every
// aggregator-lifetime cache that holds value state keyed by txN is
// rolled back past txN. Called by both SharedDomains.Unwind (the
// changeset-window path) and the past-changeset mode-B path so the
// two converge on a single source of truth for aggregator-side
// cleanup; anything new added here automatically applies to both
// unwind paths.
//
// Today only the CommitmentDomain's BranchCache is covered — it is
// the sole aggregator-lifetime value cache; visible-file pointers,
// the dependency checker, and the awaiter are either no-state or
// already refreshed by OpenFolder.
func (a *Aggregator) Unwind(txN uint64) {
	if cd := a.d[kv.CommitmentDomain]; cd != nil && cd.branchCache != nil {
		cd.branchCache.Unwind(txN)
	}
}

func (a *Aggregator) OpenFolder(db kv.RoDB) error {
	if err := func() error {
		a.dirtyFilesLock.Lock()
		defer a.dirtyFilesLock.Unlock()
		if err := a.reloadSalt(); err != nil {
			return err
		}
		if err := a.openFolder(); err != nil {
			return fmt.Errorf("OpenFolder: %w", err)
		}
		return nil
	}(); err != nil {
		return err
	}
	// Before the gap check, which reads from the frontier: a datadir retirement left short
	// is correct, and judging it from a frontier of zero refuses it.
	if err := a.loadReadFrontiers(db); err != nil {
		return err
	}
	if a.buildsMissedAccessorsAfterOpen && a.hasAccessorsToBuild() {
		return nil
	}
	// Files the downloader landed while the aggregator was unaware only
	// reach the storage Inventory through this notification.
	a.notifyOpenedFiles()
	return a.checkFilesDBGap(db)
}

// checkFilesDBGap reports a datadir where the DB was pruned past where the
// snapshot files end (the hole `rm-state --latest` leaves without a reset —
// reads below it silently return stale data). Skipped when SkipFilesDBGapCheck
// is set so `--reset` tooling can open and fix it.
//
// It logs and returns; it does not end the process. OpenFolder runs on every
// reopen, including from inside an unwind whose caller discards what it
// downloaded and aborts, and a library that calls os.Exit takes that decision
// away from every caller it has.
func (a *Aggregator) checkFilesDBGap(db kv.RoDB) error {
	if a.skipFilesDBGapCheck || db == nil {
		return nil
	}
	return db.View(context.Background(), func(tx kv.Tx) error {
		at := a.BeginFilesRo()
		defer at.Close()
		if err := at.CheckFilesDBGap(tx); err != nil {
			// Logged here as well as returned: a caller that only warns still
			// leaves this in the record.
			a.logger.Error("[snapshots] " + err.Error())
			return err
		}
		return nil
	})
}

func (a *Aggregator) hasAccessorsToBuild() bool {
	dirty := a.DebugBeginDirtyFilesRo()
	defer dirty.Close()
	missed := dirty.FilesWithMissedAccessors()
	dirty.dropCovered(missed) // startup builds with kv.SkipCoveredAccessors
	return !missed.IsEmpty()
}

// notifyOpenedFiles fires onFilesChange with the current visible file
// set. Every scan/rescan path (OpenFolder, ReloadFiles) calls this so
// Inventory reflects on-disk reality — files that arrived via the
// downloader, or via a convert/squeeze rename, are visible in the
// aggregator but invisible to Inventory without this notification.
// Caller MUST release dirtyFilesLock first — the callback re-enters
// Provider (Inventory.AddFile + RepublishChainToml).
func (a *Aggregator) notifyOpenedFiles() {
	if a.onFilesChange == nil {
		return
	}
	files := a.Files()
	relFiles := make([]string, 0, len(files))
	for _, f := range files {
		relFiles = append(relFiles, relPath(f, a.dirs.Snap))
	}
	if len(relFiles) > 0 {
		a.onFilesChange(relFiles)
	}
}

func scanDirs(dirs datadir.Dirs) (r *ScanDirsResult, err error) {
	r = &ScanDirsResult{}
	r.iiFiles, err = filesFromDir(dirs.SnapIdx)
	if err != nil {
		return
	}
	r.historyFiles, err = filesFromDir(dirs.SnapHistory)
	if err != nil {
		return
	}
	r.domainFiles, err = filesFromDir(dirs.SnapDomain)
	if err != nil {
		return
	}
	r.accessorFiles, err = filesFromDir(dirs.SnapAccessors)
	if err != nil {
		return
	}
	return r, nil
}

type ScanDirsResult struct {
	domainFiles   []string
	historyFiles  []string
	iiFiles       []string
	accessorFiles []string
}

func (a *Aggregator) openFolder() error {
	scanDirsRes, err := scanDirs(a.dirs)
	if err != nil {
		return err
	}
	if d := a.d[kv.CommitmentDomain]; d != nil && d.Enabled {
		if err := checkFileVersions(scanDirsRes.domainFiles, d.FilenameBase, "kv", d.FileVersion.DataKV); err != nil {
			return err
		}
		if err := checkFileVersions(scanDirsRes.historyFiles, d.History.FilenameBase, "v", d.History.FileVersion.DataV); err != nil {
			return err
		}
	}

	standaloneIIs := a.standaloneIIs()
	retiredByDomain := make([]retiredFiles, len(a.d))
	retiredByII := make([]retiredFiles, len(standaloneIIs))

	eg, ctx := errgroup.WithContext(a.ctx)
	for id, d := range a.d {
		if !d.Enabled {
			continue
		}

		eg.Go(func() (err error) {
			retiredByDomain[id], err = d.openFolder(ctx, scanDirsRes)
			return err
		})
	}
	for id, ii := range standaloneIIs {
		if !ii.Enabled {
			continue
		}
		eg.Go(func() (err error) {
			retiredByII[id], err = ii.openFolder(ctx, scanDirsRes)
			return err
		})
	}
	waitErr := eg.Wait()

	var retired retiredFiles
	for _, r := range retiredByDomain {
		retired = append(retired, r...)
	}
	for _, r := range retiredByII {
		retired = append(retired, r...)
	}
	// Retire (not close in place); the last existing reader closes them. Attach even when
	// a sibling open errored (only ctx cancellation): the files are already detached from
	// dirtyFiles, so skipping recalc would strand them, never reclaimed.
	a.recalcVisibleFiles(retired)
	if waitErr != nil {
		return fmt.Errorf("openFolder: %w", waitErr)
	}
	return nil
}

func (a *Aggregator) ReloadFiles() error {
	a.dirtyFilesLock.Lock()
	a.closeDirtyFiles()
	a.recalcVisibleFiles(nil)
	err := a.openFolder()
	a.dirtyFilesLock.Unlock()
	if err != nil {
		return err
	}
	a.notifyOpenedFiles()
	return nil
}

// CloseFilesNoReopen drops all dirty-file mmaps without re-scanning the
// snapshots dir, so a caller can rename the underlying files (Windows forbids
// renaming a mapped file); a later ReloadFiles re-opens them.
func (a *Aggregator) CloseFilesNoReopen() {
	a.dirtyFilesLock.Lock()
	defer a.dirtyFilesLock.Unlock()
	a.closeDirtyFiles()
	a.recalcVisibleFiles(nil)
}

func (a *Aggregator) WaitForFiles() {
	for range a.WaitForBuildAndMerge(a.ctx) {
		// The loop will exit when the channel is closed
	}
}

// StopMaintenance refuses new background work and waits for the running work,
// which may still use the database. Files stay open for live readers.
func (a *Aggregator) StopMaintenance() {
	a.observerCancel()
	a.dirtyFilesLock.Lock()
	a.visibilityLoweringForbidden.Store(false) // shutdown is not a fill window
	a.dirtyFilesLock.Unlock()
	// Keep the aggregator context alive until that work finishes.
	a.background.BeginClose()
	a.background.Wait()
}

// Close unmaps the files: every reader must be gone, so close the database first.
func (a *Aggregator) Close() {
	a.StopMaintenance()
	if !a.closed.CompareAndSwap(false, true) {
		return
	}
	a.ctxCancel()
	a.metricsCollector.Stop()

	// A closed Aggregator may linger referenced; release the cached branch data
	// eagerly and drop this cache from the active-instance count so later
	// BranchCaches size their trunk depth against real concurrency.
	if cd := a.d[kv.CommitmentDomain]; cd != nil && cd.branchCache != nil {
		cd.branchCache.Clear()
		cd.branchCache.Close()
	}

	a.dirtyFilesLock.Lock()
	defer a.dirtyFilesLock.Unlock()
	a.closeDirtyFiles()
	a.recalcVisibleFiles(nil)
}

func (a *Aggregator) closeDirtyFiles() {
	wg := &sync.WaitGroup{}
	for _, d := range a.d {
		if d == nil {
			continue
		}
		wg.Go(func() {
			d.Close()
		})
	}
	for _, ii := range a.standaloneIIs() {
		if ii == nil {
			continue
		}
		wg.Go(func() {
			ii.Close()
		})
	}
	wg.Wait()
}

func (a *Aggregator) EnableDomain(domain kv.Domain) { a.d[domain].Enabled = true }

func (a *Aggregator) DisableDomain(domain kv.Domain) { a.d[domain].Enabled = false }

func (a *Aggregator) setBuildAccessorsWorkers(i int) {
	a.workers.trySet(func() {
		for _, d := range a.d {
			if d == nil {
				continue
			}
			d.BuildAccessorsWorkers = i
			if d.History != nil {
				d.History.BuildAccessorsWorkers = i
				d.History.InvertedIndex.BuildAccessorsWorkers = i
			}
		}
		for _, ii := range a.standaloneIIs() {
			ii.BuildAccessorsWorkers = i
		}
	})
}

// applyEnvCompressWorkers covers the window before the first preset lands: a restart with
// files on disk merges with whatever the compressor config holds at registration.
func (a *Aggregator) applyEnvCompressWorkers() {
	if dbg.CompressWorkers <= 0 {
		return
	}
	a.setCompressWorkers(dbg.CompressWorkers)
	a.setBuildAccessorsWorkers(dbg.CompressWorkers)
}

func (a *Aggregator) setCompressWorkers(i int) {
	a.workers.trySet(func() {
		for _, d := range a.d {
			if d == nil {
				continue
			}
			d.CompressCfg.Workers = i
			if d.History != nil {
				d.History.CompressorCfg.Workers = i
				d.History.InvertedIndex.CompressorCfg.Workers = i
			}
		}
		for _, ii := range a.standaloneIIs() {
			ii.CompressorCfg.Workers = i
		}
	})
}

// PresetChainTipConcurrency configures workers for live chain-tip syncing:
// minimal collate workers to avoid competing with block execution.
func (a *Aggregator) PresetChainTipConcurrency() {
	a.workers.setCollateAndBuild(1)
	a.workers.setMerge(dbg.MergeWorkers)
	a.setCompressWorkers(max(1, dbg.CompressWorkers))
	a.setBuildAccessorsWorkers(max(1, dbg.CompressWorkers))
}

// PresetNonChainTipConcurrency configures workers for initial sync (not at chain tip):
// allows more collate/merge parallelism via env-var overrides.
func (a *Aggregator) PresetNonChainTipConcurrency() {
	a.workers.setCollateAndBuild(dbg.CollateWorkers)
	a.workers.setMerge(dbg.MergeWorkers)
	a.setCompressWorkers(max(1, dbg.CompressWorkers))
	a.setBuildAccessorsWorkers(max(1, dbg.CompressWorkers))
}

// PresetOfflineMerge configures workers for offline merge operations:
// uses RAM/CPU estimates to maximise merge and compression throughput.
// COMPRESS_WORKERS env-var overrides the estimate when set.
func (a *Aggregator) PresetOfflineMerge() {
	a.workers.setCollateAndBuild(estimate.StateV3Collate.Workers())
	if dbg.CompressWorkers > 0 {
		a.setCompressWorkers(dbg.CompressWorkers)
		a.setBuildAccessorsWorkers(dbg.CompressWorkers)
	} else {
		a.setCompressWorkers(estimate.CompressSnapshot.Workers())
		a.setBuildAccessorsWorkers(estimate.IndexSnapshot.Workers())
	}
	a.workers.setMerge(dbg.MergeWorkers) // compression and accessors: support parallel-building means we don't need multiple `merge_workers` usually
}

// PresetOfflineExecution configures workers for offline execution (e.g. integration tool):
// uses RAM/CPU estimates to maximise collate/build and compression throughput.
// COMPRESS_WORKERS env-var overrides the estimate when set.
func (a *Aggregator) PresetOfflineExecution() {
	a.workers.setCollateAndBuild(min(2, estimate.StateV3Collate.Workers()))
	if dbg.CompressWorkers > 0 {
		a.setCompressWorkers(dbg.CompressWorkers)
		a.setBuildAccessorsWorkers(dbg.CompressWorkers)
	} else {
		a.setCompressWorkers(estimate.CompressSnapshot.WorkersHalf())
		a.setBuildAccessorsWorkers(estimate.IndexSnapshot.WorkersHalf())
	}
	a.workers.setMerge(dbg.MergeWorkers) // compression and accessors: support parallel-building means we don't need multiple `merge_workers` usually
}

func (a *Aggregator) LockWorkersEditing() {
	a.workers.lockEditing()
}

func (a *Aggregator) UnlockWorkersEditing() {
	a.workers.unlockEditing()
}

func (a *Aggregator) HasBackgroundFilesBuild2() bool {
	return a.buildingFiles.Load() || a.mergingFiles.Load()
}

func (a *Aggregator) HasBackgroundFilesBuild() bool { return a.backgroundProgress.Has() }
func (a *Aggregator) BackgroundProgress() string    { return a.backgroundProgress.String() }

type (
	VisibleFile  = kv.VisibleFile
	VisibleFiles = kv.VisibleFiles
)

func (at *AggregatorRoTx) AllFiles() VisibleFiles {
	var res VisibleFiles
	if at == nil {
		return res
	}
	for _, d := range at.d {
		res = append(res, d.Files()...)
	}
	for _, ii := range at.standaloneIIs() {
		res = append(res, ii.Files()...)
	}
	return res
}
func (at *AggregatorRoTx) Files(domain kv.Domain) VisibleFiles { return at.d[domain].Files() }
func (at *AggregatorRoTx) StepSize() uint64                    { return at.a.StepSize() }

func (a *Aggregator) Files() []string {
	ac := a.BeginFilesRo()
	defer ac.Close()
	return ac.AllFiles().Fullpaths()
}

func (a *Aggregator) LS() {
	var stats seg.Stats
	doLS := func(dirtyFiles *DirtyFiles) {
		iter := dirtyFiles.Iter()
		defer iter.Release()
		for ok := iter.First(); ok; ok = iter.Next() {
			item := iter.Item()
			if item.decompressor == nil {
				continue
			}
			a.logger.Info("[agg] ", "f", item.decompressor.FileName(), "words", item.decompressor.Count(), "dictOnDisk", common.ByteCount(item.decompressor.SerializedTotalDictSize()), "dictMem", common.ByteCount(item.decompressor.DictMemSize()))
			stats.Add(item.decompressor)
		}
	}

	a.dirtyFilesLock.Lock()
	defer a.dirtyFilesLock.Unlock()
	for _, d := range a.d {
		doLS(d.dirtyFiles)
		doLS(d.History.dirtyFiles)
		doLS(d.History.InvertedIndex.dirtyFiles)
	}
	for _, d := range a.standaloneIIs() {
		doLS(d.dirtyFiles)
	}
	a.logger.Info("[agg] total", "words", stats.Words, "dictOnDisk", common.ByteCount(stats.Dict), "dictMem", common.ByteCount(stats.DictMem))
}

func (a *Aggregator) WaitForBuildAndMerge(ctx context.Context) chan struct{} {
	res := make(chan struct{})
	go func() {
		defer close(res)

		chkEvery := time.NewTicker(50 * time.Millisecond)
		defer chkEvery.Stop()
		logEvery := time.NewTicker(3 * time.Second)
		defer logEvery.Stop()
		for a.buildingFiles.Load() || a.mergingFiles.Load() {
			select {
			case <-ctx.Done():
				return
			case <-chkEvery.C:
			case <-logEvery.C:
				a.logger.Trace("[agg] waiting for files",
					"buildingFiles", a.buildingFiles.Load(),
					"mergingFiles", a.mergingFiles.Load())
			}
		}
	}()
	return res
}

// publishAccessors renames an item's finished accessors from their staging
// paths into place, under the lock that retirement runs beneath. An accessor
// whose primary is gone has no set left to join and nothing would ever remove
// it, so it is discarded instead. All of an item's accessors publish in one
// lock hold, so a reader never sees part of a set.
//
// Gone means either of two things, and the first does not imply the second:
// dropped from dirtyFiles by a retirement, or unlinked from disk by whoever
// else manages the directory. An mmap keeps a deleted inode readable, so a
// build over one succeeds and would publish accessors for bytes that are at no
// path at all.
func (a *Aggregator) publishAccessors(dirtyFiles *DirtyFiles, item *FilesItem, finals ...string) error {
	a.dirtyFilesLock.Lock()
	defer a.dirtyFilesLock.Unlock()

	if !primaryStillExists(dirtyFiles, item) {
		discardStagedAccessors(finals...)
		return nil
	}
	for _, f := range finals {
		if err := os.Rename(stagedPath(f), f); err != nil {
			return err
		}
	}
	return nil
}

func primaryStillExists(dirtyFiles *DirtyFiles, item *FilesItem) bool {
	if live, ok := dirtyFiles.Get(item); !ok || live != item {
		return false
	}
	if item.decompressor == nil {
		return false
	}
	_, err := os.Stat(item.decompressor.FilePath())
	return err == nil
}

func (a *Aggregator) BuildMissedAccessors(ctx context.Context, db kv.RoDB, workers int, opts ...kv.BuildAccessorsOption) error {
	rotx := a.DebugBeginDirtyFilesRo()
	defer rotx.Close()

	missedFilesItems := rotx.FilesWithMissedAccessors()
	if slices.Contains(opts, kv.SkipCoveredAccessors) {
		rotx.dropCovered(missedFilesItems)
	}
	if !missedFilesItems.IsEmpty() {
		// Notify with the parent-file paths whose accessors we're
		// about to (re)build. Post-build the lifecycle driver
		// re-inspects them and advances their state now that
		// accessors exist. Inventory is authoritative: silent nil
		// fires here would leave the driver blind to the state
		// transition. Deferred so it fires after OpenFolder below.
		defer a.NotifyOnFilesChange(missedFilesItems.FilePaths(a.dirs.Snap))
	}

	startIndexingTime := time.Now()
	ps := background.NewProgressSet()

	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(workers)
	go func() {
		logEvery := time.NewTicker(20 * time.Second)
		defer logEvery.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-logEvery.C:
				alloc, sys := dbg.MemUsage()
				a.logger.Info("[snapshots] Indexing", "progress", ps.String(), "total-indexing-time", time.Since(startIndexingTime).Round(time.Second).String(), "alloc", common.ByteCount(alloc), "sys", common.ByteCount(sys))
			}
		}
	}()

	for _, d := range a.d {
		d.BuildMissedAccessors(ctx, g, ps, missedFilesItems.domain[d.Name], a.publishAccessors)
	}

	for _, ii := range a.standaloneIIs() {
		ii.BuildMissedAccessors(ctx, g, ps, missedFilesItems.ii[ii.Name], a.publishAccessors)
	}

	err := g.Wait()
	if err != nil {
		return err
	}

	rotx.Close()

	if err := a.OpenFolder(db); err != nil {
		return err
	}
	if a.hasAccessorsToBuild() { // an accessor that could not be built
		return a.checkFilesDBGap(db)
	}
	return nil
}

// v4KVFileNameRegex parses a v4-shaped `.kv` basename like
// `v4.0-storage.117968750-118177835.kv` — captures (version-major,
// version-minor, domain-base-name, fromTxN, toTxN). Only v4 emits carry
// raw-txN naming; the regex requires the version-major to be >=
// TxNumNamingPivot (currently 4) so a legacy v2/v3 step-aligned name
// passed here in error surfaces as a parse failure instead of being
// mistreated as raw-txN coords (a step-form "0-64" would become raw
// txN 0-64, wrong by orders of magnitude).
var v4KVFileNameRegex = regexp.MustCompile(`^v([4-9]|[1-9][0-9]+)\.(\d+)-([[:lower:]]+)\.(\d+)-(\d+)\.kv$`)

// stepKVFileNameRegex parses a step-aligned `.kv` basename like
// `v2.2-accounts.288-301.kv` — captures (version-major, version-minor,
// domain-base-name, fromStep, toStep). Version-major MUST be < 4 —
// v4+ names use raw-txN coords via v4KVFileNameRegex, and mis-parsing
// their raw-txN as step-count would produce accessor paths at wildly
// wrong coords.
var stepKVFileNameRegex = regexp.MustCompile(`^v([1-3])\.(\d+)-([[:lower:]]+)\.(\d+)-(\d+)\.kv$`)

// BuildKVAccessors builds the .bt/.kvei/.kvi sidecars a domain .kv
// needs to be visible to state reads. Called by the mode-C v4 emit
// functions (WriteStateBoundaryFileV4 / WriteCommitmentBoundaryFileV4)
// so the emitted .kv lands on disk complete — WITH its accessors —
// rather than waiting for a later BuildMissedAccessors pass that
// (pre-fix) never fired for these files under FinalizeUnwind, leaving
// the .kv on disk but excluded from every DomainRoTx visible set
// (checkForVisibility requires bindex + existence). Root cause of the
// 2026-08-06 leg-M v1 iter 1 mode_b gas mismatch −135,654: v4 emit
// shipped .kv-only, forward-exec state reads bypassed the invisible
// file, returned pre-window state, mis-priced SSTOREs.
//
// dataPath is the physical .kv location (typically `<final>.regen`);
// finalPath is the eventual name used to derive accessor filenames
// (so the sidecars land at the paired name FinalizeUnwind's rename
// will use). Both may be the same when the writer targets the final
// path directly.
//
// Dispatch mirrors Domain.BuildMissedAccessors — BT+existence for
// accounts/storage/code/receipt/commitment-under-AGG_COMMITMENT_BT,
// hash-map otherwise. Per-domain d.Accessors is authoritative.
func (a *Aggregator) BuildKVAccessors(ctx context.Context, domain kv.Domain, dataPath, finalPath string) (StagedAccessors, error) {
	// TEMP-INSTR-2026-08-06 [dbg-buildaccessors]: entry log paired with
	// [dbg-recalcVisible] so we can correlate v4 emit completion with the
	// visible-set update that would (or would not) include it before
	// forward-exec opens its next tx snapshot.
	log.Warn("[dbg-buildaccessors] BuildKVAccessors entry",
		"domain", domain,
		"dataPath", filepath.Base(dataPath),
		"finalPath", filepath.Base(finalPath))
	defer func() {
		log.Warn("[dbg-buildaccessors] BuildKVAccessors exit",
			"domain", domain,
			"finalPath", filepath.Base(finalPath))
	}()

	if int(domain) >= len(a.d) || a.d[domain] == nil {
		return nil, fmt.Errorf("BuildKVAccessors: unknown domain %s", domain)
	}
	d := a.d[domain]

	base := filepath.Base(finalPath)
	var paths domainAccessorPaths
	if fromTxN, toTxN, err := parseV4KVBaseName(base); err == nil {
		paths = d.accessorPathsV4(fromTxN, toTxN)
	} else if fromStep, toStep, sErr := parseStepKVBaseName(base); sErr == nil {
		// Step-aligned finalPath — mode-C split-emit's aligned wide file
		// lands here. Accessor coords come from the step form; the
		// non-V4 helpers produce the same naming retire/merge would.
		paths = d.accessorPathsForStep(fromStep, toStep)
	} else {
		return nil, fmt.Errorf("BuildKVAccessors(%s): %w", domain, err)
	}

	dec, err := seg.NewDecompressor(dataPath)
	if err != nil {
		return nil, fmt.Errorf("BuildKVAccessors(%s): open %s: %w", domain, dataPath, err)
	}
	defer dec.Close()

	staged, err := d.buildAccessorSet(ctx, paths, dec, background.NewProgressSet())
	if err != nil {
		return nil, fmt.Errorf("BuildKVAccessors(%s): %w", domain, err)
	}
	return staged, nil
}

// parseV4KVBaseName extracts (fromTxN, toTxN) from a v4 .kv basename.
// Returns an error for any non-v4 shape (step-aligned legacy names are
// deliberately rejected — BuildKVAccessors is only ever called for the
// mode-C v4 emit and mistaking a legacy step-count for a raw txN would
// silently write accessors that don't match the .kv's coords).
func parseV4KVBaseName(base string) (fromTxN, toTxN uint64, err error) {
	m := v4KVFileNameRegex.FindStringSubmatch(base)
	if m == nil {
		return 0, 0, fmt.Errorf("not a v4 .kv basename: %q", base)
	}
	fromTxN, err = strconv.ParseUint(m[4], 10, 64)
	if err != nil {
		return 0, 0, fmt.Errorf("parse fromTxN from %q: %w", base, err)
	}
	toTxN, err = strconv.ParseUint(m[5], 10, 64)
	if err != nil {
		return 0, 0, fmt.Errorf("parse toTxN from %q: %w", base, err)
	}
	return fromTxN, toTxN, nil
}

// parseStepKVBaseName extracts (fromStep, toStep) from a step-aligned
// v1/v2/v3 .kv basename. Symmetric to parseV4KVBaseName for the
// mode-C split-emit's aligned wide file (v2.2-accounts.288-301.kv shape).
func parseStepKVBaseName(base string) (fromStep, toStep kv.Step, err error) {
	m := stepKVFileNameRegex.FindStringSubmatch(base)
	if m == nil {
		return 0, 0, fmt.Errorf("not a step-aligned .kv basename: %q", base)
	}
	fs, err := strconv.ParseUint(m[4], 10, 64)
	if err != nil {
		return 0, 0, fmt.Errorf("parse fromStep from %q: %w", base, err)
	}
	ts, err := strconv.ParseUint(m[5], 10, 64)
	if err != nil {
		return 0, 0, fmt.Errorf("parse toStep from %q: %w", base, err)
	}
	return kv.Step(fs), kv.Step(ts), nil
}

type AggV3StaticFiles struct {
	d    [kv.DomainLen]StaticFiles
	ivfs [kv.StandaloneIdxLen]InvertedFiles
}

// FilePaths returns the on-disk paths of every underlying file across
// all domains and standalone inverted indices in this AggV3StaticFiles,
// made relative to basePath. Feeds the NotifyOnFilesChange contract:
// every file written to disk by a buildFiles step must land in the
// notification so Inventory registers it synchronously.
func (sf AggV3StaticFiles) FilePaths(basePath string) []string {
	out := make([]string, 0, len(sf.d)+len(sf.ivfs))
	for _, d := range sf.d {
		out = append(out, d.FilePaths(basePath)...)
	}
	for _, ivf := range sf.ivfs {
		out = append(out, ivf.FilePaths(basePath)...)
	}
	return out
}

// CleanupOnError - call it on collation fail. It's closing all files
func (sf AggV3StaticFiles) CleanupOnError() {
	for _, d := range sf.d {
		d.CleanupOnError()
	}
	for _, ivf := range sf.ivfs {
		ivf.CleanupOnError()
	}
}

// relPath returns filePath made relative to basePath. Returns filePath
// unchanged when basePath is empty or when filepath.Rel fails.
func relPath(filePath, basePath string) string {
	if basePath == "" {
		return filePath
	}
	rel, err := filepath.Rel(basePath, filePath)
	if err != nil {
		return filePath
	}
	return rel
}

var errStepNotReady = errors.New("step not ready")

// errStepOwnedByDownloader defers a step the manifest publishes. It wraps
// errStepNotReady so the build loops already wait for it: the owner delivering
// is what lets the loop past this step, and nothing else may establish it.
var errStepOwnedByDownloader = fmt.Errorf("%w: coming by download", errStepNotReady)

// SetDownloadable installs the predicate that answers whether a name is one
// the downloader owns. Until it is installed every coordinate is the builder's,
// which is what a node with no manifest should assume.
func (a *Aggregator) SetDownloadable(fn func(name string) bool) {
	if fn == nil {
		a.downloadable.Store(nil)
		return
	}
	a.downloadable.Store(&fn)
}

// ownedByDownloader names the first member of this step the downloader owns.
//
// A step's domains are published together, so one published member makes the
// whole step the downloader's: building the rest locally would leave a set that
// is half fetched and half produced, under names whose agreed bytes are the
// fetched ones.
func (a *Aggregator) ownedByDownloader(step kv.Step) (string, bool) {
	fn := a.downloadable.Load()
	if fn == nil {
		return "", false
	}
	for _, d := range a.d {
		if d == nil || !d.Enabled {
			continue
		}
		name := filepath.ToSlash(relPath(d.kvNewFilePath(step, step+1), a.dirs.Snap))
		if (*fn)(name) {
			return name, true
		}
	}
	return "", false
}

// mergeOwnedByDownloader names the first merged output of these ranges the
// downloader owns. A merge produces a range like any other production, so one
// the swarm already serves merged is a range to obtain rather than to spend a
// merge on; running it anyway puts this node's bytes under a name whose agreed
// bytes are the served ones.
func (a *Aggregator) mergeOwnedByDownloader(r *Ranges) (string, bool) {
	fn := a.downloadable.Load()
	if fn == nil || r == nil {
		return "", false
	}
	stepSize := a.StepSize()
	if stepSize == 0 {
		return "", false
	}
	for i := range r.domain {
		dr := &r.domain[i]
		if !dr.values.needMerge {
			continue
		}
		d := a.d[dr.name]
		if d == nil || !d.Enabled {
			continue
		}
		from, to := dr.values.FromTo()
		merged := d.kvNewFilePath(kv.Step(from/stepSize), kv.Step(to/stepSize))
		name := filepath.ToSlash(relPath(merged, a.dirs.Snap))
		if (*fn)(name) {
			return name, true
		}
	}
	return "", false
}

func (a *Aggregator) buildFiles(ctx context.Context, db kv.RoDB, step kv.Step, collateToTxNum uint64, filesDone <-chan struct{}) error {
	// Pin worker counts while collation and building read compressor settings.
	a.LockWorkersEditing()
	defer a.UnlockWorkersEditing()

	if stepLastTxNum := step.LastTxNum(a.stepSize.Load()); stepLastTxNum > collateToTxNum {
		a.logger.Debug("[snapshots] holding state collation until no unwind can reach the step",
			"step", step, "stepLastTxNum", stepLastTxNum, "collateToTxNum", collateToTxNum,
			"lastStepInDB", lastIdInDB(db, a.d[kv.AccountsDomain]))
		return errStepNotReady
	}
	if name, owned := a.ownedByDownloader(step); owned {
		a.logger.Debug("[snapshots] deferring a step the downloader owns",
			"step", step, "published", name)
		return errStepOwnedByDownloader
	}

	a.observeMaintenance(ctx, MaintenanceEvent{Point: MaintenanceBuildStarted, FilesDone: filesDone})

	var (
		txFrom        = a.FirstTxNumOfStep(step)
		txTo          = a.FirstTxNumOfStep(step + 1)
		stepStartedAt = time.Now()

		static = &AggV3StaticFiles{}
	)

	g, workerCtx := errgroup.WithContext(ctx)
	g.SetLimit(a.workers.getCollateAndBuild())

	ac := a.BeginFilesRo()
	defer ac.Close()
	for id, d := range a.d {
		if !d.Enabled {
			continue
		}

		firstStepNotInFiles := ac.d[id].FirstStepNotInFiles()
		if step < firstStepNotInFiles {
			continue
		}

		g.Go(func() error {
			var collation Collation
			if err := db.View(workerCtx, func(tx kv.Tx) (err error) {
				collation, err = d.collate(workerCtx, step, txFrom, txTo, tx)
				return err
			}); err != nil {
				return fmt.Errorf("domain collation %q has failed: %w", d.FilenameBase, err)
			}
			sf, err := d.buildFiles(workerCtx, step, collation, a.backgroundProgress)
			collation.Close()
			if err != nil {
				sf.CleanupOnError()
				return err
			}

			dd, err := kv.String2Domain(d.FilenameBase)
			if err != nil {
				return err
			}
			static.d[dd] = sf
			return nil
		})
	}
	// indices are built concurrently
	for iikey, ii := range a.standaloneIIs() {
		if !ii.Enabled {
			continue
		}

		firstStepNotInFiles := ac.iis[iikey].FirstStepNotInFiles()
		if step < firstStepNotInFiles {
			continue
		}

		g.Go(func() error {
			var collation InvertedIndexCollation
			err := db.View(workerCtx, func(tx kv.Tx) (err error) {
				collation, err = ii.collate(workerCtx, step, tx)
				return err
			})
			if err != nil {
				return fmt.Errorf("index collation %q has failed: %w", ii.FilenameBase, err)
			}
			sf, err := ii.buildFiles(workerCtx, step, collation, a.backgroundProgress)
			if err != nil {
				sf.CleanupOnError()
				return err
			}

			static.ivfs[iikey] = sf
			return nil
		})
	}
	ac.Close()
	if err := g.Wait(); err != nil {
		static.CleanupOnError()
		return fmt.Errorf("domain collate-build: %w", err)
	}
	if len(static.FilePaths(a.dirs.Snap)) == 0 {
		return nil
	}
	a.logger.Debug("[agg] collate-build", "step", step, "collate_workers", a.workers.getCollateAndBuild(), "compress_workers", a.d[kv.AccountsDomain].CompressCfg.Workers, "took", time.Since(stepStartedAt))
	mxStepTook.ObserveDuration(stepStartedAt)
	a.observeMaintenance(ctx, MaintenanceEvent{Point: MaintenanceFilesBuilt})
	a.IntegrateDirtyFiles(static, txFrom, txTo)
	a.observeMaintenance(ctx, MaintenanceEvent{Point: MaintenanceFilesPublished})
	a.logger.Info("[snapshots] aggregated", "step", step, "took", time.Since(stepStartedAt), "workers", a.workers.getCollateAndBuild())

	return nil
}

func (a *Aggregator) BuildFiles(db kv.RoDB, toTxNum, collateToTxNum uint64) error {
	finished, _ := a.buildFilesInBackground(db, toTxNum, true, collateToTxNum)
	if !(a.buildingFiles.Load() || a.mergingFiles.Load()) {
		return nil
	}

	logEvery := time.NewTicker(20 * time.Second)
	defer logEvery.Stop()
Loop:
	for {
		select {
		case <-a.ctx.Done():
			return a.ctx.Err()
		case <-finished:
			break Loop
		case <-logEvery.C:
			if !(a.buildingFiles.Load() || a.mergingFiles.Load()) {
				break Loop
			}
			if a.HasBackgroundFilesBuild() {
				a.logger.Info("[snapshots] Files build", "progress", a.BackgroundProgress())
			}
		}
	}

	return nil
}

// [from, to)
func (a *Aggregator) BuildFiles2(ctx context.Context, db kv.RoDB, fromStep, toStep kv.Step, collateToTxNum uint64, doMerge bool) error {
	if ok := a.buildingFiles.CompareAndSwap(false, true); !ok {
		return nil
	}
	started := a.background.TryGo(func() {
		defer a.buildingFiles.Store(false)
		if toStep > fromStep {
			log.Info("[agg] build", "fromStep", fromStep, "toStep", toStep)
		}
		for step := fromStep; step < toStep; step++ { //`step` must be fully-written - means `step+1` records must be visible
			if err := a.buildFiles(ctx, db, step, collateToTxNum, nil); err != nil {
				if errors.Is(err, errStepNotReady) {
					break
				}
				if errors.Is(err, context.Canceled) || errors.Is(err, common.ErrStopped) {
					panic(err)
				}
				a.logger.Warn("[snapshots] buildFilesInBackground", "err", err)
				panic(err)
			}
			// Notification already fired inside buildFiles →
			// IntegrateDirtyFiles with the step's built file paths.
		}

		if doMerge && a.tryStartMerge() {
			if !a.background.TryGo(func() {
				if err := a.runMergeLoop(ctx); err != nil {
					panic(err)
				}
			}) {
				a.mergingFiles.Store(false)
			}
		}
	})
	if !started {
		a.buildingFiles.Store(false)
	}
	return nil
}

func (a *Aggregator) mergeLoopStep(ctx context.Context, toTxNum uint64) (somethingDone bool, err error) {
	a.logger.Debug("[agg] merge", "collate_workers", a.workers.getCollateAndBuild(), "merge_workers", a.workers.getMerge(), "compress_workers", a.d[kv.AccountsDomain].CompressCfg.Workers)

	aggTx := a.BeginFilesRo()
	defer aggTx.Close()

	r := aggTx.findMergeRange(toTxNum, a.StepSize(), a.StepsInFrozenFile())
	if !r.any() {
		a.cleanAfterMerge(nil)
		return false, nil
	}
	if name, owned := a.mergeOwnedByDownloader(r); owned {
		a.logger.Debug("[snapshots] deferring a merge the downloader owns", "published", name)
		return false, nil
	}

	mxRunningMerges.Inc()
	defer mxRunningMerges.Dec()

	outs, err := aggTx.filesInRange(r)
	if err != nil {
		return false, err
	}

	in, err := aggTx.mergeFiles(ctx, outs, r)
	if err != nil {
		in.Close()
		return true, err
	}
	a.observeMaintenance(ctx, MaintenanceEvent{Point: MaintenanceMergeFilesBuilt})
	a.IntegrateMergedDirtyFiles(in)
	a.observeMaintenance(ctx, MaintenanceEvent{Point: MaintenanceMergeFilesPublished})
	aggTx.Close()
	a.observeMaintenance(ctx, MaintenanceEvent{Point: MaintenanceMergeComplete})
	return true, nil
}

func (a *Aggregator) RemoveOverlapsAfterMerge() (err error) {
	a.cleanAfterMerge(nil)
	return nil
}

func (a *Aggregator) MergeLoop(ctx context.Context) error {
	if !a.background.TryAdd() {
		return nil
	}
	defer a.background.Done()
	if !a.tryStartMerge() {
		return nil
	}
	return a.runMergeLoop(ctx)
}

// tryStartMerge sets mergingFiles, false when a merge is running or merging is off.
func (a *Aggregator) tryStartMerge() bool {
	if dbg.NoMerge() || !a.mergingFiles.CompareAndSwap(false, true) {
		return false
	}
	// A build starts a merge from inside buildFilesInBackground, past its own
	// gate, so a caller that has already been admitted can still emit merged
	// files mid-tx. The unwind check belongs here, where every caller passes.
	if a.unwindInProgress.Load() {
		a.mergingFiles.Store(false)
		a.logger.Debug("[snapshots] merge: skipped (mode-B unwind in progress)")
		return false
	}
	return true
}

// runMergeLoop must be called after a successful tryStartMerge and clears mergingFiles on return.
func (a *Aggregator) runMergeLoop(ctx context.Context) (err error) {
	// Pin worker counts for the duration of the merge; mergeFiles reads
	// per-domain CompressorCfg.Workers that ExecV3's Preset* calls would race.
	a.LockWorkersEditing()
	defer a.UnlockWorkersEditing()

	// Merge is background operation. It must not crush application.
	// Convert panic to error.
	defer func() {
		if rec := recover(); rec != nil {
			err = fmt.Errorf("[snapshots] background files merge: %s, %s", rec, dbg.Stack())
		}
	}()

	defer a.mergingFiles.Store(false)

	mergeThrottleMs := dbg.MergeThrottleMs
	if mergeThrottleMs > 0 {
		a.logger.Info("[snapshots] MergeLoop throttle enabled", "delay_ms", mergeThrottleMs)
	}

	for {
		// Delayed-merge: files within MergeMinAgeSteps of the frontier
		// are excluded from merge candidates so peers have time to
		// download them before consolidation.
		maxEnd := a.EndTxNumMinimax()
		if minAgeSteps := uint64(dbg.MergeMinAgeSteps); minAgeSteps > 0 {
			clamp := minAgeSteps * a.StepSize()
			if maxEnd > clamp {
				maxEnd -= clamp
			} else {
				maxEnd = 0
			}
		}
		somethingMerged, err := a.mergeLoopStep(ctx, maxEnd)
		if err != nil {
			return err
		}
		if !somethingMerged {
			return nil
		}

		// Throttle between merge steps to reduce disk I/O pressure
		// and allow block execution to proceed.
		if mergeThrottleMs > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Duration(mergeThrottleMs) * time.Millisecond):
			}
		}
	}
}

func (a *Aggregator) IntegrateDirtyFiles(sf *AggV3StaticFiles, txNumFrom, txNumTo uint64) {
	defer a.onFilesChange(nil) // TODO: add relative file paths
	// Inventory is authoritative: every file created on disk MUST land
	// in the OnFilesChange notification so downstream consumers (V2
	// chain.toml publish, mode-B trim/regen, straddle detection)
	// register it synchronously. A nil fire silently orphaned state
	// files — live-caught 2026-07-02 iter 3 mode_b @30k hoodi.
	defer a.NotifyOnFilesChange(sf.FilePaths(a.dirs.Snap))

	a.dirtyFilesLock.Lock()
	defer a.dirtyFilesLock.Unlock()

	var retired retiredFiles //nolint:prealloc // Most builds replace no files.
	// When retire's per-domain output is a v4 tail (mid-step raw txN
	// in its name), the paired v4 #1 boundary file must NOT be
	// subsumed here — the background merger owns composition of the
	// v4 pair into a step-aligned file. Subsuming at retire time
	// unlinks v4 #1 before the merger runs, orphaning its
	// pre-target range. Check every file kind mode-C can produce:
	// .kv (domain values), .v (history), .ef (paired inverted index
	// and standalone inverted indices).
	anyV4Tail := staticFilesContainV4Tail(sf)

	for id, d := range a.d {
		retired = append(retired, d.integrateDirtyFiles(sf.d[id], txNumFrom, txNumTo)...)
	}
	for id, ii := range a.standaloneIIs() {
		retired = append(retired, ii.integrateDirtyFiles(sf.ivfs[id], txNumFrom, txNumTo)...)
	}

	a.recalcVisibleFiles(retired)
	if anyV4Tail {
		return
	}

	// A retire that just landed a step-aligned .kv covering [txNumFrom,
	// txNumTo) makes any mode-C v4 boundary file at the same step
	// redundant — collate merged the v4 content into the new file
	// (Domain.stepSourcesForCollate). Retire those subsumed v4 items
	// so reclaimRetired eventually unlinks them; keeping them would
	// leave dead disk + confuse subsequent unwinds.
	subsumed := a.subsumedV4ItemsForStepLocked(txNumFrom, txNumTo)
	a.recalcVisibleFiles(subsumed)
}

// staticFilesContainV4Tail reports whether any file in sf has a v4-form
// basename — i.e. retire produced at least one v4 tail. Checks .kv, .v
// and .ef across all domains and standalone inverted indices so a
// broken pair invariant (one family v4, another aligned) still
// suppresses subsumption on the v4 side.
func staticFilesContainV4Tail(sf *AggV3StaticFiles) bool {
	for _, d := range sf.d {
		if d.valuesDecomp != nil {
			if _, _, err := parseV4KVBaseName(filepath.Base(d.valuesDecomp.FilePath())); err == nil {
				return true
			}
		}
		if d.historyDecomp != nil {
			if _, _, err := parseV4VBaseName(filepath.Base(d.historyDecomp.FilePath())); err == nil {
				return true
			}
		}
		if d.efHistoryDecomp != nil {
			if _, _, err := parseV4EFBaseName(filepath.Base(d.efHistoryDecomp.FilePath())); err == nil {
				return true
			}
		}
	}
	for _, ivf := range sf.ivfs {
		if ivf.decomp == nil {
			continue
		}
		if _, _, err := parseV4EFBaseName(filepath.Base(ivf.decomp.FilePath())); err == nil {
			return true
		}
	}
	return false
}

// retireSubsumedV4Family retires every mode-C v4 item — state .kv,
// paired history .v, paired inverted-index .ef — for one domain across
// [rangeStart, rangeEnd). Returns the removed items so the caller can
// attach them to the outgoing visible generation. Data-driven over the
// domain's three dirtyFiles trees so a future entity that grows v4
// support only needs an entry added here rather than a new special
// case in every caller. Caller holds dirtyFilesLock.
func retireSubsumedV4Family(d *Domain, rangeStart, rangeEnd uint64) []*FilesItem {
	kvRetired := d.retireSubsumedV4ItemsInRange(rangeStart, rangeEnd)
	var histRetired, idxRetired []*FilesItem
	if d.History != nil {
		histRetired = d.History.retireSubsumedV4ItemsInRange(rangeStart, rangeEnd)
		if d.History.InvertedIndex != nil {
			idxRetired = d.History.InvertedIndex.retireSubsumedV4ItemsInRange(rangeStart, rangeEnd)
		}
	}
	if len(kvRetired) > 0 || len(histRetired) > 0 || len(idxRetired) > 0 {
		log.Warn("[dbg-subsumed-v4] retire",
			"filenameBase", d.FilenameBase,
			"rangeStart", rangeStart, "rangeEnd", rangeEnd,
			"kv", len(kvRetired), "hist", len(histRetired), "idx", len(idxRetired))
	}
	out := make([]*FilesItem, 0, len(kvRetired)+len(histRetired)+len(idxRetired))
	out = append(out, kvRetired...)
	out = append(out, histRetired...)
	out = append(out, idxRetired...)
	return out
}

// subsumedV4ItemsForStepLocked retires every mode-C v4 boundary file
// (across .kv, .v, .ef) whose range is wholly contained in the
// just-integrated step-aligned range [txNumFrom, txNumTo). Caller holds
// dirtyFilesLock.
func (a *Aggregator) subsumedV4ItemsForStepLocked(txNumFrom, txNumTo uint64) []*FilesItem {
	stepSize := a.stepSize.Load()
	if stepSize == 0 || txNumFrom%stepSize != 0 || txNumTo%stepSize != 0 || txNumTo <= txNumFrom {
		return nil
	}
	var out []*FilesItem
	for _, d := range a.d {
		if !d.Enabled {
			continue
		}
		out = append(out, retireSubsumedV4Family(d, txNumFrom, txNumTo)...)
	}
	return out
}

func (a *Aggregator) DomainTables(names ...kv.Domain) (tables []string) {
	for _, name := range names {
		tables = append(tables, a.d[name].Tables()...)
	}
	return tables
}

func (at *AggregatorRoTx) DomainFiles(domains ...kv.Domain) (files VisibleFiles) {
	for _, domain := range domains {
		files = append(files, at.d[domain].Files()...)
	}
	return files
}

func (at *AggregatorRoTx) CurrentDomainVersion(domain kv.Domain) version.Version {
	return at.d[domain].d.FileVersion.DataKV.Current
}

func (a *Aggregator) InvertedIdxTables(indices ...kv.InvertedIdx) (tables []string) {
	for _, idx := range indices {
		if ii := a.searchII(idx); ii != nil {
			tables = append(tables, ii.Tables()...)
		}
	}

	return
}

func (a *Aggregator) searchII(name kv.InvertedIdx) *InvertedIndex {
	for _, ii := range a.standaloneIIs() {
		if ii.Name == name {
			return ii
		}
	}
	return nil
}

type flusher interface {
	Flush(ctx context.Context, tx kv.RwTx) error
}

// StepsInFiles returns the last fully-covered step index across the
// given entity set — i.e. the highest step S where the file layer
// holds data for every txnum in [S*ss, (S+1)*ss). For step-aligned
// endTxN this is `endTxN/ss - 1`; for mid-step endTxN (mode-C's v4
// file), it's the step BELOW the one containing endTxN, since the
// containing step is only partially covered.
//
// Callers migrating to txN-granular reasoning should prefer
// MaxTxnumInFiles. Step-based derivations are transitional.
func (at *AggregatorRoTx) StepsInFiles(entitySet ...kv.Domain) kv.Step {
	return lastFullyCoveredStep(at.MaxTxnumInFiles(entitySet...), at.StepSize())
}

// MaxTxnumInFiles returns the minimum endTxN across the given entity
// set — the highest txN below which every listed domain has data in
// files. Preferred over StepsInFiles for new callers that don't need
// step-index quantisation (mode-C v4 files have non-step-aligned
// endTxN; step-quantised views under-count or misbehave).
func (at *AggregatorRoTx) MaxTxnumInFiles(entitySet ...kv.Domain) uint64 {
	return at.TxNumsInFiles(entitySet...)
}

// DomainKVFilePathV4 returns the v4.0 raw-txnum-named .kv path for the
// given domain. Used by mode-C unwind's boundary-step truncate emit,
// where the file's endTxN is typically mid-step (lastTxN+1) and the
// legacy step-indexed naming would lie about the file's actual data
// horizon.
func (a *Aggregator) DomainKVFilePathV4(domain kv.Domain, fromTxN, toTxN uint64) string {
	return a.d[domain].kvNewFilePathV4(fromTxN, toTxN)
}

// DomainKVFilePath returns the step-aligned .kv path for the given
// domain — matching the naming retire and merge produce. Used by
// mode-C mid-step unwind's aligned-emit path (paired with
// DomainKVFilePathV4 for the stub covering the head-step remainder).
func (a *Aggregator) DomainKVFilePath(domain kv.Domain, fromStep, toStep kv.Step) string {
	return a.d[domain].kvNewFilePath(fromStep, toStep)
}

// HistoryFilePathV4 returns the v4.0 raw-txnum-named .v path for the given
// domain's history file — paired with DomainKVFilePathV4 for the mode-C
// boundary emission. Panics for domains without history (commitment).
func (a *Aggregator) HistoryFilePathV4(domain kv.Domain, fromTxN, toTxN uint64) string {
	return a.d[domain].History.vNewFilePathV4(fromTxN, toTxN)
}

// EFFilePathV4 returns the v4.0 raw-txnum-named .ef path for the given
// domain's inverted index — paired with HistoryFilePathV4. Panics for
// domains without history (commitment).
func (a *Aggregator) EFFilePathV4(domain kv.Domain, fromTxN, toTxN uint64) string {
	return a.d[domain].History.InvertedIndex.efNewFilePathV4(fromTxN, toTxN)
}

// v4VBaseNameRegex parses a v4-shaped .v basename like
// `v4.0-accounts.121093750-121175226.v`. Symmetric to v4KVFileNameRegex.
var v4VBaseNameRegex = regexp.MustCompile(`^v([4-9]|[1-9][0-9]+)\.(\d+)-([[:lower:]]+)\.(\d+)-(\d+)\.v$`)

// v4EFBaseNameRegex parses a v4-shaped .ef basename like
// `v4.0-accounts.121093750-121175226.ef`.
var v4EFBaseNameRegex = regexp.MustCompile(`^v([4-9]|[1-9][0-9]+)\.(\d+)-([[:lower:]]+)\.(\d+)-(\d+)\.ef$`)

func parseV4VBaseName(base string) (fromTxN, toTxN uint64, err error) {
	m := v4VBaseNameRegex.FindStringSubmatch(base)
	if m == nil {
		return 0, 0, fmt.Errorf("not a v4 .v basename: %q", base)
	}
	fromTxN, err = strconv.ParseUint(m[4], 10, 64)
	if err != nil {
		return 0, 0, fmt.Errorf("parse fromTxN from %q: %w", base, err)
	}
	toTxN, err = strconv.ParseUint(m[5], 10, 64)
	if err != nil {
		return 0, 0, fmt.Errorf("parse toTxN from %q: %w", base, err)
	}
	return fromTxN, toTxN, nil
}

func parseV4EFBaseName(base string) (fromTxN, toTxN uint64, err error) {
	m := v4EFBaseNameRegex.FindStringSubmatch(base)
	if m == nil {
		return 0, 0, fmt.Errorf("not a v4 .ef basename: %q", base)
	}
	fromTxN, err = strconv.ParseUint(m[4], 10, 64)
	if err != nil {
		return 0, 0, fmt.Errorf("parse fromTxN from %q: %w", base, err)
	}
	toTxN, err = strconv.ParseUint(m[5], 10, 64)
	if err != nil {
		return 0, 0, fmt.Errorf("parse toTxN from %q: %w", base, err)
	}
	return fromTxN, toTxN, nil
}

// ParseV4EFBaseName extracts (fromTxN, toTxN) from a v4 .ef basename.
// Exported wrapper over the internal parser so out-of-package callers
// (mode-C emit assertions) can verify a destination path's encoded
// range matches the baseTxN they intend to write with.
func ParseV4EFBaseName(base string) (fromTxN, toTxN uint64, err error) {
	return parseV4EFBaseName(base)
}

// ParseV4VBaseName is the .v counterpart of ParseV4EFBaseName.
func ParseV4VBaseName(base string) (fromTxN, toTxN uint64, err error) {
	return parseV4VBaseName(base)
}

// BuildHistoryAccessors builds the .vi sidecar for a v4 .v file. Reads both
// the .v (vDataPath) and the paired .ef (efDataPath) — buildVI enumerates
// every (key, txN) pair via the .ef and records the corresponding .v offset
// per record. finalVPath is the eventual name whose parsed range determines
// the accessor path (so the sidecar lands where FinalizeUnwind's rename
// expects it).
func (a *Aggregator) BuildHistoryAccessors(ctx context.Context, domain kv.Domain, vDataPath, efDataPath, finalVPath string) error {
	if int(domain) >= len(a.d) || a.d[domain] == nil {
		return fmt.Errorf("BuildHistoryAccessors: unknown domain %s", domain)
	}
	h := a.d[domain].History
	if h == nil {
		return fmt.Errorf("BuildHistoryAccessors: domain %s has no history", domain)
	}

	fromTxN, toTxN, err := parseV4VBaseName(filepath.Base(finalVPath))
	if err != nil {
		return fmt.Errorf("BuildHistoryAccessors(%s): %w", domain, err)
	}
	viPath := h.vAccessorNewFilePathV4(fromTxN, toTxN)

	histDec, err := seg.NewDecompressor(vDataPath)
	if err != nil {
		return fmt.Errorf("BuildHistoryAccessors(%s): open v %s: %w", domain, vDataPath, err)
	}
	defer histDec.Close()

	efDec, err := seg.NewDecompressor(efDataPath)
	if err != nil {
		return fmt.Errorf("BuildHistoryAccessors(%s): open ef %s: %w", domain, efDataPath, err)
	}
	defer efDec.Close()

	ps := background.NewProgressSet()
	// efBaseTxNum for the paired v4 .ef equals its fromTxN (the file's
	// startTxNum in the multiencseq encoding).
	return h.buildVI(ctx, viPath, histDec, efDec, fromTxN, ps)
}

// BuildIndexAccessors builds the .efi sidecar for a v4 .ef file. dataPath is
// the physical .ef (typically with .regen suffix); finalPath is the eventual
// name whose parsed range determines the .efi path.
func (a *Aggregator) BuildIndexAccessors(ctx context.Context, domain kv.Domain, dataPath, finalPath string) error {
	if int(domain) >= len(a.d) || a.d[domain] == nil {
		return fmt.Errorf("BuildIndexAccessors: unknown domain %s", domain)
	}
	ii := a.d[domain].History.InvertedIndex
	if ii == nil {
		return fmt.Errorf("BuildIndexAccessors: domain %s has no inverted index", domain)
	}

	fromTxN, toTxN, err := parseV4EFBaseName(filepath.Base(finalPath))
	if err != nil {
		return fmt.Errorf("BuildIndexAccessors(%s): %w", domain, err)
	}
	efiPath := ii.efAccessorNewFilePathV4(fromTxN, toTxN)

	dec, err := seg.NewDecompressor(dataPath)
	if err != nil {
		return fmt.Errorf("BuildIndexAccessors(%s): open ef %s: %w", domain, dataPath, err)
	}
	defer dec.Close()

	ps := background.NewProgressSet()
	return ii.buildMapAccessorAt(ctx, efiPath, dec, ps)
}

func (at *AggregatorRoTx) TxNumsInFiles(entitySet ...kv.Domain) (minTxNum uint64) {
	if len(entitySet) == 0 {
		panic("assert: missed arguments")
	}
	minTxNum = math.MaxUint64
	for _, domain := range entitySet {
		domainEnd := at.d[domain].files.EndTxNum()
		if domainEnd < minTxNum {
			minTxNum = domainEnd
		}
	}
	return minTxNum
}

func (at *AggregatorRoTx) CanPrune(tx kv.Tx, untilTx uint64) bool {
	if dbg.NoPrune() {
		return false
	}
	for _, d := range at.d {
		if d.CanPruneUntil(tx, untilTx) {
			return true
		}
	}
	for _, ii := range at.standaloneIIs() {
		if ii.CanPrune(tx, untilTx) {
			return true
		}
	}
	return false
}

// PruneSmallBatches is not cancellable, it's over when it's over or failed.
// It fills whole timeout with pruning by small batches (of 100 keys) and making some progress
func (at *AggregatorRoTx) PruneSmallBatches(ctx context.Context, timeout time.Duration, tx kv.RwTx) (haveMore bool, err error) {
	if dbg.NoPrune() {
		return false, nil
	}
	// On tip-of-chain timeout is about `3sec`
	//  On tip of chain:     must be real-time - prune by small batches and prioritize exact-`timeout`
	//  Not on tip of chain: must be aggressive (prune as much as possible) by bigger batches

	furiousPrune := timeout > 5*time.Hour
	aggressivePrune := !furiousPrune && timeout >= 1*time.Minute

	var pruneLimit uint64 = 100
	if furiousPrune {
		pruneLimit = 1_000_000
	}

	started := time.Now()
	localTimeout := time.NewTicker(timeout)
	defer localTimeout.Stop()
	logPeriod := 30 * time.Second
	logEvery := time.NewTicker(logPeriod)
	defer logEvery.Stop()
	aggLogEvery := time.NewTicker(600 * time.Second) // to hide specific domain/idx logging
	defer aggLogEvery.Stop()

	fullStat := newAggregatorPruneStat()
	ctxWithTO, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	for {
		iterationStarted := time.Now()
		stat, err := at.prune(ctxWithTO, tx, pruneLimit /*pruneLimit*/, furiousPrune || aggressivePrune, aggLogEvery)
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				at.a.logger.Debug("[snapshots] PruneSmallBatches timeout", "err", err)
				fullStat.Accumulate(stat)
				return true, nil
			}
			at.a.logger.Warn("[snapshots] PruneSmallBatches failed", "err", err, "isDeadline", errors.Is(err, context.DeadlineExceeded))
			return false, err
		}
		if stat == nil || stat.PrunedNothing() {
			if !fullStat.PrunedNothing() {
				at.a.logger.Debug("[snapshots] PruneSmallBatches finished", "took", time.Since(started).String(), "stat", fullStat.String())
			}
			return false, nil
		}
		fullStat.Accumulate(stat)

		if aggressivePrune {
			took := time.Since(iterationStarted)
			if took < 2*time.Second {
				pruneLimit *= 10
			}
			if took > logPeriod {
				pruneLimit /= 10
			}
		}

		select {
		case <-localTimeout.C: // must be first to improve responsivness
			at.a.logger.Debug("[snapshots] PruneSmallBatches local timeout", "timeout", timeout.String())
			return true, nil
		case <-ctx.Done():
			at.a.logger.Debug("[snapshots] PruneSmallBatches bad timeout", "err", err)
			return false, ctx.Err()
		case <-logEvery.C:
			if furiousPrune {
				at.a.logger.Info(
					"[prune] state",
					//"until commit", time.Until(started.Add(timeout)).String(),
					//"pruneLimit", pruneLimit,
					//"aggregatedStep", at.StepsInFiles(kv.AccountsDomain),
					"stepsRangeInDB", at.stepsRangeInDBAsStr(tx),
					//"pruned", fullStat.String(),
				)
			} else {
				at.a.logger.Info(
					"[prune] state",
					"untilCommit", time.Until(started.Add(timeout)).String(),
					//"pruneLimit", pruneLimit,
					//"aggregatedStep", at.StepsInFiles(kv.AccountsDomain),
					"stepsRangeInDB", at.stepsRangeInDBAsStr(tx),
					//"pruned", fullStat.String(),
				)
			}
		default:
		}
	}
}

func (at *AggregatorRoTx) stepsRangeInDBAsStr(tx kv.Tx) string {
	steps := make([]string, 0, len(at.d)+at.iisCount)
	for _, dt := range at.d {
		a1, a2 := dt.stepsRangeInDB(tx)
		steps = append(steps, fmt.Sprintf("%s:%.1f", dt.d.FilenameBase, a2-a1))
	}
	for _, iit := range at.standaloneIIs() {
		a1, a2 := iit.stepsRangeInDB(tx)
		valPruneFinished := "prune finished"
		if v, err := GetPruneValProgress(tx, []byte(iit.ii.ValuesTable)); err == nil && (v.ValueProgress != prune.Done || v.KeyProgress != prune.Done) {
			valPruneFinished = "prune in progress"
		}
		steps = append(steps, fmt.Sprintf("%s:%.1f %s", iit.ii.FilenameBase, a2-a1, valPruneFinished))
	}
	return strings.Join(steps, ", ")
}

type AggregatorPruneStat struct {
	Domains map[string]*DomainPruneStat
	Indices map[string]*InvertedIndexPruneStat
}

func (as *AggregatorPruneStat) PrunedNothing() bool {
	for _, d := range as.Domains {
		if d != nil && !d.PrunedNothing() {
			return false
		}
	}
	for _, i := range as.Indices {
		if i != nil && !i.PrunedNothing() {
			return false
		}
	}
	return true
}

func newAggregatorPruneStat() *AggregatorPruneStat {
	return &AggregatorPruneStat{Domains: make(map[string]*DomainPruneStat), Indices: make(map[string]*InvertedIndexPruneStat)}
}

func (as *AggregatorPruneStat) String() string {
	if as == nil {
		return ""
	}
	names := make([]string, 0, len(as.Domains))
	for k := range as.Domains {
		names = append(names, k)
	}

	slices.Sort(names)

	var sb strings.Builder
	for _, d := range names {
		v, ok := as.Domains[d]
		if ok && v != nil && !v.PrunedNothing() {
			sb.WriteString(fmt.Sprintf("%s| %s %s; ", d, v.String(), v.Progress.String()))
		}
	}
	names = names[:0]
	for k := range as.Indices {
		names = append(names, k)
	}
	slices.Sort(names)

	for _, d := range names {
		v, ok := as.Indices[d]
		if ok && v != nil && !v.PrunedNothing() {
			sb.WriteString(fmt.Sprintf("%s| %s; ", d, v.String()))
		}
	}
	return strings.TrimSuffix(sb.String(), "; ")
}

func (as *AggregatorPruneStat) Accumulate(other *AggregatorPruneStat) {
	for k, v := range other.Domains {
		ds, ok := as.Domains[k]
		if !ok || ds == nil {
			ds = v
		} else {
			ds.Accumulate(v)
		}
		as.Domains[k] = ds
	}
	for k, v := range other.Indices {
		id, ok := as.Indices[k]
		if !ok || id == nil {
			id = v
		} else {
			id.Accumulate(v)
		}
		as.Indices[k] = id
	}
}

func (at *AggregatorRoTx) prune(ctx context.Context, tx kv.RwTx, limit uint64, aggressiveMode bool, logEvery *time.Ticker) (*AggregatorPruneStat, error) {
	if !aggressiveMode {
		defer mxPruneTookAgg.ObserveDuration(time.Now())
	}

	if limit == 0 {
		limit = uint64(math.MaxUint64)
	}

	var txFrom uint64 // txFrom is always 0 to avoid dangling keys in indices/hist
	txTo := at.a.EndTxNumMinimax()

	if txFrom == txTo || !at.CanPrune(tx, txTo) {
		return nil, nil
	}

	if logEvery == nil {
		logEvery = time.NewTicker(30 * time.Second)
		defer logEvery.Stop()
	}
	aggStat := newAggregatorPruneStat()
	for id, d := range at.d {
		//if _, ok := invalidateOnce[fmt.Sprintf("domain%s", d.d.ValuesTable)]; !ok {
		//	if true { //d.d.Name != kv.CommitmentDomain {
		//		err := InvalidatePruneProgress(tx, d.d.ValuesTable)
		//		if err != nil {
		//			d.d.logger.Error("invalidate prune progress", "err", err)
		//			return nil, err
		//		}
		//		invalidateOnce[fmt.Sprintf("domain%s", d.d.ValuesTable)] = 1
		//		err = InvalidatePruneProgress(tx, d.ht.h.ValuesTable)
		//		if err != nil {
		//			d.d.logger.Error("invalidate prune progress", "err", err)
		//			return nil, err
		//		}
		//		invalidateOnce[fmt.Sprintf("history%s", d.ht.h.ValuesTable)] = 1
		//		d.d.logger.Info("invalidated d&h prune progress", "name", d.name)
		//	}
		//}
		var err error
		select {
		case <-ctx.Done():
			return aggStat, ctx.Err()
		default:
		}
		// EndTxNumMinimax is a domain frontier (stateMinimaxTxNum ranges over
		// kv.StateDomains), so it can sit above an entity that has fewer files
		// — a preverified bootstrap under minimal prune lands the domains and
		// skips the standalone indices entirely. Recording an entity as pruned
		// past its own files is what CheckFilesDBGap calls a corrupt datadir.
		dTxTo := min(txTo, d.files.EndTxNum())
		if dTxTo <= txFrom {
			continue
		}
		dStep := kv.Step((dTxTo - 1) / at.StepSize())
		aggStat.Domains[at.d[id].d.FilenameBase], err = d.Prune(ctx, tx, dStep, txFrom, dTxTo, limit, logEvery)
		if err != nil {
			return aggStat, err
		}
	}

	stats := make([]*InvertedIndexPruneStat, at.iisCount)
	for iikey := range stats {
		select {
		case <-ctx.Done():
			return aggStat, ctx.Err()
		default:
		}
		//if _, ok := invalidateOnce[fmt.Sprintf("ii%s", at.iis[iikey].ii.ValuesTable)]; !ok {
		//	err := InvalidatePruneProgress(tx, at.iis[iikey].ii.ValuesTable)
		//	if err != nil {
		//		at.iis[iikey].ii.logger.Error("invalidate prune progress", "err", err)
		//		return nil, err
		//	}
		//	invalidateOnce[fmt.Sprintf("ii%s", at.iis[iikey].ii.ValuesTable)] = 1
		//	at.iis[iikey].ii.logger.Info("invalidated ii prune progress", "name", at.iis[iikey].ii.Name)
		//}
		iiTxTo := min(txTo, at.iis[iikey].files.EndTxNum())
		if iiTxTo <= txFrom {
			continue
		}
		stat, err := at.iis[iikey].TableScanningPrune(ctx, tx, txFrom, iiTxTo, limit, logEvery, false, nil,
			nil, nil, prune.DefaultStorageMode)
		if err != nil {
			return nil, err
		}
		stats[iikey] = stat
	}
	for iikey := range stats {
		aggStat.Indices[at.iis[iikey].ii.FilenameBase] = stats[iikey]
	}

	return aggStat, nil
}

func (at *AggregatorRoTx) EndTxNumNoCommitment() uint64 {
	return min(
		at.d[kv.AccountsDomain].files.EndTxNum(),
		at.d[kv.CodeDomain].files.EndTxNum(),
		at.d[kv.StorageDomain].files.EndTxNum(),
	)
}

func (at *AggregatorRoTx) Agg() *Aggregator { return at.a }

func (at *AggregatorRoTx) MinStepInDb(tx kv.Tx, domain kv.Domain) (lstInDb uint64) {
	return at.d[domain].d.minStepInDB(tx)
}

func (a *Aggregator) EndTxNumMinimax() uint64 { return a.visible.Load().minimaxTxNum }

// stepsInDB returns the number of steps of data currently in MDBX
// (not yet collated to snapshot files).
func (a *Aggregator) StepsInDB(ctx context.Context, db kv.RoDB) (float64, error) {
	var steps float64
	if err := db.View(ctx, func(tx kv.Tx) error {
		fst, _ := kv.FirstKey(tx, kv.TblAccountHistoryKeys)
		lst, _ := kv.LastKey(tx, kv.TblAccountHistoryKeys)
		if len(fst) > 0 && len(lst) > 0 {
			fstTxNum := binary.BigEndian.Uint64(fst)
			lstTxNum := binary.BigEndian.Uint64(lst)
			steps = float64(lstTxNum-fstTxNum) / float64(a.StepSize())
		}
		return nil
	}); err != nil {
		return 0, err
	}
	return steps, nil
}

// MaxPrunableStepsBacklog returns the largest prunable-step count across the
// state domains (accounts, storage, code, commitment). Used by FCU to size
// the prune-cycle budget — a larger backlog gets more time. Reads the same
// gauges set during canScanPruneDomainTables, so values reflect the most
// recent visibility recompute. Returns 0 if no scan has run yet.
func (a *Aggregator) MaxPrunableStepsBacklog() uint64 {
	return max(
		mxPrunableDAcc.GetValueUint64(),
		mxPrunableDSto.GetValueUint64(),
		mxPrunableDCode.GetValueUint64(),
		mxPrunableDComm.GetValueUint64(),
	)
}

// CollateAndPrune commits a prune pass before starting bounded file building.
func (a *Aggregator) CollateAndPrune(ctx context.Context, db kv.TemporalRwDB, pruneFn func(tx kv.TemporalRwTx) (uint64, error)) (bool, <-chan struct{}, error) {
	var collateToTxNum uint64
	err := db.UpdateTemporal(ctx, func(tx kv.TemporalRwTx) error {
		var err error
		collateToTxNum, err = pruneFn(tx)
		if err == nil {
			a.observeMaintenance(ctx, MaintenanceEvent{Point: MaintenancePruneReady, PruneTx: tx})
		}
		return err
	})
	if err != nil {
		return false, nil, err
	}
	a.observeMaintenance(ctx, MaintenanceEvent{Point: MaintenancePruneCommitted})
	finished, started := a.buildFilesInBackground(db, a.EndTxNumMinimax()+a.StepSize(), true, collateToTxNum)
	return started, finished, nil
}

func (a *Aggregator) FilesAmount() (res []int) {
	a.dirtyFilesLock.Lock()
	defer a.dirtyFilesLock.Unlock()
	for _, d := range a.d {
		res = append(res, d.dirtyFiles.Len())
	}
	for _, ii := range a.standaloneIIs() {
		res = append(res, ii.dirtyFiles.Len())
	}
	return res
}

func firstTxNumOfStep(step kv.Step, stepSize uint64) uint64 {
	return uint64(step) * stepSize
}

// lastFullyCoveredStep returns the highest step index whose entire txnum
// range [S*ss, (S+1)*ss) is covered by data with endTxN as its upper
// bound (exclusive). For step-aligned endTxN=k*ss, that's k-1; for
// mid-step endTxN (mode-C's v4 file case), the containing step is only
// partially covered so the answer is the step before it. Returns 0 when
// no step is fully covered.
//
// Transitional helper: the whole "steps in files" derivation is being
// migrated to txN-granular reasoning (see MaxTxnumInFiles). Callers
// currently doing `endTxN/ss` or `(endTxN-1)/ss` should route through
// this helper (or its "first-not-fully-covered" sibling) until the
// migration completes.
func lastFullyCoveredStep(endTxN, stepSize uint64) kv.Step {
	if endTxN < stepSize {
		return 0
	}
	return kv.Step(endTxN/stepSize) - 1
}

// firstTxNumOfStep returns txStepBeginning of given step.
// Step 0 is a range [0, stepSize).
// To prune step needed to fully Prune range [txStepBeginning, txNextStepBeginning)
func (a *Aggregator) FirstTxNumOfStep(step kv.Step) uint64 { // could have some smaller steps to prune// could have some smaller steps to prune
	return firstTxNumOfStep(step, a.StepSize())
}

// dirtyFilesEndTxNumMinimax is the ceiling shared by all visible files: no entity is visible
// past a range another one misses. It bounds the files a view considers and claims no coverage
// there; each list's coverage is derived under it. Left out: entities with no files at all,
// which claim no span and would otherwise clamp every other list to zero (a fresh node, or
// optional indexes never downloaded, would see nothing), and unaligned ones.
func (a *Aggregator) dirtyFilesEndTxNumMinimax() uint64 {
	_min := func(ceiling, end uint64) uint64 {
		if end == 0 {
			return ceiling
		}
		return min(ceiling, end)
	}

	ceiling := uint64(math.MaxUint64)
	for id, d := range a.d {
		if !a.clampsAlignedEnd(id, d) {
			continue
		}
		ceiling = _min(ceiling, d.dirtyFilesEndTxNumMinimax())
	}
	for id, ii := range a.standaloneIIs() {
		if ii == nil || !ii.Enabled || a.unalignedIdx[id] {
			continue
		}
		ceiling = _min(ceiling, ii.dirtyFilesEndTxNumMinimax())
	}
	if ceiling == math.MaxUint64 {
		return 0
	}
	return ceiling
}

// AssertFilesGap reports a gap in the files on disk: the visible files of this tx stop before the files end.
func (at *AggregatorRoTx) AssertFilesGap() error {
	if v := at.visible; v.visibleEnd < v.filesEnd {
		return fmt.Errorf("a gap in files: visible files end at txNum %d, files reach %d", v.visibleEnd, v.filesEnd)
	}
	return nil
}

// aggregatorVisible holds the immutable lists of indexed snapshot files for one generation.
// Readers pin the generation they open. Its retired files can be reclaimed once
// this generation and all earlier generations have no readers.
//
// See docs/plans/20260525-lockfree-file-reclamation-spec.md for the reclamation design.
type aggregatorVisible struct {
	generation   uint64
	d            [kv.DomainLen]*domainVisible
	dh           [kv.DomainLen]visibleFiles      // per-domain History visible files
	dhii         [kv.DomainLen]*iiVisible        // per-domain History.InvertedIndex visible
	iis          [kv.StandaloneIdxLen]*iiVisible // top-level inverted indexes (aligned with a.iis)
	minimaxTxNum uint64                          // min of domain file EndTxNum across kv.StateDomains
	visibleEnd   uint64                          // every list is cut here; below filesEnd means a gap
	filesEnd     uint64                          // dirtyFilesEndTxNumMinimax when this generation was built
	stoppedBy    string                          // the list that stopped the cap the view started from

	refcnt  concurrent.ShardedCounter // live readers
	retired retiredFiles              // mappings detached when the next generation was published
	next    *aggregatorVisible        // oldest→newest linked-list link (set under dirtyFilesLock)
}

// recalcVisibleFiles must be called with dirtyFilesLock held (writers are
// serialized by it; readers take no lock and instead load a.visible). It builds
// a fresh immutable aggregatorVisible bundle via the per-entity calcVisibleFiles
// helpers, then publishes the completed snapshot with a.visible.Store(next).
// Per-entity visibility is not mutated; readers atomically observe one
// cross-entity-consistent generation.
func (a *Aggregator) recalcVisibleFiles(retired retiredFiles) {
	// buildVisible builds every list up to toTxNum and returns the lowest end among the enabled, aligned lists that have files.
	buildVisible := func(toTxNum uint64) (next *aggregatorVisible, lowestEnd uint64, lowestBy string) {
		next, lowestEnd = &aggregatorVisible{}, toTxNum
		// lowerTo records which entity stopped the view: the end alone does not
		// say which list cut it, and a collapse to 0 has several causes here.
		lowerTo := func(end uint64, label string) {
			if end < lowestEnd {
				lowestEnd, lowestBy = end, label
			}
		}
		// scanOnDisk folds over the files a view could still draw on, skipping the ones
		// already scheduled for deletion.
		scanOnDisk := func(dirty *DirtyFiles, of func(*FilesItem) uint64) uint64 {
			lowest := uint64(math.MaxUint64)
			dirty.Scan(func(f *FilesItem) bool {
				if !f.canDelete.Load() {
					lowest = min(lowest, of(f))
				}
				return true
			})
			return lowest
		}
		// lower checks where a values list stops. Values files are never retired, so an empty
		// list means the cut hid a file the view needs, and that has to reach every list.
		lower := func(dirty *DirtyFiles, visible visibleFiles, label string) {
			if dirty.Len() > 0 {
				lowerTo(contiguousEnd(visible), label+":values")
			}
		}
		// lowerRetired is lower for history and index lists, which may start past 0 because Retire
		// removes their oldest files, and whose newest file may span the cap. The cap admits a file
		// only if the whole file sits at or below it, so a list with none of those is empty because
		// of where the cap fell, not because of a gap below it. Forward execution after a deep
		// unwind builds index files that span the state's frontier, which is exactly that case.
		// admits reports whether a file's dependents are still there; one whose dependent was
		// retired can never be visible, so the cap admitting it says nothing about readability.
		// frontier is where the node's retention policy reads from: below it a file is a remnant
		// the retire pass collects, so neither its presence nor a gap between two of them says
		// anything about what this list can answer.
		lowerRetired := func(dirty *DirtyFiles, visible visibleFiles, frontier uint64, admits func(startTxNum, endTxNum uint64) bool, label string) {
			admitted := func(f *FilesItem) bool {
				if f.endTxNum <= frontier {
					return false
				}
				return admits == nil || admits(f.startTxNum, f.endTxNum)
			}
			capAdmits := func(f *FilesItem) uint64 {
				if !admitted(f) {
					return math.MaxUint64
				}
				return f.endTxNum
			}
			if scanOnDisk(dirty, capAdmits) > toTxNum {
				// Nothing the cap admits: the list is behind the cap, not holed below it.
				return
			}
			read := admittedAbove(visible, frontier)
			if len(read) == 0 {
				// The cap admits a file this list still cannot show, so it is unreadable —
				// over the span that file covers, and no further. A file still being
				// written, fetched or indexed is in exactly this state, so stopping at 0
				// would make every read answer from an empty node until its build lands.
				lowerTo(scanOnDisk(dirty, func(f *FilesItem) uint64 {
					if !admitted(f) {
						return math.MaxUint64
					}
					return f.startTxNum
				}), label+":unreadable")
				return
			}
			// Otherwise only a hole cuts. These lists end early whenever their next file spans
			// the cap, which a mid-step unwind target guarantees, and cutting state to that
			// makes execution read values from before the target.
			if end, holed := coverageEndFrom(visible, frontier); holed {
				lowerTo(end, label+":holed")
			}
		}
		// values files are never retired, so an optional values list (receipt, rcache) must not start
		// past its first file on disk; it can start past 0 when it is enabled on a synced node
		lowerToFirstFile := func(dirty *DirtyFiles, visible visibleFiles, label string) {
			firstStart := scanOnDisk(dirty, func(f *FilesItem) uint64 { return f.startTxNum })
			if len(visible) > 0 && visible[0].startTxNum > firstStart {
				lowerTo(firstStart, label+":values-start")
			}
		}
		for id, d := range a.d {
			if d == nil {
				continue
			}
			next.d[id], next.dh[id], next.dhii[id] = d.calcVisibleFiles(toTxNum)
			if !a.clampsAlignedEnd(id, d) {
				continue
			}
			label := kv.Domain(id).String()
			lower(d.dirtyFiles, next.d[id].files, label)
			if slices.Contains(kv.StateDomains, kv.Domain(id)) {
				// state values always start at 0, and a state domain with history has values files:
				// a missing first or only values file is not on disk for lowerToFirstFile to see
				if files := next.d[id].files; (len(files) > 0 && files[0].startTxNum > 0) || (d.dirtyFiles.Len() == 0 && d.History.dirtyFiles.Len() > 0) {
					lowerTo(0, label+":values-gap")
				}
			} else {
				lowerToFirstFile(d.dirtyFiles, next.d[id].files, label)
			}
			if !d.HistCfg.SnapshotsDisabled && !d.HistCfg.HistoryDisabled {
				frontier := d.History.readFrontier.Load()
				lowerRetired(d.History.dirtyFiles, next.dh[id], frontier, nil, label+":history")
				// An index file whose history is gone is retired territory only while some history
				// is left; an index nothing backs at all cannot be read, so the cap admitting it
				// does say the list is unreadable.
				idxAdmits := d.InvertedIndex.dependentsPresent()
				if d.History.dirtyFiles.Len() == 0 {
					idxAdmits = nil
				}
				lowerRetired(d.InvertedIndex.dirtyFiles, next.dhii[id].files, frontier, idxAdmits, label+":idx")
			}
		}
		for id, ii := range a.standaloneIIs() {
			if ii == nil {
				continue
			}
			next.iis[id] = ii.calcVisibleFiles(toTxNum)
			if ii.Enabled && !a.unalignedIdx[id] {
				lowerRetired(ii.dirtyFiles, next.iis[id].files, ii.readFrontier.Load(), ii.dependentsPresent(), ii.FilenameBase)
			}
		}
		return next, lowestEnd, lowestBy
	}

	dirtyEnd := a.dirtyFilesEndTxNumMinimax()
	toTxNum := dirtyEnd
	next, end, lowestBy := buildVisible(toTxNum)
	// The cause is the list that stopped the cap the view started from. Every
	// later pass runs under a cap that list already cut, so a list lowering
	// there is a consequence of it and naming one sends the reader to whole
	// files.
	stoppedBy := lowestBy
	// A list that stops early stops every list there; cutting there can drop a merged file that crosses it, so repeat.
	for end < toTxNum {
		toTxNum = end
		next, end, lowestBy = buildVisible(toTxNum)
		if stoppedBy == "" {
			stoppedBy = lowestBy
		}
	}
	if toTxNum < dirtyEnd {
		a.logger.Warn("[agg] a gap in files: every list stops at the first one that stops", "visibleEnd", toTxNum, "filesEnd", dirtyEnd, "stoppedBy", stoppedBy)
	}
	next.minimaxTxNum = next.stateMinimaxTxNum()
	next.visibleEnd, next.filesEnd, next.stoppedBy = toTxNum, dirtyEnd, stoppedBy

	if a.visibilityLoweringForbidden.Load() && a.visibilityLoweringPermits.Load() == 0 {
		prev := a.visible.Load()
		lowered, lowestNew := "", uint64(math.MaxUint64)
		note := func(what string, prevEnd, nextEnd uint64) {
			if nextEnd >= prevEnd {
				return
			}
			if nextEnd < lowestNew {
				lowered, lowestNew = fmt.Sprintf("%s %d -> %d", what, prevEnd, nextEnd), nextEnd
			}
		}
		for _, d := range []kv.Domain{kv.AccountsDomain, kv.StorageDomain, kv.CodeDomain} {
			if prev.d[d] == nil || next.d[d] == nil {
				continue
			}
			note(d.String()+" visible end",
				visibleFiles(prev.d[d].files).EndTxNum(), visibleFiles(next.d[d].files).EndTxNum())
			if prev.dhii[d] == nil || next.dhii[d] == nil {
				continue
			}
			note(d.String()+" history-II visible end",
				prev.dhii[d].files.EndTxNum(), next.dhii[d].files.EndTxNum())
		}
		if lowered != "" {
			handle := a.visibilityLoweringHandler.Load()
			if handle == nil {
				panic(fmt.Sprintf("assert: %s while a fill-enabled StateCache is wired and nothing can be told — fill admission relies on view frontiers never decreasing", lowered))
			}
			a.logger.Debug("[agg] visible end lowered, invalidating what reads above it", "lowered", lowered, "stoppedBy", stoppedBy)
			(*handle)(lowestNew)
		}
	}

	old := a.visible.Load()
	next.generation = old.generation + 1
	old.retired = retired
	old.next = next
	a.visible.Store(next)

	// Reclaim eligible files at publication so readers have less work when they close.
	reclaimFiles(a.reclaimRetiredLocked())
}

// stateMinimaxTxNum returns min(EndTxNum) across kv.StateDomains. Mirrors
// AggregatorRoTx.TxNumsInFiles but operates directly on the bundle so the
// writer can compute it without spinning up a throwaway RoTx.
func (v *aggregatorVisible) stateMinimaxTxNum() uint64 {
	minTxNum := uint64(math.MaxUint64)
	for _, d := range kv.StateDomains {
		dv := v.d[d]
		if dv == nil {
			continue
		}
		if end := visibleFiles(dv.files).EndTxNum(); end < minTxNum {
			minTxNum = end
		}
	}
	if minTxNum == math.MaxUint64 {
		return 0
	}
	return minTxNum
}

func (at *AggregatorRoTx) findMergeRange(maxEndTxNum, stepSize, stepsInFrozenFile uint64) *Ranges {
	maxSpan := stepSize * stepsInFrozenFile

	// --erigondb.domain.steps-in-frozen-file adjusts the domain cap only; history/II keep maxSpan.
	domainMaxSpan := maxSpan
	switch override := at.a.erigondbDomainStepsInFrozenFile; override {
	case 0:
		// no override
	case config3.UnboundedDomainMerge:
		domainMaxSpan = config3.UnboundedDomainMerge // no cap on domain merge
	default:
		domainMaxSpan = stepSize * override
	}

	r := &Ranges{}
	// Account/storage must stay range-aligned with commitment whenever referencing is active.
	commitmentMergeReferencing := at.a.referencesInCommitmentBranches() || at.commitmentVisibleFilesReferenced()
	if commitmentMergeReferencing {
		lmrAcc := at.d[kv.AccountsDomain].files.LatestMergedRange(stepSize)
		lmrSto := at.d[kv.StorageDomain].files.LatestMergedRange(stepSize)
		lmrCom := at.d[kv.CommitmentDomain].files.LatestMergedRange(stepSize)

		if !lmrCom.Equal(&lmrAcc) || !lmrCom.Equal(&lmrSto) {
			// ensure that we do not make further merge progress until ranges are not equal
			maxEndTxNum = min(maxEndTxNum, max(lmrAcc.to, lmrSto.to, lmrCom.to))
			at.a.logger.Warn("findMergeRange: hold further merge", "to", maxEndTxNum/at.StepSize(),
				"acc", lmrAcc.String("", at.StepSize()), "sto", lmrSto.String("", at.StepSize()), "com", lmrCom.String("", at.StepSize()))
		}
	}
	for id, d := range at.d {
		if !d.d.Enabled {
			continue
		}
		r.domain[id] = d.findMergeRange(maxEndTxNum, domainMaxSpan, maxSpan)
	}

	if commitmentMergeReferencing && r.domain[kv.CommitmentDomain].values.needMerge {
		cr := r.domain[kv.CommitmentDomain]

		restorePrevRange := false
		for k := range r.domain {
			dr := &r.domain[k]
			kd := kv.Domain(k)
			if kd == kv.CommitmentDomain || cr.values.Equal(&dr.values) {
				continue
			}
			if !(kd == kv.AccountsDomain || kd == kv.StorageDomain || kd == kv.CommitmentDomain) {
				continue
			}
			// commitment waits until storage and account are merged so it may be a bit behind (if merge was interrupted before)
			if !dr.values.needMerge || cr.values.to < dr.values.from {
				if _, err := at.d[kd].lookupVisibleFileByRange(cr.values.from, cr.values.to); err == nil {
					// file for required range exists, hold this domain from merge but allow to merge comitemnt
					r.domain[k].values = MergeRange{}
					at.a.logger.Debug("findMergeRange: commitment range is different but file exists in domain, hold further merge",
						at.d[k].d.FilenameBase, dr.values.String("vals", at.StepSize()),
						"commitment", cr.values.String("vals", at.StepSize()))
					continue
				}

				restorePrevRange = true
			}
		}
		if restorePrevRange {
			for k := range r.domain {
				dr := &r.domain[k]
				r.domain[k].values = MergeRange{}
				at.a.logger.Debug("findMergeRange: commitment range is different than accounts or storage, cancel kv merge",
					at.d[k].d.FilenameBase, dr.values.String("", at.StepSize()))
			}
		}
	}

	if r.anyDomainValues() { // Prioritize domain value merges: if any domain has pending value merges, skip standalone II merges this round.
		return r
	}

	for id, ii := range at.standaloneIIs() {
		if !ii.ii.Enabled {
			continue
		}
		r.invertedIndex[id] = ii.findMergeRange(maxEndTxNum, maxSpan)
	}

	//log.Info(fmt.Sprintf("findMergeRange(%d, %d)=%s\n", maxEndTxNum/at.a.stepSize, maxSpan/at.a.stepSize, r))
	return r
}

func (at *AggregatorRoTx) mergeFiles(ctx context.Context, files *visibleFilesForMerge, r *Ranges) (mf *MergeResult, err error) {
	mf = &MergeResult{}
	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(at.a.workers.getMerge())
	closeFiles := true
	defer func() {
		if closeFiles {
			mf.Close()
		}

		// Merge is background operation. It must not crush application.
		// Convert panic to error.
		if rec := recover(); rec != nil {
			err = fmt.Errorf("[snapshots] background mergeFiles: %s, %s, %s", r.String(), rec, dbg.Stack())
		}
	}()

	t := time.Now()

	at.a.logger.Debug("[snapshots] merge state " + r.String())
	// Block account/storage before commitment only when the commitment merge needs the merged files:
	// to expand referenced inputs, or to re-shorten the output. Plain inputs merged without
	// re-shortening (flag off, or flag on below threshold) need neither and run in parallel.
	comVals := r.domain[kv.CommitmentDomain].values
	commitmentRefsEnabled := at.a.referencesInCommitmentBranches()
	// With referenced commitment files present, concurrent dereference does random reads; read through
	// the shared mmap instead of a separate sequential view that would evict those pages.
	seqReadahead := !at.commitmentVisibleFilesReferenced()
	needCommitmentTransform := comVals.needMerge &&
		commitmentMergeNeedsTransform(files.d[kv.CommitmentDomain], commitmentRefsEnabled, at.StepSize(), comVals.from, comVals.to)

	accStorageMerged := new(sync.WaitGroup)

	for id := range at.d {
		if !at.d[id].d.Enabled {
			continue
		}
		if !r.domain[id].any() {
			continue
		}

		id := id
		kid := kv.Domain(id)
		if needCommitmentTransform && (kid == kv.AccountsDomain || kid == kv.StorageDomain) {
			accStorageMerged.Add(1)
		}

		g.Go(func() (err error) {
			var vt valueTransformer
			if needCommitmentTransform && kid == kv.CommitmentDomain {
				accStorageMerged.Wait()

				// prepare transformer callback to correctly dereference previously merged accounts/storage plain keys
				vt, err = at.d[kv.CommitmentDomain].commitmentValTransformDomain(r.domain[kid].values, at.d[kv.AccountsDomain], at.d[kv.StorageDomain],
					mf.d[kv.AccountsDomain], mf.d[kv.StorageDomain], commitmentRefsEnabled)
				if err != nil {
					return fmt.Errorf("failed to create commitment value transformer: %w", err)
				}
			}

			mf.d[id], mf.dIdx[id], mf.dHist[id], err = at.d[id].mergeFiles(ctx, files.d[id], files.dIdx[id], files.dHist[id], r.domain[id], vt, seqReadahead, at.a.backgroundProgress)
			if needCommitmentTransform {
				if kid == kv.AccountsDomain || kid == kv.StorageDomain {
					accStorageMerged.Done()
				}
			}
			return err
		})
	}

	for id, rng := range r.invertedIndex {
		if rng == nil || at.iis[id] == nil || !at.iis[id].ii.Enabled {
			continue
		}

		if !rng.needMerge {
			continue
		}
		id := id
		rng := rng
		g.Go(func() error {
			var err error
			mf.iis[id], err = at.iis[id].mergeFiles(ctx, files.ii[id], rng.from, rng.to, at.a.backgroundProgress)
			return err
		})
	}

	err = g.Wait()
	if err == nil {
		closeFiles = false
		at.a.logger.Debug("[snapshots] state merge done "+r.String(), "in", time.Since(t))
	} else if !errors.Is(err, context.Canceled) {
		at.a.logger.Warn(fmt.Sprintf("[snapshots] state merge failed err=%v %s", err, r.String()))
	}
	return mf, err
}

func (a *Aggregator) IntegrateMergedDirtyFiles(in *MergeResult) {
	defer a.NotifyOnFilesChange(in.FilePaths(a.dirs.Snap))

	at := a.BeginFilesRo()
	defer at.Close()

	a.dirtyFilesLock.Lock()
	defer a.dirtyFilesLock.Unlock()

	var retired retiredFiles
	for id, d := range a.d {
		if !d.Enabled {
			continue
		}
		retired = append(retired, d.integrateMergedDirtyFiles(in.d[id], in.dIdx[id], in.dHist[id])...)
	}

	for id, ii := range a.standaloneIIs() {
		if !ii.Enabled {
			continue
		}
		retired = append(retired, ii.integrateMergedDirtyFiles(in.iis[id])...)
	}

	a.cleanAfterMergeLocked(at, in, retired)
}

// subsumedV4ItemsFromMergeLocked collects retired v4 items across every
// domain covered by the merge result. Merge widths differ per-entity
// (state .kv vs paired history .v vs paired inverted-index .ef), so each
// entity's merged range is checked independently against its own
// dirtyFiles via retireSubsumedV4In (a small helper that guards for nil
// merged + step-alignment). Caller holds dirtyFilesLock.
func (a *Aggregator) subsumedV4ItemsFromMergeLocked(in *MergeResult) []*FilesItem {
	if in == nil {
		return nil
	}
	stepSize := a.stepSize.Load()
	if stepSize == 0 {
		return nil
	}
	retireSubsumedV4In := func(entity interface {
		retireSubsumedV4ItemsInRange(uint64, uint64) []*FilesItem
	}, merged *FilesItem,
	) []*FilesItem {
		if entity == nil || merged == nil ||
			merged.startTxNum%stepSize != 0 || merged.endTxNum%stepSize != 0 {
			return nil
		}
		return entity.retireSubsumedV4ItemsInRange(merged.startTxNum, merged.endTxNum)
	}
	var out []*FilesItem
	for id, d := range a.d {
		if !d.Enabled {
			continue
		}
		out = append(out, retireSubsumedV4In(d, in.d[id])...)
		if d.History == nil {
			continue
		}
		out = append(out, retireSubsumedV4In(d.History, in.dHist[id])...)
		if d.History.InvertedIndex == nil {
			continue
		}
		out = append(out, retireSubsumedV4In(d.History.InvertedIndex, in.dIdx[id])...)
	}
	return out
}

func (a *Aggregator) cleanAfterMerge(in *MergeResult) {
	at := a.BeginFilesRo()
	defer at.Close()

	a.dirtyFilesLock.Lock()
	defer a.dirtyFilesLock.Unlock()

	a.cleanAfterMergeLocked(at, in, nil)
}

func (a *Aggregator) cleanAfterMergeLocked(at *AggregatorRoTx, in *MergeResult, retired retiredFiles) {
	// Collect garbage names and remove it from dirtyFiles in one pass. onFilesDelete
	// blocks downstream (e.g. Downloader) before recalc/reclaim physically unlinks
	// anything (deferred to reclaimRetired), so it won't re-create a file we delete.
	var deleted []string
	// Commitment goes first: a domain input is kept while a commitment file of its range is still dirty.
	order := []kv.Domain{kv.CommitmentDomain}
	for id := range at.d {
		if kv.Domain(id) != kv.CommitmentDomain {
			order = append(order, kv.Domain(id))
		}
	}
	for _, id := range order {
		d := at.d[id]
		if !d.d.Enabled {
			continue
		}
		var names []string
		var r []*FilesItem
		if in == nil {
			names, r = d.cleanAfterMerge(nil, nil, nil)
		} else {
			names, r = d.cleanAfterMerge(in.d[id], in.dIdx[id], in.dHist[id])
		}
		deleted = append(deleted, names...)
		retired = append(retired, r...)
	}
	for id, ii := range at.standaloneIIs() {
		if !ii.ii.Enabled {
			continue
		}
		var names []string
		var r []*FilesItem
		if in == nil {
			names, r = ii.cleanAfterMerge(nil)
		} else {
			names, r = ii.cleanAfterMerge(in.iis[id])
		}
		deleted = append(deleted, names...)
		retired = append(retired, r...)
	}
	// Merge widening may subsume v4 boundary files that span multiple
	// steps — the single-step retire integration in IntegrateDirtyFiles
	// can't see them. Fold them into this pass so they ride the same
	// visible-set transition as the merge garbage (one refcnt drop
	// unlocks physical reclaim of both). Histories/IIs are handled by
	// their own merge cleanup above.
	retired = append(retired, a.subsumedV4ItemsFromMergeLocked(in)...)

	a.NotifyOnFilesDelete(deleted)
	a.recalcVisibleFiles(retired)
}

// KeepRecentTxnsOfHistoriesWithDisabledSnapshots limits amount of recent transactions protected from prune in domains history.
// Affects only domains with dontProduceHistoryFiles=true.
// Usually equal to one a.stepSize, but could be set to step/2 or step/4 to reduce size of history tables.
// when we exec blocks from snapshots we can set it to 0, because no re-org on those blocks are possible
func (a *Aggregator) KeepRecentTxnsOfHistoriesWithDisabledSnapshots(recentTxs uint64) {
	for _, d := range a.d {
		if d != nil && d.History != nil && d.History.SnapshotsDisabled {
			d.History.KeepRecentTxnInDB = recentTxs
		}
	}
}

func (a *Aggregator) SetSnapshotBuildSema(semaphore *semaphore.Weighted) {
	a.snapshotBuildSema = semaphore
}

// SetProduceMod allows setting produce to false in order to stop making state files (default value is true)
func (a *Aggregator) LockCollation()   { a.commitGate.Lock() }
func (a *Aggregator) UnlockCollation() { a.commitGate.Unlock() }

func (a *Aggregator) CommitGate() *sync.RWMutex { return &a.commitGate }

func (a *Aggregator) SetProduceMod(produce bool) {
	a.produce = produce
}

func (a *Aggregator) BuildFilesInBackground(db kv.RoDB, toTxNum, collateToTxNum uint64) chan struct{} {
	finished, _ := a.buildFilesInBackground(db, toTxNum, true, collateToTxNum)
	return finished
}

// SetUnwindInProgress gates buildFilesInBackground + mergeLoop while a
// mode-B unwind is running, so file production cannot pollute the
// visibility set mid-tx.
func (a *Aggregator) SetUnwindInProgress(v bool) {
	a.unwindInProgress.Store(v)
}

// WaitForBuildAndMergeQuiescence blocks until in-flight build/merge
// goroutines exit or timeout. Paired with SetUnwindInProgress to close
// the "goroutine past the entry gate" window.
func (a *Aggregator) WaitForBuildAndMergeQuiescence(timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if !a.buildingFiles.Load() && !a.mergingFiles.Load() {
			return nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	return fmt.Errorf("WaitForBuildAndMergeQuiescence: timed out after %s (buildingFiles=%v mergingFiles=%v)",
		timeout, a.buildingFiles.Load(), a.mergingFiles.Load())
}

// Returns a channel which is closed when aggregation is done and whether it started.
// toTxNum only gates the "enough new data" early exit; collateToTxNum caps each built step.
func (a *Aggregator) buildFilesInBackground(db kv.RoDB, toTxNum uint64, doMerge bool, collateToTxNum uint64) (chan struct{}, bool) {
	fin := make(chan struct{})

	if dbg.NoBackgroundMaintenance() {
		close(fin)
		return fin, false
	}

	if !a.produce {
		a.logger.Debug("[snapshots] buildFiles: produce=false")
		close(fin)
		return fin, false
	}

	// Mode-B unwind gate: see SetUnwindInProgress.
	if a.unwindInProgress.Load() {
		a.logger.Debug("[snapshots] buildFiles: skipped (mode-B unwind in progress)")
		close(fin)
		return fin, false
	}

	visMin := a.visible.Load().minimaxTxNum
	if (toTxNum + 1) <= visMin+a.stepSize.Load() {
		a.logger.Debug("[snapshots] buildFiles: not enough data", "toTxNum", toTxNum, "visibleMin", visMin, "stepSize", a.stepSize.Load())
		close(fin)
		return fin, false
	}

	if ok := a.buildingFiles.CompareAndSwap(false, true); !ok {
		a.logger.Debug("[snapshots] buildFiles: already building")
		close(fin)
		return fin, false
	}

	step := kv.Step(a.EndTxNumMinimax() / a.StepSize())

	started := a.background.TryGo(func() {
		defer a.buildingFiles.Store(false)

		if a.snapshotBuildSema != nil {
			// we are inside own goroutine - it's fine to block here
			if err := a.snapshotBuildSema.Acquire(a.ctx, 1); err != nil { // TODO: not sure if this ctx is correct
				if !errors.Is(err, context.Canceled) && !errors.Is(err, common.ErrStopped) {
					a.logger.Warn("[snapshots] buildFilesInBackground", "err", err)
				}
				close(fin)
				return //nolint
			}
			defer a.snapshotBuildSema.Release(1)
		}

		lastInDB := max(
			lastIdInDB(db, a.d[kv.AccountsDomain]),
			lastIdInDB(db, a.d[kv.CodeDomain]),
			lastIdInDB(db, a.d[kv.StorageDomain]),
			lastIdInDB(db, a.d[kv.CommitmentDomain]),
		)
		a.logger.Info("BuildFilesInBackground", "step", step, "lastInDB", lastInDB, "targetStep", kv.Step(toTxNum/a.StepSize()),
			"collateToStep", fmt.Sprintf("%.2f", float64(collateToTxNum)/float64(a.StepSize())))

		// Stagger aggregation across fleet nodes to prevent synchronized I/O stalls.
		// Set different values per node via AGGREGATION_DELAY_MS env var.
		if dbg.AggregationDelayMs > 0 {
			a.logger.Info("[snapshots] aggregation delay before build", "delay_ms", dbg.AggregationDelayMs)
			timer := time.NewTimer(time.Duration(dbg.AggregationDelayMs) * time.Millisecond)
			defer func() {
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
			}()
			select {
			case <-a.ctx.Done():
				close(fin)
				return
			case <-timer.C:
			}
		}

		// check if db has enough data (maybe we didn't commit them yet or all keys are unique so history is empty)
		hasData := lastInDB > step // `step` must be fully-written - means `step+1` records must be visible
		if !hasData {
			close(fin)
			return
		}

		// Gap detection: refuse to build when MDBX's earliest history entry lies
		// strictly above `step` AND we already have snapshot files below `step`.
		// In that case iterating [step, lastInDB) would collate empty ranges for
		// the gap steps, producing header-only .kv files. A subsequent merge
		// combines those with the existing earlier files and yields a composite
		// whose advertised step range is larger than its actual data coverage —
		// silent, permanent state corruption.
		//
		// The `step > 0` clause is what distinguishes this from a legitimate
		// empty step on a fresh datadir (no earlier files exist, so there's
		// nothing to merge with and no corruption path). The bug only lives on
		// datadirs where the preverified snapshot set stops below MDBX's
		// minimum step. `minStepInDB` returns 0 for both "no keys" and "first
		// key at step 0"; either way a zero can't exceed a positive `step`, so
		// we don't need to disambiguate.
		if step > 0 {
			var firstInDB kv.Step
			if err := db.View(a.ctx, func(tx kv.Tx) error {
				for _, d := range []*Domain{a.d[kv.AccountsDomain], a.d[kv.StorageDomain], a.d[kv.CodeDomain]} {
					s := kv.Step(d.minStepInDB(tx))
					if s > 0 && (firstInDB == 0 || s < firstInDB) {
						firstInDB = s
					}
				}
				return nil
			}); err != nil {
				a.logger.Warn("[snapshots] gap-detection", "err", err)
			}
			if firstInDB > step {
				a.logger.Error("[snapshots] gap between snapshots and MDBX — refusing to build files",
					"step", step, "firstInDB", firstInDB, "lastInDB", lastInDB,
					"hint", "MDBX history starts above the next step to aggregate; building here would create empty step files and a merge would silently drop state. "+
						"To recover, stop erigon and delete BOTH the state snapshots (e.g. `erigon snapshots reset`) AND the chaindata/ directory, then re-sync. "+
						"Removing only the snapshots is not enough: an earlier build may have already populated chaindata with values read from a corrupt snapshot file.")
				close(fin)
				return
			}
		}

		// trying to create as much small-step-files as possible:
		// - to reduce amount of small merges
		// - to remove old data from db as early as possible
		// - during files build, may happen commit of new data. on each loop step getting latest id in db
		for ; step < lastInDB; step++ { //`step` must be fully-written - means `step+1` records must be visible
			if err := a.buildFiles(a.ctx, db, step, collateToTxNum, fin); err != nil {
				if errors.Is(err, errStepNotReady) {
					break
				}
				if errors.Is(err, context.Canceled) || errors.Is(err, common.ErrStopped) {
					close(fin)
					return
				}
				a.logger.Warn("[snapshots] buildFilesInBackground", "err", err)
				break
			}
			// Notification already fired inside buildFiles →
			// IntegrateDirtyFiles with the step's built file paths.
		}
		if !doMerge || !a.tryStartMerge() {
			close(fin)
			return
		}
		merged := a.background.TryGo(func() {
			defer close(fin)
			if err := a.runMergeLoop(a.ctx); err != nil {
				if errors.Is(err, context.Canceled) || errors.Is(err, common.ErrStopped) {
					return
				}
				a.logger.Warn("[snapshots] merge", "err", err)
			}
		})
		if !merged {
			a.mergingFiles.Store(false)
			close(fin)
			return
		}
	})
	if !started {
		a.buildingFiles.Store(false)
		close(fin)
	}
	return fin, started
}

// HistoryStartFrom returns the earliest known txNum in a domain's history.
func (at *AggregatorRoTx) HistoryStartFrom(name kv.Domain, tx kv.Tx) (uint64, error) {
	return at.d[name].HistoryStartFrom(tx)
}

// HistoryCoverageStart returns the first txNum the history of a given domain covers
func (at *AggregatorRoTx) HistoryCoverageStart(name kv.Domain) uint64 {
	return at.d[name].HistoryCoverageStart()
}

// HistoryCoverageEnd returns the first txNum the history of a given domain no
// longer covers.
func (at *AggregatorRoTx) HistoryCoverageEnd(name kv.Domain, tx kv.Tx) uint64 {
	return at.d[name].HistoryCoverageEnd(tx)
}

// HistoryRecordedInDB reports whether the DB holds history records of a given
// domain for any txNum in [fromTxNum, toTxNum); history files are not consulted.
func (at *AggregatorRoTx) HistoryRecordedInDB(name kv.Domain, fromTxNum, toTxNum uint64, tx kv.Tx) (bool, error) {
	return at.d[name].ht.iit.HasTxNumsInDB(fromTxNum, toTxNum, tx)
}

// Returns the first known txNum available in a standalone inverted index (files, then DB)
func (at *AggregatorRoTx) IIStartFrom(name kv.InvertedIdx, tx kv.Tx) uint64 {
	iit := at.searchII(name)
	if iit == nil {
		return 0
	}
	if len(iit.files) == 0 {
		start, _ := iit.ii.minTxNumInDB(tx)
		return start
	}
	return iit.files[0].startTxNum
}

func (at *AggregatorRoTx) IndexRange(name kv.InvertedIdx, k []byte, fromTs, toTs int, asc order.By, limit int, tx kv.Tx) (timestamps stream.U64, err error) {
	// check domain iis
	for _, d := range at.d {
		if d.d.HistoryIdx == name {
			return d.ht.IdxRange(k, fromTs, toTs, asc, limit, tx)
		}
	}

	// check the ii
	if ii := at.searchII(name); ii != nil {
		return ii.IdxRange(k, fromTs, toTs, asc, limit, tx)
	}
	return nil, fmt.Errorf("unexpected history name: %s", name)
}

// -- range end

func (at *AggregatorRoTx) HistorySeek(domain kv.Domain, key []byte, ts uint64, tx kv.Tx) (v []byte, ok bool, err error) {
	return at.d[domain].ht.HistorySeek(key, ts, tx)
}

func (at *AggregatorRoTx) HistoryRange(domain kv.Domain, fromTs, toTs int, asc order.By, limit int, tx kv.Tx) (it stream.KV, err error) {
	return at.d[domain].ht.HistoryRange(fromTs, toTs, asc, limit, tx)
}

func (at *AggregatorRoTx) HistoryKeyTxNumRange(domain kv.Domain, fromTs, toTs int, asc order.By, limit int, tx kv.Tx) (stream.KU64, error) {
	return at.d[domain].ht.HistoryKeyTxNumRange(fromTs, toTs, asc, limit, tx)
}

func (at *AggregatorRoTx) KeyCountInFiles(d kv.Domain, start, end uint64) (totalKeys uint64) {
	if d >= kv.DomainLen {
		return 0
	}

	for _, f := range at.d[d].files {
		if f.startTxNum >= start && f.endTxNum <= end {
			totalKeys += uint64(f.src.decompressor.Count() / 2)
		}
	}
	return totalKeys
}

func (at *AggregatorRoTx) FileStream(name kv.Domain, fromTxNum, toTxNum uint64) (stream.KV, error) {
	dt := at.d[name]

	fi := -1
	for idx, f := range dt.files {
		if f.startTxNum == fromTxNum && f.endTxNum == toTxNum {
			fi = idx
			break
		}
	}
	if fi < 0 {
		return nil, fmt.Errorf("FileStream: file not found: %s, %d-%d", name, fromTxNum/at.StepSize(), toTxNum/at.StepSize())
	}
	r := dt.dataReader(dt.files[fi].src.decompressor)
	return NewSegStreamReader(r, -1), nil
}

// AggregatorRoTx guarantee consistent View of files ("serializable" isolation level https://en.wikipedia.org/wiki/Serializability):
//   - long-living consistent view of all files (no limitations)
//   - hiding garbage and files overlaps
//   - protecting useful files from removal
//   - user will not see "partial writes" or "new files appearance"
//   - last reader removing garbage files inside `Close` method
type AggregatorRoTx struct {
	a        *Aggregator
	visible  *aggregatorVisible // pinned generation; refcnt released in Close
	d        [kv.DomainLen]*DomainRoTx
	iis      [kv.StandaloneIdxLen]*InvertedIndexRoTx
	iisCount int
	arena    *aggRoTxArena

	// substitutes holds FilesItems opened by BeginFilesRoWithOverrides.
	// They are not tracked by any DirtyFiles tree, so this tx closes them
	// itself in Close().
	substitutes []*FilesItem

	_leakID uint64 // set only if TRACE_AGG=true
}

// Generation identifies the immutable file view pinned by this transaction.
func (at *AggregatorRoTx) Generation() uint64 { return at.visible.generation }

// AssertRetired reports a full step of state in the DB that the files on disk do
// not cover yet, as `erigon seg retire` would build. The files on disk count, not
// the visible ones: accounts are not visible without their commitment files.
func (at *AggregatorRoTx) AssertRetired(tx kv.Tx) error {
	a := at.a
	a.dirtyFilesLock.Lock()
	filesEnd := kv.Step(a.d[kv.AccountsDomain].dirtyFilesEndTxNumMinimax() / a.StepSize())
	a.dirtyFilesLock.Unlock()
	var inDB kv.Step
	for _, d := range []kv.Domain{kv.AccountsDomain, kv.StorageDomain, kv.CodeDomain} {
		inDB = max(inDB, a.d[d].maxStepInDB(tx))
	}
	if inDB > filesEnd {
		return fmt.Errorf("the DB holds steps %d-%d that are not in files: run `erigon seg retire` first (it builds a step only after the step's last block is final)", filesEnd, inDB)
	}
	return nil
}

// CheckFilesDBGap detects a gap between the snapshot files and the DB. It can arise from
// snapshot/DB management operations — e.g. `seg rm-state --latest` and then starting
// erigon without `integration stage_exec --reset`. Each entity is measured against its
// own files and its own prune mark, so the answer does not depend on when it is asked.
//
// The shortfall is one fact and gets one verdict here, because the cause is
// not visible per entity: one list short of a file lowers the readable ceiling
// for every other, so an entity asked on its own blames itself for a file
// missing elsewhere.
func (at *AggregatorRoTx) CheckFilesDBGap(tx kv.Tx) error {
	err := at.measureFilesDBGap(tx)
	if err == nil {
		return nil
	}
	// An accessor still to be built is enough to explain any shortfall, and the
	// node builds it unprompted. A datadir that is also short of a data file
	// reports the gap once the build drains, so the verdict is deferred rather
	// than lost. Reached only once a gap is measured: the question walks the
	// directory and takes dirtyFilesLock, which no caller here holds.
	if at.a != nil && at.a.hasAccessorsToBuild() {
		return fmt.Errorf("%w: %s — run `erigon snapshots index --datadir <datadir>` to rebuild the accessors",
			ErrFilesUnreadable, err.Error())
	}
	return fmt.Errorf("%w — run `erigon snapshots reset --datadir <datadir>` to reset and rebuild the datadir", err)
}

func (at *AggregatorRoTx) measureFilesDBGap(tx kv.Tx) error {
	for _, dt := range at.d {
		if dt == nil || !dt.d.Enabled {
			continue
		}
		if err := dt.checkFilesDBGap(tx); err != nil {
			return err
		}
		if err := dt.ht.checkFilesDBGap(tx); err != nil {
			return err
		}
	}
	for _, iit := range at.iis {
		if iit == nil || !iit.ii.Enabled {
			continue
		}
		if err := iit.checkFilesDBGap(tx); err != nil {
			return err
		}
	}
	return nil
}

func (a *Aggregator) acquireVisibleFiles() (v *aggregatorVisible) {
	// Load+Increment: is not atomic operation. Means: between them "existing last reader may End" (and close files)
	// Means: must check that latest view didn't change
	// Hazard pointer concept: https://github.com/facebook/folly/blob/main/folly/synchronization/Hazptr.h#L27C5-L27C22
	for {
		v = a.visible.Load()
		v.refcnt.Add(1)
		if a.visible.Load() == v {
			break
		}
		a.releaseVisibleFiles(v) // mis-pinned a superseded generation; drop and retry
	}
	return v
}

// releaseVisibleFiles drops a pin taken by acquireVisibleFiles.
// Only a drained superseded generation can be reclaimed, and the publisher reclaims after it
// swaps in the next one, so only a release that leaves a superseded v unpinned takes the lock.
func (a *Aggregator) releaseVisibleFiles(v *aggregatorVisible) {
	v.refcnt.Add(-1)
	if a.visible.Load() != v && v.refcnt.Load() == 0 {
		a.reclaimRetired()
	}
}

// reclaimRetiredLocked collects files ready to reclaim, oldest generation first.
// The caller holds dirtyFilesLock during collection and closes the returned files.
func (a *Aggregator) reclaimRetiredLocked() (toReclaim retiredFiles) {
	cur := a.visible.Load()
	for h := a.oldestVisible; h != cur && h.refcnt.Load() == 0; h = h.next {
		toReclaim = append(toReclaim, h.retired...)
		h.retired = nil
		a.oldestVisible = h.next
	}
	return toReclaim
}

func (a *Aggregator) reclaimRetired() {
	a.dirtyFilesLock.Lock()
	toReclaim := a.reclaimRetiredLocked()
	qDir := a.quarantineDir
	a.dirtyFilesLock.Unlock()
	reclaimFilesInto(toReclaim, qDir)
}

// SetQuarantineDir configures a directory into which retired-with-
// canDelete files are moved instead of being deleted. Publisher
// deployments serving consumers on the quorum-lagging edge point this
// at a subdirectory not visible to the local file scan; empty (default)
// preserves the historical delete-in-place behaviour.
func (a *Aggregator) SetQuarantineDir(path string) {
	a.dirtyFilesLock.Lock()
	defer a.dirtyFilesLock.Unlock()
	a.quarantineDir = path
}

// reclaimFiles closes each retired file, additionally deleting it from disk when it is
// marked deletable (canDelete). Files an external actor already removed from disk (an
// OpenFolder that found them gone) are close-only, so a same-name recreation before the
// pinning readers drain is never clobbered.
//
//nolint:unused // upstream-owned; unreferenced on this branch
func reclaimFiles(files retiredFiles) {
	reclaimFilesInto(files, "")
}

// reclaimFilesInto is the quarantine-aware variant: canDelete files are
// moved into quarantineDir when set, or deleted in-place when empty.
func reclaimFilesInto(files retiredFiles, quarantineDir string) {
	for _, f := range files {
		if f.canDelete.Load() {
			f.closeFilesAndQuarantine(quarantineDir)
		} else {
			f.closeFiles()
		}
	}
}

func (a *Aggregator) BeginFilesRo() *AggregatorRoTx {
	return a.beginFilesRoOn(a.acquireVisibleFiles())
}

// AggregatorFilesPin is a refcounted hold on one visible-file generation.
// AggregatorRoTx values opened from it via BeginFilesRo all observe that same
// snapshot, regardless of newer generations published meanwhile — so concurrent
// readers derived from a single commitment tx never diverge across file
// generations. It outlives the tx it was pinned from; release with Close.
type AggregatorFilesPin struct {
	a *Aggregator
	v *aggregatorVisible
}

// Pin takes an independent refcount on this tx's visible-file generation so
// consistent read txns can be spawned from it for the pin's lifetime. The
// generation cannot be reclaimed between the load and the bump because this tx
// already holds a pin on it.
func (at *AggregatorRoTx) Pin() *AggregatorFilesPin {
	at.visible.refcnt.Add(1)
	return &AggregatorFilesPin{a: at.a, v: at.visible}
}

// BeginFilesRo opens a fresh AggregatorRoTx (its own cursors) pinned to the
// pin's generation.
func (p *AggregatorFilesPin) BeginFilesRo() *AggregatorRoTx {
	p.v.refcnt.Add(1)
	return p.a.beginFilesRoOn(p.v)
}

// Close releases the pin's refcount on the generation.
func (p *AggregatorFilesPin) Close() {
	if p.a != nil {
		p.a.releaseVisibleFiles(p.v)
		p.a, p.v = nil, nil
	}
}

// aggRoTxArena holds the children of one AggregatorRoTx. It is pooled: it is large and full of
// pointers, so allocating and collecting one per read tx costs more than the rest of BeginFilesRo.
// The AggregatorRoTx itself is never reused, so a second Close of a closed tx touches no other tx.
var aggRoTxArenas sync.Pool // of *aggRoTxArena

type aggRoTxArena struct {
	d   [kv.DomainLen]DomainRoTx
	h   [kv.DomainLen]HistoryRoTx
	hii [kv.DomainLen]InvertedIndexRoTx
	ii  [kv.StandaloneIdxLen]InvertedIndexRoTx
}

// beginFilesRoOn builds an AggregatorRoTx with fresh per-domain/per-index cursors
// over the already-pinned visible generation v (caller owns the refcnt on v,
// released by AggregatorRoTx.Close).
func (a *Aggregator) beginFilesRoOn(v *aggregatorVisible) *AggregatorRoTx {
	arena, _ := aggRoTxArenas.Get().(*aggRoTxArena)
	if arena == nil {
		arena = &aggRoTxArena{}
	}
	ac := &AggregatorRoTx{a: a, visible: v, iisCount: a.iisCount, arena: arena, _leakID: a.leakDetector.Add()}

	for id, iv := range v.iis {
		if iv == nil {
			continue
		}
		a.iis[id].initFilesRo(&arena.ii[id], iv)
		ac.iis[id] = &arena.ii[id]
	}
	for id, dv := range v.d {
		if dv == nil {
			continue
		}
		a.d[id].initFilesRo(&arena.d[id], &arena.h[id], &arena.hii[id], dv, v.dh[id], v.dhii[id])
		ac.d[id] = &arena.d[id]
	}
	return ac
}

// BranchCache attached to the commitment domain (implements branchcache.BranchCacheProvider).
func (at *AggregatorRoTx) BranchCache() *branchcache.BranchCache {
	if at.d[kv.CommitmentDomain] == nil {
		return nil
	}
	return at.d[kv.CommitmentDomain].d.branchCache
}

// Unwind delegates to the parent aggregator's cross-cutting unwind
// step (implements commitment.AggregatorUnwindHandler).
func (at *AggregatorRoTx) Unwind(txN uint64) {
	at.a.Unwind(txN)
}

// AdaptivePinController attached to the commitment domain (implements
// branchcache.AdaptivePinControllerProvider).
func (at *AggregatorRoTx) AdaptivePinController() *branchcache.AdaptivePinController {
	if at.d[kv.CommitmentDomain] == nil {
		return nil
	}
	return at.d[kv.CommitmentDomain].d.adaptivePinController
}

// MetricsCollector exposes the aggregator-scope KV-read metrics collector.
func (at *AggregatorRoTx) MetricsCollector() *kvmetrics.Collector {
	return at.a.metricsCollector
}

func (at *AggregatorRoTx) Dirs() datadir.Dirs                  { return at.a.dirs }
func (at *AggregatorRoTx) standaloneIIs() []*InvertedIndexRoTx { return at.iis[:at.iisCount] }

func (at *AggregatorRoTx) DomainProgress(name kv.Domain, tx kv.Tx) uint64 {
	d := at.d[name]
	if d.d.HistoryDisabled {
		// this is not accurate, okay for reporting...
		// if historyDisabled, there's no way to get progress in
		// terms of exact txNum
		return at.d[name].d.maxStepInDBNoHistory(tx).ToTxNum(at.a.stepSize.Load())
	}
	return at.d[name].ht.iit.Progress(tx)
}

func (at *AggregatorRoTx) DomainVisibleEnd(name kv.Domain, tx kv.Tx) (uint64, bool) {
	d := at.d[name]
	if d.d.HistoryDisabled {
		return 0, false
	}
	// A dependency checker can clamp the values view below the history-II end.
	// Such a view has no exact frontier: reads mix fresh DB-resident keys with
	// older file values for the gap, and raising the dependent file's
	// visibility later reveals state without any cache apply — a fill made
	// during the clamp would never be invalidated.
	if d.files.EndTxNum() < d.ht.iit.files.EndTxNum() {
		return 0, false
	}
	return d.ht.iit.visibleEnd(tx), true
}

func (at *AggregatorRoTx) IIProgress(name kv.InvertedIdx, tx kv.Tx) uint64 {
	return at.searchII(name).Progress(tx)
}

// --- Domain part START ---

func (at *AggregatorRoTx) RangeAsOf(ctx context.Context, tx kv.Tx, domain kv.Domain, fromKey, toKey []byte, ts uint64, asc order.By, limit int) (it stream.KV, err error) {
	return at.d[domain].RangeAsOf(ctx, tx, fromKey, toKey, ts, asc, limit)
}

func (at *AggregatorRoTx) DebugRangeLatest(tx kv.Tx, domain kv.Domain, from, to []byte, limit int) (stream.KV, error) {
	return at.d[domain].DebugRangeLatest(tx, from, to, limit)
}

// DebugRangeLatestFromFiles iterates over keys in .kv snapshot files only,
// ignoring keys in MDBX database.
func (at *AggregatorRoTx) DebugRangeLatestFromFiles(domain kv.Domain, from, to []byte, limit int) (stream.KV, error) {
	return at.d[domain].DebugRangeLatestFromFiles(from, to, limit)
}

func (at *AggregatorRoTx) GetAsOf(name kv.Domain, k []byte, ts uint64, tx kv.Tx) (v []byte, ok bool, err error) {
	if name != kv.CommitmentDomain {
		return at.d[name].GetAsOf(k, ts, tx)
	}
	if at.a.d[kv.CommitmentDomain].CommitmentV3Records {
		v, ok, err = at.d[name].ht.HistorySeek(k, ts, tx)
		if ok && len(v) == 0 {
			return nil, false, err
		}
	} else {
		v, ok, err = at.d[name].GetAsOf(k, ts, tx)
	}
	if err != nil || ok {
		return v, ok, err
	}
	v, _, ok, err = at.GetLatest(name, k, tx, kv.GetLatestOptions{})
	return v, ok, err
}

func (at *AggregatorRoTx) cacheLatestBranch(enabled bool, k, v []byte, step kv.Step, tx kv.Tx) {
	if !enabled || len(v) == 0 {
		return
	}
	if branchCache := at.BranchCache(); branchCache != nil {
		branchCache.Fill(k, v, uint64(step), tx.ViewID())
	}
}

// PrefetchLatest reads into the page cache, in io_uring batches, the file pages a latest read of each key touches.
// Each wave runs every pending key's file lookup until its first cold page, then reads all those pages at once; reads
// stay correct without it.
func (at *AggregatorRoTx) PrefetchLatest(ctx context.Context, domain kv.Domain, keys [][]byte) (pages int, err error) {
	dt := at.d[domain]
	dt.probe = mmap.NewProbe()
	if dt.probe == nil || len(keys) == 0 {
		dt.probe = nil
		return 0, nil
	}
	defer func() {
		dt.probe = nil
		for _, r := range dt.dataReaders {
			if r != nil {
				r.SetProbe(nil)
			}
		}
	}()
	// A key that no existence filter holds needs no page: drop it before the probed lookups, which touch every file.
	pending := make([][]byte, 0, len(keys))
	for _, k := range keys {
		if ctx.Err() != nil {
			return 0, nil
		}
		if dt.mayContainInFiles(k) {
			pending = append(pending, k)
		}
	}
	tried := map[uintptr]struct{}{}
	for waves := 0; len(pending) > 0 && waves < prefetchMaxWaves && ctx.Err() == nil; waves++ {
		cold := make([]uintptr, 0, len(pending))
		wave := make(map[uintptr]struct{}, len(pending)) // keys sharing a page count it once
		next := pending[:0:0]
		for _, k := range pending {
			if ctx.Err() != nil {
				return pages, err
			}
			page, ok := probeLatestFromFiles(dt, k)
			if !ok {
				continue
			}
			if _, done := tried[page]; done {
				continue // an earlier wave read or skipped it: leave the key to the normal read
			}
			if _, dup := wave[page]; !dup {
				wave[page] = struct{}{}
				cold = append(cold, page)
			}
			next = append(next, k)
		}
		// A failed page goes into tried below, so the next wave goes on with the other keys.
		if rerr := mmap.ReadPages(ctx, cold); rerr != nil {
			err = cmp.Or(err, rerr)
		} else {
			dt.probe.MarkResident(cold)
		}
		pages += len(cold)
		for _, page := range cold {
			tried[page] = struct{}{}
		}
		pending = next
	}
	if len(pending) > 0 && ctx.Err() == nil {
		err = cmp.Or(err, kv.ErrPrefetchIncomplete)
	}
	return pages, err
}

// prefetchMaxWaves bounds the waves of one PrefetchLatest call.
var prefetchMaxWaves = 64

func probeLatestFromFiles(dt *DomainRoTx, k []byte) (page uintptr, cold bool) {
	defer func() {
		if r := recover(); r != nil {
			p, ok := r.(mmap.ColdPage)
			if !ok {
				panic(r)
			}
			page, cold = uintptr(p), true
		}
	}()
	_, _, _, _, _ = dt.lookupLatestFromFiles(k, nil, 0, false)
	return 0, false
}

func (at *AggregatorRoTx) GetLatest(domain kv.Domain, k []byte, tx kv.Tx, opts kv.GetLatestOptions) (v []byte, step kv.Step, ok bool, err error) {
	if domain != kv.CommitmentDomain {
		return at.d[domain].getLatest(k, tx, opts)
	}
	metrics, start := opts.Metrics()
	maxStep := opts.MaxStep()
	cacheBranch := opts.BranchCache() && maxStep == kv.NoStepBound
	v, step, ok, err = at.d[domain].getLatestFromDb(k, tx, maxStep)
	if err != nil {
		return nil, 0, false, err
	}
	if ok && step <= maxStep {
		if metrics != nil && dbg.KVReadLevelledMetrics {
			metrics.UpdateDbReads(domain, start)
		}
		at.cacheLatestBranch(cacheBranch, k, v, step, tx)
		return v, step, true, nil
	}
	var found bool
	var fileStartTxNum, fileEndTxNum uint64
	v, found, fileStartTxNum, fileEndTxNum, err = at.d[domain].getLatestFromFiles(k, nil, maxStep)
	if !found {
		return nil, 0, false, err
	}
	if metrics != nil && dbg.KVReadLevelledMetrics {
		metrics.UpdateFileReadsUnique(domain, k, start)
	}
	v, err = at.replaceShortenedKeysInBranch(k, branch.BranchData(v), fileStartTxNum, fileEndTxNum)
	step = kv.Step(fileEndTxNum / at.StepSize())
	if err == nil {
		at.cacheLatestBranch(cacheBranch, k, v, step, tx)
	}
	return v, step, found, err
}

// GetLatestBranchRaw returns the latest commitment branch at prefix as stored, without resolving its shortened keys.
func (at *AggregatorRoTx) GetLatestBranchRaw(prefix []byte, tx kv.Tx) ([]byte, bool, error) {
	v, _, ok, err := at.d[kv.CommitmentDomain].GetLatest(prefix, tx)
	return v, ok, err
}

func (at *AggregatorRoTx) GetLatestValSize(domain kv.Domain, k []byte, tx kv.Tx) (size int, ok bool, err error) {
	return at.d[domain].GetLatestValSize(k, tx)
}

func (at *AggregatorRoTx) DebugGetLatestFromDB(domain kv.Domain, key []byte, tx kv.Tx) ([]byte, kv.Step, bool, error) {
	return at.d[domain].getLatestFromDb(key, tx, kv.NoStepBound)
}

// DebugGetLatestFromDBUpToStep is the step-bounded variant of
// DebugGetLatestFromDB: the newest values-table row of key whose step is
// ≤ maxStep.
func (at *AggregatorRoTx) DebugGetLatestFromDBUpToStep(domain kv.Domain, key []byte, maxStep kv.Step, tx kv.Tx) ([]byte, kv.Step, bool, error) {
	return at.d[domain].getLatestFromDb(key, tx, maxStep)
}

func (at *AggregatorRoTx) DebugDBRows(domain kv.Domain, key []byte, tx kv.Tx) ([]DomainDBRow, error) {
	return at.d[domain].DebugDBRows(tx, key)
}

func (at *AggregatorRoTx) DebugGetLatestFromFiles(domain kv.Domain, k []byte, maxTxNum uint64) (v []byte, found bool, fileStartTxNum uint64, fileEndTxNum uint64, err error) {
	v, found, fileStartTxNum, fileEndTxNum, err = at.d[domain].debugGetLatestFromFiles(k, maxTxNum)
	if domain == kv.CommitmentDomain && found {
		v, err = at.replaceShortenedKeysInBranch(k, branch.BranchData(v), fileStartTxNum, fileEndTxNum)
	}
	return
}

// DebugGetLatestFromFilesUpToStep returns the latest file-side value
// whose containing file's end step is ≤ maxStep. Used by admin
// SetHead mode B to find a commitment baseline at-or-before toBlock's
// step boundary without going through GetAsOf (which can't time-travel
// on the commitment domain — Hist.HistoryDisabled=true).
//
// Returns the value, the file's end step, found, error.
func (at *AggregatorRoTx) DebugGetLatestFromFilesUpToStep(domain kv.Domain, k []byte, maxStep kv.Step) (v []byte, fileEndStep kv.Step, found bool, err error) {
	v, found, fileEndStep, err = at.d[domain].getLatestFromFilesUpToStep(k, maxStep)
	if !found || err != nil {
		return
	}
	if domain == kv.CommitmentDomain {
		fileEndTxNum := uint64(fileEndStep) * at.StepSize()
		var fileStartTxNum uint64
		for _, v := range slices.Backward(at.d[domain].files) {
			if v.endTxNum == fileEndTxNum {
				fileStartTxNum = v.startTxNum
				break
			}
		}
		v, err = at.replaceShortenedKeysInBranch(k, branch.BranchData(v), fileStartTxNum, fileEndTxNum)
	}
	return
}

func (at *AggregatorRoTx) DebugTraceKey(ctx context.Context, domain kv.Domain, key []byte, fromTxNum uint64, toTxNum uint64, tx kv.Tx) (stream.U64V, error) {
	if at.d[domain].d.HistoryDisabled {
		return nil, fmt.Errorf("domain %s has history disabled; can't do TraceKey", domain)
	}
	return at.d[domain].TraceKey(ctx, key, fromTxNum, toTxNum, tx)
}

// UnwindDomains is the per-domain changeset-replay unwind path used by
// the canonical (changeset-window) unwind: for each domain it writes
// the supplied diff back into the writable shadow. Distinct from
// (a *Aggregator).Unwind(txN), which is the aggregator-lifetime cache
// invalidation step both unwind paths converge through.
func (at *AggregatorRoTx) UnwindDomains(ctx context.Context, tx kv.RwTx, txNumUnwindTo uint64, changeset *[kv.DomainLen][]kv.DomainEntryDiff) error {
	logEvery := time.NewTicker(30 * time.Second)
	defer logEvery.Stop()

	for idx, d := range at.d {
		var expandBranch func([]byte, branch.BranchData, uint64, uint64) (branch.BranchData, error)
		if kv.Domain(idx) == kv.CommitmentDomain {
			expandBranch = at.replaceShortenedKeysInBranch
		}
		if err := d.unwind(ctx, tx, txNumUnwindTo, changeset[idx], expandBranch); err != nil {
			return err
		}
	}
	for _, ii := range at.standaloneIIs() {
		if err := ii.unwind(ctx, tx, txNumUnwindTo, math.MaxUint64, math.MaxUint64, logEvery, true); err != nil {
			return err
		}
	}
	return nil
}

// --- Domain part END ---

func (at *AggregatorRoTx) MadvNormal() *AggregatorRoTx {
	if at == nil || at.a == nil {
		return at
	}
	for _, d := range at.d {
		d.files.MadvNormal()
		d.ht.files.MadvNormal()
		d.ht.iit.files.MadvNormal()
	}
	for _, ii := range at.standaloneIIs() {
		ii.files.MadvNormal()
	}
	return at
}

func (at *AggregatorRoTx) DisableReadAhead() {
	if at == nil || at.a == nil {
		return
	}
	for _, d := range at.d {
		d.files.DisableReadAhead()
		d.ht.files.DisableReadAhead()
		d.ht.iit.files.DisableReadAhead()
	}
	for _, ii := range at.standaloneIIs() {
		ii.files.DisableReadAhead()
	}
}

func (a *Aggregator) MadvNormal() *Aggregator {
	a.dirtyFilesLock.Lock()
	defer a.dirtyFilesLock.Unlock()
	for _, d := range a.d {
		d.dirtyFiles.MadvNormal()
		d.History.dirtyFiles.MadvNormal()
		d.History.InvertedIndex.dirtyFiles.MadvNormal()
	}
	for _, ii := range a.standaloneIIs() {
		ii.dirtyFiles.MadvNormal()
	}
	return a
}

func (a *Aggregator) DisableReadAhead() {
	a.dirtyFilesLock.Lock()
	defer a.dirtyFilesLock.Unlock()
	for _, d := range a.d {
		d.dirtyFiles.DisableReadAhead()
		d.History.dirtyFiles.DisableReadAhead()
		d.History.InvertedIndex.dirtyFiles.DisableReadAhead()
	}
	for _, ii := range a.standaloneIIs() {
		ii.dirtyFiles.DisableReadAhead()
	}
}

func (at *AggregatorRoTx) Close() {
	if at == nil || at.a == nil { // invariant: it's safe to call Close multiple times
		return
	}
	a := at.a
	a.leakDetector.Del(at._leakID)
	at.a = nil

	for _, d := range at.d {
		if d != nil {
			d.Close()
		}
	}
	for _, ii := range at.standaloneIIs() {
		ii.Close()
	}
	for _, fi := range at.substitutes {
		fi.closeFiles()
	}
	at.substitutes = nil

	if at.visible != nil {
		a.releaseVisibleFiles(at.visible)
		at.visible = nil
	}
	at.d, at.iis = [kv.DomainLen]*DomainRoTx{}, [kv.StandaloneIdxLen]*InvertedIndexRoTx{}
	*at.arena = aggRoTxArena{}
	aggRoTxArenas.Put(at.arena)
	at.arena = nil
}

func lastIdInDB(db kv.RoDB, domain *Domain) (lstInDb kv.Step) {
	if err := db.View(context.Background(), func(tx kv.Tx) error {
		if domain.HistoryDisabled {
			lstInDb = domain.maxStepInDBNoHistory(tx)
		} else {
			lstInDb = domain.maxStepInDB(tx)
		}
		return nil
	}); err != nil {
		log.Warn("[snapshots] lastIdInDB", "history", domain.HistoryDisabled, "err", err)
	}
	return lstInDb
}

// retentionEntities pairs every entity that answers to a retention frontier with the
// cutoff that applies to it. Values files are never retired, so only histories and the
// standalone indexes appear; a history and its index share one entity.
func (a *Aggregator) retentionEntities(cutoffs kv.RetireCutoffs) map[*InvertedIndex]uint64 {
	out := make(map[*InvertedIndex]uint64, len(a.d)+len(a.iis))
	for id, d := range a.d {
		if d == nil || d.History == nil {
			continue
		}
		txNum := cutoffs.Default
		if perDomain, ok := cutoffs.PerDomain[kv.Domain(id)]; ok {
			txNum = perDomain
		}
		out[d.History.InvertedIndex] = txNum
	}
	for _, ii := range a.standaloneIIs() {
		if ii != nil {
			out[ii] = cutoffs.Default
		}
	}
	return out
}

// SetReadFrontier tells each entity where its retention policy reads from, in the same
// cutoffs Retire is driven by, and records it so a restart reads from the same place. A
// node holds ranges it never reads from — that is what makes the archive work — so a file
// below the frontier is a remnant for the retire pass to collect, not a member of the
// listing the view's cap is computed from.
func (a *Aggregator) SetReadFrontier(tx kv.RwTx, cutoffs kv.RetireCutoffs) error {
	entities := a.retentionEntities(cutoffs)
	frontiers := make(map[*InvertedIndex]uint64, len(entities))
	for ii, txNum := range entities {
		recorded, err := GetReadFrontier(tx, ii.FilenameBase)
		if err != nil {
			return err
		}
		frontier := ii.stepFloor(txNum)
		switch {
		case frontier == 0:
			// A policy that retires nothing has no frontier. Forgetting the record is how a
			// node that has gone back to keeping everything stops being held at a boundary
			// it no longer keeps — and the range retirement already took then reads as the
			// hole it is for such a node.
			if recorded != 0 {
				if err := ClearReadFrontier(tx, ii.FilenameBase); err != nil {
					return err
				}
			}
		case frontier > recorded:
			// Retirement is irreversible, so this is the only direction the record moves. A
			// rewind lowers what the policy asks for and must not lower what the node reads
			// from, or it re-admits members that are gone.
			if err := SaveReadFrontier(tx, ii.FilenameBase, frontier); err != nil {
				return err
			}
		default:
			frontier = recorded
		}
		frontiers[ii] = frontier
	}
	a.applyReadFrontiers(frontiers)
	return nil
}

// applyReadFrontiers publishes frontiers the caller has already resolved against the
// record. Separated from the resolving so no database work happens under dirtyFilesLock:
// a temporal view releases its files on rollback, which takes that same lock.
func (a *Aggregator) applyReadFrontiers(frontiers map[*InvertedIndex]uint64) {
	a.dirtyFilesLock.Lock()
	defer a.dirtyFilesLock.Unlock()

	moved := false
	for ii, frontier := range frontiers {
		moved = ii.setReadFrontier(frontier) || moved
	}
	if moved {
		a.recalcVisibleFiles(nil)
	}
}

// loadReadFrontiers restores the recorded frontiers, so every process reads from where
// retirement left the files rather than from wherever its own progress happens to be.
// Reads the records first and applies them after: a temporal view releases its files on
// rollback, which takes dirtyFilesLock, so the read cannot happen under it.
func (a *Aggregator) loadReadFrontiers(db kv.RoDB) error {
	if db == nil {
		return nil
	}
	entities := a.retentionEntities(kv.RetireCutoffs{})
	recorded := make(map[*InvertedIndex]uint64, len(entities))
	if err := db.View(context.Background(), func(tx kv.Tx) error {
		for ii := range entities {
			frontier, err := GetReadFrontier(tx, ii.FilenameBase)
			if err != nil {
				return err
			}
			recorded[ii] = frontier
		}
		return nil
	}); err != nil {
		return err
	}

	a.applyReadFrontiers(recorded)
	return nil
}

// VisibleGap reports where the published view stops, where the files end, and
// which list stopped the view. visibleEnd below filesEnd means the files hold
// state no read can reach.
func (a *Aggregator) VisibleGap() (visibleEnd, filesEnd uint64, stoppedBy string) {
	v := a.visible.Load()
	if v == nil {
		return 0, 0, ""
	}
	return v.visibleEnd, v.filesEnd, v.stoppedBy
}

// CheckExecutable reports why execution must not run on this datadir. A gap
// between the files and the DB means a read cannot reach where the DB was
// pruned to, so a commitment computed from that view disagrees with the block's
// own root and a valid block is rejected as invalid. The fault is in the
// datadir, so it has to surface as one.
//
// Unlike the check on reopen, this one belongs to a phase that is never
// mid-flight: an unwind reopening its files may legitimately see a gap, but
// execution reading through one cannot.
func (a *Aggregator) CheckExecutable(tx kv.Tx) error {
	if a.skipFilesDBGapCheck {
		return nil
	}
	at := a.BeginFilesRo()
	defer at.Close()
	err := at.CheckFilesDBGap(tx)
	if err == nil {
		// A whole DB says nothing about whether a read reaches the files: the view
		// can stop below them on its own, and execution through that computes from
		// a stale view just the same.
		err = at.AssertFilesGap()
	}
	if err == nil {
		return nil
	}
	if visibleEnd, filesEnd, stoppedBy := a.VisibleGap(); stoppedBy != "" {
		return fmt.Errorf("%w; reads stop at txNum %d while files end at %d, held there by %s",
			err, visibleEnd, filesEnd, stoppedBy)
	}
	return err
}
