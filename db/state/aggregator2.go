package state

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/erigontech/erigon/common/estimate"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/config3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/commitment/commitmentdb"
)

// AggOpts is an Aggregator builder and contains only runtime-changeable configs (which may vary between Erigon nodes)
type AggOpts struct { //nolint:gocritic
	dirs                            datadir.Dirs
	logger                          log.Logger
	stepSize                        uint64 // != 0 mean override erigondb.toml settings
	stepsInFrozenFile               uint64 // != 0 mean override erigondb.toml settings
	erigondbDomainStepsInFrozenFile uint64
	referencesInCommitmentBranches  *bool // nil = leave global schema default untouched
	frozenAtTxNum                   map[string]uint64

	genSaltIfNeed         bool
	sanityOldNaming       bool // prevent start directory with old file names
	disableFsync          bool // for tests speed
	disableBranchCache    bool // for one-shot aggregators with no cross-block reuse (e.g. genesis)
	skipFilesDBGapCheck   bool
	skipPBinStateDBCheck  bool
	ownCommitmentStopFile bool
	// disableInterDomainDeps drops the accounts/storage -> commitment alignment for a
	// directory that holds state files and no commitment yet, which is what the
	// commitment rebuild reads from. Left on, every state file is invisible there.
	disableInterDomainDeps         bool
	buildsMissedAccessorsAfterOpen bool
	btIndexInMem                   bool // see BtIndexInMem
}

func New(dirs datadir.Dirs) AggOpts { //nolint:gocritic
	return AggOpts{ // Defaults
		logger:          log.Root(),
		dirs:            dirs,
		genSaltIfNeed:   false,
		sanityOldNaming: false,
		disableFsync:    false,
	}
}

func NewPBTStateAggregator(dirs datadir.Dirs, settings *ErigonDBSettings, logger log.Logger) AggOpts {
	opts := New(dirs).Logger(logger).SkipFilesDBGapCheck().SkipPBinStateDBCheck().DisableInterDomainDeps()
	if settings != nil {
		opts = opts.WithErigonDBSettings(settings)
	}
	return opts
}

func NewTest(dirs datadir.Dirs) AggOpts { //nolint:gocritic
	return New(dirs).DisableFsync().GenSaltIfNeed(true).StepSize(config3.DefaultStepSize).StepsInFrozenFile(config3.DefaultStepsInFrozenFile)
}

func (opts AggOpts) Open(ctx context.Context) (*Aggregator, error) { //nolint:gocritic
	// TODO: rename `OpenFolder` to `ReopenFolder`
	if opts.sanityOldNaming {
		if err := CheckExecResetDone(opts.dirs); err != nil {
			return nil, err
		}
		if err := CheckSnapshotsCompatibility(opts.dirs); err != nil {
			return nil, err
		}
	}

	salt, err := getStateIndicesSalt(opts.dirs, opts.genSaltIfNeed, opts.disableFsync, opts.logger)
	if err != nil {
		return nil, err
	}

	a, err := newAggregator(ctx, opts.dirs, opts.logger)
	if err != nil {
		return nil, err
	}

	a.stepSize.Store(opts.stepSize)
	a.stepsInFrozenFile.Store(opts.stepsInFrozenFile)
	a.erigondbDomainStepsInFrozenFile = opts.erigondbDomainStepsInFrozenFile

	a.branchCacheDisabled = opts.disableBranchCache
	a.disableFsync = opts.disableFsync
	a.skipFilesDBGapCheck = opts.skipFilesDBGapCheck
	a.skipPBinStateDBCheck = opts.skipPBinStateDBCheck
	a.ownCommitmentStopFile = opts.ownCommitmentStopFile
	a.buildsMissedAccessorsAfterOpen = opts.buildsMissedAccessorsAfterOpen

	a.savedSalt = salt

	if opts.referencesInCommitmentBranches != nil {
		a.applyReferencesInCommitmentBranches(*opts.referencesInCommitmentBranches)
	}
	if opts.frozenAtTxNum != nil {
		a.setFrozenAtTxNums(opts.frozenAtTxNum)
	}

	if err := a.ConfigureDomains(); err != nil {
		return nil, err
	}
	// After ConfigureDomains, which is what registers the dependencies, and before
	// OpenFolder, which is what first reads them.
	if opts.disableInterDomainDeps && a.checker != nil {
		a.checker.DisableInterDomain()
	}
	if opts.btIndexInMem {
		budget := newBtInMemBudget(estimate.TotalMemory())
		for _, d := range a.d {
			if d != nil {
				d.btBudget = budget
			}
		}
	}

	return a, nil
}

func (opts AggOpts) MustOpen(ctx context.Context) *Aggregator { //nolint:gocritic
	agg, err := opts.Open(ctx)
	if err != nil {
		panic(fmt.Errorf("fail to open mdbx: %w", err))
	}
	return agg
}

// Setters

func (opts AggOpts) StepSize(s uint64) AggOpts { opts.stepSize = s; return opts } //nolint:gocritic

func (opts AggOpts) StepsInFrozenFile(steps uint64) AggOpts { //nolint:gocritic
	opts.stepsInFrozenFile = steps
	return opts
}

// ErigondbDomainStepsInFrozenFile sets the domain-only cap override (see
// Aggregator.erigondbDomainStepsInFrozenFile). 0 clears the override;
// config3.UnboundedDomainMerge disables the cap; any other value replaces stepsInFrozenFile
// for domain merges only.
func (opts AggOpts) ErigondbDomainStepsInFrozenFile(steps uint64) AggOpts { //nolint:gocritic
	opts.erigondbDomainStepsInFrozenFile = steps
	return opts
}
func (opts AggOpts) GenSaltIfNeed(v bool) AggOpts { opts.genSaltIfNeed = v; return opts }   //nolint:gocritic
func (opts AggOpts) Logger(l log.Logger) AggOpts  { opts.logger = l; return opts }          //nolint:gocritic
func (opts AggOpts) DisableFsync() AggOpts        { opts.disableFsync = true; return opts } //nolint:gocritic

func (opts AggOpts) SkipFilesDBGapCheck() AggOpts  { opts.skipFilesDBGapCheck = true; return opts }  //nolint:gocritic
func (opts AggOpts) SkipPBinStateDBCheck() AggOpts { opts.skipPBinStateDBCheck = true; return opts } //nolint:gocritic

func (opts AggOpts) OwnCommitmentStopFile() AggOpts { opts.ownCommitmentStopFile = true; return opts } //nolint:gocritic

func (opts AggOpts) DisableInterDomainDeps() AggOpts { //nolint:gocritic
	opts.disableInterDomainDeps = true
	return opts
}

// BuildsMissedAccessorsAfterOpen defers the files/DB gap check while accessors are missing: the caller runs BuildMissedAccessors, which checks after the build.
func (opts AggOpts) BuildsMissedAccessorsAfterOpen() AggOpts { //nolint:gocritic
	opts.buildsMissedAccessorsAfterOpen = true
	return opts
}

func (opts AggOpts) DisableBranchCache() AggOpts { //nolint:gocritic
	opts.disableBranchCache = true
	return opts
}

// BtIndexInMem lets the domains read state .bt files into memory when the node has room for them (see
// readBtIndexInMem). Only the process that executes blocks gains from it; other processes on the same
// datadir would hold their own copies.
func (opts AggOpts) BtIndexInMem() AggOpts { //nolint:gocritic
	opts.btIndexInMem = true
	return opts
}

func (opts AggOpts) SanityOldNaming() AggOpts { //nolint:gocritic
	opts.sanityOldNaming = true
	return opts
}

// WithErigonDBSettings assigns pre-resolved DB settings.
func (opts AggOpts) WithErigonDBSettings(s *ErigonDBSettings) AggOpts { //nolint:gocritic
	opts.stepSize = s.StepSize
	opts.stepsInFrozenFile = s.StepsInFrozenFile
	refs := s.RefsInCommitmentBranches()
	opts.referencesInCommitmentBranches = &refs
	opts.frozenAtTxNum = maps.Clone(s.FrozenAtTxNum)
	return opts
}

type workersCfg struct {
	mu              sync.Mutex
	editLocks       int // >0 while background build/merge pins config
	merge           int // usually 1
	collateAndBuild int
	pending         []func() // requests that arrived while pinned
}

func (w *workersCfg) getMerge() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.merge
}

func (w *workersCfg) setMerge(n int) {
	w.trySet(func() { w.merge = n })
}

func (w *workersCfg) getCollateAndBuild() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.collateAndBuild
}

func (w *workersCfg) setCollateAndBuild(n int) {
	w.trySet(func() { w.collateAndBuild = n })
}

// trySet runs fn under mu, or queues it for the last unlockEditing while a background op pins
// the config: dropping the request loses it for the process — a restart merges before any preset.
func (w *workersCfg) trySet(fn func()) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.editLocks > 0 {
		w.pending = append(w.pending, fn)
		return
	}
	fn()
}

// lockEditing is reentrant: overlapping build/merge ops each hold a lock, and
// editing stays disabled until the last one releases it.
func (w *workersCfg) lockEditing() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.editLocks++
}

func (w *workersCfg) unlockEditing() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.editLocks > 0 {
		w.editLocks--
	}
	if w.editLocks != 0 {
		return
	}
	for _, fn := range w.pending {
		fn()
	}
	w.pending = nil
}

func CheckMixedCommitmentFiles(d datadir.Dirs) error {
	domainLegacy, domainV3, err := commitmentFileNames(d.SnapDomain)
	if err != nil {
		return err
	}
	historyLegacy, historyV3, err := commitmentFileNames(d.SnapHistory)
	if err != nil {
		return err
	}
	switch {
	case domainLegacy != "" && domainV3 != "":
		return mixedCommitmentError(domainLegacy, domainV3, statecfg.MixedCommitmentAdvice)
	case historyLegacy != "" && historyV3 != "":
		return mixedCommitmentError(historyLegacy, historyV3, statecfg.MixedCommitmentAdvice)
	case domainLegacy != "" && historyV3 != "":
		return mixedCommitmentError(domainLegacy, historyV3, "finish the conversion with `integration commitment convert --v3 --no-history`, or "+statecfg.MixedCommitmentAdvice)
	case domainV3 != "" && historyLegacy != "":
		return mixedCommitmentError(historyLegacy, domainV3, statecfg.MixedCommitmentAdvice)
	}
	return nil
}

// CheckChaindataSchema refuses a chaindata whose domain values still have the old keys.
func CheckChaindataSchema(db kv.RoDB) error {
	if !kv.HasLegacyDomainVals(db) {
		return nil
	}
	return fmt.Errorf("%s has an older DB schema: start Erigon once to upgrade it to %d.%d", db.Path(), kv.DBSchemaVersion.Major, kv.DBSchemaVersion.Minor)
}

func CheckChaindataTrie(ctx context.Context, db kv.RoDB, d datadir.Dirs) error {
	if err := CheckChaindataSchema(db); err != nil {
		return err
	}
	v3 := statecfg.ExperimentalCommitmentV3
	ownKey, otherKey := commitment.KeyCommitmentState, commitment.KeyCommitmentV3State
	if v3 {
		ownKey, otherKey = otherKey, ownKey
	}
	var ownFound, otherFound bool
	if err := db.View(ctx, func(tx kv.Tx) (err error) {
		c, err := tx.Cursor(kv.TblCommitmentVals)
		if err != nil {
			return err
		}
		defer c.Close()
		if _, _, otherFound, err = seekVals(c, nil, otherKey, 0, kv.NoStepBound); err != nil || !otherFound {
			return err
		}
		_, _, ownFound, err = seekVals(c, nil, ownKey, 0, kv.NoStepBound)
		return err
	}); err != nil || !otherFound {
		return err
	}
	if err := CheckExecResetDone(d); err != nil {
		return err
	}
	filesV3, filesFound, err := CommitmentV3OfFiles(d)
	if err != nil {
		return err
	}
	mismatch, selected, selectHeld := commitmentdb.OtherTrieMismatch(v3)
	path := db.Path()
	if filesFound && filesV3 != v3 {
		msg := fmt.Sprintf("chaindata %s and the commitment files hold %s: %s", path, mismatch, selectHeld)
		if v3 {
			msg += ", or convert the files with `integration commitment convert --v3` and run `integration stage_exec --reset`"
		}
		return errors.New(msg)
	}
	msg := fmt.Sprintf("chaindata %s holds %s: to run with the %s trie, either run `integration stage_exec --reset` or remove chaindata (`rm -rf '%s'`)", path, mismatch, selected, strings.ReplaceAll(path, "'", `'\''`))
	if !filesFound && !ownFound {
		msg += "; or " + selectHeld
	}
	return errors.New(msg)
}

func CommitmentV3OfFiles(d datadir.Dirs) (v3, found bool, err error) {
	for _, dirPath := range []string{d.SnapDomain, d.SnapHistory} {
		legacyName, v3Name, err := commitmentFileNames(dirPath)
		if err != nil {
			return false, false, err
		}
		if v3Name != "" {
			return true, true, nil
		}
		found = found || legacyName != ""
	}
	return false, found, nil
}

func checkCommitmentFileTrie(name string, major uint64) error {
	if statecfg.Schema.CommitmentDomain.CommitmentV3Records && major < 3 {
		return fmt.Errorf("commitment file %s is legacy (v%d) but commitment v3 is enabled; "+
			"convert the datadir with `integration commitment convert --v3`, "+
			"or roll back an interrupted conversion with `integration commitment convert --restore`; "+rebuildV3Advice+
			"; to keep the legacy commitment trie, run erigon with --experimental.commitment-v3=false (other tools: ERIGON_COMMITMENT_V3=false)", name, major)
	}
	if !statecfg.ExperimentalCommitmentV3 && major >= 3 {
		return fmt.Errorf("commitment file %s requires commitment v3; run erigon with --experimental.commitment-v3 (other tools: ERIGON_COMMITMENT_V3=true), "+
			"or roll back an interrupted conversion with `integration commitment convert --restore`", name)
	}
	return nil
}

func CheckSnapshotsCompatibility(d datadir.Dirs) error {
	if err := CheckMixedCommitmentFiles(d); err != nil {
		return err
	}
	for _, dirPath := range []string{d.SnapDomain, d.SnapHistory} {
		err := forEachCommitmentDataFile(dirPath, checkCommitmentFileTrie)
		if err != nil {
			return err
		}
	}
	return CheckSnapshotFileVersions(d)
}

func CheckSnapshotFileVersions(d datadir.Dirs) error {
	for _, dirPath := range d.VersionedDirs() {
		err := filepath.WalkDir(dirPath, func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				if os.IsNotExist(err) { // skip magically disappeared files
					return nil
				}
				return err
			}
			if entry.IsDir() {
				return nil
			}

			name := entry.Name()
			if strings.HasPrefix(name, "v1-") {
				return errors.New("the datadir has bad snapshot files or they are " +
					"incompatible with the current erigon version. If you want to upgrade from an" +
					"older version, you may run the following to rename files to the " +
					"new version: `erigon snapshots update-to-new-ver-format`")
			}
			fileInfo, _, _ := snaptype.ParseFileName("", name)

			currentFileVersion := fileInfo.Version

			msVs, ok := statecfg.SchemeMinSupportedVersions[fileInfo.TypeString]
			if !ok {
				return nil
			}
			requiredVersion, ok := msVs[fileInfo.Ext]
			if !ok {
				return nil
			}

			if currentFileVersion.Major < requiredVersion.Major {
				return fmt.Errorf("snapshot file major version mismatch for file %s, "+
					" requiredVersion: %d, currentVersion: %d"+
					" You may want to downgrade to an older version (not older than 3.1)",
					fileInfo.Name(), requiredVersion.Major, currentFileVersion.Major)
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}
