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
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"

	mdbx2 "github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/kv/prune"
	"github.com/erigontech/erigon/db/mvcc"
	"github.com/erigontech/erigon/execution/commitment/v2/branch"
	"github.com/erigontech/erigon/execution/commitment/v2/branchcache"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/background"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/estimate"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/mmap"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/datastruct/btindex"
	"github.com/erigontech/erigon/db/datastruct/existence"
	"github.com/erigontech/erigon/db/etl"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/db/kv/stream"
	"github.com/erigontech/erigon/db/recsplit"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/diagnostics/metrics"
)

var (
	asserts          = dbg.EnvBool("AGG_ASSERTS", false)
	traceFileLife    = dbg.EnvString("AGG_TRACE_FILE_LIFE", "")
	traceGetAsOf     = dbg.EnvString("AGG_TRACE_GET_AS_OF", "")
	tracePutWithPrev = dbg.EnvString("AGG_TRACE_PUT_WITH_PREV", "")
)
var traceGetLatest, _ = kv.String2Domain(dbg.EnvString("AGG_TRACE_GET_LATEST", ""))

// Domain is a part of the state (examples are Accounts, Storage, Code)
// Domain should not have any go routines or locks
//
// Data-Existence in .kv vs .v files:
//  1. key doesn’t exist, then create: .kv - yes, .v - yes
//  2. acc exists, then update/delete: .kv - yes, .v - yes
//  3. acc doesn’t exist, then delete: .kv - no,  .v - no
type Domain struct {
	statecfg.DomainCfg // keep it above *History to avoid unexpected shadowing
	*History

	// Schema:
	//  - .kv - key -> value
	//  - .bt - key -> offset index
	//  - .kvei - key -> existence (bloom filter)

	// dirtyFiles - list of ALL files - including: un-indexed-yet, garbage, merged-into-bigger-one, ...
	// thread-safe, but maybe need 1 RWLock for all trees in Aggregator
	//
	// The visible view (derivative of dirtyFiles, without garbage: no `canDelete=true`,
	// no overlaps, no un-indexed files) is computed by Aggregator into an immutable
	// domainVisible snapshot and published atomically via Aggregator.visible.
	// BeginFilesRo opens readers against that snapshot in zero-copy way.
	dirtyFiles *DirtyFiles

	checker *DependencyIntegrityChecker

	// Long-lived commitment-branch cache; non-nil only on the commitment domain.
	branchCache *branchcache.BranchCache
	// Adaptive pin controller, co-located with branchCache so pin residency ages
	// by block-access recency across all SharedDomains rather than per-SD.
	adaptivePinController *branchcache.AdaptivePinController

	// _testBuildAccessorHook - test-only: called with the recsplit and decompressor
	// before the build loop in buildHashMapAccessor.
	_testBuildAccessorHook func(rs *recsplit.RecSplit, data *seg.Decompressor)

	btBudget *btInMemBudget // set by AggOpts.BtIndexInMem, shared by the aggregator's domains
	// DOMAIN_BT_MEM and DOMAIN_BT_MMAP as read at start, kept per domain so tests can clear them locally.
	btForceInMem, btForceMmap []string
}

type domainVisible struct {
	files visibleFiles
	name  kv.Domain
}

func NewDomain(cfg statecfg.DomainCfg, stepSize, stepsInFrozenFile uint64, dirs datadir.Dirs, logger log.Logger) (*Domain, error) {
	if dirs.SnapDomain == "" {
		panic("assert: empty `dirs`")
	}
	if cfg.Hist.IiCfg.FilenameBase == "" {
		panic("assert: emtpy `filenameBase`" + cfg.Name.String())
	}

	d := &Domain{
		DomainCfg:    cfg,
		dirtyFiles:   newDirtyFiles(),
		btForceInMem: domainBtForceInMem,
		btForceMmap:  domainBtForceMmap,
	}

	var err error
	if d.History, err = NewHistory(cfg.Hist, stepSize, stepsInFrozenFile, dirs, logger); err != nil {
		return nil, err
	}

	if d.FileVersion.DataKV.IsZero() {
		panic(fmt.Errorf("assert: forgot to set version of %s", d.Name))
	}
	if d.Accessors.Has(statecfg.AccessorBTree) && d.FileVersion.AccessorBT.IsZero() {
		panic(fmt.Errorf("assert: forgot to set version of %s", d.Name))
	}
	if d.Accessors.Has(statecfg.AccessorHashMap) && d.FileVersion.AccessorKVI.IsZero() {
		panic(fmt.Errorf("assert: forgot to set version of %s", d.Name))
	}
	if d.Accessors.Has(statecfg.AccessorExistence) && d.FileVersion.AccessorKVEI.IsZero() {
		panic(fmt.Errorf("assert: forgot to set version of %s", d.Name))
	}

	return d, nil
}

func (d *Domain) SetChecker(checker *DependencyIntegrityChecker) {
	d.checker = checker
}

// BranchCache returns the long-lived commitment-trie branch cache attached
// to this domain. Non-nil only on the commitment domain. Lifetime is the
// owning Aggregator's lifetime.
func (d *Domain) BranchCache() *branchcache.BranchCache {
	return d.branchCache
}

// AdaptivePinController returns the aggregator-lifetime pin controller
// co-located with BranchCache. Non-nil only on the commitment domain.
func (d *Domain) AdaptivePinController() *branchcache.AdaptivePinController {
	return d.adaptivePinController
}

func (d *Domain) kvWriteVersion() version.Version {
	return d.DomainCfg.KVVersion()
}

func (d *Domain) kvNewFilePath(fromStep, toStep kv.Step) string {
	return d.kvNewFilePathIn("", fromStep, toStep)
}

func (d *Domain) kviAccessorNewFilePath(fromStep, toStep kv.Step) string {
	return d.kviAccessorNewFilePathIn("", fromStep, toStep)
}

func (d *Domain) kvExistenceIdxNewFilePath(fromStep, toStep kv.Step) string {
	return d.kvExistenceIdxNewFilePathIn("", fromStep, toStep)
}

func (d *Domain) kvBtAccessorNewFilePath(fromStep, toStep kv.Step) string {
	return d.kvBtAccessorNewFilePathIn("", fromStep, toStep)
}

// *In variants accept an explicit base directory; "" falls back to d.dirs.SnapDomain.
func (d *Domain) kvNewFilePathIn(baseDir string, fromStep, toStep kv.Step) string {
	if baseDir == "" {
		baseDir = d.dirs.SnapDomain
	}
	return filepath.Join(baseDir, fmt.Sprintf("%s-%s.%d-%d.kv", d.kvWriteVersion().String(), d.FilenameBase, fromStep, toStep))
}

// kvNewFilePathV4 builds a v4.0 raw-txnum-named .kv path — used by
// mode-C unwind's boundary-step truncate emit, where the file's
// endTxNum is typically mid-step (lastTxN+1) and the legacy step-
// indexed naming can't express that honestly. Caller supplies raw
// txnum boundaries.
func (d *Domain) kvNewFilePathV4(fromTxN, toTxN uint64) string {
	return filepath.Join(d.dirs.SnapDomain, fmt.Sprintf("%s-%s.%d-%d.kv", version.V4_0.String(), d.FilenameBase, fromTxN, toTxN))
}

func (d *Domain) kviAccessorNewFilePathIn(baseDir string, fromStep, toStep kv.Step) string {
	if baseDir == "" {
		baseDir = d.dirs.SnapDomain
	}
	return filepath.Join(baseDir, fmt.Sprintf("%s-%s.%d-%d.kvi", d.FileVersion.AccessorKVI.String(), d.FilenameBase, fromStep, toStep))
}

func (d *Domain) kvExistenceIdxNewFilePathIn(baseDir string, fromStep, toStep kv.Step) string {
	if baseDir == "" {
		baseDir = d.dirs.SnapDomain
	}
	return filepath.Join(baseDir, fmt.Sprintf("%s-%s.%d-%d.kvei", d.FileVersion.AccessorKVEI.String(), d.FilenameBase, fromStep, toStep))
}

func (d *Domain) kvBtAccessorNewFilePathIn(baseDir string, fromStep, toStep kv.Step) string {
	if baseDir == "" {
		baseDir = d.dirs.SnapDomain
	}
	return filepath.Join(baseDir, fmt.Sprintf("%s-%s.%d-%d.bt", d.FileVersion.AccessorBT.String(), d.FilenameBase, fromStep, toStep))
}

// v4 raw-txnum-named accessor destinations. BuildMissedAccessors uses
// these when the source .kv item is a v4 (isRawTxNItem == true) so the
// accessor filename tracks the .kv's raw-txN coordinates rather than
// truncating them to a step-form name that wouldn't match.
func (d *Domain) kviAccessorNewFilePathV4(fromTxN, toTxN uint64) string {
	return filepath.Join(d.dirs.SnapDomain, fmt.Sprintf("%s-%s.%d-%d.kvi", version.V4_0.String(), d.FilenameBase, fromTxN, toTxN))
}

func (d *Domain) kvExistenceIdxNewFilePathV4(fromTxN, toTxN uint64) string {
	return filepath.Join(d.dirs.SnapDomain, fmt.Sprintf("%s-%s.%d-%d.kvei", version.V4_0.String(), d.FilenameBase, fromTxN, toTxN))
}

func (d *Domain) kvBtAccessorNewFilePathV4(fromTxN, toTxN uint64) string {
	return filepath.Join(d.dirs.SnapDomain, fmt.Sprintf("%s-%s.%d-%d.bt", version.V4_0.String(), d.FilenameBase, fromTxN, toTxN))
}

// kvBtAccessorPathForItem returns the .bt destination path for a
// specific FilesItem — v4 form for raw-txN items, legacy step form
// otherwise. Sibling of kvFileNameMaskForItem on the write side.
func (d *Domain) kvBtAccessorPathForItem(item *FilesItem) string {
	if item.IsRawTxN(d.stepSize) {
		return d.kvBtAccessorNewFilePathV4(item.startTxNum, item.endTxNum)
	}
	fromStep, toStep := item.StepRange(d.stepSize)
	return d.kvBtAccessorNewFilePath(fromStep, toStep)
}

// kvExistenceIdxPathForItem — sibling of kvBtAccessorPathForItem for .kvei.
func (d *Domain) kvExistenceIdxPathForItem(item *FilesItem) string {
	if item.IsRawTxN(d.stepSize) {
		return d.kvExistenceIdxNewFilePathV4(item.startTxNum, item.endTxNum)
	}
	fromStep, toStep := item.StepRange(d.stepSize)
	return d.kvExistenceIdxNewFilePath(fromStep, toStep)
}

// kviAccessorPathForItem — sibling of kvBtAccessorPathForItem for .kvi.
func (d *Domain) kviAccessorPathForItem(item *FilesItem) string {
	if item.IsRawTxN(d.stepSize) {
		return d.kviAccessorNewFilePathV4(item.startTxNum, item.endTxNum)
	}
	fromStep, toStep := item.StepRange(d.stepSize)
	return d.kviAccessorNewFilePath(fromStep, toStep)
}

var (
	domainExistenceForceInMem    = dbg.EnvStrings("DOMAIN_EXISTENCE_MEM", ",", nil)
	domainExistenceForceWillNeed = dbg.EnvStrings("DOMAIN_EXISTENCE_WILLNEED", ",", nil)
	domainExistenceForceNormal   = dbg.EnvStrings("DOMAIN_EXISTENCE_NORMAL", ",", nil)
	domainExistenceForceRandom   = dbg.EnvStrings("DOMAIN_EXISTENCE_RANDOM", ",", nil)

	domainBtForceInMem = dbg.EnvStrings("DOMAIN_BT_MEM", ",", nil)
	domainBtForceMmap  = dbg.EnvStrings("DOMAIN_BT_MMAP", ",", nil)
)

// btInMemMaxShare caps the .bt files read into memory at this fraction of the total memory.
const btInMemMaxShare = 10

// btInMemDefaultDomains are the domains whose .bt files the node reads into memory by default:
// the state that block execution reads at the chain tip.
var btInMemDefaultDomains = []string{kv.AccountsDomain.String(), kv.StorageDomain.String(), kv.CodeDomain.String()}

// btInMemBudget counts the bytes of .bt files a node holds in memory, against a share of its memory.
// One budget serves all domains of an aggregator, whose merges run together.
type btInMemBudget struct {
	limit int64

	mu       sync.Mutex
	resident int64                        // bytes of the open in-memory indexes it admitted
	retiring int64                        // part of resident whose indexes a merge replaces; freed when they close
	indexes  map[*btindex.BtIndex]*btSlot // admitted indexes still open
}

type btSlot struct {
	size     int64
	retiring bool
}

// newBtInMemBudget admits nothing below smallMemExistenceFilterTotal, where existence filters also leave the heap.
func newBtInMemBudget(totalMemory uint64) *btInMemBudget {
	if totalMemory < smallMemExistenceFilterTotal {
		return &btInMemBudget{}
	}
	return &btInMemBudget{limit: int64(totalMemory / btInMemMaxShare)}
}

// reserve admits size more bytes, not counting indexes that merges replace. A reader can keep replaced indexes
// open across several merges, so all resident bytes, replaced ones included, stay within twice the limit.
func (b *btInMemBudget) reserve(size int64) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.resident-b.retiring+size > b.limit || b.resident+size > 2*b.limit {
		return false
	}
	b.resident += size
	return true
}

// admit records an index opened with a reservation of size; closing it releases the reservation.
func (b *btInMemBudget) admit(bt *btindex.BtIndex, size int64) {
	b.mu.Lock()
	if b.indexes == nil {
		b.indexes = map[*btindex.BtIndex]*btSlot{}
	}
	b.indexes[bt] = &btSlot{size: size}
	b.mu.Unlock()
	bt.OnClose(func() { b.release(bt, size) })
}

// release frees a reservation; bt is nil when the open failed before admit.
func (b *btInMemBudget) release(bt *btindex.BtIndex, size int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if slot, ok := b.indexes[bt]; ok {
		if slot.retiring {
			b.retiring -= slot.size
		}
		delete(b.indexes, bt)
	}
	b.resident -= size
}

// setRetiring marks the admitted indexes among bts as replaced by a merge, or unmarks them after a failed one.
func (b *btInMemBudget) setRetiring(bts []*btindex.BtIndex, retiring bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, bt := range bts {
		if slot, ok := b.indexes[bt]; ok && slot.retiring != retiring {
			slot.retiring = retiring
			if retiring {
				b.retiring += slot.size
			} else {
				b.retiring -= slot.size
			}
		}
	}
}

// openBtIndex reads a .bt file into memory instead of mapping it, so state reads at the chain tip do not wait for
// index pages the page cache dropped, when DOMAIN_BT_MEM lists the domain, or for btInMemDefaultDomains while
// the budget admits it. DOMAIN_BT_MMAP keeps a domain mapped and wins over both.
func (d *Domain) openBtIndex(fPath string, r *seg.Reader) (*btindex.BtIndex, error) {
	name := d.Name.String()
	switch {
	case slices.Contains(d.btForceMmap, name):
	case slices.Contains(d.btForceInMem, name):
		return btindex.OpenBtreeIndexInMem(fPath, r)
	case d.btBudget != nil && slices.Contains(btInMemDefaultDomains, name):
		st, err := os.Stat(fPath) // follows symlinks, like the open does
		if err != nil || !d.btBudget.reserve(st.Size()) {
			break
		}
		bt, err := btindex.OpenBtreeIndexInMem(fPath, r)
		if err != nil {
			d.btBudget.release(nil, st.Size())
			return nil, err
		}
		d.btBudget.admit(bt, st.Size())
		return bt, nil
	}
	return btindex.OpenBtreeIndexWithDecompressor(fPath, r)
}

func (d *Domain) buildBtIndex(btPath, kveiPath string, r *seg.Reader, salt uint32, ps *background.ProgressSet) (*btindex.BtIndex, error) {
	if err := btindex.BuildBtreeIndexWithDecompressor(btPath, kveiPath, r, ps, d.dirs.Tmp, salt, d.logger, d.noFsync, d.Accessors); err != nil {
		return nil, err
	}
	return d.openBtIndex(btPath, r)
}

func (d *Domain) existenceFilterMode() statecfg.ExistenceFilterMode {
	name := d.Name.String()
	switch {
	case slices.Contains(domainExistenceForceInMem, name):
		return statecfg.ExistenceFilterInMem
	case slices.Contains(domainExistenceForceNormal, name):
		return statecfg.ExistenceFilterNormal
	case slices.Contains(domainExistenceForceWillNeed, name):
		return statecfg.ExistenceFilterWillNeed
	case slices.Contains(domainExistenceForceRandom, name):
		return statecfg.ExistenceFilterRandom
	default:
		return defaultExistenceFilterMode(d.ExistenceFilter, estimate.TotalMemory())
	}
}

const smallMemExistenceFilterTotal = 20 << 30

func defaultExistenceFilterMode(mode statecfg.ExistenceFilterMode, total uint64) statecfg.ExistenceFilterMode {
	if mode == statecfg.ExistenceFilterInMem && total > 0 && total < smallMemExistenceFilterTotal {
		return statecfg.ExistenceFilterRandom
	}
	return mode
}

func (d *Domain) openHashMapAccessor(fPath string) (*recsplit.Index, error) {
	accessor, err := recsplit.OpenIndex(fPath)
	if err != nil {
		return nil, err
	}
	mode := d.existenceFilterMode()
	switch mode {
	case statecfg.ExistenceFilterInMem:
		accessor.ForceExistenceFilterInRAM()
		if d.Name == kv.CommitmentDomain { // the trie fold looks up every branch it reads in this index
			accessor.ForceHashInRAM()
		}
	case statecfg.ExistenceFilterNormal:
		accessor.ForceExistenceFilterNormal()
	case statecfg.ExistenceFilterWillNeed:
		accessor.ForceExistenceFilterWillNeed()
	case statecfg.ExistenceFilterRandom:
		accessor.ForceExistenceFilterRandom()
	}
	return accessor, nil
}

func (d *Domain) openExistenceFilter(fPath string) (*existence.Filter, error) {
	filter, err := existence.OpenFilter(fPath)
	if err != nil {
		return nil, err
	}
	mode := d.existenceFilterMode()
	switch mode {
	case statecfg.ExistenceFilterInMem:
		filter.ForceInMem()
	case statecfg.ExistenceFilterNormal:
		filter.MadvNormal()
	case statecfg.ExistenceFilterWillNeed:
		filter.MadvWillNeed()
	case statecfg.ExistenceFilterRandom:
		filter.MadvRandom()
	}
	return filter, nil
}

func (d *Domain) kvFileNameMask(fromStep, toStep kv.Step) string {
	return fmt.Sprintf("*-%s.%d-%d.kv", d.FilenameBase, fromStep, toStep)
}

func (d *Domain) kviAccessorFileNameMask(fromStep, toStep kv.Step) string {
	return fmt.Sprintf("*-%s.%d-%d.kvi", d.FilenameBase, fromStep, toStep)
}

func (d *Domain) kvExistenceIdxFileNameMask(fromStep, toStep kv.Step) string {
	return fmt.Sprintf("*-%s.%d-%d.kvei", d.FilenameBase, fromStep, toStep)
}

func (d *Domain) kvBtAccessorFileNameMask(fromStep, toStep kv.Step) string {
	return fmt.Sprintf("*-%s.%d-%d.bt", d.FilenameBase, fromStep, toStep)
}

// v4FilesForStep, retireSubsumedV4Items(InRange) and *FileNameMaskForItem
// are thin wrappers over the shared FilesItem.IsRawTxN / DirtyFiles.*V4* /
// FileNameMaskForItem helpers in db/state/dirty_files.go — the predicate
// is a pure function of the item's endTxN vs the entity's stepSize (same
// for Domain, History, InvertedIndex), so the logic lives once and each
// entity supplies the (dirtyFiles, stepSize, filenameBase, ext) tuple.
func (d *Domain) v4FilesForStep(step kv.Step) []string {
	return d.dirtyFiles.V4FilesForStep(d.stepSize, step)
}

// domainRetireDestPaths returns the .kv path retire's collate should
// write for this step, plus isV4Tail indicating whether the path is
// v4 #2 form (raw-txN, non-aligned start) or standard step-aligned.
// Mirrors History.historyRetireDestPaths on the .kv side. When v4 files
// already cover part of the step, returns the tail path
// [frontier, stepEnd) so the background merge scheduler can later
// compose the step's tiles into the aligned .kv.
func (d *Domain) domainRetireDestPaths(step kv.Step) (kvPath string, fromTxN uint64, isV4Tail bool) {
	if endTxN, ok := d.dirtyFiles.V4FrontierEndTxNForStep(d.stepSize, step); ok {
		stepEnd := (uint64(step) + 1) * d.stepSize
		return d.kvNewFilePathV4(endTxN, stepEnd), endTxN, true
	}
	return d.kvNewFilePath(step, step+1), uint64(step) * d.stepSize, false
}

func (d *Domain) retireSubsumedV4Items(step kv.Step) []*FilesItem {
	stepStart := uint64(step) * d.stepSize
	stepEnd := uint64(step+1) * d.stepSize
	return d.retireSubsumedV4ItemsInRange(stepStart, stepEnd)
}

func (d *Domain) retireSubsumedV4ItemsInRange(rangeStart, rangeEnd uint64) []*FilesItem {
	return RetireSubsumedV4ItemsInRange(d.dirtyFiles, d.stepSize, d.FilenameBase, d.logger, rangeStart, rangeEnd)
}

func (d *Domain) kvFileNameMaskForItem(item *FilesItem) string {
	return FileNameMaskForItem(item, d.stepSize, d.FilenameBase, "kv")
}

func (d *Domain) kviAccessorFileNameMaskForItem(item *FilesItem) string {
	return FileNameMaskForItem(item, d.stepSize, d.FilenameBase, "kvi")
}

func (d *Domain) kvBtAccessorFileNameMaskForItem(item *FilesItem) string {
	return FileNameMaskForItem(item, d.stepSize, d.FilenameBase, "bt")
}

func (d *Domain) kvExistenceIdxFileNameMaskForItem(item *FilesItem) string {
	return FileNameMaskForItem(item, d.stepSize, d.FilenameBase, "kvei")
}

// maxStepInDB - return the latest available step in db (at-least 1 value in such step)
func (d *Domain) maxStepInDB(tx kv.Tx) (lstInDb kv.Step) {
	lstIdx, _ := kv.LastKey(tx, d.History.KeysTable)
	if len(lstIdx) == 0 {
		return 0
	}
	return kv.Step(binary.BigEndian.Uint64(lstIdx) / d.stepSize)
}

// maxStepInDBNoHistory - return latest available step in db (at-least 1 value in such step)
// Does not use history table to find the latest step
func (d *Domain) maxStepInDBNoHistory(tx kv.Tx) (lstInDb kv.Step) {
	firstKey, err := kv.FirstKey(tx, d.ValuesTable)
	if err != nil {
		d.logger.Warn("[agg] Domain.maxStepInDBNoHistory", "firstKey", firstKey, "err", err)
		return 0
	}
	if len(firstKey) == 0 {
		return 0
	}
	if d.LargeValues {
		stepBytes := firstKey[len(firstKey)-8:]
		return kv.Step(^binary.BigEndian.Uint64(stepBytes))
	}
	firstVal, err := tx.GetOne(d.ValuesTable, firstKey)
	if err != nil {
		d.logger.Warn("[agg] Domain.maxStepInDBNoHistory", "firstKey", firstKey, "err", err)
		return 0
	}

	stepBytes := firstVal[:8]
	return kv.Step(^binary.BigEndian.Uint64(stepBytes))
}

func (d *Domain) minStepInDB(tx kv.Tx) (lstInDb uint64) {
	lstIdx, _ := kv.FirstKey(tx, d.History.KeysTable)
	if len(lstIdx) == 0 {
		return 0
	}
	return binary.BigEndian.Uint64(lstIdx) / d.stepSize
}

func (dt *DomainRoTx) NewWriter(db kv.RoDB) *DomainBufferedWriter {
	return dt.newWriter(db, dt.d.dirs.Tmp, !dt.d.Enabled)
}

// openList - main method to open list of files.
// It's ok if some files was open earlier.
// An already-open file not in the provided list is retired (detached) and returned for deferred reclaim.
func (d *Domain) openList(ctx context.Context, scanResult ScanDirsResult) (retiredFiles, error) {
	retired, err := d.History.openList(ctx, scanResult.iiFiles, scanResult.historyFiles, scanResult.accessorFiles)
	if err != nil {
		return retired, err
	}

	retired = append(retired, d.retireFilesNotInList(scanResult.domainFiles)...)
	d.scanDirtyFiles(scanResult.domainFiles)
	if err := d.openDirtyFiles(ctx, scanResult.domainFiles); err != nil {
		return retired, fmt.Errorf("Domain(%s).openList: %w", d.FilenameBase, err)
	}
	d.protectFromHistoryFilesAheadOfDomainFiles()
	return retired, nil
}

// protectFromHistoryFilesAheadOfDomainFiles - in some corner-cases app may see more .ef/.v files than .kv:
//   - `kill -9` in the middle of `buildFiles()`, then `rm -f db` (restore from backup)
//   - `kill -9` in the middle of `buildFiles()`, then `stage_exec --reset` (drop progress - as a hot-fix)
//
// Mode-C v4 emit exception: v4 items (raw-txN, non-step-aligned endTxN)
// are pinned across this cleanup regardless of the step-truncation
// threshold. Their endTxN legitimately extends past the step boundary
// (they ARE the boundary-extender the visible-set uses); classifying
// them as "ahead of history" and closing them would silently undo the
// dirtyFilesEndTxNumMinimax bridge that made them visible in the first
// place. Non-v4 files at the same step still get closed — the crash-
// recovery invariant is preserved for legitimately-ahead partial files.
// The threshold is the domain's OWN coverage, never the minimum of it and
// history's. History reaching less far is ordinary — a pruned node has less of
// it, and an unwind downloads only the range its walk needs — so taking the
// minimum would close the domain files above it, which are on disk and
// correct.
func (d *Domain) protectFromHistoryFilesAheadOfDomainFiles() {
	e := d.dirtyFiles.EndTxNumMax()
	if e == 0 {
		return
	}
	d.closeHistoryFilesAfterStep(kv.Step(e / d.stepSize))
}

func (d *Domain) openFolder(ctx context.Context, r *ScanDirsResult) (retiredFiles, error) {
	if !d.Enabled {
		return nil, nil
	}
	return d.openList(ctx, *r)
}

func (d *Domain) closeFilesAfterStep(lowerBound kv.Step) {
	// Domain predicate excludes v4 items: their raw-txN mid-step endTxN
	// makes StartStep = endTxN/stepSize = lowerBound; the aggregate
	// bridge in dirtyFilesEndTxNumMinimax specifically returns their
	// endTxN so they're visible. Closing them here would silently undo
	// that bridge (surfaced by 2026-08-06 postfix soak run 5 iter 4).
	// Non-v4 items at StartStep >= lowerBound still close — the crash-
	// recovery invariant for legitimately-ahead partial files stands.
	//
	// History + InvertedIndex now also emit v4 shapes (mode-C paired v4
	// .v/.ef, added 2026-08-22); their v4 items need the same pin, or
	// the very-next Aggregator.OpenFolder pass after FinalizeUnwind
	// closes them before mergeV4IntoStepFile can find them at retire
	// time. Surfaced by 2026-08-23 cycle 5 diagnostic (v4Count=0 at
	// retire despite the v4 .v being on disk with .vi built).
	// One shared predicate — the "close-ahead-of-step, but pin v4" rule
	// is a function of the item's endTxN and the entity's stepSize (all
	// three entities have the same stepSize on a Domain), nothing entity-
	// specific left after IsRawTxN moved to *FilesItem.
	closeAheadPred := d.closeAheadOfStepPred(lowerBound)
	d.dirtyFiles.CloseIf(closeAheadPred)
	d.History.dirtyFiles.CloseIf(closeAheadPred)
	d.History.InvertedIndex.dirtyFiles.CloseIf(closeAheadPred)
}

// closeHistoryFilesAfterStep closes the history side alone, under the same
// close-ahead-of-step rule.
func (d *Domain) closeHistoryFilesAfterStep(lowerBound kv.Step) {
	pred := d.closeAheadOfStepPred(lowerBound)
	d.History.dirtyFiles.CloseIf(pred)
	d.History.InvertedIndex.dirtyFiles.CloseIf(pred)
}

func (d *Domain) closeAheadOfStepPred(lowerBound kv.Step) func(*FilesItem) bool {
	return func(item *FilesItem) bool {
		if item.StartStep(d.stepSize) < lowerBound {
			return false
		}
		if item.IsRawTxN(d.stepSize) {
			return false
		}
		if item.decompressor != nil {
			log.Debug("[snapshots] closing", "file", item.decompressor.FileName(), "reason", fmt.Sprintf("step %d not complete", lowerBound))
		}
		return true
	}
}

func (d *Domain) scanDirtyFiles(fileNames []string) {
	if d.FilenameBase == "" {
		panic("assert: empty `filenameBase`")
	}
	l := filterDirtyFiles(fileNames, d.stepSize, d.FilenameBase, "kv", d.logger)
	for _, dirtyFile := range l {
		if _, has := d.dirtyFiles.Get(dirtyFile); !has {
			d.dirtyFiles.Set(dirtyFile)
		}
	}
}

func (d *Domain) closeWhatNotInList(fNames []string) {
	closeWhatNotInList(d.dirtyFiles, fNames)
}

func (d *Domain) retireFilesNotInList(fNames []string) retiredFiles {
	return retireFilesNotInList(mvcc.RetireReasonWasDeletedFromDisk, d.dirtyFiles, fNames, d.FilenameBase, d.logger)
}

// dependentsPresent reports whether a file's range has the dependent files it needs to be visible; nil: no dependency.
func (d *Domain) dependentsPresent() func(startTxNum, endTxNum uint64) bool {
	if d.checker == nil {
		return nil
	}
	ue := FromDomain(d.Name)
	return func(startTxNum, endTxNum uint64) bool {
		return d.checker.CheckDependentPresent(ue, All, startTxNum, endTxNum)
	}
}

// calcVisibleFiles is pure — it does not mutate d, d.History, or d.History.InvertedIndex.
// Aggregator.recalcVisibleFiles uses it to assemble a cross-entity consistent
// snapshot that is published via a single atomic store.
func (d *Domain) calcVisibleFiles(toTxNum uint64) (*domainVisible, visibleFiles, *iiVisible) {
	dv := newDomainVisible(d.Name, calcVisibleFiles(d.dirtyFiles, d.Accessors, d.dependentsPresent(), false, toTxNum))
	hv, hiv := d.History.calcVisibleFiles(toTxNum)
	return dv, hv, hiv
}

func (d *Domain) Tables() []string { return append(d.History.Tables(), d.ValuesTable) }

func (d *Domain) Close() {
	if d == nil {
		return
	}
	d.History.Close()
	d.closeWhatNotInList([]string{})
}

func (w *DomainBufferedWriter) PutWithPrev(k, v []byte, txNum uint64, preval []byte) error {
	return w.PutWithPrevDiff(k, v, txNum, preval, w.diff)
}

// PutWithPrevDiff is PutWithPrev with an explicit diff target instead of the
// writer's own w.diff — for a caller that is its domain's sole writer and
// wants to route this write's diff without going through SetDiff (which is
// shared, mutable, and would otherwise need a lock to stay race-free against
// a concurrent SetDiff from elsewhere).
func (w *DomainBufferedWriter) PutWithPrevDiff(k, v []byte, txNum uint64, preval []byte, diff *kv.DomainDiff) error {
	step := kv.Step(txNum / w.h.ii.stepSize)
	// This call to update needs to happen before d.tx.Put() later, because otherwise the content of `preval`` slice is invalidated
	if tracePutWithPrev != "" && tracePutWithPrev == w.h.ii.filenameBase {
		fmt.Printf("PutWithPrev(%s, txn %d, key[%x] value[%x] preval[%x])\n", w.h.ii.filenameBase, step, k, v, preval)
	}
	if err := w.h.AddPrevValue(k, txNum, preval); err != nil {
		return err
	}
	if diff != nil {
		diff.DomainUpdate(k, step, preval)
	}
	return w.addValue(k, v, step)
}

func (w *DomainBufferedWriter) DeleteWithPrev(k []byte, txNum uint64, prev []byte) (err error) {
	return w.DeleteWithPrevDiff(k, txNum, prev, w.diff)
}

// DeleteWithPrevDiff is DeleteWithPrev with an explicit diff target — see
// PutWithPrevDiff.
func (w *DomainBufferedWriter) DeleteWithPrevDiff(k []byte, txNum uint64, prev []byte, diff *kv.DomainDiff) (err error) {
	step := kv.Step(txNum / w.h.ii.stepSize)

	// This call to update needs to happen before d.tx.Delete() later, because otherwise the content of `original`` slice is invalidated
	if tracePutWithPrev != "" && tracePutWithPrev == w.h.ii.filenameBase {
		fmt.Printf("DeleteWithPrev(%s, txn %d, key[%x] preval[%x])\n", w.h.ii.filenameBase, txNum, k, prev)
	}
	if err := w.h.AddPrevValue(k, txNum, prev); err != nil {
		return err
	}
	if diff != nil {
		diff.DomainUpdate(k, step, prev)
	}
	return w.addValue(k, nil, step)
}

func (w *DomainBufferedWriter) SetDiff(diff *kv.DomainDiff) { w.diff = diff }
func (w *DomainBufferedWriter) Diff() *kv.DomainDiff        { return w.diff }

func (dt *DomainRoTx) newWriter(db kv.RoDB, tmpdir string, discard bool) *DomainBufferedWriter {
	discardHistory := discard || dt.d.HistoryDisabled

	w := &DomainBufferedWriter{
		discard:   discard,
		valsTable: dt.d.ValuesTable,
		largeVals: dt.d.LargeValues,
		name:      dt.d.Name,
		h:         dt.ht.newWriter(db, tmpdir, discardHistory),
	}
	return w
}

type DomainBufferedWriter struct {
	values *etl.Collector
	name   kv.Domain

	discard bool

	valsTable string
	largeVals bool

	stepBytes [8]byte // current inverted step representation
	aux       []byte  // auxilary buffer for key1 + key2
	aux2      []byte  // auxilary buffer for step + val
	diff      *kv.DomainDiff

	h *historyBufferedWriter
}

func (w *DomainBufferedWriter) Close() {
	if w == nil {
		return
	}
	w.h.close()
	if w.values != nil {
		w.values.Close()
	}
}

func (w *DomainBufferedWriter) detach() *DomainBufferedWriter {
	detached := *w
	detached.h = w.h.detach()
	w.values = nil
	return &detached
}

func (w *DomainBufferedWriter) Flush(ctx context.Context, tx kv.RwTx) error {
	if w.discard {
		return nil
	}
	if err := w.h.Flush(ctx, tx); err != nil {
		return err
	}
	return w.flushValues(ctx, tx)
}

func (w *DomainBufferedWriter) flushValues(ctx context.Context, tx kv.RwTx) error {
	if w.values == nil {
		w.Close()
		return nil
	}

	if w.largeVals {
		if err := w.values.Load(tx, w.valsTable, loadFunc, etl.TransformArgs{Quit: ctx.Done(), EmptyVals: true}); err != nil {
			return err
		}
		w.Close()
		return nil
	}

	valuesCursor, err := tx.RwCursorDupSort(w.valsTable)
	if err != nil {
		return err
	}
	defer valuesCursor.Close()
	if err := w.values.Load(tx, w.valsTable, func(k, v []byte, table etl.CurrentTableReader, next etl.LoadNextFunc) error {
		foundVal, err := valuesCursor.SeekBothRange(k, v[:8])
		if err != nil {
			return err
		}
		if len(foundVal) == 0 || !bytes.Equal(foundVal[:8], v[:8]) {
			return valuesCursor.Put(k, v)
		}
		return valuesCursor.PutCurrent(k, v) // DeleteCurrent+Put
	}, etl.TransformArgs{Quit: ctx.Done(), EmptyVals: true}); err != nil {
		return err
	}
	w.Close()

	return nil
}

func (w *DomainBufferedWriter) valsCollector() *etl.Collector {
	if w.values == nil {
		w.values = newWriterCollector(w.name.String()+"domain.flush", w.h.ii.tmpdir, w.h.ii.logger)
	}
	return w.values
}

func (w *DomainBufferedWriter) addValue(k, value []byte, step kv.Step) error {
	if w.discard {
		return nil
	}
	binary.BigEndian.PutUint64(w.stepBytes[:], ^uint64(step))

	if w.largeVals {
		kl := len(k)
		w.aux = append(append(w.aux[:0], k...), w.stepBytes[:]...)
		fullkey := w.aux[:kl+8]
		if asserts {
			seeStep := kv.Step(^binary.BigEndian.Uint64(w.stepBytes[:]))
			if step != seeStep {
				panic(fmt.Sprintf("assert: %d != %d", step, ^binary.BigEndian.Uint64(w.stepBytes[:])))
			}
		}

		if err := w.valsCollector().Collect(fullkey, value); err != nil {
			return err
		}
		return nil
	}

	w.aux2 = append(append(w.aux2[:0], w.stepBytes[:]...), value...)

	if asserts {
		seeStep := kv.Step(^binary.BigEndian.Uint64(w.stepBytes[:]))
		if step != seeStep {
			panic(fmt.Sprintf("assert: %d != %d", step, ^binary.BigEndian.Uint64(w.stepBytes[:])))
		}
	}

	//defer func() {
	//	fmt.Printf("addValue     [%p;tx=%d] '%x' -> '%x'\n", w, w.h.ii.txNum, fullkey, value)
	//}()

	if err := w.valsCollector().Collect(k, w.aux2); err != nil {
		return err
	}
	return nil
}

// DomainRoTx allows accesing the same domain from multiple go-routines
type DomainRoTx struct {
	probe    *mmap.Probe // set only while PrefetchLatest plans its page batches
	files    visibleFiles
	visible  *domainVisible
	name     kv.Domain
	stepSize uint64
	ht       *HistoryRoTx
	salt     *uint32

	d *Domain

	dataReaders []*seg.Reader
	btReaders   []*btindex.BtIndex
	mapReaders  []*recsplit.IndexReader

	lookupFullKey []byte // scratch buffer for lookupByShortenedKey

	valsC      kv.Cursor
	valCViewID uint64 // to make sure that valsC reading from the same view with given kv.Tx
}

func domainReadMetric(name kv.Domain, level int) metrics.Summary {
	if level > 4 {
		level = 5
	}
	return mxsKVGet[name][level]
}

func (dt *DomainRoTx) getLatestFromFile(i int, filekey, buf []byte, hi, lo uint64) (v []byte, ok bool, offset uint64, err error) {
	if dbg.KVFileReadSummaries {
		defer domainReadMetric(dt.name, i).ObserveDuration(time.Now())
	}

	if dt.d.Accessors.Has(statecfg.AccessorBTree) {
		g := dt.reusableReader(i)
		g.SetProbe(dt.probe)
		_, v, offset, ok, err = dt.statelessBtree(i).Get(filekey, buf, g)
		if err != nil || !ok {
			return nil, false, 0, err
		}
		//fmt.Printf("getLatestFromBtreeColdFiles key %x shard %d %x\n", filekey, exactColdShard, v)
		return v, true, offset, nil
	}
	if dt.d.Accessors.Has(statecfg.AccessorHashMap) {
		reader := dt.statelessIdxReader(i)
		if reader.Empty() {
			return nil, false, 0, nil
		}
		offset, ok := reader.TwoLayerLookupByHashProbe(hi, lo, dt.probe)
		if !ok {
			return nil, false, 0, nil
		}
		g := dt.reusableReader(i)
		g.SetProbe(dt.probe)
		g.Reset(offset)

		if g.MatchCmp(filekey) != 0 { // MPH false-positives protection
			return nil, false, 0, nil
		}
		v, _ := g.Next(buf[:0])
		return v, true, 0, nil
	}
	return nil, false, 0, errors.New("no index defined")
}

func (dt *DomainRoTx) getLatestFromFileValSize(i int, filekey []byte, hi, lo uint64) (size int, ok bool, err error) {
	if dbg.KVFileReadSummaries {
		defer domainReadMetric(dt.name, i).ObserveDuration(time.Now())
	}
	if dt.d.Accessors.Has(statecfg.AccessorBTree) {
		return dt.statelessBtree(i).GetValSize(filekey, dt.reusableReader(i))
	}
	if dt.d.Accessors.Has(statecfg.AccessorHashMap) {
		reader := dt.statelessIdxReader(i)
		if reader.Empty() {
			return 0, false, nil
		}
		offset, ok := reader.TwoLayerLookupByHash(hi, lo)
		if !ok {
			return 0, false, nil
		}
		g := dt.reusableReader(i)
		g.Reset(offset)
		if g.MatchCmp(filekey) != 0 {
			return 0, false, nil
		}
		return g.PeekSize(), true, nil
	}
	return 0, false, errors.New("no index defined")
}

// initFilesRo builds into caller-provided storage, letting Aggregator.BeginFilesRo back a
// whole tx from one allocation. dv/hf/hiv must come from a single aggregatorVisible
// generation, else the read is torn across entities.
func (d *Domain) initFilesRo(dt *DomainRoTx, ht *HistoryRoTx, iit *InvertedIndexRoTx, dv *domainVisible, hf visibleFiles, hiv *iiVisible) {
	d.History.initFilesRo(ht, iit, hf, hiv)
	dt.name = d.Name
	dt.stepSize = d.stepSize
	dt.d = d
	dt.ht = ht
	dt.visible = dv
	dt.files = dv.files
	dt.salt = d.salt.Load()
}

func (dt *DomainRoTx) FirstStepNotInFiles() kv.Step {
	return kv.Step(dt.files.EndTxNum() / dt.stepSize)
}

// Collation is the set of compressors created after aggregation
type Collation struct {
	HistoryCollation
	valuesComp     *seg.Compressor
	valuesPath     string
	valuesCount    int
	valuesIsV4Tail bool
	// valuesFromTxN is the raw fromTxN baked into valuesPath's file name.
	// For a v4 tail this is v4 #1's endTxN; for a standard aligned build
	// this is step*stepSize. buildFiles reads it when picking accessor
	// (.kvi / .bt / .kvei) paths so they land at names openDirtyFiles
	// can resolve on restart.
	valuesFromTxN uint64
}

func (c Collation) Close() {
	if c.valuesComp != nil {
		c.valuesComp.Close()
	}
	c.HistoryCollation.Close()
}

// dumpStepRangeToPath builds the [stepFrom, stepTo) file from the domain writer.
// Once the build starts, it closes the writer on return.
// An empty dstDir uses the live snapshots directory. The caller must publish
// the returned files through the aggregator or close their handles.
func (d *Domain) dumpStepRangeToPath(ctx context.Context, stepFrom, stepTo kv.Step, writer *DomainBufferedWriter, dstDir string) (StaticFiles, error) {
	if !d.Enabled || stepFrom == stepTo {
		return StaticFiles{}, nil
	}
	if stepFrom > stepTo {
		panic(fmt.Errorf("assert: stepFrom=%d > stepTo=%d", stepFrom, stepTo))
	}

	defer writer.Close()
	coll, err := d.collateETL(ctx, stepFrom, stepTo, writer.valsCollector(), dstDir)
	if err != nil {
		return StaticFiles{}, err
	}
	return d.buildFileRange(ctx, stepFrom, stepTo, coll, background.NewProgressSet(), dstDir)
}

// collateETL writes the domain writer's buffered values for [stepFrom, stepTo).
// An empty dstDir uses the domain snapshot directory.
func (d *Domain) collateETL(ctx context.Context, stepFrom, stepTo kv.Step, wal *etl.Collector, dstDir string) (coll Collation, err error) {
	if !d.Enabled {
		return Collation{}, err
	}
	started := time.Now()
	closeCollation := true
	defer func() {
		if closeCollation {
			coll.Close()
		}
		mxCollateTook.ObserveDuration(started)
	}()

	coll.valuesPath = d.kvNewFilePathIn(dstDir, stepFrom, stepTo)
	if coll.valuesComp, err = seg.NewCompressor(ctx, d.FilenameBase+".domain.collate", stagedPath(coll.valuesPath), d.dirs.Tmp, d.CompressCfg, log.LvlTrace, d.logger); err != nil {
		return Collation{}, fmt.Errorf("create %s values compressor: %w", d.FilenameBase, err)
	}

	// Don't use `d.compress` config in collate. Because collat+build must be very-very fast (to keep db small).
	// Compress files only in `merge` which ok to be slow.
	// comp := seg.NewWriter(coll.valuesComp, seg.CompressNone) //
	compress := seg.CompressNone
	if stepTo-stepFrom > DomainMinStepsToCompress {
		compress = d.Compression
	}
	comp := seg.NewWriter(coll.valuesComp, compress)

	var lastK, lastV []byte
	var hasLast bool
	write := func(k, v []byte) error {
		if d.LargeValues {
			k = k[:len(k)-8]
		} else {
			v = v[8:]
		}
		if _, err := comp.Write(k); err != nil {
			return fmt.Errorf("add %s values key [%x]: %w", d.FilenameBase, k, err)
		}
		if _, err := comp.Write(v); err != nil {
			return fmt.Errorf("add %s values [%x]=>[%x]: %w", d.FilenameBase, k, v, err)
		}
		return nil
	}
	err = wal.Load(nil, "", func(k, v []byte, _ etl.CurrentTableReader, _ etl.LoadNextFunc) error {
		if hasLast && !bytes.Equal(k, lastK) {
			if err := write(lastK, lastV); err != nil {
				return err
			}
		}
		lastK, lastV, hasLast = append(lastK[:0], k...), append(lastV[:0], v...), true
		return nil
	}, etl.TransformArgs{Quit: ctx.Done()})
	if err == nil && hasLast {
		err = write(lastK, lastV)
	}
	if err != nil {
		return coll, err
	}

	closeCollation = false
	coll.valuesCount = coll.valuesComp.Count() / 2
	mxCollationSize.SetUint64(uint64(coll.valuesCount))
	return coll, nil
}

// collate gathers domain changes over the specified step, using read-only transaction,
// and returns compressors, elias fano, and bitmaps
// [txFrom; txTo)
func (d *Domain) collate(ctx context.Context, step kv.Step, txFrom, txTo uint64, roTx kv.Tx) (coll Collation, err error) {
	if !d.Enabled {
		return Collation{}, nil
	}

	{ // assert
		if txFrom%d.stepSize != 0 {
			panic(fmt.Errorf("assert: unexpected txFrom=%d", txFrom))
		}
		if txTo%d.stepSize != 0 {
			panic(fmt.Errorf("assert: unexpected txTo=%d", txTo))
		}
	}

	started := time.Now()
	defer mxCollateTook.ObserveDuration(started)

	coll.HistoryCollation, err = d.History.collate(ctx, step, txFrom, txTo, roTx)
	if err != nil {
		return Collation{}, err
	}

	closeCollation := true
	defer func() {
		if closeCollation {
			coll.Close()
		}
	}()

	coll.valuesPath, coll.valuesFromTxN, coll.valuesIsV4Tail = d.domainRetireDestPaths(step)
	if coll.valuesComp, err = seg.NewCompressor(ctx, d.FilenameBase+".domain.collate", stagedPath(coll.valuesPath), d.dirs.Tmp, d.CompressCfg, log.LvlTrace, d.logger); err != nil {
		return Collation{}, fmt.Errorf("create %s values compressor: %w", d.FilenameBase, err)
	}

	// Don't use `d.compress` config in collate. Because collat+build must be very-very fast (to keep db small).
	// Compress files only in `merge` which ok to be slow.
	comp := seg.NewWriter(coll.valuesComp, seg.CompressNone)

	sources, err := d.stepSourcesForCollate(roTx, step, coll.valuesIsV4Tail)
	if err != nil {
		return coll, fmt.Errorf("build %s step sources: %w", d.FilenameBase, err)
	}
	defer stepSources(sources).Close()

	merged := newMergedStepSources(sources)
	for {
		k, v, ok, mergErr := merged.Next()
		if mergErr != nil {
			return coll, fmt.Errorf("merge %s step sources: %w", d.FilenameBase, mergErr)
		}
		if !ok {
			break
		}
		if _, err = comp.Write(k); err != nil {
			return coll, fmt.Errorf("add %s values key [%x]: %w", d.FilenameBase, k, err)
		}
		if _, err = comp.Write(v); err != nil {
			return coll, fmt.Errorf("add %s values [%x]=>[%x]: %w", d.FilenameBase, k, v, err)
		}
	}

	closeCollation = false
	coll.valuesCount = coll.valuesComp.Count() / 2
	mxCollationSize.SetUint64(uint64(coll.valuesCount))
	return coll, nil
}

// stepSourcesForCollate returns the ordered set of stepSource
// iterators Domain.collate merges into the retire output for this
// step. Source[0] is MDBX (writable-shadow rows tagged with the
// target step) — it takes priority on duplicate keys.
//
// isV4Tail controls whether pre-existing v4 boundary files (v4 #1
// anchored at step*stepSize) are folded in inline:
//
//   - isV4Tail == false: retire is writing the standard step-aligned
//     .kv; v4 boundary files (if any exist for this step) are added
//     as later sources so their pre-target snapshot lands in the
//     aligned output. Legacy inline-consume path.
//
//   - isV4Tail == true: retire is writing v4 #2 (the raw-txN tail
//     [v4#1.endTxN, stepEnd)). v4 #1 stays on disk as its own file
//     and the background merge scheduler composes (v4 #1, v4 #2)
//     into the aligned .kv later. Including v4 sources here would
//     duplicate v4 #1's data into v4 #2, so skip them.
//
// Every returned source must be Closed by the caller; stepSources
// (slice type) provides Close-all.
func (d *Domain) stepSourcesForCollate(roTx kv.Tx, step kv.Step, isV4Tail bool) ([]stepSource, error) {
	var sources []stepSource

	if d.LargeValues {
		// nolint:gocritic // cursor ownership transfers to the returned
		// stepSource — sources.Close() closes it via mdbxLargeValuesStepSource.Close().
		cursor, err := roTx.Cursor(d.ValuesTable)
		if err != nil {
			return nil, fmt.Errorf("create %s values cursor: %w", d.FilenameBase, err)
		}
		src, err := newMdbxLargeValuesStepSource(cursor, step)
		if err != nil {
			cursor.Close()
			return nil, err
		}
		sources = append(sources, src)
	} else {
		// nolint:gocritic // cursor ownership transfers to the returned
		// stepSource — sources.Close() closes it via mdbxDupSortStepSource.Close().
		cursor, err := roTx.CursorDupSort(d.ValuesTable)
		if err != nil {
			return nil, fmt.Errorf("create %s values cursorDupsort: %w", d.FilenameBase, err)
		}
		src, err := newMdbxDupSortStepSource(cursor, step)
		if err != nil {
			cursor.Close()
			return nil, err
		}
		sources = append(sources, src)
	}

	if isV4Tail {
		return sources, nil
	}

	for _, v4Path := range d.v4FilesForStep(step) {
		v4Src, err := newV4StepSource(v4Path, d.Compression)
		if err != nil {
			stepSources(sources).Close()
			return nil, err
		}
		sources = append(sources, v4Src)
	}
	return sources, nil
}

type StaticFiles struct {
	HistoryFiles
	valuesDecomp    *seg.Decompressor
	valuesIdx       *recsplit.Index
	valuesBt        *btindex.BtIndex
	existenceFilter *existence.Filter
}

// FilePaths returns the on-disk paths of every underlying file in this
// StaticFiles (domain values + embedded history), made relative to
// basePath. Skips nil components.
func (sf StaticFiles) FilePaths(basePath string) []string {
	var out []string
	if sf.valuesDecomp != nil {
		out = append(out, relPath(sf.valuesDecomp.FilePath(), basePath))
	}
	if sf.valuesIdx != nil {
		out = append(out, relPath(sf.valuesIdx.FilePath(), basePath))
	}
	if sf.valuesBt != nil {
		out = append(out, relPath(sf.valuesBt.FilePath(), basePath))
	}
	if sf.existenceFilter != nil {
		out = append(out, relPath(sf.existenceFilter.FilePath, basePath))
	}
	out = append(out, sf.HistoryFiles.FilePaths(basePath)...)
	return out
}

// CleanupOnError - call it on collation fail. It closing all files
// CleanupOnError closes the data and index handles, leaving the files on disk.
func (sf StaticFiles) CleanupOnError() {
	if sf.valuesDecomp != nil {
		sf.valuesDecomp.Close()
	}
	if sf.valuesIdx != nil {
		sf.valuesIdx.Close()
	}
	if sf.valuesBt != nil {
		sf.valuesBt.Close()
	}
	if sf.existenceFilter != nil {
		sf.existenceFilter.Close()
	}
	sf.HistoryFiles.CleanupOnError()
}

// skips history files; dstDir overrides where index files land (empty = d.dirs.SnapDomain).
func (d *Domain) buildFileRange(ctx context.Context, stepFrom, stepTo kv.Step, collation Collation, ps *background.ProgressSet, dstDir string) (StaticFiles, error) {
	if !d.Enabled {
		return StaticFiles{}, nil
	}
	mxRunningFilesBuilding.Inc()
	defer mxRunningFilesBuilding.Dec()
	if traceFileLife != "" && d.FilenameBase == traceFileLife {
		d.logger.Warn("[agg.dbg] buildFilesRange", "step", fmt.Sprintf("%d-%d", stepFrom, stepTo), "domain", d.FilenameBase)
	}

	start := time.Now()
	defer func() {
		mxBuildTook.ObserveDuration(start)
	}()

	valuesComp := collation.valuesComp

	var (
		valuesDecomp    *seg.Decompressor
		valuesIdx       *recsplit.Index
		bt              *btindex.BtIndex
		existenceFilter *existence.Filter
		err             error
	)
	closeComp := true
	defer func() {
		if closeComp {
			if valuesComp != nil {
				valuesComp.Close()
			}
			if valuesDecomp != nil {
				valuesDecomp.Close()
			}
			if valuesIdx != nil {
				valuesIdx.Close()
			}
			if bt != nil {
				bt.Close()
			}
			if existenceFilter != nil {
				existenceFilter.Close()
			}
			_ = dir.RemoveFile(stagedPath(collation.valuesPath))
		}
	}()
	if d.noFsync {
		valuesComp.DisableFsync()
	}
	if err = valuesComp.Compress(); err != nil {
		return StaticFiles{}, fmt.Errorf("compress %s values: %w", d.FilenameBase, err)
	}
	valuesComp.Close()
	valuesComp = nil
	valuesDecomp, err = seg.NewDecompressor(stagedPath(collation.valuesPath))
	if err != nil {
		return StaticFiles{}, fmt.Errorf("open %s values decompressor: %w", d.FilenameBase, err)
	}

	accessorPaths := d.accessorPathsIn(dstDir, stepFrom, stepTo)
	staged, err := d.buildAccessorSet(ctx, accessorPaths, valuesDecomp, ps)
	if err != nil {
		return StaticFiles{}, fmt.Errorf("build %s accessors: %w", d.FilenameBase, err)
	}
	valuesDecomp.Close()
	valuesDecomp = nil
	if err = publishSet(collation.valuesPath, staged); err != nil {
		return StaticFiles{}, fmt.Errorf("publish %s set: %w", d.FilenameBase, err)
	}
	if valuesDecomp, err = seg.NewDecompressor(collation.valuesPath); err != nil {
		return StaticFiles{}, fmt.Errorf("open %s values decompressor: %w", d.FilenameBase, err)
	}

	if d.Accessors.Has(statecfg.AccessorHashMap) {
		valuesIdx, err = d.openHashMapAccessor(accessorPaths.kvi)
		if err != nil {
			return StaticFiles{}, err
		}
	}

	if d.Accessors.Has(statecfg.AccessorBTree) {
		btPath := d.kvBtAccessorNewFilePathIn(dstDir, stepFrom, stepTo)
		kveiPath := d.kvExistenceIdxNewFilePathIn(dstDir, stepFrom, stepTo)
		bt, err = d.buildBtIndex(btPath, kveiPath, d.dataReader(valuesDecomp), *d.salt.Load(), ps)
		if err != nil {
			return StaticFiles{}, fmt.Errorf("build %s .bt idx: %w", d.FilenameBase, err)
		}
	}
	if d.Accessors.Has(statecfg.AccessorExistence) {
		fPath := accessorPaths.kvei
		exists, err := dir.FileExist(fPath)
		if err != nil {
			return StaticFiles{}, fmt.Errorf("build %s .kvei: %w", d.FilenameBase, err)
		}
		if exists {
			existenceFilter, err = d.openExistenceFilter(fPath)
			if err != nil {
				return StaticFiles{}, fmt.Errorf("build %s .kvei: %w", d.FilenameBase, err)
			}
		}
	}
	closeComp = false
	return StaticFiles{
		valuesDecomp:    valuesDecomp,
		valuesIdx:       valuesIdx,
		valuesBt:        bt,
		existenceFilter: existenceFilter,
	}, nil
}

// buildFiles performs potentially resource intensive operations of creating
// static files and their indices
func (d *Domain) buildFiles(ctx context.Context, step kv.Step, collation Collation, ps *background.ProgressSet) (StaticFiles, error) {
	if !d.Enabled {
		return StaticFiles{}, nil
	}

	mxRunningFilesBuilding.Inc()
	defer mxRunningFilesBuilding.Dec()
	if traceFileLife != "" && d.FilenameBase == traceFileLife {
		d.logger.Warn("[agg.dbg] buildFiles", "step", step, "domain", d.FilenameBase)
	}

	start := time.Now()
	defer func() {
		mxBuildTook.ObserveDuration(start)
	}()

	hStaticFiles, err := d.History.buildFiles(ctx, step, collation.HistoryCollation, ps)
	if err != nil {
		return StaticFiles{}, err
	}
	valuesComp := collation.valuesComp

	var (
		valuesDecomp *seg.Decompressor
		valuesIdx    *recsplit.Index
		bt           *btindex.BtIndex
		bloom        *existence.Filter
	)
	closeComp := true
	defer func() {
		if closeComp {
			hStaticFiles.CleanupOnError()
			if valuesComp != nil {
				valuesComp.Close()
			}
			if valuesDecomp != nil {
				valuesDecomp.Close()
			}
			if valuesIdx != nil {
				valuesIdx.Close()
			}
			if bt != nil {
				bt.Close()
			}
			if bloom != nil {
				bloom.Close()
			}
			_ = dir.RemoveFile(stagedPath(collation.valuesPath))
		}
	}()
	if d.noFsync {
		valuesComp.DisableFsync()
	}
	if err = valuesComp.Compress(); err != nil {
		return StaticFiles{}, fmt.Errorf("compress %s values: %w", d.FilenameBase, err)
	}
	valuesComp.Close()
	valuesComp = nil
	if valuesDecomp, err = seg.NewDecompressor(stagedPath(collation.valuesPath)); err != nil {
		return StaticFiles{}, fmt.Errorf("open %s values decompressor: %w", d.FilenameBase, err)
	}

	// v4-tail: accessors land at raw-txN paths matching the data file's
	// name so openDirtyFiles + missedMapAccessors' *ForItem masks
	// resolve them on restart. Step-form accessor next to a v4-form
	// data file would be invisible after restart and orphan the item
	// (the merger's v4-pair detection walks visibleFiles, so an
	// invisible v4 tail blocks composition indefinitely).
	accessorPaths := d.accessorPathsForStep(step, step+1)
	if collation.valuesIsV4Tail {
		accessorPaths = d.accessorPathsV4(collation.valuesFromTxN, (uint64(step)+1)*d.stepSize)
	}

	staged, err := d.buildAccessorSet(ctx, accessorPaths, valuesDecomp, ps)
	if err != nil {
		return StaticFiles{}, fmt.Errorf("build %s accessors: %w", d.FilenameBase, err)
	}
	valuesDecomp.Close()
	valuesDecomp = nil
	if err = publishSet(collation.valuesPath, staged); err != nil {
		return StaticFiles{}, fmt.Errorf("publish %s set: %w", d.FilenameBase, err)
	}
	if valuesDecomp, err = seg.NewDecompressor(collation.valuesPath); err != nil {
		return StaticFiles{}, fmt.Errorf("open %s values decompressor: %w", d.FilenameBase, err)
	}

	if d.Accessors.Has(statecfg.AccessorHashMap) {
		valuesIdx, err = d.openHashMapAccessor(accessorPaths.kvi)
		if err != nil {
			return StaticFiles{}, err
		}
	}

	if d.Accessors.Has(statecfg.AccessorBTree) {
		btPath := d.kvBtAccessorNewFilePath(step, step+1)
		kveiPath := d.kvExistenceIdxNewFilePath(step, step+1)
		bt, err = d.buildBtIndex(btPath, kveiPath, d.dataReader(valuesDecomp), *d.salt.Load(), ps)
		if err != nil {
			return StaticFiles{}, fmt.Errorf("build %s .bt idx: %w", d.FilenameBase, err)
		}
	}
	if d.Accessors.Has(statecfg.AccessorExistence) {
		exists, err := dir.FileExist(accessorPaths.kvei)
		if err != nil {
			return StaticFiles{}, fmt.Errorf("build %s .kvei: %w", d.FilenameBase, err)
		}
		if exists {
			bloom, err = d.openExistenceFilter(accessorPaths.kvei)
			if err != nil {
				return StaticFiles{}, fmt.Errorf("build %s .kvei: %w", d.FilenameBase, err)
			}
		}
	}
	closeComp = false
	return StaticFiles{
		HistoryFiles:    hStaticFiles,
		valuesDecomp:    valuesDecomp,
		valuesIdx:       valuesIdx,
		valuesBt:        bt,
		existenceFilter: bloom,
	}, nil
}

func (d *Domain) buildHashMapAccessorAt(ctx context.Context, idxPath string, data *seg.Decompressor, ps *background.ProgressSet) error {
	versionOfRs := version.DataStructureVersion(0)
	if !d.FileVersion.AccessorKVI.Current.Eq(version.V1_0) { // v1.0 files predate FuseFilter; dataStructureVersion>=1 is incompatible with them
		versionOfRs = recsplit.ExistenceFilterVersion
	}
	cfg := recsplit.RecSplitArgs{
		Version:            versionOfRs,
		Enums:              false,
		LessFalsePositives: true,

		BucketSize: recsplit.DefaultBucketSize,
		LeafSize:   recsplit.DefaultLeafSize,
		TmpDir:     d.dirs.Tmp,
		IndexFile:  idxPath,
		Salt:       d.salt.Load(),
		NoFsync:    d.noFsync,
		Workers:    d.BuildAccessorsWorkers,
	}
	return buildHashMapAccessor(ctx, data, d.Compression, idxPath, false, cfg, ps, d.logger, func(rs *recsplit.RecSplit) {
		if d._testBuildAccessorHook != nil {
			d._testBuildAccessorHook(rs, data)
		}
	})
}

func (d *Domain) missedBtreeAccessors(source []*FilesItem, dl dirListing) (l []*FilesItem) {
	if !d.Accessors.Has(statecfg.AccessorBTree) {
		return nil
	}
	return fileItemsWithMissedAccessors(source, func(item *FilesItem) []string {
		exF, _, _, err := version.MatchVersionedFile(d.kvExistenceIdxFileNameMaskForItem(item), dl.names, dl.dir)
		if err != nil {
			panic(err)
		}
		btF, _, _, err := version.MatchVersionedFile(d.kvBtAccessorFileNameMaskForItem(item), dl.names, dl.dir)
		if err != nil {
			panic(err)
		}
		return []string{btF, exF}
	})
}

func (d *Domain) MissedMapAccessors() (l []*FilesItem) {
	return d.missedMapAccessors(d.dirtyFiles.Items(), readDirNames(d.dirs.SnapDomain))
}

func (d *Domain) missedMapAccessors(source []*FilesItem, dl dirListing) (l []*FilesItem) {
	if !d.Accessors.Has(statecfg.AccessorHashMap) {
		return nil
	}
	return fileItemsWithMissedAccessors(source, func(item *FilesItem) []string {
		fPath, _, _, err := version.MatchVersionedFile(d.kviAccessorFileNameMaskForItem(item), dl.names, dl.dir)
		if err != nil {
			panic(err)
		}
		return []string{fPath}
	})
	//return fileItemsWithMissedAccessors(source, d.stepSize, func(fromStep, toStep uint64) []string {
	//	var files []string
	//	if d.Accessors.Has(AccessorHashMap) {
	//		files = append(files, d.kviAccessorNewFilePath(fromStep, toStep))
	//		files = append(files, d.kvExistenceIdxNewFilePath(fromStep, toStep))
	//	}
	//	return files
	//})
}

// BuildMissedAccessors - produce .efi/.vi/.kvi from .ef/.v/.kv
func (d *Domain) BuildMissedAccessors(ctx context.Context, g *errgroup.Group, ps *background.ProgressSet, domainFiles *MissedAccessorDomainFiles, publish accessorPublisher) {
	d.History.BuildMissedAccessors(ctx, g, ps, domainFiles.history, publish)
	for _, item := range domainFiles.missedSets() {
		g.Go(func() error {
			if item.decompressor == nil {
				fromStep, toStep := item.StepRange(d.stepSize)
				return fmt.Errorf("BuildMissedAccessors: item with nil decompressor %s %d-%d", d.FilenameBase, fromStep, toStep)
			}
			staged, err := d.buildAccessorSet(ctx, d.accessorPathsForItem(item), item.decompressor, ps)
			if err != nil {
				return err
			}
			return publish(d.dirtyFiles, item, staged...)
		})
	}
}

func buildHashMapAccessor(ctx context.Context, decomp *seg.Decompressor, compression seg.FileCompression, idxPath string, values bool, cfg recsplit.RecSplitArgs, ps *background.ProgressSet, logger log.Logger, testHook func(*recsplit.RecSplit)) (err error) {
	seqView, err := decomp.OpenSequentialView()
	if err != nil {
		return err
	}
	defer seqView.Close()
	g := seg.NewReader(seqView.MakeGetter(), compression)

	_, fileName := filepath.Split(idxPath)
	count := g.Count()
	if !values {
		count = g.Count() / 2
	}
	p := ps.AddNew(fileName, uint64(count))
	defer ps.Delete(p)

	var rs *recsplit.RecSplit
	cfg.KeyCount = count
	if rs, err = recsplit.NewRecSplit(cfg, logger); err != nil {
		return fmt.Errorf("create recsplit: %w", err)
	}
	defer rs.Close()
	rs.LogLvl(log.LvlTrace)

	defer func() {
		if rec := recover(); rec != nil {
			err = fmt.Errorf("buildHashMapAccessor: %s, %s, %s", rs.FileName(), rec, dbg.Stack())
		}
	}()

	if testHook != nil {
		testHook(rs)
	}

	for {
		// Reset positions at the start of each iteration to handle collision retries correctly
		var keyPos, valPos uint64
		word := make([]byte, 0, 256)
		if err := ctx.Err(); err != nil {
			return err
		}
		g.Reset(0)
		rs.SetProgress(p)

		for g.HasNext() {
			word, valPos = g.Next(word[:0])
			if values {
				if err = rs.AddKey(word, valPos); err != nil {
					return fmt.Errorf("add idx key [%x]: %w", word, err)
				}
			} else {
				if err = rs.AddKey(word, keyPos); err != nil {
					return fmt.Errorf("add idx key [%x]: %w", word, err)
				}
			}

			// Skip value
			keyPos, _ = g.Skip()
		}
		if err = rs.Build(ctx); err != nil {
			if rs.Collision() {
				logger.Info("Building recsplit. Collision happened. It's ok. Restarting...")
				if err := rs.ResetNextSalt(); err != nil {
					return err
				}
			} else {
				return fmt.Errorf("build idx: %w", err)
			}
		} else {
			break
		}
	}
	return nil
}

func (d *Domain) integrateDirtyFiles(sf StaticFiles, txNumFrom, txNumTo uint64) retiredFiles {
	if !d.Enabled {
		return nil
	}
	if txNumFrom == txNumTo {
		panic(fmt.Sprintf("assert: txNumFrom(%d) == txNumTo(%d)", txNumFrom, txNumTo))
	}
	if sf.valuesDecomp == nil {
		return nil // build was skipped for this domain — don't overwrite existing dirty files
	}

	retired := d.History.integrateDirtyFiles(sf.HistoryFiles, txNumFrom, txNumTo)

	base := filepath.Base(sf.valuesDecomp.FilePath())
	itemFrom, itemTo := txNumFrom, txNumTo
	if v4From, v4To, err := parseV4KVBaseName(base); err == nil {
		itemFrom, itemTo = v4From, v4To
	}

	fi := newFilesItem(itemFrom, itemTo)
	fi.version, _ = version.ParseVersion(base)
	fi.decompressor = sf.valuesDecomp
	fi.index = sf.valuesIdx
	fi.bindex = sf.valuesBt
	fi.existence = sf.existenceFilter
	return append(retired, d.dirtyFiles.replace(fi)...)
}

// unwind restores the state before txNumUnwindTo using the supplied diffs
// and prunes history from txNumUnwindTo onward. The caller manages flushing.
func (dt *DomainRoTx) unwind(
	ctx context.Context,
	rwTx kv.RwTx,
	txNumUnwindTo uint64,
	domainDiffs []kv.DomainEntryDiff,
	expandBranch func([]byte, branch.BranchData, uint64, uint64) (branch.BranchData, error),
) error {
	d := dt.d
	step := txNumUnwindTo / dt.stepSize

	sf := time.Now()
	defer mxUnwindTook.ObserveDuration(sf)
	mxRunningUnwind.Inc()
	defer mxRunningUnwind.Dec()
	logEvery := time.NewTicker(time.Second * 30)
	defer logEvery.Stop()

	valsCursor, err := rwTx.RwCursorDupSort(d.ValuesTable)
	if err != nil {
		return err
	}
	defer valsCursor.Close()
	unwindStepInverted := make([]byte, 8)
	binary.BigEndian.PutUint64(unwindStepInverted, ^uint64(step))

	for _, diff := range domainDiffs {
		diffKey := common.ToBytesZeroCopy(diff.Key)
		diffStepInverted, domainKey := diffKey[len(diffKey)-8:], diffKey[:len(diffKey)-8]
		var retainedValue []byte
		var found bool
		k, v, err := valsCursor.Seek(domainKey)
		for err == nil && k != nil {
			var storedStepInverted, value []byte
			if d.LargeValues {
				if len(k) != len(domainKey)+8 || !bytes.Equal(k[:len(domainKey)], domainKey) {
					break
				}
				storedStepInverted, value = k[len(domainKey):], v
			} else {
				if !bytes.Equal(k, domainKey) {
					break
				}
				storedStepInverted, value = v[:8], v[8:]
			}
			// Earlier restores can leave newer versions absent from this branch's diffs.
			newerThanUnwind := bytes.Compare(storedStepInverted, unwindStepInverted) < 0
			writtenAtDiffStep := bytes.Equal(storedStepInverted, diffStepInverted)
			if !newerThanUnwind && !writtenAtDiffStep {
				// A partial prune may leave rows already superseded by snapshot files.
				storedStep := kv.Step(^binary.BigEndian.Uint64(storedStepInverted))
				if storedStep.LastTxNum(dt.stepSize) >= dt.files.EndTxNum() {
					retainedValue, found = value, true
				}
				break
			}
			if err := valsCursor.DeleteCurrent(); err != nil {
				return err
			}
			k, v, err = valsCursor.Next()
		}
		if err != nil {
			return err
		}
		// Only the partially retained step needs its overwritten value restored.
		if diff.Value == nil || txNumUnwindTo%dt.stepSize == 0 || !bytes.Equal(diffStepInverted, unwindStepInverted) {
			continue
		}
		// A branch absent from the trie may still have unreachable bytes in storage.
		// Creating an empty version for it would leave a restore no retained update owns.
		if d.Name == kv.CommitmentDomain && !d.CommitmentV3Records && len(diff.Value) == 0 {
			continue
		}
		// A value already supplied by an older version needs no new entry.
		// Otherwise that entry could outlive the changesets of this step.
		if !found {
			var fileStartTxNum, fileEndTxNum uint64
			retainedValue, found, fileStartTxNum, fileEndTxNum, err = dt.getLatestFromFiles(domainKey, nil, kv.NoStepBound)
			if err != nil {
				return err
			}
			if found && expandBranch != nil {
				// Changesets contain full keys, even when the file uses references.
				retainedValue, err = expandBranch(domainKey, retainedValue, fileStartTxNum, fileEndTxNum)
				if err != nil {
					return err
				}
			}
		}
		if bytes.Equal(retainedValue, diff.Value) {
			continue
		}
		if d.LargeValues {
			err = rwTx.Put(d.ValuesTable, diffKey, diff.Value)
		} else {
			err = valsCursor.Put(domainKey, append(unwindStepInverted, diff.Value...)) //nolint:makezero
		}
		if err != nil {
			return err
		}
	}
	if _, err := dt.ht.prune(ctx, rwTx, txNumUnwindTo, math.MaxUint64, math.MaxUint64, true, logEvery); err != nil {
		return fmt.Errorf("[domain][%s] unwinding, prune history to txNum=%d, step %d: %w", dt.d.FilenameBase, txNumUnwindTo, step, err)
	}
	return nil
}

func (dt *DomainRoTx) debugGetLatestFromFiles(k []byte, maxTxNum uint64) (v []byte, found bool, fileStartTxNum uint64, fileEndTxNum uint64, err error) {
	return dt.lookupLatestFromFiles(k, nil, maxTxNum, maxTxNum != 0 && maxTxNum != math.MaxUint64)
}

func (dt *DomainRoTx) getLatestFromFiles(k, buf []byte, maxStep kv.Step) (v []byte, found bool, fileStartTxNum uint64, fileEndTxNum uint64, err error) {
	if maxStep == kv.NoStepBound {
		return dt.lookupLatestFromFiles(k, buf, 0, false)
	}
	maxTxNum := maxStep.LastTxNum(dt.stepSize)
	for _, f := range dt.files {
		if f.startTxNum <= maxTxNum && maxTxNum < f.endTxNum-1 {
			return nil, false, 0, 0, fmt.Errorf("max step %d splits %s domain file [%d,%d)", maxStep, dt.name, f.startTxNum, f.endTxNum)
		}
	}
	return dt.lookupLatestFromFiles(k, buf, maxTxNum, true)
}

// mayContainInFiles reports whether some file may hold k. Only filters in the heap reject a key: a mapped filter
// would read its pages one at a time here, so its key stays for the probed lookup, which batches those pages.
func (dt *DomainRoTx) mayContainInFiles(k []byte) bool {
	if len(dt.files) == 0 {
		return false
	}
	if !dt.d.Accessors.Has(statecfg.AccessorExistence) {
		return true
	}
	hi, _ := dt.ht.iit.hashKey(k)
	for _, f := range slices.Backward(dt.files) {
		if f.src.existence == nil || !f.src.existence.InMem() || f.src.existence.ContainsHash(hi) {
			return true
		}
	}
	return false
}

func (dt *DomainRoTx) lookupLatestFromFiles(k, buf []byte, maxTxNum uint64, bounded bool) (v []byte, found bool, fileStartTxNum uint64, fileEndTxNum uint64, err error) {
	if len(dt.files) == 0 {
		return
	}
	if !bounded {
		maxTxNum = math.MaxUint64
	}
	useExistenceFilter := dt.d.Accessors.Has(statecfg.AccessorExistence)
	hi, lo := dt.ht.iit.hashKey(k)

	// Walk newest→oldest; skip files starting strictly after maxTxNum so a key's
	// last write in an older .kv is still found (walkback bounded by maxTxNum).
	for i, f := range slices.Backward(dt.files) {
		if bounded && f.startTxNum > maxTxNum {
			continue
		}
		// fmt.Printf("getLatestFromFiles: lim=%d %d %d %d %d\n", maxTxNum, dt.files[i].startTxNum, dt.files[i].endTxNum, dt.files[i].startTxNum/dt.stepSize, dt.files[i].endTxNum/dt.stepSize)
		if useExistenceFilter {
			if f.src.existence != nil {
				maybe := dt.probe == nil && f.src.existence.ContainsHash(hi) || dt.probe != nil && f.src.existence.ContainsHashProbe(hi, dt.probe)
				if !maybe {
					if traceGetLatest == dt.name {
						fmt.Printf("GetLatest(%s, %x) -> existence index %s -> false\n", dt.d.FilenameBase, k, f.src.existence.FileName)
					}
					continue
				} else if traceGetLatest == dt.name {
					fmt.Printf("GetLatest(%s, %x) -> existence index %s -> true\n", dt.d.FilenameBase, k, f.src.existence.FileName)
				}
			} else if traceGetLatest == dt.name {
				fmt.Printf("GetLatest(%s, %x) -> existence index is nil %s\n", dt.name.String(), k, f.src.decompressor.FileName())
			}
		}

		v, found, _, err = dt.getLatestFromFile(i, k, buf, hi, lo)
		if err != nil {
			return nil, false, 0, 0, err
		}
		if !found {
			if traceGetLatest == dt.name {
				fmt.Printf("GetLatest(%s, %x) -> not found in file %s\n", dt.name.String(), k, f.src.decompressor.FileName())
			}
			continue
		}
		if traceGetLatest == dt.name {
			fmt.Printf("GetLatest(%s, %x) -> found in file %s\n", dt.name.String(), k, f.src.decompressor.FileName())
		}
		return v, true, f.startTxNum, f.endTxNum, nil
	}
	if traceGetLatest == dt.name {
		fmt.Printf("GetLatest(%s, %x) -> not found in %d files\n", dt.name.String(), k, len(dt.files))
	}
	return nil, false, 0, 0, nil
}

// getLatestFromFilesUpToStep is the step-bounded variant of
// getLatestFromFiles. It iterates files newest→oldest and skips any
// file whose end step (endTxNum / stepSize) is strictly greater than
// maxStep. Returns the first surviving file's value for key, with its
// file end step.
//
// Mode-B's commitment-anchor sub-op uses this to find a file-side
// commitment baseline whose internal txnum lands at-or-before
// toBlock's last txnum: the commitment domain has no history
// tracking (Hist.HistoryDisabled=true), so GetAsOf can't time-travel;
// instead we filter by file end step. A commitment file's
// KeyCommitmentState record is written at the file's last txnum
// (endTxNum-1) — a file whose end step ≤ maxStep necessarily has
// its record at ≤ toBlock's last txnum, which is what we need.
func (dt *DomainRoTx) getLatestFromFilesUpToStep(k []byte, maxStep kv.Step) (v []byte, found bool, fileEndStep kv.Step, err error) {
	if len(dt.files) == 0 {
		return
	}
	useExistenceFilter := dt.d.Accessors.Has(statecfg.AccessorExistence)
	hi, lo := dt.ht.iit.hashKey(k)

	maxAllowedEndTxNum := uint64(maxStep) * dt.stepSize

	for i, v0 := range slices.Backward(dt.files) {
		if v0.endTxNum > maxAllowedEndTxNum {
			continue
		}
		if useExistenceFilter && v0.src.existence != nil {
			if !v0.src.existence.ContainsHash(hi) {
				continue
			}
		}
		v, found, _, err = dt.getLatestFromFile(i, k, nil, hi, lo)
		if err != nil {
			return nil, false, 0, err
		}
		if !found {
			continue
		}
		return v, true, kv.Step(v0.endTxNum / dt.stepSize), nil
	}
	return nil, false, 0, nil
}

func (dt *DomainRoTx) getLatestFromFilesValSize(k []byte, maxTxNum uint64) (size int, found bool, err error) {
	if len(dt.files) == 0 {
		return 0, false, nil
	}
	if maxTxNum == 0 {
		maxTxNum = math.MaxUint64
	}
	useExistenceFilter := dt.d.Accessors.Has(statecfg.AccessorExistence)
	hi, lo := dt.ht.iit.hashKey(k)
	for i, f := range slices.Backward(dt.files) {
		if maxTxNum != math.MaxUint64 && f.startTxNum > maxTxNum {
			continue
		}
		if useExistenceFilter && f.src.existence != nil && !f.src.existence.ContainsHash(hi) {
			continue
		}
		size, found, err = dt.getLatestFromFileValSize(i, k, hi, lo)
		if err != nil {
			return 0, false, err
		}
		if found {
			return size, true, nil
		}
	}
	return 0, false, nil
}

func (dt *DomainRoTx) GetLatestValSize(key []byte, roTx kv.Tx) (size int, found bool, err error) {
	if !dt.d.Enabled {
		return 0, false, nil
	}
	v, _, found, err := dt.getLatestFromDb(key, roTx, kv.NoStepBound)
	if err != nil {
		return 0, false, fmt.Errorf("getLatestFromDb: %w", err)
	}
	if found {
		return len(v), true, nil
	}
	return dt.getLatestFromFilesValSize(key, 0)
}

// Returns the first txNum from available history
func (dt *DomainRoTx) HistoryStartFrom(tx kv.Tx) (uint64, error) {
	if len(dt.ht.files) == 0 { // if no history files, check in MDBX
		return dt.ht.h.minTxNumInDB(tx)
	}
	return dt.ht.files[0].startTxNum, nil
}

// HistoryCoverageStart returns the first txNum the domain's history covers, as
// opposed to the first txNum it happens to hold a record for. With history
// files that is the later start of the values and the index files, since a read
// needs both. Without them the DB holds every change made after the domain's
// frozen files, since pruning never reaches past them. This does not hold for a
// history with snapshots disabled, which is pruned on its own.
func (dt *DomainRoTx) HistoryCoverageStart() uint64 {
	if len(dt.ht.files) == 0 || len(dt.ht.iit.files) == 0 {
		return dt.files.EndTxNum()
	}
	return max(dt.ht.files[0].startTxNum, dt.ht.iit.files[0].startTxNum)
}

// GetAsOf does not always require usage of roTx. If it is possible to determine
// historical value based only on static files, roTx will not be used.
func (dt *DomainRoTx) GetAsOf(key []byte, txNum uint64, roTx kv.Tx) ([]byte, bool, error) {
	if !dt.d.Enabled {
		return nil, false, nil
	}

	v, hOk, err := dt.ht.HistorySeek(key, txNum, roTx)
	if err != nil {
		return nil, false, err
	}
	if hOk {
		if len(v) == 0 { // if history successfuly found marker of key creation
			if traceGetAsOf == dt.d.FilenameBase {
				fmt.Printf("DomainGetAsOf(%s  , %x, %d) -> not found in history\n", dt.d.FilenameBase, key, txNum)
			}
			return nil, false, nil
		}
		if traceGetAsOf == dt.d.FilenameBase {
			fmt.Printf("DomainGetAsOf(%s, %x, %d) -> found in history\n", dt.d.FilenameBase, key, txNum)
		}
		return v, v != nil, nil
	}
	if dt.name == kv.CommitmentDomain {
		// we need to dereference commitment keys to get actual value. DomainRoTx itself does not have
		// pointers to storage and account domains to do the reference. Aggregator tx must be called instead
		return nil, false, nil
	}
	var ok bool
	v, _, ok, err = dt.GetLatest(key, roTx)
	if err != nil {
		return nil, false, err
	}
	if traceGetAsOf == dt.d.FilenameBase {
		if ok {
			fmt.Printf("DomainGetAsOf(%s, %x, %d) -> found in latest state\n", dt.d.FilenameBase, key, txNum)
		} else {
			fmt.Printf("DomainGetAsOf(%s, %x, %d) -> not found in latest state\n", dt.d.FilenameBase, key, txNum)
		}
	}
	return v, v != nil, nil
}

func (dt *DomainRoTx) Close() {
	if dt.files == nil { // invariant: it's safe to call Close multiple times
		return
	}
	dt.closeValsCursor()
	dt.files = nil
	for _, r := range dt.mapReaders {
		r.Close()
	}
	dt.mapReaders = nil
	dt.ht.Close()
}

// reusableReader - for short read-and-forget operations. Must Reset this reader before use
func (dt *DomainRoTx) reusableReader(i int) *seg.Reader {
	if dt.dataReaders == nil {
		dt.dataReaders = make([]*seg.Reader, len(dt.files))
	}
	if dt.dataReaders[i] == nil {
		dt.dataReaders[i] = dt.dataReader(dt.files[i].src.decompressor)
	}
	return dt.dataReaders[i]
}

func (d *Domain) dataReader(f *seg.Decompressor) *seg.Reader {
	if !strings.Contains(f.FileName(), ".kv") {
		panic("assert: miss-use " + f.FileName())
	}
	g := f.MakeGetter()
	if dbg.FilesBlockingAsyncIO {
		g.EnableResidencyGate()
	}
	if dbg.FilesBlockingAsyncIOMultiPage {
		g.EnableMultiPageBlockingAsyncIO()
	}
	return seg.NewReader(g, d.Compression)
}

func (d *Domain) dataWriter(f *seg.Compressor, forceNoCompress bool) *seg.Writer {
	if !strings.Contains(f.FileName(), ".kv") {
		panic("assert: miss-use " + f.FileName())
	}
	if forceNoCompress {
		return seg.NewWriter(f, seg.CompressNone)
	}
	return seg.NewWriter(f, d.Compression)
}

func (dt *DomainRoTx) dataReader(f *seg.Decompressor) *seg.Reader { return dt.d.dataReader(f) }
func (dt *DomainRoTx) dataWriter(f *seg.Compressor, forceNoCompress bool) *seg.Writer {
	return dt.d.dataWriter(f, forceNoCompress)
}

func (dt *DomainRoTx) statelessIdxReader(i int) *recsplit.IndexReader {
	if dt.mapReaders == nil {
		dt.mapReaders = make([]*recsplit.IndexReader, len(dt.files))
	}
	if dt.mapReaders[i] == nil {
		dt.mapReaders[i] = dt.files[i].src.index.Reader()
	}
	return dt.mapReaders[i]
}

func (dt *DomainRoTx) statelessBtree(i int) *btindex.BtIndex {
	if dt.btReaders == nil {
		dt.btReaders = make([]*btindex.BtIndex, len(dt.files))
	}
	if dt.btReaders[i] == nil {
		dt.btReaders[i] = dt.files[i].src.bindex
	}
	return dt.btReaders[i]
}

var errSdTxImmutabilityInvariant = errors.New("tx passed into ShredDomains is immutable")

func (dt *DomainRoTx) closeValsCursor() {
	if dt.valsC != nil {
		dt.valsC.Close()
		dt.valCViewID = 0
		dt.valsC = nil
		// dt.vcParentPtr.Store(0)
	}
}

func (dt *DomainRoTx) valsCursor(tx kv.Tx) (c kv.Cursor, err error) {
	if dt.valsC != nil { // run in assert mode only
		if asserts {
			if tx.ViewID() != dt.valCViewID {
				panic(fmt.Errorf("%w: DomainRoTx=%s cursor ViewID=%d; given tx.ViewID=%d", errSdTxImmutabilityInvariant, dt.d.FilenameBase, dt.valCViewID, tx.ViewID())) // cursor opened by different tx, invariant broken
			}
			if mc, ok := dt.valsC.(interface{ IsClosed() bool }); ok && mc.IsClosed() {
				panic(fmt.Sprintf("domainRoTx=%s cursor lives longer than Cursor (=> than tx opened that cursor)", dt.d.FilenameBase))
			}
			// if dt.d.largeValues {
			// 	if mc, ok := dt.valsC.(*mdbx.MdbxCursor); ok && mc.IsClosed() {
			// 		panic(fmt.Sprintf("domainRoTx=%s cursor lives longer than Cursor (=> than tx opened that cursor)", dt.d.filenameBase))
			// 	}
			// } else {
			// 	if mc, ok := dt.valsC.(*mdbx.MdbxDupSortCursor); ok && mc.IsClosed() {
			// 		panic(fmt.Sprintf("domainRoTx=%s cursor lives longer than DupCursor (=> than tx opened that cursor)", dt.d.filenameBase))
			// 	}
			// }
		}
		return dt.valsC, nil
	}

	if asserts {
		dt.valCViewID = tx.ViewID()
	}
	if dt.d.LargeValues {
		dt.valsC, err = tx.Cursor(dt.d.ValuesTable)
		return dt.valsC, err
	}
	dt.valsC, err = tx.CursorDupSort(dt.d.ValuesTable)
	return dt.valsC, err
}

func (dt *DomainRoTx) getLatestFromDb(key []byte, roTx kv.Tx, maxStep kv.Step) ([]byte, kv.Step, bool, error) {
	if dt == nil {
		return nil, 0, false, nil
	}

	valsC, err := dt.valsCursor(roTx)
	if err != nil {
		return nil, 0, false, err
	}
	var v, foundInvStep []byte

	if dt.d.LargeValues {
		var fullkey []byte
		if maxStep == kv.NoStepBound {
			fullkey, v, err = valsC.Seek(key)
		} else {
			seekKey := make([]byte, len(key)+8)
			copy(seekKey, key)
			binary.BigEndian.PutUint64(seekKey[len(key):], ^uint64(maxStep))
			fullkey, v, err = valsC.Seek(seekKey)
		}
		if err != nil {
			return nil, 0, false, fmt.Errorf("valsCursor.Seek: %w", err)
		}
		if len(fullkey) == 0 {
			return nil, 0, false, nil // This key is not in DB
		}
		if !bytes.Equal(fullkey[:len(fullkey)-8], key) {
			return nil, 0, false, nil // This key is not in DB
		}
		foundInvStep = fullkey[len(fullkey)-8:]
	} else {
		var stepWithVal []byte
		if maxStep == kv.NoStepBound {
			_, stepWithVal, err = func() (_ []byte, _ []byte, err error) {
				defer func() {
					if rec := recover(); rec != nil {
						fmt.Println(fmt.Sprintf("%p: seek failed for: %d", dt, roTx.ViewID()), "reason", rec, "stack", dbg.Stack())
						err = fmt.Errorf("paniced ")
					}
				}()
				return valsC.SeekExact(key)
			}()
		} else {
			var invStep [8]byte
			binary.BigEndian.PutUint64(invStep[:], ^uint64(maxStep))
			stepWithVal, err = valsC.(kv.CursorDupSort).SeekBothRange(key, invStep[:])
		}
		if err != nil {
			return nil, 0, false, fmt.Errorf("valsCursor.Seek: %w", err)
		}
		if len(stepWithVal) == 0 {
			return nil, 0, false, nil
		}

		v = stepWithVal[8:]
		foundInvStep = stepWithVal[:8]
	}

	foundStep := kv.Step(^binary.BigEndian.Uint64(foundInvStep))

	if foundStep.LastTxNum(dt.stepSize) >= dt.files.EndTxNum() {
		return v, foundStep, true, nil
	}

	return nil, 0, false, err
}

// GetLatest returns the latest value and its MDBX row step or snapshot file's
// exclusive end step. The step does not establish when the value became valid.
// The boolean can be true for an empty deletion record.
func (dt *DomainRoTx) GetLatest(key []byte, roTx kv.Tx) ([]byte, kv.Step, bool, error) {
	return dt.getLatest(key, roTx, kv.GetLatestOptions{})
}

func (dt *DomainRoTx) getLatest(key []byte, roTx kv.Tx, opts kv.GetLatestOptions) ([]byte, kv.Step, bool, error) {
	if !dt.d.Enabled {
		return nil, 0, false, nil
	}
	metrics, start := opts.Metrics()
	maxStep := opts.MaxStep()
	var v []byte
	var foundStep kv.Step
	var found bool
	var err error

	if traceGetLatest == dt.name {
		defer func() {
			fmt.Printf("GetLatest(%s, '%x' -> '%x') (from db=%t; istep=%x stepInFiles=%d)\n",
				dt.name.String(), key, v, found, foundStep, dt.files.EndTxNum()/dt.stepSize)
		}()
	}

	v, foundStep, found, err = dt.getLatestFromDb(key, roTx, maxStep)
	if err != nil {
		return nil, 0, false, fmt.Errorf("getLatestFromDb: %w", err)
	}
	if found && foundStep <= maxStep {
		if metrics != nil && dbg.KVReadLevelledMetrics {
			metrics.UpdateDbReads(dt.name, start)
		}
		return v, foundStep, true, nil
	}

	var foundInFile bool
	var endTxNum uint64
	v, foundInFile, _, endTxNum, err = dt.getLatestFromFiles(key, opts.Buf(), maxStep)
	if metrics != nil && dbg.KVReadLevelledMetrics {
		metrics.UpdateFileReadsUnique(dt.name, key, start)
	}

	if err != nil {
		return nil, 0, false, fmt.Errorf("getLatestFromFiles: %w", err)
	}
	return v, kv.Step(endTxNum / dt.stepSize), foundInFile, nil
}

// RangeAsOf - if key doesn't exists in history - then look in latest state
func (dt *DomainRoTx) RangeAsOf(ctx context.Context, tx kv.Tx, fromKey, toKey []byte, ts uint64, asc order.By, limit int) (it stream.KV, err error) {
	if !asc {
		panic("implement me")
	}
	histStateIt, err := dt.ht.RangeAsOf(ctx, ts, fromKey, toKey, asc, kv.Unlim, tx)
	if err != nil {
		return nil, err
	}
	lastestStateIt, err := dt.DebugRangeLatest(tx, fromKey, toKey, kv.Unlim)
	if err != nil {
		return nil, err
	}
	return stream.UnionKV(histStateIt, lastestStateIt, limit), nil
}

func (dt *DomainRoTx) DebugRangeLatest(roTx kv.Tx, fromKey, toKey []byte, limit int) (*DomainLatestIterFile, error) {
	s := &DomainLatestIterFile{
		from: fromKey, to: toKey, limit: limit,
		orderAscend: order.Asc,
		aggStep:     dt.stepSize,
		roTx:        roTx,
		valsTable:   dt.d.ValuesTable,
		logger:      dt.d.logger,
		h:           &CursorHeap{},
	}
	if err := s.init(dt); err != nil {
		s.Close() // it's responsibility of constructor (our) to close resource on error
		return nil, err
	}
	return s, nil
}

// DebugRangeLatestFromFiles iterates over keys in .kv snapshot files only,
// ignoring keys in MDBX.
func (dt *DomainRoTx) DebugRangeLatestFromFiles(fromKey, toKey []byte, limit int) (*DomainLatestIterFile, error) {
	s := &DomainLatestIterFile{
		from: fromKey, to: toKey, limit: limit,
		orderAscend: order.Asc,
		aggStep:     dt.stepSize,
		filesOnly:   true,
		logger:      dt.d.logger,
		h:           &CursorHeap{},
	}
	if err := s.init(dt); err != nil {
		s.Close() // it's responsibility of constructor (our) to close resource on error
		return nil, err
	}
	return s, nil
}

// CanPruneUntil returns true if domain OR history tables can be pruned until txNum
func (dt *DomainRoTx) CanPruneUntil(tx kv.Tx, untilTx uint64) bool {
	canDomain, _ := dt.canScanPruneDomainTables(tx, untilTx)
	canHistory, _ := dt.ht.canPruneUntil(tx, untilTx)
	return canHistory || canDomain
}

func (dt *DomainRoTx) checkFilesDBGap(tx kv.Tx) error {
	prg, err := GetPruneValProgress(tx, []byte(dt.d.ValuesTable))
	if err != nil {
		return err
	}
	// On-disk coverage of the VALUES files, which is what the prune mark read
	// above is about. Not the visible set: a view can be deliberately
	// truncated — an unwind builds one whose ceiling is the unwind target —
	// and the files it hides are still in the datadir. Not the minimum with
	// history either: history has its own prune mark and is routinely
	// sparser. The question here is whether these values are THERE.
	if filesEnd := dt.d.dirtyFiles.EndTxNumMax(); prg.TxTo > filesEnd {
		return fmt.Errorf("gap between snapshot files and DB for domain %s: files end at txNum %d but the DB was pruned up to %d — [%d, %d) is in neither. Maybe you removed snapshot files (e.g. `snapshots rm-state --latest`) but forgot to run `integration stage_exec --reset` (or `integration stage_custom_trace --reset` for custom-trace domains)?",
			dt.d.FilenameBase, filesEnd, prg.TxTo, filesEnd, prg.TxTo)
	}
	return nil
}

// checks if there is anything to prune in DOMAIN tables.
// everything that aggregated is prunable.
// history.CanPrune should be called separately because it responsible for different tables
func (dt *DomainRoTx) canScanPruneDomainTables(tx kv.Tx, untilTx uint64) (can bool, maxStepToPrune kv.Step) {
	if m := dt.files.EndTxNum(); m > 0 {
		maxStepToPrune = lastFullyCoveredStep(m, dt.stepSize)
	}

	prg, err := GetPruneValProgress(tx, []byte(dt.d.ValuesTable))
	if err != nil {
		dt.d.logger.Error("get domain pruning progress", "name", dt.d.FilenameBase, "error", err)
		return false, maxStepToPrune
	}

	done := prg.KeyProgress == prune.Done && prg.ValueProgress == prune.Done && untilTx <= prg.TxTo

	// Backlog comes from the values table's own prune progress: the history keys
	// table tracks separate progress, and stays empty when history is disabled -
	// as it is for commitment by default. prg.TxTo is the rotation's target,
	// stored even when the scan was cut short, so only a completed rotation proves
	// the values below it are gone; txFrom is 0, so an unfinished one bounds nothing.
	prunedThrough := uint64(0)
	if prg.ValueProgress == prune.Done {
		prunedThrough = prg.TxTo
	}
	delta := 0.0
	if filesEnd := dt.files.EndTxNum(); filesEnd > prunedThrough {
		delta = float64(filesEnd-prunedThrough) / float64(dt.stepSize)
	}
	switch dt.name {
	case kv.AccountsDomain:
		mxPrunableDAcc.Set(delta)
	case kv.StorageDomain:
		mxPrunableDSto.Set(delta)
	case kv.CodeDomain:
		mxPrunableDCode.Set(delta)
	case kv.CommitmentDomain:
		mxPrunableDComm.Set(delta)
	}
	return !done, maxStepToPrune
}

type DomainPruneStat struct {
	MinStep  kv.Step
	MaxStep  kv.Step
	Values   uint64
	Dups     uint64
	Progress prune.Progress
	History  *InvertedIndexPruneStat
}

func (dc *DomainPruneStat) PrunedNothing() bool {
	return dc.Values == 0 && dc.Progress == prune.Done && (dc.History == nil || dc.History.PrunedNothing())
}

func (dc *DomainPruneStat) String() (kvstr string) {
	if dc.PrunedNothing() {
		return ""
	}
	if dc.Values > 0 {
		kvstr = fmt.Sprintf("kv: %s %s from steps %d-%d; status: %s", common.PrettyCounter(dc.Values), common.PrettyCounter(dc.Dups), dc.MinStep, dc.MaxStep, dc.Progress)
	}
	if dc.History != nil {
		if kvstr != "" {
			kvstr += ", "
		}
		kvstr += dc.History.String()
	}
	return kvstr
}

func (dc *DomainPruneStat) Accumulate(other *DomainPruneStat) {
	if other == nil {
		return
	}
	dc.MinStep = min(dc.MinStep, other.MinStep)
	dc.MaxStep = max(dc.MaxStep, other.MaxStep)
	dc.Values += other.Values
	dc.Progress = min(dc.Progress, other.Progress)
	if dc.History == nil {
		if other.History != nil {
			dc.History = other.History
		}
	} else {
		dc.History.Accumulate(other.History)
	}
}

// Prune deletes what files already hold, up to txTo. A domain's values are
// step-keyed: one row stands for every write that landed in its step, so a
// bound inside a step would delete the whole row while files hold only the
// part below the cut, and reads would fall through to an older file. The
// files' reach is therefore rounded down to a step boundary.
func (dt *DomainRoTx) Prune(ctx context.Context, rwTx kv.RwTx, step kv.Step, txFrom, txTo, limit uint64, logEvery *time.Ticker) (stat *DomainPruneStat, err error) {
	filesReach := dt.files.EndTxNum() / dt.stepSize * dt.stepSize
	txTo = min(txTo, filesReach)
	return dt.prune(ctx, rwTx, step, txFrom, txTo, limit, logEvery)
}

func (dt *DomainRoTx) prune(ctx context.Context, rwTx kv.RwTx, step kv.Step, txFrom, txTo, limit uint64, logEvery *time.Ticker) (stat *DomainPruneStat, err error) {
	if limit == 0 {
		limit = math.MaxUint64
	}
	defer mxPruneTookDomain.ObserveDuration(time.Now())
	stat = &DomainPruneStat{MinStep: math.MaxUint64}
	if stat.History, err = dt.ht.Prune(ctx, rwTx, txFrom, txTo, limit, false, logEvery); err != nil {
		return nil, fmt.Errorf("prune history at step %d [%d, %d): %w", step, txFrom, txTo, err)
	}
	prg, err := GetPruneValProgress(rwTx, []byte(dt.d.ValuesTable))
	if err != nil {
		return stat, err
	}
	if prg != nil && prg.TxTo >= txTo && prg.ValueProgress == prune.Done {
		stat.Progress = prune.Done
		return stat, nil
	}
	if prg == nil {
		prg = &prune.Stat{}
	}
	// Rolling scan: preserve the B-tree key cursor across txTo advances.
	// Only reset to First when the previous rotation completed.
	if prg.ValueProgress == prune.Done {
		prg.ValueProgress = prune.First
		prg.LastPrunedValue = nil
		prg.LastPrunedKey = nil
	}
	prg.TxFrom = txFrom
	prg.TxTo = txTo

	mxPruneInProgress.Inc()
	defer mxPruneInProgress.Dec()
	var valsCursor kv.PseudoDupSortRwCursor
	var mode prune.StorageMode
	if dt.d.LargeValues {
		mode = prune.StepKeyStorageMode
		valsRwCursor, err := rwTx.RwCursor(dt.d.ValuesTable)
		if err != nil {
			return stat, fmt.Errorf("create %s domain values cursor: %w", dt.name.String(), err)
		}
		defer valsRwCursor.Close()

		switch c := valsRwCursor.(type) {
		case *mdbx2.MdbxCursor:
			valsCursor = &mdbx2.MdbxCursorPseudoDupSort{MdbxCursor: c}
		case *mdbx2.MdbxDupSortCursor:
			valsCursor = valsRwCursor.(*mdbx2.MdbxDupSortCursor)
		default:
			valsCursor = &kv.RwCursorPseudoDupSort{RwCursor: c}
		}
		defer valsCursor.Close()
	} else {
		mode = prune.StepValueStorageMode
		valsCursor, err = rwTx.RwCursorDupSort(dt.d.ValuesTable)
		if err != nil {
			return stat, fmt.Errorf("create %s domain values cursor: %w", dt.name.String(), err)
		}
		defer valsCursor.Close()
	}

	prg.KeyProgress = prune.Done // domains don't have key tables

	pruneStat, err := prune.TableScanningPrune(ctx, "domain "+dt.name.String(), dt.d.FilenameBase, txFrom, txTo, dt.stepSize,
		logEvery, dt.d.logger, nil, valsCursor, prg, mode)
	if err != nil {
		return stat, err
	}
	defer func() {
		pruneStat.TxFrom, pruneStat.TxTo = txFrom, txTo
		err = SavePruneValProgress(rwTx, dt.d.ValuesTable, pruneStat)
		if err != nil {
			dt.d.logger.Error("prune val progress", "name", dt.name, "err", err)
		}
	}()
	if pruneStat == nil {
		return stat, errors.New("prune stat is nil")
	}
	mxPruneSizeDomain.AddUint64(pruneStat.PruneCountValues)
	mxDupsPruneSizeIndex.AddUint64(pruneStat.DupsDeleted)

	stat.MinStep = kv.Step(pruneStat.MinTxNum / dt.stepSize)
	stat.MaxStep = kv.Step(pruneStat.MaxTxNum / dt.stepSize)
	stat.Values = pruneStat.PruneCountValues
	stat.Dups = pruneStat.DupsDeleted
	stat.Progress = pruneStat.ValueProgress

	return stat, err
}

func (dt *DomainRoTx) stepsRangeInDB(tx kv.Tx) (from, to float64) {
	return dt.ht.iit.stepsRangeInDB(tx)
}

func (dt *DomainRoTx) Tables() (res []string) {
	return []string{dt.d.ValuesTable, dt.ht.h.ValuesTable, dt.ht.iit.ii.KeysTable, dt.ht.iit.ii.ValuesTable}
}

func (dt *DomainRoTx) Files() (res VisibleFiles) {
	for _, item := range dt.files {
		if item.src.decompressor != nil {
			res = append(res, item)
		}
	}
	return append(res, dt.ht.Files()...)
}
func (dt *DomainRoTx) Name() kv.Domain { return dt.name }

// [startTxNum, endTxNum)
func (dt *DomainRoTx) TraceKey(ctx context.Context, key []byte, startTxNum, endTxNum uint64, roTx kv.Tx) (stream.U64V, error) {
	// need to do this first as TraceKey doesn't work if internal seg readers are seeked into different locations
	v2, ok, err := dt.GetAsOf(key, endTxNum, roTx)
	if err != nil {
		return nil, err
	}
	if !ok {
		v2 = nil
	}

	ht, err := dt.ht.DebugHistoryTraceKey(ctx, key, startTxNum, endTxNum, roTx)
	if err != nil {
		return nil, err
	}

	prevTxNum := int64(-1)
	fht := stream.FilterDuo(ht, func(txNum uint64, v []byte) bool {
		if prevTxNum == -1 {
			prevTxNum = int64(txNum)
			return false
		}
		return true
	})

	tfht := stream.TransformDuo(fht, func(txNum uint64, v []byte) (uint64, []byte, error) {
		defer func() {
			prevTxNum = int64(txNum)
		}()

		return uint64(prevTxNum), v, nil
	})

	// using maxuint64, so that this values goes last in asc order
	// then when we actually use this value, we adjust the txNum
	ds := stream.NewSingleDuo(uint64(math.MaxUint64), v2)
	dst := stream.Union2(tfht, ds, order.Asc, kv.Unlim)

	fdst := stream.FilterDuo(dst, func(txNum uint64, v []byte) bool {
		return prevTxNum != -1 // is there history value?, if no...we don't want GetAsOf value either
	})

	return stream.TransformDuo(fdst, func(txNum uint64, v []byte) (uint64, []byte, error) {
		if txNum == math.MaxUint64 {
			// prevTxNum has the last txNum in the stream
			txNum = uint64(prevTxNum)
		}
		return txNum, v, nil
	}), nil
}
