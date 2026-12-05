package state

import (
	"context"
	"slices"
	"time"

	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/state/statecfg"
)

type aggDirtyFilesRoTx struct {
	agg     *Aggregator
	visible *aggregatorVisible
	domain  []*domainDirtyFilesRoTx
	ii      [kv.StandaloneIdxLen]*iiDirtyFilesRoTx
}

type domainDirtyFilesRoTx struct {
	d       *Domain
	files   []*FilesItem
	history *historyDirtyFilesRoTx
}

type historyDirtyFilesRoTx struct {
	h     *History
	files []*FilesItem
	ii    *iiDirtyFilesRoTx
}

type iiDirtyFilesRoTx struct {
	ii    *InvertedIndex
	files []*FilesItem
}

func (a *Aggregator) DebugBeginDirtyFilesRo() *aggDirtyFilesRoTx {
	ac := &aggDirtyFilesRoTx{
		agg:    a,
		domain: make([]*domainDirtyFilesRoTx, len(a.d)),
	}

	a.dirtyFilesLock.Lock()
	defer a.dirtyFilesLock.Unlock()
	// Pin the current generation (load+increment suffices — we hold dirtyFilesLock,
	// so no publish can race us). The pin protects every dirty file captured below,
	// even ones absent from the visible set: such a file can only be retired at a
	// generation >= this, and oldest-first reclaim won't delete it until Close.
	ac.visible = a.visible.Load()
	ac.visible.refcnt.Add(1)
	for i, d := range a.d {
		ac.domain[i] = d.DebugBeginDirtyFilesRo()
	}

	for i := 0; i < a.iisCount; i++ {
		ac.ii[i] = a.iis[i].DebugBeginDirtyFilesRo()
	}

	return ac
}

func (ac *aggDirtyFilesRoTx) MadvNormal() *aggDirtyFilesRoTx {
	for _, d := range ac.domain {
		for _, f := range d.files {
			f.MadvNormal()
		}
		for _, f := range d.history.files {
			f.MadvNormal()
		}
		for _, f := range d.history.ii.files {
			f.MadvNormal()
		}
	}
	for _, ii := range ac.ii {
		if ii == nil {
			continue
		}
		for _, f := range ii.files {
			f.MadvNormal()
		}
	}
	return ac
}

func (ac *aggDirtyFilesRoTx) DisableReadAhead() {
	for _, d := range ac.domain {
		for _, f := range d.files {
			f.DisableReadAhead()
		}
		for _, f := range d.history.files {
			f.DisableReadAhead()
		}
		for _, f := range d.history.ii.files {
			f.DisableReadAhead()
		}
	}
	for _, ii := range ac.ii {
		if ii == nil {
			continue
		}
		for _, f := range ii.files {
			f.DisableReadAhead()
		}
	}
}

func (ac *aggDirtyFilesRoTx) FilesWithMissedAccessors() (mf *MissedAccessorAggFiles) {
	mf = &MissedAccessorAggFiles{
		domain: make(map[kv.Domain]*MissedAccessorDomainFiles),
		ii:     make(map[kv.InvertedIdx]*MissedAccessorIIFiles),
	}
	domainDL := readDirNames(ac.agg.dirs.SnapDomain)
	accessorDL := readDirNames(ac.agg.dirs.SnapAccessors)
	for _, d := range ac.domain {
		mf.domain[d.d.Name] = d.filesWithMissedAccessors(domainDL, accessorDL)
	}
	for _, ii := range ac.ii {
		if ii == nil {
			continue
		}
		mf.ii[ii.ii.Name] = ii.filesWithMissedAccessors(accessorDL)
	}
	return
}

func (ac *aggDirtyFilesRoTx) dropCovered(mf *MissedAccessorAggFiles) {
	ac.agg.dirtyFilesLock.Lock() // the dependency checker reads live dirty files
	defer ac.agg.dirtyFilesLock.Unlock()
	// a smaller file covers only if it can become visible: its dependents are present
	drop := func(missed MissedFilesMap, all []*FilesItem, l statecfg.Accessors, dependentsPresent func(startTxNum, endTxNum uint64) bool) {
		if missed.IsEmpty() {
			return
		}
		if dependentsPresent != nil {
			all = slices.DeleteFunc(slices.Clone(all), func(f *FilesItem) bool { return !dependentsPresent(f.startTxNum, f.endTxNum) })
		}
		for acc := range missed {
			missed[acc] = dropCoveredAccessors(missed[acc], all, l)
		}
	}
	for _, d := range ac.domain {
		df := mf.domain[d.d.Name]
		drop(df.files, d.files, d.d.Accessors, d.d.dependentsPresent())
		// a .v file's accessor is addressed by the key ordinals of the .ef file of the same range
		efs := d.history.ii.ii
		drop(df.history.files, d.history.files, d.history.h.Accessors, func(startTxNum, endTxNum uint64) bool {
			ef, ok := efs.dirtyFiles.Get(&FilesItem{startTxNum: startTxNum, endTxNum: endTxNum})
			return ok && checkForVisibility(ef, efs.Accessors, false)
		})
		drop(df.history.ii.files, d.history.ii.files, d.history.ii.ii.Accessors, d.history.ii.ii.dependentsPresent())
	}
	for _, ii := range ac.ii {
		if ii == nil {
			continue
		}
		drop(mf.ii[ii.ii.Name].files, ii.files, ii.ii.Accessors, ii.ii.dependentsPresent())
	}
}

func (ac *aggDirtyFilesRoTx) Close() {
	if ac.agg == nil {
		return
	}
	agg := ac.agg
	for _, d := range ac.domain {
		d.Close()
	}

	for _, ii := range ac.ii {
		if ii == nil {
			continue
		}
		ii.Close()
	}
	ac.agg = nil
	ac.domain = nil
	ac.ii = [kv.StandaloneIdxLen]*iiDirtyFilesRoTx{}

	// Release the pinned generation; if it was the last reader, reclaim any files
	// retired (by a concurrent merge) while we held it.
	agg.releaseVisibleFiles(ac.visible)
	ac.visible = nil
}

func (d *Domain) DebugBeginDirtyFilesRo() *domainDirtyFilesRoTx {
	var files []*FilesItem
	iter := d.dirtyFiles.Iter()
	defer iter.Release()
	for ok := iter.First(); ok; ok = iter.Next() {
		files = append(files, iter.Item())
	}
	return &domainDirtyFilesRoTx{
		d:       d,
		files:   files,
		history: d.History.DebugBeginDirtyFilesRo(),
	}
}

func (d *domainDirtyFilesRoTx) filesWithMissedAccessors(domainDL, accessorDL dirListing) *MissedAccessorDomainFiles {
	return &MissedAccessorDomainFiles{
		files: map[statecfg.Accessors][]*FilesItem{
			statecfg.AccessorBTree:   d.d.missedBtreeAccessors(d.files, domainDL),
			statecfg.AccessorHashMap: d.d.missedMapAccessors(d.files, domainDL),
		},
		history: d.history.filesWithMissedAccessors(accessorDL),
	}
}

func (d *domainDirtyFilesRoTx) Close() {
	if d.d == nil {
		return
	}
	d.history.Close()
	d.files = nil
	d.d = nil
}

func (h *History) DebugBeginDirtyFilesRo() *historyDirtyFilesRoTx {
	var files []*FilesItem
	iter := h.dirtyFiles.Iter()
	defer iter.Release()
	for ok := iter.First(); ok; ok = iter.Next() {
		files = append(files, iter.Item())
	}
	return &historyDirtyFilesRoTx{
		h:     h,
		files: files,
		ii:    h.InvertedIndex.DebugBeginDirtyFilesRo(),
	}
}

func (f *historyDirtyFilesRoTx) filesWithMissedAccessors(dl dirListing) *MissedAccessorHistoryFiles {
	return &MissedAccessorHistoryFiles{
		ii: f.ii.filesWithMissedAccessors(dl),
		files: map[statecfg.Accessors][]*FilesItem{
			statecfg.AccessorHashMap: f.h.missedMapAccessors(f.files, dl),
		},
	}
}

func (f *historyDirtyFilesRoTx) Close() {
	if f.h == nil {
		return
	}
	f.ii.Close()
	f.files = nil
	f.h = nil
}

func (ii *InvertedIndex) DebugBeginDirtyFilesRo() *iiDirtyFilesRoTx {
	var files []*FilesItem
	iter := ii.dirtyFiles.Iter()
	defer iter.Release()
	for ok := iter.First(); ok; ok = iter.Next() {
		files = append(files, iter.Item())
	}
	return &iiDirtyFilesRoTx{
		ii:    ii,
		files: files,
	}
}

func (f *iiDirtyFilesRoTx) filesWithMissedAccessors(dl dirListing) (mf *MissedAccessorIIFiles) {
	return &MissedAccessorIIFiles{
		files: map[statecfg.Accessors][]*FilesItem{
			statecfg.AccessorHashMap: f.ii.missedMapAccessors(f.files, dl),
		},
	}
}

func (f *iiDirtyFilesRoTx) Close() {
	if f.ii == nil {
		return
	}
	f.files = nil
	f.ii = nil
}

func (a *Aggregator) PeriodicalyPrintProcessSet(ctx context.Context) {
	go func() {
		logEvery := time.NewTicker(30 * time.Second)
		defer logEvery.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-logEvery.C:
				if s := a.backgroundProgress.String(); s != "" {
					a.logger.Info("[agg] building", "files", s)
				}
			}
		}
	}()
}

// fileItems collection of missed files
type (
	MissedFilesMap         map[statecfg.Accessors][]*FilesItem
	MissedAccessorAggFiles struct {
		domain map[kv.Domain]*MissedAccessorDomainFiles
		ii     map[kv.InvertedIdx]*MissedAccessorIIFiles
	}
)

func (m MissedFilesMap) IsEmpty() bool {
	for _, v := range m {
		if len(v) > 0 {
			return false
		}
	}
	return true
}

func (m *MissedAccessorAggFiles) IsEmpty() bool {
	if m == nil {
		return true
	}
	for _, v := range m.domain {
		if !v.IsEmpty() {
			return false
		}
	}
	for _, v := range m.ii {
		if !v.IsEmpty() {
			return false
		}
	}

	return true
}

type MissedAccessorDomainFiles struct {
	history *MissedAccessorHistoryFiles
	files   MissedFilesMap
}

// missedSets names the items missing any accessor their domain declares. A
// primary short of one member is rebuilt with all of them, so the rebuild is
// per set rather than per accessor kind.
func (m *MissedAccessorDomainFiles) missedSets() []*FilesItem {
	var out []*FilesItem
	seen := make(map[*FilesItem]struct{})
	for _, accessor := range []statecfg.Accessors{statecfg.AccessorBTree, statecfg.AccessorHashMap} {
		for _, item := range m.files[accessor] {
			if _, ok := seen[item]; ok {
				continue
			}
			seen[item] = struct{}{}
			out = append(out, item)
		}
	}
	return out
}

func (m *MissedAccessorDomainFiles) IsEmpty() bool {
	if m == nil {
		return true
	}
	return m.files.IsEmpty() && m.history.IsEmpty()
}

type MissedAccessorHistoryFiles struct {
	ii    *MissedAccessorIIFiles
	files MissedFilesMap
}

func (m *MissedAccessorHistoryFiles) missedMapAccessors() []*FilesItem {
	return m.files[statecfg.AccessorHashMap]
}

func (m *MissedAccessorHistoryFiles) IsEmpty() bool {
	if m == nil {
		return true
	}
	for _, v := range m.files {
		if len(v) > 0 {
			return false
		}
	}
	return m.ii.IsEmpty()
}

type MissedAccessorIIFiles struct {
	files MissedFilesMap
}

func (m *MissedAccessorIIFiles) missedMapAccessors() []*FilesItem {
	return m.files[statecfg.AccessorHashMap]
}

func (m *MissedAccessorIIFiles) IsEmpty() bool {
	if m == nil {
		return true
	}
	return m.files.IsEmpty()
}

// FilePaths returns the on-disk paths of every parent file whose
// accessors are missing (across every accessor type), made relative
// to basePath. Feeds BuildMissedAccessors's NotifyOnFilesChange
// contract: post-build the callback receives the paths so the
// lifecycle driver can re-inspect them and advance their state now
// that accessors exist.
func (m *MissedAccessorAggFiles) FilePaths(basePath string) []string {
	var out []string
	if m == nil {
		return out
	}
	for _, d := range m.domain {
		if d == nil {
			continue
		}
		for _, items := range d.files {
			for _, it := range items {
				out = append(out, it.FilePaths(basePath)...)
			}
		}
		if d.history != nil {
			for _, items := range d.history.files {
				for _, it := range items {
					out = append(out, it.FilePaths(basePath)...)
				}
			}
			if d.history.ii != nil {
				for _, items := range d.history.ii.files {
					for _, it := range items {
						out = append(out, it.FilePaths(basePath)...)
					}
				}
			}
		}
	}
	for _, ii := range m.ii {
		if ii == nil {
			continue
		}
		for _, items := range ii.files {
			for _, it := range items {
				out = append(out, it.FilePaths(basePath)...)
			}
		}
	}
	return out
}

func (at *AggregatorRoTx) DbgDomain(idx kv.Domain) *DomainRoTx         { return at.d[idx] }
func (at *AggregatorRoTx) DbgII(idx kv.InvertedIdx) *InvertedIndexRoTx { return at.searchII(idx) }

// DbgHistoryII returns the inverted index of a domain's history: the files HistorySeek searches.
func (at *AggregatorRoTx) DbgHistoryII(d kv.Domain) *InvertedIndexRoTx { return at.d[d].ht.iit }

func (at *AggregatorRoTx) searchII(idx kv.InvertedIdx) *InvertedIndexRoTx {
	for i := 0; i < at.iisCount; i++ {
		if at.iis[i].name == idx {
			return at.iis[i]
		}
	}
	return nil
}
