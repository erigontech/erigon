package reset

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/backup"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/preverified"
	"github.com/erigontech/erigon/db/recsplit"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/db/version"

	g "github.com/anacrolix/generics"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	mdbxgo "github.com/erigontech/mdbx-go/mdbx"
)

type Stats struct {
	TorrentFiles int
	DataFiles    int
	UnknownFiles int
}

// Configuration struct to perform datadir resets.
type Reset struct {
	Logger               log.Logger
	RemoveFunc           func(name OsFilePath) error
	PreverifiedSnapshots preverified.SortedItems
	RemoveUnknown        bool
	// AllowMixedStateBuilds skips the commitment/state build check.
	AllowMixedStateBuilds bool
	DryRun                bool
	RemoveCaplin          bool
	RemoveCaplinBlobs     bool
	Dirs                  *datadir.Dirs

	keptCaplinIndex os.FileInfo

	stats struct {
		removed  Stats
		retained Stats
	}
}

var stateFileName = regexp.MustCompile(`^(v[0-9]+(?:\.[0-9]+)?)-([a-z]+)\.([0-9]+)-([0-9]+)\.(kv|v|ef)$`)

type stateFile struct {
	ver              string
	entity           string
	ext              string
	stepRange        string
	fromStep, toStep uint64
}

func parseStateFile(name string) (stateFile, bool) {
	m := stateFileName.FindStringSubmatch(name)
	if m == nil {
		return stateFile{}, false
	}
	fromStep, err := strconv.ParseUint(m[3], 10, 64)
	if err != nil {
		return stateFile{}, false
	}
	toStep, err := strconv.ParseUint(m[4], 10, 64)
	if err != nil || fromStep > toStep {
		return stateFile{}, false
	}
	return stateFile{ver: m[1], entity: m[2], ext: m[5], stepRange: m[3] + "-" + m[4], fromStep: fromStep, toStep: toStep}, true
}

// domainBuild is the file a step range will hold for one entity once reset is done and the
// downloader has fetched what the manifest describes. Only the highest version of a logical file is
// opened, so that is the one recorded.
type domainBuild struct {
	name          string
	path          string
	retainedLocal bool
	ver           version.Version
	fromStep      uint64
	toStep        uint64
}

// referenced reports whether a commitment file of this version and span stores shortened keys,
// which are the byte offsets that a differing build invalidates. Steps are passed with a step size
// of one, since the file name already counts in steps.
func (b *domainBuild) referenced() bool {
	return state.CommitmentBranchReferenced(b.ver, 1, b.fromStep, b.toStep)
}

func (b *domainBuild) keeps(ver version.Version, name string) bool {
	return b != nil && (b.ver.Cmp(ver) > 0 || (b.ver.Cmp(ver) == 0 && b.name <= name))
}

// checkStateBuilds reports step ranges whose commitment file would end up from a different build
// than its accounts/storage files.
//
// Commitment values address accounts and storage records by byte offset into the .kv of the same
// step range, so the two only agree when they come from the same build. Reset normalises whatever
// the manifest describes and leaves the rest untouched, so a range holding one of each ends up with
// offsets pointing into bytes that moved.
func (reset *Reset) checkStateBuilds() error {
	// Everything the manifest does not describe is about to be removed, so no local build survives
	// to be paired with a canonical one.
	if reset.RemoveUnknown {
		return nil
	}

	builds := map[string]map[string]*domainBuild{}
	record := func(fileName, path string) {
		f, ok := parseStateFile(fileName)
		if !ok {
			return
		}
		ver, err := version.ParseVersion(f.ver)
		if err != nil {
			return
		}
		stepRange, entity := f.stepRange, f.entity+"."+f.ext
		if builds[stepRange] == nil {
			builds[stepRange] = map[string]*domainBuild{}
		}
		if builds[stepRange][entity].keeps(ver, fileName) {
			return
		}
		builds[stepRange][entity] = &domainBuild{
			name:          fileName,
			path:          path,
			retainedLocal: path != "",
			ver:           ver,
			fromStep:      f.fromStep,
			toStep:        f.toStep,
		}
	}

	accessors := map[string]*domainBuild{}
	recordAccessor := func(fileName, path string) {
		v, unversioned, ok := strings.Cut(fileName, "-")
		if !ok {
			return
		}
		ver, err := version.ParseVersion(v)
		if err != nil || accessors[unversioned].keeps(ver, fileName) {
			return
		}
		accessors[unversioned] = &domainBuild{name: fileName, path: path, ver: ver}
	}

	// A file the manifest describes ends up canonical whether or not it is on disk now: reset drops
	// the lock file, and the next sync fetches or repairs it.
	for _, item := range reset.PreverifiedSnapshots {
		dir, name, _ := strings.Cut(item.Name, "/")
		switch dir {
		case "domain":
			record(name, "")
			recordAccessor(name, "")
		case "history", "idx":
			record(name, "")
		}
	}

	for _, dir := range []string{reset.Dirs.SnapDomain, reset.Dirs.SnapHistory, reset.Dirs.SnapIdx} {
		entries, err := os.ReadDir(dir)
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		info, err := os.Lstat(dir)
		walkedAtStartup := err == nil && info.IsDir()
		for _, entry := range entries {
			if entry.IsDir() {
				continue
			}
			name, kept := entry.Name(), true
			if walkedAtStartup {
				name, kept = reset.Dirs.RenamedOldVersion(dir, entry.Name())
			}
			if !kept {
				continue
			}
			path := filepath.Join(dir, entry.Name())
			if _, known := reset.PreverifiedSnapshots.Get(filepath.Base(dir) + "/" + name); known {
				path = ""
			}
			record(name, path)
			if dir == reset.Dirs.SnapDomain {
				recordAccessor(name, path)
			}
		}
	}

	entityEnds := map[string]uint64{}
	for _, files := range builds {
		for entity, f := range files {
			if f.path == "" || opens(f.path) {
				entityEnds[entity] = max(entityEnds[entity], f.toStep)
			}
		}
	}
	visibleEnd := uint64(math.MaxUint64)
	for _, end := range entityEnds {
		visibleEnd = min(visibleEnd, end)
	}
	usable := func(commitment *domainBuild) bool {
		span := fmt.Sprintf("commitment.%d-%d.", commitment.fromStep, commitment.toStep)
		for _, accessor := range []struct {
			kind statecfg.Accessors
			ext  string
			open func(path string) error
		}{
			{statecfg.AccessorHashMap, "kvi", openHashMap},
			{statecfg.AccessorBTree, "bt", nil},
			{statecfg.AccessorExistence, "kvei", nil},
		} {
			if !statecfg.Schema.CommitmentDomain.Accessors.Has(accessor.kind) {
				continue
			}
			a, ok := accessors[span+accessor.ext]
			if !ok || (a.path != "" && accessor.open != nil && accessor.open(a.path) != nil) {
				return false
			}
		}
		return commitment.path == "" || opens(commitment.path)
	}
	hidden := func(commitment *domainBuild) bool {
		for _, domains := range builds {
			merged := domains["commitment.kv"]
			if merged != nil && merged != commitment && merged.toStep <= visibleEnd &&
				merged.fromStep <= commitment.fromStep && commitment.toStep <= merged.toStep && usable(merged) {
				return true
			}
		}
		return false
	}

	var mixed []string
	for stepRange, domains := range builds {
		commitment := domains["commitment.kv"]
		if commitment == nil || !commitment.referenced() || hidden(commitment) {
			continue
		}
		for _, domain := range []string{"accounts", "storage"} {
			st := domains[domain+".kv"]
			if st == nil {
				continue
			}
			if st.retainedLocal != commitment.retainedLocal {
				mixed = append(mixed, stepRange)
				break
			}
		}
	}
	if len(mixed) == 0 {
		return nil
	}
	slices.Sort(mixed)
	return fmt.Errorf("reset would leave commitment and its accounts/storage files from different "+
		"builds for step ranges %s, which breaks the byte offsets commitment holds into them. "+
		"Remove those ranges first with 'erigon snapshots rm-state-snapshots --step=<range>', or "+
		"re-run with --allow-mixed-state to proceed anyway", strings.Join(mixed, ", "))
}

func opens(path string) bool {
	d, err := seg.NewDecompressor(path)
	if err != nil {
		return false
	}
	d.Close()
	return true
}

func openHashMap(path string) error {
	idx, err := recsplit.OpenIndex(path)
	if err != nil {
		return err
	}
	idx.Close()
	return nil
}

func (reset Reset) Run() (err error) {
	if reset.DryRun {
		reset.RemoveFunc = func(name OsFilePath) error {
			println(name)
			return nil
		}
	}
	logger := reset.Logger
	caplinStores, err := reset.caplinStoresWithData()
	if err != nil {
		if reset.RemoveCaplin {
			return fmt.Errorf("checking Caplin stores: %w", err)
		}
		logger.Warn("Could not check Caplin stores", "err", err)
	}
	if !reset.AllowMixedStateBuilds {
		if mixed := reset.checkStateBuilds(); mixed != nil {
			return mixed
		}
	}
	marked, err := snaptype.HasPrivateMarker(reset.Dirs.Snap)
	if err != nil {
		return fmt.Errorf("resetting snapshots: %w", err)
	}
	if err = reset.doCaplin(caplinStores); err != nil {
		return fmt.Errorf("removing Caplin data: %w", err)
	}
	logger.Info("Resetting snapshots directory", "path", reset.pathForLog(datadir.SnapDir))
	err = reset.doSnapshots(marked)
	if err != nil {
		err = fmt.Errorf("resetting snapshots: %w", err)
		return
	}
	logger.Info("Files NOT removed from snapshots directory",
		"torrents", reset.stats.retained.TorrentFiles,
		"data", reset.stats.retained.DataFiles)
	logger.Info("Files removed from snapshots directory",
		"torrents", reset.stats.removed.TorrentFiles,
		"data", reset.stats.removed.DataFiles)
	// Remove chaindata last, so that the config is available if there's an error.
	// Left over from Polygon support; harmless on chains that never had them.
	for _, extraDir := range []slashName{
		"heimdall",
		"polygon-bridge",
	} {
		// Probably shouldn't log these unless they existed, it would confuse the user for
		// unrelated chains.
		ra := reset.makeRemoveAll(reset.dataDirOsPath().Join(extraDir.MustLocalize()))
		ra.warnNoRoot = false
		err = ra.do()
		if err != nil {
			return fmt.Errorf("removing extra dir %q: %w", extraDir, err)
		}
	}
	logger.Info("Removing chaindata dir", "path", reset.pathForLog(dbcfg.ChainDB))
	ra := reset.makeRemoveAll(slashName(dbcfg.ChainDB).MustLocalize())
	err = ra.do()
	if err != nil {
		err = fmt.Errorf("removing chaindata dir: %w", err)
		return
	}
	err = reset.remove(OsFilePath(reset.Dirs.PreverifiedPath()))
	if err == nil {
		logger.Info("Removed snapshots lock file", "path", datadir.PreverifiedFileName)
	} else if !errors.Is(err, fs.ErrNotExist) {
		err = fmt.Errorf("removing snapshot lock file: %w", err)
		return
	}
	return nil
}

func (reset *Reset) caplinStoresWithData() (stores []string, errs error) {
	if _, err := dirHasEntries(filepath.Dir(reset.Dirs.CaplinIndexing)); err != nil {
		return nil, err
	}
	for _, store := range []string{
		reset.Dirs.CaplinIndexing,
		reset.Dirs.CaplinBlobs,
		reset.Dirs.CaplinColumnData,
		reset.Dirs.CaplinLatest,
		reset.Dirs.CaplinHistory,
	} {
		hasData, err := dirHasEntries(store)
		if hasData {
			stores = append(stores, store)
		}
		if reset.RemoveCaplin && !reset.RemoveCaplinBlobs && reset.isSidecarStore(store) {
			if err != nil {
				reset.Logger.Warn("Could not check Caplin stores", "err", err)
			}
			continue
		}
		if reset.RemoveCaplin && hasData && err == nil {
			walk := reset.makeRemoveAll(OsFilePath(store))
			walk.removeFunc = func(OsFilePath, fs.FileInfo) error { return nil }
			err = walk.dir(walk.root)
		}
		errs = errors.Join(errs, err)
	}
	return stores, errs
}

func (reset *Reset) isSidecarStore(store string) bool {
	return store == reset.Dirs.CaplinBlobs || store == reset.Dirs.CaplinColumnData
}

func dirHasEntries(path string) (bool, error) {
	if _, err := os.Lstat(path); errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	info, err := os.Stat(path)
	if err != nil {
		return false, err
	}
	if !info.IsDir() {
		return false, fmt.Errorf("%s is not a directory", path)
	}
	entries, err := os.ReadDir(path)
	return len(entries) > 0, err
}

func (reset *Reset) doCaplin(stores []string) error {
	if !reset.RemoveCaplin {
		if len(stores) > 0 {
			reset.Logger.Warn("Caplin stores left in place and may no longer match the node's files. Use --caplin to reset Caplin. Add --caplin-blobs to remove blob sidecars and data columns.", "stores", strings.Join(stores, ", "))
		}
		return nil
	}
	if len(stores) == 0 {
		reset.Logger.Info("No Caplin database or hot stores found (normal with an external consensus client), --caplin removes nothing")
		return nil
	}
	if slices.ContainsFunc(stores, reset.isSidecarStore) {
		if reset.RemoveCaplinBlobs {
			reset.Logger.Warn("Peers need not serve blob sidecars and data columns older than the network's serving window; after the reset the older ones may come back only from a blob snapshot file or an archive endpoint")
		} else {
			reset.Logger.Info("Keeping caplin/blobs and caplin/column. Caplin needs the block index to serve these files. Add --caplin-blobs to remove both stores.")
			stores = slices.DeleteFunc(stores, reset.isSidecarStore)
		}
	}
	for _, store := range stores {
		reset.Logger.Info("Removing Caplin dir", "path", reset.pathForLog(store))
		ra := reset.makeRemoveAll(OsFilePath(store))
		if store == reset.Dirs.CaplinIndexing && !reset.RemoveCaplinBlobs && !reset.DryRun {
			var err error
			reset.keptCaplinIndex, err = reset.keepCaplinRetention()
			if err != nil {
				return fmt.Errorf("keeping Caplin retention: %w", err)
			}
		}
		if err := ra.do(); err != nil {
			return err
		}
	}
	return nil
}

func caplinIndexFile(path string) (os.FileInfo, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%s is not a regular file", path)
	}
	shared, err := dir.HasMultipleLinks(path, info)
	if err != nil {
		return nil, err
	}
	if shared {
		return nil, fmt.Errorf("%s has multiple hard links", path)
	}
	return info, nil
}

func (reset *Reset) keepCaplinRetention() (_ os.FileInfo, err error) {
	index := reset.Dirs.CaplinIndexing
	data := filepath.Join(index, "mdbx.dat")
	info, err := caplinIndexFile(data)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if _, lockErr := caplinIndexFile(filepath.Join(index, "mdbx.lck")); lockErr != nil && !errors.Is(lockErr, fs.ErrNotExist) {
		return nil, lockErr
	}

	readError := func(err error) error {
		return fmt.Errorf("%w. Try opening a backup of the datadir with the version that wrote the index. Only --caplin-blobs can reset an unreadable index. It deletes chaindata, blob sidecars and data columns", err)
	}
	ctx := context.Background()
	opts := mdbx.New(dbcfg.CaplinDB, reset.Logger).Path(index).Accede(true).Exclusive(true).
		WithTableCfg(func(kv.TableCfg) kv.TableCfg { return kv.TableCfg{kv.DatabaseInfo: {}, kv.HighestFinalized: {}} })
	const mdbxWannaRecovery = mdbxgo.Errno(-30419)
	src, err := opts.Readonly(true).Open(ctx)
	if errors.Is(err, mdbxWannaRecovery) {
		src, err = opts.Open(ctx)
	}
	if err != nil {
		return nil, readError(err)
	}
	defer src.Close()
	var stored, pending *clparams.CaplinRetention
	var ran bool
	err = src.View(ctx, func(tx kv.Tx) error {
		var readErr error
		ran, readErr = beacon_indicies.CaplinHasRun(tx)
		if readErr != nil {
			return readErr
		}
		stored, readErr = beacon_indicies.ReadCaplinRetention(tx)
		if readErr != nil {
			return readErr
		}
		pending, readErr = beacon_indicies.ReadCaplinRetentionPending(tx)
		return readErr
	})
	if err != nil {
		return nil, readError(err)
	}
	if !ran && stored == nil && pending == nil {
		return nil, nil
	}

	tmp, err := os.MkdirTemp(index, "reset-")
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, dir.RemoveAll(tmp)) }()
	dst, err := mdbx.New(dbcfg.CaplinDB, reset.Logger).Path(tmp).Durable().Open(ctx)
	if err != nil {
		return nil, err
	}
	err = dst.Update(ctx, func(tx kv.RwTx) error {
		if ran {
			if writeErr := beacon_indicies.WriteCaplinHasRun(tx); writeErr != nil {
				return writeErr
			}
		}
		if stored != nil {
			if writeErr := beacon_indicies.WriteCaplinRetention(tx, *stored); writeErr != nil {
				return writeErr
			}
		}
		if pending != nil {
			return beacon_indicies.WriteCaplinRetentionPending(tx, *pending)
		}
		return nil
	})
	dst.Close()
	if err != nil {
		return nil, err
	}
	if err := backup.ReplaceDataFile(src, filepath.Join(tmp, "mdbx.dat"), data, info); err != nil {
		return nil, err
	}
	if err := dir.FsyncDir(index); err != nil {
		return nil, err
	}
	return os.Stat(data)
}

func (reset *Reset) dataDirOsPath() OsFilePath {
	return OsFilePath(reset.Dirs.DataDir)
}

func (reset *Reset) remove(name OsFilePath) error {
	return reset.RemoveFunc(reset.dataDirOsPath().JoinClobbering(name))
}

func (reset *Reset) makeRemoveAll(root OsFilePath) removeAll {
	return removeAll{
		logger: reset.Logger,
		removeFunc: func(name OsFilePath, info fs.FileInfo) error {
			if reset.keptCaplinIndex != nil && info.Name() == "mdbx.dat" && os.SameFile(reset.keptCaplinIndex, info) {
				return nil
			}
			return reset.RemoveFunc(name)
		},
		root:       reset.dataDirOsPath().JoinClobbering(root),
		warnNoRoot: true,
	}
}

type removeAllRemoveFunc func(name OsFilePath, info os.FileInfo) error

func (me *removeAll) wrapRemove(wrapper func(inner removeAllRemoveFunc, name OsFilePath, info os.FileInfo) error) {
	inner := me.removeFunc
	me.removeFunc = func(name OsFilePath, info os.FileInfo) error {
		return wrapper(inner, name, info)
	}
}

// Probably want to render full/real name rather than rooted inside fs.
func (reset *Reset) pathForLog(path string) string {
	return path
}

type resetItemInfo struct {
	filePath OsFilePath
	// For logging, decision is already made based on this.
	snapName      string
	hash          g.Option[string]
	isTorrent     bool
	inPreverified bool
}

func (reset *Reset) doSnapshots(marked bool) (err error) {
	removePrivate := reset.RemoveUnknown && marked
	snapDir := reset.dataDirOsPath().Join(datadir.SnapDir)
	marker := snapDir.Join(snaptype.PrivateMarkerName)
	ra := reset.makeRemoveAll(snapDir)
	ra.wrapRemove(func(inner removeAllRemoveFunc, filePath OsFilePath, info fs.FileInfo) error {
		if removePrivate && filePath == marker {
			return nil
		}
		itemName := string(filePath.mustLocalRelSlash(snapDir))
		itemName, _ = strings.CutSuffix(itemName, ".part")
		itemName, isTorrent := strings.CutSuffix(itemName, ".torrent")
		item, ok := reset.PreverifiedSnapshots.Get(itemName)
		ok = ok && !(removePrivate && snaptype.IsPrivateName(itemName))
		doRemove := reset.decideRemove(resetItemInfo{
			filePath:      filePath,
			snapName:      itemName,
			hash:          func() g.Option[string] { return g.OptionFromTuple(item.Hash, ok) }(),
			isTorrent:     isTorrent,
			inPreverified: ok,
		})
		stats := &reset.stats.retained
		if doRemove {
			stats = &reset.stats.removed
			err = inner(filePath, info)
			if err != nil {
				return fmt.Errorf("removing file %v: %w", filePath, err)
			}
		}
		if isTorrent {
			stats.TorrentFiles++
		} else {
			stats.DataFiles++
		}
		return nil
	})
	// Skip to the contents of the snapshots dir, we don't expect this directory to be empty after
	// traversal.
	if err := ra.dir(snapDir); err != nil || !removePrivate {
		return err
	}
	if err := reset.RemoveFunc(marker); err != nil {
		return fmt.Errorf("removing file %v: %w", marker, err)
	}
	reset.stats.removed.DataFiles++
	return nil
}

// Decides whether to remove a file, and logs the reasoning.
func (reset *Reset) decideRemove(file resetItemInfo) bool {
	logger := reset.Logger
	name := file.snapName
	if !file.inPreverified {
		if !reset.RemoveUnknown {
			logger.Debug("skipping unknown file", "name", name)
		}
		return reset.RemoveUnknown
	}
	if file.isTorrent {
		mi, err := reset.loadMetainfoFromFile(file.filePath)
		if err != nil {
			logger.Error("error loading metainfo file", "name", name, "err", err)
			return true
		}
		expectedHash := file.hash.Unwrap()
		if mi.HashInfoBytes().String() == expectedHash {
			logger.Debug("torrent file matches preverified hash", "name", name)
			return false
		} else {
			logger.Debug("removing metainfo file with incorrect infohash",
				"name", name,
				"expected", expectedHash,
				"actual", mi.HashInfoBytes())
			return true
		}
	} else {
		// No checks required. Downloader will clobber it into shape after reset on next run.
		logger.Debug("skipping expected snapshot", "name", name)
		return false
	}
}

func (reset *Reset) loadMetainfoFromFile(path OsFilePath) (mi *metainfo.MetaInfo, err error) {
	f, err := os.Open(string(path))
	if err != nil {
		return
	}
	defer f.Close()
	var buf bufio.Reader
	buf.Reset(f)
	return metainfo.Load(&buf)
}
