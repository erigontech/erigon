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

package main

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"syscall"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/downloader"
	"github.com/erigontech/erigon/db/integrity"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/node/ethconfig"
)

type BlobSnapshotsRepair struct {
	chainCfg
	outputFolder
	Endpoints []string
	FromSlot  uint64
	ToSlot    uint64
}

func (r *BlobSnapshotsRepair) Run(ctx context.Context) error {
	log.Root().SetHandler(log.LvlFilterHandler(log.LvlInfo, log.StderrHandler))
	_, cfg, _, err := clparams.GetConfigsByNetworkName(r.Chain)
	if err != nil {
		return err
	}
	if len(r.Endpoints) == 0 {
		return errors.New("--endpoint is required")
	}
	if err := validateBlobEndpoints(r.Endpoints); err != nil {
		return err
	}
	if r.FromSlot >= r.ToSlot {
		return fmt.Errorf("--from-slot %d must be before --to-slot %d", r.FromSlot, r.ToSlot)
	}
	if r.FromSlot%snaptype.CaplinMergeLimit != 0 {
		return fmt.Errorf("--from-slot %d must be a multiple of %d", r.FromSlot, snaptype.CaplinMergeLimit)
	}
	if r.ToSlot%snaptype.CaplinMergeLimit != 0 {
		return fmt.Errorf("--to-slot %d must be a multiple of %d", r.ToSlot, snaptype.CaplinMergeLimit)
	}

	dirs := datadir.Open(r.Datadir)
	backups := []string{filepath.Join(dirs.DataDir, "blob-repair"), filepath.Join(dirs.Snap, "blob-repair")}
	pending := false
	for _, backup := range backups {
		for _, path := range []string{backup, backup + ".done"} {
			if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
				pending = true
			}
		}
	}
	if !pending {
		if err := r.checkBeforeCreatingLocks(dirs, cfg); err != nil {
			return err
		}
	}
	unlock, err := tryLockDatadir(dirs)
	if err != nil {
		return err
	}
	defer unlock()
	db, err := caplinDB(dirs.CaplinIndexing).Readonly(true).Exclusive(true).Open(ctx)
	if err != nil {
		return fmt.Errorf("stop the node that uses the datadir first: open the beacon index: %w", err)
	}
	defer db.Close()
	for _, backup := range backups {
		if err := dir.RemoveAll(backup + ".done"); err != nil {
			return err
		}
		if err := restoreBlobSegment(dirs, backup); err != nil {
			return err
		}
	}
	backup, err := blobRepairDir(dirs)
	if err != nil {
		return err
	}
	if _, err := r.checkFrozenRange(dirs, cfg); err != nil {
		return err
	}
	sn, frozenBlocks, err := openFrozenBeaconBlocks(cfg, dirs, r.Chain)
	if err != nil {
		return err
	}
	defer sn.Close()
	if r.ToSlot > frozenBlocks {
		return fmt.Errorf("--to-slot %d is past the frozen beacon blocks at %d", r.ToSlot, frozenBlocks)
	}
	// replaceBlobSegment moves aside a segment of any version, so the plan needs no on-disk segments.
	starts, err := blobDumpPlan(cfg, r.FromSlot, r.ToSlot, frozenBlocks, nil, nil, true)
	if err != nil {
		return err
	}
	fill := &BlobArchiveStoreFill{Endpoints: r.Endpoints}
	blocks := freezeblocks.NewBeaconSnapshotReader(sn, nil, cfg)
	count := freezeblocks.BlobCountFromBlocks(ctx, sn, blocks)
	beacons := sn.SegFileNames(0, frozenBlocks)
	for _, start := range starts {
		end := start + snaptype.CaplinMergeLimit
		err := replaceBlobSegment(ctx, dirs, backup, start, end, func(name, backup string) (err error) {
			staging := dirs
			staging.CaplinBlobs = filepath.Join(backup, "blobs")
			staging.Snap, staging.Tmp = staging.CaplinBlobs, staging.CaplinBlobs
			store, closeStore, err := fill.openBlobStore(ctx, staging)
			if err != nil {
				return err
			}
			defer closeStore()
			fill.FromSlot, fill.ToSlot = start, end-1
			if err := fill.fill(ctx, db, blocks, store, nil); err != nil {
				return err
			}
			if err := dumpBlobSegment(ctx, db, store, start, 0, staging, count); err != nil {
				return err
			}
			for _, file := range []string{name, snaptype.BlobSidecars.IdxFileNames(start, end)[0]} {
				if err := os.Rename(filepath.Join(staging.Snap, file), filepath.Join(dirs.Snap, file)); err != nil {
					return err
				}
			}
			defer func() { err = errors.Join(err, sn.OpenList(beacons, false)) }()
			if err := sn.OpenList(append(beacons, name), false); err != nil {
				return err
			}
			return integrity.CheckCaplinBlobSegment(ctx, db, sn, cfg, start, end, log.Root())
		})
		if err != nil {
			return fmt.Errorf("repair blob segment %d-%d: %w", start, end, err)
		}
	}
	return nil
}

func (r *BlobSnapshotsRepair) checkBeforeCreatingLocks(dirs datadir.Dirs, cfg *clparams.BeaconChainConfig) error {
	node, err := dir.FileExist(filepath.Join(dirs.DataDir, "LOCK"))
	if err != nil {
		return err
	}
	caplin, err := dir.FileExist(filepath.Join(dirs.DataDir, "LOCK.caplin"))
	if err != nil || (node && caplin) {
		return err
	}
	if node || caplin {
		lock, holder := dirs.TryFlock, "the node"
		if caplin {
			lock, holder = dirs.TryCaplinFlock, "Caplin"
		}
		unlock, err := lock()
		if errors.Is(err, datadir.ErrDataDirLocked) {
			return fmt.Errorf("stop %s before repair: %w", holder, err)
		}
		if err != nil {
			return err
		}
		defer unlock()
	}
	_, err = r.checkFrozenRange(dirs, cfg)
	return err
}

func (r *BlobSnapshotsRepair) checkFrozenRange(dirs datadir.Dirs, cfg *clparams.BeaconChainConfig) ([]snaptype.FileInfo, error) {
	files, err := snapshotsync.AllTypedSegments(dirs.Snap, []snaptype.Type{snaptype.BlobSidecars})
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(files))
	for i := range files {
		f := &files[i]
		if f.From < r.ToSlot && r.FromSlot < f.To && (f.From%snaptype.CaplinMergeLimit != 0 || f.Len() != snaptype.CaplinMergeLimit) {
			return nil, fmt.Errorf("%s must cover exactly one aligned segment of %d slots", f.Name(), snaptype.CaplinMergeLimit)
		}
		names = append(names, f.Name())
	}
	sn := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: r.Chain}, cfg, dirs, log.Root())
	defer sn.Close()
	if err := sn.OpenList(names, false); err != nil {
		return nil, err
	}
	if frontier := sn.FrozenBlobs(); r.ToSlot > frontier {
		return nil, fmt.Errorf("--to-slot %d is past the frozen blob frontier %d", r.ToSlot, frontier)
	}
	view := sn.View()
	defer view.Close()
	if first := view.BlobSidecars()[0].From(); r.FromSlot < first {
		return nil, fmt.Errorf("--from-slot %d is before the first frozen blob segment at %d", r.FromSlot, first)
	}
	return files, nil
}

func restoreBlobSegment(dirs datadir.Dirs, backup string) error {
	entries, err := os.ReadDir(backup)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var segs []snaptype.FileInfo
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".seg") {
			continue
		}
		seg, _, ok := snaptype.ParseFileName(backup, name)
		if !ok || seg.Type == nil || seg.Type.Enum() != snaptype.CaplinEnums.BlobSidecars {
			return fmt.Errorf("unexpected segment in %s: %s", backup, name)
		}
		segs = append(segs, seg)
	}
	// The work dir exists only once every original is in the backup, so the files of these ranges in snapshots are new.
	work := filepath.Join(backup, "blobs")
	if _, err := os.Stat(work); err == nil {
		installed, err := os.ReadDir(dirs.Snap)
		if err != nil {
			return err
		}
		var masks []string
		for i := range segs {
			segMask := snaptype.BlobSidecars.FileMask(segs[i].From, segs[i].To)
			idx := snaptype.IdxFileMask(segs[i].From, segs[i].To, snaptype.CaplinIndexes.BlobSidecarSlot.Name)
			masks = append(masks, segMask, segMask+".torrent", idx, idx+".torrent")
		}
		for _, entry := range installed {
			if slices.ContainsFunc(masks, func(mask string) bool {
				match, _ := filepath.Match(mask, entry.Name())
				return match
			}) {
				if err := dir.RemoveFile(filepath.Join(dirs.Snap, entry.Name())); err != nil {
					return err
				}
			}
		}
		if err := dir.FsyncDir(dirs.Snap); err != nil {
			return err
		}
		if err := errors.Join(dir.RemoveAll(work), dir.FsyncDir(backup)); err != nil {
			return err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	for i := range segs {
		if err := os.Rename(segs[i].Path, filepath.Join(dirs.Snap, filepath.Base(segs[i].Path))); err != nil {
			return err
		}
	}
	for _, entry := range entries {
		name := entry.Name()
		if name == "blobs" || strings.HasSuffix(name, ".seg") {
			continue
		}
		if err := renameOverReadOnly(filepath.Join(backup, name), filepath.Join(dirs.Snap, name)); err != nil {
			return err
		}
	}
	if err := dir.FsyncDir(dirs.Snap); err != nil {
		return err
	}
	return dir.RemoveAll(backup)
}

func blobRepairDir(dirs datadir.Dirs) (string, error) {
	probe, err := dir.CreateTemp(filepath.Join(dirs.Snap, "blob-repair-probe"))
	if err != nil {
		return "", err
	}
	if err := probe.Close(); err != nil {
		return "", errors.Join(err, dir.RemoveFile(probe.Name()))
	}
	moved := filepath.Join(dirs.DataDir, filepath.Base(probe.Name()))
	if err := os.Rename(probe.Name(), moved); err != nil {
		if !isCrossDevice(err) {
			return "", errors.Join(err, dir.RemoveFile(probe.Name()))
		}
		return filepath.Join(dirs.Snap, "blob-repair"), dir.RemoveFile(probe.Name())
	}
	return filepath.Join(dirs.DataDir, "blob-repair"), dir.RemoveFile(moved)
}

const errorNotSameDevice = syscall.Errno(17)

func isCrossDevice(err error) bool {
	if runtime.GOOS == "windows" {
		return errors.Is(err, errorNotSameDevice)
	}
	return errors.Is(err, syscall.EXDEV)
}

// Windows cannot rename over a read-only file, and the downloader writes preverified.toml read-only.
func renameOverReadOnly(from, to string) error {
	info, err := os.Stat(to)
	if err != nil || info.Mode().Perm()&0o200 != 0 {
		return os.Rename(from, to)
	}
	if err := os.Chmod(to, info.Mode()|0o200); err != nil {
		return err
	}
	if err := os.Rename(from, to); err != nil {
		return errors.Join(err, os.Chmod(to, info.Mode()))
	}
	return nil
}

func writeFileSynced(pattern, target string, data []byte, mode os.FileMode) error {
	tmp, err := dir.CreateTemp(pattern)
	if err != nil {
		return err
	}
	_, err = tmp.Write(data)
	if err := errors.Join(err, tmp.Chmod(mode), tmp.Sync(), tmp.Close()); err != nil {
		return errors.Join(err, dir.RemoveFile(tmp.Name()))
	}
	return renameOverReadOnly(tmp.Name(), target)
}

func replaceBlobSegment(ctx context.Context, dirs datadir.Dirs, backup string, from, to uint64, rebuild func(name, backup string) error) (err error) {
	if err := os.Mkdir(backup, 0o700); err != nil {
		return err
	}
	if err := dir.FsyncDir(filepath.Dir(backup)); err != nil {
		return err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, restoreBlobSegment(dirs, backup))
		}
	}()
	seg := snaptype.BlobSidecars.FileInfo("", from, to).Name()
	segMask := snaptype.BlobSidecars.FileMask(from, to)
	idx := snaptype.IdxFileMask(from, to, snaptype.CaplinIndexes.BlobSidecarSlot.Name)
	entries, err := os.ReadDir(dirs.Snap)
	if err != nil {
		return err
	}
	var segs []string
	for _, entry := range entries {
		name := entry.Name()
		isSeg, _ := filepath.Match(segMask, name)
		index, _ := filepath.Match(idx, strings.TrimSuffix(name, ".torrent"))
		segTorrent, _ := filepath.Match(segMask+".torrent", name)
		if !isSeg && !index && !segTorrent {
			continue
		}
		if entry.IsDir() {
			return fmt.Errorf("expected a snapshot file, got directory %s", name)
		}
		if isSeg {
			segs = append(segs, name)
			continue
		}
		if err := os.Rename(filepath.Join(dirs.Snap, name), filepath.Join(backup, name)); err != nil {
			return err
		}
	}
	if len(segs) == 0 {
		return fmt.Errorf("no blob segment for slots %d-%d in %s", from, to, dirs.Snap)
	}
	for _, name := range segs {
		if err := os.Rename(filepath.Join(dirs.Snap, name), filepath.Join(backup, name)); err != nil {
			return err
		}
	}
	if err := errors.Join(dir.FsyncDir(backup), dir.FsyncDir(dirs.Snap), dir.FsyncDir(filepath.Dir(backup))); err != nil {
		return err
	}
	if err := os.Mkdir(filepath.Join(backup, "blobs"), 0o700); err != nil {
		return err
	}
	if err := dir.FsyncDir(backup); err != nil {
		return err
	}
	if err := rebuild(seg, backup); err != nil {
		return err
	}
	if err := updateBlobTorrents(ctx, dirs, backup, map[string]string{seg: segMask, snaptype.BlobSidecars.IdxFileNames(from, to)[0]: idx}); err != nil {
		return err
	}
	if err := dir.FsyncDir(dirs.Snap); err != nil {
		return err
	}
	if err := os.Rename(backup, backup+".done"); err != nil {
		return err
	}
	if err := dir.FsyncDir(filepath.Dir(backup)); err != nil {
		return err
	}
	if err := dir.RemoveAll(backup + ".done"); err != nil {
		return fmt.Errorf("checked segment installed, failed to remove backups: %w", err)
	}
	return nil
}

// updateBlobTorrents builds the torrents of the new files and moves each pin that matches a file's mask, at any
// version, to the file's name.
func updateBlobTorrents(ctx context.Context, dirs datadir.Dirs, backup string, masks map[string]string) error {
	path := dirs.PreverifiedPath()
	pins, err := readPreverified(path)
	if err != nil {
		return err
	}
	work := filepath.Join(backup, "blobs")
	if err := os.MkdirAll(work, 0o700); err != nil {
		return err
	}
	torrents := downloader.NewAtomicTorrentFS(work)
	changed := false
	for name, mask := range masks {
		if _, err := downloader.BuildTorrentIfNeed(ctx, name, dirs.Snap, torrents); err != nil {
			return err
		}
		pinned := false
		for old := range pins {
			if match, _ := filepath.Match(mask, old); match {
				delete(pins, old)
				pinned = true
			}
		}
		if pinned {
			spec, err := torrents.LoadByName(name)
			if err != nil {
				return err
			}
			pins[name] = spec.InfoHash.HexString()
			changed = true
		}
		if err := os.Rename(filepath.Join(work, name+".torrent"), filepath.Join(dirs.Snap, name+".torrent")); err != nil {
			return err
		}
	}
	if !changed {
		return nil
	}
	data := downloader.BuildTomlFromMap(pins)
	parsed, err := downloader.ParseChainToml(data)
	if err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	if !maps.Equal(pins, parsed) {
		return fmt.Errorf("%s: rewritten pins do not match", path)
	}
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	original, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	pattern := filepath.Join(work, datadir.PreverifiedFileName)
	if err := writeFileSynced(pattern, filepath.Join(backup, datadir.PreverifiedFileName), original, info.Mode()); err != nil {
		return err
	}
	if err := dir.FsyncDir(backup); err != nil {
		return err
	}
	return writeFileSynced(pattern, path, data, info.Mode())
}
