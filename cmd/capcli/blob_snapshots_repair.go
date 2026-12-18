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
	"os"
	"path/filepath"
	"strings"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/downloader"
	"github.com/erigontech/erigon/db/integrity"
	"github.com/erigontech/erigon/db/kv"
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
	if _, err := os.Stat(filepath.Join(dirs.DataDir, "LOCK")); errors.Is(err, os.ErrNotExist) {
		if err := r.checkFrozenRange(dirs, cfg); err != nil {
			return err
		}
	}
	unlock, err := dirs.TryFlock()
	if err != nil {
		return fmt.Errorf("stop the node that uses the datadir first: %w", err)
	}
	defer unlock()
	if err := r.checkFrozenRange(dirs, cfg); err != nil {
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
	onDisk, err := snapshotsync.AllTypedSegments(dirs.Snap, []snaptype.Type{snaptype.BlobSidecars})
	if err != nil {
		return err
	}
	starts, err := blobDumpPlan(cfg, r.FromSlot, r.ToSlot, frozenBlocks, onDisk, nil, true)
	if err != nil {
		return err
	}
	salt, err := snaptype.GetIndexSalt(dirs.Snap, log.Root())
	if err != nil {
		return err
	}
	db, err := openCaplinDB(ctx, dirs.CaplinIndexing, true)
	if err != nil {
		return fmt.Errorf("open the beacon index: %w", err)
	}
	defer db.Close()
	fill := &BlobArchiveStoreFill{Endpoints: r.Endpoints}
	hot, closeHot, err := fill.openBlobStore(ctx, dirs)
	if err != nil {
		return err
	}
	defer closeHot()
	blocks := freezeblocks.NewBeaconSnapshotReader(sn, nil, cfg)
	count := freezeblocks.BlobCountFromBlocks(ctx, sn, blocks)
	beacons := sn.SegFileNames(0, frozenBlocks)
	for _, start := range starts {
		end := start + snaptype.CaplinMergeLimit
		err := replaceBlobSegment(ctx, dirs, start, end, func(name, backup string) (err error) {
			staging := dirs
			staging.CaplinBlobs = filepath.Join(backup, "blobs")
			defer func() { err = errors.Join(err, dir.RemoveAll(staging.CaplinBlobs)) }()
			store, closeStore, err := fill.openBlobStore(ctx, staging)
			if err != nil {
				return err
			}
			defer closeStore()
			fill.FromSlot, fill.ToSlot = start, end-1
			if err := fill.fill(ctx, db, blocks, store, 0); err != nil {
				return err
			}
			if err := dumpBlobSegment(ctx, db, store, start, salt, dirs, count); err != nil {
				return err
			}
			defer func() { err = errors.Join(err, sn.OpenList(beacons, false)) }()
			if err := sn.OpenList(append(beacons, name), false); err != nil {
				return err
			}
			if err := integrity.CheckCaplinBlobSegment(ctx, db, sn, cfg, start, end, log.Root()); err != nil {
				return err
			}
			return removeRepairedSidecars(ctx, db, hot, start, end)
		})
		if err != nil {
			return fmt.Errorf("repair blob segment %d-%d: %w", start, end, err)
		}
	}
	return nil
}

func (r *BlobSnapshotsRepair) checkFrozenRange(dirs datadir.Dirs, cfg *clparams.BeaconChainConfig) error {
	sn := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: r.Chain}, cfg, dirs, log.Root())
	defer sn.Close()
	if err := sn.OpenSegments([]snaptype.Type{snaptype.BlobSidecars}, false); err != nil {
		return err
	}
	if frontier := sn.FrozenBlobs(); r.ToSlot > frontier {
		return fmt.Errorf("--to-slot %d is past the frozen blob frontier %d", r.ToSlot, frontier)
	}
	view := sn.View()
	defer view.Close()
	if first := view.BlobSidecars()[0].From(); r.FromSlot < first {
		return fmt.Errorf("--from-slot %d is before the first frozen blob segment at %d", r.FromSlot, first)
	}
	return nil
}

func removeRepairedSidecars(ctx context.Context, db kv.RoDB, store blob_storage.BlobStorage, from, to uint64) error {
	return db.View(ctx, func(tx kv.Tx) error {
		var removeErr error
		err := beacon_indicies.RangeBlockRoots(tx, from, to-1, func(slot uint64, root common.Hash) bool {
			removeErr = store.RemoveBlobSidecars(ctx, slot, root)
			return removeErr == nil
		})
		return errors.Join(err, removeErr)
	})
}

func replaceBlobSegment(ctx context.Context, dirs datadir.Dirs, from, to uint64, rebuild func(name, backup string) error) (err error) {
	backup := filepath.Join(dirs.DataDir, "blob-repair")
	if err := os.Mkdir(backup, 0o700); err != nil {
		return err
	}
	var moved []string
	committed := false
	defer func() {
		if !committed {
			for _, name := range moved {
				err = errors.Join(err, os.Rename(filepath.Join(backup, name), filepath.Join(dirs.Snap, name)))
			}
			err = errors.Join(err, dir.RemoveFile(backup))
		}
	}()
	seg := snaptype.BlobSidecars.FileInfo("", from, to).Name()
	idx := snaptype.IdxFileMask(from, to, snaptype.CaplinIndexes.BlobSidecarSlot.Name)
	torrent := snaptype.BlobSidecars.FileMask(from, to) + ".torrent"
	entries, err := os.ReadDir(dirs.Snap)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		name := entry.Name()
		index, _ := filepath.Match(idx, strings.TrimSuffix(name, ".torrent"))
		segTorrent, _ := filepath.Match(torrent, name)
		if name != seg && name != seg+".tmp" && !index && !segTorrent {
			continue
		}
		if entry.IsDir() {
			return fmt.Errorf("expected a snapshot file, got directory %s", name)
		}
		if err := os.Rename(filepath.Join(dirs.Snap, name), filepath.Join(backup, name)); err != nil {
			return err
		}
		moved = append(moved, name)
	}
	index := snaptype.BlobSidecars.IdxFileNames(from, to)[0]
	if err = rebuild(seg, backup); err == nil {
		err = updateBlobTorrents(ctx, dirs, seg, index)
	}
	if err != nil {
		for _, name := range []string{seg, index, seg + ".tmp", seg + ".torrent", index + ".torrent"} {
			if removeErr := dir.RemoveFile(filepath.Join(dirs.Snap, name)); !errors.Is(removeErr, os.ErrNotExist) {
				err = errors.Join(err, removeErr)
			}
		}
		return err
	}
	committed = true
	if err := dir.RemoveAll(backup); err != nil {
		return fmt.Errorf("checked segment installed, failed to remove backups: %w", err)
	}
	return nil
}

func updateBlobTorrents(ctx context.Context, dirs datadir.Dirs, names ...string) error {
	torrents := downloader.NewAtomicTorrentFS(dirs.Snap)
	for _, name := range names {
		created, err := downloader.BuildTorrentIfNeed(ctx, name, dirs.Snap, torrents)
		if err != nil {
			return err
		}
		if !created {
			return fmt.Errorf("unexpected existing torrent for %s", name)
		}
	}
	path := dirs.PreverifiedPath()
	pins, err := readPreverified(path)
	if err != nil || pins == nil {
		return err
	}
	changed := false
	for _, name := range names {
		if _, pinned := pins[name]; !pinned {
			continue
		}
		spec, err := torrents.LoadByName(name)
		if err != nil {
			return err
		}
		pins[name] = spec.InfoHash.HexString()
		changed = true
	}
	if !changed {
		return nil
	}
	tmp, err := dir.CreateTemp(path)
	if err != nil {
		return err
	}
	_, err = tmp.Write(downloader.BuildTomlFromMap(pins))
	if err = errors.Join(err, tmp.Chmod(0o444), tmp.Sync(), tmp.Close()); err == nil {
		err = os.Rename(tmp.Name(), path)
	}
	if err != nil {
		return errors.Join(err, dir.RemoveFile(tmp.Name()))
	}
	return nil
}
