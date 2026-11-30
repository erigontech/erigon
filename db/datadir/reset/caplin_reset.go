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

package reset

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"

	g "github.com/anacrolix/generics"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/preverified"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snaptype"
)

type CaplinResetFile struct {
	Name    string
	Path    string
	Family  string
	From    uint64
	To      uint64
	Torrent bool
}

type CaplinResetDBRows struct {
	Table string
	From  uint64
	To    uint64
	Rows  int
}

type CaplinResetPlan struct {
	Files              []CaplinResetFile
	OnlyCopies         []CaplinResetFile
	DBRows             []CaplinResetDBRows
	BlockRanges        []snapshotsync.CaplinRange
	Progress           uint64
	ProgressAfter      uint64
	StoredRetention    clparams.CaplinRetention
	StoredRetentionSet bool

	tables             map[string]struct{}
	scanTo             uint64
	resetPending       bool
	storedRetentionErr error
}

var caplinResetScanThroughKey = []byte("CaplinResetScanThrough")

func CaplinResetManifest(ctx context.Context, dirs datadir.Dirs, chainName string) (preverified.SortedItems, error) {
	if os.Getenv(snapcfg.RemotePreverifiedEnvKey) == "" {
		hasFiles := false
		err := filepath.WalkDir(dirs.Snap, func(_ string, entry os.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if !entry.IsDir() {
				hasFiles = true
				return filepath.SkipAll
			}
			return nil
		})
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		if !hasFiles {
			return nil, nil
		}
	}
	if err := snapcfg.LoadPreverified(ctx, "remote", &dirs, chainName, ""); err != nil {
		return nil, err
	}
	cfg, _ := snapcfg.KnownCfg(chainName)
	return cfg.Preverified.Items, nil
}

func OpenCaplinDB(ctx context.Context, path string, logger log.Logger, readonly bool) (kv.RwDB, error) {
	if _, err := os.Stat(filepath.Join(path, "mdbx.dat")); errors.Is(err, os.ErrNotExist) {
		return nil, nil
	} else if err != nil {
		return nil, err
	}
	probe, err := mdbx.New(dbcfg.CaplinDB, logger).Path(path).Accede(true).Readonly(true).
		WithTableCfg(func(kv.TableCfg) kv.TableCfg { return kv.TableCfg{} }).Open(ctx)
	if err != nil {
		return nil, err
	}
	var tables kv.TableCfg
	err = probe.View(ctx, func(tx kv.Tx) error {
		var names []string
		names, err = tx.ListTables()
		if err != nil {
			return err
		}
		tables = make(kv.TableCfg, len(names))
		for _, name := range names {
			if cfg, ok := kv.ChaindataTablesCfg[name]; ok {
				tables[name] = cfg
			}
		}
		return nil
	})
	probe.Close()
	if err != nil {
		return nil, err
	}
	return mdbx.New(dbcfg.CaplinDB, logger).Path(path).Accede(true).Readonly(readonly).
		WithTableCfg(func(kv.TableCfg) kv.TableCfg { return tables }).Open(ctx)
}

func BuildCaplinResetPlan(ctx context.Context, dirs datadir.Dirs, items preverified.SortedItems, db kv.RoDB, removeUnknown bool, logger log.Logger) (CaplinResetPlan, error) {
	plan := CaplinResetPlan{}
	coverage := caplinResetCoverage(items)
	reset := Reset{Logger: logger, PreverifiedSnapshots: items, RemoveUnknown: removeUnknown, Dirs: &dirs}
	for _, prefix := range []string{"", "caplin"} {
		dir := filepath.Join(dirs.Snap, prefix)
		entries, err := os.ReadDir(dir)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return CaplinResetPlan{}, err
		}
		for _, entry := range entries {
			if entry.IsDir() {
				continue
			}
			baseName := entry.Name()
			isPartial := strings.HasSuffix(baseName, ".part")
			snapName, isTorrent := strings.CutSuffix(strings.TrimSuffix(baseName, ".part"), ".torrent")
			itemName := filepath.ToSlash(filepath.Join(prefix, snapName))
			info, _, ok := snaptype.ParseFileName("", itemName)
			if !ok {
				continue
			}
			classified, ok := snapshotsync.CaplinFileInfo(itemName, info)
			if !ok {
				continue
			}
			if info.Type == nil {
				continue
			}
			item, found := items.Get(itemName)
			doRemove := reset.decideRemove(resetItemInfo{
				filePath:      OsFilePath(filepath.Join(dir, baseName)),
				snapName:      itemName,
				hash:          g.OptionFromTuple(item.Hash, found),
				isTorrent:     isTorrent,
				inPreverified: found,
			})
			if !doRemove {
				continue
			}
			family := caplinResetFamily(info, classified)
			file := CaplinResetFile{
				Name:    itemName,
				Path:    filepath.Join(dir, baseName),
				Family:  family,
				From:    classified.From,
				To:      classified.To,
				Torrent: isTorrent,
			}
			plan.Files = append(plan.Files, file)
			isCompleteSegment := !isPartial && !isTorrent && info.Ext == ".seg"
			if isCompleteSegment && !caplinResetHasCoverage(coverage, family, classified.From, classified.To) {
				plan.OnlyCopies = append(plan.OnlyCopies, file)
			}
			if isCompleteSegment && classified.Family == snapshotsync.CaplinBlocks && info.Type.Versions().Supports(info.Version) {
				plan.BlockRanges = append(plan.BlockRanges, snapshotsync.CaplinRange{From: classified.From, To: classified.To})
			}
		}
	}
	plan.BlockRanges = caplinResetRanges(plan.BlockRanges)
	plan.OnlyCopies = caplinResetOnlyCopies(plan.OnlyCopies)
	if err := plan.readDB(ctx, db); err != nil {
		return CaplinResetPlan{}, err
	}
	if plan.storedRetentionErr != nil {
		logger.Warn("Stored Caplin regime is unreadable", "err", plan.storedRetentionErr)
	}
	return plan, nil
}

func caplinResetCoverage(items preverified.SortedItems) map[string][]snapshotsync.CaplinRange {
	coverage := make(map[string][]snapshotsync.CaplinRange)
	for _, item := range items {
		info, _, ok := snaptype.ParseFileName("", item.Name)
		if !ok || info.Ext != ".seg" {
			continue
		}
		classified, ok := snapshotsync.CaplinFileInfo(item.Name, info)
		if !ok {
			continue
		}
		if info.Type == nil || !info.Type.Versions().Supports(info.Version) {
			continue
		}
		key := caplinResetFamily(info, classified)
		coverage[key] = append(coverage[key], snapshotsync.CaplinRange{From: classified.From, To: classified.To})
	}
	for key, ranges := range coverage {
		coverage[key] = snapshotsync.ScanCaplinRanges(ranges).Covered
	}
	return coverage
}

func caplinResetFamily(info snaptype.FileInfo, file snapshotsync.CaplinFile) string {
	switch file.Family {
	case snapshotsync.CaplinBlocks:
		return "blocks"
	case snapshotsync.CaplinSidecars:
		return "sidecars"
	default:
		return "state/" + info.TypeString
	}
}

func isCaplinResetName(name string) bool {
	info, _, ok := snaptype.ParseFileName("", name)
	if !ok {
		return false
	}
	_, ok = snapshotsync.CaplinFileInfo(name, info)
	return ok
}

func caplinResetHasCoverage(coverage map[string][]snapshotsync.CaplinRange, key string, from, to uint64) bool {
	for _, replacement := range coverage[key] {
		if replacement.From > from {
			break
		}
		if replacement.From <= from && replacement.To >= to {
			return true
		}
	}
	return false
}

func caplinResetRanges(ranges []snapshotsync.CaplinRange) []snapshotsync.CaplinRange {
	ranges = slices.DeleteFunc(ranges, func(item snapshotsync.CaplinRange) bool { return item.From >= item.To })
	slices.SortFunc(ranges, func(a, b snapshotsync.CaplinRange) int {
		return cmp.Or(cmp.Compare(a.From, b.From), cmp.Compare(a.To, b.To))
	})
	return slices.Compact(ranges)
}

func caplinResetOnlyCopies(files []CaplinResetFile) []CaplinResetFile {
	slices.SortStableFunc(files, func(a, b CaplinResetFile) int {
		return cmp.Or(strings.Compare(a.Family, b.Family), cmp.Compare(a.From, b.From), cmp.Compare(a.To, b.To))
	})
	return slices.CompactFunc(files, func(a, b CaplinResetFile) bool {
		return a.Family == b.Family && a.From == b.From && a.To == b.To
	})
}

func (plan *CaplinResetPlan) readDB(ctx context.Context, db kv.RoDB) error {
	if db == nil {
		return nil
	}
	return db.View(ctx, func(tx kv.Tx) error {
		names, err := tx.ListTables()
		if err != nil {
			return err
		}
		plan.tables = make(map[string]struct{}, len(names))
		for _, name := range names {
			plan.tables[name] = struct{}{}
		}
		if _, ok := plan.tables[kv.DatabaseInfo]; ok {
			plan.StoredRetention, plan.StoredRetentionSet, plan.storedRetentionErr = beacon_indicies.ReadCaplinRetention(tx)
		}
		if _, ok := plan.tables[kv.LastBeaconSnapshot]; ok {
			plan.Progress, err = beacon_indicies.ReadLastBeaconSnapshot(tx)
			if err != nil {
				return err
			}
		}
		plan.ProgressAfter = plan.Progress
		if len(plan.BlockRanges) == 0 {
			return nil
		}
		if _, ok := plan.tables[kv.CanonicalBlockRoots]; !ok {
			return nil
		}
		if _, ok := plan.tables[kv.LastBeaconSnapshot]; ok {
			hasProgress, err := tx.Has(kv.LastBeaconSnapshot, []byte(kv.LastBeaconSnapshotKey))
			if err != nil {
				return err
			}
			if hasProgress {
				plan.scanTo = plan.Progress + 1
				for _, resetRange := range plan.BlockRanges {
					plan.scanTo = max(plan.scanTo, resetRange.To)
				}
			}
			scanThrough, scanErr := tx.GetOne(kv.LastBeaconSnapshot, caplinResetScanThroughKey)
			if scanErr != nil {
				return scanErr
			}
			if len(scanThrough) != 0 {
				if len(scanThrough) != 4 {
					return fmt.Errorf("invalid Caplin reset scan bound length: %d", len(scanThrough))
				}
				plan.scanTo = max(plan.scanTo, base_encoding.Decode64FromBytes4(scanThrough)+1)
				plan.resetPending = true
			}
		}
		plan.ProgressAfter = min(plan.Progress, plan.BlockRanges[0].From)
		return plan.countDBRows(tx)
	})
}

func (plan CaplinResetPlan) scanRoots(tx kv.Tx, cursor kv.Cursor, from, to uint64, visit func(common.Hash) error) error {
	_, hasBodies := plan.tables[kv.BeaconBlocks]
	for key, value, err := cursor.Seek(base_encoding.Encode64ToBytes4(from)); ; key, value, err = cursor.Next() {
		if err != nil {
			return err
		}
		if key == nil {
			break
		}
		if len(key) != 4 {
			continue
		}
		slot := base_encoding.Decode64FromBytes4(key)
		if slot >= to {
			break
		}
		root := common.BytesToHash(value)
		if hasBodies {
			hot, err := tx.Has(kv.BeaconBlocks, dbutils.BlockBodyKey(slot, root))
			if err != nil {
				return err
			}
			if hot {
				continue
			}
		}
		if err := visit(root); err != nil {
			return err
		}
	}
	return nil
}

func (plan CaplinResetPlan) visitDerivedRows(tx kv.Tx, root common.Hash, visit func(string, []byte) error) error {
	_, hasState := plan.tables[kv.BlockRootToStateRoot]
	_, hasReverse := plan.tables[kv.StateRootToBlockRoot]
	if hasState && hasReverse {
		value, err := tx.GetOne(kv.BlockRootToStateRoot, root[:])
		if err != nil {
			return err
		}
		if len(value) == len(common.Hash{}) {
			stateRoot := common.BytesToHash(value)
			blockRoot, err := tx.GetOne(kv.StateRootToBlockRoot, stateRoot[:])
			if err != nil {
				return err
			}
			if bytes.Equal(blockRoot, root[:]) {
				if err := visit(kv.StateRootToBlockRoot, stateRoot[:]); err != nil {
					return err
				}
			}
		}
	}
	for _, table := range [...]string{kv.BlockRootToSlot, kv.BlockRootToStateRoot, kv.BlockRootToParentRoot} {
		if _, ok := plan.tables[table]; ok {
			if err := visit(table, root[:]); err != nil {
				return err
			}
		}
	}
	return nil
}

func (plan *CaplinResetPlan) countDBRows(tx kv.Tx) error {
	if plan.scanTo == 0 {
		return nil
	}
	cursor, err := tx.Cursor(kv.CanonicalBlockRoots)
	if err != nil {
		return err
	}
	defer cursor.Close()
	var scannedTo uint64
	for _, resetRange := range plan.BlockRanges {
		from, to := max(scannedTo, resetRange.From), min(resetRange.To, plan.scanTo)
		if from >= to {
			continue
		}
		scannedTo = to
		counts := make(map[string]int)
		err := plan.scanRoots(tx, cursor, from, to, func(root common.Hash) error {
			counts[kv.CanonicalBlockRoots]++
			return plan.visitDerivedRows(tx, root, func(table string, key []byte) error {
				value, err := tx.GetOne(table, key)
				if err == nil && len(value) != 0 {
					counts[table]++
				}
				return err
			})
		})
		if err != nil {
			return err
		}
		for table, count := range counts {
			plan.DBRows = append(plan.DBRows, CaplinResetDBRows{Table: table, From: resetRange.From, To: resetRange.To, Rows: count})
		}
	}
	slices.SortFunc(plan.DBRows, func(a, b CaplinResetDBRows) int {
		return cmp.Or(strings.Compare(a.Table, b.Table), cmp.Compare(a.From, b.From), cmp.Compare(a.To, b.To))
	})
	return nil
}

func (plan CaplinResetPlan) deleteDBRows(ctx context.Context, db kv.RwDB) error {
	if plan.Progress != plan.ProgressAfter {
		if err := db.Update(ctx, func(tx kv.RwTx) error {
			if err := tx.Put(kv.LastBeaconSnapshot, caplinResetScanThroughKey, base_encoding.Encode64ToBytes4(plan.scanTo-1)); err != nil {
				return err
			}
			return beacon_indicies.WriteLastBeaconSnapshot(tx, plan.ProgressAfter)
		}); err != nil {
			return err
		}
		plan.resetPending = true
	}
	var scannedTo uint64
	for _, resetRange := range plan.BlockRanges {
		from, to := max(scannedTo, resetRange.From), min(resetRange.To, plan.scanTo)
		for from < to {
			batchTo := min(to, from+snaptype.CaplinMergeLimit)
			if err := db.Update(ctx, func(tx kv.RwTx) error {
				cursor, err := tx.RwCursor(kv.CanonicalBlockRoots)
				if err != nil {
					return err
				}
				defer cursor.Close()
				return plan.scanRoots(tx, cursor, from, batchTo, func(root common.Hash) error {
					if err := plan.visitDerivedRows(tx, root, tx.Delete); err != nil {
						return err
					}
					return cursor.DeleteCurrent()
				})
			}); err != nil {
				return err
			}
			from = batchTo
		}
		scannedTo = max(scannedTo, to)
	}
	if plan.resetPending {
		return db.Update(ctx, func(tx kv.RwTx) error {
			return tx.Delete(kv.LastBeaconSnapshot, caplinResetScanThroughKey)
		})
	}
	return nil
}

func (plan CaplinResetPlan) Validate(force bool) error {
	if len(plan.OnlyCopies) != 0 && !force {
		return fmt.Errorf("caplin reset refuses to delete only copy: %s", formatCaplinResetOnlyCopy(plan.OnlyCopies[0]))
	}
	return nil
}

func (plan CaplinResetPlan) Apply(ctx context.Context, db kv.RwDB, remove func(string) error, force bool) error {
	if err := plan.Validate(force); err != nil {
		return err
	}
	if db != nil {
		if err := plan.deleteDBRows(ctx, db); err != nil {
			return err
		}
	}
	for _, file := range plan.Files {
		if err := remove(file.Path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("remove Caplin file %q: %w", file.ReportName(), err)
		}
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	return nil
}

func (file CaplinResetFile) ReportName() string {
	name := file.Name
	baseName := filepath.Base(file.Path)
	if strings.HasSuffix(baseName, ".part") {
		return name + ".part"
	}
	if file.Torrent {
		return name + ".torrent"
	}
	return name
}

func (plan CaplinResetPlan) Format(w io.Writer) {
	fmt.Fprintln(w, "caplin reset plan")
	for _, file := range plan.Files {
		fmt.Fprintf(w, "delete %s %s %s\n", file.Family, file.ReportName(), formatCaplinResetRange(file.From, file.To))
	}
	for _, file := range plan.OnlyCopies {
		fmt.Fprintf(w, "only copy %s %s %s\n", file.Family, file.Name, formatCaplinResetRange(file.From, file.To))
	}
	for _, rows := range plan.DBRows {
		fmt.Fprintf(w, "db rows %s %s %d\n", rows.Table, formatCaplinResetRange(rows.From, rows.To), rows.Rows)
	}
	fmt.Fprintf(w, "progress %d -> %d\n", plan.Progress, plan.ProgressAfter)
	switch {
	case plan.storedRetentionErr != nil:
		fmt.Fprintln(w, "stored regime unreadable (kept)")
	case plan.StoredRetentionSet:
		fmt.Fprintf(w, "stored regime %s (kept)\n", plan.StoredRetention.Mode.String())
	default:
		fmt.Fprintln(w, "stored regime none (kept)")
	}
}

func formatCaplinResetRange(from, to uint64) string {
	return fmt.Sprintf("%d..%d", from, to)
}

func formatCaplinResetOnlyCopy(file CaplinResetFile) string {
	return file.Family + " " + file.Name + " " + formatCaplinResetRange(file.From, file.To)
}
