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

package antiquary

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snaptype"
)

type CaplinDuRequest struct {
	Chain        string
	Dirs         datadir.Dirs
	BeaconConfig *clparams.BeaconChainConfig
	IndexDB      kv.RoDB
	Manifest     snapcfg.PreverifiedItems
	Verbose      bool
}

type CaplinDuResult struct {
	Chain                string                          `json:"chain"`
	Regime               string                          `json:"regime"`
	RegimeStored         bool                            `json:"regime_stored"`
	Floors               *clparams.CaplinRetentionFloors `json:"floors,omitempty"`
	HeadSlot             uint64                          `json:"head_slot"`
	HeadSlotFromSegment  bool                            `json:"head_slot_from_segment,omitempty"`
	Rows                 []CaplinDuRow                   `json:"rows"`
	MDBX                 CaplinDuMDBX                    `json:"mdbx"`
	TotalBytes           uint64                          `json:"total_bytes"`
	Estimates            []CaplinDuEstimate              `json:"estimates"`
	EstimatesUnavailable bool                            `json:"estimates_unavailable,omitempty"`
	hasLocalStoreData    bool
}

func (result CaplinDuResult) HasData() bool {
	return result.RegimeStored || result.hasLocalStoreData ||
		slices.ContainsFunc(result.Rows, func(row CaplinDuRow) bool { return row.HasData }) ||
		slices.ContainsFunc(result.MDBX.Tables, func(table CaplinDuTable) bool { return table.Bytes > 0 })
}

type CaplinDuRow struct {
	Family         string `json:"family"`
	Tier           string `json:"tier"`
	FromSlot       uint64 `json:"from_slot"`
	ToSlot         uint64 `json:"to_slot"`
	Files          int    `json:"files"`
	Bytes          uint64 `json:"bytes"`
	InMDBX         bool   `json:"in_mdbx,omitempty"`
	BucketGranular bool   `json:"bucket_granular,omitempty"`
	HasData        bool   `json:"-"`
}

type CaplinDuMDBX struct {
	Bytes  uint64          `json:"bytes"`
	Tables []CaplinDuTable `json:"tables"`
}

type CaplinDuTable struct {
	Name  string `json:"name"`
	Bytes uint64 `json:"bytes"`
}

type CaplinDuEstimate struct {
	Regime   string `json:"regime"`
	Bytes    uint64 `json:"bytes"`
	NotLocal int    `json:"not_local"`
}

type caplinDuFile struct {
	item   snapcfg.PreverifiedItem
	family snapshotsync.CaplinFileFamily
	from   uint64
	to     uint64
	bytes  uint64
	seg    bool
}

type caplinDuSpan struct {
	from  uint64
	to    uint64
	files int
	bytes uint64
	has   bool
}

func CollectCaplinDu(ctx context.Context, req CaplinDuRequest) (CaplinDuResult, error) {
	files, filesErr := collectCaplinDuFiles(req.Dirs, os.ReadDir)
	blocks := caplinDuFilesSpan(files, snapshotsync.CaplinBlocks)
	blobs := caplinDuFilesSpan(files, snapshotsync.CaplinSidecars)
	states := caplinDuFilesSpan(files, snapshotsync.CaplinStates)
	segHead, hasSegHead := caplinDuSegmentHead(files)
	blobHot, blobErr := caplinDuHotSpan(req.Dirs.CaplinBlobs)
	if blobErr != nil {
		blobErr = fmt.Errorf("read blob store: %w", blobErr)
	}
	columnHot, columnErr := caplinDuHotSpan(req.Dirs.CaplinColumnData)
	if columnErr != nil {
		columnErr = fmt.Errorf("read column store: %w", columnErr)
	}
	err := errors.Join(filesErr, blobErr, columnErr)

	result := CaplinDuResult{
		Chain:                req.Chain,
		Regime:               "none stored",
		HeadSlot:             segHead,
		HeadSlotFromSegment:  hasSegHead,
		EstimatesUnavailable: true,
		Rows: []CaplinDuRow{
			caplinDuRow("beacon blocks", "cold", blocks, false, false),
			caplinDuRow("beacon blocks", "hot", caplinDuSpan{}, false, false),
			caplinDuRow("blob sidecars", "cold", blobs, false, false),
			caplinDuRow("blob sidecars", "hot", blobHot, false, true),
			caplinDuRow("data columns", "hot", columnHot, false, true),
			caplinDuRow("beacon state", "cold", states, false, false),
		},
	}

	blobIndexBytes, blobIndexErr := caplinDuFileSize(filepath.Join(req.Dirs.CaplinBlobs, "chaindata", "mdbx.dat"))
	result.TotalBytes = blobIndexBytes
	err = errors.Join(err, blobIndexErr)
	for _, root := range []string{req.Dirs.CaplinLatest, req.Dirs.CaplinHistory, req.Dirs.CaplinGenesis} {
		bytes, _, sizeErr := caplinDuDirectoryStats(root, filepath.WalkDir, false)
		result.hasLocalStoreData = result.hasLocalStoreData || bytes > 0
		result.TotalBytes += bytes
		err = errors.Join(err, sizeErr)
	}

	var stored clparams.CaplinRetention
	if req.IndexDB != nil {
		db, dbErr := readCaplinDuDB(ctx, req.IndexDB, req.Dirs.CaplinIndexing, req.Verbose)
		stored = db.retention
		result.RegimeStored = db.retentionFound
		if db.retentionFound {
			result.Regime = stored.Mode.String()
		}
		if db.hasHead {
			result.HeadSlot = db.head
			result.HeadSlotFromSegment = false
		}
		result.Rows[1] = caplinDuRow("beacon blocks", "hot", db.blocks, true, false)
		result.MDBX = CaplinDuMDBX{Bytes: db.bytes, Tables: db.tables}
		result.TotalBytes += db.bytes
		err = errors.Join(err, dbErr)
	}
	for _, row := range result.Rows {
		if !row.InMDBX {
			result.TotalBytes += row.Bytes
		}
	}
	if err != nil || req.BeaconConfig == nil {
		return result, err
	}
	if result.RegimeStored {
		stored, err = stored.Normalize(req.BeaconConfig)
		if err != nil {
			return result, err
		}
		result.Regime = stored.Mode.String()
		floors, err := stored.Floors(req.BeaconConfig, result.HeadSlot)
		if err != nil {
			return result, err
		}
		result.Floors = &floors
	}
	result.Estimates, err = caplinDuEstimates(req, files, stored, result.RegimeStored, result.HeadSlot)
	result.EstimatesUnavailable = result.Estimates == nil
	return result, err
}

func collectCaplinDuFiles(dirs datadir.Dirs, readDir func(string) ([]fs.DirEntry, error)) ([]caplinDuFile, error) {
	var files []caplinDuFile
	for _, prefix := range []string{"", "caplin"} {
		dir := filepath.Join(dirs.Snap, prefix)
		entries, err := readDir(dir)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return files, err
		}
		for _, entry := range entries {
			if entry.IsDir() {
				continue
			}
			name := entry.Name()
			itemName := filepath.ToSlash(filepath.Join(prefix, name))
			info, _, ok := snaptype.ParseFileName("", itemName)
			if !ok {
				continue
			}
			if info.Ext != ".seg" && info.Ext != ".idx" {
				continue
			}
			classified, ok := snapshotsync.CaplinFileInfo(itemName, info)
			if !ok {
				continue
			}
			stat, err := entry.Info()
			if err == nil && stat.Mode()&fs.ModeSymlink != 0 {
				stat, err = os.Stat(filepath.Join(dir, name))
			}
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			if err != nil {
				return files, err
			}
			if !stat.Mode().IsRegular() {
				continue
			}
			file := caplinDuFile{
				item:   snapcfg.PreverifiedItem{Name: itemName},
				family: classified.Family,
				from:   classified.From,
				to:     classified.To,
				bytes:  uint64(stat.Size()),
				seg:    info.Ext == ".seg",
			}
			files = append(files, file)
		}
	}
	return files, nil
}

func caplinDuSegmentHead(files []caplinDuFile) (uint64, bool) {
	var head uint64
	var found bool
	for _, file := range files {
		if file.family == snapshotsync.CaplinBlocks && file.seg {
			head = max(head, file.to)
			found = true
		}
	}
	return head, found
}

func caplinDuFilesSpan(files []caplinDuFile, family snapshotsync.CaplinFileFamily) caplinDuSpan {
	var result caplinDuSpan
	for _, file := range files {
		if file.family != family {
			continue
		}
		if !result.has || file.from < result.from {
			result.from = file.from
		}
		if file.to > result.to {
			result.to = file.to
		}
		result.files++
		result.bytes += file.bytes
		result.has = true
	}
	return result
}

func caplinDuRow(family, tier string, span caplinDuSpan, inMDBX, bucketGranular bool) CaplinDuRow {
	return CaplinDuRow{Family: family, Tier: tier, FromSlot: span.from, ToSlot: span.to, Files: span.files, Bytes: span.bytes, InMDBX: inMDBX, BucketGranular: bucketGranular, HasData: span.has}
}

func caplinDuHotSpan(root string) (caplinDuSpan, error) {
	if info, err := os.Stat(root); err == nil && !info.IsDir() {
		return caplinDuSpan{}, fmt.Errorf("%s is not a directory", root)
	}
	entries, err := os.ReadDir(root)
	if errors.Is(err, os.ErrNotExist) {
		return caplinDuSpan{}, nil
	}
	if err != nil {
		return caplinDuSpan{}, err
	}
	var result caplinDuSpan
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		bucket, err := strconv.ParseUint(entry.Name(), 10, 64)
		if err != nil || strconv.FormatUint(bucket, 10) != entry.Name() {
			continue
		}
		bucketBytes, bucketFiles, err := caplinDuDirectoryStats(filepath.Join(root, entry.Name()), filepath.WalkDir, true)
		if bucketFiles > 0 {
			from := bucket * blob_storage.BucketSlots
			if !result.has || from < result.from {
				result.from = from
			}
			result.to = max(result.to, from+blob_storage.BucketSlots)
			result.has = true
			result.bytes += bucketBytes
			result.files += bucketFiles
		}
		if err != nil {
			return result, err
		}
	}
	return result, nil
}

func caplinDuDirectoryStats(root string, walkDir func(string, fs.WalkDirFunc) error, skipIncomplete bool) (uint64, int, error) {
	var bytes uint64
	var files int
	err := walkDir(root, func(_ string, entry fs.DirEntry, err error) error {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		if skipIncomplete && (strings.HasSuffix(entry.Name(), ".tmp") || strings.HasPrefix(filepath.Ext(entry.Name()), ".torrent")) {
			return nil
		}
		info, err := entry.Info()
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		if info.Mode().IsRegular() {
			bytes += uint64(info.Size())
			files++
		}
		return nil
	})
	return bytes, files, err
}

type caplinDuDB struct {
	retention      clparams.CaplinRetention
	retentionFound bool
	blocks         caplinDuSpan
	head           uint64
	hasHead        bool
	bytes          uint64
	tables         []CaplinDuTable
}

func readCaplinDuDB(ctx context.Context, db kv.RoDB, dbPath string, verbose bool) (caplinDuDB, error) {
	var out caplinDuDB
	err := db.View(ctx, func(tx kv.Tx) error {
		names, err := tx.ListTables()
		if err != nil {
			return err
		}
		configured := db.AllTables()
		names = slices.DeleteFunc(names, func(name string) bool {
			_, ok := configured[name]
			return !ok
		})
		if slices.Contains(names, kv.DatabaseInfo) {
			out.retention, out.retentionFound, err = beacon_indicies.ReadCaplinRetention(tx)
			if err != nil {
				return err
			}
		}
		if slices.Contains(names, kv.BeaconBlocks) {
			out.blocks, err = caplinDuTableRange(tx, kv.BeaconBlocks)
			if err != nil {
				return err
			}
			out.blocks.bytes, err = tx.BucketSize(kv.BeaconBlocks)
			if err != nil {
				return err
			}
			out.head, out.hasHead = out.blocks.to, out.blocks.has
		}
		if slices.Contains(names, kv.CanonicalBlockRoots) {
			rows, err := tx.Count(kv.CanonicalBlockRoots)
			if err != nil {
				return err
			}
			if rows > 0 {
				canonicalSlot, _, err := beacon_indicies.ReadCanonicalHead(tx)
				if err != nil {
					return err
				}
				out.head = max(out.head, canonicalSlot)
				out.hasHead = true
			}
		}
		out.tables, err = caplinDuTables(tx, names, verbose)
		return err
	})
	var sizeErr error
	out.bytes, sizeErr = caplinDuFileSize(filepath.Join(dbPath, "mdbx.dat"))
	return out, errors.Join(err, sizeErr)
}

func caplinDuTableRange(tx kv.Tx, table string) (caplinDuSpan, error) {
	cursor, err := tx.Cursor(table)
	if err != nil {
		return caplinDuSpan{}, err
	}
	defer cursor.Close()
	first, _, err := cursor.First()
	if err != nil {
		return caplinDuSpan{}, err
	}
	last, _, err := cursor.Last()
	if err != nil {
		return caplinDuSpan{}, err
	}
	if first == nil || last == nil {
		return caplinDuSpan{}, nil
	}
	firstSlot, err := dbutils.DecodeBlockNumber(first[:min(len(first), dbutils.NumberLength)])
	if err != nil {
		return caplinDuSpan{}, err
	}
	lastSlot, err := dbutils.DecodeBlockNumber(last[:min(len(last), dbutils.NumberLength)])
	if err != nil {
		return caplinDuSpan{}, err
	}
	return caplinDuSpan{from: firstSlot, to: lastSlot, has: true}, nil
}

func caplinDuTables(tx kv.Tx, names []string, verbose bool) ([]CaplinDuTable, error) {
	tables := make([]CaplinDuTable, 0, len(names))
	for _, name := range names {
		switch name {
		case "freelist", "gc", "free_list", "root":
			continue
		}
		bytes, err := tx.BucketSize(name)
		if err != nil {
			return nil, err
		}
		tables = append(tables, CaplinDuTable{Name: name, Bytes: bytes})
	}
	slices.SortFunc(tables, func(a, b CaplinDuTable) int {
		if a.Bytes != b.Bytes {
			return cmp.Compare(b.Bytes, a.Bytes)
		}
		return strings.Compare(a.Name, b.Name)
	})
	if !verbose && len(tables) > 3 {
		tables = tables[:3]
	}
	return tables, nil
}

func caplinDuFileSize(path string) (uint64, error) {
	info, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	if !info.Mode().IsRegular() {
		return 0, nil
	}
	return uint64(info.Size()), nil
}

func caplinDuEstimates(req CaplinDuRequest, files []caplinDuFile, stored clparams.CaplinRetention, storedFound bool, headSlot uint64) ([]CaplinDuEstimate, error) {
	items := req.Manifest
	if req.Manifest == nil {
		var err error
		items, err = snapcfg.PreverifiedItemsForDatadir(&req.Dirs)
		if err != nil || items == nil {
			return nil, err
		}
	}
	sizes := make(map[string]uint64, len(files))
	for _, file := range files {
		sizes[file.item.Name] = file.bytes
	}
	retentions := []clparams.CaplinRetention{
		{Mode: clparams.CaplinPruneModeArchive},
		{Mode: clparams.CaplinPruneModeSpec},
	}
	if storedFound {
		if stored.Mode == clparams.CaplinPruneModePruned {
			retentions = append(retentions, stored)
		}
	}
	result := make([]CaplinDuEstimate, 0, len(retentions))
	for _, candidate := range retentions {
		kept, err := snapshotsync.CaplinFiles(items, candidate, req.BeaconConfig, headSlot)
		if err != nil {
			return nil, fmt.Errorf("%s estimate: %w", candidate.Mode.String(), err)
		}
		estimate := CaplinDuEstimate{Regime: candidate.Mode.String()}
		for _, item := range kept {
			bytes, ok := sizes[item.Name]
			if !ok {
				path := filepath.Join(req.Dirs.Snap, filepath.FromSlash(item.Name))
				stat, err := os.Stat(path)
				if errors.Is(err, os.ErrNotExist) {
					estimate.NotLocal++
					continue
				}
				if err != nil {
					return nil, err
				}
				if !stat.Mode().IsRegular() {
					estimate.NotLocal++
					continue
				}
				bytes = uint64(stat.Size())
			}
			estimate.Bytes += bytes
		}
		result = append(result, estimate)
	}
	return result, nil
}

func FormatCaplinDu(w io.Writer, result CaplinDuResult) {
	regime := result.Regime
	if result.RegimeStored {
		regime += " (stored)"
	}
	floors := "none"
	if result.Floors != nil {
		floors = result.Floors.String()
	}
	head := strconv.FormatUint(result.HeadSlot, 10)
	if result.HeadSlotFromSegment {
		head += " (segment upper bound)"
	}
	fmt.Fprintf(w, "chain %s · regime %s · floors %s · head slot %s\n\n", result.Chain, regime, floors, head)
	fmt.Fprintf(w, "%-15s %-5s %9s %9s %5s %9s\n", "family", "tier", "from slot", "to slot", "files", "size")
	for _, row := range result.Rows {
		from, to := "-", "-"
		if row.HasData {
			from, to = strconv.FormatUint(row.FromSlot, 10), strconv.FormatUint(row.ToSlot, 10)
			if row.BucketGranular {
				from, to = "~"+from, "~"+to
			}
		}
		files := "-"
		if row.Files > 0 {
			files = strconv.Itoa(row.Files)
		}
		size := common.ByteCount(row.Bytes)
		if row.InMDBX {
			size += " (mdbx)"
		}
		fmt.Fprintf(w, "%-15s %-5s %9s %9s %5s %9s\n", row.Family, row.Tier, from, to, files, size)
	}
	fmt.Fprintln(w)
	tables := make([]string, 0, len(result.MDBX.Tables))
	for _, table := range result.MDBX.Tables {
		tables = append(tables, table.Name+" "+common.ByteCount(table.Bytes))
	}
	tableText := ""
	if len(tables) > 0 {
		tableText = " (" + strings.Join(tables, ", ") + ")"
	}
	fmt.Fprintf(w, "%-15s %-5s %9s %9s %5s %9s%s\n", "caplin mdbx", "-", "-", "-", "-", common.ByteCount(result.MDBX.Bytes), tableText)
	fmt.Fprintf(w, "total                                             %10s\n\n", common.ByteCount(result.TotalBytes))
	if result.EstimatesUnavailable {
		fmt.Fprintln(w, "local published snapshot bytes by regime unavailable")
		return
	}
	fmt.Fprintln(w, "local published snapshot bytes by regime")
	for _, estimate := range result.Estimates {
		notLocal := ""
		if estimate.NotLocal > 0 {
			notLocal = fmt.Sprintf(" (%d files not local, size unknown)", estimate.NotLocal)
		}
		fmt.Fprintf(w, "%-10s %10s%s\n", estimate.Regime, common.ByteCount(estimate.Bytes), notLocal)
	}
}

func FormatCaplinDuJSON(w io.Writer, result CaplinDuResult) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(result)
}
