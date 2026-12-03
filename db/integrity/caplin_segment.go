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

package integrity

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snaptype"
)

type caplinSnapshotWalker interface {
	WalkDirtySegments(snaptype.Enum, func(*snapshotsync.DirtySegment) bool)
}

func caplinVisibleRange(segments snapshotsync.VisibleSegments) (from, to uint64, ok bool) {
	if len(segments) == 0 {
		return 0, 0, false
	}
	return segments[0].From(), segments[len(segments)-1].To(), true
}

func caplinIntegrityReporter(name string, logger log.Logger, failFast bool, firstErr *error) func(error) error {
	return func(err error) error {
		if err == nil {
			return nil
		}
		logger.Error("[integrity] "+name, "err", err)
		if failFast {
			return err
		}
		if *firstErr == nil {
			*firstErr = err
		}
		return nil
	}
}

func caplinSnapshotFiles(dir string, segmentType snaptype.Enum, ext string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	paths := make([]string, 0)
	suffix := strings.ToLower("-" + segmentType.String() + ext)
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		info, _, parsed := snaptype.ParseFileName(dir, name)
		if parsed && info.Type != nil {
			if info.Type.Enum() != segmentType || !strings.EqualFold(info.Ext, ext) {
				continue
			}
		} else if !strings.HasSuffix(strings.ToLower(name), suffix) {
			continue
		}
		paths = append(paths, filepath.Join(dir, name))
	}
	return paths, nil
}

func checkCaplinSnapshotSegmentTo(ctx context.Context, name string, segment *snapshotsync.DirtySegment, wordCheck func(uint64, []byte) error, end uint64, failFast bool) (err error) {
	from, to := segment.GetRange()
	var segmentErr, indexErr error
	recordSegmentErr := func(err error) error {
		if segmentErr == nil {
			segmentErr = err
		}
		if failFast {
			return err
		}
		return nil
	}
	recordIndexErr := func(err error) error {
		if indexErr == nil {
			indexErr = err
		}
		if failFast {
			return err
		}
		return nil
	}
	defer func() {
		if recovered := recover(); recovered != nil && segmentErr == nil {
			segmentErr = fmt.Errorf("%s snapshot segment %d-%d: corrupt index/segment traversal: %v", name, from, to, recovered)
		}
		if segmentErr != nil || indexErr != nil {
			err = errors.Join(segmentErr, indexErr)
		}
	}()
	if to <= from {
		return recordSegmentErr(fmt.Errorf("%s snapshot segment %d-%d: invalid range", name, from, to))
	}
	expected := end - from
	if count := uint64(segment.Count()); (end == to && count != expected) || (end < to && count < expected) {
		var countErr error
		if end == to {
			countErr = fmt.Errorf("%s snapshot segment %d-%d: expected %d words, got %d", name, from, to, expected, count)
		} else {
			countErr = fmt.Errorf("%s snapshot segment %d-%d: expected at least %d words, got %d", name, from, to, expected, count)
		}
		if err := recordSegmentErr(countErr); err != nil {
			return err
		}
	}
	index := segment.Index()
	checkOffsets := index != nil
	indexFileName := "<missing>"
	if index == nil {
		if err := recordIndexErr(fmt.Errorf("%s snapshot segment %d-%d: index is missing", name, from, to)); err != nil {
			return err
		}
	} else {
		indexFileName = filepath.Base(index.FilePath())
		if keyCount := index.KeyCount(); (end == to && keyCount != expected) || (end < to && keyCount < expected) {
			checkOffsets = false
			var keyErr error
			if end == to {
				keyErr = fmt.Errorf("%s snapshot segment %d-%d: expected %d index keys, got %d in %s", name, from, to, expected, keyCount, indexFileName)
			} else {
				keyErr = fmt.Errorf("%s snapshot segment %d-%d: expected at least %d index keys, got %d in %s", name, from, to, expected, keyCount, indexFileName)
			}
			if err := recordIndexErr(keyErr); err != nil {
				return err
			}
		}
		if base := index.BaseDataID(); base != from {
			checkOffsets = false
			if err := recordIndexErr(fmt.Errorf("%s snapshot segment %d-%d: expected index base %d, got %d in %s", name, from, to, from, base, indexFileName)); err != nil {
				return err
			}
		}
	}
	if segmentErr != nil && indexErr != nil {
		return errors.Join(segmentErr, indexErr)
	}
	getter := segment.MakeGetter()
	getterSize := uint64(getter.DataLen())
	var wordOffset uint64
	var word []byte
	checkWords := wordCheck != nil
	for ordinal := uint64(0); ordinal < end-from; ordinal++ {
		if segmentErr != nil && indexErr != nil {
			break
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		if checkOffsets {
			indexedOffset := index.OrdinalLookup(ordinal)
			if indexedOffset != wordOffset {
				if err := recordIndexErr(fmt.Errorf("%s snapshot segment %d-%d: index ordinal %d points to offset %d, word starts at %d in %s", name, from, to, ordinal, indexedOffset, wordOffset, indexFileName)); err != nil {
					return err
				}
				checkOffsets = false
			}
		}
		if !getter.HasNext() {
			if err := recordSegmentErr(fmt.Errorf("%s snapshot segment %d-%d: word %d is missing", name, from, to, ordinal)); err != nil {
				return err
			}
			break
		}
		nextOffset, _ := getter.Skip()
		if nextOffset > getterSize {
			if err := recordSegmentErr(fmt.Errorf("%s snapshot segment %d-%d: word %d ends at offset %d beyond data size %d", name, from, to, ordinal, nextOffset, getterSize)); err != nil {
				return err
			}
			break
		}
		if checkWords {
			getter.Reset(wordOffset)
			word, _ = getter.Next(word[:0])
			if wordCheckErr := wordCheck(ordinal, word); wordCheckErr != nil {
				if err := recordSegmentErr(wordCheckErr); err != nil {
					return err
				}
				checkWords = false
			}
		}
		wordOffset = nextOffset
	}
	if segmentErr == nil && end == to && wordOffset != getterSize {
		if err := recordSegmentErr(fmt.Errorf("%s snapshot segment %d-%d: final word ends at offset %d, data size is %d", name, from, to, wordOffset, getterSize)); err != nil {
			return err
		}
	}
	return errors.Join(segmentErr, indexErr)
}

func checkCaplinSnapshotFiles(snapshots caplinSnapshotWalker, dir string, segmentType snaptype.Enum, name string, report func(error) error) error {
	paths, err := caplinSnapshotFiles(dir, segmentType, ".seg")
	if err != nil {
		return err
	}
	open := make(map[string]struct{})
	snapshots.WalkDirtySegments(segmentType, func(segment *snapshotsync.DirtySegment) bool {
		if segment.Decompressor != nil {
			open[segment.FileName()] = struct{}{}
		}
		return true
	})
	for _, path := range paths {
		fileName := filepath.Base(path)
		info, _, ok := snaptype.ParseFileName(dir, fileName)
		var fileErr error
		if !ok || info.Type == nil || info.Type.Enum() != segmentType {
			fileErr = fmt.Errorf("%s snapshot file %s: invalid segment filename", name, fileName)
		} else if _, ok := open[fileName]; !ok {
			fileErr = fmt.Errorf("%s snapshot file %s is not an open segment", name, fileName)
		}
		if reportErr := report(fileErr); reportErr != nil {
			return reportErr
		}
	}
	return nil
}

func checkCaplinSnapshotIndexes(snapshots caplinSnapshotWalker, dir string, segmentType snaptype.Enum, name string, lowestIndexedSlot uint64, report func(error) error) error {
	var stopErr error
	usedIndexes := make(map[string]struct{})
	openByRange := make(map[[2]uint64]string)
	snapshots.WalkDirtySegments(segmentType, func(segment *snapshotsync.DirtySegment) bool {
		from, to := segment.GetRange()
		if segment.Decompressor != nil {
			openByRange[[2]uint64{from, to}] = segment.FileName()
			for _, index := range segment.Type().Indexes() {
				if opened := segment.Index(index); opened != nil {
					usedIndexes[filepath.Clean(opened.FilePath())] = struct{}{}
				}
			}
		}
		if segment.IsIndexed() || to <= lowestIndexedSlot {
			return true
		}
		err := fmt.Errorf("%s snapshot segment %d-%d: index is missing (%s)", name, from, to, segment.FileName())
		if reportErr := report(err); reportErr != nil {
			stopErr = reportErr
			return false
		}
		return true
	})
	if stopErr != nil {
		return stopErr
	}
	paths, err := caplinSnapshotFiles(dir, segmentType, ".idx")
	if err != nil {
		return err
	}
	for _, path := range paths {
		fileName := filepath.Base(path)
		info, _, ok := snaptype.ParseFileName(dir, fileName)
		_, used := usedIndexes[filepath.Clean(path)]
		var err error
		switch {
		case !ok || info.Type == nil || info.Type.Enum() != segmentType:
			err = fmt.Errorf("%s snapshot index file %s: invalid index filename", name, fileName)
		case info.To <= info.From:
			kind := "empty"
			if info.To < info.From {
				kind = "reversed"
			}
			err = fmt.Errorf("%s snapshot index file %s: %s index range %d-%d", name, fileName, kind, info.From, info.To)
		case info.To <= lowestIndexedSlot:
			continue
		case !segmentType.Type().Indexes()[0].Version.Supports(info.Version):
			err = fmt.Errorf("%s snapshot index file %s: unsupported index version %s", name, fileName, info.Version)
		case used:
			continue
		case openByRange[[2]uint64{info.From, info.To}] == "":
			err = fmt.Errorf("%s snapshot index file %s is not used by an open segment", name, fileName)
		default:
			err = fmt.Errorf("%s snapshot index file %s is not used by segment %s", name, fileName, openByRange[[2]uint64{info.From, info.To}])
		}
		if reportErr := report(err); reportErr != nil {
			return reportErr
		}
	}
	return nil
}

func checkCaplinSnapshotsVisible(snapshots caplinSnapshotWalker, visible snapshotsync.VisibleSegments, segmentType snaptype.Enum, name string) []error {
	visibleFrom, visibleTo, _ := caplinVisibleRange(visible)
	var errors []error
	snapshots.WalkDirtySegments(segmentType, func(segment *snapshotsync.DirtySegment) bool {
		if segment.Decompressor == nil {
			return true
		}
		for _, visibleSegment := range visible {
			if visibleSegment.Src() == segment {
				return true
			}
		}
		from, to := segment.GetRange()
		for _, visibleSegment := range visible {
			visibleFromSegment, visibleToSegment := visibleSegment.Src().GetRange()
			if visibleFromSegment <= from && to <= visibleToSegment {
				errors = append(errors, fmt.Errorf("%s snapshot segment %s is hidden by visible %s snapshot segment %s covering %d-%d", name, segment.FileName(), name, visibleSegment.Src().FileName(), from, to))
				return true
			}
		}
		if name == "beacon" || name == "blob" {
			errors = append(errors, fmt.Errorf("%s snapshot segment %d-%d is not visible; visible %s snapshots cover %d-%d", name, from, to, name, visibleFrom, visibleTo))
		} else {
			errors = append(errors, fmt.Errorf("%s snapshot segment %s is not visible; visible %s snapshots cover %d-%d", name, segment.FileName(), name, visibleFrom, visibleTo))
		}
		return true
	})
	return errors
}
