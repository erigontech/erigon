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
	"slices"
	"strings"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/version"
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

// caplinFileSuffixes lists the names a type registers at ext: the segment name for .seg,
// the index names for .idx.
func caplinFileSuffixes(segmentType snaptype.Enum, ext string) []string {
	names := []string{segmentType.Type().Name()}
	if strings.EqualFold(ext, ".idx") {
		names = names[:0]
		for _, index := range segmentType.Type().Indexes() {
			names = append(names, index.Name)
		}
	}
	for i := range names {
		names[i] = strings.ToLower("-" + names[i] + ext)
	}
	return names
}

func caplinSnapshotFiles(dir string, segmentType snaptype.Enum, ext string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	suffixes := caplinFileSuffixes(segmentType, ext)
	paths := make([]string, 0)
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
		} else if lower := strings.ToLower(name); !slices.ContainsFunc(suffixes, func(suffix string) bool {
			return strings.HasSuffix(lower, suffix)
		}) {
			continue
		}
		paths = append(paths, filepath.Join(dir, name))
	}
	return paths, nil
}

// checkCaplinSnapshotSegment validates the layout of one whole segment and, when onWord is set,
// decodes every stored word with it. Blob snapshots pass nil and skip the payloads entirely.
func checkCaplinSnapshotSegment(ctx context.Context, name string, segment *snapshotsync.DirtySegment, failFast bool, onWord func(ordinal uint64, word []byte) error) error {
	_, to := segment.GetRange()
	return checkCaplinSnapshotSegmentTo(ctx, name, segment, to, failFast, onWord)
}

// checkCaplinSnapshotSegmentTo validates the layout of the first end-from words of one segment and,
// when onWord is set, decodes them with it. A caller that only covers a prefix leaves the tail
// unchecked, so a shorter or corrupt tail beyond end is not an error.
func checkCaplinSnapshotSegmentTo(ctx context.Context, name string, segment *snapshotsync.DirtySegment, end uint64, failFast bool, onWord func(ordinal uint64, word []byte) error) (err error) {
	from, to := segment.GetRange()
	var segmentErr, indexErr error
	record := func(target *error, next error) error {
		if *target == nil {
			*target = next
		}
		if failFast {
			return next
		}
		return nil
	}
	defer func() {
		if recovered := recover(); recovered != nil && segmentErr == nil {
			segmentErr = fmt.Errorf("%s snapshot segment %s: corrupt index/segment traversal: %v", name, segment.FileName(), recovered)
		}
		if segmentErr != nil || indexErr != nil {
			err = errors.Join(segmentErr, indexErr, ctx.Err())
		}
	}()
	if to <= from || end <= from || end > to {
		return record(&segmentErr, fmt.Errorf("%s snapshot segment %s: invalid range %d-%d up to %d", name, segment.FileName(), from, to, end))
	}
	full := end == to
	expected := end - from
	if count := uint64(segment.Count()); full && count != expected {
		if err := record(&segmentErr, fmt.Errorf("%s snapshot segment %s: expected %d words, got %d", name, segment.FileName(), expected, count)); err != nil {
			return err
		}
	} else if !full && count < expected {
		if err := record(&segmentErr, fmt.Errorf("%s snapshot segment %s: expected at least %d words, got %d", name, segment.FileName(), expected, count)); err != nil {
			return err
		}
	}
	index := segment.Index()
	checkOffsets := index != nil
	indexFileName := "<missing>"
	if index == nil {
		if err := record(&indexErr, fmt.Errorf("%s snapshot segment %s: index is missing", name, segment.FileName())); err != nil {
			return err
		}
	} else {
		indexFileName = filepath.Base(index.FilePath())
		if keyCount := index.KeyCount(); full && keyCount != expected {
			checkOffsets = false
			if err := record(&indexErr, fmt.Errorf("%s snapshot segment %s: expected %d index keys, got %d in %s", name, segment.FileName(), expected, keyCount, indexFileName)); err != nil {
				return err
			}
		} else if !full && keyCount < expected {
			checkOffsets = false
			if err := record(&indexErr, fmt.Errorf("%s snapshot segment %s: expected at least %d index keys, got %d in %s", name, segment.FileName(), expected, keyCount, indexFileName)); err != nil {
				return err
			}
		}
		if base := index.BaseDataID(); base != from {
			checkOffsets = false
			if err := record(&indexErr, fmt.Errorf("%s snapshot segment %s: expected index base %d, got %d in %s", name, segment.FileName(), from, base, indexFileName)); err != nil {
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
	checkWords := onWord != nil
	var word []byte
	for ordinal := range expected {
		if segmentErr != nil && indexErr != nil {
			break
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		if checkOffsets {
			if indexedOffset := index.OrdinalLookup(ordinal); indexedOffset != wordOffset {
				if err := record(&indexErr, fmt.Errorf("%s snapshot segment %s: index ordinal %d points to offset %d, word starts at %d in %s", name, segment.FileName(), ordinal, indexedOffset, wordOffset, indexFileName)); err != nil {
					return err
				}
				checkOffsets = false
			}
		}
		if !getter.HasNext() {
			if err := record(&segmentErr, fmt.Errorf("%s snapshot segment %s: word %d is missing", name, segment.FileName(), ordinal)); err != nil {
				return err
			}
			break
		}
		nextOffset, wordLen := getter.Skip()
		if wordLen < 0 {
			if err := record(&segmentErr, fmt.Errorf("%s snapshot segment %s: word %d has an invalid length", name, segment.FileName(), ordinal)); err != nil {
				return err
			}
			break
		}
		if nextOffset > getterSize {
			if err := record(&segmentErr, fmt.Errorf("%s snapshot segment %s: word %d ends at offset %d beyond data size %d", name, segment.FileName(), ordinal, nextOffset, getterSize)); err != nil {
				return err
			}
			break
		}
		if checkWords {
			getter.Reset(wordOffset)
			var decodedOffset uint64
			word, decodedOffset = getter.Next(word[:0])
			if word == nil || decodedOffset != nextOffset {
				if err := record(&segmentErr, fmt.Errorf("%s snapshot segment %s: word %d could not be decoded at offset %d", name, segment.FileName(), ordinal, wordOffset)); err != nil {
					return err
				}
				break
			}
			if wordErr := onWord(ordinal, word); wordErr != nil {
				if err := record(&segmentErr, wordErr); err != nil {
					return err
				}
				checkWords = false
			}
		}
		wordOffset = nextOffset
	}
	if segmentErr == nil && full && wordOffset != getterSize {
		if err := record(&segmentErr, fmt.Errorf("%s snapshot segment %s: final word ends at offset %d, data size is %d", name, segment.FileName(), wordOffset, getterSize)); err != nil {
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
		if !ok || info.Type == nil || info.Type.Enum() != segmentType || !strings.EqualFold(info.TypeString, info.Type.Name()) {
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

func checkCaplinSnapshotIndexes(snapshots caplinSnapshotWalker, dir string, segmentType snaptype.Enum, name string, lowestIndexedSlot uint64, report func(error) error, logger log.Logger) error {
	registered := make(map[string]snaptype.Index)
	for _, index := range segmentType.Type().Indexes() {
		registered[index.Name] = index
	}
	var stopErr error
	usedIndexes := make(map[string]struct{})
	openIndexVersions := make(map[string]version.Version)
	snapshots.WalkDirtySegments(segmentType, func(segment *snapshotsync.DirtySegment) bool {
		if segment.Decompressor != nil {
			for _, index := range segment.Type().Indexes() {
				if opened := segment.Index(index); opened != nil {
					path := filepath.Clean(opened.FilePath())
					usedIndexes[path] = struct{}{}
					fileName := filepath.Base(path)
					_, suffix, _ := strings.Cut(fileName, "-")
					if ver, err := version.ParseVersion(fileName); err == nil && ver.Greater(openIndexVersions[suffix]) {
						openIndexVersions[suffix] = ver
					}
				}
			}
		}
		if segment.IsIndexed() || segment.To() <= lowestIndexedSlot {
			return true
		}
		err := fmt.Errorf("%s snapshot segment %s: index is missing", name, segment.FileName())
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
		index, registeredIndex := registered[info.TypeString]
		_, used := usedIndexes[filepath.Clean(path)]
		_, suffix, _ := strings.Cut(fileName, "-")
		openVersion, hasOpenVersion := openIndexVersions[suffix]
		var err error
		switch {
		case !ok || info.Type == nil || info.Type.Enum() != segmentType || !registeredIndex:
			err = fmt.Errorf("%s snapshot index file %s: invalid index filename", name, fileName)
		case info.To <= info.From:
			kind := "empty"
			if info.To < info.From {
				kind = "reversed"
			}
			err = fmt.Errorf("%s snapshot index file %s: %s index range %d-%d", name, fileName, kind, info.From, info.To)
		case info.To <= lowestIndexedSlot:
			continue
		case !index.Version.Supports(info.Version):
			err = fmt.Errorf("%s snapshot index file %s: unsupported index version %s", name, fileName, info.Version)
		case used:
			continue
		case hasOpenVersion && info.Version.Less(openVersion):
			logger.Warn("[integrity] "+name+" snapshot index file is superseded by the segment index", "file", fileName, "open_version", openVersion)
			continue
		default:
			err = fmt.Errorf("%s snapshot index file %s is not used by an open segment", name, fileName)
		}
		if reportErr := report(err); reportErr != nil {
			return reportErr
		}
	}
	return nil
}

func checkCaplinSnapshotsVisible(snapshots caplinSnapshotWalker, visible snapshotsync.VisibleSegments, segmentType snaptype.Enum, name string, logger log.Logger) []error {
	visibleFrom, visibleTo, _ := caplinVisibleRange(visible)
	var errs []error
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
			coveredFrom, coveredTo := visibleSegment.Src().GetRange()
			if coveredFrom <= from && to <= coveredTo {
				logger.Warn("[integrity] "+name+" snapshot segment covered by a visible segment", "file", segment.FileName(), "covered_by", visibleSegment.Src().FileName())
				return true
			}
		}
		errs = append(errs, fmt.Errorf("%s snapshot segment %s is not visible; visible %s snapshots cover %d-%d", name, segment.FileName(), name, visibleFrom, visibleTo))
		return true
	})
	return errs
}
