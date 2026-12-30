// Copyright 2025 The Erigon Authors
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
	"bytes"
	"cmp"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/estimate"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/recsplit"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/execution/commitment"
)

// ErrIntegrity is useful to differentiate integrity errors from program errors.
var ErrIntegrity = errors.New("integrity error")

var ErrSkipped = errors.New("integrity check skipped")

type kviRange struct{ from, to uint64 }

type kviPair struct {
	data, index string
	visible     bool
}

func kviFilePairs(folder string, domain kv.Domain, files kv.VisibleFiles, step uint64) ([]kviPair, error) {
	entries, err := dir.ReadDir(folder)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	type candidates struct {
		names        []string
		hasDataRange bool
	}
	marker := "-" + domain.String() + "."
	groups := make(map[kviRange]candidates)
	for _, entry := range entries {
		name := entry.Name()
		ext := filepath.Ext(name)
		if (ext != ".kv" && ext != ".kvi") || strings.HasPrefix(name, ".") || (!entry.Type().IsRegular() && entry.Type()&os.ModeSymlink == 0) {
			continue
		}
		prefix, steps, ok := strings.CutLast(strings.TrimSuffix(name, ext), marker)
		if !ok {
			continue
		}
		left, right, _ := strings.Cut(steps, "-")
		from, fromErr := strconv.ParseUint(left, 10, 64)
		to, toErr := strconv.ParseUint(right, 10, 64)
		if fromErr != nil || toErr != nil || from >= to {
			continue
		}
		r := kviRange{from, to}
		group := groups[r]
		group.names = append(group.names, name)
		if ext == ".kv" && !strings.Contains(prefix, "-") {
			if _, parseErr := version.ParseVersion(prefix); parseErr == nil {
				group.hasDataRange = true
			}
		}
		groups[r] = group
	}
	pairs := make(map[kviRange]kviPair, len(groups))
	for r, group := range groups {
		mask := fmt.Sprintf("*-%s.%d-%d.kv", domain, r.from, r.to)
		var pair kviPair
		if group.hasDataRange {
			pair.data, _, _, err = version.MatchVersionedFile(mask, group.names, folder)
			if err != nil {
				return nil, err
			}
		}
		pair.index, _, _, err = version.MatchVersionedFile(mask+"i", group.names, folder)
		if err != nil {
			return nil, err
		}
		if pair.data != "" || pair.index != "" {
			pairs[r] = pair
		}
	}
	scan := make([]kviPair, 0, len(pairs))
	visible := make(map[string]bool, len(files))
	for _, file := range files {
		path := file.Fullpath()
		if !strings.HasSuffix(path, ".kv") {
			continue
		}
		visible[path] = true
		r := kviRange{file.StartRootNum() / step, file.EndRootNum() / step}
		scan = append(scan, kviPair{data: path, index: pairs[r].index, visible: true})
	}
	ranges := slices.SortedFunc(maps.Keys(pairs), func(a, b kviRange) int {
		return cmp.Or(cmp.Compare(a.from, b.from), cmp.Compare(b.to, a.to))
	})
	var dataEnd, pairedEnd uint64
	var gaps []error
	for _, r := range ranges {
		if r.to <= pairedEnd {
			continue
		}
		pair := pairs[r]
		if pair.data != "" {
			if r.from > dataEnd && (dataEnd != 0 || slices.Contains(kv.StateDomains, domain)) {
				gaps = append(gaps, fmt.Errorf("a gap in %s files: missing steps [%d,%d)", domain, dataEnd, r.from))
			}
			dataEnd = max(dataEnd, r.to)
			if pair.index != "" {
				pairedEnd = r.to
			}
		}
		if !visible[pair.data] {
			scan = append(scan, pair)
		}
	}
	return scan, errors.Join(gaps...)
}

// CheckKvis checks all kvi index files for a domain sequentially (one file at a time),
// parallelizing the lookup work inside each file.
func CheckKvis(ctx context.Context, tx kv.TemporalTx, domain kv.Domain, checkType Check, sc SamplerCfg, cache *IntegrityCache, failFast bool, logger log.Logger) error {
	start := time.Now()
	aggTx := state.AggTx(tx)
	files := aggTx.Files(domain)
	pairs, pairErr := kviFilePairs(aggTx.Dirs().SnapDomain, domain, files, aggTx.StepSize())
	var setupErr error
	if err := errors.Join(aggTx.AssertFilesGap(), pairErr); err != nil {
		setupErr = fmt.Errorf("%w: %w", ErrIntegrity, err)
		if failFast {
			return setupErr
		}
		logger.Warn(setupErr.Error())
	}
	if sc.SampleRatio != 1 {
		cache = nil
	}
	cacheCheck := string(checkType) + ".offsets.v3"
	kvCompression := statecfg.Schema.GetDomainCfg(domain).Compression
	var eg *errgroup.Group
	if failFast {
		// if 1 goroutine fails, fail others
		eg, ctx = errgroup.WithContext(ctx)
	} else {
		eg = &errgroup.Group{}
	}
	if dbg.EnvBool("CHECK_KVIS_SEQUENTIAL", true) {
		eg.SetLimit(1)
	}

	type workItem struct {
		kviPair
		passed bool
		fps    []fileFingerprint // nil when cache is disabled
	}
	var works []workItem
	for _, pair := range pairs {
		var err error
		var fps []fileFingerprint
		switch {
		case pair.index == "":
			err = fmt.Errorf("%w: kvi not found for %s", ErrIntegrity, pair.data)
		case pair.data == "":
			err = fmt.Errorf("%w: kv not found for %s", ErrIntegrity, pair.index)
		case cache != nil && pair.visible:
			fps, err = fingerprintsOf(pair.data, pair.index)
			if err == nil && cache.has(cacheCheck, fps) {
				logger.Info("skipping (cache hit)", "kv", filepath.Base(pair.data))
				continue
			}
		}
		if err != nil {
			if failFast {
				return err
			}
			logger.Warn(err.Error())
			if setupErr == nil {
				setupErr = err
			}
			if pair.data == "" || pair.index == "" {
				continue
			}
		}
		works = append(works, workItem{kviPair: pair, fps: fps})
	}

	var keyCount atomic.Uint64
	for i := range works {
		w := &works[i]
		eg.Go(func() error {
			keys, err := CheckKvi(ctx, w.index, w.data, kvCompression, sc, failFast, logger)
			if err == nil {
				keyCount.Add(keys)
				w.passed = true
				return nil
			}
			if !w.visible && !errors.Is(err, ErrIntegrity) && ctx.Err() == nil {
				err = fmt.Errorf("%w: %w", ErrIntegrity, err)
			}
			logger.Warn(err.Error())
			return err
		})
	}
	err := eg.Wait()
	for _, w := range works {
		if w.passed && w.fps != nil {
			cache.add(cacheCheck, w.fps)
		}
	}
	if setupErr != nil {
		return errors.Join(setupErr, err)
	}
	if err != nil {
		return err
	}
	logger.Info("[integrity] "+string(checkType), "dur", time.Since(start), "files", len(pairs), "keys", keyCount.Load())
	return nil
}

type kviWorkItem struct {
	key    []byte
	offset uint64
}

func CheckKvi(ctx context.Context, kviPath string, kvPath string, kvCompression seg.FileCompression, sc SamplerCfg, failFast bool, logger log.Logger) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	kviFileName := filepath.Base(kviPath)
	kvFileName := filepath.Base(kvPath)
	logger.Info("[integrity] CommitmentKvi", "kvi", kviFileName, "kv", kvFileName)
	start := time.Now()
	kvi, err := recsplit.OpenIndex(kviPath)
	if err != nil {
		return 0, err
	}
	defer kvi.Close()
	kvDecompressor, err := seg.NewDecompressor(kvPath)
	if err != nil {
		return 0, err
	}
	defer kvDecompressor.Close()
	kvReader := seg.NewReader(kvDecompressor.MakeGetter(), kvCompression)

	if kvReader.Count()%2 != 0 {
		return 0, fmt.Errorf("%w: odd word count %d in %s", ErrIntegrity, kvReader.Count(), kvFileName)
	}
	var firstErr error
	kvKeyCount := uint64(kvReader.Count()) / 2
	if kvKeyCount != kvi.KeyCount() {
		firstErr = fmt.Errorf("%w: kv key count %d != kvi key count %d in %s", ErrIntegrity, kvKeyCount, kvi.KeyCount(), kviFileName)
		if failFast {
			return 0, firstErr
		}
		logger.Warn(firstErr.Error())
		if kvi.Empty() {
			return 0, firstErr
		}
	}

	trace := logger.Enabled(ctx, log.LvlTrace)
	checkOne := func(kviReader *recsplit.IndexReader, work kviWorkItem) error {
		if trace {
			logger.Trace("[integrity] CommitmentKvi", "key", hex.EncodeToString(work.key), "offset", work.offset, "kvi", kviFileName)
		}
		kviOffset, found := kviReader.TwoLayerLookup(work.key)
		if !found {
			return fmt.Errorf("%w: key %x not found in %s", ErrIntegrity, work.key, kviFileName)
		}
		if kviOffset != work.offset {
			return fmt.Errorf("%w: key %x offset mismatch %d != %d in %s", ErrIntegrity, work.key, work.offset, kviOffset, kviFileName)
		}
		return nil
	}

	var keyCount uint64
	eg, ctx := errgroup.WithContext(ctx)
	numWorkers := estimate.AlmostAllCPUs()
	workCh := make(chan kviWorkItem, numWorkers*4)

	for range numWorkers {
		eg.Go(func() (lookupErr error) {
			kviReader := kvi.Reader()
			defer kviReader.Close()
			defer func() {
				if recovered := recover(); recovered != nil {
					lookupErr = fmt.Errorf("%w: looking up key in %s: %v", ErrIntegrity, kviFileName, recovered)
				}
			}()
			for {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case work, ok := <-workCh:
					if !ok {
						return lookupErr
					}
					if err := checkOne(kviReader, work); err != nil {
						if failFast {
							return err
						}
						logger.Warn(err.Error())
						if lookupErr == nil {
							lookupErr = err
						}
					}
				}
			}
		})
	}

	// Producer: scan kv file, emit sampled (key, offset) pairs to workers.
	// Unsampled entries use Skip() for both key and value to avoid decompressing key bytes.
	eg.Go(func() (scanErr error) {
		defer close(workCh)
		sampler := sc.NewSampler()
		logTicker := time.NewTicker(30 * time.Second)
		defer logTicker.Stop()
		var keyBuf []byte
		var keyOffset uint64 // byte offset of the current key in the bitstream
		defer func() {
			if recovered := recover(); recovered != nil {
				scanErr = fmt.Errorf("%w: reading %s at key offset %d: %v", ErrIntegrity, kvFileName, keyOffset, recovered)
			}
		}()
		for kvReader.HasNext() {
			if keyCount == kvKeyCount {
				return fmt.Errorf("%w: extra data after %d pairs in %s", ErrIntegrity, keyCount, kvFileName)
			}
			// Skip path is hot (full-skip mode loops over every key); amortize the ctx check.
			if keyCount%100000 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			skip := sampler.CanSkip()
			if skip {
				kvReader.Skip()
			} else {
				if size := kvReader.PeekSize(); size < 0 || size > commitment.MaxCompactKeyLen {
					return fmt.Errorf("%w: unreadable key of size %d at offset %d in %s (index %s)", ErrIntegrity, size, keyOffset, kvFileName, kviFileName)
				}
				keyBuf, _ = kvReader.Next(keyBuf[:0])
			}
			if !kvReader.HasNext() {
				return fmt.Errorf("%w: missing value at key offset %d in %s", ErrIntegrity, keyOffset, kvFileName)
			}
			offset := keyOffset
			keyOffset, _ = kvReader.Skip()
			if keyOffset > uint64(kvReader.Size()) {
				return fmt.Errorf("%w: truncated value at key offset %d in %s", ErrIntegrity, offset, kvFileName)
			}
			keyCount++
			if skip {
				continue
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case workCh <- kviWorkItem{key: bytes.Clone(keyBuf), offset: offset}:
			}

			select {
			case <-logTicker.C:
				at := fmt.Sprintf("%d/%d", keyCount, kvi.KeyCount())
				percent := fmt.Sprintf("%.1f%%", float64(keyCount)/float64(kvi.KeyCount())*100)
				rate := float64(keyCount) / time.Since(start).Seconds()
				eta := time.Duration(float64(kvi.KeyCount()-keyCount)/rate) * time.Second
				logger.Info("[integrity] CommitmentKvi", "at", at, "p", percent, "k/s", rate, "eta", eta, "kvi", kviFileName)
			default:
			}
		}
		if keyCount != kvKeyCount {
			return fmt.Errorf("%w: read %d of %d pairs in %s", ErrIntegrity, keyCount, kvKeyCount, kvFileName)
		}
		return nil
	})

	if err := eg.Wait(); err != nil {
		return keyCount, err
	}
	duration := time.Since(start)
	rate := float64(keyCount) / duration.Seconds()
	logger.Info("[integrity] CommitmentKvi", "dur", duration, "keys", keyCount, "k/s", rate, "kvi", kviFileName, "kv", kvFileName)
	return keyCount, firstErr
}
