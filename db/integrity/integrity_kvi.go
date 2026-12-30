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
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/estimate"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/recsplit"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/commitment"
)

// ErrIntegrity is useful to differentiate integrity errors from program errors.
var ErrIntegrity = errors.New("integrity error")

var ErrSkipped = errors.New("integrity check skipped")

// CheckKvis checks all kvi index files for a domain sequentially (one file at a time),
// parallelizing the lookup work inside each file.
func CheckKvis(ctx context.Context, tx kv.TemporalTx, domain kv.Domain, checkType Check, sc SamplerCfg, cache *IntegrityCache, failFast bool, logger log.Logger) error {
	start := time.Now()
	aggTx := state.AggTx(tx)
	files := aggTx.Files(domain)
	var setupErr error
	if err := aggTx.AssertFilesGap(); err != nil {
		setupErr = fmt.Errorf("%w: %w", ErrIntegrity, err)
		if failFast {
			return setupErr
		}
		logger.Warn(setupErr.Error())
	}
	if sc.SampleRatio != 1 {
		cache = nil
	}
	cacheCheck := string(checkType) + ".offsets-v2"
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
		data   *seg.Decompressor
		index  *recsplit.Index
		passed bool
		fps    []fileFingerprint // nil when cache is disabled
	}
	verified := func(w workItem) bool {
		return len(w.fps) == 2 && cache.matchesFile(w.fps[0], w.data) && cache.matchesFile(w.fps[1], w.index)
	}
	var works []workItem
	var fileCount int
	for _, file := range files {
		kvPath := file.Fullpath()
		if !strings.HasSuffix(kvPath, ".kv") {
			continue
		}
		fileCount++
		data, index := state.VisibleKviPair(file)
		var err error
		w := workItem{data: data, index: index}
		if index == nil {
			err = fmt.Errorf("%w: kvi not found for %s", ErrIntegrity, kvPath)
		} else if cache != nil {
			w.fps, err = fingerprintsOf(kvPath, index.FilePath())
			if err == nil && cache.has(cacheCheck, w.fps) && verified(w) {
				logger.Info("skipping (cache hit)", "kv", filepath.Base(kvPath))
				continue
			}
		}
		if err != nil {
			if failFast {
				return err
			}
			logger.Warn(err.Error())
			setupErr = errors.Join(setupErr, err)
			if index == nil {
				continue
			}
		}
		works = append(works, w)
	}

	var keyCount atomic.Uint64
	for i := range works {
		w := &works[i]
		eg.Go(func() error {
			keys, err := checkKvi(ctx, w.index, w.data, kvCompression, sc, failFast, logger)
			if err == nil {
				keyCount.Add(keys)
				w.passed = true
				return nil
			}
			logger.Warn(err.Error())
			return err
		})
	}
	scanErr := eg.Wait()
	for _, w := range works {
		if w.passed && verified(w) {
			cache.add(cacheCheck, w.fps)
		}
	}
	if err := errors.Join(setupErr, scanErr); err != nil {
		return err
	}
	logger.Info("[integrity] "+string(checkType), "dur", time.Since(start), "files", fileCount, "keys", keyCount.Load())
	return nil
}

type kviFile interface {
	FileName() string
	Size() int64
	ModTime() time.Time
	StatForIntegrity() (os.FileInfo, error)
}

func statKviFile(file kviFile) (os.FileInfo, error) {
	info, err := file.StatForIntegrity()
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrIntegrity, err)
	}
	if info.Size() != file.Size() || !info.ModTime().Equal(file.ModTime()) {
		return nil, fmt.Errorf("%w: %s changed since open", ErrIntegrity, file.FileName())
	}
	return info, nil
}

type kviWorkItem struct {
	key    []byte
	offset uint64
}

func CheckKvi(ctx context.Context, kviPath string, kvPath string, kvCompression seg.FileCompression, sc SamplerCfg, failFast bool, logger log.Logger) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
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
	return checkKvi(ctx, kvi, kvDecompressor, kvCompression, sc, failFast, logger)
}

func checkKvi(ctx context.Context, kvi *recsplit.Index, kvDecompressor *seg.Decompressor, kvCompression seg.FileCompression, sc SamplerCfg, failFast bool, logger log.Logger) (_ uint64, retErr error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	checkReaders := func() error {
		if _, err := statKviFile(kvDecompressor); err != nil {
			return err
		}
		_, err := statKviFile(kvi)
		return err
	}
	if err := checkReaders(); err != nil {
		return 0, err
	}
	defer func() {
		if err := checkReaders(); err != nil {
			retErr = errors.Join(retErr, err)
		}
	}()
	kviFileName, kvFileName := kvi.FileName(), kvDecompressor.FileName()
	logger.Info("[integrity] CommitmentKvi", "kvi", kviFileName, "kv", kvFileName)
	start := time.Now()
	kvReader := seg.NewReader(kvDecompressor.MakeGetter(), kvCompression)
	kvReader.EnableWordChecks()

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
			defer debug.SetPanicOnFault(debug.SetPanicOnFault(true))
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
	var readErr error
	eg.Go(func() (scanErr error) {
		defer close(workCh)
		defer debug.SetPanicOnFault(debug.SetPanicOnFault(true))
		sampler := sc.NewSampler()
		logTicker := time.NewTicker(30 * time.Second)
		defer logTicker.Stop()
		var keyBuf []byte
		var keyOffset uint64 // byte offset of the current key in the bitstream
		defer func() {
			if recovered := recover(); recovered != nil {
				scanErr = fmt.Errorf("%w: reading %s at key offset %d: %v", ErrIntegrity, kvFileName, keyOffset, recovered)
			}
			if !failFast {
				readErr, scanErr = scanErr, nil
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
			var keySize int
			if skip {
				_, keySize = kvReader.Skip()
			} else {
				keySize = kvReader.PeekSize()
			}
			if keySize < 0 || keySize > commitment.MaxCompactKeyLen {
				return fmt.Errorf("%w: unreadable key of size %d at offset %d in %s (index %s)", ErrIntegrity, keySize, keyOffset, kvFileName, kviFileName)
			}
			if !skip {
				keyBuf, _ = kvReader.Next(keyBuf[:0])
			}
			if !kvReader.HasNext() {
				return fmt.Errorf("%w: missing value at key offset %d in %s", ErrIntegrity, keyOffset, kvFileName)
			}
			offset := keyOffset
			var valueSize int
			keyOffset, valueSize = kvReader.Skip()
			if valueSize < 0 {
				return fmt.Errorf("%w: unreadable value of size %d at key offset %d in %s (index %s)", ErrIntegrity, valueSize, offset, kvFileName, kviFileName)
			}
			if keyOffset <= offset {
				return fmt.Errorf("%w: pair at offset %d in %s did not advance the reader", ErrIntegrity, offset, kvFileName)
			}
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

	lookupErr := eg.Wait()
	if err := errors.Join(lookupErr, readErr); err != nil {
		return keyCount, err
	}
	duration := time.Since(start)
	rate := float64(keyCount) / duration.Seconds()
	logger.Info("[integrity] CommitmentKvi", "dur", duration, "keys", keyCount, "k/s", rate, "kvi", kviFileName, "kv", kvFileName)
	return keyCount, firstErr
}
