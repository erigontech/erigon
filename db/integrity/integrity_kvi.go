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
	"path/filepath"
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

// Specific commitment-validation error classes. All wrap ErrIntegrity so
// `errors.Is(err, ErrIntegrity)` keeps working for the integrity tool's
// existing classifier. Callers (publisher / consumer validators) MUST
// branch on these explicitly — different classes warrant different
// handling (pause vs skip vs hard-fail vs quarantine).
//
// The validator strategy assumes three phases gated by what's loaded:
//
//	Phase A: read the file's KeyCommitmentState record. Always works
//	         (the file is on disk). Failures here → ErrCommitmentRecordInvalid.
//
//	Phase B: cross-check ProofRoot against header.Root for AtBlock.
//	         Always works under all prune modes — headers are kept
//	         back to zero (see db/snapshotsync/preverified_filter.go).
//	         Failures here → ErrCommitmentHeaderMismatch (real corruption)
//	         or ErrAnchorHeaderMissing (header not yet loaded).
//
//	Phase C: cross-check recorded TxNum against the block's txnum
//	         range. Requires the body for AtBlock — under minimal
//	         mode bodies < prune horizon are intentionally absent.
//	         Failures here → ErrCommitmentTxNumRange (real mismatch)
//	         or ErrAnchorBodyMissing (body unavailable).
//
// Callers map ErrAnchorBodyMissing to either skip-validate (file's
// anchor is in the pruned range — Phase C can never run) or pause
// (anchor is post-horizon, body is still downloading).
var (
	// ErrCommitmentRecordInvalid: the file's KeyCommitmentState record
	// couldn't be decoded, has empty rootHash, has txNum=0, or has
	// txNum outside the file's [startTxNum, endTxNum) range. Real
	// file corruption — quarantine.
	ErrCommitmentRecordInvalid = fmt.Errorf("%w: commitment record invalid", ErrIntegrity)

	// ErrCommitmentRangeMismatch: GetLatestFromFiles returned the
	// KeyCommitmentState record from a file whose [start,end) range
	// does NOT match the queried step range — the record came from a
	// wider, merged file. This is the merge-transition signature: the
	// small step file being validated has just been superseded by a
	// merge (its 'state' now lives in the merged file). Not corruption
	// — transient. Lifecycle callers pause; the stale step entry is
	// dropped by the next disk-reconcile sweep.
	ErrCommitmentRangeMismatch = fmt.Errorf("%w: commitment file range mismatch", ErrIntegrity)

	// ErrCommitmentDataAbsent: GetLatestFromFiles fell back to a file
	// BELOW the queried step, so the step's own data is not readable.
	// The opposite of a merge: nothing supersedes this step, its data
	// file is missing while its accessors may be present. Skipping it
	// leaves a hole every reader stops at, so callers must not treat
	// it as obsolete.
	ErrCommitmentDataAbsent = fmt.Errorf("%w: commitment step data absent", ErrIntegrity)

	// ErrAnchorHeaderMissing: header for the recorded AtBlock isn't
	// in the local BlockReader yet. Transient (the EL hasn't opened
	// the segment containing it) — caller should pause and retry.
	// Shouldn't happen at steady-state under any prune mode since
	// headers are kept for the full chain.
	ErrAnchorHeaderMissing = fmt.Errorf("%w: anchor header missing", ErrIntegrity)

	// ErrAnchorBodyMissing: body for the recorded AtBlock isn't
	// available. Under minimal mode (or any --prune.mode that prunes
	// bodies below a horizon) this is INTENTIONAL for blocks below
	// the horizon — callers should detect via prune.Mode + AtBlock
	// and skip Phase C with a logged warning. Above the horizon this
	// is transient — caller should pause.
	ErrAnchorBodyMissing = fmt.Errorf("%w: anchor body missing", ErrIntegrity)

	// ErrCommitmentHeaderMismatch: the file's ProofRoot doesn't
	// match the chain header's stateRoot for AtBlock. Real
	// corruption (or the file is from a fork) — quarantine.
	ErrCommitmentHeaderMismatch = fmt.Errorf("%w: ProofRoot != header.Root", ErrIntegrity)

	// ErrCommitmentTxNumRange: the recorded TxNum lies outside the
	// recorded AtBlock's [minTxNum, maxTxNum]. Means the (blockNum,
	// txNum) pair the file claims is internally inconsistent against
	// the canonical txnum index. Quarantine.
	ErrCommitmentTxNumRange = fmt.Errorf("%w: txNum outside AtBlock's txnum range", ErrIntegrity)

	// ErrCommitmentReplayMismatch: replaying the trie forward from a
	// partial-block (mid-block) commitment file's recorded txNum to
	// the end of AtBlock did NOT reproduce the canonical
	// header.StateRoot. The file's `KeyCommitmentState` (its recorded
	// root) may match canonical, but its interior BranchData entries
	// are inconsistent — the trie's unfold path reads the corrupt
	// children during downstream replay and diverges. Real corruption;
	// quarantine.
	//
	// For partial-block files VerifyCommitmentMatchesHeader cannot run
	// directly (the consensus anchor for the mid-block state itself
	// doesn't exist), but AtBlock's *end* has one. A correctly-built
	// file must reach it via forward replay.
	ErrCommitmentReplayMismatch = fmt.Errorf("%w: replay to AtBlock end != header.Root", ErrIntegrity)

	// ErrCommitmentReplayNoHistory: forward-replay verification cannot
	// run because the per-tx history records for the in-block tail
	// (txNum, BlockMaxTxNum] are not available locally. This is the
	// expected state under aggressive pruning (minimal mode) for files
	// anchored below the prune horizon — the file IS the canonical
	// snapshot of its step, but there's no way to verify trie
	// consistency without replaying touches, and the touches require
	// history we've intentionally dropped.
	//
	// Distinct from ErrCommitmentReplayMismatch: the file may or may
	// not be corrupt — we simply can't tell from here. Caller decides
	// whether to treat as informational (minimal mode) or as a hard
	// failure (archive mode where history is expected to be present).
	ErrCommitmentReplayNoHistory = fmt.Errorf("%w: replay history unavailable for in-block tail", ErrIntegrity)

	// ErrDomainFileSegInvalid: a state-domain .kv's accessor advertises
	// offsets past the .kv's on-disk end. A runtime Getter would
	// SIGSEGV inside runtime.memmove following those offsets — a fault
	// Go's defer/recover cannot catch. Caught pre-open by cross-checking
	// the accessor's max-offset against os.Stat on the .kv.
	ErrDomainFileSegInvalid = fmt.Errorf("%w: domain file seg invalid", ErrIntegrity)
)

// CheckKvis checks all kvi index files for a domain sequentially (one file at a time),
// parallelizing the lookup work inside each file.
func CheckKvis(ctx context.Context, tx kv.TemporalTx, domain kv.Domain, checkType Check, sc SamplerCfg, cache *IntegrityCache, failFast bool, logger log.Logger) error {
	start := time.Now()
	aggTx := state.AggTx(tx)
	files := aggTx.Files(domain)
	if sc.SampleRatio != 1 {
		cache = nil
	}
	cacheCheck := string(checkType) + ".offsets"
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
	var works []workItem
	var setupErr error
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
			if err == nil && cache.has(cacheCheck, w.fps) {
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
		if w.passed && w.fps != nil {
			cache.add(cacheCheck, w.fps)
		}
	}
	if err := errors.Join(setupErr, scanErr); err != nil {
		return err
	}
	logger.Info("[integrity] "+string(checkType), "dur", time.Since(start), "files", fileCount, "keys", keyCount.Load())
	return nil
}

type kviWorkItem struct {
	key    []byte
	offset uint64
}

func checkKvi(ctx context.Context, kvi *recsplit.Index, kvDecompressor *seg.Decompressor, kvCompression seg.FileCompression, sc SamplerCfg, failFast bool, logger log.Logger) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	kviFileName, kvFileName := kvi.FileName(), kvDecompressor.FileName()
	logger.Info("[integrity] CommitmentKvi", "kvi", kviFileName, "kv", kvFileName)
	start := time.Now()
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
		kviOffset, found := kviReader.Lookup(work.key)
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
	var readErr error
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
