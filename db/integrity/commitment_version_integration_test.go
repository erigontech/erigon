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

package integrity_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/downloader"
	"github.com/erigontech/erigon/db/integrity"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/temporal"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/recsplit"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func TestCheckKvisFileGap(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	for _, tc := range []struct {
		name    string
		missing int
	}{
		{"first", 1},
		{"second", 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, db, files := buildCacheCheckDB(t, false, 70)
			require.GreaterOrEqual(t, len(files), 4)
			agg := db.(state.HasAgg).Agg().(*state.Aggregator)
			agg.CloseFilesNoReopen()
			path := files[tc.missing]
			require.NoError(t, os.Rename(path, path+".old"))
			require.NoError(t, agg.ReloadFiles())

			logger := log.New()
			var logs bytes.Buffer
			logger.SetHandler(log.SyncHandler(log.StreamHandler(&logs, log.LogfmtFormat())))
			for _, failFast := range []bool{false, true} {
				logs.Reset()
				err := integrity.CheckCommitmentKvi(t.Context(), integrity.SamplerCfg{SampleRatio: 1}, db, nil, failFast, logger)
				require.ErrorIs(t, err, integrity.ErrIntegrity)
				require.ErrorContains(t, err, "a gap in files")
				require.Equal(t, !failFast && tc.missing == 3, strings.Contains(logs.String(), "kvi="+filepath.Base(files[1])))
			}
		})
	}
}

func TestCheckKvisIgnoresUnpublishedFiles(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	for _, name := range []string{"v2.2-commitment.0-8.kv", "v2.1-commitment.0-8.kvi", "backup-commitment.7-9.kvi"} {
		t.Run(name, func(t *testing.T) {
			dirs, db, files := buildCacheCheckDB(t, false, 70)
			agg := db.(state.HasAgg).Agg().(*state.Aggregator)
			agg.CloseFilesNoReopen()
			src := files[0]
			if strings.HasSuffix(name, ".kvi") {
				src = files[1]
			}
			buf, err := os.ReadFile(src)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(dirs.SnapDomain, name), buf, 0o600))
			require.NoError(t, agg.ReloadFiles())
			for _, failFast := range []bool{false, true} {
				err = integrity.CheckCommitmentKvi(t.Context(), integrity.SamplerCfg{SampleRatio: 1}, db, nil, failFast, log.New())
				require.NoError(t, err)
			}
		})
	}
}

func TestCheckKvisPinnedIndex(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	for _, badPinned := range []bool{true, false} {
		t.Run(fmt.Sprintf("badPinned=%t", badPinned), func(t *testing.T) {
			dirs, db, files := buildCacheCheckDB(t, false, 40)
			require.Len(t, files, 2)
			agg := db.(state.HasAgg).Agg().(*state.Aggregator)
			agg.CloseFilesNoReopen()
			newer := files[1]
			pinned := filepath.Join(dirs.SnapDomain, "v2.0-commitment.0-4.kvi")
			buf, err := os.ReadFile(newer)
			require.NoError(t, err)
			require.NoError(t, dir.RemoveFile(newer))
			pinnedData := bytes.Clone(buf)
			const firstOffset = 8 + 8 + 1
			if badPinned {
				pinnedData[firstOffset] ^= 1
			} else {
				buf[firstOffset] ^= 1
			}
			require.NoError(t, os.WriteFile(pinned, pinnedData, 0o600))
			require.NoError(t, agg.ReloadFiles())
			require.NoError(t, os.WriteFile(newer, buf, 0o600))

			buildTorrents(t, dirs.Snap, []string{files[0], pinned, newer})
			logger := log.New()
			var logs bytes.Buffer
			logger.SetHandler(log.SyncHandler(log.StreamHandler(&logs, log.LogfmtFormat())))
			cache, err := integrity.PrepareIntegrityCache(t.Context(), filepath.Join(t.TempDir(), "integrity.cache"), dirs.Snap, true, logger)
			require.NoError(t, err)
			for _, failFast := range []bool{false, true} {
				logs.Reset()
				err = integrity.CheckCommitmentKvi(t.Context(), integrity.SamplerCfg{SampleRatio: 1}, db, cache, failFast, logger)
				if badPinned {
					require.ErrorIs(t, err, integrity.ErrIntegrity)
					require.ErrorContains(t, err, "offset mismatch")
					require.ErrorContains(t, err, filepath.Base(pinned))
				} else {
					require.NoError(t, err)
				}
				require.NotContains(t, logs.String(), filepath.Base(newer))
			}
			require.Equal(t, !badPinned, strings.Contains(logs.String(), "skipping (cache hit)"))
		})
	}
}

func TestCheckKvisChangedIndex(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	for _, replace := range []bool{true, false} {
		t.Run(fmt.Sprintf("replace=%t", replace), func(t *testing.T) {
			dirs, db, files := buildCacheCheckDB(t, false, 40)
			require.Len(t, files, 2)
			buildTorrents(t, dirs.Snap, files)
			logger := log.New()
			cache, err := integrity.PrepareIntegrityCache(t.Context(), filepath.Join(t.TempDir(), "integrity.cache"), dirs.Snap, true, logger)
			require.NoError(t, err)
			sc := integrity.SamplerCfg{SampleRatio: 1}
			require.NoError(t, integrity.CheckCommitmentKvi(t.Context(), sc, db, cache, true, logger))

			agg := db.(state.HasAgg).Agg().(*state.Aggregator)
			agg.CloseFilesNoReopen()
			info, err := os.Stat(files[1])
			require.NoError(t, err)
			data, err := os.ReadFile(files[1])
			require.NoError(t, err)
			const firstOffset = 8 + 8 + 1
			data[firstOffset] ^= 1
			mtime := info.ModTime()
			if replace {
				require.NoError(t, os.Rename(files[1], files[1]+".old"))
			} else {
				mtime = mtime.Add(-time.Hour)
			}
			require.NoError(t, os.WriteFile(files[1], data, 0o600))
			require.NoError(t, os.Chtimes(files[1], mtime, mtime))
			require.NoError(t, agg.ReloadFiles())
			for _, failFast := range []bool{false, true} {
				t.Run(fmt.Sprintf("failFast=%t", failFast), func(t *testing.T) {
					scanErr := integrity.CheckCommitmentKvi(t.Context(), sc, db, cache, failFast, logger)
					require.ErrorContains(t, scanErr, "offset mismatch")
				})
			}
		})
	}
}

func TestCheckKvisStaleReaders(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	for part, name := range []string{"data", "index"} {
		t.Run(name, func(t *testing.T) {
			dirs, db, files := buildCacheCheckDB(t, false, 40)
			require.Len(t, files, 2)
			buildTorrents(t, dirs.Snap, files)
			logger := log.New()
			path := filepath.Join(t.TempDir(), "integrity.cache")
			sc := integrity.SamplerCfg{SampleRatio: 1}
			cache, err := integrity.PrepareIntegrityCache(t.Context(), path, dirs.Snap, true, logger)
			require.NoError(t, err)
			require.NoError(t, integrity.CheckCommitmentKvi(t.Context(), sc, db, cache, true, logger))
			require.NoError(t, cache.Save())

			info, err := os.Stat(files[part])
			require.NoError(t, err)
			changed := info.ModTime().Add(-time.Hour)
			require.NoError(t, os.Chtimes(files[part], changed, changed))
			cache, err = integrity.PrepareIntegrityCache(t.Context(), path, dirs.Snap, true, logger)
			require.NoError(t, err)
			coldPath := path + ".cold"
			cold, err := integrity.PrepareIntegrityCache(t.Context(), coldPath, dirs.Snap, true, logger)
			require.NoError(t, err)
			for i, c := range []*integrity.IntegrityCache{nil, cold, cache} {
				for _, failFast := range []bool{false, true} {
					t.Run(fmt.Sprintf("%s/fast=%t", []string{"disabled", "cold", "warm"}[i], failFast), func(t *testing.T) {
						scanErr := integrity.CheckCommitmentKvi(t.Context(), sc, db, c, failFast, logger)
						require.ErrorIs(t, scanErr, integrity.ErrIntegrity)
						require.ErrorContains(t, scanErr, filepath.Base(files[part]))
					})
				}
			}
			require.NoError(t, cold.Save())
			require.NoFileExists(t, coldPath)
			agg := db.(state.HasAgg).Agg().(*state.Aggregator)
			require.NoError(t, agg.ReloadFiles())
			require.NoError(t, integrity.CheckCommitmentKvi(t.Context(), sc, db, cache, true, logger))
		})
	}
}

func TestCheckKvisChangedDuringScan(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	for part, name := range []string{"data", "index"} {
		for _, cached := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/cache=%t", name, cached), func(t *testing.T) {
				dirs, db, files := buildCacheCheckDB(t, false, 40)
				require.Len(t, files, 2)
				path := files[part]
				info, err := os.Stat(path)
				require.NoError(t, err)
				var cache *integrity.IntegrityCache
				cachePath := filepath.Join(t.TempDir(), "integrity.cache")
				if cached {
					buildTorrents(t, dirs.Snap, files)
					cache, err = integrity.PrepareIntegrityCache(t.Context(), cachePath, dirs.Snap, true, log.New())
					require.NoError(t, err)
				}
				for _, failFast := range []bool{false, true} {
					t.Run(fmt.Sprintf("fast=%t", failFast), func(t *testing.T) {
						mtime := info.ModTime()
						require.NoError(t, os.Chtimes(path, mtime, mtime))
						var changed bool
						var touchErr error
						logger := log.New()
						logger.SetHandler(log.SyncHandler(log.FilterHandler(func(r *log.Record) bool {
							if !changed && r.Lvl == log.LvlTrace && r.Msg == "[integrity] CommitmentKvi" {
								changed = true
								touchErr = os.Chtimes(path, mtime, mtime.Add(-time.Hour))
							}
							return false
						}, log.StreamHandler(io.Discard, log.LogfmtFormat()))))
						scanErr := integrity.CheckCommitmentKvi(t.Context(), integrity.SamplerCfg{SampleRatio: 1}, db, cache, failFast, logger)
						require.True(t, changed)
						require.NoError(t, touchErr)
						require.ErrorIs(t, scanErr, integrity.ErrIntegrity)
						require.ErrorContains(t, scanErr, filepath.Base(path))
					})
				}
				if cached {
					require.NoError(t, cache.Save())
					require.NoFileExists(t, cachePath)
				}
			})
		}
	}
}

func TestCheckKvisUnreadableKey(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	dirs, db, files := buildCacheCheckDB(t, false, 70)
	agg := db.(state.HasAgg).Agg().(*state.Aggregator)
	agg.CloseFilesNoReopen()

	logger := log.New()
	comp, err := seg.NewCompressor(t.Context(), "test", files[0], t.TempDir(), seg.DefaultCfg, log.LvlDebug, logger)
	require.NoError(t, err)
	require.NoError(t, comp.AddWord(nil))
	require.NoError(t, comp.AddUncompressedWord(nil))
	require.NoError(t, comp.Compress())
	comp.Close()

	salt := uint32(1)
	idx, err := recsplit.NewRecSplit(recsplit.RecSplitArgs{
		KeyCount: 1, BucketSize: 10, LeafSize: 8, Salt: &salt,
		TmpDir: t.TempDir(), IndexFile: files[1],
	}, logger)
	require.NoError(t, err)
	require.NoError(t, idx.AddKey(nil, 0))
	require.NoError(t, idx.Build(t.Context()))
	idx.Close()

	_, err = integrity.CheckKvi(t.Context(), files[1], files[0], statecfg.Schema.CommitmentDomain.Compression, integrity.SamplerCfg{SampleRatio: 1}, true, logger)
	require.NoError(t, err)
	data, err := os.ReadFile(files[0])
	require.NoError(t, err)
	data[len(data)-2] ^= 1
	require.NoError(t, os.WriteFile(files[0], data, 0o600))
	require.NoError(t, agg.ReloadFiles())
	assertKviCacheAfterFailure(t, dirs, db, files)
}

func TestCheckKvisDamagedIndex(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	dirs, db, files := buildCacheCheckDB(t, false, 70)
	require.GreaterOrEqual(t, len(files), 4)
	agg := db.(state.HasAgg).Agg().(*state.Aggregator)
	agg.CloseFilesNoReopen()
	path := files[1]
	idx, err := recsplit.OpenIndex(path)
	require.NoError(t, err)
	total, _, ef, rice, _, _ := idx.Sizes()
	idx.Close()
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	const doubleEFHeader = 5 * 8
	end := total - ef - doubleEFHeader
	require.Positive(t, rice)
	clear(data[end-rice : end])
	require.NoError(t, os.WriteFile(path, data, 0o600))
	require.NoError(t, agg.ReloadFiles())
	assertKviCacheAfterFailure(t, dirs, db, files)
}

func TestCheckKvisMissingTorrent(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	dirs, db, files := buildCacheCheckDB(t, false, 70)
	require.GreaterOrEqual(t, len(files), 6)
	buildTorrents(t, dirs.Snap, files[1:2])
	buildTorrents(t, dirs.Snap, files[3:])
	logger := log.New()
	var logs bytes.Buffer
	logger.SetHandler(log.SyncHandler(log.StreamHandler(&logs, log.LogfmtFormat())))
	cache, err := integrity.PrepareIntegrityCache(t.Context(), filepath.Join(t.TempDir(), "integrity.cache"), dirs.Snap, true, logger)
	require.NoError(t, err)
	for _, failFast := range []bool{true, false, false} {
		logs.Reset()
		err = integrity.CheckCommitmentKvi(t.Context(), integrity.SamplerCfg{SampleRatio: 1}, db, cache, failFast, logger)
		require.ErrorIs(t, err, os.ErrNotExist)
		require.ErrorContains(t, err, filepath.Base(files[0]))
		if failFast {
			require.NotContains(t, logs.String(), "kvi=")
		} else {
			require.ErrorContains(t, err, filepath.Base(files[2]))
			require.Contains(t, logs.String(), "kvi="+filepath.Base(files[1]))
		}
	}
	require.Equal(t, len(files)/2-2, strings.Count(logs.String(), "skipping (cache hit)"))
}

func TestCheckKvisUsesOnlyVerifiedCacheEntries(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	dirs, db, files := buildCacheCheckDB(t, false, 80)
	buildTorrents(t, dirs.Snap, files)
	logger := log.New()
	var logBuffer bytes.Buffer
	logger.SetHandler(log.SyncHandler(log.StreamHandler(&logBuffer, log.LogfmtFormat())))

	cachePath := filepath.Join(t.TempDir(), "integrity.cache")
	cache, err := integrity.PrepareIntegrityCache(t.Context(), cachePath, dirs.Snap, true, logger)
	require.NoError(t, err)
	for _, ratio := range []float64{0, 0.5, 1} {
		logBuffer.Reset()
		sc := integrity.SamplerCfg{SampleRatio: ratio}
		require.NoError(t, integrity.CheckCommitmentKvi(t.Context(), sc, db, cache, true, logger))
		require.NotContains(t, logBuffer.String(), "skipping (cache hit)")
	}
	require.NoError(t, cache.Save())

	logBuffer.Reset()
	require.NoError(t, integrity.CheckCommitmentKvi(t.Context(), integrity.SamplerCfg{SampleRatio: 1}, db, cache, true, logger))
	require.Contains(t, logBuffer.String(), "skipping (cache hit)")

	coldCache, err := integrity.LoadIntegrityCache(cachePath)
	require.NoError(t, err)
	logBuffer.Reset()
	require.NoError(t, integrity.CheckCommitmentKvi(t.Context(), integrity.SamplerCfg{SampleRatio: 1}, db, coldCache, true, logger))
	require.NotContains(t, logBuffer.String(), "skipping (cache hit)")

	saved, err := os.ReadFile(cachePath)
	require.NoError(t, err)
	_, entries, _ := bytes.Cut(saved, []byte("\n"))
	current, _, ok := bytes.Cut(entries, []byte("\t"))
	require.True(t, ok)
	for _, key := range []string{"CommitmentKvi", "CommitmentKvi.offsets"} {
		legacy := bytes.ReplaceAll(saved, current, []byte(key))
		require.Contains(t, string(legacy), key+"\t")
		require.NoError(t, os.WriteFile(cachePath, legacy, 0o600))
		legacyCache, loadErr := integrity.PrepareIntegrityCache(t.Context(), cachePath, dirs.Snap, true, logger)
		require.NoError(t, loadErr)
		logBuffer.Reset()
		require.NoError(t, integrity.CheckCommitmentKvi(t.Context(), integrity.SamplerCfg{SampleRatio: 1}, db, legacyCache, true, logger))
		require.NotContains(t, logBuffer.String(), "skipping (cache hit)", key)
	}
}

func TestCheckKvisCachesSuccessfulFiles(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	dirs, db, files := buildCacheCheckDB(t, false, 70)
	require.GreaterOrEqual(t, len(files), 4)
	agg := db.(state.HasAgg).Agg().(*state.Aggregator)
	agg.CloseFilesNoReopen()
	index, err := os.ReadFile(files[len(files)-1])
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(files[1], index, 0o600))
	require.NoError(t, agg.ReloadFiles())
	assertKviCacheAfterFailure(t, dirs, db, files)
}

func assertKviCacheAfterFailure(t *testing.T, dirs datadir.Dirs, db kv.TemporalRoDB, files []string) {
	t.Helper()
	buildTorrents(t, dirs.Snap, files)
	logger := log.New()
	var logBuffer bytes.Buffer
	logger.SetHandler(log.SyncHandler(log.StreamHandler(&logBuffer, log.LogfmtFormat())))
	cache, err := integrity.PrepareIntegrityCache(t.Context(), filepath.Join(t.TempDir(), "integrity.cache"), dirs.Snap, true, logger)
	require.NoError(t, err)
	for _, failFast := range []bool{true, false, false} {
		logBuffer.Reset()
		err = integrity.CheckCommitmentKvi(t.Context(), integrity.SamplerCfg{SampleRatio: 1}, db, cache, failFast, logger)
		require.ErrorIs(t, err, integrity.ErrIntegrity)
		require.ErrorContains(t, err, filepath.Base(files[1]))
	}
	require.Equal(t, len(files)/2-1, strings.Count(logBuffer.String(), "skipping (cache hit)"))
}

func TestCheckCommitmentKvDerefUsesOnlyVerifiedCacheEntries(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	dirs, db, files := buildCacheCheckDB(t, true, 80)
	buildTorrents(t, dirs.Snap, files)
	logger := log.New()
	var logBuffer bytes.Buffer
	logger.SetHandler(log.SyncHandler(log.StreamHandler(&logBuffer, log.LogfmtFormat())))

	cachePath := filepath.Join(t.TempDir(), "integrity.cache")
	cache, err := integrity.PrepareIntegrityCache(t.Context(), cachePath, dirs.Snap, true, logger)
	require.NoError(t, err)
	require.NoError(t, integrity.CheckCommitmentKvDeref(t.Context(), db, cache, true, logger))
	require.NoError(t, cache.Save())

	logBuffer.Reset()
	require.NoError(t, integrity.CheckCommitmentKvDeref(t.Context(), db, cache, true, logger))
	require.Contains(t, logBuffer.String(), "skipping (cache hit)")

	coldCache, err := integrity.LoadIntegrityCache(cachePath)
	require.NoError(t, err)
	logBuffer.Reset()
	require.NoError(t, integrity.CheckCommitmentKvDeref(t.Context(), db, coldCache, true, logger))
	require.NotContains(t, logBuffer.String(), "skipping (cache hit)")
}

func buildCacheCheckDB(t *testing.T, referencesInCommitmentBranches bool, txs uint64) (datadir.Dirs, kv.TemporalRoDB, []string) {
	t.Helper()
	const stepSize = uint64(10)
	dirs := datadir.New(t.TempDir())
	db := temporaltest.NewTestDB(t, dirs, temporaltest.WithStepSize(stepSize))
	agg := db.(state.HasAgg).Agg().(*state.Aggregator)
	agg.ForTestReferencesInCommitmentBranches(kv.CommitmentDomain, referencesInCommitmentBranches)
	writeAndBuild(t, t.Context(), db, agg, txs)
	require.NoError(t, agg.MergeLoop(t.Context()))
	db = reopenAgg(t, db, agg, dirs, stepSize, log.New())

	tx, err := db.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	aggTx := state.AggTx(tx)
	defer aggTx.Close()
	files := make([]string, 0)
	for _, file := range aggTx.Files(kv.CommitmentDomain) {
		if !strings.HasSuffix(file.Fullpath(), ".kv") {
			continue
		}
		files = append(files, file.Fullpath())
		if !referencesInCommitmentBranches {
			kviPath, err := version.ReplaceVersionWithMask(file.Fullpath())
			require.NoError(t, err)
			kviPath = strings.TrimSuffix(kviPath, ".kv") + ".kvi"
			kviPath, _, ok, err := version.FindFilesWithVersionsByPattern(kviPath)
			require.NoError(t, err)
			require.True(t, ok)
			files = append(files, kviPath)
		}
		if referencesInCommitmentBranches {
			for _, domain := range []kv.Domain{kv.AccountsDomain, kv.StorageDomain} {
				pattern, err := version.ReplaceVersionWithMask(file.Fullpath())
				require.NoError(t, err)
				pattern = strings.Replace(pattern, kv.CommitmentDomain.String(), domain.String(), 1)
				other, _, ok, err := version.FindFilesWithVersionsByPattern(pattern)
				require.NoError(t, err)
				require.True(t, ok)
				files = append(files, other)
			}
		}
	}
	require.NotEmpty(t, files)
	return dirs, db, files
}

func buildTorrents(t *testing.T, root string, files []string) {
	t.Helper()
	fs := downloader.NewAtomicTorrentFS(root)
	for _, file := range files {
		_, err := downloader.BuildTorrentIfNeed(t.Context(), file, root, fs)
		require.NoError(t, err)
	}
}

// TestCheckStateVerify_VersionRegimes builds two single-regime datadirs — one referenced and one
// plain, each with a merged commitment file whose range exceeds the referencing threshold — and
// asserts the regime-aware integrity checks pass on both. The regime is decided by the flag on
// WRITE and recovered from file content on read: with the flag on, the merged file must carry
// shortened keys (referenced); with it off it must be plain (read/verified directly, not as a
// referenced file with stale offsets).
func TestCheckStateVerify_VersionRegimes(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	t.Run("referenced", func(t *testing.T) {
		t.Parallel()
		runVersionRegimeCheck(t, true)
	})
	t.Run("plain", func(t *testing.T) {
		t.Parallel()
		runVersionRegimeCheck(t, false)
	})
}

func runVersionRegimeCheck(t *testing.T, referencesInCommitmentBranches bool) {
	t.Helper()
	logger := log.New()
	ctx := t.Context()
	const stepSize = uint64(10)
	const txs = 80 // 8 steps -> merge produces a >= threshold commitment file

	dirs := datadir.New(t.TempDir())
	db := temporaltest.NewTestDB(t, dirs, temporaltest.WithStepSize(stepSize))
	agg := db.(state.HasAgg).Agg().(*state.Aggregator)
	agg.ForTestReferencesInCommitmentBranches(kv.CommitmentDomain, referencesInCommitmentBranches)

	writeAndBuild(t, ctx, db, agg, txs)
	require.NoError(t, agg.MergeLoop(ctx))

	// Reopen so the commitment file's referenced regime is re-derived from the on-disk version,
	// exercising the version-based path independently of the in-memory flag used during merge.
	db = reopenAgg(t, db, agg, dirs, stepSize, logger)

	gotReferenced, gotSpan := largestCommitmentFile(t, ctx, db, stepSize)
	require.GreaterOrEqual(t, gotSpan, 2*stepSize, "expected a merged commitment file spanning >= 2 steps")
	require.Equal(t, referencesInCommitmentBranches, gotReferenced, "merged commitment file's version regime must match the write flag")

	require.NoError(t, integrity.CheckStateVerify(ctx, db, true /* failFast */, 0 /* fromStep */, logger))

	// CheckCommitmentKvDeref dereferences short keys and structurally validates each branch;
	// that validator needs real chain data, so it is asserted only for the plain regime, where
	// it must recognise the v2.1 file as plain and skip it (the version-aware skip under test).
	if !referencesInCommitmentBranches {
		require.NoError(t, integrity.CheckCommitmentKvDeref(ctx, db, nil /* cache */, true /* failFast */, logger))
	}
}

func writeAndBuild(t *testing.T, ctx context.Context, db kv.TemporalRwDB, agg *state.Aggregator, txs uint64) {
	t.Helper()
	tx, err := db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	domains, err := execctx.NewSharedDomains(ctx, tx, log.New(), execctx.WithParaTrieDB(db))
	require.NoError(t, err)
	defer domains.Close()

	rnd := rand.New(rand.NewSource(7))
	for txNum := uint64(1); txNum <= txs; txNum++ {
		addr := make([]byte, length.Addr)
		loc := make([]byte, length.Hash)
		rnd.Read(addr)
		rnd.Read(loc)

		acc := accounts.Account{Nonce: txNum, Balance: *uint256.NewInt(txNum * 1000), CodeHash: accounts.EmptyCodeHash}
		require.NoError(t, domains.DomainPut(kv.AccountsDomain, tx, addr, accounts.SerialiseV3(&acc), txNum, nil))

		storageKey := append(bytes.Clone(addr), loc...)
		require.NoError(t, domains.DomainPut(kv.StorageDomain, tx, storageKey, []byte{addr[0], loc[0]}, txNum, nil))

		_, err = domains.ComputeCommitment(ctx, tx, true, txNum, txNum, "test", nil)
		require.NoError(t, err)
	}

	require.NoError(t, domains.Flush(ctx, tx))
	require.NoError(t, tx.Commit())
	require.NoError(t, agg.BuildFiles(db, txs, collateAll))
}

func reopenAgg(t *testing.T, db kv.TemporalRwDB, agg *state.Aggregator, dirs datadir.Dirs, stepSize uint64, logger log.Logger) kv.TemporalRwDB {
	t.Helper()
	agg.Close()
	newAgg := state.NewTest(dirs).StepSize(stepSize).Logger(logger).MustOpen(t.Context())
	t.Cleanup(newAgg.Close)
	require.NoError(t, newAgg.OpenFolder(db))
	require.NoError(t, newAgg.BuildMissedAccessors(t.Context(), db, 1))
	newDB, err := temporal.New(db, newAgg, nil)
	require.NoError(t, err)
	return newDB
}

// largestCommitmentFile returns the version-derived referenced regime and txNum span of the
// widest-range commitment .kv file visible after reopen (the merged one).
func largestCommitmentFile(t *testing.T, ctx context.Context, db kv.TemporalRoDB, stepSize uint64) (bool, uint64) {
	t.Helper()
	tx, err := db.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	aggTx := state.AggTx(tx)
	defer aggTx.Close()

	var referenced bool
	var bestSpan uint64
	found := false
	for _, f := range aggTx.Files(kv.CommitmentDomain) {
		if !strings.HasSuffix(f.Fullpath(), ".kv") {
			continue
		}
		if span := f.EndRootNum() - f.StartRootNum(); span >= bestSpan {
			referenced, bestSpan, found = state.CommitmentBranchReferenced(f.Version(), stepSize, f.StartRootNum(), f.EndRootNum()), span, true
		}
	}
	require.True(t, found, "expected at least one commitment .kv file")
	return referenced, bestSpan
}
