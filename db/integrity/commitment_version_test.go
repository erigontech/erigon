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
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/recsplit"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/commitment/commitmentdb"
)

type fakeVisibleFile struct {
	path                 string
	startTxNum, endTxNum uint64
	version              version.Version
}

func writeKvi(t *testing.T, path string, enums bool, items ...kviWorkItem) {
	t.Helper()
	logger := log.New()
	salt := uint32(1)
	idx, err := recsplit.NewRecSplit(recsplit.RecSplitArgs{
		KeyCount: len(items), Enums: enums, BucketSize: 10, LeafSize: 8, Salt: &salt,
		TmpDir: t.TempDir(), IndexFile: path + "i",
	}, logger)
	require.NoError(t, err)
	defer idx.Close()
	for _, item := range items {
		require.NoError(t, idx.AddKey(item.key, item.offset))
	}
	require.NoError(t, idx.Build(t.Context()))
}

func TestCheckKviEnumOffsets(t *testing.T) {
	comp := statecfg.Schema.CommitmentDomain.Compression
	sc := SamplerCfg{SampleRatio: 1}
	t.Run("valid", func(t *testing.T) {
		path := writeCommitmentRecords(t, []byte("a"), []byte("one"), []byte("b"), []byte("two"))
		d, err := seg.NewDecompressor(path)
		require.NoError(t, err)
		r := seg.NewReader(d.MakeGetter(), comp)
		r.Skip()
		second, _ := r.Skip()
		d.Close()
		require.Greater(t, second, uint64(1))
		writeKvi(t, path, true, kviWorkItem{[]byte("a"), 0}, kviWorkItem{[]byte("b"), second})
		count, err := CheckKvi(t.Context(), path+"i", path, comp, sc, true, log.New())
		require.NoError(t, err)
		require.Equal(t, uint64(2), count)
	})
	t.Run("wrong first offset", func(t *testing.T) {
		path := writeCommitmentRecords(t, []byte("a"), []byte("one"))
		writeKvi(t, path, true, kviWorkItem{[]byte("a"), 1})
		_, err := CheckKvi(t.Context(), path+"i", path, comp, sc, false, log.New())
		require.ErrorIs(t, err, ErrIntegrity)
		require.ErrorContains(t, err, "offset mismatch")
	})
}

func TestCheckKviKeySize(t *testing.T) {
	comp := statecfg.Schema.CommitmentDomain.Compression
	sc := SamplerCfg{SampleRatio: 1}
	writePair := func(size int) string {
		t.Helper()
		key := make([]byte, size)
		path := writeCommitmentRecords(t, key, []byte("one"))
		writeKvi(t, path, false, kviWorkItem{key, 0})
		return path
	}
	valid := writePair(commitment.MaxCompactKeyLen)
	path := writePair(commitment.MaxCompactKeyLen + 1)
	for _, failFast := range []bool{false, true} {
		count, err := CheckKvi(t.Context(), valid+"i", valid, comp, sc, failFast, log.New())
		require.NoError(t, err)
		require.Equal(t, uint64(1), count)
	}
	checkOversized := func(t *testing.T) {
		for _, failFast := range []bool{false, true} {
			count, err := CheckKvi(t.Context(), path+"i", path, comp, sc, failFast, log.New())
			require.ErrorIs(t, err, ErrIntegrity)
			require.ErrorContains(t, err, "unreadable key of size 66")
			require.Zero(t, count)
		}
	}
	t.Run("oversized", checkOversized)
	sc.SampleRatio = 0
	t.Run("skipped oversized", checkOversized)
	sc.SampleRatio = 1

	d, err := seg.NewDecompressor(path)
	require.NoError(t, err)
	r := seg.NewReader(d.MakeGetter(), comp)
	end, _ := r.Skip()
	cut := d.Size() - int64(r.Size()) + int64(end) - 1
	d.Close()
	require.NoError(t, os.Truncate(path, cut))
	t.Run("truncated oversized", checkOversized)
}

func TestCheckKviRejectsWrongOffsets(t *testing.T) {
	path := writeCommitmentRecords(t, []byte("a"), []byte("one"), []byte("b"), []byte("two"))
	writeKvi(t, path, false, kviWorkItem{[]byte("a"), 0}, kviWorkItem{[]byte("b"), 2})
	logger := log.New()
	sc := SamplerCfg{SampleRatio: 1}
	_, err := CheckKvi(t.Context(), path+"i", path, statecfg.Schema.CommitmentDomain.Compression, sc, true, logger)
	require.ErrorIs(t, err, ErrIntegrity)
	require.ErrorContains(t, err, "offset mismatch")

	sc.SampleRatio = 0
	_, err = CheckKvi(t.Context(), path+"i", path, statecfg.Schema.CommitmentDomain.Compression, sc, true, logger)
	require.NoError(t, err)
}

func TestCheckKviContinuesAfterMismatch(t *testing.T) {
	previous := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(previous)
	path := writeCommitmentRecords(t, []byte("a"), []byte("one"), []byte("b"), []byte("two"))
	writeKvi(t, path, false, kviWorkItem{[]byte("a"), 1}, kviWorkItem{[]byte("b"), 2})
	logger := log.New()
	var logs bytes.Buffer
	logger.SetHandler(log.SyncHandler(log.StreamHandler(&logs, log.LogfmtFormat())))
	_, err := CheckKvi(t.Context(), path+"i", path, statecfg.Schema.CommitmentDomain.Compression, SamplerCfg{SampleRatio: 1}, false, logger)
	require.ErrorIs(t, err, ErrIntegrity)
	require.Contains(t, logs.String(), "key 61 offset mismatch")
	require.Contains(t, logs.String(), "key 62 offset mismatch")

	info, err := os.Stat(path)
	require.NoError(t, err)
	require.NoError(t, os.Truncate(path, info.Size()-1))
	_, err = CheckKvi(t.Context(), path+"i", path, statecfg.Schema.CommitmentDomain.Compression, SamplerCfg{SampleRatio: 1}, false, logger)
	require.ErrorContains(t, err, "truncated value")
	require.ErrorContains(t, err, "key 61 offset mismatch")
}

func TestCheckKviTruncatedData(t *testing.T) {
	path := writeCommitmentRecords(t, []byte("a"), []byte("one"), []byte("b"), []byte("two"))
	comp := statecfg.Schema.CommitmentDomain.Compression
	d, err := seg.NewDecompressor(path)
	require.NoError(t, err)
	r := seg.NewReader(d.MakeGetter(), comp)
	header := d.Size() - int64(r.Size())
	r.Skip()
	key, _ := r.Skip()
	value, _ := r.Skip()
	size := d.Size()
	d.Close()

	writeKvi(t, path, false, kviWorkItem{[]byte("a"), 0}, kviWorkItem{[]byte("b"), key})
	_, err = CheckKvi(t.Context(), path+"i", path, comp, SamplerCfg{SampleRatio: 1}, true, log.New())
	require.NoError(t, err)

	for _, tc := range []struct {
		name string
		end  int64
	}{
		{"short value", size - 1},
		{"missing value", header + int64(value)},
		{"short key", header + int64(value) - 1},
		{"missing pair", header + int64(key)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, os.Truncate(path, tc.end))
			for _, ratio := range []float64{0, 1} {
				for _, failFast := range []bool{true, false} {
					_, err := CheckKvi(t.Context(), path+"i", path, comp, SamplerCfg{SampleRatio: ratio}, failFast, log.New())
					require.ErrorIs(t, err, ErrIntegrity, "ratio %g failFast %t", ratio, failFast)
				}
			}
		})
	}
}

func TestCheckKviPositionOverflow(t *testing.T) {
	for _, tc := range []struct {
		name       string
		terminator uint64
		length     uint64
	}{
		{"valid", 0, 2},
		{"terminator", 1 << 32, 2},
		{"length", 0, 1<<32 + 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "v2.1-commitment.0-1.kv")
			var positions []byte
			for _, code := range []uint64{tc.terminator, 1, tc.length, 1<<32 - 1} {
				positions = binary.AppendUvarint(append(positions, 2), code)
			}
			data := binary.BigEndian.AppendUint64(nil, 2)
			data = binary.BigEndian.AppendUint64(data, 1)
			data = binary.BigEndian.AppendUint64(data, 0)
			data = binary.BigEndian.AppendUint64(data, uint64(len(positions)))
			data = append(data, positions...)
			data = append(data, 1, 'a', 2)
			require.NoError(t, os.WriteFile(path, data, 0o600))
			writeKvi(t, path, false, kviWorkItem{[]byte("a"), 0})
			for _, ratio := range []float64{0, 1} {
				for _, fast := range []bool{false, true} {
					t.Run(fmt.Sprintf("ratio=%g/fast=%t", ratio, fast), func(t *testing.T) {
						count, err := CheckKvi(t.Context(), path+"i", path, seg.CompressKeys, SamplerCfg{SampleRatio: ratio}, fast, log.New())
						if tc.name == "valid" {
							require.NoError(t, err)
							require.Equal(t, uint64(1), count)
						} else {
							require.ErrorIs(t, err, ErrIntegrity)
							require.ErrorContains(t, err, "position")
							require.Zero(t, count)
						}
					})
				}
			}
		})
	}
}

func TestCheckKviPatternLength(t *testing.T) {
	for _, pattern := range []string{"a", "ab"} {
		path := filepath.Join(t.TempDir(), "v2.1-commitment.0-1.kv")
		data := binary.BigEndian.AppendUint64(nil, 2)
		data = binary.BigEndian.AppendUint64(data, 1)
		data = binary.BigEndian.AppendUint64(data, uint64(len(pattern)+2))
		data = append(data, 0, byte(len(pattern)))
		data = append(data, pattern...)
		data = binary.BigEndian.AppendUint64(data, 6)
		data = append(data, 1, 0, 2, 1, 2, 2, 7, 1)
		require.NoError(t, os.WriteFile(path, data, 0o600))
		writeKvi(t, path, false, kviWorkItem{[]byte("a"), 0})
		for _, ratio := range []float64{0, 1} {
			for _, failFast := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/ratio=%g/failFast=%t", pattern, ratio, failFast), func(t *testing.T) {
					count, err := CheckKvi(t.Context(), path+"i", path, seg.CompressKeys, SamplerCfg{SampleRatio: ratio}, failFast, log.New())
					if pattern == "a" {
						require.NoError(t, err)
						require.Equal(t, uint64(1), count)
					} else {
						require.ErrorIs(t, err, ErrIntegrity)
						require.Zero(t, count)
					}
				})
			}
		}
	}
}

func TestCheckKviPatternOverlap(t *testing.T) {
	for _, tc := range []struct {
		pattern string
		key     string
		valid   bool
	}{
		{"aa", "aaa", true},
		{"ab", "aab", false},
	} {
		path := filepath.Join(t.TempDir(), "v2.1-commitment.0-1.kv")
		data := binary.BigEndian.AppendUint64(nil, 2)
		data = binary.BigEndian.AppendUint64(data, 1)
		data = binary.BigEndian.AppendUint64(data, 4)
		data = append(data, 0, 2)
		data = append(data, tc.pattern...)
		data = binary.BigEndian.AppendUint64(data, 8)
		data = append(data, 2, 0, 2, 1, 2, 2, 2, 4, 27, 2)
		require.NoError(t, os.WriteFile(path, data, 0o600))
		key := []byte(tc.key)
		writeKvi(t, path, false, kviWorkItem{key, 0})
		d, err := seg.NewDecompressor(path)
		require.NoError(t, err)
		require.Equal(t, tc.valid, d.MakeGetter().MatchCmp(key) == 0)
		d.Close()
		for _, ratio := range []float64{0, 1} {
			for _, failFast := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/ratio=%g/fast=%t", tc.pattern, ratio, failFast), func(t *testing.T) {
					count, err := CheckKvi(t.Context(), path+"i", path, seg.CompressKeys, SamplerCfg{SampleRatio: ratio}, failFast, log.New())
					if tc.valid {
						require.NoError(t, err)
						require.Equal(t, uint64(1), count)
					} else {
						require.ErrorIs(t, err, ErrIntegrity)
						require.Zero(t, count)
					}
				})
			}
		}
	}
}

func TestCheckKviValueTerminator(t *testing.T) {
	path := writeCommitmentRecords(t, []byte("a"), []byte("b"))
	writeKvi(t, path, false, kviWorkItem{[]byte("a"), 0})
	count, err := CheckKvi(t.Context(), path+"i", path, seg.CompressKeys, SamplerCfg{SampleRatio: 1}, true, log.New())
	require.NoError(t, err)
	require.Equal(t, uint64(1), count)

	data, err := os.ReadFile(path)
	require.NoError(t, err)
	data[len(data)-2] ^= 2
	require.NoError(t, os.WriteFile(path, data, 0o600))
	for _, ratio := range []float64{0, 1} {
		for _, failFast := range []bool{false, true} {
			t.Run(fmt.Sprintf("ratio=%g/failFast=%t", ratio, failFast), func(t *testing.T) {
				got, scanErr := CheckKvi(t.Context(), path+"i", path, seg.CompressKeys, SamplerCfg{SampleRatio: ratio}, failFast, log.New())
				require.ErrorIs(t, scanErr, ErrIntegrity)
				require.ErrorContains(t, scanErr, "terminator")
				require.Zero(t, got)
			})
		}
	}
}

func TestCheckKviNonAdvancingPair(t *testing.T) {
	path := filepath.Join(t.TempDir(), "v2.1-commitment.0-1.kv")
	data := binary.BigEndian.AppendUint64(nil, 2)
	data = binary.BigEndian.AppendUint64(data, 2)
	data = binary.BigEndian.AppendUint64(data, 0)
	data = binary.BigEndian.AppendUint64(data, 2)
	data = append(data, 0, 1, 0)
	require.NoError(t, os.WriteFile(path, data, 0o600))
	writeKvi(t, path, false, kviWorkItem{nil, 0})
	for _, ratio := range []float64{0, 1} {
		for _, failFast := range []bool{false, true} {
			t.Run(fmt.Sprintf("ratio=%g/failFast=%t", ratio, failFast), func(t *testing.T) {
				count, err := CheckKvi(t.Context(), path+"i", path, seg.CompressKeys, SamplerCfg{SampleRatio: ratio}, failFast, log.New())
				require.ErrorIs(t, err, ErrIntegrity)
				require.Zero(t, count)
				require.ErrorContains(t, err, "did not advance")
			})
		}
	}
}

func TestCheckKviInvalidSkipLengths(t *testing.T) {
	positions := []byte{5, 0, 5, 5, 4, 4, 3, 3, 2, 2, 1, 1}
	header := make([]byte, 32)
	binary.BigEndian.PutUint64(header, 2)
	binary.BigEndian.PutUint64(header[24:], uint64(len(positions)))
	for _, tc := range []struct {
		name  string
		words []byte
	}{
		{"key", []byte{0, 0, 1}},
		{"value", []byte{1, 0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "v2.1-commitment.0-1.kv")
			require.NoError(t, os.WriteFile(path, slices.Concat(header, positions, tc.words), 0o600))
			writeKvi(t, path, false, kviWorkItem{nil, 0})
			for _, ratio := range []float64{0, 1} {
				for _, failFast := range []bool{false, true} {
					t.Run(fmt.Sprintf("ratio=%g/failFast=%t", ratio, failFast), func(t *testing.T) {
						count, err := CheckKvi(t.Context(), path+"i", path, seg.CompressKeys, SamplerCfg{SampleRatio: ratio}, failFast, log.New())
						require.ErrorIs(t, err, ErrIntegrity)
						require.ErrorContains(t, err, "unreadable "+tc.name)
						require.Zero(t, count)
					})
				}
			}
		})
	}
}

func TestCheckKviCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := CheckKvi(ctx, "", "", statecfg.Schema.CommitmentDomain.Compression, SamplerCfg{SampleRatio: 1}, true, log.New())
	require.ErrorIs(t, err, context.Canceled)
}

func TestCheckKviEmptyIndex(t *testing.T) {
	path := writeCommitmentRecords(t, []byte("a"), []byte("one"))
	logger := log.New()
	writeKvi(t, path, false)

	orphan := writeCommitmentRecords(t, []byte("a"))
	for _, failFast := range []bool{true, false} {
		_, err := CheckKvi(t.Context(), path+"i", orphan, statecfg.Schema.CommitmentDomain.Compression, SamplerCfg{SampleRatio: 1}, failFast, logger)
		require.ErrorIs(t, err, ErrIntegrity)
		require.ErrorContains(t, err, "odd word count")
		_, err = CheckKvi(t.Context(), path+"i", path, statecfg.Schema.CommitmentDomain.Compression, SamplerCfg{SampleRatio: 1}, failFast, logger)
		require.ErrorContains(t, err, "kv key count 1 != kvi key count 0")
		require.ErrorIs(t, err, ErrIntegrity)
	}

	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, uint64(2), binary.BigEndian.Uint64(data[2:10]))
	clear(data[2:10])
	require.NoError(t, os.WriteFile(path, data, 0o600))
	for _, ratio := range []float64{0, 1} {
		count, err := CheckKvi(t.Context(), path+"i", path, statecfg.Schema.CommitmentDomain.Compression, SamplerCfg{SampleRatio: ratio}, true, logger)
		require.ErrorIs(t, err, ErrIntegrity)
		require.Zero(t, count)
	}
}

func (f fakeVisibleFile) Fullpath() string         { return f.path }
func (f fakeVisibleFile) StartRootNum() uint64     { return f.startTxNum }
func (f fakeVisibleFile) EndRootNum() uint64       { return f.endTxNum }
func (f fakeVisibleFile) Version() version.Version { return f.version }

// accountBranch builds a single-cell BranchData carrying one account-addr key: touchMap=afterMap=1,
// fieldBits=FieldAccountAddr(2), then uvarint(len)+addr. A 20-byte addr is plain; a shorter one is a
// shortened (offset) reference.
func accountBranch(addr []byte) []byte {
	b := []byte{0, 1, 0, 1, 0x02}
	var n [binary.MaxVarintLen64]byte
	c := binary.PutUvarint(n[:], uint64(len(addr)))
	b = append(b, n[:c]...)
	return append(b, addr...)
}

// writeCommitmentKV writes a tiny commitment .kv (state record + one account branch) with the
// commitment domain's compression. referencedContent => the branch carries a shortened key.
func writeCommitmentKV(t *testing.T, referencedContent bool) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "v2.1-commitment.0-2.kv")
	comp, err := seg.NewCompressor(t.Context(), "test", path, t.TempDir(), seg.DefaultCfg, log.LvlDebug, log.New())
	require.NoError(t, err)
	w := seg.NewWriter(comp, statecfg.Schema.GetDomainCfg(kv.CommitmentDomain).Compression)

	_, err = w.Write(commitmentdb.KeyCommitmentState)
	require.NoError(t, err)
	_, err = w.Write([]byte("state-blob"))
	require.NoError(t, err)

	addr := make([]byte, length.Addr) // plain 20-byte account key
	if referencedContent {
		addr = []byte{0x81, 0x02} // shortened (varint offset) key
	}
	_, err = w.Write([]byte("\x01"))
	require.NoError(t, err)
	_, err = w.Write(accountBranch(addr))
	require.NoError(t, err)

	require.NoError(t, comp.Compress())
	comp.Close()
	return path
}

// TestCommitmentFileReferencing pins that the integrity referencing decision is taken from a FULL
// content scan of the file, independent of the file's version stamp — so it catches a file whose
// version says plain (v2.1 below) yet whose content carries shortened keys.
func TestCommitmentFileReferencing(t *testing.T) {
	t.Run("referenced content is referencing even when version says plain", func(t *testing.T) {
		f := fakeVisibleFile{path: writeCommitmentKV(t, true), endTxNum: 20, version: version.V2_1}
		require.True(t, commitmentFileReferencing(f))
	})
	t.Run("plain content is not referencing even when version says referenced", func(t *testing.T) {
		f := fakeVisibleFile{path: writeCommitmentKV(t, false), endTxNum: 20, version: version.V2_0}
		require.False(t, commitmentFileReferencing(f))
	})
}
