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
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/recsplit"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/execution/commitment/commitmentdb"
)

type fakeVisibleFile struct {
	path                 string
	startTxNum, endTxNum uint64
	version              version.Version
}

func writeTwoKeyIndex(t *testing.T, path string, firstOffset, secondOffset uint64) {
	t.Helper()
	logger := log.New()
	salt := uint32(1)
	idx, err := recsplit.NewRecSplit(recsplit.RecSplitArgs{
		KeyCount: 2, BucketSize: 10, LeafSize: 8, Salt: &salt,
		TmpDir: t.TempDir(), IndexFile: path + "i",
	}, logger)
	require.NoError(t, err)
	defer idx.Close()
	require.NoError(t, idx.AddKey([]byte("a"), firstOffset))
	require.NoError(t, idx.AddKey([]byte("b"), secondOffset))
	require.NoError(t, idx.Build(t.Context()))
}

func TestCheckKviRejectsWrongOffsets(t *testing.T) {
	path := writeCommitmentRecords(t, []byte("a"), []byte("one"), []byte("b"), []byte("two"))
	writeTwoKeyIndex(t, path, 0, 2)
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
	writeTwoKeyIndex(t, path, 1, 2)
	logger := log.New()
	var logs bytes.Buffer
	logger.SetHandler(log.SyncHandler(log.StreamHandler(&logs, log.LogfmtFormat())))
	_, err := CheckKvi(t.Context(), path+"i", path, statecfg.Schema.CommitmentDomain.Compression, SamplerCfg{SampleRatio: 1}, false, logger)
	require.ErrorIs(t, err, ErrIntegrity)
	require.Contains(t, logs.String(), "key 61 offset mismatch")
	require.Contains(t, logs.String(), "key 62 offset mismatch")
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

	writeTwoKeyIndex(t, path, 0, key)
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

func TestCheckKviCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := CheckKvi(ctx, "", "", statecfg.Schema.CommitmentDomain.Compression, SamplerCfg{SampleRatio: 1}, true, log.New())
	require.ErrorIs(t, err, context.Canceled)
}

func TestCheckKviEmptyIndex(t *testing.T) {
	path := writeCommitmentRecords(t, []byte("a"), []byte("one"))
	logger := log.New()
	salt := uint32(1)
	idx, err := recsplit.NewRecSplit(recsplit.RecSplitArgs{
		BucketSize: 10, LeafSize: 8, Salt: &salt,
		TmpDir: t.TempDir(), IndexFile: path + "i",
	}, logger)
	require.NoError(t, err)
	defer idx.Close()
	require.NoError(t, idx.Build(t.Context()))

	orphan := writeCommitmentRecords(t, []byte("a"))
	for _, failFast := range []bool{true, false} {
		_, err = CheckKvi(t.Context(), path+"i", orphan, statecfg.Schema.CommitmentDomain.Compression, SamplerCfg{SampleRatio: 1}, failFast, logger)
		require.ErrorIs(t, err, ErrIntegrity)
		require.ErrorContains(t, err, "odd word count")
		_, err = CheckKvi(t.Context(), path+"i", path, statecfg.Schema.CommitmentDomain.Compression, SamplerCfg{SampleRatio: 1}, failFast, logger)
		require.ErrorContains(t, err, "kv key count 1 != kvi key count 0")
		if !failFast {
			require.ErrorIs(t, err, ErrIntegrity)
		}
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
