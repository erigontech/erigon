// Copyright 2021 The Erigon Authors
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

package seg

import (
	"bytes"
	"context"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/erigontech/erigon/common/log/v3"
)

func TestCountRepeats(t *testing.T) {
	require.Zero(t, countRepeats(nil, nil, 8))
	positions := []int32{63, 32, 1, 64, 31, 0, 39}
	for _, size := range []int{67, 4064, 4065} {
		scratch := make([]int32, size)
		for i := range scratch {
			scratch[i] = -1
		}
		require.Equal(t, 4, countRepeats(positions, scratch, 8))
		require.Equal(t, 2, countRepeats(positions, scratch, 33))
		require.Equal(t, 7, countRepeats(positions, scratch, 1))
	}
	sortedPositions := []int32{0, 1, 31, 32, 39, 63, 64}
	scratch := make([]int32, 4064)
	require.Equal(t, 4, countRepeats(sortedPositions, scratch, 8))
	require.Equal(t, []int32{63, 32, 1, 64, 31, 0, 39}, positions)
}

func TestCompressLongCommonPrefix(t *testing.T) {
	data := make([]byte, 256)
	for i := range data {
		data[i] = byte(i)
	}
	word := testWord{data: data, compressed: true}
	assertSameOutputEveryWorkerCount(t, []testWord{word, word}, 0x8d851d9d, 1, 4)
}

func TestCompressEmptyDict(t *testing.T) {
	logger := log.New()
	tmpDir := t.TempDir()
	file := filepath.Join(tmpDir, "compressed")
	cfg := DefaultCfg
	cfg.MinPatternScore = 100
	c, err := NewCompressor(t.Context(), t.Name(), file, tmpDir, cfg, log.LvlDebug, logger)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	if err = c.AddWord([]byte("word")); err != nil {
		t.Fatal(err)
	}
	if err = c.Compress(); err != nil {
		t.Fatal(err)
	}
	var d *Decompressor
	if d, err = NewDecompressor(file); err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	g := d.MakeGetter()
	if !g.HasNext() {
		t.Fatalf("expected a word")
	}
	word, _ := g.Next(nil)
	if string(word) != "word" {
		t.Fatalf("expeced word, got (hex) %x", word)
	}
	if g.HasNext() {
		t.Fatalf("not expecting anything else")
	}
	if cs := checksum(file); cs != 2900861311 {
		t.Errorf("result file hash changed, %d", cs)
	}
}

// nolint
func checksum(file string) uint32 {
	hasher := crc32.NewIEEE()
	f, err := os.Open(file)
	if err != nil {
		panic(err)
	}
	defer f.Close()
	if _, err := io.Copy(hasher, f); err != nil {
		panic(err)
	}
	return hasher.Sum32()
}

func prepareDict(t testing.TB, multiplier int, keys int) *Decompressor {
	return prepareDictMetadata(t, multiplier, false, nil, keys)
}

func prepareDictMetadata(t testing.TB, multiplier int, hasMetadata bool, metadata []byte, keys int) *Decompressor {
	t.Helper()
	logger := log.New()
	tmpDir := t.TempDir()
	file := filepath.Join(tmpDir, "compressed")
	cfg := DefaultCfg
	cfg.MinPatternScore = 1
	cfg.Workers = 2
	cfg.ExpectMetadata = hasMetadata
	c, err := NewCompressor(t.Context(), t.Name(), file, tmpDir, cfg, log.LvlDebug, logger)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	k := bytes.Repeat([]byte("long"), multiplier)
	v := bytes.Repeat([]byte("word"), multiplier)
	for i := range keys {
		if err = c.AddWord(nil); err != nil {
			panic(err)
		}
		if err = c.AddWord(k); err != nil {
			t.Fatal(err)
		}
		if err = c.AddWord(v); err != nil {
			t.Fatal(err)
		}
		if err = c.AddWord(bytes.Repeat(fmt.Appendf(nil, "%d longlongword %d", i, i), multiplier)); err != nil {
			t.Fatal(err)
		}
	}
	if hasMetadata {
		c.SetMetadata(metadata)
	}
	if err = c.Compress(); err != nil {
		t.Fatal(err)
	}
	var d *Decompressor
	if d, err = NewDecompressorWithMetadata(file, hasMetadata); err != nil {
		t.Fatal(err)
	}
	return d
}

func TestCompressDict1(t *testing.T) {
	t.Run("100_words", func(t *testing.T) {
		d := prepareDict(t, 1, 100)
		defer d.Close()
		g := d.MakeGetter()
		i := 0
		g.Reset(0)
		for g.HasNext() {
			// next word is `nil`
			require.False(t, g.MatchPrefix([]byte("long")))
			require.True(t, g.MatchPrefix([]byte("")))
			require.True(t, g.MatchPrefix([]byte{}))

			word, _ := g.Next(nil)
			require.NotNil(t, word)
			require.Empty(t, word)

			// next word is `long`
			require.True(t, g.MatchPrefix([]byte("long")))
			require.False(t, g.MatchPrefix([]byte("longlong")))
			require.False(t, g.MatchPrefix([]byte("wordnotmatch")))
			require.False(t, g.MatchPrefix([]byte("longnotmatch")))
			require.True(t, g.MatchPrefix([]byte{}))

			_, _ = g.Next(nil)

			// next word is `word`
			require.False(t, g.MatchPrefix([]byte("long")))
			require.False(t, g.MatchPrefix([]byte("longlong")))
			require.True(t, g.MatchPrefix([]byte("word")))
			require.True(t, g.MatchPrefix([]byte("")))
			require.True(t, g.MatchPrefix(nil))
			require.False(t, g.MatchPrefix([]byte("wordnotmatch")))
			require.False(t, g.MatchPrefix([]byte("longnotmatch")))

			_, _ = g.Next(nil)

			// next word is `longlongword %d`
			expectPrefix := fmt.Sprintf("%d long", i)

			require.True(t, g.MatchPrefix(fmt.Appendf(nil, "%d", i)))
			require.True(t, g.MatchPrefix([]byte(expectPrefix)))
			require.True(t, g.MatchPrefix([]byte(expectPrefix+"long")))
			require.True(t, g.MatchPrefix([]byte(expectPrefix+"longword ")))
			require.False(t, g.MatchPrefix([]byte("wordnotmatch")))
			require.False(t, g.MatchPrefix([]byte("longnotmatch")))
			require.True(t, g.MatchPrefix([]byte{}))

			savePos := g.dataP
			word, nextPos := g.Next(nil)
			expected := fmt.Sprintf("%d longlongword %d", i, i)
			g.Reset(savePos)
			require.Equal(t, 0, g.MatchCmp([]byte(expected)))
			g.Reset(nextPos)
			if string(word) != expected {
				t.Errorf("expected %s, got (hex) [%s]", expected, word)
			}
			i++
		}

		if cs := checksum(d.filePath); cs != 3613725886 {
			// it's ok if hash changed, but need re-generate all existing snapshot hashes
			// in https://github.com/erigontech/erigon-snapshot
			t.Errorf("result file hash changed, %d", cs)
		}
	})
}

func TestCompressDictCmp(t *testing.T) {
	d := prepareDict(t, 1, 100)
	defer d.Close()
	g := d.MakeGetter()
	i := 0
	g.Reset(0)
	for g.HasNext() {
		// next word is `nil`
		savePos := g.dataP
		require.Equal(t, 1, g.MatchCmp([]byte("long")))
		require.Equal(t, 0, g.MatchCmp([]byte(""))) // moves offset
		g.Reset(savePos)
		require.Equal(t, 0, g.MatchCmp([]byte{})) // moves offset
		g.Reset(savePos)

		word, _ := g.Next(nil)
		require.NotNil(t, word)
		require.Empty(t, word)

		// next word is `long`
		savePos = g.dataP
		require.Equal(t, 0, g.MatchCmp([]byte("long"))) // moves offset
		g.Reset(savePos)
		require.Equal(t, 1, g.MatchCmp([]byte("longlong")))
		require.Equal(t, 1, g.MatchCmp([]byte("wordnotmatch")))
		require.Equal(t, 1, g.MatchCmp([]byte("longnotmatch")))
		require.Equal(t, -1, g.MatchCmp([]byte{}))
		_, _ = g.Next(nil)

		// next word is `word`
		savePos = g.dataP
		require.Equal(t, -1, g.MatchCmp([]byte("long")))
		require.Equal(t, -1, g.MatchCmp([]byte("longlong")))
		require.Equal(t, 0, g.MatchCmp([]byte("word"))) // moves offset
		g.Reset(savePos)
		require.Equal(t, -1, g.MatchCmp([]byte("")))
		require.Equal(t, -1, g.MatchCmp(nil))
		require.Equal(t, 1, g.MatchCmp([]byte("wordnotmatch")))
		require.Equal(t, -1, g.MatchCmp([]byte("longnotmatch")))
		_, _ = g.Next(nil)

		// next word is `longlongword %d`
		expectPrefix := fmt.Sprintf("%d long", i)

		require.Equal(t, -1, g.MatchCmp(fmt.Appendf(nil, "%d", i)))
		require.Equal(t, -1, g.MatchCmp([]byte(expectPrefix)))
		require.Equal(t, -1, g.MatchCmp([]byte(expectPrefix+"long")))
		require.Equal(t, -1, g.MatchCmp([]byte(expectPrefix+"longword ")))
		require.Equal(t, 1, g.MatchCmp([]byte("wordnotmatch")))
		require.Equal(t, 1, g.MatchCmp([]byte("longnotmatch")))
		require.Equal(t, -1, g.MatchCmp([]byte{}))
		savePos = g.dataP
		word, nextPos := g.Next(nil)
		expected := fmt.Sprintf("%d longlongword %d", i, i)
		g.Reset(savePos)
		require.Equal(t, 0, g.MatchCmp([]byte(expected)))
		g.Reset(nextPos)
		if string(word) != expected {
			t.Errorf("expected %s, got (hex) [%s]", expected, word)
		}
		i++
	}

	if cs := checksum(d.filePath); cs != 3613725886 {
		// it's ok if hash changed, but need re-generate all existing snapshot hashes
		// in https://github.com/erigontech/erigon-snapshot
		t.Errorf("result file hash changed, %d", cs)
	}
}

func Test_CompressWithMetadata(t *testing.T) {
	metadata := []byte("lorem metadata ipsum")
	d := prepareDictMetadata(t, 1, true, metadata, 100)
	defer d.Close()
	require.Equal(t, metadata, d.GetMetadata())
	prefixLen := uint64(2 + 4 + len(metadata))
	if d.featureFlagBitmask.Has(PageLevelCompressionEnabled) {
		prefixLen++
	}
	require.Equal(t, prefixLen+d.wordsStart, d.wordsFileOffset)
	require.Equal(t, d.wordsFileOffset, d.MakeGetter().dataOffset)
	g := d.MakeGetter()
	i := 0
	g.Reset(0)
	for g.HasNext() {
		// next word is `nil`
		require.False(t, g.MatchPrefix([]byte("long")))
		require.True(t, g.MatchPrefix([]byte("")))
		require.True(t, g.MatchPrefix([]byte{}))

		word, _ := g.Next(nil)
		require.NotNil(t, word)
		require.Empty(t, word)

		// next word is `long`
		require.True(t, g.MatchPrefix([]byte("long")))
		require.False(t, g.MatchPrefix([]byte("longlong")))
		require.False(t, g.MatchPrefix([]byte("wordnotmatch")))
		require.False(t, g.MatchPrefix([]byte("longnotmatch")))
		require.True(t, g.MatchPrefix([]byte{}))

		_, _ = g.Next(nil)

		// next word is `word`
		require.False(t, g.MatchPrefix([]byte("long")))
		require.False(t, g.MatchPrefix([]byte("longlong")))
		require.True(t, g.MatchPrefix([]byte("word")))
		require.True(t, g.MatchPrefix([]byte("")))
		require.True(t, g.MatchPrefix(nil))
		require.False(t, g.MatchPrefix([]byte("wordnotmatch")))
		require.False(t, g.MatchPrefix([]byte("longnotmatch")))

		_, _ = g.Next(nil)

		// next word is `longlongword %d`
		expectPrefix := fmt.Sprintf("%d long", i)

		require.True(t, g.MatchPrefix(fmt.Appendf(nil, "%d", i)))
		require.True(t, g.MatchPrefix([]byte(expectPrefix)))
		require.True(t, g.MatchPrefix([]byte(expectPrefix+"long")))
		require.True(t, g.MatchPrefix([]byte(expectPrefix+"longword ")))
		require.False(t, g.MatchPrefix([]byte("wordnotmatch")))
		require.False(t, g.MatchPrefix([]byte("longnotmatch")))
		require.True(t, g.MatchPrefix([]byte{}))

		savePos := g.dataP
		word, nextPos := g.Next(nil)
		expected := fmt.Sprintf("%d longlongword %d", i, i)
		g.Reset(savePos)
		require.Equal(t, 0, g.MatchCmp([]byte(expected)))
		g.Reset(nextPos)
		if string(word) != expected {
			t.Errorf("expected %s, got (hex) [%s]", expected, word)
		}
		i++
	}
	if cs := checksum(d.filePath); cs != 4122484600 {
		t.Errorf("result file hash changed, %d", cs)
	}
}

func TestCompressorSameBasename(t *testing.T) {
	tmpDir := t.TempDir()
	first := filepath.Join(t.TempDir(), "same.seg")
	second := filepath.Join(t.TempDir(), "same.seg")
	a, err := NewCompressor(t.Context(), t.Name(), first, tmpDir, DefaultCfg, log.LvlTrace, log.New())
	require.NoError(t, err)
	defer a.Close()
	b, err := NewCompressor(t.Context(), t.Name(), second, tmpDir, DefaultCfg, log.LvlTrace, log.New())
	require.NoError(t, err)
	defer b.Close()

	require.NoError(t, b.AddUncompressedWord([]byte("B")))
	require.NoError(t, b.Compress())
	require.NoError(t, a.Compress())

	data, err := os.ReadFile(first)
	require.NoError(t, err)
	want := make([]byte, 34)
	want[0] = FileCompressionFormatV1
	require.Equal(t, want, data)
}

// TestCompressNoWordPatterns exercises the compressNoWordPatterns fast path, which is
// triggered when all words are added via AddUncompressedWord (noWordPatterns == true).
// Verifies that the output is a valid compressed file that round-trips correctly.
func TestCompressNoWordPatterns(t *testing.T) {
	logger := log.New()
	tmpDir := t.TempDir()
	file := filepath.Join(tmpDir, "compressed")
	c, err := NewCompressor(t.Context(), t.Name(), file, tmpDir, DefaultCfg, log.LvlDebug, logger)
	require.NoError(t, err)
	defer c.Close()

	// Build expected words: empty, short, varied-length — all via AddUncompressedWord.
	words := [][]byte{
		nil,
		[]byte("a"),
	}
	for i := range 100 {
		// Semantic: "empty word" means "found key with empty value". "nil" - means key was deleted - not encodable by compressor
		words = append(
			words,
			nil,
			[]byte{},

			fmt.Appendf(nil, "%d longlongword %d", i, i),
			bytes.Repeat([]byte("x"), i+1),
		)
	}

	for _, w := range words {
		require.NoError(t, c.AddUncompressedWord(w))
	}
	require.NoError(t, c.Compress())

	d, err := NewDecompressor(file)
	require.NoError(t, err)
	defer d.Close()

	require.EqualValues(t, len(words), d.Count())

	g := d.MakeGetter()
	for _, expected := range words {
		require.True(t, g.HasNext())
		got, _ := g.Next(nil)
		if expected == nil {
			require.Equal(t, []byte{}, got) // Semantic: "empty word" means "found key with empty value". "nil" - means key was deleted - not encodable by compressor
		} else {
			require.Equal(t, expected, got)
		}
	}
	require.False(t, g.HasNext())

	if cs := checksum(file); cs != 1879837905 {
		t.Errorf("fast-path output differs from main, checksum=%d", cs)
	}
}

// The number of superstring windows a file is split into is a property of the data, so it
// must not depend on SamplingFactor — sampling only selects which windows feed the dict.
func TestCompressSamplingCoversWholeFile(t *testing.T) {
	const word = "mykeyabc"
	const nWords = 5000

	windowCount := func(samplingFactor uint64) uint64 {
		logger := log.New()
		tmpDir := t.TempDir()
		file := filepath.Join(tmpDir, "compressed")
		cfg := DefaultCfg
		cfg.MinPatternScore = 1
		cfg.SamplingFactor = samplingFactor
		c, err := NewCompressor(t.Context(), t.Name(), file, tmpDir, cfg, log.LvlDebug, logger)
		require.NoError(t, err)
		defer c.Close()
		c.superstringLimit = 1000

		for range nWords {
			require.NoError(t, c.AddWord([]byte(word)))
		}
		count := c.superstringCount
		require.NoError(t, c.Compress())

		d, err := NewDecompressor(file)
		require.NoError(t, err)
		defer d.Close()
		require.EqualValues(t, nWords, d.Count())
		return count
	}

	full := windowCount(1)
	require.Greater(t, full, uint64(1))
	require.Equal(t, full, windowCount(4))
	require.Equal(t, full, windowCount(8))
}

// Close must reclaim the pattern workers NewCompressor started. A caller that
// gives up between NewCompressor and Compress leaks one goroutine per worker,
// each pinning its suffix-array buffers, for the lifetime of the parent context.
func TestCompressorCloseReleasesWorkers(t *testing.T) {
	logger := log.New()
	tmpDir := t.TempDir()
	c, err := NewCompressor(t.Context(), t.Name(), filepath.Join(tmpDir, "compressed"), tmpDir, DefaultCfg, log.LvlDebug, logger)
	require.NoError(t, err)
	require.NoError(t, c.AddWord([]byte("word")))

	c.Close()

	done := make(chan struct{})
	go func() {
		c.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Close() returned while pattern workers are still running")
	}
}

// newCompressorWithStoppedWorkers returns a compressor whose context is already cancelled and
// whose pattern workers have exited, so nothing reads the superstrings channel any more.
// It is not closed on test failure: Close would close the channel under a still-blocked sender.
func newCompressorWithStoppedWorkers(t *testing.T) *Compressor {
	t.Helper()
	tmpDir := t.TempDir()
	ctx, cancel := context.WithCancel(t.Context())
	cfg := DefaultCfg
	cfg.SamplingFactor = 1
	c, err := NewCompressor(ctx, t.Name(), filepath.Join(tmpDir, "compressed"), tmpDir, cfg, log.LvlDebug, log.New())
	require.NoError(t, err)
	t.Cleanup(func() {
		if !t.Failed() {
			c.Close()
		}
	})
	c.superstringLimit = 1000

	cancel()
	c.wg.Wait()
	return c
}

func requireReturnsWithin(t *testing.T, timeout time.Duration, f func() error) error {
	t.Helper()
	errCh := make(chan error, 1)
	go func() { errCh <- f() }()
	select {
	case err := <-errCh:
		return err
	case <-time.After(timeout):
		t.Fatal("blocked after context cancel")
		return nil
	}
}

func TestCompressorAddWordReturnsAfterCancel(t *testing.T) {
	c := newCompressorWithStoppedWorkers(t)
	word := bytes.Repeat([]byte{'a'}, 100)

	err := requireReturnsWithin(t, 10*time.Second, func() error {
		for range 2048 {
			if err := c.AddWord(word); err != nil {
				return err
			}
		}
		return nil
	})
	require.ErrorIs(t, err, context.Canceled)
}

func TestCompressorCompressReturnsAfterCancel(t *testing.T) {
	c := newCompressorWithStoppedWorkers(t)
	for len(c.superstrings) < cap(c.superstrings) {
		c.superstrings <- []uint16{1}
	}
	c.superstring = []uint16{1}

	err := requireReturnsWithin(t, 10*time.Second, c.Compress)
	require.ErrorIs(t, err, context.Canceled)
}

func TestParseFileCompression(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want FileCompression
	}{
		{"none", CompressNone},
		{"k", CompressKeys},
		{"v", CompressVals},
		{"kv", CompressKeys | CompressVals},
	} {
		got, err := ParseFileCompression(tc.in)
		require.NoError(t, err)
		require.Equalf(t, tc.want, got, "%q", tc.in)
	}
	_, err := ParseFileCompression("zstd")
	require.Error(t, err)
}

func TestCompressorProgressCountsEmptyWords(t *testing.T) {
	tmp := t.TempDir()
	c, err := NewCompressor(t.Context(), t.Name(), filepath.Join(tmp, "data.kv"), tmp, DefaultCfg, log.LvlTrace, log.New())
	require.NoError(t, err)
	defer c.Close()
	words := [][]byte{[]byte("key"), nil, []byte("other"), []byte("value")}
	for _, word := range words {
		require.NoError(t, c.AddUncompressedWord(word))
	}
	var done uint64
	c.SetProgress(func(n uint64) { done += n })
	require.NoError(t, c.Compress())
	require.EqualValues(t, c.Count(), done, "successful compression must report every word, including empty values; done=%d total=%d", done, c.Count())
}

func TestCompressWithPatternCandidatesStopsWorkersOnCancel(t *testing.T) {
	tmpDir := t.TempDir()
	raw, err := NewRawWordsFile(filepath.Join(tmpDir, "raw"))
	require.NoError(t, err)
	defer raw.CloseAndRemove()
	for i := range 4096 {
		require.NoError(t, raw.Append(fmt.Appendf(nil, "word %d", i)))
	}
	require.NoError(t, raw.Flush())
	cf, err := os.Create(filepath.Join(tmpDir, "out"))
	require.NoError(t, err)
	defer cf.Close()

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	cfg := DefaultCfg
	cfg.Workers = 4
	running := goleak.IgnoreCurrent()
	err = compressWithPatternCandidates(ctx, false, cfg, t.Name(), filepath.Join(tmpDir, "seg"), cf, raw, &DictionaryBuilder{}, log.LvlDebug, log.New(), nil)
	require.ErrorIs(t, err, context.Canceled)
	goleak.VerifyNone(t, running)
}
