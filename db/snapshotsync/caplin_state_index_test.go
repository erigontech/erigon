package snapshotsync

import (
	"bytes"
	"context"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/background"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/recsplit"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/snaptype"
)

func TestCaplinStateBuildMissingIndicesCompressed(t *testing.T) {
	dirs := newMergeTestDirs(t)
	info := snaptype.BalancesDump.FileInfo(dirs.SnapCaplin, 1_000, 2_000)
	path := filepath.Join(dirs.SnapCaplin, snaptype.BalancesDump.IdxFileNames(info.From, info.To)[0])
	logger := log.New()
	cfg := seg.DefaultCfg
	cfg.MinPatternScore = 1
	c, err := seg.NewCompressor(t.Context(), t.Name(), info.Path, dirs.Tmp, cfg, log.LvlDebug, logger)
	require.NoError(t, err)
	defer c.Close()
	for slot := info.From; slot < info.To-1; slot++ {
		var word []byte
		if slot%4 == 0 {
			word = binary.AppendUvarint([]byte("abcdefgh"), slot)
		}
		require.NoError(t, c.AddWord(word))
	}
	require.NoError(t, c.AddUncompressedWord(make([]byte, 64<<10)))
	require.NoError(t, c.Compress())

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, simpleIdx(ctx, info, 0, nil, dirs.Tmp, &background.Progress{}, log.LvlDebug, logger), context.Canceled)
	require.NoFileExists(t, path)

	var offsets []uint64
	args := recsplit.RecSplitArgs{
		Enums: true, BucketSize: recsplit.DefaultBucketSize, LeafSize: recsplit.DefaultLeafSize,
		TmpDir: dirs.Tmp, Salt: new(uint32), BaseDataID: info.From,
	}
	require.NoError(t, snaptype.BuildIndexWithSnapName(t.Context(), info, args, log.LvlDebug, &background.Progress{}, func(idx *recsplit.RecSplit, i, offset uint64, word []byte) error {
		if i == info.To-info.From-1 {
			require.Len(t, word, 64<<10)
		}
		offsets = append(offsets, offset)
		return idx.AddKey(binary.AppendUvarint(nil, i), offset)
	}, logger))
	want, err := os.ReadFile(path)
	require.NoError(t, err)
	require.NoError(t, dir.RemoveFile(path))

	t.Run("offsets and index bytes", func(t *testing.T) {
		t.Cleanup(func() { require.NoError(t, dir.RemoveFile(path)) })
		s := openTestCaplinStateSnapshots(t, dirs, kv.BalancesDump, logger)
		require.NoError(t, s.BuildMissingIndices(t.Context(), logger))
		got, err := os.ReadFile(path)
		require.NoError(t, err)
		require.Equal(t, want, got)

		view := s.View()
		defer view.Close()
		segment, ok := view.VisibleSegment(info.From, kv.BalancesDump)
		require.True(t, ok)
		require.Positive(t, segment.Src().Decompressor.DictWords())
		idx := segment.Src().Index()
		require.Equal(t, info.To-info.From, idx.KeyCount())
		for i, offset := range offsets {
			require.Equal(t, offset, idx.OrdinalLookup(uint64(i)), "ordinal %d", i)
		}
	})

	t.Run("collision", func(t *testing.T) {
		var visits int
		err := snaptype.BuildOffsetIndex(t.Context(), info, args, log.LvlDebug, &background.Progress{}, func(idx *recsplit.RecSplit, i, offset uint64) error {
			if visits == 0 {
				idx.ForceCollisionOnce()
			}
			visits++
			require.Equal(t, offsets[i], offset)
			return idx.AddKey(binary.AppendUvarint(nil, i), offset)
		}, logger)
		require.NoError(t, err)
		require.Equal(t, 2*len(offsets), visits)
		require.NoError(t, dir.RemoveFile(path))
	})

	t.Run("truncated final literal", func(t *testing.T) {
		stat, err := os.Stat(info.Path)
		require.NoError(t, err)
		require.NoError(t, os.Truncate(info.Path, stat.Size()-1))
		s := openTestCaplinStateSnapshots(t, dirs, kv.BalancesDump, logger)
		require.Error(t, s.BuildMissingIndices(t.Context(), logger))
		require.NoFileExists(t, path)
	})
}

func TestCaplinStateIndexInvalidWord(t *testing.T) {
	for _, tc := range []struct {
		name string
		code byte
	}{
		{"invalid length", 0},
		{"pattern starts past word", 0b1101},
		{"pattern ends past word", 0b1001},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dirs := newMergeTestDirs(t)
			info := snaptype.BalancesDump.FileInfo(dirs.SnapCaplin, 0, 1_000)
			patterns := []byte{0, 2, 'a', 'b'}
			positions := []byte{2, 0, 2, 1, 2, 2, 2, 3}
			data := binary.BigEndian.AppendUint64(nil, info.To)
			data = binary.BigEndian.AppendUint64(data, 0)
			data = binary.BigEndian.AppendUint64(data, uint64(len(patterns)))
			data = append(data, patterns...)
			data = binary.BigEndian.AppendUint64(data, uint64(len(positions)))
			data = append(data, positions...)
			data = append(data, bytes.Repeat([]byte{0b1011}, int(info.To)-1)...)
			require.NoError(t, os.WriteFile(info.Path, append(data, tc.code), 0o600))
			s := openTestCaplinStateSnapshots(t, dirs, kv.BalancesDump, log.New())
			require.Error(t, s.BuildMissingIndices(t.Context(), log.New()))
			require.NoFileExists(t, filepath.Join(dirs.SnapCaplin, snaptype.BalancesDump.IdxFileNames(info.From, info.To)[0]))
		})
	}
}
