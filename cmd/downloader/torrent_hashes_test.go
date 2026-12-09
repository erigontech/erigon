package main

import (
	"bytes"
	"io"
	"testing"

	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/stretchr/testify/require"
)

func TestSnapshotTorrentKey(t *testing.T) {
	data := []byte("snapshot")
	for _, name := range []string{"v1.0-000000-000500-headers.seg", "idx/v1.0-accounts.0-64.ef"} {
		t.Run(name, func(t *testing.T) {
			require := require.New(t)
			v1 := metainfo.Info{Name: name, Length: int64(len(data)), PieceLength: 1 << 14}
			var err error
			v1.Pieces, err = metainfo.GeneratePieces(bytes.NewReader(data), v1.PieceLength, nil)
			require.NoError(err)

			hybrid := v1
			_, err = hybrid.GenerateHybrid(func(metainfo.FileInfo) (io.ReadCloser, error) {
				return io.NopCloser(bytes.NewReader(data)), nil
			})
			require.NoError(err)

			v2 := hybrid
			v2.Pieces, v2.Length = nil, 0
			v2.Name = hybrid.BestName()

			for _, info := range []metainfo.Info{v1, hybrid, v2} {
				infoBytes, err := bencode.Marshal(&info)
				require.NoError(err)
				key, err := snapshotTorrentKey(infoBytes)
				require.NoError(err)
				require.Equal(name, key)
			}
			require.False(v2.HasV1())
		})
	}
}

func TestSnapshotTorrentKeyRejectsMultiFile(t *testing.T) {
	info := metainfo.Info{Name: "d", PieceLength: 1 << 14, Files: []metainfo.FileInfo{
		{Path: []string{"a"}, Length: 1},
		{Path: []string{"b"}, Length: 1},
	}}
	infoBytes, err := bencode.Marshal(&info)
	require.NoError(t, err)
	_, err = snapshotTorrentKey(infoBytes)
	require.ErrorContains(t, err, "expected exactly one file, got 2")
}
