package snaptype_test

import (
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/snaptype"
)

func TestPrivateBeaconCacheInvalidation(t *testing.T) {
	for _, change := range []string{"replace", "rewrite", "truncate", "marker"} {
		t.Run(change, func(t *testing.T) {
			snapDir := t.TempDir()
			f, _, ok := snaptype.ParseFileName(snapDir, "v1.1-000030-000040-beaconblocks.seg")
			require.True(t, ok)
			files, err := snaptype.PreparePrivateSegment(snapDir, f)
			require.NoError(t, err)
			staged := f.Path + ".tmp"
			require.NoError(t, os.WriteFile(staged, []byte("good"), 0o600))
			require.NoError(t, files.WritePending(snapDir))
			require.NoError(t, os.Rename(staged, f.Path))
			stamp := time.Unix(1_700_000_000, 0)
			require.NoError(t, os.Chtimes(f.Path, stamp, stamp))

			var cache snaptype.PrivateBeaconCache
			for range 2 {
				got, readErr := cache.Read(snapDir)
				require.NoError(t, readErr)
				require.Equal(t, &f, got.Pending)
				require.Nil(t, got.Unverified)
			}
			switch change {
			case "replace":
				require.NoError(t, os.WriteFile(staged, []byte("else"), 0o600))
				require.NoError(t, os.Chtimes(staged, stamp, stamp))
				require.NoError(t, os.Rename(staged, f.Path))
			case "rewrite":
				require.NoError(t, os.WriteFile(f.Path, []byte("else"), 0o600))
			case "truncate":
				require.NoError(t, os.Truncate(f.Path, 1))
				require.NoError(t, os.Chtimes(f.Path, stamp, stamp))
			case "marker":
				require.NoError(t, os.WriteFile(staged, []byte("else"), 0o600))
				require.NoError(t, files.WritePending(snapDir))
			}
			got, err := cache.Read(snapDir)
			require.NoError(t, err)
			require.Nil(t, got.Pending)
			require.Equal(t, &f, got.Unverified)
		})
	}
}
