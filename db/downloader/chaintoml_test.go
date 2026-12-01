package downloader

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/downloader/downloadercfg"
)

// The torrent client creates a downloaded file read-only, so a later
// generation written to the same path has to be able to overwrite it.
func TestSaveChainTomlFile_OverwritesAReadOnlyFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "chain.v2.0123456789abcdef.fedcba9876543210.toml")

	require.NoError(t, saveChainTomlFile(path, []byte("initial")))
	require.NoError(t, os.Chmod(path, 0o444))
	require.NoError(t, saveChainTomlFile(path, []byte("updated")))

	data, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, []byte("updated"), data)
}

func TestClassifyRetiredEntries(t *testing.T) {
	t.Parallel()

	t.Run("merged_out_state_files", func(t *testing.T) {
		// Three small commitment step files in old, replaced by one
		// merged file covering all three steps in new.
		old := map[string]string{
			"v2.0-commitment.0-1.kv":         "aa",
			"v2.0-commitment.1-2.kv":         "bb",
			"v2.0-commitment.2-3.kv":         "cc",
			"v2.0-accounts.0-3.kv":           "dd", // unchanged
			"v1.1-000000-000500-headers.seg": "ee", // unchanged block
		}
		newM := map[string]string{
			"v2.0-commitment.0-3.kv":         "ff", // merged
			"v2.0-accounts.0-3.kv":           "dd",
			"v1.1-000000-000500-headers.seg": "ee",
		}
		got := ClassifyRetiredEntries(old, newM)
		require.Equal(t, []string{
			"v2.0-commitment.0-1.kv",
			"v2.0-commitment.1-2.kv",
			"v2.0-commitment.2-3.kv",
		}, got.MergedOut)
		require.Empty(t, got.Removed)
	})

	t.Run("removed_no_superset", func(t *testing.T) {
		// A file simply dropped — no merged file in new covers its
		// range.
		old := map[string]string{
			"v2.0-commitment.0-1.kv": "aa",
			"v2.0-accounts.0-1.kv":   "bb",
		}
		newM := map[string]string{
			"v2.0-accounts.0-1.kv": "bb",
		}
		got := ClassifyRetiredEntries(old, newM)
		require.Empty(t, got.MergedOut)
		require.Equal(t, []string{"v2.0-commitment.0-1.kv"}, got.Removed)
	})

	t.Run("unchanged_entries_not_classified", func(t *testing.T) {
		old := map[string]string{"v2.0-commitment.0-1.kv": "aa"}
		newM := map[string]string{"v2.0-commitment.0-1.kv": "aa"}
		got := ClassifyRetiredEntries(old, newM)
		require.Empty(t, got.MergedOut)
		require.Empty(t, got.Removed)
	})

	t.Run("only_in_new_ignored", func(t *testing.T) {
		// New entries that weren't in old are not part of the
		// classification — they're handled by the existing
		// "applied new entries" path.
		old := map[string]string{}
		newM := map[string]string{"v2.0-commitment.0-1.kv": "aa"}
		got := ClassifyRetiredEntries(old, newM)
		require.Empty(t, got.MergedOut)
		require.Empty(t, got.Removed)
	})

	t.Run("unparseable_name_treated_as_removed", func(t *testing.T) {
		// A name we can't parse loses the merge claim
		// conservatively — without range info we can't promise a
		// merged file covers it. Defaults to Removed.
		old := map[string]string{"random-config.toml": "aa"}
		newM := map[string]string{}
		got := ClassifyRetiredEntries(old, newM)
		require.Empty(t, got.MergedOut)
		require.Equal(t, []string{"random-config.toml"}, got.Removed)
	})
}

// TestDownloader_HasAnyLocalSnapshot pins the cold-start / warm-start
// distinction the manifestReady close-gate depends on. Under the new
// gate a follower with an empty snap dir must NOT signal manifestReady
// on a 0-newCount peer-manifest apply: doing so lets OtterSync
// proceed with no files and downstream stages crash with
// "salt not found on ReloadSalt" (observed on a cold-start fork
// follower). hasAnyLocalSnapshot draws the line.

func TestDownloader_HasAnyLocalSnapshot(t *testing.T) {
	cases := []struct {
		name  string
		files []string
		want  bool
	}{
		{"empty dir", nil, false},
		{"unrelated files only", []string{"README.md", "notes.txt", "chain.json"}, false},
		{"seg file present", []string{"v1.0-000000-000500-headers.seg"}, true},
		{"kv file present", []string{"v1.0-accounts.0-2048.kv"}, true},
		{"v file present", []string{"v1.0-accounts.0-2048.v"}, true},
		{"ef file present", []string{"v1.0-accounts.0-2048.ef"}, true},
		{"salt file present", []string{"salt-blocks.txt"}, true},
		{"erigondb file present", []string{"erigondb.toml"}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			for _, f := range tc.files {
				require.NoError(t, os.WriteFile(filepath.Join(dir, f), []byte("x"), 0o644))
			}
			d := &Downloader{cfg: &downloadercfg.Cfg{Dirs: datadir.Dirs{Snap: dir}}}
			require.Equal(t, tc.want, d.hasAnyLocalSnapshot())
		})
	}
}

// TestIsAcceptedChainTomlName pins the shape check the peer-manifest
// downloader applies to a torrent's info.Name: accept legacy V1
// "chain.toml" and V2 per-node "chain.v2.<enr-fp>.<genID>.toml"; reject
// anything else. A follower failing this check cannot fetch its
// peer's manifest, which was the observed failure when a V2 publisher
// advertised a V2-named torrent to a V1-only consumer.

func TestIsAcceptedChainTomlName(t *testing.T) {
	cases := []struct {
		name   string
		accept bool
	}{
		{"chain.toml", false},
		{"chain.v2.0123456789abcdef.fedcba9876543210.toml", true},
		{"chain.v2.aaaaaaaaaaaaaaaa.bbbbbbbbbbbbbbbb.toml", true},
		{"", false},
		{"chain.v2.toml", false},
		{"chain.v2.short.deadbeefdeadbeef.toml", false},
		{"chain.v2.0123456789abcdef.deadbeef.toml", false},
		{"chain.v3.0123456789abcdef.fedcba9876543210.toml", false},
		{"chain.v2.0123456789ABCDEF.fedcba9876543210.toml", false},
		{"chain.v2.0123456789abcdef.fedcba9876543210.ucan", false},
		{"malicious.tar.gz", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.accept, isAcceptedChainTomlName(tc.name))
		})
	}
}

// The published chain.toml is an offer: it lists what this node can serve and
// nothing else, so it is exactly what the local scan produces. The canonical
// catalogue is a separate document — folding it in here tells peers we can
// supply bytes we do not have.
