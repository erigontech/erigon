package snaptype

import (
	"bytes"
	"encoding/binary"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
)

type vanishedDirEntry struct{ name string }

func (e vanishedDirEntry) Name() string               { return e.name }
func (e vanishedDirEntry) IsDir() bool                { return false }
func (e vanishedDirEntry) Type() fs.FileMode          { return 0 }
func (e vanishedDirEntry) Info() (fs.FileInfo, error) { return nil, fs.ErrNotExist }

// A file may be deleted between ReadDir and the per-entry stat by concurrent
// snapshot merge/prune; the scan must skip it instead of failing.
func TestParseDirSkipsFileDeletedDuringScan(t *testing.T) {
	d := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(d, "v1.0-047370-047380-beaconblocks.seg"), []byte("x"), 0o644))
	entries, err := os.ReadDir(d)
	require.NoError(t, err)
	entries = append(entries, vanishedDirEntry{name: "v1.1-047370-047371-transactions.seg"})

	res, err := parseDirEntries(d, entries)
	require.NoError(t, err)
	require.Len(t, res, 1)
	require.Equal(t, "v1.0-047370-047380-beaconblocks.seg", res[0].Name())
}

func TestParseDirSkipsUnknownCaplinType(t *testing.T) {
	d := filepath.Join(t.TempDir(), "caplin")
	require.NoError(t, os.MkdirAll(d, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(d, "v1.1-000000-000050-BlockProposers.seg"), []byte("x"), 0o644))

	res, err := ParseDir(d)
	require.NoError(t, err)
	require.Empty(t, res)
}

func TestParseFileNameRegisteredCaplinStateType(t *testing.T) {
	d := filepath.Join(t.TempDir(), "caplin")
	name := "v1.1-000000-000050-PendingDepositsDump.seg"

	file, _, ok := ParseFileName(d, name)
	require.True(t, ok)
	require.NotNil(t, file.Type)
	require.Equal(t, uint64(0), file.From)
	require.Equal(t, uint64(50_000), file.To)
	require.Equal(t, "PendingDepositsDump", file.CaplinTypeString)
	require.Equal(t, PendingDepositsDump.Enum(), file.Type.Enum())
}

func TestParseFileNameCommitmentBinStateFile(t *testing.T) {
	file, isStateFile, ok := ParseFileName(t.TempDir(), "v1.0-commitment-bin.0-1024.kv")

	require.True(t, ok)
	require.True(t, isStateFile)
	require.Equal(t, "commitment-bin", file.TypeString)
	require.Equal(t, uint64(0), file.From)
	require.Equal(t, uint64(1024), file.To)
}

func TestParseFileNameCommitmentStateFile(t *testing.T) {
	file, isStateFile, ok := ParseFileName(t.TempDir(), "v1.0-commitment.0-1024.kv")

	require.True(t, ok)
	require.True(t, isStateFile)
	require.Equal(t, "commitment", file.TypeString)
	require.Equal(t, uint64(0), file.From)
	require.Equal(t, uint64(1024), file.To)
}

func TestStateSeedable(t *testing.T) {
	tests := []struct {
		name     string
		filename string
		expected bool
	}{
		{
			name:     "valid seedable file",
			filename: "v12.13-accounts.100-164.efi",
			expected: true,
		},
		{
			name:     "seedable: we allow seed files of any size",
			filename: "v12.13-accounts.100-165.efi",
			expected: true,
		},
		{
			name:     "seedable: we allow seed files of any size",
			filename: "v12.13-accounts.100-101.efi",
			expected: true,
		},
		{
			name:     "invalid file name - regex not matching",
			filename: "invalid-file-name",
			expected: false,
		},
		{
			name:     "file with relative path prefix",
			filename: "history/v12.13-accounts.100-164.efi",
			expected: true,
		},
		{
			name:     "invalid file name - capital letters not allowed",
			filename: "v12.13-ACCC.100-164.efi",
			expected: false,
		},
		{
			name:     "block files are not state files",
			filename: "v1.2-headers.seg",
			expected: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			result := IsStateFileSeedable(tc.filename)
			if result != tc.expected {
				t.Errorf("IsStateFileSeedable(%q) = %v; want %v", tc.filename, result, tc.expected)
			}
		})
	}
}

func TestLoadSaltRewritesMalformedFile(t *testing.T) {
	for _, tc := range []struct {
		name    string
		content []byte
		rewrite bool
	}{
		{name: "empty", content: []byte{}, rewrite: true},
		{name: "too short", content: []byte("bad"), rewrite: true},
		{name: "too long", content: []byte("toolong"), rewrite: true},
		{name: "valid", content: []byte{1, 2, 3, 4}, rewrite: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			baseDir := t.TempDir()
			fpath := filepath.Join(baseDir, "salt-blocks.txt")
			if err := os.WriteFile(fpath, tc.content, os.ModePerm); err != nil {
				t.Fatal(err)
			}

			salt, err := LoadSalt(baseDir, true, log.New())
			if err != nil {
				t.Fatal(err)
			}

			saltBytes, err := os.ReadFile(fpath)
			if err != nil {
				t.Fatal(err)
			}
			if len(saltBytes) != 4 {
				t.Fatalf("salt file not rewritten to 4 bytes, got %d", len(saltBytes))
			}
			// A salt decoded from stale bytes is the silent half of the bug: the
			// file was rewritten but the returned value came from the old content.
			if got := binary.BigEndian.Uint32(saltBytes); *salt != got {
				t.Errorf("LoadSalt returned %d, file holds %d", *salt, got)
			}
			if !tc.rewrite && !bytes.Equal(saltBytes, tc.content) {
				t.Errorf("a valid salt file was rewritten: got %x, want %x", saltBytes, tc.content)
			}
		})
	}
}

func TestLoadSaltReadOnlyKeepsMalformedFile(t *testing.T) {
	baseDir := t.TempDir()
	fpath := filepath.Join(baseDir, "salt-blocks.txt")
	content := []byte("bad")
	if err := os.WriteFile(fpath, content, os.ModePerm); err != nil {
		t.Fatal(err)
	}

	salt, err := LoadSalt(baseDir, false, log.New())
	if err != nil {
		t.Fatal(err)
	}
	if salt != nil {
		t.Errorf("autoCreate=false invented salt %d", *salt)
	}

	saltBytes, err := os.ReadFile(fpath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(saltBytes, content) {
		t.Errorf("autoCreate=false rewrote the salt file: got %x, want %x", saltBytes, content)
	}
}

func TestParseFileNameCaplinTypes(t *testing.T) {
	types := slices.Concat(CaplinSnapshotTypes, CaplinStateSnapshotTypes)
	for _, typ := range types {
		t.Run(typ.Name(), func(t *testing.T) {
			name := typ.FileName(Version{}, 0, 50_000)
			base, state, ok := ParseFileName("", name)
			require.True(t, ok)

			for _, tc := range []struct {
				dir  string
				name string
			}{
				{dir: "caplin", name: name},
				{name: filepath.Join("caplin", name)},
			} {
				got, gotState, gotOK := ParseFileName(tc.dir, tc.name)
				want := base
				want.Path = filepath.Join(tc.dir, tc.name)
				want.name = tc.name
				require.True(t, gotOK)
				require.Equal(t, state, gotState)
				require.Equal(t, want, got)
			}
		})
	}

	_, _, ok := ParseFileName(filepath.Join(t.TempDir(), "contains-caplin"), "v1.1-000000-000050-BlockProposers.seg")
	require.False(t, ok, "unregistered file under a caplin directory must not parse")
}
