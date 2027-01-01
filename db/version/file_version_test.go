package version

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
)

func TestParseVersion(t *testing.T) {
	type args struct {
		v string
	}
	tests := []struct {
		name    string
		args    args
		want    Version
		wantErr bool
	}{
		{
			"v1.0",
			args{v: "v1.0"},
			V1_0,
			false,
		},
		{
			"v1",
			args{v: "v1"},
			V1_0,
			false,
		},
		{
			"v1.0-008800-008900-accessors.seg",
			args{v: "v1.0-008800-008900-accessors.seg"},
			V1_0,
			false,
		},
		{
			"v1-008800-008900-accessors.seg",
			args{v: "v1-008800-008900-accessors.seg"},
			V1_0,
			false,
		},
		{
			"v2.0-008800-008900-accessors.seg",
			args{v: "v2.0-008800-008900-accessors.seg"},
			V2_0,
			false,
		},
		{"empty", args{v: ""}, Version{}, true},
		{"no_prefix", args{v: "1.0"}, Version{}, true},
		{"bare_v", args{v: "v"}, Version{}, true},
		{"trailing_dot", args{v: "v1."}, Version{}, true},
		{"bad_major", args{v: "vX.0"}, Version{}, true},
		{"bad_minor", args{v: "v1.X"}, Version{}, true},
		{"multiple_dots", args{v: "v1.2.3"}, Version{}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParseVersion(tt.args.v)
			if (err != nil) != tt.wantErr {
				t.Errorf("ParseVersion() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if tt.wantErr && !errors.Is(err, ErrInvalidVersion) {
				t.Errorf("ParseVersion() error = %v, want ErrInvalidVersion", err)
				return
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("ParseVersion() got = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestFindFilesWithVersionsByPattern_NoMatches(t *testing.T) {
	dir := t.TempDir()
	pattern := filepath.Join(dir, "*-accounts.0-64.ef")

	path, ver, ok, err := FindFilesWithVersionsByPattern(pattern)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if ok {
		t.Fatalf("expected ok == false when no matches, got true")
	}
	if path != "" {
		t.Fatalf("expected empty path, got %q", path)
	}
	if ver != (Version{}) {
		t.Fatalf("expected zero Version, got %+v", ver)
	}
}

func TestFindFilesWithVersionsByPattern_SingleMatch(t *testing.T) {
	dir := t.TempDir()

	file := filepath.Join(dir, "v1.0-accounts.0-64.ef")
	if err := touch(file); err != nil {
		t.Fatalf("failed to create file: %v", err)
	}

	pattern := filepath.Join(dir, "*-accounts.0-64.ef")

	path, ver, ok, err := FindFilesWithVersionsByPattern(pattern)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if !ok {
		t.Fatalf("expected ok == true, got false")
	}
	if path != file {
		t.Fatalf("expected path %q, got %q", file, path)
	}
	if ver.Major != 1 || ver.Minor != 0 {
		t.Fatalf("expected version 1.0, got %+v", ver)
	}
}

func TestFindFilesWithVersionsByPattern_MultipleMatches_ReturnsHighestVersion(t *testing.T) {
	dir := t.TempDir()

	files := []string{
		filepath.Join(dir, "v1.0-accounts.0-64.ef"),
		filepath.Join(dir, "v1.5-code.1408-1472.ef"),
		filepath.Join(dir, "v2.0-storage.1472-1536.ef"),
	}
	for _, f := range files {
		if err := touch(f); err != nil {
			t.Fatalf("failed to create file %q: %v", f, err)
		}
	}

	pattern := filepath.Join(dir, "*.ef")

	path, ver, ok, err := FindFilesWithVersionsByPattern(pattern)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if !ok {
		t.Fatalf("expected ok == true, got false")
	}

	expectedPath := files[2] // v2.0-storage.1472-1536.ef
	if path != expectedPath {
		t.Fatalf("expected path %q, got %q", expectedPath, path)
	}
	if ver.Major != 2 || ver.Minor != 0 {
		t.Fatalf("expected version 2.0, got %+v", ver)
	}

	morePrecisePattern := filepath.Join(dir, "*-accounts.0-64.ef")
	path, ver, ok, err = FindFilesWithVersionsByPattern(morePrecisePattern)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if !ok {
		t.Fatalf("expected ok == true, got false")
	}

	expectedPath = files[0] // v1.0-accounts.0-64.ef
	if path != expectedPath {
		t.Fatalf("expected path %q, got %q", expectedPath, path)
	}
	if ver.Major != 1 || ver.Minor != 0 {
		t.Fatalf("expected version 1.0, got %+v", ver)
	}
}

func TestFindFilesWithVersionsByPattern_InvalidPattern(t *testing.T) {
	// filepath.Glob returns an error for invalid patterns like "["
	_, _, ok, err := FindFilesWithVersionsByPattern("[")
	if err == nil {
		t.Fatalf("expected error for invalid pattern, got nil")
	}
	if ok {
		t.Fatalf("expected ok == false on error, got true")
	}
}

func TestFindFilesWithVersionsByPattern_GlobMetaInDir(t *testing.T) {
	names := []string{"dd[1]", "dd["}
	if runtime.GOOS != "windows" {
		names = append(names, "dd?", "dd*", `dd\x`)
	}
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "ddZ"), 0o755); err != nil {
		t.Fatalf("failed to create sibling dir: %v", err)
	}
	if err := touch(filepath.Join(root, "ddZ", "v2.0-accounts.0-64.ef")); err != nil {
		t.Fatalf("failed to create sibling file: %v", err)
	}
	for _, name := range names {
		t.Run(name, func(t *testing.T) {
			dir := filepath.Join(root, name)
			if err := os.Mkdir(dir, 0o755); err != nil {
				t.Fatalf("failed to create dir: %v", err)
			}
			file := filepath.Join(dir, "v1.0-accounts.0-64.ef")
			if err := touch(file); err != nil {
				t.Fatalf("failed to create file: %v", err)
			}
			path, _, ok, err := FindFilesWithVersionsByPattern(filepath.Join(dir, "*-accounts.0-64.ef"))
			if err != nil || !ok || path != file {
				t.Fatalf("expected %q, got %q ok=%v err=%v", file, path, ok, err)
			}
		})
	}
}

func TestGroupByMaskedName(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{
		"v1-accounts.0-64.kv", // legacy spelling of v1.0
		"v1.0-accounts.0-64.kv",
		"v1.1-accounts.0-64.kv", // same logical file, different version
		"v1.0-storage.0-64.kv",
		"v1.0-accounts.0-64.kv.tmp", // .tmp leftover, must be skipped
		"salt-blocks.txt",           // unversioned, must be skipped
	} {
		if err := touch(filepath.Join(dir, name)); err != nil {
			t.Fatalf("failed to create %q: %v", name, err)
		}
	}
	if err := os.Mkdir(filepath.Join(dir, "history"), 0o755); err != nil {
		t.Fatalf("failed to create subdir: %v", err)
	}

	groups, err := GroupByMaskedName(filepath.Join(dir, "*"))
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if len(groups) != 2 {
		t.Fatalf("expected 2 masked groups, got %d: %v", len(groups), groups)
	}
	if got := groups["*-accounts.0-64.kv"]; len(got) != 3 {
		t.Fatalf("expected 3 accounts files, got %d: %v", len(got), got)
	}
	if got := groups["*-storage.0-64.kv"]; len(got) != 1 {
		t.Fatalf("expected 1 version of storage, got %d: %v", len(got), got)
	}
}

func TestReplaceVersionWithMask(t *testing.T) {
	for _, tt := range []struct{ path, want string }{
		{"v1.0-accounts.0-64.kv", "*-accounts.0-64.kv"},
		{"v1-accounts.0-64.kv", "*-accounts.0-64.kv"},
		{"v2-000000-000100-headers.idx", "*-000000-000100-headers.idx"},
		{"v1-v1-v1.0.0-64.kv", "*-v1-v1.0.0-64.kv"},
		{"v1.0-v1-v1.0.0-64.kv", "*-v1-v1.0.0-64.kv"},
		{"v1.0/v1-old/v1-accounts.0-64.kv", "v1.0/v1-old/*-accounts.0-64.kv"},
		{"v1.0-a.kv/v1.0-a.kv", "v1.0-a.kv/*-a.kv"},
	} {
		got, err := ReplaceVersionWithMask(filepath.FromSlash(tt.path))
		if want := filepath.FromSlash(tt.want); err != nil || got != want {
			t.Errorf("%q: got %q, %v, want %q", tt.path, got, err, want)
		}
	}
	for _, path := range []string{"", "salt-blocks.txt", "accounts-v1.0.0-64.kv", "v1.-accounts.0-64.kv", "v1.0-dir/salt-blocks.txt"} {
		if got, err := ReplaceVersionWithMask(filepath.FromSlash(path)); !errors.Is(err, ErrInvalidVersion) {
			t.Errorf("%q: got %q, %v, want ErrInvalidVersion", path, got, err)
		}
	}
}

func TestMakeMaskedWithExtReplace(t *testing.T) {
	for _, tt := range []struct{ path, newExt, want string }{
		{"v1.0-code.0-16.kv", ".bt", "*-code.0-16.bt"},
		{"v1-code.0-16.kv", ".kvei.torrent", "*-code.0-16.kvei.torrent"},
		{"my.kv/v1-code.0-16.kv", ".bt", "my.kv/*-code.0-16.bt"},
	} {
		got := MakeMaskedWithExtReplace(filepath.FromSlash(tt.path), tt.newExt)
		if want := filepath.FromSlash(tt.want); got != want {
			t.Errorf("%q: got %q, want %q", tt.path, got, want)
		}
	}
}

func TestGroupByMaskedName_MissingDir(t *testing.T) {
	groups, err := GroupByMaskedName(filepath.Join(t.TempDir(), "does-not-exist", "*"))
	if err != nil {
		t.Fatalf("expected no error for missing dir, got %v", err)
	}
	if len(groups) != 0 {
		t.Fatalf("expected empty result, got %v", groups)
	}
}

// touch creates an empty file (like the `touch` shell command).
func touch(path string) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	return f.Close()
}

func TestMatchVersionedFile(t *testing.T) {
	dir := t.TempDir()

	// Create test files with different versions
	if err := touch(filepath.Join(dir, "v1.0-accounts.0-1.kv")); err != nil {
		t.Fatal(err)
	}
	if err := touch(filepath.Join(dir, "v1.1-accounts.0-1.kv")); err != nil {
		t.Fatal(err)
	}
	if err := touch(filepath.Join(dir, "v1.0-storage.0-1.kv")); err != nil {
		t.Fatal(err)
	}

	// Simulate pre-scanned directory entries (just filenames)
	dirEntries := []string{
		"v1.0-accounts.0-1.kv",
		"v1.1-accounts.0-1.kv",
		"v1.0-storage.0-1.kv",
	}

	// Test 1: Find highest version of accounts
	path, ver, ok, err := MatchVersionedFile("*-accounts.0-1.kv", dirEntries, dir)
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Fatal("expected ok == true")
	}
	if ver.Major != 1 || ver.Minor != 1 {
		t.Fatalf("expected version 1.1, got %+v", ver)
	}
	if filepath.Base(path) != "v1.1-accounts.0-1.kv" {
		t.Fatalf("expected v1.1-accounts.0-1.kv, got %s", filepath.Base(path))
	}

	// Test 2: Find storage (only one version)
	path, ver, ok, err = MatchVersionedFile("*-storage.0-1.kv", dirEntries, dir)
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Fatal("expected ok == true")
	}
	if ver.Major != 1 || ver.Minor != 0 {
		t.Fatalf("expected version 1.0, got %+v", ver)
	}
	if filepath.Base(path) != "v1.0-storage.0-1.kv" {
		t.Fatalf("expected v1.0-storage.0-1.kv, got %s", filepath.Base(path))
	}

	// Test 3: No match
	_, _, ok, err = MatchVersionedFile("*-code.0-1.kv", dirEntries, dir)
	if err != nil {
		t.Fatal(err)
	}
	if ok {
		t.Fatal("expected ok == false for no matches")
	}
}

func TestMatchVersionedFile_MultipleVersions(t *testing.T) {
	dir := t.TempDir()

	// Test with many versions
	dirEntries := []string{
		"v1.0-test.0-1.ef",
		"v1.1-test.0-1.ef",
		"v1.2-test.0-1.ef",
		"v2.0-test.0-1.ef",
		"v2.1-test.0-1.ef",
	}

	path, ver, ok, err := MatchVersionedFile("*-test.0-1.ef", dirEntries, dir)
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Fatal("expected ok == true")
	}
	if ver.Major != 2 || ver.Minor != 1 {
		t.Fatalf("expected version 2.1, got %+v", ver)
	}
	if filepath.Base(path) != "v2.1-test.0-1.ef" {
		t.Fatalf("expected v2.1-test.0-1.ef, got %s", filepath.Base(path))
	}
}

func TestMatchVersionedFile_AccessorFiles(t *testing.T) {
	dir := t.TempDir()

	// Test with accessor file extensions (.vi, .efi, .kvi, etc.)
	dirEntries := []string{
		"v1.0-accounts.0-1.vi",
		"v1.1-accounts.0-1.vi",
		"v1.0-accounts.1-2.vi",
		"v1.0-storage.0-1.efi",
		"v2.0-storage.0-1.efi",
	}

	// Test .vi files
	path, ver, ok, err := MatchVersionedFile("*-accounts.0-1.vi", dirEntries, dir)
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Fatal("expected ok == true")
	}
	if ver.Major != 1 || ver.Minor != 1 {
		t.Fatalf("expected version 1.1, got %+v", ver)
	}
	if filepath.Base(path) != "v1.1-accounts.0-1.vi" {
		t.Fatalf("expected v1.1-accounts.0-1.vi, got %s", filepath.Base(path))
	}

	// Test .efi files
	path, ver, ok, err = MatchVersionedFile("*-storage.0-1.efi", dirEntries, dir)
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Fatal("expected ok == true")
	}
	if ver.Major != 2 || ver.Minor != 0 {
		t.Fatalf("expected version 2.0, got %+v", ver)
	}
	if filepath.Base(path) != "v2.0-storage.0-1.efi" {
		t.Fatalf("expected v2.0-storage.0-1.efi, got %s", filepath.Base(path))
	}

	// Test different step range
	path, ver, ok, err = MatchVersionedFile("*-accounts.1-2.vi", dirEntries, dir)
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Fatal("expected ok == true")
	}
	if ver.Major != 1 || ver.Minor != 0 {
		t.Fatalf("expected version 1.0, got %+v", ver)
	}
	if filepath.Base(path) != "v1.0-accounts.1-2.vi" {
		t.Fatalf("expected v1.0-accounts.1-2.vi, got %s", filepath.Base(path))
	}
}

func TestMatchVersionedFile_EmptyList(t *testing.T) {
	dir := t.TempDir()

	// Test with empty list
	_, _, ok, err := MatchVersionedFile("*-accounts.0-1.kv", []string{}, dir)
	if err != nil {
		t.Fatal(err)
	}
	if ok {
		t.Fatal("expected ok == false for empty list")
	}
}

func TestMatchVersionedFile_InvalidPattern(t *testing.T) {
	dir := t.TempDir()
	dirEntries := []string{"v1.0-test.kv"}

	// Invalid pattern with unmatched bracket
	_, _, _, err := MatchVersionedFile("[invalid", dirEntries, dir)
	if err == nil {
		t.Fatal("expected error for invalid pattern")
	}
}

// TestMatchVersionedFile_DifferentSegAndIdxNames tests the case where segment files
// have different base names than their index files (e.g., blobsidecars.seg has blocksidecars.idx)
func TestMatchVersionedFile_DifferentSegAndIdxNames(t *testing.T) {
	dir := t.TempDir()

	// Simulate directory with blobsidecars.seg and blocksidecars.idx (different base names)
	dirEntries := []string{
		"v1.1-000000-000064-blobsidecars.seg",
		"v1.1-000000-000064-blocksidecars.idx",
		"v1.0-000000-000064-blocksidecars.idx", // older version
		"v1.1-000064-000128-blobsidecars.seg",
		"v1.1-000064-000128-blocksidecars.idx",
	}

	// Search for blocksidecars.idx should find it despite blobsidecars.seg being present
	path, ver, ok, err := MatchVersionedFile("*-000000-000064-blocksidecars.idx", dirEntries, dir)
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Fatal("expected ok == true")
	}
	// Should find the highest version (v1.1)
	if ver.Major != 1 || ver.Minor != 1 {
		t.Fatalf("expected version 1.1, got %+v", ver)
	}
	if filepath.Base(path) != "v1.1-000000-000064-blocksidecars.idx" {
		t.Fatalf("expected v1.1-000000-000064-blocksidecars.idx, got %s", filepath.Base(path))
	}

	// Search for blobsidecars.seg should find it
	path, ver, ok, err = MatchVersionedFile("*-000000-000064-blobsidecars.seg", dirEntries, dir)
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Fatal("expected ok == true")
	}
	if ver.Major != 1 || ver.Minor != 1 {
		t.Fatalf("expected version 1.1, got %+v", ver)
	}
	if filepath.Base(path) != "v1.1-000000-000064-blobsidecars.seg" {
		t.Fatalf("expected v1.1-000000-000064-blobsidecars.seg, got %s", filepath.Base(path))
	}

	// Search for non-existent beaconblocks.idx should return not found
	_, _, ok, err = MatchVersionedFile("*-000000-000064-beaconblocks.idx", dirEntries, dir)
	if err != nil {
		t.Fatal(err)
	}
	if ok {
		t.Fatal("expected ok == false for non-existent file type")
	}
}

func TestMustSupport(t *testing.T) {
	supported := Versions{Current: V1_2, MinSupported: V1_1}

	t.Run("in-range does not panic", func(t *testing.T) {
		for _, ver := range []Version{V1_1, V1_2} {
			func() {
				defer func() {
					if r := recover(); r != nil {
						t.Errorf("unexpected panic for ver=%s: %v", ver, r)
					}
				}()
				supported.MustSupport(ver, "test.kv")
			}()
		}
	})

	t.Run("too low panics with reset instructions", func(t *testing.T) {
		defer func() {
			r := recover()
			if r == nil {
				t.Fatal("expected panic for too-low version")
			}
			msg, ok := r.(string)
			if !ok {
				t.Fatalf("expected string panic, got %T", r)
			}
			if !strings.Contains(msg, "too old") || !strings.Contains(msg, "snapshots reset") {
				t.Errorf("panic message missing remediation hint: %q", msg)
			}
			if !strings.Contains(msg, "test.kv") {
				t.Errorf("panic message missing filename: %q", msg)
			}
		}()
		supported.MustSupport(V1_0, "test.kv")
	})

	t.Run("too high panics with upgrade instructions", func(t *testing.T) {
		defer func() {
			r := recover()
			if r == nil {
				t.Fatal("expected panic for too-high version")
			}
			msg, ok := r.(string)
			if !ok {
				t.Fatalf("expected string panic, got %T", r)
			}
			if !strings.Contains(msg, "newer than") || !strings.Contains(msg, "upgrade Erigon") || !strings.Contains(msg, "snapshots reset") {
				t.Errorf("panic message missing remediation hint: %q", msg)
			}
			if !strings.Contains(msg, "test.kv") {
				t.Errorf("panic message missing filename: %q", msg)
			}
		}()
		supported.MustSupport(V2_0, "test.kv")
	})

	t.Run("higher minor within same major does not panic", func(t *testing.T) {
		defer func() {
			if r := recover(); r != nil {
				t.Errorf("unexpected panic for higher minor within same major: %v", r)
			}
		}()
		// v1.5 > Current v1.2 but shares the major: a minor bump is a
		// content-only, backward-readable change and must be supported.
		supported.MustSupport(Version{Major: 1, Minor: 5}, "test.kv")
	})
}

// TestSupportsTxNumNamingPivot pins that TxNumNamingPivot (V4_0) is
// treated as a filename-convention pivot, not a content-format bump:
// a v4-named file is accepted by any reader (subject only to
// MinSupported). The pivot applies uniformly to state data (.kv)
// AND its accessors (.kvi/.bt/.kvei), whose Versions families have
// wildly different Current values (DataKV: v2/v3, AccessorKVEI:
// v1.x). The concrete case this guards: mode-C unwind emits
// transient v4 files (see mode-c-completeness-plan-2026-08-03).
// Aggregator's post-emit OpenFolder → openDirtyFiles → MustSupport
// rejects them without the pivot exception, panicking with
// "highest_supported=vN.x" on whichever family's Current is < 4 —
// v2.x for .kv, v1.x for .kvei — while the file was written
// seconds ago by the same build.
func TestSupportsTxNumNamingPivot(t *testing.T) {
	cases := []struct {
		name    string
		current Version
		want    bool
	}{
		// State-domain content readers (.kv)
		{"data v2.0 accepts v4.0 pivot", V2_0, true},
		{"data v2.2 accepts v4.0 pivot", V2_2, true},
		{"data v3.0 accepts v4.0 pivot", V3_0, true},
		// Accessor readers (.kvei/.kvi) — Current is v1.x, but they
		// still get v4-named siblings from mode-C emit and must accept.
		{"accessor v1.2 accepts v4.0 pivot", V1_2, true},
		{"accessor v1.3 accepts v4.0 pivot", Version{Major: 1, Minor: 3}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			supported := Versions{Current: tc.current, MinSupported: V1_0}
			got := supported.Supports(TxNumNamingPivot)
			if got != tc.want {
				t.Errorf("Supports(TxNumNamingPivot) with Current=%s: got %v, want %v", tc.current, got, tc.want)
			}
		})
	}
}
