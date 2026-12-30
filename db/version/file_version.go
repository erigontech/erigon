package version

import (
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"gopkg.in/yaml.v3"

	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
)

/*
Version this type represents snapshot's file versions. Also, we have inner file versions,
for example, in recsplit.Index this is fielded `dataStructureVersion`. They have several differences between them, so I'll
try to explain them:

1. Internal Version (i.e. dataStructureVersion) is now used only for logic(!) inside Erigon. For example, rs with version 23 uses only one method of
compression, but version 24 means that now rs using two other methods. So, you can define this logic in code and use it
whichever way you want. Also, this innerVersion usually stores in a 1st byte of a file.

2. The Usual File Version (bellow) is used to mark changed snapshots. We store it in the name of the file like this:
v1.0-041400-041500-transactions-to-block.idx where "v1.0" represents the current version of a file.

This version contains 2 parts: major and minor. So, when we do an update to the file that only changes the content of it,
but it could be read with the current (or older) version of Erigon, we upgrade only a minor version (v1.0->v1.1).

If with the update we change logic of reading(!) file, we should bump a major version for new files (v1.0->v2.0).

So that means that we could NOT read this file with a previous version of Erigon.

All the versions of snapshots could be found in statecfg.Schema struct, versions.yaml and version_schema_gen.go files.
To learn how to use them, please visit Bumper README

To sum up:

A file version represents the way of reading a file, how it has changed.

dataStructureVersion and all other (dataSerializationVersion etc) represent the behavior of the file: for example, which is
compressing algorithm it will use.
*/
type Version struct {
	Major uint64
	Minor uint64
}

var (
	ErrVersionIsNotSupported error = errors.New("this version is not supported")
	ErrInvalidVersion              = errors.New("invalid version")
)

var (
	ZeroVersion                  = Version{}
	StrictSearchVersion          = Version{math.MaxUint64, math.MaxUint64}
	SearchVersion                = Version{math.MaxUint64 - 1, math.MaxUint64 - 1}
	V1_0                Version  = Version{1, 0}
	V1_1                Version  = Version{1, 1}
	V1_2                Version  = Version{1, 2}
	V2_0                Version  = Version{2, 0}
	V2_1                Version  = Version{2, 1}
	V2_2                Version  = Version{2, 2}
	V3_0                Version  = Version{3, 0}
	V4_0                Version  = Version{4, 0}
	V1_0_standart       Versions = Versions{V1_0, V1_0}
	V1_1_standart       Versions = Versions{V1_1, V1_0}
	V1_2_standart       Versions = Versions{V1_2, V1_0}
	V1_1_exact          Versions = Versions{V1_1, V1_1}
	V2_0_standart       Versions = Versions{V2_0, V1_0}
	V2_0_nosup                   = Versions{V2_0, V2_0}
	V2_1_standart       Versions = Versions{V2_1, V1_0}

	// TxNumNamingPivot is the file-version watershed for the
	// "raw exclusive txnums in state-file names" convention. Files
	// whose version is >= TxNumNamingPivot encode the file's
	// [startTxNum, endTxNum) range directly in the filename
	// (e.g. v4.0-accounts.0-1000.kv covers txnums 0..999). Files
	// below this version encode step indices with an exclusive
	// upper bound (e.g. v1.0-accounts.0-1.kv covers step 0 only),
	// which is the legacy convention.
	//
	// State-file readers dispatch parsing convention by comparing
	// the parsed filename version against this constant; writers
	// dispatch on the writing version. Block files (E2 schema) are
	// not affected — their natural unit is the block, no step
	// abstraction.
	TxNumNamingPivot = V4_0
)

func (v Version) Less(rhd Version) bool {
	return v.Major < rhd.Major || v.Major == rhd.Major && v.Minor < rhd.Minor
}

func (v Version) Greater(rhd Version) bool {
	return !v.Less(rhd) && !v.Eq(rhd)
}

func (v Version) LessOrEqual(rhd Version) bool {
	return !v.Greater(rhd)
}

func (v Version) GreaterOrEqual(rhd Version) bool {
	return !v.Less(rhd)
}

func (v Version) BumpMinor() Version {
	return Version{v.Major, v.Minor + 1}
}

func (v Version) BumpMajor() Version {
	return Version{v.Major + 1, 0}
}

func (v Version) Cmp(rhd Version) int {
	if v.Major < rhd.Major {
		return -1
	} else if v.Major > rhd.Major {
		return 1
	}

	// Majors are equal, compare Minor
	if v.Minor < rhd.Minor {
		return -1
	} else if v.Minor > rhd.Minor {
		return 1
	}

	// Both Major and Minor are equal
	return 0
}

func (v Version) Eq(rhd Version) bool {
	if v.Major == rhd.Major {
		if v.Minor == rhd.Minor {
			return true
		}
	}
	return false
}

func (v Version) Downgrade() Version {
	if v.Minor == 0 {
		return Version{v.Major - 1, 0}
	}
	return Version{v.Major, v.Minor - 1}
}

func (v Version) IsZero() bool {
	return v.Major == 0 && v.Minor == 0
}

func (v Version) IsSearch() bool {
	return v == SearchVersion || v == StrictSearchVersion
}

func ParseVersion(v string) (Version, error) {
	if len(v) == 0 || v[0] != 'v' {
		return Version{}, ErrInvalidVersion
	}

	verStr, _, _ := strings.Cut(v[1:], "-")
	majorStr, minorStr, hasDot := strings.Cut(verStr, ".")
	if hasDot && minorStr == "" {
		return Version{}, ErrInvalidVersion
	}

	major, err := strconv.ParseUint(majorStr, 10, 8)
	if err != nil {
		return Version{}, ErrInvalidVersion
	}
	var minor uint64
	if len(minorStr) > 0 {
		minor, err = strconv.ParseUint(minorStr, 10, 8)
		if err != nil {
			return Version{}, ErrInvalidVersion
		}
	}

	return Version{Major: major, Minor: minor}, nil
}

func (v Version) String() string {
	return fmt.Sprintf("v%d.%d", v.Major, v.Minor)
}

func ReplaceVersion(s string, oldVer, newVer Version) string {
	return strings.ReplaceAll(s, oldVer.String(), newVer.String())
}

type Versions struct {
	Current      Version
	MinSupported Version
}

// To not break existing code. If you want to work somehow with min sup ver, call it.
func (v Versions) IsZero() bool {
	return v.Current.Major == 0 && v.Current.Minor == 0
}

func (v Versions) String() string {
	return v.Current.String()
}

func (v Versions) Supports(ver Version) bool {
	if ver.Less(v.MinSupported) {
		return false
	}
	// A minor bump only changes a file's content, not how it is read, so a newer
	// minor within a supported major stays readable; only a newer major changes
	// read logic and must be rejected.
	if ver.Major == v.Current.Major {
		return true
	}
	// TxNumNamingPivot (V4_0) is a filename-convention pivot — raw
	// txnums in the name instead of step indices — orthogonal to the
	// file's on-disk content format. It applies uniformly to state
	// data (.kv) AND its accessors (.kvi/.bt/.kvei), so its
	// Versions-family "Current" is irrelevant here: DataKV Current is
	// v2.x/v3.x, AccessorKVI/AccessorKVEI Current is v1.x, but a v4
	// filename means the SAME thing (raw txnums) for both. Mode-C
	// unwind emits transient v4 files (see
	// mode-c-completeness-plan-2026-08-03); without this the
	// aggregator re-scans them post-emit and MustSupport panics on
	// whichever family's Current is < 4 — for the .kv this is v2,
	// for the .kvei this is v1. Gate on MinSupported only.
	if ver.Eq(TxNumNamingPivot) {
		return true
	}
	return ver.LessOrEqual(v.Current)
}

var mustSupportLogOnce sync.Once

// MustSupport panics if ver is unsupported: older than MinSupported, or a newer
// major than Current (a newer minor within a supported major is allowed).
func (v Versions) MustSupport(ver Version, filename string) {
	if err := v.CheckSupported(ver, filename); err != nil {
		mustSupportLogOnce.Do(func() { log.Error(err.Error()) })
		panic(err.Error())
	}
}

func (v Versions) CheckSupported(ver Version, filename string) error {
	if v.Supports(ver) {
		return nil
	}
	if ver.Less(v.MinSupported) {
		return fmt.Errorf(
			"%w: Snapshot file is too old for this Erigon build: file=%s, minimum_required=%s. To fix, reset snapshots: `erigon snapshots reset --datadir $DATADIR --chain $CHAIN`",
			ErrVersionIsNotSupported, filename, v.MinSupported,
		)
	}
	return fmt.Errorf(
		"%w: Snapshot file is newer than this Erigon build supports: file=%s, highest_supported=v%d.x. To fix, either upgrade Erigon to a newer release, or align snapshots by command: `erigon snapshots reset --datadir $DATADIR --chain $CHAIN`",
		ErrVersionIsNotSupported, filename, v.Current.Major,
	)
}

// FindFilesWithVersionsByPattern returns the highest-version file matching pattern.
func FindFilesWithVersionsByPattern(pattern string) (string, Version, bool, error) {
	groups, err := GroupByMaskedName(pattern)
	if err != nil {
		return "", Version{}, false, err
	}
	var best VersionedFile
	found := false
	for _, g := range groups {
		for i := range g {
			if !found || g[i].Version.Cmp(best.Version) > 0 {
				best, found = g[i], true
			}
		}
	}
	if !found {
		return "", Version{}, false, nil
	}
	return best.Path, best.Version, true, nil
}

// VersionedFile is a file paired with the version parsed from its name.
type VersionedFile struct {
	Path    string
	Name    string
	Version Version
}

// GroupByMaskedName is FindFilesWithVersionsByPattern without the collapse to the
// highest version: it globs pattern and groups every match by its version-masked
// name, so a key holding more than one entry is the same logical file present under
// multiple versions. Pass "<dir>/*" to scan a whole directory. Unversioned matches
// (e.g. salt-blocks.txt, subdirectories) and .tmp leftovers are skipped.
func GroupByMaskedName(pattern string) (map[string][]VersionedFile, error) {
	matches, err := dir.Glob(pattern)
	if err != nil {
		return nil, fmt.Errorf("invalid pattern: %w", err)
	}
	groups := map[string][]VersionedFile{}
	for _, path := range matches {
		name := filepath.Base(path)
		if filepath.Ext(name) == ".tmp" {
			continue
		}
		masked, err := ReplaceVersionWithMask(name)
		if err != nil {
			continue // unversioned file or directory
		}
		ver, _ := ParseVersion(name)
		groups[masked] = append(groups[masked], VersionedFile{
			Path:    path,
			Name:    name,
			Version: ver,
		})
	}
	return groups, nil
}

// MatchVersionedFile searches for files matching a pattern within a pre-scanned list.
// This avoids filesystem calls by searching within the provided dirEntries slice.
// filePattern is the filename pattern (e.g., "*-accounts.0-1.kv")
// dirEntries is a slice of filenames (not full paths)
// dir is the directory path to join with matched filenames
func MatchVersionedFile(filePattern string, dirEntries []string, dir string) (string, Version, bool, error) {
	var bestMatch string
	var bestVersion Version
	found := false

	// Optimization: patterns like "*-accounts.0-1.kv" are common — a single leading wildcard
	// followed by a literal suffix. Use HasSuffix instead of filepath.Match (which is ~50x slower).
	if strings.HasPrefix(filePattern, "*") && !strings.ContainsAny(filePattern[1:], "*?[") {
		suffix := filePattern[1:]
		for _, name := range dirEntries {
			if !strings.HasSuffix(name, suffix) {
				continue
			}
			ver, _ := ParseVersion(name)
			if !found || ver.Greater(bestVersion) {
				bestVersion = ver
				bestMatch = name
				found = true
			}
		}
	} else {
		for _, name := range dirEntries {
			matched, err := filepath.Match(filePattern, name)
			if err != nil {
				return "", Version{}, false, fmt.Errorf("invalid pattern: %w", err)
			}
			if matched {
				ver, _ := ParseVersion(name)
				if !found || ver.Greater(bestVersion) {
					bestVersion = ver
					bestMatch = name
					found = true
				}
			}
		}
	}

	if !found {
		return "", Version{}, false, nil
	}
	return filepath.Join(dir, bestMatch), bestVersion, true, nil
}

func CheckIsThereFileWithSupportedVersion(pattern string, minSup Version) error {
	_, fileVer, ok, err := FindFilesWithVersionsByPattern(pattern)
	if err != nil {
		return err
	}
	if !ok {
		return errors.New("file with this pattern not found")
	}
	if fileVer.Less(minSup) {
		return fmt.Errorf("file version %s is less than supported version %s", fileVer.String(), minSup.String())
	}
	return nil
}

func MakeMaskedWithExtReplace(path string, newExt string) string {
	fName, err := ReplaceVersionWithMask(path)
	if err != nil {
		return ""
	}

	return strings.ReplaceAll(fName, filepath.Ext(path), newExt)
}

func ReplaceVersionWithMask(path string) (string, error) {
	_, fName := filepath.Split(path)

	ver, err := ParseVersion(fName)
	if err != nil {
		return "", err
	}
	fNameOld := fName
	fName = strings.ReplaceAll(fName, ver.String(), "*")

	return strings.ReplaceAll(path, fNameOld, fName), nil
}

func (v *Version) UnmarshalYAML(node *yaml.Node) error {
	var s string
	if err := node.Decode(&s); err != nil {
		return err
	}
	ver, err := ParseVersion(s)
	if err != nil {
		return err
	}
	*v = ver
	return nil
}
