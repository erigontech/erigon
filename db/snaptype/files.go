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

package snaptype

import (
	"cmp"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/anacrolix/torrent/metainfo"

	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/db/version"
)

func FileName(version Version, from, to uint64, fileType string) string {
	if to < from {
		panic(fmt.Errorf("snap file name to < from: %d < %d", to, from))
	}
	if to-from < 1000 {
		return fmt.Sprintf("%s-%09d-%09d-%s", version.String(), from, to, fileType)
	}
	return fmt.Sprintf("%s-%06d-%06d-%s", version.String(), from/1_000, to/1_000, fileType)
}

func FileMask(from, to uint64, fileType string) string {
	if to < from {
		panic(fmt.Errorf("snap file name to < from: %d < %d", to, from))
	}
	if to-from < 1000 {
		return fmt.Sprintf("*-%09d-%09d-%s", from, to, fileType)
	}
	return fmt.Sprintf("*-%06d-%06d-%s", from/1_000, to/1_000, fileType)
}

func SegmentFileName(version Version, from, to uint64, t Enum) string {
	return FileName(version, from, to, t.String()) + ".seg"
}

func IdxFileName(version Version, from, to uint64, fType string) string {
	return FileName(version, from, to, fType) + ".idx"
}

func SegmentFileMask(from, to uint64, t Enum) string {
	return FileMask(from, to, t.String()) + ".seg"
}

func IdxFileMask(from, to uint64, fType string) string {
	return FileMask(from, to, fType) + ".idx"
}

// FileNameV4 builds a v4 block-snapshot file name using literal
// %07d-%07d raw block coordinates (no division by 1_000). The
// 7-digit padding guarantees both endpoints are literally > 6 chars,
// forcing ParseFileName's dual-mode branch into raw-block
// interpretation regardless of magnitude.
func FileNameV4(version Version, from, to uint64, fileType string) string {
	return fmt.Sprintf("%s-%07d-%07d-%s", version.String(), from, to, fileType)
}

func SegmentFileNameV4(version Version, from, to uint64, t Enum) string {
	return FileNameV4(version, from, to, t.String()) + ".seg"
}

func IdxFileNameV4(version Version, from, to uint64, fType string) string {
	return FileNameV4(version, from, to, fType) + ".idx"
}

func FilterExt(in []FileInfo, expectExt string) (out []FileInfo) {
	for i := range in {
		f := &in[i]
		if f.Ext != expectExt { // filter out only compressed files
			continue
		}
		out = append(out, *f)
	}

	slices.SortFunc(out, func(a, b FileInfo) int {
		if a.Type != nil && b.Type != nil {
			if cmp := strings.Compare(a.Type.Name(), b.Type.Name()); cmp != 0 {
				return cmp
			}
		}
		if cmp := strings.Compare(a.TypeString, b.TypeString); cmp != 0 {
			return cmp
		}

		switch {
		case a.From > b.From:
			return +1
		case b.From > a.From:
			return -1
		}

		switch {
		case a.To > b.To:
			return +1
		case b.To > a.To:
			return -1
		}

		return a.Version.Cmp(b.Version)
	})
	return out
}

func FilesWithExt(dir string, expectExt string) ([]FileInfo, error) {
	files, err := ParseDir(dir)
	if err != nil {
		return nil, err
	}
	return FilterExt(files, expectExt), nil
}

func IsCorrectFileName(name string) bool {
	parts := strings.Split(name, "-")
	return len(parts) == 4
}

// check that filename w/o ext matches pattern: "<any>.<num>-<num>"
var StateFileRegex = regexp.MustCompile(`^[^.]+\.\d+-\d+$`)

func IsStateFileV2(name string) bool {
	return StateFileRegex.MatchString(name)
}

// PartSuffix marks a member of a set that is still being established: present
// on disk, belonging to nothing readable, and promoted by rename once the
// group verifies. It is the local producers' namespace; the torrent client has
// its own ".part", swept by other code.
const PartSuffix = ".unverified"

// IsPartName reports whether a name is a part rather than a member.
func IsPartName(fileName string) bool {
	return strings.HasSuffix(fileName, PartSuffix)
}

func ParseFileName(dir, fileName string) (res FileInfo, isE3Seedable bool, ok bool) {
	res.Path = filepath.Join(dir, fileName)
	res.Ext = filepath.Ext(fileName)
	res.name = fileName

	fileName = filepath.Base(fileName)

	// A part is nothing the rest of the system may see. Refused here rather
	// than left to each caller's extension filter, which is how one reaches a
	// visible set.
	if IsPartName(fileName) {
		return res, false, false
	}

	if isSaltFile(fileName) {
		typeString := "salt"
		// format for salt files is different: salt-<type>.txt
		res.Type, _ = ParseFileType(typeString)
		res.CaplinTypeString = typeString
		res.TypeString = typeString
		return res, false, true
	}

	var err error
	res.Version, err = version.ParseVersion(fileName)
	if err != nil {
		return res, false, false
	}

	_, remainingPart, ok := strings.Cut(fileName, "-")
	if !ok {
		return res, false, false
	}
	croppedFileName, ok := strings.CutSuffix(remainingPart, res.Ext)
	if !ok {
		return res, false, false
	}

	for ext := filepath.Ext(croppedFileName); ext != "" && !strings.Contains(ext, "-"); ext = filepath.Ext(croppedFileName) {
		croppedFileName = strings.TrimSuffix(croppedFileName, ext)
	}

	isStateFile := IsStateFileV2(croppedFileName)

	if isStateFile { // accounts.24-28
		typeString, rest, ok := strings.Cut(croppedFileName, ".")
		if !ok || typeString == "" {
			return res, false, false
		}
		fromStr, toStr, ok := strings.Cut(rest, "-")
		if !ok || fromStr == "" || toStr == "" {
			return res, false, false
		}

		from, err := strconv.Atoi(fromStr)
		if err != nil {
			return res, false, false
		}
		to, err := strconv.Atoi(toStr)
		if err != nil {
			return res, false, false
		}

		// Version-dispatched coordinate interpretation for state files:
		//   - v < TxNumNamingPivot (legacy): from/to encode STEP indices
		//     with exclusive upper bound. Returned as-is.
		//   - v >= TxNumNamingPivot (v4.0+): from/to encode raw exclusive
		//     TXNUMS. Returned as-is — the parser doesn't know stepSize
		//     so it cannot divide; callers that need step coordinates
		//     dispatch on res.Version themselves (helpers in
		//     E3SnapSchema.Parse and storage.snapshot do this).
		// Either way the raw numbers are returned; the semantic
		// interpretation is the caller's responsibility based on
		// res.Version. See .claude/plans/20260526-statefile-naming-cleanup.md.
		res.From, res.To, res.TypeString = uint64(from), uint64(to), typeString
		res.Type, ok = ParseFileType(typeString)
		if ok {
			res.CaplinTypeString = res.Type.Name()
		}
	} else { // 1-2-bodies
		fromStr, rest, ok := strings.Cut(croppedFileName, "-")
		if !ok || fromStr == "" {
			return res, false, false
		}
		toStr, typeString, ok := strings.Cut(rest, "-")
		if !ok || toStr == "" || typeString == "" {
			return res, false, false
		}

		from, err := strconv.Atoi(fromStr)
		if err != nil {
			return res, false, false
		}
		to, err := strconv.Atoi(toStr)
		if err != nil {
			return res, false, false
		}
		// Dual-mode coordinate interpretation:
		//   - Legacy rounded form: both strings are ≤6 chars (the
		//     mainnet/sepolia 6-char zero-padded convention plus
		//     short-form variants like "1-2"); represent steps; block
		//     = step * 1000.
		//   - Aligned literal form: either string is >6 chars (block
		//     numbers past 1M with no padding); represents block
		//     coordinates directly (no multiplier).
		// The 6-char-or-less width is the legacy contract; new
		// block/slot-aligned producers writing past-1M block numbers
		// automatically fall into the literal branch. Devnet-scale
		// aligned producers (blocks < 1M) need to zero-pad to >6
		// chars to disambiguate. See
		// memory/block-slot-aligned-storage-model-2026-05-24.
		if len(fromStr) <= 6 && len(toStr) <= 6 {
			from *= 1_000
			to *= 1_000
		}
		res.From, res.To, res.TypeString, res.CaplinTypeString = uint64(from), uint64(to), typeString, typeString
		res.Type, ok = ParseFileType(typeString)
		if !ok {
			return res, false, false
		}
		res.CaplinTypeString = res.Type.Name()
	}
	return res, isStateFile, true
}

// ParseRange returns just the (typeString, from, to) coordinates of a
// file name. ParseFileName's `ok` returns false when the file's Type
// isn't registered with the enum (e.g. block types whose registration
// happens in freezeblocks's init), but From/To/TypeString are still
// populated. This helper exposes the range-only path so callers that
// don't need a Type enum value (range/coverage/classification logic)
// don't have to repeat the workaround. ok reports the weaker
// invariant: from < to and TypeString non-empty.
func ParseRange(fileName string) (typeString string, from, to uint64, ok bool) {
	info, _, _ := ParseFileName("", fileName)
	if info.TypeString == "" || info.From >= info.To {
		return "", 0, 0, false
	}
	return info.TypeString, info.From, info.To, true
}

func isSaltFile(name string) bool {
	return strings.HasPrefix(name, "salt")
}

var stateFileRegex = regexp.MustCompile("^v([0-9]+)(?:.([0-9]+))?-([[:lower:]]+).([0-9]+)-([0-9]+).(.*)$")

func parseStateFile(name string) (from, to uint64, ok bool) {
	_, name = filepath.Split(name) // убираем путь
	subs := stateFileRegex.FindStringSubmatch(name)
	if len(subs) != 7 && len(subs) != 6 {
		return 0, 0, false
	}

	fromIdx := len(subs) - 3
	toIdx := len(subs) - 2

	from, err := strconv.ParseUint(subs[fromIdx], 10, 64)
	if err != nil {
		return 0, 0, false
	}
	to, err = strconv.ParseUint(subs[toIdx], 10, 64)
	if err != nil {
		return 0, 0, false
	}

	return from, to, true
}

func IsStateFileSeedable(name string) bool {
	return IsStateFile(name) // all state files are seedable (in the past we seeded only big files)
}

func IsStateFile(name string) bool {
	_, _, ok := parseStateFile(name)
	return ok
}

func IsTorrentPartial(ext string) bool {
	return strings.HasPrefix(ext, ".torrent") && len(ext) > len(".torrent")
}

func SeedableV2Extensions() []string {
	return []string{".seg"}
}

func AllV2Extensions() []string {
	return []string{".seg", ".idx", ".txt", ".toml"}
}

func SeedableV3Extensions() []string {
	return []string{".kv", ".v", ".ef", ".ap"}
}

func AllV3Extensions() []string {
	return []string{".kv", ".v", ".ef", ".kvei", ".vi", ".efi", ".bt", ".kvi"}
}

func IsSeedableExtension(name string) bool {
	for _, ext := range append(AllV2Extensions(), AllV3Extensions()...) {
		if strings.HasSuffix(name, ext) {
			return true
		}
	}
	return false
}

// Use-cases:
//   - produce and seed snapshots earlier on chain tip. reduce dependency on "good peers with history" at p2p-network.
//     Some networks don't have many archive peers, also ConsensusLayer clients are not-good(not-incentivised) at serving history.
//   - avoiding having too much files:
//     more files(shards) - means "more metadata", "more lookups for non-indexed queries", "more dictionaries", "more bittorrent connections", ...
//     less files - means small files will be removed after merge (no peers for this files).
const (
	Erigon2OldMergeLimit  = 500_000
	Erigon2MergeLimit     = 100_000
	CaplinMergeLimit      = 10_000
	CaplinStateMergeLimit = 1_000_000
	Erigon2MinSegmentSize = 1_000
)

// MergedDirName holds files a merge has superseded. A peer that handshaked on an
// earlier manifest generation still asks for them by info-hash, which lives in
// the .torrent metadata rather than being derived from the file's location, so
// the bytes stay servable from a storage root of this name. The ReadDir-based
// scans skip directories, which is what takes the file out of the canonical set.
const MergedDirName = ".merged"

var MergeSteps = []uint64{100_000, 10_000}

func RoundUpToCaplinMergeLimit(slot uint64) uint64 {
	return (slot + CaplinMergeLimit - 1) / CaplinMergeLimit * CaplinMergeLimit
}

func FirstBlobSegmentStart(denebSlot, archiveFromSlot uint64) uint64 {
	if archiveFromSlot > denebSlot {
		return RoundUpToCaplinMergeLimit(archiveFromSlot)
	}
	return denebSlot / CaplinMergeLimit * CaplinMergeLimit
}

// FileInfo - parsed file metadata
type FileInfo struct {
	Version         Version
	From, To        uint64
	name, Path, Ext string
	Type            Type

	CaplinTypeString string // canonical parsed type name, or "salt" for salt files
	TypeString       string
}

func (f FileInfo) TorrentFileExists() (bool, error) { return dir.FileExist(f.Path + ".torrent") }

func (f FileInfo) Name() string { return f.name }
func (f FileInfo) Dir() string  { return filepath.Dir(f.Path) }
func (f FileInfo) Base() string { return path.Base(f.Path) }
func (f FileInfo) Len() uint64  { return f.To - f.From }

// IsRawBlock reports whether this FileInfo sits on a raw-block
// boundary (either endpoint non-aligned to Erigon2MinSegmentSize).
// Sentinel for the block-side v4 file classes emitted under the
// two-v4-then-merge lifecycle: v4 #1 has aligned From and mid-chunk
// To (unwind emission at target+1); v4 #2 has mid-chunk From and
// aligned To (retire tail after forward exec catches up). Both must
// classify as v4 so the merge scheduler and read-side treat them
// uniformly.
func (f FileInfo) IsRawBlock() bool {
	return f.From%Erigon2MinSegmentSize != 0 || f.To%Erigon2MinSegmentSize != 0
}

func (f FileInfo) GetRange() (from, to uint64) { return f.From, f.To }
func (f FileInfo) GetType() Type               { return f.Type }
func (f FileInfo) GetGrouping() string {
	// range + grouping uniquely identifies a file i.e. range "+" grouping = filename
	return f.Type.Name() + "_" + f.TypeString + "_" + f.Ext
}

func (f FileInfo) CompareTo(o FileInfo) int {
	if res := cmp.Compare(f.From, o.From); res != 0 {
		return res
	}

	if res := cmp.Compare(f.To, o.To); res != 0 {
		return res
	}

	return strings.Compare(f.name, o.name)
}

// rawBlockRangeDigits is the padding FileNameV4 gives both endpoints.
const rawBlockRangeDigits = 7

// rangeDigits reports the width the from/to fields of a block file name
// were padded to, or 0 when name spells no range. The width is the only
// record of which scheme named the file: a sub-1000 range is non-aligned
// too, so the endpoints alone cannot tell raw-block v4 from literal.
func rangeDigits(name string) int {
	parts := strings.Split(name, "-")
	if len(parts) < 4 || len(parts[1]) != len(parts[2]) {
		return 0
	}
	for _, p := range parts[1:3] {
		if _, err := strconv.ParseUint(p, 10, 64); err != nil {
			return 0
		}
	}
	return len(parts[1])
}

// WithRange names this file's type and version over a different block range.
// As keeps the spelling it was handed, which is what a sibling of the same
// range needs and the opposite of what a re-ranged file needs: the endpoints
// decide the spelling, and an end the step-divided name would round off has to
// take the raw-block name or the name stops saying what the file holds.
func (f FileInfo) WithRange(from, to uint64) FileInfo {
	f.From, f.To = from, to
	f.name = ""
	return f.As(f.Type)
}

// As names the same range and version under another type. The sibling has
// to be spelled the way this file is, or the openers do not find it.
func (f FileInfo) As(t Type) FileInfo {
	if f.To < f.From {
		panic(fmt.Errorf("file info To < From: %d < %d", f.To, f.From))
	}
	digits := rangeDigits(f.name)
	v4 := digits == rawBlockRangeDigits
	if digits == 0 {
		v4 = namedAsV4(t.Enum(), f.From, f.To)
	}
	var name string
	if v4 {
		name = FileNameV4(f.Version, f.From, f.To, t.Name()) + f.Ext
	} else {
		name = FileName(f.Version, f.From, f.To, t.Name()) + f.Ext
	}
	return FileInfo{
		Version: f.Version,
		From:    f.From,
		To:      f.To,
		Ext:     f.Ext,
		Type:    t,
		name:    name,
		Path:    filepath.Join(f.Dir(), name),
	}
}

func IdxFiles(dir string) (res []FileInfo, err error) {
	return FilesWithExt(dir, ".idx")
}

func Segments(dir string) (res []FileInfo, err error) {
	return FilesWithExt(dir, ".seg")
}

func TmpFiles(name string) (res []string, err error) {
	files, err := dir.ReadDir(name)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return []string{}, nil
		}
		return nil, err
	}

	for _, f := range files {
		if f.IsDir() || len(f.Name()) < 3 {
			continue
		}
		if filepath.Ext(f.Name()) != ".tmp" {
			continue
		}

		res = append(res, filepath.Join(name, f.Name()))
	}
	return res, nil
}

// ParseDir - reading dir (
func ParseDir(name string) (res []FileInfo, err error) {
	files, err := dir.ReadDir(name)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return []FileInfo{}, nil
		}
		return nil, err
	}
	return parseDirEntries(name, files)
}

func parseDirEntries(name string, files []os.DirEntry) (res []FileInfo, err error) {
	for _, f := range files {
		fileInfo, err := f.Info()
		if err != nil {
			// Deleted between ReadDir and this stat: merged-over segments are unlinked
			// concurrently with directory scans.
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			return nil, fmt.Errorf("ParseDir: %s: %w", name, err)
		}
		if f.IsDir() || fileInfo.Size() == 0 || len(f.Name()) < 3 {
			continue
		}

		meta, _, ok := ParseFileName(name, f.Name())
		if !ok || meta.Type == nil {
			continue
		}
		res = append(res, meta)
	}
	slices.SortFunc(res, func(i, j FileInfo) int {
		switch {
		case i.Version != j.Version:
			return i.Version.Cmp(j.Version)

		case i.From != j.From:
			return cmp.Compare(i.From, j.From)

		case i.To != j.To:
			return cmp.Compare(i.To, j.To)
		case i.Type != nil && j.Type != nil && i.Type.Enum() != j.Type.Enum():
			return cmp.Compare(i.Type.Enum(), j.Type.Enum())

		case i.TypeString != j.TypeString:
			return cmp.Compare(i.TypeString, j.TypeString)
		}

		return cmp.Compare(i.Ext, j.Ext)
	})
	return res, nil
}

func Hex2InfoHash(in string) (infoHash metainfo.Hash) {
	inHex, err := hex.DecodeString(in)
	if err != nil {
		panic(err)
	}
	copy(infoHash[:], inHex)
	return infoHash
}
