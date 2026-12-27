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

package snapshot

import (
	"os"
	"path/filepath"
	"slices"

	"github.com/erigontech/erigon/db/snaptype"
	// Registers the block snap types, whose declared index names are what
	// accessorTypesOf asks for.
	_ "github.com/erigontech/erigon/db/snaptype2"
)

// accessorExtsByPrimary maps a primary's extension to every extension an
// accessor of that kind can carry. A coordinate also groups primaries that are
// independent of each other — a domain's .kv, its history .v and its index .ef
// all carry the same (type, from, to) — so the extension is what separates
// "built from these bytes" from "covers the same range".
//
// Which of these a given set declares is per-entity and comes from the schema:
// see Members. This map answers only the kind question.
var accessorExtsByPrimary = map[string][]string{
	".kv":  {".kvi", ".bt", ".kvei"},
	".v":   {".vi"},
	".ef":  {".efi"},
	".seg": {".idx"},
}

// AccessorsOf returns the candidates that are accessors of primary: same
// coordinate, and an extension built from that primary's kind. Set members
// carry independent version prefixes (v2.2-commitment.330-331.kv pairs with
// v2.1-commitment.330-331.kvi), which is why they are matched on coordinate
// rather than by string surgery on the name.
func AccessorsOf(primary string, candidates []string) []string {
	exts, ok := declaredAccessorExts(primary)
	if !ok {
		return nil
	}
	coord, ok := CoordinateOf(primary)
	if !ok {
		return nil
	}
	types := accessorTypesOf(coord.Type)
	var out []string
	for _, c := range candidates {
		if !slices.Contains(exts, filepath.Ext(c)) {
			continue
		}
		cc, ok := CoordinateOf(c)
		if !ok || cc.From != coord.From || cc.To != coord.To {
			continue
		}
		if slices.Contains(types, cc.Type) {
			out = append(out, c)
		}
	}
	return out
}

// accessorTypesOf names the coordinate types an accessor of this primary can
// carry. A segment's indexes are named after the index rather than the segment,
// so a transactions segment owns both transactions.idx and
// transactions-to-block.idx, and the declaring type is what lists them.
// Everything else's accessors share the primary's own name.
func accessorTypesOf(coordType string) []string {
	t, ok := snaptype.ParseFileType(coordType)
	if !ok {
		return []string{coordType}
	}
	types := []string{coordType}
	for _, idx := range t.Indexes() {
		if !slices.Contains(types, idx.Name) {
			types = append(types, idx.Name)
		}
	}
	return types
}

// declaredAccessorExts names the accessor extensions the schema declares for
// this primary's set. It is the membership question asked by extension, for
// callers that match on coordinate because a member's version prefix is
// independent of its primary's.
func declaredAccessorExts(primary string) ([]string, bool) {
	info, _, _ := snaptype.ParseFileName("", primary)
	if info.TypeString == "" {
		return nil, false
	}
	if info.Ext == ".seg" {
		return accessorExtsByPrimary[".seg"], true
	}
	decls, ok := declaredAccessors(info.TypeString, info.Ext)
	if !ok {
		return nil, false
	}
	exts := make([]string, 0, len(decls))
	for _, d := range decls {
		exts = append(exts, d.ext)
	}
	return exts, true
}

// HasAccessors reports whether a file of this name is a primary that accessors
// are built from.
func HasAccessors(name string) bool {
	_, ok := accessorExtsByPrimary[filepath.Ext(name)]
	return ok
}

// AccessorsOnDisk returns the snap-dir-relative names of the accessors present
// under snapDir that were built from primary. A set member's version prefix is
// independent of the primary's, so members cannot be named outright — the
// directories that can hold them are read and matched on coordinate instead.
//
// Answering for many primaries at once costs a directory read and a name parse
// per candidate each time; use AccessorIndex for that.
func AccessorsOnDisk(snapDir, primary string) []string {
	if _, ok := accessorExtsByPrimary[filepath.Ext(primary)]; !ok {
		return nil
	}
	return AccessorsOf(primary, snapDirCandidates(snapDir))
}

func snapDirCandidates(snapDir string) []string {
	var candidates []string
	for _, sub := range []string{"", "domain", "history", "idx", "accessor"} {
		entries, err := os.ReadDir(filepath.Join(snapDir, sub))
		if err != nil {
			continue
		}
		for _, e := range entries {
			if e.IsDir() {
				continue
			}
			candidates = append(candidates, filepath.ToSlash(filepath.Join(sub, e.Name())))
		}
	}
	return candidates
}

// PrimaryOnDisk reports whether the primary of the set this file belongs to is
// on disk. The symmetric question to AccessorsOnDisk, and the one a member has
// to ask: a primary's accessors can be built from it, but nothing produces a
// primary from the files that describe it, so a member whose primary is absent
// describes nothing. Names the schema cannot resolve answer true — the question
// was not askable, which is not the same as answered no.
//
// Answering for one member costs a reading of the snapshot directories; use
// AccessorIndex.HasPrimary to answer for many from one.
func PrimaryOnDisk(snapDir, member string) bool {
	if snapDir == "" {
		return true
	}
	return NewAccessorIndex(snapDir).HasPrimary(member)
}

// AccessorIndex answers AccessorsOnDisk's question for many primaries from one
// reading of the snapshot directories. It is a snapshot of the disk at the
// moment it was built, so callers rebuild it as often as they need the answer
// to be fresh.
type AccessorIndex struct {
	present map[Coordinate]map[string]bool
	primary map[Coordinate]map[string]bool
	// askable records that there was a directory to read. Without one the
	// index holds no answer about a primary, which is not the same as an
	// answer of no — see HasPrimary.
	askable bool
}

func NewAccessorIndex(snapDir string) *AccessorIndex {
	ix := &AccessorIndex{
		present: map[Coordinate]map[string]bool{},
		primary: map[Coordinate]map[string]bool{},
		askable: snapDir != "",
	}
	for _, name := range snapDirCandidates(snapDir) {
		ext := filepath.Ext(name)
		into := ix.present
		if !isAccessorExt(ext) {
			if _, isPrimary := accessorExtsByPrimary[ext]; !isPrimary {
				continue
			}
			into = ix.primary
		}
		coord, ok := CoordinateOf(name)
		if !ok {
			continue
		}
		if into[coord] == nil {
			into[coord] = map[string]bool{}
		}
		into[coord][ext] = true
	}
	return ix
}

// HasPrimary reports whether the primary of the member's set is on disk. Both
// halves of the question come from PrimaryOf and neither from the member: a
// member names a different thing from the file it describes, so its own
// coordinate can land in a bucket no primary fills — transactions-to-block.idx
// parses as a type of its own — and the version prefix it carries is whatever
// wrote it, so the spelled name asks disk about a file that may never have
// existed. PrimaryOf names the right type and extension; the coordinate it
// yields finds the file whatever version wrote it.
//
// Names the schema cannot resolve answer true, as PrimaryOnDisk does, and so
// does an index with no directory behind it: the question was never askable.
func (ix *AccessorIndex) HasPrimary(member string) bool {
	if !ix.askable {
		return true
	}
	primary, ok := PrimaryOf(member)
	if !ok {
		return true
	}
	coord, ok := CoordinateOf(primary)
	if !ok {
		return true
	}
	return ix.primary[coord][filepath.Ext(primary)]
}

// Has reports whether every accessor the primary's set declares is on disk.
// One of two present is a set still missing an index, so answering on any one
// of them would advance a primary whose other accessor was never built.
func (ix *AccessorIndex) Has(primary string) bool {
	members, ok := Members(primary)
	if !ok {
		return false
	}
	for _, m := range members {
		if m.Role != RoleAccessor {
			continue
		}
		coord, ok := CoordinateOf(m.Name)
		if !ok || !ix.present[coord][filepath.Ext(m.Name)] {
			return false
		}
	}
	return true
}

func isAccessorExt(ext string) bool {
	for _, exts := range accessorExtsByPrimary {
		if slices.Contains(exts, ext) {
			return true
		}
	}
	return false
}
