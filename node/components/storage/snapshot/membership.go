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
	"fmt"
	"path"

	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/db/version"
)

// SetRole is a member's role in its set.
type SetRole int

const (
	// RolePrimary is the bytes every other member describes.
	RolePrimary SetRole = iota
	// RoleAccessor is built from the primary's bytes and is useless without them.
	RoleAccessor
	// RoleMetainfo is the hash of one member's bytes.
	RoleMetainfo
)

func (r SetRole) String() string {
	switch r {
	case RolePrimary:
		return "primary"
	case RoleAccessor:
		return "accessor"
	case RoleMetainfo:
		return "metainfo"
	}
	return "unknown"
}

// SetMember is one file of a set.
type SetMember struct {
	Name string
	Role SetRole
	// Of names the member whose bytes a RoleMetainfo hashes.
	Of string
}

// spec:Lookup.Constituents
// spec:Lookup.complete
// spec:Lookup.a_set_missing_one_constituent_is_not_complete
// spec:Lookup.an_undeclared_constituent_is_not_missing
// spec:Lookup.a_present_constituent_does_not_make_the_set_held
//
// Members returns the files the set whose primary this is declares.
//
// The declaration comes from the schema that produces the set, never from what
// happens to be on disk: a member that is absent is one the set is still
// waiting for, not one the set does not have. Which accessors exist is
// per-entity — accounts carries a .bt and a .kvei, commitment a .kvi — so a
// single extension map is right for no entity in particular.
//
// Names are returned as snapshot-directory-relative layout paths, whichever
// spelling the primary was given in, because the subdirectory is a property of
// the member's kind rather than of how the caller spelled its primary.
func Members(primary string) ([]SetMember, bool) {
	info, _, _ := snaptype.ParseFileName("", primary)
	if info.TypeString == "" || info.To == 0 {
		return nil, false
	}
	accessors, ok := declaredAccessors(info.TypeString, info.Ext)
	if !ok {
		return nil, false
	}

	members := []SetMember{{Name: layoutPath(primaryDir(info.Ext), path.Base(primary)), Role: RolePrimary}}
	if info.Ext == ".seg" {
		members = append(members, blockIndexes(info)...)
	} else {
		for _, a := range accessors {
			members = append(members, SetMember{Name: stateMemberName(a, info), Role: RoleAccessor})
		}
	}

	withBytes := members
	for _, m := range withBytes {
		members = append(members, SetMember{Name: m.Name + ".torrent", Role: RoleMetainfo, Of: m.Name})
	}
	return members, true
}

// primaryDir is the snapshot subdirectory a primary of this kind lives in.
func primaryDir(ext string) string {
	switch ext {
	case ".kv":
		return "domain"
	case ".v":
		return "history"
	case ".ef":
		return "idx"
	}
	return ""
}

func layoutPath(sub, name string) string {
	if sub == "" {
		return name
	}
	return path.Join(sub, name)
}

// accessorDecl is one accessor a schema declares for a primary.
type accessorDecl struct {
	ext string
	sub string // snapshot subdirectory the accessor is written to
	ver version.Versions
}

func declaredAccessors(typeString, primaryExt string) ([]accessorDecl, bool) {
	switch primaryExt {
	case ".seg":
		_, ok := snaptype.ParseFileType(typeString)
		return nil, ok
	case ".kv":
		d, err := kv.String2Domain(typeString)
		if err != nil {
			return nil, false
		}
		cfg := statecfg.Schema.GetDomainCfg(d)
		var out []accessorDecl
		if cfg.Accessors.Has(statecfg.AccessorBTree) {
			out = append(out, accessorDecl{".bt", "domain", cfg.FileVersion.AccessorBT})
		}
		if cfg.Accessors.Has(statecfg.AccessorExistence) {
			out = append(out, accessorDecl{".kvei", "domain", cfg.FileVersion.AccessorKVEI})
		}
		if cfg.Accessors.Has(statecfg.AccessorHashMap) {
			out = append(out, accessorDecl{".kvi", "domain", cfg.FileVersion.AccessorKVI})
		}
		return out, true
	case ".v":
		d, err := kv.String2Domain(typeString)
		if err != nil {
			return nil, false
		}
		h := statecfg.Schema.GetDomainCfg(d).Hist
		if !h.Accessors.Has(statecfg.AccessorHashMap) {
			return nil, true
		}
		return []accessorDecl{{".vi", "accessor", h.FileVersion.AccessorVI}}, true
	case ".ef":
		ii, ok := invertedIdxCfg(typeString)
		if !ok {
			return nil, false
		}
		if !ii.Accessors.Has(statecfg.AccessorHashMap) {
			return nil, true
		}
		return []accessorDecl{{".efi", "accessor", ii.FileVersion.AccessorEFI}}, true
	}
	return nil, false
}

// invertedIdxCfg resolves the inverted index a type name refers to. A domain's
// name reaches its history index; the standalone indexes are named outright.
func invertedIdxCfg(typeString string) (statecfg.InvIdxCfg, bool) {
	if d, err := kv.String2Domain(typeString); err == nil {
		return statecfg.Schema.GetDomainCfg(d).Hist.IiCfg, true
	}
	ii, err := kv.String2InvertedIdx(typeString)
	if err != nil {
		return statecfg.InvIdxCfg{}, false
	}
	cfg := statecfg.Schema.GetIICfg(ii)
	return cfg, cfg.FilenameBase != ""
}

// stateMemberName spells an accessor the way its builder writes it. A
// txNum-named set carries v4.0 throughout; a step-named one carries the
// schema's current version for that accessor.
func stateMemberName(a accessorDecl, info snaptype.FileInfo) string {
	ver := a.ver.Current
	if info.Version.GreaterOrEqual(version.V4_0) {
		ver = version.V4_0
	}
	name := fmt.Sprintf("%s-%s.%d-%d%s", ver.String(), info.TypeString, info.From, info.To, a.ext)
	return layoutPath(a.sub, name)
}

func blockIndexes(info snaptype.FileInfo) []SetMember {
	t, ok := snaptype.ParseFileType(info.TypeString)
	if !ok {
		return nil
	}
	var out []SetMember
	for _, name := range t.IdxFileNames(info.From, info.To) {
		out = append(out, SetMember{Name: name, Role: RoleAccessor})
	}
	return out
}

// PrimaryOf names the primary of the set a file belongs to. Members reach the
// inventory in whatever order they finish, so the set a member joins has to be
// nameable from the member itself rather than only from its primary.
func PrimaryOf(member string) (string, bool) {
	key, ok := SetKeyOf(member)
	if !ok {
		return "", false
	}
	if key.Primary == ".seg" {
		t, parsed := snaptype.ParseFileType(key.Type)
		if !parsed {
			return "", false
		}
		return t.Enum().FileName(key.From, key.To), true
	}
	ver, ok := primaryVersion(key.Type, key.Primary)
	if !ok {
		return "", false
	}
	if info, _, _ := snaptype.ParseFileName("", member); info.Version.GreaterOrEqual(version.V4_0) {
		ver = version.V4_0
	}
	name := fmt.Sprintf("%s-%s.%d-%d%s", ver.String(), key.Type, key.From, key.To, key.Primary)
	return layoutPath(primaryDir(key.Primary), name), true
}

// primaryVersion is the version the schema writes a primary of this kind at.
func primaryVersion(typeString, primaryExt string) (version.Version, bool) {
	switch primaryExt {
	case ".kv":
		d, err := kv.String2Domain(typeString)
		if err != nil {
			return version.Version{}, false
		}
		return statecfg.Schema.GetDomainCfg(d).KVVersion(), true
	case ".v":
		d, err := kv.String2Domain(typeString)
		if err != nil {
			return version.Version{}, false
		}
		return statecfg.Schema.GetDomainCfg(d).Hist.FileVersion.DataV.Current, true
	case ".ef":
		ii, ok := invertedIdxCfg(typeString)
		if !ok {
			return version.Version{}, false
		}
		return ii.FileVersion.DataEF.Current, true
	}
	return version.Version{}, false
}
