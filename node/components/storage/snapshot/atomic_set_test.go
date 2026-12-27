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
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/snaptype"
	snaptype2 "github.com/erigontech/erigon/db/snaptype2"
	"github.com/erigontech/erigon/db/state/statecfg"
)

func TestAccessorsOf_PairsAcrossIndependentVersionPrefixes(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	got := AccessorsOf("domain/v2.2-commitment.355-356.kv", []string{
		"domain/v2.1-commitment.355-356.kvi",
	})
	require.Equal(t, []string{"domain/v2.1-commitment.355-356.kvi"}, got)
}

// A coordinate also groups primaries that are built independently of each
// other. Discarding a domain .kv must not take the history .v or index .ef
// with it.
func TestAccessorsOf_SkipsSameCoordinatePrimaries(t *testing.T) {
	got := AccessorsOf("domain/v2.0-accounts.355-356.kv", []string{
		"domain/v2.0-accounts.355-356.bt",
		"domain/v1.2-accounts.355-356.kvei",
		"history/v2.1-accounts.355-356.v",
		"idx/v3.1-accounts.355-356.ef",
		"accessor/v1.2-accounts.355-356.vi",
		"accessor/v2.1-accounts.355-356.efi",
	})
	require.Equal(t, []string{
		"domain/v2.0-accounts.355-356.bt",
		"domain/v1.2-accounts.355-356.kvei",
	}, got)
}

// A segment's indexes are named after the index, not the segment: a
// transactions .seg owns transactions.idx and transactions-to-block.idx. The
// second carries a different type string, so matching the segment's own name
// finds only half the set and leaves the other half to be measured against a
// hash of bytes that are gone.
func TestAccessorsOf_SegmentTakesEveryIndexItsTypeDeclares(t *testing.T) {
	got := AccessorsOf("v1.1-003960-003970-transactions.seg", []string{
		"v2.0-003960-003970-transactions.idx",
		"v2.0-003960-003970-transactions-to-block.idx",
	})
	require.ElementsMatch(t, []string{
		"v2.0-003960-003970-transactions.idx",
		"v2.0-003960-003970-transactions-to-block.idx",
	}, got)
}

// The broadened name set is the declaring type's own, so a headers segment
// does not acquire another type's index over the same range.
func TestAccessorsOf_SegmentDoesNotTakeAnotherTypesIndex(t *testing.T) {
	got := AccessorsOf("v1.1-003960-003970-headers.seg", []string{
		"v2.0-003960-003970-headers.idx",
		"v2.0-003960-003970-bodies.idx",
		"v2.0-003960-003970-transactions-to-block.idx",
	})
	require.Equal(t, []string{"v2.0-003960-003970-headers.idx"}, got)
}

func TestAccessorsOf_SkipsOtherRanges(t *testing.T) {
	got := AccessorsOf("domain/v2.2-commitment.355-356.kv", []string{
		"domain/v2.1-commitment.354-355.kvi",
		"domain/v2.1-commitment.355-357.kvi",
	})
	require.Empty(t, got)
}

func TestAccessorsOf_HistoryAndIdxTakeOnlyTheirOwnAccessor(t *testing.T) {
	require.Equal(t, []string{"accessor/v1.2-accounts.355-356.vi"},
		AccessorsOf("history/v2.1-accounts.355-356.v", []string{
			"accessor/v1.2-accounts.355-356.vi",
			"accessor/v2.1-accounts.355-356.efi",
		}))
	require.Equal(t, []string{"accessor/v2.1-accounts.355-356.efi"},
		AccessorsOf("idx/v3.1-accounts.355-356.ef", []string{
			"accessor/v1.2-accounts.355-356.vi",
			"accessor/v2.1-accounts.355-356.efi",
		}))
}

func TestAccessorsOf_UnknownPrimaryHasNoSet(t *testing.T) {
	require.Empty(t, AccessorsOf("salt-state.txt", []string{"salt-state.txt"}))
}

// Asking the disk per primary costs a directory read and a name parse per
// candidate, so a sweep over N primaries re-reads the same directories N times
// and parses N×M names. The index reads them once and answers by coordinate:
// the member count it implies must match what the per-file scan finds.
func TestAccessorIndex_AnswersAsThePerFileScanDoes(t *testing.T) {
	snapDir := t.TempDir()
	files := []string{
		"v1.1-025050-025060-headers.seg",
		"v2.0-025050-025060-headers.idx",
		"v1.1-025060-025070-headers.seg",
		"domain/v2.2-commitment.355-356.kv",
		"domain/v2.1-commitment.355-356.kvi",
		"history/v2.1-accounts.355-356.v",
	}
	for _, f := range files {
		path := filepath.Join(snapDir, filepath.FromSlash(f))
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
		require.NoError(t, os.WriteFile(path, []byte("x"), 0o644))
	}

	ix := NewAccessorIndex(snapDir)
	for _, primary := range []string{
		"v1.1-025050-025060-headers.seg",
		"v1.1-025060-025070-headers.seg",
		"domain/v2.2-commitment.355-356.kv",
		"history/v2.1-accounts.355-356.v",
	} {
		members, ok := Members(primary)
		require.True(t, ok, "%s declares no set", primary)
		declared := len(namesByRole(members, RoleAccessor))
		require.Equal(t, len(AccessorsOnDisk(snapDir, primary)) == declared, ix.Has(primary),
			"index disagrees with the per-file scan for %s", primary)
	}
}

func TestAccessorIndex_EmptyDirHasNothing(t *testing.T) {
	ix := NewAccessorIndex(t.TempDir())
	require.False(t, ix.Has("v1.1-025050-025060-headers.seg"))
}

func writeSnapFiles(t *testing.T, snapDir string, names ...string) {
	t.Helper()
	for _, f := range names {
		p := filepath.Join(snapDir, filepath.FromSlash(f))
		require.NoError(t, os.MkdirAll(filepath.Dir(p), 0o755))
		require.NoError(t, os.WriteFile(p, []byte("x"), 0o644))
	}
}

// LifecycleIndexed means a primary's accessors are on disk — all of them. An
// accounts set declares a btree and an existence filter; one of the two is a
// set still missing an index, and advancing it hands readers a primary whose
// btree was never built.
func TestAccessorIndex_PartialAccessorSetIsNotAccessored(t *testing.T) {
	const kv = "domain/v2.0-accounts.355-356.kv"
	snapDir := t.TempDir()
	writeSnapFiles(t, snapDir, kv, "domain/v1.2-accounts.355-356.kvei")

	require.False(t, NewAccessorIndex(snapDir).Has(kv),
		"an accounts set with no .bt is not accessored")

	writeSnapFiles(t, snapDir, "domain/v2.0-accounts.355-356.bt")
	require.True(t, NewAccessorIndex(snapDir).Has(kv),
		"the complete set is accessored")
}

// A member names its own set, so the question "is my primary here" is askable
// from the member itself. Answered no, the member is a part.
func TestPrimaryOnDisk(t *testing.T) {
	snapDir := t.TempDir()
	const primary = "domain/v3.0-commitment.410-411.kv"
	const accessor = "domain/v2.0-commitment.410-411.bt"

	if PrimaryOnDisk(snapDir, accessor) {
		t.Errorf("PrimaryOnDisk(%q) = true with no primary on disk", accessor)
	}

	path := filepath.Join(snapDir, filepath.FromSlash(primary))
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
	require.NoError(t, os.WriteFile(path, []byte("x"), 0o644))

	if !PrimaryOnDisk(snapDir, accessor) {
		t.Errorf("PrimaryOnDisk(%q) = false with its primary on disk", accessor)
	}
	if !PrimaryOnDisk(snapDir, primary) {
		t.Errorf("PrimaryOnDisk(%q) = false for the primary itself", primary)
	}
}

// A name the schema cannot resolve leaves the question unasked, which is not
// the same as answered no: holding such a file back would strand it.
func TestPrimaryOnDiskAnswersTrueWhenUnaskable(t *testing.T) {
	if !PrimaryOnDisk("", "domain/v2.0-commitment.410-411.bt") {
		t.Error("PrimaryOnDisk with no snapshot directory must not hold a member back")
	}
	if !PrimaryOnDisk(t.TempDir(), "not-a-snapshot-name") {
		t.Error("PrimaryOnDisk for an unresolvable name must not hold a member back")
	}
}

// A primary's version prefix is whatever wrote it, which need not be the one
// the schema writes now — a datadir keeps files from older builds and a peer
// serves what it has. Spelling the question from the schema asks disk about a
// file that was never written under that name and answers "absent" about one
// sitting beside it, which holds a primary back from its own set for ever.
func TestPrimaryOnDiskMatchesOnCoordinateNotSpelling(t *testing.T) {
	snapDir := t.TempDir()
	// The schema writes rcache values at a later version than this file carries.
	const onDisk = "domain/v3.0-rcache.0-256.kv"
	const accessor = "domain/v2.0-rcache.0-256.kvi"

	schemaSpelling, ok := PrimaryOf(onDisk)
	require.True(t, ok)
	require.NotEqual(t, onDisk, schemaSpelling,
		"this test is only meaningful while the schema spells this primary differently")

	path := filepath.Join(snapDir, filepath.FromSlash(onDisk))
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
	require.NoError(t, os.WriteFile(path, []byte("x"), 0o644))

	require.True(t, PrimaryOnDisk(snapDir, onDisk),
		"a primary on disk is not absent because the schema would spell it differently")
	require.True(t, PrimaryOnDisk(snapDir, accessor),
		"the primary of this accessor's coordinate is on disk")
}

// Block accessors carry their own version too, independent of the .seg they
// index.
func TestPrimaryOnDiskMatchesABlockSegUnderAnotherVersion(t *testing.T) {
	snapDir := t.TempDir()
	const seg = "v1.1-004261-004262-headers.seg"
	const idx = "v2.0-004261-004262-headers.idx"

	require.False(t, PrimaryOnDisk(snapDir, idx), "nothing on disk yet")

	require.NoError(t, os.WriteFile(filepath.Join(snapDir, seg), []byte("x"), 0o644))
	require.True(t, PrimaryOnDisk(snapDir, idx),
		"the .seg of this coordinate is on disk whatever version it carries")
}

// A secondary accessor names a different thing from the file it indexes:
// transactions-to-block.idx parses as its own type, so the member's own
// coordinate lands in a bucket no primary ever fills. The primary's coordinate
// is PrimaryOf's to give; the member's is not its own answer.
func TestPrimaryOnDiskMatchesASecondaryAccessorToItsSeg(t *testing.T) {
	snapDir := t.TempDir()
	const seg = "v1.1-004261-004262-transactions.seg"
	const idx = "v2.0-004261-004262-transactions-to-block.idx"

	own, ok := CoordinateOf(idx)
	require.True(t, ok)
	primary, ok := PrimaryOf(idx)
	require.True(t, ok)
	ofPrimary, ok := CoordinateOf(primary)
	require.True(t, ok)
	require.NotEqual(t, ofPrimary, own,
		"this test is only meaningful while the accessor parses as its own type")

	require.False(t, PrimaryOnDisk(snapDir, idx), "nothing on disk yet")
	require.NoError(t, os.WriteFile(filepath.Join(snapDir, seg), []byte("x"), 0o644))
	require.True(t, PrimaryOnDisk(snapDir, idx),
		"the .seg this accessor indexes is on disk")
}

// Every declared member must find its primary, for every type the schema
// knows. Two members got this wrong in turn — a primary whose version the
// schema no longer writes, and a secondary accessor that parses as its own
// type — so check the whole declaration rather than the case that bit.
func TestPrimaryOnDiskAnswersForEveryDeclaredMember(t *testing.T) {
	primaries := make([]string, 0, len(AllDomains)+2*len(snaptype2.BlockSnapshotTypes))
	for _, d := range AllDomains {
		p, ok := PrimaryOf(fmt.Sprintf("domain/v1.0-%s.0-1.kv", d))
		require.Truef(t, ok, "no primary for domain %s", d)
		primaries = append(primaries, p)
	}
	for _, bt := range snaptype2.BlockSnapshotTypes {
		aligned := bt.Enum().FileName(0, 1000)
		info, _, _ := snaptype.ParseFileName("", aligned)
		primaries = append(primaries, aligned,
			fmt.Sprintf("%s-4100000-4152462-%s.seg", info.Version.String(), bt.Name()))
	}

	for _, primary := range primaries {
		t.Run(primary, func(t *testing.T) {
			members, ok := Members(primary)
			require.True(t, ok)
			require.Greater(t, len(members), 1, "a set with no members proves nothing here")

			snapDir := t.TempDir()
			for _, m := range members {
				require.Falsef(t, PrimaryOnDisk(snapDir, m.Name),
					"%s: nothing is on disk yet", m.Name)
			}

			path := filepath.Join(snapDir, filepath.FromSlash(primary))
			require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
			require.NoError(t, os.WriteFile(path, []byte("x"), 0o644))

			for _, m := range members {
				require.Truef(t, PrimaryOnDisk(snapDir, m.Name),
					"%s: its primary %s is on disk", m.Name, primary)
			}
		})
	}
}

// The block convention names thousands of blocks, so spelling a primary back
// from the schema loses the end of a range that is not a multiple of a
// thousand. A coordinate is read off the member, never re-spelled.
func TestPrimaryOnDiskMatchesABlockSegAtAJaggedBoundary(t *testing.T) {
	snapDir := t.TempDir()
	const seg = "v1.1-4100000-4152462-headers.seg"
	const idx = "v2.0-4100000-4152462-headers.idx"

	require.False(t, PrimaryOnDisk(snapDir, idx), "nothing on disk yet")

	require.NoError(t, os.WriteFile(filepath.Join(snapDir, seg), []byte("x"), 0o644))
	require.True(t, PrimaryOnDisk(snapDir, idx),
		"the .seg of this coordinate is on disk whatever spelling the schema would choose")
}
