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

package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"

	"github.com/anacrolix/torrent/metainfo"
	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v3"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/downloader"
	"github.com/erigontech/erigon/db/integrity"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/execution/chain/networkname"
	"github.com/erigontech/erigon/node/ethconfig"
)

const repairSpan = snaptype.CaplinMergeLimit

type repairFixture struct {
	*fillFixture
	dirs     datadir.Dirs
	from, to uint64
	roots    map[uint64]common.Hash
	words    map[uint64][]byte
}

func newRepairFixture(t *testing.T, from uint64, damaged ...uint64) *repairFixture {
	t.Helper()
	dirs := datadir.New(t.TempDir())
	unlock, err := dirs.TryFlock()
	require.NoError(t, err)
	unlock()
	db, err := openCaplinDB(t.Context(), dirs.CaplinIndexing, false)
	require.NoError(t, err)
	defer db.Close()
	f := &repairFixture{
		fillFixture: newFillFixture(t),
		dirs:        dirs,
		from:        from,
		to:          from + uint64(len(damaged))*repairSpan,
		roots:       make(map[uint64]common.Hash),
		words:       make(map[uint64][]byte),
	}
	f.db = db
	for start := from; start <= f.to; start += repairSpan {
		end := start + repairSpan
		f.roots[start] = f.addBlock(start, 1)
		if start < f.to {
			f.roots[start+1] = f.addBlock(start+1, 0)
			f.roots[start+4099] = f.addBlock(start+4099, 2)
			f.roots[end-1] = f.addBlock(end-1, 1)
		}
		f.writeBeaconSegment(start)
		writeCapcliSnapshotSegment(t, dirs, snaptype.BlobSidecars, start, end, func(slot uint64) []byte {
			sidecars := f.sidecars[f.roots[slot]]
			if len(sidecars) == 0 {
				return nil
			}
			var word []byte
			for _, sidecar := range sidecars {
				word, err = sidecar.EncodeSSZ(word)
				require.NoError(t, err)
			}
			f.words[slot] = word
			if slices.Contains(damaged, slot) {
				if slot == start {
					return nil
				}
				word = bytes.Clone(word)
				word[len(word)-1] ^= 1
			}
			return word
		})
		for _, name := range repairFiles(start)[2:] {
			require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, name), []byte("original "+name), 0o644))
		}
	}
	return f
}

func (f *repairFixture) writeBeaconSegment(start uint64) {
	f.t.Helper()
	writeCapcliSnapshotSegment(f.t, f.dirs, snaptype.BeaconBlocks, start, start+repairSpan, func(slot uint64) []byte {
		if block := f.blocks.blocks[slot]; block != nil {
			return capcliBlockSnapshotWord(f.t, block)
		}
		return nil
	})
}

func repairFiles(start uint64) []string {
	end := start + repairSpan
	seg := snaptype.BlobSidecars.FileInfo("", start, end).Name()
	idx := snaptype.BlobSidecars.IdxFileNames(start, end)[0]
	return []string{seg, idx, seg + ".torrent", idx + ".torrent"}
}

func (f *repairFixture) originals(start uint64) map[string][]byte {
	f.t.Helper()
	files := make(map[string][]byte)
	for _, name := range repairFiles(start) {
		data, err := os.ReadFile(filepath.Join(f.dirs.Snap, name))
		require.NoError(f.t, err)
		files[name] = data
	}
	return files
}

func (f *repairFixture) checkOriginals(files map[string][]byte) {
	f.t.Helper()
	for name, want := range files {
		got, err := os.ReadFile(filepath.Join(f.dirs.Snap, name))
		require.NoError(f.t, err)
		require.Truef(f.t, bytes.Equal(want, got), "%s changed from %x to %x", name, sha256.Sum256(want), sha256.Sum256(got))
	}
}

func (f *repairFixture) checkRepaired(to uint64) {
	t := f.t
	t.Helper()
	dirs := f.dirs
	if to < f.to {
		dirs = datadir.New(t.TempDir())
		for _, typ := range []snaptype.Type{snaptype.BeaconBlocks, snaptype.BlobSidecars} {
			for _, name := range []string{typ.FileInfo("", f.from, to).Name(), typ.IdxFileNames(f.from, to)[0]} {
				require.NoError(t, os.Link(filepath.Join(f.dirs.Snap, name), filepath.Join(dirs.Snap, name)))
			}
		}
	}
	require.NoError(t, f.verify(dirs, to))
}

func (f *repairFixture) verify(dirs datadir.Dirs, to uint64) error {
	t := f.t
	t.Helper()
	db, err := openCaplinDB(t.Context(), f.dirs.CaplinIndexing, true)
	require.NoError(t, err)
	defer db.Close()
	cfg := &clparams.MainnetBeaconConfig
	sn := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, cfg, dirs, log.New())
	defer sn.Close()
	require.NoError(t, sn.OpenFolder())
	if err := integrity.CheckCaplinBlobSidecars(t.Context(), db, sn, cfg, f.from, true, true, nil, log.New()); err != nil {
		return err
	}
	view := sn.View()
	defer view.Close()
	next := f.from
	for _, segment := range view.BlobSidecars() {
		if next == to {
			break
		}
		from, end := segment.Src().GetRange()
		require.Equal(t, next, from)
		require.Equal(t, from+repairSpan, end)
		require.NotNil(t, segment.Src().Index())
		for slot := from; slot < end; slot++ {
			got, err := segment.Get(slot)
			require.NoError(t, err, "slot %d", slot)
			if want := f.words[slot]; !bytes.Equal(want, got) {
				t.Fatalf("slot %d: got %d bytes (%x), want %d (%x)", slot, len(got), sha256.Sum256(got), len(want), sha256.Sum256(want))
			}
		}
		next = end
	}
	require.Equal(t, to, next)
	return nil
}

func (f *repairFixture) repair(from, to uint64, endpoints ...string) *BlobSnapshotsRepair {
	return &BlobSnapshotsRepair{
		chainCfg:     chainCfg{Chain: networkname.Mainnet},
		outputFolder: outputFolder{Datadir: f.dirs.DataDir},
		FromSlot:     from,
		ToSlot:       to,
		Endpoints:    endpoints,
	}
}

func (f *repairFixture) run(t *testing.T, from, to uint64, endpoints ...string) error {
	t.Helper()
	return f.repair(from, to, endpoints...).Run(t.Context())
}

func repairTree(t *testing.T, dir string) map[string][sha256.Size]byte {
	t.Helper()
	tree := make(map[string][sha256.Size]byte)
	require.NoError(t, filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		// A held flock makes LOCK unreadable on Windows, so only its presence is compared.
		if entry.IsDir() || path == filepath.Join(dir, "LOCK") {
			tree[path] = [sha256.Size]byte{}
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		tree[path] = sha256.Sum256(data)
		return nil
	}))
	return tree
}

func TestBlobSnapshotsRepairRestoresOnCancellation(t *testing.T) {
	f := newRepairFixture(t, fillTestSlot, fillTestSlot)
	before := repairTree(t, f.dirs.Snap)
	started := make(chan struct{})
	notify := sync.OnceFunc(func() { close(started) })
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		notify()
		<-r.Context().Done()
	}))
	defer server.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- f.repair(f.from, f.to, server.URL).Run(ctx) }()
	select {
	case <-started:
		cancel()
	case err := <-done:
		t.Fatalf("repair returned before the endpoint received a request: %v", err)
	}
	require.ErrorIs(t, <-done, context.Canceled)
	require.Equal(t, before, repairTree(t, f.dirs.Snap))
}

func TestBlobSnapshotsRepairRefusesLockedDatadirWithoutChanges(t *testing.T) {
	const from = fillTestSlot
	f := newRepairFixture(t, from, from)
	url, _ := f.endpoint(false)
	unlock, err := f.dirs.TryFlock()
	require.NoError(t, err)
	defer unlock()
	before := repairTree(t, f.dirs.DataDir)
	err = f.run(t, from, f.to, url)
	require.Equal(t, before, repairTree(t, f.dirs.DataDir))
	require.ErrorContains(t, err, "stop the node")
	require.NotContains(t, err.Error(), "stop Caplin")
	err = f.run(t, from, f.to+2*repairSpan, url)
	require.ErrorIs(t, err, datadir.ErrDataDirLocked)
	require.Equal(t, before, repairTree(t, f.dirs.DataDir))
}

func TestBlobSnapshotsRepairRefusesStandaloneCaplin(t *testing.T) {
	f := newRepairFixture(t, fillTestSlot, fillTestSlot)
	require.NoError(t, os.Rename(filepath.Join(f.dirs.DataDir, "LOCK"), filepath.Join(f.dirs.DataDir, "LOCK.caplin")))
	url, _ := f.endpoint(false)
	before := repairTree(t, f.dirs.DataDir)
	for _, tc := range []struct {
		name string
		to   uint64
	}{
		{"invalid range", f.to + 2*repairSpan},
		{"valid range", f.to},
	} {
		t.Run(tc.name, func(t *testing.T) {
			unlock, err := f.dirs.TryCaplinFlock()
			require.NoError(t, err)
			err = f.run(t, f.from, tc.to, url)
			unlock()
			require.ErrorIs(t, err, datadir.ErrDataDirLocked)
			require.ErrorContains(t, err, "stop Caplin")
			require.NotContains(t, err.Error(), "stop the node")
			require.Equal(t, before, repairTree(t, f.dirs.DataDir))
		})
	}
}

func TestBlobSnapshotsRepairRefusesInvalidBoundsWithoutChanges(t *testing.T) {
	const from = fillTestSlot
	const to = from + repairSpan
	const frontier = to + repairSpan
	f := newRepairFixture(t, from, from)
	f.writeBeaconSegment(frontier)
	url, _ := f.endpoint(false)
	before := repairTree(t, f.dirs.DataDir)
	for _, tc := range []struct {
		name     string
		from, to uint64
		bound    string
	}{
		{"partial start", from + 1, to, "from"},
		{"partial end", from, to - 1, "to"},
		{"whole length shifted", from + 1, to + 1, "from|to"},
		{"empty", from, from, "from|to"},
		{"reversed", to, from, "from|to"},
		{"past frontier", to, frontier + repairSpan, "frozen|frontier"},
		{"starts at frontier", frontier, frontier + repairSpan, "frozen|frontier"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := f.run(t, tc.from, tc.to, url)
			require.Equal(t, before, repairTree(t, f.dirs.DataDir))
			require.Error(t, err)
			require.Regexp(t, "(?i)\\b("+tc.bound+")(slot)?\\b", err.Error())
		})
	}
}

func TestBlobSnapshotsRepairAcceptsFrozenFrontier(t *testing.T) {
	f := newRepairFixture(t, fillTestSlot, fillTestSlot)
	for _, name := range repairFiles(f.to) {
		require.NoError(t, dir.RemoveFile(filepath.Join(f.dirs.Snap, name)))
	}
	sn := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, &clparams.MainnetBeaconConfig, f.dirs, log.New())
	require.NoError(t, sn.OpenFolder())
	frontier := sn.FrozenBlobs()
	sn.Close()
	require.Equal(t, f.to, frontier)
	root := f.roots[f.from]
	store, closeStore, err := (&BlobArchiveStoreFill{}).openBlobStore(t.Context(), f.dirs)
	require.NoError(t, err)
	err = store.WriteBlobSidecars(t.Context(), root, f.sidecars[root])
	closeStore()
	require.NoError(t, err)
	url, requests := f.endpoint(false)
	require.NoError(t, f.run(t, f.from, frontier, url))
	require.Positive(t, requestsFor(requests, root))
	f.checkRepaired(frontier)
	store, closeStore, err = (&BlobArchiveStoreFill{DryRun: true}).openBlobStore(t.Context(), f.dirs)
	require.NoError(t, err)
	defer closeStore()
	got, found, err := store.ReadBlobSidecars(t.Context(), f.from, root)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, f.sidecars[root], got)
}

func TestBlobSnapshotsRepairRefusesInvalidEndpointsWithoutChanges(t *testing.T) {
	f := newRepairFixture(t, fillTestSlot, fillTestSlot)
	url, requests := f.endpoint(false)
	before := repairTree(t, f.dirs.DataDir)
	for name, endpoints := range map[string][]string{
		"missing":              nil,
		"empty":                {""},
		"no scheme":            {"127.0.0.1:5052"},
		"wrong scheme":         {"ftp://127.0.0.1"},
		"no host":              {"http:///api"},
		"port only":            {"https://:5052"},
		"malformed host":       {"https://[::1"},
		"invalid after valid":  {url, "file:///api"},
		"invalid before valid": {"https:///api", url},
	} {
		t.Run(name, func(t *testing.T) {
			err := f.run(t, f.from, f.to, endpoints...)
			require.Equal(t, before, repairTree(t, f.dirs.DataDir))
			require.ErrorContains(t, err, "endpoint")
			require.Zero(t, requestsFor(requests, f.roots[f.from]))
		})
	}
}

func TestBlobSnapshotsRepairRestoresCanonicalWordsAndIndex(t *testing.T) {
	for _, slot := range []uint64{fillTestSlot, fillTestSlot + 4099, fillTestSlot + repairSpan - 1} {
		t.Run(fmt.Sprint(slot), func(t *testing.T) {
			f := newRepairFixture(t, fillTestSlot, slot)
			if slot != f.from {
				lock := fmt.Sprintf("'%s' = '3fe3c8bedc2c60447ce4080b685f13db2d4b0d53'\n", repairFiles(f.from)[0])
				require.NoError(t, os.WriteFile(f.dirs.PreverifiedPath(), []byte(lock), 0o644))
			}
			require.ErrorContains(t, f.verify(f.dirs, f.to), fmt.Sprint(slot))
			untouched := f.originals(f.to)
			delete(f.sidecars, f.roots[f.to])
			url, requests := f.endpoint(false)
			require.NoError(t, f.run(t, f.from, f.to, url))
			require.Positive(t, requestsFor(requests, f.roots[slot]), "slot %d", slot)
			require.Zero(t, requestsFor(requests, f.roots[f.to]), "exclusive end %d", f.to)
			f.checkOriginals(untouched)
			f.checkRepaired(f.to)
		})
	}
}

func (f *repairFixture) checkUnserved(slot uint64) {
	t := f.t
	t.Helper()
	before := f.originals(f.to - repairSpan)
	root := f.roots[slot]
	missing := &fillFixture{t: t, version: f.version, sidecars: maps.Clone(f.sidecars)}
	delete(missing.sidecars, root)
	url, requests := missing.endpoint(false)
	err := f.run(t, f.from, f.to, url)
	require.ErrorContains(t, err, fmt.Sprint(slot))
	require.Positive(t, requestsFor(requests, root), "slot %d", slot)
	f.checkOriginals(before)
	if f.to-f.from > repairSpan {
		f.checkRepaired(f.to - repairSpan)
	}
	good, _ := f.endpoint(false)
	require.NoError(t, f.run(t, f.from, f.to, good))
	f.checkRepaired(f.to)
}

func TestBlobSnapshotsRepairRestoresFilesForUnservedSlot(t *testing.T) {
	for _, slot := range []uint64{fillTestSlot, fillTestSlot + 4099, fillTestSlot + repairSpan - 1} {
		t.Run(fmt.Sprint(slot), func(t *testing.T) {
			f := newRepairFixture(t, fillTestSlot, slot)
			f.checkUnserved(slot)
		})
	}
}

func TestBlobSnapshotsRepairKeepsFirstSegmentWhenSecondFails(t *testing.T) {
	const second = fillTestSlot + repairSpan
	for _, slot := range []uint64{second, second + repairSpan - 1} {
		t.Run(fmt.Sprint(slot), func(t *testing.T) {
			f := newRepairFixture(t, fillTestSlot, fillTestSlot+4099, slot)
			f.checkUnserved(slot)
		})
	}
}

func TestBlobSnapshotsRepairRemovesTemporarySidecarsAndBackups(t *testing.T) {
	for _, damaged := range [][]uint64{{fillTestSlot}, {fillTestSlot, fillTestSlot + 2*repairSpan - 1}} {
		t.Run(fmt.Sprintf("%d segments", len(damaged)), func(t *testing.T) {
			f := newRepairFixture(t, fillTestSlot, damaged...)
			outside := f.roots[f.to]
			store, closeStore, err := (&BlobArchiveStoreFill{}).openBlobStore(t.Context(), f.dirs)
			require.NoError(t, err)
			err = store.WriteBlobSidecars(t.Context(), outside, f.sidecars[outside])
			closeStore()
			require.NoError(t, err)
			url, _ := f.endpoint(false)
			require.NoError(t, f.run(t, f.from, f.to, url))
			f.checkRepaired(f.to)
			store, closeStore, err = (&BlobArchiveStoreFill{DryRun: true}).openBlobStore(t.Context(), f.dirs)
			require.NoError(t, err)
			defer closeStore()
			for slot, root := range f.roots {
				got, found, err := store.ReadBlobSidecars(t.Context(), slot, root)
				require.NoError(t, err)
				if slot == f.to {
					require.True(t, found, "unrelated slot %d", slot)
					require.Len(t, got, 1)
					continue
				}
				require.False(t, found, "slot %d", slot)
				require.Empty(t, got, "slot %d", slot)
				count, err := store.KzgCommitmentsCount(t.Context(), root)
				require.NoError(t, err)
				require.Zero(t, count, "slot %d", slot)
				for i := range f.sidecars[root] {
					exists, err := store.BlobSidecarExists(t.Context(), slot, root, uint64(i))
					require.NoError(t, err)
					require.False(t, exists, "slot %d index %d", slot, i)
				}
			}
			require.NoDirExists(t, filepath.Join(f.dirs.DataDir, "blob-repair"))
			require.NoDirExists(t, filepath.Join(f.dirs.DataDir, "blob-repair.done"))
		})
	}
}

func TestBlobSnapshotsRepairRerunPreservesSegmentBytes(t *testing.T) {
	const from = fillTestSlot
	f := newRepairFixture(t, from, from+4099)
	url, _ := f.endpoint(false)
	require.NoError(t, f.run(t, from, f.to, url))
	f.checkRepaired(f.to)
	name := repairFiles(from)[0]
	first, err := os.ReadFile(filepath.Join(f.dirs.Snap, name))
	require.NoError(t, err)
	require.NoError(t, f.run(t, from, f.to, url))
	f.checkOriginals(map[string][]byte{name: first})
	f.checkRepaired(f.to)
}

func TestBlobSnapshotsRepairRollsBackOnIntegrityFailure(t *testing.T) {
	const from = fillTestSlot
	f := newRepairFixture(t, from, from+4099)
	f.blocks.blocks[from+1].Block.ProposerIndex++
	f.writeBeaconSegment(from)
	require.ErrorContains(t, f.verify(f.dirs, f.to), "beacon snapshot root does not match canonical root")
	before := f.originals(from)
	url, _ := f.endpoint(false)
	err := f.run(t, from, f.to, url)
	require.Error(t, err)
	require.Regexp(t, fmt.Sprintf("(?i)(%d|integrity|canonical root)", from+1), err.Error())
	f.checkOriginals(before)
}

func TestBlobSnapshotsRepairCommandUsesRepeatedEndpoints(t *testing.T) {
	const from = fillTestSlot
	f := newRepairFixture(t, from, from)
	other := newFillFixture(t)
	root := f.roots[from]
	other.sidecars[root] = f.sidecars[root]
	delete(f.sidecars, root)
	first, firstRequests := f.endpoint(false)
	second, secondRequests := other.endpoint(false)
	app := &cli.Command{Name: "capcli", Commands: commands()}
	require.NotNil(t, app.Command("blob-snapshots-repair"), "commands() returned nil for blob-snapshots-repair")
	require.NoError(t, app.Run(t.Context(), []string{
		"capcli", "blob-snapshots-repair", "--chain", networkname.Mainnet, "--datadir", f.dirs.DataDir,
		"--from-slot", strconv.FormatUint(from, 10), "--to-slot", strconv.FormatUint(f.to, 10),
		"--endpoint", first, "--endpoint", second,
	}))
	require.Positive(t, requestsFor(firstRequests, f.roots[f.to-1]))
	require.Positive(t, requestsFor(secondRequests, root))
	f.checkRepaired(f.to)
}

func newBloblessRepairFixture(t *testing.T) *repairFixture {
	t.Helper()
	f := &repairFixture{
		fillFixture: newFillFixture(t),
		dirs:        datadir.New(t.TempDir()),
		from:        fillTestSlot,
		to:          fillTestSlot + repairSpan,
	}
	db, err := openCaplinDB(t.Context(), f.dirs.CaplinIndexing, false)
	require.NoError(t, err)
	defer db.Close()
	f.db = db
	f.addBlock(f.from, 0)
	f.addBlock(f.to-1, 0)
	f.writeBeaconSegment(f.from)
	extra, err := blobSidecarAt(0).EncodeSSZ(nil)
	require.NoError(t, err)
	writeCapcliSnapshotSegment(t, f.dirs, snaptype.BlobSidecars, f.from, f.to, func(slot uint64) []byte {
		if slot == f.from {
			return extra
		}
		return nil
	})
	return f
}

func (f *repairFixture) checkPins(want map[string]string, updated ...string) {
	t := f.t
	t.Helper()
	want = maps.Clone(want)
	for _, name := range updated {
		mi, err := metainfo.LoadFromFile(filepath.Join(f.dirs.Snap, name+".torrent"))
		require.NoError(t, err)
		want[name] = mi.HashInfoBytes().HexString()
	}
	data, err := os.ReadFile(f.dirs.PreverifiedPath())
	require.NoError(t, err)
	got, err := downloader.ParseChainToml(data)
	require.NoError(t, err)
	require.Equal(t, want, got)
}

func TestBlobSnapshotsRepairUpdatesOnlyPinnedFiles(t *testing.T) {
	names := repairFiles(fillTestSlot)
	for name, pinned := range map[string][]string{
		"both":    names[:2],
		"segment": names[:1],
		"index":   names[1:2],
		"neither": nil,
	} {
		t.Run(name, func(t *testing.T) {
			f := newBloblessRepairFixture(t)
			pins := map[string]string{repairFiles(f.to)[0]: "3fe3c8bedc2c60447ce4080b685f13db2d4b0d53"}
			for _, name := range pinned {
				pins[name] = "df22cd298040367bc23b2e8af130f4406bdb6d73"
			}
			require.NoError(t, os.WriteFile(f.dirs.PreverifiedPath(), downloader.BuildTomlFromMap(pins), 0o444))
			require.NoError(t, f.run(t, f.from, f.to, "http://beacon.example"))
			f.checkPins(pins, pinned...)
			for _, name := range names[2:] {
				require.FileExists(t, filepath.Join(f.dirs.Snap, name))
			}
			require.NoError(t, integrity.VerifyTorrentFiles(t.Context(), f.dirs.Snap, true, log.New()))
		})
	}
}

func TestBlobSnapshotsRepairBuildsTorrentsWithoutCreatingLock(t *testing.T) {
	f := newBloblessRepairFixture(t)
	require.NoError(t, f.run(t, f.from, f.to, "http://beacon.example"))
	require.NoFileExists(t, f.dirs.PreverifiedPath())
	for _, name := range repairFiles(f.from)[2:] {
		require.FileExists(t, filepath.Join(f.dirs.Snap, name))
	}
	require.NoError(t, integrity.VerifyTorrentFiles(t.Context(), f.dirs.Snap, true, log.New()))
}

func TestBlobSnapshotsRepairRollsBackOnInvalidLock(t *testing.T) {
	f := newBloblessRepairFixture(t)
	lock := fmt.Appendf(nil, "'%s' = '3fe3c8bedc2c60447ce4080b685f13db2d4b0d53'\nbad TOML =", repairFiles(f.from)[0])
	require.NoError(t, os.WriteFile(f.dirs.PreverifiedPath(), lock, 0o444))
	before := repairTree(t, f.dirs.Snap)
	err := f.run(t, f.from, f.to, "http://beacon.example")
	require.ErrorContains(t, err, datadir.PreverifiedFileName)
	require.Equal(t, before, repairTree(t, f.dirs.Snap))
}

func TestBlobSnapshotsRepairKeepsPinsOfFailedSegment(t *testing.T) {
	const second = fillTestSlot + repairSpan
	f := newRepairFixture(t, fillTestSlot, fillTestSlot, second)
	pins := make(map[string]string)
	for _, start := range []uint64{f.from, second} {
		for _, name := range repairFiles(start)[:2] {
			pins[name] = "3fe3c8bedc2c60447ce4080b685f13db2d4b0d53"
		}
	}
	require.NoError(t, os.WriteFile(f.dirs.PreverifiedPath(), downloader.BuildTomlFromMap(pins), 0o444))
	before := f.originals(second)
	delete(f.sidecars, f.roots[second])
	url, _ := f.endpoint(false)
	require.ErrorContains(t, f.run(t, f.from, f.to, url), fmt.Sprint(second))
	f.checkPins(pins, repairFiles(f.from)[:2]...)
	f.checkOriginals(before)
}

func TestBlobSnapshotsRepairInterrupted(t *testing.T) {
	f := newBloblessRepairFixture(t)
	backup := filepath.Join(f.dirs.DataDir, "blob-repair")
	require.NoError(t, os.Mkdir(backup, 0o700))
	names := repairFiles(f.from)
	for _, name := range names[2:] {
		writeSegment(t, f.dirs, name)
	}
	for _, name := range names {
		require.NoError(t, os.Rename(filepath.Join(f.dirs.Snap, name), filepath.Join(backup, name)))
	}
	require.NoError(t, f.run(t, f.from, f.to, "http://beacon.example"))
	f.checkRepaired(f.to)
}

func TestBlobSnapshotsRepairRefusesOverlappingSegments(t *testing.T) {
	const second = fillTestSlot + repairSpan
	for _, tc := range []struct {
		name     string
		from, to uint64
	}{
		{"covering", second, second + 2*repairSpan},
		{"partial", second, second + repairSpan/2},
		{"shifted", second + repairSpan/2, second + 3*repairSpan/2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newRepairFixture(t, fillTestSlot, fillTestSlot, second)
			writeCapcliSnapshotSegment(t, f.dirs, snaptype.BlobSidecars, tc.from, tc.to, func(uint64) []byte { return nil })
			before := repairTree(t, f.dirs.Snap)
			url, requests := f.endpoint(false)
			err := f.run(t, f.from, f.to, url)
			require.ErrorContains(t, err, snaptype.BlobSidecars.FileInfo("", tc.from, tc.to).Name())
			require.Zero(t, requestsFor(requests, f.roots[f.from]))
			require.Equal(t, before, repairTree(t, f.dirs.Snap))
		})
	}
}

func TestBlobSnapshotsRepairRecoversMovedFiles(t *testing.T) {
	names := repairFiles(fillTestSlot)
	for _, tc := range []struct {
		name  string
		moved []string
	}{
		{"index only", names[1:2]},
		{"before segment torrent", []string{names[1], names[3], names[0]}},
		{"all originals", names},
		{"segment already restored", names[1:]},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newRepairFixture(t, fillTestSlot, fillTestSlot)
			before := repairTree(t, f.dirs.Snap)
			backup := filepath.Join(f.dirs.DataDir, "blob-repair")
			require.NoError(t, os.Mkdir(backup, 0o700))
			for _, name := range tc.moved {
				require.NoError(t, os.Rename(filepath.Join(f.dirs.Snap, name), filepath.Join(backup, name)))
			}
			unlock, err := f.dirs.TryFlock()
			require.NoError(t, err)
			locked := repairTree(t, f.dirs.DataDir)
			err = f.run(t, f.from, f.to, "http://beacon.example")
			unlock()
			require.ErrorContains(t, err, "stop the node")
			require.Equal(t, locked, repairTree(t, f.dirs.DataDir))
			require.ErrorContains(t, f.run(t, f.from, f.to+2*repairSpan, "http://beacon.example"), "frozen blob frontier")
			require.NoDirExists(t, backup)
			require.Equal(t, before, repairTree(t, f.dirs.Snap))
		})
	}
}

func TestBlobSnapshotsRepairRecoversInstalledFiles(t *testing.T) {
	for _, state := range []string{"uncommitted", "committed"} {
		t.Run(state, func(t *testing.T) {
			f := newBloblessRepairFixture(t)
			names := repairFiles(f.from)
			lock := fmt.Appendf(nil, "'%s' = '3fe3c8bedc2c60447ce4080b685f13db2d4b0d53'\n", names[0])
			require.NoError(t, os.WriteFile(f.dirs.PreverifiedPath(), lock, 0o600))
			want := repairTree(t, f.dirs.Snap)
			originals := map[string][]byte{datadir.PreverifiedFileName: lock}
			for _, name := range names[:2] {
				data, err := os.ReadFile(filepath.Join(f.dirs.Snap, name))
				require.NoError(t, err)
				originals[name] = data
			}
			require.NoError(t, f.run(t, f.from, f.to, "http://beacon.example"))
			backup := filepath.Join(f.dirs.DataDir, "blob-repair")
			if state == "committed" {
				backup += ".done"
				want = repairTree(t, f.dirs.Snap)
			}
			require.NoError(t, os.MkdirAll(filepath.Join(backup, "blobs"), 0o700))
			require.NoError(t, os.WriteFile(filepath.Join(backup, "blobs", names[0]+".tmp"), []byte{1}, 0o600))
			for name, data := range originals {
				require.NoError(t, os.WriteFile(filepath.Join(backup, name), data, 0o600))
			}
			require.NoError(t, dir.RemoveFile(filepath.Join(f.dirs.DataDir, "LOCK")))
			require.ErrorContains(t, f.run(t, f.from, f.to+repairSpan, "http://beacon.example"), "frozen blob frontier")
			require.NoDirExists(t, backup)
			require.Equal(t, want, repairTree(t, f.dirs.Snap))
		})
	}
}

func TestBlobSnapshotsRepairPreservesLockMode(t *testing.T) {
	f := newBloblessRepairFixture(t)
	name := repairFiles(f.from)[0]
	pins := map[string]string{name: "3fe3c8bedc2c60447ce4080b685f13db2d4b0d53"}
	require.NoError(t, os.WriteFile(f.dirs.PreverifiedPath(), downloader.BuildTomlFromMap(pins), 0o600))
	before, err := os.Stat(f.dirs.PreverifiedPath())
	require.NoError(t, err)
	require.NoError(t, f.run(t, f.from, f.to, "http://beacon.example"))
	f.checkPins(pins, name)
	info, err := os.Stat(f.dirs.PreverifiedPath())
	require.NoError(t, err)
	require.Equal(t, before.Mode().Perm(), info.Mode().Perm())
}

func TestBlobSnapshotsRepairRollsBackUnencodableLock(t *testing.T) {
	f := newBloblessRepairFixture(t)
	lock := fmt.Appendf(nil, "'%s' = '3fe3c8bedc2c60447ce4080b685f13db2d4b0d53'\n\"escaped\\u0007\" = 'df22cd298040367bc23b2e8af130f4406bdb6d73'\n", repairFiles(f.from)[0])
	_, err := downloader.ParseChainToml(lock)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(f.dirs.PreverifiedPath(), lock, 0o600))
	before := repairTree(t, f.dirs.Snap)
	require.ErrorContains(t, f.run(t, f.from, f.to, "http://beacon.example"), datadir.PreverifiedFileName)
	require.Equal(t, before, repairTree(t, f.dirs.Snap))
}

func TestBlobSnapshotsRepairRollsBackFailedCommit(t *testing.T) {
	for _, mode := range []os.FileMode{0o600, 0o444} {
		t.Run(mode.String(), func(t *testing.T) {
			f := newBloblessRepairFixture(t)
			names := repairFiles(f.from)
			pins := map[string]string{names[0]: "3fe3c8bedc2c60447ce4080b685f13db2d4b0d53"}
			require.NoError(t, os.WriteFile(f.dirs.PreverifiedPath(), downloader.BuildTomlFromMap(pins), mode))
			lock, err := os.Stat(f.dirs.PreverifiedPath())
			require.NoError(t, err)
			before := repairTree(t, f.dirs.Snap)
			err = replaceBlobSegment(t.Context(), f.dirs, filepath.Join(f.dirs.DataDir, "blob-repair"), f.from, f.to, func(name, backup string) error {
				writeCapcliSnapshotSegment(t, f.dirs, snaptype.BlobSidecars, f.from, f.to, func(uint64) []byte { return nil })
				return os.MkdirAll(backup+".done/blocked", 0o700)
			})
			require.ErrorContains(t, err, "blob-repair.done")
			require.Equal(t, before, repairTree(t, f.dirs.Snap))
			require.NoDirExists(t, filepath.Join(f.dirs.DataDir, "blob-repair"))
			restored, err := os.Stat(f.dirs.PreverifiedPath())
			require.NoError(t, err)
			require.Equal(t, lock.Mode().Perm(), restored.Mode().Perm())
		})
	}
}

func TestBlobSnapshotsRepairBackupUnderSnapshots(t *testing.T) {
	for _, failed := range []bool{false, true} {
		t.Run(fmt.Sprintf("failed=%v", failed), func(t *testing.T) {
			f := newBloblessRepairFixture(t)
			names := repairFiles(f.from)
			require.NoError(t, os.WriteFile(f.dirs.PreverifiedPath(), downloader.BuildTomlFromMap(map[string]string{names[0]: "3fe3c8bedc2c60447ce4080b685f13db2d4b0d53"}), 0o444))
			before := repairTree(t, f.dirs.Snap)
			backup := filepath.Join(f.dirs.Snap, "blob-repair")
			err := replaceBlobSegment(t.Context(), f.dirs, backup, f.from, f.to, func(name, backup string) error {
				for _, name := range names[:2] {
					require.FileExists(t, filepath.Join(backup, name))
				}
				writeCapcliSnapshotSegment(t, f.dirs, snaptype.BlobSidecars, f.from, f.to, func(uint64) []byte { return nil })
				if failed {
					return errors.New("rebuild failed")
				}
				return nil
			})
			require.NoDirExists(t, backup)
			if failed {
				require.ErrorContains(t, err, "rebuild failed")
				require.Equal(t, before, repairTree(t, f.dirs.Snap))
				return
			}
			require.NoError(t, err)
			for _, name := range names {
				require.FileExists(t, filepath.Join(f.dirs.Snap, name))
			}
			f.checkPins(map[string]string{}, names[0])
		})
	}
}

func TestBlobSnapshotsRepairRecoversBackupUnderSnapshots(t *testing.T) {
	f := newBloblessRepairFixture(t)
	before := repairTree(t, f.dirs.Snap)
	backup := filepath.Join(f.dirs.Snap, "blob-repair")
	require.NoError(t, os.Mkdir(backup, 0o700))
	for _, name := range repairFiles(f.from)[:2] {
		require.NoError(t, os.Rename(filepath.Join(f.dirs.Snap, name), filepath.Join(backup, name)))
	}
	require.Error(t, f.run(t, f.from, f.to+2*repairSpan, "http://beacon.example"))
	require.NoDirExists(t, backup)
	require.Equal(t, before, repairTree(t, f.dirs.Snap))
}

func TestBlobRepairDirOnOneFilesystem(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	before := repairTree(t, dirs.DataDir)
	backup, err := blobRepairDir(dirs)
	require.NoError(t, err)
	require.Equal(t, filepath.Join(dirs.DataDir, "blob-repair"), backup)
	require.Equal(t, before, repairTree(t, dirs.DataDir))
}

func TestBlobRepairCrossDeviceError(t *testing.T) {
	crossDevice := error(syscall.EXDEV)
	if runtime.GOOS == "windows" {
		crossDevice = errorNotSameDevice
	}
	require.True(t, isCrossDevice(&os.LinkError{Op: "rename", Old: "a", New: "b", Err: crossDevice}))
	require.False(t, isCrossDevice(&os.LinkError{Op: "rename", Old: "a", New: "b", Err: syscall.ENOENT}))
}

func TestBlobSnapshotsRepairRemovesInstalledRangeOnceForTwoBackedUpVersions(t *testing.T) {
	f := newBloblessRepairFixture(t)
	names := repairFiles(f.from)
	for _, name := range names[:2] {
		data, err := os.ReadFile(filepath.Join(f.dirs.Snap, name))
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(f.dirs.Snap, olderVersionName(name)), data, 0o644))
	}
	before := repairTree(t, f.dirs.Snap)
	backup := filepath.Join(f.dirs.DataDir, "blob-repair")
	require.NoError(t, os.MkdirAll(filepath.Join(backup, "blobs"), 0o700))
	for _, name := range append(names[:2:2], olderVersionName(names[0]), olderVersionName(names[1])) {
		require.NoError(t, os.Rename(filepath.Join(f.dirs.Snap, name), filepath.Join(backup, name)))
	}
	for _, name := range names {
		writeSegment(t, f.dirs, name)
	}
	require.Error(t, f.run(t, f.from, f.to+2*repairSpan, "http://beacon.example"))
	require.NoDirExists(t, backup)
	require.Equal(t, before, repairTree(t, f.dirs.Snap))
}

func TestBlobSnapshotsRepairRecoversTwoSegmentVersions(t *testing.T) {
	for _, tc := range []struct {
		name  string
		moved int
	}{
		{"backup interrupted", 0},
		{"restore interrupted", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newBloblessRepairFixture(t)
			names := repairFiles(f.from)[:2]
			for _, name := range names {
				data, err := os.ReadFile(filepath.Join(f.dirs.Snap, name))
				require.NoError(t, err)
				require.NoError(t, os.WriteFile(filepath.Join(f.dirs.Snap, olderVersionName(name)), data, 0o644))
			}
			before := repairTree(t, f.dirs.Snap)
			backup := filepath.Join(f.dirs.DataDir, "blob-repair")
			require.NoError(t, os.Mkdir(backup, 0o700))
			segs := []string{olderVersionName(names[0]), names[0]}
			for _, name := range []string{olderVersionName(names[1]), names[1], segs[tc.moved]} {
				require.NoError(t, os.Rename(filepath.Join(f.dirs.Snap, name), filepath.Join(backup, name)))
			}
			require.Error(t, f.run(t, f.from, f.to+2*repairSpan, "http://beacon.example"))
			require.NoDirExists(t, backup)
			require.Equal(t, before, repairTree(t, f.dirs.Snap))
		})
	}
}

func TestBlobSnapshotsRepairRemovesInstalledTorrentsAfterInterruptedCleanup(t *testing.T) {
	f := newBloblessRepairFixture(t)
	names := repairFiles(f.from)
	before := repairTree(t, f.dirs.Snap)
	backup := filepath.Join(f.dirs.DataDir, "blob-repair")
	require.NoError(t, os.MkdirAll(filepath.Join(backup, "blobs"), 0o700))
	for _, name := range names[:2] {
		require.NoError(t, os.Rename(filepath.Join(f.dirs.Snap, name), filepath.Join(backup, name)))
	}
	for _, name := range names[2:] {
		writeSegment(t, f.dirs, name)
	}
	require.Error(t, f.run(t, f.from, f.to+2*repairSpan, "http://beacon.example"))
	require.NoDirExists(t, backup)
	require.Equal(t, before, repairTree(t, f.dirs.Snap))
}

func olderVersionName(name string) string {
	return "v1.0" + name[strings.IndexByte(name, '-'):]
}

func (f *repairFixture) renameToOlderVersion(names ...string) {
	f.t.Helper()
	for _, name := range names {
		require.NoError(f.t, os.Rename(filepath.Join(f.dirs.Snap, name), filepath.Join(f.dirs.Snap, olderVersionName(name))))
	}
}

func TestBlobSnapshotsRepairReplacesOlderSegmentVersion(t *testing.T) {
	f := newBloblessRepairFixture(t)
	names := repairFiles(f.from)[:2]
	f.renameToOlderVersion(names...)
	other := map[string]string{repairFiles(f.to)[0]: "3fe3c8bedc2c60447ce4080b685f13db2d4b0d53"}
	pins := maps.Clone(other)
	for _, name := range names {
		pins[olderVersionName(name)] = "df22cd298040367bc23b2e8af130f4406bdb6d73"
	}
	require.NoError(t, os.WriteFile(f.dirs.PreverifiedPath(), downloader.BuildTomlFromMap(pins), 0o444))
	require.NoError(t, f.run(t, f.from, f.to, "http://beacon.example"))
	for _, name := range names {
		require.FileExists(t, filepath.Join(f.dirs.Snap, name))
		require.NoFileExists(t, filepath.Join(f.dirs.Snap, olderVersionName(name)))
	}
	f.checkPins(other, names...)
	f.checkRepaired(f.to)
}

func TestBlobSnapshotsRepairRestoresOlderSegmentVersionOnFailure(t *testing.T) {
	const from = fillTestSlot
	f := newRepairFixture(t, from, from+4099)
	f.blocks.blocks[from+1].Block.ProposerIndex++
	f.writeBeaconSegment(from)
	f.renameToOlderVersion(repairFiles(from)...)
	before := repairTree(t, f.dirs.Snap)
	url, _ := f.endpoint(false)
	require.Error(t, f.run(t, from, f.to, url))
	require.Equal(t, before, repairTree(t, f.dirs.Snap))
}

func TestBlobSnapshotsRepairRefusesOpenBeaconIndex(t *testing.T) {
	if path := os.Getenv("CAPCLI_TEST_HOLD_BEACON_INDEX"); path != "" {
		db, err := openCaplinDB(context.Background(), path, false)
		require.NoError(t, err)
		defer db.Close()
		fmt.Println("open")
		_, _ = io.Copy(io.Discard, os.Stdin) // hold the index like a running caplin until the parent closes stdin
		return
	}
	f := newRepairFixture(t, fillTestSlot, fillTestSlot)
	caplin := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestBlobSnapshotsRepairRefusesOpenBeaconIndex$")
	caplin.Env = append(os.Environ(), "CAPCLI_TEST_HOLD_BEACON_INDEX="+f.dirs.CaplinIndexing)
	stdin, err := caplin.StdinPipe()
	require.NoError(t, err)
	stdout, err := caplin.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, caplin.Start())
	defer func() {
		_ = stdin.Close()
		_ = caplin.Wait()
	}()
	reader := bufio.NewReader(stdout)
	for {
		line, err := reader.ReadString('\n')
		require.NoError(t, err)
		if line == "open\n" {
			break
		}
	}
	before := repairTree(t, f.dirs.Snap)
	url, requests := f.endpoint(false)
	require.ErrorContains(t, f.run(t, f.from, f.to, url), "stop the node")
	require.Zero(t, requestsFor(requests, f.roots[f.from]))
	require.Equal(t, before, repairTree(t, f.dirs.Snap))
}
