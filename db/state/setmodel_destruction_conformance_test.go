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

package state

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/node/components/storage/snapshot/setmodel"
)

// errNotADestruction marks a step this driver does not model. The model's
// scenarios cover a set's whole life; a FilesItem only ends one, so every verb
// but Finish reports it. Scenario.Run keeps the last step's error, so a
// scenario reaches an assertion here only when it ends in a destruction.
var errNotADestruction = errors.New("not a destruction this driver models")

// fsDriver replays a model scenario against the real destruction path: real
// files in a real snapshot directory, a real FilesItem opened over them, and
// whatever closeFilesAndRemove decides to unlink. The model refuses a
// destruction that would leave a member behind; production has no refusal to
// offer, so what is asked of it is the same requirement stated as an outcome —
// once it has run, no member of the set is still on disk.
type fsDriver struct {
	t         *testing.T
	root      string
	declared  map[string][]setmodel.Member
	item      map[string]*FilesItem
	published map[string]bool
	destroyed map[string]bool
	held      map[string]bool
}

func newFSDriver(t *testing.T) *fsDriver {
	t.Helper()
	root := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(root, "domain"), 0o755))
	return &fsDriver{
		t:         t,
		root:      root,
		declared:  map[string][]setmodel.Member{},
		item:      map[string]*FilesItem{},
		published: map[string]bool{},
		destroyed: map[string]bool{},
		held:      map[string]bool{},
	}
}

func (d *fsDriver) path(name string) string {
	return filepath.Join(d.root, filepath.FromSlash(name))
}

func (d *fsDriver) Establish(a setmodel.Actor, c setmodel.Coordinate, declared []setmodel.Member) error {
	if _, known := d.declared[c.String()]; !known {
		d.declared[c.String()] = declared
	}
	return errNotADestruction
}

func (d *fsDriver) Add(a setmodel.Actor, c setmodel.Coordinate, name string) error {
	key := c.String()
	if _, known := d.declared[key]; !known || d.published[key] || d.destroyed[key] {
		return errNotADestruction
	}
	if filepath.Ext(name) == ".kv" {
		buildSegFile(d.t, d.root, name, []string{"k", "v"})
		return errNotADestruction
	}
	require.NoError(d.t, os.WriteFile(d.path(name), []byte(name), 0o644))
	return errNotADestruction
}

func (d *fsDriver) Publish(a setmodel.Actor, c setmodel.Coordinate) error {
	key := c.String()
	if d.published[key] || d.destroyed[key] {
		return errNotADestruction
	}
	for _, m := range d.declared[key] {
		if m.Kind != setmodel.Primary {
			continue
		}
		dec, err := seg.NewDecompressor(d.path(m.Name))
		require.NoError(d.t, err)
		d.item[key] = &FilesItem{decompressor: dec, startTxNum: c.From, endTxNum: c.To}
	}
	d.published[key] = true
	return errNotADestruction
}

// destroy runs the real path. The scenario's own Remove steps are not replayed:
// production is the thing that decides which members a destruction names, and
// replaying the buggy enumeration would measure the scenario instead of the code.
func (d *fsDriver) destroy(c setmodel.Coordinate, quarantine string) error {
	key := c.String()
	item := d.item[key]
	if item == nil || d.destroyed[key] {
		return errNotADestruction
	}
	d.destroyed[key] = true
	if quarantine == "" {
		item.closeFilesAndRemove()
		return errNotADestruction
	}
	require.NoError(d.t, os.MkdirAll(quarantine, 0o755))
	item.closeFilesAndQuarantine(quarantine)
	return errNotADestruction
}

func (d *fsDriver) Retire(a setmodel.Actor, c setmodel.Coordinate) error {
	return d.destroy(c, "")
}

func (d *fsDriver) Invalidate(a setmodel.Actor, c setmodel.Coordinate) error {
	return d.destroy(c, filepath.Join(d.root, "quarantine"))
}

func (d *fsDriver) Remove(a setmodel.Actor, c setmodel.Coordinate, name string) error {
	return errNotADestruction
}

func (d *fsDriver) Open(c setmodel.Coordinate) error {
	d.held[c.String()] = true
	return errNotADestruction
}

func (d *fsDriver) Close(c setmodel.Coordinate) error {
	delete(d.held, c.String())
	return errNotADestruction
}

func (d *fsDriver) Read(c setmodel.Coordinate) error { return errNotADestruction }

func (d *fsDriver) Rewrite(a setmodel.Actor, c setmodel.Coordinate, name string) error {
	return errNotADestruction
}

// Finish is where the requirement is read off disk. A set held by a reader is
// left to the model: refcounting lives above FilesItem, so claiming it here
// would assert something this driver cannot see.
func (d *fsDriver) Finish(a setmodel.Actor, c setmodel.Coordinate) error {
	key := c.String()
	if !d.destroyed[key] || d.held[key] {
		return errNotADestruction
	}
	var survivors []string
	for _, m := range d.declared[key] {
		if _, err := os.Stat(d.path(m.Name)); err == nil {
			survivors = append(survivors, m.Name)
		}
	}
	if len(survivors) > 0 {
		return fmt.Errorf("%s: destruction left %d of %d members on disk: %v",
			setmodel.ReqAtomicDestroy, len(survivors), len(d.declared[key]), survivors)
	}
	return nil
}

// Every scenario that ends in a destruction must leave nothing of the set on
// disk. The model refuses each of these interleavings; the real path has to
// make them unreachable instead.
func TestDestructionConformance_NoScenarioLeavesAMemberOnDisk(t *testing.T) {
	for _, sc := range setmodel.Scenarios() {
		if err := sc.Run(newFSDriver(t)); err != nil && !errors.Is(err, errNotADestruction) {
			t.Errorf("%q (observed in %s): %v", sc.Name, sc.Came, err)
		}
	}
}

// Pinned so the conformance above cannot decay into vacuity: a driver that
// reported every verb unmodelled would satisfy it while asserting nothing.
func TestDestructionConformance_ExercisesTheDestructionScenarios(t *testing.T) {
	var exercised []string
	for _, sc := range setmodel.Scenarios() {
		if !errors.Is(sc.Run(newFSDriver(t)), errNotADestruction) {
			exercised = append(exercised, sc.Name)
		}
	}
	want := []string{
		"invalidation discards the data but leaves the metainfo",
		"merge retires the primary and leaves the accessors",
	}
	slices.Sort(exercised)
	slices.Sort(want)
	require.Equal(t, want, exercised,
		"the scenarios reaching the real destruction path have changed")
}
