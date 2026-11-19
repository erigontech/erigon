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

package snapshotsync

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	snaptype2 "github.com/erigontech/erigon/db/snaptype2"
	"github.com/erigontech/erigon/node/components/storage/snapshot/setmodel"
)

// errNotADestruction marks a step this driver does not model: a DirtySegment
// only ends a set's life. Scenario.Run keeps the last step's error, so a
// scenario reaches an assertion here only when it ends in a destruction.
var errNotADestruction = errors.New("not a destruction this driver models")

// segDriver is the segment counterpart of db/state's destruction driver: the
// model's interleavings replayed against DirtySegment.closeAndRemoveFiles on a
// real snapshot directory. The requirement is read as an outcome, because
// production has no refusal to give — once a destruction has run, no member of
// the set is still on disk.
type segDriver struct {
	t         *testing.T
	dir       string
	declared  map[string][]setmodel.Member
	seg       map[string]*DirtySegment
	published map[string]bool
	destroyed map[string]bool
	held      map[string]bool
}

func newSegDriver(t *testing.T) *segDriver {
	t.Helper()
	return &segDriver{
		t:         t,
		dir:       t.TempDir(),
		declared:  map[string][]setmodel.Member{},
		seg:       map[string]*DirtySegment{},
		published: map[string]bool{},
		destroyed: map[string]bool{},
		held:      map[string]bool{},
	}
}

func (d *segDriver) path(name string) string {
	return filepath.Join(d.dir, filepath.FromSlash(name))
}

func (d *segDriver) Establish(a setmodel.Actor, c setmodel.Coordinate, declared []setmodel.Member) error {
	if _, known := d.declared[c.String()]; !known {
		d.declared[c.String()] = declared
	}
	return errNotADestruction
}

func (d *segDriver) Add(a setmodel.Actor, c setmodel.Coordinate, name string) error {
	key := c.String()
	if _, known := d.declared[key]; !known || d.published[key] || d.destroyed[key] {
		return errNotADestruction
	}
	switch filepath.Ext(name) {
	case ".seg":
		ver := snaptype2.Headers.Versions().Current
		createTestSegmentFile(d.t, c.From, c.To, snaptype2.Headers.Enum(), d.dir, ver, log.New())
		// The model spells the set; snaptype spells what lands on disk. If a
		// version bump parts them, fail here rather than measure an empty set.
		require.FileExists(d.t, d.path(name),
			"the model's spelling of the primary is not what snaptype produced")
	default:
		if _, err := os.Stat(d.path(name)); err != nil {
			require.NoError(d.t, os.WriteFile(d.path(name), []byte(name), 0o644))
		}
	}
	return errNotADestruction
}

func (d *segDriver) Publish(a setmodel.Actor, c setmodel.Coordinate) error {
	key := c.String()
	if d.published[key] || d.destroyed[key] {
		return errNotADestruction
	}
	s := NewDirtySegment(snaptype2.Headers, snaptype2.Headers.Versions().Current, false, c.From, c.To, false)
	require.NoError(d.t, s.Open(d.dir), "the segment opens its data without its indexes")
	d.seg[key] = s
	d.published[key] = true
	return errNotADestruction
}

// destroy runs the real path. The scenario's own Remove steps are not replayed:
// production decides which members a destruction names, and replaying the buggy
// enumeration would measure the scenario instead of the code.
func (d *segDriver) destroy(c setmodel.Coordinate) error {
	key := c.String()
	s := d.seg[key]
	if s == nil || d.destroyed[key] {
		return errNotADestruction
	}
	d.destroyed[key] = true
	s.closeAndRemoveFiles()
	return errNotADestruction
}

func (d *segDriver) Retire(a setmodel.Actor, c setmodel.Coordinate) error     { return d.destroy(c) }
func (d *segDriver) Invalidate(a setmodel.Actor, c setmodel.Coordinate) error { return d.destroy(c) }

func (d *segDriver) Remove(a setmodel.Actor, c setmodel.Coordinate, name string) error {
	return errNotADestruction
}

func (d *segDriver) Open(c setmodel.Coordinate) error {
	d.held[c.String()] = true
	return errNotADestruction
}

func (d *segDriver) Close(c setmodel.Coordinate) error {
	delete(d.held, c.String())
	return errNotADestruction
}

func (d *segDriver) Read(c setmodel.Coordinate) error { return errNotADestruction }

func (d *segDriver) Rewrite(a setmodel.Actor, c setmodel.Coordinate, name string) error {
	return errNotADestruction
}

// Finish reads the requirement off disk. A set held by a reader is left to the
// model: refcounting lives above DirtySegment, so claiming it here would assert
// something this driver cannot see.
func (d *segDriver) Finish(a setmodel.Actor, c setmodel.Coordinate) error {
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

// A segment's indexes end their life with the bytes they point into, in the
// same way a domain's accessors do.
func TestSegmentDestructionConformance_NoScenarioLeavesAMemberOnDisk(t *testing.T) {
	for _, sc := range setmodel.BlockScenarios() {
		if err := sc.Run(newSegDriver(t)); err != nil && !errors.Is(err, errNotADestruction) {
			t.Errorf("%q (requirement observed in %s): %v", sc.Name, sc.Came, err)
		}
	}
}

// Pinned so the conformance above cannot decay into vacuity.
func TestSegmentDestructionConformance_ExercisesTheDestructionScenarios(t *testing.T) {
	var exercised []string
	for _, sc := range setmodel.BlockScenarios() {
		if !errors.Is(sc.Run(newSegDriver(t)), errNotADestruction) {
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
