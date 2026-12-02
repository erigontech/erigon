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

package snapshotauth

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"sync"

	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

// LogRatchet remembers how far each identity's log has been seen to run, and
// refuses to go backwards.
//
// A log certifies itself against its identifier, which settles substitution
// and says nothing about truncation: a prefix of a valid log is a valid log,
// so a peer withholding the last rotation leaves a retired key looking
// current. An identity whose key is kept cold cannot be asked for its HEAD,
// so the only defence is to remember the furthest point already proven and
// require every later answer to contain it.
type LogRatchet struct {
	mu    sync.Mutex
	path  string
	marks map[string]logMark
}

// logMark is a position and the entry that occupies it. The position alone
// would miss an authority that signed two different successors: both forks
// verify internally and run to the same length.
type logMark struct {
	depth   int
	version string
}

func NewLogRatchet() *LogRatchet {
	return &LogRatchet{marks: map[string]logMark{}}
}

// LoadLogRatchet reads the marks a datadir holds. A datadir that has never
// resolved an identity has none, which is not a fault; marks it cannot read
// are, because silently starting from nothing turns the ratchet into a
// suggestion.
func LoadLogRatchet(path string) (*LogRatchet, error) {
	r := &LogRatchet{path: path, marks: map[string]logMark{}}
	raw, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return r, nil
	}
	if err != nil {
		return nil, fmt.Errorf("log ratchet %s: %w", path, err)
	}
	var stored map[string]storedMark
	if err := json.Unmarshal(raw, &stored); err != nil {
		return nil, fmt.Errorf("log ratchet %s: %w", path, err)
	}
	for id, m := range stored {
		r.marks[id] = logMark{depth: m.Depth, version: m.VersionID}
	}
	return r, nil
}

type storedMark struct {
	Depth     int    `json:"depth"`
	VersionID string `json:"versionId"`
}

// save writes the marks out. Called with the lock held.
func (r *LogRatchet) save() error {
	if r.path == "" {
		return nil
	}
	stored := make(map[string]storedMark, len(r.marks))
	for id, m := range r.marks {
		stored[id] = storedMark{Depth: m.depth, VersionID: m.version}
	}
	raw, err := json.Marshal(stored)
	if err != nil {
		return err
	}
	return dir.WriteFileWithFsync(r.path, raw, 0o600)
}

// Accept advances the mark for this identity, or reports why the log offered
// is not an extension of what was already proven.
//
// The entries are expected to have been verified already — this answers
// "newer than what I hold", not "valid".
func (r *LogRatchet) Accept(scidID string, entries []map[string]any) error {
	if len(entries) == 0 {
		return fmt.Errorf("log ratchet %s: empty", scidID)
	}
	candidate, err := markOf(entries)
	if err != nil {
		return fmt.Errorf("log ratchet %s: %w", scidID, err)
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	held, seen := r.marks[scidID]
	if !seen {
		r.marks[scidID] = candidate
		return r.save()
	}
	if candidate.depth < held.depth {
		return fmt.Errorf("log ratchet %s: %d entries is shorter than the %d already proven",
			scidID, candidate.depth, held.depth)
	}
	at, err := versionAt(entries, held.depth)
	if err != nil {
		return fmt.Errorf("log ratchet %s: %w", scidID, err)
	}
	if at != held.version {
		return fmt.Errorf("log ratchet %s: fork — entry %d is %s, not the %s already proven",
			scidID, held.depth, at, held.version)
	}
	r.marks[scidID] = candidate
	return r.save()
}

// Seed installs a floor an anchor names, so a log carried by a peer is held
// to it even on a datadir that has never seen one.
//
// It only ever raises the mark. A floor behind what this node already proved
// changes nothing, and one that disagrees with it is a fork between the
// anchor and this node's own history, which is refused rather than resolved.
func (r *LogRatchet) Seed(scidID string, floor LogFloor) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	held, seen := r.marks[scidID]
	switch {
	case !seen:
		r.marks[scidID] = logMark{depth: floor.Depth, version: floor.Version}
		return r.save()
	case floor.Depth == held.depth && floor.Version != held.version:
		return fmt.Errorf("log ratchet %s: anchor names %s at entry %d, and %s was already proven there",
			scidID, floor.Version, floor.Depth, held.version)
	case floor.Depth <= held.depth:
		return nil
	default:
		r.marks[scidID] = logMark{depth: floor.Depth, version: floor.Version}
		return r.save()
	}
}

// Depth reports how far this identity's log has been proven to run, and
// whether it has been seen at all.
func (r *LogRatchet) Depth(scidID string) (int, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	m, ok := r.marks[scidID]
	return m.depth, ok
}

func markOf(entries []map[string]any) (logMark, error) {
	v, err := versionAt(entries, len(entries))
	if err != nil {
		return logMark{}, err
	}
	return logMark{depth: len(entries), version: v}, nil
}

// versionAt reads the versionId of the entry at depth, counting from one so
// that a depth is also a length.
func versionAt(entries []map[string]any, depth int) (string, error) {
	if depth < 1 || depth > len(entries) {
		return "", fmt.Errorf("no entry at depth %d of %d", depth, len(entries))
	}
	return scid.VersionIDOf(entries[depth-1])
}
