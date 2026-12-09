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

package downloader

import (
	"bytes"
	"fmt"
	"time"

	"github.com/pelletier/go-toml/v2"
)

// ResidencyVersion is the residency document's format version.
const ResidencyVersion = 1

// ResidencyDoc is what an issuer holds and will serve. It carries no belief:
// which artefacts are canonical is the catalogue's business and quorum's, and
// a node holding one piece believes exactly as much as one holding all of
// them.
//
// It is a separate document from the catalogue because the two differ in who
// may sign them and how often: a catalogue changes per generation, residency
// changes as pieces arrive, are pruned, or are lost.
type ResidencyDoc struct {
	Version int    `toml:"version"`
	Seq     uint64 `toml:"seq"`
	Issuer  string `toml:"issuer,omitempty"`

	Entries []ResidencyEntry `toml:"residency,omitempty"`
}

// ResidencyEntry claims pieces of one generation of one artefact.
//
// Expires is a lease rather than a courtesy: a holder that stops renewing
// stops counting toward availability without anyone having to judge it, which
// is what keeps the failure mechanism out of the node.
type ResidencyEntry struct {
	Name string `toml:"name"`
	Root string `toml:"root"`

	// Data and Parity are half-open piece ranges, [from, to). Ranges rather
	// than a bitmap because the common claims are contiguous - a whole file is
	// one range - and a range set degrades gracefully as holdings fragment.
	Data   [][2]uint64 `toml:"data,omitempty"`
	Parity [][2]uint64 `toml:"parity,omitempty"`

	Expires time.Time `toml:"expires"`
}

// Validate reports whether the document is well formed. Every state the format
// could express but leave undefined is refused here: an optionality whose
// meaning is not decided is a specification fault, not something for a reader
// to resolve on its own.
func (d *ResidencyDoc) Validate() error {
	if d == nil {
		return fmt.Errorf("residency: nil document")
	}
	if d.Version != ResidencyVersion {
		return fmt.Errorf("residency: expected version %d, got %d", ResidencyVersion, d.Version)
	}
	// A consumer orders an issuer's documents by seq and keeps the highest, so
	// an unset seq makes a stale document indistinguishable from a fresh one.
	if d.Seq == 0 {
		return fmt.Errorf("residency: seq must be set, so a stale document cannot pass for a current one")
	}

	seen := make(map[string]struct{}, len(d.Entries))
	for i := range d.Entries {
		e := &d.Entries[i]
		if e.Name == "" {
			return fmt.Errorf("residency: entry %d has no name", i)
		}
		if e.Root == "" {
			return fmt.Errorf("residency: %s has no root, so the generation it claims is undefined", e.Name)
		}
		// Renewal is the proof of life: a claim that never expires cannot stop
		// counting when its holder goes away.
		if e.Expires.IsZero() {
			return fmt.Errorf("residency: %s has no lease", e.Name)
		}
		if len(e.Data) == 0 && len(e.Parity) == 0 {
			return fmt.Errorf("residency: %s claims no pieces", e.Name)
		}
		if err := validateRanges(e.Name, "data", e.Data); err != nil {
			return err
		}
		if err := validateRanges(e.Name, "parity", e.Parity); err != nil {
			return err
		}
		key := e.Name + "\x00" + e.Root
		if _, dup := seen[key]; dup {
			return fmt.Errorf("residency: duplicate entry for %s at that root; one entry per generation", e.Name)
		}
		seen[key] = struct{}{}
	}
	return nil
}

// validateRanges requires a canonical set: half-open, non-empty, sorted and
// non-overlapping. Canonical because a Content UCAN binds the document's
// bytes, so one claim has to have one serialisation.
func validateRanges(name, which string, ranges [][2]uint64) error {
	var prevEnd uint64
	for i, r := range ranges {
		if r[0] >= r[1] {
			return fmt.Errorf("residency: %s %s range %d is [%d,%d): a range must cover at least one piece",
				name, which, i, r[0], r[1])
		}
		if i > 0 {
			if r[0] < prevEnd {
				if r[0] < ranges[i-1][0] {
					return fmt.Errorf("residency: %s %s ranges are not sorted at %d", name, which, i)
				}
				return fmt.Errorf("residency: %s %s ranges overlap at %d", name, which, i)
			}
		}
		prevEnd = r[1]
	}
	return nil
}

// Expired reports whether the lease has run out at a given time.
func (e *ResidencyEntry) Expired(at time.Time) bool {
	return !e.Expires.IsZero() && !at.Before(e.Expires)
}

// HoldsPiece reports whether this issuer claims data piece i of (name, root)
// at a given time. A claim is about one generation: the same name under
// another root is a different artefact.
func (d *ResidencyDoc) HoldsPiece(name, root string, piece uint64, at time.Time) bool {
	return d.holds(name, root, piece, at, false)
}

// HoldsParityPiece is HoldsPiece for the parity file's pieces, which a carrier
// may hold without holding any data.
func (d *ResidencyDoc) HoldsParityPiece(name, root string, piece uint64, at time.Time) bool {
	return d.holds(name, root, piece, at, true)
}

func (d *ResidencyDoc) holds(name, root string, piece uint64, at time.Time, parity bool) bool {
	if d == nil {
		return false
	}
	for i := range d.Entries {
		e := &d.Entries[i]
		if e.Name != name || e.Root != root || e.Expired(at) {
			continue
		}
		ranges := e.Data
		if parity {
			ranges = e.Parity
		}
		for _, r := range ranges {
			if piece >= r[0] && piece < r[1] {
				return true
			}
		}
	}
	return false
}

// MarshalResidency serialises a residency document.
func MarshalResidency(d *ResidencyDoc) ([]byte, error) {
	if d == nil {
		return nil, fmt.Errorf("MarshalResidency: nil document")
	}
	return toml.Marshal(d)
}

// ParseResidency decodes a residency document strictly: every such document is
// ours, so a key we do not recognise is a producer we do not control or a
// skewed pair, and both are faults to report rather than read past.
func ParseResidency(data []byte) (*ResidencyDoc, error) {
	var header struct {
		Version int `toml:"version"`
	}
	if err := toml.Unmarshal(data, &header); err != nil {
		return nil, fmt.Errorf("parsing residency document: %w", err)
	}
	if header.Version != ResidencyVersion {
		return nil, fmt.Errorf("expected residency version %d, got %d", ResidencyVersion, header.Version)
	}

	var doc ResidencyDoc
	dec := toml.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&doc); err != nil {
		return nil, fmt.Errorf("parsing residency document: %w", err)
	}
	if err := doc.Validate(); err != nil {
		return nil, err
	}
	return &doc, nil
}
