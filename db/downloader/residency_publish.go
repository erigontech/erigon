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
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/p2p/enr"
)

// SidecarKindResidency names the residency document's sidecar.
const SidecarKindResidency = "residency"

// ResidencyRenewal is how often a holder renews its lease, and how long the
// lease runs past the period it is issued in.
//
// Expiry is quantised to this period rather than measured from the moment of
// issue: holdings that have not changed then serialise identically within a
// period, so the document keeps its name, its torrent and its info-hash, and
// a renewal costs nothing until something actually moves.
const ResidencyRenewal = time.Hour

// residencyLeaseEnd is the lease a document issued at now carries. Always at
// least one full renewal period, so a holder that renews on schedule is never
// briefly expired.
func residencyLeaseEnd(now time.Time) time.Time {
	return now.Truncate(ResidencyRenewal).Add(2 * ResidencyRenewal)
}

// residencyInput is what the last publish left for the residency loop: the
// artefacts advertised, their piece counts, and the ENR entry to re-emit with
// a residency locator attached.
type residencyInput struct {
	manifest *ChainTomlV2
	pieces   map[string]uint64
	enrFP    string
	entry    enr.Manifest
	updater  func(enr.Manifest)
}

// StartResidency publishes this node's residency document and renews it on
// the lease period. It runs apart from manifest publication because the two
// change on different cadences: a lease has to be renewed whether or not a
// generation was cut, and a generation is cut whether or not holdings moved.
func (r *RollingV2Publisher) StartResidency(ctx context.Context) {
	if r == nil {
		return
	}
	r.mu.Lock()
	if r.residencyStarted {
		r.mu.Unlock()
		return
	}
	r.residencyStarted = true
	r.mu.Unlock()

	go func() {
		ticker := time.NewTicker(ResidencyRenewal / 4)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := r.PublishResidency(ctx, time.Now()); err != nil && r.downloader != nil {
					r.downloader.log(log.LvlWarn, "[chaintoml] publishing residency failed", "err", err)
				}
			}
		}
	}()
}

// PublishResidency writes, seeds and advertises the residency document for
// the artefacts the last manifest publish advertised. A no-op before the
// first publish: residency claims pieces of named generations, and there are
// none to name yet.
func (r *RollingV2Publisher) PublishResidency(ctx context.Context, now time.Time) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	in := r.residency
	if in == nil || in.manifest == nil {
		return nil
	}

	// Built first at the sequence already standing, so an unchanged claim
	// serialises to the document already published. Only once the holdings or
	// the lease period have moved does the sequence advance - a consumer keeps
	// the highest it has seen, and renumbering an identical claim would make
	// every renewal look like news.
	seq := r.residencySeq
	if seq == 0 {
		seq = 1
	}
	build := func(seq uint64) (*ResidencyDoc, []byte, error) {
		doc := BuildResidency(in.manifest, in.pieces, seq, in.enrFP, residencyLeaseEnd(now).Sub(now), now)
		if len(doc.Entries) == 0 {
			return doc, nil, nil
		}
		if err := doc.Validate(); err != nil {
			return nil, nil, fmt.Errorf("residency document is not publishable: %w", err)
		}
		body, err := MarshalResidency(doc)
		return doc, body, err
	}
	_, body, err := build(seq)
	if err != nil {
		return err
	}
	if body == nil {
		return nil
	}
	if genIDFromContent(body) == r.residencyRev {
		return nil
	}
	if r.residencyRev != "" {
		seq = r.residencySeq + 1
		if _, body, err = build(seq); err != nil {
			return err
		}
	}
	rev := genIDFromContent(body)

	hashHex, err := r.publishSidecar(ctx, SidecarKindResidency, in.enrFP, body)
	if err != nil {
		return err
	}
	raw, err := hex.DecodeString(hashHex)
	if err != nil || len(raw) != 20 {
		return fmt.Errorf("residency sidecar info-hash %q is malformed", hashHex)
	}
	var hash [20]byte
	copy(hash[:], raw)

	previous := r.residencyRev
	r.residencyRev = rev
	r.residencySeq = seq
	r.residencyHash = hash

	if in.updater != nil {
		entry := in.entry
		entry.ResidencyHash = hash
		in.updater(entry)
	}
	r.dropResidencySidecar(in.enrFP, previous)
	return nil
}

// dropResidencySidecar removes a residency document this node no longer
// stands behind. Each one is a lease with an end, so an old revision is not
// an older reading of the same claim but a claim that has lapsed.
func (r *RollingV2Publisher) dropResidencySidecar(enrFP, rev string) {
	if rev == "" || enrFP == "" {
		return
	}
	name := ChainSidecarFileName(SidecarKindResidency, enrFP, rev)
	if r.downloader != nil {
		_ = r.downloader.Delete(name)
	}
	_ = dir.RemoveFile(filepath.Join(r.snapDir, name))
	_ = dir.RemoveFile(filepath.Join(r.snapDir, name+".torrent"))
}

// ResidencySidecarNames lists the residency documents on disk for an ENR
// fingerprint, oldest name first. Used to check that renewal leaves exactly
// one behind.
func ResidencySidecarNames(snapDir, enrFP string) []string {
	entries, err := os.ReadDir(snapDir)
	if err != nil {
		return nil
	}
	var out []string
	for _, e := range entries {
		if e.IsDir() || strings.HasSuffix(e.Name(), ".torrent") {
			continue
		}
		kind, fp, _, ok := ParseChainSidecarFileName(e.Name())
		if ok && kind == SidecarKindResidency && fp == enrFP {
			out = append(out, e.Name())
		}
	}
	return out
}

// residencyHashLocked is the locator for the residency document currently
// advertised, or zero when none is. Caller holds r.mu.
func (r *RollingV2Publisher) residencyHashLocked() [20]byte {
	return r.residencyHash
}
