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

package snapfetch

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/node/components/storage/snapshot"
)

// openLedger opens the canonical view over the genesis pinned in dirs, carrying on from what an
// earlier run persisted there.
func openLedger(dirs datadir.Dirs, chain string, posture snapcfg.TrustPosture, quorumFloor int) (*snapshotsync.CanonicalView, error) {
	genesis, err := snapcfg.PinnedGenesisFor(dirs.Snap, chain, posture)
	if err != nil {
		return nil, fmt.Errorf("canonical genesis v0: %w", err)
	}
	qc := snapcfg.QuorumConfigFor(chain)
	if quorumFloor > 0 {
		qc.QFloor = quorumFloor
	}
	view := snapshotsync.NewCanonicalView(genesis, qc)
	data, err := os.ReadFile(ledgerStatePath(dirs))
	switch {
	case errors.Is(err, os.ErrNotExist):
		return view, nil
	case err != nil:
		return nil, err
	}
	err = view.RestoreState(data)
	if err != nil {
		return nil, fmt.Errorf("restoring %s: %w", ledgerStatePath(dirs), err)
	}
	return view, nil
}

func saveLedger(dirs datadir.Dirs, view *snapshotsync.CanonicalView) error {
	data, err := view.MarshalState()
	if err != nil {
		return err
	}
	return os.WriteFile(ledgerStatePath(dirs), data, 0o644)
}

func ledgerStatePath(dirs datadir.Dirs) string {
	return filepath.Join(dirs.Snap, snapshotsync.CanonicalViewStateFile)
}

func canonicalEntries(view *snapshotsync.CanonicalView) []*snapshot.FileEntry {
	items := view.Canonical()
	entries := make([]*snapshot.FileEntry, 0, len(items))
	for _, item := range items {
		if e := snapshot.EntryFromPreverified(item); e != nil {
			entries = append(entries, e)
		}
	}
	return entries
}
