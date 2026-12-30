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

package storage

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync"

	"github.com/anacrolix/torrent/metainfo"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/diagnostics/metrics"
	"github.com/erigontech/erigon/node/components/storage/snapshot"
	"github.com/erigontech/erigon/node/components/storage/validation"
)

// mxSwarmHashMismatch counts names this node produced under bytes the swarm had
// bound otherwise. A clean rebuild reproduces the agreed bytes, so the series is
// expected to stay flat and any movement is a production defect to chase.
var mxSwarmHashMismatch = metrics.GetOrCreateCounter(`snapshot_swarm_hash_mismatch`)

// SwarmHashValidator holds a file back from advertisement when the swarm has
// bound its name to other bytes. A rebuild reproduces a name, and whether it
// reproduced the generation is a separate question that only the ledger
// answers; offering the node's own would publish one generation under an agreed
// name. What is withheld is the advertisement — the file stays on disk and the
// node goes on reading what it produced.
//
// Nothing here compares a file with its own sibling .torrent, which says only
// that the node holds what it minted. InfoHashValidator asks that.
type SwarmHashValidator struct {
	// SnapDir is the snapshots directory the files live under.
	SnapDir string
	// Agreed answers the hash the swarm has bound to a name, and whether it
	// has bound one at all. A name it has not bound has nothing to disagree
	// with: the node produces ranges of its own at a frontier it is ahead on.
	Agreed func(name string) (string, bool)
	Logger log.Logger

	reported sync.Map // file name -> struct{} for the names already reported
}

// Name implements validation.StepValidator.
func (*SwarmHashValidator) Name() string { return "swarm_hash_match" }

// ValidateStep implements validation.StepValidator.
func (v *SwarmHashValidator) ValidateStep(_ context.Context, files []*snapshot.FileEntry) error {
	if v.Agreed == nil {
		return nil
	}
	for _, f := range files {
		if f == nil || !f.Local {
			continue
		}
		if err := v.checkFile(f.Name); err != nil {
			return &validation.FileError{File: f.Name, Err: err}
		}
	}
	return nil
}

func (v *SwarmHashValidator) checkFile(name string) error {
	if v.SnapDir == "" {
		return fmt.Errorf("SwarmHashValidator: empty SnapDir")
	}
	agreed, bound := v.Agreed(name)
	if !bound {
		return nil
	}
	torrentPath := snapshot.ResolveExistingPath(v.SnapDir, name) + ".torrent"
	if _, err := os.Stat(torrentPath); err != nil {
		if os.IsNotExist(err) {
			return fmt.Errorf("torrent not yet seeded: %w", validation.ErrPause)
		}
		return fmt.Errorf("stat torrent: %w", err)
	}
	own, err := infoHashOfTorrent(torrentPath)
	if err != nil {
		return err
	}
	if strings.EqualFold(own, agreed) {
		return nil
	}
	v.report(name, own, agreed)
	return fmt.Errorf("produced %s under bytes the swarm bound to %s", own, agreed)
}

// report names the mismatch once per file. The sweep re-runs the batch while
// any member is settling, and a line per sweep would bury the first.
func (v *SwarmHashValidator) report(name, own, agreed string) {
	if _, seen := v.reported.LoadOrStore(name, struct{}{}); seen {
		return
	}
	mxSwarmHashMismatch.Inc()
	logger := v.Logger
	if logger == nil {
		logger = log.Root()
	}
	logger.Warn("[storage] a rebuild produced bytes the swarm did not agree; holding the file local and unadvertised",
		"file", name, "produced", own, "agreed", agreed)
}

func infoHashOfTorrent(torrentPath string) (string, error) {
	mi, err := metainfo.LoadFromFile(torrentPath)
	if err != nil {
		return "", fmt.Errorf("load metainfo from %s: %w", torrentPath, err)
	}
	return mi.HashInfoBytes().HexString(), nil
}
