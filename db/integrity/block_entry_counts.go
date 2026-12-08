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

package integrity

import (
	"context"
	"os"
	"strings"

	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/snaptype"
)

// CheckBlockEntryCounts compares every block snapshot against the range its
// filename promises, and each of its accessors against the primary it indexes.
// It reads headers only, so it is cheap enough to run over a whole datadir.
func CheckBlockEntryCounts(ctx context.Context, dirs datadir.Dirs, failFast bool) error {
	var probs problems

	ents, err := os.ReadDir(dirs.Snap)
	if err != nil {
		return err
	}
	for _, e := range ents {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".seg") {
			continue
		}
		info, _, ok := snaptype.ParseFileName(dirs.Snap, e.Name())
		if !ok || info.Type == nil {
			continue
		}
		for _, check := range []func(snaptype.FileInfo) error{
			freezeblocks.VerifyCountsAgainstName,
			freezeblocks.VerifyAccessorsAgainstPrimary,
		} {
			if err := check(info); err != nil {
				if stop := probs.report(failFast, err); stop != nil {
					return stop
				}
			}
		}
	}
	return probs.verdict("BlockEntryCounts")
}
