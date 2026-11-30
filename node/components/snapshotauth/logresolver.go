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
	"fmt"
	"os"
	"path/filepath"

	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

// DirLogResolver reads identity logs from a directory, one file per
// identity named <scid>.json.
//
// This is the source that needs no network: an operator hands a node
// the trust root's log the same way they hand it the trust root. The
// bytes are not trusted for being on disk — ResolveTrustRoots verifies
// the log and binds it back to the identity that was asked for, so a
// misfiled or swapped log is caught rather than believed.
func DirLogResolver(dir string) LogResolver {
	return func(scidID string) ([]map[string]any, error) {
		// The identifier reaches here from a config string or off the
		// wire, so it has to be an identifier before it is a path.
		if _, ok := scid.ParseDID(scid.DIDPrefix + scidID); !ok {
			return nil, fmt.Errorf("resolve log: %q is not an identifier", scidID)
		}
		path := filepath.Join(dir, scidID+".json")
		raw, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("resolve log %s: %w", path, err)
		}
		return scid.ParseLog(raw)
	}
}
