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

package eth

import (
	"fmt"

	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/kvcfg"
	"github.com/erigontech/erigon/node/components/snapshotauth"
)

// pinTrustRoots records the roots a datadir was created under, and refuses to
// open it under different ones. A pin written under an earlier spelling of the
// same roots is rewritten in the current one.
func pinTrustRoots(tx kv.RwTx, roots []snapshotauth.TrustRoot) error {
	pin := snapshotauth.TrustRootPin(roots)
	stored, err := tx.GetOne(kv.DatabaseInfo, kvcfg.SnapTrustPin)
	if err != nil {
		return err
	}
	if stored != nil && !snapshotauth.TrustRootPinMatches(stored, roots) {
		return fmt.Errorf("snapshot trust root universe changed since the datadir was created (pinned to %q, configured %q); changing trust roots mid-life is prohibited — reset the datadir to rotate", stored, pin)
	}
	return tx.Put(kv.DatabaseInfo, kvcfg.SnapTrustPin, []byte(pin))
}
