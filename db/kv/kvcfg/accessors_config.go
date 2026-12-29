// Copyright 2021 The Erigon Authors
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

package kvcfg

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/erigontech/erigon/db/kv"
)

type ConfigKey []byte

var (
	PersistReceipts   = ConfigKey("persist.receipts")
	CommitmentHistory = ConfigKey("commitment.history")

	// SnapLifecycleDrivenByStorage, SnapP2PManifest, and
	// SnapBootstrapFromPreverified persist the snapshot-flow mode
	// flags so that omitting one on restart can't silently downgrade
	// the datadir to the legacy stage-driven path. Live-rig discovery
	// 2026-06-02: launching without --snap.lifecycle-driven-by-storage
	// left Provider.Inventory nil and the new mode-B snapshot-trim
	// path was a silent no-op.
	SnapLifecycleDrivenByStorage = ConfigKey("snap.lifecycle-driven-by-storage")
	SnapP2PManifest              = ConfigKey("snap.p2p-manifest")
	SnapBootstrapFromPreverified = ConfigKey("snap.bootstrap-from-preverified")

	// SnapTrustPin names the identities the datadir was created to
	// trust, as a sorted comma-joined list of SCIDs. Locks the trust
	// universe to the datadir: an operator restart pointed at a
	// different trust spec is effectively unauthorised auth rotation,
	// and refuses at startup. Rotating the keys behind a pinned
	// identity is not such a change and does not move the pin.
	//
	// Datadirs created before the pin was readable hold a 32-byte hash
	// under this same key; it is replaced in place on first open.
	SnapTrustPin = ConfigKey("snap.trust.fingerprint")
)

// SnapNamespaceOff names a namespace an unwind turned off because nothing could
// bring its invalidated range back. The datadir outranks the configuration
// here: the range is no more recoverable on the next boot than it was on this
// one, so a node configured to want the namespace still does not get it.
func SnapNamespaceOff(namespace string) ConfigKey {
	return ConfigKey("snap.namespace-off." + namespace)
}

// unwindTo names the block an unwind cut the chain back to and has not yet
// removed the files above. The cut commits the target with the truncation and
// the removal follows it, so a process that dies between the two leaves files
// covering a range the DB has disowned — which a start reads as coverage and
// resets forward from. Absence means nothing is outstanding; a target of 0 is a
// legitimate unwind, so the question is whether the key is there, not what it
// holds.
var unwindTo = ConfigKey("snap.unwind-to")

// UnwindTo reports the recorded target, if an unwind is outstanding.
func UnwindTo(tx kv.Tx) (uint64, bool, error) {
	v, err := tx.GetOne(kv.DatabaseInfo, unwindTo)
	if err != nil {
		return 0, false, err
	}
	if len(v) == 0 {
		return 0, false, nil
	}
	if len(v) != 8 {
		return 0, false, fmt.Errorf("unwind-to record is %d bytes, want 8", len(v))
	}
	return binary.BigEndian.Uint64(v), true, nil
}

// SetUnwindTo records the target. Belongs in the cut's own tx: a record that
// commits separately from the truncation leaves the window it exists to close.
func SetUnwindTo(tx kv.RwTx, toBlock uint64) error {
	var v [8]byte
	binary.BigEndian.PutUint64(v[:], toBlock)
	return tx.Put(kv.DatabaseInfo, unwindTo, v[:])
}

// ClearUnwindTo discharges the record, once the files it stood for are gone.
func ClearUnwindTo(tx kv.RwTx) error {
	return tx.Delete(kv.DatabaseInfo, unwindTo)
}

func (k ConfigKey) Enabled(tx kv.Tx) (bool, error) { return kv.GetBool(tx, kv.DatabaseInfo, k) }

func (k ConfigKey) EnsureNotChanged(tx kv.RwTx, value bool) (notChanged, enabled bool, err error) {
	return kv.EnsureNotChangedBool(tx, kv.DatabaseInfo, k, value)
}

func (k ConfigKey) ForceWrite(tx kv.RwTx, enabled bool) error {
	if enabled {
		if err := tx.Put(kv.DatabaseInfo, k, []byte{1}); err != nil {
			return err
		}
	} else {
		if err := tx.Put(kv.DatabaseInfo, k, []byte{0}); err != nil {
			return err
		}
	}
	return nil
}

func (k ConfigKey) MustBeEnabled(tx kv.Tx, msg string) error {
	enabled, err := k.Enabled(tx)
	if err != nil {
		return err
	}
	if !enabled {
		return errors.New(msg)
	}
	return nil
}
