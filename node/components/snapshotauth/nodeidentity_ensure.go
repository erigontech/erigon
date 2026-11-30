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
	"context"
	"crypto/ecdsa"
	"path/filepath"
	"time"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

// EnsureNodeIdentity returns this node's own identity, minting it on first
// start. backupDir empty means the identity is as disposable as the datadir.
//
// A nil node key leaves nothing to bind, so there is no identity to mint.
func EnsureNodeIdentity(ctx context.Context, datadir, backupDir string, nodeKey *ecdsa.PrivateKey, logger log.Logger) (*NodeIdentity, error) {
	if nodeKey == nil {
		return nil, nil
	}
	backup := func(name string) string {
		if backupDir == "" {
			return ""
		}
		return filepath.Join(backupDir, name)
	}

	seed, err := AuthoritySeedStore{
		Path:       filepath.Join(datadir, DefaultAuthoritySeedFileName),
		BackupPath: backup(DefaultAuthoritySeedFileName),
	}.LoadOrCreate()
	if err != nil {
		return nil, err
	}

	store := NodeIdentityStore{
		Path:       filepath.Join(datadir, DefaultNodeIdentityFileName),
		BackupPath: backup(DefaultNodeIdentityFileName),
	}
	id, err := store.LoadOrMint(ctx, scid.SeedKeyring{Seed: seed},
		[][]byte{crypto.CompressPubkey(&nodeKey.PublicKey)}, time.Now())
	if err != nil {
		return nil, err
	}
	logger.Info("[snapshotauth] node identity", "did", id.DID, "entries", len(id.Log), "backup", backupDir != "")
	return id, nil
}
