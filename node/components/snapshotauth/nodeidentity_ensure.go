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

	"github.com/mr-tron/base58"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
	"github.com/erigontech/erigon/p2p/enr"
)

// EnsureNodeIdentity returns this node's own identity, minting it on first
// start. backupDir empty means the identity is as disposable as the datadir.
//
// A nil node key leaves nothing to bind, so there is no identity to mint.
//
// The signer returned is the key the identity's log names as its authority
// now, so what the node signs with is what a verifier will check against.
func EnsureNodeIdentity(ctx context.Context, datadir, backupDir string, nodeKey *ecdsa.PrivateKey, mint *scid.Suite, logger log.Logger) (*NodeIdentity, scid.Signer, error) {
	if nodeKey == nil {
		return nil, nil, nil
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
		return nil, nil, err
	}

	store := NodeIdentityStore{
		Path:       filepath.Join(datadir, DefaultNodeIdentityFileName),
		BackupPath: backup(DefaultNodeIdentityFileName),
	}
	now := time.Now()
	// mint decides the suite a new authority chain derives in. It does not
	// move an identity that already exists: a log commits to its successor by
	// hash, so changing suite is a rotation.
	ring := scid.SeedKeyring{Seed: seed, Suite: mint}
	id, err := store.LoadOrMint(ctx, ring, [][]byte{crypto.CompressPubkey(&nodeKey.PublicKey)}, now)
	if err != nil {
		return nil, nil, err
	}
	signer, err := authoritySigner(ctx, ring, id, now)
	if err != nil {
		return nil, nil, err
	}
	if signer == nil {
		// The log survived and the seed behind it did not, so this node can
		// still be recognised and can no longer vouch for anything. It keeps
		// running and publishes nothing a peer under trust will count.
		logger.Warn("[snapshotauth] node identity has no signing key here; this node cannot issue grants",
			"did", id.DID)
	}
	logger.Info("[snapshotauth] node identity", "did", id.DID, "entries", len(id.Log), "backup", backupDir != "")
	return id, signer, nil
}

// authoritySigner walks the keyring for the generation the log currently
// names, and returns nil when this node holds none of them.
func authoritySigner(ctx context.Context, ring scid.Keyring, id *NodeIdentity, at time.Time) (scid.Signer, error) {
	return AuthoritySignerFor(ctx, ring, id.State, len(id.Log), at)
}

// ENRLocator renders an identity for the "scid" ENR entry, and reports
// whether there is one to advertise.
func ENRLocator(id *NodeIdentity) (enr.SCID, bool) {
	if id == nil {
		return enr.SCID{}, false
	}
	raw, err := base58.Decode(id.SCID)
	if err != nil || len(raw) != len(enr.SCID{}) {
		return enr.SCID{}, false
	}
	return enr.SCID(raw), true
}
