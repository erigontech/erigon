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
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

// DefaultNodeIdentityFileName is where a node keeps its own log inside the
// datadir.
const DefaultNodeIdentityFileName = "snapshot-identity.json"

// NodeIdentity is a node's own SCID and the log that backs it.
type NodeIdentity struct {
	SCID  string
	DID   string
	State *scid.State
	Log   []map[string]any
}

// NodeIdentityStore holds a node's log in the datadir and keeps a backup the
// datadir's removal cannot take with it. BackupPath may be empty, which only
// means the identity is as disposable as the datadir.
type NodeIdentityStore struct {
	Path       string
	BackupPath string
}

// LoadOrMint returns the node's identity, minting one on first start.
//
// The log is authoritative, never the seed: after an org adopts a node its
// own key is deliberately out of the authority set, and re-minting then would
// discard the identity and every delegation issued to it.
func (s NodeIdentityStore) LoadOrMint(ctx context.Context, ring scid.Keyring, nodeKeys [][]byte, now time.Time) (*NodeIdentity, error) {
	primary, err := readOrSetAside(s.Path)
	if err != nil {
		return nil, err
	}
	backup, err := readOrSetAside(s.BackupPath)
	if err != nil {
		return nil, err
	}

	switch {
	case primary != nil && backup != nil:
		if primary.SCID != backup.SCID {
			return nil, fmt.Errorf("node identity: %s names %s but %s names %s; two identities, no safe pick",
				s.Path, primary.SCID, s.BackupPath, backup.SCID)
		}
		if len(backup.Log) > len(primary.Log) {
			primary = backup
		}
	case primary == nil && backup != nil:
		primary = backup
	case primary == nil && backup == nil:
		primary, err = mintNodeIdentity(ctx, ring, nodeKeys, now)
		if err != nil {
			return nil, err
		}
	}

	if err := s.write(primary); err != nil {
		return nil, err
	}
	return primary, nil
}

func mintNodeIdentity(ctx context.Context, ring scid.Keyring, nodeKeys [][]byte, now time.Time) (*NodeIdentity, error) {
	authority, err := ring.At(ctx, 0)
	if err != nil {
		return nil, err
	}
	successor, err := ring.At(ctx, 1)
	if err != nil {
		return nil, err
	}
	g, err := scid.NewNodeGenesis(scid.NodeParams{
		UpdateKeys:    [][]byte{authority.PublicKey()},
		NextKeyHashes: [][]byte{scid.KeyHash(successor.PublicKey())},
		NodeKeys:      nodeKeys,
		Time:          now,
	})
	if err != nil {
		return nil, err
	}
	return verified([]map[string]any{g.Doc})
}

// SupersededSuffix names where a node's log goes when its chain stops
// accepting the suite it was minted in.
const SupersededSuffix = ".superseded"

// readOrSetAside treats a log in a suite the chain no longer accepts as
// absent: nothing granted to it can verify any more, so the node mints again.
// The file is moved rather than deleted, because it is still the record of
// who this node was.
func readOrSetAside(path string) (*NodeIdentity, error) {
	id, err := readLog(path)
	if !errors.Is(err, scid.ErrSuiteNotAccepted) {
		return id, err
	}
	if err := os.Rename(path, path+SupersededSuffix); err != nil {
		return nil, fmt.Errorf("setting aside node identity %s: %w", path, err)
	}
	return nil, nil
}

// readLog returns nil when there is nothing at path. Anything there that does
// not verify is an error: a node that quietly mints a fresh identity over a
// damaged log loses every delegation issued to the old one.
func readLog(path string) (*NodeIdentity, error) {
	if path == "" {
		return nil, nil
	}
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("reading node identity %s: %w", path, err)
	}
	entries, err := scid.ParseLog(raw)
	if err != nil {
		return nil, fmt.Errorf("node identity %s: %w", path, err)
	}
	id, err := verified(entries)
	if err != nil {
		return nil, fmt.Errorf("node identity %s: %w", path, err)
	}
	return id, nil
}

func verified(entries []map[string]any) (*NodeIdentity, error) {
	state, err := scid.VerifyLog(entries)
	if err != nil {
		return nil, err
	}
	return &NodeIdentity{
		SCID:  state.SCID,
		DID:   scid.DIDPrefix + state.SCID,
		State: state,
		Log:   entries,
	}, nil
}

func (s NodeIdentityStore) write(id *NodeIdentity) error {
	raw, err := scid.MarshalLog(id.Log)
	if err != nil {
		return err
	}
	for _, path := range []string{s.Path, s.BackupPath} {
		if path == "" {
			continue
		}
		if err := writeMirrored(path, raw); err != nil {
			return err
		}
	}
	return nil
}

// writeMirrored writes one of a file's copies, leaving it alone when the
// bytes already match so a restart does not churn the disk.
func writeMirrored(path string, raw []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return fmt.Errorf("dir for %s: %w", path, err)
	}
	if existing, err := os.ReadFile(path); err == nil && bytes.Equal(existing, raw) {
		return nil
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		return fmt.Errorf("writing %s: %w", path, err)
	}
	return nil
}
