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
	"crypto/rand"
	"errors"
	"fmt"
	"os"

	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

// DefaultAuthoritySeedFileName is where a node keeps the secret its authority
// chain derives from.
const DefaultAuthoritySeedFileName = "snapshot-authority.seed"

// AuthoritySeedStore holds the secret behind a locally derived authority
// chain, mirrored like the log: it is the other half the datadir must not be
// able to take with it. A node whose keys live outside this process has no
// seed and needs none of this.
type AuthoritySeedStore struct {
	Path       string
	BackupPath string
}

// LoadOrCreate returns the seed, generating one on first start.
//
// A damaged seed is an error rather than a fresh one: generating over it
// leaves a log that still names the identity and nothing that can extend it.
func (s AuthoritySeedStore) LoadOrCreate() ([]byte, error) {
	primary, err := readSeed(s.Path)
	if err != nil {
		return nil, err
	}
	backup, err := readSeed(s.BackupPath)
	if err != nil {
		return nil, err
	}

	switch {
	case primary != nil && backup != nil:
		if !bytes.Equal(primary, backup) {
			return nil, fmt.Errorf("authority seed: %s and %s hold different secrets; two identities, no safe pick",
				s.Path, s.BackupPath)
		}
	case primary == nil && backup != nil:
		primary = backup
	case primary == nil && backup == nil:
		primary = make([]byte, scid.MinSeedLen)
		if _, err := rand.Read(primary); err != nil {
			return nil, fmt.Errorf("authority seed: %w", err)
		}
	}

	for _, path := range []string{s.Path, s.BackupPath} {
		if path == "" {
			continue
		}
		if err := writeMirrored(path, primary); err != nil {
			return nil, err
		}
	}
	return primary, nil
}

func readSeed(path string) ([]byte, error) {
	if path == "" {
		return nil, nil
	}
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("reading authority seed %s: %w", path, err)
	}
	if len(raw) < scid.MinSeedLen {
		return nil, fmt.Errorf("authority seed %s is %d bytes, needs at least %d", path, len(raw), scid.MinSeedLen)
	}
	return raw, nil
}
