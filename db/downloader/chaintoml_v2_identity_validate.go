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

package downloader

import (
	"encoding/hex"
	"fmt"
	"strings"
)

// contentRootHexLen is a §4 root: SHA-256, written as hex.
const contentRootHexLen = 64

// minPieceLength is the 16 KiB block the content root is built from. A
// piece smaller than one block cannot be addressed in the tree.
const minPieceLength = 16384

// validate refuses an entry whose identity fields describe nothing.
//
// The quorum key is (name, root), so a field voted under that key needs the
// root to be voted at all. Locators (hash, hash_v2) and the chain anchor are
// exempt by nature rather than by exception: a locator says where to fetch,
// and an anchor is checked against the chain without reading the file.
func (f FileIdentity) validate(where string) error {
	if f.Root == "" {
		var orphaned []string
		if f.Size != 0 {
			orphaned = append(orphaned, "size")
		}
		if f.PieceLength != 0 {
			orphaned = append(orphaned, "piece_length")
		}
		if f.Encoding != "" {
			orphaned = append(orphaned, "encoding")
		}
		if f.Salt != "" {
			orphaned = append(orphaned, "salt")
		}
		if f.DA != nil {
			orphaned = append(orphaned, "da")
		}
		if len(orphaned) > 0 {
			return fmt.Errorf("%s: %s without a root - nothing names the bytes they describe", where, strings.Join(orphaned, ", "))
		}
		return nil
	}

	if err := validateRootHex(f.Root); err != nil {
		return fmt.Errorf("%s: root: %w", where, err)
	}
	if f.PieceLength != 0 {
		if f.PieceLength < minPieceLength || f.PieceLength&(f.PieceLength-1) != 0 {
			return fmt.Errorf("%s: piece_length %d is not a power of two of at least %d", where, f.PieceLength, minPieceLength)
		}
	}
	if f.DA != nil {
		if err := f.DA.validate(); err != nil {
			return fmt.Errorf("%s: da: %w", where, err)
		}
	}
	return nil
}

func validateRootHex(root string) error {
	if len(root) != contentRootHexLen {
		return fmt.Errorf("want %d hex characters, got %d", contentRootHexLen, len(root))
	}
	if _, err := hex.DecodeString(root); err != nil {
		return fmt.Errorf("not hex: %w", err)
	}
	return nil
}

// validate refuses a parity claim a sampler could not act on. The codec takes
// k, m and the field from the entry and assumes nothing from the file's class,
// so each has to be there.
func (d *DABlock) validate() error {
	if err := validateRootHex(d.ParityRoot); err != nil {
		return fmt.Errorf("parity_root: %w", err)
	}
	if d.ParitySize == 0 {
		return fmt.Errorf("parity_size is zero")
	}
	if d.K == 0 {
		return fmt.Errorf("k is zero")
	}
	if d.M == 0 {
		return fmt.Errorf("m is zero")
	}
	if d.Field == "" {
		return fmt.Errorf("field is empty")
	}
	return nil
}

func validateManifestIdentities(m *ChainTomlV2) error {
	for i := range m.Blocks {
		if err := m.Blocks[i].FileIdentity.validate(fmt.Sprintf("blocks[%d] %q", i, m.Blocks[i].Name)); err != nil {
			return err
		}
	}
	for i := range m.Meta {
		if err := m.Meta[i].FileIdentity.validate(fmt.Sprintf("meta[%d] %q", i, m.Meta[i].Name)); err != nil {
			return err
		}
	}
	for i := range m.Salt {
		if err := m.Salt[i].FileIdentity.validate(fmt.Sprintf("salt[%d] %q", i, m.Salt[i].Name)); err != nil {
			return err
		}
	}
	for i := range m.Caplin {
		if err := m.Caplin[i].FileIdentity.validate(fmt.Sprintf("caplin[%d] %q", i, m.Caplin[i].Name)); err != nil {
			return err
		}
	}
	for domain, dm := range m.Domains {
		if dm == nil {
			continue
		}
		for i := range dm.Files {
			if err := dm.Files[i].FileIdentity.validate(fmt.Sprintf("domains.%s.files[%d] %q", domain, i, dm.Files[i].Name)); err != nil {
				return err
			}
		}
	}
	return nil
}
