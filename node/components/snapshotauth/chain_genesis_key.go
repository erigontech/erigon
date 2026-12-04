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
	"crypto/ecdsa"
	"fmt"
	"os"
	"path/filepath"

	"github.com/erigontech/erigon/common/crypto"
)

// ChainGenesisKeyPath is where a chain's genesis key lives under dir.
func ChainGenesisKeyPath(dir, chain string) string {
	return filepath.Join(dir, "chain-genesis-"+chain+".hex")
}

// LoadOrCreateChainGenesisKey returns the chain's genesis key, minting it on
// first use. It reports whether this call minted it.
//
// Only an absent file is minted over. A key that exists but cannot be read is
// an error: regenerating there would mint a new chain identity and strand
// every delegation issued under the old one.
func LoadOrCreateChainGenesisKey(dir, chain string) (*ecdsa.PrivateKey, bool, error) {
	if chain == "" {
		return nil, false, fmt.Errorf("chain genesis key: no chain named")
	}
	path := ChainGenesisKeyPath(dir, chain)

	_, err := os.Stat(path)
	switch {
	case err == nil:
		key, loadErr := crypto.LoadECDSA(path)
		if loadErr != nil {
			return nil, false, fmt.Errorf("chain genesis key %q: %w", path, loadErr)
		}
		return key, false, nil
	case !os.IsNotExist(err):
		return nil, false, fmt.Errorf("chain genesis key %q: %w", path, err)
	}

	if mkdirAllErr := os.MkdirAll(dir, 0o700); mkdirAllErr != nil {
		return nil, false, fmt.Errorf("chain genesis key dir %q: %w", dir, mkdirAllErr)
	}
	key, err := crypto.GenerateKey()
	if err != nil {
		return nil, false, fmt.Errorf("chain genesis key for %q: %w", chain, err)
	}
	if err := crypto.SaveECDSA(path, key); err != nil {
		return nil, false, fmt.Errorf("chain genesis key %q: %w", path, err)
	}
	if err := os.Chmod(path, 0o600); err != nil {
		return nil, false, fmt.Errorf("chain genesis key %q: %w", path, err)
	}
	return key, true, nil
}
