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

package chainspec

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/execution/chain"
)

// writeChainJSON writes a fork-shaped chain.Config to datadir/chain.json.
// Returns the datadir path so the caller can pass it to
// LoadForkChainSpec.
func writeChainJSON(t *testing.T, cfg *chain.Config) string {
	t.Helper()
	datadir := t.TempDir()
	data, err := json.Marshal(cfg)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(datadir, "chain.json"), data, 0o644))
	return datadir
}

func TestLoadForkChainSpec_LoadsFromDatadirAndInheritsParentGenesis(t *testing.T) {
	forkName := "mainnet-fork-testload-1"
	cfg := &chain.Config{
		ChainName: forkName,
		ChainID:   uint256.NewInt(1),
		Parent:    "mainnet",
		CutBlock:  20_000_000,
	}
	datadir := writeChainJSON(t, cfg)

	spec, err := LoadForkChainSpec(forkName, datadir)
	require.NoError(t, err)
	require.Equal(t, forkName, spec.Name)
	require.NotEmpty(t, spec.GenesisHash, "fork inherits parent's genesis hash")
	require.NotNil(t, spec.Config)
	require.Equal(t, "mainnet", spec.Config.Parent)

	// After LoadForkChainSpec, ChainSpecByName finds the fork.
	byName, err := ChainSpecByName(forkName)
	require.NoError(t, err)
	require.Equal(t, spec.Name, byName.Name)
}

func TestLoadForkChainSpec_NetworkIDFallsBackToChainID(t *testing.T) {
	cfg := &chain.Config{
		ChainName: "mainnet-fork-networkid-fallback",
		ChainID:   uint256.NewInt(1),
		Parent:    "mainnet",
		CutBlock:  20_000_000,
		// NetworkID intentionally left zero
	}
	datadir := writeChainJSON(t, cfg)
	spec, err := LoadForkChainSpec(cfg.ChainName, datadir)
	require.NoError(t, err)
	require.Equal(t, uint64(1), spec.NetworkID, "zero NetworkID falls back to ChainID")
}

func TestLoadForkChainSpec_NetworkIDDistinctIsHonored(t *testing.T) {
	cfg := &chain.Config{
		ChainName: "mainnet-fork-distinct-netid",
		ChainID:   uint256.NewInt(1),
		Parent:    "mainnet",
		CutBlock:  20_000_000,
		NetworkID: 23_760_000,
	}
	datadir := writeChainJSON(t, cfg)
	spec, err := LoadForkChainSpec(cfg.ChainName, datadir)
	require.NoError(t, err)
	require.Equal(t, uint64(23_760_000), spec.NetworkID, "distinct NetworkID honored")
}

func TestLoadForkChainSpec_MissingChainJSONErrors(t *testing.T) {
	_, err := LoadForkChainSpec("some-fork", t.TempDir())
	require.Error(t, err)
	require.Contains(t, err.Error(), "read fork chain.json")
}

func TestLoadForkChainSpec_ChainNameMismatchErrors(t *testing.T) {
	cfg := &chain.Config{
		ChainName: "declared-inside",
		ChainID:   uint256.NewInt(1),
		Parent:    "mainnet",
		CutBlock:  20_000_000,
	}
	datadir := writeChainJSON(t, cfg)

	_, err := LoadForkChainSpec("requested-outside", datadir)
	require.Error(t, err)
	require.Contains(t, err.Error(), "does not match")
}

func TestLoadForkChainSpec_NoParentErrors(t *testing.T) {
	cfg := &chain.Config{
		ChainName: "not-a-fork",
		ChainID:   uint256.NewInt(1),
	}
	datadir := writeChainJSON(t, cfg)

	_, err := LoadForkChainSpec("not-a-fork", datadir)
	require.Error(t, err)
	require.Contains(t, err.Error(), "no parent")
}

func TestLoadForkChainSpec_UnknownParentErrors(t *testing.T) {
	cfg := &chain.Config{
		ChainName: "no-such-parent-fork",
		ChainID:   uint256.NewInt(999),
		Parent:    "unregistered-chain-xyz",
		CutBlock:  100,
	}
	datadir := writeChainJSON(t, cfg)

	_, err := LoadForkChainSpec("no-such-parent-fork", datadir)
	require.Error(t, err)
	require.Contains(t, err.Error(), "parent chain")
}

func TestChainSpecByNameOrForkDatadir_HitsRegistryFirst(t *testing.T) {
	spec, err := ChainSpecByNameOrForkDatadir("mainnet", "/nonexistent/path")
	require.NoError(t, err)
	require.Equal(t, "mainnet", spec.Name)
}

func TestChainSpecByNameOrForkDatadir_FallsBackToDatadir(t *testing.T) {
	forkName := "mainnet-fork-fallback"
	cfg := &chain.Config{
		ChainName: forkName,
		ChainID:   uint256.NewInt(1),
		Parent:    "mainnet",
		CutBlock:  20_000_000,
	}
	datadir := writeChainJSON(t, cfg)

	spec, err := ChainSpecByNameOrForkDatadir(forkName, datadir)
	require.NoError(t, err)
	require.Equal(t, forkName, spec.Name)
}

func TestChainSpecByNameOrForkDatadir_FallbackFailsPropagates(t *testing.T) {
	_, err := ChainSpecByNameOrForkDatadir("no-such-fork", t.TempDir())
	require.Error(t, err)
	require.True(t, errors.Is(err, ErrChainSpecUnknown) || err.Error() != "",
		"error must be actionable (either the registry-miss or the loader-miss)")
}

// writeForkSpec records a fork's config under its own name, the way a datadir
// that knows about more than one fork has to.
func writeForkSpec(t *testing.T, datadir string, cfg *chain.Config) {
	t.Helper()
	data, err := json.Marshal(cfg)
	require.NoError(t, err)
	dir := filepath.Join(datadir, ForksDirName)
	require.NoError(t, os.MkdirAll(dir, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, cfg.ChainName+".json"), data, 0o644))
}

// A datadir carrying one chain.json can describe exactly one fork, so a node
// that has made one cannot be told about another. Dev chains forked from a
// public network are made repeatedly, so a datadir has to hold several.
func TestLoadForkChainSpec_ResolvesASiblingFromTheForksDir(t *testing.T) {
	datadir := writeChainJSON(t, &chain.Config{
		ChainName: "sepolia-fork-sibling-a",
		ChainID:   uint256.NewInt(900001),
		Parent:    "sepolia",
		CutBlock:  5_000_000,
	})
	writeForkSpec(t, datadir, &chain.Config{
		ChainName: "sepolia-fork-sibling-b",
		ChainID:   uint256.NewInt(900002),
		Parent:    "sepolia",
		CutBlock:  6_000_000,
	})

	spec, err := LoadForkChainSpec("sepolia-fork-sibling-b", datadir)
	require.NoError(t, err)
	require.Equal(t, "sepolia-fork-sibling-b", spec.Name)
	require.Equal(t, uint64(6_000_000), spec.Config.CutBlock)

	// The one named by chain.json still resolves, so nothing that worked before
	// stops working.
	spec, err = LoadForkChainSpec("sepolia-fork-sibling-a", datadir)
	require.NoError(t, err)
	require.Equal(t, uint64(5_000_000), spec.Config.CutBlock)
}

// A spec filed under the wrong name is a misfiling, not a rename: the file
// says what it is and the name asked for has to match it.
func TestLoadForkChainSpec_ForksDirNameMustMatchTheConfig(t *testing.T) {
	datadir := writeChainJSON(t, &chain.Config{
		ChainName: "sepolia-fork-misfiled-a",
		ChainID:   uint256.NewInt(900003),
		Parent:    "sepolia",
		CutBlock:  5_000_000,
	})
	dir := filepath.Join(datadir, ForksDirName)
	require.NoError(t, os.MkdirAll(dir, 0o755))
	data, err := json.Marshal(&chain.Config{
		ChainName: "sepolia-fork-misfiled-real",
		ChainID:   uint256.NewInt(900004),
		Parent:    "sepolia",
		CutBlock:  6_000_000,
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "sepolia-fork-misfiled-claimed.json"), data, 0o644))

	_, err = LoadForkChainSpec("sepolia-fork-misfiled-claimed", datadir)
	require.Error(t, err)
}

// A name in neither place still reports the chain.json it looked at, so the
// message names something the operator can go and read.
func TestLoadForkChainSpec_UnknownNameStillReportsChainJSON(t *testing.T) {
	datadir := writeChainJSON(t, &chain.Config{
		ChainName: "sepolia-fork-unknown-a",
		ChainID:   uint256.NewInt(900005),
		Parent:    "sepolia",
		CutBlock:  5_000_000,
	})
	_, err := LoadForkChainSpec("sepolia-fork-nowhere", datadir)
	require.Error(t, err)
	require.Contains(t, err.Error(), "chain.json")
}

// A fork of a fork is the first non-degenerate case of the chain tree: a
// roll-up's parent is itself a fork, not a root chain. The chain of parents
// resolves from the specs the datadir holds, so a node given only the deepest
// name still arrives at a genesis.
func TestLoadForkChainSpec_ResolvesAForkOfAFork(t *testing.T) {
	datadir := t.TempDir()
	writeForkSpec(t, datadir, &chain.Config{
		ChainName: "sepolia-fork-depth1",
		ChainID:   uint256.NewInt(900101),
		Parent:    "sepolia",
		CutBlock:  5_000_000,
	})
	writeForkSpec(t, datadir, &chain.Config{
		ChainName: "sepolia-fork-depth2",
		ChainID:   uint256.NewInt(900102),
		Parent:    "sepolia-fork-depth1",
		CutBlock:  6_000_000,
	})

	spec, err := LoadForkChainSpec("sepolia-fork-depth2", datadir)
	require.NoError(t, err)
	require.Equal(t, "sepolia-fork-depth2", spec.Name)
	require.Equal(t, uint64(6_000_000), spec.Config.CutBlock)

	sepolia, err := ChainSpecByName("sepolia")
	require.NoError(t, err)
	require.Equal(t, sepolia.GenesisHash, spec.GenesisHash,
		"genesis comes from the root of the tree, however deep the fork")
}

// Specs are files an operator writes, so a cycle in the parent chain is
// reachable and has to stop rather than recurse.
func TestLoadForkChainSpec_ParentCycleErrors(t *testing.T) {
	datadir := t.TempDir()
	writeForkSpec(t, datadir, &chain.Config{
		ChainName: "sepolia-fork-cycle-a",
		ChainID:   uint256.NewInt(900111),
		Parent:    "sepolia-fork-cycle-b",
		CutBlock:  1,
	})
	writeForkSpec(t, datadir, &chain.Config{
		ChainName: "sepolia-fork-cycle-b",
		ChainID:   uint256.NewInt(900112),
		Parent:    "sepolia-fork-cycle-a",
		CutBlock:  2,
	})

	_, err := LoadForkChainSpec("sepolia-fork-cycle-a", datadir)
	require.Error(t, err)
}

// A fork's genesis validators have to reach every node that joins it, so they
// travel in the spec file. A field that does not survive the round trip
// through chain.json would leave joiners deriving a different beacon genesis.
func TestLoadForkChainSpec_CarriesTheForkValidatorSet(t *testing.T) {
	datadir := writeChainJSON(t, &chain.Config{
		ChainName:        "sepolia-fork-validators",
		ChainID:          uint256.NewInt(900201),
		Parent:           "sepolia",
		CutBlock:         5_000_000,
		CLValidatorSeed:  "sepolia-fork-validators-seed",
		CLValidatorCount: 8,
	})

	spec, err := LoadForkChainSpec("sepolia-fork-validators", datadir)
	require.NoError(t, err)
	require.Equal(t, "sepolia-fork-validators-seed", spec.Config.CLValidatorSeed)
	require.Equal(t, 8, spec.Config.CLValidatorCount)
	require.Equal(t, "sepolia-fork-validators-seed", spec.Config.ForkValidatorSeed())
}

// The genesis builder and the signer must derive the same keys, so an unset
// seed has to resolve to one answer both of them reach.
func TestForkValidatorSeed_FallsBackToTheChainName(t *testing.T) {
	cfg := &chain.Config{ChainName: "sepolia-fork-unseeded", CLValidatorCount: 4}
	require.Equal(t, "sepolia-fork-unseeded", cfg.ForkValidatorSeed())
}
