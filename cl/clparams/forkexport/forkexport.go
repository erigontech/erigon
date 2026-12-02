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

// Package forkexport is the shared writer for fork-chain CL config
// artefacts. Both `snapshots fork-from` (offline datadir builder) and
// `Ethereum.ApplyPostSwapHooks` (in-process debug_setFork transition)
// call WriteForkCLConfig so a byte-identical file lands on disk from
// either entry point. Equivalence is asserted by
// TestWriteForkCLConfig_TwoEntryPointsMatch in this package.
package forkexport

import (
	"context"
	"fmt"
	"os"
	"path/filepath"

	"gopkg.in/yaml.v3"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/clparams/initial_state"
	"github.com/erigontech/erigon/common/log/v3"
)

// ForkGenesisSSZFilename is Caplin's fixed genesis-state file name.
// Not fork-scoped: Caplin's CustomGenesisStatePath auto-wiring in
// cmd/utils/flags.go looks for exactly "genesis.ssz" in the datadir.
const ForkGenesisSSZFilename = "genesis.ssz"

// ForkCLConfigFilename returns the datadir-relative filename for a
// fork chain's CL config artefact. The name embeds the fork chain
// name so a datadir can carry multiple fork configs across successive
// transitions without collisions. Empty forkChainName falls back to
// the pre-fork "cl-config.yaml" for backward compatibility with root-
// chain datadirs.
func ForkCLConfigFilename(forkChainName string) string {
	if forkChainName == "" {
		return "cl-config.yaml"
	}
	return "cl-config." + forkChainName + ".yaml"
}

// WriteForkCLConfig emits a CL config for a fork chain: loads the
// parent's BeaconChainConfig from clparams, overrides ConfigName to
// the fork's name, marshals as YAML, writes to
// <datadir>/<ForkCLConfigFilename(forkChainName)>.
//
// Fork inherits every other consensus parameter from the parent —
// sufficient for a Flavour-1 fork whose Caplin runs against the
// parent's CL via checkpoint sync. A true shadow fork (distinct
// GENESIS_FORK_VERSION, GenesisValidatorsRoot, MinGenesisTime,
// post-cut fork versions) needs operator-supplied overrides + a
// fresh genesis.ssz; that's a later milestone.
//
// Returns the absolute path written on success. Logs at Info level
// with the same "cl-config.yaml written" phrasing both entry points
// used previously so log-grep operators aren't disrupted.
// WriteForkCLConfigAt emits the CL config for a fork that runs a consensus
// layer of its own: same file as WriteForkCLConfig, but with the fork schedule
// flattened to the cut. It must be used for any fork whose genesis comes from
// BuildForkGenesisSSZ, because Caplin loads the config and the genesis state
// together and cannot reconcile a disagreement between them.
func WriteForkCLConfigAt(datadir, parentChain, forkChainName string, cutBlockTime uint64, logger log.Logger) (string, error) {
	if datadir == "" {
		return "", fmt.Errorf("WriteForkCLConfigAt: empty datadir")
	}
	if forkChainName == "" {
		return "", fmt.Errorf("WriteForkCLConfigAt: empty forkChainName")
	}
	cfg, err := ForkConfigAtCut(parentChain, forkChainName, cutBlockTime)
	if err != nil {
		return "", err
	}
	return writeCLConfigYAML(datadir, forkChainName, &cfg, logger)
}

func WriteForkCLConfig(datadir, parentChain, forkChainName string, logger log.Logger) (string, error) {
	if datadir == "" {
		return "", fmt.Errorf("WriteForkCLConfig: empty datadir")
	}
	if parentChain == "" {
		return "", fmt.Errorf("WriteForkCLConfig: empty parentChain")
	}
	if forkChainName == "" {
		return "", fmt.Errorf("WriteForkCLConfig: empty forkChainName")
	}
	_, beaconCfg, _, err := clparams.GetConfigsByNetworkName(parentChain)
	if err != nil {
		return "", fmt.Errorf("get parent CL config: %w", err)
	}
	cfg := *beaconCfg // copy so we don't mutate the package-level default
	cfg.ConfigName = forkChainName
	return writeCLConfigYAML(datadir, forkChainName, &cfg, logger)
}

func writeCLConfigYAML(datadir, forkChainName string, cfg *clparams.BeaconChainConfig, logger log.Logger) (string, error) {
	// Drop ForkVersionSchedule: yaml.v3 doesn't sort map keys, so two
	// invocations serialize it in random order and break byte-equal
	// reproducibility. It is DERIVED from the per-fork ForkVersion/ForkEpoch
	// fields at load time via configForkSchedule, so dropping it is lossless.
	out := *cfg
	out.ForkVersionSchedule = nil
	body, err := yaml.Marshal(&out)
	if err != nil {
		return "", fmt.Errorf("marshal beacon config: %w", err)
	}
	path := filepath.Join(datadir, ForkCLConfigFilename(forkChainName))
	if err := os.WriteFile(path, body, 0o644); err != nil {
		return "", fmt.Errorf("write %s: %w", path, err)
	}
	if logger != nil {
		logger.Info("cl-config yaml written", "path", path, "fork_config", out.ConfigName)
	}
	return path, nil
}

// WriteForkGenesisSSZ emits <datadir>/genesis.ssz for a fork chain,
// sourced from the parent's genesis via initial_state.GetGenesisState.
// Companion to WriteForkCLConfig: Caplin's HaveInvalidDevnetParams
// gate requires both CustomConfigPath AND CustomGenesisStatePath to
// be non-empty once either is set, so emitting cl-config.yaml without
// genesis.ssz would leave Caplin refusing to start.
//
// A Flavour-1 shadow fork inherits the parent's CL genesis unchanged.
// Filename is the fixed "genesis.ssz" (not fork-scoped) because
// Caplin's auto-wire in cmd/utils/flags.go looks for exactly that name.
func WriteForkGenesisSSZ(datadir, parentChain, forkChainName string, logger log.Logger) (string, error) {
	if datadir == "" {
		return "", fmt.Errorf("WriteForkGenesisSSZ: empty datadir")
	}
	if parentChain == "" {
		return "", fmt.Errorf("WriteForkGenesisSSZ: empty parentChain")
	}
	if forkChainName == "" {
		return "", fmt.Errorf("WriteForkGenesisSSZ: empty forkChainName")
	}
	_, _, parentNetworkID, err := clparams.GetConfigsByNetworkName(parentChain)
	if err != nil {
		return "", fmt.Errorf("resolve parent network id: %w", err)
	}
	if !initial_state.IsGenesisStateSupported(parentNetworkID) {
		return "", fmt.Errorf("parent chain %q has no supported genesis-state source (network id %d)", parentChain, parentNetworkID)
	}
	genState, err := initial_state.GetGenesisState(context.Background(), parentNetworkID)
	if err != nil {
		return "", fmt.Errorf("fetch parent genesis state: %w", err)
	}
	if genState == nil {
		return "", fmt.Errorf("parent chain %q returned nil genesis state", parentChain)
	}
	encoded, err := genState.EncodeSSZ(nil)
	if err != nil {
		return "", fmt.Errorf("ssz-encode parent genesis: %w", err)
	}
	path := filepath.Join(datadir, ForkGenesisSSZFilename)
	if err := os.WriteFile(path, encoded, 0o644); err != nil {
		return "", fmt.Errorf("write %s: %w", path, err)
	}
	if logger != nil {
		logger.Info("genesis.ssz written",
			"path", path,
			"parent_chain", parentChain,
			"fork_chain", forkChainName,
			"bytes", len(encoded))
	}
	return path, nil
}
