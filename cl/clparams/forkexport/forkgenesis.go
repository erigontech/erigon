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

package forkexport

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/erigontech/erigon/cl/clparams/devgenesis"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/chain"
)

// ForkGenesisParams is the fork's own anchor and validator set.
type ForkGenesisParams struct {
	// Seed derives the fork's genesis validator keys. It is what makes one
	// fork of a parent a different beacon network from another.
	Seed           string
	ValidatorCount int
	// CutBlockHash and CutBlockTime anchor the fork's beacon genesis to the
	// execution block it continues from, so the two clocks agree.
	CutBlockHash common.Hash
	CutBlockTime uint64
}

// BuildForkGenesisSSZ emits <datadir>/genesis.ssz for a fork chain, built with
// the fork's own validators and anchored at its cut block.
//
// A beacon network is identified by its fork digest, which derives from the
// current fork version and the genesis validators root. Inheriting the
// parent's genesis state inherits that root, which puts the fork on the
// parent's gossip topics and leaves it with no validators of its own. Deriving
// a fresh validator set is therefore what separates the chains; the fork
// versions can stay the parent's.
//
// Consensus parameters other than the validator set are inherited from the
// parent. Returns the path written.
func BuildForkGenesisSSZ(datadir, parentChain, forkChainName string, p ForkGenesisParams, logger log.Logger) (string, error) {
	if datadir == "" {
		return "", fmt.Errorf("BuildForkGenesisSSZ: empty datadir")
	}
	if parentChain == "" {
		return "", fmt.Errorf("BuildForkGenesisSSZ: empty parentChain")
	}
	if forkChainName == "" {
		return "", fmt.Errorf("BuildForkGenesisSSZ: empty forkChainName")
	}
	if p.ValidatorCount == 0 {
		return "", fmt.Errorf("BuildForkGenesisSSZ: %s needs at least one genesis validator", forkChainName)
	}
	cfg, err := ForkConfigAtCut(parentChain, forkChainName, p.CutBlockTime)
	if err != nil {
		return "", err
	}

	st, _, err := devgenesis.BuildGenesisState(p.Seed, p.ValidatorCount, &cfg, p.CutBlockTime, p.CutBlockHash)
	if err != nil {
		return "", fmt.Errorf("build fork beacon genesis: %w", err)
	}
	encoded, err := st.EncodeSSZ(nil)
	if err != nil {
		return "", fmt.Errorf("ssz-encode fork genesis: %w", err)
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
			"validators", p.ValidatorCount,
			"anchored_at", p.CutBlockHash,
			"bytes", len(encoded))
	}
	return path, nil
}

// ForkCutAnchor is the execution block the fork continues from.
type ForkCutAnchor struct {
	Hash common.Hash
	Time uint64
}

// WriteForkCLArtefacts writes the config/genesis pair a fork datadir needs.
// Caplin loads the two together and cannot reconcile a disagreement, so one
// function chooses both: a consensus layer of the fork's own when its spec
// names validators, and the parent's inherited genesis when it does not.
//
// The anchor is only read in the first case.
func WriteForkCLArtefacts(datadir string, cfg *chain.Config, anchor ForkCutAnchor, logger log.Logger) (configPath, genesisPath string, err error) {
	if cfg == nil || cfg.Parent == "" {
		return "", "", fmt.Errorf("WriteForkCLArtefacts: not a fork config")
	}
	if cfg.CLValidatorCount == 0 {
		if configPath, err = WriteForkCLConfig(datadir, cfg.Parent, cfg.ChainName, logger); err != nil {
			return "", "", err
		}
		if genesisPath, err = WriteForkGenesisSSZ(datadir, cfg.Parent, cfg.ChainName, logger); err != nil {
			return "", "", err
		}
		return configPath, genesisPath, nil
	}
	if configPath, err = WriteForkCLConfigAt(datadir, cfg.Parent, cfg.ChainName, anchor.Time, logger); err != nil {
		return "", "", err
	}
	genesisPath, err = BuildForkGenesisSSZ(datadir, cfg.Parent, cfg.ChainName, ForkGenesisParams{
		Seed:           cfg.ForkValidatorSeed(),
		ValidatorCount: cfg.CLValidatorCount,
		CutBlockHash:   anchor.Hash,
		CutBlockTime:   anchor.Time,
	}, logger)
	if err != nil {
		return "", "", err
	}
	return configPath, genesisPath, nil
}
