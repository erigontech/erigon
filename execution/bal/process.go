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

package bal

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
)

// Create finishes b, which may hold a prefix of the block's txs or be nil, with the rest of txIO.
func Create(blockNum uint64, b *state.BlockAccessListBuilder, txIO state.TxIO, dataDir string, logger log.Logger) types.BlockAccessList {
	if b == nil {
		b = state.NewBlockAccessListBuilder()
	}
	b.AddRemaining(txIO)
	bal := b.Build()
	if dbg.TraceBlockAccessLists {
		writeBALToFile(bal, dataDir, fmt.Sprintf("computed_bal_%d.txt", blockNum), logger)
	}
	return bal
}

// writeBALToFile dumps the Block Access List to <dataDir>/bal/<name> for debugging/analysis.
func writeBALToFile(bal types.BlockAccessList, dataDir string, name string, logger log.Logger) {
	if dataDir == "" {
		return
	}
	balDir := filepath.Join(dataDir, "bal")
	if err := os.MkdirAll(balDir, 0o755); err != nil {
		logger.Warn("failed to create BAL debug directory", "dir", balDir, "err", err)
		return
	}
	path := filepath.Join(balDir, name)
	if err := os.WriteFile(path, []byte(bal.DebugString()), 0o644); err != nil {
		logger.Warn("failed to write BAL debug file", "path", path, "err", err)
	}
}

// Process derives the block's access list from the executed TxIO and,
// once Amsterdam is active, cross-checks it against the header commitment. It
// returns the computed BAL so callers can capture it. blockBal is the block's
// BAL sidecar, nil when absent. Building a BAL independently of this consensus
// path (e.g. for a pre-Amsterdam block) is done through Create via a BalTracer.
func Process(blockBal *types.BlockAccessListSidecar, h *types.Header, built *state.BlockAccessListBuilder, vio state.TxIO, isEIP7928, isBogota bool, dataDir string, logger log.Logger) (types.BlockAccessList, error) {
	if !isEIP7928 {
		return nil, nil
	}
	if h == nil {
		return nil, nil
	}
	if built == nil {
		built = state.NewBlockAccessListBuilder()
	}
	if matchesSidecar(blockBal, h, built, vio, isBogota) {
		return blockBal.BlockAccessList(), nil
	}
	blockNum := h.Number.Uint64()
	blockHash := h.Hash()
	computedBlockBal := Create(blockNum, built, vio, dataDir, logger)
	err := computedBlockBal.Validate()
	if err != nil {
		return nil, fmt.Errorf("block %d: invalid computed block access list: %w", blockNum, err)
	}
	if err := computedBlockBal.ValidateMaxItems(h.GasLimit, isBogota); err != nil {
		return nil, fmt.Errorf("%w, block %d: %w", rules.ErrInvalidBlock, blockNum, err)
	}
	// A value the access list lists (a seed) that execution did not reproduce is a BAL divergence.
	// For code (and other paths whose computed BAL resolves from the immutable seed cell) the hash
	// check below cannot see it, so the version map notices it at flush and surfaces it here.
	if err := SeedViolationError(vio, blockNum, blockHash, logger); err != nil {
		return nil, err
	}
	if h.BlockAccessListHash == nil {
		return nil, fmt.Errorf("block %d: EIP-7928 active but BlockAccessListHash is nil in header", blockNum)
	}
	blockBalHash := *h.BlockAccessListHash
	// A stored BAL sidecar may be absent, so cross-check it only when present.
	if blockBal != nil {
		storedHash, err := blockBal.Hash()
		if err != nil {
			return nil, fmt.Errorf("block %d: hash block access list sidecar: %w", blockNum, err)
		}
		if storedHash != blockBalHash {
			reportBALMismatch(blockNum, blockHash, blockBal.BlockAccessList(), blockBalHash, computedBlockBal, dataDir, logger)
			return nil, fmt.Errorf("block %d: invalid block access list, hash mismatch: got %s expected %s", blockNum, storedHash, blockBalHash)
		}
	}
	// Always validate computed BAL against header. The BalancePath cross-check
	// in VersionMap.validateRead ensures deterministic parallel execution even
	// without a stored BAL body, so the computed BAL is accurate.
	computedBlockBalHash := computedBlockBal.Hash()
	if blockBalHash != computedBlockBalHash {
		reportBALMismatch(blockNum, blockHash, blockBal.BlockAccessList(), blockBalHash, computedBlockBal, dataDir, logger)
		return nil, fmt.Errorf("%w, block=%d (hash=%s): block access list mismatch: got %s expected %s",
			rules.ErrInvalidBlock, blockNum, blockHash, computedBlockBalHash, blockBalHash)
	}
	return computedBlockBal, nil
}

// SeedViolationError reports a block access list mismatch when execution diverged from a value the
// access list lists (a seed). The computed-BAL hash cannot see divergences on paths that resolve
// from the immutable seed cell (code/codeHash/selfDestruct), so the version map notices them at
// flush; this surfaces that notice. Returns nil when there is no violation. Callable independently
// of the hash cross-check so the apply loop can surface it even when a concurrent commit wrong-root
// finalized the block first.
func SeedViolationError(vio state.TxIO, blockNum uint64, blockHash common.Hash, logger log.Logger) error {
	if vio == nil {
		return nil
	}
	vm := vio.VersionMap()
	if vm == nil {
		return nil
	}
	addr, path, txIdx, violated := vm.SeedViolation()
	if !violated {
		return nil
	}
	logger.Error("BAL seed violation", "block", blockNum, "addr", fmt.Sprintf("%x", addr.Value()), "path", path, "tx", txIdx)
	return fmt.Errorf("%w, block=%d (hash=%s): block access list mismatch: account %x %v at tx %d not reproduced by execution",
		rules.ErrInvalidBlock, blockNum, blockHash, addr.Value(), path, txIdx)
}

func matchesSidecar(blockBal *types.BlockAccessListSidecar, h *types.Header, built *state.BlockAccessListBuilder, vio state.TxIO, isBogota bool) bool {
	if blockBal == nil || h.BlockAccessListHash == nil || dbg.TraceBlockAccessLists {
		return false
	}
	if hash, err := blockBal.Hash(); err != nil || hash != *h.BlockAccessListHash {
		return false
	}
	if blockBal.ValidateForHeader(h.GasLimit, isBogota) != nil {
		return false
	}
	built.AddRemaining(vio)
	return built.Matches(blockBal.BlockAccessList())
}

// reportBALMismatch logs a BAL hash mismatch and dumps the block's BAL and the
// computed one under <dataDir>/bal for offline diffing.
func reportBALMismatch(blockNum uint64, blockHash common.Hash, blockBal types.BlockAccessList, blockBalHash common.Hash, computedBlockBal types.BlockAccessList, dataDir string, logger log.Logger) {
	logger.Error("BAL mismatch", "blockNum", blockNum, "blockHash", blockHash, "blockBalHash", blockBalHash, "computedBlockBalHash", computedBlockBal.Hash())
	if dbg.Trace {
		fmt.Printf("[BALTRACE] computed BAL block %d:\n%s\n", blockNum, computedBlockBal.DebugString())
		if blockBal != nil {
			fmt.Printf("[BALTRACE] stored/expected BAL block %d:\n%s\n", blockNum, blockBal.DebugString())
		}
	}
	writeBALToFile(computedBlockBal, dataDir, fmt.Sprintf("computed_bal_%d.txt", blockNum), logger)
	if blockBal != nil {
		writeBALToFile(blockBal, dataDir, fmt.Sprintf("block_bal_%d.txt", blockNum), logger)
	}
}
