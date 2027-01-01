// Copyright 2024 The Erigon Authors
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

package integrity

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/erigontech/erigon/common/log/v3"
)

type Check string

const (
	// Blocks spot-checks that block snapshots are readable. Samples blocks at intervals
	// to verify block data can be loaded correctly from snapshots. This is a basic read test
	// that doesn't validate block content, just that snapshots aren't corrupted.
	Blocks Check = "Blocks"

	// HeaderNoGaps checks the header numbers the block reader returns for the first and last block of
	// each visible frozen header segment, then verifies the canonical chain in the database, from the
	// first block above the frozen files to the block below the Headers stage progress: each block
	// has a header and a body whose txns are stored under consecutive ids and match the header's
	// TxHash. A sender row may be absent or empty; otherwise it holds one sender per txn.
	HeaderNoGaps Check = "HeaderNoGaps"

	// BlocksTxnID verifies transaction ID consistency in block snapshots. Checks that
	// transaction numbering is sequential and consistent across the frozen block files.
	// Different from ReceiptsNoDups in that it validates the block snapshot layer itself.
	BlocksTxnID Check = "BlocksTxnID"

	// BlockEntryCounts compares each block snapshot against the range its filename promises -
	// header and body files hold one entry per block, a transactions file two system txns per
	// block - and each accessor against the primary it indexes, by key count and base. Reads
	// only file and index headers, so it covers a whole datadir cheaply. Catches a short or
	// over-long file under a full-range name, and an accessor left beside a primary it does
	// not belong to. It cannot see wrong content behind right counts, which is what the
	// content root is for.
	BlockEntryCounts Check = "BlockEntryCounts"

	// InvertedIndex validates inverted index files for the history domain (E3 format).
	// Checks that history inverted indexes can be read and correctly reference their
	// corresponding key-value data.
	InvertedIndex Check = "InvertedIndex"

	// HistoryNoSystemTxs verifies system transactions don't appear at block start.
	// Samples history data to ensure the first transaction in each block's history
	// is not a system transaction (except genesis).
	HistoryNoSystemTxs Check = "HistoryNoSystemTxs"

	// ReceiptsNoDups validates receipt data monotonicity. Checks that cumulative gas used
	// and log indexes are strictly increasing within each block. Detects duplicate or
	// out-of-order receipt data. Specifically validates LogIndexAfterTx and CumulativeGasUsed.
	ReceiptsNoDups Check = "ReceiptsNoDups"

	// RCacheNoDups validates receipt cache (in-memory cache layer) monotonicity.
	// Similar to ReceiptsNoDups but for the cached receipt data: verifies FirstLogIndexWithinBlock
	// and CumulativeGasUsed are monotonically increasing. Differs from ReceiptsNoDups in that
	// it works on the cached representation rather than the raw receipt domain.
	RCacheNoDups Check = "RCacheNoDups"

	// CommitmentRoot verifies commitment state roots are present and correct. Checks that
	// each commitment snapshot file contains the state root key, and optionally recomputes
	// the root to verify it matches stored values. Ensures commitment snapshots have valid roots.
	CommitmentRoot Check = "CommitmentRoot"

	// CommitmentKvi validates KVI index files for commitment domain. Checks that the KVI
	// index files (.kvi) match their corresponding KV files (.kv): same key count and
	// correct offset mappings. Different from CommitmentKvDeref in that it only validates
	// the index structure itself.
	CommitmentKvi Check = "CommitmentKvi"

	// CommitmentKvDeref validates commitment branch key references. Checks that every
	// reference from commitment branch keys (in commitment domain) to account/storage domain
	// keys can be dereferenced correctly. Detects missing accounts or storage entries that
	// are referenced by commitment branches. Different from CommitmentKvi in that it validates
	// the actual data references between domains.
	CommitmentKvDeref Check = "CommitmentKvDeref"

	// CommitmentHistVal samples and validates commitment history values. Randomly samples
	// 5% of commitment history data to verify that historical values are readable and
	// consistent. This is a statistical check used to catch corruption without checking every value.
	CommitmentHistVal Check = "CommitmentHistVal"

	// StateRootVerifyByHistory verifies block state roots against commitment history over a
	// specific block range. For each sampled block, it reads the commitment trie state from
	// history snapshots and checks that the re-derived root matches the header's stored state
	// root. Does NOT re-execute transactions — relies solely on history domain reads.
	// More targeted than CommitmentHistVal when a particular block range is suspect.
	StateRootVerifyByHistory Check = "StateRootVerifyByHistory"

	// StateVerify verifies state correspondence between commitment and domains. Checks that
	// every key in account/storage domains is properly referenced by commitment branches,
	// and vice versa. Catches missing or extra keys. Uses forward check for base files
	// (commitment refs <= domain keys) and reverse check for incremental files (all domain keys
	// have commitment refs). Different from CommitmentKvDeref in that it checks complete
	// bidirectional correspondence rather than just reference validity.
	StateVerify Check = "StateVerify"

	// StateProgress verifies state files aren't ahead of block files. Checks that the
	// commitment domain progress doesn't exceed the frozen block files progress.
	// Prevents inconsistent states where state snapshots are more recent than block snapshots.
	StateProgress Check = "StateProgress"

	// Publishable validates snapshot publication readiness. Checks that all required snapshot
	// files exist and are properly structured: block snapshots, state snapshots, beacon/caplin
	// snapshots, and required metadata files (salt files). This is the final check before
	// publishing snapshots for external distribution.
	Publishable Check = "Publishable"

	AccessorSalt Check = "AccessorSalt"

	// ReceiptRootIntegrity verifies that receipts from RCache domain produce receipt roots
	// matching block headers. Reads receipts from RCache, computes the receipt root via
	// DeriveSha, and compares it with block.header.ReceiptHash. Similar to StateRootVerifyByHistory
	// but for receipt roots instead of state roots.
	ReceiptRootIntegrity Check = "ReceiptRootIntegrity"

	// CaplinStateRoots verifies frozen caplin block_roots/state_roots snapshots hold a
	// 32-byte root for every slot. process_slot writes these every slot, so an empty word is
	// a range frozen before it was reconstructed; such a blank segment shadows the DB and
	// breaks historical-state reads. Cheap: iterates the .seg words, no DB or re-derivation.
	CaplinStateRoots Check = "CaplinStateRoots"

	// HistoryVi validates history value accessor files (.vi). Re-derives every value's
	// offset in the .v file by walking the paired .ef and .v the way the index was
	// built, and compares it with what the .vi answers. Catches an .vi that does not
	// belong to its .v as well as a corrupt one.
	HistoryVi Check = "HistoryVi"

	// CaplinBlobSidecars validates frozen blob sidecars against canonical beacon blocks and their cryptographic proofs.
	CaplinBlobSidecars Check = "CaplinBlobSidecars"

	CaplinBlocks Check = "CaplinBlocks"

	CaplinState Check = "CaplinState"

	CaplinStateReplay Check = "CaplinStateReplay"

	// TorrentPieces re-hashes data files against their .torrent piece hashes. With
	// --file-integrity-cache it runs as a pre-pass, otherwise from the check loop when
	// --check names it. --skip-check turns it off like any other check.
	TorrentPieces Check = "TorrentPieces"

	// CodeHash verifies that the code domain holds the code of each account's code hash: in the
	// latest state, and after every code hash change in the accounts history files. Catches
	// a code write or delete dropped while the account's code hash changed.
	CodeHash Check = "CodeHash"

	// CommitmentClaims asks the store for every child record a commitment record names.
	// A non-leaf child nibble carries a hash, and that hash asserts a record at the child's
	// path, so a delete marker there, or nothing at all, is a disagreement the trie cannot
	// be folded over. Reads records as the store resolves them, newest layer first, so a
	// parent a newer file or an unwind replaced makes no claim.
	CommitmentClaims Check = "CommitmentClaims"
	CodeHashLatest   Check = "CodeHashLatest"

	// StorageOfAbsentAccount verifies that an account absent before a txNum of the accounts
	// history files has no storage as of that txNum. Catches a destroyed account whose storage
	// history misses the wipe in the destroying tx.
	StorageOfAbsentAccount Check = "StorageOfAbsentAccount"
)

// FastChecks is ordered cheapest → heaviest so time-budgeted runs give unused
// budget to the heavier checks at the tail.
var FastChecks = []Check{
	Publishable, BlockEntryCounts, AccessorSalt, HeaderNoGaps, BlocksTxnID, Blocks, CaplinStateRoots,
	ReceiptsNoDups, RCacheNoDups, ReceiptRootIntegrity, InvertedIndex, CommitmentRoot, CommitmentKvi,
	HistoryNoSystemTxs, CommitmentHistVal, StateRootVerifyByHistory,
}

var (
	SlowChecks       = []Check{CaplinBlocks, CaplinState, CaplinStateReplay, CaplinBlobSidecars, StateVerify, HistoryVi, CodeHash, CodeHashLatest, StorageOfAbsentAccount, CommitmentClaims}
	DeprecatedChecks = []Check{
		CommitmentKvDeref, // StateVerify - will overcome
		StateProgress,
	}
)
var AllChecks = append(append(append([]Check{TorrentPieces}, FastChecks...), SlowChecks...), DeprecatedChecks...)

// SortChecksByCost returns a copy of checks ordered by their position in FastChecks
// (cheapest → heaviest). Checks not in FastChecks keep their original relative order at the end.
func SortChecksByCost(checks []Check) []Check {
	rank := make(map[Check]int, len(FastChecks))
	for i, c := range FastChecks {
		rank[c] = i
	}
	out := append([]Check{}, checks...)
	slices.SortStableFunc(out, func(a, b Check) int {
		ri, oki := rank[a]
		rj, okj := rank[b]
		switch {
		case oki && okj:
			return cmp.Compare(ri, rj)
		case oki:
			return -1
		case okj:
			return 1
		default:
			return 0
		}
	})
	return out
}

func RunChecks(ctx context.Context, checks []Check, budget time.Duration, run func(context.Context, Check) error, logger log.Logger) error {
	runCtx := ctx
	if budget > 0 {
		checks = SortChecksByCost(checks)
		var cancel context.CancelFunc
		runCtx, cancel = context.WithTimeout(ctx, budget)
		defer cancel()
		logger.Info("[integrity] budget", "total", budget)
	}

	for i, chk := range checks {
		if err := ctx.Err(); err != nil {
			return err
		}
		if runCtx.Err() != nil {
			return fmt.Errorf("integrity budget %s exhausted, not run: %v", budget, checks[i:])
		}

		logger.Info("[integrity] starting", "check", chk)
		start := time.Now()
		err := run(runCtx, chk)
		elapsed := time.Since(start)

		if parentErr := ctx.Err(); parentErr != nil {
			return parentErr
		}
		if runCtx.Err() != nil {
			return errors.Join(err, fmt.Errorf("integrity budget %s exhausted: %s cut after %s, not run: %v", budget, chk, elapsed.Round(time.Millisecond), checks[i+1:]))
		}
		if errors.Is(err, ErrSkipped) {
			logger.Warn("[integrity] skipped", "check", chk, "reason", err)
			continue
		}
		if err != nil {
			return fmt.Errorf("%s: %w", chk, err)
		}
		logger.Info("[integrity] done", "check", chk, "elapsed", elapsed)
	}

	return nil
}
