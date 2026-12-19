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

package integrity_test

import (
	"encoding/binary"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/integrity"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/changeset"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/execution/commitment"
	v3 "github.com/erigontech/erigon/execution/commitment/v3"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// slotsUnderOneNibble returns two storage slots whose hashes share their first
// nibble and differ at the second - so the trie holds a branch record one
// nibble deep that the storage root claims - plus a third under a different
// nibble, which is what gives the root a second child.
func slotsUnderOneNibble(t *testing.T) (shared [2]common.Hash, elsewhere common.Hash) {
	t.Helper()
	seen := map[byte]common.Hash{}
	var found bool
	for i := range uint64(4096) {
		var slot common.Hash
		binary.BigEndian.PutUint64(slot[24:], i)
		hash := crypto.Keccak256(slot[:])
		nibble, second := hash[0]>>4, hash[0]&0x0f
		first, ok := seen[nibble]
		if !ok {
			seen[nibble] = slot
			continue
		}
		if found || crypto.Keccak256(first[:])[0]&0x0f == second {
			continue
		}
		shared, found = [2]common.Hash{first, slot}, true
	}
	require.True(t, found, "no two slots share a first nibble and differ at the second")
	sharedNibble := crypto.Keccak256(shared[0][:])[0] >> 4
	for nibble, slot := range seen {
		if nibble != sharedNibble {
			return shared, slot
		}
	}
	t.Fatal("every slot hashes under one nibble")
	return shared, elsewhere
}

func storageKey(addr common.Address, slot common.Hash) []byte {
	return append(append(make([]byte, 0, length.Addr+length.Hash), addr[:]...), slot[:]...)
}

func storageRecordKey(addr common.Address, slot common.Hash, depth int) []byte {
	path := commitment.KeyToHexNibbleHash(storageKey(addr, slot))[length.Hash*2:]
	return v3.StorageNodeKey(crypto.Keccak256Hash(addr[:]), path[:depth], nil)
}

// TestAnUnwindAcrossACollapsedBranchLeavesEveryClaimHonoured drives the shape
// the soak failed on: a storage branch one nibble deep holds two leaves, loses
// one so the branch collapses into its parent and its record is deleted, and
// the unwind puts the pair back. The parent's claim and the child's record have
// to return together - a parent restored over a child that stayed deleted is
// what execution refuses as "empty child record".
func TestAnUnwindAcrossACollapsedBranchLeavesEveryClaimHonoured(t *testing.T) {
	t.Parallel()
	const stepSize = 100
	ctx := t.Context()
	logger := log.New()
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()), temporaltest.WithStepSize(stepSize))

	rwTx, err := db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer rwTx.Rollback()
	domains, err := execctx.NewSharedDomains(ctx, rwTx, logger, execctx.WithParaTrieDB(db))
	require.NoError(t, err)
	defer domains.Close()
	domains.SetChangesetAccumulator(&changeset.StateChangeSet{})

	addr := common.HexToAddress("0x00000000000000000000000000000000000000a1")
	shared, elsewhere := slotsUnderOneNibble(t)
	value := uint256.NewInt(7).Bytes32()

	acc := accounts.Account{Nonce: 1, Balance: *uint256.NewInt(1), CodeHash: accounts.EmptyCodeHash}
	require.NoError(t, domains.DomainPut(kv.AccountsDomain, rwTx, addr[:], accounts.SerialiseV3(&acc), 1, nil))
	for _, slot := range []common.Hash{shared[0], shared[1], elsewhere} {
		require.NoError(t, domains.DomainPut(kv.StorageDomain, rwTx, storageKey(addr, slot), value[:], 1, nil))
	}
	_, err = domains.ComputeCommitment(ctx, rwTx, true, 1, 1, "", nil)
	require.NoError(t, err)

	branchKey := storageRecordKey(addr, shared[0], 1)
	branch, _, err := domains.GetLatest(kv.CommitmentDomain, rwTx, branchKey)
	require.NoError(t, err)
	require.NotEmpty(t, branch, "two leaves under one nibble need a record of their own")

	// Only the second block's changeset is handed to the unwind, the way a
	// stage unwinds the blocks above its target and no further.
	collapsing := &changeset.StateChangeSet{}
	domains.SetChangesetAccumulator(collapsing)
	require.NoError(t, domains.DomainDel(kv.StorageDomain, rwTx, storageKey(addr, shared[1]), 2, value[:]))
	_, err = domains.ComputeCommitment(ctx, rwTx, true, 2, 2, "", nil)
	require.NoError(t, err)

	collapsed, _, err := domains.GetLatest(kv.CommitmentDomain, rwTx, branchKey)
	require.NoError(t, err)
	require.Empty(t, collapsed, "one leaf is stored in its parent, so the branch record goes")

	require.NoError(t, domains.Flush(ctx, rwTx))
	var diffSet [kv.DomainLen][]kv.DomainEntryDiff
	for i, d := range collapsing.Diffs {
		diffSet[i] = d.GetDiffSet()
	}
	require.NoError(t, rwTx.Unwind(ctx, 2, &diffSet))
	require.NoError(t, rwTx.Commit())

	roTx, err := db.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer roTx.Rollback()
	restored, _, _, err := roTx.Debug().GetLatestFromDB(kv.CommitmentDomain, branchKey)
	require.NoError(t, err)
	require.Equal(t, branch, restored, "the unwind has to put the child's record back, not only the parent's claim")
	roTx.Rollback()

	require.NoError(t, integrity.CheckCommitmentClaims(ctx, db, true, logger))
}

// withDomains runs one block's worth of writes in its own transaction, the way
// execution does: a fresh SharedDomains over a fresh tx, flushed and committed.
func withDomains(t *testing.T, db kv.TemporalRwDB, blockNum, lastTxNum uint64, block func(rwTx kv.TemporalRwTx, domains *execctx.SharedDomains)) {
	t.Helper()
	rwTx, err := db.BeginTemporalRw(t.Context())
	require.NoError(t, err)
	defer rwTx.Rollback()
	require.NoError(t, rawdbv3.TxNums.Append(rwTx, blockNum, lastTxNum))
	domains, err := execctx.NewSharedDomains(t.Context(), rwTx, log.New(), execctx.WithParaTrieDB(db))
	require.NoError(t, err)
	defer domains.Close()
	block(rwTx, domains)
	require.NoError(t, domains.Flush(t.Context(), rwTx))
	require.NoError(t, rwTx.Commit())
}

// TestAnUnwindFromAStoredChangesetAcrossAStepBoundaryLeavesEveryClaimHonoured
// is the previous test with the two blocks committed separately and a step
// boundary between them, so the values table holds a row per step for the
// child, and the unwind reads the changeset back from the database rather than
// from a live accumulator. That is the geometry the soak failed on.
func TestAnUnwindFromAStoredChangesetAcrossAStepBoundaryLeavesEveryClaimHonoured(t *testing.T) {
	t.Parallel()
	const stepSize, collapseTxNum = 100, uint64(101)
	ctx := t.Context()
	logger := log.New()
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()), temporaltest.WithStepSize(stepSize))

	addr := common.HexToAddress("0x00000000000000000000000000000000000000a2")
	shared, elsewhere := slotsUnderOneNibble(t)
	value := uint256.NewInt(7).Bytes32()
	branchKey := storageRecordKey(addr, shared[0], 1)
	collapseHash := common.HexToHash("0x02")

	var branch []byte
	withDomains(t, db, 1, 1, func(rwTx kv.TemporalRwTx, domains *execctx.SharedDomains) {
		domains.SetChangesetAccumulator(&changeset.StateChangeSet{})
		acc := accounts.Account{Nonce: 1, Balance: *uint256.NewInt(1), CodeHash: accounts.EmptyCodeHash}
		require.NoError(t, domains.DomainPut(kv.AccountsDomain, rwTx, addr[:], accounts.SerialiseV3(&acc), 1, nil))
		for _, slot := range []common.Hash{shared[0], shared[1], elsewhere} {
			require.NoError(t, domains.DomainPut(kv.StorageDomain, rwTx, storageKey(addr, slot), value[:], 1, nil))
		}
		_, err := domains.ComputeCommitment(ctx, rwTx, true, 1, 1, "", nil)
		require.NoError(t, err)
		branch, _, err = domains.GetLatest(kv.CommitmentDomain, rwTx, branchKey)
		require.NoError(t, err)
		require.NotEmpty(t, branch, "two leaves under one nibble need a record of their own")
	})

	withDomains(t, db, 2, collapseTxNum, func(rwTx kv.TemporalRwTx, domains *execctx.SharedDomains) {
		collapsing := &changeset.StateChangeSet{}
		domains.SetChangesetAccumulator(collapsing)
		require.NoError(t, domains.DomainDel(kv.StorageDomain, rwTx, storageKey(addr, shared[1]), collapseTxNum, value[:]))
		_, err := domains.ComputeCommitment(ctx, rwTx, true, 2, collapseTxNum, "", nil)
		require.NoError(t, err)
		collapsed, _, err := domains.GetLatest(kv.CommitmentDomain, rwTx, branchKey)
		require.NoError(t, err)
		require.Empty(t, collapsed, "one leaf is stored in its parent, so the branch record goes")
		require.NoError(t, changeset.WriteDiffSet(rwTx, 2, collapseHash, collapsing))
	})

	rwTx, err := db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer rwTx.Rollback()
	rows, err := state.AggTx(rwTx).DebugDBRows(kv.CommitmentDomain, branchKey, rwTx)
	require.NoError(t, err)
	require.Len(t, rows, 2, "a row per step: the record in step 0, its delete in step 1")
	diffSet, found, err := changeset.ReadDiffSet(rwTx, 2, collapseHash)
	require.NoError(t, err)
	require.True(t, found)
	require.NoError(t, rwTx.Unwind(ctx, collapseTxNum, &diffSet))
	require.NoError(t, rwTx.Commit())

	roTx, err := db.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer roTx.Rollback()
	restored, _, _, err := roTx.Debug().GetLatestFromDB(kv.CommitmentDomain, branchKey)
	require.NoError(t, err)
	require.Equal(t, branch, restored, "the unwind has to put the child's record back, not only the parent's claim")
	roTx.Rollback()

	require.NoError(t, integrity.CheckCommitmentClaims(ctx, db, true, logger))
}
