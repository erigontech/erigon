package state

import (
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/execution/types/accounts"
)

// TestValidateRead_DroppedNonceCellStillValidatesViaRecord reproduces yperbasis's
// carrier-confusion bug (versionmap.go MVReadResultNone + recordOverride branch).
//
// Run 0 creates the account at tx 0: a ValuesPath record whose nonce field is 0,
// flushed Done, plus a dedicated NoncePath cell holding nonce 1 at incarnation 0,
// flushed Validated (pre-seal, so a reader resolves it at a concrete incarnation but
// the frontier may still hide it). A reader reads the nonce, is served 1 by the
// NoncePath cell, and records the read at that cell's version {TxIndex:0, Incarnation:0}.
//
// Run 1 keeps the SAME ValuesPath record (equal-value no-bump keeps it at {0,0}) but
// drops the nonce write. RaiseFrontier raises tx 0's high-water incarnation to 1, so
// the stale inc-0 nonce cell is hidden from the floor. A fresh ReadNonce now returns 0
// (reconstructed from the record), so the reader's recorded 1 is stale and
// ValidateReadSet must reject it.
//
// The bug: validation of the recorded nonce read re-reads the NoncePath floor, gets
// MVReadResultNone (cell hidden), and recurses to ValuesPath at the recorded version.
// The ValuesPath record is unchanged and still at {0,0}, so the recursion accepts —
// even though the read came from the now-dropped nonce cell, not the record.
func TestValidateRead_DroppedNonceCellStillValidatesViaRecord(t *testing.T) {
	t.Parallel()
	addr := getAddress(91)

	vm := NewVersionMap(nil)
	vm.InitStamps(3)

	// Account record carries nonce 0; the dedicated nonce cell carries nonce 1.
	record := &accounts.Account{Balance: *uint256.NewInt(10), CodeHash: accounts.EmptyCodeHash}

	// Record: Done at {0,0}.
	recordWS := &WriteSet{}
	recordWS.SetAccountValues(addr, &VersionedWrite[accountValues]{
		WriteHeader: WriteHeader{Address: addr, Path: ValuesPath, Version: Version{TxIndex: 0, Incarnation: 0}},
		Val:         avRecord(record, BalanceAbsolute),
	})
	vm.FlushWrites(recordWS, true)
	vm.MarkWritesComplete(recordWS)

	// Nonce cell: Validated at {0,0} (concrete incarnation, but frontier-hideable).
	nonceWS := &WriteSet{}
	nonceWS.SetNonce(addr, &VersionedWrite[uint64]{
		WriteHeader: WriteHeader{Address: addr, Path: NoncePath, Version: Version{TxIndex: 0, Incarnation: 0}, valStatus: ValueChanged},
		Val:         1,
	})
	vm.FlushWrites(nonceWS, false)
	vm.MarkWritesValidated(nonceWS, func(accounts.Address) bool { return false })

	// The reader observes nonce 1 served by the nonce cell at its concrete version {0,0}.
	nonce, rr, ok := vm.ReadNonce(addr, 1)
	require.True(t, ok)
	require.Equal(t, uint64(1), nonce, "reader must see 1 from the nonce cell")
	require.Equal(t, Version{TxIndex: 0, Incarnation: 0}, rr.Version(), "read recorded against the nonce cell")
	read := VersionedRead[uint64]{
		ReadHeader: ReadHeader{Source: MapRead, Version: rr.Version()},
		Val:        1,
	}

	// Run 1: keep the same record (equal value -> no-bump keeps {0,0}), drop the nonce
	// write, and bump the frontier to inc 1 so the Validated inc-0 nonce cell is hidden.
	vm.RaiseFrontier(Version{TxIndex: 0, Incarnation: 1})
	run1 := &WriteSet{}
	run1.SetAccountValues(addr, &VersionedWrite[accountValues]{
		WriteHeader: WriteHeader{Address: addr, Path: ValuesPath, Version: Version{TxIndex: 0, Incarnation: 1}},
		Val:         avRecord(record, BalanceAbsolute),
	})
	vm.FlushWrites(run1, true)
	vm.MarkWritesComplete(run1)
	vm.SealUpTo(0)

	// A fresh read now returns 0: the nonce cell is hidden by the frontier, so the nonce
	// resolves from the record (nonce 0). The reader's recorded 1 is therefore stale.
	freshNonce, freshRR, _ := vm.ReadNonce(addr, 1)
	require.Equal(t, uint64(0), freshNonce, "after the drop a fresh nonce read must be 0")
	require.Equal(t, MVReadResultNone, freshRR.Status(), "the nonce cell must be gone from the floor")

	rs := ReadSet{}
	rs.SetNonce(addr, read)
	require.Equal(t, VersionInvalid, vm.ValidateReadSet(1, rs, validateEqualVersion, true, ""),
		"a nonce read served by a since-dropped nonce cell must not validate against the unchanged record")
}
