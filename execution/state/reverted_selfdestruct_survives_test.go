package state

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// A burning SELFDESTRUCT (preserveBalance=false) rolled back by the transaction's revert
// must leave the account existing and unchanged: the finalized write-set must carry no
// removal for it, and a later transaction must read it as present. The EIP-8246 preserve
// path is covered by TestEIP8246PreserveSelfDestructRevert; this is the pre-Amsterdam burn
// path, where the finalize empty-removal encoder, not just the journal, has to agree.
func TestBurnSelfDestructRevert_AccountSurvives(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress(common.HexToAddress("0xb0120de"))
	codeHash := accounts.NewCode([]byte{0x60, 0x00, 0xff}).Hash
	base := accounts.NewAccount()
	base.Nonce = 5
	base.CodeHash = codeHash
	reader := &accountStateReader{accounts: map[accounts.Address]*accounts.Account{addr: &base}}
	rules := &chain.Rules{IsSpuriousDragon: true}

	vm := NewVersionMap(nil)
	ts := NewWithVersionMap(reader, vm)
	t.Cleanup(ts.Close)
	ts.WithTxContext(1, 0)
	ts.SetVersion(0)

	snap := ts.PushSnapshot()
	destroyed, err := ts.Selfdestruct(addr, false) // burn
	require.NoError(t, err)
	require.True(t, destroyed)
	ts.RevertToSnapshot(snap, nil)

	ts.EndTransaction()
	writes := finalizedWrites(t, ts, rules)
	if sd, ok := writes.GetSelfDestruct(addr); ok {
		require.False(t, sd.Val, "reverted burn must not finalize a self-destruct write")
	}
	if bal, ok := writes.GetBalance(addr); ok {
		require.False(t, bal.Deletes(), "reverted burn must not finalize a balance-deletion removal")
	}
	vm.FlushWrites(writes, true)

	next := NewWithVersionMap(reader, vm)
	t.Cleanup(next.Close)
	next.WithTxContext(1, 1)
	exists, err := next.Exist(addr)
	require.NoError(t, err)
	require.True(t, exists, "a reverted burning SELFDESTRUCT leaves the account existing")

	nonce, err := next.GetNonce(addr)
	require.NoError(t, err)
	require.Equal(t, uint64(5), nonce, "revert leaves the original nonce")
}

// restoreSelfDestruct is the single revert cleanup for a self-destruct marker: it sets the marker
// back to prev and drops the ValuesPath cell when that leaves it contentless. The drop must not
// depend on how the revert routed here (the old DelSelfDestruct dropped, updateSelfDestruct did
// not); this pins the unified contract directly.
func TestRestoreSelfDestruct_DropsIffContentless(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress(common.HexToAddress("0x5de570"))
	ver := Version{TxIndex: 1, Incarnation: 0}

	// prev=false over a bare marker (no record, no create): clearing it leaves the cell
	// contentless, so it is dropped and the account reads its base again.
	bare := &WriteSet{}
	bare.accountValuesVW(addr, ver).Val.selfDestruct = true
	bare.restoreSelfDestruct(addr, false)
	_, ok := bare.GetAccountValues(addr)
	require.False(t, ok, "a now-contentless marker must be dropped on revert")

	// prev=false over a cell that also creates the account: the marker clears but the cell
	// stays, because createContract keeps it non-contentless.
	created := &WriteSet{}
	cvw := created.accountValuesVW(addr, ver)
	cvw.Val.selfDestruct = true
	cvw.Val.createContract = true
	created.restoreSelfDestruct(addr, false)
	got, ok := created.GetAccountValues(addr)
	require.True(t, ok, "a cell with other content must be kept")
	require.False(t, got.Val.selfDestruct, "the marker must be cleared")

	// prev=true (repeat destruct over an already-destructed account): the marker is restored,
	// so the cell is never contentless and is kept.
	repeat := &WriteSet{}
	repeat.accountValuesVW(addr, ver).Val.selfDestruct = true
	repeat.restoreSelfDestruct(addr, true)
	got, ok = repeat.GetAccountValues(addr)
	require.True(t, ok, "a restored marker keeps the cell")
	require.True(t, got.Val.selfDestruct, "prev=true restores the marker")
}
