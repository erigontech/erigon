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
