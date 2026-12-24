package state

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// EIP-6780: a contract self-destructed in the CURRENT tx is alive until end-of-tx
// cleanup, so EXTCODEHASH within the same tx must return its real code hash. On the
// versioned path the self-destruct clears the CodeHashPath cell (for later-tx reads),
// but the code is still present — GetCodeHash must recompute the real hash, else the
// eip1052/eip6780 EXTCODEHASH-of-self-destructed-contract zkevm fixtures store the
// empty hash and diverge (wrong BAL / state root).
func TestEIP6780_Selfdestruct_CodeHashSameTx(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress(common.HexToAddress("0x82474"))
	vm := NewVersionMap(nil)
	ts := New(newAccountStateReader())
	ts.WithTxContext(0, 0)
	ts.SetVersion(0)
	ts.setVersionMap(vm)

	require.NoError(t, ts.CreateAccount(addr, true))
	require.NoError(t, ts.SetCode(addr, []byte("contract-runtime-code"), tracing.CodeChangeUnspecified))
	want, err := ts.GetCodeHash(addr)
	require.NoError(t, err)

	_, err = ts.Selfdestruct(addr, true /* preserveBalance */)
	require.NoError(t, err)

	got, err := ts.GetCodeHash(addr)
	require.NoError(t, err)
	require.Equal(t, want, got, "same-tx EXTCODEHASH of a self-destructed contract must return the real code hash (EIP-6780 alive), not the cleared empty")
}
