package state

import (
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func TestHasNoCellsBelowIgnoresCellsOfHigherTxs(t *testing.T) {
	addr := accounts.InternAddress(common.HexToAddress("0x01"))
	vm := NewVersionMap(nil)
	fresh := accounts.NewAccount()
	vm.WriteAddress(addr, Version{TxIndex: 3}, &fresh, true)
	vm.WriteBalance(addr, Version{TxIndex: 3}, uint256.Int{}, true)

	require.True(t, vm.hasNoCellsBelow(addr, BalancePath, 3))
	require.False(t, vm.hasNoCellsBelow(addr, BalancePath, 4))

	vm.WriteSelfDestruct(addr, Version{TxIndex: 1}, true, true)
	require.False(t, vm.hasNoCellsBelow(addr, NoncePath, 3))
	require.True(t, vm.hasNoCellsBelow(addr, NoncePath, 1))
}
