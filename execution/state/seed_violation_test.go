package state

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// A tx that creates a contract and deploys code R over an access list that lists a DIFFERENT code Y
// (a corrupted BAL) honors the listed value (R16: the seed is immutable and stays the Code floor),
// but the divergence must be NOTICED: an authoritative flush records a seed violation so block
// validation rejects the block. The computed BAL resolves code from the floor (= the kept seed), so
// its hash still matches the listed value — only the notice can reject this block. An intermediate
// estimate may carry a not-yet-final value, so only the complete flush marks a violation.
func TestAuthoritativeCodeDivergenceFromSeedIsNoticed(t *testing.T) {
	x := accounts.InternAddress(common.HexToAddress("0x00000000000000000000000000000000000000cd"))
	wrong := accounts.NewCode([]byte{0x60, 0x00})
	real := accounts.NewCode([]byte{0x60, 0x01})
	base := &accountStateReader{accounts: map[accounts.Address]*accounts.Account{}}
	vm := NewVersionMap(types.BlockAccessList{{Address: x.Value(), CodeChanges: []*types.CodeChange{{Index: 1, Bytecode: wrong.Bytes}}}})
	vm.InitStamps(2)
	vm.SeedAddresses()
	require.NoError(t, vm.SeedEmptyRemovals(true, false, base))

	creator := NewWithVersionMap(base, vm)
	defer creator.Close()
	creator.WithTxContext(0, 0)
	creator.SetVersion(0)
	require.NoError(t, creator.CreateAccount(x, true))
	require.NoError(t, creator.SetCode(x, real.Bytes, tracing.CodeChangeUnspecified))
	create, err := creator.FinalizedWrites(&chain.Rules{IsAmsterdam: true})
	require.NoError(t, err)

	vm.FlushWrites(create, false)
	_, _, _, violated := vm.SeedViolation()
	require.False(t, violated, "an intermediate estimate divergence is not an authoritative violation")

	got, _, _ := vm.ReadCode(x, 1)
	require.Equal(t, wrong.Bytes, got.Bytes, "R16: the listed seed is immutable and resolves")

	vm.FlushWrites(create, true)
	addr, path, txIdx, violated := vm.SeedViolation()
	require.True(t, violated, "an authoritative code divergence from the seed must be noticed")
	require.Equal(t, x, addr)
	require.Equal(t, CodePath, path)
	require.Equal(t, 0, txIdx)
}
