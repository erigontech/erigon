package vm

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// The interpreter wraps a dynamic-gas error that is not ErrOutOfGas as
// fmt.Errorf("%w: %w", ErrOutOfGas, err). For static-context CREATE / CREATE2 /
// SSTORE the underlying error is ErrWriteProtection, so the classification must
// report write protection rather than the out-of-gas wrapper.
func TestVMErrorCodeWriteProtectionWrappedAsOutOfGas(t *testing.T) {
	t.Parallel()
	wrapped := fmt.Errorf("%w: %w", ErrOutOfGas, ErrWriteProtection)
	if got := vmErrorCodeFromErr(wrapped); got != VMErrorCodeWriteProtection {
		t.Fatalf("vmErrorCodeFromErr(write protection wrapped as out-of-gas) = %d, want VMErrorCodeWriteProtection (%d)", got, VMErrorCodeWriteProtection)
	}
}

// SETCODEFROM halts from its dynamic gas function, so the interpreter wraps its own-code halt in
// ErrOutOfGas. The classification must report the own-code halt (EIP-8298).
func TestVMErrorCodeCodeChangeInDelegatedContext(t *testing.T) {
	evm, ibs, source, _ := setCodeFromEVM(t)
	contract := accounts.InternAddress(common.Address{19: 0x30})
	require.NoError(t, ibs.SetCode(contract, []byte{byte(STOP)}, tracing.CodeChangeUnspecified))
	// The frame of contract runs code that contract does not hold.
	other := append(adopt(source.Value()[19]), byte(STOP))
	_, _, _, err := evm.Run(Contract{addr: contract, Code: other, CodeHash: accounts.NewCode(other).Hash}, mdgas.MdGas{Execution: 1_000_000}, nil, false)
	require.ErrorIs(t, err, ErrOutOfGas)
	require.ErrorIs(t, err, ErrCodeChangeInDelegatedContext)
	require.Equal(t, VMErrorCodeCodeChangeInDelegatedContext, vmErrorCodeFromErr(err))
}
