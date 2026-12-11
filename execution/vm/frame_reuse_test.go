package vm

import (
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func TestSpareFrameReusesAnalysisOnlyForSameCodeHash(t *testing.T) {
	codeA := []byte{byte(PUSH1), byte(JUMPDEST), byte(JUMPDEST), 0xfe}
	codeB := []byte{byte(JUMPDEST), byte(PUSH1), byte(JUMPDEST), 0xfd}
	hashA := accounts.InternCodeHash(crypto.Keccak256Hash(codeA))
	hashB := accounts.InternCodeHash(crypto.Keccak256Hash(codeB))
	evm := &EVM{depth: 2}

	ctx := evm.getCallContext(&Contract{Code: codeA, CodeHash: hashA}, nil, mdgas.MdGas{})
	require.True(t, ctx.Contract.validJumpdest(uint256.NewInt(2)))
	evm.putCallContext(ctx)
	require.Nil(t, ctx.Contract.Code, "a spare frame keeps no code")

	ctx = evm.getCallContext(&Contract{Code: codeB, CodeHash: hashB}, nil, mdgas.MdGas{})
	require.Nil(t, ctx.Contract.analysis, "another code hash reused the analysis")
	require.True(t, ctx.Contract.validJumpdest(uint256.NewInt(0)))
	require.False(t, ctx.Contract.validJumpdest(uint256.NewInt(1)))
	analysisB := ctx.Contract.analysis
	evm.putCallContext(ctx)

	ctx = evm.getCallContext(&Contract{Code: codeB, CodeHash: hashB}, nil, mdgas.MdGas{})
	require.Equal(t, analysisB, ctx.Contract.analysis, "the same code hash did not reuse the analysis")
}

func TestSpareFrameDoesNotReuseAnalysisForZeroCodeHash(t *testing.T) {
	evm := &EVM{depth: 2}
	ctx := evm.getCallContext(&Contract{Code: []byte{byte(PUSH1), byte(JUMPDEST), byte(JUMPDEST)}}, nil, mdgas.MdGas{})
	require.True(t, ctx.Contract.validJumpdest(uint256.NewInt(2)))
	evm.putCallContext(ctx)

	ctx = evm.getCallContext(&Contract{Code: []byte{byte(JUMPDEST), byte(PUSH1), byte(JUMPDEST)}}, nil, mdgas.MdGas{})
	require.Nil(t, ctx.Contract.analysis)
	require.True(t, ctx.Contract.validJumpdest(uint256.NewInt(0)))
	require.False(t, ctx.Contract.validJumpdest(uint256.NewInt(2)))
}
