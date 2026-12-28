package vm

import (
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
)

func TestSpareFrameReusesAnalysisOnlyForSameCodeHash(t *testing.T) {
	codeA := accounts.NewCode([]byte{byte(PUSH1), byte(JUMPDEST), byte(JUMPDEST), 0xfe})
	codeB := accounts.NewCode([]byte{byte(JUMPDEST), byte(PUSH1), byte(JUMPDEST), 0xfd})
	for _, code := range []accounts.Code{codeA, codeB} {
		key := code.Hash.Value()
		jumpDestCache.Put(key[:], codeBitmap(code.Bytes), 0)
		t.Cleanup(func() { jumpDestCache.Delete(key[:]) })
	}
	evm := &EVM{depth: 2}

	ctx := evm.getCallContext(&Contract{Code: codeA.Bytes, CodeHash: codeA.Hash}, nil, mdgas.MdGas{})
	require.True(t, ctx.Contract.validJumpdest(uint256.NewInt(2)))
	evm.putCallContext(ctx)
	require.Nil(t, ctx.Contract.Code, "a spare frame keeps no code")

	ctx = evm.getCallContext(&Contract{Code: codeB.Bytes, CodeHash: codeB.Hash}, nil, mdgas.MdGas{})
	require.Nil(t, ctx.Contract.analysis, "another code hash reused the analysis")
	require.True(t, ctx.Contract.validJumpdest(uint256.NewInt(0)))
	require.False(t, ctx.Contract.validJumpdest(uint256.NewInt(1)))
	analysisB := ctx.Contract.analysis
	evm.putCallContext(ctx)

	ctx = evm.getCallContext(&Contract{Code: codeB.Bytes, CodeHash: codeB.Hash}, nil, mdgas.MdGas{})
	require.Equal(t, analysisB, ctx.Contract.analysis, "the same code hash did not reuse the analysis")
}

func TestSpareFrameDropsAnalysisOnCodeHashMismatch(t *testing.T) {
	code := accounts.NewCode([]byte{byte(STOP), byte(JUMPDEST)})
	key := code.Hash.Value()
	jumpDestCache.Put(key[:], bitvec{}, 0) // a marker from an earlier miss makes this miss check the code against its hash
	t.Cleanup(func() { jumpDestCache.Delete(key[:]) })

	evm := &EVM{depth: 2}
	ctx := evm.getCallContext(&Contract{Code: []byte{byte(STOP)}, CodeHash: code.Hash}, nil, mdgas.MdGas{})
	require.False(t, ctx.Contract.validJumpdest(uint256.NewInt(0)))
	require.NotNil(t, ctx.Contract.analysis, "the current frame keeps its bitmap")
	evm.putCallContext(ctx)

	reused := evm.getCallContext(&Contract{Code: code.Bytes, CodeHash: code.Hash}, nil, mdgas.MdGas{})
	require.Same(t, ctx, reused)
	require.Nil(t, reused.Contract.analysis, "the unverified bitmap must not reach the next frame")
	require.True(t, reused.Contract.validJumpdest(uint256.NewInt(1)))
}

func TestSpareFrameDoesNotReuseAnalysisForZeroCodeHash(t *testing.T) {
	evm := &EVM{depth: 2}
	ctx := evm.getCallContext(&Contract{Code: []byte{byte(PUSH1), byte(JUMPDEST), byte(JUMPDEST)}}, nil, mdgas.MdGas{})
	require.True(t, ctx.Contract.validJumpdest(uint256.NewInt(2)))
	evm.putCallContext(ctx)
	require.Nil(t, evm.spareFrame.Contract.analysis, "a bitmap without a code hash is local to its frame")

	ctx = evm.getCallContext(&Contract{Code: []byte{byte(JUMPDEST), byte(PUSH1), byte(JUMPDEST)}}, nil, mdgas.MdGas{})
	require.Nil(t, ctx.Contract.analysis)
	require.True(t, ctx.Contract.validJumpdest(uint256.NewInt(0)))
	require.False(t, ctx.Contract.validJumpdest(uint256.NewInt(2)))
}

func TestFrameReusesAnalysisOfEarlierNestedFrame(t *testing.T) {
	codes := sharedCodes(t, 2)
	evm := &EVM{depth: 2}
	runFrames(t, evm, codes)
	keyA := codes[0].Hash.Value()
	jumpDestCache.Delete(keyA[:])

	require.Equal(t, 1, runFrames(t, evm, codes[:1]), "a frame after another code hash did not reuse the earlier analysis")
}

// sharedCodes returns n codes with distinct bitmaps that sit in the shared cache.
func sharedCodes(t *testing.T, n int) []accounts.Code {
	require.Less(t, n, 256)
	codes := make([]accounts.Code, n)
	for i := range codes {
		code := []byte{byte(JUMPDEST)}
		for bit := range 8 {
			code = append(code, byte(STOP)+byte(i>>bit&1)*byte(JUMPDEST))
		}
		codes[i] = accounts.NewCode(code)
		key := codes[i].Hash.Value()
		jumpDestCache.Put(key[:], codeBitmap(codes[i].Bytes), 0)
		t.Cleanup(func() { jumpDestCache.Delete(key[:]) })
	}
	return codes
}

// runFrames runs one frame per code in turn and returns how many started with a bitmap.
func runFrames(t *testing.T, evm *EVM, codes []accounts.Code) (reused int) {
	for _, code := range codes {
		ctx := evm.getCallContext(&Contract{Code: code.Bytes, CodeHash: code.Hash}, nil, mdgas.MdGas{})
		if ctx.Contract.analysis != nil {
			require.Equal(t, codeBitmap(code.Bytes), ctx.Contract.analysis)
			reused++
		}
		ctx.Contract.validJumpdest(uint256.NewInt(0))
		evm.putCallContext(ctx)
	}
	return reused
}

func TestFrameReusesAnalysisPastJumpDestsLimit(t *testing.T) {
	codes := sharedCodes(t, maxJumpDests+1)
	evm := &EVM{depth: 2}
	runFrames(t, evm, codes)
	require.GreaterOrEqual(t, runFrames(t, evm, codes), maxJumpDests/2, "frames called in turn over more codes than the limit should still reuse bitmaps")
	require.Len(t, evm.jumpDests, maxJumpDests)
}

func TestTopLevelFrameKeepsNoJumpDests(t *testing.T) {
	evm := &EVM{depth: 1}
	runFrames(t, evm, sharedCodes(t, 3))
	require.Empty(t, evm.jumpDests)
}

func TestFrameWithoutJumpsDoesNotHideKeptAnalysis(t *testing.T) {
	codes := sharedCodes(t, 2)
	evm := &EVM{depth: 2}
	runFrames(t, evm, codes) // keeps both bitmaps
	for _, code := range codes {
		key := code.Hash.Value()
		jumpDestCache.Delete(key[:])
	}

	ctx := evm.getCallContext(&Contract{Code: codes[1].Bytes, CodeHash: codes[1].Hash}, nil, mdgas.MdGas{})
	ctx.Contract.analysis = nil // a frame that ran no jump leaves no bitmap
	evm.putCallContext(ctx)

	ctx = evm.getCallContext(&Contract{Code: codes[1].Bytes, CodeHash: codes[1].Hash}, nil, mdgas.MdGas{})
	require.Equal(t, codeBitmap(codes[1].Bytes), ctx.Contract.analysis, "a spare frame without a bitmap must not hide the kept one")
}

func TestNewBlockMakesRoomInJumpDests(t *testing.T) {
	codes := sharedCodes(t, maxJumpDests+1)
	evm := &EVM{depth: 2}
	runFrames(t, evm, codes[:maxJumpDests])
	evm.ResetBetweenBlocks(evmtypes.BlockContext{BlockNumber: 1}, evmtypes.TxContext{}, nil, Config{}, &chain.Rules{})
	evm.depth = 2
	runFrames(t, evm, codes[maxJumpDests:])
	_, kept := evm.jumpDests[codes[maxJumpDests].Hash]
	require.True(t, kept, "the codes of an earlier block must not keep the hot codes of a later block out")
}

func TestSameBlockKeepsJumpDests(t *testing.T) {
	codes := sharedCodes(t, 1)
	evm := &EVM{depth: 2}
	runFrames(t, evm, codes)
	evm.ResetBetweenBlocks(evmtypes.BlockContext{BlockNumber: evm.Context.BlockNumber}, evmtypes.TxContext{}, nil, Config{}, &chain.Rules{})
	require.Contains(t, evm.jumpDests, codes[0].Hash, "a new transaction in the same block must keep the bitmaps")
}
