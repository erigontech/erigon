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
	codeA := accounts.NewCode([]byte{byte(PUSH1), byte(JUMPDEST), byte(JUMPDEST), 0xfc})
	codeB := accounts.NewCode([]byte{byte(JUMPDEST), byte(PUSH1), byte(JUMPDEST), 0xfb})
	for _, code := range []accounts.Code{codeA, codeB} {
		key := code.Hash.Value()
		jumpDestCache.Put(key[:], codeBitmap(code.Bytes), 0)
		t.Cleanup(func() { jumpDestCache.Delete(key[:]) })
	}
	evm := &EVM{depth: 2}

	ctx := evm.getCallContext(&Contract{Code: codeA.Bytes, CodeHash: codeA.Hash}, nil, mdgas.MdGas{})
	require.True(t, ctx.Contract.validJumpdest(uint256.NewInt(2)))
	analysisA := ctx.Contract.analysis
	evm.putCallContext(ctx)
	keyA := codeA.Hash.Value()
	jumpDestCache.Delete(keyA[:])

	ctx = evm.getCallContext(&Contract{Code: codeB.Bytes, CodeHash: codeB.Hash}, nil, mdgas.MdGas{})
	require.True(t, ctx.Contract.validJumpdest(uint256.NewInt(0)))
	evm.putCallContext(ctx)

	ctx = evm.getCallContext(&Contract{Code: codeA.Bytes, CodeHash: codeA.Hash}, nil, mdgas.MdGas{})
	require.Equal(t, analysisA, ctx.Contract.analysis, "a frame after another code hash did not reuse the earlier analysis")
}

func TestFrameDoesNotReuseUnverifiedAnalysisOfEarlierFrame(t *testing.T) {
	code := accounts.NewCode([]byte{byte(STOP), byte(JUMPDEST)})
	other := accounts.NewCode([]byte{byte(JUMPDEST), byte(STOP), 0xfa})
	key, otherKey := code.Hash.Value(), other.Hash.Value()
	jumpDestCache.Put(key[:], bitvec{}, 0) // a marker from an earlier miss makes this miss check the code against its hash
	jumpDestCache.Put(otherKey[:], codeBitmap(other.Bytes), 0)
	t.Cleanup(func() { jumpDestCache.Delete(key[:]); jumpDestCache.Delete(otherKey[:]) })

	evm := &EVM{depth: 2}
	ctx := evm.getCallContext(&Contract{Code: []byte{byte(STOP)}, CodeHash: code.Hash}, nil, mdgas.MdGas{})
	require.False(t, ctx.Contract.validJumpdest(uint256.NewInt(0)))
	evm.putCallContext(ctx)

	ctx = evm.getCallContext(&Contract{Code: other.Bytes, CodeHash: other.Hash}, nil, mdgas.MdGas{})
	require.True(t, ctx.Contract.validJumpdest(uint256.NewInt(0)))
	evm.putCallContext(ctx)

	ctx = evm.getCallContext(&Contract{Code: code.Bytes, CodeHash: code.Hash}, nil, mdgas.MdGas{})
	require.Nil(t, ctx.Contract.analysis, "the unverified bitmap must not reach a later frame")
	require.True(t, ctx.Contract.validJumpdest(uint256.NewInt(1)))
}

// sharedCodes returns n distinct codes whose bitmaps sit in the shared cache.
func sharedCodes(t *testing.T, n int) []accounts.Code {
	codes := make([]accounts.Code, n)
	for i := range codes {
		codes[i] = accounts.NewCode([]byte{byte(JUMPDEST), byte(PUSH4), byte(i >> 24), byte(i >> 16), byte(i >> 8), byte(i)})
		key := codes[i].Hash.Value()
		jumpDestCache.Put(key[:], codeBitmap(codes[i].Bytes), 0)
		t.Cleanup(func() { jumpDestCache.Delete(key[:]) })
	}
	return codes
}

// runFrames runs one frame per code in turn and returns how many started with a bitmap.
func runFrames(evm *EVM, codes []accounts.Code) (reused int) {
	for _, code := range codes {
		ctx := evm.getCallContext(&Contract{Code: code.Bytes, CodeHash: code.Hash}, nil, mdgas.MdGas{})
		if ctx.Contract.analysis != nil {
			reused++
		}
		ctx.Contract.validJumpdest(uint256.NewInt(0))
		evm.putCallContext(ctx)
	}
	return reused
}

func TestJumpDestsStayWithinLimit(t *testing.T) {
	evm := &EVM{depth: 2}
	runFrames(evm, sharedCodes(t, 3*maxJumpDests))
	require.LessOrEqual(t, len(evm.jumpDests), maxJumpDests)
}

func TestFrameReusesAnalysisPastJumpDestsLimit(t *testing.T) {
	codes := sharedCodes(t, maxJumpDests+1)
	evm := &EVM{depth: 2}
	runFrames(evm, codes)
	require.GreaterOrEqual(t, runFrames(evm, codes), maxJumpDests/2, "frames called in turn over more codes than the limit should still reuse bitmaps")
}

func TestTopLevelFrameKeepsNoJumpDests(t *testing.T) {
	evm := &EVM{depth: 1}
	runFrames(evm, sharedCodes(t, 3))
	require.Empty(t, evm.jumpDests)
}

func TestFrameWithoutJumpsDoesNotHideKeptAnalysis(t *testing.T) {
	codes := sharedCodes(t, 2)
	evm := &EVM{depth: 2}
	runFrames(evm, codes) // keeps both bitmaps
	for _, code := range codes {
		key := code.Hash.Value()
		jumpDestCache.Delete(key[:])
	}

	ctx := evm.getCallContext(&Contract{Code: codes[1].Bytes, CodeHash: codes[1].Hash}, nil, mdgas.MdGas{})
	ctx.Contract.analysis = nil // a frame that ran no jump leaves no bitmap
	evm.putCallContext(ctx)

	ctx = evm.getCallContext(&Contract{Code: codes[1].Bytes, CodeHash: codes[1].Hash}, nil, mdgas.MdGas{})
	require.NotNil(t, ctx.Contract.analysis, "a spare frame without a bitmap must not hide the kept one")
}

func TestNewBlockMakesRoomInJumpDests(t *testing.T) {
	codes := sharedCodes(t, maxJumpDests+1)
	evm := &EVM{depth: 2}
	runFrames(evm, codes[:maxJumpDests])
	evm.ResetBetweenBlocks(evmtypes.BlockContext{BlockNumber: 1}, evmtypes.TxContext{}, nil, Config{}, &chain.Rules{})
	evm.depth = 2
	runFrames(evm, codes[maxJumpDests:])
	require.Contains(t, evm.jumpDests, codes[maxJumpDests].Hash, "the codes of an earlier block must not keep the hot codes of a later block out")
}
