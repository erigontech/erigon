package stagedsync

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/execution/protocol/rules"
)

type recordingUnwinder struct {
	calls  []recordedUnwind
	retErr error
}

type recordedUnwind struct {
	point  uint64
	reason UnwindReason
}

func (r *recordingUnwinder) UnwindTo(point uint64, reason UnwindReason, tx kv.Tx) error {
	r.calls = append(r.calls, recordedUnwind{point, reason})
	return r.retErr
}
func (r *recordingUnwinder) HasUnwindPoint() bool { return len(r.calls) > 0 }
func (r *recordingUnwinder) LogPrefix() string    { return "test" }

func TestFinalizeExecV3Outcome(t *testing.T) {
	t.Parallel()

	exhausted := &ErrLoopExhausted{From: 1, To: 2}
	boom := errors.New("finalization failed")

	t.Run("failure clears the resumable boundary", func(t *testing.T) {
		out, err := finalizeExecV3Outcome(execV3Outcome{exhausted: exhausted}, boom)
		require.ErrorIs(t, err, boom)
		require.Nil(t, out.exhausted)
	})

	t.Run("success preserves the resumable boundary", func(t *testing.T) {
		out, err := finalizeExecV3Outcome(execV3Outcome{exhausted: exhausted}, nil)
		require.NoError(t, err)
		require.Same(t, exhausted, out.exhausted)
	})
}

// TestRenderExecOutcome pins the stage-boundary routing of the parallel executor's
// typed outcome: operational error outranks a verdict outranks exhaustion, and
// which unwind action a given (execErr, outcome, cycle) triggers. The wrong-root
// binary search starts from the implicated block's height.
func TestRenderExecOutcome(t *testing.T) {
	t.Parallel()
	logger := log.New()

	plainInvalid := fmt.Errorf("%w: gas mismatch", rules.ErrInvalidBlock)
	wrongRoot := fmt.Errorf("%w, block=5", ErrWrongTrieRoot)

	t.Run("clean outcome unwinds nothing", func(t *testing.T) {
		u := &recordingUnwinder{}
		s := &StageState{}
		got := renderExecOutcome(nil, execV3Outcome{}, ExecuteBlockCfg{}, s, u, logger)
		require.NoError(t, got)
		require.Empty(t, u.calls)
	})

	t.Run("typed exhaustion surfaces as ErrLoopExhausted, unwinds nothing", func(t *testing.T) {
		u := &recordingUnwinder{}
		s := &StageState{}
		exhausted := &ErrLoopExhausted{From: 1, To: 2}
		got := renderExecOutcome(nil, execV3Outcome{exhausted: exhausted}, ExecuteBlockCfg{}, s, u, logger)
		require.ErrorIs(t, got, exhausted)
		require.Empty(t, u.calls)
	})

	t.Run("operational error wins over a resumable boundary", func(t *testing.T) {
		u := &recordingUnwinder{}
		s := &StageState{}
		boom := errors.New("worker failed")
		out := execV3Outcome{exhausted: &ErrLoopExhausted{From: 1, To: 2}}
		got := renderExecOutcome(boom, out, ExecuteBlockCfg{}, s, u, logger)
		require.Same(t, boom, got,
			"a real failure must fail the stage, or the sync loop retries it as a clean partial batch forever")
		require.Empty(t, u.calls)
	})

	t.Run("verdict wins over a resumable boundary", func(t *testing.T) {
		u := &recordingUnwinder{}
		s := &StageState{}
		out := execV3Outcome{
			verdict:   &RejectedBlockError{Number: 12, Hash: common.HexToHash("0xbad12"), Err: plainInvalid},
			exhausted: &ErrLoopExhausted{From: 1, To: 2},
		}
		got := renderExecOutcome(nil, out, ExecuteBlockCfg{}, s, u, logger)
		require.ErrorIs(t, got, rules.ErrInvalidBlock)
		require.NotErrorIs(t, got, &ErrLoopExhausted{})
		require.Empty(t, u.calls)
	})

	t.Run("operational error outranks a recorded verdict", func(t *testing.T) {
		// The fix: a joined operational+invalid can no longer read as a verdict. An
		// operational failure present alongside a recorded verdict surfaces the
		// operational error (retryable, no unwind), not the bad-block verdict.
		u := &recordingUnwinder{}
		s := &StageState{}
		boom := fmt.Errorf("worker reopen roTx: boom")
		s.CurrentSyncCycle.IsInitialCycle = true
		out := execV3Outcome{verdict: &RejectedBlockError{Number: 5, Hash: common.HexToHash("0xbad5"), Err: plainInvalid}}
		got := renderExecOutcome(boom, out, ExecuteBlockCfg{}, s, u, logger)
		require.ErrorIs(t, got, boom)
		require.NotErrorIs(t, got, rules.ErrInvalidBlock, "operational failure must not surface as an invalid block")
		require.Empty(t, u.calls)
	})

	t.Run("invalid verdict without a block hash returns its cause without scheduling an unwind", func(t *testing.T) {
		// A pending unwind would carry this rejection into the next forkchoice,
		// which may select a valid block at the same height.
		u := &recordingUnwinder{}
		s := &StageState{}
		out := execV3Outcome{verdict: &RejectedBlockError{Number: 5, Err: plainInvalid}}
		got := renderExecOutcome(nil, out, ExecuteBlockCfg{}, s, u, logger)
		require.ErrorIs(t, got, rules.ErrInvalidBlock)
		var rejected *RejectedBlockError
		require.NotErrorAs(t, got, &rejected)
		require.Empty(t, u.calls)
	})

	t.Run("badBlockHalt suppresses unwind and propagates", func(t *testing.T) {
		u := &recordingUnwinder{}
		s := &StageState{}
		cfg := ExecuteBlockCfg{badBlockHalt: true}
		out := execV3Outcome{verdict: &RejectedBlockError{Number: 5, Err: plainInvalid}}
		got := renderExecOutcome(nil, out, cfg, s, u, logger)
		require.ErrorIs(t, got, rules.ErrInvalidBlock)
		require.Empty(t, u.calls)
	})

	t.Run("nil unwinder suppresses unwind and propagates", func(t *testing.T) {
		s := &StageState{}
		out := execV3Outcome{verdict: &RejectedBlockError{Number: 5, Err: plainInvalid}}
		got := renderExecOutcome(nil, out, ExecuteBlockCfg{}, s, nil, logger)
		require.ErrorIs(t, got, rules.ErrInvalidBlock)
	})

	t.Run("badBlockHalt suppresses the wrong-root unwind and propagates the verdict", func(t *testing.T) {
		u := &recordingUnwinder{}
		s := &StageState{}
		cfg := ExecuteBlockCfg{badBlockHalt: true}
		hash := common.HexToHash("0xbad20")
		out := execV3Outcome{verdict: &RejectedBlockError{Number: 20, Hash: hash, Err: wrongRoot}}
		got := renderExecOutcome(nil, out, cfg, s, u, logger)
		require.ErrorIs(t, got, wrongRoot)
		var rejected *RejectedBlockError
		require.ErrorAs(t, got, &rejected)
		require.Equal(t, hash, rejected.Hash)
		require.Empty(t, u.calls)
	})

	t.Run("nil unwinder suppresses the wrong-root unwind and propagates the verdict", func(t *testing.T) {
		s := &StageState{}
		out := execV3Outcome{verdict: &RejectedBlockError{Number: 20, Hash: common.HexToHash("0xbad20"), Err: wrongRoot}}
		got := renderExecOutcome(nil, out, ExecuteBlockCfg{}, s, nil, logger)
		require.ErrorIs(t, got, rules.ErrInvalidBlock)
		require.ErrorIs(t, got, ErrWrongTrieRoot)
	})

	t.Run("wrong root on non-initial cycle takes the binary-search path from the implicated block", func(t *testing.T) {
		u := &recordingUnwinder{}
		// The wrong-root handler checks the block height before reading the
		// database, so this case needs no apply transaction.
		s := &StageState{BlockNumber: 10}
		s.CurrentSyncCycle.IsInitialCycle = false
		out := execV3Outcome{verdict: &RejectedBlockError{Number: 5, Hash: common.HexToHash("0xdead"), Err: wrongRoot}}
		got := renderExecOutcome(nil, out, ExecuteBlockCfg{}, s, u, logger)
		require.NoError(t, got)
		require.Empty(t, u.calls, "the stage has already reached the block with the wrong root")
	})

	t.Run("initial cycle reports the rejected block without scheduling an unwind", func(t *testing.T) {
		u := &recordingUnwinder{}
		s := &StageState{BlockNumber: 10}
		s.CurrentSyncCycle.IsInitialCycle = true
		hash := common.HexToHash("0xdead")
		out := execV3Outcome{verdict: &RejectedBlockError{Number: 5, Hash: hash, Err: wrongRoot}}
		got := renderExecOutcome(nil, out, ExecuteBlockCfg{}, s, u, logger)
		require.ErrorIs(t, got, ErrWrongTrieRoot)
		var bad *RejectedBlockError
		require.ErrorAs(t, got, &bad)
		require.Equal(t, uint64(5), bad.Number)
		require.Equal(t, hash, bad.Hash)
		require.Empty(t, u.calls, "must not schedule an unwind on the initial cycle")
	})

	t.Run("wrong root on non-initial cycle schedules the binary-search unwind", func(t *testing.T) {
		// Implicated block 15 > s.BlockNumber 5 takes the scheduled-unwind branch:
		// UnwindTo(15 - (15-5)/2). The ChangeSets3 key at block 4 keeps the target
		// unwindable, so it is not clamped.
		dirs := datadir.New(t.TempDir())
		db := temporaltest.NewTestDB(t, dirs, temporaltest.WithStepSize(10_000))
		tx, err := db.BeginTemporalRw(context.Background())
		require.NoError(t, err)
		defer tx.Rollback()
		require.NoError(t, tx.Put(kv.ChangeSets3, dbutils.BlockBodyKey(4, common.Hash{0x01}), []byte{0x01}))

		u := &recordingUnwinder{}
		s := &StageState{BlockNumber: 5}
		s.CurrentSyncCycle.IsInitialCycle = false
		out := execV3Outcome{verdict: &RejectedBlockError{Number: 15, Hash: common.HexToHash("0xf00d"), Err: wrongRoot}, applyTx: tx}
		got := renderExecOutcome(nil, out, ExecuteBlockCfg{}, s, u, logger)
		require.NoError(t, got)
		require.Len(t, u.calls, 1)
		require.Equal(t, uint64(10), u.calls[0].point, "unwind target = implicated - (implicated-s.BlockNumber)/2")
		var rejected *RejectedBlockError
		require.ErrorAs(t, u.calls[0].reason.ErrBadBlock, &rejected)
		require.Equal(t, out.verdict.Number, rejected.Number, "the rejected block is above the unwind target")
		require.Equal(t, out.verdict.Hash, rejected.Hash)
	})
}
