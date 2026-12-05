package stagedsync

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/execution/exec"
)

func TestCommitFailureMovesOwnershipToExecLoop(t *testing.T) {
	pe, be := newPoolUnit(t, 1)
	pe.commits = newCommitQueue(t.Context())
	result := &exec.TxResult{TxTask: newPoolUnitTask(be, 0).tv}

	pe.commit(commitItem{result: result}) // no database: the in-order work panics

	require.ErrorContains(t, (<-pe.commits.outcomes).err, "in-order commit panic")
	pe.commit(commitItem{result: result})
	require.Len(t, pe.commits.items, 1, "a worker processed a result although the exec loop owns the queue")
	require.Empty(t, pe.commits.outcomes)
}
