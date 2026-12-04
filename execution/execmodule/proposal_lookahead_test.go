package execmodule_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/builder"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
)

type lookaheadAssembler struct {
	noopAssembler
	got [][]builder.Proposal
}

func (a *lookaheadAssembler) ProposalLookaheadUpdated(_ context.Context, proposals []builder.Proposal) error {
	a.got = append(a.got, proposals)
	return nil
}

func proposals(slots ...uint64) []builder.Proposal {
	out := make([]builder.Proposal, 0, len(slots))
	for _, s := range slots {
		out = append(out, builder.Proposal{Slot: s, Timestamp: 1000 + 2*s, SuggestedFeeRecipient: common.Address{byte(s)}, TargetGasLimit: 30_000_000})
	}
	return out
}

func TestTheAssemblerIsToldTheSlotsThisNodesConsensusLayerProposes(t *testing.T) {
	m := execmoduletester.New(t)
	a := &lookaheadAssembler{}
	m.ExecModule.SetBlockAssembler(a)

	require.NoError(t, m.ExecModule.ProposalLookaheadUpdated(t.Context(), proposals(3, 7)))
	require.NoError(t, m.ExecModule.ProposalLookaheadUpdated(t.Context(), nil))
	require.Equal(t, [][]builder.Proposal{proposals(3, 7), nil}, a.got, "each call replaces the set; an empty one clears it")
}

func TestALookaheadThatBreaksTheSpecLeavesTheAssemblersSetAlone(t *testing.T) {
	m := execmoduletester.New(t)
	a := &lookaheadAssembler{}
	m.ExecModule.SetBlockAssembler(a)

	sameSlot := proposals(3, 3)
	backwards := proposals(7, 3)
	sameTime := proposals(3, 7)
	sameTime[1].Timestamp = sameTime[0].Timestamp
	var tooMany []uint64
	for s := range uint64(builder.MaxLookaheadProposals + 1) {
		tooMany = append(tooMany, s)
	}
	for name, bad := range map[string][]builder.Proposal{"slot repeats": sameSlot, "slot goes back": backwards, "timestamp repeats": sameTime} {
		require.ErrorIs(t, m.ExecModule.ProposalLookaheadUpdated(t.Context(), bad), builder.ErrInvalidLookahead, name)
	}
	require.ErrorIs(t, m.ExecModule.ProposalLookaheadUpdated(t.Context(), proposals(tooMany...)), builder.ErrLookaheadTooLarge)
	require.Empty(t, a.got)
}

func TestALookaheadWithNoAssemblerIsAccepted(t *testing.T) {
	m := execmoduletester.New(t)
	require.NoError(t, m.ExecModule.ProposalLookaheadUpdated(t.Context(), proposals(3)))
}
