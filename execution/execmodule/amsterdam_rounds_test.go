package execmodule_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/execution/engineapi/engine_types"
	"github.com/erigontech/erigon/execution/execmodule"
	"github.com/erigontech/erigon/execution/types"
)

// An Amsterdam block built in rounds seals its slot number and block access list, and an independent node
// re-executing it accepts both.
func TestAmsterdamRoundsSealTheSlotNumberAndAccessList(t *testing.T) {
	h := newAmsterdamRoundHarness(t)
	head, err := h.m.ExecModule.CurrentHeader(h.ctx)
	require.NoError(t, err)
	params, in := h.attrs(head)

	sender := crypto.PubkeyToAddress(h.keys[0].PublicKey)
	counter := types.CreateAddress(sender, 0)
	rounds := [][][]byte{
		{h.signed(0, 0, nil, 200_000, counterInit)},
		{h.signed(0, 1, &counter, 100_000, nil), h.signed(1, 0, nil, 200_000, counterInit)},
		{h.signed(0, 2, &counter, 100_000, nil)},
	}
	txs := 0
	for i, r := range rounds {
		_, _, vr, err := h.m.ExecModule.PreExecuteFlashblock(h.ctx, in, r)
		require.NoError(t, err, "round %d", i+1)
		require.Equal(t, execmodule.ExecutionStatusSuccess, vr.ValidationStatus, "round %d: %s", i+1, vr.ValidationError)
		txs += len(r)
	}
	b := h.sealOnProducer(params, txs)
	require.Equal(t, params.SlotNumber, b.Header().SlotNumber)
	require.NotNil(t, b.Header().BlockAccessListHash)
	payload, err := engine_types.ExecutionPayloadFromBlock(b)
	require.NoError(t, err)
	require.NotNil(t, payload.BlockAccessList, "the payload the consensus layer reveals carries the access list")
	require.NoError(t, insertValidateAndUfc1By1(h.ctx, h.independentNode().ExecModule, []*types.Block{b}),
		"an independent node re-executing the block must accept it")
}
