package execmodule

import (
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/execution/builder"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/types"
)

func TestAChildOpenedFromParametersKeepsTheirSlotNumber(t *testing.T) {
	e := &ExecModule{config: chain.AllProtocolChanges}
	parent := &types.Header{Number: *uint256.NewInt(1), GasLimit: 30_000_000, BaseFee: uint256.NewInt(1_000_000_000)}
	slot := uint64(7)

	in := e.flashInputsForChild(parent, &builder.Parameters{SlotNumber: &slot}, 100)

	require.Equal(t, &slot, in.SlotNumber)
}
