package state

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func TestCR27618RecreateIncarnation(t *testing.T) {
	addr := accounts.InternAddress(common.HexToAddress("0xc5"))
	rules := finalizedWritesRules()
	vm := NewVersionMap(nil)
	run := func(i int, f func(ts *TransactionState)) {
		ts := NewWithVersionMap(&NoopReader{}, vm)
		defer ts.Close()
		ts.WithTxContext(1, i)
		ts.SetVersion(0)
		f(ts)
		ts.EndTransaction()
		vm.FlushWrites(finalizedWrites(t, ts, rules), true)
	}
	create := func(ts *TransactionState) {
		require.NoError(t, ts.CreateAccount(addr, true))
		require.NoError(t, ts.SetNonce(addr, 1, tracing.NonceChangeUnspecified))
	}
	run(0, create)
	run(1, func(ts *TransactionState) { _, err := ts.Selfdestruct(addr, false); require.NoError(t, err) })
	run(2, create)
	run(3, func(ts *TransactionState) {
		inc, err := ts.GetIncarnation(addr)
		require.NoError(t, err)
		require.Equal(t, uint64(1), inc)
	})
}

func TestCR27618InFlightCreateIsADependency(t *testing.T) {
	addr := accounts.InternAddress(common.HexToAddress("0xc1"))
	vm := NewVersionMap(nil)
	vm.WriteCreateContract(addr, Version{TxIndex: 1}, true, false)
	_, sd, _ := vm.ReadSelfDestruct(addr, 2)
	_, res, ok := vm.ReadCreateContract(addr, 2)
	require.True(t, ok)
	require.Equal(t, MVReadResultDependency, sd.Status(), "control: ReadSelfDestruct on the same cell")
	require.Equal(t, MVReadResultDependency, res.Status())
}

func TestCR27618CreateMissHasUnknownVersion(t *testing.T) {
	addr := accounts.InternAddress(common.HexToAddress("0xc2"))
	vm := NewVersionMap(nil)
	_, res, ok := vm.ReadCreateContract(addr, 2)
	require.False(t, ok)
	require.Equal(t, UnknownDep, res.DepIdx())
}

func TestCR27618SupersededBitSurvivesMark(t *testing.T) {
	c := &WriteCell[uint64]{}
	c.setState(0, FlagEstimate)
	c.state.Or(supersededCell)
	c.setFlagUnlessDone(FlagValidated)
	require.True(t, c.superseded())
	_, out := c.mark(0, FlagDone)
	require.Equal(t, markStale, out)
}

// A createContract record must re-version on an equal-value re-run, even without a destruct:
// a field cell at the creation's own tx that the re-run abandoned must not stay version-matched
// to a reader. This pins the createContract arm of flushCell's force-reversion (versionmap.go),
// which no -short test covered.
func createContractWrites(t *testing.T, vm *VersionMap, addr accounts.Address, inc Incarnation) *WriteSet {
	t.Helper()
	ts := NewWithVersionMap(newAccountStateReader(), vm)
	defer ts.Close()
	ts.WithTxContext(1, 5)
	ts.SetVersion(inc)
	require.NoError(t, ts.CreateAccount(addr, true))
	require.NoError(t, ts.SetNonce(addr, 1, tracing.NonceChangeNewContract))
	writes, err := ts.FinalizedWrites(&chain.Rules{})
	require.NoError(t, err)
	av, ok := writes.accountValues[addr]
	require.True(t, ok && av.Val.createContract, "CreateAccount(…, true) writes a createContract record")
	return writes
}

func TestCR27618CreateContractRecordReVersionsOnEqualRerun(t *testing.T) {
	addr := getAddress(90)
	vm := NewVersionMap(nil)
	vm.FlushWrites(createContractWrites(t, vm, addr, 0), false)
	vm.FlushWrites(createContractWrites(t, vm, addr, 1), false)
	c, ok := vm.load(addr).AccountValues.Get(5)
	require.True(t, ok)
	require.Equal(t, Incarnation(1), c.loadInc(),
		"an equal-value re-run of a createContract record must re-version the cell, not keep incarnation 0")
}

func TestCR27618CreateContractReadSeesReVersionedIncarnation(t *testing.T) {
	addr := getAddress(91)
	vm := NewVersionMap(nil)
	run0 := createContractWrites(t, vm, addr, 0)
	vm.FlushWrites(run0, false)
	vm.MarkWritesComplete(run0)
	_, res0, ok := vm.ReadCreateContract(addr, 6)
	require.True(t, ok)
	require.Equal(t, Incarnation(0), res0.Incarnation())

	vm.RaiseFrontier(Version{TxIndex: 5, Incarnation: 1})
	run1 := createContractWrites(t, vm, addr, 1)
	vm.FlushWrites(run1, false)
	vm.MarkWritesComplete(run1)
	_, res1, ok := vm.ReadCreateContract(addr, 6)
	require.True(t, ok)
	require.Equal(t, Incarnation(1), res1.Incarnation(),
		"a reader of the re-versioned createContract cell sees incarnation 1, so a stale (incarnation 0) binding is invalidated")
}
