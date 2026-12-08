package stagedsync

import (
	"context"
	"slices"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/chain/networkname"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
)

type depsTest struct {
	t            *testing.T
	pe           *parallelExecutor
	be           *blockExecutor
	deliverTx    func(tx, inc int, reads state.ReadSet)
	accountReads map[common.Address]int
	roTx         kv.TemporalTx
}

// tx maps a block-level tx index to its task index: the executor prepends the
// block-init task (TxIndex -1) at task index 0, so tx i lives at task index i+1.
func (d *depsTest) tx(i int) int { return i + 1 }

type accountReadsTx struct {
	kv.TemporalTx
	reads map[common.Address]int
}

func (tx *accountReadsTx) GetLatest(name kv.Domain, k []byte, opts kv.GetLatestOptions) ([]byte, kv.Step, error) {
	if name == kv.AccountsDomain {
		tx.reads[common.BytesToAddress(k)]++
	}
	return tx.TemporalTx.GetLatest(name, k, opts)
}

func valueTransfers(senders, recipients []accounts.Address) types.Transactions {
	txs := make(types.Transactions, len(senders))
	for i, sender := range senders {
		to := recipients[i].Value()
		tx := &types.LegacyTx{CommonTx: types.CommonTx{To: &to, Value: *uint256.NewInt(1), GasLimit: 21000}}
		tx.SetSender(sender)
		txs[i] = tx
	}
	return txs
}

// newDepsTest seeds every sender and recipient as a funded account; a recipient in withCode
// also has code.
func newDepsTest(t *testing.T, txs types.Transactions, withCode ...accounts.Address) *depsTest {
	t.Helper()
	return newTracedDepsTest(t, txs, nil, withCode...)
}

func newTracedDepsTest(t *testing.T, txs types.Transactions, hooks *tracing.Hooks, withCode ...accounts.Address) *depsTest {
	t.Helper()
	chainSpec, _ := chainspec.ChainSpecByName(networkname.Mainnet)
	header := &types.Header{Number: *uint256.NewInt(1), GasLimit: 10_000_000}
	db := newResumeTestDB(t)
	seedResumeTestDB(t, db, func(putter kv.TemporalPutDel) error {
		put := func(addr common.Address, hasCode bool) error {
			acc := accounts.NewAccount()
			acc.Balance = *uint256.NewInt(1_000_000)
			if hasCode {
				acc.CodeHash = accounts.InternCodeHash(common.Hash{1})
			}
			return putter.DomainPut(kv.AccountsDomain, addr[:], accounts.SerialiseV3(&acc), 0, nil)
		}
		for _, txn := range txs {
			sender, _ := txn.GetSender()
			if err := put(sender.Value(), false); err != nil {
				return err
			}
			if to := txn.GetTo(); to != nil {
				if err := put(*to, slices.Contains(withCode, accounts.InternAddress(*to))); err != nil {
					return err
				}
			}
		}
		return nil
	})
	pe, roTx := newResumeTestExec(t, db, chainSpec.Config)
	workersCtx, cancel := context.WithCancel(context.Background())
	cancel()
	pe.workersCtx = workersCtx
	pe.pool = newTaskPool(pe, nil)
	t.Cleanup(pe.runWG.Wait)
	bc := &exec.BlockContext{
		Header:          header,
		EvmBlockContext: evmtypes.BlockContext{BlockNumber: 1},
		Config:          chainSpec.Config,
		Txs:             txs,
		Hooks:           hooks,
	}
	readsTx := &accountReadsTx{TemporalTx: roTx, reads: map[common.Address]int{}}
	require.NoError(t, pe.processRequest(&execRequest{blockNum: 1, blockContext: bc, firstTxNum: 0, initialTxNum: 0, consumers: discardConsumers(16)}, readsTx))
	be := pe.blockExecutors[1]
	be.scheduleExecution(pe)
	d := &depsTest{t: t, pe: pe, be: be, accountReads: readsTx.reads, roTx: roTx}
	d.deliverTx = func(tx, inc int, reads state.ReadSet) {
		tx = d.tx(tx)
		resultTask := *be.tasks[tx]
		resultTask.Index = tx
		resultTask.Incarnation = state.Incarnation(inc)
		res := &exec.TxResult{
			TxTask:          &resultTask,
			TxIn:            reads,
			TxOut:           &state.WriteSet{},
			ExecutionResult: evmtypes.ExecutionResult{ReceiptGasUsed: 21000},
		}
		blockRes, err := be.nextResult(context.Background(), pe, res, roTx)
		require.NoError(t, err)
		require.Nil(t, blockRes)
	}
	return d
}

func TestValueTransferWaitsForRecipientPredecessor(t *testing.T) {
	a := accounts.InternAddress(common.HexToAddress("0xa0"))
	b := accounts.InternAddress(common.HexToAddress("0xb1"))
	for _, tc := range []struct {
		name       string
		senders    []accounts.Address
		recipients []accounts.Address
	}{
		{"self_transfer", []accounts.Address{a, b, b}, []accounts.Address{a, b, b}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newDepsTest(t, valueTransfers(tc.senders, tc.recipients))
			require.True(t, s.be.selfLoopDispatched[s.tx(0)] && s.be.selfLoopDispatched[s.tx(1)])
			require.True(t, s.be.execTasks.isBlocked(s.tx(2)), "successor schedulable alongside its predecessor")
			require.False(t, s.be.selfLoopDispatched[s.tx(2)], "successor dispatched alongside its predecessor")

			s.deliverTx(0, 0, state.ReadSet{})
			require.True(t, s.be.validateTasks.checkComplete(s.tx(0)))
			require.True(t, s.be.execTasks.isBlocked(s.tx(2)), "successor released by an unrelated transaction's result")
			require.False(t, s.be.selfLoopDispatched[s.tx(2)], "successor dispatched after an unrelated transaction's result")

			s.deliverTx(1, 0, state.ReadSet{})
			require.True(t, s.be.validateTasks.checkComplete(s.tx(1)))
			require.False(t, s.be.execTasks.isBlocked(s.tx(2)))
			require.True(t, s.be.selfLoopDispatched[s.tx(2)], "successor not dispatched after its predecessor's result")
		})
	}
}

func TestRecipientDependencyNeedsValueAndRecipient(t *testing.T) {
	a := accounts.InternAddress(common.HexToAddress("0xa0"))
	b := accounts.InternAddress(common.HexToAddress("0xb1"))
	d := accounts.InternAddress(common.HexToAddress("0xd3"))
	zeroValue := valueTransfers([]accounts.Address{a, b}, []accounts.Address{d, d})
	zeroValue[1].(*types.LegacyTx).Value = uint256.Int{}
	creation := valueTransfers([]accounts.Address{a, b}, []accounts.Address{d, d})
	creation[1].(*types.LegacyTx).To = nil
	for name, txs := range map[string]types.Transactions{"zero_value": zeroValue, "contract_creation": creation} {
		t.Run(name, func(t *testing.T) {
			s := newDepsTest(t, txs)
			require.False(t, s.be.execTasks.isBlocked(s.tx(1)), "tx without a value transfer waits on the recipient's previous tx")
			require.True(t, s.be.selfLoopDispatched[s.tx(1)])
		})
	}
}

// A sender charged at validation is charged after every lower tx, so it need not wait
// for an earlier transfer to it.
func TestChargedSenderDoesNotWaitForTransferToIt(t *testing.T) {
	a := accounts.InternAddress(common.HexToAddress("0xa0"))
	b := accounts.InternAddress(common.HexToAddress("0xb1"))
	d := accounts.InternAddress(common.HexToAddress("0xd3"))
	e := accounts.InternAddress(common.HexToAddress("0xe4"))
	f := accounts.InternAddress(common.HexToAddress("0xf5"))
	s := newDepsTest(t, valueTransfers([]accounts.Address{a, b, d}, []accounts.Address{f, d, e}))
	require.False(t, s.be.execTasks.isBlocked(s.tx(2)))
	require.True(t, s.be.selfLoopDispatched[s.tx(2)])
}

// A value transfer charged at validation credits its recipient after every lower tx, so it
// need not wait for the recipient's previous tx.
func TestChargedValueTransferDoesNotWaitForRecipient(t *testing.T) {
	a := accounts.InternAddress(common.HexToAddress("0xa0"))
	b := accounts.InternAddress(common.HexToAddress("0xb1"))
	c := accounts.InternAddress(common.HexToAddress("0xc2"))
	d := accounts.InternAddress(common.HexToAddress("0xd3"))
	e := accounts.InternAddress(common.HexToAddress("0xe4"))
	f := accounts.InternAddress(common.HexToAddress("0xf5"))
	for name, tc := range map[string][2][]accounts.Address{
		"shared_recipient":      {{a, b, c}, {f, d, d}},
		"sender_then_recipient": {{a, d, c}, {f, e, d}},
	} {
		t.Run(name, func(t *testing.T) {
			s := newDepsTest(t, valueTransfers(tc[0], tc[1]))
			require.False(t, s.be.execTasks.isBlocked(s.tx(2)))
			require.True(t, s.be.selfLoopDispatched[s.tx(2)])
		})
	}
	// A recipient with code runs it in the transfer frame, so the transfer still waits.
	s := newDepsTest(t, valueTransfers([]accounts.Address{a, b, c}, []accounts.Address{f, d, d}), d)
	require.True(t, s.be.execTasks.isBlocked(s.tx(2)))
	require.False(t, s.be.selfLoopDispatched[s.tx(2)])
	// The run executes the frame of a funded precompile, so a transfer to it still waits.
	p := accounts.InternAddress(common.BytesToAddress([]byte{1}))
	paid := valueTransfers([]accounts.Address{a, b, c}, []accounts.Address{f, p, p})
	for _, tx := range paid {
		tx.(*types.LegacyTx).GasLimit = params.TxGas + params.EcrecoverGas
	}
	s = newDepsTest(t, paid)
	require.True(t, s.be.execTasks.isBlocked(s.tx(2)))
	require.False(t, s.be.selfLoopDispatched[s.tx(2)])
	// A frame that cannot pay the precompile fails and never credits it, so the transfer need not wait.
	s = newDepsTest(t, valueTransfers([]accounts.Address{a, b, c}, []accounts.Address{f, p, p}))
	require.False(t, s.be.execTasks.isBlocked(s.tx(2)))
	require.True(t, s.be.selfLoopDispatched[s.tx(2)])
	// A failed frame still reads the precompile, so it waits for the last funded transfer to it, but not for another failed one.
	mixed := valueTransfers([]accounts.Address{a, b, c, d}, []accounts.Address{f, p, p, p})
	mixed[1].(*types.LegacyTx).GasLimit = params.TxGas + params.EcrecoverGas
	s = newDepsTest(t, mixed)
	require.True(t, s.be.execTasks.isBlocked(s.tx(2)) && s.be.execTasks.isBlocked(s.tx(3)))
	s.deliverTx(0, 0, state.ReadSet{})
	s.deliverTx(1, 0, state.ReadSet{})
	require.True(t, s.be.selfLoopDispatched[s.tx(2)] && s.be.selfLoopDispatched[s.tx(3)])
	// A tracer that follows balances or gas keeps the transfer frame, so the transfer still waits.
	for name, hooks := range map[string]*tracing.Hooks{
		"balance_hook": {OnBalanceChange: func(accounts.Address, uint256.Int, uint256.Int, tracing.BalanceChangeReason) {}},
		"gas_hook":     {OnGasChange: func(uint64, uint64, tracing.GasChangeReason) {}},
	} {
		t.Run(name, func(t *testing.T) {
			s := newTracedDepsTest(t, valueTransfers([]accounts.Address{a, b, c}, []accounts.Address{f, d, d}), hooks)
			require.True(t, s.be.execTasks.isBlocked(s.tx(2)))
			require.False(t, s.be.selfLoopDispatched[s.tx(2)])
		})
	}
}

func TestChargedValueTransferReadsRecipientOnlyAfterALowerTxTouchedIt(t *testing.T) {
	a := accounts.InternAddress(common.HexToAddress("0xa0"))
	b := accounts.InternAddress(common.HexToAddress("0xb1"))
	c := accounts.InternAddress(common.HexToAddress("0xc2"))
	d := accounts.InternAddress(common.HexToAddress("0xd3"))
	f := accounts.InternAddress(common.HexToAddress("0xf5"))
	s := newDepsTest(t, valueTransfers([]accounts.Address{a, b, c}, []accounts.Address{f, d, d}))
	require.Zero(t, s.accountReads[f.Value()])
	require.NotZero(t, s.accountReads[d.Value()], "tx 2 decides from d whether it waits for tx 1")
	require.False(t, s.be.execTasks.isBlocked(s.tx(1)))
	require.False(t, s.be.execTasks.isBlocked(s.tx(2)))
}

// The run peeks at the recipient's code at block start; validation credits only a recipient that
// still has no code after the lower txs, else the tx reruns with the code executed.
func TestValidationCreditsOnlyCodelessRecipient(t *testing.T) {
	sender := accounts.InternAddress(common.HexToAddress("0xa0"))
	recipient := accounts.InternAddress(common.HexToAddress("0xd3"))
	chainSpec, _ := chainspec.ChainSpecByName(networkname.Mainnet)
	task := &exec.TxTask{
		BlockContext: &exec.BlockContext{
			Header: &types.Header{Number: *uint256.NewInt(1), GasLimit: 10_000_000},
			Config: chainSpec.Config,
			Txs:    valueTransfers([]accounts.Address{sender}, []accounts.Address{recipient}),
		},
	}
	reader := newMapStateReader()
	funded := accounts.NewAccount()
	funded.Balance = *uint256.NewInt(1_000_000)
	reader.accounts[sender] = &funded
	for name, codeHash := range map[string]accounts.CodeHash{"no_code": accounts.EmptyCodeHash, "code": accounts.InternCodeHash(common.Hash{1})} {
		t.Run(name, func(t *testing.T) {
			to := accounts.NewAccount()
			to.CodeHash = codeHash
			reader.accounts[recipient] = &to
			result := &execResult{TxResult: &exec.TxResult{TxOut: &state.WriteSet{}}}
			ws, _, err := chargeSenderAtValidation(task, result, state.Version{}, state.NewVersionMap(nil), reader)
			require.NoError(t, err)
			if codeHash.IsEmpty() {
				credit, ok := ws.GetBalance(recipient)
				require.True(t, ok)
				require.Equal(t, uint64(1), credit.Val.Uint64())
			} else {
				require.Nil(t, ws, "a recipient with code was credited without running it")
			}
		})
	}
	t.Run("balance_overflow", func(t *testing.T) {
		to := accounts.NewAccount()
		to.Balance.SetAllOne()
		reader.accounts[recipient] = &to
		result := &execResult{TxResult: &exec.TxResult{TxOut: &state.WriteSet{}}}
		ws, _, err := chargeSenderAtValidation(task, result, state.Version{}, state.NewVersionMap(nil), reader)
		require.NoError(t, err)
		require.Nil(t, ws, "a credit that wraps the balance skipped the empty-account cleanup of a full run")
	})
}

// The sender charge and the tip are merged into the worker's TxOut in place, so the
// recorded write-set stays the worker's set and carries the charge.
func TestSealedTxRecordsChargeInWorkerWriteSet(t *testing.T) {
	sender := accounts.InternAddress(common.HexToAddress("0xa0"))
	recipient := accounts.InternAddress(common.HexToAddress("0xd3"))
	other := accounts.InternAddress(common.HexToAddress("0xe4"))
	s := newDepsTest(t, valueTransfers([]accounts.Address{sender}, []accounts.Address{recipient}))
	s.deliverTx(-1, 0, state.ReadSet{})

	task := *s.be.tasks[s.tx(0)]
	task.Index = s.tx(0)
	txOut := &state.WriteSet{}
	txOut.SetStorage(other, accounts.InternKey(common.Hash{1}), &state.VersionedWrite[uint256.Int]{
		WriteHeader: state.WriteHeader{Address: other, Path: state.StoragePath, Key: accounts.InternKey(common.Hash{1}), Version: task.Version()},
		Val:         *uint256.NewInt(7),
	})
	s.be.selfLoopFlush(task.Version(), &exec.TxResult{TxOut: txOut}, nil)
	res := &exec.TxResult{TxTask: &task, TxOut: txOut, ExecutionResult: evmtypes.ExecutionResult{ReceiptGasUsed: 21000}}
	blockRes, err := s.be.nextResult(context.Background(), s.pe, res, s.roTx)
	require.NoError(t, err)
	require.Nil(t, blockRes)
	require.GreaterOrEqual(t, s.be.coinbaseFlushedUpTo, s.tx(0), "tx 0 was not sealed")

	recorded := s.be.blockIO.WriteSet(0)
	require.Same(t, txOut, recorded)
	require.Same(t, txOut, s.be.finalizedResults[s.tx(0)].TxOut)
	_, ok := recorded.GetStorage(other, accounts.InternKey(common.Hash{1}))
	require.True(t, ok)
	balance, ok := recorded.GetBalance(sender)
	require.True(t, ok)
	require.Less(t, balance.Val.Uint64(), uint64(1_000_000))
	nonce, ok := recorded.GetNonce(sender)
	require.True(t, ok)
	require.Equal(t, uint64(1), nonce.Val)
	credit, ok := recorded.GetBalance(recipient)
	require.True(t, ok)
	require.Equal(t, uint64(1_000_001), credit.Val.Uint64())
	v, _, ok := s.be.blockState.VersionMap.ReadBalance(sender, 1)
	require.True(t, ok)
	require.Equal(t, balance.Val, v)
}
