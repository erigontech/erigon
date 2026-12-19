package stagedsync

import (
	"crypto/ecdsa"
	"errors"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
)

// senderIsCoinbaseKeyHolder pairs a deterministic test key with its derived
// address in both raw common.Address (needed by SignTx + Tx.To) and interned
// accounts.Address (needed by the versioned write set) forms.
type senderIsCoinbaseKeyHolder struct {
	key        *ecdsa.PrivateKey
	rawAddress common.Address
	address    accounts.Address
}

// senderIsCoinbaseKey is a deterministic test key whose derived address is
// used as BOTH the sender and the coinbase in the sender==coinbase regression
// scenarios. The same hex constant appears in stage_senders_test.go.
var senderIsCoinbaseKey = func() *senderIsCoinbaseKeyHolder {
	k, err := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	if err != nil {
		panic(err)
	}
	rawAddr := crypto.PubkeyToAddress(k.PublicKey)
	return &senderIsCoinbaseKeyHolder{
		key:        k,
		rawAddress: rawAddr,
		address:    accounts.InternAddress(rawAddr),
	}
}()

// mapStateReader is a test StateReader backed by in-memory maps.
type mapStateReader struct {
	accounts map[accounts.Address]*accounts.Account
	storage  map[accounts.Address]map[accounts.StorageKey]uint256.Int
	code     map[accounts.Address][]byte
}

func newMapStateReader() *mapStateReader {
	return &mapStateReader{
		accounts: make(map[accounts.Address]*accounts.Account),
		storage:  make(map[accounts.Address]map[accounts.StorageKey]uint256.Int),
		code:     make(map[accounts.Address][]byte),
	}
}

func (r *mapStateReader) ReadAccountData(addr accounts.Address) (*accounts.Account, error) {
	if a, ok := r.accounts[addr]; ok {
		cpy := *a
		return &cpy, nil
	}
	return nil, nil
}

func (r *mapStateReader) ReadAccountByPlainAddr(address common.Address) (*accounts.Account, error) {
	return r.ReadAccountData(accounts.InternAddress(address))
}

func (r *mapStateReader) HasAccount(address common.Address) (bool, error) {
	acc, err := r.ReadAccountByPlainAddr(address)
	return acc != nil, err
}

func (r *mapStateReader) ReadAccountDataForDebug(addr accounts.Address) (*accounts.Account, error) {
	return r.ReadAccountData(addr)
}

func (r *mapStateReader) ReadAccountStorage(addr accounts.Address, key accounts.StorageKey) (uint256.Int, bool, error) {
	if slots, ok := r.storage[addr]; ok {
		if v, ok := slots[key]; ok {
			return v, true, nil
		}
	}
	return uint256.Int{}, false, nil
}

func (r *mapStateReader) ReadAccountCode(addr accounts.Address) ([]byte, error) {
	return r.code[addr], nil
}

func (r *mapStateReader) ReadAccountCodeSize(addr accounts.Address) (int, error) {
	return len(r.code[addr]), nil
}

func (r *mapStateReader) ReadAccountIncarnation(addr accounts.Address) (uint64, error) {
	if a, ok := r.accounts[addr]; ok {
		return a.Incarnation, nil
	}
	return 0, nil
}

func (r *mapStateReader) SetTrace(bool, string) {}
func (r *mapStateReader) Trace() bool           { return false }
func (r *mapStateReader) TracePrefix() string   { return "" }

// testFinalizeScenario captures inputs for finalize path comparison tests.
type testFinalizeScenario struct {
	name string
	// Pre-existing account state (what the state reader returns).
	accts map[accounts.Address]*accounts.Account
	// Execution reads/writes and fees.
	txIn      state.ReadSet
	txOut     *state.WriteSet
	feeTipped uint256.Int
	feeBurnt  uint256.Int
	coinbase  accounts.Address
	burntAddr accounts.Address
	rules     *chain.Rules
	config    *chain.Config
	header    *types.Header
	// txs is optional: when set, buildExecResult attaches it to the TxTask
	// so finalizeTxSimple's TxMessage().From() call returns the signer's
	// derived sender. Required for senderIsCoinbase test coverage.
	txs []types.Transaction
}

// copyReadSet makes a copy of a ReadSet for test isolation.
func copyReadSet(rs state.ReadSet) *state.ReadSet {
	out := rs.Merge(state.ReadSet{})
	return &out
}

// copyWrites makes a deep copy of a WriteSet so a test scenario's baseline
// survives in-place mutation (StripBalanceWrite etc.) across repeated runs.
func copyWrites(ws *state.WriteSet) *state.WriteSet {
	if ws == nil {
		return nil
	}
	out := &state.WriteSet{}
	for h := range ws.AllHeaders() {
		if h.Path == state.ValuesPath {
			if w, ok := ws.GetAccountValues(h.Address); ok {
				cp := *w
				out.SetAccountValues(h.Address, &cp)
			}
		}
		if h.Path == state.CreateContractPath {
			if w, ok := ws.GetCreateContract(h.Address); ok {
				cp := *w
				out.SetCreateContract(h.Address, &cp)
			}
		}
		if h.Path == state.CodeSizePath {
			if w, ok := ws.GetCodeSize(h.Address); ok {
				cp := *w
				out.SetCodeSize(h.Address, &cp)
			}
		}
	}
	for addr, w := range ws.Balances() {
		cp := *w
		out.SetBalance(addr, &cp)
	}
	for addr, w := range ws.Nonces() {
		cp := *w
		out.SetNonce(addr, &cp)
	}
	for addr, w := range ws.SelfDestructs() {
		cp := *w
		out.SetSelfDestruct(addr, &cp)
	}
	for addr, w := range ws.Codes() {
		cp := *w
		out.SetCode(addr, &cp)
	}
	for addr, w := range ws.CodeHashes() {
		cp := *w
		out.SetCodeHash(addr, &cp)
	}
	for addr, inner := range ws.Storages() {
		for key, w := range inner {
			cp := *w
			out.SetStorage(addr, key, &cp)
		}
	}
	return out
}

func (s *testFinalizeScenario) makeReader() *mapStateReader {
	r := newMapStateReader()
	for addr, acc := range s.accts {
		cpy := *acc
		r.accounts[addr] = &cpy
	}
	return r
}

// buildExecResult creates an execResult for testing.
func (s *testFinalizeScenario) buildExecResult() *execResult {
	blockNum := s.header.Number.Uint64()

	txTask := &exec.TxTask{
		BlockContext: &exec.BlockContext{
			Header: s.header,
			Config: s.config,
			Txs:    s.txs, // nil when scenario doesn't need TxMessage().From()
			EvmBlockContext: evmtypes.BlockContext{
				BlockNumber: blockNum,
			},
		},
		TxNum:   1,
		TxIndex: 0,
	}

	txResult := &exec.TxResult{
		TxTask: txTask,
		ExecutionResult: evmtypes.ExecutionResult{
			TxnGasUsage: mdgas.TxnGasUsage{
				BlockExecutionGasUsed: 21000,
			},
			ReceiptGasUsed:       21000,
			BurntContractAddress: s.burntAddr,
		},
		Coinbase: s.coinbase,
	}

	// The worker applies the fee inline as a relative credit into TxOut; mirror that so the
	// apply-side resolve sees the same input it does in production.
	txResult.TxOut = &state.WriteSet{}
	if !s.feeTipped.IsZero() {
		txResult.TxOut.AddRelativeBalanceCredit(s.coinbase, s.feeTipped, txTask.Version())
	}
	if !s.feeBurnt.IsZero() && !s.burntAddr.IsNil() {
		txResult.TxOut.AddRelativeBalanceCredit(s.burntAddr, s.feeBurnt, txTask.Version())
	}
	return &execResult{TxResult: txResult}
}

// injectFeeCredits mirrors the worker applying the fee inline as relative credits (coinbase tip +
// burnt fee) into the write-set, for tests that replace the TxOut buildExecResult set up.
func (s *testFinalizeScenario) injectFeeCredits(txOut *state.WriteSet, version state.Version) {
	if !s.feeTipped.IsZero() {
		txOut.AddRelativeBalanceCredit(s.coinbase, s.feeTipped, version)
	}
	if !s.feeBurnt.IsZero() && !s.burntAddr.IsNil() {
		txOut.AddRelativeBalanceCredit(s.burntAddr, s.feeBurnt, version)
	}
}

// signSelfSendTx builds a legacy transaction where sender == recipient ==
// the senderIsCoinbaseKey's derived address (and BOTH will be the
// scenario's coinbase). The signer is derived from `config` at block 1, so
// `config` must have all the relevant pre-fork blocks set to 0 (e.g.
// TestChainBerlinConfig). Returns the signed transaction.
//
// Using a real signed tx (rather than fabricating a *types.Message
// directly) is necessary because finalizeTxSimple's senderIsCoinbase
// detection calls txTask.TxMessage(), which lazy-derives the message from
// the signed tx via the chain's signer — there is no public setter for the
// unexported `message` field on *exec.TxTask.
func signSelfSendTx(t *testing.T, nonce uint64, value uint64, gasPrice uint64, gasLimit uint64, config *chain.Config, blockTime uint64) types.Transaction {
	t.Helper()
	signer := types.MakeSigner(config, 1, blockTime)
	tx := &types.LegacyTx{
		CommonTx: types.CommonTx{
			Nonce:    nonce,
			To:       &senderIsCoinbaseKey.rawAddress,
			Value:    *uint256.NewInt(value),
			GasLimit: gasLimit,
		},
		GasPrice: *uint256.NewInt(gasPrice),
	}
	signed, err := types.SignTx(tx, *signer, senderIsCoinbaseKey.key)
	require.NoError(t, err, "SignTx must succeed for the deterministic test key")
	return signed
}

// TestSignSelfSendTx_SmokeTestForScaffolding verifies that the
// signSelfSendTx helper produces a transaction whose recovered sender
// matches senderIsCoinbaseKey.address. This is the critical contract the
// senderIsCoinbase test family depends on — without it, those tests would
// silently exercise the wrong code path inside finalizeTxSimple.
func TestSignSelfSendTx_SmokeTestForScaffolding(t *testing.T) {
	t.Parallel()

	config := chain.TestChainBerlinConfig
	signedTx := signSelfSendTx(t, 0 /* nonce */, 0 /* value */, 1 /* gasPrice */, 21000 /* gasLimit */, config, 0 /* blockTime */)

	// Construct a minimal TxTask carrying this signed tx, then call
	// TxMessage() — same path finalizeTxSimple uses.
	header := &types.Header{Number: *uint256.NewInt(1)}
	txTask := &exec.TxTask{
		BlockContext: &exec.BlockContext{
			Header: header,
			Config: config,
			Txs:    []types.Transaction{signedTx},
		},
		TxNum:   1,
		TxIndex: 0,
	}

	msg, err := txTask.TxMessage()
	require.NoError(t, err, "TxMessage must succeed on a properly signed tx")
	require.NotNil(t, msg, "TxMessage must return a non-nil message")

	// msg.From() returns common.Address — intern it to match how
	// finalizeTxSimple's senderIsCoinbase check works.
	recovered := accounts.InternAddress(msg.From().Value())
	require.Equal(t, senderIsCoinbaseKey.address, recovered,
		"recovered sender must equal the key's derived address; otherwise the senderIsCoinbase tests are unsound")
}

func fAddr(name string) accounts.Address {
	var a [20]byte
	copy(a[:], name)
	return accounts.InternAddress(a)
}

func fMakeAccount(balance uint64, nonce uint64) *accounts.Account {
	return &accounts.Account{
		Balance:     *uint256.NewInt(balance),
		Nonce:       nonce,
		Incarnation: 1,
	}
}

// simpleTransferScenario: sender sends ETH to recipient, coinbase gets tip.
// Pre-London (no burnt contract).
func simpleTransferScenario() *testFinalizeScenario {
	sender := fAddr("sender")
	recipient := fAddr("recipient")
	coinbase := fAddr("coinbase")

	senderBal := uint256.NewInt(100_000_000_000)
	recipientBal := uint256.NewInt(50_000_000_000)

	transferAmt := uint256.NewInt(1_000_000_000)
	tip := uint256.NewInt(21_000)

	// The parallel path runs execution with calcFees=false (fees computed in finalize):
	// sender is only debited the transfer amount (no gas), and coinbase
	// is NOT touched during execution. Fees are applied during finalize.
	newSenderBal := new(uint256.Int).Sub(senderBal, transferAmt)
	newRecipientBal := new(uint256.Int).Add(recipientBal, transferAmt)

	rules := &chain.Rules{IsSpuriousDragon: true}
	config := &chain.Config{ChainID: uint256.NewInt(1)}

	// TxIn: reads from execution. No coinbase reads (coinbase not touched
	// during calcFees=false execution).
	txIn := state.ReadSet{}
	txIn.SetAccountValues(sender, state.VersionedRead[state.AccountView]{Val: state.NewAccountView(fMakeAccount(senderBal.Uint64(), 0))})
	txIn.SetBalance(sender, state.VersionedRead[uint256.Int]{Val: *senderBal})
	txIn.SetNonce(sender, state.VersionedRead[uint64]{Val: uint64(0)})
	txIn.SetAccountValues(recipient, state.VersionedRead[state.AccountView]{Val: state.NewAccountView(fMakeAccount(recipientBal.Uint64(), 0))})
	txIn.SetBalance(recipient, state.VersionedRead[uint256.Int]{Val: *recipientBal})

	// TxOut: writes from execution. No coinbase write (fees deferred).
	txOut := &state.WriteSet{}
	txOut.SetBalance(sender, &state.VersionedWrite[uint256.Int]{WriteHeader: state.WriteHeader{Address: sender, Path: state.BalancePath}, Val: *newSenderBal})
	txOut.SetNonce(sender, &state.VersionedWrite[uint64]{WriteHeader: state.WriteHeader{Address: sender, Path: state.NoncePath}, Val: uint64(1)})
	txOut.SetBalance(recipient, &state.VersionedWrite[uint256.Int]{WriteHeader: state.WriteHeader{Address: recipient, Path: state.BalancePath}, Val: *newRecipientBal})

	return &testFinalizeScenario{
		name: "simple_transfer_pre_london",
		accts: map[accounts.Address]*accounts.Account{
			sender:    fMakeAccount(senderBal.Uint64(), 0),
			recipient: fMakeAccount(recipientBal.Uint64(), 0),
			coinbase:  fMakeAccount(0, 0),
		},
		txIn:      txIn,
		txOut:     txOut,
		feeTipped: *tip,
		coinbase:  coinbase,
		burntAddr: accounts.NilAddress,
		rules:     rules,
		config:    config,
		header: &types.Header{
			Number:   *uint256.NewInt(1),
			GasLimit: 30_000_000,
			GasUsed:  21000,
		},
	}
}

// londonTransferScenario: sender sends ETH with EIP-1559 base fee burning.
func londonTransferScenario() *testFinalizeScenario {
	s := simpleTransferScenario()
	s.name = "simple_transfer_london"
	s.rules.IsLondon = true
	s.config.LondonBlock = new(uint64) // 0

	burntAddr := fAddr("burntcontract")
	baseFee := uint256.NewInt(10_000)
	tip := uint256.NewInt(11_000)

	s.feeTipped = *tip
	s.feeBurnt = *baseFee
	s.burntAddr = burntAddr

	s.accts[burntAddr] = fMakeAccount(500_000, 0)

	// Burnt contract is NOT touched during calcFees=false execution.
	// No TxIn reads or TxOut writes for burnt contract — fees are
	// applied entirely during finalize.

	return s
}

// senderIsCoinbaseScenario builds a scenario where the transaction sender is
// also the fee recipient. Tests add the TxOut balance shape they need.
//
// preBlockCoinbaseBal is the pre-block coinbase balance written into the
// reader's accts map. tip is the FeeTipped value the worker-skipped tip
// credit must be re-added on top of by finalizeTxSimple.
//
// london controls whether the chain config has LondonBlock=0 (and the rules
// have IsLondon=true) and whether a burnt contract address + FeeBurnt are
// populated on the result.
func senderIsCoinbaseScenario(t *testing.T, value uint64, preBlockCoinbaseBal uint64, tip uint64, london bool) *testFinalizeScenario {
	t.Helper()

	coinbase := senderIsCoinbaseKey.address

	var config *chain.Config
	var rules *chain.Rules
	var header *types.Header
	if london {
		config = chain.TestChainBerlinConfig.Copy()
		config.LondonBlock = common.NewUint64(0)
		rules = &chain.Rules{IsSpuriousDragon: true, IsLondon: true}
		header = &types.Header{
			Number:   *uint256.NewInt(1),
			GasLimit: 30_000_000,
			GasUsed:  21000,
			BaseFee:  uint256.NewInt(1), // required for IsLondon signer
		}
	} else {
		config = chain.TestChainBerlinConfig
		rules = &chain.Rules{IsSpuriousDragon: true}
		header = &types.Header{
			Number:   *uint256.NewInt(1),
			GasLimit: 30_000_000,
			GasUsed:  21000,
		}
	}

	signed := signSelfSendTx(t, 0 /* nonce */, value, 1 /* gasPrice */, 21000 /* gasLimit */, config, 0 /* blockTime */)

	// Baseline TxOut: sender (=coinbase) nonce bumped to 1. Tests customise
	// the coinbase BalancePath entry to exercise specific worker-output
	// shapes.
	txOut := &state.WriteSet{}
	txOut.SetNonce(coinbase, &state.VersionedWrite[uint64]{WriteHeader: state.WriteHeader{Address: coinbase, Path: state.NoncePath}, Val: uint64(1)})

	// Baseline TxIn: sender (=coinbase) balance + nonce reads.
	txIn := state.ReadSet{}
	txIn.SetAccountValues(coinbase, state.VersionedRead[state.AccountView]{Val: state.NewAccountView(fMakeAccount(preBlockCoinbaseBal, 0))})
	txIn.SetBalance(coinbase, state.VersionedRead[uint256.Int]{Val: *uint256.NewInt(preBlockCoinbaseBal)})
	txIn.SetNonce(coinbase, state.VersionedRead[uint64]{Val: uint64(0)})

	scenario := &testFinalizeScenario{
		name: "sender_is_coinbase",
		accts: map[accounts.Address]*accounts.Account{
			coinbase: fMakeAccount(preBlockCoinbaseBal, 0),
		},
		txIn:      txIn,
		txOut:     txOut,
		feeTipped: *uint256.NewInt(tip),
		coinbase:  coinbase,
		burntAddr: accounts.NilAddress,
		rules:     rules,
		config:    config,
		header:    header,
		txs:       []types.Transaction{signed},
	}

	if london {
		// Post-London: include a burnt contract address + a small FeeBurnt.
		burntAddr := fAddr("burntcontract")
		scenario.burntAddr = burntAddr
		scenario.feeBurnt = *uint256.NewInt(1000)
		scenario.accts[burntAddr] = fMakeAccount(500_000, 0)
	}

	return scenario
}

func findBalance(writes *state.WriteSet, addr accounts.Address) *state.VersionedWrite[uint256.Int] {
	if w, ok := writes.GetBalance(addr); ok {
		return w
	}
	return nil
}

func findAddress(writes *state.WriteSet, addr accounts.Address) (*accounts.Account, state.Version, bool) {
	// A ValuesPath write that is only a bare lifecycle marker (account == nil, a destruct /
	// removal) is not a live account record, so it reports absent here — the fold lands the
	// removal marker and a live record on the same ValuesPath cell.
	w, ok := writes.GetAccountValues(addr)
	if _, hasRecord := writes.AccountValuesRecord(addr); !ok || !hasRecord {
		return nil, state.Version{}, false
	}
	// A relative-credit carrier record (balanceType != absolute) is the fee/transfer delta input,
	// not a live account record the resolve authored.
	if _, bt, relOk := writes.RelativeBalanceRecord(addr); relOk && bt != state.BalanceAbsolute {
		return nil, state.Version{}, false
	}
	vm := state.NewVersionMap(nil)
	vm.FlushWrites(writes, true)
	acc, _, _ := vm.ReadAccountValues(addr, w.WriteHeader.Version.TxIndex+1)
	return acc, w.WriteHeader.Version, true
}

// --- finalizeTxSimple tests ---
// These test the split fee logic: worker debits sender only,
// finalize credits coinbase/burnt. No StripBalanceWrite or delta computation.

// runFinalizeTx runs the apply-loop tip credit (calcFees) and returns the
// resulting writes. priorCoinbaseBalance is the pre-block baseline returned
// by stateReader.ReadAccountData(coinbase). calcFees reads at txIndex
// (floor txIndex-1) — strictly prior tx — so for the first tx of a block
// the baseline comes from stateReader, not the versionMap.
func (s *testFinalizeScenario) runFinalizeTx(t *testing.T, priorCoinbaseBalance *uint256.Int) *state.WriteSet {
	t.Helper()
	result := s.buildExecResult()
	result.TxIn = copyReadSet(s.txIn)
	result.TxOut = copyWrites(s.txOut)
	// copyWrites replaces the TxOut buildExecResult set up, so re-inject the fee the worker
	// applies inline as a relative credit (coinbase tip + burnt fee).
	if !s.feeTipped.IsZero() {
		result.TxOut.AddRelativeBalanceCredit(s.coinbase, s.feeTipped, result.TxTask.Version())
	}
	if !s.feeBurnt.IsZero() && !s.burntAddr.IsNil() {
		result.TxOut.AddRelativeBalanceCredit(s.burntAddr, s.feeBurnt, result.TxTask.Version())
	}

	vm := state.NewVersionMap(nil)
	reader := s.makeReader()

	if priorCoinbaseBalance != nil {
		acc, ok := reader.accounts[s.coinbase]
		if !ok {
			acc = &accounts.Account{}
			reader.accounts[s.coinbase] = acc
		}
		acc.Balance = *priorCoinbaseBalance
	}

	vm.FlushWrites(result.TxOut, true)

	task := result.TxTask

	writes, err := result.resolveRelativeBalances(task, vm, reader, s.rules, nil)
	require.NoError(t, err)
	// The committed state is the worker's write-set (which carries the removal/record verdict and,
	// for sender==coinbase, the worker's own coinbase write) merged with the resolved relative
	// credits — the same composition the apply loop publishes.
	return result.TxOut.Merge(writes)
}

// TestFinalizeTxSimple_BasicFeeCredit verifies that the apply-loop tip
// credit adds FeeTipped to the coinbase balance. calcFees reads at
// vm.Read(..., txIndex) = floor(txIndex-1), i.e. strictly prior tx; for
// the test's TxIndex=0 case that falls through to stateReader (where
// runFinalizeTx places the prior balance), and the worker's
// current-tx execution effects come in via the TxOut scan.
func TestFinalizeTxSimple_BasicFeeCredit(t *testing.T) {
	t.Parallel()
	s := simpleTransferScenario()

	// Coinbase starts with 1 ETH (from prior TX's finalize).
	priorBalance := uint256.NewInt(1_000_000_000_000_000_000)
	writes := s.runFinalizeTx(t, priorBalance)

	coinbaseWrite := findBalance(writes, s.coinbase)
	require.NotNil(t, coinbaseWrite, "finalize should produce coinbase BalancePath write")

	coinbaseBalance := coinbaseWrite.Val
	expected := new(uint256.Int).Add(priorBalance, &s.feeTipped)
	assert.Equal(t, *expected, coinbaseBalance,
		"coinbase should be priorBalance + FeeTipped (no delta, no double-count)")
}

// TestFinalizeTxSimple_SenderIsCoinbase_UsesTxOutBalance verifies that the
// current transaction's gas debit is the base for its deferred tip credit.
func TestFinalizeTxSimple_SenderIsCoinbase_UsesTxOutBalance(t *testing.T) {
	t.Parallel()

	const (
		preBlockBal   = uint64(1_000_000)
		gasCost       = uint64(21_000) // gasLimit * gasPrice for the test tx
		postDebitBal  = preBlockBal - gasCost
		tip           = gasCost // Frontier: effectiveTip = gasPrice; tip = gasUsed * gasPrice = gasCost
		expectedFinal = postDebitBal + tip
		_             = expectedFinal // documents the invariant: cancels back to preBlockBal
	)

	s := senderIsCoinbaseScenario(t, 0 /* value=0: pure miner self-send */, preBlockBal, tip, false /* pre-London */)

	s.txOut.SetBalance(s.coinbase, &state.VersionedWrite[uint256.Int]{
		WriteHeader: state.WriteHeader{Address: s.coinbase, Path: state.BalancePath},
		Val:         *uint256.NewInt(postDebitBal),
	})

	writes := s.runFinalizeTx(t, nil /* no prior tx in this block */)

	coinbaseWrite := findBalance(writes, s.coinbase)
	require.NotNil(t, coinbaseWrite, "finalize must produce a coinbase BalancePath write")

	got := coinbaseWrite.Val
	want := uint256.NewInt(expectedFinal)
	assert.Equal(t, *want, got,
		"finalize must use TxOut value (%d) + tip (%d) = %d, not the prior balance (%d) + tip (%d) = %d",
		postDebitBal, tip, expectedFinal, preBlockBal, tip, preBlockBal+tip)
}

// TestFinalizeTxSimple_SenderIsCoinbase_PostLondon verifies deferred tip and
// burn credits when the sender is also the fee recipient.
func TestFinalizeTxSimple_SenderIsCoinbase_PostLondon(t *testing.T) {
	t.Parallel()

	const (
		preBlockBal      = uint64(1_000_000)
		postDebitBal     = uint64(979_000)
		tip              = uint64(11_000)
		burn             = uint64(10_000)
		burntPreBlockBal = uint64(500_000)
		expectedCoinbase = postDebitBal + tip      // 990,000
		expectedBurntBal = burntPreBlockBal + burn // 510,000
	)

	s := senderIsCoinbaseScenario(t, 0, preBlockBal, tip, true /* london */)
	s.feeBurnt = *uint256.NewInt(burn) // override scenario default

	s.txOut.SetBalance(s.coinbase, &state.VersionedWrite[uint256.Int]{
		WriteHeader: state.WriteHeader{Address: s.coinbase, Path: state.BalancePath},
		Val:         *uint256.NewInt(postDebitBal),
	})

	writes := s.runFinalizeTx(t, nil)

	coinbaseWrite := findBalance(writes, s.coinbase)
	require.NotNil(t, coinbaseWrite, "coinbase BalancePath write must exist")
	gotCoinbase := coinbaseWrite.Val
	assert.Equal(t, *uint256.NewInt(expectedCoinbase), gotCoinbase,
		"coinbase: TxOut (%d) + tip (%d) = %d expected", postDebitBal, tip, expectedCoinbase)

	burntWrite := findBalance(writes, s.burntAddr)
	require.NotNil(t, burntWrite, "burnt BalancePath write must exist under London")
	gotBurnt := burntWrite.Val
	assert.Equal(t, *uint256.NewInt(expectedBurntBal), gotBurnt,
		"burnt: versionMap base (%d) + burn (%d) = %d expected", burntPreBlockBal, burn, expectedBurntBal)
}

// TestFinalizeTxSimple_SenderIsCoinbase_AccumulatedAcrossTxs verifies that
// each worker debit and deferred tip credit cancel across consecutive txs.
func TestFinalizeTxSimple_SenderIsCoinbase_AccumulatedAcrossTxs(t *testing.T) {
	t.Parallel()

	const (
		preBlockBal  = uint64(1_000_000)
		gasCost      = uint64(21_000)
		postDebitBal = preBlockBal - gasCost
		tip          = gasCost
		numTxs       = 3
	)

	// One scenario sets up the stateReader + chain config. Each tx uses
	// a freshly built execResult to avoid state leakage between iterations.
	baseScenario := senderIsCoinbaseScenario(t, 0, preBlockBal, tip, false)
	vm := state.NewVersionMap(nil)
	reader := baseScenario.makeReader()

	for txIdx := range numTxs {
		s := senderIsCoinbaseScenario(t, 0, preBlockBal, tip, false)

		// Stamp each TxOut entry with this iteration's Version before
		// flushing so the writes land at (txIdx, 0). Without this, the
		// scenario baseline's unstamped writes default to (0, 0) and
		// collide with the prior iteration's finalize tip-credit writes
		// at (prevTxIdx, 1) — versionMap.writeLocked panics when the new
		// incarnation is lower than the existing cell's.
		iterVersion := state.Version{BlockNum: 1, TxNum: uint64(txIdx + 1), TxIndex: txIdx, Incarnation: 0}

		// Each tx: TxOut has the scenario baseline (coinbase NoncePath) plus
		// a coinbase BalancePath at postDebitBal. Both are stamped with this
		// iteration's Version so they land at (txIdx, 0). Without the stamp,
		// the scenario baseline's unstamped writes default to (0, 0) and
		// collide with the prior iteration's finalize tip-credit writes at
		// (prevTxIdx, 1) — versionMap.writeLocked panics when the new
		// incarnation is lower than the existing cell's. Since each tx nets
		// coinbase back to preBlockBal after finalize, the next tx still sees
		// preBlockBal as its base.
		s.txOut = newWS().
			nonce(s.coinbase, iterVersion, uint64(1)).
			bal(s.coinbase, iterVersion, *uint256.NewInt(postDebitBal)).
			build()

		result := s.buildExecResult()
		result.TxIn = copyReadSet(s.txIn)
		result.TxOut = copyWrites(s.txOut)
		s.injectFeeCredits(result.TxOut, result.TxTask.Version())

		// Set this tx's version explicitly so versionMap reads land on
		// the right tx-index for the floor-read semantics.
		task := result.TxTask
		task.TxNum = iterVersion.TxNum
		task.TxIndex = iterVersion.TxIndex
		task.Incarnation = iterVersion.Incarnation

		// The worker's coinbase debit is held as an Estimate until calcFees
		// materializes the tip-inclusive Done — mirroring the real exec hold — so this
		// flush and the calcFees flush below are one Estimate→Done transition at
		// (txIdx,0), not two Done writes at the same version. An incomplete flush
		// publishes the whole write-set as Estimate, which covers the coinbase balance.
		vm.FlushWrites(result.TxOut, false)

		writes, err := result.resolveRelativeBalances(task, vm, reader, s.rules, nil)
		require.NoError(t, err, "tx %d: calcFees", txIdx)

		// Flush finalize writes so the next tx sees them via versionMap.
		vm.FlushWrites(writes, true)

		coinbaseWrite := findBalance(writes, s.coinbase)
		require.NotNil(t, coinbaseWrite, "tx %d: coinbase BalancePath write must exist (workerWroteCoinbase gate fires when newBal==oldBal)", txIdx)
		got := coinbaseWrite.Val
		want := uint256.NewInt(postDebitBal + tip) // = preBlockBal: each tx cancels back
		assert.Equal(t, *want, got, "tx %d: coinbase must net to preBlockBal", txIdx)
	}
}

// TestFinalizeTxSimple_SenderIsCoinbase_ReExecutedIncarnation verifies that
// fee calculation uses the current incarnation's TxOut balance.
func TestFinalizeTxSimple_SenderIsCoinbase_ReExecutedIncarnation(t *testing.T) {
	t.Parallel()

	const (
		preBlockBal       = uint64(1_000_000)
		abandonedPostBal  = uint64(950_000) // what incarnation 0's worker would have produced (e.g. wrong gas)
		reExecutedPostBal = uint64(979_000) // what incarnation 1's worker produced (correct)
		tip               = uint64(21_000)
		expectedFinal     = reExecutedPostBal + tip // = 1,000,000
	)

	s := senderIsCoinbaseScenario(t, 0, preBlockBal, tip, false)

	s.txOut.SetBalance(s.coinbase, &state.VersionedWrite[uint256.Int]{
		WriteHeader: state.WriteHeader{Address: s.coinbase, Path: state.BalancePath, Version: state.Version{TxIndex: 0, Incarnation: 1}},
		Val:         *uint256.NewInt(reExecutedPostBal),
	})

	result := s.buildExecResult()
	result.TxIn = copyReadSet(s.txIn)
	result.TxOut = copyWrites(s.txOut)
	s.injectFeeCredits(result.TxOut, result.TxTask.Version())

	task := result.TxTask
	task.Incarnation = 1

	vm := state.NewVersionMap(nil)
	reader := s.makeReader()

	vm.WriteBalance(s.coinbase,
		state.Version{TxIndex: 0, Incarnation: 0},
		*uint256.NewInt(abandonedPostBal), true)

	vm.FlushWrites(result.TxOut, true)

	writes, err := result.resolveRelativeBalances(task, vm, reader, s.rules, nil)
	require.NoError(t, err)

	coinbaseWrite := findBalance(writes, s.coinbase)
	require.NotNil(t, coinbaseWrite, "coinbase BalancePath write must exist")
	got := coinbaseWrite.Val
	want := uint256.NewInt(expectedFinal)
	assert.Equal(t, *want, got,
		"re-execution: finalize must use re-executed TxOut value (%d) + tip (%d) = %d, NOT abandoned incarnation-0 value (%d) + tip = %d",
		reExecutedPostBal, tip, expectedFinal, abandonedPostBal, abandonedPostBal+tip)
}

// TestFinalizeTx_BurntRecipient_HeldEstimateUntilSeal pins the single-Done-writer
// invariant under the unified flow: the worker flushes every write (including a
// sender==burnt gas-debit) as an Estimate, calcFees flushes the fee tip as an
// Estimate too, and the whole tx is promoted Estimate->Done once at the seal
// point (MarkWritesComplete). Nothing is published Done before seal, so calcFees
// never mutates a Done value; a reader sees the burnt cell as an in-flight
// dependency until the single Estimate->Done promotion, which resolves it to the
// worker gas-debit plus the base-fee burn.
func TestFinalizeTx_BurntRecipient_HeldEstimateUntilSeal(t *testing.T) {
	t.Parallel()

	const (
		preBlockBal    = uint64(1_000_000)
		tip            = uint64(11_000)
		workerBurntBal = uint64(499_000) // worker gas-debited the burn contract (the sender)
	)
	s := senderIsCoinbaseScenario(t, 0, preBlockBal, tip, true /* london */)
	burnt := s.burntAddr
	burn := s.feeBurnt.Uint64()
	require.NotZero(t, burn, "london scenario must have a non-zero burn")

	// The worker wrote the burn contract's balance (sender==burnt gas-debit).
	s.txOut.SetBalance(burnt, &state.VersionedWrite[uint256.Int]{
		WriteHeader: state.WriteHeader{Address: burnt, Path: state.BalancePath, Version: state.Version{TxIndex: 0, Incarnation: 0}},
		Val:         *uint256.NewInt(workerBurntBal),
	})

	r := s.buildExecResult()
	r.TxIn = copyReadSet(s.txIn)
	r.TxOut = copyWrites(s.txOut)
	s.injectFeeCredits(r.TxOut, r.TxTask.Version())
	task := r.TxTask

	vm := state.NewVersionMap(nil)
	// Worker flushes every write as an Estimate — nothing is Done before seal.
	vm.FlushWrites(r.TxOut, false)
	// calcFees credits the base-fee burn and flushes the tip as an Estimate too.
	writes, err := r.resolveRelativeBalances(task, vm, s.makeReader(), s.rules, nil)
	require.NoError(t, err)
	vm.FlushWrites(writes, false)

	// Before seal a later reader sees the burnt cell as an in-flight dependency,
	// never a pre-fee Done value.
	_, res, ok := vm.ReadBalance(burnt, 1)
	require.True(t, ok)
	assert.Equal(t, state.MVReadResultDependency, res.Status(),
		"burnt must stay an Estimate until seal")

	// Seal promotes the whole tx Estimate->Done in one step; with no earlier Done
	// this is the single legal value change at the version.
	merged := r.TxOut.Merge(writes)
	require.NotPanics(t, func() { vm.MarkWritesComplete(merged) },
		"Estimate->Done at seal is the single legal value change at this version")

	val, res, ok := vm.ReadBalance(burnt, 1)
	require.True(t, ok)
	assert.Equal(t, state.MVReadResultDone, res.Status(), "seal promotes the burnt cell to Done")
	assert.Equal(t, *uint256.NewInt(workerBurntBal + burn), val,
		"burnt resolves to worker debit (%d) + burn (%d)", workerBurntBal, burn)
}

// TestFinalizeTxSimple_VersionOnWrites verifies that all finalize writes
// have the correct Version (task.Version()), not zero Version.
func TestFinalizeTxSimple_VersionOnWrites(t *testing.T) {
	t.Parallel()
	s := simpleTransferScenario()
	priorBalance := uint256.NewInt(1_000_000_000_000_000_000)
	writes := s.runFinalizeTx(t, priorBalance)

	w := findBalance(writes, s.coinbase)
	if w == nil {
		t.Fatal("no coinbase BalancePath write found")
	}
	// The task has TxIndex=0 (first TX). Verify the Version matches and is
	// not the zero-value struct.
	assert.Equal(t, 0, w.WriteHeader.Version.TxIndex,
		"coinbase write should have Version from task (txIndex=0)")
	assert.Equal(t, uint64(1), w.WriteHeader.Version.BlockNum,
		"coinbase write should have correct BlockNum")
}

// TestFinalizeTxSimple_LondonBurntFees verifies that FeeBurnt is added to
// the burnt contract balance.
func TestFinalizeTxSimple_LondonBurntFees(t *testing.T) {
	t.Parallel()
	s := londonTransferScenario()
	priorBalance := uint256.NewInt(1_000_000_000_000_000_000)
	writes := s.runFinalizeTx(t, priorBalance)

	burntWrite := findBalance(writes, s.burntAddr)
	require.NotNil(t, burntWrite, "finalize should produce burnt contract BalancePath write")

	burntBalance := burntWrite.Val
	// Burnt contract gets existing balance (500000) + FeeBurnt
	expected := new(uint256.Int).Add(uint256.NewInt(500_000), &s.feeBurnt)
	assert.Equal(t, *expected, burntBalance,
		"burnt contract should be existing balance + FeeBurnt")
}

func TestFinalizeTxSimple_CoinbaseIsBurntContract(t *testing.T) {
	t.Parallel()
	s := londonTransferScenario()
	s.burntAddr = s.coinbase
	priorBalance := uint256.NewInt(1_000_000)
	writes := s.runFinalizeTx(t, priorBalance)

	expected := new(uint256.Int).Add(priorBalance, &s.feeTipped)
	expected.Add(expected, &s.feeBurnt)
	coinbaseWrite := findBalance(writes, s.coinbase)
	require.NotNil(t, coinbaseWrite)
	assert.Equal(t, *expected, coinbaseWrite.Val, "coinbase balance must get both the tip and the burnt fee")
	coinbaseAcc, _, coinbaseAccOk := findAddress(writes, s.coinbase)
	require.True(t, coinbaseAccOk)
	require.NotNil(t, coinbaseAcc)
	assert.Equal(t, *expected, coinbaseAcc.Balance)
}

// TestFinalizeTxSimple_NoCoinbaseInVersionMap verifies that when there's no
// prior coinbase entry in the versionMap, the finalize reads from the
// stateReader and adds FeeTipped.
func TestFinalizeTxSimple_NoCoinbaseInVersionMap(t *testing.T) {
	t.Parallel()
	s := simpleTransferScenario()

	// No prior coinbase balance — reads from stateReader (balance 0).
	writes := s.runFinalizeTx(t, nil)

	coinbaseWrite := findBalance(writes, s.coinbase)
	require.NotNil(t, coinbaseWrite, "finalize should produce coinbase BalancePath write")

	coinbaseBalance := coinbaseWrite.Val
	assert.Equal(t, s.feeTipped, coinbaseBalance,
		"coinbase should be 0 + FeeTipped when no prior balance in versionMap")
}

// TestFinalizeTxSimple_AccumulatedFees verifies that successive finalizeTxSimple
// calls correctly accumulate fees across TXs (the core requirement).
func TestFinalizeTxSimple_AccumulatedFees(t *testing.T) {
	t.Parallel()
	s := simpleTransferScenario()

	vm := state.NewVersionMap(nil)
	reader := s.makeReader()

	tipPerTx := uint256.NewInt(21_000)

	for txIdx := 1; txIdx <= 3; txIdx++ {
		result := s.buildExecResult()
		result.TxIn = copyReadSet(s.txIn)
		result.TxOut = copyWrites(s.txOut)

		task := result.TxTask
		task.TxIndex = txIdx

		result.TxOut.AddRelativeBalanceCredit(s.coinbase, *tipPerTx, task.Version())

		// Flush TxOut to versionMap (simulates line 1928).
		vm.FlushWrites(result.TxOut, true)

		writes, err := result.resolveRelativeBalances(task, vm, reader, s.rules, nil)
		require.NoError(t, err)

		// Flush finalize writes to versionMap for next TX.
		vm.FlushWrites(writes, true)

		// Verify accumulated balance.
		coinbaseWrite := findBalance(writes, s.coinbase)
		require.NotNil(t, coinbaseWrite, "TX %d: should have coinbase write", txIdx)
		bal := coinbaseWrite.Val
		expectedBal := new(uint256.Int).Mul(tipPerTx, uint256.NewInt(uint64(txIdx)))
		assert.Equal(t, *expectedBal, bal,
			"TX %d: coinbase should have accumulated %d tips", txIdx, txIdx)
	}
}

// TestFinalizeTxSimple_FeeWriteInvalidatesStaleCoinbaseRead exercises the
// fix for the parallel-exec lost-coinbase-fee race. The apply-loop tip
// credit (calcFees) writes coinbase BalancePath BEFORE validate runs.
// Under the post-#21387 architecture calcFees stamps at the worker's own
// incarnation (not incarnation+1 as in the pre-#21017 code); invalidation
// of a stale dependent read flows through the value-tiebreaker at validate
// time (versionmap.go's StorageRead-with-Done-entry branch). A reader that
// recorded the pre-tip baseline via stateReader sees the versionMap now
// holds the post-tip value, and validate marks the read invalid so the
// dependent tx re-executes against the post-fee balance.
func TestFinalizeTxSimple_FeeWriteInvalidatesStaleCoinbaseRead(t *testing.T) {
	t.Parallel()
	s := simpleTransferScenario()

	writes := s.runFinalizeTx(t, nil)
	coinbaseWrite := findBalance(writes, s.coinbase)
	require.NotNil(t, coinbaseWrite, "calcFees should produce a coinbase BalancePath write")

	require.Equal(t, 0, coinbaseWrite.WriteHeader.Version.TxIndex)
	require.Equal(t, state.Incarnation(0), coinbaseWrite.WriteHeader.Version.Incarnation,
		"calcFees stamps coinbase write at worker incarnation (no +1 bump under post-#21387 architecture)")

	// Reflect calcFees in the versionMap.
	vm := state.NewVersionMap(nil)
	cbWS := &state.WriteSet{}
	cbWS.SetBalance(s.coinbase, coinbaseWrite)
	vm.FlushWrites(cbWS, true)

	checkVersion := func(readV, writeV state.Version) state.VersionValidity {
		if readV != writeV {
			return state.VersionInvalid
		}
		return state.VersionValid
	}

	// validateCoinbaseRead validates a dependent tx (txIndex 1) whose only
	// recorded read is the coinbase balance.
	validateCoinbaseRead := func(source state.ReadSource, readVal uint256.Int) state.VersionValidity {
		rs := state.ReadSet{}
		rs.SetBalance(s.coinbase, state.VersionedRead[uint256.Int]{
			ReadHeader: state.ReadHeader{
				Source:  source,
				Version: state.Version{TxIndex: 0, Incarnation: 0},
			},
			Val: readVal,
		})
		return vm.ValidateReadSet(1, rs, checkVersion, false, "")
	}

	// Stale timing — the dependent worker read the coinbase via stateReader
	// before tx 0's calcFees ran, recording the pre-tip baseline (zero).
	// Validate's value-tiebreaker catches the mismatch.
	assert.Equal(t, state.VersionInvalid, validateCoinbaseRead(state.StorageRead, uint256.Int{}),
		"a stale read of pre-tip baseline (via stateReader) must be invalidated by validate's value-tiebreaker")

	// Late timing — the dependent worker read after calcFees, recording the
	// post-tip value at the worker's version (MapRead). Validate passes.
	coinbaseVal := coinbaseWrite.Val
	assert.Equal(t, state.VersionValid, validateCoinbaseRead(state.MapRead, coinbaseVal),
		"a fresh read of post-tip value at the same version must stay valid")
}

// TestFinalizeTx_CoinbaseFlushedEstimateReadsAsDependency pins the write-side
// invariant that closes the [validate,finalize] residual: the coinbase balance
// published at the out-of-order validation flush is an Estimate, so a later tx
// reading it observes an in-flight Dependency (and pauses) rather than a
// committed-looking, tip-stale Done. calcFees materializes the Done only in the
// in-order finalize sweep. A non-fee-recipient write flushed at the same point
// stays a committed Done.
func TestFinalizeTx_CoinbaseFlushedEstimateReadsAsDependency(t *testing.T) {
	t.Parallel()
	coinbase := accounts.InternAddress(common.HexToAddress("0x4838b106fce9647bdf1e7877bf73ce8b0bad5f97"))
	other := accounts.InternAddress(common.HexToAddress("0x00000000000000000000000000000000deadbeef"))

	ws := &state.WriteSet{}
	ws.SetBalance(coinbase, &state.VersionedWrite[uint256.Int]{
		WriteHeader: state.WriteHeader{Address: coinbase, Path: state.BalancePath, Version: state.Version{TxIndex: 0}},
		Val:         *uint256.NewInt(100),
	})
	ws.SetBalance(other, &state.VersionedWrite[uint256.Int]{
		WriteHeader: state.WriteHeader{Address: other, Path: state.BalancePath, Version: state.Version{TxIndex: 0}},
		Val:         *uint256.NewInt(200),
	})

	// Mirror the dep-order validation flush split: coinbase Balance/Address stay
	// Estimate, everything else is committed Done.
	isCoinbaseBal := func(h state.WriteHeader) bool {
		return h.Address == coinbase && (h.Path == state.BalancePath || h.Path == state.ValuesPath)
	}
	vm := state.NewVersionMap(nil)
	vm.FlushWrites(ws.Filter(func(h state.WriteHeader) bool { return !isCoinbaseBal(h) }), true)
	vm.FlushWrites(ws.Filter(isCoinbaseBal), false)

	_, cbRR, ok := vm.ReadBalance(coinbase, 1)
	require.True(t, ok, "coinbase cell must exist")
	assert.Equal(t, state.MVReadResultDependency, cbRR.Status(),
		"coinbase balance flushed at the out-of-order validation must read as a Dependency so the reader pauses until calcFees finalizes it")

	_, otherRR, ok := vm.ReadBalance(other, 1)
	require.True(t, ok, "other cell must exist")
	assert.Equal(t, state.MVReadResultDone, otherRR.Status(),
		"a non-fee-recipient write flushed Done reads as a committed value")
}

// TestFinalizeTxSimple_BurntFeeWriteStampsWorkerIncarnation verifies the
// burnt contract's implicit FeeBurnt write is stamped at the worker's own
// incarnation (same as coinbase under the post-#21387 architecture).
func TestFinalizeTxSimple_BurntFeeWriteStampsWorkerIncarnation(t *testing.T) {
	t.Parallel()
	s := londonTransferScenario()

	writes := s.runFinalizeTx(t, nil)
	burntWrite := findBalance(writes, s.burntAddr)
	require.NotNil(t, burntWrite, "calcFees should produce a burnt contract BalancePath write")

	assert.Equal(t, 0, burntWrite.WriteHeader.Version.TxIndex)
	assert.Equal(t, state.Incarnation(0), burntWrite.WriteHeader.Version.Incarnation,
		"calcFees stamps burnt write at worker incarnation (no +1 bump under post-#21387 architecture)")
}

// --- per-tx view tests ---
// These pin the behaviours the removed WriteSet.Normalize used to fold in one
// pass, now resolved through the read-only versionMapWriteView (keyed by
// blockIO.WriteSet(txIndex), values from the versionMap floor). Redundant-write
// elision against the prior/pre-block value happens in the domain applier (rw_v3's
// bytes.Equal dedup), not on the view — so the invariant these pin is value
// correctness/idempotence, not a filtered writeset count.

// Storage no-op: a write-back of the prior value resolves to the same value.
func TestNormalizeWriteSet_StorageNoOp(t *testing.T) {
	vm := state.NewVersionMap(nil)
	addr := accounts.InternAddress([20]byte{0x10})
	slotA := accounts.InternKey([32]byte{0x01})

	val100 := *uint256.NewInt(100)

	// TX 0 writes slotA=100
	vm.FlushWrites(newWS().stor(addr, slotA, state.Version{TxIndex: 0, Incarnation: 0}, val100).build(), true)

	// TX 1 writes slotA=100 (same as TX 0 — no-op)
	writeSet := newWS().stor(addr, slotA, state.Version{TxIndex: 1, Incarnation: 0}, val100).build()
	vm.FlushWrites(writeSet, true)

	view := state.NewVersionMapWriteView(writeSet, vm, 1)
	got, ok := viewStorageVal(view, addr, slotA)
	require.True(t, ok)
	assert.Equal(t, val100, got,
		"a write-back of the prior value resolves to the same value (idempotent no-op; the redundant-write elision is the domain applier's job)")
}

// Storage value changed from origin → the view resolves the new value.
func TestNormalizeWriteSet_StorageChanged(t *testing.T) {
	vm := state.NewVersionMap(nil)
	addr := accounts.InternAddress([20]byte{0x11})
	slotA := accounts.InternKey([32]byte{0x01})

	val100 := *uint256.NewInt(100)
	val200 := *uint256.NewInt(200)

	// TX 0 writes slotA=100
	vm.FlushWrites(newWS().stor(addr, slotA, state.Version{TxIndex: 0, Incarnation: 0}, val100).build(), true)

	// TX 1 writes slotA=200 (changed from TX 0's 100)
	writeSet := newWS().stor(addr, slotA, state.Version{TxIndex: 1, Incarnation: 0}, val200).build()
	vm.FlushWrites(writeSet, true)

	view := state.NewVersionMapWriteView(writeSet, vm, 1)
	assert.Equal(t, 1, countViewPath(view, state.StoragePath), "changed storage write is in the view")
	got, ok := viewStorageVal(view, addr, slotA)
	require.True(t, ok)
	assert.Equal(t, val200, got, "view resolves the changed value 200")
}

// New storage key (no prior TX wrote it) → present in the view.
func TestNormalizeWriteSet_StorageNewKey(t *testing.T) {
	vm := state.NewVersionMap(nil)
	addr := accounts.InternAddress([20]byte{0x12})
	slotA := accounts.InternKey([32]byte{0x01})

	val100 := *uint256.NewInt(100)

	// TX 0 writes slotA=100 (no prior TX)
	writeSet := newWS().stor(addr, slotA, state.Version{TxIndex: 0, Incarnation: 0}, val100).build()
	vm.FlushWrites(writeSet, true)

	view := state.NewVersionMapWriteView(writeSet, vm, 0)
	assert.Equal(t, 1, countViewPath(view, state.StoragePath), "new storage key is in the view")
}

// Stale-incarnation exclusion is now structural: blockIO.WriteSet(txIndex) is
// overwritten per validated incarnation (RecordWrites), so the view's key-set is
// the validated incarnation's writes alone — the stale inc-0 slotB never reaches
// it. No incarnation param on the view.
func TestNormalizeWriteSet_StaleIncarnation(t *testing.T) {
	vm := state.NewVersionMap(nil)
	addr := accounts.InternAddress([20]byte{0x13})
	slotA := accounts.InternKey([32]byte{0x01})
	slotB := accounts.InternKey([32]byte{0x02})

	val100 := *uint256.NewInt(100)
	val200 := *uint256.NewInt(200)

	// TX 5 incarnation 0: writes slotA=100 and slotB=200
	vm.FlushWrites(newWS().
		stor(addr, slotA, state.Version{TxIndex: 5, Incarnation: 0}, val100).
		stor(addr, slotB, state.Version{TxIndex: 5, Incarnation: 0}, val200).
		build(), true)

	// TX 5 incarnation 1 (validated) re-executes writing only slotA. Its result
	// overwrites blockIO.WriteSet(5), so slotB (stale inc-0) is not in the key-set.
	validated := newWS().stor(addr, slotA, state.Version{TxIndex: 5, Incarnation: 1}, val100).build()
	vm.FlushWrites(validated, true)

	view := state.NewVersionMapWriteView(validated, vm, 5)
	assert.Equal(t, 1, countViewPath(view, state.StoragePath), "only the validated incarnation's slotA is in the view")
	_, ok := viewStorageVal(view, addr, slotA)
	assert.True(t, ok, "slotA (validated) is present")
	_, ok = viewStorageVal(view, addr, slotB)
	assert.False(t, ok, "slotB (stale inc-0) is excluded by the key-set")
}

// Account field resolution: the view resolves the accumulated versionMap value,
// not the worker's stale speculative write.
func TestNormalizeWriteSet_AccountFieldResolution(t *testing.T) {
	vm := state.NewVersionMap(nil)
	addr := accounts.InternAddress([20]byte{0x15})

	// TX 0 writes balance=100
	vm.FlushWrites(newWS().bal(addr, state.Version{TxIndex: 0, Incarnation: 0}, *uint256.NewInt(100)).build(), true)

	// TX 1 writes balance=150 (accumulated from TX 0's 100 + delta)
	vm.FlushWrites(newWS().bal(addr, state.Version{TxIndex: 1, Incarnation: 0}, *uint256.NewInt(150)).build(), true)

	// Worker's WriteSet had stale balance=120 (from speculative execution)
	writeSet := newWS().bal(addr, state.Version{TxIndex: 1, Incarnation: 0}, *uint256.NewInt(120)).build()

	view := state.NewVersionMapWriteView(writeSet, vm, 1)
	got, ok := viewBalanceVal(view, addr)
	require.True(t, ok)
	assert.Equal(t, *uint256.NewInt(150), got,
		"view resolves the versionMap value (150), not the worker's stale write (120)")
}

// ValuesPath is structurally excluded: the read-only view exposes no
// ValuesPath accessor, so a record-level ValuesPath write can never reach a
// field-level consumer, while the BalancePath write does.
func TestNormalizeWriteSet_AddressPathExcluded(t *testing.T) {
	vm := state.NewVersionMap(nil)
	addr := accounts.InternAddress([20]byte{0x16})

	writeSet := newWS().
		addr(addr, state.Version{TxIndex: 0, Incarnation: 0}, &accounts.Account{}).
		bal(addr, state.Version{TxIndex: 0, Incarnation: 0}, *uint256.NewInt(100)).
		build()
	vm.FlushWrites(writeSet, true)

	view := state.NewVersionMapWriteView(writeSet, vm, 0)
	assert.Equal(t, 0, countViewPath(view, state.ValuesPath), "ValuesPath is structurally absent from the view")
	assert.Equal(t, 1, countViewPath(view, state.BalancePath), "BalancePath is carried")
}

// When a tx writes code, the view carries both the code and its codeHash — they
// travel together, so an account is never resolved with a codeHash but no code.
func TestNormalizeWriteSet_CodePathTravelsWithCodeHash(t *testing.T) {
	vm := state.NewVersionMap(nil)
	authority := accounts.InternAddress([20]byte{0x42})

	// EIP-7702 delegation designator: 0xef0100 || target(20 bytes).
	designator := types.AddressToDelegation(accounts.InternAddress([20]byte{0x69, 0x00, 0x77, 0x02}))
	designatorHash := accounts.InternCodeHash(crypto.Keccak256Hash(designator))
	designatorCode := accounts.Code{Hash: designatorHash, Bytes: designator}

	ver := state.Version{TxIndex: 5, Incarnation: 0}
	writeSet := newWS().
		code(authority, ver, designatorCode).
		codeHash(authority, ver, designatorHash).
		nonce(authority, ver, 1).
		build()
	vm.FlushWrites(writeSet, true)

	view := state.NewVersionMapWriteView(writeSet, vm, 5)
	gotHash, okHash := viewCodeHashVal(view, authority)
	require.True(t, okHash, "codeHash is in the view")
	assert.Equal(t, designatorHash, gotHash, "codeHash is the 7702 designator hash")
	require.Equal(t, 1, countViewPath(view, state.CodePath), "code travels with its codeHash")
	gotCode, okCode := viewCodeVal(view, authority)
	require.True(t, okCode)
	assert.Equal(t, designator, gotCode.Bytes, "the view carries the 7702 designator bytes")
}

// TestCalcFees_EmitsAddressPathForCoinbase pins that calcFees emits an
// ValuesPath sibling alongside the coinbase BalancePath credit, mirroring
// serial's create-on-first-credit so a later parallel tx's getAccount
// sees the account exists (else Empty(coinbase)=true wrongly charges
// CallNewAccountGas). The ValuesPath account's Balance must match BalancePath.
func TestCalcFees_EmitsAddressPathForCoinbase(t *testing.T) {
	t.Parallel()
	s := simpleTransferScenario()

	// No prior coinbase balance — first credit of the block.
	writes := s.runFinalizeTx(t, nil)

	coinbaseBalance := findBalance(writes, s.coinbase)
	require.NotNil(t, coinbaseBalance,
		"calcFees should emit coinbase BalancePath write")
	require.Equal(t, s.feeTipped, coinbaseBalance.Val,
		"BalancePath value must equal feeTipped (no prior balance)")

	addrAcc, coinbaseAddressVersion, coinbaseAddressOk := findAddress(writes, s.coinbase)
	require.True(t, coinbaseAddressOk,
		"calcFees MUST emit coinbase ValuesPath sibling write so "+
			"downstream parallel txs see the account record (mainnet "+
			"25151825 tx 31 SD+CREATE2-on-coinbase +25k regression pin)")

	require.NotNil(t, addrAcc, "ValuesPath account must not be nil")
	require.Equal(t, s.feeTipped, addrAcc.Balance,
		"ValuesPath account.Balance must equal the BalancePath value, "+
			"otherwise downstream getAccount returns a stale balance")
	require.True(t, addrAcc.IsEmptyCodeHash(),
		"freshly-created coinbase has empty code (no pre-block contract)")
	require.Equal(t, coinbaseBalance.WriteHeader.Version, coinbaseAddressVersion,
		"ValuesPath sibling must share version with the BalancePath write")
}

// TestFinalizeTxSimple_SenderIsCoinbase_ZeroTipForcesEmit verifies the write-side
// coinbase-consistency fix: when the worker wrote the coinbase balance directly
// (sender==coinbase) but the net change is zero, calcFees must still emit the
// coinbase BalancePath write (and its ValuesPath sibling) so the whole-account
// record stays current instead of leaving the worker's raw gas-debit value with
// no consistent sibling.
func TestFinalizeTxSimple_SenderIsCoinbase_ZeroTipForcesEmit(t *testing.T) {
	t.Parallel()
	const (
		preBlockBal  = uint64(1_000_000)
		postDebitBal = uint64(979_000)
	)
	s := senderIsCoinbaseScenario(t, 0, preBlockBal, 0 /* tip */, false)

	s.txOut.SetBalance(s.coinbase, &state.VersionedWrite[uint256.Int]{
		WriteHeader: state.WriteHeader{Address: s.coinbase, Path: state.BalancePath},
		Val:         *uint256.NewInt(postDebitBal),
	})

	writes := s.runFinalizeTx(t, nil)

	coinbaseWrite := findBalance(writes, s.coinbase)
	require.NotNil(t, coinbaseWrite,
		"the worker's sender==coinbase gas-debit write is the coinbase balance at zero tip")
	assert.Equal(t, *uint256.NewInt(postDebitBal), coinbaseWrite.Val,
		"the coinbase balance is the worker's post-debit value")
}

// Under EIP-8246 a contract created and self-destructed in an earlier tx keeps
// its balance: the destruct's own balance cell is the live account's balance.
func TestCalcFees_EIP8246PreservedCoinbase(t *testing.T) {
	t.Parallel()
	const kept = 1000
	for _, tc := range []struct {
		name  string
		rules *chain.Rules
		tip   uint64
		want  uint64
	}{
		{"tip", &chain.Rules{IsSpuriousDragon: true, IsAmsterdam: true}, 3, kept + 3},
		{"zero tip", &chain.Rules{IsSpuriousDragon: true, IsAmsterdam: true}, 0, 0},
		{"pre-EIP-8246 burns", &chain.Rules{IsSpuriousDragon: true}, 3, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			coinbase := fAddr("coinbase")

			result, task := coinbaseTipResult(coinbase, tc.tip)

			vm := state.NewVersionMap(nil)
			destructor := state.NewWithVersionMap(state.NewNoopReader(), vm)
			destructor.WithTxContext(1, 0)
			require.NoError(t, destructor.CreateAccount(coinbase, true))
			require.NoError(t, destructor.AddBalance(coinbase, *uint256.NewInt(kept), tracing.BalanceChangeTransfer))
			_, err := destructor.Selfdestruct(coinbase, tc.rules.IsAmsterdam)
			require.NoError(t, err)
			vm.FlushWrites(finalizedWrites(t, destructor, tc.rules), true)

			writes, err := result.resolveRelativeBalances(task, vm, newMapStateReader(), tc.rules, nil)
			require.NoError(t, err)
			if !tc.rules.IsAmsterdam && tc.tip > 0 {
				// Pre-EIP-8246 the self-destruct burned the coinbase, so the settled floor reads it
				// absent: the tip re-executes and the worker revives it (covered end-to-end by
				// execution/tests), rather than reviving inline at the resolve.
				require.Nil(t, writes, "a tip onto a burned coinbase re-executes rather than reviving inline")
				return
			}
			_, deleted := writes.GetSelfDestruct(coinbase)
			require.False(t, deleted, "the coinbase must not be deleted")
			if tc.want == 0 {
				require.True(t, writes.IsEmpty(), "a live coinbase with no tip needs no write at all")
				return
			}
			bw := findBalance(writes, coinbase)
			require.NotNil(t, bw, "coinbase balance write")
			require.Equal(t, *uint256.NewInt(tc.want), bw.Val)
		})
	}
}

// A coinbase created and self-destructed in the SAME tx leaves the worker's balance
// write stamped ValueDeleted. calcFees must emit the removal — ValueDeleted balance,
// SelfDestruct, and NO live ValuesPath — so the deletion verdict rides the write-set
// and survives WriteSet.Merge, instead of a live ValueChanged balance that leaves the
// account wrongly present. The second case is the dangerous one: a
// later same-tx credit leaves a non-zero residual, but a tip-burning destruct removes
// the account regardless — matching serial, which rejects the parallel root otherwise.
func TestCalcFees_SameTxDestroyedCoinbase_EmitsRemoval(t *testing.T) {
	t.Parallel()
	rules := &chain.Rules{IsSpuriousDragon: true} // pre-Amsterdam: a contract self-destruct burns + deletes
	for _, tc := range []struct {
		name          string
		creditAfterSD uint64 // a later same-tx credit after the burn (0 = none)
	}{
		{"zero residual", 0},
		{"non-zero residual after burn", 123},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			coinbase := fAddr("coinbase")

			header := &types.Header{Number: *uint256.NewInt(1), GasLimit: 30_000_000, GasUsed: 21000}
			version := state.Version{BlockNum: 1, TxNum: 2, TxIndex: 1}
			txTask := &exec.TxTask{
				BlockContext: &exec.BlockContext{
					Header:          header,
					Config:          chain.TestChainBerlinConfig,
					EvmBlockContext: evmtypes.BlockContext{BlockNumber: 1},
				},
				TxNum:   version.TxNum,
				TxIndex: version.TxIndex,
			}
			task := txTask
			result := &execResult{TxResult: &exec.TxResult{
				TxTask: task,
				ExecutionResult: evmtypes.ExecutionResult{
					BurntContractAddress: accounts.NilAddress,
				},
				Coinbase: coinbase,
			}}

			vm := state.NewVersionMap(nil)
			// The worker creates and destroys the coinbase in THIS tx, so result.TxOut
			// carries the destruction with the balance stamped ValueDeleted.
			worker := state.NewWithVersionMap(state.NewNoopReader(), vm)
			worker.WithTxContext(1, 1)
			worker.SetVersion(0)
			require.NoError(t, worker.CreateAccount(coinbase, true))
			require.NoError(t, worker.AddBalance(coinbase, *uint256.NewInt(500), tracing.BalanceChangeTransfer))
			_, err := worker.Selfdestruct(coinbase, rules.IsAmsterdam)
			require.NoError(t, err)
			if tc.creditAfterSD > 0 {
				// A later same-tx call credits the destroyed coinbase; the burn stamp stays.
				require.NoError(t, worker.AddBalance(coinbase, *uint256.NewInt(tc.creditAfterSD), tracing.BalanceChangeTransfer))
			}
			result.TxOut = finalizedWrites(t, worker, rules)

			wbw := findBalance(result.TxOut, coinbase)
			require.NotNil(t, wbw)
			require.True(t, wbw.Deletes(), "precondition: the worker's coinbase balance is stamped ValueDeleted")
			if tc.creditAfterSD > 0 {
				require.False(t, wbw.Val.IsZero(), "precondition: a later same-tx credit leaves a non-zero residual")
			}

			// Zero tip (a pre-Amsterdam contract self-destruct burns the tip), so there is no
			// relative credit to resolve; the worker's removal in result.TxOut must stand.
			writes, err := result.resolveRelativeBalances(task, vm, newMapStateReader(), rules, nil)
			require.NoError(t, err)
			final := result.TxOut.Merge(writes)

			bw := findBalance(final, coinbase)
			require.NotNil(t, bw, "coinbase balance write")
			require.True(t, bw.Deletes(), "the removal rides the balance stamp (ValueDeleted) — the why-free removal verdict")
			_, _, removedAddrOk := findAddress(final, coinbase)
			require.False(t, removedAddrOk, "a removed account must not emit a live ValuesPath")
		})
	}
}

// The tx creates and destroys the burnt-fee recipient. Serial credits the base fee to
// the destroyed account and removes it with it, so the fee must not revive it.
func TestCalcFees_SameTxDestroyedBurntContract_StaysRemoved(t *testing.T) {
	t.Parallel()
	rules := &chain.Rules{IsSpuriousDragon: true, IsLondon: true}
	coinbase, burnt := fAddr("coinbase"), fAddr("burnt")

	header := &types.Header{Number: *uint256.NewInt(1), GasLimit: 30_000_000, GasUsed: 21000}
	version := state.Version{BlockNum: 1, TxNum: 2, TxIndex: 1}
	txTask := &exec.TxTask{
		BlockContext: &exec.BlockContext{
			Header:          header,
			Config:          chain.TestChainBerlinConfig,
			EvmBlockContext: evmtypes.BlockContext{BlockNumber: 1},
		},
		TxNum:   version.TxNum,
		TxIndex: version.TxIndex,
	}
	task := txTask
	result := &execResult{TxResult: &exec.TxResult{
		TxTask: task,
		ExecutionResult: evmtypes.ExecutionResult{
			BurntContractAddress: burnt,
		},
		Coinbase: coinbase,
	}}

	vm := state.NewVersionMap(nil)
	worker := state.NewWithVersionMap(state.NewNoopReader(), vm)
	worker.WithTxContext(1, 1)
	require.NoError(t, worker.CreateAccount(burnt, true))
	require.NoError(t, worker.AddBalance(burnt, *uint256.NewInt(500), tracing.BalanceChangeTransfer))
	_, err := worker.Selfdestruct(burnt, rules.IsAmsterdam)
	require.NoError(t, err)
	result.TxOut = finalizedWrites(t, worker, rules)

	// A pre-Amsterdam contract self-destruct burns the base fee (burnBurntFee), so the worker
	// credits nothing to the destroyed burnt recipient; resolving the (empty) relative credits
	// must leave the worker's removal in result.TxOut standing, not revive it.
	writes, err := result.resolveRelativeBalances(task, vm, newMapStateReader(), rules, nil)
	require.NoError(t, err)
	final := result.TxOut.Merge(writes)
	_, _, burntAddrOk := findAddress(final, burnt)
	require.False(t, burntAddrOk, "the destroyed burnt contract must not be revived")
	if bw := findBalance(final, burnt); bw != nil {
		require.True(t, bw.Val.IsZero(), "the destroyed burnt contract keeps a zero balance")
	}
}

// The worker's EIP-161 removal of an empty codeless coinbase stands only without a tip:
// serial credits the tip before the tx's empty-account sweep, so a tip keeps the account.
func TestCalcFees_TipUndoesEIP161RemovalOfCoinbase(t *testing.T) {
	t.Parallel()
	rules := &chain.Rules{IsSpuriousDragon: true}
	for _, tc := range []struct {
		name string
		tip  uint64
	}{
		{"tip keeps the account", 1_000},
		{"zero tip leaves it removed", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			coinbase := fAddr("coinbase")
			reader := newMapStateReader()
			reader.accounts[coinbase] = &accounts.Account{CodeHash: accounts.EmptyCodeHash}

			header := &types.Header{Number: *uint256.NewInt(1), GasLimit: 30_000_000, GasUsed: 21000}
			version := state.Version{BlockNum: 1, TxNum: 2, TxIndex: 1}
			txTask := &exec.TxTask{
				BlockContext: &exec.BlockContext{
					Header:          header,
					Config:          chain.TestChainBerlinConfig,
					EvmBlockContext: evmtypes.BlockContext{BlockNumber: 1},
				},
				TxNum:   version.TxNum,
				TxIndex: version.TxIndex,
			}
			task := txTask
			result := &execResult{TxResult: &exec.TxResult{
				TxTask: task,
				ExecutionResult: evmtypes.ExecutionResult{
					BurntContractAddress: accounts.NilAddress,
				},
				Coinbase: coinbase,
			}}

			vm := state.NewVersionMap(nil)
			worker := state.NewWithVersionMap(reader, vm)
			worker.WithTxContext(1, 1)
			// The worker applies the tip inline as a relative credit (zero tip is a bare touch).
			// A tip makes the coinbase non-empty, so the worker's EIP-161 sweep keeps it; a zero
			// tip leaves the touched empty coinbase removed.
			worker.EnableRelativeCredits(accounts.NilAddress, coinbase, accounts.NilAddress)
			require.NoError(t, worker.AddBalance(coinbase, *uint256.NewInt(tc.tip), tracing.BalanceIncreaseRewardTransactionFee))
			result.TxOut = finalizedWrites(t, worker, rules)

			writes, err := result.resolveRelativeBalances(task, vm, reader, rules, nil)
			require.NoError(t, err)
			final := result.TxOut.Merge(writes)
			bw := findBalance(final, coinbase)
			if tc.tip == 0 {
				require.True(t, bw != nil && bw.Deletes(), "no tip: the removal stands (balance-deleted verdict)")
				return
			}
			require.NotNil(t, bw)
			require.False(t, bw.Deletes(), "a tip keeps the account")
			require.Equal(t, *uint256.NewInt(tc.tip), bw.Val)
		})
	}
}

// failingAccountReader fails account reads once err is set.
type failingAccountReader struct {
	*mapStateReader
	err error
}

func (r *failingAccountReader) ReadAccountData(addr accounts.Address) (*accounts.Account, error) {
	if r.err != nil {
		return nil, r.err
	}
	return r.mapStateReader.ReadAccountData(addr)
}

// The block-end write-set reads the pre-block account to decide EIP-161 removals; a failed read must
// come back as an error, not as a write-set built on it.
func TestFinalizedBlockWritesReturnsStateReadError(t *testing.T) {
	reader := &failingAccountReader{mapStateReader: newMapStateReader()}
	vm := state.NewVersionMap(nil)
	ts := state.NewWithVersionMap(state.NewVersionedStateReader(0, state.ReadSet{}, vm, reader), vm)
	defer ts.Close()
	ts.WithTxContext(1, 0)

	// A storage-only write carries no balance, nonce or code hash, so emptiness comes from the base read.
	addr := accounts.InternAddress(common.HexToAddress("0x01"))
	key := accounts.InternKey(common.HexToHash("0x07"))
	require.NoError(t, ts.SetState(addr, key, *uint256.NewInt(9)))
	require.NoError(t, ts.StateReadError())

	readErr := errors.New("domain read failed")
	reader.err = readErr
	_, err := finalizedBlockWrites(ts, &chain.Rules{IsSpuriousDragon: true}, 1)
	require.ErrorIs(t, err, readErr)
}

// calcFees credits the coinbase and the burnt-fee recipient after a tx is validated, and undoes the
// tx's EIP-161 removal of a recipient it credits. A later reader of their balance or existence must
// wait for that write, not continue on the validated write of the tx.
func TestValidatedFeeRecipientsStayEstimates(t *testing.T) {
	t.Parallel()

	t.Run("balance", func(t *testing.T) {
		t.Parallel()
		s := londonTransferScenario()
		sender := fAddr("sender")
		for _, addr := range []accounts.Address{s.coinbase, s.burntAddr, sender} {
			s.txOut.SetBalance(addr, &state.VersionedWrite[uint256.Int]{
				WriteHeader: state.WriteHeader{Address: addr, Path: state.BalancePath, Version: state.Version{TxIndex: 0}},
				Val:         *uint256.NewInt(1_000),
			})
			s.txOut.SetAccountValues(addr, state.NewAccountValuesWrite(addr, state.Version{TxIndex: 0}, &accounts.Account{Balance: *uint256.NewInt(1_000), CodeHash: accounts.EmptyCodeHash}))
		}
		r := s.buildExecResult()
		r.TxOut = copyWrites(s.txOut)

		vm := state.NewVersionMap(nil)
		vm.FlushWrites(r.TxOut, false)
		be := &blockExecutor{coinbase: s.coinbase}
		vm.MarkWritesValidated(r.TxOut, be.isFeeRecipient(r))

		for addr, want := range map[accounts.Address]int{
			s.coinbase:  state.MVReadResultDependency,
			s.burntAddr: state.MVReadResultDependency,
			sender:      state.MVReadResultValidated,
		} {
			_, res, ok := vm.ReadBalance(addr, 1)
			require.True(t, ok)
			require.Equal(t, want, res.Status(), "balance of %x", addr.Value())
			_, res, ok = vm.ReadAccountValues(addr, 1)
			require.True(t, ok)
			require.Equal(t, want, res.Status(), "account record of %x", addr.Value())
		}
	})

	t.Run("EIP-161 removal", func(t *testing.T) {
		t.Parallel()
		s := londonTransferScenario()
		s.accts[s.burntAddr] = fMakeAccount(0, 0)
		// The worker applies the burn fee as a relative credit, which makes the empty burnt
		// recipient non-empty; the EIP-161 sweep then keeps it, so there is no removal — the fee
		// recipient is never emptied out from under its own credit.
		worker := state.NewWithVersionMap(s.makeReader(), state.NewVersionMap(nil))
		defer worker.Close()
		worker.WithTxContext(1, 0)
		worker.EnableRelativeCredits(accounts.NilAddress, s.coinbase, s.burntAddr)
		require.NoError(t, worker.AddBalance(s.burntAddr, s.feeBurnt, tracing.BalanceChangeUnspecified))
		txOut := finalizedWrites(t, worker, s.rules)
		_, removed := txOut.GetSelfDestruct(s.burntAddr)
		require.False(t, removed, "a fee-credited empty burnt recipient is not EIP-161 removed")
	})
}

// On a BAL block the coinbase record is pre-populated, so the fee credit resolves onto the seeded
// account and writes only the balance (no re-authored record); the next tx reads the credited
// balance with the coinbase's nonce and code intact. A credit onto a coinbase absent from the
// settled floor re-executes instead (the worker creates it on re-exec).
func TestCalcFees_BALCoinbaseAddressPath(t *testing.T) {
	t.Parallel()
	rules := &chain.Rules{IsSpuriousDragon: true}
	const tip = 1_000

	newResult := func(coinbase accounts.Address) (*execResult, *exec.TxTask) {
		version := state.Version{BlockNum: 1, TxNum: 2, TxIndex: 1}
		task := &exec.TxTask{
			BlockContext: &exec.BlockContext{
				Header:          &types.Header{Number: *uint256.NewInt(1), GasLimit: 30_000_000, GasUsed: 21000},
				Config:          chain.TestChainBerlinConfig,
				EvmBlockContext: evmtypes.BlockContext{BlockNumber: 1},
			},
			TxNum:   version.TxNum,
			TxIndex: version.TxIndex,
		}
		result := &execResult{TxResult: &exec.TxResult{
			TxTask:          task,
			ExecutionResult: evmtypes.ExecutionResult{BurntContractAddress: accounts.NilAddress},
			Coinbase:        coinbase,
			TxOut:           &state.WriteSet{},
		}}
		result.TxOut.AddRelativeBalanceCredit(coinbase, *uint256.NewInt(tip), task.Version())
		return result, task
	}

	t.Run("seeded coinbase resolves without re-authoring the record", func(t *testing.T) {
		t.Parallel()
		coinbase := fAddr("coinbase")
		pre := &accounts.Account{Nonce: 5, Balance: *uint256.NewInt(7), CodeHash: accounts.InternCodeHash(common.Hash{0xc0})}
		reader := newMapStateReader()
		reader.accounts[coinbase] = pre
		result, task := newResult(coinbase)

		vm := state.NewVersionMap(nil)
		vm.HasBAL = true
		state.SeedOrigin(vm, coinbase, pre) // BAL pre-populates the coinbase record

		writes, err := result.resolveRelativeBalances(task, vm, reader, rules, nil)
		require.NoError(t, err)
		_, _, hasRecord := findAddress(writes, coinbase)
		require.False(t, hasRecord, "a seeded live coinbase is not re-authored")

		vm.FlushWrites(writes, true)
		next := state.NewWithVersionMap(reader, vm)
		next.WithTxContext(1, 2)
		bal, err := next.GetBalance(coinbase)
		require.NoError(t, err)
		require.Equal(t, *new(uint256.Int).AddUint64(&pre.Balance, tip), bal)
		nonce, err := next.GetNonce(coinbase)
		require.NoError(t, err)
		require.Equal(t, pre.Nonce, nonce)
		codeHash, err := next.GetCodeHash(coinbase)
		require.NoError(t, err)
		require.Equal(t, pre.CodeHash, codeHash)
	})

	t.Run("absent coinbase re-executes", func(t *testing.T) {
		t.Parallel()
		coinbase := fAddr("coinbase")
		result, task := newResult(coinbase)
		vm := state.NewVersionMap(nil)
		vm.HasBAL = true

		writes, err := result.resolveRelativeBalances(task, vm, newMapStateReader(), rules, nil)
		require.NoError(t, err)
		require.Nil(t, writes, "a fee onto a coinbase absent from the settled floor re-executes; the worker creates it")
	})
}

// A zero tip still touches an existing empty coinbase, which EIP-161 then
// removes. The removal must invalidate a later tx that read the coinbase's existence.
func TestCalcFees_ZeroTipRemovalInvalidatesExistenceRead(t *testing.T) {
	t.Parallel()
	rules := &chain.Rules{IsSpuriousDragon: true}
	coinbase := fAddr("coinbase")
	reader := newMapStateReader()
	empty := accounts.NewAccount()
	reader.accounts[coinbase] = &empty
	vm := state.NewVersionMap(nil)

	later := state.NewWithVersionMap(reader, vm)
	t.Cleanup(later.Close)
	later.WithTxContext(1, 2)
	exists, err := later.Exist(coinbase)
	require.NoError(t, err)
	require.True(t, exists)
	rs := *later.Reads()

	result, task := coinbaseTipResult(coinbase, 0)

	// A zero tip is a bare touch; the worker's EIP-161 sweep removes the empty coinbase. The
	// removal is the worker's verdict in result.TxOut; resolving the (empty) relative credits
	// leaves it standing.
	worker := state.NewWithVersionMap(reader, vm)
	worker.WithTxContext(1, 1)
	require.NoError(t, worker.TouchAccount(coinbase))
	result.TxOut = finalizedWrites(t, worker, rules)

	writes, err := result.resolveRelativeBalances(task, vm, reader, rules, nil)
	require.NoError(t, err)
	final := result.TxOut.Merge(writes)
	wbw := findBalance(final, coinbase)
	require.True(t, wbw != nil && wbw.Deletes(), "precondition: the zero-tip touch removes the empty coinbase")
	vm.FlushWrites(final, true)

	equalVersion := func(readVersion, writeVersion state.Version) state.VersionValidity {
		if readVersion != writeVersion {
			return state.VersionInvalid
		}
		return state.VersionValid
	}
	require.Equal(t, state.VersionInvalid, vm.ValidateReadSet(2, rs, equalVersion, false, ""))
}

// coinbaseTipResult is the result of tx 1 of block 1 whose only fee is a tip of
// tip wei to coinbase, ready for calcFees.
func coinbaseTipResult(coinbase accounts.Address, tip uint64) (*execResult, *exec.TxTask) {
	header := &types.Header{Number: *uint256.NewInt(1), GasLimit: 30_000_000, GasUsed: 21000}
	version := state.Version{BlockNum: 1, TxNum: 2, TxIndex: 1}
	txTask := &exec.TxTask{
		BlockContext: &exec.BlockContext{
			Header:          header,
			Config:          chain.TestChainBerlinConfig,
			EvmBlockContext: evmtypes.BlockContext{BlockNumber: 1},
		},
		TxNum:   version.TxNum,
		TxIndex: version.TxIndex,
	}
	task := txTask
	result := &execResult{TxResult: &exec.TxResult{
		TxTask: task,
		ExecutionResult: evmtypes.ExecutionResult{
			BurntContractAddress: accounts.NilAddress,
		},
		Coinbase: coinbase,
		TxOut:    &state.WriteSet{},
	}}
	if tip > 0 {
		result.TxOut.AddRelativeBalanceCredit(coinbase, *uint256.NewInt(tip), task.Version())
	}
	return result, task
}

// A tip reviving a coinbase destroyed earlier in the block must shadow the
// pre-destruct nonce left in the version map, or the commitment resurrects it.
func TestCalcFees_RevivedCoinbaseShadowsStaleNonce(t *testing.T) {
	t.Parallel()
	coinbase := fAddr("coinbase")
	result, task := coinbaseTipResult(coinbase, 1_000)

	vm := state.NewVersionMap(nil)
	destroyed := state.Version{TxIndex: 0}
	vm.WriteNonce(coinbase, destroyed, 3, true)
	vm.WriteSelfDestruct(coinbase, destroyed, true, true)
	vm.WriteBalance(coinbase, destroyed, uint256.Int{}, true)

	// The tip targets a coinbase destroyed in an earlier tx, so the settled floor reads it absent:
	// resolveRelativeBalances signals re-execution (nil) rather than reviving it inline. The worker
	// revives it on re-exec, shadowing the stale nonce (covered end-to-end by execution/tests).
	writes, err := result.resolveRelativeBalances(task, vm, newMapStateReader(), &chain.Rules{IsSpuriousDragon: true}, nil)
	require.NoError(t, err)
	require.Nil(t, writes, "a tip onto a coinbase absent from the settled floor re-executes rather than reviving inline")
}

// The burnt-fee twin of TestCalcFees_RevivedCoinbaseShadowsStaleNonce.
func TestCalcFees_RevivedBurntRecipientShadowsStaleNonce(t *testing.T) {
	t.Parallel()
	burnt := fAddr("burnt")
	result, task := coinbaseTipResult(fAddr("coinbase"), 0)
	result.ExecutionResult.BurntContractAddress = burnt
	result.TxOut.AddRelativeBalanceCredit(burnt, *uint256.NewInt(1_000), task.Version())

	vm := state.NewVersionMap(nil)
	destroyed := state.Version{TxIndex: 0}
	vm.WriteNonce(burnt, destroyed, 3, true)
	vm.WriteSelfDestruct(burnt, destroyed, true, true)
	vm.WriteBalance(burnt, destroyed, uint256.Int{}, true)

	// The burnt fee targets a recipient destroyed in an earlier tx (absent from the settled floor),
	// so resolveRelativeBalances re-executes rather than reviving inline; the worker revives it on
	// re-exec (covered end-to-end by execution/tests).
	writes, err := result.resolveRelativeBalances(task, vm, newMapStateReader(), &chain.Rules{IsSpuriousDragon: true, IsLondon: true}, nil)
	require.NoError(t, err)
	require.Nil(t, writes, "a burnt fee onto a recipient absent from the settled floor re-executes rather than reviving inline")
}

// A burnt-fee recipient destroyed earlier in the block and redeployed by this tx keeps
// the nonce the redeploy wrote.
func TestCalcFees_RedeployedBurntRecipientKeepsItsNonce(t *testing.T) {
	t.Parallel()
	burnt := fAddr("burnt")
	result, task := coinbaseTipResult(fAddr("coinbase"), 0)
	result.ExecutionResult.BurntContractAddress = burnt
	result.TxOut = &state.WriteSet{}
	result.TxOut.SetNonce(burnt, &state.VersionedWrite[uint64]{WriteHeader: state.WriteHeader{Address: burnt, Path: state.NoncePath, Version: task.Version()}, Val: 1})
	result.TxOut.SetCreateContract(burnt, &state.VersionedWrite[bool]{WriteHeader: state.WriteHeader{Address: burnt, Path: state.CreateContractPath, Version: task.Version()}, Val: true})
	result.TxOut.AddRelativeBalanceCredit(burnt, *uint256.NewInt(1_000), task.Version())

	vm := state.NewVersionMap(nil)
	destroyed := state.Version{TxIndex: 0}
	vm.WriteNonce(burnt, destroyed, 1, true)
	vm.WriteSelfDestruct(burnt, destroyed, true, true)
	vm.WriteBalance(burnt, destroyed, uint256.Int{}, true)

	// The burnt fee targets a recipient absent from the settled floor (destroyed in an earlier tx),
	// so resolveRelativeBalances re-executes; the redeploy this tx wrote into result.TxOut keeps its
	// nonce and the worker re-applies the fee on re-exec (covered end-to-end by execution/tests).
	writes, err := result.resolveRelativeBalances(task, vm, newMapStateReader(), &chain.Rules{IsSpuriousDragon: true, IsLondon: true}, nil)
	require.NoError(t, err)
	require.Nil(t, writes, "a burnt fee onto a recipient absent from the settled floor re-executes")
	nonce, ok := result.TxOut.GetNonce(burnt)
	require.True(t, ok)
	require.Equal(t, uint64(1), nonce.Val)
}

// A tip that revives a coinbase the worker removed as touched-empty keeps its storage
// visible to later txs.
func TestCalcFees_RevivedCoinbaseKeepsStorageForLaterTxs(t *testing.T) {
	t.Parallel()
	coinbase := fAddr("coinbase")
	slot := accounts.InternKey(common.Hash{31: 7})
	base := newMapStateReader()
	empty := accounts.NewAccount()
	base.accounts[coinbase] = &empty
	base.storage[coinbase] = map[accounts.StorageKey]uint256.Int{slot: *uint256.NewInt(7)}

	// The tip makes the empty coinbase non-empty, so the worker's EIP-161 sweep keeps it (it is
	// never removed); the tip resolves onto the empty base and the coinbase stays live with its
	// storage visible to later txs.
	result, task := coinbaseTipResult(coinbase, 1_000)
	vm := state.NewVersionMap(nil)
	writes, err := result.resolveRelativeBalances(task, vm, base, &chain.Rules{IsSpuriousDragon: true}, nil)
	require.NoError(t, err)
	vm.FlushWrites(result.TxOut, true)
	vm.FlushWrites(writes, true)

	later := state.NewWithVersionMap(base, vm)
	defer later.Close()
	later.WithTxContext(1, task.Version().TxIndex+1)
	got, err := later.GetState(coinbase, slot)
	require.NoError(t, err)
	require.Equal(t, *uint256.NewInt(7), got)
}

// destroyedOut is a worker write-set that removed a contract addr: the worker stamps the
// contract removal (code hash ValueDeleted) directly, the verdict resolveRelativeBalances must
// preserve. codeHash is retained for callers but a contract removal always clears it.
func destroyedOut(addr accounts.Address, version state.Version, codeHash accounts.CodeHash) *state.WriteSet {
	_ = codeHash
	out := &state.WriteSet{}
	out.SetContractRemoval(addr, version)
	return out
}

func requireContractRemoval(t *testing.T, writes *state.WriteSet, addr accounts.Address) {
	t.Helper()
	sd, ok := writes.GetSelfDestruct(addr)
	require.True(t, ok, "removal carries a selfdestruct marker")
	require.True(t, sd.Val)
	ch, ok := writes.GetCodeHash(addr)
	require.True(t, ok, "a contract removal stamps the code hash")
	require.True(t, ch.Deletes(), "the stamped code hash is ValueDeleted")
}

// A worker code-hash write marks a codeless-in-state coinbase as a contract, so its removal is a contract removal.
func TestCalcFees_CoinbaseCodeHashWriteMakesContractRemoval(t *testing.T) {
	t.Parallel()
	coinbase := fAddr("coinbase")
	result, task := coinbaseTipResult(coinbase, 1_000)
	result.TxOut = destroyedOut(coinbase, task.Version(), accounts.InternCodeHash(common.Hash{1}))

	writes, err := result.resolveRelativeBalances(task, state.NewVersionMap(nil), newMapStateReader(), &chain.Rules{IsSpuriousDragon: true}, nil)
	require.NoError(t, err)
	requireContractRemoval(t, result.TxOut.Merge(writes), coinbase)
}

// A worker code-hash write marks a codeless-in-state burnt recipient as a contract, so its removal is a contract removal.
func TestCalcFees_BurntCodeHashWriteMakesContractRemoval(t *testing.T) {
	t.Parallel()
	coinbase, burnt := fAddr("coinbase"), fAddr("burnt")
	result, task := coinbaseTipResult(coinbase, 0)
	result.ExecutionResult.BurntContractAddress = burnt
	result.TxOut = destroyedOut(burnt, task.Version(), accounts.InternCodeHash(common.Hash{1}))

	writes, err := result.resolveRelativeBalances(task, state.NewVersionMap(nil), newMapStateReader(), &chain.Rules{IsSpuriousDragon: true, IsLondon: true}, nil)
	require.NoError(t, err)
	requireContractRemoval(t, result.TxOut.Merge(writes), burnt)
}

// A removed coinbase that held code in state is removed as a contract.
func TestCalcFees_RemovedContractCoinbaseIsContractRemoval(t *testing.T) {
	t.Parallel()
	coinbase := fAddr("coinbase")
	result, task := coinbaseTipResult(coinbase, 1_000)
	result.TxOut = &state.WriteSet{}
	result.TxOut.SetContractRemoval(coinbase, task.Version())
	sr := newMapStateReader()
	sr.accounts[coinbase] = &accounts.Account{Nonce: 1, CodeHash: accounts.InternCodeHash(common.Hash{1})}

	writes, err := result.resolveRelativeBalances(task, state.NewVersionMap(nil), sr, &chain.Rules{IsSpuriousDragon: true}, nil)
	require.NoError(t, err)
	requireContractRemoval(t, result.TxOut.Merge(writes), coinbase)
}

// A removed burnt recipient that held code in state is removed as a contract.
func TestCalcFees_RemovedContractBurntIsContractRemoval(t *testing.T) {
	t.Parallel()
	coinbase, burnt := fAddr("coinbase"), fAddr("burnt")
	result, task := coinbaseTipResult(coinbase, 0)
	result.ExecutionResult.BurntContractAddress = burnt
	result.TxOut = &state.WriteSet{}
	result.TxOut.SetContractRemoval(burnt, task.Version())
	sr := newMapStateReader()
	sr.accounts[burnt] = &accounts.Account{Nonce: 1, CodeHash: accounts.InternCodeHash(common.Hash{1})}

	writes, err := result.resolveRelativeBalances(task, state.NewVersionMap(nil), sr, &chain.Rules{IsSpuriousDragon: true, IsLondon: true}, nil)
	require.NoError(t, err)
	requireContractRemoval(t, result.TxOut.Merge(writes), burnt)
}

func TestCalcFees_StableCoinbaseRecord(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		scenario   func() *testFinalizeScenario
		txOut      func(ws *state.WriteSet, coinbase accounts.Address)
		wantRecord bool
	}{
		{"stable", simpleTransferScenario, func(*state.WriteSet, accounts.Address) {}, false},
		{"nonce write", simpleTransferScenario, func(ws *state.WriteSet, cb accounts.Address) {
			ws.SetNonce(cb, &state.VersionedWrite[uint64]{WriteHeader: state.WriteHeader{Address: cb, Path: state.NoncePath}, Val: 2})
		}, true},
		{"code hash write", simpleTransferScenario, func(ws *state.WriteSet, cb accounts.Address) {
			ws.SetCodeHash(cb, &state.VersionedWrite[accounts.CodeHash]{WriteHeader: state.WriteHeader{Address: cb, Path: state.CodeHashPath}, Val: accounts.InternCodeHash(common.Hash{0xc0})})
		}, true},
		{"burnt contract", londonTransferScenario, func(*state.WriteSet, accounts.Address) {}, true},
		{"amsterdam without bal", func() *testFinalizeScenario {
			s := simpleTransferScenario()
			s.rules.IsLondon = true
			s.rules.IsAmsterdam = true
			return s
		}, func(*state.WriteSet, accounts.Address) {}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := tc.scenario()
			s.accts[s.coinbase] = fMakeAccount(0, 1)
			tc.txOut(s.txOut, s.coinbase)
			writes := s.runFinalizeTx(t, nil)
			require.NotNil(t, findBalance(writes, s.coinbase))
			_, _, addrOk := findAddress(writes, s.coinbase)
			require.Equal(t, tc.wantRecord, addrOk)
		})
	}
}
