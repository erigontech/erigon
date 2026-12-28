// Copyright 2026 The Erigon Authors
// This file is part of Erigon.
//
// Erigon is free software: you can redistribute it and/or modify
// it under the terms of the GNU Lesser General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// Erigon is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU Lesser General Public License for more details.
//
// You should have received a copy of the GNU Lesser General Public License
// along with Erigon. If not, see <http://www.gnu.org/licenses/>.

package executiontests

import (
	"context"
	"crypto/ecdsa"
	"math/big"
	"slices"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
	"github.com/erigontech/erigon/execution/vm/program"
)

var parallelHub = common.HexToAddress("0x00000000000000000000000000000000000000d3")

type hubCreditCase struct {
	name        string
	code        []byte
	balance     uint64
	nonce       uint64
	coinbase    bool
	feeFirst    bool
	direct      bool
	laterReader bool
	beneficiary *common.Address
}

func TestParallelHubCreditMatchesSerial(t *testing.T) {
	for _, tc := range []hubCreditCase{
		{name: "credit", code: program.New().Op(vm.STOP).Bytes(), balance: 120, laterReader: true},
		{name: "top-level", code: program.New().Push(0).Op(vm.POP, vm.STOP).Bytes(), balance: 120, direct: true},
		{name: "observed", code: program.New().Op(vm.SELFBALANCE).Push(0).Op(vm.SSTORE, vm.STOP).Bytes(), balance: 120},
		{name: "reverted", code: program.New().Push(0).Push(0).Op(vm.REVERT).Bytes(), balance: 100},
		{name: "coinbase", code: program.New().Op(vm.STOP).Bytes(), balance: 120, coinbase: true, laterReader: true},
		{name: "coinbase-eoa", balance: 120, coinbase: true, nonce: 1},
		{name: "coinbase-eoa-zero-nonce", balance: 120, coinbase: true},
		{name: "coinbase-after-fee", code: program.New().Op(vm.STOP).Bytes(), balance: 119, coinbase: true, feeFirst: true},
	} {
		t.Run(tc.name, func(t *testing.T) { checkParallelHubCredit(t, tc) })
	}
}

func TestParallelHubCreditReadByLaterTxMatchesSerial(t *testing.T) {
	delegate := common.HexToAddress("0x00000000000000000000000000000000000000e1")
	for _, tc := range []struct {
		name string
		code []byte
	}{
		{"contract", []byte{0x00}},
		{"delegated-eoa", append([]byte{0xef, 0x01, 0x00}, delegate[:]...)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const n = 24
			alloc := types.GenesisAlloc{
				parallelHub: {Balance: big.NewInt(100), Code: tc.code},
				delegate:    {Code: []byte{0x00}},
			}
			keys, routers := addParallelSenders(t, alloc, n, func(i int) []byte {
				if i%3 == 2 {
					return hubBalanceLoggerCode()
				}
				return hubCreditCode()
			})
			for range 5 {
				runParallelBlock(t, alloc, keys[0], func(b *blockgen.BlockGen, signer *types.Signer) {
					for i := range n {
						addSignedTx(t, b, signer, keys[i], routers[i], uint256.NewInt(0))
					}
				})
			}
		})
	}
}

func checkParallelHubCredit(t *testing.T, tc hubCreditCase) {
	t.Helper()
	n := 20
	if tc.laterReader {
		n++
	}
	alloc := types.GenesisAlloc{parallelHub: {Balance: big.NewInt(100), Code: tc.code, Nonce: tc.nonce}}
	if tc.beneficiary != nil {
		alloc[*tc.beneficiary] = types.GenesisAccount{Balance: big.NewInt(1), Nonce: 1}
	}
	keys, routers := addParallelSenders(t, alloc, n, func(i int) []byte {
		if tc.feeFirst && i == 0 {
			return []byte{0x00}
		}
		if tc.laterReader && i == n-1 {
			return hubBalanceLoggerCode()
		}
		return hubCreditCode()
	})
	m, blocks := runParallelBlock(t, alloc, keys[0], func(b *blockgen.BlockGen, signer *types.Signer) {
		if tc.coinbase {
			b.SetCoinbase(parallelHub)
		}
		for i := range n {
			destination, value := routers[i], uint256.NewInt(0)
			if tc.direct {
				destination, value = parallelHub, uint256.NewInt(1)
			}
			addSignedTx(t, b, signer, keys[i], destination, value)
		}
	})
	expectedBalance := tc.balance
	observedBalance := expectedBalance
	if tc.coinbase {
		tip := 10_000_000_000 - blocks.Blocks[0].BaseFee().Uint64()
		expectedBalance += tip * blocks.Blocks[0].GasUsed()
		if tc.laterReader {
			observedBalance += tip * blocks.Receipts[0][n-2].CumulativeGasUsed
		}
	}
	require.NoError(t, m.DB.ViewTemporal(context.Background(), func(tx kv.TemporalTx) error {
		account, err := m.NewStateReader(tx).ReadAccountData(accounts.InternAddress(parallelHub))
		require.NoError(t, err)
		require.NotNil(t, account)
		require.Equal(t, expectedBalance, account.Balance.Uint64())
		if tc.laterReader {
			balance, found, err := m.NewStateReader(tx).ReadAccountStorage(accounts.InternAddress(routers[n-1]), accounts.InternKey(common.Hash{}))
			require.NoError(t, err)
			require.True(t, found)
			require.Equal(t, *uint256.NewInt(observedBalance), balance)
		}
		if tc.beneficiary != nil {
			beneficiaryAccount, err := m.NewStateReader(tx).ReadAccountData(accounts.InternAddress(*tc.beneficiary))
			require.NoError(t, err)
			require.NotNil(t, beneficiaryAccount)
			require.Equal(t, uint64(121), beneficiaryAccount.Balance.Uint64())
		}
		return nil
	}))
}

func TestParallelDeferredCreditSelfdestructMatchesSerial(t *testing.T) {
	beneficiary := common.HexToAddress("0x000000000000000000000000000000000000f001")
	code := program.New().Selfdestruct(beneficiary).Bytes()
	checkParallelHubCredit(t, hubCreditCase{code: code, beneficiary: &beneficiary})
}

func TestParallelRepeatedHubCreditMatchesSerial(t *testing.T) {
	const n = 20
	alloc := types.GenesisAlloc{parallelHub: {Balance: big.NewInt(100), Code: []byte{0x00}}}
	keys, routers := addParallelSenders(t, alloc, n, func(int) []byte {
		return append(append(creditCall(parallelHub, 1), creditCall(parallelHub, 1)...), 0x00)
	})
	m, _ := runParallelBlock(t, alloc, keys[0], func(b *blockgen.BlockGen, signer *types.Signer) {
		for i := range n {
			addSignedTx(t, b, signer, keys[i], routers[i], uint256.NewInt(0))
		}
	})
	require.NoError(t, m.DB.ViewTemporal(context.Background(), func(tx kv.TemporalTx) error {
		hub, err := m.NewStateReader(tx).ReadAccountData(accounts.InternAddress(parallelHub))
		require.NoError(t, err)
		require.NotNil(t, hub)
		require.Equal(t, uint64(100+2*n), hub.Balance.Uint64())
		return nil
	}))
}

func TestParallelDeferredCreditsThenPreCancunDestructMatchesSerial(t *testing.T) {
	beneficiary := common.HexToAddress("0x000000000000000000000000000000000000f002")
	hubCode := program.New().Op(vm.CALLVALUE, vm.ISZERO).Push(6).Op(vm.JUMPI, vm.STOP, vm.JUMPDEST).Selfdestruct(beneficiary).Bytes()
	const n, destructAt = 20, 10
	alloc := types.GenesisAlloc{
		parallelHub: {Balance: big.NewInt(100), Code: hubCode},
		beneficiary: {Balance: big.NewInt(1), Nonce: 1},
	}
	keys, routers := addParallelSenders(t, alloc, n, func(i int) []byte {
		value := byte(1)
		if i == destructAt {
			value = 0
		}
		return append(creditCall(parallelHub, value), byte(vm.STOP))
	})
	m, _ := runParallelBlockWith(t, chain.TestChainBerlinConfig, alloc, keys[0], func(b *blockgen.BlockGen, signer *types.Signer) {
		for i := range n {
			addSignedTx(t, b, signer, keys[i], routers[i], uint256.NewInt(0))
		}
	})
	require.NoError(t, m.DB.ViewTemporal(context.Background(), func(tx kv.TemporalTx) error {
		reader := m.NewStateReader(tx)
		hub, err := reader.ReadAccountData(accounts.InternAddress(parallelHub))
		require.NoError(t, err)
		require.NotNil(t, hub)
		require.Equal(t, uint64(n-destructAt-1), hub.Balance.Uint64())
		require.True(t, hub.CodeHash.IsEmpty())
		heir, err := reader.ReadAccountData(accounts.InternAddress(beneficiary))
		require.NoError(t, err)
		require.NotNil(t, heir)
		require.Equal(t, uint64(1+100+destructAt), heir.Balance.Uint64())
		return nil
	}))
}

func TestParallelHubWithdrawalAfterDeferredDepositsMatchesSerial(t *testing.T) {
	payee := common.HexToAddress("0x000000000000000000000000000000000000f003")
	hubCode := program.New().Op(vm.CALLVALUE, vm.ISZERO).Push(6).Op(vm.JUMPI, vm.STOP, vm.JUMPDEST).Append(creditCall(payee, 2)).Op(vm.STOP).Bytes()
	const n = 24
	alloc := types.GenesisAlloc{
		parallelHub: {Balance: new(big.Int), Code: hubCode},
		payee:       {Balance: big.NewInt(1), Nonce: 1},
	}
	keys, routers := addParallelSenders(t, alloc, n, func(int) []byte { return hubCreditCode() })
	m, _ := runParallelBlock(t, alloc, keys[0], func(b *blockgen.BlockGen, signer *types.Signer) {
		for i := range n {
			destination, value := parallelHub, uint256.NewInt(0)
			switch i % 3 {
			case 0:
				value = uint256.NewInt(1)
			case 1:
				destination = routers[i]
			}
			addSignedTx(t, b, signer, keys[i], destination, value)
		}
	})
	require.NoError(t, m.DB.ViewTemporal(context.Background(), func(tx kv.TemporalTx) error {
		reader := m.NewStateReader(tx)
		hub, err := reader.ReadAccountData(accounts.InternAddress(parallelHub))
		require.NoError(t, err)
		require.NotNil(t, hub)
		require.True(t, hub.Balance.IsZero())
		paid, err := reader.ReadAccountData(accounts.InternAddress(payee))
		require.NoError(t, err)
		require.NotNil(t, paid)
		require.Equal(t, *uint256.NewInt(1 + 2*n/3), paid.Balance)
		return nil
	}))
}

func TestParallelDelegatedSenderCreditedInOwnTxMatchesSerial(t *testing.T) {
	delegate := common.HexToAddress("0x00000000000000000000000000000000000000e1")
	const n = 8
	alloc := types.GenesisAlloc{delegate: {Code: []byte{0x00}}}
	senderKey, err := crypto.ToECDSA(common.LeftPadBytes([]byte{0x77}, 32))
	require.NoError(t, err)
	sender := crypto.PubkeyToAddress(senderKey.PublicKey)
	alloc[sender] = types.GenesisAccount{Balance: big.NewInt(common.Ether), Code: append([]byte{0xef, 0x01, 0x00}, delegate[:]...)}
	payer := common.HexToAddress("0x00000000000000000000000000000000006f0000")
	alloc[payer] = types.GenesisAccount{Balance: big.NewInt(1000), Code: append(creditCall(sender, 1), 0x00)}
	keys, routers := addParallelSenders(t, alloc, n, func(int) []byte { return hubCreditCode() })
	alloc[parallelHub] = types.GenesisAccount{Balance: big.NewInt(100), Code: []byte{0x00}}
	runParallelBlock(t, alloc, keys[0], func(b *blockgen.BlockGen, signer *types.Signer) {
		for i := range n {
			addSignedTx(t, b, signer, keys[i], routers[i], uint256.NewInt(0))
			if i == n/2 {
				addSignedTx(t, b, signer, senderKey, payer, uint256.NewInt(0))
			}
		}
	})
}

func TestParallelCreditToAuthorityCreatedInSameTxMatchesSerial(t *testing.T) {
	delegate := common.HexToAddress("0x00000000000000000000000000000000000000e1")
	const n = 8
	alloc := types.GenesisAlloc{delegate: {Code: []byte{0x00}}}
	authorityKey, err := crypto.ToECDSA(common.LeftPadBytes([]byte{0x78}, 32))
	require.NoError(t, err)
	authority := crypto.PubkeyToAddress(authorityKey.PublicKey)
	senderKey, err := crypto.ToECDSA(common.LeftPadBytes([]byte{0x79}, 32))
	require.NoError(t, err)
	alloc[crypto.PubkeyToAddress(senderKey.PublicKey)] = types.GenesisAccount{Balance: big.NewInt(common.Ether)}
	payer := common.HexToAddress("0x00000000000000000000000000000000006f0001")
	alloc[payer] = types.GenesisAccount{Balance: big.NewInt(1000), Code: append(creditCall(authority, 1), 0x00)}
	keys, routers := addParallelSenders(t, alloc, n, func(int) []byte { return hubCreditCode() })
	alloc[parallelHub] = types.GenesisAccount{Balance: big.NewInt(100), Code: []byte{0x00}}
	config := chain.TestChainOsakaConfig
	auth, err := types.SignAuthorization(authorityKey, *config.ChainID, delegate, 0)
	require.NoError(t, err)
	m, _ := runParallelBlock(t, alloc, keys[0], func(b *blockgen.BlockGen, signer *types.Signer) {
		for i := range n {
			addSignedTx(t, b, signer, keys[i], routers[i], uint256.NewInt(0))
			if i == n/2 {
				setCode, err := types.SignTx(&types.SetCodeTransaction{
					DynamicFeeTransaction: types.DynamicFeeTransaction{
						CommonTx: types.CommonTx{GasLimit: 200_000, To: &payer},
						ChainID:  *config.ChainID,
						TipCap:   *uint256.NewInt(1_000_000_000),
						FeeCap:   *uint256.NewInt(10_000_000_000),
					},
					Authorizations: []types.Authorization{auth},
				}, *signer, senderKey)
				require.NoError(t, err)
				b.AddTx(setCode)
			}
		}
	})
	require.NoError(t, m.DB.ViewTemporal(context.Background(), func(tx kv.TemporalTx) error {
		account, err := m.NewStateReader(tx).ReadAccountData(accounts.InternAddress(authority))
		require.NoError(t, err)
		require.NotNil(t, account)
		require.Equal(t, uint64(1), account.Balance.Uint64())
		require.Equal(t, uint64(1), account.Nonce)
		require.False(t, account.CodeHash.IsEmpty())
		return nil
	}))
}

func TestParallelCreditToClearedAuthorityMatchesSerial(t *testing.T) {
	delegate := common.HexToAddress("0x00000000000000000000000000000000000000e1")
	const n = 8
	alloc := types.GenesisAlloc{delegate: {Code: []byte{0x00}}}
	authorityKey, err := crypto.ToECDSA(common.LeftPadBytes([]byte{0x7a}, 32))
	require.NoError(t, err)
	authority := crypto.PubkeyToAddress(authorityKey.PublicKey)
	alloc[authority] = types.GenesisAccount{Balance: new(big.Int), Nonce: 1, Code: append([]byte{0xef, 0x01, 0x00}, delegate[:]...)}
	senderKey, err := crypto.ToECDSA(common.LeftPadBytes([]byte{0x7b}, 32))
	require.NoError(t, err)
	alloc[crypto.PubkeyToAddress(senderKey.PublicKey)] = types.GenesisAccount{Balance: big.NewInt(common.Ether)}
	payerKey, err := crypto.ToECDSA(common.LeftPadBytes([]byte{0x7c}, 32))
	require.NoError(t, err)
	alloc[crypto.PubkeyToAddress(payerKey.PublicKey)] = types.GenesisAccount{Balance: big.NewInt(common.Ether)}
	payer := common.HexToAddress("0x00000000000000000000000000000000006f0002")
	alloc[payer] = types.GenesisAccount{Balance: big.NewInt(1000), Code: append(creditCall(authority, 1), 0x00)}
	keys, routers := addParallelSenders(t, alloc, n, func(int) []byte { return hubCreditCode() })
	alloc[parallelHub] = types.GenesisAccount{Balance: big.NewInt(100), Code: []byte{0x00}}
	config := chain.TestChainOsakaConfig
	clear, err := types.SignAuthorization(authorityKey, *config.ChainID, common.Address{}, 1)
	require.NoError(t, err)
	m := execmoduletester.New(t, execmoduletester.WithKey(keys[0]), execmoduletester.WithExecWorkerCount(8), execmoduletester.WithGenesisSpec(&types.Genesis{Config: config, Alloc: alloc, GasLimit: 30_000_000}))
	signer := types.LatestSignerForChainID(config.ChainID)
	blocks, err := m.GenerateChain(1, func(_ int, b *blockgen.BlockGen) {
		for i := range n {
			addSignedTx(t, b, signer, keys[i], routers[i], uint256.NewInt(0))
			switch i {
			case 1:
				setCode, err := types.SignTx(&types.SetCodeTransaction{
					DynamicFeeTransaction: types.DynamicFeeTransaction{
						CommonTx: types.CommonTx{GasLimit: 200_000, To: &delegate},
						ChainID:  *config.ChainID,
						TipCap:   *uint256.NewInt(1_000_000_000),
						FeeCap:   *uint256.NewInt(10_000_000_000),
					},
					Authorizations: []types.Authorization{clear},
				}, *signer, senderKey)
				require.NoError(t, err)
				b.AddTx(setCode)
			case n / 2:
				addSignedTx(t, b, signer, payerKey, payer, uint256.NewInt(0))
			}
		}
	})
	require.NoError(t, err)
	block := blocks.Blocks[0]
	txs := block.Transactions()
	clearIdx := slices.IndexFunc(txs, func(txn types.Transaction) bool { return txn.Type() == types.SetCodeTxType })
	payerIdx := slices.IndexFunc(txs, func(txn types.Transaction) bool { return txn.GetTo() != nil && *txn.GetTo() == payer })
	require.GreaterOrEqual(t, clearIdx, 0)
	require.Less(t, clearIdx, payerIdx)
	require.NoError(t, m.DB.ViewTemporal(context.Background(), func(tx kv.TemporalTx) error {
		header := block.HeaderNoCopy()
		reader := m.NewStateReader(tx)
		blockContext := protocol.NewEVMBlockContext(header, nil, nil, accounts.InternAddress(header.Coinbase), config)
		clearTs := state.AcquireExec(reader, nil, header.Number.Uint64(), clearIdx)
		defer state.ReleaseExec(clearTs)
		execute := func(ts *state.TransactionState, txIndex int) *exec.TxResult {
			evm := vm.NewEVM(blockContext, evmtypes.TxContext{}, ts, config, vm.Config{})
			task := &exec.TxTask{TxIndex: txIndex, BlockContext: &exec.BlockContext{Header: header, Config: config, Txs: txs, EvmBlockContext: blockContext, BlockState: clearTs.BlockState()}}
			require.NoError(t, task.Reset(evm, ts))
			result := task.Execute(evm, nil, nil, ts, config, nil, datadir.Dirs{})
			require.NoError(t, result.Err)
			require.False(t, result.ExecutionResult.Failed())
			require.Equal(t, state.UnknownDep, result.Dep)
			return result
		}
		cleared := execute(clearTs, clearIdx)
		clearTs.VersionMap().FlushWrites(cleared.TxOut, true)
		payerTs := state.AcquireExec(reader, clearTs.BlockState(), header.Number.Uint64(), payerIdx)
		defer state.ReleaseExec(payerTs)
		paid := execute(payerTs, payerIdx)
		authorityAddr := accounts.InternAddress(authority)
		payerDebit := new(uint256.Int).Neg(uint256.NewInt(1))
		require.Equal(t, map[accounts.Address]uint256.Int{authorityAddr: *uint256.NewInt(1), accounts.InternAddress(payer): *payerDebit}, paid.DeferredCredits)
		_, wroteBalance := paid.TxOut.GetBalance(authorityAddr)
		require.False(t, wroteBalance)
		codeHash, ok := paid.TxIn.GetCodeHash(authorityAddr)
		require.True(t, ok)
		require.Equal(t, clearIdx, codeHash.Version.TxIndex)
		require.Equal(t, accounts.EmptyCodeHash, codeHash.Val)
		nonce, ok := paid.TxIn.GetNonce(authorityAddr)
		require.True(t, ok)
		require.Equal(t, clearIdx, nonce.Version.TxIndex)
		require.Equal(t, uint64(2), nonce.Val)
		return nil
	}))
	require.NoError(t, m.InsertChain(blocks))
	require.NoError(t, m.DB.ViewTemporal(context.Background(), func(tx kv.TemporalTx) error {
		account, err := m.NewStateReader(tx).ReadAccountData(accounts.InternAddress(authority))
		require.NoError(t, err)
		require.NotNil(t, account)
		require.Equal(t, uint64(1), account.Balance.Uint64())
		require.Equal(t, uint64(2), account.Nonce)
		require.True(t, account.CodeHash.IsEmpty())
		return nil
	}))
}

func TestParallelCreditToCoinbaseCreatedInSameTxMatchesSerial(t *testing.T) {
	coinbase := common.HexToAddress("0x00000000000000000000000000000000000c0b01")
	const n = 8
	alloc := types.GenesisAlloc{parallelHub: {Balance: big.NewInt(100), Code: []byte{0x00}}}
	keys, routers := addParallelSenders(t, alloc, n, func(i int) []byte {
		if i == 0 {
			return append(append(creditCall(coinbase, 0), creditCall(coinbase, 1)...), 0x00)
		}
		return hubCreditCode()
	})
	m, blocks := runParallelBlock(t, alloc, keys[0], func(b *blockgen.BlockGen, signer *types.Signer) {
		b.SetCoinbase(coinbase)
		for i := range n {
			addSignedTx(t, b, signer, keys[i], routers[i], uint256.NewInt(0))
		}
	})
	require.NoError(t, m.DB.ViewTemporal(context.Background(), func(tx kv.TemporalTx) error {
		account, err := m.NewStateReader(tx).ReadAccountData(accounts.InternAddress(coinbase))
		require.NoError(t, err)
		require.NotNil(t, account)
		tip := 10_000_000_000 - blocks.Blocks[0].BaseFee().Uint64()
		require.Equal(t, 1+tip*blocks.Blocks[0].GasUsed(), account.Balance.Uint64())
		return nil
	}))
}

func creditCall(to common.Address, value byte) []byte {
	return program.New().Call(uint256.NewInt(30_000), to, value, 0, 0, 0, 0).Op(vm.POP).Bytes()
}

func hubCreditCode() []byte {
	return program.New().Append(creditCall(parallelHub, 1)).Op(vm.STOP).Bytes()
}

func hubBalanceLoggerCode() []byte {
	return program.New().Push(parallelHub).Op(vm.BALANCE, vm.DUP1).Push(0).Op(vm.SSTORE).Push(0).Op(vm.MSTORE).Push(32).Push(0).Op(vm.LOG0).Bytes()
}

func addParallelSenders(t *testing.T, alloc types.GenesisAlloc, n int, routerCode func(i int) []byte) ([]*ecdsa.PrivateKey, []common.Address) {
	t.Helper()
	keys := make([]*ecdsa.PrivateKey, n)
	routers := make([]common.Address, n)
	for i := range n {
		key, err := crypto.ToECDSA(common.LeftPadBytes([]byte{byte(i + 1)}, 32))
		require.NoError(t, err)
		keys[i] = key
		alloc[crypto.PubkeyToAddress(key.PublicKey)] = types.GenesisAccount{Balance: big.NewInt(common.Ether)}
		routers[i] = common.BigToAddress(big.NewInt(int64(0x6e0000 + i)))
		alloc[routers[i]] = types.GenesisAccount{Balance: big.NewInt(100), Code: routerCode(i)}
	}
	return keys, routers
}

func addSignedTx(t *testing.T, b *blockgen.BlockGen, signer *types.Signer, key *ecdsa.PrivateKey, to common.Address, value *uint256.Int) {
	t.Helper()
	tx := types.NewTransaction(0, to, value, 100_000, uint256.NewInt(10_000_000_000), nil)
	signed, err := types.SignTx(tx, *signer, key)
	require.NoError(t, err)
	b.AddTx(signed)
}

func runParallelBlock(t *testing.T, alloc types.GenesisAlloc, key *ecdsa.PrivateKey, addTxs func(*blockgen.BlockGen, *types.Signer)) (*execmoduletester.ExecModuleTester, *blockgen.ChainPack) {
	t.Helper()
	return runParallelBlockWith(t, chain.TestChainOsakaConfig, alloc, key, addTxs)
}

func runParallelBlockWith(t *testing.T, config *chain.Config, alloc types.GenesisAlloc, key *ecdsa.PrivateKey, addTxs func(*blockgen.BlockGen, *types.Signer)) (*execmoduletester.ExecModuleTester, *blockgen.ChainPack) {
	t.Helper()
	m := execmoduletester.New(t, execmoduletester.WithKey(key), execmoduletester.WithExecWorkerCount(8), execmoduletester.WithGenesisSpec(&types.Genesis{Config: config, Alloc: alloc, GasLimit: 30_000_000}))
	signer := types.LatestSignerForChainID(config.ChainID)
	blocks, err := m.GenerateChain(1, func(_ int, b *blockgen.BlockGen) { addTxs(b, signer) })
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(blocks))
	return m, blocks
}
