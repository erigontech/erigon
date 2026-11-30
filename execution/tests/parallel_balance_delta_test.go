package executiontests

import (
	"context"
	"crypto/ecdsa"
	"math/big"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/p2p/protocols/eth"
)

func TestParallelHubCreditMatchesSerial(t *testing.T) {
	for _, tc := range []struct {
		name        string
		code        []byte
		balance     uint64
		coinbase    bool
		nonce       uint64
		feeFirst    bool
		direct      bool
		laterReader bool
	}{
		{"credit", []byte{0x00}, 120, false, 0, false, false, true},
		{"top-level", []byte{0x60, 0x00, 0x50, 0x00}, 120, false, 0, false, true, false},
		{"observed", []byte{0x47, 0x5f, 0x55, 0x00}, 120, false, 0, false, false, false},
		{"reverted", []byte{0x5f, 0x5f, 0xfd}, 100, false, 0, false, false, false},
		{"coinbase", []byte{0x00}, 120, true, 0, false, false, true},
		{"coinbase-eoa", nil, 120, true, 1, false, false, false},
		{"coinbase-eoa-zero-nonce", nil, 120, true, 0, false, false, false},
		{"coinbase-after-fee", []byte{0x00}, 119, true, 0, true, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkParallelHubCredit(t, tc.code, tc.balance, tc.coinbase, tc.nonce, tc.feeFirst, tc.direct, tc.laterReader, nil)
		})
	}
}

func checkParallelHubCredit(t *testing.T, hubCode []byte, expectedBalance uint64, coinbase bool, nonce uint64, feeFirst, direct, laterReader bool, beneficiary *common.Address) {
	t.Helper()
	n := 20
	if laterReader {
		n++
	}
	oldWorkers := ethconfig.Defaults.Sync.ExecWorkerCount
	t.Cleanup(func() { ethconfig.Defaults.Sync.ExecWorkerCount = oldWorkers })
	ethconfig.Defaults.Sync.ExecWorkerCount = 8
	hub := common.HexToAddress("0x00000000000000000000000000000000000000d3")
	code := append([]byte{0x5f, 0x5f, 0x5f, 0x5f, 0x60, 0x01, 0x73}, hub[:]...)
	code = append(code, 0x61, 0x75, 0x30, 0xf1, 0x50, 0x00)
	alloc := types.GenesisAlloc{hub: {Balance: big.NewInt(100), Code: hubCode, Nonce: nonce}}
	if beneficiary != nil {
		alloc[*beneficiary] = types.GenesisAccount{Balance: big.NewInt(1), Nonce: 1}
	}
	keys := make([]*ecdsa.PrivateKey, n)
	routers := make([]common.Address, n)
	for i := range n {
		key, err := crypto.ToECDSA(common.LeftPadBytes([]byte{byte(i + 1)}, 32))
		require.NoError(t, err)
		keys[i] = key
		alloc[crypto.PubkeyToAddress(key.PublicKey)] = types.GenesisAccount{Balance: big.NewInt(common.Ether)}
		routers[i] = common.BigToAddress(big.NewInt(int64(0x6e0000 + i)))
		routerCode := code
		if feeFirst && i == 0 {
			routerCode = []byte{0x00}
		}
		if laterReader && i == n-1 {
			routerCode = append([]byte{0x73}, hub[:]...)
			routerCode = append(routerCode, 0x31, 0x5f, 0x55, 0x00)
		}
		alloc[routers[i]] = types.GenesisAccount{Balance: big.NewInt(100), Code: routerCode}
	}
	config := chain.TestChainOsakaConfig
	m := execmoduletester.New(t, execmoduletester.WithKey(keys[0]), execmoduletester.WithGenesisSpec(&types.Genesis{Config: config, Alloc: alloc, GasLimit: 30_000_000}))
	signer := types.LatestSignerForChainID(config.ChainID)
	blocks, err := m.GenerateChain(1, func(_ int, b *blockgen.BlockGen) {
		if coinbase {
			b.SetCoinbase(hub)
		}
		for i := range n {
			destination, value := routers[i], uint256.NewInt(0)
			if direct {
				destination, value = hub, uint256.NewInt(1)
			}
			tx := types.NewTransaction(0, destination, value, 100_000, uint256.NewInt(10_000_000_000), nil)
			signed, err := types.SignTx(tx, *signer, keys[i])
			require.NoError(t, err)
			b.AddTx(signed)
		}
	})
	require.NoError(t, err)
	observedBalance := expectedBalance
	if coinbase {
		tip := 10_000_000_000 - blocks.Blocks[0].BaseFee().Uint64()
		expectedBalance += tip * blocks.Blocks[0].GasUsed()
		if laterReader {
			observedBalance += tip * blocks.Receipts[0][n-2].CumulativeGasUsed
		}
	}
	require.NoError(t, m.InsertChain(blocks))
	require.NoError(t, m.DB.ViewTemporal(context.Background(), func(tx kv.TemporalTx) error {
		account, err := m.NewStateReader(tx).ReadAccountData(accounts.InternAddress(hub))
		require.NoError(t, err)
		require.NotNil(t, account)
		require.Equal(t, expectedBalance, account.Balance.Uint64())
		if laterReader {
			balance, found, err := m.NewStateReader(tx).ReadAccountStorage(accounts.InternAddress(routers[n-1]), accounts.InternKey(common.Hash{}))
			require.NoError(t, err)
			require.True(t, found)
			require.Equal(t, *uint256.NewInt(observedBalance), balance)
		}
		if beneficiary != nil {
			beneficiaryAccount, err := m.NewStateReader(tx).ReadAccountData(accounts.InternAddress(*beneficiary))
			require.NoError(t, err)
			require.NotNil(t, beneficiaryAccount)
			require.Equal(t, uint64(121), beneficiaryAccount.Balance.Uint64())
		}
		history, _, err := rawdb.ReadDBCommitmentHistoryEnabled(tx)
		require.NoError(t, err)
		actual, err := m.ReceiptsReader.GetReceipts(context.Background(), config, tx, blocks.Blocks[0], eth.ReceiptsOpts{CommitmentHistoryEnabled: history})
		require.NoError(t, err)
		require.Len(t, actual, n)
		for i := range n {
			serialReceipt, err := blocks.Receipts[0][i].MarshalBinary()
			require.NoError(t, err)
			parallelReceipt, err := actual[i].MarshalBinary()
			require.NoError(t, err)
			require.Equal(t, serialReceipt, parallelReceipt)
			require.Equal(t, blocks.Receipts[0][i].Status, actual[i].Status)
			require.Equal(t, blocks.Receipts[0][i].CumulativeGasUsed, actual[i].CumulativeGasUsed)
			require.Equal(t, blocks.Receipts[0][i].Logs, actual[i].Logs)
		}
		return nil
	}))
}

func TestParallelDeferredCreditSelfdestructMatchesSerial(t *testing.T) {
	beneficiary := common.HexToAddress("0x000000000000000000000000000000000000f001")
	code := append([]byte{0x73}, beneficiary[:]...)
	code = append(code, 0xff)
	checkParallelHubCredit(t, code, 0, false, 0, false, false, false, &beneficiary)
}
