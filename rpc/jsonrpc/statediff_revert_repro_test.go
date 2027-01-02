package jsonrpc

import (
	"math/big"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/rpccfg"
)

// A transaction that self-destructs a base-existing contract and then reverts (INVALID)
// must leave no trace of the self-destruct in the stateDiff: the revert rolls it back, so
// the account is unchanged. Reproduces mainnet block 17,073,191 tx 112 (an OOG tx whose 10
// internal SELFDESTRUCTs the reference omits but the regressed build reports as deletions).
func TestStateDiffRevertedSelfdestructIsNotReported(t *testing.T) {
	bankKey, err := crypto.GenerateKey()
	require.NoError(t, err)
	bank := crypto.PubkeyToAddress(bankKey.PublicKey)
	funds := new(big.Int).Exp(big.NewInt(10), big.NewInt(20), nil)

	victim := common.HexToAddress("0x00000000000000000000000000000000000d7001")
	factory := common.HexToAddress("0x00000000000000000000000000000000000d7002")
	victimCode := []byte{0x60, 0x00, 0xff} // PUSH1 0; SELFDESTRUCT
	// CALL(gas,victim,0,0,0,0,0) then INVALID (0xfe) -> top frame reverts after the suicide.
	factoryCode := []byte{0x60, 0x00, 0x60, 0x00, 0x60, 0x00, 0x60, 0x00, 0x60, 0x00, 0x73}
	factoryCode = append(factoryCode, victim[:]...)
	factoryCode = append(factoryCode, 0x5a, 0xf1, 0xfe)

	cfg := chain.TestChainBerlinConfig.Copy()
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(&types.Genesis{Config: cfg, Alloc: types.GenesisAlloc{
		victim:  {Balance: big.NewInt(0), Code: victimCode},
		factory: {Balance: big.NewInt(0), Code: factoryCode},
		bank:    {Balance: funds},
	}}), execmoduletester.WithKey(bankKey))
	txn, err := types.SignTx(types.NewTransaction(0, factory, new(uint256.Int), 200_000, uint256.NewInt(1_000_000_000), nil), *types.LatestSignerForChainID(cfg.ChainID), bankKey)
	require.NoError(t, err)
	pack, err := m.GenerateChain(1, func(_ int, b *blockgen.BlockGen) { b.AddTx(txn) })
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(pack))

	api := NewTraceAPI(newBaseApiReadingCodeFromTx(m), m.DB, &rpccfg.TraceApiConfig{})
	n := rpc.BlockNumber(1)
	res, err := api.ReplayBlockTransactions(m.Ctx, rpc.BlockNumberOrHash{BlockNumber: &n}, []string{TraceTypeTrace, TraceTypeStateDiff}, nil)
	require.NoError(t, err)
	require.Len(t, res, 1)

	sd := res[0].StateDiff
	_, victimReported := sd[internedAddress(victim.Hex())]
	require.False(t, victimReported,
		"a self-destruct rolled back by the transaction's revert must not appear in the stateDiff; accounts=%v", keysOf(sd))
}

func keysOf(sd map[accounts.Address]*StateDiffAccount) []string {
	out := make([]string, 0, len(sd))
	for a := range sd {
		out = append(out, a.String())
	}
	return out
}
