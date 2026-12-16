package jsonrpc

import (
	"fmt"
	"math/big"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/builder"
	"github.com/erigontech/erigon/execution/chain"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/protocol/rules/aura"
	"github.com/erigontech/erigon/execution/protocol/rules/merge"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/state/genesiswrite"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/ethapi"
)

// auraChain is a pre-merge AuRa chain whose validators are a list from genesis, then contracts. Each contract returns
// its validators, marks a slot for each block it runs finalizeChange in, and emits InitiateChange with its validators
// when a transaction calls it.
type auraChain struct {
	m        *execmoduletester.ExecModuleTester
	genesis  *types.Genesis
	engine   *aura.AuRa
	engineDB kv.RwDB
	head     *types.Header
	nonce    uint64
}

var (
	auraSenderKey, _ = crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	auraSender       = crypto.PubkeyToAddress(auraSenderKey.PublicKey)
)

// contractSet is a validator contract from block start on.
type contractSet struct {
	start      uint64
	validators []common.Address
}

func newAuRaChain(t *testing.T, list []common.Address, contracts ...contractSet) *auraChain {
	genesis := chainspec.GnosisGenesisBlock()
	genesis.Config = genesis.Config.Copy()
	auraCfg := *genesis.Config.Aura
	sets := *auraCfg.Validators
	sets.Multi = map[uint64]*chain.ValidatorSetJson{0: {List: list}}
	for i, set := range contracts {
		contract := common.Address{0xaa, byte(i)}
		sets.Multi[set.start] = &chain.ValidatorSetJson{SafeContract: &contract}
		// sstore(selector + NUMBER, selector == finalizeChange), then write the validators as address[].
		code := "6000356000" + "1a" + "80607514" + "90430155" + "6020600052" + fmt.Sprintf("60%02x602052", len(set.validators))
		for i, v := range set.validators {
			code += "73" + v.Hex()[2:] + fmt.Sprintf("60%02x52", 0x40+0x20*i)
		}
		size := 0x40 + 0x20*len(set.validators)
		// A system call jumps to return them; a transaction emits InitiateChange(blockhash(NUMBER - 1), validators).
		code += "33" + "73" + "fffffffffffffffffffffffffffffffffffffffe" + "14" + fmt.Sprintf("61%04x57", len(code)/2+27+44)
		code += "6001430340" + "7f" + aura.EVENT_NAME_HASH.Hex()[2:] + fmt.Sprintf("60%02x6000a200", size)
		code += fmt.Sprintf("5b60%02x6000f3", size)
		genesis.Alloc[contract] = types.GenesisAccount{Code: hexutil.MustDecode("0x" + code), Balance: new(big.Int)}
	}
	auraCfg.Validators = &sets
	genesis.Config.Aura = &auraCfg
	return newAuRaChainFromGenesis(t, genesis)
}

// newAuRaChainFromGenesis starts a chain from an AuRa genesis, with historical commitment for the state roots.
func newAuRaChainFromGenesis(t *testing.T, genesis *types.Genesis) *auraChain {
	previousSchema := statecfg.Schema
	statecfg.EnableHistoricalCommitment()
	t.Cleanup(func() { statecfg.Schema = previousSchema })
	genesis.Alloc[auraSender] = types.GenesisAccount{Balance: big.NewInt(common.Ether)}
	genesisBlock, _, err := genesiswrite.GenesisToBlock(genesis)
	require.NoError(t, err)
	c := &auraChain{genesis: genesis, head: genesisBlock.Header()}
	c.engine, c.engineDB = c.newEngine(t)
	c.m = execmoduletester.New(t, execmoduletester.WithGenesisSpec(genesis), execmoduletester.WithEngine(merge.New(c.engine)))
	require.NoError(t, c.m.DB.Update(t.Context(), func(tx kv.RwTx) error {
		return rawdb.WriteDBCommitmentHistoryEnabled(tx, true)
	}))
	return c
}

func (c *auraChain) newEngine(t *testing.T) (*aura.AuRa, kv.RwDB) {
	db := mdbxtest.NewTestDB(t, dbcfg.ConsensusDB)
	engine, err := aura.NewAuRa(c.genesis.Config.Aura, db)
	require.NoError(t, err)
	return engine, db
}

func (c *auraChain) simulate(t *testing.T, engine *aura.AuRa, base uint64, signers ...common.Address) (SimulationResult, error) {
	blocks := make([]SimulatedBlock, len(signers))
	for i := range blocks {
		blocks[i].BlockOverrides = &ethapi.BlockOverrides{FeeRecipient: &signers[i]}
	}
	return c.simulateBlocks(t, engine, base, blocks)
}

func (c *auraChain) simulateBlocks(t *testing.T, engine *aura.AuRa, base uint64, blocks []SimulatedBlock) (SimulationResult, error) {
	api := newBaseApiForTest(c.m)
	api._engine = merge.New(engine)
	return newEthApiForTest(api, c.m.DB, nil, nil).SimulateV1(t.Context(), SimulationRequest{BlockStateCalls: blocks}, rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(base)))
}

// extend imports one block per signer; the import executes each block and checks its root.
func (c *auraChain) extend(t *testing.T, signers ...common.Address) {
	for _, signer := range signers {
		c.importBlock(t, signer, nil)
	}
}

// signal imports a block signed by signer with a transaction that makes contract emit InitiateChange.
func (c *auraChain) signal(t *testing.T, signer, contract common.Address) {
	c.importBlock(t, signer, &contract)
}

func (c *auraChain) importBlock(t *testing.T, signer common.Address, contract *common.Address) {
	parent := c.head
	header := builder.MakeEmptyHeader(parent, c.genesis.Config, parent.Time+5, nil)
	header.Coinbase = signer
	block := SimulatedBlock{BlockOverrides: &ethapi.BlockOverrides{FeeRecipient: &signer}}
	var txs types.Transactions
	if contract != nil {
		gas, gasPrice, nonce := hexutil.Uint64(100_000), hexutil.U256(*uint256.NewInt(1)), hexutil.Uint64(c.nonce)
		block.Calls = []ethapi.CallArgs{{From: &auraSender, To: contract, Gas: &gas, GasPrice: &gasPrice, Nonce: &nonce}}
		txn, err := types.SignTx(types.NewTransaction(c.nonce, *contract, new(uint256.Int), uint64(gas), uint256.NewInt(1), nil), *types.LatestSignerForChainID(c.genesis.Config.ChainID), auraSenderKey)
		require.NoError(t, err)
		txs = types.Transactions{txn}
		c.nonce++
	}
	result, err := c.simulateBlocks(t, c.engine, parent.Number.Uint64(), []SimulatedBlock{block})
	require.NoError(t, err)
	header.Root, header.ReceiptHash, header.Bloom, header.GasUsed = result[0].StateRoot, result[0].ReceiptsRoot, *result[0].LogsBloom, uint64(result[0].GasUsed)
	header.UncleHash, header.TxHash = empty.UncleHash, types.DeriveSha(txs)
	header.Difficulty = c.engine.CalcDifficulty(nil, header.Time, 0, parent.Difficulty, 0, parent.Hash(), parent.UncleHash, parent.AuRaStep)
	imported := types.NewBlockFromNetwork(header, &types.Body{Transactions: txs}, nil)
	require.NoError(t, c.m.InsertChain(&blockgen.ChainPack{Headers: []*types.Header{header}, Blocks: types.Blocks{imported}, Receipts: make([]types.Receipts, 1), TopBlock: imported}))
	c.head = header
}

// TestSimulateV1AuRaEpochHistory checks two epoch stores the simulation must not use: rows of the node's chain above
// the base, and a store that holds a change's pending epoch without the epoch its finalization stores.
func TestSimulateV1AuRaEpochHistory(t *testing.T) {
	a, b := common.Address(chainspec.GnosisGenesisBlock().Config.Aura.Validators.Multi[0].List[0]), common.Address{0xbb}
	c := newAuRaChain(t, []common.Address{a, b}, contractSet{2, []common.Address{a}})
	branch := []common.Address{a, b, b, a, a}
	before, err := c.simulate(t, c.engine, 0, branch...)
	require.NoError(t, err)
	require.NotEqual(t, before[3].StateRoot, before[4].StateRoot)
	c.extend(t, a, b, a)

	t.Run("divergent finality", func(t *testing.T) {
		fresh, _ := c.newEngine(t)
		freshResult, err := c.simulate(t, fresh, 0, branch...)
		require.NoError(t, err)
		after, err := c.simulate(t, c.engine, 0, branch...)
		require.NoError(t, err)
		for i := range branch {
			require.Equal(t, before[i].StateRoot, freshResult[i].StateRoot, "fresh engine at block %d", i+1)
			require.Equal(t, before[i].StateRoot, after[i].StateRoot, "after importing a different block 3, at block %d", i+1)
		}
	})

	t.Run("incomplete epoch history after witness requests", func(t *testing.T) {
		executed, err := c.simulate(t, c.engine, 3, a)
		require.NoError(t, err)
		require.NotEqual(t, c.head.Root, executed[0].StateRoot)
		snapshot, _ := c.newEngine(t)
		api := newBaseApiForTest(c.m)
		api._engine = merge.New(snapshot)
		eth := newEthApiForTest(api, c.m.DB, nil, nil)
		for _, n := range []rpc.BlockNumber{1, 2} {
			result, err := c.simulate(t, snapshot, 3, a)
			require.NoError(t, err)
			require.Equal(t, executed[0].StateRoot, result[0].StateRoot)
			_, err = eth.GetWitness(t.Context(), rpc.BlockNumberOrHashWithNumber(n))
			require.NoError(t, err)
		}
		result, err := c.simulate(t, snapshot, 3, a)
		require.NoError(t, err)
		require.Equal(t, executed[0].StateRoot, result[0].StateRoot)
	})
}

// TestSimulateV1AuRaHistoryIgnoresOverrides checks that the epochs are rebuilt with the validator sets of the chain's
// history: a state override of the validator contract changes only the blocks it is in.
func TestSimulateV1AuRaHistoryIgnoresOverrides(t *testing.T) {
	a, b := common.Address{0x11}, common.Address{0x22}
	contract := common.Address{0xaa}
	ab := []common.Address{a, b}
	c := newAuRaChain(t, ab, contractSet{2, ab})
	c.extend(t, a, b, a)
	c.signal(t, b, contract)
	simulate := func(t *testing.T, engine *aura.AuRa, base uint64, validator common.Address) (SimulationResult, error) {
		// Only finalizeChange writes a nonzero slot. getValidators returns the supplied set.
		code := hexutil.Bytes(hexutil.MustDecode("0x60003560001a80607514904301556020600052600160205273" + validator.Hex()[2:] + "60405260606000f3"))
		return c.simulateBlocks(t, engine, base, []SimulatedBlock{{
			BlockOverrides: &ethapi.BlockOverrides{FeeRecipient: &a},
			StateOverrides: &ethapi.StateOverrides{accounts.InternAddress(contract): {Code: &code}},
		}})
	}
	t.Run("valid full history", func(t *testing.T) {
		_, err := c.simulate(t, c.engine, 4, a)
		require.NoError(t, err)
		_, err = simulate(t, c.engine, 4, b)
		require.NoError(t, err)
	})
	c.extend(t, a)
	t.Run("partial witness history", func(t *testing.T) {
		partial, _ := c.newEngine(t)
		api := newBaseApiForTest(c.m)
		api._engine = merge.New(partial)
		eth := newEthApiForTest(api, c.m.DB, nil, nil)
		for n := 1; n <= 4; n++ {
			_, err := eth.GetWitness(t.Context(), rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(n)))
			require.NoError(t, err)
		}
		executed, err := c.simulate(t, c.engine, 5, a)
		require.NoError(t, err)
		result, err := c.simulate(t, partial, 5, a)
		require.NoError(t, err)
		require.Equal(t, executed, result)
		// The same incomplete store with a validator that never signs, which delays finality under the override.
		executed, err = simulate(t, c.engine, 5, common.Address{0xcc})
		require.NoError(t, err)
		result, err = simulate(t, partial, 5, common.Address{0xcc})
		require.NoError(t, err)
		require.Equal(t, executed, result)
	})
}

// TestSimulateV1AuRaHistoryIsReadOnly checks that rebuilding the epochs does not run calls in the simulated blocks: one
// block alone must give the root the same block gets in a longer request, which import verifies. The fifth block starts
// inside an epoch, whose validator set the engine read in the block after the epoch.
func TestSimulateV1AuRaHistoryIsReadOnly(t *testing.T) {
	a, b := common.Address{0x11}, common.Address{0x22}
	contract := common.Address{0xaa}
	genesis := chainspec.GnosisGenesisBlock()
	genesis.Config = genesis.Config.Copy()
	cfg := *genesis.Config.Aura
	cfg.Validators = &chain.ValidatorSetJson{Multi: map[uint64]*chain.ValidatorSetJson{
		0: {List: []common.Address{a, b}},
		2: {SafeContract: &contract},
	}}
	genesis.Config.Aura = &cfg
	// getValidators counts calls in slot zero and returns [a, b].
	code := hexutil.MustDecode("0x60003560001a60b71460005401600055" +
		"6020600052600260205273" + a.Hex()[2:] + "60405273" + b.Hex()[2:] + "60605260806000f3")
	genesis.Alloc[contract] = types.GenesisAccount{Code: code, Balance: new(big.Int)}
	c := newAuRaChainFromGenesis(t, genesis)
	all, err := c.simulate(t, c.engine, 0, a, b, a, b, a)
	require.NoError(t, err)
	// extend builds each block from a simulation of it alone and the import checks its root.
	c.extend(t, a, b, a, b, a)
	require.Equal(t, all[4].StateRoot, c.head.Root)
}

// TestSimulateV1AuRaEpochSetAfterEpoch checks that the epochs are rebuilt with the newest epoch's validator set read at
// the block after the epoch, as the engine does, not at the base: a transaction after the epoch shrinks the list the
// contract returns, which would finalize the next contract's start early.
func TestSimulateV1AuRaEpochSetAfterEpoch(t *testing.T) {
	a, b := common.Address{0x11}, common.Address{0x22}
	first, second := common.Address{0xaa}, common.Address{0xab}
	genesis := chainspec.GnosisGenesisBlock()
	genesis.Config = genesis.Config.Copy()
	cfg := *genesis.Config.Aura
	cfg.Validators = &chain.ValidatorSetJson{Multi: map[uint64]*chain.ValidatorSetJson{
		0: {List: []common.Address{a, b}},
		2: {SafeContract: &first},
		6: {SafeContract: &second},
	}}
	genesis.Config.Aura = &cfg
	// A system call gets [a, b] while slot 1 is zero and [a] after it, and marks a slot for each block it runs
	// finalizeChange in; any transaction sets slot 1.
	code := hexutil.MustDecode("0x3373fffffffffffffffffffffffffffffffffffffffe14602057600160015500" +
		"5b60003560001a80607514904301556020600052600154600203806020527" + "3" + a.Hex()[2:] + "6040527" + "3" + b.Hex()[2:] + "606052602002604001" + "6000f3")
	genesis.Alloc[first] = types.GenesisAccount{Code: code, Balance: new(big.Int)}
	genesis.Alloc[second] = types.GenesisAccount{Code: code, Balance: new(big.Int)}
	c := newAuRaChainFromGenesis(t, genesis)
	c.extend(t, a, b, a, b)
	c.signal(t, a, first)
	c.extend(t, a, a)
	// b finalizes the next contract's start, so the block after runs its finalizeChange.
	result, err := c.simulate(t, c.engine, 7, b, a)
	require.NoError(t, err)
	for i, signer := range []common.Address{b, a} {
		c.extend(t, signer)
		require.Equal(t, c.head.Root, result[i].StateRoot, "block %d", 8+i)
	}
}

// TestSimulateV1AuRaSetFromHistory checks that a request starting inside an epoch uses the validator set the engine read
// in the block after the epoch, not one read on the simulated state: with the first contract overridden in block 5 to
// return [a], requests on blocks 3 and 4 must give block 7 the same root.
func TestSimulateV1AuRaSetFromHistory(t *testing.T) {
	a, b := common.Address{0x11}, common.Address{0x22}
	ab := []common.Address{a, b}
	c := newAuRaChain(t, ab, contractSet{2, ab}, contractSet{5, ab})
	c.extend(t, a, b, a, b)
	// Only finalizeChange writes a nonzero slot. getValidators returns [a].
	code := hexutil.Bytes(hexutil.MustDecode("0x60003560001a80607514904301556020600052600160205273" + a.Hex()[2:] + "60405260606000f3"))
	blocks := func(signers ...common.Address) []SimulatedBlock {
		blocks := make([]SimulatedBlock, len(signers))
		for i := range blocks {
			blocks[i].BlockOverrides = &ethapi.BlockOverrides{FeeRecipient: &signers[i]}
		}
		blocks[len(blocks)-3].StateOverrides = &ethapi.StateOverrides{accounts.InternAddress(common.Address{0xaa}): {Code: &code}}
		return blocks
	}
	fromEpoch, err := c.simulateBlocks(t, c.engine, 3, blocks(b, a, b, a))
	require.NoError(t, err)
	require.Equal(t, c.head.Root, fromEpoch[0].StateRoot)
	insideEpoch, err := c.simulateBlocks(t, c.engine, 4, blocks(a, b, a))
	require.NoError(t, err)
	require.Equal(t, fromEpoch[3].StateRoot, insideEpoch[2].StateRoot)
}

// TestSimulateV1AuRaPartialEpochStore simulates on the head of a chain with a store holding only some epoch rows of a
// node that executed it, or rows it would not write: the roots must be the ones import gives the same blocks.
func TestSimulateV1AuRaPartialEpochStore(t *testing.T) {
	a, b, c := common.Address(chainspec.GnosisGenesisBlock().Config.Aura.Validators.Multi[0].List[0]), common.Address{0xbb}, common.Address{0xcc}
	ab := []common.Address{a, b}
	for _, tc := range []struct {
		name             string
		list             []common.Address
		contracts        []contractSet
		signers          []common.Address
		signal           uint64 // the block whose transaction makes the contract emit InitiateChange
		signalAgain      uint64 // a later block that does the same
		epochs, pendings []uint64
		forged           uint64    // the block whose change the stored rows give another validator set
		moved, rehashed  [2]uint64 // an epoch row stored at another block, or under another block's hash
		stale            uint64    // the block that also has an epoch of another branch: the signal's, with the set [a]
		corrupt          uint64    // the block whose epoch row does not decode
		unreadable       []uint64  // the blocks whose epochs hold a validator set proof the engine cannot read
		unreadablePend   uint64    // the block whose pending epoch the engine cannot read
		duplicate        uint64    // the block whose epoch row is also stored under another hash
	}{
		{name: "finalized by the next block", list: ab, contracts: []contractSet{{2, ab}, {4, ab}}, signers: []common.Address{a, b, a, b, a}, epochs: []uint64{0, 3}, pendings: []uint64{2, 4}},
		{name: "finalized by a later block", list: ab, contracts: []contractSet{{2, []common.Address{a}}}, signers: []common.Address{a, b, a}, epochs: []uint64{0}, pendings: []uint64{2}},
		{name: "finalized by its own block", list: []common.Address{a}, contracts: []contractSet{{2, []common.Address{a}}}, signers: []common.Address{a, a}, epochs: []uint64{0}, pendings: []uint64{2}},
		{name: "event finalized at the base", list: ab, contracts: []contractSet{{2, ab}}, signers: []common.Address{a, b, a, b, a}, signal: 4, epochs: []uint64{0, 3}, pendings: []uint64{2}},
		{name: "event not finalized, without its pending epoch", list: ab, contracts: []contractSet{{2, ab}}, signers: []common.Address{a, b, a, b}, signal: 4, epochs: []uint64{0, 3}, pendings: []uint64{2}},
		{name: "event not finalized, with its pending epoch", list: ab, contracts: []contractSet{{2, ab}}, signers: []common.Address{a, b, a, b}, signal: 4, epochs: []uint64{0, 3}, pendings: []uint64{2, 4}},
		{name: "not finalized yet", list: ab, contracts: []contractSet{{2, []common.Address{a}}}, signers: []common.Address{a, b}, epochs: []uint64{0}, pendings: []uint64{2}},
		{name: "every transition", list: ab, contracts: []contractSet{{2, ab}, {4, ab}}, signers: []common.Address{a, b, a, b, a}, epochs: []uint64{0, 3, 5}, pendings: []uint64{2, 4}},
		{name: "a transition missing below another", list: ab, contracts: []contractSet{{2, ab}, {4, ab}}, signers: []common.Address{a, b, a, b, a}, epochs: []uint64{0, 5}, pendings: []uint64{2, 4}},
		{name: "event epoch", list: ab, contracts: []contractSet{{2, ab}}, signers: []common.Address{a, b, a, b, a}, signal: 4, epochs: []uint64{0, 3, 5}, pendings: []uint64{2, 4}},
		{name: "event epoch with another set", list: ab, contracts: []contractSet{{2, ab}}, signers: []common.Address{a, b, a, b, a}, signal: 4, epochs: []uint64{0, 3, 5}, pendings: []uint64{2, 4}, forged: 4},
		{name: "pending event with another set", list: ab, contracts: []contractSet{{2, ab}}, signers: []common.Address{a, b, a, b}, signal: 4, epochs: []uint64{0, 3}, pendings: []uint64{2, 4}, forged: 4},
		// A change signalled up to the block of the epoch that finalizes the change before it is never finalized.
		{name: "event at the epoch of the change before", list: ab, contracts: []contractSet{{2, ab}}, signers: []common.Address{a, b, a, b}, signal: 3, epochs: []uint64{0, 3}, pendings: []uint64{2, 3}},
		{name: "event at the epoch of the change before, at the base", list: ab, contracts: []contractSet{{2, ab}}, signers: []common.Address{a, b, a, b, a, b}, signal: 5, signalAgain: 6, epochs: []uint64{0, 3, 6}, pendings: []uint64{2, 5, 6}},
		{name: "event before the change before is final", list: ab, contracts: []contractSet{{2, ab}}, signers: []common.Address{a, a, a, b, a}, signal: 3, epochs: []uint64{0, 4}, pendings: []uint64{2, 3}},
		{name: "event in the first block of its set", list: ab, contracts: []contractSet{{2, ab}}, signers: []common.Address{a, b, a, b}, signal: 2, epochs: []uint64{0, 3}, pendings: []uint64{2}},
		{name: "epoch at an earlier block", list: ab, contracts: []contractSet{{2, ab}}, signers: []common.Address{a, b, a, b}, epochs: []uint64{0}, pendings: []uint64{2}, moved: [2]uint64{3, 2}},
		{name: "epoch without the genesis epoch", list: ab, contracts: []contractSet{{2, ab}}, signers: []common.Address{a, b, a, b}, epochs: []uint64{3}, pendings: []uint64{2}},
		{name: "epoch of another branch at the same block", list: ab, contracts: []contractSet{{2, ab}}, signers: []common.Address{a, b, a, b}, signal: 4, epochs: []uint64{0, 3}, pendings: []uint64{2, 4}, stale: 3},
		{name: "older epoch also of another branch", list: ab, contracts: []contractSet{{2, ab}, {4, ab}}, signers: []common.Address{a, b, a, b, a}, epochs: []uint64{0, 3, 5}, pendings: []uint64{2, 4}, duplicate: 3},
		{name: "newest epoch that does not decode", list: ab, contracts: []contractSet{{2, ab}}, signers: []common.Address{a, b, a, b}, epochs: []uint64{0, 3}, pendings: []uint64{2}, corrupt: 3},
		{name: "older epoch that does not decode", list: ab, contracts: []contractSet{{2, ab}, {4, ab}}, signers: []common.Address{a, b, a, b, a}, epochs: []uint64{0, 3, 5}, pendings: []uint64{2, 4}, corrupt: 3},
		{name: "first epoch of a contract with an unreadable set proof", list: ab, contracts: []contractSet{{2, ab}}, signers: []common.Address{a, b, a, b}, epochs: []uint64{0, 3}, pendings: []uint64{2}, unreadable: []uint64{3}},
		{name: "event epoch with an unreadable set proof", list: ab, contracts: []contractSet{{2, ab}}, signers: []common.Address{a, b, a, b, a}, signal: 4, epochs: []uint64{0, 3, 5}, pendings: []uint64{2, 4}, unreadable: []uint64{5}},
		{name: "genesis epoch of a contract with an unreadable set proof", list: ab, contracts: []contractSet{{0, ab}}, signers: []common.Address{a, b, a}, epochs: []uint64{0}, unreadable: []uint64{0}},
		{name: "pending first epoch of a contract that the engine cannot read", list: ab, contracts: []contractSet{{2, []common.Address{a}}}, signers: []common.Address{a, b}, epochs: []uint64{0}, pendings: []uint64{2}, unreadablePend: 2},
		{name: "pending event that the engine cannot read", list: ab, contracts: []contractSet{{2, ab}}, signers: []common.Address{a, b, a, b}, signal: 4, epochs: []uint64{0, 3}, pendings: []uint64{2, 4}, unreadablePend: 4},
		{name: "epoch at a later block", list: ab, contracts: []contractSet{{2, ab}}, signers: []common.Address{a, b, a, b}, epochs: []uint64{0}, pendings: []uint64{2}, moved: [2]uint64{3, 4}},
		{name: "epoch under another hash", list: ab, contracts: []contractSet{{2, ab}}, signers: []common.Address{a, b, a, b}, epochs: []uint64{0}, pendings: []uint64{2}, rehashed: [2]uint64{3, 4}},
		// The engine's finality does not know a signer outside the epoch's set. It finalizes nothing while such a block
		// is in its window, so a change that the window passes is never finalized.
		{name: "unknown signer before an unfinalized change", list: ab, contracts: []contractSet{{2, ab}}, signers: []common.Address{a, c, a}, epochs: []uint64{0}, pendings: []uint64{2}},
		{name: "unknown signer around a passed change", list: ab, contracts: []contractSet{{2, ab}}, signers: []common.Address{a, c, a, b}, epochs: []uint64{0}, pendings: []uint64{2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			chain := newAuRaChain(t, tc.list, tc.contracts...)
			for i, signer := range tc.signers {
				if n := uint64(i + 1); n == tc.signal || n == tc.signalAgain {
					chain.signal(t, signer, common.Address{0xaa})
				} else {
					chain.extend(t, signer)
				}
			}
			base := chain.head.Number.Uint64()
			partial, partialDB := chain.newEngine(t)
			canonical := func(n uint64) (hash common.Hash) {
				require.NoError(t, chain.m.DB.View(t.Context(), func(tx kv.Tx) (err error) {
					hash, err = rawdb.ReadCanonicalHash(tx, n)
					return err
				}))
				return hash
			}
			// forge gives the change in an event proof the validator set [validator].
			forge := func(proof []byte, validator common.Address) []byte {
				var p aura.ValidatorSetProof
				require.NoError(t, rlp.DecodeBytes(proof, &p))
				for _, r := range p.Receipts {
					for _, l := range r.Logs {
						l.Data = append(append(common.LeftPadBytes([]byte{0x20}, 32), common.LeftPadBytes([]byte{1}, 32)...), common.LeftPadBytes(validator[:], 32)...)
					}
				}
				forged, err := rlp.EncodeToBytes(&p)
				require.NoError(t, err)
				return forged
			}
			copyRows := func(numbers []uint64, read func(kv.Tx, uint64, common.Hash) ([]byte, error), write func(kv.RwTx, uint64, common.Hash, []byte) error) {
				for _, n := range numbers {
					hash := canonical(n)
					var row []byte
					require.NoError(t, chain.engineDB.View(t.Context(), func(tx kv.Tx) (err error) {
						row, err = read(tx, n, hash)
						return err
					}))
					require.NotNil(t, row, "no row at %d", n)
					if tc.forged > 0 && tc.forged == n {
						row = forge(row, b)
					}
					var epoch aura.EpochTransitionProof
					if rlp.DecodeBytes(row, &epoch) == nil && epoch.SignalNumber == tc.forged && tc.forged > 0 {
						epoch.SetProof = forge(epoch.SetProof, b)
						var err error
						row, err = rlp.EncodeToBytes(&epoch)
						require.NoError(t, err)
					}
					if tc.moved[0] == n {
						n, hash = tc.moved[1], canonical(tc.moved[1])
					}
					if tc.rehashed[0] == n {
						hash = canonical(tc.rehashed[1])
					}
					require.NoError(t, partialDB.Update(t.Context(), func(tx kv.RwTx) error { return write(tx, n, hash, row) }))
				}
			}
			epochs := tc.epochs
			for _, n := range []uint64{tc.moved[0], tc.rehashed[0]} {
				if n > 0 {
					epochs = append(epochs, n)
				}
			}
			copyRows(epochs, rawdb.ReadEpoch, rawdb.WriteEpoch)
			copyRows(tc.pendings, rawdb.ReadPendingEpoch, rawdb.WritePendingEpoch)
			if tc.duplicate > 0 {
				var row []byte
				require.NoError(t, chain.engineDB.View(t.Context(), func(tx kv.Tx) (err error) {
					row, err = rawdb.ReadEpoch(tx, tc.duplicate, canonical(tc.duplicate))
					return err
				}))
				require.NoError(t, partialDB.Update(t.Context(), func(tx kv.RwTx) error {
					return rawdb.WriteEpoch(tx, tc.duplicate, common.Hash{0xff, 0xff, 0xff}, row)
				}))
			}
			if tc.corrupt > 0 {
				require.NoError(t, partialDB.Update(t.Context(), func(tx kv.RwTx) error {
					return rawdb.WriteEpoch(tx, tc.corrupt, canonical(tc.corrupt), []byte{0x01})
				}))
			}
			if n := tc.unreadablePend; n > 0 {
				unreadable, err := rlp.EncodeToBytes(&aura.ValidatorSetProof{Header: chain.head})
				require.NoError(t, err)
				require.NoError(t, partialDB.Update(t.Context(), func(tx kv.RwTx) error {
					return rawdb.WritePendingEpoch(tx, n, canonical(n), unreadable)
				}))
			}
			for _, n := range tc.unreadable {
				// A receipt-less proof decodes as no proof epochSet can read: neither a first set's nor one with an event.
				unreadable, err := rlp.EncodeToBytes(&aura.ValidatorSetProof{Header: chain.head})
				require.NoError(t, err)
				require.NoError(t, partialDB.Update(t.Context(), func(tx kv.RwTx) error {
					row, err := rawdb.ReadEpoch(tx, n, canonical(n))
					require.NoError(t, err)
					var epoch aura.EpochTransitionProof
					require.NoError(t, rlp.DecodeBytes(row, &epoch))
					epoch.SetProof = unreadable
					if row, err = rlp.EncodeToBytes(&epoch); err != nil {
						return err
					}
					return rawdb.WriteEpoch(tx, n, canonical(n), row)
				}))
			}
			if tc.stale > 0 {
				var pending []byte
				require.NoError(t, chain.engineDB.View(t.Context(), func(tx kv.Tx) (err error) {
					pending, err = rawdb.ReadPendingEpoch(tx, tc.signal, canonical(tc.signal))
					return err
				}))
				row, err := rlp.EncodeToBytes(&aura.EpochTransitionProof{SignalNumber: tc.signal, SetProof: forge(pending, a)})
				require.NoError(t, err)
				require.NoError(t, partialDB.Update(t.Context(), func(tx kv.RwTx) error {
					return rawdb.WriteEpoch(tx, tc.stale, common.Hash{0xff, 0xff, 0xff}, row)
				}))
			}
			// Two blocks: a change the first one finalizes runs finalizeChange in the second.
			result, err := chain.simulate(t, partial, base, a, a)
			require.NoError(t, err)
			for i := range result {
				chain.extend(t, a)
				require.Equal(t, chain.head.Root, result[i].StateRoot, "block %d", base+uint64(i)+1)
			}
		})
	}
}
