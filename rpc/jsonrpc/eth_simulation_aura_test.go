package jsonrpc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"math/rand"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/kv/prune"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/builder"
	"github.com/erigontech/erigon/execution/chain"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/execmodule"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	protocolrules "github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/protocol/rules/aura"
	"github.com/erigontech/erigon/execution/protocol/rules/merge"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/ethapi"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/rpccfg"
	"github.com/erigontech/erigon/rpc/rpchelper"
)

// auraChain is a pre-merge AuRa chain whose validators are a list from genesis, then contracts. Each contract returns
// its validators, marks a slot for each block it runs finalizeChange in, and emits InitiateChange with its validators
// when a transaction calls it.
type auraChain struct {
	m       *execmoduletester.ExecModuleTester
	genesis *types.Genesis
	engine  *aura.AuRa
	epochs  kv.RwDB    // the engine's epoch rows
	builder *aura.AuRa // simulates the blocks to import, so the engine's copies start without rebuilt epochs
	head    *types.Header
	nonce   uint64
	txData  []byte // the input of the transactions that call a contract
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
func newAuRaChainFromGenesis(t *testing.T, genesis *types.Genesis, opts ...execmoduletester.Option) *auraChain {
	previousSchema := statecfg.Schema
	statecfg.EnableHistoricalCommitment()
	t.Cleanup(func() { statecfg.Schema = previousSchema })
	genesis.Alloc[auraSender] = types.GenesisAccount{Balance: big.NewInt(common.Ether)}
	c := &auraChain{genesis: genesis}
	c.epochs, c.builder = mdbxtest.NewTestDB(t, dbcfg.ConsensusDB), c.newEngine(t)
	c.engine = c.engineOn(t, c.epochs)
	c.m = execmoduletester.New(t, append(opts, execmoduletester.WithGenesisSpec(genesis), execmoduletester.WithEngine(merge.New(c.engine)))...)
	c.head = c.m.Genesis.Header()
	require.NoError(t, c.m.DB.Update(t.Context(), func(tx kv.RwTx) error {
		return rawdb.WriteDBCommitmentHistoryEnabled(tx, true)
	}))
	return c
}

func (c *auraChain) newEngine(t *testing.T) *aura.AuRa {
	return c.engineOn(t, mdbxtest.NewTestDB(t, dbcfg.ConsensusDB))
}

// engineOn returns a new engine with db as its epoch store. Its copies do not use the store, so engines that only
// serve requests can share one.
func (c *auraChain) engineOn(t *testing.T, db kv.RwDB) *aura.AuRa {
	engine, err := aura.NewAuRa(c.genesis.Config.Aura, db)
	require.NoError(t, err)
	return engine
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
	return newEthApiForTest(api, c.m.DB, nil, nil).SimulateV1(t.Context(), SimulationRequest{BlockStateCalls: blocks}, new(rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(base))))
}

// extend imports one block per signer; the import executes each block and checks its root.
func (c *auraChain) extend(t *testing.T, signers ...common.Address) {
	for _, signer := range signers {
		c.importBlock(t, signer, nil, 0)
	}
}

// signal imports a block of signer with a transaction that makes contract emit InitiateChange.
func (c *auraChain) signal(t *testing.T, signer, contract common.Address) {
	c.importBlock(t, signer, &contract, 0)
}

// importBlock imports a block with signer as its coinbase.
func (c *auraChain) importBlock(t *testing.T, signer common.Address, contract *common.Address, gasLimit uint64) {
	block := c.buildBlock(t, signer, contract, gasLimit)
	require.NoError(t, c.m.InsertChain(block))
	c.head = block.Headers[0]
}

// buildBlock returns the next block of signer, with a transaction to contract if set, ready to import.
func (c *auraChain) buildBlock(t *testing.T, signer common.Address, contract *common.Address, gasLimit uint64) *blockgen.ChainPack {
	parent := c.head
	header := builder.MakeEmptyHeader(parent, c.genesis.Config, parent.Time+5, nil)
	header.Coinbase = signer
	block := simulatedBlock(signer, contract, c.nonce)
	if contract != nil && c.txData != nil {
		block.Calls[0].Data = (*hexutil.Bytes)(&c.txData)
	}
	if gasLimit > 0 {
		header.GasLimit = gasLimit
		block.BlockOverrides.GasLimit = (*hexutil.Uint64)(&gasLimit)
	}
	var txs types.Transactions
	if contract != nil {
		txn, err := types.SignTx(types.NewTransaction(c.nonce, *contract, new(uint256.Int), uint64(*block.Calls[0].Gas), uint256.NewInt(1), c.txData), *types.LatestSignerForChainID(c.genesis.Config.ChainID), auraSenderKey)
		require.NoError(t, err)
		txs = types.Transactions{txn}
		c.nonce++
	}
	result, err := c.simulateBlocks(t, c.builder, parent.Number.Uint64(), []SimulatedBlock{block})
	require.NoError(t, err)
	header.Root, header.ReceiptHash, header.Bloom, header.GasUsed = result[0].StateRoot, result[0].ReceiptsRoot, *result[0].LogsBloom, uint64(result[0].GasUsed)
	header.UncleHash, header.TxHash = empty.UncleHash, types.DeriveSha(txs)
	header.Difficulty = c.engine.CalcDifficulty(nil, header.Time, 0, parent.Difficulty, 0, parent.Hash(), parent.UncleHash, parent.AuRaStep)
	imported := types.NewBlockFromNetwork(header, &types.Body{Transactions: txs}, nil)
	return &blockgen.ChainPack{Headers: []*types.Header{header}, Blocks: types.Blocks{imported}, Receipts: make([]types.Receipts, 1), TopBlock: imported}
}

// simulatedBlock returns a block signed by signer that, if contract is set, calls it from auraSender with nonce.
func simulatedBlock(signer common.Address, contract *common.Address, nonce uint64) SimulatedBlock {
	block := SimulatedBlock{BlockOverrides: &ethapi.BlockOverrides{FeeRecipient: &signer}}
	if contract != nil {
		gas, gasPrice, n := hexutil.Uint64(100_000), hexutil.U256(*uint256.NewInt(1)), hexutil.Uint64(nonce)
		block.Calls = []ethapi.CallArgs{{From: &auraSender, To: contract, Gas: &gas, GasPrice: &gasPrice, Nonce: &n}}
	}
	return block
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
		fresh := c.newEngine(t)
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
		snapshot := c.newEngine(t)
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
// history: a state override of the validator contract changes only the blocks it is in. The override in block 6 must
// give the root one request from genesis gives, which runs the change signalled in block 4 on simulated blocks instead
// of rebuilding it.
func TestSimulateV1AuRaHistoryIgnoresOverrides(t *testing.T) {
	a, b := common.Address{0x11}, common.Address{0x22}
	contract := common.Address{0xaa}
	ab := []common.Address{a, b}
	c := newAuRaChain(t, ab, contractSet{2, ab})
	c.extend(t, a, b, a)
	c.signal(t, b, contract)
	executed, err := c.simulate(t, c.engine, 4, a)
	require.NoError(t, err)
	c.extend(t, a)
	require.Equal(t, c.head.Root, executed[0].StateRoot)

	// Only finalizeChange writes a nonzero slot. getValidators returns a validator that never signs, which delays
	// finality where the rebuild would read it.
	code := hexutil.Bytes(hexutil.MustDecode("0x60003560001a80607514904301556020600052600160205273" + common.Address{0xcc}.Hex()[2:] + "60405260606000f3"))
	overridden := simulatedBlock(a, nil, 0)
	overridden.StateOverrides = &ethapi.StateOverrides{accounts.InternAddress(contract): {Code: &code}}
	fromGenesis, err := c.simulateBlocks(t, c.engine, 0, []SimulatedBlock{
		simulatedBlock(a, nil, 0), simulatedBlock(b, nil, 0), simulatedBlock(a, nil, 0),
		simulatedBlock(b, &contract, 0), simulatedBlock(a, nil, 0), overridden,
	})
	require.NoError(t, err)
	require.Equal(t, c.head.Root, fromGenesis[4].StateRoot)
	fromHistory, err := c.simulateBlocks(t, c.engine, 5, []SimulatedBlock{overridden})
	require.NoError(t, err)
	require.Equal(t, fromGenesis[5].StateRoot, fromHistory[0].StateRoot)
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
// the block after the epoch, as the engine does, not at the epoch or at the base: finalizeChange extends the list the
// contract returns and a later transaction shrinks it, and the shorter list would finalize the next contract's start early.
func TestSimulateV1AuRaEpochSetAfterEpoch(t *testing.T) {
	a, b := common.Address{0x11}, common.Address{0x22}
	first, second := common.Address{0xaa}, common.Address{0xab}
	genesis := chainspec.GnosisGenesisBlock()
	genesis.Config = genesis.Config.Copy()
	cfg := *genesis.Config.Aura
	cfg.Validators = &chain.ValidatorSetJson{Multi: map[uint64]*chain.ValidatorSetJson{
		0: {List: []common.Address{a, b}},
		3: {SafeContract: &first}, // block 1 runs finalizeChange of a contract that starts at block 2
		7: {SafeContract: &second},
	}}
	genesis.Config.Aura = &cfg
	// A system call gets [a, b] while slot 1 is set and [a] otherwise, and marks a slot for each block it runs
	// finalizeChange in. finalizeChange sets slot 1, any transaction clears it.
	code := hexutil.MustDecode("0x3373fffffffffffffffffffffffffffffffffffffffe14602057600060015500" +
		"5b60003560001a806075148060015417600155904301556020600052600154600101806020527" + "3" + a.Hex()[2:] + "6040527" + "3" + b.Hex()[2:] + "606052602002604001" + "6000f3")
	genesis.Alloc[first] = types.GenesisAccount{Code: code, Balance: new(big.Int)}
	genesis.Alloc[second] = types.GenesisAccount{Code: code, Balance: new(big.Int)}
	c := newAuRaChainFromGenesis(t, genesis)
	c.extend(t, a, b, a, b, a)
	c.signal(t, a, first)
	c.extend(t, a, a)
	// b finalizes the next contract's start, so the block after runs its finalizeChange.
	result, err := c.simulate(t, c.engine, 8, b, a)
	require.NoError(t, err)
	for i, signer := range []common.Address{b, a} {
		c.extend(t, signer)
		require.Equal(t, c.head.Root, result[i].StateRoot, "block %d", 9+i)
	}
}

// TestSimulateV1AuRaPrunedHistory checks that a node without the logs the epochs are rebuilt from returns the pruning
// error: pruned logs would look like a chain without changes. An engine whose copies rebuilt the epochs before needs
// only the logs after the newest of them.
func TestSimulateV1AuRaPrunedHistory(t *testing.T) {
	a, b := common.Address{0x11}, common.Address{0x22}
	ab := []common.Address{a, b}
	c := newAuRaChain(t, ab, contractSet{2, ab})
	c.extend(t, a, b, a, b)
	api := newBaseApiForTest(c.m)
	api._engine = merge.New(c.engine)
	api._pruneMode.Store(&prune.Mode{Initialised: true, History: prune.Distance(2), Blocks: prune.KeepAllBlocksPruneMode})
	request := SimulationRequest{BlockStateCalls: []SimulatedBlock{{}}}
	_, err := newEthApiForTest(api, c.m.DB, nil, nil).SimulateV1(t.Context(), request, new(rpc.BlockNumberOrHashWithNumber(4)))
	require.ErrorIs(t, err, state.ErrPruned)
	api._engine = merge.New(c.builder)
	_, err = newEthApiForTest(api, c.m.DB, nil, nil).SimulateV1(t.Context(), request, new(rpc.BlockNumberOrHashWithNumber(4)))
	require.NoError(t, err)
}

// TestSimulateV1AuRaMissingAncestor checks that a request fails when an ancestor cannot be read by hash, whether the
// epochs rebuilt before the first block or the finality walk of a simulated block reads it: the engine would read it as
// nothing finalized, as when it would skip finalizeChange in block 3.
func TestSimulateV1AuRaMissingAncestor(t *testing.T) {
	a, b := common.Address{0x11}, common.Address{0x22}
	for _, tc := range []struct {
		name      string
		list      []common.Address
		contracts []contractSet
	}{
		{name: "rebuilt epochs", list: []common.Address{a}, contracts: []contractSet{{2, []common.Address{a}}}},
		{name: "finality walk", list: []common.Address{a, b}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newAuRaChain(t, tc.list, tc.contracts...)
			c.extend(t, a, a)
			require.NoError(t, c.m.DB.Update(t.Context(), func(tx kv.RwTx) error {
				hash, err := rawdb.ReadCanonicalHash(tx, 1)
				if err != nil {
					return err
				}
				return tx.Delete(kv.HeaderNumber, hash[:])
			}))
			_, err := c.simulate(t, c.engine, 2, a)
			require.ErrorIs(t, err, protocolrules.ErrUnknownAncestor)
		})
	}
}

// TestSimulateV1AuRaMissingAncestorSharesNothing checks that a request shares no epoch that it finds after a missing
// ancestor, here block 1: the next request fails too, and once the header is back the engine answers as a new engine does.
func TestSimulateV1AuRaMissingAncestorSharesNothing(t *testing.T) {
	a, b := common.Address{0x11}, common.Address{0x22}
	c := newAuRaChain(t, []common.Address{a}, contractSet{2, []common.Address{a, b}}, contractSet{5, []common.Address{a, b}})
	c.extend(t, a, a, a, a, a, a)
	want, err := c.simulate(t, c.newEngine(t), 6, b, a)
	require.NoError(t, err)
	var hash common.Hash
	var number []byte
	require.NoError(t, c.m.DB.Update(t.Context(), func(tx kv.RwTx) (err error) {
		if hash, err = rawdb.ReadCanonicalHash(tx, 1); err != nil {
			return err
		}
		if number, err = tx.GetOne(kv.HeaderNumber, hash[:]); err != nil {
			return err
		}
		number = slices.Clone(number)
		return tx.Delete(kv.HeaderNumber, hash[:])
	}))
	engine := c.newEngine(t)
	for range 2 {
		_, err = c.simulate(t, engine, 6, b, a)
		require.ErrorIs(t, err, protocolrules.ErrUnknownAncestor)
	}
	require.NoError(t, c.m.DB.Update(t.Context(), func(tx kv.RwTx) error { return tx.Put(kv.HeaderNumber, hash[:], number) }))
	got, err := c.simulate(t, engine, 6, b, a)
	require.NoError(t, err)
	require.Equal(t, want, got)
}

// TestSimulateV1AuRaMissingGenesisMarker checks that a request fails when the canonical genesis header is missing while
// the API has genesis cached: the genesis epoch would get no hash, and the engine would load no validator set for it.
// The request is on a new engine, as it would start from the epochs the first one rebuilt.
func TestSimulateV1AuRaMissingGenesisMarker(t *testing.T) {
	a := common.Address{0x11}
	c := newAuRaChain(t, []common.Address{a}, contractSet{2, []common.Address{a}})
	c.extend(t, a, a)
	api := newBaseApiForTest(c.m)
	api._engine = merge.New(c.engine)
	eth := newEthApiForTest(api, c.m.DB, nil, nil)
	request := SimulationRequest{BlockStateCalls: []SimulatedBlock{simulatedBlock(a, nil, 0)}}
	_, err := eth.SimulateV1(t.Context(), request, new(rpc.BlockNumberOrHashWithNumber(2)))
	require.NoError(t, err)
	require.NoError(t, c.m.DB.Update(t.Context(), func(tx kv.RwTx) error {
		return tx.Delete(kv.HeaderCanonical, hexutil.EncodeTs(0))
	}))
	api._engine = merge.New(c.newEngine(t))
	_, err = eth.SimulateV1(t.Context(), request, new(rpc.BlockNumberOrHashWithNumber(2)))
	require.ErrorIs(t, err, protocolrules.ErrUnknownAncestor)
}

// TestSystemCallAfterMissingCanonicalHash checks that a system call on history fails when BLOCKHASH reads a block
// without a canonical hash, instead of reading zero.
func TestSystemCallAfterMissingCanonicalHash(t *testing.T) {
	a, contract := common.Address{0x11}, common.Address{0xbb}
	genesis := chainspec.GnosisGenesisBlock()
	genesis.Config = genesis.Config.Copy()
	cfg := *genesis.Config.Aura
	cfg.Validators = &chain.ValidatorSetJson{Multi: map[uint64]*chain.ValidatorSetJson{0: {List: []common.Address{a}}}}
	genesis.Config.Aura = &cfg
	// Returns BLOCKHASH(2).
	genesis.Alloc[contract] = types.GenesisAccount{Code: hexutil.MustDecode("0x60024060005260206000f3"), Balance: new(big.Int)}
	c := newAuRaChainFromGenesis(t, genesis)
	c.extend(t, a, a, a)
	eth := newEthApiForTest(newBaseApiForTest(c.m), c.m.DB, nil, nil)
	call := func() ([]byte, error) {
		tx, err := c.m.DB.BeginTemporalRo(t.Context())
		require.NoError(t, err)
		defer tx.Rollback()
		return eth.systemCallAfter(t.Context(), tx, genesis.Config, 3, accounts.InternAddress(contract), nil)
	}
	out, err := call()
	require.NoError(t, err)
	var block2 common.Hash
	require.NoError(t, c.m.DB.Update(t.Context(), func(tx kv.RwTx) (err error) {
		if block2, err = rawdb.ReadCanonicalHash(tx, 2); err != nil {
			return err
		}
		return tx.Delete(kv.HeaderCanonical, hexutil.EncodeTs(2))
	}))
	require.Equal(t, block2, common.BytesToHash(out))
	_, err = call()
	require.ErrorIs(t, err, protocolrules.ErrUnknownAncestor)
}

// TestSimulateV1AuRaChangeInRequest checks a validator set change signalled inside a request on genesis, in block 1 for
// the contract set from block 2: its pending epoch, its finalization and finalizeChange all happen on simulated blocks,
// whose roots must be the ones import gives.
func TestSimulateV1AuRaChangeInRequest(t *testing.T) {
	a, b, contract := common.Address{0x11}, common.Address{0x22}, common.Address{0xaa}
	ab := []common.Address{a, b}
	c := newAuRaChain(t, ab, contractSet{2, ab})
	signers := []common.Address{a, b, a, b, a}
	blocks := make([]SimulatedBlock, len(signers))
	for i, signer := range signers {
		blocks[i] = simulatedBlock(signer, nil, 0)
	}
	blocks[0] = simulatedBlock(a, &contract, c.nonce)
	result, err := c.simulateBlocks(t, c.newEngine(t), 0, blocks)
	require.NoError(t, err)
	for i, signer := range signers {
		if i == 0 {
			c.signal(t, signer, contract)
		} else {
			c.extend(t, signer)
		}
		require.Equal(t, c.head.Root, result[i].StateRoot, "block %d", i+1)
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

// auraEpochChain is a chain with validator set changes: the signers of its blocks, and the blocks whose transaction
// makes the first contract emit InitiateChange.
type auraEpochChain struct {
	name      string
	list      []common.Address
	contracts []contractSet
	signers   []common.Address
	signals   []uint64
}

func auraEpochChains() []auraEpochChain {
	a, b, c := common.Address(chainspec.GnosisGenesisBlock().Config.Aura.Validators.Multi[0].List[0]), common.Address{0xbb}, common.Address{0xcc}
	ab := []common.Address{a, b}
	return []auraEpochChain{
		{name: "finalized by the next block", list: ab, contracts: []contractSet{{2, ab}, {4, ab}}, signers: []common.Address{a, b, a, b, a}},
		{name: "finalized by a later block", list: ab, contracts: []contractSet{{2, []common.Address{a}}}, signers: []common.Address{a, b, a}},
		{name: "finalized by its own block", list: []common.Address{a}, contracts: []contractSet{{2, []common.Address{a}}}, signers: []common.Address{a, a}},
		{name: "event finalized at the base", list: ab, contracts: []contractSet{{2, ab}}, signers: []common.Address{a, b, a, b, a}, signals: []uint64{4}},
		{name: "event not finalized", list: ab, contracts: []contractSet{{2, ab}}, signers: []common.Address{a, b, a, b}, signals: []uint64{4}},
		{name: "change right after an epoch with another set", list: ab, contracts: []contractSet{{2, []common.Address{a}}, {4, ab}}, signers: []common.Address{a, b, a, a}},
		{name: "not finalized yet", list: ab, contracts: []contractSet{{2, []common.Address{a}}}, signers: []common.Address{a, b}},
		// A change signalled up to the block of the epoch that finalizes the change before it is never finalized.
		{name: "event at the epoch of the change before", list: ab, contracts: []contractSet{{2, ab}}, signers: []common.Address{a, b, a, b}, signals: []uint64{3}},
		{name: "event at the epoch of the change before, at the base", list: ab, contracts: []contractSet{{2, ab}}, signers: []common.Address{a, b, a, b, a, b}, signals: []uint64{5, 6}},
		{name: "event before the change before is final", list: ab, contracts: []contractSet{{2, ab}}, signers: []common.Address{a, a, a, b, a}, signals: []uint64{3}},
		{name: "event in the first block of its set", list: ab, contracts: []contractSet{{2, ab}}, signers: []common.Address{a, b, a, b}, signals: []uint64{2}},
		{name: "first epoch of a contract", list: ab, contracts: []contractSet{{2, ab}}, signers: []common.Address{a, b, a, b}},
		{name: "contract from genesis", list: ab, contracts: []contractSet{{0, ab}}, signers: []common.Address{a, b, a}},
		// The engine's finality does not know a signer outside the epoch's set. It finalizes nothing while such a block
		// is in its window, so a change that the window passes is never finalized.
		{name: "unknown signer before an unfinalized change", list: ab, contracts: []contractSet{{2, ab}}, signers: []common.Address{a, c, a}},
		{name: "unknown signer around a passed change", list: ab, contracts: []contractSet{{2, ab}}, signers: []common.Address{a, c, a, b}},
		// Several epochs: a change that is final late, two signals before the first is final, and one left pending.
		{name: "several changes", list: ab, contracts: []contractSet{{2, ab}}, signers: []common.Address{a, b, a, b, a, b, a, a, a, a, a, b, a, b, b, b, b, a}, signals: []uint64{4, 8, 9, 15}},
	}
}

func (tc auraEpochChain) build(t *testing.T) *auraChain {
	chain := newAuRaChain(t, tc.list, tc.contracts...)
	for i, signer := range tc.signers {
		if slices.Contains(tc.signals, uint64(i+1)) {
			chain.signal(t, signer, common.Address{0xaa})
		} else {
			chain.extend(t, signer)
		}
	}
	return chain
}

// TestSimulateV1AuRaEpochReplay simulates on the head of chains with validator set changes, on an engine with an empty
// store as after snapshot sync: the epochs rebuilt from history must give the roots import gives the same blocks.
func TestSimulateV1AuRaEpochReplay(t *testing.T) {
	a := common.Address(chainspec.GnosisGenesisBlock().Config.Aura.Validators.Multi[0].List[0])
	for _, tc := range auraEpochChains() {
		t.Run(tc.name, func(t *testing.T) {
			chain := tc.build(t)
			base := chain.head.Number.Uint64()
			empty := chain.newEngine(t)
			// Two blocks: a change the first one finalizes runs finalizeChange in the second.
			result, err := chain.simulate(t, empty, base, a, a)
			require.NoError(t, err)
			for i := range result {
				chain.extend(t, a)
				require.Equal(t, chain.head.Root, result[i].StateRoot, "block %d", base+uint64(i)+1)
			}
		})
	}
}

// TestSimulateV1AuRaWithoutEpochData simulates on a block after genesis with an engine whose AuRa store is empty, as on a
// node that took the AuRa blocks from snapshots: the blocks must get the roots import gives.
func TestSimulateV1AuRaWithoutEpochData(t *testing.T) {
	genesis := chainspec.GnosisGenesisBlock()
	validator := common.Address(genesis.Config.Aura.Validators.Multi[0].List[0])
	c := newAuRaChainFromGenesis(t, genesis)
	c.extend(t, validator)
	result, err := c.simulate(t, c.newEngine(t), 1, validator, validator)
	require.NoError(t, err)
	for i := range result {
		c.extend(t, validator)
		require.Equal(t, c.head.Root, result[i].StateRoot, "block %d", i+2)
	}
}

// TestSimulateV1AuRaValidatorContract finalizes a validator set change in block 2, so block 3 starts with
// finalizeChange, which writes a storage slot. One request over blocks 1 to 3 must give the roots of the imported
// blocks, also on a node without epoch data, before and after trace_block(1) stores the genesis epoch, which alone does
// not cover the change.
func TestSimulateV1AuRaValidatorContract(t *testing.T) {
	validator := common.Address(chainspec.GnosisGenesisBlock().Config.Aura.Validators.Multi[0].List[0])
	one := []common.Address{validator}
	c := newAuRaChain(t, one, contractSet{2, one})
	var roots []common.Hash
	for range 3 {
		c.extend(t, validator)
		roots = append(roots, c.head.Root)
	}
	snapshotNode := c.newEngine(t)
	for _, engine := range []*aura.AuRa{c.engine, snapshotNode} {
		result, err := c.simulate(t, engine, 0, validator, validator, validator)
		require.NoError(t, err)
		require.Equal(t, roots, []common.Hash{result[0].StateRoot, result[1].StateRoot, result[2].StateRoot})
		result, err = c.simulate(t, engine, 2, validator)
		require.NoError(t, err)
		require.Equal(t, roots[2], result[0].StateRoot)
	}

	base := newBaseApiForTest(c.m)
	base._engine = merge.New(snapshotNode)
	_, err := NewTraceAPI(base, c.m.DB, &rpccfg.TraceApiConfig{}).Block(t.Context(), 1, nil)
	require.NoError(t, err)
	result, err := c.simulate(t, snapshotNode, 2, validator)
	require.NoError(t, err)
	require.Equal(t, roots[2], result[0].StateRoot)
}

// TestAuRaImportWithMissingHeader imports a block whose finality proof needs a header the node does not find: the
// import ends as a failure of the node, and the block is not called invalid.
func TestAuRaImportWithMissingHeader(t *testing.T) {
	a, b := common.Address{0x11}, common.Address{0x22}
	ab := []common.Address{a, b}
	c := newAuRaChain(t, ab, contractSet{3, ab})
	c.extend(t, a, b, a)
	third := c.head
	c.extend(t, a)
	fifth := c.buildBlock(t, b, nil, 0) // finalizes the change of the third block
	require.NoError(t, c.m.DB.Update(t.Context(), func(tx kv.RwTx) error {
		rawdb.DeleteHeader(tx, third.Hash(), third.Number.Uint64())
		return nil
	}))
	err := c.m.InsertChain(fifth)
	require.ErrorContains(t, err, "not found header")
	require.NotContains(t, err.Error(), "invalid block")
}

// TestSimulateV1AuRaValidatorSetChange finalizes in the fifth simulated block a validator set change of the third, so
// the engine reads simulated blocks before the parent: with two validators, block 4 is signed by the signer of block 3
// and block 5 by the other one. Block 6 runs finalizeChange, so all blocks must get the roots import gives.
func TestSimulateV1AuRaValidatorSetChange(t *testing.T) {
	a, b := common.Address{0x11}, common.Address{0x22}
	ab := []common.Address{a, b}
	c := newAuRaChain(t, ab, contractSet{3, ab})
	signers := []common.Address{a, b, a, a, b, a}
	result, err := c.simulate(t, c.newEngine(t), 0, signers...)
	require.NoError(t, err)
	for i, signer := range signers {
		c.extend(t, signer)
		require.Equal(t, c.head.Root, result[i].StateRoot, "block %d", i+1)
	}
}

// TestSimulateV1AuRaGasLimitContract checks that the gas limit contract runs in the context of the parent block, as on
// import. At block 75, near the end of Chiado's first staking epoch, the contract returns 4,000,000 gas, so import takes
// 12,500,000 gas for block 75, 4,000,000 for block 76 and 12,500,000 for block 77.
func TestSimulateV1AuRaGasLimitContract(t *testing.T) {
	genesis := chainspec.ChiadoGenesisBlock()
	signer := common.Address(genesis.Config.Aura.Validators.Multi[0].List[0])
	c := newAuRaChainFromGenesis(t, genesis)
	for range 74 {
		c.importBlock(t, signer, nil, 12_500_000)
	}
	base := c.head.Hash()
	limits := []uint64{12_500_000, 4_000_000, 12_500_000}
	blocks := make([]SimulatedBlock, len(limits))
	for i := range blocks {
		blocks[i] = simulatedBlock(signer, nil, 0)
		blocks[i].BlockOverrides.GasLimit = (*hexutil.Uint64)(&limits[i])
	}
	result, err := c.simulateBlocks(t, c.engine, 74, blocks)
	require.NoError(t, err)
	// Block 76 with the limit of block 75 is refused, so the limits above pass a check that runs.
	wrong := []SimulatedBlock{blocks[0], simulatedBlock(signer, nil, 0)}
	wrong[1].BlockOverrides.GasLimit = (*hexutil.Uint64)(&limits[0])
	_, err = c.simulateBlocks(t, c.engine, 74, wrong)
	require.ErrorContains(t, err, "block gas limit doesn't match BlockGasLimitContract")
	for i, gasLimit := range limits {
		c.importBlock(t, signer, nil, gasLimit)
		require.Equal(t, c.head.Root, result[i].StateRoot, "block %d", 75+i)
	}

	// Without the parent's header the contract has no context to run in, so the request fails as for any missing ancestor.
	require.NoError(t, c.m.DB.Update(t.Context(), func(tx kv.RwTx) error {
		return tx.Delete(kv.HeaderNumber, base[:])
	}))
	_, err = c.simulateBlocks(t, c.engine, 74, blocks[:1])
	require.ErrorIs(t, err, protocolrules.ErrUnknownAncestor)
}

// TestExecutionWitnessAuRa builds the witnesses of pre-merge AuRa blocks, across a validator set change, from several
// debug_executionWitness and eth_getWitness requests at once. Each request runs AuRa finalization on its own copy of
// the engine, so the engine serving them keeps its finality state and its epoch store, as on a node that only imported
// the same blocks, and an engine without epoch rows, as on a node that took the blocks from snapshots, gives the same
// witnesses as the one that executed them.
func TestExecutionWitnessAuRa(t *testing.T) {
	a, b := common.Address{0x11}, common.Address{0x22}
	contract := common.Address{0xaa}
	ab := []common.Address{a, b}
	c := newAuRaChain(t, ab, contractSet{2, ab})
	c.extend(t, a, b, a)
	c.signal(t, b, contract)
	c.extend(t, a, b, a)
	blocks := c.head.Number.Uint64()
	imported := newAuRaChain(t, ab, contractSet{2, ab})
	imported.switchTo(t, c.blocks(t, 1, blocks))

	witnesses := func(engine *aura.AuRa, parallel bool) []byte {
		base := newBaseApiForTest(c.m)
		base._engine = merge.New(engine)
		debugAPI, ethAPI := NewPrivateDebugAPI(base, c.m.DB, nil, &rpccfg.DebugApiConfig{}), newEthApiForTest(base, c.m.DB, nil, nil)
		results := make([]any, 2*blocks)
		var g errgroup.Group
		if !parallel {
			g.SetLimit(1)
		}
		for i := range results {
			block := rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(uint64(i)/2 + 1))
			g.Go(func() (err error) {
				if i%2 == 0 {
					results[i], err = debugAPI.ExecutionWitness(t.Context(), block, nil, nil)
				} else {
					results[i], err = ethAPI.GetWitness(t.Context(), block)
				}
				return err
			})
		}
		require.NoError(t, g.Wait())
		answer, err := json.Marshal(results)
		require.NoError(t, err)
		return answer
	}
	epochRows := func(db kv.RoDB) map[string]string {
		rows := map[string]string{}
		require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
			for _, table := range []string{kv.Epoch, kv.PendingEpoch} {
				if err := tx.ForEach(table, nil, func(k, v []byte) error {
					rows[table+string(k)] = string(v)
					return nil
				}); err != nil {
					return err
				}
			}
			return nil
		}))
		return rows
	}

	want := witnesses(c.engine, false)
	require.Equal(t, string(want), string(witnesses(c.engine, true)), "parallel requests on the engine that executed the blocks")
	require.Equal(t, imported.engine.EpochManager, c.engine.EpochManager)
	require.NotEmpty(t, epochRows(c.epochs))
	require.Equal(t, epochRows(imported.epochs), epochRows(c.epochs))
	db := mdbxtest.NewTestDB(t, dbcfg.ConsensusDB)
	fresh, err := aura.NewAuRa(c.genesis.Config.Aura, db)
	require.NoError(t, err)
	require.Equal(t, string(want), string(witnesses(fresh, true)), "engine without epoch rows")
	require.Equal(t, aura.NewEpochManager(), fresh.EpochManager)
	require.Empty(t, epochRows(db))
}

// TestExecutionWitnessAuRaRegistrar checks that a witness holds the registrar contract that a verifier reads the
// certifier from, also when the engine serving the request knows the certifier from the blocks it imported.
func TestExecutionWitnessAuRaRegistrar(t *testing.T) {
	a, registrar := common.Address{0x11}, common.Address{0xbb}
	genesis := newAuRaChain(t, []common.Address{a}).genesis
	cfg := genesis.Config
	for _, fork := range []**uint64{&cfg.ConstantinopleBlock, &cfg.PetersburgBlock, &cfg.IstanbulBlock, &cfg.BerlinBlock, &cfg.LondonBlock} {
		*fork = common.NewUint64(3)
	}
	cfg.Aura.Registrar = &registrar
	code := hexutil.MustDecode("0x60cc60005260206000f3") // returns address 0xcc
	genesis.Alloc[registrar] = types.GenesisAccount{Code: code, Balance: new(big.Int)}
	c := newAuRaChainFromGenesis(t, genesis)
	c.extend(t, a, a, a, a, a)
	want, err := c.witness(c.newEngine(t), 5)
	require.NoError(t, err)
	require.Contains(t, want, hexutil.Encode(code))
	got, err := c.witness(c.engine, 5)
	require.NoError(t, err)
	require.Equal(t, want, got)
}

// TestIntermediateRootsAuRaWithoutEpochRows checks debug_intermediateRoots on an engine without epoch rows, as on a
// node that took the AuRa blocks from snapshots: the first root of an epoch's first block holds finalizeChange.
func TestIntermediateRootsAuRaWithoutEpochRows(t *testing.T) {
	a, b, contract := common.Address{0x11}, common.Address{0x22}, common.Address{0xaa}
	ab := []common.Address{a, b}
	c := newAuRaChain(t, ab, contractSet{2, ab})
	for i := range 5 {
		c.signal(t, ab[i%2], contract) // a transaction in every block, so that each has roots
	}
	roots := func(engine *aura.AuRa, block *types.Block) []common.Hash {
		base := newBaseApiForTest(c.m)
		base._engine = merge.New(engine)
		got, err := NewPrivateDebugAPI(base, c.m.DB, nil, &rpccfg.DebugApiConfig{}).IntermediateRoots(t.Context(), block.Hash(), nil)
		require.NoError(t, err)
		return got
	}
	for _, block := range c.blocks(t, 1, c.head.Number.Uint64()) {
		// The end of a block changes no state on this chain, so the root after its only transaction is its own.
		want := roots(c.engine, block)
		require.Equal(t, []common.Hash{block.Root()}, want, "block %d", block.NumberU64())
		require.Equal(t, want, roots(c.newEngine(t), block), "block %d", block.NumberU64())
	}

	// Without the logs the epochs are rebuilt from, the request returns the pruning error.
	base := newBaseApiForTest(c.m)
	base._engine = merge.New(c.newEngine(t))
	base._pruneMode.Store(&prune.Mode{Initialised: true, History: prune.Distance(2), Blocks: prune.KeepAllBlocksPruneMode})
	_, err := NewPrivateDebugAPI(base, c.m.DB, nil, &rpccfg.DebugApiConfig{}).IntermediateRoots(t.Context(), c.head.Hash(), nil)
	require.ErrorIs(t, err, state.ErrPruned)
}

// TestTraceBlockAuRaStoredWithoutEpochRows checks trace_block and trace_transaction on an engine without epoch rows, in
// the first block of an epoch, with a validator contract that counts its finalizeChange calls: the transaction sees the
// count the chain has. The replay starts from the state after the block's first system call, so the engine must not
// run the call again.
func TestTraceBlockAuRaStoredWithoutEpochRows(t *testing.T) {
	a, b, contract := common.Address{0x11}, common.Address{0x22}, common.Address{0xaa}
	ab := []common.Address{a, b}
	genesis := newAuRaChain(t, ab, contractSet{2, ab}).genesis
	// A system call jumps to offset 0x33: finalizeChange adds one to slot 0, any other call returns the validators.
	// A transaction stores the count in slot 1 and returns it.
	head := "6000356000" + "1a" + "607514" + "33" + "73" + "fffffffffffffffffffffffffffffffffffffffe" + "14" + "610033" + "57"
	txPath := "600054" + "80" + "600155" + "600052" + "60206000f3"
	validators := "6020600052" + fmt.Sprintf("60%02x602052", len(ab))
	for i, v := range ab {
		validators += "73" + v.Hex()[2:] + fmt.Sprintf("60%02x52", 0x40+0x20*i)
	}
	validators += fmt.Sprintf("60%02x6000f3", 0x40+0x20*len(ab))
	system := "5b" + fmt.Sprintf("61%04x57", 0x33+1+4+len(validators)/2) + validators + "5b" + "6001600054016000" + "55" + "00"
	genesis.Alloc[contract] = types.GenesisAccount{Code: hexutil.MustDecode("0x" + head + txPath + system), Balance: new(big.Int)}
	c := newAuRaChainFromGenesis(t, genesis)
	c.extend(t, a, b)
	c.signal(t, a, contract)
	c.signal(t, b, contract) // block 4, the first of the epoch of the contract set
	base := newBaseApiForTest(c.m)
	base._engine = merge.New(c.newEngine(t))
	counts := func(slot string, block rpc.BlockNumber) common.Hash {
		count, err := newEthApiForTest(base, c.m.DB, nil, nil).GetStorageAt(t.Context(), contract, slot, new(rpc.BlockNumberOrHashWithNumber(block)))
		require.NoError(t, err)
		return count
	}
	require.Equal(t, common.Hash{31: 1}, counts("0x0", 3))
	require.Equal(t, common.Hash{31: 2}, counts("0x0", 4), "finalizeChange runs in block 4")
	traces, err := NewTraceAPI(base, c.m.DB, &rpccfg.TraceApiConfig{}).Block(t.Context(), 4, nil)
	require.NoError(t, err)
	require.NotEmpty(t, traces)
	require.Equal(t, counts("0x1", 4).Hex(), traces[0].Result.(*TraceResult).Output.String())
	traces, err = NewTraceAPI(base, c.m.DB, &rpccfg.TraceApiConfig{}).Transaction(t.Context(), *traces[0].TransactionHash, nil)
	require.NoError(t, err)
	require.Equal(t, counts("0x1", 4).Hex(), traces[0].Result.(*TraceResult).Output.String())
}

// waitsInRebuild holds the first log query of an engine copy, which the copy makes while it rebuilds the epochs, until
// the copy's request ends.
type waitsInRebuild struct{ *merge.Merge }

func (e waitsInRebuild) ForReplay(history aura.ChainHistory) protocolrules.Engine {
	history.Logs = func(common.Address, common.Hash, uint64, uint64) (types.Logs, error) {
		<-history.Ctx.Done()
		return nil, history.Ctx.Err()
	}
	return e.Merge.ForReplay(history)
}

// TestIntermediateRootsAuRaRebuildEndsAtTimeout checks that the rebuild of the epochs for debug_intermediateRoots stops
// at the EVM timeout, as the replay of the block does.
func TestIntermediateRootsAuRaRebuildEndsAtTimeout(t *testing.T) {
	a, b, contract := common.Address{0x11}, common.Address{0x22}, common.Address{0xaa}
	ab := []common.Address{a, b}
	c := newAuRaChain(t, ab, contractSet{2, ab})
	for i := range 4 {
		c.signal(t, ab[i%2], contract)
	}
	base := newBaseApiForTest(c.m)
	base._engine = waitsInRebuild{merge.New(c.newEngine(t))}
	base.evmCallTimeout = 50 * time.Millisecond
	done := make(chan error, 1)
	go func() {
		_, err := NewPrivateDebugAPI(base, c.m.DB, nil, &rpccfg.DebugApiConfig{}).IntermediateRoots(t.Context(), c.head.Hash(), nil)
		done <- err
	}()
	select {
	case err := <-done:
		require.ErrorContains(t, err, "execution aborted (timeout")
	case <-time.After(10 * time.Second):
		t.Fatal("the rebuild did not stop at the timeout")
	}
}

// TestTraceBlockAuRaNotStoredWithoutEpochRows checks debug_traceBlock of a block that is not stored, the first of an
// epoch, on an engine without epoch rows: its transaction runs after finalizeChange, as when the block is imported.
func TestTraceBlockAuRaNotStoredWithoutEpochRows(t *testing.T) {
	a, b, contract := common.Address{0x11}, common.Address{0x22}, common.Address{0xaa}
	ab := []common.Address{a, b}
	c := newAuRaChain(t, ab, contractSet{2, ab})
	c.signal(t, a, contract)
	c.signal(t, b, contract)
	c.txData = []byte{0x75} // writes the slot finalizeChange marks in its block, which costs less gas after it
	next := c.buildBlock(t, a, &contract, 0)
	encoded, err := rlp.EncodeToBytes(next.Blocks[0])
	require.NoError(t, err)
	for name, engine := range map[string]*aura.AuRa{"epoch rows": c.engine, "no epoch rows": c.newEngine(t)} {
		base := newBaseApiForTest(c.m)
		base._engine = merge.New(engine)
		var traces []struct{ Result struct{ Gas uint64 } }
		readGasTrace(t, &traces, func(stream *jsonstream.Stream) error {
			return NewPrivateDebugAPI(base, c.m.DB, nil, &rpccfg.DebugApiConfig{}).TraceBlock(t.Context(), encoded, nil, stream)
		})
		require.Len(t, traces, 1, name)
		require.Equal(t, next.Headers[0].GasUsed, traces[0].Result.Gas, name)
	}
}

// TestExecutionWitnessAuRaGenesis checks that genesis, which has no epochs before it, gets a witness of its own state.
func TestExecutionWitnessAuRaGenesis(t *testing.T) {
	a := common.Address{0x11}
	c := newAuRaChain(t, []common.Address{a}, contractSet{2, []common.Address{a}})
	base := newBaseApiForTest(c.m)
	base._engine = merge.New(c.newEngine(t))
	result, err := NewPrivateDebugAPI(base, c.m.DB, nil, &rpccfg.DebugApiConfig{}).ExecutionWitness(t.Context(), rpc.BlockNumberOrHashWithNumber(0), nil, nil)
	require.NoError(t, err)
	require.True(t, slices.ContainsFunc(result.State, func(node hexutil.Bytes) bool { return crypto.Keccak256Hash(node) == c.head.Root }))
}

// TestExecutionWitnessAuRaDuringReorg checks a request on the committed view while the blocks of another branch are
// published and not committed yet: the receipts it reads the validator set changes from are those of its own view.
func TestExecutionWitnessAuRaDuringReorg(t *testing.T) {
	a, b, contract := common.Address{0x11}, common.Address{0x22}, common.Address{0xaa}
	ab := []common.Address{a, b}
	published := func() {}
	c := newAuRaChainFromGenesis(t, newAuRaChain(t, ab, contractSet{2, ab}).genesis,
		execmoduletester.WithStateTransitionObserver(func(_ context.Context, point execmodule.StateTransitionPoint) {
			if point == execmodule.StateTransitionOverlayPublished {
				published()
			}
		}))
	c.extend(t, a, b, a)
	other := newAuRaChain(t, ab, contractSet{2, ab})
	other.switchTo(t, c.blocks(t, 1, 3))
	other.signal(t, a, common.Address{0x77}) // a transaction without an event
	other.extend(t, a, b, a, b)
	c.signal(t, b, contract)
	c.extend(t, a, b)
	want, err := c.witness(c.newEngine(t), 6)
	require.NoError(t, err)

	base := newBaseApiWithFiltersForTest(rpchelper.New(t.Context(), rpchelper.DefaultFiltersConfig, nil, nil, nil, func() {}, log.New(), c.m.Notifications.Events), c.m.StateCache, c.m)
	base._engine = merge.New(c.newEngine(t))
	var got string
	published = sync.OnceFunc(func() { got, err = c.witnessOn(base, 6) })
	c.switchTo(t, other.blocks(t, 4, 8))
	require.NoError(t, err)
	require.Equal(t, want, got)
}

// witness returns the debug_executionWitness and eth_getWitness answers for a block as JSON, built on copies of engine.
func (c *auraChain) witness(engine *aura.AuRa, number uint64) (string, error) {
	base := newBaseApiForTest(c.m)
	base._engine = merge.New(engine)
	return c.witnessOn(base, number)
}

func (c *auraChain) witnessOn(base *BaseAPI, number uint64) (string, error) {
	block := rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(number))
	debugWitness, err := NewPrivateDebugAPI(base, c.m.DB, nil, &rpccfg.DebugApiConfig{}).ExecutionWitness(context.Background(), block, nil, nil)
	if err != nil {
		return "", err
	}
	ethWitness, err := newEthApiForTest(base, c.m.DB, nil, nil).GetWitness(context.Background(), block)
	if err != nil {
		return "", err
	}
	answer, err := json.Marshal([]any{debugWitness, ethWitness})
	return string(answer), err
}

// TestExecutionWitnessAuRaPrunedHistory checks that both witness methods return the pruning error on a node without the
// logs the epochs are rebuilt from, as eth_simulateV1 does, and that an engine whose copies rebuilt the epochs before
// answers there as on a node with the logs.
func TestExecutionWitnessAuRaPrunedHistory(t *testing.T) {
	a, b := common.Address{0x11}, common.Address{0x22}
	ab := []common.Address{a, b}
	c := newAuRaChain(t, ab, contractSet{2, ab})
	c.extend(t, a, b, a, b)
	base := newBaseApiForTest(c.m)
	base._engine = merge.New(c.engine)
	base._pruneMode.Store(&prune.Mode{Initialised: true, History: prune.Distance(2), Blocks: prune.KeepAllBlocksPruneMode})
	block := rpc.BlockNumberOrHashWithNumber(4)
	_, err := NewPrivateDebugAPI(base, c.m.DB, nil, &rpccfg.DebugApiConfig{}).ExecutionWitness(t.Context(), block, nil, nil)
	require.ErrorIs(t, err, state.ErrPruned)
	_, err = newEthApiForTest(base, c.m.DB, nil, nil).GetWitness(t.Context(), block)
	require.ErrorIs(t, err, state.ErrPruned)

	warm := c.newEngine(t)
	want, err := c.witness(warm, 4)
	require.NoError(t, err)
	base._engine = merge.New(warm)
	got, err := c.witnessOn(base, 4)
	require.NoError(t, err)
	require.Equal(t, want, got)
}

// unreadCanonicalHash fails to read the canonical hash of one block.
type unreadCanonicalHash struct {
	dbservices.FullBlockReader
	number uint64
	err    error
}

func (r unreadCanonicalHash) CanonicalHash(ctx context.Context, tx kv.Getter, number uint64) (common.Hash, bool, error) {
	if number == r.number {
		return common.Hash{}, false, r.err
	}
	return r.FullBlockReader.CanonicalHash(ctx, tx, number)
}

// TestExecutionWitnessAuRaCanonicalHashError checks that a request fails when the canonical hash of the shared epochs'
// block is not read: it does not take them for epochs of another chain and rebuild from block 1.
func TestExecutionWitnessAuRaCanonicalHashError(t *testing.T) {
	a, b := common.Address{0x11}, common.Address{0x22}
	ab := []common.Address{a, b}
	c := newAuRaChain(t, ab, contractSet{2, ab})
	c.extend(t, a, b, a, b)
	engine := c.newEngine(t)
	_, err := c.witness(engine, 2)
	require.NoError(t, err)
	base := newBaseApiForTest(c.m)
	base._engine = merge.New(engine)
	unread := errors.New("canonical hash not read")
	base._blockReader = unreadCanonicalHash{FullBlockReader: base._blockReader, number: 1, err: unread}
	_, err = c.witnessOn(base, 4)
	require.ErrorIs(t, err, unread)
}

// stopsRebuild stops the marked request in the first log query of its engine copy, which the copy makes while it
// rebuilds the epochs, and ends any other request once its copy has read the canonical hash of its block, which is
// right before the copy waits.
type stopsRebuild struct {
	*merge.Merge
	stop, end func()
}

type marked struct{}

func (e stopsRebuild) ForReplay(history aura.ChainHistory) protocolrules.Engine {
	logs, canonicalHash := history.Logs, history.CanonicalHash
	if history.Ctx.Value(marked{}) != nil {
		history.Logs = func(contract common.Address, topic common.Hash, from, to uint64) (types.Logs, error) {
			e.stop()
			return logs(contract, topic, from, to)
		}
	} else {
		history.CanonicalHash = func(number uint64) (common.Hash, bool, error) {
			defer e.end()
			return canonicalHash(number)
		}
	}
	return e.Merge.ForReplay(history)
}

// TestExecutionWitnessAuRaWaitEndsWithRequest checks that a request which waits for another request's rebuild returns
// its own context error when it ends, while the other one is still rebuilding.
func TestExecutionWitnessAuRaWaitEndsWithRequest(t *testing.T) {
	a, b := common.Address{0x11}, common.Address{0x22}
	ab := []common.Address{a, b}
	c := newAuRaChain(t, ab, contractSet{2, ab})
	c.extend(t, a, b, a, b)
	stopped, release := make(chan struct{}), make(chan struct{})
	ctx, cancel := context.WithCancel(t.Context())
	base := newBaseApiForTest(c.m)
	base._engine = stopsRebuild{Merge: merge.New(c.newEngine(t)), stop: sync.OnceFunc(func() { close(stopped); <-release }), end: cancel}
	api := NewPrivateDebugAPI(base, c.m.DB, nil, &rpccfg.DebugApiConfig{})
	block := rpc.BlockNumberOrHashWithNumber(4)
	rebuilt, waited := make(chan error, 1), make(chan error, 1)
	go func() {
		_, err := api.ExecutionWitness(context.WithValue(t.Context(), marked{}, true), block, nil, nil)
		rebuilt <- err
	}()
	free := sync.OnceFunc(func() { close(release) })
	defer free()
	select {
	case <-stopped:
	case <-time.After(10 * time.Second):
		t.Fatal("the first request did not start to rebuild")
	}
	go func() {
		_, err := api.ExecutionWitness(ctx, block, nil, nil)
		waited <- err
	}()
	select {
	case err := <-waited:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(10 * time.Second):
		t.Fatal("the request still waits after its context ended")
	}
	free()
	require.NoError(t, <-rebuilt)
}

// TestAuRaReplayFromSharedEpochs checks, on chains with validator set changes, that requests in any order on one engine,
// whose copies start from the epochs an earlier copy rebuilt, answer as they do on a new engine: the witnesses of every
// block and a simulation on every block.
func TestAuRaReplayFromSharedEpochs(t *testing.T) {
	a, b := common.Address(chainspec.GnosisGenesisBlock().Config.Aura.Validators.Multi[0].List[0]), common.Address{0xbb}
	for _, tc := range auraEpochChains() {
		t.Run(tc.name, func(t *testing.T) {
			c := tc.build(t)
			head := c.head.Number.Uint64()
			db := mdbxtest.NewTestDB(t, dbcfg.ConsensusDB)
			witness := func(engine *aura.AuRa, number uint64) string {
				answer, err := c.witness(engine, number)
				require.NoError(t, err)
				return answer
			}
			// Three blocks by two signers, so that a pending epoch wrongly left at one of them is finalized.
			simulate := func(engine *aura.AuRa, base uint64) []common.Hash {
				result, err := c.simulate(t, engine, base, a, b, a)
				require.NoError(t, err)
				return []common.Hash{result[0].StateRoot, result[1].StateRoot, result[2].StateRoot}
			}
			witnesses, roots, ascending := make([]string, head+1), make([][]common.Hash, head+1), make([]uint64, head)
			for n := uint64(1); n <= head; n++ {
				witnesses[n], roots[n], ascending[n-1] = witness(c.engineOn(t, db), n), simulate(c.engineOn(t, db), n), n
			}
			descending, shuffled := slices.Clone(ascending), slices.Clone(ascending)
			slices.Reverse(descending)
			rand.New(rand.NewSource(1)).Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
			for _, order := range [][]uint64{ascending, descending, shuffled} {
				engine := c.engineOn(t, db)
				for _, n := range order {
					require.Equal(t, witnesses[n], witness(engine, n), "witness of block %d, in the order %v", n, order)
					require.Equal(t, roots[n], simulate(engine, n), "simulation on block %d, in the order %v", n, order)
				}
			}
		})
	}
}

// blocks returns the canonical blocks from through to.
func (c *auraChain) blocks(t *testing.T, from, to uint64) (blocks []*types.Block) {
	require.NoError(t, c.m.DB.View(t.Context(), func(tx kv.Tx) error {
		for n := from; n <= to; n++ {
			block, err := c.m.BlockReader.BlockByNumber(t.Context(), tx, n)
			if err != nil {
				return err
			}
			blocks = append(blocks, block)
		}
		return nil
	}))
	return blocks
}

// auraBranches returns a chain and the blocks of branches of it, each longer than the one before and with validator set
// changes at other blocks. Each branch is built on a chain of its own that imported the same first blocks: a block of a
// side branch cannot be built on the chain before the chain switches to it.
func auraBranches(t *testing.T) (*auraChain, [][]*types.Block) {
	a, b := common.Address{0x11}, common.Address{0x22}
	contract := common.Address{0xaa}
	ab := []common.Address{a, b}
	c := newAuRaChain(t, ab, contractSet{2, ab})
	c.extend(t, a, b, a)
	c.signal(t, b, contract)
	c.extend(t, a, b, a)
	fork := c.head.Number.Uint64()
	var branches [][]*types.Block
	for _, branch := range []func(c *auraChain){
		func(c *auraChain) { c.signal(t, b, contract); c.extend(t, a, b, a) },
		func(c *auraChain) { c.extend(t, b, a, b, a, b) },
		func(c *auraChain) { c.extend(t, a); c.signal(t, b, contract); c.extend(t, a, b, a, b) },
		func(c *auraChain) { c.extend(t, b, b, a, b, a, b, a) },
		func(c *auraChain) {
			c.signal(t, a, contract)
			c.signal(t, a, contract)
			c.extend(t, b, a)
			c.signal(t, b, contract)
			c.extend(t, a, b, a, b)
		},
	} {
		other := newAuRaChain(t, ab, contractSet{2, ab})
		other.switchTo(t, c.blocks(t, 1, fork))
		other.nonce = c.nonce
		branch(other)
		branches = append(branches, other.blocks(t, fork+1, other.head.Number.Uint64()))
	}
	return c, branches
}

// switchTo imports a branch and checks that the chain is on it.
func (c *auraChain) switchTo(t *testing.T, branch []*types.Block) {
	headers := make([]*types.Header, len(branch))
	for i, block := range branch {
		headers[i] = block.Header()
	}
	require.NoError(t, c.m.InsertChain(&blockgen.ChainPack{Headers: headers, Blocks: branch, Receipts: make([]types.Receipts, len(branch)), TopBlock: branch[len(branch)-1]}))
	require.NoError(t, c.m.DB.View(t.Context(), func(tx kv.Tx) error {
		for _, block := range branch {
			hash, ok, err := c.m.BlockReader.CanonicalHash(t.Context(), tx, block.NumberU64())
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, block.Hash(), hash, "block %d", block.NumberU64())
		}
		return nil
	}))
	c.head = headers[len(headers)-1]
}

// TestAuRaReplayAfterReorg checks that the epochs an engine's copies rebuilt on one branch are not used on another:
// after each branch switch, the engine that answered on the branch before answers for every block as a new engine does.
func TestAuRaReplayAfterReorg(t *testing.T) {
	c, branches := auraBranches(t)
	db := mdbxtest.NewTestDB(t, dbcfg.ConsensusDB)
	engine := c.engineOn(t, db)
	_, err := c.witness(engine, c.head.Number.Uint64())
	require.NoError(t, err)
	for i, branch := range branches {
		c.switchTo(t, branch)
		for n := c.head.Number.Uint64(); n >= 1; n-- {
			want, err := c.witness(c.engineOn(t, db), n)
			require.NoError(t, err)
			got, err := c.witness(engine, n)
			require.NoError(t, err)
			require.Equal(t, want, got, "block %d on branch %d", n, i)
		}
	}
}

// TestExecutionWitnessAuRaDuringImport builds witnesses on the node's engine while the node imports blocks and switches
// branches with it. The requests run AuRa finalization on their own copies, so they do not write the finality state the
// import writes, and the answers for the blocks below the fork stay the same.
func TestExecutionWitnessAuRaDuringImport(t *testing.T) {
	c, branches := auraBranches(t)
	fork := c.head.Number.Uint64()
	db := mdbxtest.NewTestDB(t, dbcfg.ConsensusDB)
	want := make([]string, fork+1)
	for n := uint64(1); n <= fork; n++ {
		var err error
		want[n], err = c.witness(c.engineOn(t, db), n)
		require.NoError(t, err)
	}
	var stop atomic.Bool
	var g errgroup.Group
	for worker := range uint64(4) {
		g.Go(func() error {
			for n := worker; !stop.Load(); n++ {
				// A block above the fork may be missing, or replaced during the request, so its answer is not checked.
				_, _ = c.witness(c.engine, fork+1+n%4)
				got, err := c.witness(c.engine, n%fork+1)
				if err != nil {
					return fmt.Errorf("block %d: %w", n%fork+1, err)
				}
				if got != want[n%fork+1] {
					return fmt.Errorf("block %d: another witness during import", n%fork+1)
				}
			}
			return nil
		})
	}
	defer func() { stop.Store(true); _ = g.Wait() }()
	for i, branch := range branches {
		c.switchTo(t, branch)
		for n := uint64(1); n <= c.head.Number.Uint64(); n++ {
			wantNow, err := c.witness(c.engineOn(t, db), n)
			require.NoError(t, err)
			got, err := c.witness(c.engine, n)
			require.NoError(t, err)
			require.Equal(t, wantNow, got, "block %d on branch %d", n, i)
		}
	}
	stop.Store(true)
	require.NoError(t, g.Wait())
}
