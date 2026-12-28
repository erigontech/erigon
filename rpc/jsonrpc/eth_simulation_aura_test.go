package jsonrpc

import (
	"fmt"
	"math/big"
	"slices"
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
	"github.com/erigontech/erigon/db/kv/prune"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/builder"
	"github.com/erigontech/erigon/execution/chain"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	protocolrules "github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/protocol/rules/aura"
	"github.com/erigontech/erigon/execution/protocol/rules/merge"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/ethapi"
	"github.com/erigontech/erigon/rpc/rpccfg"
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
	if gasLimit > 0 {
		header.GasLimit = gasLimit
		block.BlockOverrides.GasLimit = (*hexutil.Uint64)(&gasLimit)
	}
	var txs types.Transactions
	if contract != nil {
		txn, err := types.SignTx(types.NewTransaction(c.nonce, *contract, new(uint256.Int), uint64(*block.Calls[0].Gas), uint256.NewInt(1), nil), *types.LatestSignerForChainID(c.genesis.Config.ChainID), auraSenderKey)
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
