// Copyright 2015 The go-ethereum Authors
// (original work)
// Copyright 2024 The Erigon Authors
// (modifications)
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

package testutil

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"sync"
	"testing"
	"time"

	"github.com/c2h5oh/datasize"
	"github.com/holiman/uint256"
	jsoniter "github.com/json-iterator/go"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/math"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/prune"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/execmodule"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/tests/testforks"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/node/cli"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/node/rulesconfig"
	"github.com/erigontech/erigon/node/shards"
	"github.com/erigontech/erigon/p2p/protocols/eth"
)

// A BlockTest checks handling of entire blocks.
type BlockTest struct {
	json        btJSON
	br          dbservices.FullBlockReader
	ExecWorkers int
	// NodeDefaults makes RunCLI and RunCLIWith use the node's batch size, prune mode and state-cache budget.
	NodeDefaults            bool
	ExecutionPathReporter   func(ethconfig.BlockExecutionPath)
	wrapBlockReader         func(dbservices.FullBlockReader) dbservices.FullBlockReader
	wrapStateChangeConsumer func(shards.StateChangeConsumer) shards.StateChangeConsumer
	// Rejections lists the blocks the last run rejected, in fixture order.
	Rejections []Rejection
	// deliveredAccessLists maps each block delivered with a list to whether
	// that list was dropped.
	deliveredAccessLists sync.Map
}

// A Rejection is a block or payload the client rejected, at its index in the
// fixture, with the client's own error.
type Rejection struct {
	Index int          `json:"index"`
	Hash  *common.Hash `json:"hash,omitempty"`
	Error string       `json:"error"`
}

// Reject records that the block or payload at index was rejected with err.
func (bt *BlockTest) Reject(index int, hash *common.Hash, err string) {
	bt.Rejections = append(bt.Rejections, Rejection{Index: index, Hash: hash, Error: err})
}

// UnmarshalJSON implements json.Unmarshaler interface.
func (bt *BlockTest) UnmarshalJSON(in []byte) error {
	return jsoniter.ConfigFastest.Unmarshal(in, &bt.json)
}

type btJSON struct {
	Blocks     []btBlock             `json:"blocks"`
	Genesis    btHeader              `json:"genesisBlockHeader"`
	Pre        types.GenesisAlloc    `json:"pre"`
	Post       types.GenesisAlloc    `json:"postState"`
	BestBlock  common.UnprefixedHash `json:"lastblockhash"`
	Network    string                `json:"network"`
	SealEngine string                `json:"sealEngine"`
}

type btBlock struct {
	BlockHeader     *btHeader
	ExpectException string
	Rlp             string
	UncleHeaders    []*btHeader
	// The access list stays raw until accessList decodes it, so one that cannot
	// be decoded is dropped instead of failing the fixture.
	BlockAccessList jsoniter.RawMessage `json:"blockAccessList"`
	// An expected-invalid block's access list is only in rlp_decoded.
	RlpDecoded *struct {
		BlockAccessList jsoniter.RawMessage `json:"blockAccessList"`
	} `json:"rlp_decoded"`
}

// accessList returns the block's access list, or dropped when it cannot be
// decoded or its hash differs from the header's, as sync drops a peer's. A
// list the header commits to is returned even if malformed.
func (bb *btBlock) accessList(header *types.Header) (sidecar *types.BlockAccessListSidecar, dropped bool) {
	list, err := decodeAccessList(bb.BlockAccessList)
	if err == nil && len(list) == 0 && bb.RlpDecoded != nil {
		list, err = decodeAccessList(bb.RlpDecoded.BlockAccessList)
	}
	if err != nil {
		return nil, true
	}
	sidecar = types.NewBlockAccessListSidecar(list.toBAL())
	if sidecar == nil {
		return nil, false
	}
	if header.BlockAccessListHash == nil {
		return nil, true
	}
	hash, err := sidecar.Hash()
	if err != nil || hash != *header.BlockAccessListHash {
		return nil, true
	}
	return sidecar, false
}

func decodeAccessList(raw jsoniter.RawMessage) (list btBlockAccessList, err error) {
	if len(raw) == 0 {
		return nil, nil
	}
	err = jsoniter.ConfigFastest.Unmarshal(raw, &list)
	return list, err
}

// btBlockAccessList and related types for parsing block access list data from test JSON.
type btBlockAccessList []btAccountChanges

type btAccountChanges struct {
	Address        common.Address    `json:"address"`
	StorageChanges []btSlotChanges   `json:"storageChanges"`
	StorageReads   []hexutil.Bytes   `json:"storageReads"`
	BalanceChanges []btBalanceChange `json:"balanceChanges"`
	NonceChanges   []btNonceChange   `json:"nonceChanges"`
	CodeChanges    []btCodeChange    `json:"codeChanges"`
}

type btSlotChanges struct {
	Slot        hexutil.Bytes     `json:"slot"`
	SlotChanges []btStorageChange `json:"slotChanges"`
}

type btStorageChange struct {
	BlockAccessIndex hexutil.Uint32       `json:"blockAccessIndex"`
	PostValue        math.HexOrDecimal256 `json:"postValue"`
}

type btBalanceChange struct {
	BlockAccessIndex hexutil.Uint32       `json:"blockAccessIndex"`
	PostBalance      math.HexOrDecimal256 `json:"postBalance"`
}

type btNonceChange struct {
	BlockAccessIndex hexutil.Uint32      `json:"blockAccessIndex"`
	PostNonce        math.HexOrDecimal64 `json:"postNonce"`
}

type btCodeChange struct {
	BlockAccessIndex hexutil.Uint32 `json:"blockAccessIndex"`
	NewCode          hexutil.Bytes  `json:"newCode"`
}

func (bal btBlockAccessList) toBAL() types.BlockAccessList {
	if len(bal) == 0 {
		return nil
	}
	result := make(types.BlockAccessList, len(bal))
	for i := range bal {
		ac := &bal[i]
		entry := &types.AccountChanges{
			Address:        ac.Address,
			StorageChanges: make([]types.SlotChanges, 0, len(ac.StorageChanges)),
			StorageReads:   make([]common.Hash, 0, len(ac.StorageReads)),
			BalanceChanges: make([]*types.BalanceChange, 0, len(ac.BalanceChanges)),
			NonceChanges:   make([]*types.NonceChange, 0, len(ac.NonceChanges)),
			CodeChanges:    make([]*types.CodeChange, 0, len(ac.CodeChanges)),
		}
		for _, sc := range ac.StorageChanges {
			slotChanges := types.SlotChanges{
				Slot:    accounts.InternKey(common.BytesToHash(sc.Slot)),
				Changes: make([]*types.StorageChange, 0, len(sc.SlotChanges)),
			}
			for _, change := range sc.SlotChanges {
				slotChanges.Changes = append(slotChanges.Changes, &types.StorageChange{
					Index: uint32(change.BlockAccessIndex),
					Value: *uint256.MustFromBig((*big.Int)(&change.PostValue)),
				})
			}
			entry.StorageChanges = append(entry.StorageChanges, slotChanges)
		}
		for _, sr := range ac.StorageReads {
			entry.StorageReads = append(entry.StorageReads, common.BytesToHash(sr))
		}
		for _, bc := range ac.BalanceChanges {
			entry.BalanceChanges = append(entry.BalanceChanges, &types.BalanceChange{
				Index: uint32(bc.BlockAccessIndex),
				Value: *uint256.MustFromBig((*big.Int)(&bc.PostBalance)),
			})
		}
		for _, nc := range ac.NonceChanges {
			entry.NonceChanges = append(entry.NonceChanges, &types.NonceChange{
				Index: uint32(nc.BlockAccessIndex),
				Value: uint64(nc.PostNonce),
			})
		}
		for _, cc := range ac.CodeChanges {
			entry.CodeChanges = append(entry.CodeChanges, &types.CodeChange{
				Index:    uint32(cc.BlockAccessIndex),
				Bytecode: cc.NewCode,
			})
		}
		result[i] = *entry
	}
	return result
}

//go:generate gencodec -type btHeader -field-override btHeaderMarshaling -out gen_btheader.go

type btHeader struct {
	Bloom                 types.Bloom
	Coinbase              common.Address
	MixHash               common.Hash
	Nonce                 types.BlockNonce
	Number                *uint256.Int
	Hash                  common.Hash
	ParentHash            common.Hash
	ReceiptTrie           common.Hash
	StateRoot             common.Hash
	TransactionsTrie      common.Hash
	UncleHash             common.Hash
	ExtraData             []byte
	Difficulty            *uint256.Int
	GasLimit              uint64
	GasUsed               uint64
	Timestamp             uint64
	BaseFeePerGas         *uint256.Int
	WithdrawalsRoot       *common.Hash
	BlobGasUsed           *uint64
	ExcessBlobGas         *uint64
	ParentBeaconBlockRoot *common.Hash
	RequestsHash          *common.Hash
	BlockAccessListHash   *common.Hash
	SlotNumber            *uint64
}

type btHeaderMarshaling struct {
	ExtraData     hexutil.Bytes
	Number        *math.HexOrDecimal256
	Difficulty    *math.HexOrDecimal256
	GasLimit      math.HexOrDecimal64
	GasUsed       math.HexOrDecimal64
	Timestamp     math.HexOrDecimal64
	BaseFeePerGas *math.HexOrDecimal256
	BlobGasUsed   *math.HexOrDecimal64
	ExcessBlobGas *math.HexOrDecimal64
	SlotNumber    *math.HexOrDecimal64
}

func (bt *BlockTest) Run(t *testing.T) error {
	_, err := bt.RunWithTester(t)
	return err
}

// The commitment variant and its hash are datadir properties resolved
// process-wide, not per-tester options, so one run covers BinaryTree fixtures
// or Merkle-Patricia ones and never both. The latch is what keeps the block
// runner's concurrent workers off a racing write to the globals, and what turns
// a mixed corpus into an error instead of fixtures silently re-rooted under the
// wrong engine.
var commitmentVariant struct {
	sync.Mutex
	holders   int
	bin       bool
	prevBin   bool
	prevHash  string
	prevSuite string
}

func commitmentVariantName(bin bool) string {
	if bin {
		return "binary"
	}
	return "Merkle-Patricia"
}

// selectCommitmentVariant commits the process to one commitment trie. Under go
// test the choice is handed back once the last holder is done, so a later test
// reads the process it expects; the CLI passes a nil tb and keeps it for the run.
func selectCommitmentVariant(tb testing.TB, bin bool) error {
	release, err := acquireCommitmentVariant(bin)
	if err != nil {
		return err
	}
	if tb != nil {
		tb.Cleanup(release)
	}
	return nil
}

// acquireCommitmentVariant latches the variant and returns the release its
// caller owes. Fixture files run as parallel subtests, so holders overlap: the
// first applies the selection and only the last hands it back.
func acquireCommitmentVariant(bin bool) (func(), error) {
	commitmentVariant.Lock()
	defer commitmentVariant.Unlock()

	if commitmentVariant.holders > 0 {
		if commitmentVariant.bin != bin {
			return nil, fmt.Errorf("the commitment trie is selected process-wide: this run started under the %s trie and cannot also cover %s fixtures",
				commitmentVariantName(commitmentVariant.bin), commitmentVariantName(bin))
		}
		commitmentVariant.holders++
		return releaseCommitmentVariant, nil
	}

	prevBin, prevHash, prevSuite := statecfg.ExperimentalBinCommitment, statecfg.BinCommitmentHash, commitment.PBinHashSuiteName()
	if bin {
		if err := commitment.SetPBinHashSuite(commitment.PBinHashBlake3); err != nil {
			return nil, err
		}
		// Setting the statecfg field is what makes the settings resolver persist
		// blake3 and re-apply it; calling SetPBinHashSuite alone would be undone by
		// the resolver's keccak default.
		statecfg.ExperimentalBinCommitment = true
		statecfg.BinCommitmentHash = commitment.PBinHashBlake3
	}
	commitmentVariant.bin = bin
	commitmentVariant.prevBin, commitmentVariant.prevHash, commitmentVariant.prevSuite = prevBin, prevHash, prevSuite
	commitmentVariant.holders = 1
	return releaseCommitmentVariant, nil
}

func releaseCommitmentVariant() {
	commitmentVariant.Lock()
	defer commitmentVariant.Unlock()

	commitmentVariant.holders--
	if commitmentVariant.holders > 0 {
		return
	}
	statecfg.ExperimentalBinCommitment, statecfg.BinCommitmentHash = commitmentVariant.prevBin, commitmentVariant.prevHash
	if err := commitment.SetPBinHashSuite(commitmentVariant.prevSuite); err != nil {
		panic(err)
	}
}

// newTester builds the ExecModuleTester for this block test. tb may be nil for
// CLI usage, in which case the caller owns the tester's lifecycle and MUST Close it.
func (bt *BlockTest) newTester(tb testing.TB, nodeDefaults bool) (*execmoduletester.ExecModuleTester, error) {
	config, ok := testforks.Forks[bt.json.Network]
	if !ok {
		return nil, testforks.UnsupportedForkError{Name: bt.json.Network}
	}
	if err := selectCommitmentVariant(tb, bt.json.Network == testforks.BinaryTree); err != nil {
		return nil, err
	}
	engine := rulesconfig.CreateRulesEngineBareBones(context.Background(), config, log.New())
	mOpts := []execmoduletester.Option{
		execmoduletester.WithGenesisSpec(bt.genesis(config)),
		execmoduletester.WithEngine(engine),
		execmoduletester.WithoutSystemContracts(),
		// insertBlocks imports many blocks per forkchoice update; changesets for all of
		// them keep every block's state root checked and every block unwindable.
		execmoduletester.WithAlwaysGenerateChangesets(true),
	}
	if nodeDefaults {
		pruneMode, err := prune.FromCli(cli.PruneModeFlag.Value, 0, 0, 0, 0)
		if err != nil {
			return nil, err
		}
		mOpts = append(mOpts,
			execmoduletester.WithBatchSize(datasize.MustParseString(cli.BatchSizeFlag.Value)),
			execmoduletester.WithPruneMode(pruneMode),
			execmoduletester.WithDefaultStateCacheBudget(),
		)
	}
	if bt.ExecWorkers > 0 {
		mOpts = append(mOpts, execmoduletester.WithExecWorkerCount(bt.ExecWorkers))
	}
	if bt.wrapBlockReader != nil {
		mOpts = append(mOpts, execmoduletester.WithBlockReaderWrap(bt.wrapBlockReader))
	}
	if bt.wrapStateChangeConsumer != nil {
		mOpts = append(mOpts, execmoduletester.WithStateChangeConsumerWrap(bt.wrapStateChangeConsumer))
	}
	if report := bt.ExecutionPathReporter; report != nil {
		mOpts = append(mOpts, execmoduletester.WithExecutionPathReporter(func(p ethconfig.BlockExecutionPath) {
			// A block delivered without a list keeps the executor's reason.
			if dropped, delivered := bt.deliveredAccessLists.Load(p.Hash); delivered {
				switch {
				case dbg.IgnoreBAL:
					p.Reason = "withheld"
				case dropped.(bool):
					p.Reason = "bad-access-list"
				}
			}
			report(p)
		}))
	}
	return execmoduletester.New(tb, mOpts...), nil
}

// runChecks imports the test blocks into m and validates the result against the
// fixture (genesis, head block hash, post-state, imported headers).
func (bt *BlockTest) runChecks(m *execmoduletester.ExecModuleTester) error {
	if err := bt.validateGenesis(m); err != nil {
		return err
	}

	validBlocks, err := bt.insertBlocks(m, bt.json.Blocks)
	if err != nil {
		return err
	}
	return bt.validateCommitted(m, validBlocks)
}

func (bt *BlockTest) validateCommitted(m *execmoduletester.ExecModuleTester, validBlocks []btBlock) error {
	tx, err := m.DB.BeginTemporalRo(m.Ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if err := bt.validateHeadAndPostState(m, tx); err != nil {
		return err
	}
	head, err := m.BlockReader.CurrentBlock(tx)
	if err != nil {
		return err
	}
	return bt.validateImportedHeaders(tx, head, validBlocks, m)
}

func (bt *BlockTest) validateGenesis(m *execmoduletester.ExecModuleTester) error {
	bt.br = m.BlockReader
	genesisHash := m.Genesis.Hash()
	if genesisHash != bt.json.Genesis.Hash {
		return fmt.Errorf("genesis block hash doesn't match test: computed=%x, test=%x", genesisHash[:6], bt.json.Genesis.Hash[:6])
	}
	genesisRoot := m.Genesis.Root()
	if genesisRoot != bt.json.Genesis.StateRoot {
		return fmt.Errorf("genesis block state root does not match test: computed=%x, test=%x", genesisRoot[:6], bt.json.Genesis.StateRoot[:6])
	}
	return nil
}

func (bt *BlockTest) validateHeadAndPostState(m *execmoduletester.ExecModuleTester, tx kv.TemporalTx) error {
	cmlast := rawdb.ReadHeadBlockHash(tx)
	if common.Hash(bt.json.BestBlock) != cmlast {
		return fmt.Errorf("last block hash validation mismatch: want: %x, have: %x", bt.json.BestBlock, cmlast)
	}
	newDB := state.New(m.NewStateReader(tx))
	if err := bt.validatePostState(newDB); err != nil {
		return fmt.Errorf("post state validation failed: %w", err)
	}
	return nil
}

// RunWithTester runs the block test and returns the ExecModuleTester it built.
// The returned tester's lifetime is bound to t (via t.Cleanup); callers MUST NOT Close it.
func (bt *BlockTest) RunWithTester(t *testing.T) (*execmoduletester.ExecModuleTester, error) {
	m, err := bt.newTester(t, false)
	if err != nil {
		return nil, err
	}
	if err := bt.runChecks(m); err != nil {
		return nil, err
	}
	return m, nil
}

// RunWithTesterCLI is the CLI counterpart of RunWithTester: it builds the tester
// with a nil testing.TB and returns it even on failure so the caller owns its
// lifecycle and MUST Close it.
func (bt *BlockTest) RunWithTesterCLI() (*execmoduletester.ExecModuleTester, error) {
	m, err := bt.newTester(nil, false)
	if err != nil {
		return nil, err
	}
	return m, bt.runChecks(m)
}

// RunCLI executes the test without requiring a testing.T context, suitable for CLI usage.
// A PoS last block that becomes the head is validated as newPayload does, without a forkchoice commit.
// PoW and genesis heads, and a head that validation reports as too far away, go through the forkchoice commit.
func (bt *BlockTest) RunCLI() error {
	m, err := bt.newTester(nil, bt.NodeDefaults)
	if err != nil {
		return err
	}
	defer m.Close()
	return bt.runCLI(m)
}

func (bt *BlockTest) runCLI(m *execmoduletester.ExecModuleTester) error {
	last := len(bt.json.Blocks) - 1
	if last < 0 || !bt.headIsPoSBlock(last) {
		return bt.runChecks(m)
	}
	if err := bt.validateGenesis(m); err != nil {
		return err
	}
	validBlocks, err := bt.insertBlocks(m, bt.json.Blocks[:last])
	if err != nil {
		return err
	}
	return bt.validateInView(m, last, validBlocks)
}

func (bt *BlockTest) headIsPoSBlock(i int) bool {
	h := bt.json.Blocks[i].BlockHeader
	return h != nil && h.Hash == common.Hash(bt.json.BestBlock) && (h.Difficulty == nil || h.Difficulty.IsZero()) && h.Number != nil && !h.Number.IsZero()
}

// validateInView validates block i as newPayload does. With post-state assertions it checks them in a view of
// the block's executed state; without them it uses ValidateChain and opens no view. A too-far-away head goes
// through the forkchoice commit and is checked in the committed database.
func (bt *BlockTest) validateInView(m *execmoduletester.ExecModuleTester, i int, validBlocks []btBlock) error {
	b := bt.json.Blocks[i]
	cb, decodeErr, err := bt.prepareBlock(b)
	if decodeErr != nil {
		bt.Reject(i, nil, decodeErr.Error())
	}
	if err != nil {
		return err
	}
	reject := func(err error) error {
		hash := cb.Hash()
		bt.Reject(i, &hash, err.Error())
		return fmt.Errorf("block #%v insertion into chain failed: %w", cb.NumberU64(), err)
	}
	// InsertChain runs this check for the other blocks.
	if err := cb.HashCheck(false); err != nil {
		return reject(err)
	}
	status, err := m.InsertBlocks(m.Ctx, []*types.Block{cb})
	if err != nil {
		return reject(err)
	}
	if status != execmodule.ExecutionStatusSuccess {
		return reject(fmt.Errorf("insert status %s", status))
	}
	if err := validateHeader(b.BlockHeader, cb.HeaderNoCopy()); err != nil {
		return fmt.Errorf("deserialised block header validation failed: %w", err)
	}
	validBlocks = append(validBlocks, b)
	var (
		result  execmodule.ValidationResult
		view    func() error
		checked bool
	)
	if len(bt.json.Post) == 0 {
		result, err = m.ValidateChain(m.Ctx, cb)
	} else {
		result, view, err = m.ExecModule.ValidateChainAndView(m.Ctx, cb, time.Hour, func(blockTx kv.TemporalTx, _ kv.TemporalGetter) error {
			checked = true
			lastTxNum, err := m.BlockReader.TxnumReader().Max(m.Ctx, blockTx, cb.NumberU64())
			if err != nil {
				return err
			}
			// The view answers reads as of a txNum; its latest values may still be the parent's.
			if err := bt.validatePostState(state.New(state.NewHistoryReaderV3(blockTx, lastTxNum+1))); err != nil {
				return fmt.Errorf("post state validation failed: %w", err)
			}
			tip, _, err := m.BlockReader.BlockWithSenders(m.Ctx, blockTx, cb.Hash(), cb.NumberU64())
			if err != nil {
				return err
			}
			if tip == nil {
				return fmt.Errorf("block #%v %x not in the state view", cb.Number(), cb.Hash())
			}
			return bt.validateImportedHeaders(blockTx, tip, validBlocks, m)
		})
	}
	if err != nil {
		return err
	}
	switch result.ValidationStatus {
	case execmodule.ExecutionStatusSuccess:
	case execmodule.ExecutionStatusTooFarAway:
		if err := m.InsertChain(&blockgen.ChainPack{Blocks: []*types.Block{cb}, Headers: []*types.Header{cb.Header()}, TopBlock: cb}); err != nil {
			return reject(err)
		}
		return bt.validateCommitted(m, validBlocks)
	default:
		return reject(fmt.Errorf("validation status %s: %s", result.ValidationStatus, result.ValidationError))
	}
	if len(bt.json.Post) == 0 {
		return bt.validateStoredHeaders(m, cb, validBlocks)
	}
	if view != nil {
		if err := view(); err != nil {
			return err
		}
	}
	if !checked {
		return errors.New("no state view of the last block")
	}
	return nil
}

// validateStoredHeaders checks the stored headers of cb and its parents, for a fixture without post-state assertions.
func (bt *BlockTest) validateStoredHeaders(m *execmoduletester.ExecModuleTester, cb *types.Block, validBlocks []btBlock) error {
	hash, number := cb.Hash(), cb.NumberU64()
	tip, err := m.ExecModule.GetHeader(m.Ctx, &hash, &number)
	if err != nil {
		return err
	}
	if tip == nil {
		return fmt.Errorf("no header of the last block %d %x", number, hash)
	}
	if err := validateHeader(validBlocks[len(validBlocks)-1].BlockHeader, tip); err != nil {
		return fmt.Errorf("imported block header validation failed: %w", err)
	}
	tx, err := m.DB.BeginTemporalRo(m.Ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	parent, _, err := m.BlockReader.BlockWithSenders(m.Ctx, tx, cb.ParentHash(), cb.NumberU64()-1)
	if err != nil {
		return err
	}
	return bt.validateImportedHeaders(tx, parent, validBlocks, m)
}

// RunCLIWith is RunCLI with deliver importing the chain in place of the
// test's blocks.
func (bt *BlockTest) RunCLIWith(deliver func(m *execmoduletester.ExecModuleTester) error) error {
	m, err := bt.newTester(nil, bt.NodeDefaults)
	if err != nil {
		return err
	}
	defer m.Close()
	if err := bt.validateGenesis(m); err != nil {
		return err
	}
	if err := deliver(m); err != nil {
		return err
	}
	tx, err := m.DB.BeginTemporalRo(m.Ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	return bt.validateHeadAndPostState(m, tx)
}

func (bt *BlockTest) genesis(config *chain.Config) *types.Genesis {
	return &types.Genesis{
		Config:                config,
		Nonce:                 bt.json.Genesis.Nonce.Uint64(),
		Timestamp:             bt.json.Genesis.Timestamp,
		ParentHash:            bt.json.Genesis.ParentHash,
		ExtraData:             bt.json.Genesis.ExtraData,
		GasLimit:              bt.json.Genesis.GasLimit,
		GasUsed:               bt.json.Genesis.GasUsed,
		Difficulty:            bt.json.Genesis.Difficulty,
		Mixhash:               bt.json.Genesis.MixHash,
		Coinbase:              bt.json.Genesis.Coinbase,
		Alloc:                 bt.json.Pre,
		BaseFee:               bt.json.Genesis.BaseFeePerGas,
		BlobGasUsed:           bt.json.Genesis.BlobGasUsed,
		ExcessBlobGas:         bt.json.Genesis.ExcessBlobGas,
		ParentBeaconBlockRoot: bt.json.Genesis.ParentBeaconBlockRoot,
		RequestsHash:          bt.json.Genesis.RequestsHash,
		BlockAccessListHash:   bt.json.Genesis.BlockAccessListHash,
		SlotNumber:            bt.json.Genesis.SlotNumber,
	}
}

/*
See https://github.com/ethereum/tests/wiki/Blockchain-Tests-II

	Whether a block is valid or not is a bit subtle, it's defined by presence of
	blockHeader, transactions and uncleHeaders fields. If they are missing, the block is
	invalid and we must verify that we do not accept it.

	Since some tests mix valid and invalid blocks we need to check this for every block.

	If a block is invalid it does not necessarily fail the test, if it's invalidness is
	expected we are expected to ignore it and continue processing and then validate the
	post state.
*/
func (bt *BlockTest) insertBlocks(m *execmoduletester.ExecModuleTester, blocks []btBlock) ([]btBlock, error) {
	validBlocks := make([]btBlock, 0)
	// Valid blocks that extend each other go in with one forkchoice update: a
	// forkchoice update per block costs more than executing an empty block.
	var run []*types.Block
	var runHeaders []*types.Header
	var runIndexes []int
	insertOne := func(cb *types.Block) error {
		return m.InsertChain(&blockgen.ChainPack{Blocks: []*types.Block{cb}, Headers: []*types.Header{cb.Header()}, TopBlock: cb})
	}
	insertRun := func() error {
		if len(run) == 0 {
			return nil
		}
		top := run[len(run)-1]
		if err := m.InsertChain(&blockgen.ChainPack{Blocks: run, Headers: runHeaders, TopBlock: top}); err != nil {
			// Insert the blocks one by one to find the block that fails.
			for i, cb := range run {
				if err := insertOne(cb); err != nil {
					hash := cb.Hash()
					bt.Reject(runIndexes[i], &hash, err.Error())
					return fmt.Errorf("block #%v insertion into chain failed: %w", cb.NumberU64(), err)
				}
			}
			return fmt.Errorf("blocks #%v-#%v insertion into chain failed: %w", run[0].NumberU64(), top.NumberU64(), err)
		}
		run, runHeaders, runIndexes = run[:0], runHeaders[:0], runIndexes[:0]
		return nil
	}
	for bi, b := range blocks {
		// The pending blocks go in before a block that does not extend them is prepared: an expected-invalid
		// block's rejection is its own, and a repeated block's access list does not replace theirs.
		if len(run) > 0 && (b.BlockHeader == nil || b.BlockHeader.ParentHash != run[len(run)-1].Hash()) {
			if err := insertRun(); err != nil {
				return nil, err
			}
		}
		cb, decodeErr, err := bt.prepareBlock(b)
		if err != nil {
			// The pending blocks come first in the fixture: their rejections go first.
			if err := insertRun(); err != nil {
				return nil, err
			}
			if decodeErr != nil {
				bt.Reject(bi, nil, decodeErr.Error())
			}
			if b.BlockHeader == nil {
				continue // OK - block is supposed to be invalid, continue with next block
			}
			return nil, err
		}
		if b.BlockHeader != nil {
			// validate RLP decoding by checking all values against test file JSON
			if err = validateHeader(b.BlockHeader, cb.HeaderNoCopy()); err != nil {
				return nil, errors.Join(insertRun(), fmt.Errorf("deserialised block header validation failed: %w", err))
			}
			run, runHeaders, runIndexes = append(run, cb), append(runHeaders, cb.Header()), append(runIndexes, bi)
			validBlocks = append(validBlocks, b)
			continue
		}
		previousHead, err := m.ExecModule.CurrentHeader(m.Ctx)
		if err != nil {
			return nil, err
		}
		if err := insertOne(cb); err != nil {
			hash := cb.Hash()
			bt.Reject(bi, &hash, err.Error())
			continue // OK - block is supposed to be invalid, continue with next block
		}
		isCanonical, err := bt.isCanonical(m, cb)
		if err != nil {
			return nil, err
		}
		if isCanonical && !m.ChainConfig.IsByzantium(cb.NumberU64()) {
			// Staged execution does not retain the per-transaction post-state roots needed
			// for legacy receipt tries, so use the slower receipt generator to reconstruct them.
			receiptHash, err := bt.preByzantiumReceiptHash(m, cb)
			if err != nil {
				return nil, err
			}
			if receiptHash != cb.ReceiptHash() {
				hash := cb.Hash()
				bt.Reject(bi, &hash, fmt.Sprintf("receiptHash mismatch: %x != %x, headerNum=%d, %x",
					receiptHash, cb.ReceiptHash(), cb.NumberU64(), hash))
				if err := restoreForkChoice(m, previousHead.Hash()); err != nil {
					return nil, err
				}
				continue
			}
		}
		if isCanonical {
			return nil, fmt.Errorf("block (index %d) insertion should have failed due to: %v", bi, b.ExpectException)
		}
	}
	return validBlocks, insertRun()
}

// prepareBlock decodes block b with its access list and checks its hash against the fixture.
// A decoding failure is also returned as decodeErr, for the caller to record as a rejection.
func (bt *BlockTest) prepareBlock(b btBlock) (cb *types.Block, decodeErr, err error) {
	cb, err = b.decode()
	if err != nil {
		return nil, err, fmt.Errorf("block RLP decoding failed when expected to succeed: %w", err)
	}
	accessList, dropped := b.accessList(cb.HeaderNoCopy())
	cb = types.NewBlockFromNetwork(cb.HeaderNoCopy(), cb.Body(), accessList)
	if accessList != nil || dropped {
		bt.deliveredAccessLists.Store(cb.Hash(), dropped)
	}
	if b.BlockHeader != nil && b.BlockHeader.Hash != cb.Hash() {
		return nil, nil, fmt.Errorf("block hash: want: %x have: %x", b.BlockHeader.Hash, cb.Hash())
	}
	return cb, nil, nil
}

func (bt *BlockTest) preByzantiumReceiptHash(m *execmoduletester.ExecModuleTester, block *types.Block) (common.Hash, error) {
	tx, err := m.DB.BeginTemporalRo(m.Ctx)
	if err != nil {
		return common.Hash{}, err
	}
	defer tx.Rollback()
	receipts, err := m.ReceiptsReader.GetReceipts(m.Ctx, m.ChainConfig, tx, block, eth.ReceiptsOpts{})
	if err != nil {
		return common.Hash{}, err
	}
	return types.DeriveSha(receipts), nil
}

func restoreForkChoice(m *execmoduletester.ExecModuleTester, headHash common.Hash) error {
	m.ExecModule.WaitIdle(m.Ctx)
	result, err := m.ExecModule.UpdateForkChoice(m.Ctx, headHash, headHash, headHash)
	if err != nil {
		return err
	}
	m.ExecModule.WaitIdle(m.Ctx)
	if result.Status != execmodule.ExecutionStatusSuccess {
		return fmt.Errorf("restore fork choice failed, status: %s, error: %s", result.Status, result.ValidationError)
	}
	return nil
}

// isCanonical reports whether block is the canonical block at its height.
func (bt *BlockTest) isCanonical(m *execmoduletester.ExecModuleTester, block *types.Block) (bool, error) {
	roTx, err := m.DB.BeginRo(m.Ctx)
	if err != nil {
		return false, err
	}
	defer roTx.Rollback()
	canonical, _, err := bt.br.CanonicalHash(context.Background(), roTx, block.NumberU64())
	if err != nil {
		return false, err
	}
	return canonical == block.Hash(), nil
}

// equalPtr reports whether two optional pointers point to equal values.
func equalPtr[T comparable](a, b *T) bool {
	if a == nil {
		return b == nil
	}
	return b != nil && *a == *b
}

func validateHeader(h *btHeader, h2 *types.Header) error {
	if h == nil {
		return errors.New("validateHeader: h == nil")
	}
	if h2 == nil {
		return errors.New("validateHeader: h2 == nil")
	}
	if h.Bloom != h2.Bloom {
		return fmt.Errorf("bloom: want: %x have: %x", h.Bloom, h2.Bloom)
	}
	if h.Coinbase != h2.Coinbase {
		return fmt.Errorf("coinbase: want: %x have: %x", h.Coinbase, h2.Coinbase)
	}
	if h.MixHash != h2.MixDigest {
		return fmt.Errorf("MixHash: want: %x have: %x", h.MixHash, h2.MixDigest)
	}
	if h.Nonce != h2.Nonce {
		return fmt.Errorf("nonce: want: %x have: %x", h.Nonce, h2.Nonce)
	}
	if !equalPtr(h.Number, &h2.Number) {
		return fmt.Errorf("number: want: %v have: %v", h.Number, &h2.Number)
	}
	if h.ParentHash != h2.ParentHash {
		return fmt.Errorf("parent hash: want: %x have: %x", h.ParentHash, h2.ParentHash)
	}
	if h.ReceiptTrie != h2.ReceiptHash {
		return fmt.Errorf("receipt hash: want: %x have: %x", h.ReceiptTrie, h2.ReceiptHash)
	}
	if h.TransactionsTrie != h2.TxHash {
		return fmt.Errorf("txn hash: want: %x have: %x", h.TransactionsTrie, h2.TxHash)
	}
	if h.StateRoot != h2.Root {
		return fmt.Errorf("state hash: want: %x have: %x", h.StateRoot, h2.Root)
	}
	if h.UncleHash != h2.UncleHash {
		return fmt.Errorf("uncle hash: want: %x have: %x", h.UncleHash, h2.UncleHash)
	}
	if !bytes.Equal(h.ExtraData, h2.Extra) {
		return fmt.Errorf("extra data: want: %x have: %x", h.ExtraData, h2.Extra)
	}
	if !equalPtr(h.Difficulty, &h2.Difficulty) {
		return fmt.Errorf("difficulty: want: %v have: %v", h.Difficulty, &h2.Difficulty)
	}
	if h.GasLimit != h2.GasLimit {
		return fmt.Errorf("gasLimit: want: %d have: %d", h.GasLimit, h2.GasLimit)
	}
	if h.GasUsed != h2.GasUsed {
		return fmt.Errorf("gasUsed: want: %d have: %d", h.GasUsed, h2.GasUsed)
	}
	if h.Timestamp != h2.Time {
		return fmt.Errorf("timestamp: want: %v have: %v", h.Timestamp, h2.Time)
	}
	if !equalPtr(h.BaseFeePerGas, h2.BaseFee) {
		return fmt.Errorf("baseFeePerGas: want: %v have: %v", h.BaseFeePerGas, h2.BaseFee)
	}
	if !equalPtr(h.WithdrawalsRoot, h2.WithdrawalsHash) {
		return fmt.Errorf("withdrawalsRoot: want: %v have: %v", h.WithdrawalsRoot, h2.WithdrawalsHash)
	}
	if !equalPtr(h.BlobGasUsed, h2.BlobGasUsed) {
		return fmt.Errorf("blobGasUsed: want: %v have: %v", h.BlobGasUsed, h2.BlobGasUsed)
	}
	if !equalPtr(h.ExcessBlobGas, h2.ExcessBlobGas) {
		return fmt.Errorf("excessBlobGas: want: %v have: %v", h.ExcessBlobGas, h2.ExcessBlobGas)
	}
	if !equalPtr(h.ParentBeaconBlockRoot, h2.ParentBeaconBlockRoot) {
		return fmt.Errorf("parentBeaconBlockRoot: want: %v have: %v", h.ParentBeaconBlockRoot, h2.ParentBeaconBlockRoot)
	}
	if !equalPtr(h.RequestsHash, h2.RequestsHash) {
		return fmt.Errorf("requestsHash: want: %v have: %v", h.RequestsHash, h2.RequestsHash)
	}
	if !equalPtr(h.BlockAccessListHash, h2.BlockAccessListHash) {
		return fmt.Errorf("blockAccessListHash: want: %v have: %v", h.BlockAccessListHash, h2.BlockAccessListHash)
	}
	if !equalPtr(h.SlotNumber, h2.SlotNumber) {
		return fmt.Errorf("slotNumber: want: %v have: %v", h.SlotNumber, h2.SlotNumber)
	}
	return nil
}

func (bt *BlockTest) validatePostState(statedb *state.TransactionState) error {
	// validate post state accounts in test file against what we have in state db
	for addr, acct := range bt.json.Post {
		// address is indirectly verified by the other fields, as it's the db key
		address := accounts.InternAddress(addr)
		code2, err := statedb.GetCode(address)
		if err != nil {
			return err
		}
		balance2, err := statedb.GetBalance(address)
		if err != nil {
			return err
		}
		nonce2, err := statedb.GetNonce(address)
		if err != nil {
			return err
		}
		if nonce2 != acct.Nonce {
			return fmt.Errorf("account nonce mismatch for addr: %x want: %d have: %d", addr, acct.Nonce, nonce2)
		}
		if !bytes.Equal(code2, acct.Code) {
			return fmt.Errorf("account code mismatch for addr: %x want: %v have: %s", addr, acct.Code, hex.EncodeToString(code2))
		}
		if balance2.ToBig().Cmp(acct.Balance) != 0 {
			return fmt.Errorf("account balance mismatch for addr: %x, want: %d, have: %d", addr, acct.Balance, &balance2)
		}
		for loc, val := range acct.Storage {
			val1 := uint256.NewInt(0).SetBytes(val[:])
			val2, _ := statedb.GetState(address, accounts.InternKey(loc))
			if !val1.Eq(&val2) {
				return fmt.Errorf("storage mismatch for addr: %x loc: %x want: %d have: %d", addr, loc, val1, &val2)
			}
		}
	}
	return nil
}

func (bt *BlockTest) validateImportedHeaders(tx kv.Tx, head *types.Block, validBlocks []btBlock, m *execmoduletester.ExecModuleTester) error {
	// to get constant lookup when verifying block headers by hash (some tests have many blocks)
	bmap := make(map[common.Hash]btBlock, len(bt.json.Blocks))
	for _, b := range validBlocks {
		bmap[b.BlockHeader.Hash] = b
	}
	// iterate over blocks backwards from HEAD and validate imported
	// headers vs test file. some tests have reorgs, and we import
	// block-by-block, so we can only validate imported headers after
	// all blocks have been processed by BlockChain, as they may not
	// be part of the longest chain until last block is imported.
	for b := head; b != nil && b.NumberU64() != 0; {
		if err := validateHeader(bmap[b.Hash()].BlockHeader, b.HeaderNoCopy()); err != nil {
			return fmt.Errorf("imported block header validation failed: %w", err)
		}
		number := rawdb.ReadHeaderNumber(tx, b.ParentHash())
		if number == nil {
			break
		}
		b, _, _ = m.BlockReader.BlockWithSenders(m.Ctx, tx, b.ParentHash(), *number)
	}
	return nil
}

func (bb *btBlock) decode() (*types.Block, error) {
	data, err := hexutil.Decode(bb.Rlp)
	if err != nil {
		return nil, err
	}
	var b types.Block
	err = rlp.DecodeBytes(data, &b)
	return &b, err
}
