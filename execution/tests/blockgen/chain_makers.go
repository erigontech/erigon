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

package blockgen

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/db/state/execctx/execctxapi"
	"github.com/erigontech/erigon/execution/builder"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
)

// BlockGen creates blocks for testing.
// See GenerateChain for a detailed explanation.
type BlockGen struct {
	i           int
	parent      *types.Block
	chain       []*types.Block
	header      *types.Header
	stateReader state.StateReader
	ts          *state.TransactionState
	versionMap  *state.VersionMap
	blockIO     *state.VersionedIO
	gasPool     *protocol.GasPool
	gasUsed     *protocol.GasUsed // EIP-8037: cumulative per-dimension gas across txns
	txs         []types.Transaction
	receipts    types.Receipts
	uncles      []*types.Header
	withdrawals []*types.Withdrawal

	config *chain.Config
	engine rules.Engine

	beforeAddTx func()
}

// SetCoinbase sets the coinbase of the generated block.
// It can be called at most once.
func (b *BlockGen) SetCoinbase(addr common.Address) {
	if b.gasPool != nil {
		if len(b.txs) > 0 {
			panic("coinbase must be set before adding transactions")
		}
		panic("coinbase can only be set once")
	}
	b.header.Coinbase = addr
	b.gasPool = new(protocol.GasPool).AddGas(b.header.GasLimit).AddBlobGas(b.config.GetMaxBlobGasPerBlock(b.header.Time))
}

// SetExtra sets the extra data field of the generated block.
func (b *BlockGen) SetExtra(data []byte) {
	b.header.Extra = data
}

// SetNonce sets the nonce field of the generated block.
func (b *BlockGen) SetNonce(nonce types.BlockNonce) {
	b.header.Nonce = nonce
}

// SetDifficulty sets the difficulty field of the generated block. For Ethash,
// use GenerateChainWithTimeOffsets to calculate difficulty from the timestamp.
func (b *BlockGen) SetDifficulty(diff uint64) {
	b.header.Difficulty.SetUint64(diff)
}

// AddTx adds a transaction to the generated block. If no coinbase has
// been set, the block's coinbase is set to the zero address.
//
// AddTx panics if the transaction cannot be executed. In addition to
// the protocol-imposed limitations (gas limit, etc.), there are some
// further limitations on the content of transactions that can be
// added. Notably, contract code relying on the BLOCKHASH instruction
// will panic during execution.
func (b *BlockGen) AddTx(tx types.Transaction) {
	b.AddTxWithChain(nil, nil, tx)
}

func (b *BlockGen) AddFailedTx(tx types.Transaction) {
	b.AddFailedTxWithChain(nil, nil, tx)
}

// AddTxWithChain adds a transaction to the generated block. If no coinbase has
// been set, the block's coinbase is set to the zero address.
//
// AddTxWithChain panics if the transaction cannot be executed. In addition to
// the protocol-imposed limitations (gas limit, etc.), there are some
// further limitations on the content of transactions that can be
// added. If contract code relies on the BLOCKHASH instruction,
// the block in chain will be returned.
func (b *BlockGen) AddTxWithChain(getHeader func(hash common.Hash, number uint64) (*types.Header, error), engine rules.Engine, txn types.Transaction) {
	if b.beforeAddTx != nil {
		b.beforeAddTx()
	}
	if b.gasPool == nil {
		b.SetCoinbase(common.Address{})
	}
	// Clear any stale versioned reads/writes accumulated between transactions
	// (e.g. from TxNonce calls in the gen callback). These reads were recorded
	// with the previous tx's txIndex and must not pollute the next tx's read set.
	b.ts.ResetIO()
	txVersion := state.Version{BlockNum: b.header.Number.Uint64(), TxIndex: len(b.txs)}
	b.ts.WithTxContext(txVersion.BlockNum, txVersion.TxIndex)
	if b.gasUsed == nil {
		b.gasUsed = new(protocol.GasUsed)
	}
	receipt, err := protocol.ApplyTransaction(b.config, protocol.GetHashFn(b.header, getHeader), engine, accounts.InternAddress(b.header.Coinbase), b.gasPool, b.ts, b.header, txn, b.gasUsed, vm.Config{})
	protocol.SetGasUsed(b.header, b.gasUsed)
	if err != nil {
		panic(err)
	}

	writes, err := b.ts.FinalizedWrites(b.blockRules())
	if err != nil {
		panic(err)
	}
	b.blockIO.RecordReads(txVersion, b.ts.Reads())
	b.blockIO.RecordWrites(txVersion, writes)
	b.versionMap.FlushWrites(writes, true)
	b.ts.ResetIO()

	b.txs = append(b.txs, txn)
	b.receipts = append(b.receipts, receipt)
}

func (b *BlockGen) blockRules() *chain.Rules {
	blockContext := protocol.NewEVMBlockContext(
		b.header, protocol.GetHashFn(b.header, nil), b.engine, accounts.NilAddress, b.config,
	)
	return blockContext.Rules(b.config)
}

func (b *BlockGen) AddFailedTxWithChain(getHeader func(hash common.Hash, number uint64) (*types.Header, error), engine rules.Engine, txn types.Transaction) {
	if b.beforeAddTx != nil {
		b.beforeAddTx()
	}
	if b.gasPool == nil {
		b.SetCoinbase(common.Address{})
	}
	b.ts.ResetIO()
	txVersion := state.Version{BlockNum: b.header.Number.Uint64(), TxIndex: len(b.txs)}
	b.ts.WithTxContext(txVersion.BlockNum, txVersion.TxIndex)
	if b.gasUsed == nil {
		b.gasUsed = new(protocol.GasUsed)
	}
	receipt, err := protocol.ApplyTransaction(b.config, protocol.GetHashFn(b.header, getHeader), engine, accounts.InternAddress(b.header.Coinbase), b.gasPool, b.ts, b.header, txn, b.gasUsed, vm.Config{})
	protocol.SetGasUsed(b.header, b.gasUsed)
	// A reverted transaction (err==nil, status Failed) is still included: its nonce
	// bump and gas payment survive the revert and must be flushed so a later tx of
	// the same sender sees the advanced nonce. A truly invalid tx (err!=nil) bumps
	// nothing, so its versioned writes are not flushed.
	if err == nil {
		writes, err := b.ts.FinalizedWrites(b.blockRules())
		if err != nil {
			panic(err)
		}
		b.blockIO.RecordReads(txVersion, b.ts.Reads())
		b.blockIO.RecordWrites(txVersion, writes)
		b.versionMap.FlushWrites(writes, true)
		b.ts.ResetIO()
	}
	b.txs = append(b.txs, txn)
	b.receipts = append(b.receipts, receipt)
}

// AddUncheckedTx forcefully adds a transaction to the block without any
// validation.
//
// AddUncheckedTx will cause consensus failures when used during real
// chain processing. This is best used in conjunction with raw block insertion.
func (b *BlockGen) AddUncheckedTx(tx types.Transaction) {
	b.txs = append(b.txs, tx)
}

func (b *BlockGen) AddWithdrawal(withdrawal *types.Withdrawal) {
	b.withdrawals = append(b.withdrawals, withdrawal)
}

// Number returns the block number of the block being generated.
func (b *BlockGen) Number() *uint256.Int {
	return new(uint256.Int).Set(&b.header.Number)
}

// AddUncheckedReceipt forcefully adds a receipts to the block without a
// backing transaction.
//
// AddUncheckedReceipt will cause consensus failures when used during real
// chain processing. This is best used in conjunction with raw block insertion.
func (b *BlockGen) AddUncheckedReceipt(receipt *types.Receipt) {
	b.receipts = append(b.receipts, receipt)
}

// TxNonce returns the next valid transaction nonce for the
// account at addr. It panics if the account does not exist.
func (b *BlockGen) TxNonce(addr common.Address) uint64 {
	// Read with the "next tx" txIndex so that versionedRead's floor(txIdx-1) sees all
	// previously completed txs' writes, including the previous tx's nonce write.
	b.ts.WithTxContext(b.header.Number.Uint64(), len(b.txs))
	exist, err := b.ts.Exist(accounts.InternAddress(addr))
	if err != nil {
		panic(fmt.Sprintf("can't get account: %s", err))
	}
	if !exist {
		panic("account does not exist")
	}
	nonce, err := b.ts.GetNonce(accounts.InternAddress(addr))
	if err != nil {
		panic(fmt.Sprintf("can't get account: %s", err))
	}
	return nonce
}

// AddUncle adds an uncle header to the generated block.
// If the block is a PoS block (difficulty == 0), uncles are not allowed and the
// call is silently ignored to avoid failures when using the merge engine.
func (b *BlockGen) AddUncle(h *types.Header) {
	if misc.IsPoSHeader(b.header) {
		return
	}
	b.uncles = append(b.uncles, h)
}

// PrevBlock returns a previously generated block by number. It panics if
// num is greater or equal to the number of the block being generated.
// For index -1, PrevBlock returns the parent block given to GenerateChain.
func (b *BlockGen) PrevBlock(index int) *types.Block {
	if index >= b.i {
		panic(fmt.Errorf("block index %d out of range (%d,%d)", index, -1, b.i))
	}
	if index == -1 {
		return b.parent
	}
	return b.chain[index]
}

func (b *BlockGen) GetHeader() *types.Header {
	return b.header
}

func (b *BlockGen) GetParent() *types.Block {
	return b.parent
}

func (b *BlockGen) GetReceipts() []*types.Receipt {
	return b.receipts
}

var GenerateTrace bool

type ChainPack struct {
	Headers  []*types.Header
	Blocks   []*types.Block
	Receipts []types.Receipts
	TopBlock *types.Block // Convenience field to access the last block
}

func (cp *ChainPack) Length() int {
	return len(cp.Blocks)
}

// OneBlock returns a ChainPack which contains just one
// block with given index
func (cp *ChainPack) Slice(i, j int) *ChainPack {
	return &ChainPack{
		Headers:  cp.Headers[i:j],
		Blocks:   cp.Blocks[i:j],
		Receipts: cp.Receipts[i:j],
		TopBlock: cp.Blocks[j-1],
	}
}

// Copy creates a deep copy of the ChainPack.
func (cp *ChainPack) Copy() *ChainPack {
	headers := make([]*types.Header, 0, len(cp.Headers))
	for _, header := range cp.Headers {
		headers = append(headers, types.CopyHeader(header))
	}

	blocks := make([]*types.Block, 0, len(cp.Blocks))
	for _, block := range cp.Blocks {
		blocks = append(blocks, block.Copy())
	}

	receipts := make([]types.Receipts, 0, len(cp.Receipts))
	for _, receiptList := range cp.Receipts {
		receiptListCopy := make(types.Receipts, 0, len(receiptList))
		for _, receipt := range receiptList {
			receiptListCopy = append(receiptListCopy, receipt.Copy())
		}
		receipts = append(receipts, receiptListCopy)
	}

	topBlock := cp.TopBlock.Copy()

	return &ChainPack{
		Headers:  headers,
		Blocks:   blocks,
		Receipts: receipts,
		TopBlock: topBlock,
	}
}

var (
	withdrawalRequestCode        = common.Hex2Bytes("3373fffffffffffffffffffffffffffffffffffffffe1460cb5760115f54807fffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff146101f457600182026001905f5b5f82111560685781019083028483029004916001019190604d565b909390049250505036603814608857366101f457346101f4575f5260205ff35b34106101f457600154600101600155600354806003026004013381556001015f35815560010160203590553360601b5f5260385f601437604c5fa0600101600355005b6003546002548082038060101160df575060105b5f5b8181146101835782810160030260040181604c02815460601b8152601401816001015481526020019060020154807fffffffffffffffffffffffffffffffff00000000000000000000000000000000168252906010019060401c908160381c81600701538160301c81600601538160281c81600501538160201c81600401538160181c81600301538160101c81600201538160081c81600101535360010160e1565b910180921461019557906002556101a0565b90505f6002555f6003555b5f54807fffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff14156101cd57505f5b6001546002828201116101e25750505f6101e8565b01600290035b5f555f600155604c025ff35b5f5ffd")
	withdrawalRequestCodeHash    = accounts.InternCodeHash(crypto.Keccak256Hash(withdrawalRequestCode))
	consolidationRequestCode     = common.Hex2Bytes("3373fffffffffffffffffffffffffffffffffffffffe1460d35760115f54807fffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff1461019a57600182026001905f5b5f82111560685781019083028483029004916001019190604d565b9093900492505050366060146088573661019a573461019a575f5260205ff35b341061019a57600154600101600155600354806004026004013381556001015f358155600101602035815560010160403590553360601b5f5260605f60143760745fa0600101600355005b6003546002548082038060021160e7575060025b5f5b8181146101295782810160040260040181607402815460601b815260140181600101548152602001816002015481526020019060030154905260010160e9565b910180921461013b5790600255610146565b90505f6002555f6003555b5f54807fffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff141561017357505f5b6001546001828201116101885750505f61018e565b01600190035b5f555f6001556074025ff35b5f5ffd")
	consolidationRequestCodeHash = accounts.InternCodeHash(crypto.Keccak256Hash(consolidationRequestCode))
)

func PragueRequestContracts() (withdrawal, consolidation []byte) {
	return bytes.Clone(withdrawalRequestCode), bytes.Clone(consolidationRequestCode)
}

func InitPraguePreDeploys(db kv.TemporalRwDB, config *chain.Config, logger log.Logger) error {
	ctx := context.Background()
	withdrawalAddr := config.GetWithdrawalRequestContract()
	consolidationAddr := config.GetConsolidationRequestContract()
	tx, err := db.BeginTemporalRw(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	domains, err := execctx.NewSharedDomains(ctx, tx, logger)
	if err != nil {
		return err
	}
	defer domains.Close()
	latestTxNum, _, err := domains.SeekCommitment(ctx, tx)
	if err != nil {
		return err
	}
	stateWriter := state.NewWriter(domains.AsPutDel(tx), nil, latestTxNum)

	err = stateWriter.UpdateAccountData(withdrawalAddr, &accounts.Account{}, &accounts.Account{
		CodeHash: withdrawalRequestCodeHash,
		Nonce:    1,
	})
	if err != nil {
		return err
	}
	err = stateWriter.UpdateAccountCode(withdrawalAddr, 0, withdrawalRequestCodeHash, withdrawalRequestCode)
	if err != nil {
		return err
	}
	err = stateWriter.UpdateAccountData(consolidationAddr, &accounts.Account{}, &accounts.Account{
		CodeHash: consolidationRequestCodeHash,
		Nonce:    1,
	})
	if err != nil {
		return err
	}
	err = stateWriter.UpdateAccountCode(consolidationAddr, 0, consolidationRequestCodeHash, consolidationRequestCode)
	if err != nil {
		return err
	}

	return domains.Commit(ctx, tx)
}

// GenerateChain builds n blocks on top of parent. It reads the parent's state
// from db and carries changes between generated blocks in a temporary overlay.
//
// The generator function is called with a new block generator for
// every block. Any transactions and uncles added to the generator
// become part of the block. If gen is nil, each block has no transactions
// or uncles and inherits its parent's coinbase.
//
// Blocks created by GenerateChain do not contain valid proof of work
// values. Inserting them into BlockChain requires use of FakePow or
// a similar non-validating proof of work implementation.
func GenerateChain(config *chain.Config, parent *types.Block, engine rules.Engine, db kv.TemporalRoDB, n int, gen func(int, *BlockGen)) (*ChainPack, error) {
	return GenerateChainWithTimeOffsets(config, parent, engine, db, make([]int64, n), gen)
}

// GenerateChainWithTimeOffsets generates one block per offset. Each offset adds
// signed seconds to the usual ten-second interval from that block's parent.
// The header and fork transitions use the resulting timestamp before gen runs.
func GenerateChainWithTimeOffsets(config *chain.Config, parent *types.Block, engine rules.Engine, db kv.TemporalRoDB, timeOffsets []int64, gen func(int, *BlockGen)) (*ChainPack, error) {
	if config == nil {
		config = chain.AllProtocolChanges
	}
	n := len(timeOffsets)
	headers, blocks, receipts := make([]*types.Header, n), make(types.Blocks, n), make([]types.Receipts, n)
	chainreader := &FakeChainReader{Cfg: config, current: parent}
	ctx := context.Background()
	tx, err := db.BeginTemporalRo(context.Background())
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	chainreader.getHeader = func(hash common.Hash, number uint64) *types.Header {
		for _, header := range headers {
			if header != nil && header.Number.Uint64() == number && header.Hash() == hash {
				return header
			}
		}
		return rawdb.ReadHeader(tx, hash, number)
	}
	logger := log.New("generate-chain", config.ChainName)

	domains, err := execctx.NewSharedDomains(ctx, tx, logger)
	if err != nil {
		return nil, err
	}
	defer domains.Close()
	domains.EnableParaTrieDB(db)
	if _, _, err := domains.SeekCommitment(ctx, tx); err != nil {
		return nil, err
	}

	overlays := []*execctx.SharedDomains{domains}
	if config.BinaryTrieTime != nil && len(domains.CommitmentDomains()) > 1 {
		bin, err := execctx.NewSharedDomains(ctx, tx, logger, execctx.WithPBinOnly())
		if err != nil {
			return nil, err
		}
		defer bin.Close()
		overlays = append(overlays, bin)
	}

	stateReader := state.NewReaderV3(domains.AsStateGetter(tx, execctxapi.StateGetterOptions{}))

	txNum, err := rawdbv3.TxNums.Max(ctx, tx, parent.NumberU64())
	if err != nil {
		return nil, err
	}
	txNumIncrement := func() {
		txNum++
	}
	genblock := func(i int, parent *types.Block, timestamp uint64, ts *state.TransactionState, stateReader state.StateReader) (*types.Block, types.Receipts, error) {
		txNumIncrement()
		versionMap := ts.VersionMap()

		b := &BlockGen{
			i:           i,
			chain:       blocks,
			parent:      parent,
			ts:          ts,
			versionMap:  versionMap,
			stateReader: stateReader,
			config:      config,
			engine:      engine,
			txs:         make([]types.Transaction, 0, 1),
			receipts:    make([]*types.Receipt, 0, 1),
			uncles:      make([]*types.Header, 0, 1),
			beforeAddTx: func() {
				txNumIncrement()
			},
		}
		if config.IsShanghai(timestamp) {
			b.withdrawals = []*types.Withdrawal{}
		}
		b.header = makeHeader(chainreader, parent.HeaderNoCopy(), b.engine, timestamp)
		// blockIO carries the per-phase write-sets: it feeds both the Amsterdam
		// BAL and the versioned write-set commit.
		b.blockIO = &state.VersionedIO{}
		// Mutate the state and block according to any hard-fork specs
		if daoBlock := config.DAOForkBlock; daoBlock != nil {
			if b.header.Number.Uint64() >= *daoBlock && b.header.Number.Uint64() < *daoBlock+misc.DAOForkExtraRange {
				b.header.Extra = bytes.Clone(misc.DAOForkBlockExtra)
			}
		}
		// Set ParentBeaconBlockRoot for Cancun+ blocks before InitializeBlockExecution
		// so that EIP-4788 can store it during initialization.
		if config.IsCancun(b.header.Time) {
			beaconBlockRoot := b.header.Hash().U256()
			beaconBlockRoot.AddUint64(&beaconBlockRoot, 1)
			parentBeaconBlockRoot := common.U256ToHash(beaconBlockRoot)
			b.header.ParentBeaconBlockRoot = &parentBeaconBlockRoot
		}
		if b.engine != nil {
			// Set tx context for system init call (txIndex -1)
			ts.ResetIO()
			ts.WithTxContext(b.header.Number.Uint64(), -1)
			err := protocol.InitializeBlockExecution(b.engine, chainreader, b.header, config, ts, logger, nil)
			if err != nil {
				return nil, nil, fmt.Errorf("call to InitializeBlockExecution: %w", err)
			}
			// Record system call I/O into blockIO for BAL computation
			initVersion := state.Version{BlockNum: b.header.Number.Uint64(), TxIndex: -1}
			writes, err := ts.FinalizedWrites(b.blockRules())
			if err != nil {
				return nil, nil, err
			}
			b.blockIO.RecordReads(initVersion, ts.Reads())
			b.blockIO.RecordWrites(initVersion, writes)
			b.versionMap.FlushWrites(writes, true)
			ts.ResetIO()
		}
		// Execute any user modifications to the block
		if gen != nil {
			gen(i, b)
		}
		txNumIncrement()
		if b.engine != nil {
			// Advance the txIndex to the end-of-block position so FinalizeAndAssemble (e.g.
			// the Ethash block reward via AddBalance) reads the last tx's writes; versionedRead
			// uses floor(txIdx-1).
			b.ts.WithTxContext(b.header.Number.Uint64(), len(b.txs))
			// Reset versioned I/O before finalize to capture system call I/O cleanly
			ts.ResetIO()
			ts.StartAccessRecording()
			// Finalize and seal the block
			syscall := func(contract accounts.Address, data []byte) ([]byte, error) {
				return protocol.SysCallContract(contract, data, config, ts, b.header, b.engine, false /* constCall */, vm.Config{}, protocol.GetHashFnFromChain(b.header, chainreader))
			}
			_, requests, err := b.engine.FinalizeAndAssemble(config, b.header, ts, b.txs, b.uncles, b.receipts, b.withdrawals, chainreader, syscall, nil, logger)
			if err != nil {
				return nil, nil, fmt.Errorf("call to FinaliseAndAssemble: %w", err)
			}
			// Record finalize system call I/O into blockIO for BAL computation
			finalizeVersion := state.Version{BlockNum: b.header.Number.Uint64(), TxIndex: len(b.txs)}
			writes, err := ts.FinalizedWrites(b.blockRules())
			if err != nil {
				return nil, nil, err
			}
			b.blockIO.RecordReads(finalizeVersion, ts.Reads())
			b.blockIO.RecordWrites(finalizeVersion, writes)
			b.versionMap.FlushWrites(writes, true)
			ts.ResetIO()

			// Apply initialization, transaction, and finalization writes to the overlay
			// in execution order so the state root matches the one computed at import.
			blockNum := b.header.Number.Uint64()
			for _, ws := range b.blockIO.Outputs() {
				if ws == nil || ws.IsEmpty() {
					continue
				}
				for _, overlay := range overlays {
					if err := state.ApplyWrites(ws, overlay, tx, blockNum, txNum, false); err != nil {
						return nil, nil, fmt.Errorf("apply versioned block writes: %w", err)
					}
				}
			}

			if config.IsPrague(b.header.Time) {
				b.header.RequestsHash = requests.Hash()
			}

			var bal types.BlockAccessList
			if config.IsEIPEnabled(7928, b.header.Time) {
				bal = b.blockIO.AsBlockAccessList()
				balHash := bal.Hash()
				b.header.BlockAccessListHash = &balHash
			}

			for _, overlay := range overlays {
				root, err := overlay.ComputeCommitment(ctx, tx, true, blockNum, txNum, "", nil)
				if err != nil {
					return nil, nil, fmt.Errorf("call to CalcTrieRoot: %w", err)
				}
				if overlay == domains || config.IsBinaryTrie(b.header.Time) {
					b.header.Root = common.BytesToHash(root)
				}
			}
			// Recreating block to make sure Root makes it into the header
			block := types.NewBlockForAsembling(b.header, b.txs, b.uncles, b.receipts, b.withdrawals, types.NewBlockAccessListSidecar(bal))
			return block, b.receipts, nil
		}
		return nil, nil, errors.New("no engine to generate blocks")
	}

	const defaultBlockInterval = 10
	for i, offset := range timeOffsets {
		timestamp := parent.Time() + defaultBlockInterval + uint64(offset)
		if offset <= -defaultBlockInterval || timestamp <= parent.Time() {
			return nil, fmt.Errorf("block %d time offset %d out of range for parent timestamp %d", parent.NumberU64()+1, offset, parent.Time())
		}
		chainreader.current = parent
		// Versioned without the stateObject cache, which would let a reused state serve stale account
		// state across txs and give a header the executor's cache-free run disagrees with.
		ts := state.New(stateReader)
		if dbg.TraceBlock(uint64(i)) {
			ts.SetTrace(true)
		}
		block, receipt, err := genblock(i, parent, timestamp, ts, stateReader)
		ts.SetTrace(false)
		if err != nil {
			return nil, fmt.Errorf("generating block %d: %w", i, err)
		}
		headers[i] = block.Header()
		blocks[i] = block
		receipts[i] = receipt
		parent = block
	}

	return &ChainPack{Headers: headers, Blocks: blocks, Receipts: receipts, TopBlock: parent}, nil
}

func makeHeader(chain rules.ChainReader, parent *types.Header, engine rules.Engine, timestamp uint64) *types.Header {
	header := builder.MakeEmptyHeader(parent, chain.Config(), timestamp, nil)
	if chain.Config().IsAmsterdam(timestamp) {
		// Real slot numbers come from the consensus layer. Synthetic chains use
		// the block number as a deterministic stand-in.
		slotNumber := header.Number.Uint64()
		header.SlotNumber = &slotNumber
	}
	header.Coinbase = parent.Coinbase
	header.Difficulty = engine.CalcDifficulty(
		chain, timestamp,
		parent.Time,
		parent.Difficulty,
		parent.Number.Uint64(),
		header.ParentHash,
		parent.UncleHash,
		parent.AuRaStep,
	)

	return header
}

type FakeChainReader struct {
	Cfg       *chain.Config
	current   *types.Block
	getHeader func(common.Hash, uint64) *types.Header
}

// Config returns the chain configuration.
func (cr *FakeChainReader) Config() *chain.Config {
	return cr.Cfg
}

func (cr *FakeChainReader) CurrentHeader() *types.Header { return cr.current.Header() }
func (cr *FakeChainReader) CurrentFinalizedHeader() *types.Header {
	return nil
}

func (cr *FakeChainReader) CurrentSafeHeader() *types.Header {
	return nil
}
func (cr *FakeChainReader) GetHeaderByNumber(number uint64) *types.Header  { return nil }
func (cr *FakeChainReader) GetHeaderByHash(hash common.Hash) *types.Header { return nil }
func (cr *FakeChainReader) GetHeader(hash common.Hash, number uint64) *types.Header {
	if cr.current != nil && cr.current.NumberU64() == number && cr.current.Hash() == hash {
		return cr.current.Header()
	}
	if cr.getHeader != nil {
		return cr.getHeader(hash, number)
	}
	return nil
}
func (cr *FakeChainReader) GetBlock(hash common.Hash, number uint64) *types.Block { return nil }
func (cr *FakeChainReader) HasBlock(hash common.Hash, number uint64) bool         { return false }
func (cr *FakeChainReader) GetTd(hash common.Hash, number uint64) *uint256.Int    { return nil }
func (cr *FakeChainReader) FrozenBlocks() uint64                                  { return 0 }
