// Copyright 2024 The Erigon Authors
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

package jsonrpc

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"sync"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/kvcfg"
	"github.com/erigontech/erigon/db/kv/membatchwithdb"
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/db/kv/prune"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
	"github.com/erigontech/erigon/p2p/forkid"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/gasprice"
	"github.com/erigontech/erigon/rpc/jsonrpc/receipts"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/rpchelper"
)

// deleteStrategyWindow is the only currently defined deleteStrategy type in the
// execution-apis spec: a sliding window of RetentionBlocks blocks.
const deleteStrategyWindow = "window"

// DeleteStrategy describes how a node removes old data for a category.
// Currently only the "window" type is defined: the node keeps a sliding
// window of RetentionBlocks blocks and discards everything older.
// The field is omitted when data is kept indefinitely (archive nodes, or
// KeepPostMergeBlocksPruneMode which uses chain-specific history expiry).
type DeleteStrategy struct {
	Type            string         `json:"type"`
	RetentionBlocks hexutil.Uint64 `json:"retentionBlocks"`
}

// CapabilityField describes availability of a data category: when Disabled is true the node
// does not hold that data at all; otherwise OldestBlock is the lowest block number available.
// DeleteStrategy is set when the node uses a finite retention window.
type CapabilityField struct {
	Disabled       bool            `json:"disabled"`
	OldestBlock    *hexutil.Uint64 `json:"oldestBlock,omitempty"`
	DeleteStrategy *DeleteStrategy `json:"deleteStrategy,omitempty"`
}

// CapabilityHead identifies the canonical chain tip at the moment eth_capabilities was called.
type CapabilityHead struct {
	Number hexutil.Uint64 `json:"number"`
	Hash   common.Hash    `json:"hash"`
}

// CapabilitiesResult is the response type of eth_capabilities.
type CapabilitiesResult struct {
	Head        CapabilityHead  `json:"head"`
	State       CapabilityField `json:"state"`
	Tx          CapabilityField `json:"tx"`
	Logs        CapabilityField `json:"logs"`
	Receipts    CapabilityField `json:"receipts"`
	Blocks      CapabilityField `json:"blocks"`
	StateProofs CapabilityField `json:"stateproofs"`
}

// Physical availability does not rank deletion policies: a wider configured window
// can start later on disk while it refills. Combine the boundaries and policies separately.
func stricterRetention(oldestA uint64, a prune.BlockAmount, oldestB uint64, b prune.BlockAmount) (uint64, prune.BlockAmount) {
	if retentionBlocks(b) < retentionBlocks(a) {
		a = b
	}
	return max(oldestA, oldestB), a
}

func widerRetention(oldestA uint64, a prune.BlockAmount, oldestB uint64, b prune.BlockAmount) (uint64, prune.BlockAmount) {
	if retentionBlocks(b) > retentionBlocks(a) {
		a = b
	}
	return min(oldestA, oldestB), a
}

// retentionBlocks measures a policy by the window it keeps, every sentinel counting
// as unbounded.
func retentionBlocks(amount prune.BlockAmount) uint64 {
	if d, ok := amount.(prune.Distance); ok && d.Enabled() {
		return uint64(d)
	}
	return math.MaxUint64
}

// Capabilities implements eth_capabilities.
// stateproofs is only available when --prune.include-commitment-history was set at node startup;
// otherwise it is disabled regardless of prune mode.
func (api *APIImpl) Capabilities(ctx context.Context) (*CapabilitiesResult, error) {
	tx, err := api.db.BeginTemporalRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	pruneMode, err := api.pruneMode(tx)
	if err != nil {
		return nil, err
	}

	keepExecutionProofs, err := api.commitmentHistoryEnabled(tx)
	if err != nil {
		return nil, err
	}

	chainConfig, err := api.chainConfig(ctx, tx)
	if err != nil {
		return nil, err
	}

	overlayTx := api.filters.WithOverlay(tx)
	headBlock, err := rpchelper.GetLatestBlockNumber(overlayTx)
	if err != nil {
		return nil, err
	}
	headHash, ok, err := api._blockReader.CanonicalHash(ctx, overlayTx, headBlock)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("canonical hash not found %d", headBlock)
	}

	// OldestBlock reports effective availability, while RetentionBlocks reports
	// the configured deletion policy. They can differ while a wider window refills.
	avail := func(oldest uint64, dist prune.BlockAmount) CapabilityField {
		o := hexutil.Uint64(oldest)
		f := CapabilityField{OldestBlock: &o}
		if d, ok := dist.(prune.Distance); ok && d.Enabled() {
			f.DeleteStrategy = &DeleteStrategy{Type: deleteStrategyWindow, RetentionBlocks: hexutil.Uint64(d)}
		}
		return f
	}

	stateOldest := pruneMode.History.PruneTo(headBlock)
	blocksOldest, err := api.blocksAvailableFrom(ctx, tx, headBlock)
	if err != nil {
		return nil, err
	}
	onDiskFloors, commitmentFloors, err := api.historyAndCommitmentStartBlocks(ctx, tx, headBlock, keepExecutionProofs)
	if err != nil {
		return nil, err
	}
	stateOldest = max(stateOldest, onDiskFloors.postState)
	receiptHistoryOldest := max(pruneMode.History.PruneTo(headBlock), onDiskFloors.wholeBlock)
	receiptHistoryAmount := pruneMode.History
	replayOldest := max(pruneMode.History.PruneTo(headBlock), onDiskFloors.replay)

	var stateproofs CapabilityField
	if keepExecutionProofs {
		// eth_getProof gates commitment history by its on-disk start, not its
		// configured window. Report the tighter deletion policy without moving that boundary.
		proofAmount := pruneMode.CommitmentHistoryAmount()
		if retentionBlocks(pruneMode.History) < retentionBlocks(proofAmount) {
			proofAmount = pruneMode.History
		}
		stateproofs = avail(max(stateOldest, commitmentFloors.postState), proofAmount)
		receiptHistoryOldest = max(receiptHistoryOldest, commitmentFloors.wholeBlock)
		receiptHistoryAmount = proofAmount
	} else {
		stateproofs = CapabilityField{Disabled: true}
	}

	persistReceipts, err := kvcfg.PersistReceipts.Enabled(tx)
	if err != nil {
		return nil, err
	}

	stateField := avail(stateOldest, pruneMode.History)
	blocksField := avail(blocksOldest, pruneMode.Blocks)

	// The receipt cache exists on disk only with --prune.include-receipts, and enabling
	// it says nothing about how much is kept: RCacheDomain is retired on its own
	// --prune.receipts.distance window when one is set, and alongside history otherwise.
	// Below a window of its own the read falls back to re-execution, which reaches as far
	// as history, so the wider of the two decides. This mirrors checkReceiptsAvailable.
	receiptsOldest, receiptsAmount := replayOldest, pruneMode.History
	if persistReceipts && receipts.PersistedReceiptsServed() {
		switch amount := pruneMode.ReceiptsAmount(); {
		case amount == prune.KeepAllReceiptsPruneMode:
			receiptsOldest, receiptsAmount = 0, amount
		case !amount.Enabled():
		default:
			receiptsOldest, receiptsAmount = widerRetention(amount.PruneTo(headBlock), amount, replayOldest, pruneMode.History)
		}
	}
	// Pre-Byzantium receipt roots need state history and, when enabled, commitment
	// history from the block's initial system transaction. The persistent receipt
	// cache does not store these roots.
	byzantium := uint64(math.MaxUint64)
	if chainConfig.ByzantiumBlock != nil {
		byzantium = *chainConfig.ByzantiumBlock
	}
	if receipts.PostStateCalculated(chainConfig, receiptsOldest, keepExecutionProofs, api._blockReader) {
		if receiptHistoryOldest < byzantium {
			receiptsOldest, receiptsAmount = stricterRetention(receiptsOldest, receiptsAmount, receiptHistoryOldest, receiptHistoryAmount)
		} else {
			// The fork sets a fixed availability boundary, not a rolling deletion
			// window, so it has no retention distance of its own to report.
			receiptsOldest, receiptsAmount = byzantium, prune.KeepAllBlocksPruneMode
		}
	}
	// Reading the receipts of a block needs its body too: the stored receipt carries no
	// TxHash, so it is derived from the block's transaction.
	receiptsOldest, receiptsAmount = stricterRetention(receiptsOldest, receiptsAmount, blocksOldest, pruneMode.Blocks)
	receiptsField := avail(receiptsOldest, receiptsAmount)

	// A log query filtered by address or topic searches LogAddrIdx and LogTopicIdx,
	// standalone indices retired at the history cutoff whatever the receipt retention is.
	// Logs do not need receipt post-state roots or commitment history. Unfiltered
	// queries can reach further back when the receipt cache outlives state history.
	logsOldest, logsAmount := stricterRetention(blocksOldest, pruneMode.Blocks, replayOldest, pruneMode.History)
	logsField := avail(logsOldest, logsAmount)

	return &CapabilitiesResult{
		Head:        CapabilityHead{Number: hexutil.Uint64(headBlock), Hash: headHash},
		State:       stateField,
		Tx:          blocksField, // tx-by-hash goes through block bodies; no independent tx-index pruning
		Logs:        logsField,
		Receipts:    receiptsField,
		Blocks:      blocksField,
		StateProofs: stateproofs,
	}, nil
}

// BlockNumber implements eth_blockNumber. Returns the block number of most recent block.
func (api *APIImpl) BlockNumber(ctx context.Context) (hexutil.Uint64, error) {
	tx, err := api.filters.BeginRoWithOverlay(ctx, api.db)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	blockNum, err := rpchelper.GetLatestBlockNumber(tx)
	if err != nil {
		return 0, err
	}
	return hexutil.Uint64(blockNum), nil
}

// Syncing implements eth_syncing. Returns a data object detailing the status of the sync process or false if not syncing.
func (api *APIImpl) Syncing(ctx context.Context) (any, error) {
	reply, err := api.ethBackend.Syncing(ctx)
	if err != nil {
		return false, err
	}
	if !reply.Syncing {
		return false, nil
	}

	// Still sync-ing, gather the block sync stats
	highestBlock := reply.LastNewBlockSeen
	currentBlock := reply.CurrentBlock

	return map[string]any{
		"startingBlock": hexutil.Uint64(startingBlock(reply)),
		"currentBlock":  hexutil.Uint64(currentBlock),
		"highestBlock":  hexutil.Uint64(highestBlock),
		"stages":        stagesFromReply(reply.Stages),
	}, nil
}

// ChainId implements eth_chainId. Returns the current ethereum chainId.
func (api *APIImpl) ChainId(ctx context.Context) (hexutil.Uint64, error) {
	if cc, ok := api.tryChainConfig(); ok {
		return hexutil.Uint64(cc.ChainID.Uint64()), nil
	}
	tx, err := api.db.BeginTemporalRo(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()

	chainConfig, err := api.chainConfig(ctx, tx)
	if err != nil {
		return 0, err
	}
	return hexutil.Uint64(chainConfig.ChainID.Uint64()), nil
}

// ChainID alias of ChainId - just for convenience
func (api *APIImpl) ChainID(ctx context.Context) (hexutil.Uint64, error) {
	return api.ChainId(ctx)
}

// ProtocolVersion implements eth_protocolVersion. Returns the current ethereum protocol version.
func (api *APIImpl) ProtocolVersion(ctx context.Context) (hexutil.Uint, error) {
	ver, err := api.ethBackend.ProtocolVersion(ctx)
	if err != nil {
		return 0, err
	}
	return hexutil.Uint(ver), nil
}

// GasPrice implements eth_gasPrice. Returns the current price per gas in wei.
func (api *APIImpl) GasPrice(ctx context.Context) (*hexutil.U256, error) {
	tip, head, err := api.cachedTipAtHead(ctx)
	if err != nil {
		return nil, err
	}
	if tip != nil {
		return gasPriceAt(tip, head), nil
	}
	tx, err := api.filters.BeginTemporalRoWithOverlay(ctx, api.db)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	oracle := api.newGasOracle(tx)
	tipcap, number, hash, err := oracle.SuggestTipCapAtHead(ctx)
	if err != nil {
		return nil, err
	}
	head, err = api.headerByHashAndNumber(ctx, tx, hash, number)
	if err != nil {
		return nil, err
	}
	return gasPriceAt(tipcap, head), nil
}

func gasPriceAt(tip *uint256.Int, head *types.Header) *hexutil.U256 {
	price := new(uint256.Int).Set(tip)
	if head != nil && head.BaseFee != nil {
		price.Add(price, head.BaseFee)
	}
	return (*hexutil.U256)(price)
}

// cachedTipAtHead returns the cached tip and its head on a plain db tx, so a
// hit pins no state or block files. It returns a nil tip on a miss, including a
// head that is only in the block files.
func (api *APIImpl) cachedTipAtHead(ctx context.Context) (*uint256.Int, *types.Header, error) {
	tx, err := api.filters.BeginRoWithOverlay(ctx, api.db)
	if err != nil {
		return nil, nil, err
	}
	defer tx.Rollback()
	cachedHash, tip := api.gasCache.GetLatest()
	if tip == nil {
		return nil, nil, nil
	}
	forkchoiceHead := rawdb.ReadForkchoiceHead(tx)
	if forkchoiceHead != cachedHash {
		return nil, nil, nil
	}
	number := rawdb.ReadHeaderNumber(tx, forkchoiceHead)
	if number == nil {
		return nil, nil, nil
	}
	// The tip is cached for the block the latest tag resolves to, which is the forkchoice head only while it is canonical.
	hash, err := rawdb.ReadCanonicalHash(tx, *number)
	if err != nil || hash != forkchoiceHead {
		return nil, nil, err
	}
	head := api.headerFromDB(tx, hash, *number)
	if head == nil {
		return nil, nil, nil
	}
	return tip, head, nil
}

// MaxPriorityFeePerGas returns a suggestion for a gas tip cap for dynamic fee transactions.
func (api *APIImpl) MaxPriorityFeePerGas(ctx context.Context) (*hexutil.U256, error) {
	tip, _, err := api.cachedTipAtHead(ctx)
	if err != nil {
		return nil, err
	}
	if tip != nil {
		return (*hexutil.U256)(new(uint256.Int).Set(tip)), nil
	}
	tx, err := api.filters.BeginTemporalRoWithOverlay(ctx, api.db)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	oracle := api.newGasOracle(tx)
	tipcap, err := oracle.SuggestTipCap(ctx)
	if err != nil {
		return nil, err
	}
	return (*hexutil.U256)(new(uint256.Int).Set(tipcap)), err
}

type feeHistoryResult struct {
	OldestBlock      hexutil.Uint64   `json:"oldestBlock"`
	Reward           [][]hexutil.U256 `json:"reward,omitempty"`
	BaseFee          []hexutil.U256   `json:"baseFeePerGas"`
	GasUsedRatio     []float64        `json:"gasUsedRatio"`
	BlobBaseFee      []hexutil.U256   `json:"baseFeePerBlobGas,omitempty"`
	BlobGasUsedRatio []float64        `json:"blobGasUsedRatio,omitempty"`
}

// MarshalFastJSONTo writes r in encoding/json's field order and number forms.
func (r *feeHistoryResult) MarshalFastJSONTo(s *jsonstream.Stream) error {
	if r == nil {
		s.WriteNil()
		return nil
	}
	if !allFinite(r.GasUsedRatio) || !allFinite(r.BlobGasUsedRatio) {
		_, err := json.Marshal(r) // encoding/json's error for NaN or Inf, reported before the first write
		return err
	}
	s.WriteObjectStart()
	jsonstream.Text(s, "oldestBlock", &r.OldestBlock)
	if len(r.Reward) > 0 {
		s.Field("reward")
		jsonstream.ArrayValue(s, r.Reward, writeU256s)
	}
	s.Field("baseFeePerGas")
	writeU256s(s, &r.BaseFee)
	s.Field("gasUsedRatio")
	jsonstream.ArrayValue(s, r.GasUsedRatio, writeJSONFloat)
	if len(r.BlobBaseFee) > 0 {
		s.Field("baseFeePerBlobGas")
		writeU256s(s, &r.BlobBaseFee)
	}
	if len(r.BlobGasUsedRatio) > 0 {
		s.Field("blobGasUsedRatio")
		jsonstream.ArrayValue(s, r.BlobGasUsedRatio, writeJSONFloat)
	}
	s.WriteObjectEnd()
	return nil
}

func writeU256s(s *jsonstream.Stream, vs *[]hexutil.U256) {
	jsonstream.ArrayValue(s, *vs, writeU256)
}

func writeU256(s *jsonstream.Stream, v *hexutil.U256) { s.WriteQuotedText(v) }

func allFinite(fs []float64) bool {
	for _, f := range fs {
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return false
		}
	}
	return true
}

// writeJSONFloat writes f as encoding/json does: 'e' notation outside [1e-6, 1e21), and no
// leading zero in a negative exponent.
func writeJSONFloat(s *jsonstream.Stream, f *float64) {
	format := byte('f')
	if abs := math.Abs(*f); abs != 0 && (abs < 1e-6 || abs >= 1e21) {
		format = 'e'
	}
	var buf [32]byte
	b := strconv.AppendFloat(buf[:0], *f, format, -1, 64)
	if n := len(b); format == 'e' && b[n-4] == 'e' && b[n-3] == '-' && b[n-2] == '0' {
		b[n-2] = b[n-1] // e-09 -> e-9
		b = b[:n-1]
	}
	s.WriteRawBytes(b)
}

func (api *APIImpl) FeeHistory(ctx context.Context, blockCount rpc.DecimalOrHex, lastBlock rpc.BlockNumber, rewardPercentiles []float64) (*feeHistoryResult, error) {
	tx, err := api.filters.BeginTemporalRoWithOverlay(ctx, api.db)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	oracle := api.newGasOracle(tx)

	oldest, reward, baseFee, gasUsed, blobBaseFee, blobGasUsedRatio, err := oracle.FeeHistory(ctx, int(min(uint64(blockCount), math.MaxInt)), lastBlock, rewardPercentiles)
	if err != nil {
		return nil, err
	}
	// The spec requires baseFeePerGas and gasUsedRatio, so a range with no blocks
	// returns empty arrays instead of omitting them or returning null.
	if gasUsed == nil {
		baseFee, gasUsed = []hexutil.U256{}, []float64{}
	}
	return &feeHistoryResult{
		OldestBlock:      hexutil.Uint64(oldest),
		Reward:           reward,
		BaseFee:          baseFee,
		GasUsedRatio:     gasUsed,
		BlobBaseFee:      blobBaseFee,
		BlobGasUsedRatio: blobGasUsedRatio,
	}, nil
}

// headHeaderAndConfig returns the current head header and the chain config. It
// opens a temporal tx, which pins the state and block files, only when the config
// is not loaded yet or the header is not in the db.
func (api *APIImpl) headHeaderAndConfig(ctx context.Context) (*types.Header, *chain.Config, error) {
	if config, ok := api.tryChainConfig(); ok {
		header, err := api.currentHeaderFromDB(ctx)
		if err != nil || header != nil {
			return header, config, err
		}
	}
	tx, err := api.filters.BeginTemporalRoWithOverlay(ctx, api.db)
	if err != nil {
		return nil, nil, err
	}
	defer tx.Rollback()
	header, err := api.currentHeader(ctx, tx)
	if err != nil || header == nil {
		return nil, nil, err
	}
	config, err := api.BaseAPI.chainConfig(ctx, tx)
	return header, config, err
}

func (api *APIImpl) currentHeaderFromDB(ctx context.Context) (*types.Header, error) {
	tx, err := api.filters.BeginRoWithOverlay(ctx, api.db)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	hash := rawdb.ReadHeadHeaderHash(tx)
	number := rawdb.ReadHeaderNumber(tx, hash)
	if number == nil {
		return nil, nil
	}
	return api.headerFromDB(tx, hash, *number), nil
}

// BlobBaseFee returns the blob base fee of the block after the current head.
func (api *APIImpl) BlobBaseFee(ctx context.Context) (*hexutil.U256, error) {
	header, config, err := api.headHeaderAndConfig(ctx)
	if err != nil {
		return nil, err
	}
	if header == nil || header.ExcessBlobGas == nil || config == nil {
		return nil, nil
	}
	ret256, err := misc.NextBlobGasPrice(config, header)
	if err != nil {
		return nil, err
	}
	return (*hexutil.U256)(&ret256), nil
}

// BaseFee returns the base fee at the current head.
func (api *APIImpl) BaseFee(ctx context.Context) (*hexutil.U256, error) {
	header, config, err := api.headHeaderAndConfig(ctx)
	if err != nil {
		return nil, err
	}
	if header == nil || config == nil || !config.IsLondon(header.Number.Uint64()+1) {
		return nil, nil
	}
	baseFee := misc.CalcBaseFee(config, header)
	return (*hexutil.U256)(baseFee), nil
}

// EthHardForkConfig represents config of a hard-fork
type EthHardForkConfig struct {
	ActivationTime  uint64                    `json:"activationTime"`
	BlobSchedule    *params.BlobConfig        `json:"blobSchedule"`
	ChainId         hexutil.Uint              `json:"chainId"`
	ForkId          hexutil.Bytes             `json:"forkId"`
	Precompiles     map[string]common.Address `json:"precompiles"`
	SystemContracts map[string]common.Address `json:"systemContracts"`
}

// EthConfigResp is the response type of eth_config
type EthConfigResp struct {
	Current *EthHardForkConfig `json:"current"`
	Next    *EthHardForkConfig `json:"next"`
	Last    *EthHardForkConfig `json:"last"`
}

// Config returns the HardFork config for current and upcoming forks:
// assuming linear fork progression and ethereum-like schedule
func (api *APIImpl) Config(ctx context.Context, blockTimeOverride *hexutil.Uint64) (*EthConfigResp, error) {
	tx, err := api.db.BeginTemporalRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	var currentBlockTime uint64
	if blockTimeOverride != nil {
		// optional utility arg to aid with testing
		currentBlockTime = blockTimeOverride.Uint64()
	} else {
		h, err := api.headerByNumber(ctx, rpc.LatestBlockNumber, tx)
		if err != nil {
			return nil, err
		}
		if h == nil {
			return nil, errors.New("latest header not found")
		}
		currentBlockTime = h.Time
	}

	chainConfig, genesis, err := api.chainConfigWithGenesis(ctx, tx)
	if err != nil {
		return nil, err
	}
	gatherForksFrom := genesis.Time()
	if genesis.Time() >= currentBlockTime {
		// handle forks activated at genesis with activation time 0
		gatherForksFrom = 0
		currentBlockTime = 0
	}

	response := EthConfigResp{}
	forkBlockNums, forkTimes := forkid.GatherForks(chainConfig, gatherForksFrom)
	// current fork config
	currentForkId := forkid.NewIDFromForks(forkBlockNums, forkTimes, genesis.Hash(), math.MaxUint64, currentBlockTime)
	response.Current = fillForkConfig(chainConfig, currentForkId.Hash, currentForkId.Activation)

	// next fork config
	if currentForkId.Next == 0 {
		// means there are no later forks setup to be activated after the current one
		return &response, nil
	}

	nextForkId := forkid.NewIDFromForks(forkBlockNums, forkTimes, genesis.Hash(), math.MaxUint64, currentForkId.Next)
	response.Next = fillForkConfig(chainConfig, nextForkId.Hash, nextForkId.Activation)

	// last fork config
	lastForkId := forkid.NewIDFromForks(forkBlockNums, forkTimes, genesis.Hash(), math.MaxUint64, math.MaxUint64)
	response.Last = fillForkConfig(chainConfig, lastForkId.Hash, lastForkId.Activation)

	return &response, nil
}

func fillForkConfig(chainConfig *chain.Config, forkId [4]byte, activationTime uint64) *EthHardForkConfig {
	forkConfig := EthHardForkConfig{}
	forkConfig.ActivationTime = activationTime
	forkConfig.BlobSchedule = chainConfig.GetBlobConfig(activationTime)
	forkConfig.ChainId = hexutil.Uint(chainConfig.ChainID.Uint64())
	forkConfig.ForkId = forkId[:]
	blockContext := evmtypes.BlockContext{
		BlockNumber: math.MaxUint64,
		Time:        activationTime,
	}
	precompiles := vm.Precompiles(blockContext.Rules(chainConfig))
	forkConfig.Precompiles = make(map[string]common.Address, len(precompiles))
	for addr, precompile := range precompiles {
		forkConfig.Precompiles[precompile.Name()] = addr.Value()
	}
	systemContracts := chainConfig.SystemContracts(activationTime)
	forkConfig.SystemContracts = make(map[string]common.Address, len(systemContracts))
	for name, contract := range systemContracts {
		forkConfig.SystemContracts[name] = contract.Value()
	}
	return &forkConfig
}

type GasPriceOracleBackend struct {
	db      kv.TemporalRoDB // nil if Fork is not supported
	tx      kv.TemporalTx   // always a pinned view; carries the request's overlay resolution
	baseApi *BaseAPI

	parentViewID uint64
	parentTip    canonicalMarker
	parentTipErr error
	forkPrepared bool

	blocksFloorOnce sync.Once
	blocksFloor     uint64
	blocksFloorErr  error
}

// canonicalMarker is one entry of the canonical number-to-hash mapping.
type canonicalMarker struct {
	number uint64
	hash   common.Hash
}

// NewGasPriceOracleBackend requires a tx already pinned at acquisition (see
// rpchelper.BeginTemporalRoWithOverlay): resolving the overlay here, after
// the caller opened the tx, would re-open the torn (tx, overlay) window the
// pinned acquisition exists to close.
func NewGasPriceOracleBackend(db kv.TemporalRoDB, tx kv.TemporalTx, baseApi *BaseAPI) *GasPriceOracleBackend {
	if !membatchwithdb.CarriesOverlayView(tx) {
		panic("NewGasPriceOracleBackend: tx must be pinned via rpchelper.BeginTemporalRoWithOverlay or PinToOverlay")
	}
	return &GasPriceOracleBackend{db: db, tx: tx, baseApi: baseApi, parentViewID: tx.ViewID()}
}

// PrepareFork resolves the canonical marker the parent snapshot ends on, which
// Fork compares a fresh snapshot against. Resolving it lazily keeps the scan —
// a remote round trip in rpcdaemon mode — off the requests the tip cache answers.
func (b *GasPriceOracleBackend) PrepareFork(context.Context) error {
	if b.forkPrepared {
		return b.parentTipErr
	}
	b.forkPrepared = true
	b.parentTip, b.parentTipErr = tipCanonicalMarker(b.tx)
	return b.parentTipErr
}

// tipCanonicalMarker reads the canonical marker the database snapshot ends on,
// bypassing the overlay: parent and fork share the overlay, so a view read
// would mask what this identity exists to detect.
func tipCanonicalMarker(tx kv.TemporalTx) (canonicalMarker, error) {
	raw := tx
	if u, ok := tx.(interface{ UnderlyingTx() kv.TemporalTx }); ok {
		if under := u.UnderlyingTx(); under != nil {
			raw = under
		}
	}
	it, err := raw.Range(kv.HeaderCanonical, nil, nil, order.Desc, 1)
	if err != nil {
		return canonicalMarker{}, err
	}
	defer it.Close()
	if !it.HasNext() {
		return canonicalMarker{}, nil
	}
	k, v, err := it.Next()
	if err != nil {
		return canonicalMarker{}, err
	}
	if len(k) != 8 || len(v) != length.Hash {
		return canonicalMarker{}, nil
	}
	return canonicalMarker{number: binary.BigEndian.Uint64(k), hash: common.BytesToHash(v)}, nil
}

func canonicalHashAt(tx kv.Tx, number uint64) (common.Hash, error) {
	v, err := tx.GetOne(kv.HeaderCanonical, hexutil.EncodeTs(number))
	if err != nil {
		return common.Hash{}, err
	}
	if len(v) != length.Hash {
		return common.Hash{}, nil
	}
	return common.BytesToHash(v), nil
}

// keepsParentIdentities reports whether tx's snapshot still holds the canonical
// marker the parent's snapshot ended on. A block appended since then keeps it,
// while a reorg rewrites or truncates it — and rewriting a lower height implies
// the markers above were unwound first, so the tip alone covers the range.
func (b *GasPriceOracleBackend) keepsParentIdentities(tx kv.TemporalTx) (bool, error) {
	if b.parentTip.hash == (common.Hash{}) {
		return false, nil
	}
	hash, err := canonicalHashAt(tx, b.parentTip.number)
	if err != nil {
		return false, err
	}
	return hash == b.parentTip.hash, nil
}

func (b *GasPriceOracleBackend) Fork(ctx context.Context) (gasprice.OracleBackend, func(), error) {
	if b.db == nil {
		return nil, nil, nil // Fork not supported; caller falls back to sequential
	}
	if !b.forkPrepared {
		return nil, nil, errors.New("GasPriceOracleBackend.Fork: PrepareFork must run on the caller's goroutine first")
	}
	if b.parentTipErr != nil {
		return nil, nil, nil
	}
	// The caller already holds a read tx (see kv.WithRequestAcquire).
	tx, err := b.db.BeginTemporalRo(kv.WithNonBlockingAcquire(ctx)) //nolint:gocritic
	if err != nil {
		log.Debug("gas price: fork tx unavailable, serving sequentially", "err", err)
		return nil, nil, nil
	}
	// A fresh tx takes its own database snapshot, which can already carry a
	// reorg the parent never saw: the pin only aligns the overlay layer. Serving
	// one request from two chains is worse than losing the parallelism, so a
	// snapshot that disagrees — or that the check cannot read — degrades to
	// sequential reads on the parent. An identical view id means the same
	// snapshot, which needs no marker lookup.
	if tx.ViewID() != b.parentViewID {
		keeps, err := b.keepsParentIdentities(tx)
		if err != nil || !keeps {
			log.Debug("gas price: fork snapshot unusable, serving sequentially", "keepsParentIdentities", keeps, "err", err)
			tx.Rollback()
			return nil, nil, nil
		}
	}
	// Reuse the parent's pin (rationale on rpchelper.PinToOverlay).
	overlay, _ := membatchwithdb.ViewOverlay(b.tx)
	return &GasPriceOracleBackend{db: b.db, tx: rpchelper.PinToOverlay(tx, overlay), baseApi: b.baseApi, parentViewID: tx.ViewID(), parentTip: b.parentTip, forkPrepared: true},
		func() { tx.Rollback() },
		nil
}

// CanonicalHashes scans the canonical markers of [from, to] on the pinned tx:
// resolving through the block reader would hit a live service in rpcdaemon
// mode, un-pinning the fee-history cache key, and a per-height read there is a
// round trip each. Callers only ask for unfrozen heights, whose markers are
// always in the db.
func (b *GasPriceOracleBackend) CanonicalHashes(_ context.Context, from, to uint64) ([]common.Hash, error) {
	hashes := make([]common.Hash, to-from+1)
	it, err := b.tx.Range(kv.HeaderCanonical, hexutil.EncodeTs(from), hexutil.EncodeTs(to+1), order.Asc, kv.Unlim)
	if err != nil {
		return nil, err
	}
	defer it.Close()
	for it.HasNext() {
		k, v, err := it.Next()
		if err != nil {
			return nil, err
		}
		if len(k) != 8 || len(v) != length.Hash {
			continue
		}
		hashes[binary.BigEndian.Uint64(k)-from] = common.BytesToHash(v)
	}
	return hashes, nil
}

// FrozenBlocks returns the boundary at and below which the canonical mapping can
// no longer change, because unwinding into the snapshots is not allowed.
func (b *GasPriceOracleBackend) FrozenBlocks() uint64 {
	return b.baseApi._blockReader.FrozenBlocks()
}

func (b *GasPriceOracleBackend) FeeHistoryHeaders(ctx context.Context, from uint64, hashes []common.Hash) ([]*types.Header, error) {
	if !b.baseApi.remoteBlocks {
		return nil, nil
	}
	start, end := hexutil.EncodeTs(from), hexutil.EncodeTs(from+uint64(len(hashes)))
	headers := make([]*types.Header, len(hashes))
	read := func(table string) error {
		it, err := b.tx.Range(table, start, end, order.Asc, 2*len(hashes))
		if err != nil {
			return err
		}
		defer it.Close()
		i := 0
		for it.HasNext() {
			if err := ctx.Err(); err != nil {
				return err
			}
			k, v, err := it.Next()
			if err != nil {
				return err
			}
			if len(k) != 8+length.Hash || binary.BigEndian.Uint64(k) != from+uint64(i) || common.BytesToHash(k[8:]) != hashes[i] {
				continue
			}
			if table == kv.BlockBody {
				var body types.BodyForStorage
				if err := rlp.DecodeBytes(v, &body); err != nil {
					return err
				}
				if body.TxCount < 2 {
					return fmt.Errorf("invalid body transaction count %d", body.TxCount)
				}
			} else {
				h := new(types.Header)
				if err := types.DecodeHeader(v, h); err != nil {
					return err
				}
				headers[i] = types.NewHeaderFromStorage(hashes[i], h)
			}
			i++
			if i == len(hashes) {
				return nil
			}
		}
		return fmt.Errorf("missing %s at block %d", table, from+uint64(i))
	}
	if err := read(kv.BlockBody); err != nil {
		return nil, err
	}
	if err := read(kv.Headers); err != nil {
		return nil, err
	}
	return headers, nil
}

func (b *GasPriceOracleBackend) HeaderByHashNumber(ctx context.Context, hash common.Hash, number uint64) (*types.Header, error) {
	return b.baseApi._blockReader.Header(ctx, b.tx, hash, number)
}

func (b *GasPriceOracleBackend) BlockByHashNumber(ctx context.Context, hash common.Hash, number uint64) (*types.Block, error) {
	available, err := b.isBlockAvailable(ctx, number)
	if err != nil || !available {
		return nil, err
	}
	return b.baseApi.blockWithSenders(ctx, b.tx, hash, number)
}

func (b *GasPriceOracleBackend) HeaderByNumber(ctx context.Context, number rpc.BlockNumber) (*types.Header, error) {
	header, err := b.baseApi.headerByNumber(ctx, number, b.tx)
	if err != nil {
		return nil, err
	}
	if header == nil {
		return nil, nil
	}
	return header, nil
}

func (b *GasPriceOracleBackend) LatestHead(ctx context.Context) (uint64, common.Hash, error) {
	tx := b.baseApi.filters.WithOverlay(b.tx)
	number, err := rpchelper.GetLatestBlockNumber(tx)
	if err != nil {
		return 0, common.Hash{}, err
	}
	hash, ok, err := b.baseApi._blockReader.CanonicalHash(ctx, tx, number)
	if err != nil {
		return 0, common.Hash{}, err
	}
	if !ok {
		return 0, common.Hash{}, rpc.BlockNotFoundErr{BlockId: rpc.LatestBlockNumber.String()}
	}
	return number, hash, nil
}

func (b *GasPriceOracleBackend) BlockByNumber(ctx context.Context, number rpc.BlockNumber) (*types.Block, error) {
	available, err := b.isBlockAvailable(ctx, number.Uint64())
	if err != nil || !available {
		return nil, err
	}
	return b.baseApi.blockByNumberWithSenders(ctx, b.baseApi.filters.WithOverlay(b.tx), number.Uint64())
}

func (b *GasPriceOracleBackend) isBlockAvailable(ctx context.Context, number uint64) (bool, error) {
	// Genesis can survive below the contiguous floor; use its single-block gate.
	if number == 0 {
		err := b.baseApi.checkPruneBlocks(ctx, b.tx, number)
		if errors.Is(err, state.ErrPruned) {
			return false, nil
		}
		return err == nil, err
	}
	// A fork can pin different files even when its canonical blocks match.
	// Remote lookups use separate server-side views and remain best effort.
	b.blocksFloorOnce.Do(func() {
		head, err := rpchelper.GetLatestBlockNumber(b.tx)
		if err != nil {
			b.blocksFloorErr = err
			return
		}
		b.blocksFloor, b.blocksFloorErr = b.baseApi.blocksAvailableFrom(ctx, b.tx, head)
	})
	if b.blocksFloorErr != nil {
		return false, b.blocksFloorErr
	}
	return number >= b.blocksFloor, nil
}

func (b *GasPriceOracleBackend) ChainConfig() *chain.Config {
	cc, _ := b.baseApi.chainConfig(context.Background(), b.tx)
	return cc
}

func (b *GasPriceOracleBackend) GetLatestBlockNumber() (uint64, error) {
	return rpchelper.GetLatestBlockNumber(b.tx)
}

func (b *GasPriceOracleBackend) GetReceipts(ctx context.Context, block *types.Block) (types.Receipts, error) {
	return b.baseApi.getReceipts(ctx, b.tx, block)
}

// PendingBlockAndReceipts returns the pending block and its receipts.
// It first tries the real pending block from the mining client (cached in filters),
// which is a block built on top of the current head and not yet finalised.
// When available, receipts are nil because the block has not been executed yet;
// callers that request reward percentiles will receive an empty entry for the
// pending slot, which is acceptable.
// If no pending block is available (e.g. no mining client configured), it falls
// back to the latest confirmed block with its receipts. This is a pragmatic
// workaround to avoid returning N-1 blocks instead of N when the caller requests
// "pending": baseFee and gasUsedRatio from the latest block are the best available
// approximation for the next block.
func (b *GasPriceOracleBackend) PendingBlockAndReceipts() (*types.Block, types.Receipts) {
	if block := b.baseApi.pendingBlock(); block != nil {
		return block, nil
	}
	latestNum, err := rpchelper.GetLatestBlockNumber(b.tx)
	if err != nil {
		return nil, nil
	}
	block, err := b.baseApi.blockByNumberWithSenders(context.Background(), b.baseApi.filters.WithOverlay(b.tx), latestNum)
	if err != nil || block == nil {
		return nil, nil
	}
	receipts, err := b.baseApi.getReceipts(context.Background(), b.tx, block)
	if err != nil {
		return nil, nil
	}
	return block, receipts
}

func (b *GasPriceOracleBackend) GetReceiptsGasUsed(ctx context.Context, block *types.Block) (types.Receipts, error) {
	return b.baseApi.receiptsGenerator.GetReceiptsGasUsed(ctx, b.tx, block)
}

func (b *GasPriceOracleBackend) CheckBlockRewardsAvailable(ctx context.Context, blockNumber uint64) error {
	return b.baseApi.checkBlockHistoryAvailable(ctx, b.tx, blockNumber)
}
