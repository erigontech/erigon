// Copyright 2025 The Erigon Authors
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
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"maps"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/math"
	"github.com/erigontech/erigon/db/consensuschain"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/db/state/execctx/execctxapi"
	"github.com/erigontech/erigon/db/state/kvmetrics"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/commitment/commitmentdb"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/misc"
	protocolrules "github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/ethapi"
	"github.com/erigontech/erigon/rpc/rpchelper"
	"github.com/erigontech/erigon/rpc/transactions"
)

const (
	// maxSimulateBlocks is the maximum number of blocks that can be simulated in a single request.
	maxSimulateBlocks = 256

	// maxSimulateCallsPerBlock is the maximum number of calls allowed in a single simulated block.
	maxSimulateCallsPerBlock = 5000

	// maxSimulateTotalCalls is the maximum total number of calls allowed across all simulated blocks in a single request.
	maxSimulateTotalCalls = 10000

	// timestampIncrement is the default increment between block timestamps.
	timestampIncrement = 12
)

// SimulationRequest represents the parameters for an eth_simulateV1 request.
type SimulationRequest struct {
	BlockStateCalls        []SimulatedBlock `json:"blockStateCalls"`
	TraceTransfers         bool             `json:"traceTransfers"`
	Validation             bool             `json:"validation"`
	ReturnFullTransactions bool             `json:"returnFullTransactions"`
}

// SimulatedBlock defines the simulation for a single block.
type SimulatedBlock struct {
	BlockOverrides *ethapi.BlockOverrides `json:"blockOverrides,omitempty"`
	StateOverrides *ethapi.StateOverrides `json:"stateOverrides,omitempty"`
	Calls          []ethapi.CallArgs      `json:"calls"`
}

// UnmarshalJSON rejects block and account override keys that are not defined.
// encoding/json alone ignores unknown keys.
func (b *SimulatedBlock) UnmarshalJSON(input []byte) error {
	var dec struct {
		BlockOverrides json.RawMessage                    `json:"blockOverrides"`
		StateOverrides map[common.Address]json.RawMessage `json:"stateOverrides"`
		Calls          []ethapi.CallArgs                  `json:"calls"`
	}
	if err := json.Unmarshal(input, &dec); err != nil {
		return err
	}
	var res SimulatedBlock
	if dec.BlockOverrides != nil {
		if err := checkOverrideKeys(dec.BlockOverrides, reflect.TypeFor[ethapi.BlockOverrides](), "block override"); err != nil {
			return err
		}
		if err := json.Unmarshal(dec.BlockOverrides, &res.BlockOverrides); err != nil {
			return err
		}
	}
	if dec.StateOverrides != nil {
		overrides := make(ethapi.StateOverrides, len(dec.StateOverrides))
		for addr, raw := range dec.StateOverrides {
			if err := checkOverrideKeys(raw, reflect.TypeFor[ethapi.Account](), "state override for "+addr.Hex()); err != nil {
				return err
			}
			var account ethapi.Account
			if err := json.Unmarshal(raw, &account); err != nil {
				return err
			}
			overrides[accounts.InternAddress(addr)] = account
		}
		res.StateOverrides = &overrides
	}
	res.Calls = dec.Calls
	*b = res
	return nil
}

// checkOverrideKeys runs checkKeys on the keys of a JSON object.
func checkOverrideKeys(input json.RawMessage, t reflect.Type, what string) error {
	var members map[string]json.RawMessage
	if err := json.Unmarshal(input, &members); err != nil || members == nil {
		return nil
	}
	return checkKeys(maps.Keys(members), t, what)
}

// checkKeys returns an error for a key that does not name a field of t, or that
// names a field another key already names. Names match case-insensitively, as in
// encoding/json, and fields of embedded structs count as fields of t. The keys
// come from a decoded object, so only different spellings of a name are rejected:
// for a key repeated with the same spelling, encoding/json keeps the last value.
func checkKeys(keys iter.Seq[string], t reflect.Type, what string) error {
	names := jsonFieldNames(t)
	seen := make(map[string]string)
	for _, key := range slices.Sorted(keys) {
		i := slices.IndexFunc(names, func(name string) bool { return strings.EqualFold(key, name) })
		if i < 0 {
			return fmt.Errorf("unknown field %q in %s", truncateKey(key), what)
		}
		if prev, ok := seen[names[i]]; ok {
			return fmt.Errorf("keys %q and %q in %s name the same field", truncateKey(prev), truncateKey(key), what)
		}
		seen[names[i]] = key
	}
	return nil
}

func jsonFieldNames(t reflect.Type) []string {
	var names []string
	for f := range t.Fields() {
		name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
		ft := f.Type
		if ft.Kind() == reflect.Pointer {
			ft = ft.Elem()
		}
		if f.Anonymous && name == "" && ft.Kind() == reflect.Struct {
			names = append(names, jsonFieldNames(ft)...)
			continue
		}
		if !f.IsExported() || name == "-" {
			continue
		}
		if name == "" {
			name = f.Name
		}
		names = append(names, name)
	}
	return names
}

// truncateKey bounds a client-supplied key quoted in an error, which is sent
// back in the response.
func truncateKey(key string) string {
	const maxKeyLen = 64
	if len(key) <= maxKeyLen {
		return key
	}
	return key[:maxKeyLen] + "…"
}

// SimulatedBlockResult represents the result of the simulated calls for a single block (i.e. one SimulatedBlock).
type SimulatedBlockResult = *ethapi.RPCBlock

// SimulationResult represents the result contained in an eth_simulateV1 response.
type SimulationResult = ethapi.RPCBlocks

// SimulateV1 implements the eth_simulateV1 JSON-RPC method.
func (api *APIImpl) SimulateV1(ctx context.Context, req SimulationRequest, blockParameter rpc.BlockNumberOrHash) (SimulationResult, error) {
	if len(req.BlockStateCalls) == 0 {
		return nil, errors.New("empty input")
	}
	if err := validateSimulationRequest(req.BlockStateCalls); err != nil {
		return nil, err
	}
	// Default to the latest block if no block parameter is given.
	if blockParameter.BlockHash == nil && blockParameter.BlockNumber == nil {
		latestBlock := rpc.LatestBlockNumber
		blockParameter.BlockNumber = &latestBlock
	}
	if err := rejectPendingState(blockParameter); err != nil {
		return nil, err
	}

	tx, err := api.db.BeginTemporalRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	chainConfig, err := api.chainConfig(ctx, tx)
	if err != nil {
		return nil, err
	}

	blockNumber, blockHash, latest, err := rpchelper.ResolveExecutedBlock(ctx, true, blockParameter, tx, api._blockReader)
	if err != nil {
		return nil, err
	}

	if err := api.checkPruneState(ctx, tx, blockNumber); err != nil {
		return nil, err
	}

	header, err := api.headerByHashAndNumber(ctx, tx, blockHash, blockNumber)
	if err != nil {
		return nil, err
	}
	if header == nil {
		return nil, errors.New("header not found")
	}

	simulatedBlockResults := make(SimulationResult, 0, len(req.BlockStateCalls))

	// Check if we have commitment history: this is required to know if state root will be computed or left zero for historical state.
	commitmentHistory, err := api.commitmentHistoryEnabled(tx)
	if err != nil {
		return nil, err
	}

	// Create a simulator instance to help with input sanitisation and execution of the simulated blocks.
	sim := newSimulator(&req, header, chainConfig, api.dirs, api.engine(), api._txNumReader, api._blockReader, api.logger, api.GasCap, api.ReturnDataLimit, api.evmCallTimeout, commitmentHistory)
	simulatedBlocks, err := sim.sanitizeSimulatedBlocks(req.BlockStateCalls)
	if err != nil {
		return nil, err
	}
	headers, err := sim.makeHeaders(simulatedBlocks)
	if err != nil {
		return nil, err
	}

	sharedDomains, err := newSnapshotCommitmentDomains(ctx, tx, api.logger)
	if err != nil {
		return nil, err
	}
	defer sharedDomains.Close()
	// Meter this request's state reads under the rpc source (flushed at Close).
	// SimulateV1 owns this SharedDomains on a single goroutine.
	sharedDomains.StartRequestMetrics(kvmetrics.SourceRPC)
	sharedDomains.SetDeferCommitmentUpdates(false)

	// Iterate over each given SimulatedBlock
	parent := sim.base
	blockHashOverrides := ethapi.BlockHashOverrides{}
	for index, bsc := range simulatedBlocks {
		blockResult, current, err := sim.simulateBlock(ctx, tx, sharedDomains, &bsc, headers[index], parent, headers[:index], latest, blockHashOverrides)
		if err != nil {
			return nil, err
		}
		blockHashOverrides[current.NumberU64()] = current.Hash()
		simulatedBlockResults = append(simulatedBlockResults, blockResult)
		headers[index] = current.Header()
		parent = current.Header()
	}

	return simulatedBlockResults, nil
}

func validateSimulationRequest(blocks []SimulatedBlock) error {
	// Reject requests that exceed the maximum number of simulated blocks.
	if len(blocks) > maxSimulateBlocks {
		return clientLimitExceededError(fmt.Sprintf("too many blocks in request: %d > %d", len(blocks), maxSimulateBlocks))
	}
	var totalCalls int
	for bi, block := range blocks {
		if block.BlockOverrides != nil && block.BlockOverrides.Withdrawals != nil {
			for wi, w := range *block.BlockOverrides.Withdrawals {
				if w == nil {
					return &rpc.CustomError{Message: fmt.Sprintf("withdrawal %d of block %d is null", wi, bi), Code: rpc.ErrCodeInvalidParams}
				}
			}
		}
		if len(block.Calls) > maxSimulateCallsPerBlock {
			return clientLimitExceededError(fmt.Sprintf("too many calls in block: %d > %d", len(block.Calls), maxSimulateCallsPerBlock))
		}
		totalCalls += len(block.Calls)
		if totalCalls > maxSimulateTotalCalls {
			return clientLimitExceededError(fmt.Sprintf("too many calls: %d > %d", totalCalls, maxSimulateTotalCalls))
		}
	}
	return nil
}

type simulator struct {
	base              *types.Header
	chainConfig       *chain.Config
	dirs              datadir.Dirs
	engine            protocolrules.EngineReader
	txNumReader       rawdbv3.TxNumsReader
	blockReader       dbservices.FullBlockReader
	logger            log.Logger
	gasBudget         uint64
	returnDataLimit   int
	evmCallTimeout    time.Duration
	commitmentHistory bool
	traceTransfers    bool
	validation        bool
	fullTransactions  bool
	// Without commitment history, each block's root is replayed from the base block, so it needs the keys of all earlier simulated blocks.
	touchedKeys   keysByAccount
	sweptStorage  map[accounts.Address]struct{}
	replacedSlots int
}

func newSimulator(
	req *SimulationRequest,
	header *types.Header,
	chainConfig *chain.Config,
	dirs datadir.Dirs,
	engine protocolrules.EngineReader,
	txNumReader rawdbv3.TxNumsReader,
	blockReader dbservices.FullBlockReader,
	logger log.Logger,
	gasCap uint64,
	returnDataLimit int,
	evmCallTimeout time.Duration,
	commitmentHistory bool,
) *simulator {
	// The gas budget is intentionally shared across all simulated blocks (similar to eth_call's
	// gas cap). Each call takes its receipt gas off it. Per-block gas limits are enforced
	// separately via blockContext.GasLimit in sanitizeCall. This prevents DoS by bounding the
	// total gas consumed across the entire simulation request.
	return &simulator{
		base:              header,
		chainConfig:       chainConfig,
		dirs:              dirs,
		engine:            engine,
		txNumReader:       txNumReader,
		blockReader:       blockReader,
		logger:            logger,
		gasBudget:         gasCap,
		returnDataLimit:   returnDataLimit,
		evmCallTimeout:    evmCallTimeout,
		commitmentHistory: commitmentHistory,
		traceTransfers:    req.TraceTransfers,
		validation:        req.Validation,
		fullTransactions:  req.ReturnFullTransactions,
		touchedKeys:       make(keysByAccount),
		sweptStorage:      make(map[accounts.Address]struct{}),
	}
}

// sanitizeSimulatedBlocks checks the integrity of the simulated input blocks, i.e. that block numbers and timestamps
// are strictly increasing, setting default values when necessary. Gaps in block numbers are filled with empty blocks.
// Note: this can modify BlockOverrides objects in simulated blocks.
func (s *simulator) sanitizeSimulatedBlocks(blocks []SimulatedBlock) ([]SimulatedBlock, error) {
	sanitizedBlocks := make([]SimulatedBlock, 0, len(blocks))
	prevNumber := s.base.Number.Uint64()
	prevTimestamp := s.base.Time
	for _, block := range blocks {
		if block.BlockOverrides == nil {
			block.BlockOverrides = &ethapi.BlockOverrides{}
		}
		if block.BlockOverrides.Number == nil {
			nextNumber := prevNumber + 1
			block.BlockOverrides.Number = (*hexutil.U256)(uint256.NewInt(nextNumber))
		}
		if !(*uint256.Int)(block.BlockOverrides.Number).IsUint64() {
			return nil, invalidBlockNumberError(fmt.Sprintf("block number does not fit in 64 bits: %s", (*uint256.Int)(block.BlockOverrides.Number).Dec()))
		}
		blockNumber := block.BlockOverrides.Number.Uint64()
		if blockNumber <= prevNumber {
			return nil, invalidBlockNumberError(fmt.Sprintf("block numbers must be in order: %d <= %d", blockNumber, prevNumber))
		}
		if total := blockNumber - s.base.Number.Uint64(); total > maxSimulateBlocks {
			return nil, clientLimitExceededError(fmt.Sprintf("too many blocks: %d > %d", total, maxSimulateBlocks))
		}
		diff := blockNumber - prevNumber
		if diff > 1 {
			// Fill the gap with empty blocks.
			gap := diff - 1
			// Assign block number to the empty blocks.
			for i := range gap {
				n := prevNumber + i + 1
				t, err := nextTimestamp(prevTimestamp)
				if err != nil {
					return nil, err
				}
				b := SimulatedBlock{
					BlockOverrides: &ethapi.BlockOverrides{
						Number: (*hexutil.U256)(uint256.NewInt(n)),
						Time:   (*hexutil.Uint64)(&t),
					},
				}
				prevTimestamp = t
				sanitizedBlocks = append(sanitizedBlocks, b)
			}
		}
		// Only append block after filling a potential gap.
		prevNumber = blockNumber
		var timestamp uint64
		if block.BlockOverrides.Time == nil {
			var err error
			if timestamp, err = nextTimestamp(prevTimestamp); err != nil {
				return nil, err
			}
			block.BlockOverrides.Time = (*hexutil.Uint64)(&timestamp)
		} else {
			timestamp = block.BlockOverrides.Time.Uint64()
			if timestamp <= prevTimestamp {
				return nil, invalidBlockTimestampError(fmt.Sprintf("block timestamps must be in order: %d <= %d", timestamp, prevTimestamp))
			}
		}
		prevTimestamp = timestamp
		sanitizedBlocks = append(sanitizedBlocks, block)
	}
	return sanitizedBlocks, nil
}

func nextTimestamp(prev uint64) (uint64, error) {
	t, overflow := math.SafeAdd(prev, timestampIncrement)
	if overflow {
		return 0, invalidBlockTimestampError(fmt.Sprintf("block timestamp overflows after %d", prev))
	}
	return t, nil
}

// makeHeaders makes Header objects with preliminary fields based on simulated blocks. Not all header fields are filled here:
// some of them will be filled post-simulation because dependent on the execution result, some others post-simulation of
// the parent header.
// Note: this assumes blocks are in order and numbers have been validated, i.e. sanitizeSimulatedBlocks has been called.
func (s *simulator) makeHeaders(blocks []SimulatedBlock) ([]*types.Header, error) {
	header := s.base
	headers := make([]*types.Header, len(blocks))
	for bi, block := range blocks {
		if block.BlockOverrides == nil || block.BlockOverrides.Number == nil {
			return nil, errors.New("empty block number")
		}
		overrides := block.BlockOverrides

		var withdrawalsHash *common.Hash
		if s.chainConfig.IsShanghai(uint64(*overrides.Time)) {
			withdrawalsHash = &empty.WithdrawalsHash
		}
		var parentBeaconRoot *common.Hash
		if s.chainConfig.IsCancun(uint64(*overrides.Time)) {
			parentBeaconRoot = &common.Hash{}
			if overrides.BeaconRoot != nil {
				parentBeaconRoot = overrides.BeaconRoot
			}
		}
		difficulty := header.Difficulty
		if s.chainConfig.IsPostMerge(overrides.Number.Uint64(), uint64(*overrides.Time)) {
			difficulty = uint256.Int{}
		}
		if overrides.Difficulty != nil && difficulty.IsZero() {
			return nil, &rpc.CustomError{Message: fmt.Sprintf("block %d: difficulty override is not allowed after the merge", overrides.Number.Uint64()), Code: rpc.ErrCodeInvalidParams}
		}
		var slotNumber *uint64
		if header.SlotNumber != nil {
			slot := *header.SlotNumber + 1
			slotNumber = &slot
		}
		header = overrides.OverrideHeader(&types.Header{
			UncleHash:             empty.UncleHash,
			ReceiptHash:           empty.ReceiptsHash,
			TxHash:                empty.TxsHash,
			Coinbase:              header.Coinbase,
			Difficulty:            difficulty,
			GasLimit:              header.GasLimit,
			WithdrawalsHash:       withdrawalsHash,
			ParentBeaconBlockRoot: parentBeaconRoot,
			SlotNumber:            slotNumber,
		})
		headers[bi] = header
	}
	return headers, nil
}

// sanitizeCall checks and fills missing fields in call arguments, returning an error if it cannot fix them.
func (s *simulator) sanitizeCall(
	args *ethapi.CallArgs,
	intraBlockState *state.IntraBlockState,
	blockContext *evmtypes.BlockContext,
	baseFee *uint256.Int,
	gasUsed protocol.GasUsed,
	globalGasCap uint64,
) error {
	// No transaction type holds both lists, so the block could not record what the call executes.
	if args.BlobVersionedHashes != nil && args.AuthorizationList != nil {
		return &rpc.CustomError{Message: "both blobVersionedHashes and authorizationList specified", Code: rpc.ErrCodeInvalidParams}
	}
	if args.Nonce == nil {
		nonce, err := intraBlockState.GetNonce(args.FromOrEmpty())
		if err != nil {
			return fmt.Errorf("failed to get nonce for %s: %w", args.FromOrEmpty(), err)
		}
		args.Nonce = (*hexutil.Uint64)(&nonce)
	}

	// Determine the effective per-call gas cap: use globalGasCap if set, otherwise a large safety bound.
	effectiveCap := globalGasCap
	if effectiveCap == 0 {
		effectiveCap = uint64(math.MaxUint64 / 2)
	}

	isAmsterdam := s.chainConfig.IsAmsterdam(blockContext.Time)
	blockGas := protocol.NewBlockGasPool(gasLeft(blockContext.GasLimit, gasUsed.BlockExecution),
		gasLeft(blockContext.GasLimit, gasUsed.BlockState), 0)

	if args.Gas == nil {
		// Default to the largest gas the block can still include, capped by the node's effective gas cap.
		remaining := min(protocol.MaxInclusionGas(blockGas, isAmsterdam, !s.validation), effectiveCap)
		args.Gas = (*hexutil.Uint64)(&remaining)
	}
	executionContribution, stateContribution := protocol.InclusionContributions(uint64(*args.Gas), isAmsterdam, !s.validation)
	if err := protocol.CheckBlockGasInclusion(blockGas, executionContribution, stateContribution, 0); err != nil {
		return blockGasLimitReachedError(fmt.Sprintf("block gas limit reached: gas %d, execution gas left %d, state gas left %d",
			uint64(*args.Gas), blockGas.ExecutionGasAvailable(), blockGas.StateGasAvailable()))
	}
	// The block admits the gas the call asked for; the request's gas cap only lowers it afterwards.
	if globalGasCap > 0 && globalGasCap < uint64(*args.Gas) {
		log.Warn("Caller gas above allowance, capping", "requested", args.Gas, "cap", globalGasCap)
		args.Gas = (*hexutil.Uint64)(&globalGasCap)
	}

	if err := ethapi.ChainIDMismatch(args.ChainID, s.chainConfig.ChainID); err != nil {
		return err
	}
	if args.ChainID == nil {
		// Copy the chain ID to avoid aliasing the live chainConfig pointer.
		args.ChainID = (*hexutil.U256)(new(uint256.Int).Set(s.chainConfig.ChainID))
	}
	if baseFee == nil {
		// If there's no base fee, then it must be a non-1559 execution. Dynamic fee fields
		// are left for execution to reject before London rather than paired with a gas price.
		if args.GasPrice == nil && args.MaxFeePerGas == nil && args.MaxPriorityFeePerGas == nil {
			args.GasPrice = new(hexutil.U256)
		}
	} else if args.GasPrice == nil {
		// A call with gasPrice stays legacy; zero dynamic fees would conflict with it.
		if args.MaxFeePerGas == nil {
			args.MaxFeePerGas = new(hexutil.U256)
		}
		if args.MaxPriorityFeePerGas == nil {
			args.MaxPriorityFeePerGas = new(hexutil.U256)
		}
	}
	if args.BlobVersionedHashes == nil {
		// eth_simulateV1 reads a blob fee cap without blob hashes as absent; the call methods reject it.
		args.MaxFeePerBlobGas = nil
	} else if args.MaxFeePerBlobGas == nil {
		args.MaxFeePerBlobGas = new(hexutil.U256)
	}
	return nil
}

// diffTrackingWriter is a state.Writer delegating its write responsibilities to the inner writer while tracking
// the touched state keys.
type diffTrackingWriter struct {
	delegate    *state.Writer
	touchedKeys keysByAccount
}

type (
	storageKeys   []accounts.StorageKey
	keysByAccount map[accounts.Address]storageKeys
)

// writtenSlot returns the simulation's write of storage key k, empty if there is none: once a removal swept an
// account's storage, only these writes hold values.
func writtenSlot(sd *execctx.SharedDomains, k []byte) []byte {
	enc, _, _ := sd.GetMemBatch().GetLatest(kv.StorageDomain, k)
	if enc == nil {
		return []byte{}
	}
	return enc
}

// isSwept reports whether storage key k belongs to an account whose storage a removal swept.
func isSwept(swept map[accounts.Address]struct{}, k []byte) bool {
	if len(swept) == 0 {
		return false
	}
	_, ok := swept[accounts.InternAddress(common.BytesToAddress(k[:length.Addr]))]
	return ok
}

// sweptStorageReader reads the storage of an account whose storage a removal swept from the simulation's writes only.
type sweptStorageReader struct {
	state.StateReader
	swept map[accounts.Address]struct{}
	sd    *execctx.SharedDomains
}

func (r sweptStorageReader) ReadAccountStorage(address accounts.Address, key accounts.StorageKey) (uint256.Int, bool, error) {
	if _, swept := r.swept[address]; !swept {
		return r.StateReader.ReadAccountStorage(address, key)
	}
	enc := writtenSlot(r.sd, dbutils.GenerateStoragePlainKey(address.Value(), key.Value()))
	var v uint256.Int
	v.SetBytes(enc)
	return v, len(enc) > 0, nil
}

func (r sweptStorageReader) ReadAccountCodeSegmentTo(address accounts.Address, from uint64, dst []byte) (bool, error) {
	if segmentReader, ok := r.StateReader.(interface {
		ReadAccountCodeSegmentTo(accounts.Address, uint64, []byte) (bool, error)
	}); ok {
		return segmentReader.ReadAccountCodeSegmentTo(address, from, dst)
	}
	return false, nil
}

var _ state.StateWriter = (*diffTrackingWriter)(nil)

func newDiffTrackingWriter(tx kv.TemporalPutDel, txNum uint64, touchedKeys keysByAccount) *diffTrackingWriter {
	return &diffTrackingWriter{
		delegate:    state.NewWriter(tx, nil, txNum),
		touchedKeys: touchedKeys,
	}
}

func (w diffTrackingWriter) UpdateAccountData(address accounts.Address, original, account *accounts.Account) error {
	err := w.delegate.UpdateAccountData(address, original, account)
	if err != nil {
		return err
	}
	if _, ok := w.touchedKeys[address]; !ok {
		w.touchedKeys[address] = storageKeys{}
	}
	return nil
}

func (w diffTrackingWriter) UpdateAccountCode(address accounts.Address, incarnation uint64, codeHash accounts.CodeHash, code []byte) error {
	err := w.delegate.UpdateAccountCode(address, incarnation, codeHash, code)
	if err != nil {
		return err
	}
	if _, ok := w.touchedKeys[address]; !ok {
		w.touchedKeys[address] = storageKeys{}
	}
	return nil
}

func (w diffTrackingWriter) DeleteAccount(address accounts.Address, original *accounts.Account) error {
	err := w.delegate.DeleteAccount(address, original)
	if err != nil {
		return err
	}
	if _, ok := w.touchedKeys[address]; !ok {
		w.touchedKeys[address] = storageKeys{}
	}
	return nil
}

func (w diffTrackingWriter) WriteAccountStorage(address accounts.Address, incarnation uint64, key accounts.StorageKey, original, value uint256.Int) error {
	err := w.delegate.WriteAccountStorage(address, incarnation, key, original, value)
	if err != nil {
		return err
	}
	if _, ok := w.touchedKeys[address]; !ok {
		w.touchedKeys[address] = storageKeys{}
	}
	w.touchedKeys[address] = append(w.touchedKeys[address], key)
	return nil
}

func (w diffTrackingWriter) CreateContract(address accounts.Address) error {
	err := w.delegate.CreateContract(address)
	if err != nil {
		return err
	}
	if _, ok := w.touchedKeys[address]; !ok {
		w.touchedKeys[address] = storageKeys{}
	}
	return nil
}

// simOverrideReader serves overridden accounts from a separate state that holds the
// overrides, so a versioned state sees them as pre-state: the version map cannot hold
// writes below the system-call index, and versioned reads skip cached state objects.
type simOverrideReader struct {
	state.StateReader
	overrides  *state.IntraBlockState
	overridden map[accounts.Address]struct{}
}

var _ state.StateReader = (*simOverrideReader)(nil)

// maxSimReplacedSlots bounds the "state" overrides of one request: replacing an account's storage loads all its stored slots into memory.
const maxSimReplacedSlots = 100_000

func (s *simulator) checkStorageReplacements(ctx context.Context, stateOverrides *ethapi.StateOverrides, sd *execctx.SharedDomains, tx kv.TemporalTx, latest bool, firstMinTxNum uint64, limit int) error {
	for addr, account := range *stateOverrides {
		if account.State == nil {
			continue
		}
		addrValue := addr.Value()
		budget := limit - s.replacedSlots
		replaced := make(map[string]struct{})
		add := func(key []byte) bool {
			replaced[string(key)] = struct{}{}
			return len(replaced) <= budget
		}
		_, swept := s.sweptStorage[addr]
		if swept && dropsStorageSubtrees(sd) {
			// The head slots are already hidden; the removal deletes only the slots written since that hold a value.
			for _, loc := range s.touchedKeys[addr] {
				if k := dbutils.GenerateStoragePlainKey(addrValue, loc.Value()); len(writtenSlot(sd, k)) > 0 && !add(k) {
					break
				}
			}
		} else {
			if err := sd.IteratePrefix(kv.StorageDomain, addrValue[:], tx, func(k, _ []byte) (bool, error) {
				return add(k), ctx.Err()
			}); err != nil {
				return err
			}
			if !latest && !swept && len(replaced) <= budget {
				if err := visitStorageSlotsAsOf(ctx, tx, addrValue[:], firstMinTxNum, add); err != nil {
					return err
				}
			}
		}
		if len(replaced) > budget {
			return clientLimitExceededError(fmt.Sprintf("state overrides replace more than %d storage slots", limit))
		}
		s.replacedSlots += len(replaced)
	}
	return nil
}

func visitStorageSlotsAsOf(ctx context.Context, tx kv.TemporalTx, prefix []byte, txNum uint64, visit func(key []byte) bool) error {
	to, _ := kv.NextSubtree(prefix)
	it, err := tx.RangeAsOf(kv.StorageDomain, prefix, to, txNum, order.Asc, kv.Unlim)
	if err != nil {
		return err
	}
	defer it.Close()
	for it.HasNext() {
		k, enc, err := it.Next()
		if err != nil {
			return err
		}
		if len(enc) > 0 && !visit(k) {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	return nil
}

func commitSimOverrides(stateOverrides *ethapi.StateOverrides, base state.StateReader, precompiles vm.PrecompiledContracts, rules *chain.Rules, stateWriter state.StateWriter) (*simOverrideReader, error) {
	overridden := make(map[accounts.Address]struct{}, len(*stateOverrides))
	for addr, account := range *stateOverrides {
		overridden[addr] = struct{}{}
		// The version map hides the replaced storage from this block only; the writer must drop the stored slots.
		if account.State != nil {
			if err := stateWriter.CreateContract(addr); err != nil {
				return nil, err
			}
		}
	}
	overrides := state.NewVersionedBlock(base)
	if err := stateOverrides.OverrideTo(overrides, precompiles, rules, stateWriter); err != nil {
		overrides.Close()
		return nil, err
	}
	return &simOverrideReader{StateReader: base, overrides: overrides, overridden: overridden}, nil
}

func (r *simOverrideReader) Close() { r.overrides.Close() }

func (r *simOverrideReader) isOverridden(address accounts.Address) bool {
	_, ok := r.overridden[address]
	return ok
}

func (r *simOverrideReader) ReadAccountData(address accounts.Address) (*accounts.Account, error) {
	if !r.isOverridden(address) {
		return r.StateReader.ReadAccountData(address)
	}
	exists, err := r.overrides.Exist(address)
	if err != nil || !exists {
		return nil, err
	}
	account := accounts.NewAccount()
	if account.Balance, err = r.overrides.GetBalance(address); err != nil {
		return nil, err
	}
	if account.Nonce, err = r.overrides.GetNonce(address); err != nil {
		return nil, err
	}
	if account.CodeHash, err = r.overrides.GetCodeHash(address); err != nil {
		return nil, err
	}
	if account.Incarnation, err = r.overrides.GetIncarnation(address); err != nil {
		return nil, err
	}
	return &account, nil
}

func (r *simOverrideReader) ReadAccountDataForDebug(address accounts.Address) (*accounts.Account, error) {
	return r.ReadAccountData(address)
}

func (r *simOverrideReader) ReadAccountStorage(address accounts.Address, key accounts.StorageKey) (uint256.Int, bool, error) {
	if !r.isOverridden(address) {
		return r.StateReader.ReadAccountStorage(address, key)
	}
	value, err := r.overrides.GetState(address, key)
	return value, !value.IsZero(), err
}

func (r *simOverrideReader) ReadAccountCode(address accounts.Address) ([]byte, error) {
	if !r.isOverridden(address) {
		return r.StateReader.ReadAccountCode(address)
	}
	return r.overrides.GetCode(address)
}

func (r *simOverrideReader) ReadAccountCodeSize(address accounts.Address) (int, error) {
	if !r.isOverridden(address) {
		return r.StateReader.ReadAccountCodeSize(address)
	}
	return r.overrides.GetCodeSize(address)
}

func (s *simulator) simulateBlock(
	ctx context.Context,
	tx kv.TemporalTx,
	sharedDomains *execctx.SharedDomains,
	bsc *SimulatedBlock,
	header *types.Header,
	parent *types.Header,
	ancestors []*types.Header,
	latest bool,
	blockHashOverrides ethapi.BlockHashOverrides,
) (SimulatedBlockResult, *types.Block, error) {
	header.ParentHash = parent.Hash()
	if s.chainConfig.IsLondon(header.Number.Uint64()) {
		// In non-validation mode base fee is set to 0 if not overridden to avoid an edge case in EVM where gasPrice < baseFee.
		if header.BaseFee == nil {
			if s.validation {
				header.BaseFee = misc.CalcBaseFee(s.chainConfig, parent)
			} else {
				header.BaseFee = uint256.NewInt(0)
			}
		}
	}
	if s.chainConfig.IsCancun(header.Time) {
		var excess uint64
		if s.chainConfig.IsCancun(parent.Time) {
			excess = misc.CalcExcessBlobGas(s.chainConfig, parent, header.Time)
		}
		header.ExcessBlobGas = &excess
	}

	blockNumber := header.Number.Uint64()

	txnList := make([]types.Transaction, 0, len(bsc.Calls))
	receiptList := make(types.Receipts, 0, len(bsc.Calls))
	tracer := rpchelper.NewLogTracer(s.traceTransfers && !s.chainConfig.IsEIPEnabled(7708, header.Time), blockNumber, common.Hash{}, common.Hash{}, 0)
	// Receipts sum post-refund gas; the header takes the pre-refund block gas.
	var gasUsed protocol.GasUsed

	stateReader, minTxNum, firstMinTxNum, err := s.newStateReaderForBlock(ctx, tx, sharedDomains, blockNumber, ancestors, latest)
	if err != nil {
		return nil, nil, err
	}
	stateReader = sweptStorageReader{StateReader: stateReader, swept: s.sweptStorage, sd: sharedDomains}
	// Create a custom block context and apply any custom block overrides
	blockCtx := transactions.NewEVMBlockContextWithOverrides(ctx, s.engine, header, tx, s.newSimulatedCanonicalReader(ancestors), s.chainConfig,
		bsc.BlockOverrides, blockHashOverrides)
	rules := blockCtx.Rules(s.chainConfig)

	// Determine the active precompiled contracts for this block.
	activePrecompiles := vm.ActivePrecompiledContracts(rules)

	putDel := &simulationPutDel{
		TemporalPutDel: sharedDomains.AsPutDel(tx),
		view:           newSimulationIntraBlockStateReader(tx, sharedDomains, firstMinTxNum),
		latest:         latest,
		touched:        s.touchedKeys,
		sweptStorage:   s.sweptStorage,
	}
	stateWriter := newDiffTrackingWriter(putDel, minTxNum, s.touchedKeys)
	balMode := s.chainConfig.IsEIPEnabled(7928, header.Time)

	// Override the state before block execution.
	if bsc.StateOverrides != nil {
		if err := s.checkStorageReplacements(ctx, bsc.StateOverrides, sharedDomains, tx, latest, firstMinTxNum, maxSimReplacedSlots); err != nil {
			return nil, nil, err
		}
		overrideReader, err := commitSimOverrides(bsc.StateOverrides, stateReader, activePrecompiles, rules, stateWriter)
		if err != nil {
			return nil, nil, err
		}
		defer overrideReader.Close()
		stateReader = overrideReader
	}
	intraBlockState := state.NewVersionedBlock(stateReader)
	defer intraBlockState.Close()
	intraBlockState.SetTxContext(blockNumber, -1)

	var balIO *state.VersionedIO
	if balMode {
		balIO = &state.VersionedIO{}
	}
	recordPhase := func() error {
		// The finalized writes carry the EIP-161 removals, so the next call reads them from the version map.
		writes, err := intraBlockState.FinalizedWrites(rules)
		if err != nil {
			return err
		}
		if balMode {
			intraBlockState.MergeTxIOInto(balIO, writes)
		}
		intraBlockState.FlushWritesToVersionMap(writes)
		if err := intraBlockState.WriteFlushedTo(writes, stateWriter); err != nil {
			return fmt.Errorf("apply simulated writes: %w", err)
		}
		intraBlockState.ResetIO()
		return nil
	}

	vmConfig := vm.Config{NoBaseFee: !s.validation}
	if s.traceTransfers {
		// Transfers must be recorded as if they were logs: use a tracer that records all logs and ether transfers
		vmConfig.Tracer = tracer.Hooks()
		intraBlockState.SetHooks(vmConfig.Tracer)
	}

	// Apply pre-transaction state modifications before block execution.
	engine, ok := s.engine.(protocolrules.Engine)
	if !ok {
		return nil, nil, errors.New("rules engine reader does not support full rules.Engine")
	}
	systemCallCustom := func(contract accounts.Address, data []byte, ibs *state.IntraBlockState, callHeader *types.Header, constCall bool) ([]byte, error) {
		callCtx := protocol.NewEVMBlockContext(callHeader, blockCtx.GetHash, engine, accounts.NilAddress, s.chainConfig)
		return protocol.SysCallContractWithBlockContext(contract, data, s.chainConfig, ibs, callCtx, constCall, vmConfig)
	}
	chainReader := &simulatedChainReader{
		Reader: consensuschain.NewReader(s.chainConfig, tx, s.blockReader, s.logger),
		parent: parent,
	}
	err = engine.Initialize(s.chainConfig, chainReader, header, intraBlockState, systemCallCustom, s.logger, vmConfig.Tracer)
	if err != nil {
		return nil, nil, err
	}
	// Logs of the pre-execution system calls are not returned and must not take a log index.
	intraBlockState.ResetLogs()
	intraBlockState.EndTransaction()
	if err := recordPhase(); err != nil {
		return nil, nil, err
	}

	callResults := make([]ethapi.CallResult, 0, len(bsc.Calls))
	for callIndex := range bsc.Calls {
		call := &bsc.Calls[callIndex]
		callResult, txn, receipt, err := s.simulateCall(ctx, blockCtx, intraBlockState, callIndex, call, header,
			&gasUsed, tracer, vmConfig, activePrecompiles)
		if err != nil {
			return nil, nil, err
		}
		txnList = append(txnList, txn)
		receiptList = append(receiptList, receipt)
		callResults = append(callResults, *callResult)
		intraBlockState.EndTransaction()
		if err := recordPhase(); err != nil {
			return nil, nil, err
		}
	}
	header.GasUsed = gasUsed.BlockGasUsed()
	if s.chainConfig.IsCancun(header.Time) {
		header.BlobGasUsed = &gasUsed.Blob
	}

	var withdrawals types.Withdrawals
	if s.chainConfig.IsShanghai(header.Time) {
		withdrawals = types.Withdrawals{}
		if bsc.BlockOverrides != nil && bsc.BlockOverrides.Withdrawals != nil {
			withdrawals = *bsc.BlockOverrides.Withdrawals
		}
	}
	systemCall := func(contract accounts.Address, data []byte) ([]byte, error) {
		return systemCallCustom(contract, data, intraBlockState, header, false)
	}
	intraBlockState.SetTxContext(blockNumber, len(bsc.Calls))
	intraBlockState.ResetIO()
	if balMode {
		// Withdrawal recipients left absent still belong in the BAL as accessed.
		intraBlockState.StartAccessRecording()
	}
	block, _, err := engine.FinalizeAndAssemble(s.chainConfig, header, intraBlockState, txnList, nil,
		receiptList, withdrawals, nil, systemCall, nil, s.logger)
	if err != nil {
		return nil, nil, err
	}

	if err := recordPhase(); err != nil {
		return nil, nil, err
	}
	if balMode {
		// FinalizeAndAssemble copied the header, so the hash must go on the block's own header.
		balHash := balIO.AsBlockAccessList().Hash()
		block.HeaderNoCopy().BlockAccessListHash = &balHash
	}

	if err := s.computeSimulatedStateRoot(ctx, tx, sharedDomains, bsc, block, minTxNum, firstMinTxNum, stateWriter.touchedKeys, ancestors, latest); err != nil {
		return nil, nil, err
	}

	// Marshal the block in RPC format including the call results in a custom field.
	blockResult := ethapi.RPCMarshalBlock(block, true, s.fullTransactions)
	repairLogs(callResults, block.Hash())
	blockResult.Calls = callResults
	return blockResult, block, nil
}

// newStateReaderForBlock returns the appropriate StateReader for a simulated block, along with
// minTxNum (txNum of the current block) and firstMinTxNum (txNum of the first simulated block).
//
// For the first simulated block (len(ancestors)==0): uses HistoryReaderV3 anchored at minTxNum.
// For subsequent blocks (len(ancestors)>0): uses simulationIntraBlockStateReader which overlays
// sharedDomains.mem (state changes from previous simulation blocks) on top of the canonical base state.
func (s *simulator) newStateReaderForBlock(
	ctx context.Context,
	tx kv.TemporalTx,
	sharedDomains *execctx.SharedDomains,
	blockNumber uint64,
	ancestors []*types.Header,
	latest bool,
) (state.StateReader, uint64, uint64, error) {
	minTxNum, err := s.txNumReader.Min(ctx, tx, blockNumber)
	if err != nil {
		return nil, 0, 0, err
	}

	// firstMinTxNum: minTxNum of the first simulated block (or this block if it's the first).
	// Used both here and for the commitment reader to anchor reads at the canonical base-parent.
	firstMinTxNum := minTxNum
	if len(ancestors) > 0 {
		firstMinTxNum, err = s.txNumReader.Min(ctx, tx, ancestors[0].Number.Uint64())
		if err != nil {
			return nil, 0, 0, err
		}
	}

	if latest {
		return state.NewReaderV3(sharedDomains.AsStateGetter(tx, execctxapi.StateGetterOptions{})), minTxNum, firstMinTxNum, nil
	}

	minHistoryTxNum, err := state.StateHistoryStartTxNum(tx)
	if err != nil {
		return nil, 0, 0, err
	}
	if minTxNum < minHistoryTxNum {
		return nil, 0, 0, fmt.Errorf("%w: min tx: %d", state.ErrPruned, minTxNum)
	}
	if s.commitmentHistory {
		commitmentStartingTxNum, err := tx.Debug().HistoryStartFrom(kv.CommitmentDomain)
		if err != nil {
			return nil, 0, 0, err
		}
		if minTxNum < commitmentStartingTxNum {
			return nil, 0, 0, fmt.Errorf("%w: min commitment: %d, min tx: %d", state.ErrPruned, commitmentStartingTxNum, minTxNum)
		}
	}

	if len(ancestors) > 0 {
		// Multi-block simulation: overlay sharedDomains.mem (previous blocks' simulation changes)
		// on top of the canonical base state so the EVM sees the correct simulated balances.
		return newSimulationIntraBlockStateReader(tx, sharedDomains, firstMinTxNum), minTxNum, firstMinTxNum, nil
	}
	return state.NewHistoryReaderV3(tx, minTxNum), minTxNum, firstMinTxNum, nil
}

// computeSimulatedStateRoot computes the stateRoot for the simulated block and sets it on the block header.
func (s *simulator) computeSimulatedStateRoot(
	ctx context.Context,
	tx kv.TemporalTx,
	sharedDomains *execctx.SharedDomains,
	bsc *SimulatedBlock,
	block *types.Block,
	minTxNum, firstMinTxNum uint64,
	touchedKeys keysByAccount,
	ancestors []*types.Header,
	latest bool,
) error {
	if latest || s.commitmentHistory {
		commitTxNum := minTxNum
		if !latest {
			// In a multi-block simulation (len(ancestors) > 0) the trie is already at parent.Root
			// because the previous simulation step left it there.  Calling SeekCommitment would
			// overwrite that correct trie state with the canonical chain's state, producing a wrong stateRoot.
			if len(ancestors) == 0 {
				// First simulated block: restore the commitment state from history and seek to it.
				sharedDomains.GetCommitmentContext().SetHistoryStateReader(tx, minTxNum)
				var err error
				commitTxNum, _, err = sharedDomains.SeekCommitment(ctx, tx)
				if err != nil {
					return err
				}
			} else {
				// Subsequent simulated blocks: trie is already correct from the previous step.
				// SeekCommitment always returns commitTxNum = minTxNum - 1 (off-by-1, expected).
				commitTxNum = minTxNum - 1
			}
			// firstMinTxNum anchors both readers at the canonical base-parent state:
			// - commitmentAsOfTxNum = firstMinTxNum+1: trie branches from the base-parent commitment.
			// - plainStateAsOfTxNum = firstMinTxNum: clean sibling accounts from the base-parent state.
			sharedDomains.GetCommitmentContext().SetStateReader(
				newHistoryCommitmentOnlyReader(tx, sharedDomains, firstMinTxNum+1, firstMinTxNum, s.sweptStorage),
			)
		}
		stateRoot, err := sharedDomains.ComputeCommitment(ctx, tx, false, block.NumberU64(), commitTxNum, "eth_simulateV1", nil)
		if err != nil {
			return err
		}
		block.HeaderNoCopy().Root = common.BytesToHash(stateRoot)
		return nil
	}

	// No commitment history: compute from state history if blocks are not frozen, otherwise leave root as zero.
	if frozen, observed := s.blockReader.FrozenBlocksObserved(); observed && frozen == 0 {
		txNum := minTxNum + 1 + uint64(len(bsc.Calls))
		stateRoot, err := s.computeCommitmentFromStateHistory(ctx, tx, sharedDomains, touchedKeys, s.base.Number.Uint64(), block.NumberU64(), txNum, firstMinTxNum)
		if err != nil {
			return err
		}
		s.logger.Debug("stateRoot", "root", common.Bytes2Hex(stateRoot))
		block.HeaderNoCopy().Root = common.BytesToHash(stateRoot)
	}
	return nil
}

// simulateCall simulates a single call in the EVM using the given intra-block state and possibly tracing transfers.
func (s *simulator) simulateCall(
	ctx context.Context,
	blockCtx evmtypes.BlockContext,
	intraBlockState *state.IntraBlockState,
	callIndex int,
	call *ethapi.CallArgs,
	header *types.Header,
	gasUsed *protocol.GasUsed,
	logTracer *rpchelper.LogTracer,
	vmConfig vm.Config,
	precompiles vm.PrecompiledContracts,
) (*ethapi.CallResult, types.Transaction, *types.Receipt, error) {
	_, storeEVM, cleanup := setupEVMTimeout(ctx, s.evmCallTimeout)
	defer cleanup()

	// A zero budget would read as no cap below.
	if s.gasBudget == 0 {
		return nil, nil, nil, txValidationError(protocol.ErrGasLimitReached)
	}
	globalGasCap := s.gasBudget
	// sanitizeCall fills zero dynamic fees when the block has a base fee, even one overridden
	// before London; only the fields the caller named make a dynamic fee call.
	dynamicFeeArgs := call.MaxFeePerGas != nil || call.MaxPriorityFeePerGas != nil
	// sanitizeCall reads the nonce, which a versioned state resolves at the current index.
	intraBlockState.SetTxContext(header.Number.Uint64(), callIndex)
	err := s.sanitizeCall(call, intraBlockState, &blockCtx, header.BaseFee, *gasUsed, globalGasCap)
	if err != nil {
		return nil, nil, nil, err
	}
	// EIP-2681 also limits the nonce when validation is off and the nonce checks are skipped.
	if !s.validation {
		from := call.FromOrEmpty()
		nonce, err := intraBlockState.GetNonce(from)
		if err != nil {
			return nil, nil, nil, err
		}
		if nonce == math.MaxUint64 {
			return nil, nil, nil, txValidationError(fmt.Errorf("%w: address %v, nonce: %d", protocol.ErrNonceMax, from, nonce))
		}
	}

	// Prepare the transaction message
	msg, err := call.ToMessage(globalGasCap, &blockCtx.BaseFee)
	if err != nil {
		return nil, nil, nil, err
	}
	msg.SetDynamicFeeArgs(dynamicFeeArgs)
	msg.SetCheckGas(false) // EIP-7825 gas cap does not apply to simulated calls (matches Geth SkipTransactionChecks)
	msg.SetCheckNonce(s.validation)
	// Without validation the whole gas limit is available for execution, like eth_call.
	msg.SetSkipExecutionGasCap(!s.validation)
	// A call that pays no fee must not fund the burnt contract of a chain that has one.
	if !s.validation && msg.FeeCap().IsZero() {
		msg.SetIsFree(true)
	}
	txCtx := protocol.NewEVMTxContext(msg)
	txn, err := call.ToTransaction(globalGasCap, &blockCtx.BaseFee)
	if err != nil {
		return nil, nil, nil, err
	}
	logTracer.Reset(txn.Hash(), uint(callIndex))

	// Create a new instance of the EVM with necessary configuration options
	evm := vm.NewEVM(blockCtx, txCtx, intraBlockState, s.chainConfig, vmConfig)

	// It is possible to override precompiles with EVM bytecode or move them to another address.
	evm.SetPrecompiles(precompiles)
	storeEVM(evm)

	blockGas := protocol.NewBlockGasPool(gasLeft(blockCtx.GasLimit, gasUsed.BlockExecution),
		gasLeft(blockCtx.GasLimit, gasUsed.BlockState), msg.BlobGas())
	result, err := protocol.ApplyMessage(evm, msg, blockGas, true, false, s.engine)
	if err != nil {
		return nil, nil, nil, txValidationError(err)
	}

	if evm.Cancelled() {
		return nil, nil, nil, fmt.Errorf("execution aborted (timeout = %v)", s.evmCallTimeout)
	}
	gasUsed.AddResult(result)
	s.gasBudget -= result.ReceiptGasUsed
	receipt := protocol.MakeReceipt(&header.Number, common.Hash{}, txn, gasUsed.Receipt, result, intraBlockState, evm)
	gasUsed.Blob += receipt.BlobGasUsed

	var logs []*types.Log
	if s.traceTransfers {
		logs = logTracer.Logs()
	} else {
		logs = receipt.Logs
	}

	callResult := ethapi.CallResult{GasUsed: hexutil.Uint64(result.ReceiptGasUsed), MaxUsedGas: hexutil.Uint64(result.MaxGasUsed)}
	callResult.Logs = make([]*types.Log, 0, len(logs))
	for _, l := range logs {
		callResult.Logs = append(callResult.Logs, types.StampedLog(l, header.Time))
	}
	if len(result.ReturnData) > s.returnDataLimit {
		callResult.Status = hexutil.Uint64(types.ReceiptStatusFailed)
		callResult.ReturnData = "0x"
		callResult.Error = rpc.NewJsonErrorFromErr(
			fmt.Errorf("call returned result on length %d exceeding --rpc.returndata.limit %d", len(result.ReturnData), s.returnDataLimit),
		)
	} else {
		if result.Failed() {
			callResult.Status = hexutil.Uint64(types.ReceiptStatusFailed)
			callResult.ReturnData = "0x"
			if errors.Is(result.Err, vm.ErrExecutionReverted) {
				// If the result contains a revert reason, try to unpack and return it.
				revertError := ethapi.NewRevertError(result)
				callResult.Error = rpc.NewJsonError(revertError.ErrorCode(), revertError.Error(), revertError.ErrorData().(string))
			} else {
				// Otherwise, we just capture the error message.
				callResult.Error = rpc.NewJsonError(rpc.ErrCodeVMError, result.Err.Error(), nil)
			}
		} else {
			// If the call was successful, we capture the return data, the gas used and logs.
			callResult.Status = hexutil.Uint64(types.ReceiptStatusSuccessful)
			callResult.ReturnData = fmt.Sprintf("0x%x", result.ReturnData)
		}
	}
	// Set the sender just to make it appear in the result if it was provided in the request.
	if call.From != nil {
		txn.SetSender(accounts.InternAddress(*call.From))
	}
	return &callResult, txn, receipt, nil
}

// simulatedChainReader lets block initialization read the timestamp of a parent
// built earlier in the same simulation, even when it exists only in memory.
type simulatedChainReader struct {
	*consensuschain.Reader
	parent *types.Header
}

func (s *simulatedChainReader) GetHeader(hash common.Hash, number uint64) *types.Header {
	if parent := matchingParent(s.parent, hash, number); parent != nil {
		return parent
	}
	return s.Reader.GetHeader(hash, number)
}

type simulatedCanonicalReader struct {
	canonicalReader dbservices.CanonicalReader
	headers         []*types.Header
}

func (s *simulatedCanonicalReader) CanonicalHash(ctx context.Context, tx kv.Getter, blockNum uint64) (common.Hash, bool, error) {
	hash, ok, err := s.canonicalReader.CanonicalHash(ctx, tx, blockNum)
	if err == nil && ok {
		return hash, true, nil
	}
	for _, header := range s.headers {
		if header.Number.Uint64() == blockNum {
			return header.Hash(), true, nil
		}
	}
	return common.Hash{}, false, errors.New("header not found")
}

func (s *simulatedCanonicalReader) IsCanonical(context.Context, kv.Getter, common.Hash, uint64) (bool, error) {
	return true, nil
}

func (s *simulatedCanonicalReader) BadHeaderNumber(context.Context, kv.Getter, common.Hash) (blockHeight *uint64, err error) {
	return nil, errors.New("bad header not found")
}

func (s *simulator) newSimulatedCanonicalReader(headers []*types.Header) dbservices.CanonicalReader {
	return &simulatedCanonicalReader{s.blockReader, headers}
}

// repairLogs updates the block hash in the logs present in the result of a simulated block.
// This is needed because when logs are collected during execution, the block hash is not known.
func repairLogs(calls []ethapi.CallResult, hash common.Hash) {
	for i := range calls {
		for j := range calls[i].Logs {
			calls[i].Logs[j].BlockHash = hash
		}
	}
}

// txValidationError maps errors from core.ApplyMessage to appropriate JSON-RPC errors.
func txValidationError(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, protocol.ErrNonceTooHigh):
		return &rpc.CustomError{Message: err.Error(), Code: rpc.ErrCodeNonceTooHigh}
	case errors.Is(err, protocol.ErrNonceTooLow):
		return &rpc.CustomError{Message: err.Error(), Code: rpc.ErrCodeNonceTooLow}
	case errors.Is(err, protocol.ErrSenderNoEOA):
		return &rpc.CustomError{Message: err.Error(), Code: rpc.ErrCodeSenderIsNotEOA}
	case errors.Is(err, protocol.ErrFeeCapVeryHigh):
		return &rpc.CustomError{Message: err.Error(), Code: rpc.ErrCodeInvalidParams}
	case errors.Is(err, protocol.ErrTipVeryHigh):
		return &rpc.CustomError{Message: err.Error(), Code: rpc.ErrCodeInvalidParams}
	case errors.Is(err, protocol.ErrTipAboveFeeCap):
		return &rpc.CustomError{Message: err.Error(), Code: rpc.ErrCodeInvalidParams}
	case errors.Is(err, protocol.ErrFeeCapTooLow):
		// "fee cap too low" means maxFeePerGas is below the current baseFee,
		// which the RPC API reports as "base fee too low".
		return &rpc.CustomError{Message: err.Error(), Code: rpc.ErrCodeBaseFeeTooLow}
	case errors.Is(err, protocol.ErrInsufficientFunds):
		return &rpc.CustomError{Message: err.Error(), Code: rpc.ErrCodeInsufficientFunds}
	case errors.Is(err, protocol.ErrIntrinsicGas):
		return &rpc.CustomError{Message: err.Error(), Code: rpc.ErrCodeIntrinsicGas}
	case errors.Is(err, protocol.ErrMaxInitCodeSizeExceeded):
		return &rpc.CustomError{Message: err.Error(), Code: rpc.ErrCodeMaxInitCodeSizeExceeded}
	}
	return &rpc.CustomError{
		Message: err.Error(),
		Code:    rpc.ErrCodeInternalError,
	}
}

func invalidBlockNumberError(message string) error {
	return &rpc.CustomError{Message: message, Code: rpc.ErrCodeBlockNumberInvalid}
}

func invalidBlockTimestampError(message string) error {
	return &rpc.CustomError{Message: message, Code: rpc.ErrCodeBlockTimestampInvalid}
}

func blockGasLimitReachedError(message string) error {
	return &rpc.CustomError{Message: message, Code: rpc.ErrCodeBlockGasLimitReached}
}

func clientLimitExceededError(message string) error {
	return &rpc.CustomError{Message: message, Code: rpc.ErrCodeClientLimitExceeded}
}

// simulationStateReader implements commitmentdb.StateReader for eth_simulateV1.
//
// WithHistory()=false enables PutBranch to write modified trie branches to sd.mem.
// This is critical for multi-block simulations: after block N's ComputeCommitment,
// trie branches are folded back (stored as hashes). When block N+1 needs to re-read
// a branch that block N modified, this reader finds it in sd.mem (written by PutBranch)
// rather than falling back to the canonical parent's version (which would not include
// block N's simulation changes, causing a wrong stateRoot).
//
// Read routing:
//   - sd.GetMemBatch() hit (any domain): post-simulation value from previous or current block.
//   - CommitmentDomain miss: GetAsOf at commitmentAsOfTxNum = base-parent commitment.
//   - Storage miss of a swept account: removed.
//   - Other misses: GetAsOf at plainStateAsOfTxNum = base-parent account state.
type simulationStateReader struct {
	sd                  *execctx.SharedDomains
	roTx                kv.TemporalTx
	commitmentAsOfTxNum uint64
	plainStateAsOfTxNum uint64
	sweptStorage        map[accounts.Address]struct{}
}

func (r *simulationStateReader) WithHistory() bool { return false }

func (r *simulationStateReader) CheckDataAvailable(kv.Domain, kv.Step) error { return nil }

func (r *simulationStateReader) Read(d kv.Domain, plainKey []byte, stepSize uint64) (enc []byte, step kv.Step, err error) {
	if v, s, ok := r.sd.GetMemBatch().GetLatest(d, plainKey); ok {
		return v, s, nil
	}
	asOf := r.plainStateAsOfTxNum
	if d == kv.StorageDomain && isSwept(r.sweptStorage, plainKey) {
		return nil, kv.Step(asOf / stepSize), nil
	}
	if d == kv.CommitmentDomain {
		asOf = r.commitmentAsOfTxNum
	}
	enc, _, err = r.roTx.GetAsOf(d, plainKey, asOf)
	if err != nil {
		return nil, 0, fmt.Errorf("simulationStateReader(GetAsOf) %q: %w", d, err)
	}
	return enc, kv.Step(asOf / stepSize), nil
}

func (r *simulationStateReader) Clone(tx kv.TemporalTx) commitmentdb.StateReader {
	return newHistoryCommitmentOnlyReader(tx, r.sd, r.commitmentAsOfTxNum, r.plainStateAsOfTxNum, r.sweptStorage)
}

// CloneForWorker mirrors Clone. eth_simulation runs commitment single-threaded
// (no concurrent warmup), so worker metering isn't needed here.
func (r *simulationStateReader) CloneForWorker(_ context.Context, tx kv.TemporalTx) commitmentdb.StateReader {
	return newHistoryCommitmentOnlyReader(tx, r.sd, r.commitmentAsOfTxNum, r.plainStateAsOfTxNum, r.sweptStorage)
}

func (r *simulationStateReader) BindsWorkerTx() bool { return true }

func newHistoryCommitmentOnlyReader(roTx kv.TemporalTx, sd *execctx.SharedDomains, commitmentAsOfTxNum uint64, plainStateAsOfTxNum uint64, sweptStorage map[accounts.Address]struct{}) commitmentdb.StateReader {
	return &simulationStateReader{sd: sd, roTx: roTx, commitmentAsOfTxNum: commitmentAsOfTxNum, plainStateAsOfTxNum: plainStateAsOfTxNum, sweptStorage: sweptStorage}
}

// simulationIntraBlockStateReader is a state.StateReader for the 2nd+ block of an eth_simulateV1
// multi-block simulation.
//
// A plain HistoryReaderV3 reads from the canonical DB via GetAsOf and misses state changes written
// by previous simulation blocks (which live in sharedDomains.mem). This reader overlays those
// in-memory changes on top of the canonical base-parent state so that block N+1's EVM execution
// sees the correct simulated state from block N.
//
// Read routing:
//   - sharedDomains.GetMemBatch().GetLatest(domain, key) hit: return the simulated value.
//   - miss: GetAsOf at firstMinTxNum (canonical state at the start of the first simulated block).
type simulationIntraBlockStateReader struct {
	sd            *execctx.SharedDomains
	roTx          kv.TemporalTx
	firstMinTxNum uint64
	composite     []byte // reusable buffer for storage composite key
}

var _ state.StateReader = (*simulationIntraBlockStateReader)(nil)

func newSimulationIntraBlockStateReader(roTx kv.TemporalTx, sd *execctx.SharedDomains, firstMinTxNum uint64) *simulationIntraBlockStateReader {
	return &simulationIntraBlockStateReader{
		sd:            sd,
		roTx:          roTx,
		firstMinTxNum: firstMinTxNum,
		composite:     make([]byte, 20+32),
	}
}

// simulationPutDel writes a simulation. Once a removal swept an account's storage, its slots read as removed unless
// the simulation wrote them later.
// On a historical base, SharedDomains resolves the previous value of a write from the head state, so a write equal
// to head is dropped and a delete of a key gone at head writes no tombstone: in both cases the next simulated block
// reads the base value. It resolves the previous value from the simulation's own view instead.
type simulationPutDel struct {
	kv.TemporalPutDel
	view         *simulationIntraBlockStateReader
	latest       bool
	touched      keysByAccount
	sweptStorage map[accounts.Address]struct{}
}

func (p *simulationPutDel) prev(domain kv.Domain, k, prevVal []byte) ([]byte, error) {
	if domain == kv.StorageDomain && isSwept(p.sweptStorage, k) {
		return writtenSlot(p.view.sd, k), nil
	}
	if prevVal != nil || p.latest {
		return prevVal, nil
	}
	enc, err := p.view.getEncoded(domain, k)
	if enc == nil {
		enc = []byte{} // absent: a nil prevVal would make SharedDomains read head state
	}
	return enc, err
}

func (p *simulationPutDel) DomainPut(domain kv.Domain, k, v []byte, txNum uint64, prevVal []byte) error {
	prevVal, err := p.prev(domain, k, prevVal)
	if err != nil {
		return err
	}
	return p.TemporalPutDel.DomainPut(domain, k, v, txNum, prevVal)
}

func (p *simulationPutDel) DomainDel(domain kv.Domain, k []byte, txNum uint64, prevVal []byte) error {
	if domain == kv.AccountsDomain {
		if err := p.DomainDel(kv.CodeDomain, k, txNum, nil); err != nil {
			return err
		}
		if err := p.DomainDelPrefix(kv.StorageDomain, k, txNum); err != nil {
			return err
		}
	}
	prevVal, err := p.prev(domain, k, prevVal)
	if err != nil {
		return err
	}
	if domain == kv.AccountsDomain {
		// The code and storage are removed above. SharedDomains would walk the stored slots again.
		return p.view.sd.DeleteAccountNoCascade(p.view.roTx, k, txNum, prevVal)
	}
	return p.TemporalPutDel.DomainDel(domain, k, txNum, prevVal)
}

// DomainDelPrefix removes all of an account's storage. With commitment v3 only the slots the simulation wrote need a
// tombstone: the trie drops the storage subtree and the readers see no other slot. The legacy trie needs a tombstone
// for each stored slot, and on a historical base also for the base block's slots: SharedDomains walks head storage only.
func (p *simulationPutDel) DomainDelPrefix(domain kv.Domain, prefix []byte, txNum uint64) error {
	if domain != kv.StorageDomain {
		return p.TemporalPutDel.DomainDelPrefix(domain, prefix, txNum)
	}
	address := accounts.InternAddress(common.BytesToAddress(prefix))
	_, swept := p.sweptStorage[address]
	p.sweptStorage[address] = struct{}{}
	if dropsStorageSubtrees(p.view.sd) {
		wipeStorageInCommitment(p.view.sd, address)
		addr := address.Value()
		for _, loc := range p.touched[address] {
			k := dbutils.GenerateStoragePlainKey(addr, loc.Value())
			if len(writtenSlot(p.view.sd, k)) == 0 {
				continue
			}
			if err := p.DomainDel(kv.StorageDomain, k, txNum, nil); err != nil {
				return err
			}
		}
		return nil
	}
	if err := p.TemporalPutDel.DomainDelPrefix(domain, prefix, txNum); err != nil || p.latest {
		return err
	}
	to, _ := kv.NextSubtree(prefix)
	it, err := p.view.roTx.RangeAsOf(kv.StorageDomain, prefix, to, p.view.firstMinTxNum, order.Asc, kv.Unlim)
	if err != nil {
		return err
	}
	defer it.Close()
	for it.HasNext() {
		k, enc, err := it.Next()
		if err != nil {
			return err
		}
		if !swept && len(enc) > 0 { // enc is still the base value: a slot created after the base is absent there
			p.touched[address] = append(p.touched[address], accounts.InternKey(common.BytesToHash(k[length.Addr:])))
		}
		if memEnc, _, ok := p.view.sd.GetMemBatch().GetLatest(kv.StorageDomain, k); ok {
			enc = memEnc
		}
		if len(enc) > 0 {
			if err := p.TemporalPutDel.DomainDel(kv.StorageDomain, k, txNum, enc); err != nil {
				return err
			}
		}
	}
	return nil
}

// dropsStorageSubtrees reports whether sd's commitment drops a removed storage subtree at once. Only commitment v3
// collects the updates that carry this flag.
func dropsStorageSubtrees(sd *execctx.SharedDomains) bool {
	return sd.GetCommitmentContext().GetUpdates().Mode() == commitment.ModeCollect
}

// wipeStorageInCommitment makes the next commitment drop address's storage subtree.
func wipeStorageInCommitment(sd *execctx.SharedDomains, address accounts.Address) {
	addr := address.Value()
	sd.GetCommitmentContext().GetUpdates().TouchPlainKey(string(addr[:]), nil, func(c *commitment.KeyUpdate, _ []byte) { c.Update.DeleteStorageSubtree = true })
}

// getEncoded returns the encoded value for a domain key: checks mem batch first, then falls back to GetAsOf.
func (r *simulationIntraBlockStateReader) getEncoded(domain kv.Domain, key []byte) ([]byte, error) {
	enc, _, ok := r.sd.GetMemBatch().GetLatest(domain, key)
	if ok {
		return enc, nil
	}
	enc, _, err := r.roTx.GetAsOf(domain, key, r.firstMinTxNum)
	return enc, err
}

func (r *simulationIntraBlockStateReader) ReadAccountData(address accounts.Address) (*accounts.Account, error) {
	addressValue := address.Value()
	enc, err := r.getEncoded(kv.AccountsDomain, addressValue[:])
	if err != nil || len(enc) == 0 {
		return nil, err
	}
	var a accounts.Account
	if err := accounts.DeserialiseV3(&a, enc); err != nil {
		return nil, fmt.Errorf("simulationIntraBlockStateReader ReadAccountData(%x): %w", address, err)
	}
	return &a, nil
}

func (r *simulationIntraBlockStateReader) ReadAccountByPlainAddr(address common.Address) (*accounts.Account, error) {
	return r.ReadAccountData(accounts.InternAddress(address))
}

func (r *simulationIntraBlockStateReader) HasAccount(address common.Address) (bool, error) {
	acc, err := r.ReadAccountByPlainAddr(address)
	return acc != nil, err
}

func (r *simulationIntraBlockStateReader) ReadAccountDataForDebug(address accounts.Address) (*accounts.Account, error) {
	return r.ReadAccountData(address)
}

func (r *simulationIntraBlockStateReader) ReadAccountStorage(address accounts.Address, key accounts.StorageKey) (uint256.Int, bool, error) {
	addressValue := address.Value()
	keyValue := key.Value()
	r.composite = append(append(r.composite[:0], addressValue[:]...), keyValue[:]...)
	enc, err := r.getEncoded(kv.StorageDomain, r.composite)
	if err != nil {
		return uint256.Int{}, false, err
	}
	var res uint256.Int
	if len(enc) > 0 {
		(&res).SetBytes(enc)
	}
	return res, len(enc) > 0, nil
}

func (r *simulationIntraBlockStateReader) ReadAccountCode(address accounts.Address) ([]byte, error) {
	addressValue := address.Value()
	return r.getEncoded(kv.CodeDomain, addressValue[:])
}

func (r *simulationIntraBlockStateReader) ReadAccountCodeSize(address accounts.Address) (int, error) {
	code, err := r.ReadAccountCode(address)
	return len(code), err
}

func (r *simulationIntraBlockStateReader) ReadAccountIncarnation(address accounts.Address) (uint64, error) {
	acc, err := r.ReadAccountData(address)
	if err != nil || acc == nil {
		return 0, err
	}
	if acc.Incarnation == 0 {
		return 0, nil
	}
	return acc.Incarnation - 1, nil
}

func (r *simulationIntraBlockStateReader) SetTrace(_ bool, _ string) {}
func (r *simulationIntraBlockStateReader) Trace() bool               { return false }
func (r *simulationIntraBlockStateReader) TracePrefix() string       { return "" }

func newSimulateStateReader(ttx, tx kv.TemporalTx, tsd, sd *execctx.SharedDomains, firstMinTxNum uint64, sweptStorage map[accounts.Address]struct{}) commitmentdb.StateReader {
	// Commitment is read from the temporary SharedDomains, account/storage/code values from the simulation's view.
	// We use CommitmentReplayStateReader (not a plain SplitStateReader) so that Clone() only propagates the new tx to
	// the commitment (temp DB) reader, keeping the plain state (main DB) reader pointing at the original outer-DB tx.
	// This is critical: accounts whose data didn't change during simulation are not written to sd.mem, so when the trie
	// reads them it must fall back to the base block state (via the original tx), not to the empty temp DB (via ttx).
	return &commitmentdb.CommitmentReplayStateReader{
		SplitStateReader: commitmentdb.NewCommitmentSplitStateReader(
			commitmentdb.NewLatestStateReader(ttx, tsd, commitmentdb.LatestStateReaderOptions{}),
			newHistoryCommitmentOnlyReader(tx, sd, firstMinTxNum+1, firstMinTxNum, sweptStorage),
			false,
		),
	}
}

// computeCommitmentFromStateHistory calculates the commitment root for simulated block from state history
func (s *simulator) computeCommitmentFromStateHistory(
	ctx context.Context,
	tx kv.TemporalTx,
	sd *execctx.SharedDomains,
	touched keysByAccount,
	baseBlockNum uint64,
	simBlockNum uint64,
	simMaxTxNum uint64,
	firstMinTxNum uint64,
) ([]byte, error) {
	replay := rpchelper.NewCommitmentReplay(s.dirs, s.txNumReader, s.logger)
	// For computing the simulated block commitment we need to:
	// - use a custom state reader which uses both the primary db (tx, sd) and temporary commitment db (ttx, tsd)
	// - touch the keys registered by diffTrackingWriter during IntraBlockState flush
	simBlockComputeCommitment := func(ctx context.Context, ttx kv.TemporalTx, tsd *execctx.SharedDomains) ([]byte, error) {
		tsd.GetCommitmentCtx().SetStateReader(newSimulateStateReader(ttx, tx, tsd, sd, firstMinTxNum, s.sweptStorage))
		storageFullKey := make([]byte, length.Addr+length.Hash)
		for address, locations := range touched {
			addrValue := address.Value()
			addressKey := addrValue[:]
			if err := tsd.GetCommitmentCtx().TouchKeyFromState(ttx, addressKey); err != nil {
				return nil, err
			}
			s.logger.Debug("Touch key", "domain", kv.AccountsDomain, "key", address.Value().Hex()[2:])
			for _, loc := range locations {
				locValue := loc.Value()
				locationKey := locValue[:]
				copy(storageFullKey[:length.Addr], addressKey)
				copy(storageFullKey[length.Addr:], locationKey)
				if err := tsd.GetCommitmentCtx().TouchKeyFromState(ttx, storageFullKey); err != nil {
					return nil, err
				}
				s.logger.Debug("Touch key", "domain", kv.StorageDomain, "key", address.Value().Hex()[2:]+loc.Value().Hex()[2:])
			}
		}
		if dropsStorageSubtrees(tsd) {
			// The replay starts from the base block, so every storage the request removed is removed again.
			for address := range s.sweptStorage {
				wipeStorageInCommitment(tsd, address)
			}
		}

		return tsd.ComputeCommitment(ctx, ttx, false, simBlockNum, simMaxTxNum, "commitment-from-history", nil)
	}
	return replay.ComputeCustomCommitmentFromStateHistory(ctx, tx, baseBlockNum, simBlockComputeCommitment)
}

// gasLeft is what remains of limit after used. CheckBlockGasInclusion admits
// every call, so used stays within limit; the floor at zero is only a guard.
func gasLeft(limit, used uint64) uint64 {
	return limit - min(used, limit)
}
