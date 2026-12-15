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

package engineapi

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/c2h5oh/datasize"
	goethkzg "github.com/crate-crypto/go-eth-kzg"
	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cmd/rpcdaemon/cli"
	"github.com/erigontech/erigon/cmd/rpcdaemon/cli/httpcfg"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/crypto/kzg"
	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/math"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/kvcache"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/builder"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/engineapi/engine_block_downloader"
	"github.com/erigontech/erigon/execution/engineapi/engine_helpers"
	"github.com/erigontech/erigon/execution/engineapi/engine_logs_spammer"
	"github.com/erigontech/erigon/execution/engineapi/engine_types"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/execmodule"
	"github.com/erigontech/erigon/execution/execmodule/chainreader"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/protocol/rules/merge"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/gointerfaces/txpoolproto"
	"github.com/erigontech/erigon/node/shards"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/jsonrpc"
	"github.com/erigontech/erigon/rpc/rpchelper"
	"github.com/erigontech/erigon/txnprovider/txpool"
)

const maxGetBlobHashes = 128

var (
	caplinEnabledLog = "Caplin is enabled, so the engine API cannot be used. for external CL use --externalcl"
	errCaplinEnabled = &rpc.UnsupportedForkError{Message: "caplin is enabled"}
)

type EngineServer struct {
	blockDownloader *engine_block_downloader.EngineBlockDownloader
	config          *chain.Config
	// Block proposing for proof-of-stake
	proposing bool
	// Block consuming for proof-of-stake
	consuming        atomic.Bool
	test             bool
	caplin           bool // we need to send errors for caplin.
	internalCL       bool // true when any embedded CL is active (suppresses "no CL" warning)
	executionService execmodule.ExecutionModule
	txpool           txpoolproto.TxpoolClient // gRPC client, reused by the embedded eth API
	blobGetter       txpool.BlobGetter        // interface for remote or embedded blob retrieval; for embedded it avoids unnecessary gRPC hops

	chainRW chainreader.ChainReaderWriterEth1
	filters *rpchelper.Filters
	events  *shards.Events
	lock    sync.Mutex
	logger  log.Logger

	engineLogSpamer *engine_logs_spammer.EngineLogsSpammer
	maxReorgDepth   uint64

	witnessBuilder   *jsonrpc.DebugAPIImpl
	payloadWitnesses *jsonrpc.WitnessResultCache

	// Set by a SYNCING answer to newPayload or forkchoiceUpdated and cleared by a VALID one:
	// staged sync can catch up while the block downloader is idle.
	lastAnswerSyncing atomic.Bool
}

// Bounds for the witnesses kept for payloads resubmitted after their state was committed.
// One witness can reach hundreds of MB, so the byte bound is the one that matters.
const (
	payloadWitnessCacheSize  = 8
	payloadWitnessCacheBytes = int(256 * datasize.MB)
)

func NewEngineServer(
	logger log.Logger,
	config *chain.Config,
	executionService execmodule.ExecutionModule,
	blockDownloader *engine_block_downloader.EngineBlockDownloader,
	caplin bool,
	internalCL bool,
	proposing bool,
	consuming bool,
	txPool txpoolproto.TxpoolClient,
	blobGetter txpool.BlobGetter,
	fcuTimeout time.Duration,
	maxReorgDepth uint64,
) *EngineServer {
	chainRW := chainreader.NewChainReaderEth1(config, executionService, fcuTimeout)
	srv := &EngineServer{
		logger:           logger,
		config:           config,
		executionService: executionService,
		blockDownloader:  blockDownloader,
		chainRW:          chainRW,
		proposing:        proposing,
		caplin:           caplin,
		internalCL:       internalCL,
		engineLogSpamer:  engine_logs_spammer.NewEngineLogsSpammer(logger, config),
		txpool:           txPool,
		blobGetter:       blobGetter,
		maxReorgDepth:    maxReorgDepth,
		payloadWitnesses: jsonrpc.NewWitnessResultCache(payloadWitnessCacheSize, payloadWitnessCacheBytes),
	}

	srv.consuming.Store(consuming)

	return srv
}

// API returns the engine namespace as the RPC server registers it.
func (e *EngineServer) API() rpc.API {
	return rpc.API{
		Namespace: "engine",
		Public:    true,
		Service:   engineRPC(e),
		Iface:     reflect.TypeFor[engineRPC](),
		Version:   "1.0",
	}
}

func (e *EngineServer) Start(
	ctx context.Context,
	httpConfig *httpcfg.HttpCfg,
	db kv.TemporalRoDB,
	blockReader dbservices.FullBlockReader,
	filters *rpchelper.Filters,
	stateCache kvcache.Cache,
	engine rules.Engine,
	eth rpchelper.ApiBackend,
	mining txpoolproto.MiningClient,
	events *shards.Events,
	listening chan<- struct{},
) error {
	e.filters = filters
	e.events = events
	cli.AuthenticatedEngineRESTHandler = e.SSZRESTHandler()

	var eg errgroup.Group
	if !e.internalCL {
		eg.Go(func() error {
			defer e.logger.Debug("[EngineServer] engine log spammer goroutine terminated")
			e.engineLogSpamer.Start(ctx)
			return nil
		})
	}
	base := jsonrpc.NewBaseApi(filters, stateCache, blockReader, engine, jsonrpc.NewBaseApiConfig(httpConfig))
	ethImpl := jsonrpc.NewEthAPI(base, db, eth, e.txpool, mining, jsonrpc.NewEthApiConfig(httpConfig), e.logger)
	e.witnessBuilder = jsonrpc.NewPrivateDebugAPI(base, db, eth, jsonrpc.NewDebugApiConfig(httpConfig))

	apiList := []rpc.API{
		{
			Namespace: "eth",
			Public:    true,
			Service:   jsonrpc.EthAPI(ethImpl),
			Version:   "1.0",
		},
		e.API(),
	}

	eg.Go(func() error {
		defer e.logger.Debug("[EngineServer] engine rpc server goroutine terminated")
		err := cli.StartRpcServerWithJwtAuthentication(ctx, httpConfig, apiList, listening, e.logger)
		if err != nil && !errors.Is(err, context.Canceled) {
			e.logger.Error("[EngineServer] rpc server background goroutine failed", "err", err)
		}
		return err
	})
	return eg.Wait()
}

func (e *EngineServer) checkWithdrawals(time uint64, withdrawals types.Withdrawals) error {
	if !e.config.IsShanghai(time) {
		if withdrawals != nil {
			return &rpc.InvalidParamsError{Message: "withdrawals before Shanghai"}
		}
	} else if withdrawals == nil {
		return &rpc.InvalidParamsError{Message: "missing withdrawals list"}
	}
	for i, withdrawal := range withdrawals {
		if withdrawal == nil {
			return &rpc.InvalidParamsError{Message: fmt.Sprintf("null withdrawal at index %d", i)}
		}
	}
	return nil
}

// validatePayloadAttributesPreFCU runs the request-level "wrong version of the
// structure" checks defined by engine_forkchoiceUpdatedV2's Request section.
// These are independent of fork-choice sync state and so MUST run before the
// SYNCING short-circuit, otherwise a CL that sends mismatched-version attrs
// would never see the spec-mandated -38003/-38005.
func (e *EngineServer) validatePayloadAttributesPreFCU(version clparams.StateVersion, payloadAttributes *engine_types.PayloadAttributes) error {
	timestamp := uint64(payloadAttributes.Timestamp)
	if version < clparams.DenebVersion && payloadAttributes.ParentBeaconBlockRoot != nil {
		return &engine_helpers.InvalidPayloadAttributesErr // V1/V2 attrs MUST NOT carry parentBeaconBlockRoot
	}
	if e.config.IsCancun(timestamp) && version < clparams.DenebVersion { // V1/V2 fcu at a Cancun timestamp
		return &rpc.UnsupportedForkError{Message: "Unsupported fork"}
	}
	if e.config.IsAmsterdam(timestamp) && version < clparams.GloasVersion { // V3 fcu at an Amsterdam timestamp
		return &rpc.UnsupportedForkError{Message: "Unsupported fork"}
	}
	if version >= clparams.CapellaVersion && e.checkWithdrawals(timestamp, payloadAttributes.Withdrawals) != nil {
		return &engine_helpers.InvalidPayloadAttributesErr
	}
	return nil
}

// validatePayloadAttributesPostFCU runs the checks the engine API spec defines
// under "Extend point (8)" of engine_forkchoiceUpdatedV1, which the spec gates
// on the head being VALID. They MUST run only after the SYNCING short-circuit,
// so that an unknown head is reported as SYNCING (no -38003/-38005). See the
// hive engine-cancun "Invalid PayloadAttributes, Missing BeaconRoot,
// Syncing=True" tests for the canonical scenario.
func (e *EngineServer) validatePayloadAttributesPostFCU(version clparams.StateVersion, payloadAttributes *engine_types.PayloadAttributes) error {
	timestamp := uint64(payloadAttributes.Timestamp)
	if version >= clparams.DenebVersion && payloadAttributes.ParentBeaconBlockRoot == nil {
		return &engine_helpers.InvalidPayloadAttributesErr // V3 attrs require parentBeaconBlockRoot (cancun.md point 8.1)
	}
	if !e.config.IsCancun(timestamp) && version >= clparams.DenebVersion { // V3 outside Cancun window (cancun.md point 8.2)
		return &rpc.UnsupportedForkError{Message: "Unsupported fork"}
	}
	if !e.config.IsAmsterdam(timestamp) && version >= clparams.GloasVersion { // V4 outside Amsterdam window
		return &rpc.UnsupportedForkError{Message: "Unsupported fork"}
	}
	if version >= clparams.GloasVersion && payloadAttributes.SlotNumber == nil {
		return &engine_helpers.InvalidPayloadAttributesErr // SlotNumber required for Glamsterdam (EIP-7843)
	}
	if version >= clparams.GloasVersion && payloadAttributes.TargetGasLimit == nil {
		return &engine_helpers.InvalidPayloadAttributesErr // TargetGasLimit required for V4 attrs
	}
	if version < clparams.GloasVersion && payloadAttributes.SlotNumber != nil {
		return &engine_helpers.InvalidPayloadAttributesErr // pre-V4 attrs MUST NOT carry slotNumber
	}
	if version < clparams.GloasVersion && payloadAttributes.TargetGasLimit != nil {
		return &engine_helpers.InvalidPayloadAttributesErr // pre-V4 attrs MUST NOT carry targetGasLimit
	}
	return nil
}

func (e *EngineServer) checkRequestsPresence(version clparams.StateVersion, executionRequests []hexutil.Bytes) error {
	if version < clparams.ElectraVersion {
		if executionRequests != nil {
			return &rpc.InvalidParamsError{Message: "requests in EngineAPI not supported before Prague"}
		}
	} else if executionRequests == nil {
		return &rpc.InvalidParamsError{Message: "missing requests list"}
	}

	return nil
}

var errTypedTxnAsRlpString = errors.New("typed txn marshalled as RLP string")

const payloadDecodeChunk = 64

func (e *EngineServer) decodePayloadTransactions(raw []hexutil.Bytes, gasLimit uint64, amsterdam bool) ([][]byte, []types.Transaction, *engine_types.PayloadStatus) {
	txs := make([][]byte, len(raw))
	for i, transaction := range raw {
		txs[i] = transaction
	}
	transactions := make([]types.Transaction, len(raw))
	decodeErrs := make([]error, len(raw))
	gasErrs := make([]error, len(raw))
	decode := func(i int) {
		if types.TypedTransactionMarshalledAsRlpString(raw[i]) {
			decodeErrs[i] = errTypedTxnAsRlpString
			return
		}
		if transactions[i], decodeErrs[i] = types.UnmarshalTransactionFromBinary(raw[i], false /* blobTxnsAreWrappedWithBlobs */); decodeErrs[i] != nil {
			return
		}
		limits, gasErr := protocol.TransactionGasLimits(transactions[i], amsterdam)
		if gasErr == nil && (limits.Execution > gasLimit || limits.State > gasLimit) {
			gasErr = protocol.ErrGasLimitReached
		}
		gasErrs[i] = gasErr
	}
	var next atomic.Int64
	var wg sync.WaitGroup
	for range min(runtime.GOMAXPROCS(0), (len(raw)+payloadDecodeChunk-1)/payloadDecodeChunk) {
		wg.Go(func() {
			for start := int(next.Add(payloadDecodeChunk) - payloadDecodeChunk); start < len(raw); start = int(next.Add(payloadDecodeChunk) - payloadDecodeChunk) {
				for i := start; i < min(start+payloadDecodeChunk, len(raw)); i++ {
					decode(i)
				}
			}
		})
	}
	wg.Wait()
	for i, transaction := range raw {
		if err := decodeErrs[i]; err != nil {
			if errors.Is(err, errTypedTxnAsRlpString) {
				e.logger.Warn("[NewPayload] typed txn marshalled as RLP string", "txn", common.Bytes2Hex(transaction))
			} else {
				e.logger.Warn("[NewPayload] failed to decode transactions", "err", err)
			}
			return txs, transactions, invalidPayloadStatus(err)
		}
		if gasErrs[i] != nil {
			return txs, transactions, invalidPayloadStatus(gasErrs[i])
		}
	}
	return txs, transactions, nil
}

// rejectOverGasLimitPayload answers a well-formed payload with more transactions than its gas limit allows. Like a
// blob block error, the rejection is cached before cleanup and reports the latest valid ancestor, unless the blob
// versioned hashes do not match, which the Cancun specification answers with a null latestValidHash.
func (e *EngineServer) rejectOverGasLimitPayload(ctx context.Context, req *engine_types.ExecutionPayload, blockHash common.Hash, blockNumber uint64, version clparams.StateVersion, expectedBlobHashes []common.Hash, gasLimitErr error) (*engine_types.PayloadStatus, error) {
	for _, transaction := range req.Transactions {
		if err := checkTransactionEnvelope(transaction); err != nil {
			e.logger.Warn("[NewPayload] invalid transaction encoding", "err", err)
			return invalidPayloadStatus(err), nil
		}
	}
	var hashErr error
	if version >= clparams.DenebVersion {
		var err error
		if hashErr, err = overGasLimitBlobHashesErr(req.Transactions, expectedBlobHashes); err != nil {
			return invalidPayloadStatus(err), nil
		}
	}
	defer e.chainRW.ScheduleBadBlockPurge(blockHash, blockNumber)
	if hashErr == nil {
		entry, _ := e.blockDownloader.BadHeader(blockHash)
		ancestor, lookupErr := e.blockDownloader.ValidAncestorForBadPayload(ctx, entry, req.ParentHash)
		return e.recordBadBlock(blockHash, req.ParentHash, gasLimitErr.Error(), ancestor, lookupErr)
	}
	e.blockDownloader.ReportBadHeaderWithParent(blockHash, req.ParentHash, engine_block_downloader.ValidAncestor{}, gasLimitErr.Error())
	return invalidPayloadStatus(hashErr), nil
}

// checkTransactionEnvelope checks, without allocating, the encoding of a transaction that the gas limit path does
// not decode: an empty entry, a typed transaction marshalled as an RLP string, an unknown transaction type, a
// payload that is not exactly one RLP list, or a legacy transaction without nine fields is invalid.
func checkTransactionEnvelope(transaction []byte) error {
	if len(transaction) == 0 {
		return errors.New("empty transaction")
	}
	if types.TypedTransactionMarshalledAsRlpString(transaction) {
		return errTypedTxnAsRlpString
	}
	body, legacy := transaction, transaction[0] >= 0xc0
	if !legacy {
		switch transaction[0] {
		case types.AccessListTxType, types.DynamicFeeTxType, types.BlobTxType, types.SetCodeTxType, types.FrameTxType:
		default:
			return fmt.Errorf("%w: %d", types.ErrTxTypeNotSupported, transaction[0])
		}
		body = transaction[1:]
	}
	kind, content, rest, err := rlp.Split(body)
	if err != nil {
		return fmt.Errorf("invalid transaction encoding: %w", err)
	}
	if kind != rlp.List || len(rest) != 0 {
		return errors.New("invalid transaction encoding: not a single RLP list")
	}
	if legacy {
		fields, err := rlp.CountValues(content)
		if err != nil {
			return fmt.Errorf("invalid transaction encoding: %w", err)
		}
		if fields != 9 {
			return fmt.Errorf("invalid legacy transaction: %d fields, want 9", fields)
		}
	}
	return nil
}

// overGasLimitBlobHashesErr returns misc.ErrMismatchBlobHashes when the blob versioned hashes of the transactions
// differ from expected. Only blob and frame transactions carry blob hashes, and they are decoded one at a time, so
// an oversized payload does not allocate all of its transactions. A malformed one returns an error.
func overGasLimitBlobHashesErr(raw []hexutil.Bytes, expected []common.Hash) (hashErr, err error) {
	var count int
	for _, transaction := range raw {
		if len(transaction) == 0 || (transaction[0] != types.BlobTxType && transaction[0] != types.FrameTxType) {
			continue
		}
		txn, err := types.UnmarshalTransactionFromBinary(transaction, false /* blobTxnsAreWrappedWithBlobs */)
		if err != nil {
			return nil, err
		}
		for _, h := range txn.GetBlobHashes() {
			if count < len(expected) && h != expected[count] {
				hashErr = misc.ErrMismatchBlobHashes
			}
			count++
		}
	}
	if expected != nil && count != len(expected) {
		hashErr = misc.ErrMismatchBlobHashes
	}
	return hashErr, nil
}

func invalidPayloadStatus(err error) *engine_types.PayloadStatus {
	return &engine_types.PayloadStatus{Status: engine_types.InvalidStatus, ValidationError: engine_types.NewStringifiedError(err)}
}

// newPayload validates and may execute a payload. A non-nil onValid runs for a VALID payload after the engine lock is
// released. Before it, a view of the validated state taken under the lock builds and caches the payload witness, also
// for a known VALID payload whose witness is not cached.
func (e *EngineServer) newPayload(ctx context.Context, req *engine_types.ExecutionPayload,
	expectedBlobHashes []common.Hash, parentBeaconBlockRoot *common.Hash,
	executionRequests []hexutil.Bytes, version clparams.StateVersion, allowMissingBlobHashes bool,
	onValid func(blockHash common.Hash, witness *jsonrpc.ExecutionWitnessResult),
) (answer *engine_types.PayloadStatus, _ error) {
	defer engineNewPayloadDuration.ObserveDuration(time.Now())
	defer func() { e.recordAnswer(answer) }()
	if req == nil {
		return nil, &rpc.InvalidParamsError{Message: "missing payload"}
	}
	if !e.consuming.Load() {
		return nil, errors.New("engine payload consumption is not enabled")
	}

	if e.caplin {
		e.logger.Crit(caplinEnabledLog)
		return nil, errCaplinEnabled
	}

	defer e.chainRW.BeginPayload()()

	e.engineLogSpamer.RecordRequest()
	e.logger.Trace("[NewPayload] processing new request", "blockNum", req.BlockNumber.Uint64(), "blockHash", req.BlockHash, "parentHash", req.ParentHash)
	if len(req.LogsBloom) != types.BloomByteLength {
		return nil, &rpc.InvalidParamsError{Message: fmt.Sprintf("invalid logsBloom length: %d", len(req.LogsBloom))}
	}
	var bloom types.Bloom
	copy(bloom[:], req.LogsBloom)

	var err error
	var baseFee *uint256.Int // a null baseFeePerGas stays nil and fails validation
	if req.BaseFeePerGas != nil {
		baseFee = new(uint256.Int).Set((*uint256.Int)(req.BaseFeePerGas))
	}
	header := types.Header{
		ParentHash:  req.ParentHash,
		Coinbase:    req.FeeRecipient,
		Root:        req.StateRoot,
		Bloom:       bloom,
		BaseFee:     baseFee,
		Extra:       req.ExtraData,
		Number:      *uint256.NewInt(req.BlockNumber.Uint64()),
		GasUsed:     uint64(req.GasUsed),
		GasLimit:    uint64(req.GasLimit),
		Time:        uint64(req.Timestamp),
		MixDigest:   req.PrevRandao,
		UncleHash:   empty.UncleHash,
		Difficulty:  *merge.ProofOfStakeDifficulty,
		Nonce:       merge.ProofOfStakeNonce,
		ReceiptHash: req.ReceiptsRoot,
	}

	var withdrawals types.Withdrawals
	if version >= clparams.CapellaVersion {
		withdrawals = req.Withdrawals
	}
	if err := e.checkWithdrawals(header.Time, withdrawals); err != nil {
		return nil, err
	}
	if withdrawals != nil {
		wh := types.DeriveSha(withdrawals)
		header.WithdrawalsHash = &wh
	}

	var requests types.FlatRequests
	if err := e.checkRequestsPresence(version, executionRequests); err != nil {
		return nil, err
	}
	if version >= clparams.ElectraVersion {
		requests = make(types.FlatRequests, 0)
		lastReqType := -1
		for i, r := range executionRequests {
			if len(r) <= 1 || lastReqType >= 0 && int(r[0]) <= lastReqType {
				return nil, &rpc.InvalidParamsError{Message: fmt.Sprintf("Invalid Request at index %d", i)}
			}
			lastReqType = int(r[0])
			requests = append(requests, types.FlatRequest{Type: r[0], RequestData: r[1:]})
		}
		rh := requests.Hash()
		header.RequestsHash = rh
	}

	if version <= clparams.CapellaVersion {
		if req.BlobGasUsed != nil {
			return nil, &rpc.InvalidParamsError{Message: "Unexpected pre-cancun blobGasUsed"}
		}
		if req.ExcessBlobGas != nil {
			return nil, &rpc.InvalidParamsError{Message: "Unexpected pre-cancun excessBlobGas"}
		}
	}

	if version >= clparams.DenebVersion {
		if req.BlobGasUsed == nil || req.ExcessBlobGas == nil || parentBeaconBlockRoot == nil {
			return nil, &rpc.InvalidParamsError{Message: "blobGasUsed/excessBlobGas/beaconRoot missing"}
		}
		if expectedBlobHashes == nil && !allowMissingBlobHashes {
			return nil, &rpc.InvalidParamsError{Message: "nil blob hashes array"}
		}
		header.BlobGasUsed = (*uint64)(req.BlobGasUsed)
		header.ExcessBlobGas = (*uint64)(req.ExcessBlobGas)
		header.ParentBeaconBlockRoot = parentBeaconBlockRoot
	}

	var blockAccessList *types.BlockAccessListSidecar
	var blockAccessListErr error
	// At an Amsterdam timestamp an older version is the wrong fork, so the fork
	// check below answers -38005 instead of these -32602 field checks.
	preAmsterdam := version < clparams.GloasVersion && !e.config.IsAmsterdam(header.Time)
	if preAmsterdam && req.SlotNumber != nil {
		return nil, &rpc.InvalidParamsError{Message: "unexpected slotNumber before engine_newPayloadV5"}
	}
	if preAmsterdam && req.BlockAccessList != nil && len(*req.BlockAccessList) > 0 {
		// Reject only a NON-EMPTY block access list pre-Amsterdam. An empty ("0x")
		// param must fall through rather than error here: a pre-fork block that
		// carries a bal-hash header is rejected by the ensuing block-hash mismatch,
		// and erroring on the empty param would pre-empt that expected path.
		return nil, &rpc.InvalidParamsError{Message: "unexpected blockAccessList in pre-Amsterdam payload"}
	}
	if version >= clparams.GloasVersion {
		if req.BlockAccessList == nil {
			return nil, &rpc.InvalidParamsError{Message: "blockAccessList missing"}
		}
		balBytes := *req.BlockAccessList
		blockAccessList, blockAccessListErr = types.DecodeBlockAccessListSidecarForBlock(balBytes, header.GasLimit, len(req.Transactions))
		if blockAccessListErr != nil && !errors.Is(blockAccessListErr, types.ErrInvalidBlockAccessList) {
			e.logger.Debug("[NewPayload] failed to decode blockAccessList", "err", blockAccessListErr, "raw", hex.EncodeToString(balBytes))
			return &engine_types.PayloadStatus{
				Status:          engine_types.InvalidStatus,
				ValidationError: engine_types.NewStringifiedErrorFromString(fmt.Sprintf("%v: decode failed: %v", types.ErrInvalidBlockAccessList, blockAccessListErr)),
			}, nil
		}
		var hash common.Hash
		if blockAccessListErr != nil {
			hash = crypto.Keccak256Hash(balBytes)
		} else {
			hash, err = blockAccessList.Hash()
			if err != nil {
				return nil, &rpc.InvalidParamsError{Message: fmt.Sprintf("cannot hash blockAccessList: %v", err)}
			}
		}
		header.BlockAccessListHash = &hash
		if req.SlotNumber != nil {
			slotNumber := uint64(*req.SlotNumber)
			header.SlotNumber = &slotNumber
		} else {
			return nil, &rpc.InvalidParamsError{Message: "slotNumber missing"}
		}
	}

	if (!e.config.IsCancun(header.Time) && version >= clparams.DenebVersion) ||
		(e.config.IsCancun(header.Time) && version < clparams.DenebVersion) ||
		(!e.config.IsPrague(header.Time) && version >= clparams.ElectraVersion) ||
		(e.config.IsPrague(header.Time) && version < clparams.ElectraVersion) || // osaka has no new newPayload method
		(!e.config.IsAmsterdam(header.Time) && version >= clparams.GloasVersion) ||
		(e.config.IsAmsterdam(header.Time) && version < clparams.GloasVersion) {
		return nil, &rpc.UnsupportedForkError{Message: "Unsupported fork"}
	}

	// A payload with more transactions than its gas limit allows is INVALID. Its transactions are not decoded, so
	// memory stays bounded, but the block hash and blob hash checks below still run before the latest valid
	// ancestor is reported.
	var gasLimitErr error
	minTxBlockGas := mdgas.MinTxBlockGas(e.config.IsLondon(header.Number.Uint64()), e.config.IsPrague(header.Time), e.config.IsAmsterdam(header.Time))
	if uint64(len(req.Transactions)) > header.GasLimit/minTxBlockGas {
		gasLimitErr = fmt.Errorf("%w: %d transactions use at least %d gas each", protocol.ErrGasLimitReached, len(req.Transactions), minTxBlockGas)
	}

	// If these checks fail, skip early sender recovery. Leave rejection to full block validation
	// so it can remove a copy of the block stored by a concurrent download.
	// The full header checks assume a valid parent, so check only the gas limit when the stored
	// parent is still unvalidated. L2 chains use their own header rules.
	var headerErr error
	parent := e.chainRW.GetHeaderByHash(ctx, req.ParentHash)
	if parent != nil && e.config.L2 == nil {
		if e.chainRW.IsValidated(req.ParentHash) {
			headerErr = merge.VerifyHeaderWithParent(e.config, &header, parent)
		} else {
			headerErr = misc.VerifyParentGasLimit(e.config, parent, &header)
		}
	}

	var txs [][]byte
	var transactions []types.Transaction
	var invalidTransactionStatus *engine_types.PayloadStatus
	if gasLimitErr == nil {
		txs, transactions, invalidTransactionStatus = e.decodePayloadTransactions(req.Transactions, uint64(req.GasLimit), e.config.IsAmsterdam(uint64(req.Timestamp)))
	} else {
		txs = make([][]byte, len(req.Transactions))
		for i, transaction := range req.Transactions {
			txs[i] = transaction
		}
	}

	var sendersRecovery *exec.SendersRecovery
	if headerErr == nil && invalidTransactionStatus == nil && len(transactions) > 0 {
		sendersRecovery = exec.StartSendersRecovery(ctx, types.MakeSigner(e.config, req.BlockNumber.Uint64(), uint64(req.Timestamp)), transactions)
	}
	header.TxHash = types.DeriveSha(types.BinaryTransactions(txs))

	blockHash := req.BlockHash
	if header.Hash() != blockHash {
		e.logger.Error(
			"[NewPayload] invalid block hash",
			"stated", blockHash,
			"actual", header.Hash(),
			"parentBeaconBlockRoot", parentBeaconBlockRoot,
			"requests", executionRequests,
		)
		return &engine_types.PayloadStatus{
			Status:          engine_types.InvalidStatus,
			ValidationError: engine_types.NewStringifiedErrorFromString("invalid block hash"),
		}, nil
	}
	if invalidTransactionStatus != nil {
		return invalidTransactionStatus, nil
	}
	if blockAccessListErr != nil {
		return invalidPayloadStatus(blockAccessListErr), nil
	}
	if gasLimitErr != nil {
		if blockAccessList != nil {
			if err = blockAccessList.ValidateForBlock(header.GasLimit, len(req.Transactions)); err != nil {
				return invalidPayloadStatus(err), nil
			}
		}
		return e.rejectOverGasLimitPayload(ctx, req, blockHash, header.Number.Uint64(), version, expectedBlobHashes, gasLimitErr)
	}
	if sendersRecovery != nil {
		e.executionService.AddSendersRecovery(blockHash, sendersRecovery)
	}
	if blockAccessList != nil {
		if err = blockAccessList.ValidateForBlock(header.GasLimit, len(transactions)); err != nil {
			return invalidPayloadStatus(err), nil
		}
	}

	if version >= clparams.DenebVersion {
		hashErr, blockErr := misc.ValidatePayloadBlobs(e.config, header.Time, req.BlobGasUsed.Uint64(), expectedBlobHashes, transactions)
		if blockErr != nil {
			// Cache the block error before cleanup so forkchoice and body lookups see the rejection.
			defer e.chainRW.ScheduleBadBlockPurge(blockHash, header.Number.Uint64())
			if hashErr == nil {
				entry, _ := e.blockDownloader.BadHeader(blockHash)
				ancestor, lookupErr := e.blockDownloader.ValidAncestorForBadPayload(ctx, entry, req.ParentHash)
				return e.recordBadBlock(blockHash, req.ParentHash, blockErr.Error(), ancestor, lookupErr)
			}
			e.blockDownloader.ReportBadHeaderWithParent(blockHash, req.ParentHash, engine_block_downloader.ValidAncestor{}, blockErr.Error())
		}
		if hashErr != nil {
			return invalidPayloadStatus(hashErr), nil
		}
	}

	possibleStatus, err := e.getQuickPayloadStatusIfPossible(ctx, blockHash, uint64(req.BlockNumber), header.ParentHash, parent, true, defaultReadinessWait)
	if err != nil {
		return nil, err
	}
	if possibleStatus != nil && (onValid == nil || possibleStatus.Status != engine_types.ValidStatus) {
		e.logger.Debug("[NewPayload] got quick payload status", "payloadStatus", possibleStatus)
		return possibleStatus, nil
	}

	var witness payloadWitnessJob
	var validated bool
	defer func() {
		if witness.view != nil {
			if err := witness.view(); err != nil {
				e.logger.Warn("[NewPayload] could not view the payload state", "hash", blockHash, "err", err)
			}
		}
		if validated {
			onValid(blockHash, witness.result)
		}
	}()
	e.lock.Lock()
	defer e.lock.Unlock()

	// Pass `txs` (the binary tx encodings from the CL) through as the Block's
	// binaryTransactions cache so the downstream Block.RawBody() invocation
	// inside InsertBlocks doesn't re-encode every tx
	// via rlp.EncodeToBytes. Both slices reference the same underlying
	// byte buffers from req.Transactions.
	block := types.NewBlockFromStorageWithBinaryTxs(blockHash, &header, transactions, txs, nil /* uncles */, withdrawals, blockAccessList)
	if possibleStatus != nil {
		// Decided without the lock: a forkchoice update or another payload may have changed the validated state since.
		if possibleStatus, err = e.getQuickPayloadStatusIfPossible(ctx, blockHash, uint64(req.BlockNumber), header.ParentHash, parent, true, defaultReadinessWait); err != nil {
			return nil, err
		}
		if possibleStatus != nil {
			e.logger.Debug("[NewPayload] got quick payload status", "payloadStatus", possibleStatus)
			if possibleStatus.Status != engine_types.ValidStatus {
				return possibleStatus, nil
			}
			if cached, ok := e.payloadWitnesses.Get(blockHash); ok {
				witness.result = cached
			} else {
				result, err := e.validateChain(ctx, block, &witness)
				if err != nil {
					return nil, err
				}
				possibleStatus, err = e.validatedPayloadStatus(ctx, block, result)
				if err != nil || possibleStatus.Status != engine_types.ValidStatus {
					return possibleStatus, err
				}
			}
			validated = true
			return possibleStatus, nil
		}
	}

	e.logger.Trace("[NewPayload] sending block", "height", header.Number, "hash", blockHash)
	var witnessOut *payloadWitnessJob
	if onValid != nil {
		witnessOut = &witness
	}
	payloadStatus, err := e.HandleNewPayload(ctx, "NewPayload", block, witnessOut)
	if err != nil {
		if errors.Is(err, rules.ErrInvalidBlock) {
			return invalidPayloadStatus(err), nil
		}
		return nil, err
	}
	e.logger.Trace("[NewPayload] got reply", "payloadStatus", payloadStatus)

	if payloadStatus.CriticalError != nil {
		return nil, payloadStatus.CriticalError
	}
	validated = onValid != nil && payloadStatus.Status == engine_types.ValidStatus
	return payloadStatus, nil
}

// defaultReadinessWait is how long a request waits for a busy execution module before answering
// SYNCING.
const defaultReadinessWait = 500 * time.Millisecond

// maxAttributesReadinessWait bounds the longer readiness wait used when payload attributes are
// present (see forkchoiceUpdated). A full slot is too long on chains with long slot times: it can
// exceed a consensus client's own client-side timeout for this call, which fails the request
// outright instead of getting the SYNCING answer this wait exists to produce. Chains with a
// shorter slot time are unaffected, since the wait is bounded by whichever of the two is smaller.
const maxAttributesReadinessWait = 6 * time.Second

// attributesReadinessWait returns the readiness wait forkchoiceUpdated uses when payload
// attributes are present: a full slot, capped so long-slot chains don't exceed
// maxAttributesReadinessWait.
func attributesReadinessWait(secondsPerSlot uint64) time.Duration {
	return min(time.Duration(secondsPerSlot)*time.Second, maxAttributesReadinessWait)
}

// Check if we can quickly determine the status of a newPayload or forkchoiceUpdated. For a
// newPayload, parent is the stored parent header, or nil.
func (e *EngineServer) getQuickPayloadStatusIfPossible(ctx context.Context, blockHash common.Hash, blockNumber uint64, parentHash common.Hash, parent *types.Header, newPayload bool, readinessWait time.Duration) (*engine_types.PayloadStatus, error) {
	// Determine which prefix to use for logs
	var prefix string
	if newPayload {
		prefix = "NewPayload"
	} else {
		prefix = "ForkChoiceUpdated"
	}
	if e.config.TerminalTotalDifficulty == nil {
		e.logger.Error(fmt.Sprintf("[%s] not a proof-of-stake chain", prefix))
		return nil, errors.New("not a proof-of-stake chain")
	}

	var header *types.Header
	if newPayload {
		// The payload's number is bound to its verified hash. A hash-only lookup of a block that
		// is not stored yet searches every header snapshot file before it misses.
		header = e.chainRW.GetHeader(ctx, blockHash, blockNumber)
	} else {
		header = e.chainRW.GetHeaderByHash(ctx, blockHash)
		if header != nil {
			parentHash = header.ParentHash
		}
	}

	var td *uint256.Int
	if newPayload {
		td = e.chainRW.GetTd(ctx, parentHash, blockNumber-1)
	} else {
		td = e.chainRW.GetTd(ctx, blockHash, blockNumber)
	}

	if td != nil && td.Cmp(e.config.TerminalTotalDifficulty) < 0 {
		e.logger.Warn(fmt.Sprintf("[%s] Beacon Chain request before TTD", prefix), "hash", blockHash)
		return &engine_types.PayloadStatus{Status: engine_types.InvalidStatus, LatestValidHash: &common.Hash{}, ValidationError: engine_types.NewStringifiedErrorFromString("Beacon Chain request before TTD")}, nil
	}

	var knownValid bool
	if newPayload && header != nil {
		var err error
		knownValid, err = e.chainRW.IsKnownValid(ctx, blockHash)
		if err != nil {
			return nil, err
		}
	}

	if newPayload && parent != nil && blockNumber != parent.Number.Uint64()+1 {
		e.logger.Warn(fmt.Sprintf("[%s] Invalid block number", prefix), "headerNumber", blockNumber, "parentNumber", parent.Number.Uint64())
		entry, _ := e.blockDownloader.BadHeader(blockHash)
		ancestor, lookupErr := e.blockDownloader.ValidAncestorForBadPayload(ctx, entry, parentHash)
		return e.recordBadBlock(blockHash, parentHash, "invalid block number", ancestor, lookupErr)
	}
	if err := e.checkCachedRejection(prefix, blockHash, parentHash, newPayload); err != nil {
		return e.payloadStatusFromError(ctx, blockHash, parentHash, err)
	}

	// Only newPayload can return VALID here. A pending commit can still change the stored
	// forkchoice, so forkchoice updates must go through the execution module's serialized path.
	if newPayload {
		// A validated non-canonical payload is answered before InsertBlocks,
		// whose ClearWithUnwind would drop the executed state FCU merges.
		if knownValid {
			return &engine_types.PayloadStatus{Status: engine_types.ValidStatus, LatestValidHash: &blockHash}, nil
		}
		if shouldWait, _ := waitForResponse(ctx, 50*time.Millisecond, func() (bool, error) {
			if parent == nil {
				parent = e.chainRW.GetHeaderByHash(ctx, parentHash)
			}
			return parent == nil && e.blockDownloader.Status() == engine_block_downloader.Syncing, nil
		}); shouldWait {
			e.logger.Debug(fmt.Sprintf("[%s] Downloading some other PoS blocks", prefix), "hash", blockHash)
			return &engine_types.PayloadStatus{Status: engine_types.SyncingStatus}, nil
		}
	} else {
		if shouldWait, _ := waitForResponse(ctx, 50*time.Millisecond, func() (bool, error) {
			return header == nil && e.blockDownloader.Status() == engine_block_downloader.Syncing, nil
		}); shouldWait {
			e.logger.Debug(fmt.Sprintf("[%s] Downloading some other PoS stuff", prefix), "hash", blockHash)
			return &engine_types.PayloadStatus{Status: engine_types.SyncingStatus}, nil
		}
	}
	// Ready can block on snapshot readiness; bounding its context keeps each call inside the budget.
	readyCtx, cancelReady := context.WithTimeout(ctx, readinessWait)
	defer cancelReady()
	waitingForExecutionReady, err := waitForResponse(readyCtx, readinessWait, func() (bool, error) {
		isReady, err := e.chainRW.Ready(readyCtx)
		return !isReady, err
	})
	if err != nil {
		return nil, err
	}
	if waitingForExecutionReady {
		return &engine_types.PayloadStatus{Status: engine_types.SyncingStatus}, nil
	}

	return nil, nil
}

type cachedBlockRejection struct {
	entry              engine_block_downloader.BadHeaderEntry
	fallbackParentHash common.Hash
	reason             string
}

func (r *cachedBlockRejection) Error() string { return r.reason }

// checkCachedRejection takes a copy of the cache entry. When called during insertion,
// the caller can resolve latestValidHash after releasing the execution semaphore.
func (e *EngineServer) checkCachedRejection(prefix string, blockHash, parentHash common.Hash, checkParent bool) error {
	entry, bad := e.blockDownloader.BadHeader(blockHash)
	var fallbackParentHash common.Hash
	reason := entry.ValidationErr
	if bad {
		// Only the block's own entry can use its payload to fill in a missing parent.
		fallbackParentHash = parentHash
		e.logger.Warn(fmt.Sprintf("[%s] Previously known bad block", prefix), "hash", blockHash)
	} else if checkParent {
		entry, bad = e.blockDownloader.BadHeader(parentHash)
		if bad {
			reason = ancestorRejected(parentHash, entry.ValidationErr)
			e.logger.Warn(fmt.Sprintf("[%s] Previously known bad block", prefix), "hash", blockHash, "parentHash", parentHash)
		}
	}
	if !bad {
		return nil
	}
	if reason == "" {
		// Callers use the rejection reason to classify the failure. Validate again to recover it.
		e.logger.Debug(fmt.Sprintf("[%s] bad-block cache hit has empty validation error; re-validating to re-derive category", prefix), "hash", blockHash)
		return nil
	}
	return &cachedBlockRejection{entry: entry, fallbackParentHash: fallbackParentHash, reason: reason}
}

func (e *EngineServer) payloadStatusFromError(ctx context.Context, hash, parent common.Hash, err error) (*engine_types.PayloadStatus, error) {
	if rejection, ok := errors.AsType[*cachedBlockRejection](err); ok {
		ancestor, lookupErr := e.blockDownloader.ValidAncestorForBadPayload(ctx, rejection.entry, rejection.fallbackParentHash)
		return e.recordBadBlock(hash, parent, rejection.reason, ancestor, lookupErr)
	}
	if errors.Is(err, types.ErrBlockExceedsMaxRlpSize) || errors.Is(err, types.ErrInvalidBlockAccessList) {
		return invalidPayloadStatus(err), nil
	}
	return nil, err
}

// EngineGetPayload retrieves previously assembled payload (Validators only)
func (e *EngineServer) getPayload(ctx context.Context, payloadId uint64, version clparams.StateVersion) (*engine_types.GetPayloadResponse, error) {
	if e.caplin {
		e.logger.Crit("[NewPayload] caplin is enabled")
		return nil, errCaplinEnabled
	}
	e.engineLogSpamer.RecordRequest()

	if !e.proposing {
		return nil, errors.New("execution layer not running as a proposer. enable proposer by taking out the --proposer.disable flag on startup")
	}

	if e.config.TerminalTotalDifficulty == nil {
		return nil, errors.New("not a proof-of-stake chain")
	}

	e.logger.Debug("[GetPayload] acquiring lock")
	e.lock.Lock()
	defer e.lock.Unlock()
	e.logger.Debug("[GetPayload] lock acquired")
	var assembled execmodule.AssembledBlockResult
	var err error

	execBusy, err := waitForResponse(ctx, time.Duration(e.config.SecondsPerSlot())*time.Second, func() (bool, error) {
		assembled, err = e.executionService.GetAssembledBlock(ctx, payloadId)
		if err != nil {
			return false, err
		}
		return assembled.Busy, nil
	})
	if err != nil {
		return nil, err
	}
	if execBusy {
		e.logger.Warn("Cannot build payload, execution is busy", "payloadId", payloadId)
		return nil, &engine_helpers.UnknownPayloadErr
	}
	if assembled.Block == nil {
		e.logger.Warn("Payload not stored", "payloadId", payloadId)
		return nil, &engine_helpers.UnknownPayloadErr
	}

	br := assembled.Block
	block := br.Block
	header := block.Header()

	if header == nil {
		e.logger.Warn("Payload build failed (nil header)", "payloadId", payloadId)
		return nil, &engine_helpers.UnknownPayloadErr
	}

	ts := header.Time
	// Unlike later forks, Shanghai does not require an exact version match:
	// engine_getPayloadV2 serves both Paris and Shanghai payloads.
	if (e.config.IsShanghai(ts) && version < clparams.CapellaVersion) ||
		(!e.config.IsCancun(ts) && version >= clparams.DenebVersion) ||
		(e.config.IsCancun(ts) && version < clparams.DenebVersion) ||
		(!e.config.IsPrague(ts) && version >= clparams.ElectraVersion) ||
		(e.config.IsPrague(ts) && version < clparams.ElectraVersion) ||
		(!e.config.IsOsaka(ts) && version >= clparams.FuluVersion) ||
		(e.config.IsOsaka(ts) && version < clparams.FuluVersion) ||
		(!e.config.IsAmsterdam(ts) && version >= clparams.GloasVersion) ||
		(e.config.IsAmsterdam(ts) && version < clparams.GloasVersion) {
		return nil, &rpc.UnsupportedForkError{Message: "Unsupported fork"}
	}

	payload, err := assembledBlockToPayloadResponse(br, assembled.BlockValue, version)
	if err != nil {
		return nil, err
	}

	if version >= clparams.DenebVersion {
		proofsPerBlob := 1
		if version >= clparams.FuluVersion {
			proofsPerBlob = int(params.CellsPerExtBlob)
		}
		if len(payload.BlobsBundle.Commitments) != len(payload.BlobsBundle.Blobs) || len(payload.BlobsBundle.Proofs) != len(payload.BlobsBundle.Blobs)*proofsPerBlob {
			return nil, fmt.Errorf("built invalid blobsBundle len(blobs)=%d len(commitments)=%d len(proofs)=%d", len(payload.BlobsBundle.Blobs), len(payload.BlobsBundle.Commitments), len(payload.BlobsBundle.Proofs))
		}
	}
	return payload, nil
}

// engineForkChoiceUpdated either states new block head or request the assembling of a new block
func (e *EngineServer) forkchoiceUpdated(ctx context.Context, forkchoiceState *engine_types.ForkChoiceState, payloadAttributes *engine_types.PayloadAttributes, version clparams.StateVersion,
) (response *engine_types.ForkChoiceUpdatedResponse, _ error) {
	defer engineForkchoiceUpdatedDuration.ObserveDuration(time.Now())
	defer func() {
		if response != nil {
			e.recordAnswer(response.PayloadStatus)
		}
	}()
	if forkchoiceState == nil {
		return nil, &rpc.InvalidParamsError{Message: "missing forkchoiceState"}
	}
	if !e.consuming.Load() {
		return nil, errors.New("engine payload consumption is not enabled")
	}

	if e.caplin {
		e.logger.Crit("[NewPayload] caplin is enabled")
		return nil, errCaplinEnabled
	}

	e.engineLogSpamer.RecordRequest()
	newReqLogInfoArgs := []any{"head", forkchoiceState.HeadHash}
	if payloadAttributes != nil {
		newReqLogInfoArgs = append(newReqLogInfoArgs, "parentBeaconBlockRoot", payloadAttributes.ParentBeaconBlockRoot)
	}

	e.logger.Debug("[ForkChoiceUpdated] processing new request", newReqLogInfoArgs...)
	readinessWait := defaultReadinessWait
	if payloadAttributes != nil {
		// The module may still be committing or pruning after an earlier VALID response.
		// A SYNCING response has no payload ID, so allow a longer readiness wait for builds.
		readinessWait = attributesReadinessWait(e.config.SecondsPerSlot())
	}
	status, err := e.getQuickPayloadStatusIfPossible(ctx, forkchoiceState.HeadHash, 0, common.Hash{}, nil, false, readinessWait)
	if err != nil {
		return nil, err
	}
	e.lock.Lock()
	defer e.lock.Unlock()

	if status == nil {
		fcuStart := time.Now()
		e.logger.Debug("[ForkChoiceUpdated] calling HandleForkChoice", "head", forkchoiceState.HeadHash)
		status, err = e.HandleForkChoice(ctx, "ForkChoiceUpdated", forkchoiceState)
		e.logger.Debug("[ForkChoiceUpdated] HandleForkChoice done", "elapsed", time.Since(fcuStart))
		if err != nil {
			if errors.Is(err, rules.ErrInvalidBlock) {
				return &engine_types.ForkChoiceUpdatedResponse{PayloadStatus: invalidPayloadStatus(err)}, nil
			}
			return nil, err
		}
		e.logger.Debug("[ForkChoiceUpdated] HandleForkChoice done", "status", status.Status)

		if status.CriticalError != nil {
			return nil, status.CriticalError
		}
	} else {
		e.logger.Debug("[ForkChoiceUpdated] got quick payload status", "status", status.Status)
	}

	// engine_forkchoiceUpdatedV2's Request section makes the "wrong version of
	// structure" rule independent of fork-choice sync state, so run those
	// checks before the SYNCING short-circuit below. The remaining attribute
	// checks live under "Extend point (8)" of engine_forkchoiceUpdatedV1,
	// which the spec gates on the head being VALID — those run after the
	// short-circuit so a SYNCING head is not turned into -38003/-38005.
	if payloadAttributes != nil {
		if err := e.validatePayloadAttributesPreFCU(version, payloadAttributes); err != nil {
			return nil, err
		}
	}

	// No need for payload building
	if payloadAttributes == nil || status.Status != engine_types.ValidStatus {
		return &engine_types.ForkChoiceUpdatedResponse{PayloadStatus: status}, nil
	}

	if err := e.validatePayloadAttributesPostFCU(version, payloadAttributes); err != nil {
		return nil, err
	}

	timestamp := uint64(payloadAttributes.Timestamp)

	if !e.proposing {
		return nil, errors.New("execution layer not running as a proposer. enable proposer by taking out the --proposer.disable flag on startup")
	}

	headHeader := e.chainRW.GetHeaderByHash(ctx, forkchoiceState.HeadHash)
	if headHeader == nil && e.filters != nil {
		if sd := e.filters.LatestSD(); sd != nil {
			if overlay := sd.BlockOverlay(); overlay != nil {
				headHeader, _ = rawdb.ReadHeaderByHash(overlay, forkchoiceState.HeadHash)
			}
		}
	}
	if headHeader == nil {
		return nil, fmt.Errorf("head header not found for hash %x", forkchoiceState.HeadHash)
	}

	if headHeader.Time >= timestamp {
		e.logger.Debug("[ForkChoiceUpdated] payload time lte head time", "head", headHeader.Time, "payload", timestamp)
		return nil, &engine_helpers.InvalidPayloadAttributesErr
	}

	assembleParams := &builder.Parameters{
		ParentHash:            forkchoiceState.HeadHash,
		Timestamp:             timestamp,
		PrevRandao:            payloadAttributes.PrevRandao,
		SuggestedFeeRecipient: payloadAttributes.SuggestedFeeRecipient,
	}

	if version >= clparams.CapellaVersion {
		assembleParams.Withdrawals = payloadAttributes.Withdrawals
	}

	if version >= clparams.DenebVersion {
		assembleParams.ParentBeaconBlockRoot = payloadAttributes.ParentBeaconBlockRoot
	}

	if version >= clparams.GloasVersion {
		assembleParams.SlotNumber = (*uint64)(payloadAttributes.SlotNumber)
		assembleParams.TargetGasLimit = (*uint64)(payloadAttributes.TargetGasLimit)
	}

	var assembled execmodule.AssembleBlockResult
	// Wait for the execution service to be ready to assemble a block. Wait a full slot duration (12 seconds) to ensure that the execution service is not busy.
	// Blocks are important and 0.5 seconds is not enough to wait for the execution service to be ready.
	execBusy, err := waitForResponse(ctx, time.Duration(e.config.SecondsPerSlot())*time.Second, func() (bool, error) {
		assembled, err = e.executionService.AssembleBlock(ctx, assembleParams)
		if err != nil {
			return false, err
		}
		return assembled.Busy, nil
	})
	if err != nil {
		return nil, err
	}
	if execBusy {
		e.logger.Warn("[ForkChoiceUpdated] Execution Service busy, could not fulfil Assemble Block request", "parentHash", forkchoiceState.HeadHash)
		return &engine_types.ForkChoiceUpdatedResponse{PayloadStatus: &engine_types.PayloadStatus{Status: engine_types.SyncingStatus}, PayloadId: nil}, nil
	}
	return &engine_types.ForkChoiceUpdatedResponse{
		PayloadStatus: &engine_types.PayloadStatus{
			Status:          engine_types.ValidStatus,
			LatestValidHash: &forkchoiceState.HeadHash,
		},
		PayloadId: engine_types.ConvertPayloadId(assembled.PayloadID),
	}, nil
}

func (e *EngineServer) getPayloadBodiesByHash(ctx context.Context, request []common.Hash) ([]*engine_types.ExecutionPayloadBody, error) {
	if len(request) > 1024 {
		return nil, &engine_helpers.TooLargeRequestErr
	}
	e.engineLogSpamer.RecordRequest()

	bodies, err := e.chainRW.GetBodiesByHashes(ctx, request)
	if err != nil {
		return nil, err
	}

	resp := make([]*engine_types.ExecutionPayloadBody, len(bodies))
	for i, body := range bodies {
		if !e.isKnownBadBlock(request[i]) {
			resp[i] = extractPayloadBodyFromBody(body)
		}
	}
	return resp, nil
}

func (e *EngineServer) isKnownBadBlock(hash common.Hash) bool {
	_, bad := e.blockDownloader.BadHeader(hash)
	return bad
}

func extractPayloadBodyFromBody(body *types.RawBody) *engine_types.ExecutionPayloadBody {
	if body == nil {
		return nil
	}

	bdTxs := make([]hexutil.Bytes, len(body.Transactions))
	for idx := range body.Transactions {
		bdTxs[idx] = body.Transactions[idx]
	}

	ret := &engine_types.ExecutionPayloadBody{Transactions: bdTxs, Withdrawals: body.Withdrawals}
	return ret
}

func (e *EngineServer) getPayloadBodiesByRange(ctx context.Context, start, count uint64) ([]*engine_types.ExecutionPayloadBody, error) {
	if start == 0 || count == 0 {
		return nil, &rpc.InvalidParamsError{Message: fmt.Sprintf("invalid start or count, start: %v count: %v", start, count)}
	}
	if count > 1024 {
		return nil, &engine_helpers.TooLargeRequestErr
	}
	bodies, err := e.chainRW.GetBodiesByRange(ctx, start, count)
	if err != nil {
		return nil, err
	}

	resp := make([]*engine_types.ExecutionPayloadBody, len(bodies))
	for idx, body := range bodies {
		resp[idx] = extractPayloadBodyFromBody(body)
	}
	return resp, nil
}

func compareCapabilities(from []string, to []string) []string {
	result := make([]string, 0)
	for _, f := range from {
		if !slices.Contains(to, f) {
			result = append(result, f)
		}
	}

	return result
}

func (e *EngineServer) HandleNewPayload(
	ctx context.Context,
	logPrefix string,
	block *types.Block,
	witness *payloadWitnessJob,
) (*engine_types.PayloadStatus, error) {
	e.engineLogSpamer.RecordRequest()

	header := block.Header()
	headerNumber := header.Number.Uint64()
	headerHash := block.Hash()

	if e.logger.Enabled(ctx, log.LvlTrace) {
		e.logger.Trace(fmt.Sprintf("[%s] Handling new payload", logPrefix), "height", headerNumber, "hash", headerHash)
	}

	if headerNumber == 0 {
		return nil, errors.New("new payload cannot be used for genesis")
	}

	currentHeader := e.chainRW.CurrentHeader(ctx)
	var currentHeadNumber *uint64
	if currentHeader != nil {
		currentHeadNumber = new(uint64)
		*currentHeadNumber = currentHeader.Number.Uint64()
	}
	parent := e.chainRW.GetHeader(ctx, header.ParentHash, headerNumber-1)
	checkRejection := func() error {
		return e.checkCachedRejection(logPrefix, headerHash, header.ParentHash, true)
	}
	if parent == nil {
		if err := checkRejection(); err != nil {
			return e.payloadStatusFromError(ctx, headerHash, header.ParentHash, err)
		}
		e.logger.Debug(fmt.Sprintf("[%s] New payload: need to download parent", logPrefix), "height", headerNumber, "hash", headerHash, "parentHash", header.ParentHash)
		if e.test {
			return &engine_types.PayloadStatus{Status: engine_types.SyncingStatus}, nil
		}

		if !e.blockDownloader.StartDownloading(header.ParentHash, block, engine_block_downloader.NewPayloadTrigger) {
			return &engine_types.PayloadStatus{Status: engine_types.SyncingStatus}, nil
		}

		if currentHeadNumber != nil {
			// wait for the slot duration for full download
			waitTime := time.Duration(e.config.SecondsPerSlot()) * time.Second
			// We try waiting until we finish downloading the PoS blocks if the distance from the head is enough,
			// so that we will perform full validation.
			var respondSyncing bool
			if _, _ = waitForResponse(ctx, waitTime, func() (bool, error) {
				status := e.blockDownloader.Status()
				respondSyncing = status != engine_block_downloader.Synced
				// no point in waiting if the downloader is no longer syncing (e.g. it's dropped the download request)
				return status == engine_block_downloader.Syncing, nil
			}); respondSyncing {
				return &engine_types.PayloadStatus{Status: engine_types.SyncingStatus}, nil
			}
			result, err := e.validateChain(ctx, block, witness)
			if err != nil {
				missingBlkHash, isMissingChainErr := execmodule.GetBlockHashFromMissingSegmentError(err)
				if isMissingChainErr {
					e.logger.Debug(fmt.Sprintf("[%s] New payload: need to download missing segment", logPrefix), "height", headerNumber, "hash", headerHash, "missingBlkHash", missingBlkHash)
					if e.test {
						return &engine_types.PayloadStatus{Status: engine_types.SyncingStatus}, nil
					}
					if e.blockDownloader.StartDownloading(missingBlkHash, block, engine_block_downloader.SegmentRecoveryTrigger) {
						e.logger.Warn(fmt.Sprintf("[%s] New payload: need to recover missing segment", logPrefix), "height", headerNumber, "hash", headerHash, "missingBlkHash", missingBlkHash)
					}
					return &engine_types.PayloadStatus{Status: engine_types.SyncingStatus}, nil
				}
				return nil, err
			}

			if result.ValidationStatus == execmodule.ExecutionStatusBusy || result.ValidationStatus == execmodule.ExecutionStatusTooFarAway {
				e.logger.Debug(fmt.Sprintf("[%s] New payload: Client is still syncing", logPrefix))
				return &engine_types.PayloadStatus{Status: engine_types.SyncingStatus}, nil
			} else {
				return e.validatedPayloadStatus(ctx, block, result)
			}
		} else {
			return &engine_types.PayloadStatus{Status: engine_types.SyncingStatus}, nil
		}
	}

	if err := e.chainRW.InsertBlockWithCheck(ctx, block, checkRejection); err != nil {
		return e.payloadStatusFromError(ctx, headerHash, header.ParentHash, err)
	}

	if math.AbsoluteDifference(*currentHeadNumber, headerNumber) >= e.maxReorgDepth {
		return &engine_types.PayloadStatus{Status: engine_types.AcceptedStatus}, nil
	}

	e.logger.Trace(fmt.Sprintf("[%s] New payload begin verification", logPrefix))
	result, err := e.validateChain(ctx, block, witness)
	e.logger.Trace(fmt.Sprintf("[%s] New payload verification ended", logPrefix), "status", result.ValidationStatus.String(), "err", err)
	if err != nil {
		missingBlkHash, isMissingChainErr := execmodule.GetBlockHashFromMissingSegmentError(err)
		if isMissingChainErr {
			e.logger.Debug(fmt.Sprintf("[%s] New payload: need to download missing segment", logPrefix), "height", headerNumber, "hash", headerHash, "missingBlkHash", missingBlkHash)
			if e.test {
				return &engine_types.PayloadStatus{Status: engine_types.SyncingStatus}, nil
			}
			if e.blockDownloader.StartDownloading(missingBlkHash, block, engine_block_downloader.SegmentRecoveryTrigger) {
				e.logger.Warn(fmt.Sprintf("[%s] New payload: need to recover missing segment", logPrefix), "height", headerNumber, "hash", headerHash, "missingBlkHash", missingBlkHash)
			}
			return &engine_types.PayloadStatus{Status: engine_types.SyncingStatus}, nil
		}
		return nil, err
	}

	return e.validatedPayloadStatus(ctx, block, result)
}

// payloadWitnessJob carries the witness of a VALID payload out of the engine lock.
type payloadWitnessJob struct {
	view   func() error // builds result from a copy of the validated state, after the locks are released
	result *jsonrpc.ExecutionWitnessResult
}

// validateChain validates block. With a non-nil witness, a VALID block also gets the view that builds its witness.
func (e *EngineServer) validateChain(ctx context.Context, block *types.Block, witness *payloadWitnessJob) (execmodule.ValidationResult, error) {
	if witness == nil {
		return e.executionService.ValidateChain(ctx, block)
	}
	blockHash := block.Hash()
	result, view, err := e.executionService.ValidateChainAndView(ctx, block, defaultReadinessWait, func(blockTx kv.TemporalTx, parentState kv.TemporalGetter) error {
		result, err := e.payloadWitnesses.BuildPayloadWitness(ctx, blockHash, func(ctx context.Context) (*jsonrpc.ExecutionWitnessResult, error) {
			return e.witnessBuilder.ValidatedBlockWitness(ctx, blockTx, parentState, blockHash)
		})
		if err != nil {
			e.logger.Warn("[NewPayload] could not build the payload witness", "hash", blockHash, "err", err)
			return nil
		}
		witness.result = result
		return nil
	})
	witness.view = view
	return result, err
}

func (e *EngineServer) validatedPayloadStatus(ctx context.Context, block *types.Block, result execmodule.ValidationResult) (*engine_types.PayloadStatus, error) {
	if result.ValidationStatus == execmodule.ExecutionStatusBadBlock {
		ancestor, lookupErr := e.blockDownloader.ResolveValidAncestor(ctx, result.LatestValidHash)
		return e.recordBadBlock(block.Hash(), block.ParentHash(), result.ValidationError, ancestor, lookupErr)
	}

	resp := &engine_types.PayloadStatus{Status: convertGrpcStatusToEngineStatus(result.ValidationStatus)}
	if resp.Status == engine_types.ValidStatus {
		resp.LatestValidHash = new(result.LatestValidHash)
	}
	if result.ValidationError != "" {
		resp.ValidationError = engine_types.NewStringifiedErrorFromString(result.ValidationError)
	}

	return resp, nil
}

func (e *EngineServer) recordBadBlock(hash, parent common.Hash, reason string, ancestor engine_block_downloader.ValidAncestor, lookupErr error) (*engine_types.PayloadStatus, error) {
	// Cache the rejection even if the ancestor lookup fails. Body lookups by hash
	// use the cache to report rejected bodies as missing.
	latestValidHash := e.blockDownloader.ReportBadHeaderWithParent(hash, parent, ancestor, reason)
	if lookupErr != nil {
		return nil, lookupErr
	}
	status := &engine_types.PayloadStatus{Status: engine_types.InvalidStatus, LatestValidHash: latestValidHash}
	if reason != "" {
		status.ValidationError = engine_types.NewStringifiedErrorFromString(reason)
	}
	return status, nil
}

// ancestorRejected is the validation error of a block whose ancestor is in the bad-block cache.
func ancestorRejected(ancestor common.Hash, ancestorErr string) string {
	if ancestorErr == "" {
		return ""
	}
	return fmt.Sprintf("ancestor %s rejected: %s", ancestor, ancestorErr)
}

func convertGrpcStatusToEngineStatus(status execmodule.ExecutionStatus) engine_types.EngineStatus {
	switch status {
	case execmodule.ExecutionStatusSuccess:
		return engine_types.ValidStatus
	case execmodule.ExecutionStatusMissingSegment:
		return engine_types.AcceptedStatus
	case execmodule.ExecutionStatusTooFarAway:
		return engine_types.SyncingStatus
	case execmodule.ExecutionStatusBadBlock:
		return engine_types.InvalidStatus
	case execmodule.ExecutionStatusBusy:
		return engine_types.SyncingStatus
	}
	panic(fmt.Sprintf("unhandled execution status: %d", status))
}

// assembledBlockToPayloadResponse converts a native assembled block to an engine-API payload response.
func assembledBlockToPayloadResponse(br *types.BlockWithReceipts, blockValue *uint256.Int, version clparams.StateVersion) (*engine_types.GetPayloadResponse, error) {
	block := br.Block
	ep, err := engine_types.ExecutionPayloadFromBlock(block)
	if err != nil {
		return nil, err
	}

	blobsBundle, err := engine_types.BlobsBundleFromTransactions(block.Transactions())
	if err != nil {
		return nil, err
	}

	var executionRequests []hexutil.Bytes
	if version >= clparams.ElectraVersion {
		if br.Requests == nil {
			return nil, errors.New("missing execution requests for Electra+ payload")
		}
		executionRequests = make([]hexutil.Bytes, 0, len(br.Requests))
		for _, r := range br.Requests {
			executionRequests = append(executionRequests, r.Encode())
		}
	}

	return &engine_types.GetPayloadResponse{
		ExecutionPayload:  ep,
		BlockValue:        (*hexutil.U256)(blockValue),
		BlobsBundle:       blobsBundle,
		ExecutionRequests: executionRequests,
	}, nil
}

func (e *EngineServer) HandleForkChoice(
	ctx context.Context,
	logPrefix string,
	forkChoice *engine_types.ForkChoiceState,
) (*engine_types.PayloadStatus, error) {
	e.engineLogSpamer.RecordRequest()

	headerHash := forkChoice.HeadHash

	e.logger.Debug(fmt.Sprintf("[%s] Handling fork choice", logPrefix), "headerHash", headerHash)
	headerNumber, err := e.chainRW.HeaderNumber(ctx, headerHash)
	if err != nil {
		return nil, err
	}

	// We do not have header, download.
	if headerNumber == nil {
		e.logger.Debug(fmt.Sprintf("[%s] Fork choice: need to download header with hash %x", logPrefix, headerHash))
		if !e.test {
			e.blockDownloader.StartDownloading(headerHash, nil, engine_block_downloader.FcuTrigger)
		}
		return &engine_types.PayloadStatus{Status: engine_types.SyncingStatus}, nil
	}

	// Header itself may already be in the snapshots, if CL starts off at much earlier state than Erigon
	header := e.chainRW.GetHeader(ctx, headerHash, *headerNumber)
	if header == nil {
		e.logger.Debug(fmt.Sprintf("[%s] Fork choice: need to download header with hash %x", logPrefix, headerHash))
		if !e.test {
			e.blockDownloader.StartDownloading(headerHash, nil, engine_block_downloader.FcuTrigger)
		}

		return &engine_types.PayloadStatus{Status: engine_types.SyncingStatus}, nil
	}

	// Call forkchoice here
	result, err := e.chainRW.UpdateForkChoiceResult(ctx, forkChoice.HeadHash, forkChoice.SafeBlockHash, forkChoice.FinalizedBlockHash, e.blockDownloader.RecordRejectedHeaders)
	if err != nil {
		return nil, err
	}
	status := result.Status
	if status == execmodule.ExecutionStatusInvalidForkchoice {
		return nil, &engine_helpers.InvalidForkchoiceStateErr
	}
	if status == execmodule.ExecutionStatusReorgTooDeep {
		return nil, &engine_helpers.ReorgTooDeepErr
	}
	if status == execmodule.ExecutionStatusMissingSegment && result.MissingHash != (common.Hash{}) {
		if entry, bad := e.blockDownloader.BadHeader(result.MissingHash); bad {
			ancestor, lookupErr := e.blockDownloader.ValidAncestorForBadPayload(ctx, entry, common.Hash{})
			ancestor.BadAncestorHash = result.MissingHash
			return e.recordBadBlock(headerHash, header.ParentHash, ancestorRejected(result.MissingHash, entry.ValidationErr), ancestor, lookupErr)
		}
		if !e.test && e.blockDownloader.StartDownloading(result.MissingHash, nil, engine_block_downloader.FcuTrigger) {
			e.logger.Warn(fmt.Sprintf("[%s] Fork choice: need to recover missing segment", logPrefix), "headerHash", headerHash, "missingHash", result.MissingHash)
		}
	}
	// engine_forkchoiceUpdated restricts payload statuses to VALID, INVALID, and SYNCING — never ACCEPTED.
	if status == execmodule.ExecutionStatusBusy ||
		status == execmodule.ExecutionStatusMissingSegment ||
		status == execmodule.ExecutionStatusTooFarAway {
		return &engine_types.PayloadStatus{Status: engine_types.SyncingStatus}, nil
	}
	latestValidHash := &result.LatestValidHash
	if status == execmodule.ExecutionStatusBadBlock {
		latestValidHash, err = e.blockDownloader.ReportForkChoiceRejection(ctx, result, headerHash, header.ParentHash)
		if err != nil {
			return nil, err
		}
	}
	payloadStatus := &engine_types.PayloadStatus{
		Status:          convertGrpcStatusToEngineStatus(status),
		LatestValidHash: latestValidHash,
	}

	if result.ValidationError != "" {
		payloadStatus.ValidationError = engine_types.NewStringifiedErrorFromString(result.ValidationError)
	}
	return payloadStatus, nil
}

func (e *EngineServer) recordAnswer(answer *engine_types.PayloadStatus) {
	if answer == nil {
		return
	}
	switch answer.Status {
	case engine_types.SyncingStatus:
		e.lastAnswerSyncing.Store(true)
	case engine_types.ValidStatus:
		e.lastAnswerSyncing.Store(false)
	}
}

func (e *EngineServer) syncing() bool {
	return e.lastAnswerSyncing.Load() ||
		(e.blockDownloader != nil && e.blockDownloader.Status() == engine_block_downloader.Syncing)
}

func (e *EngineServer) SetConsuming(consuming bool) {
	e.consuming.Store(consuming)
}

func blobCellIndices(cellMask []byte) []int {
	cellIndices := make([]int, 0, goethkzg.CellsPerExtBlob)
	for cellIndex := range goethkzg.CellsPerExtBlob {
		if cellMask[cellIndex/8]&(1<<(cellIndex%8)) != 0 {
			cellIndices = append(cellIndices, cellIndex)
		}
	}
	return cellIndices
}

func (e *EngineServer) getBlobs(ctx context.Context, blobHashes []common.Hash, version clparams.StateVersion, cellMask hexutil.Bytes) (any, error) {
	if len(blobHashes) > maxGetBlobHashes {
		return nil, &engine_helpers.TooLargeRequestErr
	}
	if version == clparams.GloasVersion && len(cellMask) != goethkzg.CellsPerExtBlob/8 {
		return nil, &rpc.InvalidParamsError{Message: "indices_bitarray must be 16 bytes"}
	}
	// Since engine_getBlobsV2 the answer MUST be null if syncing or otherwise unable to serve blob pool data.
	if version != clparams.DenebVersion && (e.blobGetter == nil || e.syncing()) {
		return nil, nil
	}
	if e.blobGetter == nil {
		return nil, txpool.ErrPoolDisabled
	}
	bundles := e.blobGetter.GetBlobs(blobHashes)
	logLine := []string{}

	if len(blobHashes) != len(bundles) {
		log.Warn("[GetBlobs] txpool returned unexpected number of blobs and proofs in response, returning nil blobs list")
		return nil, nil
	}

	switch version {
	case clparams.GloasVersion:
		cellIndices := blobCellIndices(cellMask)
		ret := make([]*engine_types.BlobCellsAndProofsV1, len(blobHashes))
		for i, bundle := range bundles {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if len(bundle.Blob) != len(goethkzg.Blob{}) || len(bundle.Proofs) != goethkzg.CellsPerExtBlob {
				continue
			}
			ret[i] = &engine_types.BlobCellsAndProofsV1{
				BlobCells: make([]*hexutil.Bytes, len(cellIndices)),
				Proofs:    make([]*hexutil.Bytes, len(cellIndices)),
			}
			if len(cellIndices) == 0 {
				continue
			}
			cells := bundle.Cells
			if cells == nil {
				computed, err := kzg.Ctx().ComputeCells((*goethkzg.Blob)(bundle.Blob), 2)
				if err != nil {
					return nil, fmt.Errorf("compute cells for blob %s: %w", blobHashes[i], err)
				}
				cells = &computed
			}
			for j, cellIndex := range cellIndices {
				cell := hexutil.Bytes(cells[cellIndex][:])
				proof := hexutil.Bytes(bundle.Proofs[cellIndex][:])
				ret[i].BlobCells[j] = &cell
				ret[i].Proofs[j] = &proof
			}
		}
		return ret, nil
	case clparams.FuluVersion: // GetBlobsV3
		ret := make([]*engine_types.BlobAndProofV2, len(blobHashes))
		for i, bb := range bundles {
			logHead := fmt.Sprintf("\n%x: ", blobHashes[i])
			switch {
			case len(bb.Blob) == 0:
				logLine = append(logLine, logHead, "nil")
			case len(bb.Proofs) != int(params.CellsPerExtBlob):
				logLine = append(logLine, logHead, fmt.Sprintf("pre-Fusaka proofs, len(proof)=%d", len(bb.Proofs)))
			default:
				ret[i] = &engine_types.BlobAndProofV2{Blob: bb.Blob, CellProofs: make([]hexutil.Bytes, params.CellsPerExtBlob)}
				for c := range params.CellsPerExtBlob {
					ret[i].CellProofs[c] = bb.Proofs[c][:]
				}
				logLine = append(logLine, logHead, fmt.Sprintf("OK, len(blob)=%d", len(bb.Blob)))
			}
		}
		e.logger.Debug("[GetBlobsV3]", "Responses", logLine)
		return ret, nil
	case clparams.ElectraVersion: // GetBlobsV2
		ret := make([]*engine_types.BlobAndProofV2, len(blobHashes))
	FOR_LOOP:
		for i, bb := range bundles {
			logHead := fmt.Sprintf("\n%x: ", blobHashes[i])
			switch {
			case len(bb.Blob) == 0:
				// engine_getBlobsV2 MUST return null in case of any missing or older version blobs
				ret = nil
				logLine = append(logLine, logHead, "nil")
				break FOR_LOOP
			case len(bb.Proofs) != int(params.CellsPerExtBlob):
				// engine_getBlobsV2 MUST return null in case of any missing or older version blobs
				ret = nil
				logLine = append(logLine, logHead, fmt.Sprintf("pre-Fusaka proofs, len(proof)=%d", len(bb.Proofs)))
				break FOR_LOOP
			default:
				ret[i] = &engine_types.BlobAndProofV2{Blob: bb.Blob, CellProofs: make([]hexutil.Bytes, params.CellsPerExtBlob)}
				for c := range params.CellsPerExtBlob {
					ret[i].CellProofs[c] = bb.Proofs[c][:]
				}
				logLine = append(logLine, logHead, fmt.Sprintf("OK, len(blob)=%d", len(bb.Blob)))
			}
		}
		e.logger.Debug("[GetBlobsV2]", "Responses", logLine)
		return ret, nil
	case clparams.DenebVersion: // GetBlobsV1
		ret := make([]*engine_types.BlobAndProofV1, len(blobHashes))
		for i, bb := range bundles {
			logHead := fmt.Sprintf("\n%x: ", blobHashes[i])
			switch {
			case len(bb.Blob) == 0:
				logLine = append(logLine, logHead, "nil")
			case len(bb.Proofs) != 1:
				logLine = append(logLine, logHead, fmt.Sprintf("post-Fusaka proofs, len(proof)=%d", len(bb.Proofs)))
			default:
				ret[i] = &engine_types.BlobAndProofV1{Blob: bb.Blob, Proof: bb.Proofs[0][:]}
				logLine = append(logLine, logHead, fmt.Sprintf("OK, len(blob)=%d len(proof)=%d ", len(bb.Blob), len(bb.Proofs[0])))
			}
		}
		e.logger.Debug("[GetBlobsV1]", "Responses", logLine)
		return ret, nil
	default:
		return nil, nil
	}
}

func (e *EngineServer) getInclusionList(ctx context.Context) ([]hexutil.Bytes, error) {
	if !e.config.IsBogota(uint64(time.Now().Unix())) {
		return nil, &rpc.UnsupportedForkError{Message: "Unsupported fork"}
	}

	if e.caplin {
		e.logger.Crit(caplinEnabledLog)
		return nil, errCaplinEnabled
	}

	txns, err := e.executionService.InclusionList(ctx)
	if err != nil {
		return nil, err
	}

	encodedTxns, err := types.MarshalTransactionsBinary(txns)
	if err != nil {
		return nil, err
	}
	list := make([]hexutil.Bytes, 0, len(encodedTxns))
	total := 0
	for i, tx := range encodedTxns {
		if (txns[i].Type() == types.BlobTxType || txns[i].GetBlobGas() != 0) || total+len(tx) > int(params.MaxTransactionsBytesPerInclusionListEIP7805) {
			continue
		}
		list = append(list, tx)
		total += len(tx)
	}

	return list, nil
}

func waitForResponse(ctx context.Context, maxWait time.Duration, waitCondnF func() (bool, error)) (bool, error) {
	deadline := time.Now().Add(maxWait)
	shouldWait, err := waitCondnF()
	if err != nil || !shouldWait {
		return false, err
	}
	checkInterval := 10 * time.Millisecond
	ticker := time.NewTicker(checkInterval)
	defer ticker.Stop()
	for time.Now().Before(deadline) {
		select {
		case <-ctx.Done():
			// Same (true, nil) a normal deadline exhaustion returns: maxWait can itself be
			// derived from ctx, so a distinct error here would race the deadline check above
			// for whichever fires first, making the return value nondeterministic.
			return true, nil
		case <-ticker.C:
		}
		// The tick can arrive after the deadline, or together with cancellation (select picks
		// randomly among ready cases), so recheck both before starting another call.
		if ctx.Err() != nil || !time.Now().Before(deadline) {
			return true, nil
		}
		shouldWait, err = waitCondnF()
		if err != nil || !shouldWait {
			return shouldWait, err
		}
	}
	return true, nil
}
