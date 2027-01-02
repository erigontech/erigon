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

package privateapi

import (
	"bytes"
	"context"
	"errors"

	"github.com/holiman/uint256"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/db/state/execctx/execctxapi"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/execution/builder"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
	"github.com/erigontech/erigon/node/direct"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/node/gointerfaces/typesproto"
	"github.com/erigontech/erigon/node/shards"
)

// EthBackendAPIVersion
// 2.0.0 - move all mining-related methods to 'txpool/mining' server
// 2.1.0 - add NetPeerCount function
// 2.2.0 - add NodesInfo function
// 3.0.0 - adding PoS interfaces
// 3.1.0 - add Subscribe to logs
// 3.2.0 - add EngineGetBlobsBundleV1k
// 3.3.0 - merge EngineGetBlobsBundleV1 into EngineGetPayload
// 4.0.0 - remove BorTxnLookup and BorEvents
// 4.1.0 - add FrozenBlocks function
// 4.2.0 - add BlockBody function
// 5.0.0 - replace AAValidation with FrameValidation
// 5.0.1 - ack logs and receipts filter requests that set ack (opt-in, so a patch bump)
// 5.1.0 - add FrameValidationReply.signers
// 5.2.0 - remove FrameValidationReply.proxy_dependencies
// 5.2.1 - send txn hashes in place of txns to Block requests that set txn_hashes_only (opt-in, so a patch bump)
// 5.3.0 - remove FrameValidationReply.paymaster and FrameSignerDependency.paymaster
var EthBackendAPIVersion = &typesproto.VersionReply{Major: 5, Minor: 3, Patch: 0}

type EthBackendServer struct {
	remoteproto.UnimplementedETHBACKENDServer // must be embedded to have forward compatible implementations.

	ctx                   context.Context
	eth                   EthBackend
	notifications         *shards.Notifications
	db                    kv.TemporalRoDB
	blockReader           dbservices.FullBlockReader
	latestBlockBuiltStore *builder.LatestBlockBuiltStore

	logsFilter     *LogsFilterAggregator
	receiptsFilter *ReceiptsFilterAggregator
	logger         log.Logger
	chainConfig    *chain.Config
}

type EthBackend interface {
	Etherbase() (common.Address, error)
	NetVersion() (uint64, error)
	NetPeerCount() (uint64, error)
	NodesInfo(limit int) (*remoteproto.NodesInfoReply, error)
	Peers(ctx context.Context) (*remoteproto.PeersReply, error)
	AddPeer(ctx context.Context, url *remoteproto.AddPeerRequest) (*remoteproto.AddPeerReply, error)
	RemovePeer(ctx context.Context, url *remoteproto.RemovePeerRequest) (*remoteproto.RemovePeerReply, error)
	AddTrustedPeer(ctx context.Context, url *remoteproto.AddPeerRequest) (*remoteproto.AddPeerReply, error)
	RemoveTrustedPeer(ctx context.Context, url *remoteproto.RemovePeerRequest) (*remoteproto.RemovePeerReply, error)
	SetHead(ctx context.Context, targetBlock uint64) error
}

func NewEthBackendServer(ctx context.Context, eth EthBackend, db kv.TemporalRwDB, notifications *shards.Notifications, blockReader dbservices.FullBlockReader,
	logger log.Logger, latestBlockBuiltStore *builder.LatestBlockBuiltStore, chainConfig *chain.Config,
) *EthBackendServer {
	if chainConfig == nil {
		panic("privateapi: NewEthBackendServer: nil chainConfig")
	}
	s := &EthBackendServer{
		ctx:                   ctx,
		eth:                   eth,
		notifications:         notifications,
		db:                    db,
		blockReader:           blockReader,
		logsFilter:            NewLogsFilterAggregator(notifications.Events),
		receiptsFilter:        NewReceiptsFilterAggregator(notifications.Events, chainConfig),
		logger:                logger,
		latestBlockBuiltStore: latestBlockBuiltStore,
		chainConfig:           chainConfig,
	}

	ch, clean := s.notifications.Events.AddLogsSubscription()
	go func() {
		var err error
		defer clean()
		defer func() {
			if err != nil {
				if !errors.Is(err, context.Canceled) {
					logger.Warn("[rpc] terminated subscription to `logs` events", "reason", err)
				}
			}
		}()
		for {
			select {
			case <-s.ctx.Done():
				err = s.ctx.Err()
				return
			case logs := <-ch:
				s.logsFilter.distributeLogs(logs)
			}
		}
	}()

	rch, rclean := s.notifications.Events.AddReceiptsSubscription()
	go func() {
		var err error
		defer rclean()
		defer func() {
			if err != nil {
				if !errors.Is(err, context.Canceled) {
					logger.Warn("[rpc] terminated subscription to `receipts` events", "reason", err)
				}
			}
		}()
		for {
			select {
			case <-s.ctx.Done():
				err = s.ctx.Err()
				return
			case receipts := <-rch:
				s.receiptsFilter.distributeReceipts(receipts)
			}
		}
	}()

	return s
}

func (s *EthBackendServer) Version(context.Context, *emptypb.Empty) (*typesproto.VersionReply, error) {
	return EthBackendAPIVersion, nil
}

func (s *EthBackendServer) Syncing(ctx context.Context, _ *emptypb.Empty) (*remoteproto.SyncingReply, error) {
	tx, err := s.db.BeginRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	return s.notifications.BuildSyncingReply(tx, s.blockReader.FrozenBlocks())
}

func (s *EthBackendServer) PendingBlock(ctx context.Context, _ *emptypb.Empty) (*remoteproto.PendingBlockReply, error) {
	pendingBlock := s.latestBlockBuiltStore.BlockBuilt()
	if pendingBlock == nil {
		tx, err := s.db.BeginRo(ctx)
		if err != nil {
			return nil, err
		}
		defer tx.Rollback()
		// use latest
		pendingBlock, err = s.blockReader.CurrentBlock(tx)
		if err != nil {
			return nil, err
		}
	}

	blockRlp, err := rlp.EncodeToBytes(pendingBlock)
	if err != nil {
		return nil, err
	}

	return &remoteproto.PendingBlockReply{BlockRlp: blockRlp}, nil
}

func (s *EthBackendServer) Etherbase(_ context.Context, _ *remoteproto.EtherbaseRequest) (*remoteproto.EtherbaseReply, error) {
	out := &remoteproto.EtherbaseReply{Address: gointerfaces.ConvertAddressToH160(common.Address{})}

	base, err := s.eth.Etherbase()
	if err != nil {
		return out, err
	}

	out.Address = gointerfaces.ConvertAddressToH160(base)
	return out, nil
}

func (s *EthBackendServer) NetVersion(_ context.Context, _ *remoteproto.NetVersionRequest) (*remoteproto.NetVersionReply, error) {
	id, err := s.eth.NetVersion()
	if err != nil {
		return &remoteproto.NetVersionReply{}, err
	}
	return &remoteproto.NetVersionReply{Id: id}, nil
}

func (s *EthBackendServer) NetPeerCount(_ context.Context, _ *remoteproto.NetPeerCountRequest) (*remoteproto.NetPeerCountReply, error) {
	id, err := s.eth.NetPeerCount()
	if err != nil {
		return &remoteproto.NetPeerCountReply{}, err
	}
	return &remoteproto.NetPeerCountReply{Count: id}, nil
}

func (s *EthBackendServer) Subscribe(r *remoteproto.SubscribeRequest, subscribeServer remoteproto.ETHBACKEND_SubscribeServer) (err error) {
	s.logger.Debug("[rpc] new subscription to `newHeaders` events")
	ch, clean := s.notifications.Events.AddHeaderSubscription()
	defer clean()
	newSnCh, newSnClean := s.notifications.Events.AddNewSnapshotSubscription()
	defer newSnClean()
	seedTx, err := s.db.BeginRo(subscribeServer.Context())
	if err != nil {
		return err
	}
	defer seedTx.Rollback()
	syncStateCh, syncSeed, syncStateClean, err := s.notifications.SubscribeSyncState(seedTx, s.blockReader.FrozenBlocks())
	seedTx.Rollback()
	if err != nil {
		return err
	}
	defer syncStateClean()
	defer func() {
		if err != nil {
			if !errors.Is(err, context.Canceled) {
				s.logger.Warn("[rpc] terminated subscription to `newHeaders` events", "reason", err)
			}
		}
	}()
	_ = subscribeServer.Send(&remoteproto.SubscribeReply{Type: remoteproto.Event_NEW_SNAPSHOT})
	// A fresh stream missed any SYNCING event published before it connected,
	// and an unchanged state is never re-published — send the seed so a
	// transition during a connection gap is not lost forever. The seed is
	// ordered against syncStateCh by construction.
	seedData, err := proto.Marshal(syncSeed)
	if err != nil {
		return err
	}
	if err := subscribeServer.Send(&remoteproto.SubscribeReply{Type: remoteproto.Event_SYNCING, Data: seedData}); err != nil {
		return err
	}
	for {
		select {
		case <-s.ctx.Done():
			return s.ctx.Err()
		case <-subscribeServer.Context().Done():
			return subscribeServer.Context().Err()
		case headersRlp := <-ch:
			for _, headerRlp := range headersRlp {
				if err := subscribeServer.Send(&remoteproto.SubscribeReply{
					Type: remoteproto.Event_HEADER,
					Data: headerRlp,
				}); err != nil {
					return err
				}
			}
		case <-newSnCh:
			if err := subscribeServer.Send(&remoteproto.SubscribeReply{Type: remoteproto.Event_NEW_SNAPSHOT}); err != nil {
				return err
			}
		case syncState := <-syncStateCh:
			data, err := proto.Marshal(syncState)
			if err != nil {
				return err
			}
			if err := subscribeServer.Send(&remoteproto.SubscribeReply{Type: remoteproto.Event_SYNCING, Data: data}); err != nil {
				return err
			}
		}
	}
}

func (s *EthBackendServer) ProtocolVersion(_ context.Context, _ *remoteproto.ProtocolVersionRequest) (*remoteproto.ProtocolVersionReply, error) {
	return &remoteproto.ProtocolVersionReply{Id: direct.ETH68}, nil
}

func (s *EthBackendServer) ClientVersion(_ context.Context, _ *remoteproto.ClientVersionRequest) (*remoteproto.ClientVersionReply, error) {
	return &remoteproto.ClientVersionReply{NodeName: common.MakeName("erigon", version.VersionWithCommit(version.GitCommit))}, nil
}

func (s *EthBackendServer) TxnLookup(ctx context.Context, req *remoteproto.TxnLookupRequest) (*remoteproto.TxnLookupReply, error) {
	tx, err := s.db.BeginRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	blockNum, txNum, ok, err := s.blockReader.TxnLookup(ctx, tx, gointerfaces.ConvertH256ToHash(req.TxnHash))
	if err != nil {
		return nil, err
	}
	if !ok {
		// Not a perfect solution, assumes there are no transactions in block 0
		return &remoteproto.TxnLookupReply{BlockNumber: 0, TxNumber: txNum}, nil
	}
	return &remoteproto.TxnLookupReply{BlockNumber: blockNum, TxNumber: txNum}, nil
}

func (s *EthBackendServer) Block(ctx context.Context, req *remoteproto.BlockRequest) (*remoteproto.BlockReply, error) {
	tx, err := s.db.BeginRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	var blockHash common.Hash
	blockHeight := req.BlockHeight
	if req.BlockHash != nil {
		blockHash = gointerfaces.ConvertH256ToHash(req.BlockHash)
	} else if req.BlockHeight > 0 {
		// If height is provided but hash is not, get the canonical hash
		var ok bool
		blockHash, ok, err = s.blockReader.CanonicalHash(ctx, tx, blockHeight)
		if err != nil {
			return nil, err
		}
		if !ok {
			return &remoteproto.BlockReply{}, nil
		}
	}

	if req.TxnHashesOnly {
		return s.blockTxnHashes(ctx, tx, blockHash, blockHeight)
	}

	block, senders, err := s.blockReader.BlockWithSenders(ctx, tx, blockHash, blockHeight)
	if err != nil {
		return nil, err
	}

	if block == nil {
		return &remoteproto.BlockReply{}, nil
	}

	blockRlp, err := rlp.EncodeToBytes(block)
	if err != nil {
		return nil, err
	}

	sendersBytes := make([]byte, 20*len(senders))
	for i, sender := range senders {
		copy(sendersBytes[i*20:], sender[:])
	}
	return &remoteproto.BlockReply{BlockRlp: blockRlp, Senders: sendersBytes}, nil
}

func (s *EthBackendServer) blockTxnHashes(ctx context.Context, tx kv.Tx, hash common.Hash, blockHeight uint64) (*remoteproto.BlockReply, error) {
	block, txnHashes, size, err := s.blockReader.BlockTxnHashes(ctx, tx, hash, blockHeight)
	if err != nil {
		return nil, err
	}
	if block == nil {
		return &remoteproto.BlockReply{}, nil
	}
	blockRlp, err := rlp.EncodeToBytes(block)
	if err != nil {
		return nil, err
	}
	packed := make([]byte, len(txnHashes)*length.Hash)
	for i, txnHash := range txnHashes {
		copy(packed[i*length.Hash:], txnHash[:])
	}
	return &remoteproto.BlockReply{BlockRlp: blockRlp, TxnHashes: packed, Size: size}, nil
}

func (s *EthBackendServer) BlockBody(ctx context.Context, req *remoteproto.BlockRequest) (*remoteproto.BlockBodyReply, error) {
	hash := req.GetBlockHash()
	if hash == nil || hash.Hi == nil || hash.Lo == nil {
		return nil, status.Error(codes.InvalidArgument, "block hash is required")
	}
	blockHash := gointerfaces.ConvertH256ToHash(hash)
	if blockHash == (common.Hash{}) {
		return nil, status.Error(codes.InvalidArgument, "block hash must be non-zero")
	}
	tx, err := s.db.BeginRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	body, txCount, err := s.blockReader.Body(ctx, tx, blockHash, req.BlockHeight)
	if err != nil {
		return nil, err
	}
	if body == nil {
		return &remoteproto.BlockBodyReply{}, nil
	}
	bodyRlp, err := rlp.EncodeToBytes(body)
	if err != nil {
		return nil, err
	}
	return &remoteproto.BlockBodyReply{BodyRlp: bodyRlp, TxCount: txCount}, nil
}

func (s *EthBackendServer) CanonicalBodyForStorage(ctx context.Context, req *remoteproto.CanonicalBodyForStorageRequest) (*remoteproto.CanonicalBodyForStorageReply, error) {
	tx, err := s.db.BeginRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	bd, err := s.blockReader.CanonicalBodyForStorage(ctx, tx, req.BlockNumber)
	if err != nil {
		return nil, err
	}
	if bd == nil {
		return &remoteproto.CanonicalBodyForStorageReply{}, nil
	}
	b := bytes.Buffer{}
	if err := bd.EncodeRLP(&b); err != nil {
		return nil, err
	}
	return &remoteproto.CanonicalBodyForStorageReply{Body: b.Bytes()}, nil
}

func (s *EthBackendServer) CanonicalHash(ctx context.Context, req *remoteproto.CanonicalHashRequest) (*remoteproto.CanonicalHashReply, error) {
	tx, err := s.db.BeginRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	hash, ok, err := s.blockReader.CanonicalHash(ctx, tx, req.BlockNumber)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, nil
	}
	return &remoteproto.CanonicalHashReply{Hash: gointerfaces.ConvertHashToH256(hash)}, nil
}

func (s *EthBackendServer) HeaderNumber(ctx context.Context, req *remoteproto.HeaderNumberRequest) (*remoteproto.HeaderNumberReply, error) {
	tx, err := s.db.BeginRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	headerNum, err := s.blockReader.HeaderNumber(ctx, tx, gointerfaces.ConvertH256ToHash(req.Hash))
	if err != nil {
		return nil, err
	}

	if headerNum == nil {
		return &remoteproto.HeaderNumberReply{}, nil
	}
	return &remoteproto.HeaderNumberReply{Number: headerNum}, nil
}

func (s *EthBackendServer) NodeInfo(_ context.Context, r *remoteproto.NodesInfoRequest) (*remoteproto.NodesInfoReply, error) {
	nodesInfo, err := s.eth.NodesInfo(int(r.Limit))
	if err != nil {
		return nil, err
	}
	return nodesInfo, nil
}

func (s *EthBackendServer) Peers(ctx context.Context, _ *emptypb.Empty) (*remoteproto.PeersReply, error) {
	return s.eth.Peers(ctx)
}

func (s *EthBackendServer) AddPeer(ctx context.Context, req *remoteproto.AddPeerRequest) (*remoteproto.AddPeerReply, error) {
	return s.eth.AddPeer(ctx, req)
}

func (s *EthBackendServer) RemovePeer(ctx context.Context, req *remoteproto.RemovePeerRequest) (*remoteproto.RemovePeerReply, error) {
	return s.eth.RemovePeer(ctx, req)
}

func (s *EthBackendServer) AddTrustedPeer(ctx context.Context, req *remoteproto.AddPeerRequest) (*remoteproto.AddPeerReply, error) {
	return s.eth.AddTrustedPeer(ctx, req)
}

func (s *EthBackendServer) RemoveTrustedPeer(ctx context.Context, req *remoteproto.RemovePeerRequest) (*remoteproto.RemovePeerReply, error) {
	return s.eth.RemoveTrustedPeer(ctx, req)
}

func (s *EthBackendServer) SetHead(ctx context.Context, req *remoteproto.SetHeadRequest) (*remoteproto.SetHeadReply, error) {
	if err := s.eth.SetHead(ctx, req.BlockNumber); err != nil {
		return nil, err
	}
	return &remoteproto.SetHeadReply{}, nil
}

func (s *EthBackendServer) SubscribeLogs(server remoteproto.ETHBACKEND_SubscribeLogsServer) (err error) {
	if s.logsFilter != nil {
		return s.logsFilter.subscribeLogs(server)
	}
	return errors.New("no logs filter available")
}

func (s *EthBackendServer) SubscribeReceipts(server remoteproto.ETHBACKEND_SubscribeReceiptsServer) (err error) {
	if s.receiptsFilter != nil {
		return s.receiptsFilter.subscribeReceipts(server)
	}
	return errors.New("no receipts filter available")
}

// FrameValidation evaluates the pool validation prefix against the published head,
// including state announced before database commit. It returns the payer and state
// dependencies needed for admission and later revalidation.
func (s *EthBackendServer) FrameValidation(ctx context.Context, req *remoteproto.FrameValidationRequest) (*remoteproto.FrameValidationReply, error) {
	txn, err := types.DecodeTransaction(req.Transaction)
	if err != nil {
		return &remoteproto.FrameValidationReply{}, nil
	}
	frame, ok := txn.(*types.FrameTransaction)
	if !ok {
		return &remoteproto.FrameValidationReply{}, nil
	}
	var expectedHash common.Hash
	if req.ExpectedBlockHash != nil {
		if req.ExpectedBlockHash.Hi == nil || req.ExpectedBlockHash.Lo == nil {
			return nil, status.Error(codes.InvalidArgument, "invalid expected block hash")
		}
		expectedHash = gointerfaces.ConvertH256ToHash(req.ExpectedBlockHash)
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		sd, seq := s.notifications.Events.OverlaySnapshot()
		result, err := s.validateFrameTransaction(ctx, frame, sd, expectedHash)
		// Notifications precede commit. Retry if the published head changes while
		// we open the database snapshot or validate against its overlay.
		if _, current := s.notifications.Events.OverlaySnapshot(); current == seq {
			return result, err
		}
	}
}

func (s *EthBackendServer) validateFrameTransaction(ctx context.Context, frame *types.FrameTransaction, sd *execctx.SharedDomains, expectedHash common.Hash) (*remoteproto.FrameValidationReply, error) {
	tx, err := s.db.BeginTemporalRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if sd != nil {
		if overlay := sd.BlockOverlay(); overlay != nil {
			tx = overlay.NewReadView(tx)
		} else {
			sd = nil
		}
	}
	// Head markers can lead execution. Resolve progress and the canonical header
	// through the same view as state, including any published overlay.
	blockNum, err := stages.GetStageProgress(tx, stages.Execution)
	if err != nil {
		return nil, err
	}
	header, err := s.blockReader.HeaderByNumber(ctx, tx, blockNum)
	if err != nil {
		return nil, err
	}
	if header == nil {
		return nil, errors.New("frame validation: no executed block")
	}
	if expectedHash != (common.Hash{}) && expectedHash != header.Hash() {
		return nil, status.Error(codes.Aborted, "frame validation head changed")
	}
	maxTxNum, err := s.blockReader.TxnumReader().Max(ctx, tx, blockNum)
	if err != nil {
		return nil, err
	}
	var reader state.StateReader
	if sd != nil {
		latest := state.NewReaderV3(sd.AsStateGetter(tx, execctxapi.StateGetterOptions{}))
		latest.SetTxNum(maxTxNum + 1)
		reader = latest
	} else {
		reader = state.NewHistoryReaderV3(tx, maxTxNum+1)
	}
	ts := state.NewVersionedCall(reader)
	defer ts.Close()
	// The validation hook rejects BLOCKHASH but does not stop the opcode from calling GetHash, where
	// an error would be taken for the node's failure, not for an invalid transaction.
	noBlockHash := func(uint64) (common.Hash, error) { return common.Hash{}, nil }
	// State comes from the published head, but inclusion would happen in the next
	// block. Its context must account for fee changes and fork activation.
	blockContext := protocol.NewEVMBlockContext(header, noBlockHash, nil, accounts.ZeroAddress, s.chainConfig)
	blockContext.BlockNumber++
	blockContext.Time = protocol.FrameValidationTime(s.chainConfig, header.Time)
	if header.BaseFee != nil {
		blockContext.BaseFee = *misc.CalcBaseFee(s.chainConfig, header)
	}
	if frame.GetBlobGas() != 0 {
		excess := misc.CalcExcessBlobGas(s.chainConfig, header, blockContext.Time)
		blockContext.BlobBaseFee, err = misc.GetBlobGasPrice(s.chainConfig, excess, blockContext.Time)
		if err != nil {
			return nil, err
		}
	}
	// Fee eligibility belongs to pool admission. Clamp fees here so low fee caps
	// do not become cached failures of prefix validation.
	if blobGas := frame.GetBlobGas(); blobGas != 0 {
		maximum := new(uint256.Int).Div(&frame.Fees.MaxFee, uint256.NewInt(blobGas))
		if blockContext.BlobBaseFee.Gt(maximum) {
			blockContext.BlobBaseFee.Set(maximum)
		}
	}
	if cap := frame.ExecutionFeeCap(&blockContext.BlobBaseFee); blockContext.BaseFee.Gt(cap) {
		blockContext.BaseFee.Set(cap)
	}
	evm := vm.NewEVM(blockContext, evmtypes.TxContext{}, ts, s.chainConfig, vm.Config{})
	defer context.AfterFunc(ctx, evm.Cancel)()
	result, err := protocol.ValidateFrameTransaction(evm, frame)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		if stateErr := ts.StateReadError(); stateErr != nil {
			return nil, stateErr
		}
		if errors.Is(err, protocol.ErrNonceTooLow) {
			return &remoteproto.FrameValidationReply{RejectionReason: remoteproto.FrameValidationReply_NONCE_TOO_LOW}, nil
		}
		return &remoteproto.FrameValidationReply{}, nil
	}
	toH160 := func(addr common.Address) *typesproto.H160 { return gointerfaces.ConvertAddressToH160(addr) }
	creationNonces := make([]*remoteproto.FrameCreationNonce, len(result.CreationNonces))
	for i, dependency := range result.CreationNonces {
		creationNonces[i] = &remoteproto.FrameCreationNonce{
			Address: gointerfaces.ConvertAddressToH160(dependency.Address), MinNonce: dependency.MinNonce, MaxNonce: dependency.MaxNonce,
		}
	}
	signers := make([]*remoteproto.FrameSignerDependency, len(result.Signers))
	for i, signer := range result.Signers {
		signers[i] = &remoteproto.FrameSignerDependency{
			Address:     gointerfaces.ConvertAddressToH160(signer.Address),
			CodeAllowed: signer.CodeAllowed,
			Canonical:   signer.Canonical,
			Paymaster:   signer.Paymaster,
		}
	}
	return &remoteproto.FrameValidationReply{
		Valid: true, Payer: gointerfaces.ConvertAddressToH160(result.Payer),
		MaxCost: gointerfaces.ConvertUint256IntToH256(&result.MaxCost), PayerBalance: gointerfaces.ConvertUint256IntToH256(&result.PayerBalance),
		Paymaster: result.Paymaster,
		Deadline:  result.Deadline, CreationNonces: creationNonces,
		Dependencies: common.SliceMap(result.Dependencies, toH160),
		Signers:      signers,
	}, nil
}

func (s *EthBackendServer) BlockForTxNum(ctx context.Context, req *remoteproto.BlockForTxNumRequest) (*remoteproto.BlockForTxNumResponse, error) {
	tx, err := s.db.BeginRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	blockNum, ok, err := s.blockReader.BlockForTxNum(ctx, tx, req.Txnum)
	return &remoteproto.BlockForTxNumResponse{
		BlockNumber: blockNum,
		Present:     ok,
	}, err
}

func (s *EthBackendServer) MinimumBlockAvailable(ctx context.Context, req *emptypb.Empty) (*remoteproto.MinimumBlockAvailableReply, error) {
	tx, err := s.db.BeginRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	blockNum, err := s.blockReader.MinimumBlockAvailable(ctx, tx)
	return &remoteproto.MinimumBlockAvailableReply{BlockNum: blockNum}, err
}

func (s *EthBackendServer) FrozenBlocks(ctx context.Context, req *emptypb.Empty) (*remoteproto.FrozenBlocksReply, error) {
	return &remoteproto.FrozenBlocksReply{FrozenBlocks: s.blockReader.FrozenBlocks()}, nil
}
