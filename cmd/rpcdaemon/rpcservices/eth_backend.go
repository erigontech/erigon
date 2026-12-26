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

package rpcservices

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/grpcutil"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/node/privateapi"
	"github.com/erigontech/erigon/p2p"
)

var _ dbservices.FullBlockReader = &RemoteBackend{}

type RemoteBackend struct {
	remoteEthBackend remoteproto.ETHBACKENDClient
	log              log.Logger
	version          gointerfaces.Version
	db               kv.RoDB
	blockReader      dbservices.FullBlockReader
}

func NewRemoteBackend(client remoteproto.ETHBACKENDClient, db kv.RoDB, blockReader dbservices.FullBlockReader) *RemoteBackend {
	return &RemoteBackend{
		remoteEthBackend: client,
		version:          gointerfaces.VersionFromProto(privateapi.EthBackendAPIVersion),
		log:              log.New("remote_service", "eth_backend"),
		db:               db,
		blockReader:      blockReader,
	}
}

// BlockReader returns the block reader that RemoteBackend wraps.
func (back *RemoteBackend) BlockReader() dbservices.FullBlockReader { return back.blockReader }

func (back *RemoteBackend) CanPruneTo(currentBlockInDB uint64) (canPruneBlocksTo uint64) {
	return back.blockReader.CanPruneTo(currentBlockInDB)
}

func (back *RemoteBackend) HeadersRange(ctx context.Context, walker func(header *types.Header) error) error {
	panic("not implemented")
}

func (back *RemoteBackend) Integrity(_ context.Context, _ kv.Getter) error {
	panic("not implemented")
}

func (back *RemoteBackend) CurrentBlock(db kv.Tx) (*types.Block, error) {
	panic("not implemented")
}

func (back *RemoteBackend) RawTransactions(ctx context.Context, tx kv.Getter, fromBlock, toBlock uint64) (txs [][]byte, err error) {
	panic("not implemented")
}

func (back *RemoteBackend) FirstTxnNumNotInSnapshots(_ kv.Getter) uint64 {
	panic("not implemented")
}

func (back *RemoteBackend) ReadAncestor(db kv.Getter, hash common.Hash, number, ancestor uint64, maxNonCanonical *uint64) (common.Hash, uint64) {
	panic("not implemented")
}

func (back *RemoteBackend) BlockByNumber(ctx context.Context, db kv.Tx, number uint64) (*types.Block, error) {
	hash, ok, err := back.CanonicalHash(ctx, db, number)
	if err != nil {
		return nil, fmt.Errorf("failed ReadCanonicalHash: %w", err)
	}
	if !ok || hash == (common.Hash{}) {
		return nil, nil
	}
	block, _, err := back.BlockWithSenders(ctx, db, hash, number)
	return block, err
}

func (back *RemoteBackend) BlockByHash(ctx context.Context, db kv.Tx, hash common.Hash) (*types.Block, error) {
	number := rawdb.ReadHeaderNumber(db, hash)
	if number == nil {
		return nil, nil
	}
	block, _, err := back.BlockWithSenders(ctx, db, hash, *number)
	return block, err
}
func (back *RemoteBackend) TxsV3Enabled() bool { panic("not implemented") }
func (back *RemoteBackend) Snapshots() dbservices.BlockSnapshots {
	return back.blockReader.Snapshots()
}

func (back *RemoteBackend) Ready(ctx context.Context) <-chan error {
	return back.blockReader.Ready(ctx)
}

func (back *RemoteBackend) AllTypes() []snaptype.Type { panic("not implemented") }
func (back *RemoteBackend) FrozenBlocks() uint64      { return back.blockReader.FrozenBlocks() }
func (back *RemoteBackend) FrozenBlocksObserved() (uint64, bool) {
	return back.blockReader.FrozenBlocksObserved()
}

func (back *RemoteBackend) IsFrozen(ctx context.Context, blockNum uint64) (bool, error) {
	return back.blockReader.IsFrozen(ctx, blockNum)
}

func (back *RemoteBackend) FrozenBlocksInView(tx kv.Getter) uint64 {
	return back.blockReader.FrozenBlocksInView(tx)
}

func (back *RemoteBackend) HeadersRangeInView(tx kv.Getter, walker func(header *types.Header) error) error {
	return back.blockReader.HeadersRangeInView(tx, walker)
}

func (back *RemoteBackend) CanonicalBodyForStorage(ctx context.Context, tx kv.Getter, blockNum uint64) (body *types.BodyForStorage, err error) {
	return back.blockReader.CanonicalBodyForStorage(ctx, tx, blockNum)
}

func (back *RemoteBackend) FreezingCfg() ethconfig.BlocksFreezing {
	return back.blockReader.FreezingCfg()
}

func (back *RemoteBackend) EnsureVersionCompatibility() bool {
	versionReply, err := back.remoteEthBackend.Version(context.Background(), &emptypb.Empty{}, grpc.WaitForReady(true))
	if err != nil {

		back.log.Error("getting Version", "err", err)
		return false
	}
	if !gointerfaces.EnsureVersion(back.version, versionReply) {
		back.log.Error("incompatible interface versions", "client", back.version.String(),
			"server", fmt.Sprintf("%d.%d.%d", versionReply.Major, versionReply.Minor, versionReply.Patch))
		return false
	}
	back.log.Info("interfaces compatible", "client", back.version.String(),
		"server", fmt.Sprintf("%d.%d.%d", versionReply.Major, versionReply.Minor, versionReply.Patch))
	return true
}

func (back *RemoteBackend) Etherbase(ctx context.Context) (common.Address, error) {
	res, err := back.remoteEthBackend.Etherbase(ctx, &remoteproto.EtherbaseRequest{})
	if err != nil {
		if s, ok := status.FromError(err); ok {
			return common.Address{}, errors.New(s.Message())
		}
		return common.Address{}, err
	}

	return gointerfaces.ConvertH160toAddress(res.Address), nil
}

func (back *RemoteBackend) Syncing(ctx context.Context) (*remoteproto.SyncingReply, error) {
	res, err := back.remoteEthBackend.Syncing(ctx, &emptypb.Empty{})
	if err != nil {
		if s, ok := status.FromError(err); ok {
			return nil, errors.New(s.Message())
		}
		return nil, err
	}

	return res, nil
}

func (back *RemoteBackend) NetVersion(ctx context.Context) (uint64, error) {
	res, err := back.remoteEthBackend.NetVersion(ctx, &remoteproto.NetVersionRequest{})
	if err != nil {
		if s, ok := status.FromError(err); ok {
			return 0, errors.New(s.Message())
		}
		return 0, err
	}

	return res.Id, nil
}

func (back *RemoteBackend) NetPeerCount(ctx context.Context) (uint64, error) {
	res, err := back.remoteEthBackend.NetPeerCount(ctx, &remoteproto.NetPeerCountRequest{})
	if err != nil {
		if s, ok := status.FromError(err); ok {
			return 0, errors.New(s.Message())
		}
		return 0, err
	}

	return res.Count, nil
}

func (back *RemoteBackend) PendingBlock(ctx context.Context) (*types.Block, error) {
	blockRlp, err := back.remoteEthBackend.PendingBlock(ctx, &emptypb.Empty{})
	if err != nil {
		return nil, fmt.Errorf("ETHBACKENDClient.PendingBlock() error: %w", err)
	}
	if blockRlp == nil {
		return nil, nil
	}

	var block types.Block
	err = rlp.DecodeBytes(blockRlp.BlockRlp, &block)
	if err != nil {
		return nil, fmt.Errorf("decoding block from %x: %w", blockRlp.BlockRlp, err)
	}

	return &block, nil
}

func (back *RemoteBackend) ProtocolVersion(ctx context.Context) (uint64, error) {
	res, err := back.remoteEthBackend.ProtocolVersion(ctx, &remoteproto.ProtocolVersionRequest{})
	if err != nil {
		if s, ok := status.FromError(err); ok {
			return 0, errors.New(s.Message())
		}
		return 0, err
	}

	return res.Id, nil
}

func (back *RemoteBackend) ClientVersion(ctx context.Context) (string, error) {
	res, err := back.remoteEthBackend.ClientVersion(ctx, &remoteproto.ClientVersionRequest{})
	if err != nil {
		if s, ok := status.FromError(err); ok {
			return "", errors.New(s.Message())
		}
		return "", err
	}

	return res.NodeName, nil
}

func (back *RemoteBackend) Subscribe(ctx context.Context, onNewEvent func(*remoteproto.SubscribeReply)) error {
	subscription, err := back.remoteEthBackend.Subscribe(ctx, &remoteproto.SubscribeRequest{}, grpc.WaitForReady(true))
	if err != nil {
		if s, ok := status.FromError(err); ok {
			return errors.New(s.Message())
		}
		return err
	}
	for {
		event, err := subscription.Recv()
		if errors.Is(err, io.EOF) {
			log.Debug("rpcdaemon: the subscription channel was closed")
			break
		}
		if err != nil {
			return err
		}

		onNewEvent(event)
	}
	return nil
}

func (back *RemoteBackend) SubscribeLogs(ctx context.Context, onNewLogs func(reply *remoteproto.SubscribeLogsReply), onReady func(func(*remoteproto.LogsFilterRequest) error)) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	acks, err := back.newFilterAcks(ctx)
	if err != nil {
		return err
	}
	defer close(acks.done)
	subscription, err := back.remoteEthBackend.SubscribeLogs(ctx, grpc.WaitForReady(true))
	if err != nil {
		if s, ok := status.FromError(err); ok {
			return errors.New(s.Message())
		}
		return err
	}
	if onReady != nil {
		onReady(func(req *remoteproto.LogsFilterRequest) error {
			return sendFilterUpdate(acks, subscription.Send, req, req.Ack, cancel)
		})
	}
	for {
		logs, err := subscription.Recv()
		if errors.Is(err, io.EOF) {
			log.Info("rpcdaemon: the logs subscription channel was closed")
			break
		}
		if err != nil {
			return err
		}
		if logs.FilterApplied {
			acks.ack()
			continue
		}
		onNewLogs(logs)
	}
	return nil
}

func (back *RemoteBackend) SubscribeReceipts(ctx context.Context, onNewReceipts func(reply *remoteproto.SubscribeReceiptsReply), onReady func(func(*remoteproto.ReceiptsFilterRequest) error)) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	acks, err := back.newFilterAcks(ctx)
	if err != nil {
		return err
	}
	defer close(acks.done)
	subscription, err := back.remoteEthBackend.SubscribeReceipts(ctx, grpc.WaitForReady(true))
	if err != nil {
		if s, ok := status.FromError(err); ok {
			return errors.New(s.Message())
		}
		return err
	}
	if onReady != nil {
		onReady(func(req *remoteproto.ReceiptsFilterRequest) error {
			return sendFilterUpdate(acks, subscription.Send, req, req.Ack, cancel)
		})
	}
	for {
		receipts, err := subscription.Recv()
		if errors.Is(err, io.EOF) {
			log.Info("rpcdaemon: the receipts subscription channel was closed")
			break
		}
		if err != nil {
			return err
		}
		if receipts.FilterApplied {
			acks.ack()
			continue
		}
		onNewReceipts(receipts)
	}
	return nil
}

// filterAckTimeout bounds how long a filter update waits to be sent, and then for the server's ack.
const filterAckTimeout = 5 * time.Second

var errFilterNotSent = fmt.Errorf("filter update not sent within %s", filterAckTimeout)

// filterAcks matches the filter updates sent on one stream to the server's acks, which arrive in
// request order: counting keeps the late ack of an update that stopped waiting from satisfying a later one.
type filterAcks struct {
	mu         sync.Mutex
	serverAcks bool // EthBackendAPIVersion 5.0.1+
	sent       uint64
	acked      atomic.Uint64
	notify     chan struct{}
	done       chan struct{} // closed when the stream ends
}

// newFilterAcks asks the server's version before each stream opens: a stream can reconnect to an erigon of another version.
func (back *RemoteBackend) newFilterAcks(ctx context.Context) (*filterAcks, error) {
	// Waits for the connection like the stream itself, so a stream reconnects once erigon is reachable again.
	v, err := back.remoteEthBackend.Version(ctx, &emptypb.Empty{}, grpc.WaitForReady(true))
	if err != nil {
		return nil, fmt.Errorf("rpcdaemon: the filter stream needs the server version: %w", err)
	}
	serverAcks := v.Major > 5 || v.Major == 5 && (v.Minor > 0 || v.Patch >= 1)
	return &filterAcks{serverAcks: serverAcks, notify: make(chan struct{}, 1), done: make(chan struct{})}, nil
}

func (a *filterAcks) ack() {
	a.acked.Add(1)
	select {
	case a.notify <- struct{}{}:
	default:
	}
}

// sendFilterUpdate sends req. With ack it returns once the server has applied req, so events
// published after it are filtered by req; filterAckTimeout ends the wait. An update cut short by
// the stream's end, at the send or in the wait, returns no error: each new stream gets the current filters.
// A send that does not complete within filterAckTimeout closes the stream.
func sendFilterUpdate[R any](a *filterAcks, send func(R) error, req R, ack bool, closeStream context.CancelFunc) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	sendTimer := time.AfterFunc(filterAckTimeout, closeStream)
	err := send(req)
	if !sendTimer.Stop() {
		return errFilterNotSent
	}
	if grpcutil.IsEndOfStream(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if !ack || !a.serverAcks {
		return nil
	}
	a.sent++
	timer := time.NewTimer(filterAckTimeout)
	defer timer.Stop()
	for a.acked.Load() < a.sent {
		select {
		case <-a.notify:
		case <-a.done:
			return nil
		case <-timer.C:
			return fmt.Errorf("no ack of the filter update within %s", filterAckTimeout)
		}
	}
	return nil
}

func (back *RemoteBackend) TxnLookup(ctx context.Context, tx kv.Tx, txnHash common.Hash) (uint64, uint64, bool, error) {
	return back.blockReader.TxnLookup(ctx, tx, txnHash)
}

func (back *RemoteBackend) HasSenders(ctx context.Context, tx kv.Getter, hash common.Hash, blockNum uint64) (bool, error) {
	panic("HasSenders is low-level method, don't use it in RPCDaemon")
}

func (back *RemoteBackend) BadHeaderNumber(ctx context.Context, tx kv.Getter, hash common.Hash) (blockNum *uint64, err error) {
	return back.blockReader.BadHeaderNumber(ctx, tx, hash)
}

func (back *RemoteBackend) BlockWithSenders(ctx context.Context, tx kv.Getter, hash common.Hash, blockNum uint64) (block *types.Block, senders []common.Address, err error) {
	return back.blockReader.BlockWithSenders(ctx, tx, hash, blockNum)
}

func (back *RemoteBackend) BlockTxnHashes(ctx context.Context, tx kv.Getter, hash common.Hash, blockNum uint64) (*types.Block, []common.Hash, uint64, error) {
	return back.blockReader.BlockTxnHashes(ctx, tx, hash, blockNum)
}

func (back *RemoteBackend) BlockWithSendersAndTxnHashes(ctx context.Context, tx kv.Getter, hash common.Hash, blockNum uint64) (block *types.Block, senders []common.Address, err error) {
	return back.blockReader.BlockWithSendersAndTxnHashes(ctx, tx, hash, blockNum)
}

func (back *RemoteBackend) IterateFrozenBodies(_ kv.Getter, _ func(blockNum uint64, baseTxNum uint64, txCount uint64) error) error {
	panic("not implemented")
}

func (back *RemoteBackend) BodyWithTransactions(ctx context.Context, tx kv.Getter, hash common.Hash, blockNum uint64) (body *types.Body, err error) {
	return back.blockReader.BodyWithTransactions(ctx, tx, hash, blockNum)
}

func (back *RemoteBackend) BodyWithRawTransactions(ctx context.Context, tx kv.Getter, hash common.Hash, blockNum uint64) (*types.RawBody, error) {
	return back.blockReader.BodyWithRawTransactions(ctx, tx, hash, blockNum)
}

func (back *RemoteBackend) BodyRlp(ctx context.Context, tx kv.Getter, hash common.Hash, blockNum uint64) (bodyRlp rlp.RawValue, err error) {
	return back.blockReader.BodyRlp(ctx, tx, hash, blockNum)
}

func (back *RemoteBackend) Body(ctx context.Context, tx kv.Getter, hash common.Hash, blockNum uint64) (body *types.Body, txCount uint32, err error) {
	return back.blockReader.Body(ctx, tx, hash, blockNum)
}

func (back *RemoteBackend) Header(ctx context.Context, tx kv.Getter, hash common.Hash, blockNum uint64) (*types.Header, error) {
	return back.blockReader.Header(ctx, tx, hash, blockNum)
}

func (back *RemoteBackend) HeaderByNumber(ctx context.Context, tx kv.Getter, blockNum uint64) (*types.Header, error) {
	return back.blockReader.HeaderByNumber(ctx, tx, blockNum)
}

func (back *RemoteBackend) HeaderByHash(ctx context.Context, tx kv.Getter, hash common.Hash) (*types.Header, error) {
	return back.blockReader.HeaderByHash(ctx, tx, hash)
}

func (back *RemoteBackend) CanonicalHash(ctx context.Context, tx kv.Getter, blockNum uint64) (common.Hash, bool, error) {
	return back.blockReader.CanonicalHash(ctx, tx, blockNum)
}

func (back *RemoteBackend) HeaderNumber(ctx context.Context, tx kv.Getter, hash common.Hash) (*uint64, error) {
	return back.blockReader.HeaderNumber(ctx, tx, hash)
}

func (back *RemoteBackend) IsCanonical(ctx context.Context, tx kv.Getter, hash common.Hash, blockNum uint64) (bool, error) {
	return back.blockReader.IsCanonical(ctx, tx, hash, blockNum)
}

func (back *RemoteBackend) TxnByIdxInBlock(ctx context.Context, tx kv.Getter, blockNum uint64, i int) (types.Transaction, bool, error) {
	return back.blockReader.TxnByIdxInBlock(ctx, tx, blockNum, i)
}

func (back *RemoteBackend) TxnHashByIdxInBlock(ctx context.Context, tx kv.Getter, blockNum, txNum uint64, i int) (common.Hash, bool, error) {
	return back.blockReader.TxnHashByIdxInBlock(ctx, tx, blockNum, txNum, i)
}

func (back *RemoteBackend) NodeInfo(ctx context.Context, limit uint32) ([]p2p.NodeInfo, error) {
	nodes, err := back.remoteEthBackend.NodeInfo(ctx, &remoteproto.NodesInfoRequest{Limit: limit})
	if err != nil {
		return nil, fmt.Errorf("nodes info request error: %w", err)
	}

	if nodes == nil || len(nodes.NodesInfo) == 0 {
		return nil, errors.New("empty nodesInfo response")
	}

	ret := make([]p2p.NodeInfo, 0, len(nodes.NodesInfo))
	for _, node := range nodes.NodesInfo {
		var rawProtocols map[string]json.RawMessage
		if err = json.Unmarshal(node.Protocols, &rawProtocols); err != nil {
			return nil, fmt.Errorf("cannot decode protocols metadata: %w", err)
		}

		protocols := make(map[string]any, len(rawProtocols))
		for k, v := range rawProtocols {
			protocols[k] = v
		}

		ret = append(ret, p2p.NodeInfo{
			Enode:      node.Enode,
			ID:         node.Id,
			IP:         node.Enode,
			ENR:        node.Enr,
			ListenAddr: node.ListenerAddr,
			Name:       node.Name,
			Ports: struct {
				Discovery int `json:"discovery"`
				Listener  int `json:"listener"`
			}{
				Discovery: int(node.Ports.Discovery),
				Listener:  int(node.Ports.Listener),
			},
			Protocols: protocols,
		})
	}

	return ret, nil
}

func (back *RemoteBackend) AddPeer(ctx context.Context, request *remoteproto.AddPeerRequest) (*remoteproto.AddPeerReply, error) {
	result, err := back.remoteEthBackend.AddPeer(ctx, request)
	if err != nil {
		return nil, fmt.Errorf("ETHBACKENDClient.AddPeer() error: %w", err)
	}
	return result, nil
}

func (back *RemoteBackend) RemovePeer(ctx context.Context, request *remoteproto.RemovePeerRequest) (*remoteproto.RemovePeerReply, error) {
	result, err := back.remoteEthBackend.RemovePeer(ctx, request)
	if err != nil {
		return nil, fmt.Errorf("ETHBACKENDClient.RemovePeer() error: %w", err)
	}
	return result, nil
}

func (back *RemoteBackend) AddTrustedPeer(ctx context.Context, request *remoteproto.AddPeerRequest) (*remoteproto.AddPeerReply, error) {
	result, err := back.remoteEthBackend.AddTrustedPeer(ctx, request)
	if err != nil {
		return nil, fmt.Errorf("ETHBACKENDClient.AddTrustedPeer() error: %w", err)
	}
	return result, nil
}

func (back *RemoteBackend) RemoveTrustedPeer(ctx context.Context, request *remoteproto.RemovePeerRequest) (*remoteproto.RemovePeerReply, error) {
	result, err := back.remoteEthBackend.RemoveTrustedPeer(ctx, request)
	if err != nil {
		return nil, fmt.Errorf("ETHBACKENDClient.RemoveTrustedPeer() error: %w", err)
	}
	return result, nil
}

func (back *RemoteBackend) SetHead(ctx context.Context, request *remoteproto.SetHeadRequest) (*remoteproto.SetHeadReply, error) {
	result, err := back.remoteEthBackend.SetHead(ctx, request)
	if err != nil {
		return nil, fmt.Errorf("ETHBACKENDClient.SetHead() error: %w", err)
	}
	return result, nil
}

func (back *RemoteBackend) Peers(ctx context.Context) ([]*p2p.PeerInfo, error) {
	rpcPeers, err := back.remoteEthBackend.Peers(ctx, &emptypb.Empty{})
	if err != nil {
		return nil, fmt.Errorf("ETHBACKENDClient.Peers() error: %w", err)
	}

	peers := make([]*p2p.PeerInfo, 0, len(rpcPeers.Peers))

	for _, rpcPeer := range rpcPeers.Peers {
		peer := p2p.PeerInfo{
			ENR:   rpcPeer.Enr,
			Enode: rpcPeer.Enode,
			ID:    rpcPeer.Id,
			Name:  rpcPeer.Name,
			Caps:  rpcPeer.Caps,
			Network: struct {
				LocalAddress  string `json:"localAddress"`
				RemoteAddress string `json:"remoteAddress"`
				Inbound       bool   `json:"inbound"`
				Trusted       bool   `json:"trusted"`
				Static        bool   `json:"static"`
			}{
				LocalAddress:  rpcPeer.ConnLocalAddr,
				RemoteAddress: rpcPeer.ConnRemoteAddr,
				Inbound:       rpcPeer.ConnIsInbound,
				Trusted:       rpcPeer.ConnIsTrusted,
				Static:        rpcPeer.ConnIsStatic,
			},
			Protocols: nil,
		}

		peers = append(peers, &peer)
	}

	return peers, nil
}

func (back *RemoteBackend) TxnumReader() rawdbv3.TxNumsReader {
	return back.blockReader.TxnumReader()
}

func (back *RemoteBackend) BlockForTxNum(ctx context.Context, tx kv.Tx, txNum uint64) (uint64, bool, error) {
	return back.blockReader.BlockForTxNum(ctx, tx, txNum)
}

func (back *RemoteBackend) MinimumBlockAvailable(ctx context.Context, tx kv.Tx) (uint64, error) {
	return back.blockReader.MinimumBlockAvailable(ctx, tx)
}
