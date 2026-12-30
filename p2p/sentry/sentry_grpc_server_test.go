package sentry

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math/big"
	"net"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/time/rate"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/state/genesiswrite"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/direct"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/sentryproto"
	"github.com/erigontech/erigon/p2p"
	"github.com/erigontech/erigon/p2p/enode"
	"github.com/erigontech/erigon/p2p/forkid"
	"github.com/erigontech/erigon/p2p/protocols/eth"
	"github.com/erigontech/erigon/p2p/sentry/libsentry"
)

// Handles RLP encoding/decoding for p2p.Msg
type MockMsgReadWriter struct {
	readBuf  *bytes.Buffer
	writeBuf *bytes.Buffer
	readMu   sync.Mutex
	writeMu  sync.Mutex
}

func NewMockMsgReadWriter() *MockMsgReadWriter {
	return &MockMsgReadWriter{
		readBuf:  bytes.NewBuffer(nil),
		writeBuf: bytes.NewBuffer(nil),
	}
}

func (m *MockMsgReadWriter) ReadMsg() (p2p.Msg, error) {
	m.readMu.Lock()
	defer m.readMu.Unlock()

	s := rlp.NewStream(m.readBuf, 0)

	kind, _, err := s.Kind()
	if err != nil {
		return p2p.Msg{}, fmt.Errorf("failed to read RLP kind: %w", err)
	}
	if kind != rlp.List {
		return p2p.Msg{}, fmt.Errorf("expected RLP list, got %s", kind)
	}
	_, err = s.List()
	if err != nil {
		return p2p.Msg{}, fmt.Errorf("failed to read RLP list: %w", err)
	}

	code, err := s.Uint64()
	if err != nil {
		return p2p.Msg{}, fmt.Errorf("failed to read message code: %w", err)
	}

	payloadBytes, err := s.Bytes()
	if err != nil {
		return p2p.Msg{}, fmt.Errorf("failed to read payload bytes: %w", err)
	}

	if err := s.ListEnd(); err != nil {
		return p2p.Msg{}, fmt.Errorf("failed to end RLP list: %w", err)
	}

	return p2p.Msg{
		Code: code,
		Data: payloadBytes,
	}, nil
}

func (m *MockMsgReadWriter) WriteMsg(msg p2p.Msg) error {
	m.writeMu.Lock()
	defer m.writeMu.Unlock()

	// RLP encode the message code and payload as a list.
	buf := new(bytes.Buffer)
	err := rlp.Encode(buf, []any{msg.Code, msg.Data}) // Encode as a list [code, payload]
	if err != nil {
		return fmt.Errorf("failed to RLP encode message: %w", err)
	}

	m.writeBuf.Write(buf.Bytes())
	return nil
}

func (m *MockMsgReadWriter) ReadAllWritten() []byte {
	m.writeMu.Lock()
	defer m.writeMu.Unlock()
	b := m.writeBuf.Bytes()
	m.writeBuf.Reset()
	return b
}

func (m *MockMsgReadWriter) WriteToReadBuffer(data []byte) {
	m.readMu.Lock()
	defer m.readMu.Unlock()
	m.readBuf.Write(data)
}

func createDummyStatusData(networkID uint64, bestHash common.Hash, totalDifficulty *big.Int, genesisHash common.Hash, minimumBlockHeight uint64, maxBlockHeight uint64) *sentryproto.StatusData {
	return &sentryproto.StatusData{
		NetworkId:       networkID,
		TotalDifficulty: gointerfaces.ConvertUint256IntToH256(uint256.MustFromBig(totalDifficulty)),
		BestHash:        gointerfaces.ConvertHashToH256(bestHash),
		ForkData: &sentryproto.Forks{
			Genesis:     gointerfaces.ConvertHashToH256(genesisHash),
			HeightForks: []uint64{},
			TimeForks:   []uint64{},
		},
		MaxBlockHeight:     maxBlockHeight,
		MaxBlockTime:       0,
		MinimumBlockHeight: minimumBlockHeight,
	}
}

func TestHandShake69_ETH69ToETH69(t *testing.T) {
	t.Parallel()
	assert := assert.New(t)
	require := require.New(t)

	ctx := t.Context()

	// Sentry 1 (initiator)
	sentry1RW := NewMockMsgReadWriter()
	sentry1Status := createDummyStatusData(
		1, common.HexToHash("0x111"), big.NewInt(100), common.HexToHash("0xabc"), 1, 100,
	)

	// Sentry 2 (responder)
	sentry2RW := NewMockMsgReadWriter()
	sentry2Status := createDummyStatusData(
		1, common.HexToHash("0x222"), big.NewInt(100), common.HexToHash("0xabc"), 1, 100,
	)

	// Simulate Sentry 2 sending its status to Sentry 1
	sentry2EthStatus := &eth.StatusPacket69{
		ProtocolVersion: direct.ETH69,
		NetworkID:       sentry2Status.NetworkId,
		Genesis:         gointerfaces.ConvertH256ToHash(sentry2Status.ForkData.Genesis),
		ForkID:          forkid.NewIDFromForks(sentry2Status.ForkData.HeightForks, sentry2Status.ForkData.TimeForks, gointerfaces.ConvertH256ToHash(sentry2Status.ForkData.Genesis), sentry2Status.MaxBlockHeight, sentry2Status.MaxBlockTime),
		MinimumBlock:    sentry2Status.MinimumBlockHeight,
		LatestBlock:     sentry2Status.MaxBlockHeight,
		LatestBlockHash: gointerfaces.ConvertH256ToHash(sentry2Status.BestHash),
	}
	sentry2StatusBytes, err := rlp.EncodeToBytes(sentry2EthStatus)
	require.NoError(err)
	err = sentry2RW.WriteMsg(p2p.Msg{Code: eth.StatusMsg, Data: sentry2StatusBytes})
	require.NoError(err)
	sentry1RW.WriteToReadBuffer(sentry2RW.ReadAllWritten())

	// Simulate Sentry 1 sending its status to Sentry 2
	sentry1EthStatus := &eth.StatusPacket69{
		ProtocolVersion: direct.ETH69,
		NetworkID:       sentry1Status.NetworkId,
		Genesis:         gointerfaces.ConvertH256ToHash(sentry1Status.ForkData.Genesis),
		ForkID:          forkid.NewIDFromForks(sentry1Status.ForkData.HeightForks, sentry1Status.ForkData.TimeForks, gointerfaces.ConvertH256ToHash(sentry1Status.ForkData.Genesis), sentry1Status.MaxBlockHeight, sentry1Status.MaxBlockTime),
		MinimumBlock:    sentry1Status.MinimumBlockHeight,
		LatestBlock:     sentry1Status.MaxBlockHeight,
		LatestBlockHash: gointerfaces.ConvertH256ToHash(sentry1Status.BestHash),
	}
	sentry1StatusBytes, err := rlp.EncodeToBytes(sentry1EthStatus)
	require.NoError(err)
	err = sentry1RW.WriteMsg(p2p.Msg{Code: eth.StatusMsg, Data: sentry1StatusBytes})
	require.NoError(err)
	sentry2RW.WriteToReadBuffer(sentry1RW.ReadAllWritten())

	// Run ETH69 handshake for Sentry 1 in a goroutine
	var reply69_1 *eth.StatusPacket69
	var peerErr1 *p2p.PeerError
	wg := sync.WaitGroup{}
	wg.Go(func() {
		reply69_1, peerErr1 = handShake[eth.StatusPacket69](ctx, sentry1Status, sentry1RW, direct.ETH69, direct.ETH69, encodeStatusPacket69, compatStatusPacket69, handshakeTimeout)
	})

	// Run ETH69 handshake for Sentry 2 in a goroutine
	var reply69_2 *eth.StatusPacket69
	var peerErr2 *p2p.PeerError
	wg.Go(func() {
		reply69_2, peerErr2 = handShake[eth.StatusPacket69](ctx, sentry2Status, sentry2RW, direct.ETH69, direct.ETH69, encodeStatusPacket69, compatStatusPacket69, handshakeTimeout)
	})

	wg.Wait()

	assert.Nil(peerErr1)
	if assert.NotNil(reply69_1) {
		assert.Equal(sentry2Status.BestHash, gointerfaces.ConvertHashToH256(reply69_1.LatestBlockHash))
	}

	assert.Nil(peerErr2)
	if assert.NotNil(reply69_2) {
		assert.Equal(sentry1Status.BestHash, gointerfaces.ConvertHashToH256(reply69_2.LatestBlockHash))
	}

	// Verify that Sentry 1 sent its status
	sentBytes1 := sentry1RW.ReadAllWritten()
	assert.NotEmpty(sentBytes1)
	// Verify that Sentry 2 sent its status
	sentBytes2 := sentry2RW.ReadAllWritten()
	assert.NotEmpty(sentBytes2)
}

func TestHandShake69_ETH69ToETH68(t *testing.T) {
	t.Parallel()
	assert := assert.New(t)
	require := require.New(t)

	ctx := t.Context()

	// Sentry 1 (ETH69 initiator)
	sentry1RW := NewMockMsgReadWriter()
	sentry1Status := createDummyStatusData(
		1, common.HexToHash("0x111"), big.NewInt(100), common.HexToHash("0xabc"), 1, 100,
	)

	// Sentry 2 (ETH68 responder)
	sentry2RW := NewMockMsgReadWriter()
	sentry2Status := createDummyStatusData(
		1, common.HexToHash("0x222"), big.NewInt(90), common.HexToHash("0xabc"), 0, 90,
	)

	// Simulate Sentry 2 (ETH68) sending its status to Sentry 1 (ETH69)
	sentry2EthStatus := &eth.StatusPacket{
		ProtocolVersion: direct.ETH68,
		NetworkID:       sentry2Status.NetworkId,
		TD:              gointerfaces.ConvertH256ToUint256Int(sentry2Status.TotalDifficulty),
		Head:            gointerfaces.ConvertH256ToHash(sentry2Status.BestHash),
		Genesis:         gointerfaces.ConvertH256ToHash(sentry2Status.ForkData.Genesis),
		ForkID:          forkid.NewIDFromForks(sentry2Status.ForkData.HeightForks, sentry2Status.ForkData.TimeForks, gointerfaces.ConvertH256ToHash(sentry2Status.ForkData.Genesis), sentry2Status.MaxBlockHeight, sentry2Status.MaxBlockTime),
	}
	sentry2StatusBytes, err := rlp.EncodeToBytes(sentry2EthStatus)
	require.NoError(err)
	err = sentry2RW.WriteMsg(p2p.Msg{Code: eth.StatusMsg, Data: sentry2StatusBytes})
	require.NoError(err)
	sentry1RW.WriteToReadBuffer(sentry2RW.ReadAllWritten())

	// Simulate Sentry 1 (ETH69) sending its status to Sentry 2 (ETH68)
	sentry1EthStatus := &eth.StatusPacket69{
		ProtocolVersion: direct.ETH69,
		NetworkID:       sentry1Status.NetworkId,
		Genesis:         gointerfaces.ConvertH256ToHash(sentry1Status.ForkData.Genesis),
		ForkID:          forkid.NewIDFromForks(sentry1Status.ForkData.HeightForks, sentry1Status.ForkData.TimeForks, gointerfaces.ConvertH256ToHash(sentry1Status.ForkData.Genesis), sentry1Status.MaxBlockHeight, sentry1Status.MaxBlockTime),
		MinimumBlock:    sentry1Status.MinimumBlockHeight,
		LatestBlock:     sentry1Status.MaxBlockHeight,
		LatestBlockHash: gointerfaces.ConvertH256ToHash(sentry1Status.BestHash),
	}
	sentry1StatusBytes, err := rlp.EncodeToBytes(sentry1EthStatus)
	require.NoError(err)
	err = sentry1RW.WriteMsg(p2p.Msg{Code: eth.StatusMsg, Data: sentry1StatusBytes})
	require.NoError(err)
	sentry2RW.WriteToReadBuffer(sentry1RW.ReadAllWritten())

	// Run ETH69/ETH68 handshakes on both sides
	wg := sync.WaitGroup{}
	var peerErr1 *p2p.PeerError
	var peerErr2 *p2p.PeerError

	wg.Go(func() {
		_, peerErr1 = handShake[eth.StatusPacket69](ctx, sentry1Status, sentry1RW, direct.ETH69, direct.ETH68, encodeStatusPacket69, compatStatusPacket69, handshakeTimeout)
	})

	wg.Go(func() {
		_, peerErr2 = handShake[eth.StatusPacket](ctx, sentry2Status, sentry2RW, direct.ETH68, direct.ETH68, encodeStatusPacket, compatStatusPacket, handshakeTimeout)
	})

	wg.Wait()

	// fails because it expects ETH69 status but receives ETH68
	assert.NotNil(peerErr1)
	assert.NotNil(peerErr2)
}

// RLPReadWriter is a more robust mock for p2p.MsgReadWriter that uses channels for communication.
type RLPReadWriter struct {
	readCh  chan p2p.Msg
	writeCh chan p2p.Msg
	quit    chan struct{}
	// Added to collect written messages for assertion
	writtenMessagesMu sync.Mutex
	writtenMessages   []byte
}

func NewRLPReadWriter() *RLPReadWriter {
	return &RLPReadWriter{
		readCh:          make(chan p2p.Msg, 10),
		writeCh:         make(chan p2p.Msg, 10),
		quit:            make(chan struct{}),
		writtenMessages: make([]byte, 0),
	}
}

func (rw *RLPReadWriter) ReadMsg() (p2p.Msg, error) {
	select {
	case msg := <-rw.readCh:
		return msg, nil
	case <-rw.quit:
		return p2p.Msg{}, io.EOF
	}
}

func (rw *RLPReadWriter) WriteMsg(msg p2p.Msg) error {
	select {
	case rw.writeCh <- msg:
		// Store the written message for later assertion
		rw.writtenMessagesMu.Lock()
		defer rw.writtenMessagesMu.Unlock()
		// RLP encode the message code and payload for storage
		buf := new(bytes.Buffer)
		err := rlp.Encode(buf, []any{msg.Code, msg.Data})
		if err != nil {
			return fmt.Errorf("failed to RLP encode message for storage: %w", err)
		}
		rw.writtenMessages = append(rw.writtenMessages, buf.Bytes()...)
		return nil
	case <-rw.quit:
		return io.EOF
	}
}

func (rw *RLPReadWriter) Close() {
	close(rw.quit)
}

// ReadAllWritten collects all messages written to this RLPReadWriter.
func (rw *RLPReadWriter) ReadAllWritten() []byte {
	rw.writtenMessagesMu.Lock()
	defer rw.writtenMessagesMu.Unlock()
	b := rw.writtenMessages
	rw.writtenMessages = nil // Clear after reading
	return b
}

func TestHandShake69_ETH69ToETH69_WithRLP(t *testing.T) {
	t.Parallel()
	assert := assert.New(t)

	ctx := t.Context()

	// Sentry 1 (initiator)
	sentry1RW := NewRLPReadWriter()
	sentry1Status := createDummyStatusData(
		1, common.HexToHash("0x111"), big.NewInt(100), common.HexToHash("0xabc"), 1, 100,
	)

	// Sentry 2 (responder)
	sentry2RW := NewRLPReadWriter()
	sentry2Status := createDummyStatusData(
		1, common.HexToHash("0x222"), big.NewInt(100), common.HexToHash("0xabc"), 1, 100,
	)

	// Simulate the connection: Sentry1 writes to Sentry2's read channel, and vice versa
	var wg sync.WaitGroup

	var reply1 *eth.StatusPacket69
	var peerErr1 *p2p.PeerError
	wg.Go(func() {
		reply1, peerErr1 = handShake[eth.StatusPacket69](ctx, sentry1Status, sentry1RW, direct.ETH69, direct.ETH69, encodeStatusPacket69, compatStatusPacket69, handshakeTimeout)
	})

	var reply2 *eth.StatusPacket69
	var peerErr2 *p2p.PeerError
	wg.Go(func() {
		reply2, peerErr2 = handShake[eth.StatusPacket69](ctx, sentry2Status, sentry2RW, direct.ETH69, direct.ETH69, encodeStatusPacket69, compatStatusPacket69, handshakeTimeout)
	})

	// Exchange messages between the two RLPReadWriters
	// This simulates the underlying network communication
	go func() {
		for {
			select {
			case msg := <-sentry1RW.writeCh:
				sentry2RW.readCh <- msg
			case msg := <-sentry2RW.writeCh:
				sentry1RW.readCh <- msg
			case <-ctx.Done():
				return
			}
		}
	}()

	wg.Wait()

	assert.Nil(peerErr1)
	if assert.NotNil(reply1) {
		assert.Equal(sentry2Status.BestHash, gointerfaces.ConvertHashToH256(reply1.LatestBlockHash))
	}

	assert.Nil(peerErr2)
	if assert.NotNil(reply2) {
		assert.Equal(sentry1Status.BestHash, gointerfaces.ConvertHashToH256(reply2.LatestBlockHash))
	}

	// Verify that Sentry 1 sent its status
	sentBytes1 := sentry1RW.ReadAllWritten()
	assert.NotEmpty(sentBytes1)
	// Verify that Sentry 2 sent its status
	sentBytes2 := sentry2RW.ReadAllWritten()
	assert.NotEmpty(sentBytes2)
}

func TestHandShake_ETH69ToETH68_WithRLP(t *testing.T) {
	t.Parallel()
	assert := assert.New(t)

	ctx := t.Context()

	// Sentry 1 (ETH69 initiator)
	sentry1RW := NewRLPReadWriter()
	sentry1Status := createDummyStatusData(
		1, common.HexToHash("0x111"), big.NewInt(100), common.HexToHash("0xabc"), 1, 100,
	)

	// Sentry 2 (ETH68 responder)
	sentry2RW := NewRLPReadWriter()
	sentry2Status := createDummyStatusData(
		1, common.HexToHash("0x222"), big.NewInt(90), common.HexToHash("0xabc"), 0, 90,
	)

	var wg sync.WaitGroup
	var peerErr1 *p2p.PeerError
	var peerErr2 *p2p.PeerError

	wg.Go(func() {
		_, peerErr1 = handShake[eth.StatusPacket69](ctx, sentry1Status, sentry1RW, direct.ETH69, direct.ETH68, encodeStatusPacket69, compatStatusPacket69, handshakeTimeout)
	})

	wg.Go(func() {
		_, peerErr2 = handShake[eth.StatusPacket](ctx, sentry2Status, sentry2RW, direct.ETH68, direct.ETH68, encodeStatusPacket, compatStatusPacket, handshakeTimeout)
	})

	// Exchange messages between the two RLPReadWriters
	go func() {
		for {
			select {
			case msg := <-sentry1RW.writeCh:
				sentry2RW.readCh <- msg
			case msg := <-sentry2RW.writeCh:
				sentry1RW.readCh <- msg
			case <-ctx.Done():
				return
			}
		}
	}()

	wg.Wait()

	assert.NotNil(peerErr1)
	assert.NotNil(peerErr2)
}

func testSentryServer(db kv.Getter, genesis *types.Genesis, genesisHash common.Hash) *GrpcServer {
	s := &GrpcServer{
		ctx: context.Background(),
	}

	head := rawdb.ReadCurrentHeader(db)
	headTd, err := rawdb.ReadTd(db, head.Hash(), head.Number.Uint64())
	if err != nil {
		panic(err)
	}
	if headTd == nil {
		headTd = new(uint256.Int)
	}

	heightForks, timeForks := forkid.GatherForks(genesis.Config, genesis.Timestamp)
	s.statusData = &sentryproto.StatusData{
		NetworkId:       1,
		TotalDifficulty: gointerfaces.ConvertUint256IntToH256(headTd),
		BestHash:        gointerfaces.ConvertHashToH256(head.Hash()),
		MaxBlockHeight:  head.Number.Uint64(),
		MaxBlockTime:    head.Time,
		ForkData: &sentryproto.Forks{
			Genesis:     gointerfaces.ConvertHashToH256(genesisHash),
			HeightForks: heightForks,
			TimeForks:   timeForks,
		},
	}
	return s
}

func startHandshake(
	ctx context.Context,
	status *sentryproto.StatusData,
	pipe *p2p.MsgPipeRW,
	protocolVersion uint,
	errChan chan *p2p.PeerError,
) {
	go func() {
		_, err := handShake[eth.StatusPacket](ctx, status, pipe, protocolVersion, protocolVersion, encodeStatusPacket, compatStatusPacket, handshakeTimeout)
		errChan <- err
	}()
}

// Tests that peers are correctly accepted (or rejected) based on the advertised
// fork IDs in the protocol handshake.
func TestForkIDSplit68(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	testForkIDSplit(t, direct.ETH68)
}

func testForkIDSplit(t *testing.T, protocol uint) {
	var (
		ctx           = context.Background()
		configNoFork  = &chain.Config{HomesteadBlock: common.NewUint64(1), ChainID: uint256.NewInt(1)}
		configProFork = &chain.Config{
			ChainID:               uint256.NewInt(1),
			HomesteadBlock:        common.NewUint64(1),
			TangerineWhistleBlock: common.NewUint64(2),
			SpuriousDragonBlock:   common.NewUint64(2),
			ByzantiumBlock:        common.NewUint64(3),
		}
		dbNoFork  = temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
		dbProFork = temporaltest.NewTestDB(t, datadir.New(t.TempDir()))

		gspecNoFork  = &types.Genesis{Config: configNoFork}
		gspecProFork = &types.Genesis{Config: configProFork}

		genesisNoFork  = genesiswrite.MustCommitGenesis(gspecNoFork, dbNoFork)
		genesisProFork = genesiswrite.MustCommitGenesis(gspecProFork, dbProFork)
	)

	var s1, s2 *GrpcServer

	err := dbNoFork.Update(context.Background(), func(tx kv.RwTx) error {
		s1 = testSentryServer(tx, gspecNoFork, genesisNoFork.Hash())
		return nil
	})
	require.NoError(t, err)
	err = dbProFork.Update(context.Background(), func(tx kv.RwTx) error {
		s2 = testSentryServer(tx, gspecProFork, genesisProFork.Hash())
		return nil
	})
	require.NoError(t, err)

	// Both nodes should allow the other to connect (same genesis, next fork is the same)
	p2pNoFork, p2pProFork := p2p.MsgPipe()
	defer p2pNoFork.Close()
	defer p2pProFork.Close()

	errc := make(chan *p2p.PeerError, 2)
	startHandshake(ctx, s1.GetStatus(), p2pNoFork, protocol, errc)
	startHandshake(ctx, s2.GetStatus(), p2pProFork, protocol, errc)

	for range 2 {
		select {
		case err := <-errc:
			if err != nil {
				t.Fatalf("frontier nofork <-> profork failed: %v", err)
			}
		case <-time.After(250 * time.Millisecond):
			t.Fatalf("frontier nofork <-> profork handler timeout")
		}
	}

	// Progress into Homestead. Fork's match, so we don't care what the future holds
	s1.statusData.MaxBlockHeight = 1
	s2.statusData.MaxBlockHeight = 1

	startHandshake(ctx, s1.GetStatus(), p2pNoFork, protocol, errc)
	startHandshake(ctx, s2.GetStatus(), p2pProFork, protocol, errc)

	for range 2 {
		select {
		case err := <-errc:
			if err != nil {
				t.Fatalf("homestead nofork <-> profork failed: %v", err)
			}
		case <-time.After(250 * time.Millisecond):
			t.Fatalf("frontier nofork <-> profork handler timeout")
		}
	}

	// Progress into Spurious. Forks mismatch, signalling differing chains, reject
	s1.statusData.MaxBlockHeight = 2
	s2.statusData.MaxBlockHeight = 2

	// Both nodes should allow the other to connect (same genesis, next fork is the same)
	startHandshake(ctx, s1.GetStatus(), p2pNoFork, protocol, errc)
	startHandshake(ctx, s2.GetStatus(), p2pProFork, protocol, errc)

	var successes int
	for range 2 {
		select {
		case err := <-errc:
			if err == nil {
				successes++
				if successes == 2 { // Only one side disconnects
					t.Fatalf("fork ID rejection didn't happen")
				}
			}
		case <-time.After(250 * time.Millisecond):
			t.Fatalf("split peers not rejected")
		}
	}
}

func TestSentryServerImpl_SetStatusInitPanic(t *testing.T) {
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("panic during server initialization")
		}
	}()

	configNoFork := &chain.Config{HomesteadBlock: common.NewUint64(1), ChainID: uint256.NewInt(1)}
	dbNoFork := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	gspecNoFork := &types.Genesis{Config: configNoFork}
	genesisNoFork := genesiswrite.MustCommitGenesis(gspecNoFork, dbNoFork)
	ss := &GrpcServer{p2p: &p2p.Config{}}

	_, err := ss.SetStatus(context.Background(), &sentryproto.StatusData{
		ForkData: &sentryproto.Forks{Genesis: gointerfaces.ConvertHashToH256(genesisNoFork.Hash())},
	})
	if err == nil {
		t.Fatalf("error expected")
	}

	// Should not panic here.
	_, err = ss.SetStatus(context.Background(), &sentryproto.StatusData{
		ForkData: &sentryproto.Forks{Genesis: gointerfaces.ConvertHashToH256(genesisNoFork.Hash())},
	})
	if err == nil {
		t.Fatalf("error expected")
	}
}

// newTestPeerInfoWithEth returns a peer with a completed ETH handshake.
func newTestPeerInfoWithEth(t *testing.T) (*PeerInfo, [64]byte) {
	t.Helper()
	return testPeerWithInfo(t, 1, nil)
}

func testPeerWithInfo(t *testing.T, key byte, info func([64]byte) any) (*PeerInfo, [64]byte) {
	t.Helper()
	pubkey := [64]byte{key}
	id := enode.ID{}
	copy(id[:], pubkey[:])

	caps := []p2p.Cap{
		{Name: eth.ProtocolName, Version: direct.ETH68},
	}
	protocols := []p2p.Protocol{
		{Name: eth.ProtocolName, Version: direct.ETH68, Length: eth.ProtocolLengths[direct.ETH68], PeerInfo: info},
	}
	peer := p2p.NewPeerWithProtocols(id, pubkey, "test-peer", caps, protocols, false)

	rw := NewRLPReadWriter()
	t.Cleanup(rw.Close)

	pi := NewPeerInfo(peer, rw)
	// Stop the per-peer worker goroutine started by NewPeerInfo.
	t.Cleanup(pi.Close)
	pi.SetEthProtocol(direct.ETH68)

	return pi, pubkey
}

func freshNewBlockHashesMsg(t *testing.T, entries int) p2p.Msg {
	t.Helper()
	pkt := make(eth.NewBlockHashesPacket, entries)
	for i := range pkt {
		pkt[i].Number = uint64(i)
		pkt[i].Hash[0] = byte(i)
	}
	b, err := rlp.EncodeToBytes(pkt)
	require.NoError(t, err)
	return p2p.Msg{
		Code: eth.NewBlockHashesMsg,
		Data: b,
	}
}

// TestRunPeer_OversizedNewBlockHashesKicksPeer verifies the sentry framing
// layer drops an oversized NewBlockHashes packet and disconnects the peer
// before the payload is forwarded to any subscriber.
func TestRunPeer_OversizedNewBlockHashesKicksPeer(t *testing.T) {
	t.Parallel()

	peerInfo, peerID := newTestPeerInfoWithEth(t)
	rw := NewRLPReadWriter()
	t.Cleanup(rw.Close)
	logger := log.Root()

	sendCh := make(chan struct{}, 1)
	send := func(msgId sentryproto.MessageId, peerID [64]byte, b []byte) { sendCh <- struct{}{} }
	hasSubscribers := func(msgId sentryproto.MessageId) bool { return true }

	oversize := make([]byte, maxNewBlockHashesBytes+1)
	rw.readCh <- p2p.Msg{
		Code: eth.NewBlockHashesMsg,
		Data: oversize,
	}

	peerCap := p2p.Cap{Name: eth.ProtocolName, Version: direct.ETH68}
	errCh := make(chan *p2p.PeerError, 1)
	go func() {
		errCh <- runPeer(t.Context(), peerID, peerCap, rw, peerInfo, send, hasSubscribers, logger)
	}()

	select {
	case peerErr := <-errCh:
		require.NotNil(t, peerErr, "expected a PeerError for oversized NewBlockHashes")
		assert.Equal(t, p2p.PeerErrorMessageSizeLimit, peerErr.Code)
	case <-time.After(5 * time.Second):
		t.Fatal("runPeer did not return within timeout")
	}

	select {
	case <-sendCh:
		t.Fatal("oversized NewBlockHashes must not be forwarded to subscribers")
	default:
	}
}

// TestRunPeer_TooManyNewBlockHashesEntriesKicksPeer verifies a packet that
// stays under the byte cap but carries more than maxBlockHashesPerMsg entries
// is rejected and the peer disconnected.
func TestRunPeer_TooManyNewBlockHashesEntriesKicksPeer(t *testing.T) {
	t.Parallel()

	peerInfo, peerID := newTestPeerInfoWithEth(t)
	rw := NewRLPReadWriter()
	t.Cleanup(rw.Close)
	logger := log.Root()

	sendCh := make(chan struct{}, 1)
	send := func(msgId sentryproto.MessageId, peerID [64]byte, b []byte) { sendCh <- struct{}{} }
	hasSubscribers := func(msgId sentryproto.MessageId) bool { return true }

	msg := freshNewBlockHashesMsg(t, maxBlockHashesPerMsg+1)
	require.LessOrEqual(t, len(msg.Data), maxNewBlockHashesBytes, "packet must pass the byte cap to exercise the entry cap")
	rw.readCh <- msg

	peerCap := p2p.Cap{Name: eth.ProtocolName, Version: direct.ETH68}
	errCh := make(chan *p2p.PeerError, 1)
	go func() {
		errCh <- runPeer(t.Context(), peerID, peerCap, rw, peerInfo, send, hasSubscribers, logger)
	}()

	select {
	case peerErr := <-errCh:
		require.NotNil(t, peerErr, "expected a PeerError for too many NewBlockHashes entries")
		assert.Equal(t, p2p.PeerErrorMessageSizeLimit, peerErr.Code)
	case <-time.After(5 * time.Second):
		t.Fatal("runPeer did not return within timeout")
	}

	select {
	case <-sendCh:
		t.Fatal("over-cap NewBlockHashes must not be forwarded to subscribers")
	default:
	}
}

// TestRunPeer_NewBlockHashesFloodKicksPeer verifies a peer flooding compliant
// NewBlockHashes packets past the per-peer rate limit is disconnected.
func TestRunPeer_NewBlockHashesFloodKicksPeer(t *testing.T) {
	t.Parallel()

	peerInfo, peerID := newTestPeerInfoWithEth(t)
	rw := NewRLPReadWriter()
	t.Cleanup(rw.Close)
	logger := log.Root()

	send := func(msgId sentryproto.MessageId, peerID [64]byte, b []byte) {}
	hasSubscribers := func(msgId sentryproto.MessageId) bool { return true }

	peerCap := p2p.Cap{Name: eth.ProtocolName, Version: direct.ETH68}
	errCh := make(chan *p2p.PeerError, 1)
	go func() {
		errCh <- runPeer(t.Context(), peerID, peerCap, rw, peerInfo, send, hasSubscribers, logger)
	}()

	assertKicked := func(peerErr *p2p.PeerError) {
		require.NotNil(t, peerErr, "expected a PeerError for NewBlockHashes flood")
		assert.Equal(t, p2p.PeerErrorInvalidMessage, peerErr.Code)
	}

	for range blockAnnouncementsBurst + 10 {
		select {
		case rw.readCh <- freshNewBlockHashesMsg(t, 1):
		case peerErr := <-errCh:
			assertKicked(peerErr)
			return
		case <-time.After(5 * time.Second):
			t.Fatal("timed out feeding NewBlockHashes packets")
		}
	}

	select {
	case peerErr := <-errCh:
		assertKicked(peerErr)
	case <-time.After(5 * time.Second):
		t.Fatal("runPeer did not kick flooding peer within timeout")
	}
}

// TestRunPeer_NormalNewBlockHashesForwarded verifies compliant NewBlockHashes
// traffic is forwarded to subscribers and not penalized.
func TestRunPeer_NormalNewBlockHashesForwarded(t *testing.T) {
	t.Parallel()

	peerInfo, peerID := newTestPeerInfoWithEth(t)
	rw := NewRLPReadWriter()
	t.Cleanup(rw.Close)
	logger := log.Root()

	const want = 5
	sent := make(chan struct{}, want)
	send := func(msgId sentryproto.MessageId, peerID [64]byte, b []byte) { sent <- struct{}{} }
	hasSubscribers := func(msgId sentryproto.MessageId) bool { return true }

	peerCap := p2p.Cap{Name: eth.ProtocolName, Version: direct.ETH68}
	errCh := make(chan *p2p.PeerError, 1)
	go func() {
		errCh <- runPeer(t.Context(), peerID, peerCap, rw, peerInfo, send, hasSubscribers, logger)
	}()

	for range want {
		rw.readCh <- freshNewBlockHashesMsg(t, 1)
	}

	for range want {
		select {
		case <-sent:
		case peerErr := <-errCh:
			t.Fatalf("runPeer kicked peer for compliant NewBlockHashes traffic: %v", peerErr)
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for forwarded NewBlockHashes")
		}
	}
}

func TestRunPeer_NewBlockFloodKicksPeer(t *testing.T) {
	for _, subscribers := range []bool{true, false} {
		t.Run(fmt.Sprintf("subscribers=%t", subscribers), func(t *testing.T) {
			peerInfo, peerID := newTestPeerInfoWithEth(t)
			rw := NewMockMsgReadWriter()
			for range 40 {
				require.NoError(t, rw.WriteMsg(p2p.Msg{
					Code: eth.NewBlockMsg, Data: []byte{0xc0},
				}))
			}
			rw.WriteToReadBuffer(rw.ReadAllWritten())
			forwarded := 0
			peerErr := runPeer(t.Context(), peerID, p2p.Cap{Name: eth.ProtocolName, Version: direct.ETH68},
				rw, peerInfo, func(sentryproto.MessageId, [64]byte, []byte) { forwarded++ },
				func(sentryproto.MessageId) bool { return subscribers }, log.Root())
			require.NotNil(t, peerErr)
			require.Equal(t, p2p.PeerErrorInvalidMessage, peerErr.Code)
			if subscribers {
				require.Positive(t, forwarded)
				require.Less(t, forwarded, 40)
			} else {
				require.Zero(t, forwarded)
			}
		})
	}
}

// An Erigon peer in fast catch-up announces every 32 blocks, which can exceed the rate.
func TestRunPeer_BlockRangeUpdateBurstIsDroppedWithoutDisconnect(t *testing.T) {
	peerInfo, peerID := newTestPeerInfoWithEth(t)
	rw := NewMockMsgReadWriter()
	for range 40 {
		require.NoError(t, rw.WriteMsg(p2p.Msg{
			Code: eth.BlockRangeUpdateMsg, Data: []byte{0xc0},
		}))
	}
	rw.WriteToReadBuffer(rw.ReadAllWritten())
	forwarded := 0
	peerErr := runPeer(t.Context(), peerID, p2p.Cap{Name: eth.ProtocolName, Version: direct.ETH69},
		rw, peerInfo, func(sentryproto.MessageId, [64]byte, []byte) { forwarded++ },
		func(sentryproto.MessageId) bool { return true }, log.Root())
	require.NotNil(t, peerErr)
	require.Equal(t, p2p.PeerErrorMessageReceive, peerErr.Code, "the peer stays until its stream ends")
	require.ErrorIs(t, peerErr.Err, io.EOF)
	require.GreaterOrEqual(t, forwarded, blockAnnouncementsBurst)
	require.Less(t, forwarded, 40)
}

func TestRunPeer_PacesPooledTransactionRequestsPerPeer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const burst = pooledTxRequestsBurst
		for _, tc := range []struct {
			requests       int
			hasSubscribers bool
			wantForwarded  int
		}{
			{requests: burst + 1, hasSubscribers: true, wantForwarded: burst},
			// The second peer gets a fresh burst before the clock advances.
			{requests: burst, hasSubscribers: true, wantForwarded: burst},
			{requests: burst + 1, hasSubscribers: false, wantForwarded: 0},
		} {
			peer, id := newTestPeerInfoWithEth(t)
			rw := NewMockMsgReadWriter()
			for range tc.requests {
				require.NoError(t, rw.WriteMsg(p2p.Msg{Code: eth.GetPooledTransactionsMsg}))
			}
			rw.WriteToReadBuffer(rw.ReadAllWritten())
			forwarded := 0
			start := time.Now()
			peerErr := runPeer(t.Context(), id, p2p.Cap{Name: eth.ProtocolName, Version: peer.EthProtocol()},
				rw, peer, func(msgID sentryproto.MessageId, _ [64]byte, _ []byte) {
					require.Equal(t, sentryproto.MessageId_GET_POOLED_TRANSACTIONS_66, msgID)
					forwarded++
				}, func(sentryproto.MessageId) bool { return tc.hasSubscribers }, log.Root())
			require.ErrorIs(t, peerErr.Err, io.EOF)
			require.Equal(t, tc.wantForwarded, forwarded)
			require.Equal(t, start, time.Now())
		}
	})
}

func TestRunPeer_PooledRequestsLetBlockRepliesThrough(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		peer, id := newTestPeerInfoWithEth(t)
		rw := peer.rw.(*RLPReadWriter)
		const (
			burst    = pooledTxRequestsBurst
			requests = 4 * 12 // Each 100 KiB pool announcement can trigger 12 requests of up to 256 hashes.
			interval = 100 * time.Millisecond
		)
		rw.readCh = make(chan p2p.Msg, requests+1)
		for i := range requests {
			rw.readCh <- p2p.Msg{Code: eth.GetPooledTransactionsMsg, Data: []byte{byte(i)}}
		}
		rw.readCh <- p2p.Msg{Code: eth.BlockHeadersMsg}

		forwarded := make(chan byte, requests+1)
		var headers bool
		go func() {
			_ = runPeer(t.Context(), id, p2p.Cap{Name: eth.ProtocolName, Version: peer.EthProtocol()}, rw, peer,
				func(msgID sentryproto.MessageId, _ [64]byte, data []byte) {
					switch msgID {
					case sentryproto.MessageId_GET_POOLED_TRANSACTIONS_66:
						forwarded <- data[0]
					case sentryproto.MessageId_BLOCK_HEADERS_66:
						headers = true
					}
				}, func(sentryproto.MessageId) bool { return true }, log.Root())
		}()

		synctest.Wait()
		require.True(t, headers, "block headers arrive while excess transaction requests wait for credit")
		require.Len(t, forwarded, burst)
		time.Sleep(interval)
		synctest.Wait()
		require.Len(t, forwarded, burst+1)
		time.Sleep((requests - burst - 1) * interval)
		synctest.Wait()
		require.Len(t, forwarded, requests)
		for i := range requests {
			require.Equal(t, byte(i), <-forwarded)
		}

		rw.readCh <- p2p.Msg{Code: eth.GetPooledTransactionsMsg, Data: []byte{requests}}
		synctest.Wait()
		peer.Remove(p2p.NewPeerError(p2p.PeerErrorDiscReason, p2p.DiscRequested, nil, "test"))
		time.Sleep(interval)
		synctest.Wait()
		require.Empty(t, forwarded, "removing the peer cancels a deferred request")
	})
}

func TestRunPeer_ServerShutdownCancelsQueuedPooledRequests(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		peer, id := newTestPeerInfoWithEth(t)
		rw := peer.rw.(*RLPReadWriter)
		var forwarded int
		go func() {
			_ = runPeer(ctx, id, p2p.Cap{Name: eth.ProtocolName, Version: peer.EthProtocol()}, rw, peer,
				func(sentryproto.MessageId, [64]byte, []byte) { forwarded++ },
				func(sentryproto.MessageId) bool { return true }, log.Root())
		}()

		for range pooledTxRequestsBurst + 1 {
			rw.readCh <- p2p.Msg{Code: eth.GetPooledTransactionsMsg}
		}
		synctest.Wait()
		require.Equal(t, pooledTxRequestsBurst, forwarded)

		// Keep ReadMsg blocked so only server shutdown can cancel the queued request.
		cancel()
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()
		require.Equal(t, pooledTxRequestsBurst, forwarded, "the worker must drop the queued request on shutdown")
	})
}

func TestPooledTxRequestsBurstAfterIdle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var forwarded int
		q := pooledTxRequests{
			limiter: rate.NewLimiter(pooledTxRequestsRate, pooledTxRequestsBurst),
			send: func([]byte) {
				time.Sleep(time.Millisecond)
				forwarded++
			},
		}
		// The first burst starts the worker. After idle, the peer has full credit again.
		for _, requests := range []int{pooledTxRequestsBurst + 1, pooledTxRequestsBurst} {
			for range requests {
				q.forward(t.Context(), []byte{1})
			}
			time.Sleep(time.Minute)
			synctest.Wait()
			require.Equal(t, requests, forwarded)
			forwarded = 0
		}
	})
}

func TestPooledTxRequestsPreserveOrderWhileSending(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		var forwarded [][]byte
		q := pooledTxRequests{
			limiter: rate.NewLimiter(1, 1),
			send: func(data []byte) {
				if len(data) == 0 {
					<-release
				}
				forwarded = append(forwarded, data)
			},
		}
		q.forward(t.Context(), []byte{1})
		q.forward(t.Context(), nil)
		// Let the limiter refill while the worker is still sending the empty request.
		time.Sleep(2 * time.Second)
		q.forward(t.Context(), []byte{3})
		close(release)
		synctest.Wait()
		require.Equal(t, [][]byte{{1}, nil, {3}}, forwarded)
		require.Zero(t, q.outstanding.Load())
	})
}

func TestPooledTxRequestsKeepUpWithAnnouncements(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var forwarded int
		q := pooledTxRequests{
			limiter: rate.NewLimiter(pooledTxRequestsRate, pooledTxRequestsBurst),
			send:    func([]byte) { forwarded++ },
		}
		const (
			interval = 100 * time.Millisecond
			requests = int(time.Minute / interval)
		)
		for range requests {
			q.forward(t.Context(), nil)
			time.Sleep(interval)
		}
		synctest.Wait()
		require.Equal(t, requests, forwarded)
	})
}

func TestPooledTxRequestsLimitEncodedSize(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const maxRequestID = ^uint64(0)
		atLimit, err := rlp.EncodeToBytes([]any{maxRequestID, make([]common.Hash, 4096)})
		require.NoError(t, err)
		overLimit := make([]byte, len(atLimit)+1)
		var forwarded []int
		q := pooledTxRequests{
			limiter: rate.NewLimiter(1, 1),
			send:    func(data []byte) { forwarded = append(forwarded, len(data)) },
		}

		q.forward(t.Context(), overLimit)
		q.forward(t.Context(), atLimit)
		synctest.Wait()
		require.Equal(t, []int{len(atLimit)}, forwarded, "an oversized request must leave credit for a full announcement")

		q.forward(t.Context(), atLimit)
		q.forward(t.Context(), overLimit)
		require.Equal(t, int32(1), q.outstanding.Load(), "an oversized request must not enter the queue")
		time.Sleep(2 * time.Second)
		synctest.Wait()
		require.Equal(t, []int{len(atLimit), len(atLimit)}, forwarded, "queued requests obey the same size limit")
	})
}

func TestPooledTxRequestsForwardBeforePeerTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		var forwarded []byte
		var lastForwarded time.Duration
		q := pooledTxRequests{
			limiter: rate.NewLimiter(pooledTxRequestsRate, pooledTxRequestsBurst),
			send: func(data []byte) {
				forwarded = append(forwarded, data[0])
				lastForwarded = time.Since(start)
			},
		}
		data := []byte{1}
		for range pooledTxRequestsBurst + 1 {
			q.forward(t.Context(), data)
		}
		synctest.Wait() // The worker holds one request while waiting for credit.
		for range pooledTxRequestsQueueSize {
			q.forward(t.Context(), data)
		}
		// Reusing the read buffer for the excess request must leave queued data intact.
		data[0] = 2
		q.forward(t.Context(), data)
		time.Sleep(time.Hour)
		synctest.Wait()
		const accepted = pooledTxRequestsBurst + 1 + pooledTxRequestsQueueSize
		require.Equal(t, bytes.Repeat([]byte{1}, accepted), forwarded)
		require.Less(t, lastForwarded, 5*time.Second)
	})
}

func TestWritePeer_PacesPooledTransactionBytes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ss := &GrpcServer{logger: log.New()}
		peer, _ := newTestPeerInfoWithEth(t)
		other, _ := newTestPeerInfoWithEth(t)
		writes, otherWrites := new(countingMsgReadWriter), new(countingMsgReadWriter)
		peer.rw, other.rw = writes, otherWrites
		packet := make([]byte, eth.ProtocolMaxMsgSize)
		next := packet[:256*1024]
		ss.writePeer("", peer, eth.PooledTransactionsMsg, packet, 0)
		ss.writePeer("", peer, eth.PooledTransactionsMsg, next, 0)
		synctest.Wait()
		ss.writePeer("", peer, eth.GetBlockHeadersMsg, nil, 0)
		ss.writePeer("", other, eth.PooledTransactionsMsg, next, 0)

		synctest.Wait()
		require.Equal(t, 2, writes.count(), "a block request can pass a reply waiting for bandwidth")
		require.Equal(t, 1, otherWrites.count())
		time.Sleep(249 * time.Millisecond)
		synctest.Wait()
		require.Equal(t, 2, writes.count())
		time.Sleep(time.Millisecond)
		synctest.Wait()
		require.Equal(t, 3, writes.count())

		ss.writePeer("", peer, eth.PooledTransactionsMsg, next, 0)
		synctest.Wait()
		require.Equal(t, len(next), peer.queuedBytes, "a reply waiting for credit stays in the queue byte budget")
		closedAt := time.Now()
		peer.Close()
		synctest.Wait()
		require.Zero(t, peer.queuedBytes, "closing the connection releases deferred replies")
		require.Equal(t, closedAt, time.Now(), "closing the connection interrupts the bandwidth wait")
		time.Sleep(250 * time.Millisecond)
		synctest.Wait()
		require.Equal(t, 3, writes.count(), "closing the connection cancels pending writes")
	})
}

func TestWritePeer_PacesPooledRepliesWhenWriterResumes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ss := &GrpcServer{logger: log.New()}
		peer, _ := newTestPeerInfoWithEth(t)
		wire := peer.rw.(*RLPReadWriter).writeCh
		peer.pooledReplyBytes.SetBurst(4)
		peer.pooledReplyBytes.SetLimit(4)
		resume := blockPeerWorker(t, peer, 0)
		oversized := make([]byte, 5)
		first, second, third := []byte{1, 1, 1, 1}, []byte{2, 2, 2, 2}, []byte{3}
		for _, data := range [][]byte{oversized, first, second, third} {
			ss.writePeer("", peer, eth.PooledTransactionsMsg, data, 0)
		}
		ss.writePeer("", peer, eth.BlockHeadersMsg, nil, 0)
		time.Sleep(3 * time.Second)
		resume()
		synctest.Wait()
		require.Len(t, wire, 2, "the writer drops the oversized reply and sends the first valid reply and block headers")
		require.Equal(t, first, (<-wire).Data)
		require.EqualValues(t, eth.BlockHeadersMsg, (<-wire).Code)

		time.Sleep(250 * time.Millisecond)
		synctest.Wait()
		require.Empty(t, wire, "the smaller reply must wait for the earlier reply")
		time.Sleep(750 * time.Millisecond)
		synctest.Wait()
		require.Len(t, wire, 1)
		require.Equal(t, second, (<-wire).Data)
		time.Sleep(250 * time.Millisecond)
		synctest.Wait()
		require.Len(t, wire, 1)
		require.Equal(t, third, (<-wire).Data)
	})
}

func newGetBlockHeadersReadWriter(t *testing.T, requests int) *MockMsgReadWriter {
	t.Helper()
	rw := NewMockMsgReadWriter()
	for requestID := range requests {
		require.NoError(t, p2p.Send(rw, eth.GetBlockHeadersMsg, &eth.GetBlockHeadersPacket66{
			RequestId: uint64(requestID),
			GetBlockHeadersPacket: &eth.GetBlockHeadersPacket{
				Origin:  eth.HashOrNumber{Number: 1024},
				Amount:  eth.MaxHeadersServe,
				Reverse: true,
			},
		}))
	}
	rw.WriteToReadBuffer(rw.ReadAllWritten())
	return rw
}

func TestRunPeer_SequentialGetBlockHeaders(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		peerInfo, peerID := newTestPeerInfoWithEth(t)
		client, server := p2p.MsgPipe()
		t.Cleanup(func() { require.NoError(t, client.Close()) })
		done := make(chan *p2p.PeerError, 1)
		send := func(_ sentryproto.MessageId, _ [64]byte, payload []byte) {
			var request eth.GetBlockHeadersPacket66
			if !assert.NoError(t, rlp.DecodeBytes(payload, &request)) {
				_ = server.Close()
				return
			}
			header := &types.Header{}
			header.Number.SetUint64(request.Origin.Number)
			assert.NoError(t, p2p.Send(server, eth.BlockHeadersMsg, &eth.BlockHeadersPacket66{
				RequestId:          request.RequestId,
				BlockHeadersPacket: eth.BlockHeadersPacket{header},
			}))
		}
		go func() {
			done <- runPeer(t.Context(), peerID, p2p.Cap{Name: eth.ProtocolName, Version: direct.ETH69},
				server, peerInfo, send, func(sentryproto.MessageId) bool { return true }, log.Root())
			_ = server.Close()
		}()

		for requestID := range uint64(100) {
			require.NoError(t, p2p.Send(client, eth.GetBlockHeadersMsg, &eth.GetBlockHeadersPacket66{
				RequestId: requestID,
				GetBlockHeadersPacket: &eth.GetBlockHeadersPacket{
					Origin: eth.HashOrNumber{Number: requestID}, Amount: 1,
				},
			}))
			require.NoError(t, p2p.ExpectMsg(client, eth.BlockHeadersMsg, &eth.BlockHeadersPacket66{
				RequestId:          requestID,
				BlockHeadersPacket: eth.BlockHeadersPacket{{Number: *uint256.NewInt(requestID)}},
			}), "request %d", requestID)
			time.Sleep(50 * time.Millisecond)
		}
		require.NoError(t, client.Close())
		peerErr := <-done
		require.NotNil(t, peerErr)
		require.Equal(t, p2p.PeerErrorMessageReceive, peerErr.Code)
		require.ErrorIs(t, peerErr.Err, p2p.ErrPipeClosed)
	})
}

func TestRunPeer_GetBlockHeadersFloodThrottled(t *testing.T) {
	for _, subscribers := range []bool{true, false} {
		t.Run(fmt.Sprintf("subscribers=%t", subscribers), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				peerInfo, peerID := newTestPeerInfoWithEth(t)
				rw := newGetBlockHeadersReadWriter(t, 40)
				forwarded := 0
				started := time.Now()
				send := func(sentryproto.MessageId, [64]byte, []byte) {
					forwarded++
					if forwarded == 30 {
						time.Sleep(100 * time.Millisecond)
					}
					if forwarded == 31 {
						assert.Equal(t, 100*time.Millisecond, time.Since(started))
					}
				}
				peerErr := runPeer(t.Context(), peerID, p2p.Cap{Name: eth.ProtocolName, Version: direct.ETH69},
					rw, peerInfo, send, func(sentryproto.MessageId) bool { return subscribers }, log.Root())
				require.NotNil(t, peerErr)
				require.Equal(t, p2p.PeerErrorMessageReceive, peerErr.Code)
				require.ErrorIs(t, peerErr.Err, io.EOF)
				require.Equal(t, time.Second, time.Since(started))
				if subscribers {
					require.Equal(t, 40, forwarded)
				} else {
					require.Zero(t, forwarded)
				}
			})
		})
	}
}

func TestRunPeer_GetBlockHeadersBurstPreservesOtherPeerRequests(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		ss := &GrpcServer{}
		server, client := libsentry.NewSentryStream[*sentryproto.InboundMessage](t.Context())
		defer server.Close()
		defer ss.addMessagesStream([]sentryproto.MessageId{sentryproto.MessageId_GET_BLOCK_HEADERS_66}, server)()

		started := time.Now()
		done := make(chan *p2p.PeerError, 1)
		for i, requests := range []int{1, libsentry.MessagesQueueSize, 1} {
			peerInfo, peerID := newTestPeerInfoWithEth(t)
			peerID[0] = byte(i + 1)
			rw := newGetBlockHeadersReadWriter(t, requests)
			if i == 1 {
				go func() {
					done <- runPeer(ctx, peerID, p2p.Cap{Name: eth.ProtocolName, Version: direct.ETH69},
						rw, peerInfo, ss.send, ss.hasSubscribers, log.Root())
				}()
				synctest.Wait()
				continue
			}
			peerErr := runPeer(ctx, peerID, p2p.Cap{Name: eth.ProtocolName, Version: direct.ETH69},
				rw, peerInfo, ss.send, ss.hasSubscribers, log.Root())
			require.NotNil(t, peerErr)
			require.Equal(t, p2p.PeerErrorMessageReceive, peerErr.Code)
			require.ErrorIs(t, peerErr.Err, io.EOF)
		}
		cancel()
		peerErr := <-done
		require.NotNil(t, peerErr)
		require.Equal(t, p2p.PeerErrorDiscReason, peerErr.Code)
		require.ErrorIs(t, peerErr.Err, context.Canceled)
		require.Equal(t, started, time.Now())
		server.Close()
		var peers [][64]byte
		for {
			message, err := client.Recv()
			if err != nil {
				require.ErrorIs(t, err, io.EOF)
				break
			}
			peers = append(peers, gointerfaces.ConvertH512ToHash(message.PeerId))
		}
		require.Equal(t, 32, len(peers))
		require.Equal(t, [64]byte{1}, peers[0])
		require.Equal(t, [64]byte{3}, peers[len(peers)-1])
	})
}

func TestSentryServer_BoundsQueuedPayloadBytes(t *testing.T) {
	ss := &GrpcServer{}
	server, client := libsentry.NewSentryStream[*sentryproto.InboundMessage](t.Context())
	defer ss.addMessagesStream([]sentryproto.MessageId{sentryproto.MessageId_NEW_BLOCK_66}, server)()
	data := make([]byte, eth.ProtocolMaxMsgSize)
	for range 20 {
		ss.send(sentryproto.MessageId_NEW_BLOCK_66, [64]byte{}, data)
	}
	server.Close()
	var queuedBytes, count int
	for {
		message, err := client.Recv()
		if err != nil {
			require.ErrorIs(t, err, io.EOF)
			break
		}
		queuedBytes += len(message.Data)
		count++
	}
	require.Equal(t, 6, count)
	require.LessOrEqual(t, queuedBytes, libsentry.MessagesQueueByteLimit)
}

func TestSentryServer_BoundsMixedUploadRequestBytes(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ss := &GrpcServer{}
	ids := []sentryproto.MessageId{
		sentryproto.MessageId_GET_BLOCK_BODIES_66,
		sentryproto.MessageId_GET_RECEIPTS_66,
	}
	server, client := libsentry.NewSentryStream[*sentryproto.InboundMessage](ctx)
	defer server.Close()
	defer ss.addMessagesStream(ids, server)()
	data, err := rlp.EncodeToBytes(&eth.GetBlockBodiesPacket66{
		RequestId:            1,
		GetBlockBodiesPacket: make(eth.GetBlockBodiesPacket, 317700),
	})
	require.NoError(t, err)
	require.LessOrEqual(t, len(data), eth.ProtocolMaxMsgSize)
	var receipts eth.GetReceiptsPacket66
	require.NoError(t, rlp.DecodeBytes(data, &receipts))
	const flood = 20
	for i := range flood {
		ss.send(ids[i%len(ids)], [64]byte{byte(i)}, data)
	}
	server.Close()
	var queuedBytes int
	messages := make([]*sentryproto.InboundMessage, 0, 6)
	for {
		message, err := client.Recv()
		if err != nil {
			require.ErrorIs(t, err, io.EOF)
			break
		}
		queuedBytes += len(message.Data)
		messages = append(messages, message)
	}
	require.LessOrEqual(t, queuedBytes, libsentry.MessagesQueueByteLimit)
	require.Len(t, messages, 6)
	for i, message := range messages {
		sequence := flood - len(messages) + i
		require.Equal(t, [64]byte{byte(sequence)}, gointerfaces.ConvertH512ToHash(message.PeerId))
		require.Equal(t, ids[sequence%len(ids)], message.Id)
	}
}

// minimalP2PServer returns an un-networked p2p.Server (no discovery, no
// dial, no listener) suitable for tests that only need a non-nil Server
// to inject into a GrpcServer.
func minimalP2PServer(t *testing.T) *p2p.Server {
	t.Helper()
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	return &p2p.Server{Config: p2p.Config{
		PrivateKey:      key,
		MaxPeers:        1,
		MaxPendingPeers: 1,
		NoDiscovery:     true,
		NoDial:          true,
	}}
}

// minimalP2PServerWithListener returns a p2p.Server bound to an ephemeral
// loopback port. The bound address lets lifecycle tests observe Stop by
// dialling the port: connect succeeds while the listener is up and is
// refused once the Server has shut it down. Avoids relying on Start-after-
// Stop, which p2p.Server documents as unsupported.
func minimalP2PServerWithListener(t *testing.T) *p2p.Server {
	t.Helper()
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	return &p2p.Server{Config: p2p.Config{
		PrivateKey:      key,
		MaxPeers:        1,
		MaxPendingPeers: 1,
		NoDiscovery:     true,
		NoDial:          true,
		ListenAddr:      "127.0.0.1:0",
	}}
}

// listenerReachable returns true if a TCP dial to the given peer-server's
// listener succeeds within 200ms. Used by lifecycle tests to verify Stop
// without depending on Start-after-Stop.
func listenerReachable(t *testing.T, srv *p2p.Server) bool {
	t.Helper()
	addr := srv.NodeInfo().ListenAddr
	dialer := net.Dialer{Timeout: 200 * time.Millisecond}
	c, err := dialer.DialContext(t.Context(), "tcp", addr)
	if err != nil {
		return false
	}
	c.Close()
	return true
}

// TestGrpcServer_SetP2PServer_FlagsAndIdempotency verifies the SetP2PServer
// hook flips the external flag correctly and refuses a second injection.
func TestGrpcServer_SetP2PServer_FlagsAndIdempotency(t *testing.T) {
	srv := minimalP2PServer(t)
	ss := &GrpcServer{statusReady: make(chan struct{})}

	require.NoError(t, ss.SetP2PServer(srv))
	require.True(t, ss.external)
	require.Same(t, srv, ss.getP2PServer())

	// A second SetP2PServer must error — ownership is decided up front.
	require.Error(t, ss.SetP2PServer(srv))
}

func TestGrpcServer_PeersFiltersByProtocol(t *testing.T) {
	srv := minimalP2PServer(t)
	ss := &GrpcServer{
		statusReady: make(chan struct{}),
		ethVersion:  direct.ETH68,
		Protocols:   []p2p.Protocol{{Name: eth.ProtocolName, Version: direct.ETH68}},
	}
	ss.peers.Store(NewPeerStore())
	require.NoError(t, ss.SetP2PServer(srv))

	store := ss.peers.Load()

	// Owned-by-this-sentry: protocol matches.
	owned, _ := newTestPeerInfoWithEth(t)
	var ownedKey [64]byte
	ownedKey[0] = 0x42
	store.peers[ownedKey] = owned

	// Owned-by-another-sentry: eth Run for a different version populated
	// this PeerInfo (shared PeerStore in shared-Server mode).
	otherVersion, _ := testPeerWithInfo(t, 2, nil)
	otherVersion.protocol = direct.ETH69
	var otherKey [64]byte
	otherKey[0] = 0x44
	store.peers[otherKey] = otherVersion

	reply, err := ss.Peers(context.Background(), nil)
	require.NoError(t, err)
	require.Len(t, reply.Peers, 1, "only the entry matching this sentry's eth version should be reported")
	require.Equal(t, owned.peer.Info().ID, reply.Peers[0].Id)
}

// TestGrpcServer_CloseDoesNotStopExternalServer verifies that GrpcServer.Close
// leaves an externally-injected Server running — the coordinator owns its
// lifecycle. We dial the listener before and after Close: it must still
// accept connections after Close because the external Server is alive.
func TestGrpcServer_CloseDoesNotStopExternalServer(t *testing.T) {
	srv := minimalP2PServerWithListener(t)
	require.NoError(t, srv.Start(context.Background(), log.Root()))
	t.Cleanup(srv.Stop)

	ss := &GrpcServer{statusReady: make(chan struct{})}
	require.NoError(t, ss.SetP2PServer(srv))
	require.True(t, listenerReachable(t, srv), "listener should be up before Close")

	ss.Close()

	require.True(t, listenerReachable(t, srv),
		"GrpcServer.Close must not stop an externally-injected p2p.Server")
}

// TestGrpcServer_CloseStopsOwnedServer covers the inverse: when the
// GrpcServer created its own Server (legacy lazy path), Close stops it.
// We dial the listener after Close and expect the connection to be refused.
func TestGrpcServer_CloseStopsOwnedServer(t *testing.T) {
	srv := minimalP2PServerWithListener(t)
	require.NoError(t, srv.Start(context.Background(), log.Root()))

	ss := &GrpcServer{statusReady: make(chan struct{})}
	ss.p2pServerLock.Lock()
	ss.p2pServer = srv
	ss.p2pServerLock.Unlock()
	require.True(t, listenerReachable(t, srv), "listener should be up before Close")

	ss.Close()

	require.False(t, listenerReachable(t, srv),
		"GrpcServer.Close (owned server) must close the listener")
}

func TestGrpcServer_PenalizePeerConcurrentWithStatusUpdate(t *testing.T) {
	ss := &GrpcServer{statusReady: make(chan struct{})}
	ss.peers.Store(NewPeerStore())
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 100 {
			ss.statusDataLock.Lock()
			ss.statusData = &sentryproto.StatusData{NetworkId: 1}
			ss.statusDataLock.Unlock()
		}
	}()
	for range 100 {
		_, err := ss.PenalizePeer(context.Background(), &sentryproto.PenalizePeerRequest{PeerId: gointerfaces.ConvertHashToH512([64]byte{1})})
		require.NoError(t, err)
	}
	<-done
}

// TestGrpcServer_AwaitStatus_ReturnsExistingImmediately covers the fast path
// where a *usable* statusData (statusUsable: NetworkId != 0 && ForkData != nil)
// has already been populated by SetStatus.
func TestGrpcServer_AwaitStatus_ReturnsExistingImmediately(t *testing.T) {
	ss := &GrpcServer{
		ctx:         context.Background(),
		statusReady: make(chan struct{}),
		statusData: &sentryproto.StatusData{
			NetworkId: 42,
			ForkData:  &sentryproto.Forks{},
		},
	}
	got := ss.awaitStatus(2 * time.Second)
	require.NotNil(t, got)
	require.Equal(t, uint64(42), got.NetworkId)
}

// TestGrpcServer_AwaitStatus_IgnoresPartialStatus exercises the validity
// gate shared with SetStatus: a non-nil but partial statusData (missing
// ForkData / zero NetworkId) must NOT be returned to handshakers — they
// would proceed with garbage and fail the eth handshake anyway.
func TestGrpcServer_AwaitStatus_IgnoresPartialStatus(t *testing.T) {
	ss := &GrpcServer{
		ctx:         context.Background(),
		statusReady: make(chan struct{}),
		statusData:  &sentryproto.StatusData{NetworkId: 42}, // ForkData nil
	}
	got := ss.awaitStatus(50 * time.Millisecond)
	require.Nil(t, got, "partial status (no ForkData) must not satisfy awaitStatus")
}

// TestGrpcServer_AwaitStatus_TimesOutWhenUnset verifies that awaitStatus
// returns nil when SetStatus never arrives, so Protocol.Run can bail out
// after the configured window instead of blocking forever.
func TestGrpcServer_AwaitStatus_TimesOutWhenUnset(t *testing.T) {
	ss := &GrpcServer{
		ctx:         context.Background(),
		statusReady: make(chan struct{}),
	}
	start := time.Now()
	got := ss.awaitStatus(50 * time.Millisecond)
	require.Nil(t, got)
	require.GreaterOrEqual(t, time.Since(start), 50*time.Millisecond)
}

// TestGrpcServer_AwaitStatus_UnblocksOnSetStatus verifies that awaitStatus
// returns the freshly-set statusData as soon as the statusReady signal fires
// — the central startup-window fix.
func TestGrpcServer_AwaitStatus_UnblocksOnSetStatus(t *testing.T) {
	ss := &GrpcServer{
		ctx:         context.Background(),
		statusReady: make(chan struct{}),
	}
	go func() {
		time.Sleep(20 * time.Millisecond)
		ss.statusDataLock.Lock()
		ss.statusData = &sentryproto.StatusData{
			NetworkId: 7,
			ForkData:  &sentryproto.Forks{},
		}
		ss.statusDataLock.Unlock()
		close(ss.statusReady)
	}()
	got := ss.awaitStatus(2 * time.Second)
	require.NotNil(t, got)
	require.Equal(t, uint64(7), got.NetworkId)
}

// TestGrpcServer_SetStatus_NilStatusReadyIsSafe guards against panics in
// callers that instantiate GrpcServer directly without using NewGrpcServer
// (some tests do this). SetStatus closes the statusReady channel; close(nil)
// would panic, so the close is nil-guarded.
func TestGrpcServer_SetStatus_NilStatusReadyIsSafe(t *testing.T) {
	srv := minimalP2PServer(t)
	require.NoError(t, srv.Start(context.Background(), log.Root()))
	t.Cleanup(srv.Stop)

	// Build a minimal but valid status payload (genesis + empty forks lists).
	configNoFork := &chain.Config{HomesteadBlock: common.NewUint64(1), ChainID: uint256.NewInt(1)}
	dbNoFork := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	gspecNoFork := &types.Genesis{Config: configNoFork}
	genesisNoFork := genesiswrite.MustCommitGenesis(gspecNoFork, dbNoFork)

	ss := &GrpcServer{} // zero-value statusReady (nil channel)
	require.NoError(t, ss.SetP2PServer(srv))

	require.NotPanics(t, func() {
		_, _ = ss.SetStatus(context.Background(), &sentryproto.StatusData{
			ForkData: &sentryproto.Forks{Genesis: gointerfaces.ConvertHashToH256(genesisNoFork.Hash())},
		})
	})
}

// TestGrpcServer_SetStatus_RejectsNilForkData covers the gRPC-entrypoint
// hardening: SetStatus is reachable over the wire from cmd/sentry, so a
// malformed StatusData (nil or missing ForkData) must return an error
// instead of nil-panicking on the ForkData dereference.
func TestGrpcServer_SetStatus_RejectsNilForkData(t *testing.T) {
	ss := &GrpcServer{statusReady: make(chan struct{})}

	// Nil StatusData.
	require.NotPanics(t, func() {
		_, err := ss.SetStatus(context.Background(), nil)
		require.Error(t, err)
	})

	// Non-nil StatusData but nil ForkData.
	require.NotPanics(t, func() {
		_, err := ss.SetStatus(context.Background(), &sentryproto.StatusData{NetworkId: 1})
		require.Error(t, err)
	})
}

// TestGrpcServer_SetP2PServer_RejectsNil guards the lifecycle invariant
// flagged by review: a nil server flipping external=true would later
// cause Close() to skip Stop() on whatever Server the lazy SetStatus path
// built — a real listener/goroutine leak. Reject at the door instead.
func TestGrpcServer_SetP2PServer_RejectsNil(t *testing.T) {
	ss := &GrpcServer{statusReady: make(chan struct{})}
	require.Error(t, ss.SetP2PServer(nil))
	require.False(t, ss.external, "external must not flip when SetP2PServer rejects the input")
}

// mockPeerEventsStream is a minimal sentryproto.Sentry_PeerEventsServer
// implementation that collects sent PeerEvents in-memory.
type mockPeerEventsStream struct {
	grpc.ServerStream
	sending      sync.Mutex
	pauseConnect <-chan struct{}
	ctx          context.Context
	events       []*sentryproto.PeerEvent
}

func (m *mockPeerEventsStream) Send(e *sentryproto.PeerEvent) error {
	if !m.sending.TryLock() {
		return fmt.Errorf("concurrent PeerEvents.Send")
	}
	defer m.sending.Unlock()
	if m.pauseConnect != nil && e.EventId == sentryproto.PeerEvent_Connect {
		select {
		case <-m.pauseConnect:
		case <-m.ctx.Done():
			return m.ctx.Err()
		}
	}
	m.events = append(m.events, e)
	return nil
}
func (m *mockPeerEventsStream) Context() context.Context { return m.ctx }

// TestGrpcServer_FindBestPeersWithPermit_FiltersVersion verifies that
// findBestPeersWithPermit only considers peers whose negotiated eth version
// matches the sentry's own ethVersion when the shared PeerStore is in use.
func TestGrpcServer_FindBestPeersWithPermit_FiltersVersion(t *testing.T) {
	ss := &GrpcServer{
		statusReady: make(chan struct{}),
		ethVersion:  direct.ETH68,
	}
	ss.peers.Store(NewPeerStore())
	store := ss.peers.Load()

	// ETH68 peer — should be selected.
	pi68, _ := newTestPeerInfoWithEth(t)
	var key68 [64]byte
	key68[0] = 0x11
	store.peers[key68] = pi68

	// ETH69 peer — must be ignored by this ETH68 sentry.
	pi69, _ := newTestPeerInfoWithEth(t)
	pi69.protocol = direct.ETH69
	var key69 [64]byte
	key69[0] = 0x22
	store.peers[key69] = pi69

	got := ss.findBestPeersWithPermit(10)
	require.Len(t, got, 1, "findBestPeersWithPermit must only return peers matching this sentry's eth version")
	require.Same(t, pi68, got[0])
}

// TestGrpcServer_FindPeerByMinBlock_FiltersVersion verifies that
// findPeerByMinBlock skips peers from other eth protocol versions in the
// shared PeerStore.
func TestGrpcServer_FindPeerByMinBlock_FiltersVersion(t *testing.T) {
	ss := &GrpcServer{
		statusReady: make(chan struct{}),
		ethVersion:  direct.ETH68,
	}
	ss.peers.Store(NewPeerStore())
	store := ss.peers.Load()

	// ETH69 peer with a known min block — if the filter is absent, the
	// ETH68 sentry would select this peer for GetBlockHeaders and encode
	// the request with ETH68 codes, causing a protocol error on the
	// remote side.
	pi69, _ := newTestPeerInfoWithEth(t)
	pi69.protocol = direct.ETH69
	pi69.minBlock = 0 // minBlock 0 satisfies any findPeerByMinBlock(0) call
	var key69 [64]byte
	key69[0] = 0x11
	store.peers[key69] = pi69

	_, found := ss.findPeerByMinBlock(0)
	require.False(t, found, "findPeerByMinBlock must not return a peer from a different eth version")
}

func TestPeerEventsDirectLargeReplay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		ss := &GrpcServer{ctx: ctx, ethVersion: direct.ETH68}
		store := NewPeerStore()
		ss.SetSharedPeerStore(store)
		expected := make(map[[64]byte]bool)
		for i := range libsentry.MessagesQueueSize/2 + 1 {
			id := [64]byte{byte(i), byte(i >> 8)}
			expected[id] = true
			store.peers[id] = &PeerInfo{protocol: direct.ETH68, peer: p2p.NewPeerWithProtocols(enode.ID{}, id, "peer", nil, nil, false)}
		}
		client, err := direct.NewSentryClientDirect(direct.ETH68, ss)
		require.NoError(t, err)
		stream, err := client.PeerEvents(ctx, &sentryproto.PeerEventsRequest{})
		require.NoError(t, err)
		synctest.Wait()
		for len(expected) > 0 {
			event, err := stream.Recv()
			require.NoError(t, err)
			require.Equal(t, sentryproto.PeerEvent_Connect, event.EventId)
			id := gointerfaces.ConvertH512ToHash(event.PeerId)
			require.True(t, expected[id])
			delete(expected, id)
		}

		// Leave another replay blocked on its transport. Stopping only the
		// server must release both subscriptions even if the client is idle.
		idleCtx, stopIdle := context.WithCancel(t.Context())
		defer stopIdle()
		_, err = client.PeerEvents(idleCtx, &sentryproto.PeerEventsRequest{})
		require.NoError(t, err)
		synctest.Wait()
		require.Len(t, store.subscribers, 2)
		cancel()
		synctest.Wait()
		require.Empty(t, store.subscribers)
	})
}

func TestPeerEventsDisconnectDuringReplay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		ss := &GrpcServer{ctx: ctx, ethVersion: direct.ETH68}
		store := NewPeerStore()
		ss.SetSharedPeerStore(store)
		pi, id := newTestPeerInfoWithEth(t)
		store.peers[id] = pi
		resume := make(chan struct{})
		slow := &mockPeerEventsStream{ctx: ctx, pauseConnect: resume}
		fast := &mockPeerEventsStream{ctx: ctx}
		done := make(chan error, 3)
		for _, stream := range []*mockPeerEventsStream{slow, fast} {
			go func() { done <- ss.PeerEvents(nil, stream) }()
		}
		synctest.Wait()
		ss.statusData = &sentryproto.StatusData{NetworkId: 1}
		_, penaltyErr := ss.PenalizePeer(ctx, &sentryproto.PenalizePeerRequest{PeerId: gointerfaces.ConvertHashToH512(id)})
		require.NoError(t, penaltyErr)
		synctest.Wait()
		fastCount := len(fast.events)
		// The same ID reconnects on a different ETH version. Neither its
		// live events nor late cleanup of the old session may leak through.
		other := &GrpcServer{ctx: ctx, ethVersion: direct.ETH69}
		other.SetSharedPeerStore(store)
		live := &mockPeerEventsStream{ctx: ctx}
		go func() { done <- other.PeerEvents(nil, live) }()
		synctest.Wait()
		replacement, err := other.connectPeer(pi.peer, pi.rw, 1, 100)
		require.Nil(t, err)
		defer replacement.Close()
		require.Equal(t, uint64(1), replacement.MinBlock())
		require.Equal(t, uint64(100), replacement.Height())
		_, duplicateErr := other.connectPeer(pi.peer, pi.rw, 2, 200)
		require.NotNil(t, duplicateErr)
		ss.deletePeerInfo(pi)
		require.Same(t, replacement, other.getPeer(id))
		other.deletePeerInfo(replacement)
		close(resume)
		synctest.Wait()
		cancel()
		for range 3 {
			require.NoError(t, <-done)
		}
		require.Equal(t, 2, fastCount, "the slow stream must not block other subscribers")
		for _, stream := range []*mockPeerEventsStream{slow, fast, live} {
			require.Len(t, stream.events, 2)
			for _, event := range stream.events {
				require.Equal(t, id, gointerfaces.ConvertH512ToHash(event.PeerId))
			}
			require.Equal(t, sentryproto.PeerEvent_Connect, stream.events[0].EventId)
			require.Equal(t, sentryproto.PeerEvent_Disconnect, stream.events[1].EventId)
		}
	})
}

func TestPeerEventsOverflowDuringReplay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ss := &GrpcServer{ctx: t.Context(), ethVersion: direct.ETH68}
		store := NewPeerStore()
		ss.SetSharedPeerStore(store)
		pi, id := newTestPeerInfoWithEth(t)
		store.peers[id] = pi
		// The transport only cancels a flow-controlled Send after the handler returns.
		transport, cancel := context.WithCancel(t.Context())
		defer cancel()
		slow := &mockPeerEventsStream{ctx: transport, pauseConnect: make(chan struct{})}
		done := make(chan error, 1)
		go func() {
			done <- ss.PeerEvents(nil, slow)
			cancel()
		}()
		synctest.Wait()
		store.mu.Lock()
		before := peerEventOverflows.GetValue()
		for range libsentry.MessagesQueueSize/2 + 1 {
			store.notify(pi, sentryproto.PeerEvent_Disconnect)
		}
		n := len(store.subscribers)
		store.mu.Unlock()
		require.Zero(t, n)
		synctest.Wait()
		require.Len(t, done, 1)
		require.Equal(t, codes.ResourceExhausted, status.Code(<-done))
		require.Empty(t, store.subscribers)
		require.Equal(t, before+1, peerEventOverflows.GetValue())
	})
}

// TestGrpcServer_PeerEvents_ReplayFiltersByVersion verifies that the
// replay pass inside PeerEvents only emits Connect events for peers
// whose negotiated eth version matches this sentry's ethVersion.
func TestGrpcServer_PeerEvents_ReplayFiltersByVersion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()

		ss := &GrpcServer{ctx: ctx, ethVersion: direct.ETH68}
		store := NewPeerStore()
		ss.SetSharedPeerStore(store)
		key68, key69 := [64]byte{0x10}, [64]byte{0x20}
		for id, version := range map[[64]byte]uint{key68: direct.ETH68, key69: direct.ETH69} {
			store.peers[id] = &PeerInfo{protocol: version, peer: p2p.NewPeerWithProtocols(enode.ID{}, id, "peer", nil, nil, false)}
		}

		streamCtx, streamCancel := context.WithCancel(ctx)
		stream := &mockPeerEventsStream{ctx: streamCtx}

		done := make(chan error, 1)
		go func() { done <- ss.PeerEvents(nil, stream) }()

		synctest.Wait()
		streamCancel()
		require.NoError(t, <-done)

		require.Len(t, stream.events, 1)
		require.Equal(t, key68, gointerfaces.ConvertH512ToHash(stream.events[0].PeerId))
		require.Equal(t, sentryproto.PeerEvent_Connect, stream.events[0].EventId)
	})
}

// countingMsgReadWriter counts WriteMsg calls; ReadMsg is never used by the
// outbound write path under test.
type countingMsgReadWriter struct {
	mu     sync.Mutex
	writes int
}

func (w *countingMsgReadWriter) ReadMsg() (p2p.Msg, error) {
	return p2p.Msg{}, io.EOF
}

func (w *countingMsgReadWriter) WriteMsg(msg p2p.Msg) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.writes++
	return nil
}

func (w *countingMsgReadWriter) count() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.writes
}

// TestGrpcServer_SendMessageById_SharedStore_NoDuplicateWrites: in shared
// p2p.Server mode there is one GrpcServer per eth version, all backed by one
// PeerStore, and clients (e.g. the txpool) fan SendMessageById out across
// every sentry. The message must reach the peer once — via the sentry whose
// version the peer negotiated — not once per sentry.
func TestGrpcServer_SendMessageById_SharedStore_NoDuplicateWrites(t *testing.T) {
	shared := NewPeerStore()
	versions := []uint{direct.ETH69, direct.ETH70, direct.ETH71}
	servers := make([]*GrpcServer, 0, len(versions))
	for _, v := range versions {
		ss := &GrpcServer{
			statusReady: make(chan struct{}),
			ethVersion:  v,
			logger:      log.New(),
			Protocols: []p2p.Protocol{{
				Name:    eth.ProtocolName,
				Version: v,
			}},
		}
		ss.peers.Store(NewPeerStore())
		ss.SetSharedPeerStore(shared)
		servers = append(servers, ss)
	}

	pi, peerID := newTestPeerInfoWithEth(t)
	rw := &countingMsgReadWriter{}
	pi.rw = rw
	pi.SetEthProtocol(direct.ETH70)
	store := servers[0].peers.Load()
	store.mu.Lock()
	store.peers[peerID] = pi
	store.mu.Unlock()

	req := &sentryproto.SendMessageByIdRequest{
		PeerId: gointerfaces.ConvertHashToH512(peerID),
		Data: &sentryproto.OutboundMessageData{
			Id:   sentryproto.MessageId_NEW_POOLED_TRANSACTION_HASHES_68,
			Data: []byte{0xc0},
		},
	}
	for _, ss := range servers {
		_, err := ss.SendMessageById(context.Background(), req)
		require.NoError(t, err)
	}

	// Writes happen on the peer's async worker; wait for the first, then
	// allow a settle window to catch duplicates from the other sentries.
	require.Eventually(t, func() bool { return rw.count() >= 1 }, time.Second, 5*time.Millisecond)
	time.Sleep(100 * time.Millisecond)
	require.Equal(t, 1, rw.count(), "peer negotiated eth/70: only the eth/70 sentry must write")
}

func enqueueTestTask(pi *PeerInfo, size int, run func()) {
	pi.enqueueTask(peerTask{run: run, size: size}, log.New())
}

// blockPeerWorker runs a task with a size-byte payload that holds the peer's
// worker until the returned function is called.
func blockPeerWorker(t *testing.T, pi *PeerInfo, size int) func() {
	t.Helper()
	started := make(chan struct{})
	release := make(chan struct{})
	enqueueTestTask(pi, size, func() {
		close(started)
		<-release
	})
	<-started
	unblock := sync.OnceFunc(func() { close(release) })
	t.Cleanup(unblock)
	return unblock
}

func TestPeerInfo_BoundsQueuedBytes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pi, _ := newTestPeerInfoWithEth(t)
		unblock := blockPeerWorker(t, pi, eth.ProtocolMaxMsgSize)

		const size = 2 * 1024 * 1024
		const tasks = 12
		var ran []int
		for i := range tasks {
			enqueueTestTask(pi, size, func() { ran = append(ran, i) })
			require.LessOrEqual(t, pi.queuedBytes, peerTasksByteLimit)
		}
		kept := peerTasksByteLimit / size
		require.Len(t, pi.tasks, kept)
		require.Equal(t, kept*size, pi.queuedBytes)

		unblock()
		synctest.Wait()
		require.Zero(t, pi.queuedBytes)
		expected := make([]int, 0, kept)
		for i := tasks - kept; i < tasks; i++ {
			expected = append(expected, i)
		}
		require.Equal(t, expected, ran, "the newest tasks within the byte budget must run in order")
	})
}

func TestPeerInfo_AdmitsMaxSizeMessage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pi, _ := newTestPeerInfoWithEth(t)
		unblock := blockPeerWorker(t, pi, 0)

		for range 4 {
			enqueueTestTask(pi, 4*1024*1024, func() {})
		}
		ran := false
		enqueueTestTask(pi, eth.ProtocolMaxMsgSize, func() { ran = true })
		require.LessOrEqual(t, pi.queuedBytes, peerTasksByteLimit)

		unblock()
		synctest.Wait()
		require.True(t, ran, "a maximum-size message must be queued and run")
		require.Zero(t, pi.queuedBytes)
	})
}

func TestPeerInfo_DropsMessageAboveByteLimit(t *testing.T) {
	pi, _ := newTestPeerInfoWithEth(t)
	blockPeerWorker(t, pi, 0)

	enqueueTestTask(pi, 1, func() {})
	enqueueTestTask(pi, peerTasksByteLimit+1, func() {})
	require.Len(t, pi.tasks, 1)
	require.Equal(t, 1, pi.queuedBytes)
}

func TestPeerInfo_CountEvictionReleasesBytes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pi, _ := newTestPeerInfoWithEth(t)
		unblock := blockPeerWorker(t, pi, 0)

		for range peerTasksQueueSize {
			enqueueTestTask(pi, 1, func() {})
		}
		require.Len(t, pi.tasks, peerTasksQueueSize/2)
		require.Equal(t, peerTasksQueueSize/2, pi.queuedBytes)

		unblock()
		synctest.Wait()
		require.Zero(t, pi.queuedBytes)
	})
}

func TestPeerInfo_EnqueueAfterRemoveLeavesNoQueuedBytes(t *testing.T) {
	pi, _ := newTestPeerInfoWithEth(t)
	// Keep the writer from draining any task that slips through after removal.
	blockPeerWorker(t, pi, 0)

	cancel := pi.ctxCancel
	pi.ctxCancel = func() {
		assert.Nil(t, pi.RemoveReason(), "removal is published after the writer is canceled")
		cancel()
	}
	pi.Remove(p2p.NewPeerError(p2p.PeerErrorDiscReason, p2p.DiscRequested, nil, "test"))
	pi.ctxCancel = cancel

	enqueueTestTask(pi, 1024, func() {})
	require.Empty(t, pi.tasks)
	require.Zero(t, pi.queuedBytes)
}

func TestRunPeer_InvalidMessageCodeKicksPeer(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		version uint
		code    uint64
	}{
		{name: "unassigned code on eth/68", version: direct.ETH68, code: 0x0b},
		{name: "NewBlock on eth/69", version: direct.ETH69, code: eth.NewBlockMsg},
		{name: "NewBlockHashes on eth/69", version: direct.ETH69, code: eth.NewBlockHashesMsg},
		{name: "NewBlock on eth/71", version: direct.ETH71, code: eth.NewBlockMsg},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			peerInfo, peerID := newTestPeerInfoWithEth(t)
			rw := NewRLPReadWriter()
			t.Cleanup(rw.Close)

			sendCh := make(chan struct{}, 1)
			send := func(msgId sentryproto.MessageId, peerID [64]byte, b []byte) { sendCh <- struct{}{} }
			hasSubscribers := func(msgId sentryproto.MessageId) bool { return true }

			payload := []byte{0xc0}
			rw.readCh <- p2p.Msg{
				Code: tt.code,
				Data: payload,
			}

			peerCap := p2p.Cap{Name: eth.ProtocolName, Version: tt.version}
			errCh := make(chan *p2p.PeerError, 1)
			go func() {
				errCh <- runPeer(t.Context(), peerID, peerCap, rw, peerInfo, send, hasSubscribers, log.Root())
			}()

			select {
			case peerErr := <-errCh:
				require.NotNil(t, peerErr)
				assert.Equal(t, p2p.PeerErrorInvalidMessage, peerErr.Code)
			case <-time.After(5 * time.Second):
				t.Fatal("runPeer did not disconnect the peer")
			}

			select {
			case <-sendCh:
				t.Fatal("message with an invalid code must not be forwarded to subscribers")
			default:
			}
		})
	}
}

func TestRunPeer_EveryAssignedCodeIsHandled(t *testing.T) {
	t.Parallel()
	for version, codes := range eth.ToProto {
		for code := range codes {
			if code == eth.StatusMsg || (version >= direct.ETH69 && (code == eth.NewBlockMsg || code == eth.NewBlockHashesMsg)) {
				continue
			}
			t.Run(fmt.Sprintf("eth%d/0x%02x", version, code), func(t *testing.T) {
				t.Parallel()
				peerInfo, peerID := newTestPeerInfoWithEth(t)
				rw := NewMockMsgReadWriter()
				require.NoError(t, rw.WriteMsg(p2p.Msg{Code: code, Data: []byte{0xc0}}))
				rw.WriteToReadBuffer(rw.ReadAllWritten())
				peerErr := runPeer(t.Context(), peerID, p2p.Cap{Name: eth.ProtocolName, Version: version}, rw, peerInfo,
					func(sentryproto.MessageId, [64]byte, []byte) {}, func(sentryproto.MessageId) bool { return false }, log.Root())
				require.NotNil(t, peerErr)
				require.Equal(t, p2p.PeerErrorMessageReceive, peerErr.Code, peerErr.Error())
				require.ErrorIs(t, peerErr.Err, io.EOF)
			})
		}
	}
}

type blockedFailingWriter struct {
	countingMsgReadWriter
	release chan struct{}
}

func (w *blockedFailingWriter) WriteMsg(p2p.Msg) error {
	<-w.release
	return io.ErrClosedPipe
}

func TestWritePeer_LateWriteErrorKeepsReconnectedPeer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ss := &GrpcServer{logger: log.New()}
		ss.peers.Store(NewPeerStore())
		old, id := newTestPeerInfoWithEth(t)
		writer := &blockedFailingWriter{release: make(chan struct{})}
		old.rw = writer
		ss.peers.Load().peers[id] = old
		ss.writePeer("", old, eth.BlockHeadersMsg, nil, 0)
		synctest.Wait()

		ss.removePeerInfo(old, p2p.NewPeerError(p2p.PeerErrorDiscReason, p2p.DiscQuitting, nil, "closed"))
		reconnected, _ := newTestPeerInfoWithEth(t)
		ss.peers.Load().peers[id] = reconnected
		close(writer.release)
		synctest.Wait()

		require.Same(t, reconnected, ss.getPeer(id))
		require.NoError(t, reconnected.ctx.Err())
		require.Nil(t, reconnected.RemoveReason())
	})
}

func TestWritePeer_WriteErrorRemovesCurrentPeer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ss := &GrpcServer{logger: log.New()}
		ss.peers.Store(NewPeerStore())
		peer, id := newTestPeerInfoWithEth(t)
		writer := &blockedFailingWriter{release: make(chan struct{})}
		close(writer.release)
		peer.rw = writer
		ss.peers.Load().peers[id] = peer
		ss.writePeer("", peer, eth.BlockHeadersMsg, nil, 0)
		synctest.Wait()

		require.Nil(t, ss.getPeer(id))
		require.Error(t, peer.ctx.Err())
		require.NotNil(t, peer.RemoveReason())
	})
}

func TestRun_LateExitKeepsReconnectedPeer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ss := NewGrpcServer(t.Context(), func() enode.Iterator { return nil }, nil, &p2p.Config{}, direct.ETH69, log.New(), nil, "")
		status := createDummyStatusData(1, common.HexToHash("0x111"), big.NewInt(100), common.HexToHash("0xabc"), 1, 100)
		ss.statusData = status

		old, id := newTestPeerInfoWithEth(t)
		local, remote := p2p.MsgPipe()
		done := make(chan *p2p.PeerError, 1)
		go func() { done <- ss.Protocols[0].Run(old.peer, local) }()
		_, peerErr := handShake[eth.StatusPacket69](t.Context(), status, remote, direct.ETH69, direct.ETH69, encodeStatusPacket69, compatStatusPacket69, handshakeTimeout)
		require.Nil(t, peerErr)
		synctest.Wait() // Run is registered and blocked in ReadMsg
		require.NotNil(t, ss.getPeer(id))

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		stream := &mockPeerEventsStream{ctx: ctx}
		stopped := make(chan error, 1)
		go func() { stopped <- ss.PeerEvents(nil, stream) }()
		synctest.Wait()

		ss.removePeerInfo(ss.getPeer(id), p2p.NewPeerError(p2p.PeerErrorMessageSend, p2p.DiscNetworkError, io.ErrClosedPipe, "write failed"))
		next, _ := newTestPeerInfoWithEth(t)
		reconnected, err := ss.connectPeer(next.peer, next.rw, 1, 100)
		require.Nil(t, err)
		defer reconnected.Close()
		require.NoError(t, remote.Close())
		<-done

		synctest.Wait()
		cancel()
		require.NoError(t, <-stopped)
		require.Len(t, stream.events, 3)
		require.Equal(t, sentryproto.PeerEvent_Connect, stream.events[0].EventId)
		require.Equal(t, sentryproto.PeerEvent_Disconnect, stream.events[1].EventId)
		require.Equal(t, sentryproto.PeerEvent_Connect, stream.events[2].EventId)
		require.Same(t, reconnected, ss.getPeer(id))
	})
}

func TestGrpcServer_DelayedPenalty(t *testing.T) {
	ss := &GrpcServer{ethVersion: direct.ETH68, statusData: &sentryproto.StatusData{NetworkId: 1}}
	store := NewPeerStore()
	ss.SetSharedPeerStore(store)
	next, id := newTestPeerInfoWithEth(t)
	// Peer.Info queries the protocol after PenalizePeer has selected the old session.
	old, _ := testPeerWithInfo(t, id[0], func([64]byte) any {
		store.mu.Lock()
		defer store.mu.Unlock()
		store.peers[id] = next
		return nil
	})
	store.peers[id] = old
	_, err := ss.PenalizePeer(t.Context(), &sentryproto.PenalizePeerRequest{PeerId: gointerfaces.ConvertHashToH512(id)})
	require.NoError(t, err)
	require.Same(t, next, ss.getPeer(id))
}
