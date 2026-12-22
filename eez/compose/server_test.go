// Copyright 2026 The Erigon Authors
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

package compose

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez/compose/composepb"
	"github.com/erigontech/erigon/eez/deriver"
	"github.com/erigontech/erigon/eez/seqsig"
	"github.com/erigontech/erigon/eez/sequencer"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types"
)

// testHeads is a head store the test signs into: with key, as the
// sequencer signs; without, with a signature no one checks.
type testHeads struct {
	mu      sync.Mutex
	latest  *seqsig.Envelope
	signed  chan struct{}
	key     *ecdsa.PrivateKey
	counter uint64
}

func newTestHeads() *testHeads { return &testHeads{signed: make(chan struct{})} }

func (h *testHeads) Watch() (seqsig.Envelope, bool, <-chan struct{}) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.latest == nil {
		return seqsig.Envelope{}, false, h.signed
	}
	return *h.latest, true, h.signed
}

// signWith has key sign the heads from now on.
func (h *testHeads) signWith(key *ecdsa.PrivateKey) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.key = key
}

// sign makes b the latest head.
func (h *testHeads) sign(b *types.Block) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.counter++
	head := seqsig.Head{RollupID: 1, Number: b.NumberU64(), BlockHash: b.Hash(), ParentHash: b.ParentHash(), EpochMs: testEpochMs, Counter: h.counter}
	e := seqsig.Envelope{Head: head, Signature: []byte{1}}
	if h.key != nil {
		var err error
		if e.Signature, err = seqsig.Sign(head, testDomain, h.key); err != nil {
			panic(err)
		}
		if e.Block, err = rlp.EncodeToBytes(b); err != nil {
			panic(err)
		}
	}
	h.latest = &e
	close(h.signed)
	h.signed = make(chan struct{})
}

// testBlocks is a canonical chain by hash.
type testBlocks map[common.Hash]*types.Block

func (b testBlocks) CanonicalBlock(_ context.Context, hash common.Hash) (*types.Block, error) {
	return b[hash], nil
}

// testChain returns n blocks, each the parent of the next.
func testChain(n int) []*types.Block {
	var out []*types.Block
	parent := common.Hash{}
	for i := range n {
		b := types.NewBlockWithHeader(&types.Header{Number: *uint256.NewInt(uint64(i + 1)), ParentHash: parent, Extra: []byte{byte(i)}}, nil)
		out, parent = append(out, b), b.Hash()
	}
	return out
}

// testEpochMs is the epoch the test sequencer signs its heads in.
var testEpochMs = uint64(time.Now().UnixMilli())

// testDomain is the domain the test sequencer signs its heads under.
var testDomain = seqsig.Domain{ChainID: 2, Registry: common.Address{4}, RollupID: 1}

var testConfig = Config{
	RollupID: 1, L2ChainID: 2, GenesisHash: common.Hash{3}, Registry: common.Address{4}, EEZL2: common.Address{5},
	L1BlockTimeMs: 12_000, L2BlockTimeMs: 2_000, ChainSpecDigest: common.Hash{8}, BlockRulesVersion: BlockRulesVersion,
}

type harness struct {
	addr   string
	grpc   *grpc.Server
	server *Server
	remote *Remote
	heads  *testHeads
	blocks testBlocks
	client composepb.ComposeClient

	mu sync.Mutex
	// imported are the blocks imported, in order; rejected and refused
	// the blocks the node refuses and the transactions the sequencer
	// refuses.
	imported []common.Hash
	rejected map[common.Hash]bool
	refused  map[common.Hash]bool
	// headers are the canonical headers by number.
	headers map[uint64]*types.Header
}

// testL1ChainID and testL2ChainID are the chains inbound L1 and user
// transactions name.
const testL1ChainID, testL2ChainID = 5, 2

// testGasLimit is the gas limit of the blocks the sequencer asks for.
const testGasLimit = 30_000_000

// inputs returns the header inputs of the block on parent.
func inputs(parent *types.Header) deriver.HeaderInputs {
	return deriver.HeaderInputs{Number: parent.Number.Uint64() + 1, ParentHash: parent.Hash(), Time: parent.Time + 2, GasLimit: testGasLimit}
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	return newHarnessOf(t, common.Address{0x5e})
}

// newHarnessOf returns a harness whose sequencer signs as signer.
func newHarnessOf(t *testing.T, signer common.Address) *harness {
	t.Helper()
	h := &harness{heads: newTestHeads(), blocks: testBlocks{}, rejected: map[common.Hash]bool{}, refused: map[common.Hash]bool{}, headers: map[uint64]*types.Header{}}
	h.remote = NewRemote(RemoteConfig{
		RollupID: testConfig.RollupID, Timeout: 2 * time.Second, Inputs: inputs, L1ChainID: testL1ChainID, L2ChainID: testL2ChainID,
		DABudget: sequencer.DABudget(6, sequencer.MaxBatchGas),
		Header: func(_ context.Context, n uint64) (*types.Header, error) {
			h.mu.Lock()
			defer h.mu.Unlock()
			if hdr := h.headers[n]; hdr != nil {
				return hdr, nil
			}
			return nil, fmt.Errorf("no block %d", n)
		},
		Refused: func(hash common.Hash, _ uint64) bool {
			h.mu.Lock()
			defer h.mu.Unlock()
			return h.refused[hash]
		},
		Import: func(_ context.Context, b *types.Block) error {
			h.mu.Lock()
			defer h.mu.Unlock()
			h.imported = append(h.imported, b.Hash())
			if h.rejected[b.Hash()] {
				return fmt.Errorf("%w: block %d", deriver.ErrRejected, b.NumberU64())
			}
			return nil
		},
	}, log.New())
	h.server = NewServer(testConfig, signer, h.heads, h.blocks, h.remote, log.New())
	lis, err := new(net.ListenConfig).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	h.addr = lis.Addr().String()
	h.grpc = h.server.GRPC(nil)
	go func() { _ = h.grpc.Serve(lis) }()
	t.Cleanup(h.grpc.Stop)
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	h.client = composepb.NewComposeClient(conn)
	return h
}

// overEachTransport runs test against a harness whose composers connect over
// gRPC, then against one whose composers are in the sequencer's process.
func overEachTransport(t *testing.T, test func(*testing.T, *harness)) {
	t.Helper()
	t.Run("grpc", func(t *testing.T) { test(t, newHarness(t)) })
	t.Run("direct", func(t *testing.T) {
		h := newHarness(t)
		h.client = NewDirectClient(h.server)
		test(t, h)
	})
}

func secretOf(b byte) []byte { return bytes.Repeat([]byte{b}, 32) }

// subscribe subscribes the composer holding secret with c.
func (h *harness) subscribe(t *testing.T, c Config, secret []byte) grpc.ServerStreamingClient[composepb.Frame] {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	stream, err := h.client.Subscribe(ctx, c.Request(secret))
	require.NoError(t, err)
	return stream
}

// next returns the next frame of stream.
func next(t *testing.T, stream grpc.ServerStreamingClient[composepb.Frame]) *composepb.Frame {
	t.Helper()
	type result struct {
		f   *composepb.Frame
		err error
	}
	got := make(chan result, 1)
	go func() {
		f, err := stream.Recv()
		got <- result{f, err}
	}()
	select {
	case r := <-got:
		require.NoError(t, r.err)
		return r.f
	case <-time.After(5 * time.Second):
		t.Fatal("no frame")
		return nil
	}
}

// headOf returns the block hash of a head frame.
func headOf(t *testing.T, f *composepb.Frame) common.Hash {
	t.Helper()
	require.NotNil(t, f.GetHead(), "a head, got %v", f)
	e, err := seqsig.Decode(f.GetHead())
	require.NoError(t, err)
	return e.Head.BlockHash
}

// TestSubscribeWelcomesThenTheHead: a composer whose config matches is
// welcomed with the protocol version, the signer and the sequencer process,
// then gets the latest signed head and each newer one.
func TestSubscribeWelcomesThenTheHead(t *testing.T) {
	overEachTransport(t, testSubscribeWelcomesThenTheHead)
}

func testSubscribeWelcomesThenTheHead(t *testing.T, h *harness) {
	chain := testChain(2)
	h.heads.sign(chain[0])
	stream := h.subscribe(t, testConfig, secretOf(1))
	w := next(t, stream).GetWelcome()
	require.NotNil(t, w)
	require.Equal(t, uint32(Version), w.GetVersion())
	require.Equal(t, func() []byte { a := common.Address{0x5e}; return a[:] }(), w.GetSequencer())
	require.Equal(t, h.remote.Instance(), Instance(w.GetInstance()))
	require.Equal(t, chain[0].Hash(), headOf(t, next(t, stream)))
	h.heads.sign(chain[1])
	require.Equal(t, chain[1].Hash(), headOf(t, next(t, stream)))
}

// TestSubscribeRefusesAMismatch: a composer whose config differs is refused
// FAILED_PRECONDITION naming the field; one without a secret,
// INVALID_ARGUMENT.
func TestSubscribeRefusesAMismatch(t *testing.T) { overEachTransport(t, testSubscribeRefusesAMismatch) }

func testSubscribeRefusesAMismatch(t *testing.T, h *harness) {
	theirs := testConfig
	theirs.ChainSpecDigest = common.Hash{9}
	_, err := h.subscribe(t, theirs, secretOf(1)).Recv()
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.ErrorContains(t, err, "chain_spec_digest")
	_, err = h.subscribe(t, testConfig, nil).Recv()
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	require.ErrorContains(t, err, "secret is missing")
}

// TestResubscribeAbortsTheOlder: a process subscribing again keeps its
// session, and its older subscription ends ABORTED.
func TestResubscribeAbortsTheOlder(t *testing.T) { overEachTransport(t, testResubscribeAbortsTheOlder) }

func testResubscribeAbortsTheOlder(t *testing.T, h *harness) {
	first := h.subscribe(t, testConfig, secretOf(1))
	require.NotNil(t, next(t, first).GetWelcome())
	second := h.subscribe(t, testConfig, secretOf(1))
	require.NotNil(t, next(t, second).GetWelcome())
	h.remote.sendFrame(InstanceOf(secretOf(1)), 1, disposing(1))
	require.NotNil(t, next(t, second).GetDispose(), "the session it had")
	_, err := first.Recv()
	require.Equal(t, codes.Aborted, status.Code(err))
	require.ErrorContains(t, err, "subscribed again")
}

// TestFramesSentOnce: an outcome or dispose frame goes out as it is issued,
// also while a ticket waits for its parent's head, and once: not to a process
// connected since, nor in a session another took the place of.
func TestFramesSentOnce(t *testing.T) { overEachTransport(t, testFramesSentOnce) }

func testFramesSentOnce(t *testing.T, h *harness) {
	chain := testChain(2)
	h.heads.sign(chain[0])
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	stream, err := h.client.Subscribe(ctx, testConfig.Request(secretOf(1)))
	require.NoError(t, err)
	require.NotNil(t, next(t, stream).GetWelcome())
	headOf(t, next(t, stream))
	n, hash := chain[1].NumberU64(), chain[1].Hash()
	waiting := &composepb.Ticket{Parent: &composepb.BlockRef{Number: &n, Hash: hash[:]}, Kind: &composepb.Ticket_Live{Live: &composepb.Unit{}}}
	o, reason := h.remote.issueTicket(waiting, false, inputs(chain[1].Header()), time.Now().Add(time.Minute), time.Minute)
	require.NotNil(t, o, reason)
	composer := InstanceOf(secretOf(1))
	h.remote.sendFrame(composer, 1, disposing(1))
	require.NotNil(t, next(t, stream).GetDispose(), "the ticket still waits")

	cancel()
	require.Eventually(t, func() bool {
		h.remote.mu.Lock()
		defer h.remote.mu.Unlock()
		return !h.remote.sessions.get(composer).connected()
	}, 5*time.Second, 5*time.Millisecond)
	h.remote.sendFrame(composer, 1, disposing(2))
	again := h.subscribe(t, testConfig, secretOf(1))
	require.NotNil(t, next(t, again).GetWelcome())
	headOf(t, next(t, again))
	h.remote.sendFrame(composer, 2, disposing(3))
	h.remote.sendFrame(composer, 1, disposing(4))
	require.Equal(t, disposing(4).GetDispose().GetDispositions()[0].GetBatchId(), next(t, again).GetDispose().GetDispositions()[0].GetBatchId())
}

// TestTicketAfterItsParentsHead: a ticket goes out after the head of its
// parent and the frames issued before it, with the time left to its deadline;
// one whose parent's head does not go out by its deadline is withheld.
func TestTicketAfterItsParentsHead(t *testing.T) { overEachTransport(t, testTicketAfterItsParentsHead) }

func testTicketAfterItsParentsHead(t *testing.T, h *harness) {
	chain := testChain(3)
	h.heads.sign(chain[0])
	stream := h.subscribe(t, testConfig, secretOf(1))
	require.NotNil(t, next(t, stream).GetWelcome())
	require.Equal(t, chain[0].Hash(), headOf(t, next(t, stream)))
	ticket := func(parent *types.Block, within time.Duration) uint64 {
		n, hash := parent.NumberU64(), parent.Hash()
		tk := &composepb.Ticket{Parent: &composepb.BlockRef{Number: &n, Hash: hash[:]}, Kind: &composepb.Ticket_Live{Live: &composepb.Unit{}}}
		o, reason := h.remote.issueTicket(tk, false, inputs(parent.Header()), time.Now().Add(within), within)
		require.NotNil(t, o, reason)
		return tk.GetId()
	}
	for b := range byte(3) {
		h.remote.sendFrame(InstanceOf(secretOf(1)), 1, disposing(b))
	}
	id := ticket(chain[1], time.Minute)
	for range 3 {
		require.NotNil(t, next(t, stream).GetDispose())
	}
	h.heads.sign(chain[1])
	require.Equal(t, chain[1].Hash(), headOf(t, next(t, stream)))
	f := next(t, stream).GetTicket()
	require.NotNil(t, f)
	require.Equal(t, id, f.GetId())
	require.Greater(t, f.GetTimeLeftMs(), uint64(50_000))

	ticket(chain[2], 50*time.Millisecond)
	time.Sleep(100 * time.Millisecond)
	h.heads.sign(chain[2])
	require.Equal(t, chain[2].Hash(), headOf(t, next(t, stream)), "the head, not the ticket past its deadline")
}

// TestBlocksNewestFirst: Blocks walks down from a canonical block by parent
// hash, newest first, up to count, and stops off the canonical chain; a count
// of 0 is refused.
func TestBlocksNewestFirst(t *testing.T) { overEachTransport(t, testBlocksNewestFirst) }

func testBlocksNewestFirst(t *testing.T, h *harness) {
	chain := testChain(3)
	for _, b := range chain[1:] {
		h.blocks[b.Hash()] = b
	}
	from, five := chain[2].Hash(), uint64(5)
	reply, err := h.client.Blocks(t.Context(), &composepb.BlocksRequest{FromHash: from[:], Count: &five})
	require.NoError(t, err)
	require.Len(t, reply.GetBlocks(), 2, "block 1 is not canonical")
	for i, enc := range reply.GetBlocks() {
		b := new(types.Block)
		require.NoError(t, rlp.DecodeBytes(enc, b))
		require.Equal(t, chain[2-i].Hash(), b.Hash())
	}
	zero := uint64(0)
	_, err = h.client.Blocks(t.Context(), &composepb.BlocksRequest{FromHash: from[:], Count: &zero})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}
