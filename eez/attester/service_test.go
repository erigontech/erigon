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

package attester

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"encoding/hex"
	"encoding/json"
	"io"
	"net"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez/config"
	"github.com/erigontech/erigon/eez/internal/testfixtures"
	"github.com/erigontech/erigon/eez/l1"
	"github.com/erigontech/erigon/eez/l1/recording"
	"github.com/erigontech/erigon/eez/networks"
	"github.com/erigontech/erigon/eez/protocol"
	"github.com/erigontech/erigon/eez/prove"
	"github.com/erigontech/erigon/eez/prove/provepb"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types"
)

// serve runs a Service for window w's deployment on a local port and returns
// a client of it.
func serve(t *testing.T, w *window, limits Limits) provepb.ProverClient {
	t.Helper()
	return dialProver(t, listen(t, w, limits))
}

func dialProver(t *testing.T, addr string) provepb.ProverClient {
	t.Helper()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallSendMsgSize(1<<30)))
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	return provepb.NewProverClient(conn)
}

// newService returns a Service for window w's deployment.
func newService(t *testing.T, w *window, limits Limits) *Service {
	t.Helper()
	cfg := w.config(t)
	cfg.Limits = limits
	svc, err := New(t.Context(), cfg)
	require.NoError(t, err)
	return svc
}

// newStream is a stream of a client of w's service, before its first frame.
func newStream(t *testing.T, w *window) *attachment {
	t.Helper()
	return streamOf(t, newService(t, w, DefaultLimits), "")
}

// streamOf is a stream of svc's client of certificate hash id, empty for
// none, before its first frame.
func streamOf(t *testing.T, svc *Service, id string) *attachment {
	t.Helper()
	_, client, err := newClients(DefaultAdmission, log.Root()).admit(t.Context(), id, "test", time.Now())
	require.NoError(t, err)
	return &attachment{svc: svc, client: client}
}

// config is the attester of w's deployment, on an L1 that settled w's
// parent.
func (w *window) config(t *testing.T) Config {
	t.Helper()
	key := devnetKey(t)
	return w.configAs(t, key, newRequest(t, w).profile.proofSystem, w.vkey())
}

// configAs is config for the proof system at proofSystem, keyed vkey, whose
// signer is key's address.
func (w *window) configAs(t *testing.T, key *ecdsa.PrivateKey, proofSystem common.Address, vkey common.Hash) Config {
	t.Helper()
	attester := crypto.PubkeyToAddress(key.PublicKey)
	return Config{
		Chain:       w.replayer(t).config,
		ProofSystem: proofSystem,
		VKey:        vkey,
		Key:         key,
		Attester:    attester,
		L1:          w.l1(t, w.blocks[0].ParentHash(), map[common.Address]l1.Key{proofSystem: {VKey: vkey, Signer: attester}}),
		Limits:      DefaultLimits,
		Logger:      log.New(),
	}
}

// listen runs a Service for window w's deployment on a local port and
// returns its address.
func listen(t *testing.T, w *window, limits Limits) string {
	t.Helper()
	return listenUnder(t, newService(t, w, limits), DefaultAdmission)
}

// listenConfig is listen for cfg.
func listenConfig(t *testing.T, cfg Config) string {
	t.Helper()
	svc, err := New(t.Context(), cfg)
	require.NoError(t, err)
	return listenUnder(t, svc, DefaultAdmission)
}

// listenUnder serves svc on a local port, under admission, and returns its
// address.
func listenUnder(t *testing.T, svc *Service, admission Admission) string {
	t.Helper()
	e, err := NewEndpoint(EndpointConfig{Listen: "127.0.0.1:0", Admission: admission})
	require.NoError(t, err)
	lis := localListener(t)
	// Stopped after the test's clients close: a client still open when the
	// server stops reconnects, and that connection holds the stop to
	// stopTimeout.
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- e.Serve(ctx, svc, lis) }()
	t.Cleanup(func() {
		cancel()
		require.NoError(t, <-done)
	})
	return lis.Addr().String()
}

func localListener(t *testing.T) net.Listener {
	t.Helper()
	lis, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	return lis
}

func TestRefusesOtherRuleSets(t *testing.T) {
	key := devnetKey(t)
	for _, tc := range []struct {
		spec    *chainspec.Spec
		ruleSet uint64
	}{{&networks.Devnet, config.Rollup0}, {&networks.Chiado699069, config.RollupX}, {&networks.Chiado699169, config.RollupXV01}} {
		l2 := tc.spec.Config.L2.(*config.L2Config)
		chain, err := recording.NewMemoryChain(l2.L1ChainID, &recording.Block{})
		require.NoError(t, err)
		require.Equal(t, tc.ruleSet, l2.RuleSet())
		_, err = New(t.Context(), Config{
			Chain:       tc.spec.Config,
			ProofSystem: common.Address{1},
			VKey:        common.Hash{1},
			Key:         key,
			Attester:    crypto.PubkeyToAddress(key.PublicKey),
			L1:          chain,
			Limits:      DefaultLimits,
		})
		if tc.ruleSet == config.Rollup0 {
			require.NoError(t, err)
			continue
		}
		require.ErrorContains(t, err, "only the rollup0 rule set", "rule set %d", tc.ruleSet)
	}
}

// proved is w as the composer's client proves it.
func (w *window) proved(t *testing.T) *prove.Window {
	t.Helper()
	_, root := w.anchor(t)
	headers := w.Blocks[0].Witness.Headers
	anchor := new(types.Header)
	require.NoError(t, rlp.DecodeBytes(headers[len(headers)-1], anchor))
	require.Equal(t, root, anchor.Root)
	b := w.batch(t)
	hashes := make([]common.Hash, len(w.blocks))
	for i, block := range w.blocks {
		hashes[i] = block.Hash()
	}
	win := &prove.Window{
		RollupID: w.oracle.RollupID,
		Batch:    b,
		Anchor:   anchor,
		From:     w.blocks[0].NumberU64(),
		To:       w.blocks[len(w.blocks)-1].NumberU64(),
		Hashes:   hashes,
		Block: func(_ context.Context, n uint64) (*types.Block, *prove.Witness, error) {
			i := int(n - w.blocks[0].NumberU64())
			f := w.frame(i)
			return w.blocks[i], &prove.Witness{State: f.Witness.State, Codes: f.Witness.Codes, Keys: f.Witness.Keys, Headers: f.Witness.Headers}, nil
		},
	}
	if b.BlockNumber != 0 {
		win.L1Parent, win.Time = w.oracle.L1ParentHash, w.terminal().Time
	}
	return win
}

func TestRefusesAnotherL1(t *testing.T) {
	w := loadWindow(t, "native-devnet-mixed-210")
	cfg := w.config(t)
	other, err := recording.NewMemoryChain(1, &recording.Block{})
	require.NoError(t, err)
	cfg.L1 = other
	_, err = New(t.Context(), cfg)
	require.ErrorContains(t, err, "is of chain 1, not the L1 7331")
}

// transcripts are recorded ProveStream exchanges with the reference signer
// over window 84 (eez/testdata/SOURCES.md).
type transcripts struct {
	Cases []struct {
		Name    string `json:"name"`
		Profile string `json:"profile"`
		Steps   []struct {
			Action string `json:"action"`
			Stream string `json:"stream"`
			Hex    string `json:"protobuf_hex"`
		} `json:"steps"`
	} `json:"cases"`
}

// TestConformance replays the recorded transcripts against the service:
// every reply must be the recorded one, but for the server-issued session
// ids, the diagnostic messages and cache reuse. The
// recorded signer supports blobs: request 32 of finalize-boundaries, a blob
// over the validated window, is UNIMPLEMENTED here where it was
// FAILED_PRECONDITION there.
func TestConformance(t *testing.T) {
	data, err := testfixtures.ReadGzip("conformance", "rollup0-transcripts.json.gz")
	require.NoError(t, err)
	var tr transcripts
	require.NoError(t, json.Unmarshal(data, &tr))
	w := loadWindow(t, "captured-devnet-window-84")
	for _, c := range tr.Cases {
		t.Run(c.Name, func(t *testing.T) {
			// The recorded proofs are conditional on their parent: the L1
			// here settles it.
			finalizes, parents, settled := map[uint64]*provepb.Finalize{}, map[uint64]common.Hash{}, map[common.Hash]bool{}
			for _, s := range c.Steps {
				raw, err := hex.DecodeString(s.Hex)
				require.NoError(t, err)
				if s.Action == "send" {
					f := new(provepb.ClientFrame)
					require.NoError(t, proto.Unmarshal(raw, f))
					if b := f.GetBlock().GetData(); b != nil {
						parents[b.GetNumber()] = common.BytesToHash(b.GetParentHash())
					}
					finalizes[f.RequestId] = f.GetFinalize()
				} else if s.Action == "receive" {
					r := new(provepb.ServerFrame)
					require.NoError(t, proto.Unmarshal(raw, r))
					if r.GetProof() != nil {
						settled[parents[finalizes[r.RequestId].GetFromBlock()]] = true
					}
				}
			}
			require.LessOrEqual(t, len(settled), 1)
			cfg := w.config(t)
			for parent := range settled {
				cfg.L1 = w.l1(t, parent, map[common.Address]l1.Key{cfg.ProofSystem: {VKey: cfg.VKey, Signer: cfg.Attester}})
			}
			client := dialProver(t, listenConfig(t, cfg))
			streams := map[string]provepb.Prover_ProveStreamClient{}
			ids := map[string][]byte{} // recorded session id → issued
			sent := map[uint64]*provepb.ClientFrame{}
			for i, s := range c.Steps {
				raw, err := hex.DecodeString(s.Hex)
				require.NoError(t, err)
				switch s.Action {
				case "open":
					streams[s.Stream], err = client.ProveStream(t.Context())
					require.NoError(t, err)
				case "send":
					f := new(provepb.ClientFrame)
					require.NoError(t, proto.Unmarshal(raw, f))
					if id, ok := ids[string(f.SessionId)]; ok {
						f.SessionId = id
					}
					sent[f.RequestId] = f
					require.NoError(t, streams[s.Stream].Send(f), "step %d", i)
				case "receive":
					want := new(provepb.ServerFrame)
					require.NoError(t, proto.Unmarshal(raw, want))
					got, err := streams[s.Stream].Recv()
					require.NoError(t, err, "step %d", i)
					if r := want.GetReady(); r != nil {
						ids[string(want.SessionId)] = got.SessionId
					}
					if v := want.GetValidated(); v != nil {
						v.Reused = false
					}
					if id, ok := ids[string(want.SessionId)]; ok {
						want.SessionId = id
					}
					if r := want.GetRejected(); r != nil {
						if c.Name == "finalize-boundaries" && want.RequestId == 32 {
							require.NotEmpty(t, sent[32].GetFinalize().GetSettlement().GetBlobs())
							r.Code = int32(codes.Unimplemented)
						}
						if g := got.GetRejected(); g != nil {
							g.Message = ""
						}
						r.Message = ""
					}
					require.True(t, proto.Equal(want, got), "step %d: want %v, got %v", i, want, got)
				case "half_close":
					require.NoError(t, streams[s.Stream].CloseSend())
				case "eof":
					_, err := streams[s.Stream].Recv()
					require.ErrorIs(t, err, io.EOF, "step %d", i)
				default:
					t.Fatalf("step %d: action %q", i, s.Action)
				}
			}
		})
	}
}

// TestUnreadRepliesEndTheStream: a client that keeps sending and reads no
// reply loses its stream, and the session it binds, at capacity, to the
// next Begin.
func TestUnreadRepliesEndTheStream(t *testing.T) {
	w := loadWindow(t, "native-devnet-outbound-216")
	limits := DefaultLimits
	limits.Idle, limits.Sessions = time.Second, 1
	client := serve(t, w, limits)
	begin := w.begin(t)
	deaf, err := client.ProveStream(t.Context())
	require.NoError(t, err)
	require.NoError(t, deaf.Send(begin))
	ready, err := deaf.Recv()
	require.NoError(t, err)
	// Each frame, unsupported but not malformed, is answered by a rejection,
	// until the replies fill the stream's flow-control window and the
	// server's write quota.
	f := newer(t, &provepb.ClientFrame{SessionId: ready.SessionId, Epoch: 1, RequestId: 2})
	go func() {
		for deaf.Send(f) == nil {
		}
	}()
	require.Eventually(t, func() bool {
		s, err := client.ProveStream(t.Context())
		if err != nil || s.Send(begin) != nil {
			return false
		}
		f, err := s.Recv()
		return err == nil && f.GetReady() != nil
	}, 10*time.Second, 50*time.Millisecond, "the stream never ends")
}

// TestOperationDeadline: a block validated or a window settled late changes
// nothing and signs nothing, and the session can retry it.
func TestOperationDeadline(t *testing.T) {
	w := loadWindow(t, "native-devnet-outbound-216")
	ss := newStream(t, w)
	late, cancel := context.WithCancel(t.Context())
	cancel()
	ready, _ := ss.handle(t.Context(), w.begin(t))
	require.NotNil(t, ready.GetReady())
	for i, b := range w.blocks {
		f := w.block(ready.SessionId, 1, 2, i)
		r, done := ss.handle(late, f)
		require.False(t, done)
		require.Equal(t, int32(codes.DeadlineExceeded), r.GetRejected().GetCode())
		require.Equal(t, b.NumberU64()-1, r.GetRejected().GetValidatedThrough())
		r, _ = ss.handle(t.Context(), f)
		require.NotNil(t, r.GetValidated())
	}
	f := w.finalize(ready.SessionId, 3, w.terminal().Time)
	r, done := ss.handle(late, f)
	require.False(t, done)
	require.Equal(t, int32(codes.DeadlineExceeded), r.GetRejected().GetCode())
	r, done = ss.handle(t.Context(), f)
	require.True(t, done)
	require.Equal(t, w.minedProof, r.GetProof().GetProof())
}

// TestStreamOutlivesOperationDeadline: Limits.Request does not bound the
// stream.
func TestStreamOutlivesOperationDeadline(t *testing.T) {
	w := loadWindow(t, "native-devnet-outbound-216")
	limits := DefaultLimits
	limits.Request = 50 * time.Millisecond
	s, err := serve(t, w, limits).ProveStream(t.Context())
	require.NoError(t, err)
	for i := range 2 {
		if i > 0 {
			time.Sleep(2 * limits.Request)
		}
		require.NoError(t, s.Send(&provepb.ClientFrame{RequestId: 1}))
		f, err := s.Recv()
		require.NoError(t, err)
		require.Equal(t, int32(codes.Unimplemented), f.GetRejected().GetCode())
	}
}

// TestIdleCountsProgressOnly: a session whose frames are all refused ends
// within Idle and its slowest refusal, however many its client pipelines.
func TestIdleCountsProgressOnly(t *testing.T) {
	w := loadWindow(t, "native-devnet-outbound-216")
	limits := DefaultLimits
	limits.Idle = 200 * time.Millisecond
	s, err := serve(t, w, limits).ProveStream(t.Context())
	require.NoError(t, err)
	require.NoError(t, s.Send(w.begin(t)))
	ready, err := s.Recv()
	require.NoError(t, err)
	require.NotNil(t, ready.GetReady())
	past := w.finalize(ready.SessionId, 2, w.terminal().Time)
	start := time.Now()
	go func() {
		for time.Since(start) < 20*limits.Idle && s.Send(past) == nil {
		}
	}()
	for err == nil {
		var f *provepb.ServerFrame
		if f, err = s.Recv(); err == nil {
			require.Equal(t, int32(codes.FailedPrecondition), f.GetRejected().GetCode(), "%v", f)
		}
	}
	require.Equal(t, codes.DeadlineExceeded, status.Code(err), "%v", err)
	require.Less(t, time.Since(start), 2*limits.Idle)
}

// TestIdleCountsTheClientOnly: a Finalize the attester works on for longer
// than Idle and refuses leaves the stream to its retry.
func TestIdleCountsTheClientOnly(t *testing.T) {
	w := loadWindow(t, "native-devnet-mixed-210")
	cfg := w.config(t)
	cfg.Limits.Idle, cfg.Limits.Request = 200*time.Millisecond, 500*time.Millisecond
	// Never released: the first call answers once its caller gives up.
	cfg.L1 = &gated{MemoryChain: cfg.L1.(*recording.MemoryChain), entered: make(chan struct{}), release: make(chan struct{})}
	conn, err := grpc.NewClient(listenConfig(t, cfg), grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallSendMsgSize(1<<30)))
	require.NoError(t, err)
	defer conn.Close()
	s, err := provepb.NewProverClient(conn).ProveStream(t.Context())
	require.NoError(t, err)
	f, err := w.settle(t, s, w.terminal().Time)
	require.NoError(t, err)
	require.Equal(t, int32(codes.DeadlineExceeded), f.GetRejected().GetCode(), "%v", f)
	require.NoError(t, s.Send(w.finalize(f.SessionId, 101, w.terminal().Time)))
	f, err = s.Recv()
	require.NoError(t, err)
	require.NotNil(t, f.GetProof(), "%v", f)
}

func TestSessionLimits(t *testing.T) {
	w := loadWindow(t, "native-devnet-outbound-216")
	limits := DefaultLimits
	limits.Blocks = 2
	client := serve(t, w, limits)
	s, err := client.ProveStream(t.Context())
	require.NoError(t, err)
	require.NoError(t, s.Send(w.begin(t)))
	ready, err := s.Recv()
	require.NoError(t, err)
	for i := range 3 {
		require.NoError(t, s.Send(w.block(ready.SessionId, 1, uint64(2+i), i)))
		f, err := s.Recv()
		require.NoError(t, err)
		if i < 2 {
			require.NotNil(t, f.GetValidated(), "block %d", i)
			continue
		}
		require.Equal(t, int32(codes.ResourceExhausted), f.GetRejected().GetCode())
		require.Equal(t, w.blocks[1].NumberU64(), f.GetRejected().GetValidatedThrough())
	}
}

// TestClientRoundTrip: Erigon's composer client proves each recorded live
// or timeless settlement against the service, dialled or in its process, and
// gets the mined proof, again for the same window on the session it keeps.
func TestClientRoundTrip(t *testing.T) {
	signer := common.HexToAddress("0x70997970C51812dc3A010C7d01b50e0d17dc79C8")
	for _, name := range []string{"captured-devnet-anchor-402", "native-devnet-inbound-204", "native-devnet-outbound-216", "native-devnet-mixed-210"} {
		for transport, connect := range map[string]func(*testing.T, *window, *Service) *prove.Client{
			"dialled": func(t *testing.T, w *window, svc *Service) *prove.Client {
				client, err := prove.Dial("http://"+listenUnder(t, svc, DefaultAdmission), signer, w.vkey(), nil)
				require.NoError(t, err)
				return client
			},
			"in process": func(t *testing.T, w *window, svc *Service) *prove.Client {
				return prove.NewInProcess(svc.InProcess(), signer, w.vkey())
			},
		} {
			t.Run(name+" "+transport, func(t *testing.T) {
				w := loadWindow(t, name)
				svc := newService(t, w, DefaultLimits)
				client := connect(t, w, svc)
				defer client.Close()
				for range 2 {
					sig, err := client.Prove(t.Context(), w.proved(t))
					require.NoError(t, err)
					require.Equal(t, common.Bytes2Hex(w.minedProof), common.Bytes2Hex(sig))
				}
				st := svc.Status()
				require.Equal(t, uint64(len(w.blocks)), st.BlocksValidated, "the second window resumes the first")
				require.Equal(t, uint64(2), st.WindowsSigned)
				require.Zero(t, st.WindowsValidated)
				require.NotNil(t, st.Attester)
				require.True(t, st.Last.Signed)
				require.Equal(t, w.terminal().Number.Uint64(), st.Last.To)
				require.Empty(t, st.Rejections)
			})
		}
	}
}

// TestFinalizeRefusalIsBound: a refused Finalize reports the session's
// validated cursor, within the reply limit.
func TestFinalizeRefusalIsBound(t *testing.T) {
	w := loadWindow(t, "native-devnet-mixed-210")
	client := serve(t, w, DefaultLimits)
	s, err := client.ProveStream(t.Context())
	require.NoError(t, err)
	// The posting context binds another timestamp: the batch is refused
	// before any gate.
	terminal := w.terminal()
	f, err := w.settle(t, s, terminal.Time+1)
	require.NoError(t, err)
	require.Equal(t, int32(codes.InvalidArgument), f.GetRejected().GetCode())
	require.Equal(t, terminal.Number.Uint64(), f.GetRejected().GetValidatedThrough())
	require.LessOrEqual(t, proto.Size(f), maxReply)
}

// TestFinalizeRefusesOversizedCalldata: calldata over maxCalldata is refused
// before it is decoded.
func TestFinalizeRefusesOversizedCalldata(t *testing.T) {
	w := loadWindow(t, "native-devnet-mixed-210")
	ss := newStream(t, w)
	ready, _ := ss.handle(t.Context(), w.begin(t))
	require.NotNil(t, ready.GetReady())
	calldata := append(bytes.Clone(w.PostBatch), make([]byte, maxCalldata)...)
	f := w.finalize(ready.SessionId, 2, w.terminal().Time)
	f.GetFinalize().Settlement.AbiCalldata = calldata
	r, _ := ss.handle(t.Context(), f)
	require.Equal(t, int32(codes.InvalidArgument), r.GetRejected().GetCode())
	require.Contains(t, r.GetRejected().GetMessage(), "bytes, over")
}

// TestFinalizeRefusesAliasedCalldata: Finalize refuses calldata whose offsets
// alias one large proof without decoding it.
func TestFinalizeRefusesAliasedCalldata(t *testing.T) {
	w := loadWindow(t, "native-devnet-mixed-210")
	b := w.batch(t)
	b.Proofs = [][]byte{bytes.Repeat([]byte{0xab}, 64<<10)}
	enc, err := protocol.EncodePostAndVerifyBatch(b)
	require.NoError(t, err)
	// proofs, the tenth field of the batch tuple at 36, has the last tail.
	calldata, err := testfixtures.AliasLast(enc, 36, 36+9*32, 1024)
	require.NoError(t, err)

	ss := newStream(t, w)
	ready, _ := ss.handle(t.Context(), w.begin(t))
	require.NotNil(t, ready.GetReady())
	f := w.finalize(ready.SessionId, 2, w.terminal().Time)
	f.GetFinalize().Settlement.AbiCalldata = calldata
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	r, _ := ss.handle(t.Context(), f)
	runtime.ReadMemStats(&after)
	require.Equal(t, int32(codes.InvalidArgument), r.GetRejected().GetCode(), r.GetRejected().GetMessage())
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(16<<20), "decoded before refusing")
}

// TestShadow: without a key, a window every gate passes is answered
// PERMISSION_DENIED whatever the manager registers, each block executed once
// though the session was prevalidated, and the stream ends as after a
// proof; one a gate refuses is refused as a
// signing attester would.
func TestShadow(t *testing.T) {
	w := loadWindow(t, "native-devnet-mixed-210")
	cfg := w.config(t)
	cfg.Shadow = true
	_, err := New(t.Context(), cfg)
	require.ErrorContains(t, err, "no key")
	attester := cfg.Attester
	cfg.Key, cfg.Attester = nil, common.Address{}
	cfg.L1 = w.l1(t, w.blocks[0].ParentHash(), nil)
	svc, err := New(t.Context(), cfg)
	require.NoError(t, err)
	addr := listenUnder(t, svc, DefaultAdmission)
	for range 2 {
		s, err := dialProver(t, addr).ProveStream(t.Context())
		require.NoError(t, err)
		f, err := w.settle(t, s, w.terminal().Time)
		require.NoError(t, err)
		require.Equal(t, int32(codes.PermissionDenied), f.GetRejected().GetCode())
		_, err = s.Recv()
		require.ErrorIs(t, err, io.EOF)
	}
	client, err := prove.Dial("http://"+addr, attester, cfg.VKey, nil)
	require.NoError(t, err)
	defer client.Close()
	win := w.proved(t)
	before, valid := loadMetrics().validated.GetValueUint64(), loadMetrics().valid.GetValueUint64()
	block, wit, err := win.Block(t.Context(), win.From)
	require.NoError(t, err)
	_, err = client.Prevalidate(t.Context(), win.RollupID, win.Anchor, block, wit)
	require.NoError(t, err)
	_, err = client.Prove(t.Context(), win)
	require.Equal(t, codes.PermissionDenied, status.Code(err), "%v", err)
	require.ErrorContains(t, err, "the window is valid")
	require.Equal(t, before+uint64(len(w.blocks)), loadMetrics().validated.GetValueUint64())
	require.Equal(t, valid+1, loadMetrics().valid.GetValueUint64())
	win = w.proved(t)
	b := *win.Batch
	b.ProofSystems = []common.Address{{0xee}}
	win.Batch = &b
	_, err = client.Prove(t.Context(), win)
	require.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)
	st := svc.Status()
	require.Nil(t, st.Attester)
	require.Equal(t, uint64(3), st.WindowsValidated, "two settled on raw streams, one proved")
	require.Zero(t, st.WindowsSigned)
	require.False(t, st.Last.Signed)
	require.Equal(t, map[codes.Code]uint64{codes.FailedPrecondition: 1}, st.Rejections)
	require.Equal(t, 1, st.Bound, "the client's stream")
}

// newer is f with an operation added after this build: decoded, it has no
// kind but unknown fields.
func newer(t *testing.T, f *provepb.ClientFrame) *provepb.ClientFrame {
	t.Helper()
	enc, err := proto.Marshal(f)
	require.NoError(t, err)
	enc = protowire.AppendBytes(protowire.AppendTag(enc, 10, protowire.BytesType), nil)
	f = new(provepb.ClientFrame)
	require.NoError(t, proto.Unmarshal(enc, f))
	require.Nil(t, f.GetKind())
	return f
}

// TestFramesWithoutAnOperation: a frame of an operation added after this
// build, which decodes without a kind but with unknown fields, is refused as
// unsupported wherever it comes, within the session it names or on a stream
// another one superseded; a frame of no operation at all is refused with the
// same code but counted as malformed.
func TestFramesWithoutAnOperation(t *testing.T) {
	w := loadWindow(t, "native-devnet-mixed-210")
	ss := newStream(t, w)
	refused := rejections(codes.Unimplemented).GetValueUint64()
	// Taken before the refusals, so reading the limiter at it adds no refill.
	now := time.Now()
	r, _ := ss.handle(t.Context(), newer(t, &provepb.ClientFrame{RequestId: 1}))
	require.Equal(t, int32(codes.Unimplemented), r.GetRejected().GetCode())
	ready, _ := ss.handle(t.Context(), w.begin(t))
	require.NotNil(t, ready.GetReady())
	r, done := ss.handle(t.Context(), newer(t, &provepb.ClientFrame{SessionId: ready.SessionId, Epoch: 1, RequestId: 2}))
	require.False(t, done)
	require.Equal(t, int32(codes.Unimplemented), r.GetRejected().GetCode())
	require.Equal(t, ready.SessionId, r.SessionId)
	for _, f := range []*provepb.ClientFrame{
		{SessionId: make([]byte, 32), Epoch: 1, RequestId: 3},
		{SessionId: ready.SessionId, Epoch: 2, RequestId: 4},
	} {
		r, _ = ss.handle(t.Context(), newer(t, f))
		require.Equal(t, int32(codes.Unimplemented), r.GetRejected().GetCode())
		require.Empty(t, r.SessionId)
	}
	require.True(t, full(ss.client.client.malformed, now))
	require.Equal(t, refused, rejections(codes.Unimplemented).GetValueUint64())

	r, _ = ss.handle(t.Context(), &provepb.ClientFrame{SessionId: ready.SessionId, Epoch: 1, RequestId: 5})
	require.Equal(t, int32(codes.Unimplemented), r.GetRejected().GetCode())
	require.Equal(t, ready.SessionId, r.SessionId)
	require.False(t, full(ss.client.client.malformed, now))
	require.Equal(t, refused+1, rejections(codes.Unimplemented).GetValueUint64())

	unbound := newStream(t, w)
	r, _ = unbound.handle(t.Context(), &provepb.ClientFrame{RequestId: 1})
	require.Equal(t, int32(codes.Unimplemented), r.GetRejected().GetCode())
	require.Empty(t, r.SessionId)
	require.False(t, full(unbound.client.client.malformed, now))
	require.Equal(t, refused+2, rejections(codes.Unimplemented).GetValueUint64())

	// Superseded by a Resume on another stream, they keep their code, without
	// the envelope.
	r, _ = streamOf(t, ss.svc, "").handle(t.Context(), resume(ready.SessionId, 6))
	require.NotNil(t, r.GetReady(), "%v", r)
	for _, f := range []*provepb.ClientFrame{
		newer(t, &provepb.ClientFrame{SessionId: ready.SessionId, Epoch: 1, RequestId: 7}),
		{SessionId: ready.SessionId, Epoch: 1, RequestId: 8},
	} {
		r, _ = ss.handle(t.Context(), f)
		require.Equal(t, int32(codes.Unimplemented), r.GetRejected().GetCode(), "%v", r)
		require.Empty(t, r.SessionId)
	}
}

// TestOperationsOutsideTheSession: on a bound stream, an operation of
// another session or epoch is refused PERMISSION_DENIED without the envelope
// and counted as malformed; one with a session id not of 32 bytes,
// INVALID_ARGUMENT.
func TestOperationsOutsideTheSession(t *testing.T) {
	w := loadWindow(t, "native-devnet-mixed-210")
	ss := newStream(t, w)
	ready, _ := ss.handle(t.Context(), w.begin(t))
	require.NotNil(t, ready.GetReady())
	other := bytes.Clone(ready.SessionId)
	other[0] ^= 1
	// Taken before the refusals, so reading the limiter at it adds no refill.
	now := time.Now()
	frames := []*provepb.ClientFrame{
		{Kind: &provepb.ClientFrame_Block{Block: &provepb.Block{}}},
		{Kind: &provepb.ClientFrame_Finalize{Finalize: &provepb.Finalize{}}},
		{Kind: &provepb.ClientFrame_Rewind{Rewind: &provepb.Rewind{}}},
		{Kind: &provepb.ClientFrame_Cancel{Cancel: &provepb.Cancel{}}},
	}
	for i, f := range frames {
		for _, tc := range []struct {
			id    []byte
			epoch uint64
			code  codes.Code
		}{
			{other, 1, codes.PermissionDenied},
			{ready.SessionId, 2, codes.PermissionDenied},
			{ready.SessionId[:31], 1, codes.InvalidArgument},
		} {
			f.SessionId, f.Epoch = tc.id, tc.epoch
			r, done := ss.handle(t.Context(), f)
			require.False(t, done)
			require.Equal(t, int32(tc.code), r.GetRejected().GetCode(), "%s epoch %d", phase(f), tc.epoch)
			require.Empty(t, r.SessionId)
			if i == 0 && tc.code == codes.PermissionDenied {
				require.False(t, full(ss.client.client.malformed, now), "PERMISSION_DENIED counts as malformed")
			}
		}
	}
}

// TestRefusalWarningsAreBounded: a client's refusals log as warnings at a
// bounded rate, the rest at debug.
func TestRefusalWarningsAreBounded(t *testing.T) {
	w := loadWindow(t, "native-devnet-mixed-210")
	ss := newStream(t, w)
	records := make(chan *log.Record, 256)
	ss.svc.logger.SetHandler(log.ChannelHandler(records))
	ready, _ := ss.handle(t.Context(), w.begin(t))
	require.NotNil(t, ready.GetReady())
	f := w.finalize(ready.SessionId, 2, w.terminal().Time)
	f.GetFinalize().Settlement.AbiCalldata = make([]byte, maxCalldata+1)
	const refusals = 3 * refusalWarnings
	for range refusals {
		r, _ := ss.handle(t.Context(), f)
		require.Equal(t, int32(codes.InvalidArgument), r.GetRejected().GetCode())
	}
	var warned, logged int
	for len(records) > 0 {
		if r := <-records; r.Msg == "[eez] request rejected" {
			logged++
			if r.Lvl == log.LvlWarn {
				warned++
			}
		}
	}
	require.Equal(t, refusals, logged)
	require.Equal(t, refusalWarnings, warned)
}

// TestUnsettledParentIsNotSigned: a window every gate passes gets no proof
// while L1 settled the rollup elsewhere.
func TestUnsettledParentIsNotSigned(t *testing.T) {
	w := loadWindow(t, "native-devnet-mixed-210")
	cfg := w.config(t)
	cfg.L1 = w.l1(t, common.Hash{0xee}, map[common.Address]l1.Key{cfg.ProofSystem: {VKey: cfg.VKey, Signer: cfg.Attester}})
	client, err := prove.Dial("http://"+listenConfig(t, cfg), cfg.Attester, cfg.VKey, nil)
	require.NoError(t, err)
	defer client.Close()
	before, signed := rejections(codes.FailedPrecondition).GetValueUint64(), loadMetrics().signed.GetValueUint64()
	_, err = client.Prove(t.Context(), w.proved(t))
	require.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)
	require.ErrorContains(t, err, "is not the settled block")
	require.Equal(t, before+1, rejections(codes.FailedPrecondition).GetValueUint64())
	require.Equal(t, signed, loadMetrics().signed.GetValueUint64())
}

// TestQuorumRoundTrip: two attesters, each for its proof system, attest one
// recorded batch under a manager requiring both, and each signature recovers
// on the hash its proof system verifies in the batch that carries both.
func TestQuorumRoundTrip(t *testing.T) {
	for _, name := range []string{"captured-devnet-anchor-402", "native-devnet-mixed-210"} {
		t.Run(name, func(t *testing.T) {
			w := loadWindow(t, name)
			q := &prove.Quorum{Grace: prove.DefaultGrace, Logger: log.New()}
			reg := l1.Registration{Threshold: 2, Keys: map[common.Address]l1.Key{}}
			// The second member's proof system sorts first.
			systems := []common.Address{{0x22}, {0x11}}
			for _, ps := range systems {
				key, err := crypto.GenerateKey()
				require.NoError(t, err)
				signer := crypto.PubkeyToAddress(key.PublicKey)
				vkey := common.BytesToHash(signer[:])
				client, err := prove.Dial("http://"+listenConfig(t, w.configAs(t, key, ps, vkey)), signer, vkey, nil)
				require.NoError(t, err)
				t.Cleanup(func() { _ = client.Close() })
				q.Members = append(q.Members, &prove.Member{ProofSystem: ps, Attester: signer, Client: client})
				reg.Keys[ps] = l1.Key{VKey: vkey, Signer: signer}
			}
			q.Register = func(context.Context) (l1.Registration, error) { return reg, nil }
			win := w.proved(t)
			atts, err := q.ProveBy(t.Context(), win, time.Now().Add(time.Minute), 0)
			require.NoError(t, err)
			require.Len(t, atts, 2)

			b := *win.Batch
			b.ProofSystems = []common.Address{atts[0].ProofSystem, atts[1].ProofSystem}
			require.Equal(t, []common.Address{{0x11}, {0x22}}, b.ProofSystems)
			b.RollupIDsWithProofSystems = []protocol.RollupIDWithProofSystems{{RollupID: win.RollupID, ProofSystemIndexes: []uint64{0, 1}}}
			custom, err := protocol.SettlementCustomData(b.BlockNumber, win.Time, win.L1Parent)
			require.NoError(t, err)
			in, err := protocol.NewPublicInputs(&b, nil, [][]byte{custom}, [][]common.Hash{{reg.Keys[b.ProofSystems[0]].VKey, reg.Keys[b.ProofSystems[1]].VKey}}, common.Address{})
			require.NoError(t, err)
			hashes, err := in.ProofSystemHashes(2)
			require.NoError(t, err)
			for i, a := range atts {
				sig := bytes.Clone(a.Proof)
				sig[64] -= 27
				pub, err := crypto.SigToPub(hashes[i][:], sig)
				require.NoError(t, err)
				require.Equal(t, reg.Keys[a.ProofSystem].Signer, crypto.PubkeyToAddress(*pub))
			}
		})
	}
}
