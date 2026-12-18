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

// Package prove asks a prover to attest a settlement window over
// prove.v1.Prover/ProveStream, on a session it keeps across proofs.
//
// proto/prove.proto is copied unchanged from eez-association/eez-rollup0 at
// d15778b (crates/eez-control-rpc/proto/prove.proto), MIT licensed; provepb
// is generated from it by the root Makefile's grpc target. The session
// follows that revision's crates/eez-control-rpc/SPEC.md.
package prove

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/holiman/uint256"
	"google.golang.org/grpc"
	grpcbackoff "google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/diagnostics/metrics"
	"github.com/erigontech/erigon/eez/protocol"
	"github.com/erigontech/erigon/eez/prove/provepb"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types"
)

const (
	maxMessage = 1 << 30
	// maxReply bounds a decoded ServerFrame, as the reference composer does
	// (SPEC §2): a larger reply fails the request.
	maxReply     = 64 << 10
	firstBackoff = 100 // ms
	maxBackoff   = 1000
)

// exchange bounds the wait for each reply (SPEC §5).
var exchange = 5 * time.Second

var (
	// ErrAttestation reports a proof that does not attest the window.
	ErrAttestation = errors.New("prover response does not attest the window")
	// ErrReply reports a reply that does not answer its request.
	ErrReply = errors.New("prover reply does not answer the request")
)

// Witness is a block's execution witness.
type Witness struct {
	State, Codes, Keys, Headers [][]byte
}

// Window is a run of consecutive blocks a batch settles.
type Window struct {
	RollupID uint64
	// Batch settles the window; its proofs are left out of the request.
	Batch *protocol.ProofSystemBatch
	// Anchor is block From-1, the parent the batch settles from.
	Anchor   *types.Header
	From, To uint64
	// Hashes are the hashes of blocks From..To.
	Hashes []common.Hash
	// L1Parent and Time are, for a live batch, the parent's hash and the
	// timestamp of the L1 block it lands in, the terminal block's.
	L1Parent common.Hash
	Time     uint64
	// Block returns window block n with its witness.
	Block func(ctx context.Context, n uint64) (*types.Block, *Witness, error)
	// VKey, when set, is the verification key of the batch's one proof
	// system, in place of the client's.
	VKey common.Hash
}

// Client asks a prover for the attestation of a window, on a session it
// keeps across proofs while the prover retains it.
type Client struct {
	// conn is nil for a prover in this process.
	conn     *grpc.ClientConn
	prover   provepb.ProverClient
	attester common.Address
	vkey     common.Hash
	// Logger takes the session's events, which name the attester; nil
	// leaves them to the root logger.
	Logger log.Logger

	// life is the streams' parent context, which Close ends.
	life context.Context
	stop context.CancelFunc
	// lock serializes the requests of the session; a channel, so that a
	// wait for it ends with the waiter's context.
	lock     chan struct{}
	priority priority
	// endedAt is when the client last ended a stream.
	endedAt atomic.Int64
	// Guarded by lock. lockstep is set once the prover refused requests
	// sent ahead.
	sess     *retained
	request  uint64
	lockstep bool
}

// Dial returns a client of the prover at url, http://host:port or
// https://host:port, whose attestations recover to attester; vkey is the
// proof system's verification key in the public inputs. An https prover is
// reached under config, the defaults when nil.
func Dial(rawURL string, attester common.Address, vkey common.Hash, config *tls.Config) (*Client, error) {
	target, secure, err := Target(rawURL)
	if err != nil {
		return nil, err
	}
	creds := insecure.NewCredentials()
	if secure {
		creds = credentials.NewTLS(config)
	}
	conn, err := grpc.NewClient(target, grpc.WithTransportCredentials(creds),
		grpc.WithDefaultCallOptions(grpc.MaxCallSendMsgSize(maxMessage), grpc.MaxCallRecvMsgSize(maxReply)),
		// A slot's budget is seconds: a prover back from an outage is
		// redialled at once, not after a backoff grown over the outage.
		// Without a minimum, a connection attempt would have only the
		// backoff's 100 ms.
		grpc.WithConnectParams(grpc.ConnectParams{Backoff: grpcbackoff.Config{BaseDelay: 100 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: time.Second}, MinConnectTimeout: exchange}))
	if err != nil {
		return nil, fmt.Errorf("prover %s: %w", target, err)
	}
	c := newClient(provepb.NewProverClient(conn), attester, vkey)
	c.conn = conn
	return c, nil
}

func newClient(prover provepb.ProverClient, attester common.Address, vkey common.Hash) *Client {
	life, stop := context.WithCancel(context.Background())
	return &Client{prover: prover, attester: attester, vkey: vkey, life: life, stop: stop, lock: make(chan struct{}, 1)}
}

// ClientTLS returns the configuration of a connection to a prover whose
// certificate caFile's authorities sign, the system's when empty, presenting
// the certificate of certFile and keyFile when set.
func ClientTLS(caFile, certFile, keyFile string) (*tls.Config, error) {
	config := &tls.Config{MinVersion: tls.VersionTLS12}
	if caFile != "" {
		pem, err := os.ReadFile(caFile)
		if err != nil {
			return nil, err
		}
		config.RootCAs = x509.NewCertPool()
		if !config.RootCAs.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("%s holds no certificate", caFile)
		}
	}
	if certFile != "" || keyFile != "" {
		cert, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err != nil {
			return nil, err
		}
		config.Certificates = []tls.Certificate{cert}
	}
	return config, nil
}

// Target returns the host:port of a prover's URL, http://host:port or
// https://host:port, and whether it takes TLS. Its errors print the URL's
// scheme and host only: user info, path and query may carry an API key.
func Target(rawURL string) (string, bool, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return "", false, errors.New("prover url is not a URL")
	}
	if _, port, err := net.SplitHostPort(u.Host); err != nil || port == "" || (u.Path != "" && u.Path != "/") || u.RawQuery != "" {
		return "", false, fmt.Errorf("prover url %s://%s: want scheme://host:port alone", u.Scheme, u.Host)
	}
	switch u.Scheme {
	case "http":
		return u.Host, false, nil
	case "https":
		return u.Host, true, nil
	}
	return "", false, fmt.Errorf("prover url %s://%s: want http or https", u.Scheme, u.Host)
}

// Close gives up the session and releases the connection.
func (c *Client) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if c.acquire(ctx) == nil {
		c.discard()
		c.release()
	}
	c.stop()
	if c.conn == nil {
		return nil
	}
	return c.conn.Close()
}

func (c *Client) acquire(ctx context.Context) error {
	select {
	case c.lock <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *Client) release() { <-c.lock }

// failed counts a window the prover did not attest.
func (c *Client) failed() {
	metrics.GetOrCreateCounter(fmt.Sprintf(`eez_prover_failures_total{attester=%q}`, c.attester)).Inc()
}

func (c *Client) log() log.Logger {
	l := c.Logger
	if l == nil {
		l = log.Root()
	}
	return l.New("attester", c.attester)
}

// Prove returns the attester's 65-byte signature over the public inputs hash
// of w's batch, from the client's session: the blocks of w the session does
// not hold yet, then Finalize over the window.
func (c *Client) Prove(ctx context.Context, w *Window) ([]byte, error) {
	return c.attempt(ctx, w, time.Time{})
}

// attempt is Prove, refusing ErrTooLate a Finalize ready past start unless
// start is zero.
func (c *Client) attempt(ctx context.Context, w *Window, start time.Time) ([]byte, error) {
	if w.From == 0 || w.To < w.From {
		return nil, fmt.Errorf("window %d..%d", w.From, w.To)
	}
	if w.Anchor == nil || w.Anchor.Number.Uint64() != w.From-1 {
		return nil, fmt.Errorf("window %d..%d without block %d as its anchor", w.From, w.To, w.From-1)
	}
	if uint64(len(w.Hashes)) != w.To-w.From+1 {
		return nil, fmt.Errorf("window %d..%d with %d block hashes", w.From, w.To, len(w.Hashes))
	}
	custom, err := protocol.SettlementCustomData(w.Batch.BlockNumber, w.Time, w.L1Parent)
	if err != nil {
		return nil, err
	}
	settlement := &provepb.SettlementInput{}
	if custom != nil {
		// Rollup0's conditional proofs leave the chain ID and the parent's
		// number zero (SPEC §3).
		settlement.PostingContext = &provepb.L1PostingContext{TargetTimestamp: w.Time, ParentHash: w.L1Parent[:]}
	}
	unproven := *w.Batch
	unproven.Proofs = nil
	if settlement.AbiCalldata, err = protocol.EncodePostAndVerifyBatch(&unproven); err != nil {
		return nil, err
	}
	vkey := c.vkey
	if w.VKey != (common.Hash{}) {
		vkey = w.VKey
	}
	want, err := publicInputsHash(&unproven, vkey, custom)
	if err != nil {
		return nil, err
	}
	began := time.Now()
	defer c.priority.enter()()
	if err := c.acquire(ctx); err != nil {
		return nil, ended(ctx)
	}
	proof, sent, err := c.proveOnSession(ctx, w, settlement, start)
	c.release()
	if err != nil {
		c.failed()
		return nil, err
	}
	got, err := attest(proof.Proof, proof.PublicInputsHash, c.attester)
	if err != nil {
		c.failed()
		return nil, err
	}
	if got != want {
		c.failed()
		return nil, fmt.Errorf("%w: signed %x, the batch's public inputs hash is %x", ErrAttestation, got, want)
	}
	metrics.GetOrCreateHistogram(fmt.Sprintf(`eez_prover_attest_seconds{attester=%q}`, c.attester)).ObserveDuration(began)
	c.log().Info("[eez] prover attested the window", "event", "eez.prover_client.attested", "from", w.From, "to", w.To, "sent", sent, "elapsed", time.Since(began))
	return proof.Proof, nil
}

// rejection is the status of a rejected request, a Finalize when finalize,
// whose refusal alone may name an effect. A session the prover no longer
// holds is lost like a dropped stream: a new session can begin.
func rejection(r *provepb.Rejected, finalize bool) error {
	code := codes.Code(r.Code)
	if code == codes.OK {
		code = codes.Unknown
	}
	if code == codes.NotFound {
		return status.Errorf(codes.Aborted, "session lost: %s", r.Message)
	}
	s := status.New(code, r.Message)
	if finalize && code == codes.FailedPrecondition && len(r.Details) > 0 {
		if named, ok := named([]string{string(r.Details)}); ok {
			return &RefusedError{Refused: named, Status: s}
		}
	}
	return sentByProver(s.Err())
}

// windowBlock is window block n, the child of parent, with its state root.
func windowBlock(ctx context.Context, w *Window, n uint64, parent common.Hash) (*provepb.BlockWitness, common.Hash, error) {
	block, wit, err := w.Block(ctx, n)
	switch {
	case err != nil:
		return nil, common.Hash{}, err
	case block == nil || block.NumberU64() != n:
		return nil, common.Hash{}, errors.New("not the block of that height")
	case block.ParentHash() != parent:
		return nil, common.Hash{}, fmt.Errorf("parent %x, not the previous block %x", block.ParentHash(), parent)
	}
	return blockWitness(block, wit)
}

// blockWitness is block with its witness, as a Block request carries it, and
// its state root.
func blockWitness(block *types.Block, wit *Witness) (*provepb.BlockWitness, common.Hash, error) {
	if wit == nil {
		return nil, common.Hash{}, errors.New("no witness")
	}
	enc, err := rlp.EncodeToBytes(block)
	if err != nil {
		return nil, common.Hash{}, err
	}
	hash, parentHash := block.Hash(), block.ParentHash()
	return &provepb.BlockWitness{
		Number:     block.NumberU64(),
		Hash:       hash[:],
		ParentHash: parentHash[:],
		Rlp:        enc,
		Witness:    &provepb.ExecutionWitness{State: wit.State, Codes: wit.Codes, Keys: wit.Keys, Headers: wit.Headers},
	}, block.Root(), nil
}

// ErrTooLate reports a proof request whose start passed before it could be
// sent, or before its blocks were ready: the node's delay, not the window's.
var ErrTooLate = errors.New("too late to start a proof request")

// ProveBy proves w, repeating the request after a transient failure while a
// request can start by start. Each request has per, or with per zero what is
// left before start, and starts its proof, the Finalize, by start.
func (c *Client) ProveBy(ctx context.Context, w *Window, start time.Time, per time.Duration) ([]byte, error) {
	return retry(ctx, start, per, func(ctx context.Context) ([]byte, error) { return c.attempt(ctx, w, start) })
}

// Charged reports a failure of a request its composition answers for: a
// status a prover sent, a transient failure outlasting its retries, or a
// quorum's verdict on its members' failures; not one the node met, nor an
// unavailable prover, which refused nothing.
func Charged(err error) bool {
	if errors.Is(err, ErrRegistration) {
		return false
	}
	if q, ok := errors.AsType[*QuorumError](err); ok {
		_, c := q.verdict()
		return c
	}
	return charged(err) && !outage(err)
}

// outage reports an unavailable prover.
func outage(err error) bool {
	_, sent := errors.AsType[*SentError](err)
	return !sent && status.Code(err) == codes.Unavailable
}

func charged(err error) bool {
	if _, ok := errors.AsType[*SentError](err); ok {
		return true
	}
	switch status.Code(err) {
	case codes.OK, codes.Unknown, codes.Canceled:
		return false
	}
	return true
}

// SentError is an UNKNOWN or CANCELLED received while the request still ran:
// the prover's rejection, unlike the node's failures of the same codes. A
// closing connection or a non-gRPC intermediary is read as the prover too.
type SentError struct{ Status *status.Status }

func (e *SentError) Error() string { return e.Status.Err().Error() }

func (e *SentError) GRPCStatus() *status.Status { return e.Status }

// sentByProver marks err, a status received while the request still ran,
// as the prover's.
func sentByProver(err error) error {
	if s, ok := status.FromError(err); ok && (s.Code() == codes.Unknown || s.Code() == codes.Canceled) {
		return &SentError{Status: s}
	}
	return err
}

// Retryable reports a transient failure, which the same request may not meet
// again.
func Retryable(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.Aborted:
		return true
	}
	return false
}

func retry(ctx context.Context, start time.Time, per time.Duration, attempt func(context.Context) ([]byte, error)) ([]byte, error) {
	if time.Now().After(start) {
		return nil, ErrTooLate
	}
	for n := 1; ; n++ {
		limit := per
		if limit == 0 {
			limit = time.Until(start)
		}
		actx, cancel := context.WithTimeout(ctx, limit)
		proof, err := attempt(actx)
		cancel()
		switch {
		case err == nil:
			return proof, nil
		case ctx.Err() != nil:
			return nil, ctx.Err()
		case !Retryable(err):
			return nil, err
		}
		wait := backoff(n, rand.Uint64())
		if !time.Now().Add(wait).Before(start) {
			return nil, err
		}
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return nil, ctx.Err()
		case <-t.C:
		}
		if !time.Now().Before(start) {
			return nil, err
		}
	}
}

// backoff is the wait after failed attempt: doubling from 100 ms up to 1 s,
// within ±20% by seed.
func backoff(attempt int, seed uint64) time.Duration {
	base := min(uint64(firstBackoff)<<min(max(attempt-1, 0), 31), maxBackoff)
	jitter := base / 5
	return time.Duration(base-jitter+seed%(2*jitter+1)) * time.Millisecond
}

// attest returns hash when sig is the attester's strict signature over it:
// 65 bytes r‖s‖v, v 27 or 28, s in the lower half of the curve order.
func attest(sig, hash []byte, attester common.Address) (common.Hash, error) {
	if len(sig) != 65 || len(hash) != 32 {
		return common.Hash{}, fmt.Errorf("%w: %d-byte signature over a %d-byte hash", ErrAttestation, len(sig), len(hash))
	}
	v := sig[64]
	if v != 27 && v != 28 {
		return common.Hash{}, fmt.Errorf("%w: v %d", ErrAttestation, v)
	}
	r, s := new(uint256.Int).SetBytes(sig[:32]), new(uint256.Int).SetBytes(sig[32:64])
	if !crypto.TransactionSignatureIsValid(v-27, r, s, false) {
		return common.Hash{}, fmt.Errorf("%w: not a canonical signature", ErrAttestation)
	}
	pub, err := crypto.SigToPub(hash, append(bytes.Clone(sig[:64]), v-27))
	if err != nil {
		return common.Hash{}, fmt.Errorf("%w: %w", ErrAttestation, err)
	}
	if signer := crypto.PubkeyToAddress(*pub); signer != attester {
		return common.Hash{}, fmt.Errorf("%w: signed by %x, not the attester %x", ErrAttestation, signer, attester)
	}
	return common.BytesToHash(hash), nil
}

// publicInputsHash is the hash the attester signs for b, whose one proof
// system has verification key vkey, binding custom, the manager's custom
// data of the batch.
func publicInputsHash(b *protocol.ProofSystemBatch, vkey common.Hash, custom []byte) (common.Hash, error) {
	if b.BindMsgSenderInPublicInput {
		return common.Hash{}, errors.New("batch binds its sender, which is the poster's to set")
	}
	n := len(b.RollupIDsWithProofSystems)
	vkeys, customs := make([][]common.Hash, n), make([][]byte, n)
	for i, r := range b.RollupIDsWithProofSystems {
		vkeys[i] = slices.Repeat([]common.Hash{vkey}, len(r.ProofSystemIndexes))
		customs[i] = custom
	}
	p, err := protocol.NewPublicInputs(b, nil, customs, vkeys, common.Address{})
	if err != nil {
		return common.Hash{}, err
	}
	hashes, err := p.ProofSystemHashes(len(b.ProofSystems))
	if err != nil {
		return common.Hash{}, err
	}
	if len(hashes) != 1 {
		return common.Hash{}, fmt.Errorf("batch of %d proof systems, not one", len(hashes))
	}
	return hashes[0], nil
}

// detailsTrailer carries a status's details: for a refusal, a ProveFailure
// unwrapped.
const detailsTrailer = "grpc-status-details-bin"

// mismatch begins the message of the INTERNAL status grpc-go reports when a
// status's details decode as a google.rpc.Status of another code, as a
// ProveFailure may; the code sent follows it.
const mismatch = "grpc-status-details-bin mismatch: grpc-status="

// Refused names the effect a prover refused a window for: an outbound
// transaction by its index and hash in the terminal block, or an inbound
// effect by the index and hash of its entry in the batch.
type Refused struct {
	Outbound bool
	Index    uint32
	Hash     common.Hash
}

func (r Refused) String() string {
	if r.Outbound {
		return fmt.Sprintf("outbound transaction %d %x", r.Index, r.Hash)
	}
	return fmt.Sprintf("entry %d %x", r.Index, r.Hash)
}

// RefusedError is a prover's refusal of a window for the effect it names.
type RefusedError struct {
	Refused
	Status *status.Status
}

func (e *RefusedError) Error() string {
	return fmt.Sprintf("%v, refusing %v", e.Status.Err(), e.Refused)
}

func (e *RefusedError) GRPCStatus() *status.Status { return e.Status }

// Refusal returns the effect err refuses a window for: a lone prover's, or
// the one a failed quorum's members agree on, never a single member's.
func Refusal(err error) (Refused, bool) {
	if q, ok := errors.AsType[*QuorumError](err); ok {
		if q.Refused == nil {
			return Refused{}, false
		}
		return *q.Refused, true
	}
	if e, ok := errors.AsType[*RefusedError](err); ok {
		return e.Refused, true
	}
	return Refused{}, false
}

// received returns err, the failure of a request, with the code the prover
// sent: a RefusedError when the request is a Finalize, the code
// FAILED_PRECONDITION and trailer's details name one effect, as a
// rejection's details name one only for a Finalize.
func received(err error, trailer metadata.MD, finalize bool) error {
	s, ok := status.FromError(err)
	if !ok {
		return err
	}
	if code, ok := sent(s, trailer.Get(detailsTrailer)); ok {
		s = status.New(code, s.Message())
		err = s.Err()
	}
	if !finalize || s.Code() != codes.FailedPrecondition {
		return err
	}
	r, ok := named(trailer.Get(detailsTrailer))
	if !ok {
		return err
	}
	return &RefusedError{Refused: r, Status: s}
}

// sent returns the code of a failure grpc-go reports as INTERNAL because
// details, its one value, decode as a google.rpc.Status of another code;
// the message is grpc-go's only then, not a status the prover sent.
func sent(s *status.Status, details []string) (codes.Code, bool) {
	rest, ok := strings.CutPrefix(s.Message(), mismatch)
	if s.Code() != codes.Internal || !ok || len(details) != 1 {
		return 0, false
	}
	// A google.rpc.Status, the type of s's proto, without importing it.
	p := s.Proto()
	d := p.ProtoReflect().New()
	if proto.Unmarshal([]byte(details[0]), d.Interface()) != nil || proto.Equal(d.Interface(), p) {
		return 0, false
	}
	other := d.Get(d.Descriptor().Fields().ByName("code")).Int()
	for c := codes.Canceled; c <= codes.Unauthenticated; c++ {
		if strings.HasPrefix(rest, c.String()+",") && int64(c) != other {
			return c, true
		}
	}
	return 0, false
}

// named returns the effect details, one ProveFailure, name by an index and
// a 32-byte hash.
func named(details []string) (Refused, bool) {
	if len(details) != 1 {
		return Refused{}, false
	}
	var f provepb.ProveFailure
	if proto.Unmarshal([]byte(details[0]), &f) != nil {
		return Refused{}, false
	}
	switch {
	case f.GetOutbound() != nil:
		if h := f.GetOutbound().GetTransactionHash(); len(h) == length.Hash {
			return Refused{Outbound: true, Index: f.GetOutbound().GetTransactionIndex(), Hash: common.BytesToHash(h)}, true
		}
	case f.GetInbound() != nil:
		if h := f.GetInbound().GetEntryHash(); len(h) == length.Hash {
			return Refused{Index: f.GetInbound().GetEntryIndex(), Hash: common.BytesToHash(h)}, true
		}
	}
	return Refused{}, false
}
