package services

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/semaphore"

	"github.com/erigontech/erigon/cl/lifecycle"
	"github.com/erigontech/erigon/cl/monitor"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/node/gointerfaces/sentinelproto"
)

const (
	batchSignatureVerificationThreshold  = 50
	reservedSize                         = 512
	batchCheckInterval                   = 50 * time.Millisecond
	payloadAttestationBatchCheckInterval = 20 * time.Millisecond
	peerBanQueueSize                     = 256
)

var blsVerifyMultipleSignatures = bls.VerifyMultipleSignaturesDecompressed

type BatchSignatureVerifier struct {
	sentinel                   sentinelproto.SentinelClient
	attVerifyAndExecute        chan *AggregateVerificationData
	aggregateProofVerify       chan *AggregateVerificationData
	blsToExecutionChangeVerify chan *AggregateVerificationData
	syncContributionVerify     chan *AggregateVerificationData
	syncCommitteeMessage       chan *AggregateVerificationData
	voluntaryExitVerify        chan *AggregateVerificationData
	payloadAttestationVerify   chan *AggregateVerificationData
	peerBanQueue               chan *sentinelproto.Peer
	pendingPeerBansMu          sync.Mutex
	pendingPeerBans            map[string]struct{}
	fallbackVerificationBudget int64
	fallbackVerificationLimit  *semaphore.Weighted
	ctx                        context.Context
	bundle                     *lifecycle.Bundle
}

var ErrInvalidBlsSignature = errors.New("invalid bls signature")

type AggregateVerificationData struct {
	barrier    chan struct{}
	Signatures [][]byte
	SignRoots  [][]byte
	Pks        [][]byte
	// decodedPks is nil or has one entry per signature; a non-nil entry replaces Pks[i] and is not validated again.
	decodedPks  []bls.PublicKey
	F           func()
	Claim       func() error
	SendingPeer *sentinelproto.Peer
	verified    []bls.Signature
	result      chan error
	waiterDone  <-chan struct{}
	queuedAt    time.Time
	claimErr    error
	decided     atomic.Bool
}

// VerifiedSignature returns signature i as the batch verification decompressed it, or nil when it was verified on its
// own after a failed batch.
func (v *AggregateVerificationData) VerifiedSignature(i int) *bls.Signature {
	if i >= len(v.verified) {
		return nil
	}
	return &v.verified[i]
}

func NewBatchSignatureVerifier(ctx context.Context, sentinel sentinelproto.SentinelClient) *BatchSignatureVerifier {
	b := lifecycle.NewBundle()
	b.Start(ctx)
	fallbackVerificationBudget := int64(runtime.GOMAXPROCS(0))
	verifier := &BatchSignatureVerifier{
		ctx:                        b.Ctx(),
		bundle:                     b,
		sentinel:                   sentinel,
		attVerifyAndExecute:        make(chan *AggregateVerificationData, 1024),
		aggregateProofVerify:       make(chan *AggregateVerificationData, 1024),
		blsToExecutionChangeVerify: make(chan *AggregateVerificationData, 1024),
		syncContributionVerify:     make(chan *AggregateVerificationData, 1024),
		syncCommitteeMessage:       make(chan *AggregateVerificationData, 1024),
		voluntaryExitVerify:        make(chan *AggregateVerificationData, 1024),
		payloadAttestationVerify:   make(chan *AggregateVerificationData, 1024),
		fallbackVerificationBudget: fallbackVerificationBudget,
		fallbackVerificationLimit:  semaphore.NewWeighted(fallbackVerificationBudget),
	}
	if sentinel != nil {
		verifier.peerBanQueue = make(chan *sentinelproto.Peer, peerBanQueueSize)
		verifier.pendingPeerBans = make(map[string]struct{})
	}
	return verifier
}

func (b *BatchSignatureVerifier) VerifyAttestation(ctx context.Context, data *AggregateVerificationData) error {
	return b.verifyAndWait(ctx, b.attVerifyAndExecute, data)
}

func (b *BatchSignatureVerifier) VerifyAggregateProof(ctx context.Context, data *AggregateVerificationData) error {
	return b.verifyAndWait(ctx, b.aggregateProofVerify, data)
}

func (b *BatchSignatureVerifier) VerifyBlsToExecutionChange(ctx context.Context, data *AggregateVerificationData) error {
	return b.verifyAndWait(ctx, b.blsToExecutionChangeVerify, data)
}

func (b *BatchSignatureVerifier) VerifySyncContribution(ctx context.Context, data *AggregateVerificationData) error {
	return b.verifyAndWait(ctx, b.syncContributionVerify, data)
}

func (b *BatchSignatureVerifier) VerifySyncCommitteeMessage(ctx context.Context, data *AggregateVerificationData) error {
	return b.verifyAndWait(ctx, b.syncCommitteeMessage, data)
}

func (b *BatchSignatureVerifier) VerifyVoluntaryExit(ctx context.Context, data *AggregateVerificationData) error {
	return b.verifyAndWait(ctx, b.voluntaryExitVerify, data)
}

func (b *BatchSignatureVerifier) VerifyPayloadAttestation(ctx context.Context, data *AggregateVerificationData) error {
	return b.verifyAndWait(ctx, b.payloadAttestationVerify, data)
}

// verifyAndWait blocks until the entry's batch is verified so libp2p forwards gossip only after signature checks.
func (b *BatchSignatureVerifier) verifyAndWait(ctx context.Context, queue chan<- *AggregateVerificationData, data *AggregateVerificationData) error {
	data.result = make(chan error)
	waiterDone := make(chan struct{})
	data.waiterDone = waiterDone
	data.queuedAt = time.Now()
	defer close(waiterDone)
	select {
	case queue <- data:
	case <-ctx.Done():
		return fmt.Errorf("%w: signature verification canceled: %w", ErrIgnore, ctx.Err())
	case <-b.ctx.Done():
		return fmt.Errorf("%w: batch signature verifier stopped: %w", ErrIgnore, b.ctx.Err())
	}

	select {
	case err := <-data.result:
		return err
	case <-ctx.Done():
		return data.abandon(fmt.Errorf("%w: signature verification canceled: %w", ErrIgnore, ctx.Err()))
	case <-b.ctx.Done():
		return data.abandon(fmt.Errorf("%w: batch signature verifier stopped: %w", ErrIgnore, b.ctx.Err()))
	}
}

func (v *AggregateVerificationData) abandon(err error) error {
	if v.decided.CompareAndSwap(false, true) {
		return err
	}
	return <-v.result
}

func (b *BatchSignatureVerifier) ImmediateVerification(data *AggregateVerificationData) error {
	callbacks, err := b.processSignatureVerification([]*AggregateVerificationData{data})
	for _, callback := range callbacks {
		callback()
	}
	return cmp.Or(err, data.claimErr)
}

// immediateVerificationAndStore verifies data now and runs store if the signature is valid and the claim succeeds. It
// returns ErrIgnore when store reports that nothing was stored, so the caller does not publish it.
func (b *BatchSignatureVerifier) immediateVerificationAndStore(data *AggregateVerificationData, store func() bool) error {
	stored := false
	data.F = func() { stored = store() }
	if err := b.ImmediateVerification(data); err != nil {
		return err
	}
	if !stored {
		return ErrIgnore
	}
	return nil
}

func (b *BatchSignatureVerifier) Start() {
	if b.peerBanQueue != nil {
		b.bundle.Go(func(context.Context) { b.runPeerBans() })
	}
	b.startVerifier(b.attVerifyAndExecute, batchCheckInterval)
	b.startVerifier(b.aggregateProofVerify, batchCheckInterval)
	b.startVerifier(b.blsToExecutionChangeVerify, batchCheckInterval)
	b.startVerifier(b.syncContributionVerify, batchCheckInterval)
	b.startVerifier(b.syncCommitteeMessage, batchCheckInterval)
	b.startVerifier(b.voluntaryExitVerify, batchCheckInterval)
	b.startVerifier(b.payloadAttestationVerify, payloadAttestationBatchCheckInterval)
}

// Stop cancels the verifier's ctx and waits for its worker goroutines to
// return. Idempotent.
func (b *BatchSignatureVerifier) Stop() {
	b.bundle.Stop()
}

func (b *BatchSignatureVerifier) runPeerBans() {
	for {
		select {
		case <-b.ctx.Done():
			return
		case peerToBan := <-b.peerBanQueue:
			if _, err := b.sentinel.BanPeer(b.ctx, peerToBan); err != nil {
				log.Debug("[BatchVerifier] failed to ban peer", "peer", peerToBan.Pid, "err", err)
			}
			b.pendingPeerBansMu.Lock()
			delete(b.pendingPeerBans, peerToBan.Pid)
			b.pendingPeerBansMu.Unlock()
		}
	}
}

func (b *BatchSignatureVerifier) startVerifier(incoming chan *AggregateVerificationData, interval time.Duration) {
	callbacks := make(chan func(), cap(incoming))
	b.bundle.Go(func(context.Context) { b.runCallbacks(callbacks) })
	b.bundle.Go(func(context.Context) { b.start(incoming, callbacks, interval) })
}

// When receiving AggregateVerificationData, we simply collect all the signature verification data
// and verify them together - running the final functions of the accepted entries afterwards
func (b *BatchSignatureVerifier) start(incoming chan *AggregateVerificationData, callbacks chan<- func(), interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	aggregateVerificationData := make([]*AggregateVerificationData, 0, reservedSize)
	for {
		var tick <-chan time.Time
		if len(aggregateVerificationData) > 0 {
			tick = ticker.C
		}
		select {
		case <-b.ctx.Done():
			return
		case verification := <-incoming:
			if verification.barrier != nil {
				if len(aggregateVerificationData) > 0 && !b.processBatch(aggregateVerificationData, callbacks) {
					return
				}
				aggregateVerificationData = make([]*AggregateVerificationData, 0, reservedSize)
				select {
				case callbacks <- func() { close(verification.barrier) }:
				case <-b.ctx.Done():
					return
				}
				continue
			}
			aggregateVerificationData = append(aggregateVerificationData, verification)
			if len(aggregateVerificationData) >= batchSignatureVerificationThreshold {
				if !b.processBatch(aggregateVerificationData, callbacks) {
					return
				}
				ticker.Reset(interval)
				// clear the slice
				aggregateVerificationData = make([]*AggregateVerificationData, 0, reservedSize)
			}
		case due := <-tick:
			if due.Before(aggregateVerificationData[0].queuedAt) {
				continue
			}
			if !b.processBatch(aggregateVerificationData, callbacks) {
				return
			}
			// clear the slice
			aggregateVerificationData = make([]*AggregateVerificationData, 0, reservedSize)
		}
	}
}

func (b *BatchSignatureVerifier) processBatch(aggregateVerificationData []*AggregateVerificationData, callbacks chan<- func()) bool {
	fns, err := b.processSignatureVerification(aggregateVerificationData)
	if err != nil {
		log.Debug("[BatchVerifier] batch signature verification failed", "err", err)
	}
	for _, callback := range fns {
		select {
		case callbacks <- callback:
		case <-b.ctx.Done():
			return false
		}
	}
	return true
}

func (b *BatchSignatureVerifier) runCallbacks(callbacks <-chan func()) {
	for {
		select {
		case <-b.ctx.Done():
			return
		case callback := <-callbacks:
			callback()
		}
	}
}

func (b *BatchSignatureVerifier) processSignatureVerification(aggregateVerificationData []*AggregateVerificationData) ([]func(), error) {
	signatures, signRoots, pks :=
		make([][]byte, 0, reservedSize),
		make([][]byte, 0, reservedSize),
		make([][]byte, 0, reservedSize)
	decoded := make([]bls.PublicKey, 0, reservedSize)

	for _, v := range aggregateVerificationData {
		if v.decodedPks != nil {
			decoded = append(decoded, v.decodedPks...)
		} else {
			decoded = append(decoded, make([]bls.PublicKey, len(v.Signatures))...)
		}
		signatures, signRoots, pks =
			append(signatures, v.Signatures...),
			append(signRoots, v.SignRoots...),
			append(pks, v.Pks...)
	}
	verified, err := b.runBatchVerification(signatures, signRoots, pks, decoded)
	if err != nil {
		return b.handleIncorrectSignatures(aggregateVerificationData), err
	}
	if len(verified) == len(signatures) {
		for _, v := range aggregateVerificationData {
			v.verified, verified = verified[:len(v.Signatures):len(v.Signatures)], verified[len(v.Signatures):]
		}
	}

	fns := make([]func(), 0, len(aggregateVerificationData))
	for _, v := range aggregateVerificationData {
		if v.accept() {
			fns = append(fns, v.F)
		}
	}
	return fns, nil
}

// we could locate failing signature with binary search but for now let's choose simplicity over optimisation.
func (b *BatchSignatureVerifier) handleIncorrectSignatures(aggregateVerificationData []*AggregateVerificationData) []func() {
	verificationResults := make([]struct {
		valid bool
		err   error
	}, len(aggregateVerificationData))
	var group sync.WaitGroup
	for i, v := range aggregateVerificationData {
		weight := min(int64(len(v.Signatures)), b.fallbackVerificationBudget)
		_ = b.fallbackVerificationLimit.Acquire(context.Background(), weight)
		group.Go(func() {
			defer b.fallbackVerificationLimit.Release(weight)
			verificationResults[i].valid, _, verificationResults[i].err = blsVerifyMultipleSignatures(v.Signatures, v.SignRoots, v.Pks, v.decodedPks)
		})
	}
	group.Wait()

	callbacks := make([]func(), 0, len(aggregateVerificationData))
	var peerToBan *sentinelproto.Peer
	for i, v := range aggregateVerificationData {
		valid, err := verificationResults[i].valid, verificationResults[i].err
		if err != nil {
			log.Debug("[BatchVerifier] signature verification failed", "err", err)
			reported := v.report(err)
			if peerToBan == nil && !reported {
				peerToBan = v.SendingPeer
			}
			continue
		}

		if !valid {
			reported := v.report(ErrInvalidBlsSignature)
			if peerToBan == nil && !reported && v.SendingPeer != nil {
				peerToBan = v.SendingPeer
				log.Debug("[BatchVerifier] received invalid signature on the gossip", "peer", peerToBan.Pid)
			}
			continue
		}

		if v.accept() {
			callbacks = append(callbacks, v.F)
		}
	}
	b.banPeer(peerToBan)
	return callbacks
}

func (b *BatchSignatureVerifier) banPeer(peerToBan *sentinelproto.Peer) {
	if b.peerBanQueue == nil || peerToBan == nil {
		return
	}
	b.pendingPeerBansMu.Lock()
	defer b.pendingPeerBansMu.Unlock()
	if _, pending := b.pendingPeerBans[peerToBan.Pid]; pending {
		return
	}
	select {
	case b.peerBanQueue <- peerToBan:
		b.pendingPeerBans[peerToBan.Pid] = struct{}{}
	default:
		log.Debug("[BatchVerifier] peer ban queue full, dropping ban", "peer", peerToBan.Pid)
	}
}

func (v *AggregateVerificationData) accept() bool {
	if v.Claim != nil {
		if v.result != nil && !v.decided.CompareAndSwap(false, true) {
			return false
		}
		v.claimErr = v.Claim()
	}
	v.report(v.claimErr)
	return v.claimErr == nil
}

func (v *AggregateVerificationData) report(err error) bool {
	if v.result == nil {
		return false
	}
	select {
	case v.result <- err:
		return true
	case <-v.waiterDone:
		return false
	}
}

func (b *BatchSignatureVerifier) runBatchVerification(signatures, signRoots, pks [][]byte, decoded []bls.PublicKey) ([]bls.Signature, error) {
	start := time.Now()
	valid, verified, err := blsVerifyMultipleSignatures(signatures, signRoots, pks, decoded)
	if err != nil {
		return nil, errors.New("batch signature verification failed with the error: " + err.Error())
	}
	monitor.ObserveBatchVerificationThroughput(time.Since(start), len(signatures))

	if !valid {
		return nil, ErrInvalidBlsSignature
	}

	return verified, nil
}

func (b *BatchSignatureVerifier) FlushAttestations(ctx context.Context) error {
	if err := b.flush(ctx, b.attVerifyAndExecute); err != nil {
		return err
	}
	return b.flush(ctx, b.aggregateProofVerify)
}

func (b *BatchSignatureVerifier) flush(ctx context.Context, queue chan<- *AggregateVerificationData) error {
	done := make(chan struct{})
	select {
	case queue <- &AggregateVerificationData{barrier: done}:
	case <-ctx.Done():
		return ctx.Err()
	case <-b.ctx.Done():
		return b.ctx.Err()
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-b.ctx.Done():
		return b.ctx.Err()
	}
}
