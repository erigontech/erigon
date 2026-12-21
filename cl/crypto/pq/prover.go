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

package pq

import (
	"fmt"
	"maps"
	"sync"
	"time"

	leanpq "leanvm.org/go"
)

const maxMergeChildren = 16

// Proof is a STARK proof with the statements it proves.
type Proof struct {
	Statements []Statement
	Bytes      []byte
}

// The leanVM prover is one per process: it proves one job at a time and starts its threads on the
// first job.
var prover struct {
	mu      sync.Mutex
	started bool
	threads int
}

// SetProverThreads sets the thread count the prover starts with, 0 for one per physical core. leanVM cannot
// change the count once it runs, so after the first job only the same count is accepted.
func SetProverThreads(threads int) error {
	if threads < 0 {
		return fmt.Errorf("prover threads %d, want >= 0", threads)
	}
	prover.mu.Lock()
	defer prover.mu.Unlock()
	if prover.started && threads != prover.threads {
		return fmt.Errorf("the leanVM prover already runs with %d threads", prover.threads)
	}
	prover.threads = threads
	return nil
}

// Observer is told right before a leanVM proving call and when it returns.
type Observer interface {
	BackendStarted()
	BackendFinished()
}

func aggregate(children []*leanpq.Aggregate, signed []leanpq.XmssSignedMessage, observer Observer) (*leanpq.Aggregate, error) {
	prover.mu.Lock()
	defer prover.mu.Unlock()
	if !prover.started {
		if err := leanpq.Setup(prover.threads); err != nil {
			return nil, fmt.Errorf("start the leanVM prover: %w", err)
		}
		prover.started = true
	}
	if observer == nil {
		return leanpq.AggregateSignatures(children, signed, nil)
	}
	observer.BackendStarted()
	proof, err := leanpq.AggregateSignatures(children, signed, nil)
	observer.BackendFinished()
	return proof, err
}

// ProveAggregates is the spec stark_prove_aggregates. No signatures give an empty proof.
func ProveAggregates(statements []Statement, signatures [][][]byte) ([]byte, error) {
	return ProveAggregatesObserved(statements, signatures, nil)
}

// ProveAggregatesObserved is ProveAggregates that tells observer about its leanVM call, if it makes one.
func ProveAggregatesObserved(statements []Statement, signatures [][][]byte, observer Observer) ([]byte, error) {
	if len(statements) != len(signatures) {
		return nil, fmt.Errorf("%d statements, %d signature lists", len(statements), len(signatures))
	}
	var signed []leanpq.XmssSignedMessage
	for i, s := range statements {
		if len(signatures[i]) != len(s.Pubkeys) {
			return nil, fmt.Errorf("statement %d: %d pubkeys, %d signatures", i, len(s.Pubkeys), len(signatures[i]))
		}
		for j, sig := range signatures[i] {
			if len(sig) != XMSSSignatureSize {
				return nil, fmt.Errorf("statement %d, signature %d: length %d, want %d", i, j, len(sig), XMSSSignatureSize)
			}
			signed = append(signed, leanpq.XmssSignedMessage{PublicKey: s.Pubkeys[j], Message: s.Message, Signature: leanpq.XmssSignature(sig)})
		}
	}
	if len(signed) == 0 {
		return nil, nil
	}
	proof, err := aggregate(nil, signed, observer)
	if err != nil {
		return nil, err
	}
	defer proof.Close()
	return proof.Bytes()
}

// MergeObserver is told about each leanVM call of a merge: right before the call, with its input proofs and the
// distinct messages of their statements, and after it, with the time the call returned and the size of its proof.
type MergeObserver interface {
	CallStarted(inputs, messages int)
	CallFinished(returned time.Time, proofBytes int, err error)
}

// mergeCall tells a MergeObserver about one leanVM call.
type mergeCall struct {
	observer         MergeObserver
	inputs, messages int
	started          bool
	returned         time.Time
}

func (c *mergeCall) BackendStarted() {
	c.started = true
	c.observer.CallStarted(c.inputs, c.messages)
}

func (c *mergeCall) BackendFinished() { c.returned = time.Now() }

// MergeProofs is the spec stark_merge_proofs, in a tree of leanVM calls with at most 16 children each, and tells
// observer, if not nil, about each call. Proofs of no statements are left out; if none is left, the result is an empty proof.
func MergeProofs(proofs []Proof, observer MergeObserver) ([]byte, error) {
	return mergeProofsObserved(proofs, maxMergeChildren, observer)
}

func mergeProofsObserved(proofs []Proof, maxChildren int, observer MergeObserver) ([]byte, error) {
	var (
		level []*leanpq.Aggregate
		// The messages of the statements under each aggregate of level, kept only for the observer.
		messages []map[[MessageSize]byte]struct{}
	)
	defer func() { closeAggregates(level) }()
	for i, proof := range proofs {
		claims := Claims(proof.Statements)
		if (len(claims) == 0) != (len(proof.Bytes) == 0) {
			return nil, fmt.Errorf("proof %d: %d claims, %d bytes", i, len(claims), len(proof.Bytes))
		}
		if len(claims) == 0 {
			continue
		}
		child, err := leanpq.AggregateFromBytes(proof.Bytes, leanClaims(claims), nil)
		if err != nil {
			return nil, fmt.Errorf("proof %d: %w: %w", i, ErrInvalidProof, err)
		}
		level = append(level, child)
		if observer != nil {
			own := make(map[[MessageSize]byte]struct{})
			for _, s := range proof.Statements {
				own[s.Message] = struct{}{}
			}
			messages = append(messages, own)
		}
	}
	if len(level) == 0 {
		return nil, nil
	}
	// Close is idempotent, so the deferred close of level may close an aggregate a second time.
	for len(level) > 1 {
		var (
			next         []*leanpq.Aggregate
			nextMessages []map[[MessageSize]byte]struct{}
		)
		for start := 0; start < len(level); start += maxChildren {
			chunk := level[start:min(start+maxChildren, len(level))]
			var union map[[MessageSize]byte]struct{}
			if observer != nil {
				union = make(map[[MessageSize]byte]struct{})
				for _, own := range messages[start : start+len(chunk)] {
					maps.Copy(union, own)
				}
				nextMessages = append(nextMessages, union)
			}
			if len(chunk) == 1 {
				next = append(next, chunk[0])
				continue
			}
			merged, err := mergeCallObserved(chunk, observer, len(union))
			if err != nil {
				closeAggregates(next)
				return nil, err
			}
			closeAggregates(chunk)
			next = append(next, merged)
		}
		level, messages = next, nextMessages
	}
	return level[0].Bytes()
}

// mergeCallObserved makes one leanVM merge call and tells observer about it, if the call was made.
func mergeCallObserved(children []*leanpq.Aggregate, observer MergeObserver, messages int) (*leanpq.Aggregate, error) {
	if observer == nil {
		return aggregate(children, nil, nil)
	}
	call := &mergeCall{observer: observer, inputs: len(children), messages: messages}
	merged, err := aggregate(children, nil, call)
	if !call.started {
		return merged, err
	}
	size := 0
	if err == nil {
		proof, bytesErr := merged.Bytes()
		size, err = len(proof), bytesErr
		if err != nil {
			merged.Close()
			merged = nil
		}
	}
	observer.CallFinished(call.returned, size, err)
	return merged, err
}

func closeAggregates(aggregates []*leanpq.Aggregate) {
	for _, a := range aggregates {
		a.Close()
	}
}
