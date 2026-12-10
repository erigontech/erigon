package pqcrypto

import (
	"fmt"
	"slices"
	"sync"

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
			if len(sig) != SignatureLength {
				return nil, fmt.Errorf("statement %d, signature %d: length %d, want %d", i, j, len(sig), SignatureLength)
			}
			if leaf := signatureLeafIndex(sig); leaf != s.LeafIndex {
				return nil, fmt.Errorf("statement %d, signature %d: signed at leaf %d, want %d", i, j, leaf, s.LeafIndex)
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

// MergeProofs is the spec stark_merge_proofs, in a tree of leanVM calls with at most 16 children each.
// Proofs of no statements are left out; if none is left, the result is an empty proof.
func MergeProofs(proofs []Proof) ([]byte, error) {
	return mergeProofs(proofs, maxMergeChildren)
}

func mergeProofs(proofs []Proof, maxChildren int) ([]byte, error) {
	var level []*leanpq.Aggregate
	defer func() { closeAggregates(level) }()
	for i, proof := range proofs {
		claims := statementClaims(proof.Statements)
		if (len(claims) == 0) != (len(proof.Bytes) == 0) {
			return nil, fmt.Errorf("proof %d: %d claims, %d bytes", i, len(claims), len(proof.Bytes))
		}
		if len(claims) == 0 {
			continue
		}
		child, err := leanpq.AggregateFromBytes(proof.Bytes, claims, nil)
		if err != nil {
			return nil, fmt.Errorf("proof %d: %w: %w", i, ErrInvalidProof, err)
		}
		level = append(level, child)
	}
	if len(level) == 0 {
		return nil, nil
	}
	// Close is idempotent, so the deferred close of level may close an aggregate a second time.
	for len(level) > 1 {
		var next []*leanpq.Aggregate
		for chunk := range slices.Chunk(level, maxChildren) {
			if len(chunk) == 1 {
				next = append(next, chunk[0])
				continue
			}
			merged, err := aggregate(chunk, nil, nil)
			if err != nil {
				closeAggregates(next)
				return nil, err
			}
			closeAggregates(chunk)
			next = append(next, merged)
		}
		level = next
	}
	return level[0].Bytes()
}

func closeAggregates(aggregates []*leanpq.Aggregate) {
	for _, a := range aggregates {
		a.Close()
	}
}
