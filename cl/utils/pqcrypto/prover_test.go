package pqcrypto

import (
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestSign(t *testing.T) {
	const leafIndex = 70_000
	s := newSigner(t, 1)
	message := [32]byte{2}

	sig, err := Sign(s.key, leafIndex, message)
	require.NoError(t, err)
	require.NoError(t, VerifyXMSS(s.pubkey, leafIndex, message, sig))

	_, err = Sign(s.key, math.MaxUint32+1, message)
	require.Error(t, err)
}

// signStatement signs the statement's message at its leaf with every signer, in the order of its pubkeys.
func signStatement(t testing.TB, signers []signer, statement *Statement, message [32]byte, leafIndex uint64) [][]byte {
	t.Helper()
	statement.Message, statement.LeafIndex = message, leafIndex
	signatures := make([][]byte, len(signers))
	for i, s := range signers {
		statement.Pubkeys = append(statement.Pubkeys, s.pubkey)
		sig, err := Sign(s.key, leafIndex, message)
		require.NoError(t, err)
		signatures[i] = sig
	}
	return signatures
}

func TestProveAggregates(t *testing.T) {
	a, b, c := newSigner(t, 1), newSigner(t, 2), newSigner(t, 3)
	statements := make([]Statement, 2)
	signatures := [][][]byte{
		signStatement(t, []signer{a, b}, &statements[0], [32]byte{0x11}, AttestationLeafIndex(4)),
		signStatement(t, []signer{c}, &statements[1], [32]byte{0x22}, AttestationLeafIndex(5)),
	}

	start := time.Now()
	proof, err := ProveAggregates(statements, signatures)
	require.NoError(t, err)
	t.Logf("prove of 3 signatures: %s, %d bytes", time.Since(start), len(proof))
	require.NoError(t, VerifyAggregates(statements, proof))

	wrongClaim := []Statement{statements[0], {Pubkeys: statements[1].Pubkeys, Message: statements[0].Message}}
	require.ErrorIs(t, VerifyAggregates(wrongClaim, proof), ErrInvalidProof)

	proof, err = ProveAggregates(nil, nil)
	require.NoError(t, err)
	require.Nil(t, proof)

	wrongLeaf := []Statement{statements[0], statements[1]}
	wrongLeaf[1].LeafIndex++
	_, err = ProveAggregates(wrongLeaf, signatures)
	require.ErrorContains(t, err, "leaf")

	_, err = ProveAggregates(wrongClaim, signatures)
	require.Error(t, err)
	_, err = ProveAggregates(statements, signatures[:1])
	require.Error(t, err)
	_, err = ProveAggregates(statements, [][][]byte{signatures[0][:1], signatures[1]})
	require.Error(t, err)
	_, err = ProveAggregates(statements[1:], [][][]byte{{signatures[1][0][:100]}})
	require.Error(t, err)
}

type recordingObserver struct {
	calls []string
}

func (o *recordingObserver) BackendStarted() { o.calls = append(o.calls, "started") }

func (o *recordingObserver) BackendFinished() { o.calls = append(o.calls, "finished") }

type recordingMergeObserver struct {
	calls []string
	bytes []int
}

func (o *recordingMergeObserver) CallStarted(inputs, messages int) {
	o.calls = append(o.calls, fmt.Sprintf("started %d/%d", inputs, messages))
}

func (o *recordingMergeObserver) CallFinished(returned time.Time, proofBytes int, err error) {
	if returned.IsZero() || err != nil {
		o.calls = append(o.calls, "finished with no time or an error")
		return
	}
	o.calls = append(o.calls, "finished")
	o.bytes = append(o.bytes, proofBytes)
}

func TestProveAggregatesObserved(t *testing.T) {
	a := newSigner(t, 1)
	statements := make([]Statement, 1)
	signatures := [][][]byte{signStatement(t, []signer{a}, &statements[0], [32]byte{0x11}, AttestationLeafIndex(4))}

	observer := &recordingObserver{}
	_, err := ProveAggregatesObserved(statements, signatures, observer)
	require.NoError(t, err)
	require.Equal(t, []string{"started", "finished"}, observer.calls)

	// A signature of another message fails in leanVM.
	observer = &recordingObserver{}
	wrongMessage := []Statement{{Pubkeys: statements[0].Pubkeys, Message: [32]byte{0x22}, LeafIndex: statements[0].LeafIndex}}
	_, err = ProveAggregatesObserved(wrongMessage, signatures, observer)
	require.Error(t, err)
	require.Equal(t, []string{"started", "finished"}, observer.calls)

	// Inputs rejected before leanVM make no backend call.
	observer = &recordingObserver{}
	wrongLeaf := []Statement{statements[0]}
	wrongLeaf[0].LeafIndex++
	_, err = ProveAggregatesObserved(wrongLeaf, signatures, observer)
	require.Error(t, err)
	require.Empty(t, observer.calls)

	_, err = ProveAggregatesObserved(statements, signatures, nil)
	require.NoError(t, err)
}

func TestMergeProofs(t *testing.T) {
	// One key signs a distinct message per child: key generation takes seconds, and the claims still differ.
	s := newSigner(t, 1)
	children := make([]Proof, 16)
	for i := range children {
		var statement Statement
		signatures := signStatement(t, []signer{s}, &statement, [32]byte{byte(i)}, AttestationLeafIndex(7))
		proof, err := ProveAggregates([]Statement{statement}, [][][]byte{signatures})
		require.NoError(t, err)
		children[i] = Proof{Statements: []Statement{statement}, Bytes: proof}
	}
	statementsOf := func(proofs []Proof) []Statement {
		var statements []Statement
		for _, p := range proofs {
			statements = append(statements, p.Statements...)
		}
		return statements
	}

	for _, count := range []int{2, 16} {
		start := time.Now()
		merged, err := MergeProofs(children[:count], nil)
		require.NoError(t, err)
		t.Logf("merge of %d proofs: %s, %d bytes", count, time.Since(start), len(merged))
		require.NoError(t, VerifyAggregates(statementsOf(children[:count]), merged))
		require.ErrorIs(t, VerifyAggregates(statementsOf(children[:count-1]), merged), ErrInvalidProof)
	}

	start := time.Now()
	merged, err := mergeProofsObserved(children[:5], 2, nil)
	require.NoError(t, err)
	t.Logf("merge of 5 proofs, 2 per call: %s", time.Since(start))
	require.NoError(t, VerifyAggregates(statementsOf(children[:5]), merged))

	observer := &recordingMergeObserver{}
	observed, err := mergeProofsObserved(children[:5], 2, observer)
	require.NoError(t, err)
	// A call takes the distinct messages of the proofs under it.
	require.Equal(t, []string{"started 2/2", "finished", "started 2/2", "finished", "started 2/4", "finished", "started 2/5", "finished"}, observer.calls)
	require.Equal(t, len(observed), observer.bytes[len(observer.bytes)-1])
	for _, size := range observer.bytes {
		require.Positive(t, size)
	}

	// One proof needs no call.
	observer = &recordingMergeObserver{}
	_, err = MergeProofs([]Proof{children[3]}, observer)
	require.NoError(t, err)
	require.Empty(t, observer.calls)

	merged, err = MergeProofs([]Proof{children[3], {}}, nil)
	require.NoError(t, err)
	require.Equal(t, children[3].Bytes, merged)

	merged, err = MergeProofs([]Proof{{}, {}}, nil)
	require.NoError(t, err)
	require.Nil(t, merged)

	_, err = MergeProofs([]Proof{children[0], {Statements: children[1].Statements}}, nil)
	require.Error(t, err)
	_, err = MergeProofs([]Proof{children[0], {Statements: children[2].Statements, Bytes: children[1].Bytes}}, nil)
	require.Error(t, err)
}

func TestSetProverThreads(t *testing.T) {
	require.Error(t, SetProverThreads(-1))
	s := newSigner(t, 1)
	statement := Statement{}
	signatures := signStatement(t, []signer{s}, &statement, [32]byte{1}, AttestationLeafIndex(0))
	_, err := ProveAggregates([]Statement{statement}, [][][]byte{signatures})
	require.NoError(t, err)
	// The prover runs with the default count now, and leanVM does not restart with another one.
	require.NoError(t, SetProverThreads(0))
	require.Error(t, SetProverThreads(1))
}
