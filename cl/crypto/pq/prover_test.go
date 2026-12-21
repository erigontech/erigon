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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	leanpq "leanvm.org/go"
)

type signer struct {
	key    *leanpq.XmssSecretKey
	pubkey [XMSSPublicKeySize]byte
}

// newSigner builds a key over leaf 0 only: a key over all leaves takes minutes to build.
func newSigner(t testing.TB, seed byte) signer {
	t.Helper()
	key, err := leanpq.XmssSecretKeyFromSeedPruned([32]byte{seed}, 0, 0)
	require.NoError(t, err)
	t.Cleanup(key.Close)
	pubkey, err := key.PublicKey()
	require.NoError(t, err)
	return signer{key: key, pubkey: pubkey}
}

// signStatement signs message with every signer, in the order of the statement's pubkeys.
func signStatement(t testing.TB, signers []signer, statement *Statement, message [MessageSize]byte) [][]byte {
	t.Helper()
	statement.Message = message
	signatures := make([][]byte, len(signers))
	for i, s := range signers {
		statement.Pubkeys = append(statement.Pubkeys, s.pubkey)
		sig, err := s.key.Sign(message, 0)
		require.NoError(t, err)
		signatures[i] = sig[:]
	}
	return signatures
}

func TestProveAggregates(t *testing.T) {
	a, b, c := newSigner(t, 1), newSigner(t, 2), newSigner(t, 3)
	statements := make([]Statement, 2)
	signatures := [][][]byte{
		signStatement(t, []signer{a, b}, &statements[0], [MessageSize]byte{0x11}),
		signStatement(t, []signer{c}, &statements[1], [MessageSize]byte{0x22}),
	}

	start := time.Now()
	proof, err := ProveAggregates(statements, signatures)
	require.NoError(t, err)
	t.Logf("prove of 3 signatures: %s, %d bytes", time.Since(start), len(proof))
	require.NoError(t, AggregateVerify(Claims(statements), proof))

	wrongClaim := []Statement{statements[0], {Pubkeys: statements[1].Pubkeys, Message: statements[0].Message}}
	require.ErrorIs(t, AggregateVerify(Claims(wrongClaim), proof), ErrInvalidProof)

	proof, err = ProveAggregates(nil, nil)
	require.NoError(t, err)
	require.Nil(t, proof)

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
	signatures := [][][]byte{signStatement(t, []signer{a}, &statements[0], [MessageSize]byte{0x11})}

	observer := &recordingObserver{}
	_, err := ProveAggregatesObserved(statements, signatures, observer)
	require.NoError(t, err)
	require.Equal(t, []string{"started", "finished"}, observer.calls)

	// A signature of another message fails in leanVM.
	observer = &recordingObserver{}
	wrongMessage := []Statement{{Pubkeys: statements[0].Pubkeys, Message: [MessageSize]byte{0x22}}}
	_, err = ProveAggregatesObserved(wrongMessage, signatures, observer)
	require.Error(t, err)
	require.Equal(t, []string{"started", "finished"}, observer.calls)

	// Inputs rejected before leanVM make no backend call.
	observer = &recordingObserver{}
	_, err = ProveAggregatesObserved(statements, [][][]byte{{signatures[0][0][:100]}}, observer)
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
		signatures := signStatement(t, []signer{s}, &statement, [MessageSize]byte{byte(i)})
		proof, err := ProveAggregates([]Statement{statement}, [][][]byte{signatures})
		require.NoError(t, err)
		children[i] = Proof{Statements: []Statement{statement}, Bytes: proof}
	}
	statementsClaims := func(proofs []Proof) []Claim {
		var statements []Statement
		for _, p := range proofs {
			statements = append(statements, p.Statements...)
		}
		return Claims(statements)
	}

	for _, count := range []int{2, 16} {
		start := time.Now()
		merged, err := MergeProofs(children[:count], nil)
		require.NoError(t, err)
		t.Logf("merge of %d proofs: %s, %d bytes", count, time.Since(start), len(merged))
		require.NoError(t, AggregateVerify(statementsClaims(children[:count]), merged))
		require.ErrorIs(t, AggregateVerify(statementsClaims(children[:count-1]), merged), ErrInvalidProof)
	}

	start := time.Now()
	merged, err := mergeProofsObserved(children[:5], 2, nil)
	require.NoError(t, err)
	t.Logf("merge of 5 proofs, 2 per call: %s", time.Since(start))
	require.NoError(t, AggregateVerify(statementsClaims(children[:5]), merged))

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
	signatures := signStatement(t, []signer{s}, &statement, [MessageSize]byte{1})
	_, err := ProveAggregates([]Statement{statement}, [][][]byte{signatures})
	require.NoError(t, err)
	// The prover runs with the default count now, and leanVM does not restart with another one.
	require.NoError(t, SetProverThreads(0))
	require.Error(t, SetProverThreads(1))
}
