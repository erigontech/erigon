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

package l1_test

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/eez/l1"
	"github.com/erigontech/erigon/eez/l1/recording"
	"github.com/erigontech/erigon/eez/protocol"
)

// TestReadRegistration: the manager's threshold, and the key and signer of
// each proof system it registers; one with a zero key is left out unread.
func TestReadRegistration(t *testing.T) {
	registry, manager := common.Address{0x1}, common.Address{0x2}
	a, b := common.Address{0xa}, common.Address{0xb}
	signerA := common.Address{0x5a}
	word := func(b []byte) []byte { return common.LeftPadBytes(b, 32) }
	root := common.Hash{0x7}
	calls := func(m common.Address) []recording.CallResult {
		return []recording.CallResult{
			{Call: l1.Call{To: registry, Data: protocol.EncodeRollups(2)}, Return: record(m, root)},
			{Call: l1.Call{To: manager, Data: protocol.EncodeThreshold()}, Return: word([]byte{2})},
			{Call: l1.Call{To: manager, Data: protocol.EncodeVerificationKey(a)}, Return: word([]byte{0x1a})},
			{Call: l1.Call{To: manager, Data: protocol.EncodeVerificationKey(b)}, Return: word(nil)},
			{Call: l1.Call{To: a, Data: protocol.EncodeSigner()}, Return: word(signerA[:])},
		}
	}
	at := common.Hash{0xbb}
	c, err := recording.NewMemoryChain(1, &recording.Block{Header: l1.Header{Hash: at}, Calls: calls(manager)})
	require.NoError(t, err)
	reg, err := l1.ReadRegistration(t.Context(), c, registry, 2, []common.Address{a, b}, at)
	require.NoError(t, err)
	require.Equal(t, l1.Registration{Threshold: 2, Keys: map[common.Address]l1.Key{a: {VKey: common.BytesToHash([]byte{0x1a}), Signer: signerA}}}, reg)

	rec, err := l1.ReadRecord(t.Context(), c, registry, 2, at)
	require.NoError(t, err)
	require.Equal(t, manager, rec.RollupContract)
	require.Equal(t, root, rec.Root)

	c, err = recording.NewMemoryChain(1, &recording.Block{Header: l1.Header{Hash: at}, Calls: calls(common.Address{})})
	require.NoError(t, err)
	_, err = l1.ReadRegistration(t.Context(), c, registry, 2, []common.Address{a, b}, at)
	require.ErrorIs(t, err, l1.ErrNoManager)

	for name, c := range map[string]struct {
		edit func([]recording.CallResult) []recording.CallResult
		want string
		// undecodable reports an answer no retry mends.
		undecodable bool
	}{
		"a read unanswered": {func(rs []recording.CallResult) []recording.CallResult { return rs[:len(rs)-1] }, "signer of", false},
		"a threshold above 64 bits": {func(rs []recording.CallResult) []recording.CallResult {
			rs[1].Return = word([]byte{1, 0, 0, 0, 0, 0, 0, 0, 0})
			return rs
		}, "threshold return above 64 bits", true},
	} {
		chain, err := recording.NewMemoryChain(1, &recording.Block{Header: l1.Header{Hash: at}, Calls: c.edit(calls(manager))})
		require.NoError(t, err, name)
		_, err = l1.ReadRegistration(t.Context(), chain, registry, 2, []common.Address{a, b}, at)
		require.ErrorContains(t, err, c.want, name)
		require.Equal(t, c.undecodable, errors.Is(err, l1.ErrNotManager), name)
	}

	// A keyed proof system that names no signer keeps its key: the others
	// may reach the threshold.
	for name, edit := range map[string]func(*recording.CallResult){
		"a signer word with high bytes": func(r *recording.CallResult) { r.Return = append([]byte{1}, make([]byte, 31)...) },
		"a reverted signer":             func(r *recording.CallResult) { r.Return, r.Reverted = nil, true },
		"no signer return":              func(r *recording.CallResult) { r.Return = nil },
	} {
		rs := calls(manager)
		edit(&rs[4])
		chain, err := recording.NewMemoryChain(1, &recording.Block{Header: l1.Header{Hash: at}, Calls: rs})
		require.NoError(t, err, name)
		reg, err := l1.ReadRegistration(t.Context(), chain, registry, 2, []common.Address{a, b}, at)
		require.NoError(t, err, name)
		require.Equal(t, map[common.Address]l1.Key{a: {VKey: common.BytesToHash([]byte{0x1a})}}, reg.Keys, name)
	}
}

// inflight is a state reader counting the calls it answers at once, each
// after delay.
type inflight struct {
	l1.StateReader
	delay    time.Duration
	mu       sync.Mutex
	now, max int
}

func (r *inflight) CallAt(ctx context.Context, call l1.Call, blockHash common.Hash) ([]byte, error) {
	r.mu.Lock()
	r.now++
	r.max = max(r.max, r.now)
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		r.now--
		r.mu.Unlock()
	}()
	time.Sleep(r.delay)
	return r.StateReader.CallAt(ctx, call, blockHash)
}

// TestReadRegistrationReadsMembersAtOnce: the members' keys and signers
// are read concurrently, RegistrationReads at most.
func TestReadRegistrationReadsMembersAtOnce(t *testing.T) {
	registry, manager := common.Address{0x1}, common.Address{0x2}
	word := func(b []byte) []byte { return common.LeftPadBytes(b, 32) }
	calls := []recording.CallResult{
		{Call: l1.Call{To: registry, Data: protocol.EncodeRollups(2)}, Return: record(manager, common.Hash{})},
		{Call: l1.Call{To: manager, Data: protocol.EncodeThreshold()}, Return: word([]byte{9})},
	}
	want := l1.Registration{Threshold: 9, Keys: map[common.Address]l1.Key{}}
	var pss []common.Address
	for i := range 24 {
		ps, signer := common.Address{0xa0, byte(i)}, common.Address{0x50, byte(i)}
		vkey := common.Hash{0x1a, byte(i)}
		pss = append(pss, ps)
		want.Keys[ps] = l1.Key{VKey: vkey, Signer: signer}
		calls = append(calls,
			recording.CallResult{Call: l1.Call{To: manager, Data: protocol.EncodeVerificationKey(ps)}, Return: vkey[:]},
			recording.CallResult{Call: l1.Call{To: ps, Data: protocol.EncodeSigner()}, Return: word(signer[:])})
	}
	at := common.Hash{0xbb}
	chain, err := recording.NewMemoryChain(1, &recording.Block{Header: l1.Header{Hash: at}, Calls: calls})
	require.NoError(t, err)
	r := &inflight{StateReader: chain, delay: 10 * time.Millisecond}
	reg, err := l1.ReadRegistration(t.Context(), r, registry, 2, pss, at)
	require.NoError(t, err)
	require.Equal(t, want, reg)
	require.Greater(t, r.max, 1)
	require.LessOrEqual(t, r.max, l1.RegistrationReads)
}

// failingThreshold is a state reader failing the threshold read and holding
// a member's read until its context ends, counting the member reads.
type failingThreshold struct {
	l1.StateReader
	mu    sync.Mutex
	reads int
}

func (r *failingThreshold) CallAt(ctx context.Context, call l1.Call, blockHash common.Hash) ([]byte, error) {
	switch {
	case bytes.Equal(call.Data, protocol.EncodeRollups(2)):
		return r.StateReader.CallAt(ctx, call, blockHash)
	case bytes.Equal(call.Data, protocol.EncodeThreshold()):
		return nil, errors.New("node down")
	}
	r.mu.Lock()
	r.reads++
	r.mu.Unlock()
	<-ctx.Done()
	return nil, ctx.Err()
}

// TestReadRegistrationStopsAtAFailure: once a read fails, the member reads
// queued behind the limit are not sent.
func TestReadRegistrationStopsAtAFailure(t *testing.T) {
	registry, manager := common.Address{0x1}, common.Address{0x2}
	at := common.Hash{0xbb}
	chain, err := recording.NewMemoryChain(1, &recording.Block{Header: l1.Header{Hash: at}, Calls: []recording.CallResult{
		{Call: l1.Call{To: registry, Data: protocol.EncodeRollups(2)}, Return: record(manager, common.Hash{})},
	}})
	require.NoError(t, err)
	var pss []common.Address
	for i := range 24 {
		pss = append(pss, common.Address{0xa0, byte(i)})
	}
	r := &failingThreshold{StateReader: chain}
	_, err = l1.ReadRegistration(t.Context(), r, registry, 2, pss, at)
	require.ErrorContains(t, err, "node down")
	require.Less(t, r.reads, l1.RegistrationReads, "only those sent before the failure")
}
