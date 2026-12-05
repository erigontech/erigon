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
	"encoding/json"
	"math/big"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/eez/protocol"
	"github.com/erigontech/erigon/eez/prove/provepb"
)

// request is a recorded window as a composer submits it for settlement.
type request struct {
	profile *profile
	window  []*checked
	pre     common.Hash
	input   *provepb.SettlementInput
}

func newRequest(t *testing.T, w *window) *request {
	t.Helper()
	var ps common.Address
	require.NoError(t, json.Unmarshal(w.Oracle["proof_system"], &ps))
	window := checkWindow(t, w)
	pre, _ := w.anchor(t)
	in := &provepb.SettlementInput{AbiCalldata: w.PostBatch}
	if b := w.batch(t); b.BlockNumber == protocol.LiveBlockNumber {
		in.PostingContext = &provepb.L1PostingContext{TargetTimestamp: w.terminal().Time, ParentHash: w.oracle.L1ParentHash[:]}
	}
	return &request{
		profile: &profile{rollupID: w.oracle.RollupID, proofSystem: ps, vkey: w.vkey(), chainID: w.replayer(t).config.ChainID.Uint64()},
		window:  window,
		pre:     pre,
		input:   in,
	}
}

// admit reads r's input and admits it, as Finalize does.
func (r *request) admit() (*settlement, error) {
	in, err := readInput(r.input)
	if err != nil {
		return nil, err
	}
	return admit(r.profile, r.window, r.pre, in)
}

// settle reads r's input and runs every gate over it, as Finalize does.
func (r *request) settle() (*settlement, common.Hash, error) {
	in, err := readInput(r.input)
	if err != nil {
		return nil, common.Hash{}, at("post_batch_calldata", err)
	}
	return settle(r.profile, r.window, r.pre, in)
}

// withBatch returns r submitting b, re-encoded canonically.
func (r *request) withBatch(t *testing.T, b *protocol.ProofSystemBatch) *request {
	t.Helper()
	enc, err := protocol.EncodePostAndVerifyBatch(b)
	require.NoError(t, err)
	out := *r
	out.input = &provepb.SettlementInput{AbiCalldata: enc, PostingContext: r.input.PostingContext}
	return &out
}

func (r *request) gates() error {
	s, err := r.admit()
	if err != nil {
		return err
	}
	if err := s.checkProfile(); err != nil {
		return err
	}
	return s.checkStateChain()
}

// TestGatesAdmitRecordedBatches: every recorded batch passes the profile
// and state-chain gates, but window 468's: timeless, with terminal system
// transactions, which need the live profile.
func TestGatesAdmitRecordedBatches(t *testing.T) {
	for _, name := range settledWindows {
		t.Run(name, func(t *testing.T) {
			err := newRequest(t, loadWindow(t, name)).gates()
			if name == "captured-devnet-window-468" {
				require.ErrorContains(t, err, "needs the live profile")
				require.Equal(t, codes.FailedPrecondition, refusalOf(err).code)
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestGatesRefuse(t *testing.T) {
	w := loadWindow(t, "captured-devnet-mixed-774")
	base := newRequest(t, w)
	batch := func(mutate func(b *protocol.ProofSystemBatch)) func(t *testing.T) *request {
		return func(t *testing.T) *request {
			b := w.batch(t)
			mutate(b)
			return base.withBatch(t, b)
		}
	}
	input := func(mutate func(in *provepb.SettlementInput)) func(t *testing.T) *request {
		return func(*testing.T) *request {
			out := *base
			in := &provepb.SettlementInput{AbiCalldata: base.input.AbiCalldata}
			in.PostingContext = proto.Clone(base.input.PostingContext).(*provepb.L1PostingContext)
			mutate(in)
			out.input = in
			return &out
		}
	}
	for _, c := range []struct {
		name    string
		request func(t *testing.T) *request
		code    codes.Code
		message string
	}{
		{name: "no input", request: input(func(in *provepb.SettlementInput) { *in = provepb.SettlementInput{} }), code: codes.InvalidArgument, message: "postAndVerifyBatch"},
		{name: "blobs", request: input(func(in *provepb.SettlementInput) { in.Blobs = [][]byte{make([]byte, 131072)} }), code: codes.Unimplemented},
		{name: "trailing calldata", request: input(func(in *provepb.SettlementInput) { in.AbiCalldata = append(append([]byte{}, in.AbiCalldata...), 0) }), code: codes.InvalidArgument},
		{name: "another selector", request: input(func(in *provepb.SettlementInput) {
			in.AbiCalldata = append([]byte{0xca, 0xfe, 0xf1, 0x25}, in.AbiCalldata[4:]...)
		}), code: codes.InvalidArgument},
		{name: "a context chain id", request: input(func(in *provepb.SettlementInput) { in.PostingContext.ChainId = 7331 }), code: codes.InvalidArgument},
		{name: "a context parent number", request: input(func(in *provepb.SettlementInput) { in.PostingContext.ParentNumber = 1 }), code: codes.InvalidArgument},
		{name: "a zero context parent", request: input(func(in *provepb.SettlementInput) { in.PostingContext.ParentHash = make([]byte, 32) }), code: codes.InvalidArgument},
		{name: "a short context parent", request: input(func(in *provepb.SettlementInput) { in.PostingContext.ParentHash = in.PostingContext.ParentHash[:31] }), code: codes.InvalidArgument},
		{name: "another context timestamp", request: input(func(in *provepb.SettlementInput) { in.PostingContext.TargetTimestamp++ }), code: codes.InvalidArgument},
		{name: "a live batch without context", request: input(func(in *provepb.SettlementInput) { in.PostingContext = nil }), code: codes.FailedPrecondition, message: "blockNumber"},
		{name: "a timeless batch with system transactions", request: func(t *testing.T) *request {
			r := batch(func(b *protocol.ProofSystemBatch) { b.BlockNumber = 0 })(t)
			r.input.PostingContext = nil
			return r
		}, code: codes.FailedPrecondition, message: "needs the live profile"},
		{name: "a context on a timeless batch", request: batch(func(b *protocol.ProofSystemBatch) { b.BlockNumber = 0 }), code: codes.FailedPrecondition, message: "blockNumber"},
		{name: "another blockNumber", request: batch(func(b *protocol.ProofSystemBatch) { b.BlockNumber = 1 }), code: codes.FailedPrecondition, message: "blockNumber"},
		{name: "another proof system", request: batch(func(b *protocol.ProofSystemBatch) { b.ProofSystems[0][0] ^= 1 }), code: codes.FailedPrecondition, message: "proof systems"},
		{name: "two proof systems", request: batch(func(b *protocol.ProofSystemBatch) {
			b.ProofSystems = append(b.ProofSystems, common.Address{1})
			b.RollupIDsWithProofSystems[0].ProofSystemIndexes = []uint64{0, 1}
		}), code: codes.FailedPrecondition, message: "proof systems"},
		{name: "another rollup", request: batch(func(b *protocol.ProofSystemBatch) { b.RollupIDsWithProofSystems[0].RollupID = 2 }), code: codes.FailedPrecondition, message: "rollups"},
		{name: "an expected root", request: batch(func(b *protocol.ProofSystemBatch) {
			b.ExpectedRootPerRollup = []protocol.ExpectedRootPerRollup{{RollupID: 1}}
		}), code: codes.FailedPrecondition, message: "expected roots"},
		{name: "an immediate static count", request: batch(func(b *protocol.ProofSystemBatch) { b.ImmediateStaticEntryCount = big.NewInt(1) }), code: codes.FailedPrecondition, message: "static"},
		{name: "sender binding", request: batch(func(b *protocol.ProofSystemBatch) { b.BindMsgSenderInPublicInput = true }), code: codes.FailedPrecondition, message: "sender"},
		{name: "a blob index", request: batch(func(b *protocol.ProofSystemBatch) { b.BlobIndices = []*big.Int{big.NewInt(0)} }), code: codes.FailedPrecondition, message: "blob"},
		{name: "a short immediate count", request: batch(func(b *protocol.ProofSystemBatch) {
			b.ImmediateEntryCount.SetUint64(b.ImmediateEntryCount.Uint64() - 1)
		}), code: codes.FailedPrecondition, message: "immediateEntryCount"},
		{name: "an entry for another rollup", request: batch(func(b *protocol.ProofSystemBatch) { b.Entries[1].DestinationRollupID = 2 }), code: codes.FailedPrecondition, message: "for rollup 2"},
		{name: "two updates", request: batch(func(b *protocol.ProofSystemBatch) {
			b.Entries[1].RollupUpdates = append(b.Entries[1].RollupUpdates, b.Entries[1].RollupUpdates[0])
		}), code: codes.FailedPrecondition, message: "2 updates"},
		{name: "a broken chain", request: batch(func(b *protocol.ProofSystemBatch) { b.Entries[2].RollupUpdates[0].CurrentRoot[0] ^= 1 }), code: codes.FailedPrecondition, message: "entry 2: current root"},
		{name: "another start", request: batch(func(b *protocol.ProofSystemBatch) { b.Entries[0].RollupUpdates[0].CurrentRoot[0] ^= 1 }), code: codes.FailedPrecondition, message: "entry 0: current root"},
		{name: "another end", request: batch(func(b *protocol.ProofSystemBatch) {
			b.Entries[len(b.Entries)-1].RollupUpdates[0].NewRoot[0] ^= 1
		}), code: codes.FailedPrecondition, message: "last new root"},
	} {
		t.Run(c.name, func(t *testing.T) {
			err := c.request(t).gates()
			require.Error(t, err)
			require.Equal(t, c.code, refusalOf(err).code, "%v", err)
			if c.message != "" {
				require.ErrorContains(t, err, c.message)
			}
		})
	}
}

// TestSettleRecordedBatches runs every gate over each recorded settlement:
// the hash must be the reference signer's and, signed, the mined proof. Window
// 468, timeless with system transactions, is refused under the live profile.
func TestSettleRecordedBatches(t *testing.T) {
	s := devnetSigner(t)
	for _, name := range settledWindows {
		t.Run(name, func(t *testing.T) {
			w := loadWindow(t, name)
			r := newRequest(t, w)
			_, hash, err := r.settle()
			if name == "captured-devnet-window-468" {
				require.ErrorContains(t, err, "needs the live profile")
				return
			}
			require.NoError(t, err)
			require.Equal(t, w.publicInputsHash, hash)
			sig, err := s.sign(hash)
			require.NoError(t, err)
			require.Equal(t, common.Bytes2Hex(w.minedProof), common.Bytes2Hex(sig))
		})
	}
}

// TestRefusalNamesItsGate: a refusal carries the gate that made it, which
// the rejection's log event names.
func TestRefusalNamesItsGate(t *testing.T) {
	w := loadWindow(t, "captured-devnet-mixed-774")
	r := newRequest(t, w)
	for gate, edit := range map[string]func(b *protocol.ProofSystemBatch){
		"public_inputs":      func(b *protocol.ProofSystemBatch) { b.ProofSystems = []common.Address{{0xee}} },
		"state_update_chain": func(b *protocol.ProofSystemBatch) { b.Entries[0].RollupUpdates[0].CurrentRoot = common.Hash{0xee} },
		"effect_prefix": func(b *protocol.ProofSystemBatch) {
			b.Entries[1].RollupUpdates[0].NewRoot, b.Entries[2].RollupUpdates[0].CurrentRoot = common.Hash{0xee}, common.Hash{0xee}
		},
		"da_payload": func(b *protocol.ProofSystemBatch) { b.CallData = b.CallData[:len(b.CallData)-1] },
	} {
		b := w.batch(t)
		edit(b)
		bad := r.withBatch(t, b)
		_, _, err := bad.settle()
		require.Error(t, err, gate)
		require.Equal(t, gate, refusalOf(err).gate, "%v", err)
	}
	truncated := *r
	truncated.input = &provepb.SettlementInput{AbiCalldata: w.PostBatch[:8]}
	_, _, err := truncated.settle()
	require.Equal(t, "post_batch_calldata", refusalOf(err).gate, "%v", err)
}

// TestUndecodableInputIsNotMalformed: settlement input a composer may encode
// otherwise is refused without counting towards a ban.
func TestUndecodableInputIsNotMalformed(t *testing.T) {
	w := loadWindow(t, "captured-devnet-mixed-774")
	for name, in := range map[string]*provepb.SettlementInput{
		"oversized":       {AbiCalldata: make([]byte, maxCalldata+1)},
		"posting context": {AbiCalldata: w.PostBatch, PostingContext: &provepb.L1PostingContext{ChainId: 1}},
		"not canonical":   {AbiCalldata: append(bytes.Clone(w.PostBatch), 0)},
	} {
		_, err := readInput(in)
		rf := refusalOf(err)
		require.Equal(t, codes.InvalidArgument, rf.code, name)
		require.False(t, rf.malformed, name)
	}
}
