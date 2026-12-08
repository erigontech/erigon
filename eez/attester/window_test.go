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
	"encoding/json"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	eezconfig "github.com/erigontech/erigon/eez/config"
	"github.com/erigontech/erigon/eez/internal/testfixtures"
	"github.com/erigontech/erigon/eez/l1"
	"github.com/erigontech/erigon/eez/l1/recording"
	"github.com/erigontech/erigon/eez/protocol"
	"github.com/erigontech/erigon/eez/prove/provepb"
	eezrules "github.com/erigontech/erigon/eez/rules"
	"github.com/erigontech/erigon/eez/systemtx"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types"
)

// settledWindows are the recorded windows a mined batch settled, with the
// reference signer's public-inputs hash and the mined proof.
var settledWindows = []string{
	"captured-devnet-window-84",
	"captured-devnet-window-468",
	"captured-devnet-anchor-402",
	"captured-devnet-inbound-624",
	"captured-devnet-outbound-630",
	"captured-devnet-outbound-678",
	"captured-devnet-mixed-774",
}

type window struct {
	*testfixtures.Window
	blocks []*types.Block
	oracle struct {
		RollupID     uint64
		L1ParentHash common.Hash
	}
	// shared is L1's BatchPosted.sharedPublicInput, zero when not recorded.
	shared           common.Hash
	publicInputsHash common.Hash
	vkeyWord         common.Hash
	// minedProof is the proof the batch carried on L1.
	minedProof []byte
}

func loadWindow(t *testing.T, name string) *window {
	t.Helper()
	systemtx.Register()
	fw, err := testfixtures.LoadWindow(name)
	require.NoError(t, err)
	w := &window{Window: fw}
	for _, b := range fw.Blocks {
		block := new(types.Block)
		require.NoError(t, rlp.DecodeBytes(b.RLP, block))
		w.blocks = append(w.blocks, block)
	}
	// Recorded as a JSON number or a decimal string.
	w.oracle.RollupID, err = strconv.ParseUint(strings.Trim(string(fw.Oracle["rollup_id"]), `"`), 10, 64)
	require.NoError(t, err)
	if raw, ok := fw.Oracle["l1_parent_hash"]; ok {
		require.NoError(t, json.Unmarshal(raw, &w.oracle.L1ParentHash))
	}
	if raw, ok := fw.Oracle["shared_public_input"]; ok {
		require.NoError(t, json.Unmarshal(raw, &w.shared))
	}
	w.publicInputsHash, err = fw.OracleHash("public_inputs_hash")
	require.NoError(t, err)
	w.vkeyWord, err = fw.OracleHash("proof_system_vkey")
	require.NoError(t, err)
	for _, key := range []string{"mined_proof", "expected_test_signature"} {
		if raw, ok := fw.Oracle[key]; ok {
			var proof hexutil.Bytes
			require.NoError(t, json.Unmarshal(raw, &proof))
			w.minedProof = proof
		}
	}
	if w.minedProof == nil {
		b := w.batch(t)
		require.Len(t, b.Proofs, 1)
		w.minedProof = b.Proofs[0]
	}
	return w
}

// batch decodes the window's recorded postAndVerifyBatch calldata.
func (w *window) batch(t *testing.T) *protocol.ProofSystemBatch {
	t.Helper()
	b, err := protocol.DecodePostAndVerifyBatch(w.PostBatch)
	require.NoError(t, err)
	return b
}

func (w *window) terminal() *types.Header { return w.blocks[len(w.blocks)-1].Header() }

// replayer executes the window's blocks under the devnet's chain config.
func (w *window) replayer(t *testing.T) *replayer {
	t.Helper()
	config := new(chain.Config)
	require.NoError(t, json.Unmarshal(w.ChainConfig, config))
	config.L2 = &eezconfig.L2Config{
		RollupID:      w.oracle.RollupID,
		L1ChainID:     7331,
		Registry:      common.HexToAddress("0x01"),
		BlockInterval: 2,
		L1BlockTime:   12,
		BlockGasLimit: w.blocks[0].GasLimit(),
	}
	engine, err := eezrules.New(config)
	require.NoError(t, err)
	return &replayer{config: config, engine: engine}
}

// frame is window block i as a composer streams it.
func (w *window) frame(i int) *provepb.BlockWitness {
	b, fw := w.blocks[i], w.Blocks[i].Witness
	conv := func(in []hexutil.Bytes) [][]byte {
		out := make([][]byte, len(in))
		for j := range in {
			out[j] = in[j]
		}
		return out
	}
	hash, parent := b.Hash(), b.ParentHash()
	return &provepb.BlockWitness{
		Number:     b.NumberU64(),
		Hash:       hash[:],
		ParentHash: parent[:],
		Rlp:        w.Blocks[i].RLP,
		Witness:    &provepb.ExecutionWitness{State: conv(fw.State), Codes: conv(fw.Codes), Keys: conv(fw.Keys), Headers: conv(fw.Headers)},
	}
}

// anchor returns the hash and state root of the window's parent, from the
// first block's witness.
func (w *window) anchor(t *testing.T) (common.Hash, common.Hash) {
	t.Helper()
	headers := w.Blocks[0].Witness.Headers
	h := new(types.Header)
	require.NoError(t, rlp.DecodeBytes(headers[len(headers)-1], h))
	require.Equal(t, w.blocks[0].ParentHash(), h.Hash())
	return h.Hash(), h.Root
}

// begin is the Begin of a session on w's parent.
func (w *window) begin(t *testing.T) *provepb.ClientFrame {
	t.Helper()
	pre, root := w.anchor(t)
	return &provepb.ClientFrame{RequestId: 1, Kind: &provepb.ClientFrame_Begin{Begin: &provepb.Begin{
		RollupId: 1, AnchorNumber: w.blocks[0].NumberU64() - 1, AnchorHash: pre[:], AnchorStateRoot: root[:],
	}}}
}

// block is the Block of w's block i in session id at epoch.
func (w *window) block(id []byte, epoch, request uint64, i int) *provepb.ClientFrame {
	return &provepb.ClientFrame{SessionId: id, Epoch: epoch, RequestId: request, Kind: &provepb.ClientFrame_Block{Block: &provepb.Block{Data: w.frame(i)}}}
}

// finalize is the Finalize of live window w in session id, its posting
// context at time.
func (w *window) finalize(id []byte, request, time uint64) *provepb.ClientFrame {
	hash := w.terminal().Hash()
	return &provepb.ClientFrame{SessionId: id, Epoch: 1, RequestId: request, Kind: &provepb.ClientFrame_Finalize{Finalize: &provepb.Finalize{
		FromBlock: w.blocks[0].NumberU64(), ToBlock: w.terminal().Number.Uint64(), TerminalHash: hash[:],
		Settlement: &provepb.SettlementInput{AbiCalldata: w.PostBatch, PostingContext: &provepb.L1PostingContext{TargetTimestamp: time, ParentHash: w.oracle.L1ParentHash[:]}},
	}}}
}

// settle asks for the proof of live window w on stream s, its posting context
// at time, and returns the answer to its Finalize.
func (w *window) settle(t *testing.T, s provepb.Prover_ProveStreamClient, time uint64) (*provepb.ServerFrame, error) {
	t.Helper()
	require.NoError(t, s.Send(w.begin(t)))
	ready, err := s.Recv()
	require.NoError(t, err)
	require.NotNil(t, ready.GetReady(), "%v", ready)
	for i := range w.blocks {
		require.NoError(t, s.Send(&provepb.ClientFrame{SessionId: ready.SessionId, Epoch: 1, RequestId: uint64(2 + i), Kind: &provepb.ClientFrame_Block{Block: &provepb.Block{Data: w.frame(i)}}}))
		f, err := s.Recv()
		require.NoError(t, err)
		require.NotNil(t, f.GetValidated(), "%v", f)
	}
	require.NoError(t, s.Send(w.finalize(ready.SessionId, 100, time)))
	return s.Recv()
}

func (w *window) vkey() common.Hash { return w.vkeyWord }

// l1Number and l1Time are the number and timestamp of the L1 block a
// window's L1 starts at: ahead of the clock, it is never a stale head.
const (
	l1Number = 100
	l1Time   = 4_000_000_000
)

// l1 is an L1 whose head, the parent w's batch was posted on, holds the
// rollup settled at root and a manager requiring one of keys.
func (w *window) l1(t *testing.T, root common.Hash, keys map[common.Address]l1.Key) *recording.MemoryChain {
	t.Helper()
	at := w.oracle.L1ParentHash
	if at == (common.Hash{}) {
		at = common.Hash{0x11}
	}
	c, err := recording.NewMemoryChain(7331, &recording.Block{Header: l1.Header{Number: l1Number, Hash: at, Time: l1Time}, Calls: w.settledAt(root, keys)})
	require.NoError(t, err)
	return c
}

// settledAt are the answers of the registry and manager of l1.
func (w *window) settledAt(root common.Hash, keys map[common.Address]l1.Key) []recording.CallResult {
	word := func(b []byte) []byte { return common.LeftPadBytes(b, 32) }
	registry, manager := common.HexToAddress("0x01"), common.Address{0x2}
	calls := []recording.CallResult{
		{Call: l1.Call{To: registry, Data: protocol.EncodeRollups(w.oracle.RollupID)}, Return: append(append(word(manager[:]), root[:]...), make([]byte, 32)...)},
	}
	for ps, k := range keys {
		calls = append(calls,
			recording.CallResult{Call: l1.Call{To: manager, Data: protocol.EncodeVerificationKey(ps)}, Return: k.VKey[:]},
			recording.CallResult{Call: l1.Call{To: ps, Data: protocol.EncodeSigner()}, Return: word(k.Signer[:])})
	}
	return calls
}
