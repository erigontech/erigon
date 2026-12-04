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

func (w *window) vkey() common.Hash { return w.vkeyWord }
