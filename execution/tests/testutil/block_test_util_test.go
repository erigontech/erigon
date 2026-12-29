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

package testutil

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"math/big"
	"os"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/node/shards"
)

// runEditedBlockTest runs the single-block Osaka fixture through RunCLI after
// edit changes its JSON.
func runEditedBlockTest(t *testing.T, edit func(fixture, block map[string]any)) error {
	t.Helper()
	bt := loadEditedBlockTest(t, edit)
	t.Cleanup(releaseCommitmentVariant)
	return bt.RunCLI()
}

func loadEditedBlockTest(t *testing.T, edit func(fixture, block map[string]any)) *BlockTest {
	t.Helper()
	return loadEditedFixture(t, "../testdata/coinbase_selfdestruct.json", func(fixture map[string]any, blocks []any) {
		edit(fixture, blocks[len(blocks)-1].(map[string]any))
	})
}

func loadEditedFixture(t *testing.T, path string, edit func(fixture map[string]any, blocks []any)) *BlockTest {
	t.Helper()
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	var fixtures map[string]map[string]any
	require.NoError(t, json.Unmarshal(data, &fixtures))
	for _, fixture := range fixtures {
		edit(fixture, fixture["blocks"].([]any))
	}
	data, err = json.Marshal(fixtures)
	require.NoError(t, err)
	var tests map[string]*BlockTest
	require.NoError(t, json.Unmarshal(data, &tests))
	require.Len(t, tests, 1)
	for _, bt := range tests {
		return bt
	}
	return nil
}

func TestBlockTestChecksDecodedHeadHash(t *testing.T) {
	err := runEditedBlockTest(t, func(fixture, block map[string]any) {
		wrong := common.HexToHash("0x11").Hex()
		block["blockHeader"].(map[string]any)["hash"] = wrong
		fixture["lastblockhash"] = wrong
	})
	require.ErrorContains(t, err, "hash")
}

// setHeaderField re-encodes the block after set changes its header, and stores the value set returns
// under key in the fixture's header.
func setHeaderField(t *testing.T, fixture, block map[string]any, key string, set func(*types.Header) common.Hash) {
	t.Helper()
	raw, err := hexutil.Decode(block["rlp"].(string))
	require.NoError(t, err)
	var b types.Block
	require.NoError(t, rlp.DecodeBytes(raw, &b))
	h := b.HeaderNoCopy()
	value := set(h)
	raw, err = rlp.EncodeToBytes(&b)
	require.NoError(t, err)
	hash := h.Hash().Hex()
	block["rlp"] = hexutil.Encode(raw)
	header := block["blockHeader"].(map[string]any)
	header[key] = value.Hex()
	header["hash"] = hash
	fixture["lastblockhash"] = hash
}

func setWrongTransactionsRoot(t *testing.T, fixture, block map[string]any) {
	t.Helper()
	setHeaderField(t, fixture, block, "transactionsTrie", func(h *types.Header) common.Hash {
		h.TxHash = common.HexToHash("0x22")
		return h.TxHash
	})
}

func TestBlockTestChecksFinalTransactionsRoot(t *testing.T) {
	err := runEditedBlockTest(t, func(fixture, block map[string]any) {
		setWrongTransactionsRoot(t, fixture, block)
	})
	require.ErrorContains(t, err, "body has invalid transaction hash")
}

func TestBlockTestReportsInvalidBodyWithMissingDifficulty(t *testing.T) {
	err := runEditedBlockTest(t, func(fixture, block map[string]any) {
		setWrongTransactionsRoot(t, fixture, block)
		delete(block["blockHeader"].(map[string]any), "difficulty")
	})
	require.ErrorContains(t, err, "invalid transaction hash")
}

func TestBlockTestAcceptsValidHeadAtConfiguredReorgLimit(t *testing.T) {
	depth := ethconfig.Defaults.Sync.MaxReorgDepth
	t.Cleanup(func() { ethconfig.Defaults.Sync.MaxReorgDepth = depth })
	ethconfig.Defaults.Sync.MaxReorgDepth = 1
	require.NoError(t, runEditedBlockTest(t, func(fixture, block map[string]any) {}))
}

func TestBlockTestAcceptsGenesisAsOnlyBlock(t *testing.T) {
	require.NoError(t, runEditedBlockTest(t, func(fixture, block map[string]any) {
		genesis := fixture["genesisBlockHeader"].(map[string]any)
		fixture["blocks"] = []any{map[string]any{"rlp": fixture["genesisRLP"], "blockHeader": genesis}}
		fixture["lastblockhash"] = genesis["hash"]
		fixture["postState"] = fixture["pre"]
	}))
}

func TestBlockTestRejectsWrongStateRootWithoutPostState(t *testing.T) {
	err := runEditedBlockTest(t, func(fixture, block map[string]any) {
		setHeaderField(t, fixture, block, "stateRoot", func(h *types.Header) common.Hash {
			h.Root = common.HexToHash("0x33")
			return h.Root
		})
		delete(fixture, "postState")
	})
	require.ErrorContains(t, err, "insertion into chain failed")
}

// A block below the reorg window, imported in one forkchoice update with its
// descendants, still has its own state root checked, and the failure names it.
func TestBlockTestRejectsWrongStateRootBelowTheTip(t *testing.T) {
	depth := ethconfig.Defaults.Sync.MaxReorgDepth
	t.Cleanup(func() { ethconfig.Defaults.Sync.MaxReorgDepth = depth })
	ethconfig.Defaults.Sync.MaxReorgDepth = 1
	for bad := range 5 {
		bt := loadEditedFixture(t, "../testdata/blobhash_invalid_blob_index.json", func(fixture map[string]any, blocks []any) {
			require.Len(t, blocks, 5)
			setHeaderField(t, fixture, blocks[bad].(map[string]any), "stateRoot", func(h *types.Header) common.Hash {
				h.Root = common.HexToHash("0x33")
				return h.Root
			})
			for i := bad + 1; i < len(blocks); i++ {
				parent := blocks[i-1].(map[string]any)["blockHeader"].(map[string]any)["hash"].(string)
				setHeaderField(t, fixture, blocks[i].(map[string]any), "parentHash", func(h *types.Header) common.Hash {
					h.ParentHash = common.HexToHash(parent)
					return h.ParentHash
				})
			}
		})
		require.ErrorContains(t, bt.Run(t), fmt.Sprintf("insertion failed for block %d,", bad+1))
		require.Len(t, bt.Rejections, 1)
		require.Equal(t, bad, bt.Rejections[0].Index)
	}
}

func TestBlockTestKeepsRejectionsInFixtureOrderAcrossAnUndecodableBlock(t *testing.T) {
	bt := loadEditedFixture(t, "../testdata/blobhash_invalid_blob_index.json", func(fixture map[string]any, blocks []any) {
		setHeaderField(t, fixture, blocks[1].(map[string]any), "stateRoot", func(h *types.Header) common.Hash {
			h.Root = common.HexToHash("0x33")
			return h.Root
		})
		blocks[2] = map[string]any{"rlp": "0xdead", "expectException": "BlockException.RLP_STRUCTURES_ENCODING"}
	})
	require.ErrorContains(t, bt.Run(t), "insertion failed for block 2,")
	require.Len(t, bt.Rejections, 1)
	require.Equal(t, 1, bt.Rejections[0].Index)
}

func TestBlockTestKeepsTheAccessListOfAPendingBlockThatACopyRepeats(t *testing.T) {
	for _, tc := range []struct {
		name string
		copy func(valid map[string]any) map[string]any
	}{
		{"expected-invalid copy", func(valid map[string]any) map[string]any {
			return map[string]any{"rlp": valid["rlp"], "blockAccessList": 1, "expectException": "BlockException.INVALID_BLOCK_ACCESS_LIST"}
		}},
		{"expected-valid copy", func(valid map[string]any) map[string]any {
			repeated := maps.Clone(valid)
			repeated["blockAccessList"] = 1
			return repeated
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bt := loadEditedFixture(t, "../testdata/delivered_access_list/valid.json", func(fixture map[string]any, blocks []any) {
				fixture["blocks"] = append(blocks, tc.copy(blocks[0].(map[string]any)))
			})
			var reasons []string
			bt.ExecutionPathReporter = func(p ethconfig.BlockExecutionPath) { reasons = append(reasons, p.Reason) }
			_ = bt.Run(t)
			require.NotEmpty(t, reasons)
			require.Empty(t, reasons[0], "the valid block was delivered with its own list")
		})
	}
}

func TestBlockTestImportsConsecutiveValidBlocksWithOneForkchoiceUpdate(t *testing.T) {
	bt := loadEditedFixture(t, "../testdata/blobhash_invalid_blob_index.json", func(_ map[string]any, blocks []any) {
		require.Len(t, blocks, 5)
	})
	var commits atomic.Int32
	bt.wrapStateChangeConsumer = func(c shards.StateChangeConsumer) shards.StateChangeConsumer {
		return countingStateChangeConsumer{StateChangeConsumer: c, sent: &commits}
	}
	require.NoError(t, bt.Run(t))
	require.Equal(t, int32(1), commits.Load())
}

// countingStateChangeConsumer counts the state change batches above genesis: one per forkchoice update that moves
// the head.
type countingStateChangeConsumer struct {
	shards.StateChangeConsumer
	sent *atomic.Int32
}

func (c countingStateChangeConsumer) SendStateChanges(ctx context.Context, sc *remoteproto.StateChangeBatch) {
	if n := len(sc.ChangeBatch); n > 0 && sc.ChangeBatch[n-1].BlockHeight > 0 {
		c.sent.Add(1)
	}
	c.StateChangeConsumer.SendStateChanges(ctx, sc)
}

type tipGasLimitReader struct {
	dbservices.FullBlockReader
	tip common.Hash
}

func (r tipGasLimitReader) Header(ctx context.Context, tx kv.Getter, hash common.Hash, number uint64) (*types.Header, error) {
	h, err := r.FullBlockReader.Header(ctx, tx, hash, number)
	if h != nil && hash == r.tip {
		h = types.CopyHeader(h)
		h.GasLimit++
	}
	return h, err
}

func TestBlockTestChecksTipHeaderWithoutPostState(t *testing.T) {
	bt := loadEditedBlockTest(t, func(fixture, block map[string]any) {
		delete(fixture, "postState")
	})
	bt.wrapBlockReader = func(br dbservices.FullBlockReader) dbservices.FullBlockReader {
		return tipGasLimitReader{br, common.Hash(bt.json.BestBlock)}
	}
	t.Cleanup(releaseCommitmentVariant)
	require.ErrorContains(t, bt.RunCLI(), "gasLimit")
}

func TestBlockTestMalformedHeadReturnsError(t *testing.T) {
	err := runEditedBlockTest(t, func(fixture, block map[string]any) {
		delete(block["blockHeader"].(map[string]any), "number")
		block["rlp"] = "0x00"
	})
	require.ErrorContains(t, err, "block RLP decoding failed")
}

type postAccount struct {
	balance *big.Int
	nonce   uint64
	code    []byte
}

// committedPostState runs the fixture through the committed Go-test path and returns the balance, nonce
// and code of every pre account and of the coinbase.
func committedPostState(t *testing.T) map[common.Address]postAccount {
	t.Helper()
	bt := loadEditedBlockTest(t, func(fixture, block map[string]any) {})
	m, err := bt.RunWithTester(t)
	require.NoError(t, err)
	tx, err := m.DB.BeginTemporalRo(m.Ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	st := state.New(m.NewStateReader(tx))
	head, err := m.BlockReader.CurrentBlock(tx)
	require.NoError(t, err)
	addrs := []common.Address{head.Coinbase()}
	for a := range bt.json.Pre {
		addrs = append(addrs, a)
	}
	post := map[common.Address]postAccount{}
	for _, a := range addrs {
		ia := accounts.InternAddress(a)
		balance, err := st.GetBalance(ia)
		require.NoError(t, err)
		nonce, err := st.GetNonce(ia)
		require.NoError(t, err)
		code, err := st.GetCode(ia)
		require.NoError(t, err)
		post[a] = postAccount{balance.ToBig(), nonce, code}
	}
	return post
}

func postStateJSON(post map[common.Address]postAccount) map[string]any {
	res := map[string]any{}
	for a, acct := range post {
		res[a.Hex()] = map[string]any{
			"balance": hexutil.EncodeBig(acct.balance),
			"nonce":   hexutil.EncodeUint64(acct.nonce),
			"code":    hexutil.Encode(acct.code),
			"storage": map[string]any{},
		}
	}
	return res
}

func TestBlockTestViewPathAcceptsRealPostState(t *testing.T) {
	post := committedPostState(t)
	require.NoError(t, runEditedBlockTest(t, func(fixture, block map[string]any) {
		fixture["postState"] = postStateJSON(post)
	}))
}

func TestBlockTestViewPathRejectsWrongBalance(t *testing.T) {
	post := committedPostState(t)
	for a, acct := range post {
		acct.balance = new(big.Int).Add(acct.balance, big.NewInt(1))
		post[a] = acct
		break
	}
	err := runEditedBlockTest(t, func(fixture, block map[string]any) {
		fixture["postState"] = postStateJSON(post)
	})
	require.ErrorContains(t, err, "post state validation failed")
}

// A post-state equal to the parent state fails when the block changed a listed account: the view
// reads the block's own post-state.
func TestBlockTestViewPathRejectsParentState(t *testing.T) {
	post := committedPostState(t)
	changed := false
	bt := loadEditedBlockTest(t, func(fixture, block map[string]any) {})
	for a, pre := range bt.json.Pre {
		if p, ok := post[a]; ok && (p.balance.Cmp(pre.Balance) != 0 || p.nonce != pre.Nonce) {
			changed = true
		}
	}
	require.True(t, changed, "fixture block changes no pre account")
	err := runEditedBlockTest(t, func(fixture, block map[string]any) {
		fixture["postState"] = fixture["pre"]
	})
	require.ErrorContains(t, err, "post state validation failed")
}

func TestBlockTestViewPathKeepsCommittedHeadAtParent(t *testing.T) {
	post := postStateJSON(committedPostState(t))
	for name, edit := range map[string]func(fixture, block map[string]any){
		"post-state":    func(fixture, block map[string]any) { fixture["postState"] = post },
		"no post-state": func(fixture, block map[string]any) { delete(fixture, "postState") },
	} {
		t.Run(name, func(t *testing.T) {
			bt := loadEditedBlockTest(t, edit)
			m, err := bt.newTester(t, false)
			require.NoError(t, err)
			require.NoError(t, bt.runCLI(m))
			tx, err := m.DB.BeginRo(m.Ctx)
			require.NoError(t, err)
			defer tx.Rollback()
			head := bt.json.Blocks[len(bt.json.Blocks)-1].BlockHeader
			require.Equal(t, head.ParentHash, rawdb.ReadHeadBlockHash(tx))
		})
	}
}

func TestExecModuleTesterCloseReleasesRetainedFork(t *testing.T) {
	bt := loadEditedBlockTest(t, func(fixture, block map[string]any) {})
	m, err := bt.newTester(nil, false)
	require.NoError(t, err)
	t.Cleanup(releaseCommitmentVariant)
	t.Cleanup(m.Close)
	require.NoError(t, bt.runCLI(m))
	_, _, sd := m.ForkValidator.ExtendingFork()
	require.NotNil(t, sd, "validation retains the fork")
	m.Close()
	_, _, sd = m.ForkValidator.ExtendingFork()
	require.Nil(t, sd)
}

// TestSelectCommitmentVariantLatches: the trie the fixtures run under is a
// process-global choice, so a mixed run has to fail rather than re-root one
// network's fixtures under the other's engine. No t.Parallel here — the test
// writes the same globals a concurrent one would read.
func TestSelectCommitmentVariantLatches(t *testing.T) {
	t.Run("bin refuses to share the process", func(t *testing.T) {
		require.NoError(t, selectCommitmentVariant(t, true))
		require.True(t, statecfg.ExperimentalBinCommitment)
		require.Equal(t, commitment.PBinHashBlake3, commitment.PBinHashSuiteName())

		require.NoError(t, selectCommitmentVariant(t, true), "the same variant twice is the ordinary case")
		require.Error(t, selectCommitmentVariant(t, false))
	})

	require.False(t, statecfg.ExperimentalBinCommitment, "the subtest has to hand the process back")
	require.Equal(t, commitment.PBinHashKeccak, commitment.PBinHashSuiteName())

	t.Run("hex refuses to share the process", func(t *testing.T) {
		require.NoError(t, selectCommitmentVariant(t, false))
		require.False(t, statecfg.ExperimentalBinCommitment)
		require.Error(t, selectCommitmentVariant(t, true))
	})
}

// TestSelectCommitmentVariantHoldsForOverlappingUsers: fixture files run as
// parallel subtests, so two of them hold the same variant at once and the one
// that finishes first must not hand the process back under the other.
func TestSelectCommitmentVariantHoldsForOverlappingUsers(t *testing.T) {
	rawFirst, err := acquireCommitmentVariant(true)
	require.NoError(t, err)
	rawSecond, err := acquireCommitmentVariant(true)
	require.NoError(t, err)
	// A failed assertion between the two releases would otherwise leave the process
	// latched as bin for every test that runs after this one.
	first, second := sync.OnceFunc(rawFirst), sync.OnceFunc(rawSecond)
	t.Cleanup(first)
	t.Cleanup(second)

	first()
	require.True(t, statecfg.ExperimentalBinCommitment, "a variant is still held, so it cannot be handed back")
	require.Equal(t, commitment.PBinHashBlake3, commitment.PBinHashSuiteName())

	second()
	require.False(t, statecfg.ExperimentalBinCommitment, "the last holder has to hand the process back")
	require.Equal(t, commitment.PBinHashKeccak, commitment.PBinHashSuiteName())
}
