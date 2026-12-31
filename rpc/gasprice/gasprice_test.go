// Copyright 2020 The go-ethereum Authors
// (original work)
// Copyright 2024 The Erigon Authors
// (modifications)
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

package gasprice_test

import (
	"container/heap"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/big"
	"math/rand"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv/kvcache"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/gasprice"
	"github.com/erigontech/erigon/rpc/gasprice/gaspricecfg"
	"github.com/erigontech/erigon/rpc/jsonrpc"
	"github.com/erigontech/erigon/rpc/rpccfg"
	"github.com/erigontech/erigon/rpc/rpchelper"
)

func newTestBackend(t *testing.T) *execmoduletester.ExecModuleTester {
	return newTestBackendWithLondon(t, nil)
}

// newTestBackendWithLondon builds a 32-block chain whose block i+1 holds one
// transaction tipping i+1 GWei: a legacy transaction before londonBlock and a
// dynamic fee transaction (fee cap 100 GWei) from londonBlock on. A nil
// londonBlock keeps the chain on Berlin.
func newTestBackendWithLondon(t *testing.T, londonBlock *uint64) *execmoduletester.ExecModuleTester {
	config := chain.TestChainBerlinConfig.Copy()
	config.LondonBlock = londonBlock
	var (
		key, _ = crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
		addr   = crypto.PubkeyToAddress(key.PublicKey)
		gspec  = &types.Genesis{
			Config: config,
			Alloc:  types.GenesisAlloc{addr: {Balance: big.NewInt(math.MaxInt64)}},
		}
		signer = types.LatestSigner(gspec.Config)
	)
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(gspec), execmoduletester.WithKey(key))

	// Generate testing blocks
	chain, err := m.GenerateChain(32, func(i int, b *blockgen.BlockGen) {
		b.SetCoinbase(common.Address{1})
		tip := uint256.NewInt(uint64(int64(i+1) * common.GWei))
		var txn types.Transaction = types.NewTransaction(b.TxNonce(addr), common.HexToAddress("deadbeef"), uint256.NewInt(100), 21000, tip, nil)
		if londonBlock != nil && uint64(i+1) >= *londonBlock {
			to := common.HexToAddress("deadbeef")
			txn = &types.DynamicFeeTransaction{
				CommonTx: types.CommonTx{Nonce: b.TxNonce(addr), GasLimit: 30000, To: &to, Value: *uint256.NewInt(100)},
				ChainID:  *config.ChainID,
				TipCap:   *tip,
				FeeCap:   *uint256.NewInt(100 * common.GWei),
			}
		}
		tx, txErr := types.SignTx(txn, *signer, key)
		if txErr != nil {
			t.Fatalf("failed to create tx: %v", txErr)
		}
		b.AddTx(tx)
	})
	if err != nil {
		t.Error(err)
	}
	// Construct testing chain
	if err = m.InsertChain(chain); err != nil {
		t.Error(err)
	}
	return m
}

func TestSuggestPrice(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	config := gaspricecfg.Config{
		Blocks:     2,
		Percentile: 60,
		Default:    uint256.NewInt(common.GWei),
	}

	m := newTestBackend(t) //, big.NewInt(16), c.pending)
	baseApi := jsonrpc.NewBaseApi(nil, kvcache.NewLatestBatchCache(), m.BlockReader, m.Engine, &rpccfg.BaseApiConfig{Dirs: m.Dirs})

	tx, err := m.DB.BeginTemporalRo(m.Ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	cache := jsonrpc.NewGasPriceCache()
	oracle := gasprice.NewOracle(jsonrpc.NewGasPriceOracleBackend(nil, rpchelper.PinToOverlay(tx, nil), baseApi), config, cache, nil, log.New())

	// The gas price sampled is: 32G, 31G, 30G, 29G, 28G, 27G
	got, err := oracle.SuggestTipCap(context.Background())
	if err != nil {
		t.Fatalf("Failed to retrieve recommended gas price: %v", err)
	}
	expect := common.GWei * uint64(30)
	if got.CmpUint64(expect) != 0 {
		t.Fatalf("Gas price mismatch, want %d, got %d", expect, got)
	}
}

// Port of go-ethereum's TestSuggestTipCap: the suggestion must not depend on
// where the London fork falls, legacy transactions before it and dynamic fee
// transactions after it.
func TestSuggestTipCapAcrossLondonFork(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	config := gaspricecfg.Config{
		Blocks:     3,
		Percentile: 60,
	}
	cases := []struct {
		name string
		fork *uint64 // London fork number
		gwei uint64  // Expected tip suggestion
	}{
		{"no London", nil, 30},
		{"fork point in genesis", common.NewUint64(0), 30},
		{"fork point in first block", common.NewUint64(1), 30},
		{"fork point in last block", common.NewUint64(32), 30},
		{"fork point in the future", common.NewUint64(33), 30},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			m := newTestBackendWithLondon(t, c.fork)
			baseApi := jsonrpc.NewBaseApi(nil, kvcache.NewLatestBatchCache(), m.BlockReader, m.Engine, &rpccfg.BaseApiConfig{Dirs: m.Dirs})
			tx, err := m.DB.BeginTemporalRo(m.Ctx)
			require.NoError(t, err)
			defer tx.Rollback()
			backend := jsonrpc.NewGasPriceOracleBackend(m.DB, rpchelper.PinToOverlay(tx, nil), baseApi)
			head, err := backend.BlockByNumber(t.Context(), 32)
			require.NoError(t, err)
			wantType := byte(types.LegacyTxType)
			if c.fork != nil && *c.fork <= 32 {
				wantType = types.DynamicFeeTxType
			}
			require.Equal(t, wantType, head.Transactions()[0].Type())
			oracle := gasprice.NewOracle(backend, config, jsonrpc.NewGasPriceCache(), nil, log.New())

			// The tips sampled are: 32G, 31G, 30G, 29G, 28G, 27G
			got, err := oracle.SuggestTipCap(t.Context())
			require.NoError(t, err)
			require.Equal(t, uint256.NewInt(c.gwei*common.GWei), got)
		})
	}
}

var tipOrders = []string{"shuffled", "ascending", "descending", "equal", "frames"}

func tipSampleChain(order string) *feeChain {
	const n = 256
	header := &types.Header{Number: *uint256.NewInt(1), BaseFee: uint256.NewInt(10)}
	txs := make(types.Transactions, n)
	receipts := make(types.Receipts, n)
	perm := rand.New(rand.NewSource(1)).Perm(n)
	sender := accounts.InternAddress(common.Address{1})
	for i := range txs {
		tip := uint64(perm[i] + 2)
		switch order {
		case "ascending":
			tip = uint64(i + 2)
		case "descending":
			tip = uint64(n + 1 - i)
		case "equal":
			tip = 3
		case "frames":
			frame := &types.FrameTransaction{
				SenderAddress: sender.Value(),
				Frames:        []types.Frame{{Mode: types.FrameVerify, Flags: types.FrameApproveBoth}},
				Fees:          types.FrameFees{TipCap: *uint256.NewInt(tip)},
			}
			gas := frame.GetGasLimit()
			frame.Fees.MaxFee.SetUint64((10 + tip) * gas)
			receipts[i] = &types.Receipt{GasUsed: gas}
			txs[i] = frame
			continue
		}
		txs[i] = types.NewTransaction(uint64(i), common.Address{}, nil, 21_000, uint256.NewInt(10+tip), nil)
		txs[i].SetSender(sender)
	}
	block := types.NewBlockFromStorage(common.Hash{1}, header, txs, nil, nil, nil)
	return &feeChain{blocks: []*types.Block{nil, block}, receipts: map[uint64]types.Receipts{1: receipts}}
}

func TestSuggestTipCapSamples(t *testing.T) {
	for _, order := range tipOrders {
		t.Run(order, func(t *testing.T) {
			backend := tipSampleChain(order)
			for i, percentile := range []int{0, 50, 100} {
				cfg := gaspricecfg.Config{Blocks: 1, Percentile: percentile}
				oracle := gasprice.NewOracle(backend, cfg, jsonrpc.NewGasPriceCache(), nil, log.New())
				tip, err := oracle.SuggestTipCap(t.Context())
				require.NoError(t, err)
				want := uint64(i + 2)
				if order == "equal" {
					want = 3
				}
				require.Equal(t, uint256.NewInt(want), tip, "percentile %d", percentile)
			}
		})
	}
}

func TestSuggestTipCapFrameFeeBudget(t *testing.T) {
	const baseFee, blobBaseFee = 10, 2
	// One update fraction of excess blob gas sets the blob base fee to 2 wei.
	excessBlobGas := chain.AllProtocolChanges.GetBlobGasPriceUpdateFraction(0)
	transfer := types.NewTransaction(0, common.Address{}, uint256.NewInt(0), 21_000, uint256.NewInt(baseFee), nil)
	for _, tc := range []struct {
		name          string
		blobs         []common.Hash
		unusedGas     uint64
		tipAtGasLimit uint64
		wantTip       uint64
	}{
		{name: "unused gas funds the tip", unusedGas: 30_000, wantTip: 3},
		{name: "blob fees reduce the tip", blobs: []common.Hash{{1}}, tipAtGasLimit: 2, wantTip: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			frame := &types.FrameTransaction{
				SenderAddress: common.Address{1},
				Frames: []types.Frame{{
					Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 50_000},
				}},
				Fees:                types.FrameFees{TipCap: *uint256.NewInt(3)},
				BlobVersionedHashes: tc.blobs,
			}
			gasLimit := frame.GetGasLimit()
			frame.Fees.MaxFee.SetUint64((baseFee+tc.tipAtGasLimit)*gasLimit + blobBaseFee*frame.GetBlobGas())
			gasUsed := gasLimit - tc.unusedGas
			header := &types.Header{
				Number: *uint256.NewInt(1), GasLimit: 30_000_000, GasUsed: transfer.GetGasLimit() + gasUsed,
				BaseFee: uint256.NewInt(baseFee), ExcessBlobGas: &excessBlobGas,
			}
			block := types.NewBlockFromStorage(common.Hash{1}, header, types.Transactions{transfer, frame}, nil, nil, nil)
			backend := &feeChain{
				blocks:   []*types.Block{nil, block},
				receipts: map[uint64]types.Receipts{1: {nil, {GasUsed: gasUsed}}},
			}
			oracle := gasprice.NewOracle(backend, gaspricecfg.Config{Blocks: 1}, jsonrpc.NewGasPriceCache(), nil, log.New())
			tip, err := oracle.SuggestTipCap(t.Context())
			require.NoError(t, err)
			require.Equal(t, uint256.NewInt(tc.wantTip), tip)
		})
	}
}

func TestOracleWithPrunedFrameReceipt(t *testing.T) {
	transfer := types.NewTransaction(0, common.Address{}, nil, 21_000, uint256.NewInt(17), nil)
	frame := &types.FrameTransaction{SenderAddress: common.Address{1}}
	header := &types.Header{Number: *uint256.NewInt(1), Coinbase: common.Address{2}, BaseFee: uint256.NewInt(10), GasLimit: 30_000_000}
	block := types.NewBlockFromStorage(header.Hash(), header, types.Transactions{transfer, frame}, nil, nil, nil)
	backend := &feeChain{blocks: []*types.Block{nil, block}, receipts: map[uint64]types.Receipts{1: {{GasUsed: 21_000}, nil}}}
	config := gaspricecfg.Config{Blocks: 1, MaxHeaderHistory: 1, MaxBlockHistory: 1}
	oracle := gasprice.NewOracle(backend, config, jsonrpc.NewGasPriceCache(), nil, log.New())
	t.Run("suggestion uses the ordinary transaction", func(t *testing.T) {
		tip, err := oracle.SuggestTipCap(t.Context())
		require.NoError(t, err)
		require.Equal(t, uint256.NewInt(7), tip)
	})
	t.Run("weighted rewards stop at the missing receipt", func(t *testing.T) {
		_, rewards, _, _, _, _, err := oracle.FeeHistory(t.Context(), 1, 1, []float64{50})
		require.NoError(t, err)
		require.Empty(t, rewards)
	})
}

const (
	sliceSizeSmall = 20
	sliceSizeLarge = 3600
	percentile     = 60
	iterations     = 20
)

func generateUint256Slice(n int) []*uint256.Int {
	out := make([]*uint256.Int, n)
	for i := range n {
		out[i] = uint256.NewInt(uint64(rand.Int63()))
	}
	return out
}

func copyUint256Slice(src []*uint256.Int) []*uint256.Int {
	dst := make([]*uint256.Int, len(src))
	for i, v := range src {
		dst[i] = new(uint256.Int).Set(v)
	}
	return dst
}

type sortingHeap []*uint256.Int

func (s sortingHeap) Len() int           { return len(s) }
func (s sortingHeap) Less(i, j int) bool { return s[i].Lt(s[j]) }
func (s sortingHeap) Swap(i, j int)      { s[i], s[j] = s[j], s[i] }

func (s *sortingHeap) Push(x any) {
	*s = append(*s, x.(*uint256.Int))
}

func (s *sortingHeap) Pop() any {
	old := *s
	n := len(old)
	x := old[n-1]
	old[n-1] = nil
	*s = old[:n-1]
	return x
}

func heapPercentile(values []*uint256.Int, percentile int) *uint256.Int {
	h := sortingHeap(values)
	heap.Init(&h)
	pos := (h.Len() - 1) * percentile / 100
	for range pos {
		heap.Pop(&h)
	}
	return h[0]
}

func partitionUint256(values []*uint256.Int, left, right int) int {
	pivot := values[right]
	i := left
	for j := left; j < right; j++ {
		if values[j].Lt(pivot) {
			values[i], values[j] = values[j], values[i]
			i++
		}
	}
	values[i], values[right] = values[right], values[i]
	return i
}

func findKthUint256(values []*uint256.Int, k int) *uint256.Int {
	left, right := 0, len(values)-1
	for left < right {
		pivot := left + rand.Intn(right-left+1)
		values[pivot], values[right] = values[right], values[pivot]
		pos := partitionUint256(values, left, right)
		switch {
		case pos == k:
			return values[k]
		case pos < k:
			left = pos + 1
		default:
			right = pos - 1
		}
	}
	return values[left]
}

func TestKthAlgorithmCorrectness(t *testing.T) {
	for i := range iterations {
		original := generateUint256Slice(sliceSizeSmall)

		// Create independent copies
		heapCopy := copyUint256Slice(original)
		kthCopy := copyUint256Slice(original)

		// Heap-based percentile (current Erigon behavior)
		heapResult := heapPercentile(heapCopy, percentile)

		// K-th / QuickSelect percentile (optimized behavior)
		index := (len(kthCopy) - 1) * percentile / 100
		kthResult := findKthUint256(kthCopy, index)

		// Verify results match
		if heapResult.Cmp(kthResult) != 0 {
			t.Fatalf(
				"Iteration %d: percentile mismatch\nheap=%s\nkth =%s",
				i,
				heapResult.String(),
				kthResult.String(),
			)
		}
	}
}

// mockOracleBackend is a minimal OracleBackend for unit tests.
// HeaderByNumber intentionally ignores ctx cancellation so the oracle can
// proceed past the head-lookup even when the caller's context is already
// cancelled, allowing us to verify that cancellation propagates correctly
// through fetchBlockPricesParallel.
type mockOracleBackend struct {
	head           *types.Header
	frozen         uint64
	canonicalErr   error
	prepareForkErr error
	rewardsErr     error
	headerCalls    atomic.Int32
	forkCalls      atomic.Int32
	pending        *types.Block
	safeBlock      uint64
	finalizedBlock uint64

	canonicalMu     sync.Mutex
	canonicalRanges [][2]uint64
}

// mockHeightHash derives a distinct hash per height, honoring the "one hash
// per block" contract the fee-history cache keys rely on.
func mockHeightHash(number uint64) common.Hash {
	var h common.Hash
	binary.BigEndian.PutUint64(h[:8], number+1)
	return h
}

func (m *mockOracleBackend) HeaderByNumber(_ context.Context, number rpc.BlockNumber) (*types.Header, error) {
	m.headerCalls.Add(1)
	header := types.CopyHeader(m.head)
	switch number {
	case rpc.SafeBlockNumber:
		header.Number.SetUint64(m.safeBlock)
	case rpc.FinalizedBlockNumber:
		header.Number.SetUint64(m.finalizedBlock)
	default:
		if number > 0 {
			header.ParentHash = mockHeightHash(uint64(number) - 1)
		}
	}
	return header, nil
}

func (m *mockOracleBackend) LatestHead(context.Context) (uint64, common.Hash, error) {
	return m.head.Number.Uint64(), m.head.Hash(), nil
}

func (m *mockOracleBackend) BlockByNumber(ctx context.Context, _ rpc.BlockNumber) (*types.Block, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return types.NewBlock(m.head, nil, nil, nil, nil, nil), nil
}

func (m *mockOracleBackend) PrepareFork(context.Context) error { return m.prepareForkErr }

func (m *mockOracleBackend) ChainConfig() *chain.Config { return chain.AllProtocolChanges }

func (m *mockOracleBackend) GetLatestBlockNumber() (uint64, error) {
	return m.head.Number.Uint64(), nil
}

func (m *mockOracleBackend) GetReceiptsGasUsed(context.Context, *types.Block) (types.Receipts, error) {
	return types.Receipts{}, nil
}

func (m *mockOracleBackend) PendingBlockAndReceipts() (*types.Block, types.Receipts) {
	return m.pending, nil
}

func (m *mockOracleBackend) CheckBlockRewardsAvailable(_ context.Context, _ uint64) error {
	return m.rewardsErr
}

func (m *mockOracleBackend) CanonicalHashes(_ context.Context, from, to uint64) ([]common.Hash, error) {
	m.canonicalMu.Lock()
	m.canonicalRanges = append(m.canonicalRanges, [2]uint64{from, to})
	m.canonicalMu.Unlock()
	if m.canonicalErr != nil {
		return nil, m.canonicalErr
	}
	hashes := make([]common.Hash, to-from+1)
	for number := from; number <= min(to, m.head.Number.Uint64()); number++ {
		hashes[number-from] = mockHeightHash(number)
	}
	return hashes, nil
}

func (m *mockOracleBackend) resolvedRanges() [][2]uint64 {
	m.canonicalMu.Lock()
	defer m.canonicalMu.Unlock()
	return slices.Clone(m.canonicalRanges)
}

func (m *mockOracleBackend) FrozenBlocks() uint64 {
	return m.frozen
}

// The by-pair fetchers reject a (hash, number) pair that does not match
// mockHeightHash, so any test going through them asserts the fetched block is
// the one the cache key names.
func (m *mockOracleBackend) HeaderByHashNumber(ctx context.Context, hash common.Hash, number uint64) (*types.Header, error) {
	if hash != mockHeightHash(number) {
		return nil, fmt.Errorf("mismatched pair: hash %x is not the canonical hash of height %d", hash, number)
	}
	return m.HeaderByNumber(ctx, rpc.BlockNumber(number))
}

func (m *mockOracleBackend) BlockByHashNumber(ctx context.Context, hash common.Hash, number uint64) (*types.Block, error) {
	if hash != mockHeightHash(number) {
		return nil, fmt.Errorf("mismatched pair: hash %x is not the canonical hash of height %d", hash, number)
	}
	return m.BlockByNumber(ctx, rpc.BlockNumber(number))
}

func (m *mockOracleBackend) Fork(_ context.Context) (gasprice.OracleBackend, func(), error) {
	m.forkCalls.Add(1)
	return nil, nil, nil // sequential mode
}

func TestFeeHistoryPropagatesRewardAvailabilityError(t *testing.T) {
	head := types.NewEmptyHeaderForAssembling()
	head.Number.SetUint64(10)
	wantErr := errors.New("history lookup failed")
	backend := &mockOracleBackend{head: head, rewardsErr: wantErr}
	oracle := gasprice.NewOracle(backend, gaspricecfg.Config{}, jsonrpc.NewGasPriceCache(), gasprice.NewFeeHistoryCache(), log.New())

	_, _, _, _, _, _, err := oracle.FeeHistory(t.Context(), 1, rpc.LatestBlockNumber, []float64{50})
	require.ErrorIs(t, err, wantErr)
}

// TestFeeHistory_CanonicalHashErrorDegradesToUncached pins that a transient
// error on the auxiliary cache-key resolution degrades the block to uncached
// instead of failing the whole request — the number-keyed hit path had no
// failure mode at all.
func TestFeeHistory_CanonicalHashErrorDegradesToUncached(t *testing.T) {
	head := types.NewEmptyHeaderForAssembling()
	head.Number.SetUint64(10)
	head.GasLimit = 30_000_000
	head.BaseFee = uint256.NewInt(1_000_000_000)

	backend := &mockOracleBackend{head: head, canonicalErr: errors.New("transient lookup failure")}
	oracle := gasprice.NewOracle(backend, gaspricecfg.Config{Blocks: 2, Percentile: 60}, jsonrpc.NewGasPriceCache(), gasprice.NewFeeHistoryCache(), log.New())

	_, _, baseFee, _, _, _, err := oracle.FeeHistory(context.Background(), 3, rpc.LatestBlockNumber, nil)
	require.NoError(t, err, "a cache-key resolution error must degrade to uncached, not fail the request")
	require.Len(t, baseFee, 4)
	fetchesAfterFirst := backend.headerCalls.Load()

	_, _, baseFee, _, _, _, err = oracle.FeeHistory(context.Background(), 3, rpc.LatestBlockNumber, nil)
	require.NoError(t, err)
	require.Len(t, baseFee, 4)
	require.Greater(t, backend.headerCalls.Load(), fetchesAfterFirst,
		"blocks with unresolved hashes must not be memoized: falling back to a number key would keep serving a reorged sibling")
}

// TestFeeHistory_PrepareForkErrorServesSequentially pins that a fork-setup
// failure costs the parallel fan-out, not the request: the parent backend still
// answers every block on its own transaction.
func TestFeeHistory_PrepareForkErrorServesSequentially(t *testing.T) {
	head := types.NewEmptyHeaderForAssembling()
	head.Number.SetUint64(10)
	head.GasLimit = 30_000_000
	head.BaseFee = uint256.NewInt(1_000_000_000)

	backend := &mockOracleBackend{head: head, prepareForkErr: errors.New("transient read failure")}
	oracle := gasprice.NewOracle(backend, gaspricecfg.Config{Blocks: 2, Percentile: 60}, jsonrpc.NewGasPriceCache(), gasprice.NewFeeHistoryCache(), log.New())

	_, _, baseFee, _, _, _, err := oracle.FeeHistory(context.Background(), 3, rpc.LatestBlockNumber, nil)
	require.NoError(t, err, "an unresolved fork identity must not fail the request")
	require.Len(t, baseFee, 4)
}

// TestSuggestTipCap_PrepareForkErrorServesSequentially pins the same stance on
// the other caller of the fan-out.
func TestSuggestTipCap_PrepareForkErrorServesSequentially(t *testing.T) {
	head := types.NewEmptyHeaderForAssembling()
	head.Number.SetUint64(10)
	head.GasLimit = 30_000_000
	head.BaseFee = uint256.NewInt(1_000_000_000)

	backend := &mockOracleBackend{head: head, prepareForkErr: errors.New("transient read failure")}
	oracle := gasprice.NewOracle(backend, gaspricecfg.Config{Blocks: 2, Percentile: 60}, jsonrpc.NewGasPriceCache(), gasprice.NewFeeHistoryCache(), log.New())

	got, err := oracle.SuggestTipCap(context.Background())
	require.NoError(t, err, "an unresolved fork identity must not fail the request")
	require.NotNil(t, got)
}

// TestFeeHistory_FrozenRangeCachesByNumberWithoutResolution pins that at or
// below the frozen boundary — where the number-to-hash mapping is immutable —
// no per-block hash resolution happens and repeat requests hit the cache.
func TestFeeHistory_FrozenRangeCachesByNumberWithoutResolution(t *testing.T) {
	head := types.NewEmptyHeaderForAssembling()
	head.Number.SetUint64(10)
	head.GasLimit = 30_000_000
	head.BaseFee = uint256.NewInt(1_000_000_000)

	backend := &mockOracleBackend{head: head, frozen: 10}
	oracle := gasprice.NewOracle(backend, gaspricecfg.Config{Blocks: 2, Percentile: 60}, jsonrpc.NewGasPriceCache(), gasprice.NewFeeHistoryCache(), log.New())

	_, _, _, _, _, _, err := oracle.FeeHistory(context.Background(), 4, rpc.LatestBlockNumber, nil)
	require.NoError(t, err)
	require.Empty(t, backend.resolvedRanges(),
		"the frozen range must not resolve hashes: the mapping is immutable")
	fetchesAfterFirst := backend.headerCalls.Load()

	_, _, _, _, _, _, err = oracle.FeeHistory(context.Background(), 4, rpc.LatestBlockNumber, nil)
	require.NoError(t, err)
	require.Empty(t, backend.resolvedRanges())
	require.Equal(t, fetchesAfterFirst, backend.headerCalls.Load(),
		"the second request must be served from number-keyed cache entries")
}

// A fork opens a read transaction, which takes the database's reader-slot lock; a fully
// cached range must not pay for one.
func TestFeeHistory_CachedRangeDoesNotFork(t *testing.T) {
	head := types.NewEmptyHeaderForAssembling()
	head.Number.SetUint64(10)
	head.GasLimit = 30_000_000
	head.BaseFee = uint256.NewInt(1_000_000_000)

	backend := &mockOracleBackend{head: head, frozen: 10}
	oracle := gasprice.NewOracle(backend, gaspricecfg.Config{Blocks: 2, Percentile: 60}, jsonrpc.NewGasPriceCache(), gasprice.NewFeeHistoryCache(), log.New())

	_, _, _, _, _, _, err := oracle.FeeHistory(context.Background(), 4, rpc.LatestBlockNumber, nil)
	require.NoError(t, err)
	forksAfterFirst := backend.forkCalls.Load()

	_, _, baseFee, _, _, _, err := oracle.FeeHistory(context.Background(), 4, rpc.LatestBlockNumber, nil)
	require.NoError(t, err)
	require.Len(t, baseFee, 5)
	require.Equal(t, forksAfterFirst, backend.forkCalls.Load())
}

func TestFeeHistory_PendingSlotDoesNotFork(t *testing.T) {
	header := func(n uint64) *types.Header {
		h := types.NewEmptyHeaderForAssembling()
		h.Number.SetUint64(n)
		h.GasLimit = 30_000_000
		h.BaseFee = uint256.NewInt(1_000_000_000)
		return h
	}
	backend := &mockOracleBackend{head: header(10), frozen: 10, pending: types.NewBlockWithHeader(header(11), nil)}
	oracle := gasprice.NewOracle(backend, gaspricecfg.Config{Blocks: 2, Percentile: 60}, jsonrpc.NewGasPriceCache(), gasprice.NewFeeHistoryCache(), log.New())

	_, _, _, _, _, _, err := oracle.FeeHistory(context.Background(), 4, rpc.PendingBlockNumber, nil)
	require.NoError(t, err)
	forksAfterFirst := backend.forkCalls.Load()

	_, _, baseFee, _, _, _, err := oracle.FeeHistory(context.Background(), 4, rpc.PendingBlockNumber, nil)
	require.NoError(t, err)
	require.Len(t, baseFee, 5)
	require.Equal(t, forksAfterFirst, backend.forkCalls.Load())
}

func TestFeeHistory_CachedRangeHonorsCancelledContext(t *testing.T) {
	head := types.NewEmptyHeaderForAssembling()
	head.Number.SetUint64(10)
	head.GasLimit = 30_000_000
	head.BaseFee = uint256.NewInt(1_000_000_000)

	backend := &mockOracleBackend{head: head, frozen: 10}
	oracle := gasprice.NewOracle(backend, gaspricecfg.Config{Blocks: 2, Percentile: 60}, jsonrpc.NewGasPriceCache(), gasprice.NewFeeHistoryCache(), log.New())
	_, _, _, _, _, _, err := oracle.FeeHistory(context.Background(), 4, rpc.LatestBlockNumber, nil)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, _, _, _, _, _, err = oracle.FeeHistory(ctx, 4, rpc.LatestBlockNumber, nil)
	require.ErrorIs(t, err, context.Canceled)
}

// TestFeeHistory_WindowStraddlingFrozenBoundary pins the mixed regime: one
// request whose window spans the frozen boundary keys the frozen part by
// number and the hot part by hash, with the hash scan covering only the hot
// part. The block-slot index and the hot-hash index run on different bases
// there, and the mock rejects a mismatched (hash, number) pair — an off-by-one
// between the two would pair a height with its neighbour's hash and cache one
// block's fees under another's key.
func TestFeeHistory_WindowStraddlingFrozenBoundary(t *testing.T) {
	head := types.NewEmptyHeaderForAssembling()
	head.Number.SetUint64(10)
	head.GasLimit = 30_000_000
	head.BaseFee = uint256.NewInt(1_000_000_000)

	backend := &mockOracleBackend{head: head, frozen: 5}
	oracle := gasprice.NewOracle(backend, gaspricecfg.Config{Blocks: 2, Percentile: 60}, jsonrpc.NewGasPriceCache(), gasprice.NewFeeHistoryCache(), log.New())

	_, _, baseFee, _, _, _, err := oracle.FeeHistory(context.Background(), 8, rpc.LatestBlockNumber, nil)
	require.NoError(t, err)
	require.Len(t, baseFee, 9)
	require.Equal(t, [][2]uint64{{10, 10}, {6, 9}}, backend.resolvedRanges(),
		"only the part of the window above the frozen boundary must be resolved to hashes")
	fetchesAfterFirst := backend.headerCalls.Load()

	_, _, baseFee, _, _, _, err = oracle.FeeHistory(context.Background(), 8, rpc.LatestBlockNumber, nil)
	require.NoError(t, err)
	require.Len(t, baseFee, 9)
	require.Equal(t, fetchesAfterFirst, backend.headerCalls.Load(),
		"the second request must be served from the cache in both regimes")
}

// TestFeeHistory_WarmHotRangeResolvesOnlyItsTop pins the cost of the cache-key
// resolution above the frozen boundary: a cached block names its parent, so a
// warm request reads the canonical hash of its top height only, and a cold one
// adds a single scan below it. Per-block resolution would turn a memoized
// eth_feeHistory into one remote round trip per block in rpcdaemon mode.
func TestFeeHistory_WarmHotRangeResolvesOnlyItsTop(t *testing.T) {
	head := types.NewEmptyHeaderForAssembling()
	head.Number.SetUint64(20)
	head.GasLimit = 30_000_000
	head.BaseFee = uint256.NewInt(1_000_000_000)

	backend := &mockOracleBackend{head: head}
	oracle := gasprice.NewOracle(backend, gaspricecfg.Config{Blocks: 2, Percentile: 60}, jsonrpc.NewGasPriceCache(), gasprice.NewFeeHistoryCache(), log.New())

	_, _, _, _, _, _, err := oracle.FeeHistory(context.Background(), 8, rpc.LatestBlockNumber, nil)
	require.NoError(t, err)
	require.Equal(t, [][2]uint64{{20, 20}, {13, 19}}, backend.resolvedRanges(),
		"a cold window must be resolved by its top and one scan below it")
	fetchesAfterFirst := backend.headerCalls.Load()

	_, _, _, _, _, _, err = oracle.FeeHistory(context.Background(), 8, rpc.LatestBlockNumber, nil)
	require.NoError(t, err)
	require.Equal(t, [][2]uint64{{20, 20}, {13, 19}, {20, 20}}, backend.resolvedRanges(),
		"a warm request must resolve only its top height")
	require.Equal(t, fetchesAfterFirst, backend.headerCalls.Load(),
		"the second request must be served from hash-keyed cache entries")
}

// A pending top is never cached, so the walk starts at the head below it.
func TestFeeHistory_WarmPendingRangeResolvesOnlyTheHead(t *testing.T) {
	header := func(n uint64) *types.Header {
		h := types.NewEmptyHeaderForAssembling()
		h.Number.SetUint64(n)
		h.GasLimit = 30_000_000
		h.BaseFee = uint256.NewInt(1_000_000_000)
		return h
	}
	backend := &mockOracleBackend{head: header(20), pending: types.NewBlockWithHeader(header(21), nil)}
	oracle := gasprice.NewOracle(backend, gaspricecfg.Config{Blocks: 2, Percentile: 60}, jsonrpc.NewGasPriceCache(), gasprice.NewFeeHistoryCache(), log.New())

	_, _, _, _, _, _, err := oracle.FeeHistory(context.Background(), 8, rpc.PendingBlockNumber, nil)
	require.NoError(t, err)
	_, _, _, _, _, _, err = oracle.FeeHistory(context.Background(), 8, rpc.PendingBlockNumber, nil)
	require.NoError(t, err)
	require.Equal(t, [][2]uint64{{20, 20}, {14, 19}, {20, 20}}, backend.resolvedRanges(),
		"a warm pending request must resolve only the head below its pending slot")
}

func TestFeeHistoryResolvesSafeAndFinalizedBlocks(t *testing.T) {
	head := types.NewEmptyHeaderForAssembling()
	head.Number.SetUint64(25)
	head.BaseFee = uint256.NewInt(1)
	head.GasLimit = 30_000_000
	head.GasUsed = 15_000_000

	backend := &mockOracleBackend{
		head:           head,
		safeBlock:      20,
		finalizedBlock: 18,
	}
	oracle := gasprice.NewOracle(backend, gaspricecfg.Config{
		Blocks:      1,
		MaxPrice:    gaspricecfg.DefaultMaxPrice,
		IgnorePrice: gaspricecfg.DefaultIgnorePrice,
	}, jsonrpc.NewGasPriceCache(), gasprice.NewFeeHistoryCache(), log.New())

	for _, tc := range []struct {
		name        string
		newestBlock rpc.BlockNumber
		wantOldest  uint64
	}{
		{name: "safe", newestBlock: rpc.SafeBlockNumber, wantOldest: 17},
		{name: "finalized", newestBlock: rpc.FinalizedBlockNumber, wantOldest: 15},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NotPanics(t, func() {
				oldest, reward, baseFee, gasUsedRatio, _, _, err := oracle.FeeHistory(t.Context(), 4, tc.newestBlock, []float64{25})
				require.NoError(t, err)
				require.Equal(t, tc.wantOldest, oldest)
				require.Len(t, reward, 4)
				require.Len(t, baseFee, 5)
				require.Len(t, gasUsedRatio, 4)
			})
		})
	}
}

func TestFeeHistoryRejectsUnknownNegativeBlockNumber(t *testing.T) {
	head := types.NewEmptyHeaderForAssembling()
	head.Number.SetUint64(25)
	head.BaseFee = uint256.NewInt(1)
	head.GasLimit = 30_000_000
	head.GasUsed = 15_000_000

	backend := &mockOracleBackend{head: head}
	oracle := gasprice.NewOracle(backend, gaspricecfg.Config{
		Blocks:      1,
		MaxPrice:    gaspricecfg.DefaultMaxPrice,
		IgnorePrice: gaspricecfg.DefaultIgnorePrice,
	}, jsonrpc.NewGasPriceCache(), gasprice.NewFeeHistoryCache(), log.New())

	_, _, _, _, _, _, err := oracle.FeeHistory(t.Context(), 4, rpc.EarliestBlockNumber-1, nil)
	require.EqualError(t, err, "invalid block number -7")
}

// TestSuggestTipCap_EmptyBlocksFallbackMatchesGeth verifies that on a chain
// where all sampled blocks are empty, the oracle uses GWei/1000 as the
// fallback price (matching Geth's miner.DefaultConfig.GasPrice) rather than
// 0 from an uninitialized cache.
func TestSuggestTipCap_EmptyBlocksFallbackMatchesGeth(t *testing.T) {
	head := types.NewEmptyHeaderForAssembling()
	head.Number.SetUint64(25)

	backend := &mockOracleBackend{head: head}
	cfg := gaspricecfg.Config{
		Blocks:      20,
		Percentile:  60,
		MaxPrice:    gaspricecfg.DefaultMaxPrice,
		IgnorePrice: gaspricecfg.DefaultIgnorePrice,
	}

	cache := jsonrpc.NewGasPriceCache()
	oracle := gasprice.NewOracle(backend, cfg, cache, nil, log.New())

	got, err := oracle.SuggestTipCap(context.Background())
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, uint64(common.GWei/1000), got.Uint64(),
		"empty-block fallback must be GWei/1000 to match Geth's default start price")
}

// TestSuggestTipCap_CachedHeadReadsNoHeader pins that a request served from the
// tip cache identifies the head without reading its header.
func TestSuggestTipCap_CachedHeadReadsNoHeader(t *testing.T) {
	head := types.NewEmptyHeaderForAssembling()
	head.Number.SetUint64(10)

	backend := &mockOracleBackend{head: head}
	oracle := gasprice.NewOracle(backend, gaspricecfg.Config{Blocks: 2, Percentile: 60}, jsonrpc.NewGasPriceCache(), nil, log.New())

	cold, err := oracle.SuggestTipCap(context.Background())
	require.NoError(t, err)
	backend.headerCalls.Store(0)

	cached, err := oracle.SuggestTipCap(context.Background())
	require.NoError(t, err)
	require.Equal(t, cold, cached)
	require.Zero(t, backend.headerCalls.Load(), "a cached request must not read the head header")
}

// TestSuggestTipCap_ContextCancelled verifies that a cancelled caller context is
// propagated as an error rather than silently returning partial/stale results.
func TestSuggestTipCap_ContextCancelled(t *testing.T) {
	head := types.NewEmptyHeaderForAssembling()
	head.Number.SetUint64(10)

	backend := &mockOracleBackend{head: head}
	cfg := gaspricecfg.Config{
		Blocks:     5,
		Percentile: 60,
		Default:    uint256.NewInt(common.GWei),
	}

	cache := jsonrpc.NewGasPriceCache()
	oracle := gasprice.NewOracle(backend, cfg, cache, nil, log.New())

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // cancel before the call

	_, err := oracle.SuggestTipCap(ctx)
	require.Error(t, err, "cancelled context must propagate as an error, not return partial results")
}

// TestSuggestTipCap_SparseBlocks verifies that the oracle does not panic or error
// on a chain where most blocks are empty and only one has transactions.
// This exercises the two-phase scan and empty-block fallback (fix for #17617).
func TestSuggestTipCap_SparseBlocks(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}

	key, _ := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	addr := crypto.PubkeyToAddress(key.PublicKey)
	gspec := &types.Genesis{
		Config: chain.AllProtocolChanges,
		Alloc:  types.GenesisAlloc{addr: {Balance: big.NewInt(math.MaxInt64)}},
	}
	signer := types.LatestSigner(gspec.Config)
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(gspec), execmoduletester.WithKey(key))

	// 10 blocks: only the last one (index 9) has a transaction; all others are empty.
	const totalBlocks = 10
	ch, err := m.GenerateChain(totalBlocks, func(i int, b *blockgen.BlockGen) {
		b.SetCoinbase(common.Address{1})
		if i == totalBlocks-1 {
			tx, txErr := types.SignTx(
				types.NewTransaction(b.TxNonce(addr), common.HexToAddress("deadbeef"),
					uint256.NewInt(100), 21000, uint256.NewInt(42*common.GWei), nil),
				*signer, key,
			)
			if txErr != nil {
				t.Fatalf("failed to create tx: %v", txErr)
			}
			b.AddTx(tx)
		}
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(ch))

	cfg := gaspricecfg.Config{
		Blocks:     5,
		Percentile: 60,
		Default:    uint256.NewInt(common.GWei),
	}
	baseApi := jsonrpc.NewBaseApi(nil, kvcache.NewLatestBatchCache(), m.BlockReader, m.Engine, &rpccfg.BaseApiConfig{Dirs: m.Dirs})

	dbTx, txErr := m.DB.BeginTemporalRo(m.Ctx)
	require.NoError(t, txErr)
	defer dbTx.Rollback()

	cache := jsonrpc.NewGasPriceCache()
	oracle := gasprice.NewOracle(jsonrpc.NewGasPriceOracleBackend(nil, rpchelper.PinToOverlay(dbTx, nil), baseApi), cfg, cache, nil, log.New())

	got, err := oracle.SuggestTipCap(context.Background())
	require.NoError(t, err)
	require.NotNil(t, got, "oracle must return a non-nil price for a sparse chain with at least one transaction")
}

// TestSuggestTipCap_AllEmptyBlocks verifies that the oracle handles a fully empty chain
// (no transactions in any block) without panicking or returning an error.
func TestSuggestTipCap_AllEmptyBlocks(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}

	gspec := &types.Genesis{Config: chain.AllProtocolChanges}
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(gspec))

	const totalBlocks = 5
	ch, err := m.GenerateChain(totalBlocks, func(_ int, b *blockgen.BlockGen) {
		b.SetCoinbase(common.Address{1})
		// no transactions — all blocks are empty
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(ch))

	cfg := gaspricecfg.Config{
		Blocks:     5,
		Percentile: 60,
		Default:    uint256.NewInt(common.GWei),
	}
	baseApi := jsonrpc.NewBaseApi(nil, kvcache.NewLatestBatchCache(), m.BlockReader, m.Engine, &rpccfg.BaseApiConfig{Dirs: m.Dirs})

	dbTx, txErr := m.DB.BeginTemporalRo(m.Ctx)
	require.NoError(t, txErr)
	defer dbTx.Rollback()

	cache := jsonrpc.NewGasPriceCache()
	oracle := gasprice.NewOracle(jsonrpc.NewGasPriceOracleBackend(nil, rpchelper.PinToOverlay(dbTx, nil), baseApi), cfg, cache, nil, log.New())

	// With no transactions anywhere, the oracle returns (nil, nil): no price, no error.
	_, err = oracle.SuggestTipCap(context.Background())
	require.NoError(t, err)
}

type batchFeeBackend struct {
	*mockOracleBackend
	from   uint64
	hashes []common.Hash
}

func (b *batchFeeBackend) FeeHistoryHeaders(_ context.Context, from uint64, hashes []common.Hash) ([]*types.Header, error) {
	b.from, b.hashes = from, hashes
	return nil, errors.New("range unavailable")
}

func TestFeeHistoryHeaderRangeFallback(t *testing.T) {
	head := types.NewEmptyHeaderForAssembling()
	head.Number.SetUint64(10)
	head.GasLimit = 30_000_000
	head.BaseFee = uint256.NewInt(1_000_000_000)
	backend := &batchFeeBackend{mockOracleBackend: &mockOracleBackend{head: head}}
	oracle := gasprice.NewOracle(backend, gaspricecfg.Config{Blocks: 2, Percentile: 60}, jsonrpc.NewGasPriceCache(), gasprice.NewFeeHistoryCache(), log.New())
	_, _, baseFee, _, _, _, err := oracle.FeeHistory(t.Context(), 2, rpc.LatestBlockNumber, nil)
	require.NoError(t, err)
	require.Len(t, baseFee, 3)
	require.Equal(t, uint64(9), backend.from)
	require.Equal(t, []common.Hash{mockHeightHash(9), mockHeightHash(10)}, backend.hashes)
	require.EqualValues(t, 2, backend.headerCalls.Load())
}
