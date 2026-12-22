package jsonrpc

import (
	"context"
	"crypto/ecdsa"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/erigontech/erigon/cmd/rpcdaemon/rpcdaemontest"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/consensuschain"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/kv/prune"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/builder"
	"github.com/erigontech/erigon/execution/chain"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/protocol/rules/aura"
	"github.com/erigontech/erigon/execution/protocol/rules/merge"
	"github.com/erigontech/erigon/execution/state/genesiswrite"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/ethapi"
	"github.com/erigontech/erigon/rpc/rpccfg"
)

func TestCheckStorageReplacementsBoundsTheRequest(t *testing.T) {
	t.Parallel()
	rwTx, sd := temporaltest.NewTestTxSD(t, temporaltest.NewTestDB(t, datadir.New(t.TempDir())))
	addrA, addrB := common.HexToAddress("0xaa"), common.HexToAddress("0xbb")
	putDel := sd.AsPutDel(rwTx)
	for slot := byte(1); slot <= 2; slot++ {
		require.NoError(t, putDel.DomainPut(kv.StorageDomain, dbutils.GenerateStoragePlainKey(addrA, common.Hash{31: slot}), []byte{slot}, 1, nil))
		require.NoError(t, putDel.DomainPut(kv.StorageDomain, dbutils.GenerateStoragePlainKey(addrB, common.Hash{31: slot}), []byte{slot}, 1, nil))
	}
	empty := map[common.Hash]common.Hash{}
	overrides := ethapi.StateOverrides{accounts.InternAddress(addrA): {State: &empty}, accounts.InternAddress(addrB): {State: &empty}}
	check := func(limit int) error {
		return (&simulator{}).checkStorageReplacements(t.Context(), &overrides, sd, rwTx, true, 0, limit)
	}

	require.NoError(t, check(4))
	require.ErrorContains(t, check(3), "more than 3 storage slots")
}

func TestCheckStorageReplacementsCountsSlotsAtTheBaseBlock(t *testing.T) {
	t.Parallel()
	rwTx, sd := temporaltest.NewTestTxSD(t, temporaltest.NewTestDB(t, datadir.New(t.TempDir())))
	addr := common.HexToAddress("0xaa")
	putDel := sd.AsPutDel(rwTx)
	for slot := byte(1); slot <= 3; slot++ {
		require.NoError(t, putDel.DomainPut(kv.StorageDomain, dbutils.GenerateStoragePlainKey(addr, common.Hash{31: slot}), []byte{slot}, 1, nil))
		require.NoError(t, putDel.DomainDel(kv.StorageDomain, dbutils.GenerateStoragePlainKey(addr, common.Hash{31: slot}), 2, []byte{slot}))
	}
	require.NoError(t, sd.Flush(t.Context(), rwTx))
	empty := map[common.Hash]common.Hash{}
	overrides := ethapi.StateOverrides{accounts.InternAddress(addr): {State: &empty}}

	require.NoError(t, (&simulator{}).checkStorageReplacements(t.Context(), &overrides, sd, rwTx, true, 2, 2), "the head has no slots")
	require.ErrorContains(t, (&simulator{}).checkStorageReplacements(t.Context(), &overrides, sd, rwTx, false, 2, 2), "more than 2 storage slots")
}

func TestCheckStorageReplacementsCountsHeadAndBaseSlotsOnce(t *testing.T) {
	t.Parallel()
	rwTx, sd := temporaltest.NewTestTxSD(t, temporaltest.NewTestDB(t, datadir.New(t.TempDir())))
	addr := common.HexToAddress("0xaa")
	putDel := sd.AsPutDel(rwTx)
	for slot := byte(1); slot <= 2; slot++ {
		require.NoError(t, putDel.DomainPut(kv.StorageDomain, dbutils.GenerateStoragePlainKey(addr, common.Hash{31: slot}), []byte{slot}, 1, nil))
		require.NoError(t, putDel.DomainDel(kv.StorageDomain, dbutils.GenerateStoragePlainKey(addr, common.Hash{31: slot}), 2, []byte{slot}))
		require.NoError(t, putDel.DomainPut(kv.StorageDomain, dbutils.GenerateStoragePlainKey(addr, common.Hash{31: slot + 2}), []byte{slot}, 2, nil))
	}
	require.NoError(t, putDel.DomainPut(kv.StorageDomain, dbutils.GenerateStoragePlainKey(addr, common.Hash{31: 5}), []byte{5}, 1, nil))
	require.NoError(t, sd.Flush(t.Context(), rwTx))
	empty := map[common.Hash]common.Hash{}
	overrides := ethapi.StateOverrides{accounts.InternAddress(addr): {State: &empty}}

	require.NoError(t, (&simulator{}).checkStorageReplacements(t.Context(), &overrides, sd, rwTx, false, 2, 5))
	err := (&simulator{}).checkStorageReplacements(t.Context(), &overrides, sd, rwTx, false, 2, 4)
	require.ErrorContains(t, err, "more than 4 storage slots")
	var rpcErr rpc.Error
	require.ErrorAs(t, err, &rpcErr)
	require.Equal(t, rpc.ErrCodeClientLimitExceeded, rpcErr.ErrorCode())
}

func TestCheckStorageReplacementsSkipsBaseSlotsAlreadySwept(t *testing.T) {
	t.Parallel()
	rwTx, sd := temporaltest.NewTestTxSD(t, temporaltest.NewTestDB(t, datadir.New(t.TempDir())))
	addr := common.HexToAddress("0xaa")
	putDel := sd.AsPutDel(rwTx)
	for slot := byte(1); slot <= 3; slot++ {
		require.NoError(t, putDel.DomainPut(kv.StorageDomain, dbutils.GenerateStoragePlainKey(addr, common.Hash{31: slot}), []byte{slot}, 1, nil))
		require.NoError(t, putDel.DomainDel(kv.StorageDomain, dbutils.GenerateStoragePlainKey(addr, common.Hash{31: slot}), 2, []byte{slot}))
	}
	require.NoError(t, sd.Flush(t.Context(), rwTx))
	empty := map[common.Hash]common.Hash{}
	interned := accounts.InternAddress(addr)
	overrides := ethapi.StateOverrides{interned: {State: &empty}}
	sim := &simulator{sweptStorage: map[accounts.Address]struct{}{interned: {}}}

	require.NoError(t, sim.checkStorageReplacements(t.Context(), &overrides, sd, rwTx, false, 2, 2))
	require.Zero(t, sim.replacedSlots)
}

func TestSimulationSkipsDisabledCommitmentHistory(t *testing.T) {
	t.Parallel()
	apis, chainInfo := setupPruneGating(t, pruneGatingConfig{mode: prune.ArchiveMode})
	tx, err := apis.eth.db.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()

	wantErr := errors.New("commitment history unavailable")
	view := historyFloorTx{TemporalTx: tx, errs: map[kv.Domain]error{kv.CommitmentDomain: wantErr}}
	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("commitment_history_%t", enabled), func(t *testing.T) {
			sim := simulator{txNumReader: apis.eth._txNumReader, commitmentHistory: enabled}
			reader, _, _, err := sim.newStateReaderForBlock(t.Context(), view, nil, chainInfo.old.num, nil, false)
			if enabled {
				require.ErrorIs(t, err, wantErr)
			} else {
				require.NoError(t, err)
				require.NotNil(t, reader)
			}
		})
	}
}

type simulateV1TestService struct{}

func (simulateV1TestService) SimulateV1(context.Context, SimulationRequest, *rpc.BlockNumberOrHash) (SimulationResult, error) {
	return SimulationResult{
		{
			Calls: []ethapi.CallResult{
				{
					ReturnData: "0x",
					GasUsed:    hexutil.Uint64(0x5208),
					MaxUsedGas: hexutil.Uint64(0x5300),
					Status:     hexutil.Uint64(types.ReceiptStatusSuccessful),
				},
			},
		},
	}, nil
}

type simulateV1ClientBlockResult struct {
	Calls []ethapi.CallResult `json:"calls"`
}

// ─── sanitizeSimulatedBlocks tests ────────────────────────────────────────────

func TestSimulateSanitizeBlockOrder(t *testing.T) {
	type result struct {
		number    uint64
		timestamp uint64
	}
	for i, tc := range []struct {
		baseNumber    uint64
		baseTimestamp uint64
		blocks        []SimulatedBlock
		expected      []result
		err           string
	}{
		{
			baseNumber:    10,
			baseTimestamp: 50,
			blocks:        []SimulatedBlock{{}, {}, {}},
			expected:      []result{{number: 11, timestamp: 62}, {number: 12, timestamp: 74}, {number: 13, timestamp: 86}},
		},
		{
			baseNumber:    10,
			baseTimestamp: 50,
			blocks:        []SimulatedBlock{{BlockOverrides: &ethapi.BlockOverrides{Number: newBig(13), Time: newUint64(80)}}, {}},
			expected:      []result{{number: 11, timestamp: 62}, {number: 12, timestamp: 74}, {number: 13, timestamp: 80}, {number: 14, timestamp: 92}},
		},
		{
			baseNumber:    10,
			baseTimestamp: 50,
			blocks:        []SimulatedBlock{{BlockOverrides: &ethapi.BlockOverrides{Number: newBig(11)}}, {BlockOverrides: &ethapi.BlockOverrides{Number: newBig(14)}}, {}},
			expected:      []result{{number: 11, timestamp: 62}, {number: 12, timestamp: 74}, {number: 13, timestamp: 86}, {number: 14, timestamp: 98}, {number: 15, timestamp: 110}},
		},
		{
			baseNumber:    10,
			baseTimestamp: 50,
			blocks:        []SimulatedBlock{{BlockOverrides: &ethapi.BlockOverrides{Number: newBig(13)}}, {BlockOverrides: &ethapi.BlockOverrides{Number: newBig(12)}}},
			err:           "block numbers must be in order: 12 <= 13",
		},
		{
			baseNumber:    10,
			baseTimestamp: 50,
			blocks:        []SimulatedBlock{{BlockOverrides: &ethapi.BlockOverrides{Number: newBig(13), Time: newUint64(74)}}},
			err:           "block timestamps must be in order: 74 <= 74",
		},
		{
			baseNumber:    10,
			baseTimestamp: 50,
			blocks:        []SimulatedBlock{{BlockOverrides: &ethapi.BlockOverrides{Number: newBig(11), Time: newUint64(60)}}, {BlockOverrides: &ethapi.BlockOverrides{Number: newBig(12), Time: newUint64(55)}}},
			err:           "block timestamps must be in order: 55 <= 60",
		},
		{
			baseNumber:    10,
			baseTimestamp: 50,
			blocks:        []SimulatedBlock{{BlockOverrides: &ethapi.BlockOverrides{Number: newBig(11), Time: newUint64(60)}}, {BlockOverrides: &ethapi.BlockOverrides{Number: newBig(13), Time: newUint64(72)}}},
			err:           "block timestamps must be in order: 72 <= 72",
		},
		{
			baseNumber:    10,
			baseTimestamp: 50,
			blocks:        []SimulatedBlock{{BlockOverrides: &ethapi.BlockOverrides{Time: newUint64(math.MaxUint64)}}, {}},
			err:           "block timestamp overflows after 18446744073709551615",
		},
		{
			baseNumber:    10,
			baseTimestamp: 50,
			blocks:        []SimulatedBlock{{BlockOverrides: &ethapi.BlockOverrides{Time: newUint64(math.MaxUint64)}}, {BlockOverrides: &ethapi.BlockOverrides{Number: newBig(13), Time: newUint64(270)}}},
			err:           "block timestamp overflows after 18446744073709551615",
		},
		{
			baseNumber:    10,
			baseTimestamp: 50,
			blocks:        []SimulatedBlock{{BlockOverrides: &ethapi.BlockOverrides{Time: newUint64(math.MaxUint64 - 12)}}, {}},
			expected:      []result{{number: 11, timestamp: math.MaxUint64 - 12}, {number: 12, timestamp: math.MaxUint64}},
		},
		{
			baseNumber:    10,
			baseTimestamp: 50,
			blocks:        []SimulatedBlock{{BlockOverrides: &ethapi.BlockOverrides{Time: newUint64(math.MaxUint64 - 11)}}, {}},
			err:           "block timestamp overflows after 18446744073709551604",
		},
	} {
		sim := &simulator{base: &types.Header{Number: *uint256.NewInt(tc.baseNumber), Time: tc.baseTimestamp}, chainConfig: chainspec.Mainnet.Config}
		res, err := sim.sanitizeSimulatedBlocks(tc.blocks)
		if err != nil {
			if err.Error() == tc.err {
				continue
			} else {
				t.Fatalf("testcase %d: error mismatch. Want '%s', have '%s'", i, tc.err, err.Error())
			}
		}
		if tc.err != "" {
			t.Fatalf("testcase %d: expected err", i)
		}
		if len(res) != len(tc.expected) {
			t.Errorf("testcase %d: mismatch number of blocks. Want %d, have %d", i, len(tc.expected), len(res))
		}
		for bi, b := range res {
			if b.BlockOverrides == nil {
				t.Fatalf("testcase %d: block overrides nil", i)
			}
			if b.BlockOverrides.Number == nil {
				t.Fatalf("testcase %d: block number not set", i)
			}
			if b.BlockOverrides.Time == nil {
				t.Fatalf("testcase %d: block time not set", i)
			}
			if uint64(*b.BlockOverrides.Time) != tc.expected[bi].timestamp {
				t.Errorf("testcase %d: block timestamp mismatch. Want %d, have %d", i, tc.expected[bi].timestamp, uint64(*b.BlockOverrides.Time))
			}
			have := b.BlockOverrides.Number.Uint64()
			if have != tc.expected[bi].number {
				t.Errorf("testcase %d: block number mismatch. Want %d, have %d", i, tc.expected[bi].number, have)
			}
		}
	}
}

func TestSimulateV1DefaultTimestampIsChainBlockTime(t *testing.T) {
	for name, tc := range map[string]struct {
		config    *chain.Config
		blockTime uint64
	}{
		"mainnet": {chainspec.Mainnet.Config, 12},
		"gnosis":  {chainspec.Gnosis.Config, 5},
		"chiado":  {chainspec.Chiado.Config, 5},
	} {
		t.Run(name, func(t *testing.T) {
			m, _, _ := fundedBankGenesis(t, tc.config)
			api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)

			result, err := api.SimulateV1(context.Background(), SimulationRequest{
				BlockStateCalls: []SimulatedBlock{{}, {BlockOverrides: &ethapi.BlockOverrides{Number: newBig(3)}}},
			}, new(rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)))
			require.NoError(t, err)
			require.Len(t, result, 3)
			genesisTime := m.Genesis.Time()
			for i, block := range result {
				assert.Equal(t, uint64(i+1), block.Number.Uint64())
				assert.Equal(t, genesisTime+uint64(i+1)*tc.blockTime, uint64(block.Timestamp), "block %d", i+1)
			}
		})
	}
}

func TestSimulateSanitizeBlockNumberAbove64Bits(t *testing.T) {
	n := new(uint256.Int).Lsh(uint256.NewInt(1), 64)
	n.AddUint64(n, 11)
	sim := &simulator{base: &types.Header{Number: *uint256.NewInt(10), Time: 50}, chainConfig: chainspec.Mainnet.Config}
	_, err := sim.sanitizeSimulatedBlocks([]SimulatedBlock{{BlockOverrides: &ethapi.BlockOverrides{Number: (*hexutil.U256)(n)}}})
	if err == nil {
		t.Fatal("block number 2^64+11 accepted")
	}
}

func TestMakeHeadersSlotNumber(t *testing.T) {
	slot := func(v uint64) *uint64 { return &v }
	for _, tc := range []struct {
		name     string
		baseSlot *uint64
		want     []*uint64
	}{
		{name: "parent slot plus one", baseSlot: slot(41), want: []*uint64{slot(42), slot(43)}},
		{name: "omitted when the parent has none", baseSlot: nil, want: []*uint64{nil, nil}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sim := &simulator{
				base:        &types.Header{Number: *uint256.NewInt(10), Time: 50, SlotNumber: tc.baseSlot},
				chainConfig: chain.AllProtocolChanges,
			}
			blocks, err := sim.sanitizeSimulatedBlocks([]SimulatedBlock{{}, {}})
			require.NoError(t, err)
			headers, err := sim.makeHeaders(blocks)
			require.NoError(t, err)
			require.Len(t, headers, len(tc.want))
			for i, header := range headers {
				assert.Equal(t, tc.want[i], header.SlotNumber, "block %d", i)
			}
		})
	}
}

func TestMakeHeadersDifficultyAtMergeHeight(t *testing.T) {
	config := chain.TestChainBerlinConfig.Copy()
	config.TerminalTotalDifficulty = uint256.NewInt(1)
	config.MergeHeight = common.NewUint64(12)
	sim := &simulator{
		base:        &types.Header{Number: *uint256.NewInt(10), Time: 50, Difficulty: *uint256.NewInt(5)},
		chainConfig: config,
	}
	blocks, err := sim.sanitizeSimulatedBlocks([]SimulatedBlock{{}, {}})
	require.NoError(t, err)
	headers, err := sim.makeHeaders(blocks)
	require.NoError(t, err)
	require.Len(t, headers, 2)
	assert.Equal(t, *uint256.NewInt(5), headers[0].Difficulty, "block before MergeHeight")
	assert.Equal(t, uint256.Int{}, headers[1].Difficulty, "block at MergeHeight")
}

func TestMakeHeadersDifficultyOverride(t *testing.T) {
	mergeAt12 := chain.TestChainBerlinConfig.Copy()
	mergeAt12.TerminalTotalDifficulty = uint256.NewInt(1)
	mergeAt12.MergeHeight = common.NewUint64(12)
	noMergeHeight := chain.TestChainBerlinConfig.Copy()
	noMergeHeight.TerminalTotalDifficulty = uint256.NewInt(1)

	override := func() SimulatedBlock {
		return SimulatedBlock{BlockOverrides: &ethapi.BlockOverrides{Difficulty: (*hexutil.U256)(uint256.NewInt(1))}}
	}
	makeHeaders := func(config *chain.Config, baseDifficulty uint64, blocks []SimulatedBlock) ([]*types.Header, error) {
		sim := &simulator{
			base:        &types.Header{Number: *uint256.NewInt(10), Time: 50, Difficulty: *uint256.NewInt(baseDifficulty)},
			chainConfig: config,
		}
		sanitized, err := sim.sanitizeSimulatedBlocks(blocks)
		require.NoError(t, err)
		return sim.makeHeaders(sanitized)
	}
	requireInvalidParams := func(t *testing.T, err error, message string) {
		t.Helper()
		var rpcErr *rpc.CustomError
		require.ErrorAs(t, err, &rpcErr)
		assert.Equal(t, rpc.ErrCodeInvalidParams, rpcErr.Code)
		assert.Equal(t, message, rpcErr.Message)
	}

	t.Run("applied before the merge", func(t *testing.T) {
		headers, err := makeHeaders(mergeAt12, 5, []SimulatedBlock{override()})
		require.NoError(t, err)
		assert.Equal(t, *uint256.NewInt(1), headers[0].Difficulty)
	})
	t.Run("rejected after the merge", func(t *testing.T) {
		_, err := makeHeaders(mergeAt12, 5, []SimulatedBlock{{}, override()})
		requireInvalidParams(t, err, "block 12: difficulty override is not allowed after the merge")
	})
	t.Run("rejected on a zero-difficulty parent", func(t *testing.T) {
		_, err := makeHeaders(noMergeHeight, 0, []SimulatedBlock{override()})
		requireInvalidParams(t, err, "block 11: difficulty override is not allowed after the merge")
	})
}

// TestSanitizeBlocksTooMany verifies the maxSimulateBlocks limit.
func TestSanitizeBlocksTooMany(t *testing.T) {
	sim := &simulator{base: &types.Header{Number: *uint256.NewInt(0), Time: 0}, chainConfig: chainspec.Mainnet.Config}
	// Requesting block 257 (gap from 0) exceeds the 256-block limit.
	blocks := []SimulatedBlock{{BlockOverrides: &ethapi.BlockOverrides{Number: newBig(maxSimulateBlocks + 1)}}}
	_, err := sim.sanitizeSimulatedBlocks(blocks)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "too many blocks")

	// Exactly 256 should succeed.
	blocks = []SimulatedBlock{{BlockOverrides: &ethapi.BlockOverrides{Number: newBig(maxSimulateBlocks)}}}
	_, err = sim.sanitizeSimulatedBlocks(blocks)
	require.NoError(t, err)
}

// TestSanitizeBlocksSameNumber verifies that duplicate block numbers are rejected.
func TestSanitizeBlocksSameNumber(t *testing.T) {
	sim := &simulator{base: &types.Header{Number: *uint256.NewInt(5), Time: 100}, chainConfig: chainspec.Mainnet.Config}
	blocks := []SimulatedBlock{
		{BlockOverrides: &ethapi.BlockOverrides{Number: newBig(7)}},
		{BlockOverrides: &ethapi.BlockOverrides{Number: newBig(7)}},
	}
	_, err := sim.sanitizeSimulatedBlocks(blocks)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "block numbers must be in order")
}

// TestSanitizeBlocksEqualToBase verifies that a block number equal to base is rejected.
func TestSanitizeBlocksEqualToBase(t *testing.T) {
	sim := &simulator{base: &types.Header{Number: *uint256.NewInt(10), Time: 100}, chainConfig: chainspec.Mainnet.Config}
	blocks := []SimulatedBlock{
		{BlockOverrides: &ethapi.BlockOverrides{Number: newBig(10)}},
	}
	_, err := sim.sanitizeSimulatedBlocks(blocks)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "block numbers must be in order")
}

// ─── sanitizeCall tests ──────────────────────────────────────────────────────

// newTestSimulator creates a simulator with just the chain config needed for sanitizeCall tests.
func newTestSimulator(chainID *uint256.Int) *simulator {
	return &simulator{
		chainConfig: &chain.Config{ChainID: chainID},
	}
}

// callArgs creates a CallArgs with a nonce pre-set (to avoid needing TransactionState).
func callArgs() ethapi.CallArgs {
	nonce := hexutil.Uint64(0)
	return ethapi.CallArgs{Nonce: &nonce}
}

// blockCtx creates a BlockContext with the given gas limit.
func blockCtx(gasLimit uint64) evmtypes.BlockContext {
	return evmtypes.BlockContext{GasLimit: gasLimit}
}

// TestSanitizeCallGasDefaultsToRemainingBlock verifies that when Gas is nil,
// it defaults to remaining block gas (blockGasLimit - gasUsed), capped by globalGasCap.
func TestSanitizeCallGasDefaultsToRemainingBlock(t *testing.T) {
	sim := newTestSimulator(uint256.NewInt(1))
	args := callArgs()
	bc := blockCtx(30_000_000)

	err := sim.sanitizeCall(&args, nil, &bc, nil, protocol.GasUsed{BlockExecution: 10_000_000}, 50_000_000)
	require.NoError(t, err)
	// remaining = 30M - 10M = 20M, which is < globalGasCap of 50M, so gas = 20M
	assert.Equal(t, uint64(20_000_000), uint64(*args.Gas))
}

// TestSanitizeCallGasDefaultsCappedByGasCap verifies that when Gas is nil and
// remaining block gas exceeds globalGasCap, the gas is capped to globalGasCap.
func TestSanitizeCallGasDefaultsCappedByGasCap(t *testing.T) {
	sim := newTestSimulator(uint256.NewInt(1))
	args := callArgs()
	bc := blockCtx(100_000_000)

	err := sim.sanitizeCall(&args, nil, &bc, nil, protocol.GasUsed{BlockExecution: 0}, 25_000_000)
	require.NoError(t, err)
	// remaining = 100M, globalGasCap = 25M → capped to 25M
	assert.Equal(t, uint64(25_000_000), uint64(*args.Gas))
}

// TestSanitizeCallGasDefaultsNoCap verifies that with no gas cap (newSimulator turns 0 into MaxUint64/2),
// gas defaults to the remaining block gas.
func TestSanitizeCallGasDefaultsNoCap(t *testing.T) {
	sim := newTestSimulator(uint256.NewInt(1))
	args := callArgs()
	bc := blockCtx(30_000_000)

	err := sim.sanitizeCall(&args, nil, &bc, nil, protocol.GasUsed{BlockExecution: 0}, math.MaxUint64/2)
	require.NoError(t, err)
	// remaining = 30M, cap = MaxUint64/2 → gas = 30M (remaining is less)
	assert.Equal(t, uint64(30_000_000), uint64(*args.Gas))
}

// TestSanitizeCallUserGasRespected verifies that user-specified gas is used when within limits.
func TestSanitizeCallUserGasRespected(t *testing.T) {
	sim := newTestSimulator(uint256.NewInt(1))
	args := callArgs()
	userGas := hexutil.Uint64(5_000_000)
	args.Gas = &userGas
	bc := blockCtx(30_000_000)

	err := sim.sanitizeCall(&args, nil, &bc, nil, protocol.GasUsed{BlockExecution: 0}, 50_000_000)
	require.NoError(t, err)
	assert.Equal(t, uint64(5_000_000), uint64(*args.Gas))
}

// TestSanitizeCallUserGasCappedByGlobalCap verifies that user-specified gas exceeding
// globalGasCap is capped down.
func TestSanitizeCallUserGasCappedByGlobalCap(t *testing.T) {
	sim := newTestSimulator(uint256.NewInt(1))
	args := callArgs()
	userGas := hexutil.Uint64(100_000_000)
	args.Gas = &userGas
	bc := blockCtx(200_000_000)

	err := sim.sanitizeCall(&args, nil, &bc, nil, protocol.GasUsed{BlockExecution: 0}, 50_000_000)
	require.NoError(t, err)
	assert.Equal(t, uint64(50_000_000), uint64(*args.Gas))
}

// TestSanitizeCallUserGasNoCap verifies that with no gas cap (MaxUint64/2), user gas is not capped.
func TestSanitizeCallUserGasNoCap(t *testing.T) {
	sim := newTestSimulator(uint256.NewInt(1))
	args := callArgs()
	userGas := hexutil.Uint64(100_000_000)
	args.Gas = &userGas
	bc := blockCtx(200_000_000)

	err := sim.sanitizeCall(&args, nil, &bc, nil, protocol.GasUsed{BlockExecution: 0}, math.MaxUint64/2)
	require.NoError(t, err)
	// No gas cap, so user gas is not capped
	assert.Equal(t, uint64(100_000_000), uint64(*args.Gas))
}

// TestSanitizeCallBlockGasLimitExceeded verifies that gas + gasUsed exceeding block gas limit is rejected.
func TestSanitizeCallBlockGasLimitExceeded(t *testing.T) {
	sim := newTestSimulator(uint256.NewInt(1))
	args := callArgs()
	userGas := hexutil.Uint64(20_000_001)
	args.Gas = &userGas
	bc := blockCtx(30_000_000)

	err := sim.sanitizeCall(&args, nil, &bc, nil, protocol.GasUsed{BlockExecution: 10_000_000}, 50_000_000)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "block gas limit reached")
	var customErr *rpc.CustomError
	require.ErrorAs(t, err, &customErr)
	assert.Equal(t, rpc.ErrCodeBlockGasLimitReached, customErr.Code)
}

// TestSanitizeCallBlockGasLimitBeforeGasCap checks that the block admits the gas the call asked
// for, not that gas lowered to the request's gas cap: a call that does not fit is rejected even
// when the cap would make it fit.
func TestSanitizeCallBlockGasLimitBeforeGasCap(t *testing.T) {
	sim := newTestSimulator(uint256.NewInt(1))
	bc := blockCtx(30_000_000)
	used := protocol.GasUsed{BlockExecution: 10_000_000}

	args := callArgs()
	tooMuch := hexutil.Uint64(20_000_001)
	args.Gas = &tooMuch
	err := sim.sanitizeCall(&args, nil, &bc, nil, used, 5_000_000)
	var customErr *rpc.CustomError
	require.ErrorAs(t, err, &customErr)
	assert.Equal(t, rpc.ErrCodeBlockGasLimitReached, customErr.Code)

	for _, gas := range []uint64{20_000_000, 5_000_001} {
		args = callArgs()
		fits := hexutil.Uint64(gas)
		args.Gas = &fits
		require.NoError(t, sim.sanitizeCall(&args, nil, &bc, nil, used, 5_000_000))
		assert.Equal(t, uint64(5_000_000), uint64(*args.Gas), "gas %d", gas)
	}
}

// TestSanitizeCallTxGasCap checks the EIP-7825 cap on the gas limit of a call: it applies with
// validation from Osaka until Amsterdam, to the gas the call asked for and to the default.
func TestSanitizeCallTxGasCap(t *testing.T) {
	const blockGasLimit = 30_000_000
	osaka := &chain.Config{ChainID: uint256.NewInt(1), OsakaTime: common.NewUint64(0)}
	prague := &chain.Config{ChainID: uint256.NewInt(1)}
	amsterdam := &chain.Config{ChainID: uint256.NewInt(1), OsakaTime: common.NewUint64(0), AmsterdamTime: common.NewUint64(0)}
	sanitize := func(config *chain.Config, validation bool, gas *hexutil.Uint64, used, gasCap uint64) (uint64, error) {
		sim := &simulator{chainConfig: config, validation: validation}
		args := callArgs()
		args.Gas = gas
		bc := blockCtx(blockGasLimit)
		if err := sim.sanitizeCall(&args, nil, &bc, nil, protocol.GasUsed{BlockExecution: used}, gasCap); err != nil {
			return 0, err
		}
		return uint64(*args.Gas), nil
	}
	atCap := hexutil.Uint64(params.MaxTxnGasLimit)
	aboveCap := hexutil.Uint64(params.MaxTxnGasLimit + 1)

	gas, err := sanitize(osaka, true, nil, 0, 50_000_000)
	require.NoError(t, err)
	assert.Equal(t, params.MaxTxnGasLimit, gas)

	gas, err = sanitize(osaka, true, nil, blockGasLimit-1_000_000, 50_000_000)
	require.NoError(t, err)
	assert.Equal(t, uint64(1_000_000), gas)

	gas, err = sanitize(osaka, true, &atCap, 0, 50_000_000)
	require.NoError(t, err)
	assert.Equal(t, params.MaxTxnGasLimit, gas)

	// The request's gas cap, also a used-up one, must not lower the gas below the cap before the check.
	for _, gasCap := range []uint64{0, 50_000_000, params.MaxTxnGasLimit} {
		_, err = sanitize(osaka, true, &aboveCap, 0, gasCap)
		var customErr *rpc.CustomError
		require.ErrorAs(t, err, &customErr)
		assert.Equal(t, rpc.ErrCodeInvalidParams, customErr.Code)
		assert.ErrorContains(t, err, protocol.ErrGasLimitTooHigh.Error())
	}

	gas, err = sanitize(osaka, false, nil, 0, 50_000_000)
	require.NoError(t, err)
	assert.Equal(t, uint64(blockGasLimit), gas)

	for _, tc := range []struct {
		config     *chain.Config
		validation bool
	}{{osaka, false}, {prague, true}, {amsterdam, true}} {
		gas, err = sanitize(tc.config, tc.validation, &aboveCap, 0, 50_000_000)
		require.NoError(t, err)
		assert.Equal(t, params.MaxTxnGasLimit+1, gas)
	}
}

// TestSanitizeCallBlockGasLimitExact verifies that gas + gasUsed exactly at block gas limit succeeds.
func TestSanitizeCallBlockGasLimitExact(t *testing.T) {
	sim := newTestSimulator(uint256.NewInt(1))
	args := callArgs()
	userGas := hexutil.Uint64(20_000_000)
	args.Gas = &userGas
	bc := blockCtx(30_000_000)

	err := sim.sanitizeCall(&args, nil, &bc, nil, protocol.GasUsed{BlockExecution: 10_000_000}, 50_000_000)
	require.NoError(t, err)
}

// TestSanitizeCallChainIDDefaultCopied verifies that the default chain ID is a copy,
// not a reference to the live chainConfig (preventing aliasing bugs).
func TestSanitizeCallChainIDDefaultCopied(t *testing.T) {
	originalID := uint256.NewInt(1)
	sim := newTestSimulator(originalID)
	args := callArgs()
	bc := blockCtx(30_000_000)

	err := sim.sanitizeCall(&args, nil, &bc, nil, protocol.GasUsed{BlockExecution: 0}, 50_000_000)
	require.NoError(t, err)
	require.NotNil(t, args.ChainID)
	// The returned chain ID should equal the original.
	assert.Equal(t, 0, (*uint256.Int)(args.ChainID).Cmp(originalID))
	// But it must be a different pointer — mutating args.ChainID must not affect chainConfig.
	(*uint256.Int)(args.ChainID).SetUint64(999)
	assert.Equal(t, uint64(1), originalID.Uint64(), "mutating args.ChainID must not affect chainConfig.ChainID")
}

// TestSanitizeCallChainIDMismatch verifies that a mismatched chain ID in args is rejected.
func TestSanitizeCallChainIDMismatch(t *testing.T) {
	sim := newTestSimulator(uint256.NewInt(1))
	args := callArgs()
	args.ChainID = (*hexutil.U256)(uint256.NewInt(999))
	bc := blockCtx(30_000_000)

	err := sim.sanitizeCall(&args, nil, &bc, nil, protocol.GasUsed{BlockExecution: 0}, 50_000_000)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "chainId does not match")
}

// TestSanitizeCallChainIDMatch verifies that a matching chain ID in args is accepted.
func TestSanitizeCallChainIDMatch(t *testing.T) {
	sim := newTestSimulator(uint256.NewInt(42))
	args := callArgs()
	args.ChainID = (*hexutil.U256)(uint256.NewInt(42))
	bc := blockCtx(30_000_000)

	err := sim.sanitizeCall(&args, nil, &bc, nil, protocol.GasUsed{BlockExecution: 0}, 50_000_000)
	require.NoError(t, err)
}

// TestSanitizeCallBaseFeeNil verifies that when baseFee is nil (pre-London),
// GasPrice is set if not provided.
func TestSanitizeCallBaseFeeNil(t *testing.T) {
	sim := newTestSimulator(uint256.NewInt(1))
	args := callArgs()
	bc := blockCtx(30_000_000)

	err := sim.sanitizeCall(&args, nil, &bc, nil, protocol.GasUsed{BlockExecution: 0}, 50_000_000)
	require.NoError(t, err)
	assert.NotNil(t, args.GasPrice, "GasPrice should be set when baseFee is nil")
	assert.Nil(t, args.MaxFeePerGas, "MaxFeePerGas should not be set when baseFee is nil")
}

// TestSanitizeCallBaseFeeSet verifies that when baseFee is provided (post-London),
// MaxFeePerGas and MaxPriorityFeePerGas are set if not provided.
func TestSanitizeCallBaseFeeSet(t *testing.T) {
	sim := newTestSimulator(uint256.NewInt(1))
	args := callArgs()
	bc := blockCtx(30_000_000)
	baseFee := uint256.NewInt(1_000_000_000) // 1 gwei

	err := sim.sanitizeCall(&args, nil, &bc, baseFee, protocol.GasUsed{BlockExecution: 0}, 50_000_000)
	require.NoError(t, err)
	assert.NotNil(t, args.MaxFeePerGas, "MaxFeePerGas should be set when baseFee is provided")
	assert.NotNil(t, args.MaxPriorityFeePerGas, "MaxPriorityFeePerGas should be set when baseFee is provided")
	assert.Nil(t, args.GasPrice, "GasPrice should not be set when baseFee is provided")
}

// TestSanitizeCallBaseFeeSetGasPrice verifies that a call with gasPrice keeps the
// dynamic fee fields unset after London, so it runs as a legacy call like in eth_call.
func TestSanitizeCallBaseFeeSetGasPrice(t *testing.T) {
	sim := newTestSimulator(uint256.NewInt(1))
	args := callArgs()
	gasPrice := hexutil.U256(*uint256.NewInt(2_000_000_000))
	args.GasPrice = &gasPrice
	bc := blockCtx(30_000_000)
	baseFee := uint256.NewInt(1_000_000_000)

	err := sim.sanitizeCall(&args, nil, &bc, baseFee, protocol.GasUsed{BlockExecution: 0}, 50_000_000)
	require.NoError(t, err)
	assert.Nil(t, args.MaxFeePerGas)
	assert.Nil(t, args.MaxPriorityFeePerGas)

	msg, err := args.ToMessage(50_000_000, baseFee)
	require.NoError(t, err)
	assert.Equal(t, uint256.NewInt(2_000_000_000), msg.FeeCap())
}

// TestSanitizeCallBlobGas verifies that MaxFeePerBlobGas is set when BlobVersionedHashes is provided.
func TestSanitizeCallBlobGas(t *testing.T) {
	sim := newTestSimulator(uint256.NewInt(1))
	args := callArgs()
	args.BlobVersionedHashes = []common.Hash{{1}}
	bc := blockCtx(30_000_000)

	err := sim.sanitizeCall(&args, nil, &bc, nil, protocol.GasUsed{BlockExecution: 0}, 50_000_000)
	require.NoError(t, err)
	assert.NotNil(t, args.MaxFeePerBlobGas, "MaxFeePerBlobGas should be set when BlobVersionedHashes is present")
}

// TestSanitizeCallBlobGasNotSetWithoutHashes verifies that MaxFeePerBlobGas is not auto-set
// when BlobVersionedHashes is nil.
func TestSanitizeCallBlobGasNotSetWithoutHashes(t *testing.T) {
	sim := newTestSimulator(uint256.NewInt(1))
	args := callArgs()
	bc := blockCtx(30_000_000)

	err := sim.sanitizeCall(&args, nil, &bc, nil, protocol.GasUsed{BlockExecution: 0}, 50_000_000)
	require.NoError(t, err)
	assert.Nil(t, args.MaxFeePerBlobGas, "MaxFeePerBlobGas should not be set without BlobVersionedHashes")
}

// TestSanitizeCallGasDefaultCappedAtEffectiveCapWhenNoGlobalCap tests that with no gas cap (MaxUint64/2)
// and a very large block gas limit, the gas is capped at MaxUint64/2.
func TestSanitizeCallGasDefaultCappedAtEffectiveCapWhenNoGlobalCap(t *testing.T) {
	sim := newTestSimulator(uint256.NewInt(1))
	args := callArgs()
	// Use a block gas limit larger than MaxUint64/2 to trigger the cap.
	hugeGasLimit := uint64(math.MaxUint64/2) + 1000
	bc := blockCtx(hugeGasLimit)

	err := sim.sanitizeCall(&args, nil, &bc, nil, protocol.GasUsed{BlockExecution: 0}, math.MaxUint64/2)
	require.NoError(t, err)
	// Gas should be capped to MaxUint64/2, not the full block remaining.
	assert.Equal(t, uint64(math.MaxUint64/2), uint64(*args.Gas))
}

// ─── txValidationError tests ─────────────────────────────────────────────────

func TestTxValidationErrorNil(t *testing.T) {
	assert.Nil(t, txValidationError(nil))
}

// TestTxValidationErrorBaseFeeTooLow verifies that txValidationError maps
// ErrFeeCapTooLow to ErrCodeBaseFeeTooLow (-38012) as required by the Ethereum
// execution API specification for eth_simulateV1.
//
// Regression guard: this mapping was previously incorrect (returned the generic
// -32602 "Invalid params" code) and was corrected to -38012. This test prevents
// silent regression if the mapping is accidentally reverted in a future refactor.
func TestTxValidationErrorBaseFeeTooLow(t *testing.T) {
	err := fmt.Errorf("%w: address 0x1, feeCap: 0 baseFee: 7", protocol.ErrFeeCapTooLow)

	result := txValidationError(err)

	var customErr *rpc.CustomError
	require.ErrorAs(t, result, &customErr)
	assert.Equal(t, rpc.ErrCodeBaseFeeTooLow, customErr.Code,
		"ErrFeeCapTooLow must map to ErrCodeBaseFeeTooLow (-38012), not ErrCodeInvalidParams (-32602)")
	assert.Equal(t, err.Error(), customErr.Message)
}

// ─── error helper tests ──────────────────────────────────────────────────────

func TestErrorHelpers(t *testing.T) {
	tests := []struct {
		name string
		fn   func(string) error
		code int
	}{
		{"invalidBlockNumber", invalidBlockNumberError, rpc.ErrCodeBlockNumberInvalid},
		{"invalidBlockTimestamp", invalidBlockTimestampError, rpc.ErrCodeBlockTimestampInvalid},
		{"blockGasLimitReached", blockGasLimitReachedError, rpc.ErrCodeBlockGasLimitReached},
		{"clientLimitExceeded", clientLimitExceededError, rpc.ErrCodeClientLimitExceeded},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.fn("test message")
			var customErr *rpc.CustomError
			require.ErrorAs(t, err, &customErr)
			assert.Equal(t, tc.code, customErr.Code)
			assert.Equal(t, "test message", customErr.Message)
		})
	}
}

// ─── repairLogs tests ────────────────────────────────────────────────────────

func TestRepairLogs(t *testing.T) {
	hash := common.HexToHash("0xdeadbeef")
	calls := []ethapi.CallResult{
		{Logs: []*types.Log{{}, {}}},
		{Logs: []*types.Log{{}}},
		{Logs: nil},
	}
	repairLogs(calls, hash)
	assert.Equal(t, hash, calls[0].Logs[0].BlockHash)
	assert.Equal(t, hash, calls[0].Logs[1].BlockHash)
	assert.Equal(t, hash, calls[1].Logs[0].BlockHash)
}

func TestRepairLogsEmpty(t *testing.T) {
	// Should not panic with empty input.
	repairLogs(nil, common.Hash{})
	repairLogs([]ethapi.CallResult{}, common.Hash{})
}

func TestSimulateV1EmptyBlockStateCallsIsInvalidParams(t *testing.T) {
	api := &APIImpl{}
	latest := rpc.LatestBlockNumber
	_, err := api.SimulateV1(context.Background(), SimulationRequest{}, new(rpc.BlockNumberOrHash{BlockNumber: &latest}))
	var rpcErr rpc.Error
	require.ErrorAs(t, err, &rpcErr)
	assert.Equal(t, rpc.ErrCodeInvalidParams, rpcErr.ErrorCode())
	assert.Equal(t, "empty input", err.Error())
}

// ─── newSimulator tests ──────────────────────────────────────────────────────

func TestNewSimulatorGasPool(t *testing.T) {
	req := &SimulationRequest{TraceTransfers: true, Validation: true, ReturnFullTransactions: true}
	header := &types.Header{Number: *uint256.NewInt(1)}
	cfg := &chain.Config{ChainID: uint256.NewInt(1)}

	sim := newSimulator(req, header, cfg, datadir.Dirs{}, nil, rawdbv3.TxNumsReader{}, nil, nil, 50_000_000, 1024, 0, false)
	assert.Equal(t, uint64(50_000_000), sim.gasBudget)
	assert.True(t, sim.traceTransfers)
	assert.True(t, sim.validation)
	assert.True(t, sim.fullTransactions)
}

func TestNewSimulatorZeroGasCap(t *testing.T) {
	req := &SimulationRequest{}
	header := &types.Header{Number: *uint256.NewInt(1)}
	cfg := &chain.Config{ChainID: uint256.NewInt(1)}

	sim := newSimulator(req, header, cfg, datadir.Dirs{}, nil, rawdbv3.TxNumsReader{}, nil, nil, 0, 1024, 0, false)
	assert.Equal(t, uint64(math.MaxUint64/2), sim.gasBudget)
}

// ─── SimulationRequest validation tests ──────────────────────────────────────

func TestSimulationRequestTypes(t *testing.T) {
	// Verify the SimulationRequest and related types are properly structured.
	req := SimulationRequest{
		BlockStateCalls:        []SimulatedBlock{{Calls: []ethapi.CallArgs{{}}}},
		TraceTransfers:         true,
		Validation:             false,
		ReturnFullTransactions: true,
	}
	assert.Len(t, req.BlockStateCalls, 1)
	assert.Len(t, req.BlockStateCalls[0].Calls, 1)
	assert.True(t, req.TraceTransfers)
	assert.True(t, req.ReturnFullTransactions)
}

func TestSimulateV1PopulatesMaxUsedGas(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)

	from := common.HexToAddress("0x71562b71999873db5b286df957af199ec94617f7")
	to := common.HexToAddress("0x0000000000000000000000000000000000000001")
	value := (*hexutil.U256)(uint256.NewInt(100))
	gas := hexutil.Uint64(100000)

	result, err := api.SimulateV1(context.Background(), SimulationRequest{
		BlockStateCalls: []SimulatedBlock{
			{
				Calls: []ethapi.CallArgs{
					{
						From:  &from,
						To:    &to,
						Value: value,
						Gas:   &gas,
					},
				},
			},
		},
		Validation: false,
	}, new(rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)))
	require.NoError(t, err)
	require.Len(t, result, 1)

	calls := result[0].Calls
	require.Len(t, calls, 1)

	call := calls[0]
	assert.Equal(t, uint64(types.ReceiptStatusSuccessful), uint64(call.Status))
	assert.Nil(t, call.Error)
	assert.NotZero(t, uint64(call.MaxUsedGas))
	assert.GreaterOrEqual(t, uint64(call.MaxUsedGas), uint64(call.GasUsed))
}

// The spec makes the block parameter optional: omitted or null, it is latest.
func TestSimulateV1BlockParameterIsOptional(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	server := rpc.NewServer(50, false, false, true, log.New(), 100)
	t.Cleanup(server.Stop)
	require.NoError(t, server.RegisterName("eth", api))
	client := rpc.DialInProc(server, log.New())
	t.Cleanup(client.Close)

	from := common.HexToAddress("0x71562b71999873db5b286df957af199ec94617f7")
	to := common.HexToAddress("0x0000000000000000000000000000000000000001")
	gas := hexutil.Uint64(100000)
	req := SimulationRequest{BlockStateCalls: []SimulatedBlock{{Calls: []ethapi.CallArgs{{From: &from, To: &to, Gas: &gas}}}}}

	simulatedNumber := func(t *testing.T, params ...any) string {
		t.Helper()
		var result []map[string]any
		require.NoError(t, client.CallContext(t.Context(), &result, "eth_simulateV1", params...))
		require.Len(t, result, 1)
		number, ok := result[0]["number"].(string)
		require.True(t, ok)
		return number
	}
	want := simulatedNumber(t, req, rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber))
	t.Run("omitted", func(t *testing.T) {
		assert.Equal(t, want, simulatedNumber(t, req))
	})
	t.Run("null", func(t *testing.T) {
		assert.Equal(t, want, simulatedNumber(t, req, nil))
	})
}

func TestSimulateV1IgnoresLoneBlobFeeCap(t *testing.T) {
	for _, validation := range []bool{false, true} {
		t.Run(fmt.Sprintf("validation %v", validation), func(t *testing.T) {
			m, _, bankAddr := fundedBankGenesis(t, chain.TestChainOsakaConfig)
			api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
			to := common.HexToAddress("0x3333333333333333333333333333333333333333")
			gas := hexutil.Uint64(21_000)
			feeCap := (*hexutil.U256)(uint256.NewInt(1_000_000_000))

			result, err := api.SimulateV1(context.Background(), SimulationRequest{
				BlockStateCalls: []SimulatedBlock{{Calls: []ethapi.CallArgs{{
					From:                 &bankAddr,
					To:                   &to,
					Gas:                  &gas,
					MaxFeePerGas:         feeCap,
					MaxPriorityFeePerGas: (*hexutil.U256)(uint256.NewInt(0)),
					MaxFeePerBlobGas:     (*hexutil.U256)(uint256.NewInt(0)),
				}}}},
				Validation: validation,
			}, new(rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)))
			require.NoError(t, err)
			require.Len(t, result, 1)
			require.Len(t, result[0].Calls, 1)
			require.Nil(t, result[0].Calls[0].Error)
			require.Equal(t, uint64(types.ReceiptStatusSuccessful), uint64(result[0].Calls[0].Status))
		})
	}
}

func TestSimulateV1RejectsBlobHashesWithAuthorizationList(t *testing.T) {
	m, _, bankAddr := fundedBankGenesis(t, chain.TestChainOsakaConfig)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	to := common.HexToAddress("0x3333333333333333333333333333333333333333")
	gas := hexutil.Uint64(100_000)
	authorizations := []types.JsonAuthorization{testJsonAuthorization(to)}
	blobHashes := []common.Hash{{0x01}}

	for _, tc := range []struct {
		name           string
		authorizations []types.JsonAuthorization
		blobHashes     []common.Hash
		wantErr        bool
	}{
		{name: "authorization list", authorizations: authorizations},
		{name: "blob hashes", blobHashes: blobHashes},
		{name: "both lists", authorizations: authorizations, blobHashes: blobHashes, wantErr: true},
		{name: "empty blob hashes and authorization list", authorizations: authorizations, blobHashes: []common.Hash{}, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result, err := api.SimulateV1(context.Background(), SimulationRequest{
				BlockStateCalls: []SimulatedBlock{{Calls: []ethapi.CallArgs{{
					From:                &bankAddr,
					To:                  &to,
					Gas:                 &gas,
					AuthorizationList:   tc.authorizations,
					BlobVersionedHashes: tc.blobHashes,
				}}}},
			}, new(rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)))
			if !tc.wantErr {
				require.NoError(t, err)
				require.Len(t, result, 1)
				require.Len(t, result[0].Calls, 1)
				require.Equal(t, uint64(types.ReceiptStatusSuccessful), uint64(result[0].Calls[0].Status))
				return
			}
			var rpcErr *rpc.CustomError
			require.ErrorAs(t, err, &rpcErr)
			assert.Equal(t, rpc.ErrCodeInvalidParams, rpcErr.Code)
			assert.Equal(t, "both blobVersionedHashes and authorizationList specified", rpcErr.Message)
		})
	}
}

// A base fee override must reach the BASEFEE opcode in non-validation mode too,
// where the call carries no gas price of its own.
func TestSimulateV1BaseFeeOverrideReachesEVM(t *testing.T) {
	m, _, bankAddr := fundedBankGenesis(t, chain.AllProtocolChanges)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)

	contractAddr := common.HexToAddress("0x00000000000000000000000000000000deadbeef")
	baseFeeCode := hexutil.Bytes(runtimeReturningOpcode(opBasefee))
	gas := hexutil.Uint64(100_000)

	result, err := api.SimulateV1(context.Background(), SimulationRequest{
		BlockStateCalls: []SimulatedBlock{{
			BlockOverrides: &ethapi.BlockOverrides{BaseFeePerGas: (*hexutil.U256)(uint256.NewInt(7))},
			StateOverrides: &ethapi.StateOverrides{
				accounts.InternAddress(contractAddr): {Code: &baseFeeCode},
			},
			Calls: []ethapi.CallArgs{{From: &bankAddr, To: &contractAddr, Gas: &gas}},
		}},
		Validation: false,
	}, new(rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)))
	require.NoError(t, err)
	require.Len(t, result, 1)

	calls := result[0].Calls
	require.Len(t, calls, 1)
	require.Equal(t, uint64(types.ReceiptStatusSuccessful), uint64(calls[0].Status))
	assert.Equal(t, "0x0000000000000000000000000000000000000000000000000000000000000007", calls[0].ReturnData)
}

// A non-validating call pays no fee, so an overridden base fee must not credit
// the burnt contract of a chain that has one (AuRa/Gnosis).
func TestSimulateV1BaseFeeOverrideDoesNotFundBurntContract(t *testing.T) {
	burntAddr := common.HexToAddress("0x00000000000000000000000000000000b0b0b0b0")
	chainConfig := chain.AllProtocolChanges.Copy()
	chainConfig.BurntContract = map[string]common.Address{"0": burntAddr}

	m, _, bankAddr := fundedBankGenesis(t, chainConfig)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)

	contractAddr := common.HexToAddress("0x00000000000000000000000000000000deadbeef")
	baseFeeCode := hexutil.Bytes(runtimeReturningOpcode(opBasefee))
	balanceCode := hexutil.Bytes(runtimeReturningOpcode(byte(vm.SELFBALANCE)))
	gas := hexutil.Uint64(100_000)

	result, err := api.SimulateV1(context.Background(), SimulationRequest{
		BlockStateCalls: []SimulatedBlock{{
			BlockOverrides: &ethapi.BlockOverrides{BaseFeePerGas: (*hexutil.U256)(uint256.NewInt(7))},
			StateOverrides: &ethapi.StateOverrides{
				accounts.InternAddress(contractAddr): {Code: &baseFeeCode},
				accounts.InternAddress(burntAddr):    {Code: &balanceCode},
			},
			Calls: []ethapi.CallArgs{
				{From: &bankAddr, To: &contractAddr, Gas: &gas},
				{From: &bankAddr, To: &burntAddr, Gas: &gas},
			},
		}},
		Validation: false,
	}, new(rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)))
	require.NoError(t, err)
	require.Len(t, result, 1)

	calls := result[0].Calls
	require.Len(t, calls, 2)
	require.Equal(t, uint64(types.ReceiptStatusSuccessful), uint64(calls[1].Status))
	assert.Equal(t, "0x0000000000000000000000000000000000000000000000000000000000000000", calls[1].ReturnData)
}

// Without validation a blob call with no blob fee cap pays no blob fee, with the default
// blob base fee and with an overridden one: an empty sender's balance stays 0.
// BLOBBASEFEE still reads the override.
func TestSimulateV1UnpricedBlobFeeWithoutValidation(t *testing.T) {
	m, _, bankAddr := fundedBankGenesis(t, chain.AllProtocolChanges)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)

	sender := common.HexToAddress("0x000000000000000000000000000000000000aaaa")
	to := common.HexToAddress("0x000000000000000000000000000000000000cccc")
	balanceProbe := common.HexToAddress("0x000000000000000000000000000000000000bbbb")
	balanceCode := hexutil.Bytes(append(append([]byte{byte(vm.PUSH20)}, sender[:]...), runtimeReturningOpcode(byte(vm.BALANCE))...))
	blobBaseFeeProbe := common.HexToAddress("0x000000000000000000000000000000000000dddd")
	blobBaseFeeCode := hexutil.Bytes(runtimeReturningOpcode(byte(vm.BLOBBASEFEE)))
	gas := hexutil.Uint64(100_000)

	tests := []struct {
		name        string
		blobBaseFee *uint256.Int
	}{
		{name: "default"},
		{name: "override 2", blobBaseFee: uint256.NewInt(2)},
		// The blob fee of one blob at 2^239 overflows 256 bits.
		{name: "override 2^239", blobBaseFee: new(uint256.Int).Lsh(uint256.NewInt(1), 239)},
	}
	for _, tt := range tests {
		blobBaseFee := tt.blobBaseFee
		t.Run(tt.name, func(t *testing.T) {
			result, err := api.SimulateV1(context.Background(), SimulationRequest{
				BlockStateCalls: []SimulatedBlock{{
					BlockOverrides: &ethapi.BlockOverrides{BlobBaseFee: (*hexutil.U256)(blobBaseFee)},
					StateOverrides: &ethapi.StateOverrides{
						accounts.InternAddress(balanceProbe):     {Code: &balanceCode},
						accounts.InternAddress(blobBaseFeeProbe): {Code: &blobBaseFeeCode},
					},
					Calls: []ethapi.CallArgs{
						{From: &sender, To: &to, Gas: &gas, BlobVersionedHashes: []common.Hash{{0x01}}},
						{From: &bankAddr, To: &balanceProbe, Gas: &gas},
						{From: &bankAddr, To: &blobBaseFeeProbe, Gas: &gas},
					},
				}},
			}, new(rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)))
			require.NoError(t, err)
			require.Len(t, result, 1)
			calls := result[0].Calls
			require.Len(t, calls, 3)
			for _, call := range calls {
				require.Nil(t, call.Error)
			}
			assert.Equal(t, fmt.Sprintf("0x%064x", 0), calls[1].ReturnData)
			if blobBaseFee != nil {
				assert.Equal(t, fmt.Sprintf("0x%064x", blobBaseFee.ToBig()), calls[2].ReturnData)
			}
		})
	}
}

// BLOBBASEFEE reads the EIP-4844 blob base fee with and without validation,
// unless the block overrides it.
func TestSimulateV1BlobBaseFee(t *testing.T) {
	m, _, bankAddr := fundedBankGenesis(t, chain.AllProtocolChanges)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)

	contractAddr := common.HexToAddress("0x00000000000000000000000000000000deadbeef")
	blobBaseFeeCode := hexutil.Bytes(runtimeReturningOpcode(opBlobbasefee))
	gas := hexutil.Uint64(100_000)
	feeCap := (*hexutil.U256)(uint256.NewInt(100_000_000_000))

	for _, tc := range []struct {
		name        string
		validation  bool
		blobBaseFee *hexutil.U256
		want        uint64
	}{
		{name: "no validation", want: 1},
		{name: "no validation with override", blobBaseFee: (*hexutil.U256)(uint256.NewInt(2)), want: 2},
		{name: "validation", validation: true, want: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result, err := api.SimulateV1(context.Background(), SimulationRequest{
				BlockStateCalls: []SimulatedBlock{{
					BlockOverrides: &ethapi.BlockOverrides{BlobBaseFee: tc.blobBaseFee},
					StateOverrides: &ethapi.StateOverrides{
						accounts.InternAddress(contractAddr): {Code: &blobBaseFeeCode},
					},
					Calls: []ethapi.CallArgs{{From: &bankAddr, To: &contractAddr, Gas: &gas, MaxFeePerGas: feeCap}},
				}},
				Validation: tc.validation,
			}, new(rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)))
			require.NoError(t, err)
			require.Len(t, result, 1)

			calls := result[0].Calls
			require.Len(t, calls, 1)
			require.Nil(t, calls[0].Error)
			assert.Equal(t, fmt.Sprintf("0x%064x", tc.want), calls[0].ReturnData)
		})
	}
}

// The system calls of a simulated block read the BLOBBASEFEE its calls read.
func TestSimulateV1BlobBaseFeeInSystemCall(t *testing.T) {
	m, _, bankAddr := fundedBankGenesis(t, chain.AllProtocolChanges)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)

	// The system address stores BLOBBASEFEE at slot 0; any other caller reads slot 0.
	code := hexutil.Bytes{byte(vm.CALLER), byte(vm.PUSH20)}
	systemAddress := params.SystemAddress.Value()
	code = append(code, systemAddress[:]...)
	code = append(code, byte(vm.EQ), byte(vm.PUSH1), 0x24, byte(vm.JUMPI), byte(vm.PUSH0))
	code = append(code, runtimeReturningOpcode(byte(vm.SLOAD))...)
	code = append(code, byte(vm.JUMPDEST), byte(vm.BLOBBASEFEE), byte(vm.PUSH0), byte(vm.SSTORE), byte(vm.STOP))
	beaconRoots := params.BeaconRootsAddress.Value()
	gas := hexutil.Uint64(100_000)

	for _, tc := range []struct {
		name        string
		blobBaseFee *hexutil.U256
		want        uint64
	}{
		{name: "no validation", want: 1},
		{name: "no validation with override", blobBaseFee: (*hexutil.U256)(uint256.NewInt(2)), want: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result, err := api.SimulateV1(context.Background(), SimulationRequest{
				BlockStateCalls: []SimulatedBlock{{
					BlockOverrides: &ethapi.BlockOverrides{BlobBaseFee: tc.blobBaseFee},
					StateOverrides: &ethapi.StateOverrides{accounts.InternAddress(beaconRoots): {Code: &code}},
					Calls:          []ethapi.CallArgs{{From: &bankAddr, To: &beaconRoots, Gas: &gas}},
				}},
			}, new(rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)))
			require.NoError(t, err)
			require.Len(t, result, 1)
			require.Len(t, result[0].Calls, 1)
			require.Nil(t, result[0].Calls[0].Error)
			assert.Equal(t, fmt.Sprintf("0x%064x", tc.want), result[0].Calls[0].ReturnData)
		})
	}
}

// Without validation a blob call with a non-zero blob fee cap pays the blob fee at the
// computed blob base fee.
func TestSimulateV1BlobFeeChargedWithoutValidation(t *testing.T) {
	m, _, bankAddr := fundedBankGenesis(t, chain.AllProtocolChanges)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)

	sender := common.HexToAddress("0x000000000000000000000000000000000000aaaa")
	to := common.HexToAddress("0x000000000000000000000000000000000000cccc")
	probe := common.HexToAddress("0x000000000000000000000000000000000000bbbb")
	probeBytes := hexutil.Bytes(append(append([]byte{byte(vm.PUSH20)}, sender[:]...), runtimeReturningOpcode(byte(vm.BALANCE))...))
	balance := (*hexutil.U256)(uint256.NewInt(1_000_000_000_000_000_000))
	gas := hexutil.Uint64(100_000)

	result, err := api.SimulateV1(context.Background(), SimulationRequest{
		BlockStateCalls: []SimulatedBlock{{
			StateOverrides: &ethapi.StateOverrides{
				accounts.InternAddress(sender): {Balance: &balance},
				accounts.InternAddress(probe):  {Code: &probeBytes},
			},
			Calls: []ethapi.CallArgs{
				{From: &sender, To: &to, Gas: &gas, MaxFeePerBlobGas: (*hexutil.U256)(uint256.NewInt(10)), BlobVersionedHashes: []common.Hash{{0x01}}},
				{From: &bankAddr, To: &probe, Gas: &gas},
			},
		}},
	}, new(rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)))
	require.NoError(t, err)
	require.Len(t, result, 1)
	calls := result[0].Calls
	require.Len(t, calls, 2)
	require.Nil(t, calls[0].Error)
	require.Nil(t, calls[1].Error)
	// One blob at the minimum blob base fee of 1; the gas price is 0.
	blobFee := params.GasPerBlob * 1
	assert.Equal(t, fmt.Sprintf("0x%064x", (*uint256.Int)(balance).Uint64()-blobFee), calls[1].ReturnData)
}

// On an AuRa chain from Prague the blob fee goes to the burnt contract. Without validation
// the burnt contract gets the blob fee the sender pays, and never a gas fee the sender does not pay.
func TestSimulateV1BlobFeeFundsBurntContractWithoutValidation(t *testing.T) {
	burntAddr := common.HexToAddress("0x00000000000000000000000000000000b0b0b0b0")
	chainConfig := chain.AllProtocolChanges.Copy()
	chainConfig.Aura = &chain.AuRaConfig{}
	chainConfig.BurntContract = map[string]common.Address{"0": burntAddr}

	m, _, bankAddr := fundedBankGenesis(t, chainConfig)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)

	sender := common.HexToAddress("0x000000000000000000000000000000000000aaaa")
	to := common.HexToAddress("0x000000000000000000000000000000000000cccc")
	balanceCode := hexutil.Bytes(runtimeReturningOpcode(byte(vm.SELFBALANCE)))
	balance := (*hexutil.U256)(uint256.NewInt(1_000_000_000_000_000_000))
	gas := hexutil.Uint64(100_000)
	// One blob at the minimum blob base fee of 1.
	blobFee := params.GasPerBlob * 1

	for _, tc := range []struct {
		name    string
		baseFee *hexutil.U256
		want    uint64
	}{
		{name: "default base fee", want: blobFee},
		// The base fee is not zero, but the call has a zero gas fee cap and pays no gas fee.
		{name: "base fee override", baseFee: (*hexutil.U256)(uint256.NewInt(7)), want: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result, err := api.SimulateV1(context.Background(), SimulationRequest{
				BlockStateCalls: []SimulatedBlock{{
					BlockOverrides: &ethapi.BlockOverrides{BaseFeePerGas: tc.baseFee},
					StateOverrides: &ethapi.StateOverrides{
						accounts.InternAddress(sender):    {Balance: &balance},
						accounts.InternAddress(burntAddr): {Code: &balanceCode},
					},
					Calls: []ethapi.CallArgs{
						{From: &sender, To: &to, Gas: &gas, MaxFeePerBlobGas: (*hexutil.U256)(uint256.NewInt(10)), BlobVersionedHashes: []common.Hash{{0x01}}},
						{From: &bankAddr, To: &burntAddr, Gas: &gas},
					},
				}},
			}, new(rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)))
			require.NoError(t, err)
			require.Len(t, result, 1)
			calls := result[0].Calls
			require.Len(t, calls, 2)
			require.Nil(t, calls[0].Error)
			require.Nil(t, calls[1].Error)
			assert.Equal(t, fmt.Sprintf("0x%064x", tc.want), calls[1].ReturnData)
		})
	}
}

func TestSimulateV1TraceTransfersWithEIP7708(t *testing.T) {
	m, _, bankAddr := fundedBankGenesis(t, chain.AllProtocolChanges)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)

	to := common.HexToAddress("0x00000000000000000000000000000000c0ffee01")
	value := (*hexutil.U256)(uint256.NewInt(1000))
	gas := hexutil.Uint64(300_000)

	result, err := api.SimulateV1(context.Background(), SimulationRequest{
		BlockStateCalls: []SimulatedBlock{{
			Calls: []ethapi.CallArgs{{From: &bankAddr, To: &to, Value: value, Gas: &gas}},
		}},
		TraceTransfers: true,
	}, new(rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)))
	require.NoError(t, err)
	require.Len(t, result, 1)

	calls := result[0].Calls
	require.Len(t, calls, 1)
	require.Equal(t, uint64(types.ReceiptStatusSuccessful), uint64(calls[0].Status))
	require.Len(t, calls[0].Logs, 1)
	assert.Equal(t, common.HexToAddress("0xfffffffffffffffffffffffffffffffffffffffe"), calls[0].Logs[0].Address)
}

// A log emitted by a system call belongs to no call: it must not be returned
// and must not take a log index, with or without traceTransfers.
func TestSimulateV1SystemCallLogs(t *testing.T) {
	logCode := hexutil.Bytes{byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.LOG0), byte(vm.STOP)}
	logger := common.HexToAddress("0x000000000000000000000000000000000000e000")
	gas := hexutil.Uint64(100_000)

	for _, systemContract := range []accounts.Address{
		params.BeaconRootsAddress,
		params.HistoryStorageAddress,
		params.WithdrawalRequestAddress,
		params.ConsolidationRequestAddress,
	} {
		for _, traceTransfers := range []bool{false, true} {
			t.Run(fmt.Sprintf("%x traceTransfers %v", systemContract.Value(), traceTransfers), func(t *testing.T) {
				m, _, bankAddr := fundedBankGenesis(t, chain.TestChainOsakaConfig)
				api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)

				result, err := api.SimulateV1(context.Background(), SimulationRequest{
					BlockStateCalls: []SimulatedBlock{
						{StateOverrides: &ethapi.StateOverrides{
							systemContract:                 {Code: &logCode},
							accounts.InternAddress(logger): {Code: &logCode},
						}},
						{Calls: []ethapi.CallArgs{{From: &bankAddr, To: &logger, Gas: &gas}}},
					},
					TraceTransfers: traceTransfers,
				}, new(rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)))
				require.NoError(t, err)
				require.Len(t, result, 2)

				calls := result[1].Calls
				require.Len(t, calls, 1)
				require.Equal(t, uint64(types.ReceiptStatusSuccessful), uint64(calls[0].Status))
				require.Len(t, calls[0].Logs, 1)
				assert.Equal(t, logger, calls[0].Logs[0].Address)
				assert.Equal(t, hexutil.Uint(0), calls[0].Logs[0].Index)
			})
		}
	}
}

func TestSimulateV1WithdrawalsOverrideCreditsBalance(t *testing.T) {
	m, _, bankAddr := fundedBankGenesis(t, chain.AllProtocolChanges)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)

	recipient := common.HexToAddress("0x00000000000000000000000000000000c0ffee02")
	balanceCode := hexutil.Bytes(runtimeReturningOpcode(byte(vm.SELFBALANCE)))
	gas := hexutil.Uint64(100_000)

	result, err := api.SimulateV1(context.Background(), SimulationRequest{
		BlockStateCalls: []SimulatedBlock{
			{
				BlockOverrides: &ethapi.BlockOverrides{
					Withdrawals: &types.Withdrawals{{Index: 0, Validator: 1, Address: recipient, Amount: 7}},
				},
				StateOverrides: &ethapi.StateOverrides{
					accounts.InternAddress(recipient): {Code: &balanceCode},
				},
			},
			{Calls: []ethapi.CallArgs{{From: &bankAddr, To: &recipient, Gas: &gas}}},
		},
	}, new(rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)))
	require.NoError(t, err)
	require.Len(t, result, 2)

	calls := result[1].Calls
	require.Len(t, calls, 1)
	require.Equal(t, uint64(types.ReceiptStatusSuccessful), uint64(calls[0].Status))
	assert.Equal(t, "0x00000000000000000000000000000000000000000000000000000001a13b8600", calls[0].ReturnData)
}

func TestSimulateV1MaxNonceSender(t *testing.T) {
	for _, validation := range []bool{false, true} {
		t.Run(fmt.Sprintf("validation=%v", validation), func(t *testing.T) {
			m, _, bankAddr := fundedBankGenesis(t, chain.AllProtocolChanges)
			api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)

			to := common.HexToAddress("0x00000000000000000000000000000000c0ffee03")
			maxNonce := hexutil.Uint64(math.MaxUint64)
			gas := hexutil.Uint64(100_000)

			_, err := api.SimulateV1(context.Background(), SimulationRequest{
				BlockStateCalls: []SimulatedBlock{{
					StateOverrides: &ethapi.StateOverrides{
						accounts.InternAddress(bankAddr): {Nonce: &maxNonce},
					},
					Calls: []ethapi.CallArgs{{From: &bankAddr, To: &to, Gas: &gas}},
				}},
				Validation: validation,
			}, new(rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)))
			var customErr *rpc.CustomError
			require.ErrorAs(t, err, &customErr)
			assert.Equal(t, rpc.ErrCodeInternalError, customErr.Code)
			assert.ErrorContains(t, err, protocol.ErrNonceMax.Error())
		})
	}
}

func TestSimulateV1ClientDecodesMaxUsedGas(t *testing.T) {
	server := rpc.NewServer(50, false, false, true, log.New(), 100)
	require.NoError(t, server.RegisterName("eth", simulateV1TestService{}))

	client := rpc.DialInProc(server, log.New())
	t.Cleanup(client.Close)

	var result []simulateV1ClientBlockResult
	err := client.CallContext(context.Background(), &result, "eth_simulateV1", SimulationRequest{}, rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber))
	require.NoError(t, err)
	require.Len(t, result, 1)
	require.Len(t, result[0].Calls, 1)

	call := result[0].Calls[0]
	assert.Equal(t, uint64(0x5208), uint64(call.GasUsed))
	assert.Equal(t, uint64(0x5300), uint64(call.MaxUsedGas))
	assert.GreaterOrEqual(t, uint64(call.MaxUsedGas), uint64(call.GasUsed))
}

// ─── simulatedCanonicalReader tests ──────────────────────────────────────────

func TestSimulatedCanonicalReaderIsCanonical(t *testing.T) {
	reader := &simulatedCanonicalReader{}
	ok, err := reader.IsCanonical(context.TODO(), nil, common.Hash{}, 0)
	require.NoError(t, err)
	assert.True(t, ok)
}

func TestSimulatedCanonicalReaderBadHeaderNumber(t *testing.T) {
	reader := &simulatedCanonicalReader{}
	blockHeight, err := reader.BadHeaderNumber(context.TODO(), nil, common.Hash{})
	assert.Nil(t, blockHeight)
	require.Error(t, err)
}

func TestValidateSimulationRequest(t *testing.T) {
	for _, tc := range []struct {
		name      string
		blocks    []SimulatedBlock
		wantCode  int
		wantError string
	}{
		{
			name:      "too many blocks in request",
			blocks:    make([]SimulatedBlock, maxSimulateBlocks+1),
			wantCode:  rpc.ErrCodeClientLimitExceeded,
			wantError: fmt.Sprintf("too many blocks in request: %d > %d", maxSimulateBlocks+1, maxSimulateBlocks),
		},
		{
			name: "too many calls in block",
			blocks: []SimulatedBlock{
				{Calls: make([]ethapi.CallArgs, maxSimulateCallsPerBlock+1)},
			},
			wantCode:  rpc.ErrCodeClientLimitExceeded,
			wantError: fmt.Sprintf("too many calls in block: %d > %d", maxSimulateCallsPerBlock+1, maxSimulateCallsPerBlock),
		},
		{
			name: "too many calls in request",
			blocks: []SimulatedBlock{
				{Calls: make([]ethapi.CallArgs, maxSimulateCallsPerBlock)},
				{Calls: make([]ethapi.CallArgs, maxSimulateCallsPerBlock)},
				{Calls: make([]ethapi.CallArgs, 1)},
			},
			wantCode:  rpc.ErrCodeClientLimitExceeded,
			wantError: fmt.Sprintf("too many calls: %d > %d", maxSimulateTotalCalls+1, maxSimulateTotalCalls),
		},
		{
			name: "null withdrawal",
			blocks: []SimulatedBlock{
				{BlockOverrides: &ethapi.BlockOverrides{Withdrawals: &types.Withdrawals{nil}}},
			},
			wantCode:  rpc.ErrCodeInvalidParams,
			wantError: "withdrawal 0 of block 0 is null",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := validateSimulationRequest(tc.blocks)
			if err == nil {
				t.Fatal("expected error")
			}

			var customErr *rpc.CustomError
			if !errors.As(err, &customErr) {
				t.Fatalf("expected rpc.CustomError, got %T", err)
			}
			if customErr.Code != tc.wantCode {
				t.Fatalf("unexpected error code: want %d, got %d", tc.wantCode, customErr.Code)
			}
			if customErr.Message != tc.wantError {
				t.Fatalf("unexpected error message: want %q, got %q", tc.wantError, customErr.Message)
			}
		})
	}
}

// ─── computeSimulatedStateRoot tests ─────────────────────────────

// observedFrozenBlocks answers the frozen-blocks sentinel and nothing else: the embedded
// interface is nil, so any further reader call panics the test.
type observedFrozenBlocks struct {
	dbservices.FullBlockReader
	frozen   uint64
	observed bool
}

func (r observedFrozenBlocks) FrozenBlocksObserved() (uint64, bool) { return r.frozen, r.observed }

func TestComputeSimulatedStateRootWithoutCommitmentHistory(t *testing.T) {
	for _, tc := range []struct {
		name     string
		frozen   uint64
		observed bool
	}{
		{name: "blocks are frozen", frozen: 1000, observed: true},
		{name: "frozen count not observed yet", frozen: 0, observed: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("state-history commitment was computed on a frozen chain: %v", r)
				}
			}()
			sim := &simulator{blockReader: observedFrozenBlocks{frozen: tc.frozen, observed: tc.observed}}
			block := types.NewBlockWithHeader(&types.Header{Number: *uint256.NewInt(1)}, nil)

			err := sim.computeSimulatedStateRoot(context.Background(), nil, nil, &SimulatedBlock{}, block, 0, 0, nil, nil, false)

			require.NoError(t, err)
			require.Equal(t, common.Hash{}, block.Root())
		})
	}
}

func TestSimulatedChainReaderHeaderLookup(t *testing.T) {
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	tx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	stored := &types.Header{Number: *uint256.NewInt(1), Time: 10}
	require.NoError(t, rawdb.WriteHeader(tx, stored))
	simulated := types.CopyHeader(stored)
	simulated.Time = 20
	reader := &simulatedChainReader{
		Reader:  consensuschain.NewReader(chain.AllProtocolChanges, tx, nil, log.New()),
		headers: []*types.Header{simulated},
	}
	requireHeader := func(t *testing.T, want, got *types.Header) {
		t.Helper()
		if want == nil {
			require.Nil(t, got)
		} else {
			require.NotNil(t, got)
			require.Equal(t, want.Hash(), got.Hash())
		}
	}
	for _, tc := range []struct {
		name       string
		hash       common.Hash
		number     uint64
		want       *types.Header
		wantByHash *types.Header
	}{
		{name: "simulated", hash: simulated.Hash(), number: 1, want: simulated, wantByHash: simulated},
		{name: "stored", hash: stored.Hash(), number: 1, want: stored, wantByHash: stored},
		{name: "wrong hash", hash: common.Hash{1}, number: 1},
		{name: "wrong number", hash: simulated.Hash(), number: 2, wantByHash: simulated},
	} {
		t.Run(tc.name, func(t *testing.T) {
			requireHeader(t, tc.want, reader.GetHeader(tc.hash, tc.number))
			requireHeader(t, tc.wantByHash, reader.GetHeaderByHash(tc.hash))
		})
	}

	// By number, a simulated block wins over the canonical block at its number.
	parent := &types.Header{Time: 5}
	require.NoError(t, rawdb.WriteHeader(tx, parent))
	require.NoError(t, rawdb.WriteCanonicalHash(tx, parent.Hash(), 0))
	require.NoError(t, rawdb.WriteCanonicalHash(tx, stored.Hash(), 1))
	requireHeader(t, simulated, reader.GetHeaderByNumber(1))
	requireHeader(t, parent, reader.GetHeaderByNumber(0))
}

func TestSimulateV1BalancerActivationAcrossBlocks(t *testing.T) {
	target := common.HexToAddress("0xc0de")
	cfg := chain.AllProtocolChanges.Copy()
	cfg.BalancerTime = common.NewUint64(30)
	cfg.BalancerRewriteBytecode = map[common.Address]hexutil.Bytes{target: returningByte(2)}
	m, bank := contractGenesis(t, cfg, target, types.GenesisAccount{Code: returningByte(1), Balance: new(big.Int)})
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	call := ethapi.CallArgs{From: &bank, To: &target}
	result, err := api.SimulateV1(t.Context(), SimulationRequest{
		BlockStateCalls: []SimulatedBlock{
			{BlockOverrides: &ethapi.BlockOverrides{Time: newUint64(20)}, Calls: []ethapi.CallArgs{call}},
			{BlockOverrides: &ethapi.BlockOverrides{Time: newUint64(30)}, Calls: []ethapi.CallArgs{call}},
			{BlockOverrides: &ethapi.BlockOverrides{Time: newUint64(40)}, Calls: []ethapi.CallArgs{call}},
		},
	}, new(rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)))
	require.NoError(t, err)
	require.Len(t, result, 3)
	for i, want := range []int{1, 2, 2} {
		require.Len(t, result[i].Calls, 1)
		require.EqualValues(t, types.ReceiptStatusSuccessful, result[i].Calls[0].Status)
		require.Equal(t, fmt.Sprintf("0x%064x", want), result[i].Calls[0].ReturnData)
	}
}

// TestSimulateV1AuRa simulates two empty blocks on the genesis of the two AuRa chains, with requests running at the
// same time. None of them may change the finality state of the engine or store AuRa epoch data.
func TestSimulateV1AuRa(t *testing.T) {
	for name, tc := range map[string]struct {
		genesis  *types.Genesis
		gasLimit *hexutil.Uint64
		root     common.Hash
	}{
		// The gas limit contract of Chiado sets 12,500,000 gas from block 1 on.
		"chiado": {chainspec.ChiadoGenesisBlock(), new(hexutil.Uint64(12_500_000)), common.HexToHash("0xa59f6ea19d9ee6d7e79bcb286e6d8838b47b48351b37960e24c0a72d41fa1629")},
		"gnosis": {chainspec.GnosisGenesisBlock(), nil, common.HexToHash("0x40cf4430ecaa733787d1a65154a3b9efb560c95d9e324a23b97f0609b539133b")},
	} {
		t.Run(name, func(t *testing.T) {
			consensusDB := mdbxtest.NewTestDB(t, dbcfg.ConsensusDB)
			engine, err := aura.NewAuRa(tc.genesis.Config.Aura, consensusDB)
			require.NoError(t, err)
			m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(tc.genesis), execmoduletester.WithEngine(merge.New(engine)))
			api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
			results := make([]SimulationResult, 4)
			var g errgroup.Group
			for i := range results {
				g.Go(func() (err error) {
					results[i], err = api.SimulateV1(t.Context(), SimulationRequest{BlockStateCalls: []SimulatedBlock{
						{BlockOverrides: &ethapi.BlockOverrides{GasLimit: tc.gasLimit}},
						{BlockOverrides: &ethapi.BlockOverrides{GasLimit: tc.gasLimit}},
					}}, new(rpc.BlockNumberOrHashWithNumber(0)))
					return err
				})
			}
			require.NoError(t, g.Wait())
			for _, result := range results {
				require.Len(t, result, 2)
				require.Equal(t, tc.root, result[0].StateRoot)
				require.Equal(t, *result[0].Hash, result[1].ParentHash)
				require.Equal(t, results[0], result)
			}
			require.Equal(t, aura.NewEpochManager(), engine.EpochManager)
			require.NoError(t, consensusDB.View(t.Context(), func(tx kv.Tx) error {
				for _, table := range []string{kv.Epoch, kv.PendingEpoch} {
					n, err := tx.Count(table)
					require.NoError(t, err)
					require.Zero(t, n, table)
				}
				return nil
			}))
		})
	}
}

// TestSimulateV1AuRaWithoutEpochData simulates on a block after genesis with the engine that executed the blocks and
// with one whose AuRa store is empty, as on a node that took the AuRa blocks from snapshots: both give the same roots.
func TestSimulateV1AuRaWithoutEpochData(t *testing.T) {
	genesis := chainspec.GnosisGenesisBlock()
	genesisBlock, _, err := genesiswrite.GenesisToBlock(genesis)
	require.NoError(t, err)
	newEngine := func() *aura.AuRa {
		engine, err := aura.NewAuRa(genesis.Config.Aura, mdbxtest.NewTestDB(t, dbcfg.ConsensusDB))
		require.NoError(t, err)
		return engine
	}
	engine := newEngine()
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(genesis), execmoduletester.WithEngine(merge.New(engine)))
	header := builder.MakeEmptyHeader(genesisBlock.Header(), genesis.Config, genesisBlock.Time()+5, nil)
	header.UncleHash, header.TxHash, header.ReceiptHash = empty.UncleHash, empty.RootHash, empty.RootHash
	header.Difficulty = engine.CalcDifficulty(nil, header.Time, 0, genesisBlock.Difficulty(), 0, genesisBlock.Hash(), genesisBlock.UncleHash(), genesisBlock.Header().AuRaStep)
	block := types.NewBlockWithHeader(header, nil)
	require.NoError(t, m.InsertChain(&blockgen.ChainPack{Headers: []*types.Header{header}, Blocks: types.Blocks{block}, Receipts: make([]types.Receipts, 1), TopBlock: block}))

	simulate := func(engine *aura.AuRa) (SimulationResult, error) {
		base := newBaseApiForTest(m)
		base._engine = merge.New(engine)
		return newEthApiForTest(base, m.DB, nil, nil).SimulateV1(t.Context(), SimulationRequest{BlockStateCalls: []SimulatedBlock{{}, {}}}, new(rpc.BlockNumberOrHashWithNumber(1)))
	}
	result, err := simulate(engine)
	require.NoError(t, err)
	require.Len(t, result, 2)
	snapshot, err := simulate(newEngine())
	require.NoError(t, err)
	require.Equal(t, result, snapshot)
}

// TestSimulateV1AuRaValidatorContract finalizes a validator set change in block 2, so block 3 starts with
// finalizeChange, which here writes a storage slot. One request over blocks 1 to 3 must give the roots of the imported
// blocks, also on a node without epoch data, before and after trace_block(1) stores the genesis epoch, which alone does
// not cover the change.
func TestSimulateV1AuRaValidatorContract(t *testing.T) {
	genesis := chainspec.GnosisGenesisBlock()
	genesis.Config = genesis.Config.Copy()
	auraCfg := *genesis.Config.Aura
	validators := *auraCfg.Validators
	contract, validator := common.Address{0xaa}, common.Address(validators.Multi[0].List[0])
	validators.Multi = map[uint64]*chain.ValidatorSetJson{0: auraCfg.Validators.Multi[0], 2: {SafeContract: &contract}}
	auraCfg.Validators = &validators
	genesis.Config.Aura = &auraCfg
	// b := calldata[0]; sstore(b + number, b == 0x75); return abi.encode([validator])
	code := hexutil.MustDecode("0x6000356000" + "1a" + "80607514" + "90430155" + "6020600052" + "6001602052" + "73" + validator.Hex()[2:] + "604052" + "60606000f3")
	genesis.Alloc[contract] = types.GenesisAccount{Code: code, Balance: new(big.Int)}

	genesisBlock, _, err := genesiswrite.GenesisToBlock(genesis)
	require.NoError(t, err)
	newEngine := func() *aura.AuRa {
		engine, err := aura.NewAuRa(genesis.Config.Aura, mdbxtest.NewTestDB(t, dbcfg.ConsensusDB))
		require.NoError(t, err)
		return engine
	}
	engine := newEngine()
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(genesis), execmoduletester.WithEngine(merge.New(engine)))
	simulate := func(engine *aura.AuRa, base uint64, blocks int) (SimulationResult, error) {
		api := newBaseApiForTest(m)
		api._engine = merge.New(engine)
		calls := make([]SimulatedBlock, blocks)
		for i := range calls {
			calls[i].BlockOverrides = &ethapi.BlockOverrides{FeeRecipient: &validator}
		}
		return newEthApiForTest(api, m.DB, nil, nil).SimulateV1(t.Context(), SimulationRequest{BlockStateCalls: calls}, new(rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(base))))
	}
	parent := genesisBlock.Header()
	var roots []common.Hash
	for range 3 {
		header := builder.MakeEmptyHeader(parent, genesis.Config, parent.Time+5, nil)
		header.Coinbase = validator
		result, err := simulate(engine, parent.Number.Uint64(), 1)
		require.NoError(t, err)
		header.Root = result[0].StateRoot
		header.UncleHash, header.TxHash, header.ReceiptHash = empty.UncleHash, empty.RootHash, empty.RootHash
		header.Difficulty = engine.CalcDifficulty(nil, header.Time, 0, parent.Difficulty, 0, parent.Hash(), parent.UncleHash, parent.AuRaStep)
		block := types.NewBlockWithHeader(header, nil)
		require.NoError(t, m.InsertChain(&blockgen.ChainPack{Headers: []*types.Header{header}, Blocks: types.Blocks{block}, Receipts: make([]types.Receipts, 1), TopBlock: block}))
		parent = header
		roots = append(roots, header.Root)
	}

	snapshotNode := newEngine()
	for _, engine := range []*aura.AuRa{engine, snapshotNode} {
		result, err := simulate(engine, 0, 3)
		require.NoError(t, err)
		require.Equal(t, roots, []common.Hash{result[0].StateRoot, result[1].StateRoot, result[2].StateRoot})
	}

	for _, engine := range []*aura.AuRa{engine, snapshotNode} {
		result, err := simulate(engine, 2, 1)
		require.NoError(t, err)
		require.Equal(t, roots[2], result[0].StateRoot)
	}

	base := newBaseApiForTest(m)
	base._engine = merge.New(snapshotNode)
	_, err = NewTraceAPI(base, m.DB, &rpccfg.TraceApiConfig{}).Block(t.Context(), 1, nil)
	require.NoError(t, err)
	result, err := simulate(snapshotNode, 2, 1)
	require.NoError(t, err)
	require.Equal(t, roots[2], result[0].StateRoot)
}

// TestSimulateV1AuRaValidatorSetChange finalizes a validator set change signalled in the third simulated block, so
// the engine has to read the simulated blocks before the parent. Gnosis has one validator until block 1300, where the
// validator contract takes over; here that is block 3.
func TestSimulateV1AuRaValidatorSetChange(t *testing.T) {
	genesis := chainspec.GnosisGenesisBlock()
	genesis.Config = genesis.Config.Copy()
	auraCfg := *genesis.Config.Aura
	validators := *auraCfg.Validators
	validators.Multi = map[uint64]*chain.ValidatorSetJson{0: auraCfg.Validators.Multi[0], 3: auraCfg.Validators.Multi[1300]}
	auraCfg.Validators = &validators
	genesis.Config.Aura = &auraCfg
	engine, err := aura.NewAuRa(genesis.Config.Aura, mdbxtest.NewTestDB(t, dbcfg.ConsensusDB))
	require.NoError(t, err)
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(genesis), execmoduletester.WithEngine(merge.New(engine)))
	validator := common.Address(validators.Multi[0].List[0])
	blocks := make([]SimulatedBlock, 3)
	for i := range blocks {
		blocks[i].BlockOverrides = &ethapi.BlockOverrides{FeeRecipient: &validator}
	}
	result, err := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil).SimulateV1(t.Context(), SimulationRequest{BlockStateCalls: blocks}, new(rpc.BlockNumberOrHashWithNumber(0)))
	require.NoError(t, err)
	require.Len(t, result, 3)
}

func TestSimulateV1HistoricalRootsFollowSimulatedChain(t *testing.T) {
	generate := func(t *testing.T, m *execmoduletester.ExecModuleTester, key *ecdsa.PrivateKey, recipients []*common.Address) *blockgen.ChainPack {
		t.Helper()
		signer := types.LatestSignerForChainID(m.ChainConfig.ChainID)
		chainPack, err := m.GenerateChain(len(recipients), func(i int, b *blockgen.BlockGen) {
			if recipients[i] == nil {
				return
			}
			txn, err := types.SignTx(&types.DynamicFeeTransaction{
				CommonTx: types.CommonTx{Nonce: b.TxNonce(m.Address), To: recipients[i], Value: *uint256.NewInt(7), GasLimit: 21_000},
				ChainID:  *uint256.MustFromBig(m.ChainConfig.ChainID.ToBig()),
				FeeCap:   *uint256.NewInt(1_000_000_000_000),
			}, *signer, key)
			require.NoError(t, err)
			b.AddTx(txn)
		})
		require.NoError(t, err)
		return chainPack
	}
	canonical := common.HexToAddress("0x00000000000000000000000000000000c0ffee01")
	simulated := common.HexToAddress("0x00000000000000000000000000000000c0ffee02")

	m, key, bankAddr := fundedBankGenesis(t, chain.TestChainOsakaConfig)
	require.NoError(t, m.InsertChain(generate(t, m, key, []*common.Address{&canonical, &canonical, &canonical, &canonical})))

	oracle, oracleKey, _ := fundedBankGenesis(t, chain.TestChainOsakaConfig)
	wants := generate(t, oracle, oracleKey, []*common.Address{&canonical, &simulated, nil, &simulated}).Blocks[1:]

	blocks := make([]SimulatedBlock, 0, len(wants))
	for _, want := range wants {
		header := want.Header()
		gasLimit := hexutil.Uint64(header.GasLimit)
		calls := make([]ethapi.CallArgs, 0, len(want.Transactions()))
		for _, txn := range want.Transactions() {
			gas := hexutil.Uint64(txn.GetGasLimit())
			nonce := hexutil.Uint64(txn.GetNonce())
			calls = append(calls, ethapi.CallArgs{
				From:                 &bankAddr,
				To:                   txn.GetTo(),
				Gas:                  &gas,
				Nonce:                &nonce,
				MaxFeePerGas:         (*hexutil.U256)(txn.GetFeeCap()),
				MaxPriorityFeePerGas: (*hexutil.U256)(txn.GetTipCap()),
				Value:                (*hexutil.U256)(txn.GetValue()),
			})
		}
		blocks = append(blocks, SimulatedBlock{
			BlockOverrides: &ethapi.BlockOverrides{
				Time:         (*hexutil.Uint64)(&header.Time),
				GasLimit:     &gasLimit,
				FeeRecipient: &header.Coinbase,
				PrevRandao:   &header.MixDigest,
			},
			Calls: calls,
		})
	}

	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	result, err := api.SimulateV1(context.Background(), SimulationRequest{BlockStateCalls: blocks, Validation: true}, new(rpc.BlockNumberOrHashWithNumber(1)))
	require.NoError(t, err)
	require.Len(t, result, len(wants))
	for i, want := range wants {
		require.Equal(t, want.Root(), result[i].StateRoot, "block %d", want.NumberU64())
	}
}

// ─── helpers ─────────────────────────────────────────────────────────────────

func newUint64(n uint64) *hexutil.Uint64 {
	u := hexutil.Uint64(n)
	return &u
}

func newBig(n uint64) *hexutil.U256 {
	return (*hexutil.U256)(uint256.NewInt(n))
}

// ─── EIP-8037 two-dimensional block gas ─────────────────────────────────────

// amsterdamSimulator returns a simulator on a chain with Amsterdam active.
func amsterdamSimulator() *simulator {
	return &simulator{chainConfig: chain.AllProtocolChanges}
}

// TestSanitizeCallEIP8037Inclusion covers what the pre-Amsterdam gate tests
// cannot: the state dimension, and only the execution side being capped at
// MaxTxnGasLimit (TestSanitizeCallBlockGasLimitExceeded is the uncapped side).
func TestSanitizeCallEIP8037Inclusion(t *testing.T) {
	overCap := params.MaxTxnGasLimit + 5_000_000

	tests := []struct {
		name       string
		validation bool
		gasLimit   uint64
		gasUsed    protocol.GasUsed
		gas        uint64
		gasCap     uint64
		wantErr    bool
	}{
		{"state exceeded by one", false, 30_000_000, protocol.GasUsed{BlockState: 28_000_000}, 2_000_001, math.MaxUint64 / 2, true},
		// The gas cap lowers the gas only after the block has admitted what the call asked for.
		{"state exceeded by one, gas cap below block gas", false, 30_000_000, protocol.GasUsed{BlockState: 28_000_000}, 2_000_001, 1_000_000, true},
		{"over tx cap, execution side capped", true, 60_000_000, protocol.GasUsed{BlockExecution: 40_000_000}, overCap, math.MaxUint64 / 2, false},
		// Without validation the execution gas is not capped, so the whole gas must fit.
		{"over tx cap, validation off", false, 60_000_000, protocol.GasUsed{BlockExecution: 40_000_000}, overCap, math.MaxUint64 / 2, true},
		{"over tx cap, validation off, gas cap below block gas", false, 60_000_000, protocol.GasUsed{BlockExecution: 40_000_000}, overCap, 1_000_000, true},
		// Execution already past the limit must leave nothing, not wrap around.
		{"execution overshoot leaves nothing", false, 30_000_000, protocol.GasUsed{BlockExecution: 31_000_000}, 1, math.MaxUint64 / 2, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			args := callArgs()
			gas := hexutil.Uint64(tc.gas)
			args.Gas = &gas
			bc := blockCtx(tc.gasLimit)

			sim := amsterdamSimulator()
			sim.validation = tc.validation
			err := sim.sanitizeCall(&args, nil, &bc, nil, tc.gasUsed, tc.gasCap)
			if !tc.wantErr {
				require.NoError(t, err)
				return
			}
			var customErr *rpc.CustomError
			require.ErrorAs(t, err, &customErr)
			assert.Equal(t, rpc.ErrCodeBlockGasLimitReached, customErr.Code)
		})
	}
}

// The default gas limit is blockGasLimit - soFarUsedGasInBlock, and after
// Amsterdam the gas used so far is the larger dimension, here state.
func TestSanitizeCallDefaultGasBoundedByState(t *testing.T) {
	args := callArgs()
	bc := blockCtx(30_000_000)
	gasUsed := protocol.GasUsed{BlockExecution: 5_000_000, BlockState: 28_000_000}

	require.NoError(t, amsterdamSimulator().sanitizeCall(&args, nil, &bc, nil, gasUsed, math.MaxUint64/2))
	assert.Equal(t, uint64(2_000_000), uint64(*args.Gas))
}

// With validation the execution side of a call is capped at MaxTxnGasLimit, so the
// default gas is the remaining state gas while a full cap of execution gas remains.
func TestSanitizeCallDefaultGasPerValidationMode(t *testing.T) {
	tests := []struct {
		name       string
		validation bool
		gasUsed    protocol.GasUsed
		want       uint64
	}{
		{"validation, execution holds a cap", true, protocol.GasUsed{BlockExecution: 12_000}, 30_000_000},
		{"no validation, smaller remainder", false, protocol.GasUsed{BlockExecution: 12_000}, 29_988_000},
		{"validation, execution below a cap", true, protocol.GasUsed{BlockExecution: 20_000_000}, 10_000_000},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			args := callArgs()
			bc := blockCtx(30_000_000)
			sim := amsterdamSimulator()
			sim.validation = tc.validation
			require.NoError(t, sim.sanitizeCall(&args, nil, &bc, nil, tc.gasUsed, math.MaxUint64/2))
			assert.Equal(t, tc.want, uint64(*args.Gas))
		})
	}
}

func newAmsterdamSimulateAPI(t *testing.T) *APIImpl {
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(&types.Genesis{Config: chain.AllProtocolChanges}))
	return newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
}

// Calls run through stateOverrides: sender is funded, refunder clears a
// non-zero slot (PUSH1 0 PUSH1 0 SSTORE STOP), newAccount does not exist yet.
var (
	simSender     = common.HexToAddress("0xc000000000000000000000000000000000000000")
	simRefunder   = common.HexToAddress("0xc200000000000000000000000000000000000000")
	simNewAccount = common.HexToAddress("0xc300000000000000000000000000000000000000")
)

func amsterdamSimulateOverrides() *ethapi.StateOverrides {
	balance := (*hexutil.U256)(uint256.NewInt(1_000_000_000_000_000_000))
	code := hexutil.Bytes{0x60, 0x00, 0x60, 0x00, 0x55, 0x00}
	storage := map[common.Hash]common.Hash{{}: common.BigToHash(big.NewInt(42))}
	return &ethapi.StateOverrides{
		accounts.InternAddress(simSender):   {Balance: &balance},
		accounts.InternAddress(simRefunder): {Code: &code, State: &storage},
	}
}

// TestSimulateV1GasAboveBlockWithGasCapBelowIt checks that a call asking for more gas than its block
// has left ends the request with -38015 even when the node's gas cap is below the block's gas.
func TestSimulateV1GasAboveBlockWithGasCapBelowIt(t *testing.T) {
	api := newAmsterdamSimulateAPI(t)
	api.GasCap = 1_000_000
	latest := rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)
	gasLimit := hexutil.Uint64(2_000_000)
	simulate := func(gas uint64) ([]SimulatedBlockResult, error) {
		g := hexutil.Uint64(gas)
		return api.SimulateV1(context.Background(), SimulationRequest{BlockStateCalls: []SimulatedBlock{{
			BlockOverrides: &ethapi.BlockOverrides{GasLimit: &gasLimit},
			StateOverrides: amsterdamSimulateOverrides(),
			Calls:          []ethapi.CallArgs{{From: &simSender, To: &simSender, Gas: &g}},
		}}}, new(latest))
	}
	_, err := simulate(2_000_001)
	requireErrorCode(t, err, rpc.ErrCodeBlockGasLimitReached)

	result, err := simulate(2_000_000)
	require.NoError(t, err)
	require.Len(t, result, 1)
	require.Len(t, result[0].Calls, 1)
	require.Nil(t, result[0].Calls[0].Error)
}

func receiptGasSum(t *testing.T, block SimulatedBlockResult) (sum uint64) {
	for _, c := range block.Calls {
		require.Nil(t, c.Error)
		sum += uint64(c.GasUsed)
	}
	return sum
}

// TestSimulateV1AmsterdamBlockGasUsed pins a simulated block's gasUsed to
// max(execution, state) with both counted before refunds. Each block pulls the
// receipt sum away from that figure in a different direction.
func TestSimulateV1AmsterdamBlockGasUsed(t *testing.T) {
	api := newAmsterdamSimulateAPI(t)
	value := (*hexutil.U256)(uint256.NewInt(1))

	result, err := api.SimulateV1(context.Background(), SimulationRequest{
		BlockStateCalls: []SimulatedBlock{
			{StateOverrides: amsterdamSimulateOverrides(), Calls: []ethapi.CallArgs{{From: &simSender, To: &simRefunder}}},
			{Calls: []ethapi.CallArgs{{From: &simSender, To: &simNewAccount, Value: value}}},
		},
	}, new(rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)))
	require.NoError(t, err)
	require.Len(t, result, 2)

	// A refund lowers the receipt but not the block's execution gas.
	require.Greater(t, uint64(result[0].GasUsed), receiptGasSum(t, result[0]))

	// A new account's receipt is execution + state, the block only the larger:
	// above half the receipt sum, below all of it.
	receipts := receiptGasSum(t, result[1])
	require.Greater(t, uint64(result[1].GasUsed), receipts/2)
	require.Less(t, uint64(result[1].GasUsed), receipts)
}

// TestSimulateV1AmsterdamGlobalGasBudget checks that a call left to the default
// gas fits what earlier calls left of the request-wide gas cap: after a call that
// creates an account takes its receipt gas off the cap, the next call still runs.
func TestSimulateV1AmsterdamGlobalGasBudget(t *testing.T) {
	api := newAmsterdamSimulateAPI(t)
	api.GasCap = 300_000
	value := (*hexutil.U256)(uint256.NewInt(1))

	result, err := api.SimulateV1(context.Background(), SimulationRequest{
		BlockStateCalls: []SimulatedBlock{{
			StateOverrides: amsterdamSimulateOverrides(),
			Calls: []ethapi.CallArgs{
				{From: &simSender, To: &simNewAccount, Value: value},
				{From: &simSender, To: &simNewAccount, Value: value},
			},
		}},
	}, new(rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)))
	require.NoError(t, err, "the second call must fit what the first left of the budget")
	require.Len(t, result, 1)
	require.Len(t, result[0].Calls, 2)
}

// TestSimulateV1GasCapBudgetTakesReceiptGas checks that each call takes its
// receipt gas off the request-wide gas cap, so the next call's default gas is
// the cap minus the receipt gas so far.
func TestSimulateV1GasCapBudgetTakesReceiptGas(t *testing.T) {
	api := newAmsterdamSimulateAPI(t)
	api.GasCap = 1_000_000
	value := (*hexutil.U256)(uint256.NewInt(1))

	result, err := api.SimulateV1(context.Background(), SimulationRequest{
		BlockStateCalls: []SimulatedBlock{{
			StateOverrides: amsterdamSimulateOverrides(),
			Calls: []ethapi.CallArgs{
				{From: &simSender, To: &simNewAccount, Value: value},
				{From: &simSender, To: &simNewAccount, Value: value},
			},
		}},
		ReturnFullTransactions: true,
	}, new(rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)))
	require.NoError(t, err)
	require.Len(t, result, 1)

	txs, ok := result[0].Transactions.([]*ethapi.RPCTransaction)
	require.True(t, ok)
	require.Len(t, txs, 2)
	assert.Equal(t, api.GasCap, uint64(txs[0].Gas))
	assert.Equal(t, api.GasCap-uint64(result[0].Calls[0].GasUsed), uint64(txs[1].Gas))
}

func TestSimulatedBlockUnmarshalOverrideKeys(t *testing.T) {
	for _, tc := range []struct {
		input string
		err   string
	}{
		{input: `{"blockOverrides":{"number":"0x1","beaconRoot":"0x0000000000000000000000000000000000000000000000000000000000000001"},"stateOverrides":{"0xc000000000000000000000000000000000000000":{"balance":"0x1","movePrecompileToAddress":"0xc100000000000000000000000000000000000000"}}}`},
		{input: `{"blockOverrides":null,"stateOverrides":null}`},
		{input: `{"blockOverrides":{"bogusField":"0x1"}}`, err: `unknown field "bogusField" in block override`},
		{input: `{"blockOverrides":{"Number":"0x1"}}`},
		{input: `{"blockOverrides":{"number":"0x1","Number":"0x2"}}`, err: `keys "Number" and "number" in block override name the same field`},
		{input: `{"stateOverrides":{"0xc100000000000000000000000000000000000000":{"balance":"0x1","bogusField":"0x1"}}}`, err: `unknown field "bogusField" in state override for 0xc100000000000000000000000000000000000000`},
		{input: `{"stateOverrides":{"0xc000000000000000000000000000000000000000":{"Code":"0x00"}}}`},
		{input: `{"stateOverrides":{"0xc000000000000000000000000000000000000000":{"code":"0x00","Code":"0x01"}}}`, err: `keys "Code" and "code" in state override for 0xC000000000000000000000000000000000000000 name the same field`},
		{input: `{"stateOverrides":{"0xc000000000000000000000000000000000000000":{"state":{},"stateDiff":{}}}}`, err: `account 0xC000000000000000000000000000000000000000 has both 'state' and 'stateDiff'`},
	} {
		var b SimulatedBlock
		err := json.Unmarshal([]byte(tc.input), &b)
		if tc.err == "" {
			assert.NoError(t, err, tc.input)
		} else {
			assert.EqualError(t, err, tc.err, tc.input)
		}
	}
}

func TestSimulatedBlockUnmarshalKeepsOverrides(t *testing.T) {
	var b SimulatedBlock
	require.NoError(t, json.Unmarshal([]byte(`{"blockOverrides":{"number":"0x7"},"stateOverrides":{"0xc000000000000000000000000000000000000000":{"Code":"0x00","balance":"0x1"}},"calls":[{"to":"0xc000000000000000000000000000000000000000"}]}`), &b))
	require.NotNil(t, b.BlockOverrides)
	assert.Equal(t, uint64(7), b.BlockOverrides.Number.Uint64())
	require.NotNil(t, b.StateOverrides)
	account, ok := (*b.StateOverrides)[accounts.InternAddress(common.HexToAddress("0xc000000000000000000000000000000000000000"))]
	require.True(t, ok)
	require.NotNil(t, account.Code)
	assert.Equal(t, hexutil.Bytes{0x00}, *account.Code)
	require.NotNil(t, account.Balance)
	assert.Equal(t, uint64(1), (*account.Balance).ToInt().Uint64())
	require.Len(t, b.Calls, 1)
}

// A simulation on a historical base must not store head-state fields for an account it
// changes only partly: the next simulated block reads the account back from the overlay.
func TestSimulateV1HistoricalBasePartialAccountWriteKeepsNonce(t *testing.T) {
	bankKey, err := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	require.NoError(t, err)
	aliceKey, err := crypto.HexToECDSA("8a1f9a8f95be41cd7ccb6168179afb4504aefe388d1e14474d32c45c72ce7b7a")
	require.NoError(t, err)
	bank, alice := crypto.PubkeyToAddress(bankKey.PublicKey), crypto.PubkeyToAddress(aliceKey.PublicKey)
	funds, _ := new(big.Int).SetString("100000000000000000000", 10)
	gspec := &types.Genesis{Config: chain.TestChainOsakaConfig.Copy(), Alloc: types.GenesisAlloc{bank: {Balance: funds}, alice: {Balance: funds}}}
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(gspec), execmoduletester.WithKey(bankKey))
	signer := types.LatestSignerForChainID(m.ChainConfig.ChainID)
	sink := common.HexToAddress("0x00000000000000000000000000000000c0ffee01")
	cp, err := m.GenerateChain(3, func(i int, b *blockgen.BlockGen) {
		txn, err := types.SignTx(&types.DynamicFeeTransaction{
			CommonTx: types.CommonTx{Nonce: b.TxNonce(alice), To: &sink, Value: *uint256.NewInt(7), GasLimit: 21_000},
			ChainID:  *uint256.MustFromBig(m.ChainConfig.ChainID.ToBig()),
			FeeCap:   *uint256.NewInt(1_000_000_000_000),
		}, *signer, aliceKey)
		require.NoError(t, err)
		b.AddTx(txn)
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(cp))

	gas := hexutil.Uint64(21_000)
	fee := hexutil.U256(*uint256.NewInt(1_000_000_000_000))
	tip := hexutil.U256(*uint256.NewInt(0))
	val := hexutil.U256(*uint256.NewInt(7))
	bankNonce, aliceNonce := hexutil.Uint64(0), hexutil.Uint64(1)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	_, err = api.SimulateV1(context.Background(), SimulationRequest{Validation: true, BlockStateCalls: []SimulatedBlock{
		{Calls: []ethapi.CallArgs{{From: &bank, To: &alice, Gas: &gas, Nonce: &bankNonce, MaxFeePerGas: &fee, MaxPriorityFeePerGas: &tip, Value: &val}}},
		{Calls: []ethapi.CallArgs{{From: &alice, To: &sink, Gas: &gas, Nonce: &aliceNonce, MaxFeePerGas: &fee, MaxPriorityFeePerGas: &tip, Value: &val}}},
	}}, new(rpc.BlockNumberOrHashWithNumber(1)))
	require.NoError(t, err)
}

// An account the simulation deletes stays deleted in later simulated blocks, also when the
// canonical chain deleted it after the base block, so it is absent at head: no code, no storage
// from the base for a contract later created at the same address, and the same state roots as
// a chain that ran the simulated calls, also for an account the simulation leaves unchanged
// while the canonical chain changed it after the base.
func TestSimulateV1HistoricalBaseDeleteOfAccountGoneAtHead(t *testing.T) {
	bankKey, err := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	require.NoError(t, err)
	bank := crypto.PubkeyToAddress(bankKey.PublicKey)
	beneficiary := common.HexToAddress("0x00000000000000000000000000000000000000be")
	factory := common.HexToAddress("0x00000000000000000000000000000000000000fa")
	probe := common.HexToAddress("0x00000000000000000000000000000000000000ee")
	store := common.HexToAddress("0x00000000000000000000000000000000000000cc")
	// runtime returns storage slot 0; initCode deploys it; factory runs CREATE2(salt 0) of initCode
	runtime := []byte{0x60, 0x00, 0x54, 0x60, 0x00, 0x52, 0x60, 0x20, 0x60, 0x00, 0xf3}
	initCode := append(append([]byte{0x6a}, runtime...), 0x60, 0x00, 0x52, 0x60, 0x0b, 0x60, 0x15, 0xf3)
	factoryCode := append(append([]byte{0x73}, initCode...), 0x60, 0x00, 0x52, 0x60, 0x00, 0x60, 0x14, 0x60, 0x0c, 0x60, 0x00, 0xf5, 0x00)
	doomed := types.CreateAddress2(factory, [32]byte{}, accounts.InternCodeHash(common.BytesToHash(crypto.Keccak256(initCode))))
	selfdestruct := append(append([]byte{0x73}, beneficiary[:]...), 0xff)
	codeSize := append(append([]byte{0x73}, doomed[:]...), 0x3b, 0x60, 0x00, 0x52, 0x60, 0x20, 0x60, 0x00, 0xf3)
	funds, _ := new(big.Int).SetString("100000000000000000000", 10)
	type send struct {
		to    common.Address
		value uint64
	}
	newChain := func(sends ...send) (*execmoduletester.ExecModuleTester, *blockgen.ChainPack) {
		gspec := &types.Genesis{Config: chain.TestChainBerlinConfig.Copy(), Alloc: types.GenesisAlloc{
			bank:    {Balance: funds},
			doomed:  {Code: selfdestruct, Balance: big.NewInt(1), Storage: map[common.Hash]common.Hash{{}: common.BigToHash(big.NewInt(7))}},
			probe:   {Code: codeSize, Balance: big.NewInt(0)},
			factory: {Code: factoryCode, Balance: big.NewInt(0)},
			store:   {Code: []byte{0x60, 0x01, 0x60, 0x00, 0x55, 0x00}, Balance: big.NewInt(0)}, // SSTORE(0, 1)
		}}
		m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(gspec), execmoduletester.WithKey(bankKey))
		signer := types.LatestSignerForChainID(m.ChainConfig.ChainID)
		cp, err := m.GenerateChain(len(sends), func(i int, b *blockgen.BlockGen) {
			txn, err := types.SignTx(types.NewTransaction(b.TxNonce(bank), sends[i].to, uint256.NewInt(sends[i].value), 200_000, uint256.NewInt(1_000_000_000), nil), *signer, bankKey)
			require.NoError(t, err)
			b.AddTx(txn)
		})
		require.NoError(t, err)
		return m, cp
	}
	m, cp := newChain(send{to: beneficiary}, send{to: doomed}, send{to: store, value: 1})
	require.NoError(t, m.InsertChain(cp))
	_, oracle := newChain(send{to: beneficiary}, send{to: doomed}, send{to: probe}, send{to: factory}, send{to: doomed}, send{to: store})
	wants := oracle.Blocks[1:]

	blocks := make([]SimulatedBlock, 0, len(wants))
	for _, want := range wants {
		header := want.Header()
		gasLimit := hexutil.Uint64(header.GasLimit)
		txn := want.Transactions()[0]
		gas := hexutil.Uint64(txn.GetGasLimit())
		nonce := hexutil.Uint64(txn.GetNonce())
		blocks = append(blocks, SimulatedBlock{
			BlockOverrides: &ethapi.BlockOverrides{Time: (*hexutil.Uint64)(&header.Time), GasLimit: &gasLimit, FeeRecipient: &header.Coinbase, PrevRandao: &header.MixDigest},
			Calls:          []ethapi.CallArgs{{From: &bank, To: txn.GetTo(), Gas: &gas, Nonce: &nonce, GasPrice: (*hexutil.U256)(txn.GetFeeCap())}},
		})
	}
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	result, err := api.SimulateV1(context.Background(), SimulationRequest{BlockStateCalls: blocks, Validation: true}, new(rpc.BlockNumberOrHashWithNumber(1)))
	require.NoError(t, err)
	require.Len(t, result, len(wants))
	word := func(block int) *big.Int {
		require.Len(t, result[block].Calls, 1)
		require.Nil(t, result[block].Calls[0].Error)
		ret := common.FromHex(result[block].Calls[0].ReturnData)
		require.Len(t, ret, 32, "block %d ran the called code", block)
		return new(big.Int).SetBytes(ret)
	}
	require.Zero(t, word(1).Sign(), "the destroyed account has no code")
	require.Zero(t, word(3).Sign(), "the contract created at its address sees none of its storage")
	for i, want := range wants {
		require.Equal(t, want.Root(), result[i].StateRoot, "block %d", want.NumberU64())
	}
}

// A state override on a historical base replaces the account's whole storage, including the
// base block's slots of an account the canonical chain deleted after the base.
func TestSimulateV1HistoricalBaseStateOverrideClearsBaseStorage(t *testing.T) {
	bankKey, err := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	require.NoError(t, err)
	bank := crypto.PubkeyToAddress(bankKey.PublicKey)
	beneficiary := common.HexToAddress("0x00000000000000000000000000000000000000be")
	doomed := common.HexToAddress("0x00000000000000000000000000000000000000dd")
	funds, _ := new(big.Int).SetString("100000000000000000000", 10)
	gspec := &types.Genesis{Config: chain.TestChainBerlinConfig.Copy(), Alloc: types.GenesisAlloc{
		bank:   {Balance: funds},
		doomed: {Code: append(append([]byte{0x73}, beneficiary[:]...), 0xff), Balance: big.NewInt(1), Storage: map[common.Hash]common.Hash{{}: common.BigToHash(big.NewInt(7))}},
	}}
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(gspec), execmoduletester.WithKey(bankKey))
	signer := types.LatestSignerForChainID(m.ChainConfig.ChainID)
	cp, err := m.GenerateChain(2, func(i int, b *blockgen.BlockGen) {
		to := beneficiary
		if i == 1 {
			to = doomed
		}
		txn, err := types.SignTx(types.NewTransaction(b.TxNonce(bank), to, uint256.NewInt(0), 100_000, uint256.NewInt(1_000_000_000), nil), *signer, bankKey)
		require.NoError(t, err)
		b.AddTx(txn)
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(cp))

	readSlot0 := hexutil.Bytes{0x60, 0x00, 0x54, 0x60, 0x00, 0x52, 0x60, 0x20, 0x60, 0x00, 0xf3}
	overrides := ethapi.StateOverrides{accounts.InternAddress(doomed): {Code: &readSlot0, State: &map[common.Hash]common.Hash{}}}
	gas := hexutil.Uint64(100_000)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	result, err := api.SimulateV1(context.Background(), SimulationRequest{BlockStateCalls: []SimulatedBlock{
		{StateOverrides: &overrides},
		{Calls: []ethapi.CallArgs{{From: &bank, To: &doomed, Gas: &gas}}},
	}}, new(rpc.BlockNumberOrHashWithNumber(1)))
	require.NoError(t, err)
	require.Len(t, result, 2)
	require.Len(t, result[1].Calls, 1)
	ret := common.FromHex(result[1].Calls[0].ReturnData)
	require.Len(t, ret, 32)
	require.Zero(t, new(big.Int).SetBytes(ret).Sign(), "the overridden storage has no base slot")
}

// A storage-replacing override repeated in every block of a historical simulation keeps the
// touched keys of the overridden account bounded by its base storage, and the state roots
// follow a chain that clears the same storage.
func TestSimulateV1HistoricalRepeatedStateOverrideKeepsTouchedKeysBounded(t *testing.T) {
	runCommitmentV3Tests(t, testSimulateV1HistoricalRepeatedStateOverrideKeepsTouchedKeysBounded)
}

func testSimulateV1HistoricalRepeatedStateOverrideKeepsTouchedKeysBounded(t *testing.T, v3 bool) {
	bankKey, err := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	require.NoError(t, err)
	bank := crypto.PubkeyToAddress(bankKey.PublicKey)
	beneficiary := common.HexToAddress("0x00000000000000000000000000000000000000be")
	cleared := common.HexToAddress("0x00000000000000000000000000000000000000cc")
	// With calldata: SSTORE(3, 1). Without: SSTORE(0, 0) SSTORE(1, 0) SSTORE(2, 0) unless slot 0 is zero,
	// so a call on cleared storage writes nothing.
	clearCode := []byte{
		0x36, 0x15, 0x60, 0x0b, 0x57, 0x60, 0x01, 0x60, 0x03, 0x55, 0x00, 0x5b,
		0x60, 0x00, 0x54, 0x15, 0x60, 0x22, 0x57, 0x60, 0x00, 0x60, 0x00, 0x55, 0x60, 0x00, 0x60, 0x01, 0x55, 0x60, 0x00, 0x60, 0x02, 0x55, 0x5b,
	}
	funds, _ := new(big.Int).SetString("100000000000000000000", 10)
	const simulatedBlocks = 8
	newChain := func(lastData []byte, recipients ...common.Address) (*execmoduletester.ExecModuleTester, *blockgen.ChainPack) {
		gspec := &types.Genesis{Config: chain.TestChainBerlinConfig.Copy(), Alloc: types.GenesisAlloc{
			bank: {Balance: funds},
			cleared: {Code: clearCode, Balance: big.NewInt(0), Storage: map[common.Hash]common.Hash{
				common.BigToHash(big.NewInt(0)): common.BigToHash(big.NewInt(7)),
				common.BigToHash(big.NewInt(1)): common.BigToHash(big.NewInt(8)),
				common.BigToHash(big.NewInt(2)): common.BigToHash(big.NewInt(9)),
			}},
		}}
		m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(gspec), execmoduletester.WithKey(bankKey))
		signer := types.LatestSignerForChainID(m.ChainConfig.ChainID)
		cp, err := m.GenerateChain(len(recipients), func(i int, b *blockgen.BlockGen) {
			var data []byte
			if i == len(recipients)-1 {
				data = lastData
			}
			txn, err := types.SignTx(types.NewTransaction(b.TxNonce(bank), recipients[i], uint256.NewInt(0), 100_000, uint256.NewInt(0), data), *signer, bankKey)
			require.NoError(t, err)
			b.AddTx(txn)
		})
		require.NoError(t, err)
		return m, cp
	}
	m, cp := newChain([]byte{1}, beneficiary, cleared) // the head writes slot 3, absent at the base
	require.NoError(t, m.InsertChain(cp))
	oracleRecipients := []common.Address{beneficiary}
	for range simulatedBlocks {
		oracleRecipients = append(oracleRecipients, cleared)
	}
	_, oracle := newChain(nil, oracleRecipients...)
	wants := oracle.Blocks[1:]

	overrides := ethapi.StateOverrides{accounts.InternAddress(cleared): {State: &map[common.Hash]common.Hash{}}}
	req := SimulationRequest{Validation: true}
	for _, want := range wants {
		header := want.Header()
		gasLimit := hexutil.Uint64(header.GasLimit)
		txn := want.Transactions()[0]
		gas := hexutil.Uint64(txn.GetGasLimit())
		nonce := hexutil.Uint64(txn.GetNonce())
		req.BlockStateCalls = append(req.BlockStateCalls, SimulatedBlock{
			BlockOverrides: &ethapi.BlockOverrides{Time: (*hexutil.Uint64)(&header.Time), GasLimit: &gasLimit, FeeRecipient: &header.Coinbase, PrevRandao: &header.MixDigest},
			StateOverrides: &overrides,
			Calls:          []ethapi.CallArgs{{From: &bank, To: &cleared, Gas: &gas, Nonce: &nonce, GasPrice: (*hexutil.U256)(txn.GetFeeCap())}},
		})
	}

	ctx := context.Background()
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	tx, err := m.DB.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	sim := newSimulator(&req, cp.Blocks[0].Header(), m.ChainConfig, api.dirs, api.engine(), api._txNumReader, api._blockReader, api.logger, api.GasCap, api.ReturnDataLimit, api.evmCallTimeout, false)
	blocks, err := sim.sanitizeSimulatedBlocks(req.BlockStateCalls)
	require.NoError(t, err)
	headers, err := sim.makeHeaders(blocks)
	require.NoError(t, err)
	sharedDomains, err := newSnapshotCommitmentDomains(ctx, tx, api.logger)
	require.NoError(t, err)
	defer sharedDomains.Close()
	sharedDomains.SetDeferCommitmentUpdates(false)

	parent := sim.base
	blockHashOverrides := ethapi.BlockHashOverrides{}
	for i := range blocks {
		result, current, err := sim.simulateBlock(ctx, tx, sharedDomains, &blocks[i], headers[i], parent, headers[:i], false, blockHashOverrides)
		require.NoError(t, err)
		require.Equal(t, wants[i].Root(), result.StateRoot, "block %d", wants[i].NumberU64())
		touched := len(sim.touchedKeys[accounts.InternAddress(cleared)])
		if v3 {
			require.Zero(t, touched, "touched keys after block %d: the commitment drops the storage subtree", wants[i].NumberU64())
		} else {
			require.Equal(t, 3, touched, "touched keys after block %d: the base slots only", wants[i].NumberU64())
		}
		blockHashOverrides[current.NumberU64()] = current.Hash()
		headers[i] = current.Header()
		parent = current.Header()
	}
}

var (
	slotStoreAddress     = common.HexToAddress("0x00000000000000000000000000000000c0ffee20")
	transferRecipient    = common.HexToAddress("0x00000000000000000000000000000000c0ffee21")
	balanceReaderAddress = common.HexToAddress("0x00000000000000000000000000000000c0ffee22")
)

// slotStoreCode stores its calldata in slot 0 when called with calldata, and always returns slot 0.
var slotStoreCode = []byte{
	byte(vm.CALLDATASIZE), byte(vm.ISZERO), byte(vm.PUSH1), 0x0B, byte(vm.JUMPI),
	byte(vm.PUSH1), 0x00, byte(vm.CALLDATALOAD), byte(vm.PUSH1), 0x00, byte(vm.SSTORE),
	byte(vm.JUMPDEST), byte(vm.PUSH1), 0x00, byte(vm.SLOAD), byte(vm.PUSH1), 0x00, byte(vm.MSTORE),
	byte(vm.PUSH1), 0x20, byte(vm.PUSH1), 0x00, byte(vm.RETURN),
}

func returningBalanceOf(addr common.Address) []byte {
	code := append([]byte{byte(vm.PUSH20)}, addr[:]...)
	return append(code, byte(vm.BALANCE), byte(vm.PUSH1), 0x00, byte(vm.MSTORE), byte(vm.PUSH1), 0x20, byte(vm.PUSH1), 0x00, byte(vm.RETURN))
}

type blockTx struct {
	to    *common.Address
	data  []byte
	value uint64
}

// newHistoricalBaseChain starts a node from a fixed genesis and mines one block
// for each entry of blocks.
func newHistoricalBaseChain(t *testing.T, cfg *chain.Config, genesisSlot0 int64, blocks [][]blockTx) (*execmoduletester.ExecModuleTester, common.Address) {
	t.Helper()
	senderKey, err := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	require.NoError(t, err)
	sender := crypto.PubkeyToAddress(senderKey.PublicKey)
	slotStore := types.GenesisAccount{Balance: new(big.Int), Code: slotStoreCode}
	if genesisSlot0 != 0 {
		slotStore.Storage = map[common.Hash]common.Hash{{}: common.BigToHash(big.NewInt(genesisSlot0))}
	}
	alloc := types.GenesisAlloc{
		sender:               {Balance: new(big.Int).Exp(big.NewInt(10), big.NewInt(20), nil)},
		slotStoreAddress:     slotStore,
		balanceReaderAddress: {Balance: new(big.Int), Code: returningBalanceOf(transferRecipient)},
	}
	node := execmoduletester.New(t, execmoduletester.WithGenesisSpec(&types.Genesis{Config: cfg, Alloc: alloc, GasLimit: 60_000_000}), execmoduletester.WithKey(senderKey))
	if len(blocks) == 0 {
		return node, sender
	}
	signer := types.LatestSignerForChainID(node.ChainConfig.ChainID)
	chainPack, err := node.GenerateChain(len(blocks), func(i int, b *blockgen.BlockGen) {
		for _, tx := range blocks[i] {
			txn, err := types.SignTx(&types.DynamicFeeTransaction{
				CommonTx: types.CommonTx{Nonce: b.TxNonce(sender), To: tx.to, Data: tx.data, Value: *uint256.NewInt(tx.value), GasLimit: 1_000_000},
				ChainID:  *uint256.MustFromBig(node.ChainConfig.ChainID.ToBig()),
				FeeCap:   *uint256.NewInt(1_000_000_000_000),
			}, *signer, senderKey)
			require.NoError(t, err)
			b.AddTx(txn)
		}
	})
	require.NoError(t, err)
	for _, receipts := range chainPack.Receipts {
		for _, receipt := range receipts {
			require.Equal(t, types.ReceiptStatusSuccessful, receipt.Status)
		}
	}
	require.NoError(t, node.InsertChain(chainPack))
	return node, sender
}

// A simulation on an old block must start from that block's state, not from the
// latest state, even when a simulated write matches the latest value. Each case
// is compared with the same request on a node whose latest block is the old one.
// The old block is genesis or block 1 (which sets slot 0 to its base value), and
// the state root is computed with and without commitment history.
func TestSimulateV1HistoricalBaseMatchesSimulationAtBase(t *testing.T) {
	slotStore, recipient, balanceReader := slotStoreAddress, transferRecipient, balanceReaderAddress
	slotValue := func(v int64) hexutil.Bytes { h := common.BigToHash(big.NewInt(v)); return h[:] }
	writeSlot := func(v int64) ethapi.CallArgs {
		data := slotValue(v)
		return ethapi.CallArgs{To: &slotStore, Data: &data}
	}
	readSlot := ethapi.CallArgs{To: &slotStore}
	readBalance := ethapi.CallArgs{To: &balanceReader}
	deployReturning42 := hexutil.Bytes(deployCode(returningByte(42)))
	replaceStorage := ethapi.Account{State: &map[common.Hash]common.Hash{{31: 1}: {31: 2}}}
	codeOverride := func(code []byte) ethapi.Account { c := hexutil.Bytes(code); return ethapi.Account{Code: &c} }
	selfDestructCode := []byte{byte(vm.CALLER), byte(vm.SELFDESTRUCT)}
	beforeCancun := chain.TestChainOsakaConfig.Copy()
	beforeCancun.CancunTime, beforeCancun.PragueTime, beforeCancun.OsakaTime = nil, nil, nil
	returns := func(values ...int64) []string {
		encoded := make([]string, len(values))
		for i, v := range values {
			encoded[i] = slotValue(v).String()
		}
		return encoded
	}
	for _, tc := range []struct {
		name                  string
		baseSlot0             int64
		headTxs               []blockTx
		simulatedBlocks       [][]ethapi.CallArgs
		slotStoreOverrides    map[int]ethapi.Account // by simulated block index
		wantReturnData        []string
		callsDeployedContract bool // the second block calls the contract the first block deploys
		beforeCancun          bool // SELFDESTRUCT only wipes storage before Cancun
	}{
		{
			name:            "storage write equal to head",
			headTxs:         []blockTx{{to: &slotStore, data: slotValue(5)}},
			simulatedBlocks: [][]ethapi.CallArgs{{writeSlot(5)}, {readSlot}},
			wantReturnData:  returns(5, 5),
		},
		{
			name:            "storage clear of a slot absent at head",
			baseSlot0:       1,
			headTxs:         []blockTx{{to: &slotStore, data: slotValue(0)}},
			simulatedBlocks: [][]ethapi.CallArgs{{writeSlot(0)}, {readSlot}},
			wantReturnData:  returns(0, 0),
		},
		{
			name:            "storage cleared and set back to its base value",
			baseSlot0:       1,
			headTxs:         []blockTx{{to: &slotStore, data: slotValue(0)}},
			simulatedBlocks: [][]ethapi.CallArgs{{writeSlot(0)}, {writeSlot(1)}, {readSlot}},
			wantReturnData:  returns(0, 1, 1),
		},
		{
			name:            "storage set to its head value and cleared",
			headTxs:         []blockTx{{to: &slotStore, data: slotValue(5)}},
			simulatedBlocks: [][]ethapi.CallArgs{{writeSlot(5)}, {writeSlot(0)}, {readSlot}},
			wantReturnData:  returns(5, 0, 0),
		},
		{
			name:            "balance equal to head",
			headTxs:         []blockTx{{to: &recipient, value: 1}},
			simulatedBlocks: [][]ethapi.CallArgs{{{To: &recipient, Value: (*hexutil.U256)(uint256.NewInt(1))}}, {readBalance}},
			wantReturnData:  []string{"0x", slotValue(1).String()},
		},
		{
			name:                  "contract equal to head",
			headTxs:               []blockTx{{data: deployCode(returningByte(42))}},
			simulatedBlocks:       [][]ethapi.CallArgs{{{Data: &deployReturning42}}, {{}}},
			wantReturnData:        []string{hexutil.Encode(returningByte(42)), slotValue(42).String()},
			callsDeployedContract: true,
		},
		{
			name:            "nonce change of an account whose balance differs at head",
			headTxs:         []blockTx{{to: &recipient, value: 1}},
			simulatedBlocks: [][]ethapi.CallArgs{{{From: &recipient, To: &slotStore}}, {readBalance}},
			wantReturnData:  returns(0, 0),
		},
		{
			name:               "storage override of a slot set at base and head",
			baseSlot0:          1,
			headTxs:            []blockTx{{to: &recipient, value: 1}},
			simulatedBlocks:    [][]ethapi.CallArgs{{readSlot}, {readSlot}},
			slotStoreOverrides: map[int]ethapi.Account{0: replaceStorage},
			wantReturnData:     returns(0, 0),
		},
		{
			name:               "storage override of a slot cleared at head",
			baseSlot0:          1,
			headTxs:            []blockTx{{to: &slotStore, data: slotValue(0)}},
			simulatedBlocks:    [][]ethapi.CallArgs{{readSlot}, {readSlot}},
			slotStoreOverrides: map[int]ethapi.Account{0: replaceStorage},
			wantReturnData:     returns(0, 0),
		},
		{
			name:               "storage override after a simulated write to a slot absent at base",
			headTxs:            []blockTx{{to: &recipient, value: 1}},
			simulatedBlocks:    [][]ethapi.CallArgs{{writeSlot(7)}, {readSlot}, {readSlot}},
			slotStoreOverrides: map[int]ethapi.Account{1: replaceStorage},
			wantReturnData:     returns(7, 0, 0),
		},
		{
			name:               "self-destruct of a contract whose slot is cleared at head",
			baseSlot0:          1,
			headTxs:            []blockTx{{to: &slotStore, data: slotValue(0)}},
			simulatedBlocks:    [][]ethapi.CallArgs{{readSlot}, {readSlot}},
			slotStoreOverrides: map[int]ethapi.Account{0: codeOverride(selfDestructCode), 1: codeOverride(slotStoreCode)},
			wantReturnData:     []string{"0x", slotValue(0).String()},
			beforeCancun:       true,
		},
	} {
		configs := simulateOverrideConfigs
		if tc.beforeCancun {
			configs = []struct {
				name string
				cfg  *chain.Config
			}{{"shanghai", beforeCancun}}
		}
		for _, cfg := range configs {
			for _, variant := range []struct {
				baseNumber        uint64
				commitmentHistory bool
			}{{0, false}, {0, true}, {1, false}, {1, true}} {
				baseNumber, commitmentHistory := variant.baseNumber, variant.commitmentHistory
				name := fmt.Sprintf("%s/%s/base_%d/commitment_history_%t", cfg.name, tc.name, baseNumber, commitmentHistory)
				t.Run(name, func(t *testing.T) {
					if commitmentHistory {
						previousSchema := statecfg.Schema
						statecfg.EnableHistoricalCommitment()
						t.Cleanup(func() { statecfg.Schema = previousSchema })
					}
					genesisSlot0, baseBlocks := tc.baseSlot0, [][]blockTx(nil)
					if baseNumber == 1 {
						genesisSlot0, baseBlocks = 0, [][]blockTx{{{to: &slotStore, data: slotValue(tc.baseSlot0)}}}
					}
					node, sender := newHistoricalBaseChain(t, cfg.cfg, genesisSlot0, append(baseBlocks, tc.headTxs))
					baseNode, _ := newHistoricalBaseChain(t, cfg.cfg, genesisSlot0, baseBlocks)
					if commitmentHistory {
						require.NoError(t, node.DB.Update(t.Context(), func(tx kv.RwTx) error {
							return rawdb.WriteDBCommitmentHistoryEnabled(tx, true)
						}))
					}
					deployed := types.CreateAddress(sender, baseNumber)
					buildRequest := func() SimulationRequest {
						gas := hexutil.Uint64(1_000_000)
						req := SimulationRequest{}
						for i, calls := range tc.simulatedBlocks {
							block := SimulatedBlock{}
							if override, ok := tc.slotStoreOverrides[i]; ok {
								block.StateOverrides = &ethapi.StateOverrides{accounts.InternAddress(slotStore): override}
							}
							for _, call := range calls {
								if tc.callsDeployedContract && call.Data == nil {
									call.To = &deployed
								}
								if call.From == nil {
									call.From = &sender
								}
								call.Gas = &gas
								block.Calls = append(block.Calls, call)
							}
							req.BlockStateCalls = append(req.BlockStateCalls, block)
						}
						return req
					}
					historical, err := newEthApiForTest(newBaseApiForTest(node), node.DB, nil, nil).SimulateV1(t.Context(), buildRequest(), new(rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(baseNumber))))
					require.NoError(t, err)
					atBase, err := newEthApiForTest(newBaseApiForTest(baseNode), baseNode.DB, nil, nil).SimulateV1(t.Context(), buildRequest(), new(rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)))
					require.NoError(t, err)
					require.Len(t, historical, len(tc.wantReturnData))
					for i := range historical {
						require.Len(t, historical[i].Calls, 1)
						call := historical[i].Calls[0]
						require.Equal(t, uint64(types.ReceiptStatusSuccessful), uint64(call.Status), "block %d: %v", i, call.Error)
						require.Equal(t, tc.wantReturnData[i], call.ReturnData, "block %d return data", i)
						require.NotEqual(t, common.Hash{}, historical[i].StateRoot, "block %d state root", i)
						require.Equal(t, atBase[i].StateRoot, historical[i].StateRoot, "block %d state root", i)
					}
				})
			}
		}
	}
}

// TestSimulateV1MaxInitCodeSize pins init code above the fork's limit to -38025, in both modes.
func TestSimulateV1MaxInitCodeSize(t *testing.T) {
	latest := rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)
	gasLimit := hexutil.Uint64(30_000_000)
	gas := hexutil.Uint64(10_000_000)
	maxFee := (*hexutil.U256)(uint256.NewInt(10 * common.GWei))
	for _, fork := range []struct {
		config *chain.Config
		limit  int
	}{{chain.TestChainOsakaConfig, params.MaxInitCodeSize}, {chain.AllProtocolChanges, params.MaxInitCodeSizeAmsterdam}} {
		m, _, bank := fundedBankGenesis(t, fork.config)
		api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
		// Init code at the Amsterdam limit needs about 8.4M intrinsic gas.
		api.GasCap = 30_000_000
		for _, validation := range []bool{false, true} {
			for _, size := range []int{fork.limit, fork.limit + 1} {
				input := hexutil.Bytes(make([]byte, size))
				call := ethapi.CallArgs{From: &bank, Input: &input, Gas: &gas}
				if validation {
					call.MaxFeePerGas = maxFee
				}
				_, err := api.SimulateV1(context.Background(), SimulationRequest{Validation: validation, BlockStateCalls: []SimulatedBlock{{
					BlockOverrides: &ethapi.BlockOverrides{GasLimit: &gasLimit}, Calls: []ethapi.CallArgs{call},
				}}}, new(latest))
				if size == fork.limit {
					require.NoError(t, err, "limit %d, validation %v", fork.limit, validation)
				} else {
					requireErrorCode(t, err, rpc.ErrCodeMaxInitCodeSizeExceeded)
				}
			}
		}
	}
}

// TestSimulateV1GasCapUsedUp checks that a call made after the request's gas budget is used up
// fails its intrinsic gas check, as it does with 1 gas of the budget left.
func TestSimulateV1GasCapUsedUp(t *testing.T) {
	latest := rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)
	invalid := common.HexToAddress("0xfe")
	code := hexutil.Bytes{byte(vm.INVALID)}
	for _, left := range []uint64{0, 1} {
		for _, validation := range []bool{false, true} {
			t.Run(fmt.Sprintf("left %d, validation %v", left, validation), func(t *testing.T) {
				api := newAmsterdamSimulateAPI(t)
				api.GasCap = 100_000
				gas := hexutil.Uint64(api.GasCap - left)
				var maxFee *hexutil.U256
				if validation {
					maxFee = (*hexutil.U256)(uint256.NewInt(10 * common.GWei))
				}
				// Simulation writes into the calls it is given, so each request gets its own.
				spend := func() SimulatedBlock {
					overrides := amsterdamSimulateOverrides()
					(*overrides)[accounts.InternAddress(invalid)] = ethapi.Account{Code: &code}
					return SimulatedBlock{StateOverrides: overrides, Calls: []ethapi.CallArgs{{From: &simSender, To: &invalid, Gas: &gas, MaxFeePerGas: maxFee}}}
				}
				result, err := api.SimulateV1(context.Background(), SimulationRequest{Validation: validation, BlockStateCalls: []SimulatedBlock{spend()}}, new(latest))
				require.NoError(t, err)
				require.Equal(t, gas, result[0].Calls[0].GasUsed)

				// The next call fails in the same block or a later one, whether it takes the default gas or names its own.
				for nextBlock := range 2 {
					for _, next := range []*hexutil.Uint64{nil, &gas} {
						blocks := []SimulatedBlock{spend(), {}}[:nextBlock+1]
						blocks[nextBlock].Calls = append(blocks[nextBlock].Calls, ethapi.CallArgs{From: &simSender, To: &simRefunder, Gas: next, MaxFeePerGas: maxFee})
						_, err = api.SimulateV1(context.Background(), SimulationRequest{Validation: validation, BlockStateCalls: blocks}, new(latest))
						requireErrorCode(t, err, rpc.ErrCodeIntrinsicGas)
						require.ErrorContains(t, err, fmt.Sprintf("have %d, want", left))
					}
				}
				// The budget left does not hide that the call does not fit its block.
				blockGas := hexutil.Uint64(60_000)
				tooMuch := hexutil.Uint64(60_001)
				_, err = api.SimulateV1(context.Background(), SimulationRequest{Validation: validation, BlockStateCalls: []SimulatedBlock{
					spend(), {BlockOverrides: &ethapi.BlockOverrides{GasLimit: &blockGas}, Calls: []ethapi.CallArgs{{From: &simSender, To: &simRefunder, Gas: &tooMuch, MaxFeePerGas: maxFee}}},
				}}, new(latest))
				requireErrorCode(t, err, rpc.ErrCodeBlockGasLimitReached)
			})
		}
	}
}
