// Copyright 2024 The Erigon Authors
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

package merge

import (
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/consensuschain"
	"github.com/erigontech/erigon/execution/chain"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

type readerMock struct {
	config *chain.Config
}

func (r readerMock) Config() *chain.Config {
	return r.config
}

func (r readerMock) CurrentHeader() *types.Header {
	return nil
}

func (r readerMock) CurrentFinalizedHeader() *types.Header {
	return nil
}

func (r readerMock) CurrentSafeHeader() *types.Header {
	return nil
}

func (r readerMock) GetHeader(common.Hash, uint64) *types.Header {
	return nil
}

func (r readerMock) GetHeaderByNumber(uint64) *types.Header {
	return nil
}

func (r readerMock) GetHeaderByHash(common.Hash) *types.Header {
	return nil
}

func (r readerMock) GetTd(common.Hash, uint64) *uint256.Int {
	return nil
}

func (r readerMock) FrozenBlocks() uint64 {
	return 0
}

// The thing only that changes between normal ethash checks other than POW, is difficulty
// and nonce so we are gonna test those
func TestVerifyHeaderDifficulty(t *testing.T) {
	header := &types.Header{
		Difficulty: *common.Num1,
		Time:       1,
	}

	parent := &types.Header{}

	err := VerifyHeaderWithParent(nil, header, parent)
	if !errors.Is(err, errInvalidDifficulty) {
		if err != nil {
			t.Fatalf("Merge engine should not accept non-zero difficulty, got %s", err.Error())
		} else {
			t.Fatalf("Merge engine should not accept non-zero difficulty")
		}
	}
}

func TestVerifyHeaderNonce(t *testing.T) {
	header := &types.Header{
		Nonce:      types.BlockNonce{1, 0, 0, 0, 0, 0, 0, 0},
		Difficulty: *common.Num0,
		Time:       1,
	}

	parent := &types.Header{}

	err := VerifyHeaderWithParent(nil, header, parent)
	if !errors.Is(err, errInvalidNonce) {
		if err != nil {
			t.Fatalf("Merge engine should not accept non-zero difficulty, got %s", err.Error())
		} else {
			t.Fatalf("Merge engine should not accept non-zero difficulty")
		}
	}
}

func TestVerifyHeaderRequiresSlotNumberAfterAmsterdam(t *testing.T) {
	t.Parallel()

	config := &chain.Config{
		LondonBlock:   common.NewUint64(0),
		ShanghaiTime:  common.NewUint64(0),
		CancunTime:    common.NewUint64(0),
		PragueTime:    common.NewUint64(0),
		AmsterdamTime: common.NewUint64(0),
	}
	zero := uint64(0)
	baseFee := uint256.NewInt(1)
	parent := &types.Header{
		Number:        *uint256.NewInt(0),
		Time:          1,
		GasLimit:      30_000_000,
		GasUsed:       15_000_000,
		BaseFee:       baseFee,
		BlobGasUsed:   &zero,
		ExcessBlobGas: &zero,
	}
	emptyHash := common.Hash{}
	header := &types.Header{
		Number:                *uint256.NewInt(1),
		Time:                  2,
		GasLimit:              parent.GasLimit,
		BaseFee:               new(uint256.Int).Set(baseFee),
		Difficulty:            *ProofOfStakeDifficulty,
		UncleHash:             empty.UncleHash,
		WithdrawalsHash:       &emptyHash,
		BlobGasUsed:           &zero,
		ExcessBlobGas:         &zero,
		ParentBeaconBlockRoot: &emptyHash,
		RequestsHash:          &emptyHash,
		BlockAccessListHash:   &emptyHash,
	}

	err := VerifyHeaderWithParent(config, header, parent)
	require.ErrorIs(t, err, rules.ErrMissingSlotNumber)
}

func TestVerifyHeaderBlobGasFields(t *testing.T) {
	config := &chain.Config{
		LondonBlock:  new(uint64),
		ShanghaiTime: new(uint64),
		CancunTime:   new(uint64),
		PragueTime:   common.NewUint64(1),
	}
	// At a fork boundary, excess blob gas uses the child's target.
	parent := &types.Header{
		BaseFee:       uint256.NewInt(1),
		GasLimit:      30_000_000,
		GasUsed:       15_000_000,
		BlobGasUsed:   common.NewUint64(6 * params.GasPerBlob),
		ExcessBlobGas: common.NewUint64(params.GasPerBlob),
	}
	header := &types.Header{
		Number:                *uint256.NewInt(1),
		Time:                  *config.PragueTime,
		GasLimit:              parent.GasLimit,
		BaseFee:               parent.BaseFee,
		UncleHash:             empty.UncleHash,
		WithdrawalsHash:       new(common.Hash),
		ParentBeaconBlockRoot: new(common.Hash),
		ExcessBlobGas:         common.NewUint64(params.GasPerBlob),
		RequestsHash:          new(common.Hash),
	}
	limit := config.GetMaxBlobGasPerBlock(header.Time)
	header.BlobGasUsed = &limit
	require.NoError(t, VerifyHeaderWithParent(config, header, parent))

	header.BlobGasUsed = common.NewUint64(limit + params.GasPerBlob)
	err := VerifyHeaderWithParent(config, header, parent)
	require.ErrorContains(t, err, "blobGasUsed")
	assert.ErrorIs(t, err, rules.ErrInvalidBlock)

	header.BlobGasUsed = common.NewUint64(limit - 1)
	err = VerifyHeaderWithParent(config, header, parent)
	require.ErrorContains(t, err, "multiple")
	assert.ErrorIs(t, err, rules.ErrInvalidBlock)

	header.BlobGasUsed = &limit
	header.ExcessBlobGas = new(uint64)
	err = VerifyHeaderWithParent(config, header, parent)
	require.EqualError(t, err, "invalid excessBlobGas: have 0, want 131072")
	assert.ErrorIs(t, err, rules.ErrInvalidBlock)
}

func TestNullParentBeaconBlockRootDoesNotPanic(t *testing.T) {
	chainConfig := chainspec.Mainnet.Config
	header := &types.Header{ // fake PoS header *after* Cancun fork
		Difficulty: *ProofOfStakeDifficulty,
		Time:       *chainConfig.CancunTime + 1,
	}
	logger := log.New()
	chainReader := consensuschain.NewReader(chainConfig, nil, nil, logger) // tx and blockReader don't care
	systemCallCustom := func(contract accounts.Address, data []byte, ts *state.TransactionState, header *types.Header, constCall bool) ([]byte, error) {
		return nil, nil
	}
	var intraBlockState state.TransactionState // don't care
	var tracer tracing.Hooks                   // don't care
	var eth1Engine rules.Engine
	mergeEngine := New(eth1Engine)
	err := mergeEngine.Initialize(chainConfig, chainReader, header, &intraBlockState, systemCallCustom, logger, &tracer)
	assert.NoError(t, err)
}

// withdrawalErrReader fails the account read for one address, standing in for a
// domain read failure on a cold withdrawal recipient.
type withdrawalErrReader struct {
	state.StateReader
	fail accounts.Address
	err  error
}

func (r withdrawalErrReader) ReadAccountData(addr accounts.Address) (*accounts.Account, error) {
	if addr == r.fail {
		return nil, r.err
	}
	return r.StateReader.ReadAccountData(addr)
}

// TestFinalizeWithdrawalStateErrorPropagates verifies a state failure while
// crediting a withdrawal aborts Finalize instead of silently skipping it.
func TestFinalizeWithdrawalStateErrorPropagates(t *testing.T) {
	chainConfig := chainspec.Mainnet.Config
	header := &types.Header{
		Difficulty: *ProofOfStakeDifficulty,
		Time:       *chainConfig.CancunTime + 1,
	}
	recipient := common.HexToAddress("0x2222222222222222222222222222222222222222")
	boom := errors.New("domain read failed")
	ts := state.New(withdrawalErrReader{
		StateReader: state.NewNoopReader(),
		fail:        accounts.InternAddress(recipient),
		err:         boom,
	})

	logger := log.New()
	var eth1Engine rules.Engine
	mergeEngine := New(eth1Engine)
	withdrawals := []*types.Withdrawal{{Index: 7, Address: recipient, Amount: 1_000}}
	syscall := func(accounts.Address, []byte) ([]byte, error) { return nil, nil }

	_, err := mergeEngine.Finalize(chainConfig, header, ts, nil, nil, withdrawals,
		consensuschain.NewReader(chainConfig, nil, nil, logger), syscall, false, logger)

	require.ErrorIs(t, err, boom)
	require.Contains(t, err.Error(), "withdrawal 7")
}

func depositLog(t testing.TB, seed byte) (*types.Log, []byte) {
	t.Helper()
	event := misc.DepositABI.Events["DepositEvent"]
	flat := make([]byte, 192)
	for i := range flat {
		flat[i] = seed + byte(i)
	}
	data, err := event.Inputs.Pack(flat[:48], flat[48:80], flat[80:88], flat[88:184], flat[184:])
	require.NoError(t, err)
	return &types.Log{Address: chainspec.Mainnet.Config.DepositContract, Topics: []common.Hash{event.ID}, Data: data}, flat
}

func pragueState(t testing.TB) *state.TransactionState {
	t.Helper()
	cfg := chainspec.Mainnet.Config
	ts := state.New(state.NewNoopReader())
	t.Cleanup(ts.Close)
	for _, addr := range []accounts.Address{cfg.GetWithdrawalRequestContract(), cfg.GetConsolidationRequestContract()} {
		if err := ts.SetCode(addr, []byte{0}, tracing.CodeChangeGenesis); err != nil {
			t.Error(err)
		}
	}
	return ts
}

func TestDepositLogLayout(t *testing.T) {
	deposit, want := depositLog(t, 1)
	data := deposit.Data
	require.Len(t, data, 576)
	receipts := types.Receipts{{Logs: types.Logs{deposit}}}
	for _, size := range []int{575, 577} {
		deposit.Data = make([]byte, size)
		copy(deposit.Data, data)
		got, err := misc.ParseDepositReceipts(receipts, deposit.Address)
		require.ErrorIs(t, err, misc.ErrInvalidDepositLog, "length %d", size)
		require.Nil(t, got)
	}
	deposit.Data = data
	for _, word := range []int{0, 32, 64, 96, 128, 160, 256, 320, 384, 512} {
		for _, i := range []int{word, word + 31} {
			data[i] ^= 1
			got, err := misc.ParseDepositReceipts(receipts, deposit.Address)
			require.ErrorIs(t, err, misc.ErrInvalidDepositLog, "byte %d", i)
			require.Nil(t, got)
			data[i] ^= 1
		}
	}
	data[240], data[360], data[552] = 1, 2, 3
	got, err := misc.ParseDepositReceipts(receipts, deposit.Address)
	require.NoError(t, err)
	clear(data)
	require.Equal(t, &types.FlatRequest{Type: types.DepositRequestType, RequestData: want}, got)
}

func TestFinalizeDepositRequests(t *testing.T) {
	cfg := chainspec.Mainnet.Config
	a, first := depositLog(t, 1)
	b, second := depositLog(t, 2)
	c, third := depositLog(t, 3)
	other := types.Logs{{Topics: a.Topics}, {Address: a.Address}, {Address: a.Address, Topics: []common.Hash{{}}}}
	receipts := types.Receipts{{Logs: types.Logs{a, other[0], b}}, {}, {Status: types.ReceiptStatusSuccessful, Logs: types.Logs{other[1], c, other[2]}}}
	want := types.FlatRequests{
		{Type: types.DepositRequestType, RequestData: slices.Concat(first, second, third)},
		{Type: types.WithdrawalRequestType, RequestData: []byte{1}},
		{Type: types.ConsolidationRequestType, RequestData: []byte{2}},
	}
	var calls []accounts.Address
	syscall := func(addr accounts.Address, _ []byte) ([]byte, error) {
		calls = append(calls, addr)
		return []byte{byte(len(calls))}, nil
	}
	engine := New(nil)
	ts := pragueState(t)
	header := &types.Header{Time: *cfg.PragueTime, RequestsHash: want.Hash()}
	got, err := engine.Finalize(cfg, header, ts, nil, receipts, nil, nil, syscall, false, log.New())
	require.NoError(t, err)
	require.Equal(t, want, got)
	require.Equal(t, []accounts.Address{cfg.GetWithdrawalRequestContract(), cfg.GetConsolidationRequestContract()}, calls)

	flat, err := misc.ParseDepositLogs(types.Logs{a, b, c}, cfg.DepositContract)
	require.NoError(t, err)
	require.Equal(t, &want[0], flat)

	header.RequestsHash = types.FlatRequests{}.Hash()
	empty := func(accounts.Address, []byte) ([]byte, error) { return nil, nil }
	got, err = engine.Finalize(cfg, header, ts, nil, types.Receipts{{Logs: other}}, nil, nil, empty, false, log.New())
	require.NoError(t, err)
	require.Equal(t, types.FlatRequests{}, got)
}

func TestFinalizeDepositErrors(t *testing.T) {
	cfg := chainspec.Mainnet.Config
	header := &types.Header{Number: *uint256.NewInt(7), Time: *cfg.PragueTime}
	valid, _ := depositLog(t, 1)
	bad, _ := depositLog(t, 2)
	bad.Data[0] = 1
	receipts := types.Receipts{{Logs: types.Logs{valid, bad}}, nil, nil}
	engine := New(nil)
	ts := pragueState(t)
	syscall := func(accounts.Address, []byte) ([]byte, error) {
		t.Fatal("unexpected request syscall")
		return nil, nil
	}
	got, err := engine.Finalize(cfg, header, ts, nil, receipts, nil, nil, syscall, false, log.New())
	require.Nil(t, got)
	require.EqualError(t, err, fmt.Sprintf("nil receipt: block [7 0 0 0], txId 1, receipts %s", receipts))

	got, err = engine.Finalize(cfg, header, ts, nil, receipts[:1], nil, nil, syscall, false, log.New())
	require.Nil(t, got)
	require.ErrorIs(t, err, misc.ErrInvalidDepositLog)
	require.EqualError(t, err, "error: could not parse requests logs: unable to parse deposit data: "+misc.ErrInvalidDepositLog.Error())

	got, err = engine.Finalize(cfg, header, ts, nil, receipts, nil, nil, syscall, true, log.New())
	require.NoError(t, err)
	require.Nil(t, got)

	header.Time = *cfg.PragueTime - 1
	got, err = engine.Finalize(cfg, header, ts, nil, receipts, nil, nil, syscall, false, log.New())
	require.NoError(t, err)
	require.Nil(t, got)
}

type blockDerivedL2 struct{}

func (blockDerivedL2) Name() string { return "blockderived" }

func (blockDerivedL2) ResolveRules(_, blockNum, _ uint64, r *chain.Rules) {
	if blockNum >= 20_000_000 {
		r.L2Version = 50
	} else {
		r.L2Version = 30
	}
}

func TestInitializeTracesTheRulesTheSystemCallResolves(t *testing.T) {
	for _, tc := range []struct {
		name        string
		l2          chain.L2Config
		blockNum    uint64
		wantVersion uint64
	}{
		{"version from block number, below the ladder step", blockDerivedL2{}, 15_000_000, 30},
		{"version from block number, above the ladder step", blockDerivedL2{}, 21_000_000, 50},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cancunTime := uint64(0)
			chainConfig := chain.Config{
				ChainID:    uint256.NewInt(1337),
				CancunTime: &cancunTime,
				L2:         tc.l2,
			}
			beaconRoot := common.HexToHash("0xbeac07")
			header := &types.Header{
				Difficulty:            *ProofOfStakeDifficulty,
				Number:                *uint256.NewInt(tc.blockNum),
				Time:                  1,
				ParentBeaconBlockRoot: &beaconRoot,
			}

			var seen *tracing.VMContext
			tracer := tracing.Hooks{
				OnSystemCallStartV2: func(env *tracing.VMContext) { seen = env },
			}

			logger := log.New()
			chainReader := consensuschain.NewReader(&chainConfig, nil, nil, logger)
			systemCallCustom := func(accounts.Address, []byte, *state.TransactionState, *types.Header, bool) ([]byte, error) {
				return nil, nil
			}
			var intraBlockState state.TransactionState
			var eth1Engine rules.Engine

			require.NoError(t, New(eth1Engine).Initialize(&chainConfig, chainReader, header,
				&intraBlockState, systemCallCustom, logger, &tracer))

			require.NotNil(t, seen, "the Cancun system call must reach OnSystemCallStartV2")
			require.NotNil(t, seen.Rules, "the traced context must carry the rules, not the ingredients to rebuild them")

			require.Equal(t, tc.wantVersion, seen.Rules.L2Version,
				"the traced rules must carry the version the system call's own EVM resolves")
		})
	}
}

func TestInitializeTracesHistoryStorageCall(t *testing.T) {
	chainConfig := chain.TestChainOsakaConfig.Copy()
	header := &types.Header{
		Difficulty: *ProofOfStakeDifficulty,
		Number:     *uint256.NewInt(1),
		Time:       1,
		ParentHash: common.HexToHash("0x1234"),
	}
	var intraBlockState state.TransactionState
	var callOrder []string
	tracer := tracing.Hooks{
		OnSystemCallStartV2: func(env *tracing.VMContext) {
			callOrder = append(callOrder, "start")
			require.NotNil(t, env)
			require.Same(t, chainConfig, env.ChainConfig)
			require.Same(t, &intraBlockState, env.TransactionState)
			require.Equal(t, header.Number.Uint64(), env.BlockNumber)
			require.Equal(t, header.Time, env.Time)
			require.NotNil(t, env.Rules)
			require.True(t, env.Rules.IsPrague)
		},
		OnSystemCallStart: func() { t.Fatal("legacy hook called when V2 is available") },
		OnSystemCallEnd:   func() { callOrder = append(callOrder, "end") },
	}
	syscall := func(addr accounts.Address, data []byte, ts *state.TransactionState, gotHeader *types.Header, constCall bool) ([]byte, error) {
		callOrder = append(callOrder, "call")
		require.Equal(t, params.HistoryStorageAddress, addr)
		require.Equal(t, header.ParentHash[:], data)
		require.Same(t, &intraBlockState, ts)
		require.Same(t, header, gotHeader)
		require.False(t, constCall)
		return nil, errors.New("system call failed")
	}
	require.NoError(t, New(nil).Initialize(chainConfig, readerMock{config: chainConfig}, header, &intraBlockState, syscall, log.New(), &tracer))
	require.Equal(t, []string{"start", "call", "end"}, callOrder)
}
