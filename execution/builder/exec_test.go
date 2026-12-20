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

package builder

import (
	"context"
	"fmt"
	"testing"

	mapset "github.com/deckarep/golang-set/v2"
	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/builder/buildercfg"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/txnprovider"
)

// fakeTxnProvider is a test double for txnprovider.TxnProvider that serves
// a pre-loaded slice of transactions, respecting the WithAmount option.
type fakeTxnProvider struct {
	txns []types.Transaction
	idx  int
}

func (f *fakeTxnProvider) ProvideTxns(_ context.Context, opts ...txnprovider.ProvideOption) ([]types.Transaction, error) {
	o := txnprovider.ApplyProvideOptions(opts...)
	remaining := f.txns[f.idx:]
	count := min(o.Amount, len(remaining))
	result := make([]types.Transaction, count)
	copy(result, remaining[:count])
	f.idx += count
	return result, nil
}

func TestFakeTxnProviderRespectsAmount(t *testing.T) {
	t.Parallel()

	// Create 5 dummy transactions (simple legacy txns with different nonces).
	txns := make([]types.Transaction, 5)
	for i := range txns {
		txns[i] = types.NewTransaction(uint64(i), common.Address{1}, nil, 21000, nil, nil)
	}

	provider := &fakeTxnProvider{txns: txns}

	// First call: request 3, should get 3.
	got, err := provider.ProvideTxns(context.Background(), txnprovider.WithAmount(3))
	require.NoError(t, err)
	require.Len(t, got, 3)

	// Second call: request 3, should get remaining 2.
	got, err = provider.ProvideTxns(context.Background(), txnprovider.WithAmount(3))
	require.NoError(t, err)
	require.Len(t, got, 2)

	// Third call: request any, should get 0.
	got, err = provider.ProvideTxns(context.Background(), txnprovider.WithAmount(10))
	require.NoError(t, err)
	require.Empty(t, got)
}

func TestFakeTxnProviderDefaultAmount(t *testing.T) {
	t.Parallel()

	txns := make([]types.Transaction, 3)
	for i := range txns {
		txns[i] = types.NewTransaction(uint64(i), common.Address{1}, nil, 21000, nil, nil)
	}

	provider := &fakeTxnProvider{txns: txns}

	// With no options, default Amount is math.MaxInt — should return all.
	got, err := provider.ProvideTxns(context.Background())
	require.NoError(t, err)
	require.Len(t, got, 3)
}

type frameFilterState struct {
	state.NoopReader
	account *accounts.Account
	code    []byte
}

func (s *frameFilterState) ReadAccountData(accounts.Address) (*accounts.Account, error) {
	return s.account, nil
}

func (s *frameFilterState) ReadAccountCode(accounts.Address) ([]byte, error) {
	return s.code, nil
}

func TestFrameFilterAllowsSponsoredSender(t *testing.T) {
	for _, deployed := range []bool{false, true} {
		t.Run(fmt.Sprint(deployed), func(t *testing.T) {
			sim := &frameFilterState{}
			if deployed {
				sim.account = &accounts.Account{CodeHash: accounts.InternCodeHash(common.Hash{1})}
			}
			tx := &types.FrameTransaction{
				ChainID: *chain.AllProtocolChanges.ChainID, SenderAddress: common.Address{1},
				Frames: []types.Frame{{Mode: types.FrameVerify, Flags: types.FrameApproveBoth}},
				Fees:   types.FrameFees{MaxFee: *uint256.NewInt(1)},
			}
			header := &types.Header{Number: *uint256.NewInt(1), BaseFee: uint256.NewInt(0)}
			deferred := make(nonceRetries)
			got, err := filterBadTransactions([]types.Transaction{tx}, chain.AllProtocolChanges, header, sim, deferred, log.New(), nil)
			require.NoError(t, err)
			require.Len(t, got, 1)
			require.Empty(t, deferred)
			require.Equal(t, deployed, sim.account != nil)
			if deployed {
				require.Zero(t, sim.account.Nonce)
				require.True(t, sim.account.Balance.IsZero())
			}
		})
	}
}

// A transaction signed by a retired key must not consume the nonce of a valid frame transaction.
func TestFrameFilterRejectsRetiredKey(t *testing.T) {
	t.Parallel()

	sender := accounts.InternAddress(common.Address{1})
	disabled := accounts.NewCode(types.AddressToECDSADisabledDelegation(accounts.InternAddress(common.Address{2})))
	st := &frameFilterState{
		account: &accounts.Account{Balance: *uint256.NewInt(common.Ether), CodeHash: disabled.Hash},
		code:    disabled.Bytes,
	}
	frame := &types.FrameTransaction{
		ChainID: *chain.AllProtocolChanges.ChainID, SenderAddress: sender.Value(),
		Frames: []types.Frame{{Mode: types.FrameVerify, Flags: types.FrameApproveBoth}},
		Fees:   types.FrameFees{MaxFee: *uint256.NewInt(1)},
	}
	header := &types.Header{Number: *uint256.NewInt(1), GasLimit: 30_000_000, BaseFee: uint256.NewInt(0)}

	got, err := filterBadTransactions([]types.Transaction{newTxnFrom(sender, 0, params.TxGas), frame},
		chain.AllProtocolChanges, header, st, make(nonceRetries), log.New(), nil)
	require.NoError(t, err)
	require.Equal(t, []types.Transaction{frame}, got)
}

func TestGetNextTransactionsFrameNonceRetry(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name         string
		wrapped      bool
		wantNonceGap bool
	}{
		{name: "nonce gap", wantNonceGap: true},
		{name: "current nonce with low fee"},
		{name: "wrapped current nonce with low fee", wrapped: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			sim := &frameFilterState{account: &accounts.Account{}}
			frame := &types.FrameTransaction{
				Nonce: 0, ChainID: *chain.AllProtocolChanges.ChainID, SenderAddress: common.Address{1},
				Frames: []types.Frame{{Mode: types.FrameVerify, Flags: types.FrameApproveBoth}},
				Fees:   types.FrameFees{MaxFee: *uint256.NewInt(1)},
			}
			if test.wantNonceGap {
				frame.Nonce = 1
			}
			var tx types.Transaction = frame
			if test.wrapped {
				tx = &types.FrameTxWrapper{FrameTransaction: frame}
			}
			header := &types.Header{Number: *uint256.NewInt(1), GasLimit: 30_000_000, BaseFee: uint256.NewInt(2)}
			cfg := BuilderExecCfg{
				builderState: BuilderState{BuiltBlock: &exec.AssembledBlock{Header: header}},
				chainConfig:  chain.AllProtocolChanges,
				txnProvider:  &fakeTxnProvider{txns: []types.Transaction{tx}},
			}
			yielded := mapset.NewSet[[32]byte](tx.Hash())
			deferred := make(nonceRetries)
			got, provided, err := getNextTransactions(t.Context(), cfg, protocol.GasUsed{}, 1, 0, yielded, deferred, sim, log.New(), nil)
			require.NoError(t, err)
			require.Empty(t, got)
			require.Equal(t, 1, provided)
			require.True(t, yielded.Contains(tx.Hash()))
			sender, _ := tx.GetSender()
			if test.wantNonceGap {
				require.Equal(t, []deferredTxn{{hash: tx.Hash(), nonce: tx.GetNonce()}}, deferred[sender])
			} else {
				require.Empty(t, deferred)
			}
		})
	}
}

func TestFrameFilterBlobFeeBudget(t *testing.T) {
	t.Parallel()
	for _, shortfall := range []uint64{0, 1} {
		t.Run(fmt.Sprint(shortfall), func(t *testing.T) {
			header := &types.Header{Number: *uint256.NewInt(1), Time: 1, BaseFee: uint256.NewInt(2), ExcessBlobGas: new(uint64)}
			blobBaseFee, err := misc.GetBlobGasPrice(chain.AllProtocolChanges, *header.ExcessBlobGas, header.Time)
			require.NoError(t, err)
			frame := &types.FrameTransaction{
				ChainID: *chain.AllProtocolChanges.ChainID, SenderAddress: common.Address{1},
				Frames:              []types.Frame{{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 100_000, State: 40_000}}},
				BlobVersionedHashes: []common.Hash{{1}},
			}
			frame.Fees.MaxFee.Mul(uint256.NewInt(frame.GetGasLimit()), header.BaseFee)
			blobCost := new(uint256.Int).Mul(uint256.NewInt(frame.GetBlobGas()), &blobBaseFee)
			frame.Fees.MaxFee.Add(&frame.Fees.MaxFee, blobCost)
			frame.Fees.MaxFee.SubUint64(&frame.Fees.MaxFee, shortfall)
			frame.Fees.TipCap.AddUint64(&frame.Fees.MaxFee, 1)
			sim := &frameFilterState{account: &accounts.Account{}}
			got, err := filterBadTransactions([]types.Transaction{frame}, chain.AllProtocolChanges, header, sim, make(nonceRetries), log.New(), nil)
			require.NoError(t, err)
			if shortfall == 0 {
				require.Equal(t, []types.Transaction{frame}, got)
			} else {
				require.Empty(t, got)
			}
		})
	}
}

func TestGetNextTransactionsFrameReleasesNonceGap(t *testing.T) {
	t.Parallel()
	// CREATE can advance the account past the waiting nonce.
	for _, test := range []struct {
		name        string
		wrapped     bool
		postNonce   uint64
		wantRetry   bool
		wantPending bool
	}{
		{name: "account nonce", postNonce: 1, wantRetry: true},
		{name: "account nonce with create", postNonce: 2},
		{name: "rejected frame", postNonce: 0, wantPending: true},
		{name: "wrapped frame with create", wrapped: true, postNonce: 2},
	} {
		t.Run(test.name, func(t *testing.T) {
			sender := accounts.InternAddress(common.Address{1})
			st := newFundedState(sender)
			gapped := newTxnFrom(sender, 1, params.TxGas)
			frame := &types.FrameTransaction{
				ChainID: *chain.AllProtocolChanges.ChainID, SenderAddress: sender.Value(),
				Frames: []types.Frame{{Mode: types.FrameVerify, Flags: types.FrameApproveBoth}},
			}
			frame.Fees.MaxFee.SetUint64(frame.GetGasLimit())
			var tx types.Transaction = frame
			if test.wrapped {
				tx = &types.FrameTxWrapper{FrameTransaction: frame}
			}
			header := &types.Header{Number: *uint256.NewInt(1), GasLimit: 30_000_000, BaseFee: uint256.NewInt(1)}
			cfg := BuilderExecCfg{
				builderState: BuilderState{BuiltBlock: &exec.AssembledBlock{Header: header}},
				chainConfig:  chain.AllProtocolChanges,
				txnProvider:  &prioritisedProvider{ordered: []types.Transaction{gapped, tx}},
			}
			yielded := mapset.NewSet[[32]byte]()
			deferred := make(nonceRetries)
			got, _, err := getNextTransactions(t.Context(), cfg, protocol.GasUsed{}, 1, 0, yielded, deferred, st, log.New(), nil)
			require.NoError(t, err)
			require.Empty(t, got)
			require.Equal(t, []deferredTxn{{hash: gapped.Hash(), nonce: gapped.GetNonce()}}, deferred[sender])
			got, _, err = getNextTransactions(t.Context(), cfg, protocol.GasUsed{}, 1, 0, yielded, deferred, st, log.New(), nil)
			require.NoError(t, err)
			require.Equal(t, []types.Transaction{tx}, got)
			require.True(t, yielded.Contains(gapped.Hash()), "selection alone must not release the successor")
			st.accounts[sender].Nonce = test.postNonce
			released, err := deferred.releaseReady(yielded, st)
			require.NoError(t, err)
			require.Equal(t, test.wantRetry, released)
			require.Equal(t, !test.wantRetry, yielded.Contains(gapped.Hash()))
			require.Equal(t, test.wantPending, len(deferred[sender]) != 0)
		})
	}
}

// prioritisedProvider mimics the txpool's best(): it walks a fixed priority order, skips IDs in
// the filter and adds every returned txn to it. withheld is left out of the first call, the way
// best() skips a txn that does not fit the gas or blob budget left in a call.
type prioritisedProvider struct {
	ordered  []types.Transaction
	withheld types.Transaction
	served   []types.Transaction
}

func (p *prioritisedProvider) ProvideTxns(_ context.Context, opts ...txnprovider.ProvideOption) ([]types.Transaction, error) {
	o := txnprovider.ApplyProvideOptions(opts...)
	firstCall := len(p.served) == 0
	var out []types.Transaction
	for _, txn := range p.ordered {
		if len(out) == o.Amount {
			break
		}
		h := txn.Hash()
		if o.TxnIdsFilter.Contains(h) || firstCall && txn == p.withheld {
			continue
		}
		out = append(out, txn)
		o.TxnIdsFilter.Add(h)
	}
	p.served = append(p.served, out...)
	return out, nil
}

type accountsState struct {
	state.StateReader
	accounts map[accounts.Address]*accounts.Account
}

func (s *accountsState) ReadAccountData(a accounts.Address) (*accounts.Account, error) {
	return s.accounts[a], nil
}

func newFundedState(addrs ...accounts.Address) *accountsState {
	st := &accountsState{accounts: map[accounts.Address]*accounts.Account{}}
	for _, a := range addrs {
		st.accounts[a] = &accounts.Account{Balance: *uint256.NewInt(1e18), CodeHash: accounts.EmptyCodeHash}
	}
	return st
}

func newTxnFrom(from accounts.Address, nonce, gas uint64) types.Transaction {
	txn := types.NewTransaction(nonce, common.Address{0xc}, uint256.NewInt(0), gas, uint256.NewInt(1), nil)
	txn.SetSender(from)
	return txn
}

// pollTxns calls getNextTransactions a few times, the way execBlock polls until the build deadline.
func pollTxns(t *testing.T, provider txnprovider.TxnProvider, st *accountsState) []types.Transaction {
	t.Helper()
	header := &types.Header{Number: *uint256.NewInt(1), GasLimit: 30_000_000, BaseFee: uint256.NewInt(1)}
	cfg := BuilderExecCfg{
		builderState: BuilderState{BuilderConfig: &buildercfg.BuilderConfig{}, BuiltBlock: &exec.AssembledBlock{Header: header}},
		chainConfig:  chain.AllProtocolChanges,
		txnProvider:  provider,
	}
	yielded := mapset.NewSet[[32]byte]()
	deferred := make(nonceRetries)
	var got []types.Transaction
	for range 5 {
		txns, _, err := getNextTransactions(context.Background(), cfg, protocol.GasUsed{}, txnBatchSize, 0,
			yielded, deferred, st, log.New(), &filtrationStats{})
		require.NoError(t, err)
		got = append(got, txns...)
		for _, txn := range txns {
			sender, _ := txn.GetSender()
			st.accounts[sender].Nonce++
		}
		_, err = deferred.releaseReady(yielded, st)
		require.NoError(t, err)
	}
	return got
}

func TestGetNextTransactionsReachesExecutableTxnBehindNonceTooHighBatch(t *testing.T) {
	t.Parallel()

	stuck := accounts.InternAddress(common.Address{0xa})
	ready := accounts.InternAddress(common.Address{0xb})
	var ordered []types.Transaction
	for nonce := uint64(1); nonce <= txnBatchSize; nonce++ {
		ordered = append(ordered, newTxnFrom(stuck, nonce, 21_000))
	}
	executable := newTxnFrom(ready, 0, 21_000)
	ordered = append(ordered, executable)

	got := pollTxns(t, &prioritisedProvider{ordered: ordered}, newFundedState(stuck, ready))

	require.Len(t, got, 1)
	require.Equal(t, executable.Hash(), got[0].Hash())
}

func TestGetNextTransactionsReconsidersNonceTooHighTxnAfterGapIsFilled(t *testing.T) {
	t.Parallel()

	sender := accounts.InternAddress(common.Address{0xa})
	first := newTxnFrom(sender, 0, params.TxGas)
	second := newTxnFrom(sender, 1, params.TxGas)
	provider := &prioritisedProvider{ordered: []types.Transaction{first, second}, withheld: first}

	got := pollTxns(t, provider, newFundedState(sender))

	require.Len(t, got, 2)
	require.Equal(t, first.Hash(), got[0].Hash())
	require.Equal(t, second.Hash(), got[1].Hash())
}

func TestGetNextTransactionsKeepsStaleAndFutureNoncesYielded(t *testing.T) {
	t.Parallel()

	sender := accounts.InternAddress(common.Address{0xa})
	st := newFundedState(sender)
	st.accounts[sender].Nonce = 1
	first := newTxnFrom(sender, 1, params.TxGas)
	alternative := newTxnFrom(sender, 1, 2*params.TxGas)
	stale := newTxnFrom(sender, 0, params.TxGas)
	gapped := newTxnFrom(sender, 3, params.TxGas)
	provider := &prioritisedProvider{ordered: []types.Transaction{first, alternative, stale, gapped}}

	got := pollTxns(t, provider, st)

	require.Equal(t, []types.Transaction{first}, got)
	require.Equal(t, provider.ordered, provider.served)
}

func TestNonceRetriesReleaseConsecutiveNonces(t *testing.T) {
	t.Parallel()

	sender := accounts.InternAddress(common.Address{1})
	st := newFundedState(sender)
	st.accounts[sender].Nonce = 1
	stale := newTxnFrom(sender, 0, params.TxGas)
	first := newTxnFrom(sender, 1, params.TxGas)
	second := newTxnFrom(sender, 2, params.TxGas)
	alternative := newTxnFrom(sender, 2, 2*params.TxGas)
	gapped := newTxnFrom(sender, 4, params.TxGas)

	retries := make(nonceRetries)
	yielded := mapset.NewSet[[32]byte]()
	for _, txn := range []types.Transaction{second, gapped, first, stale, alternative} {
		retries.add(txn)
		yielded.Add(txn.Hash())
	}

	released, err := retries.releaseReady(yielded, st)
	require.NoError(t, err)
	require.True(t, released)
	require.ElementsMatch(t, [][32]byte{stale.Hash(), gapped.Hash()}, yielded.ToSlice())
	require.Equal(t, []deferredTxn{{hash: gapped.Hash(), nonce: 4}}, retries[sender])
}

func TestNonceRetriesReleaseOneBatchAtATime(t *testing.T) {
	t.Parallel()

	sender := accounts.InternAddress(common.Address{1})
	st := newFundedState(sender)
	retries := make(nonceRetries)
	yielded := mapset.NewSet[[32]byte]()
	for nonce := uint64(0); nonce <= txnBatchSize; nonce++ {
		txn := newTxnFrom(sender, nonce, params.TxGas)
		retries.add(txn)
		yielded.Add(txn.Hash())
	}

	released, err := retries.releaseReady(yielded, st)
	require.NoError(t, err)
	require.True(t, released)
	require.Equal(t, 1, yielded.Cardinality())
	require.True(t, yielded.ContainsOne(newTxnFrom(sender, txnBatchSize, params.TxGas).Hash()))

	st.accounts[sender].Nonce = txnBatchSize
	released, err = retries.releaseReady(yielded, st)
	require.NoError(t, err)
	require.True(t, released)
	require.True(t, yielded.IsEmpty())
	require.Empty(t, retries)
}

func TestFilterBadTransactionsDefersNonceGapsAndPredictedFailures(t *testing.T) {
	t.Parallel()

	sender := accounts.InternAddress(common.Address{0xa})
	unfunded := accounts.InternAddress(common.Address{0xb})
	st := newFundedState(sender)
	st.accounts[sender].Nonce = 1
	st.accounts[sender].Balance.SetUint64(2 * params.TxGas)
	before := *st.accounts[sender]
	tooLow := newTxnFrom(sender, 0, params.TxGas)
	tooExpensive := newTxnFrom(sender, 1, 3*params.TxGas)
	accepted1 := newTxnFrom(sender, 1, params.TxGas)
	accepted2 := newTxnFrom(sender, 2, params.TxGas)
	alternative := newTxnFrom(sender, 1, 2*params.TxGas)
	afterPredictedSpend := newTxnFrom(sender, 3, params.TxGas)
	tooHigh := newTxnFrom(sender, 4, params.TxGas)
	noAccount := newTxnFrom(unfunded, 0, params.TxGas)
	header := &types.Header{Number: *uint256.NewInt(1), GasLimit: 30_000_000, BaseFee: uint256.NewInt(1)}

	txns := []types.Transaction{tooHigh, accepted2, tooLow, noAccount, tooExpensive, accepted1, alternative, afterPredictedSpend}
	var stats filtrationStats
	deferred := make(nonceRetries)
	filtered, err := filterBadTransactions(txns, chain.AllProtocolChanges, header, st, deferred, log.New(), &stats)

	require.NoError(t, err)
	require.Equal(t, []types.Transaction{accepted1, accepted2}, filtered)
	require.Len(t, deferred, 1)
	require.ElementsMatch(t, []deferredTxn{
		{hash: tooHigh.Hash(), nonce: tooHigh.GetNonce()},
		{hash: alternative.Hash(), nonce: alternative.GetNonce()},
		{hash: afterPredictedSpend.Hash(), nonce: afterPredictedSpend.GetNonce()},
	}, deferred[sender])
	require.Equal(t, 1, stats.balanceTooLow)
	require.Equal(t, before, *st.accounts[sender])
}

func TestGetNextTransactionsWithoutTxnProviderYieldsNothing(t *testing.T) {
	t.Parallel()

	got := pollTxns(t, nil, newFundedState())

	require.Empty(t, got)
}
