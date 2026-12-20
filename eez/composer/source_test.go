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

package composer

import (
	"context"
	"crypto/ecdsa"
	"encoding/binary"
	"errors"
	"slices"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez/protocol"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
)

// memState is a state reader over maps.
type memState struct {
	accounts map[common.Address]*accounts.Account
	code     map[common.Address][]byte
	storage  map[[2]common.Hash]uint256.Int
}

func newMemState() *memState {
	return &memState{accounts: map[common.Address]*accounts.Account{}, code: map[common.Address][]byte{}, storage: map[[2]common.Hash]uint256.Int{}}
}

func (m *memState) fund(a common.Address, wei uint64) {
	acc := accounts.NewAccount()
	acc.Balance.SetUint64(wei)
	m.accounts[a] = &acc
}

func (m *memState) deploy(a common.Address, code []byte) {
	acc := accounts.NewAccount()
	acc.CodeHash = accounts.InternCodeHash(crypto.Keccak256Hash(code))
	acc.Incarnation = 1
	m.accounts[a] = &acc
	m.code[a] = code
}

func (m *memState) set(a common.Address, key, value common.Hash) {
	var v uint256.Int
	v.SetBytes32(value[:])
	m.storage[[2]common.Hash{common.BytesToHash(a[:]), key}] = v
}

func (m *memState) ReadAccountData(a accounts.Address) (*accounts.Account, error) {
	return m.ReadAccountByPlainAddr(a.Value())
}

func (m *memState) ReadAccountByPlainAddr(a common.Address) (*accounts.Account, error) {
	if acc := m.accounts[a]; acc != nil {
		c := *acc
		return &c, nil
	}
	return nil, nil
}

func (m *memState) HasAccount(a common.Address) (bool, error) { return m.accounts[a] != nil, nil }

func (m *memState) ReadAccountDataForDebug(a accounts.Address) (*accounts.Account, error) {
	return m.ReadAccountData(a)
}

func (m *memState) ReadAccountStorage(a accounts.Address, k accounts.StorageKey) (uint256.Int, bool, error) {
	addr := a.Value()
	v, ok := m.storage[[2]common.Hash{common.BytesToHash(addr[:]), k.Value()}]
	return v, ok, nil
}

func (m *memState) ReadAccountCode(a accounts.Address) ([]byte, error) { return m.code[a.Value()], nil }

func (m *memState) ReadAccountCodeSize(a accounts.Address) (int, error) {
	return len(m.code[a.Value()]), nil
}

func (m *memState) ReadAccountIncarnation(a accounts.Address) (uint64, error) {
	if acc := m.accounts[a.Value()]; acc != nil {
		return acc.Incarnation, nil
	}
	return 0, nil
}

func (m *memState) SetTrace(bool, string) {}
func (m *memState) Trace() bool           { return false }
func (m *memState) TracePrefix() string   { return "" }

// failing fails the reads of addr once armed: of only's kind when set,
// "account", "storage", "code" or "size", else all.
type failing struct {
	state.StateReader
	addr  common.Address
	armed bool
	only  string
}

var errDown = errors.New("state unavailable")

// anyAddress has failing fail the reads of every address.
var anyAddress = common.HexToAddress("0xffffffffffffffffffffffffffffffffffffffff")

func (f *failing) fail(a common.Address, kind string) error {
	if f.armed && (a == f.addr || f.addr == anyAddress) && (f.only == "" || f.only == kind) {
		return errDown
	}
	return nil
}

func (f *failing) ReadAccountData(a accounts.Address) (*accounts.Account, error) {
	if err := f.fail(a.Value(), "account"); err != nil {
		return nil, err
	}
	return f.StateReader.ReadAccountData(a)
}

func (f *failing) ReadAccountStorage(a accounts.Address, k accounts.StorageKey) (uint256.Int, bool, error) {
	if err := f.fail(a.Value(), "storage"); err != nil {
		return uint256.Int{}, false, err
	}
	return f.StateReader.ReadAccountStorage(a, k)
}

func (f *failing) ReadAccountCode(a accounts.Address) ([]byte, error) {
	if err := f.fail(a.Value(), "code"); err != nil {
		return nil, err
	}
	return f.StateReader.ReadAccountCode(a)
}

func (f *failing) ReadAccountCodeSize(a accounts.Address) (int, error) {
	if err := f.fail(a.Value(), "size"); err != nil {
		return 0, err
	}
	return f.StateReader.ReadAccountCodeSize(a)
}

func (f *failing) ReadAccountIncarnation(a accounts.Address) (uint64, error) {
	if err := f.fail(a.Value(), "account"); err != nil {
		return 0, err
	}
	return f.StateReader.ReadAccountIncarnation(a)
}

// overlay reads m's accounts, code and storage over base's.
type overlay struct {
	state.StateReader
	m *memState
}

func (o *overlay) ReadAccountData(a accounts.Address) (*accounts.Account, error) {
	if o.m.accounts[a.Value()] != nil {
		return o.m.ReadAccountData(a)
	}
	return o.StateReader.ReadAccountData(a)
}

func (o *overlay) ReadAccountStorage(a accounts.Address, k accounts.StorageKey) (uint256.Int, bool, error) {
	addr := a.Value()
	if v, ok := o.m.storage[[2]common.Hash{common.BytesToHash(addr[:]), k.Value()}]; ok {
		return v, true, nil
	}
	return o.StateReader.ReadAccountStorage(a, k)
}

func (o *overlay) ReadAccountCode(a accounts.Address) ([]byte, error) {
	if code, ok := o.m.code[a.Value()]; ok {
		return code, nil
	}
	return o.StateReader.ReadAccountCode(a)
}

func (o *overlay) ReadAccountCodeSize(a accounts.Address) (int, error) {
	if code, ok := o.m.code[a.Value()]; ok {
		return len(code), nil
	}
	return o.StateReader.ReadAccountCodeSize(a)
}

func (o *overlay) ReadAccountIncarnation(a accounts.Address) (uint64, error) {
	if o.m.accounts[a.Value()] != nil {
		return o.m.ReadAccountIncarnation(a)
	}
	return o.StateReader.ReadAccountIncarnation(a)
}

// lastHash reads BLOCKHASH(NUMBER-1).
var lastHash = []byte{0x43, 0x60, 0x01, 0x90, 0x03, 0x40, 0x50}

// proxyWord is authorizedProxies' word of a proxy for target on rollup.
func proxyWord(target common.Address, rollup uint64) common.Hash {
	var w common.Hash
	binary.BigEndian.PutUint64(w[3:11], rollup)
	copy(w[11:31], target[:])
	w[31] = 1
	return w
}

func push20(a common.Address) []byte { return append([]byte{0x73}, a[:]...) }

// callTo calls a with no data or value, dropping the outcome.
func callTo(a common.Address) []byte {
	return slices.Concat([]byte{0x5f, 0x5f, 0x5f, 0x5f, 0x5f}, push20(a), []byte{0x5a, 0xf1, 0x50})
}

// staticCallTo calls a statically with no data, dropping the outcome.
func staticCallTo(a common.Address) []byte {
	return slices.Concat([]byte{0x5f, 0x5f, 0x5f, 0x5f}, push20(a), []byte{0x5a, 0xfa, 0x50})
}

// forward calls a with the calldata and value it got, then returns 32 bytes
// of the output; with revert it reverts instead.
func forward(a common.Address, revert bool) []byte {
	code := slices.Concat([]byte{0x36, 0x5f, 0x5f, 0x37, 0x60, 0x20, 0x5f, 0x36, 0x5f, 0x34}, push20(a), []byte{0x5a, 0xf1, 0x50})
	if revert {
		return append(code, 0x5f, 0x5f, 0xfd)
	}
	return append(code, 0x60, 0x20, 0x5f, 0xf3)
}

var (
	manager    = common.HexToAddress("0xeeee000000000000000000000000000000000001")
	proxy      = common.HexToAddress("0xaaaa000000000000000000000000000000000001")
	late       = common.HexToAddress("0xaaaa000000000000000000000000000000000002")
	target     = common.HexToAddress("0x7777000000000000000000000000000000000001")
	lateTarget = common.HexToAddress("0x7777000000000000000000000000000000000002")
	forwarder  = common.HexToAddress("0xc000000000000000000000000000000000000001")
	reverter   = common.HexToAddress("0xc000000000000000000000000000000000000002")
	catcher    = common.HexToAddress("0xc000000000000000000000000000000000000003")
	twice      = common.HexToAddress("0xc000000000000000000000000000000000000004")
	static     = common.HexToAddress("0xc000000000000000000000000000000000000005")
	unproxied  = common.HexToAddress("0xc000000000000000000000000000000000000006")
	registrar  = common.HexToAddress("0xc000000000000000000000000000000000000007")
	nobody     = common.HexToAddress("0xc000000000000000000000000000000000000008")
	// invalider calls the proxy, then hits INVALID.
	invalider = common.HexToAddress("0xc000000000000000000000000000000000000009")
	// spender sends its balance through the proxy twice.
	spender = common.HexToAddress("0xc00000000000000000000000000000000000000a")
)

type sourceFixture struct {
	key    *ecdsa.PrivateKey
	sender common.Address
	src    *Source
	state  *memState
}

func newSourceFixture(t *testing.T) *sourceFixture {
	t.Helper()
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	f := &sourceFixture{key: key, sender: crypto.PubkeyToAddress(key.PublicKey), state: newMemState()}
	m := f.state
	m.fund(f.sender, 1e18)
	m.deploy(manager, slices.Concat([]byte{0x7f}, func() []byte { w := proxyWord(lateTarget, 1); return w[:] }(),
		[]byte{0x7f}, func() []byte { k := protocol.ProxyKey(late); return k[:] }(), []byte{0x55, 0x00}))
	m.set(manager, protocol.ProxyKey(proxy), proxyWord(target, 1))
	m.deploy(forwarder, forward(proxy, false))
	m.deploy(reverter, forward(proxy, true))
	m.deploy(catcher, append(callTo(reverter), 0x00))
	m.deploy(twice, slices.Concat(callTo(proxy), callTo(proxy), []byte{0x00}))
	m.deploy(static, slices.Concat([]byte{0x5f, 0x5f, 0x5f, 0x5f}, push20(proxy), []byte{0x5a, 0xfa, 0x50, 0x00}))
	m.deploy(unproxied, append(callTo(nobody), 0x00))
	m.deploy(invalider, append(callTo(proxy), 0xfe))
	m.deploy(registrar, slices.Concat(callTo(manager), callTo(late), []byte{0x00}))
	spend := slices.Concat([]byte{0x5f, 0x5f, 0x5f, 0x5f, 0x47}, push20(proxy), []byte{0x5a, 0xf1, 0x50})
	m.deploy(spender, slices.Concat(spend, spend, []byte{0x00}))
	header := &types.Header{Number: *uint256.NewInt(100), Time: 1_800_000_000, GasLimit: 30_000_000, BaseFee: uint256.NewInt(1), Extra: []byte{}}
	f.src = NewSource(chain.TestChainOsakaConfig, header, m, func(uint64) (common.Hash, error) { return common.Hash{}, nil }, manager, 0)
	return f
}

func (f *sourceFixture) tx(t *testing.T, nonce uint64, to common.Address, value uint64, data []byte) types.Transaction {
	t.Helper()
	tx := &types.DynamicFeeTransaction{CommonTx: types.CommonTx{Nonce: nonce, GasLimit: 1_000_000, To: &to, Data: data}, ChainID: *uint256.MustFromBig(chain.TestChainOsakaConfig.ChainID.ToBig())}
	tx.Value.SetUint64(value)
	tx.FeeCap.SetUint64(10)
	tx.TipCap.SetUint64(1)
	signed, err := types.SignTx(tx, *types.LatestSignerForChainID(&tx.ChainID), f.key)
	require.NoError(t, err)
	return signed
}

func (f *sourceFixture) nonce(t *testing.T) uint64 {
	t.Helper()
	n, err := f.src.ibs.GetNonce(accounts.InternAddress(f.sender))
	require.NoError(t, err)
	return n
}

// echo answers every call with 0xbeef, keeping the calls.
type echo struct{ calls []*Call }

func (e *echo) dispatch(c *Call) ([]byte, error) {
	e.calls = append(e.calls, c)
	return []byte{0xbe, 0xef}, nil
}

func TestSourceDispatchesProxyCalls(t *testing.T) {
	f := newSourceFixture(t)
	e := &echo{}
	calls, err := f.src.Run(t.Context(), f.tx(t, 0, forwarder, 5, []byte{0x12, 0x34}), e.dispatch, nil)
	require.NoError(t, err)
	want := &Call{Target: target, RollupID: 1, Source: forwarder, SourceRollup: 0, Data: []byte{0x12, 0x34}, Return: []byte{0xbe, 0xef}}
	want.Value.SetUint64(5)
	require.Equal(t, []*Call{want}, calls)
	require.Equal(t, e.calls, calls)
	for a, want := range map[common.Address]uint64{proxy: 0, forwarder: 0, manager: 5} {
		balance, err := f.src.ibs.GetBalance(accounts.InternAddress(a))
		require.NoError(t, err)
		require.Equal(t, want, balance.Uint64(), "the proxy forwards the value to the manager: %s", a)
	}
	require.Equal(t, uint64(1), f.nonce(t), "kept")
}

// TestSourceMovesTheValue: a caller whose balance went through a proxy has
// none left, as on its chain, where the proxy forwards it.
func TestSourceMovesTheValue(t *testing.T) {
	f := newSourceFixture(t)
	calls, err := f.src.Run(t.Context(), f.tx(t, 0, spender, 5, nil), (&echo{}).dispatch, nil)
	require.NoError(t, err)
	require.Len(t, calls, 2)
	require.Equal(t, uint64(5), calls[0].Value.Uint64())
	require.Zero(t, calls[1].Value.Uint64(), "nothing left for the second")
}

// TestSourceRefundsEachRunItsOwn: a refund one run earns is not the next
// run's, which pays what it pays alone.
func TestSourceRefundsEachRunItsOwn(t *testing.T) {
	clearer := common.HexToAddress("0xc0000000000000000000000000000000000000ff")
	// cost returns what a forwarder call costs the sender, after a run that
	// clears a slot when clearFirst.
	cost := func(clearFirst bool) uint64 {
		f := newSourceFixture(t)
		f.state.deploy(clearer, slices.Concat([]byte{0x5f, 0x5f, 0x55}, callTo(proxy), []byte{0x00}))
		f.state.set(clearer, common.Hash{}, common.Hash{31: 1})
		if clearFirst {
			_, err := f.src.Run(t.Context(), f.tx(t, 0, clearer, 0, nil), (&echo{}).dispatch, nil)
			require.NoError(t, err)
		}
		sender := accounts.InternAddress(f.sender)
		before, err := f.src.ibs.GetBalance(sender)
		require.NoError(t, err)
		_, err = f.src.Run(t.Context(), f.tx(t, f.nonce(t), forwarder, 0, nil), (&echo{}).dispatch, nil)
		require.NoError(t, err)
		after, err := f.src.ibs.GetBalance(sender)
		require.NoError(t, err)
		return new(uint256.Int).Sub(&before, &after).Uint64()
	}
	require.Equal(t, cost(false), cost(true))
}

// TestSourceStopsOnCancellation: a run whose context ends, before or while
// it executes, fails with the context's error and keeps nothing: the
// transaction may compose later.
func TestSourceStopsOnCancellation(t *testing.T) {
	t.Run("before", func(t *testing.T) {
		f := newSourceFixture(t)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err := f.src.Run(ctx, f.tx(t, 0, forwarder, 5, []byte{0x12, 0x34}), (&echo{}).dispatch, nil)
		require.ErrorIs(t, err, context.Canceled)
		require.False(t, IsPoison(err))
		require.Zero(t, f.nonce(t))
	})
	t.Run("while it runs", func(t *testing.T) {
		f := newSourceFixture(t)
		ctx, cancel := context.WithCancel(t.Context())
		e := &echo{}
		dispatch := func(c *Call) ([]byte, error) {
			cancel()
			return e.dispatch(c)
		}
		_, err := f.src.Run(ctx, f.tx(t, 0, forwarder, 5, []byte{0x12, 0x34}), dispatch, nil)
		require.ErrorIs(t, err, context.Canceled)
		require.False(t, IsPoison(err))
		require.Zero(t, f.nonce(t))
	})
}

func TestSourceCalls(t *testing.T) {
	for _, c := range []struct {
		name  string
		to    common.Address
		calls []common.Address
		err   error
	}{
		{"two calls", twice, []common.Address{target, target}, nil},
		{"a proxy registered in the transaction", registrar, []common.Address{lateTarget}, nil},
		{"a reverted caller", reverter, nil, ErrRevertedCall},
		{"a caught revert", catcher, nil, ErrRevertedCall},
		{"a caller failing without revert", invalider, nil, ErrRevertedCall},
		{"a static call", static, nil, ErrNoCalls},
		{"no proxy", unproxied, nil, ErrNoCalls},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newSourceFixture(t)
			calls, err := f.src.Run(t.Context(), f.tx(t, 0, c.to, 0, nil), (&echo{}).dispatch, nil)
			if c.err != nil {
				require.ErrorIs(t, err, c.err)
				require.True(t, IsPoison(err))
				require.Zero(t, f.nonce(t), "discarded")
				return
			}
			require.NoError(t, err)
			var targets []common.Address
			for _, call := range calls {
				targets = append(targets, call.Target)
			}
			require.Equal(t, c.calls, targets)
		})
	}
}

func TestSourceRefuses(t *testing.T) {
	t.Run("an invalid transaction is poison", func(t *testing.T) {
		f := newSourceFixture(t)
		_, err := f.src.Run(t.Context(), f.tx(t, 5, forwarder, 0, nil), (&echo{}).dispatch, nil)
		require.True(t, IsPoison(err), err)
	})
	t.Run("a failed dispatch ends the dispatching", func(t *testing.T) {
		f := newSourceFixture(t)
		down := errors.New("rollup unavailable")
		dispatched := 0
		_, err := f.src.Run(t.Context(), f.tx(t, 0, twice, 0, nil), func(*Call) ([]byte, error) { dispatched++; return nil, down }, nil)
		require.ErrorIs(t, err, down)
		require.Equal(t, 1, dispatched)
	})
	t.Run("a dispatch failure is the dispatcher's", func(t *testing.T) {
		f := newSourceFixture(t)
		down := errors.New("rollup unavailable")
		_, err := f.src.Run(t.Context(), f.tx(t, 0, forwarder, 0, nil), func(*Call) ([]byte, error) { return nil, down }, nil)
		require.ErrorIs(t, err, down)
		require.False(t, IsPoison(err))
		require.Zero(t, f.nonce(t), "discarded")
	})
	t.Run("a refused transaction leaves no trace", func(t *testing.T) {
		f := newSourceFixture(t)
		_, err := f.src.Run(t.Context(), f.tx(t, 0, forwarder, 0, nil), (&echo{}).dispatch, nil)
		require.NoError(t, err)
		_, err = f.src.Run(t.Context(), f.tx(t, 1, reverter, 0, nil), (&echo{}).dispatch, nil)
		require.Error(t, err)
		_, err = f.src.Run(t.Context(), f.tx(t, 1, forwarder, 0, nil), (&echo{}).dispatch, nil)
		require.NoError(t, err)
		require.Equal(t, uint64(2), f.nonce(t))
	})
	sizer := common.HexToAddress("0xc0000000000000000000000000000000000000ab")
	for _, c := range []struct {
		name string
		addr common.Address
		only string
		to   common.Address
	}{
		{"the sender", common.Address{}, "", forwarder},
		{"the called contract's code", forwarder, "code", forwarder},
		{"the manager's storage", manager, "storage", forwarder},
		{"a contract's code size", static, "size", sizer},
	} {
		t.Run("a failed read of "+c.name+" is transient", func(t *testing.T) {
			f := newSourceFixture(t)
			// EXTCODESIZE(static), then the forwarder's call.
			f.state.deploy(sizer, slices.Concat(push20(static), []byte{0x3b, 0x50}, forward(proxy, false)))
			addr := c.addr
			if addr == (common.Address{}) {
				addr = f.sender
			}
			src := NewSource(chain.TestChainOsakaConfig, f.src.header, &failing{StateReader: f.state, addr: addr, armed: true, only: c.only}, f.src.blockHash, manager, 0)
			_, err := src.Run(t.Context(), f.tx(t, 0, c.to, 0, nil), (&echo{}).dispatch, nil)
			require.ErrorIs(t, err, ErrStateRead)
			require.ErrorIs(t, err, errDown)
			require.False(t, IsPoison(err), err)
			_, err = src.Nonce(addr)
			require.ErrorIs(t, err, ErrStateRead)
		})
	}
	t.Run("a failed block hash lookup is transient", func(t *testing.T) {
		f := newSourceFixture(t)
		hasher := common.HexToAddress("0xc0000000000000000000000000000000000000aa")
		f.state.deploy(hasher, append(slices.Clone(lastHash), forward(proxy, false)...))
		src := NewSource(chain.TestChainOsakaConfig, f.src.header, f.state, func(uint64) (common.Hash, error) { return common.Hash{}, errDown }, manager, 0)
		_, err := src.Run(t.Context(), f.tx(t, 0, hasher, 0, nil), (&echo{}).dispatch, nil)
		require.ErrorIs(t, err, ErrStateRead)
		require.ErrorIs(t, err, errDown)
		require.False(t, IsPoison(err), err)
	})
	t.Run("a transaction its caller refuses leaves no trace", func(t *testing.T) {
		f := newSourceFixture(t)
		full := errors.New("full")
		var seen []*Call
		_, err := f.src.Run(t.Context(), f.tx(t, 0, forwarder, 0, nil), (&echo{}).dispatch, func(calls []*Call) error {
			seen = calls
			return full
		})
		require.ErrorIs(t, err, full)
		require.Len(t, seen, 1)
		require.Zero(t, f.nonce(t))
		_, err = f.src.Run(t.Context(), f.tx(t, 0, forwarder, 0, nil), (&echo{}).dispatch, func([]*Call) error { return nil })
		require.NoError(t, err)
		require.Equal(t, uint64(1), f.nonce(t))
	})
}

// The EIP-4788 beacon roots and EIP-2935 history storage contracts.
var (
	beaconRootsCode    = common.FromHex("0x3373fffffffffffffffffffffffffffffffffffffffe14604d57602036146024575f5ffd5b5f35801560495762001fff810690815414603c575f5ffd5b62001fff01545f5260205ff35b5f5ffd5b62001fff42064281555f359062001fff015500")
	historyStorageCode = common.FromHex("0x3373fffffffffffffffffffffffffffffffffffffffe14604657602036036042575f35600143038111604257611fff81430311604257611fff9006545f5260205ff35b5f5ffd5b5f35611fff60014303065500")
)

// TestSourceStartsItsBlock: a block starts with its parent's hash in the
// history contract and a beacon root at its time, zero, in the roots
// contract, which has none before, and with the rewrites of a fork it opens; a
// failed read is no write left out.
func TestSourceStartsItsBlock(t *testing.T) {
	m := newMemState()
	roots, history := params.BeaconRootsAddress.Value(), params.HistoryStorageAddress.Value()
	m.deploy(roots, beaconRootsCode)
	m.deploy(history, historyStorageCode)
	parent := &types.Header{Number: *uint256.NewInt(100), Time: 1_800_000_000, GasLimit: 30_000_000, BaseFee: uint256.NewInt(1)}
	header := child(chain.TestChainOsakaConfig, parent, 1_800_000_012)
	source := func(r state.StateReader) *Source {
		return NewSource(chain.TestChainOsakaConfig, header, r, func(uint64) (common.Hash, error) { return common.Hash{}, nil }, manager, 0)
	}
	read := func(s *Source, contract common.Address, key uint64) ([]byte, error) {
		s.Posting(0)
		out, _, err := s.frame(addr(1), contract, num(key), uint256.Int{}, nil, nil)
		return out, err
	}
	_, err := read(source(m), roots, header.Time)
	require.Error(t, err)
	s := source(m)
	require.NoError(t, s.startBlock(parent, log.New()))
	out, err := read(s, roots, header.Time)
	require.NoError(t, err)
	require.Equal(t, num(0), out)
	out, err = read(s, history, 100)
	require.NoError(t, err)
	require.Equal(t, header.ParentHash[:], out)

	// The first Balancer block rewrites the contracts its fork names.
	balancer, rewritten := *chain.TestChainOsakaConfig, addr(0x7e)
	balancer.BalancerTime = &header.Time
	balancer.BalancerRewriteBytecode = map[common.Address]hexutil.Bytes{rewritten: {byte(vm.STOP)}}
	s = NewSource(&balancer, header, m, func(uint64) (common.Hash, error) { return common.Hash{}, nil }, manager, 0)
	require.NoError(t, s.startBlock(parent, log.New()))
	code, err := s.ibs.GetCode(accounts.InternAddress(rewritten))
	require.NoError(t, err)
	require.Equal(t, []byte{byte(vm.STOP)}, code)

	require.ErrorIs(t, source(&failing{StateReader: m, addr: history, armed: true}).startBlock(parent, log.New()), ErrStateRead)
}
