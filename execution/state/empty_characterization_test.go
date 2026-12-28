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

package state

import (
	"fmt"
	"io"
	"os"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
)

// Characterization of Empty() over the parallel (versionMap) path, pinning the
// EIP-161 emptiness verdict across the cases that make Empty subtle — before
// rationalizing the whole-account refresh it drives. Empty keys off AddressPath
// existence and the {Balance,Nonce,CodeHash} fields; it never consults
// Incarnation, and (EIP-6780) a same-tx self-destruct leaves the account alive.
func emptyCharIBS(reader StateReader, vm *VersionMap, txIndex int) *TransactionState {
	ts := NewWithVersionMap(NewVersionedStateReader(txIndex, ReadSet{}, vm, reader), vm)
	ts.WithTxContext(0, txIndex)
	ts.SetVersion(0)
	return ts
}

func TestEmpty_Characterization(t *testing.T) {
	t.Parallel()

	t.Run("warm non-empty (balance>0)", func(t *testing.T) {
		t.Parallel()
		addr := getAddress(1)
		reader := newAccountStateReader(addr) // balance 100
		empty, err := emptyCharIBS(reader, NewVersionMap(nil), 3).Empty(addr)
		require.NoError(t, err)
		require.False(t, empty)
	})

	t.Run("warm empty (all zero)", func(t *testing.T) {
		t.Parallel()
		addr := getAddress(2)
		reader := &accountStateReader{accounts: map[accounts.Address]*accounts.Account{}}
		zero := accounts.NewAccount() // balance 0, nonce 0, empty code hash
		reader.accounts[addr] = &zero
		empty, err := emptyCharIBS(reader, NewVersionMap(nil), 3).Empty(addr)
		require.NoError(t, err)
		require.True(t, empty)
	})

	t.Run("absent account is empty and records a nil AddressPath read", func(t *testing.T) {
		t.Parallel()
		addr := getAddress(3)
		reader := &accountStateReader{accounts: map[accounts.Address]*accounts.Account{}}
		ts := emptyCharIBS(reader, NewVersionMap(nil), 3)
		empty, err := ts.Empty(addr)
		require.NoError(t, err)
		require.True(t, empty)
		tr, ok := ts.reads.GetAddress(addr)
		require.True(t, ok, "absent Empty must record an AddressPath read for OCC create/absent detection")
		require.Nil(t, tr.Val, "the recorded AddressPath read must carry a nil account")
	})

	t.Run("cross-tx self-destruct (no revival) is empty", func(t *testing.T) {
		t.Parallel()
		addr := getAddress(4)
		reader := newAccountStateReader(addr) // balance 100 in DB
		vm := NewVersionMap(nil)
		writeFor(vm, addr, SelfDestructPath, accounts.NilKey, Version{TxIndex: 1}, true, true)
		empty, err := emptyCharIBS(reader, vm, 3).Empty(addr)
		require.NoError(t, err)
		require.True(t, empty, "a prior-tx self-destruct with no revival reads as empty")
	})

	t.Run("field write without AddressPath zeroes balance -> empty", func(t *testing.T) {
		t.Parallel()
		addr := getAddress(5)
		reader := newAccountStateReader(addr) // balance 100 in DB
		vm := NewVersionMap(nil)
		// A prior tx wrote only BalancePath=0 (no AddressPath). Empty overlays
		// the field on the base record: balance 0, nonce 0, empty code -> empty.
		writeFor(vm, addr, BalancePath, accounts.NilKey, Version{TxIndex: 1}, uint256.Int{}, true)
		empty, err := emptyCharIBS(reader, vm, 3).Empty(addr)
		require.NoError(t, err)
		require.True(t, empty)
	})
}

func TestEmptyOnAbsentAccountOnlyRecordsTheRead(t *testing.T) {
	t.Parallel()

	addr := getAddress(90)
	reader := &accountStateReader{accounts: map[accounts.Address]*accounts.Account{}}
	ts := emptyCharIBS(reader, NewVersionMap(nil), 3)

	for range 3 {
		empty, err := ts.Empty(addr)
		require.NoError(t, err)
		require.True(t, empty)
	}

	require.Empty(t, ts.journal.entries, "a read must not grow the journal")
	require.True(t, ts.warmReadable(addr), "a read must not disable the read-once path")
	read, ok := ts.reads.GetAddress(addr)
	require.True(t, ok, "the absence must stay in the read set for validation")
	require.Nil(t, read.Val)
}

func TestEmpty_WarmReadsAnswerWithoutFullRead(t *testing.T) {
	t.Parallel()

	code := accounts.InternCodeHash([32]byte{0xaa})
	cases := []struct {
		name  string
		set   func(a *accounts.Account)
		empty bool
	}{
		{"balance", func(a *accounts.Account) { a.Balance = *uint256.NewInt(100) }, false},
		{"nonce", func(a *accounts.Account) { a.Nonce = 1 }, false},
		{"code", func(a *accounts.Account) { a.CodeHash = code }, false},
		{"truly empty", func(a *accounts.Account) {}, true},
	}
	for _, c := range cases {
		for _, deferCredits := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/defer=%v", c.name, deferCredits), func(t *testing.T) {
				t.Parallel()
				addr := getAddress(40)
				account := accounts.NewAccount()
				c.set(&account)
				reader := &accountStateReader{accounts: map[accounts.Address]*accounts.Account{addr: &account}}
				ts := emptyCharIBS(reader, NewVersionMap(nil), 3)
				if deferCredits {
					ts.EnableDeferredCredits(getAddress(41), getAddress(42))
				}

				_, ok := ts.emptyFromWarmReads(addr)
				require.False(t, ok, "a first read has nothing recorded to answer from")

				first, err := ts.Empty(addr)
				require.NoError(t, err)
				require.Equal(t, c.empty, first)

				warm, ok := ts.emptyFromWarmReads(addr)
				require.True(t, ok)
				require.Equal(t, c.empty, warm)
			})
		}
	}
}

// EXTCODEHASH runs Empty, then GetCodeHash. A stored empty code hash of an existing
// account must read as keccak256("") whatever its encoding and whether credits are deferred.
func TestEmpty_FundedAccountCodeHashNormalized(t *testing.T) {
	t.Parallel()
	stored := map[string]accounts.CodeHash{"zero": accounts.ZeroCodeHash, "nil": accounts.NilCodeHash, "empty": accounts.EmptyCodeHash}
	for name, codeHash := range stored {
		for _, deferCredits := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/defer=%v", name, deferCredits), func(t *testing.T) {
				t.Parallel()
				addr := getAddress(40)
				account := accounts.NewAccount()
				account.Balance = *uint256.NewInt(100)
				account.CodeHash = codeHash
				reader := &accountStateReader{accounts: map[accounts.Address]*accounts.Account{addr: &account}}
				ts := emptyCharIBS(reader, NewVersionMap(nil), 3)
				if deferCredits {
					ts.EnableDeferredCredits(getAddress(41), addr)
				}

				empty, err := ts.Empty(addr)
				require.NoError(t, err)
				require.False(t, empty)
				got, err := ts.GetCodeHash(addr)
				require.NoError(t, err)
				require.Equal(t, accounts.EmptyCodeHash, got)
			})
		}
	}
}

func TestEmpty_WarmReadsKeepConflictTracking(t *testing.T) {
	t.Parallel()

	code := accounts.InternCodeHash([32]byte{0xaa})
	cases := []struct {
		name  string
		set   func(a *accounts.Account)
		path  AccountPath
		value any
	}{
		{"balance", func(a *accounts.Account) { a.Balance = *uint256.NewInt(100) }, BalancePath, *uint256.NewInt(7)},
		{"nonce", func(a *accounts.Account) { a.Nonce = 1 }, NoncePath, uint64(2)},
		{"code hash", func(a *accounts.Account) { a.CodeHash = code }, CodeHashPath, accounts.EmptyCodeHash},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			addr := getAddress(41)
			account := accounts.NewAccount()
			c.set(&account)
			reader := &accountStateReader{accounts: map[accounts.Address]*accounts.Account{addr: &account}}
			vm := NewVersionMap(nil)
			ts := emptyCharIBS(reader, vm, 3)

			for range 2 {
				empty, err := ts.Empty(addr)
				require.NoError(t, err)
				require.False(t, empty)
			}
			ts.PublishOrigins()
			require.Equal(t, VersionValid, vm.ValidateReadSet(3, ts.reads, validateEqualVersion, false, ""))

			writeFor(vm, addr, c.path, accounts.NilKey, Version{TxIndex: 1}, c.value, true)
			require.Equal(t, VersionInvalid, vm.ValidateReadSet(3, ts.reads, validateEqualVersion, false, ""))
		})
	}
}

func TestEmpty_OwnWriteIsNotAnsweredFromWarmReads(t *testing.T) {
	t.Parallel()

	addr := getAddress(42)
	ts := emptyCharIBS(newAccountStateReader(addr), NewVersionMap(nil), 3) // balance 100
	empty, err := ts.Empty(addr)
	require.NoError(t, err)
	require.False(t, empty)

	require.NoError(t, ts.SubBalance(addr, *uint256.NewInt(100), tracing.BalanceChangeUnspecified))

	empty, err = ts.Empty(addr)
	require.NoError(t, err)
	require.True(t, empty, "the own write spent the balance the first Empty read")
}

func TestEmpty_BalanceCellWithoutAccountStaysOnFullPath(t *testing.T) {
	t.Parallel()

	addr := getAddress(43)
	reader := &accountStateReader{accounts: map[accounts.Address]*accounts.Account{}}
	vm := NewVersionMap(nil)
	writeFor(vm, addr, BalancePath, accounts.NilKey, Version{TxIndex: 1}, *uint256.NewInt(5), true)
	ts := NewWithVersionMap(reader, vm)
	ts.WithTxContext(0, 3)

	balance, err := ts.GetBalance(addr)
	require.NoError(t, err)
	require.Equal(t, *uint256.NewInt(5), balance)

	empty, err := ts.Empty(addr)
	require.NoError(t, err)
	require.True(t, empty)

	_, ok := ts.emptyFromWarmReads(addr)
	require.False(t, ok)
	empty, err = ts.Empty(addr)
	require.NoError(t, err)
	require.True(t, empty)
}

// A value credit to an EOA that is not the coinbase and has empty code in its base account
// cannot be deferred, so deferral must not add reads of it: a larger read set costs every
// such credit and widens validation.
func TestDeferredCredits_EOAReadSetUnchanged(t *testing.T) {
	t.Parallel()
	addr := getAddress(40)
	amount := *uint256.NewInt(7)
	steps := map[string]func(ts *TransactionState) error{
		"AddBalance": func(ts *TransactionState) error {
			return ts.AddBalance(addr, amount, tracing.BalanceChangeTransfer)
		},
		"Empty+AddBalance": func(ts *TransactionState) error {
			if _, err := ts.Empty(addr); err != nil {
				return err
			}
			return ts.AddBalance(addr, amount, tracing.BalanceChangeTransfer)
		},
		"Empty+ResolveCode+AddBalance": func(ts *TransactionState) error {
			if _, err := ts.Empty(addr); err != nil {
				return err
			}
			if _, err := ts.ResolveCode(addr, true); err != nil {
				return err
			}
			return ts.AddBalance(addr, amount, tracing.BalanceChangeTransfer)
		},
	}
	readPaths := func(ts *TransactionState) []AccountPath {
		var paths []AccountPath
		reads := ts.Reads()
		reads.ScanAddr(addr, func(path AccountPath, _ accounts.StorageKey, _ *ReadHeader) {
			paths = append(paths, path)
		})
		return paths
	}
	for name, step := range steps {
		for _, nonce := range []uint64{0, 3} {
			t.Run(fmt.Sprintf("%s/nonce=%d", name, nonce), func(t *testing.T) {
				t.Parallel()
				run := func(deferCredits bool) []AccountPath {
					account := accounts.NewAccount()
					account.Balance = *uint256.NewInt(100)
					account.Nonce = nonce
					reader := &accountStateReader{accounts: map[accounts.Address]*accounts.Account{addr: &account}}
					ts := emptyCharIBS(reader, NewVersionMap(nil), 3)
					if deferCredits {
						ts.EnableDeferredCredits(getAddress(41), getAddress(42))
					}
					require.NoError(t, step(ts))
					require.Nil(t, ts.DeferredCredits())
					balance, err := ts.GetBalance(addr)
					require.NoError(t, err)
					require.Equal(t, *uint256.NewInt(107), balance)
					return readPaths(ts)
				}
				off := run(false)
				on := run(true)
				require.ElementsMatch(t, off, on, "reads of %x with deferral off vs on", addr)
			})
		}
	}
}

func TestEmpty_WarmReadsNeedTheDecidingField(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		set   func(a *accounts.Account)
		reads func(ts *TransactionState, addr accounts.Address)
	}{
		{"balance not read", func(a *accounts.Account) { a.Balance = *uint256.NewInt(100) }, func(ts *TransactionState, addr accounts.Address) {
			_, _ = ts.GetNonce(addr)
			_, _ = ts.GetCodeHash(addr)
		}},
		{"nonce not read", func(a *accounts.Account) { a.Nonce = 5 }, func(ts *TransactionState, addr accounts.Address) {
			_, _ = ts.GetBalance(addr)
			_, _ = ts.GetCodeHash(addr)
		}},
	} {
		for _, deferCredits := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/defer=%v", tc.name, deferCredits), func(t *testing.T) {
				t.Parallel()
				addr := getAddress(40)
				account := accounts.NewAccount()
				tc.set(&account)
				reader := &accountStateReader{accounts: map[accounts.Address]*accounts.Account{addr: &account}}
				ts := emptyCharIBS(reader, NewVersionMap(nil), 3)
				if deferCredits {
					ts.EnableDeferredCredits(getAddress(41), getAddress(42))
				}
				tc.reads(ts, addr)

				_, ok := ts.emptyFromWarmReads(addr)
				require.False(t, ok, "the recorded reads cannot decide")
				empty, err := ts.Empty(addr)
				require.NoError(t, err)
				require.False(t, empty)
			})
		}
	}
}

func TestDeferredCredits_NotToAccountCreatedInTx(t *testing.T) {
	t.Parallel()
	coinbase := getAddress(42)
	delegate := getAddress(43).Value()
	reader := &accountStateReader{accounts: map[accounts.Address]*accounts.Account{}}
	ts := emptyCharIBS(reader, NewVersionMap(nil), 3)
	ts.EnableDeferredCredits(getAddress(41), coinbase)
	require.NoError(t, ts.SetNonce(coinbase, 1, tracing.NonceChangeAuthorization))
	require.NoError(t, ts.SetCode(coinbase, append([]byte{0xef, 0x01, 0x00}, delegate[:]...), tracing.CodeChangeAuthorization))
	require.NoError(t, ts.AddBalance(coinbase, *uint256.NewInt(7), tracing.BalanceChangeTransfer))
	require.Nil(t, ts.DeferredCredits(), "the account is absent before the tx, so validation could not apply the credit")
	balance, err := ts.GetBalance(coinbase)
	require.NoError(t, err)
	require.Equal(t, *uint256.NewInt(7), balance)
}

func TestDeferredCredits_TraceKeepsThePath(t *testing.T) {
	t.Parallel()
	addr := getAddress(40)
	account := accounts.NewAccount()
	account.Balance = *uint256.NewInt(100)
	account.CodeHash = accounts.InternCodeHash(crypto.Keccak256Hash([]byte{0x00}))
	reader := &accountStateReader{accounts: map[accounts.Address]*accounts.Account{addr: &account}}
	ts := emptyCharIBS(reader, NewVersionMap(nil), 3)
	ts.SetTrace(true)
	ts.EnableDeferredCredits(getAddress(41), getAddress(42))
	require.NoError(t, ts.AddBalance(addr, *uint256.NewInt(7), tracing.BalanceChangeTransfer))
	require.Equal(t, *uint256.NewInt(7), ts.DeferredCredits()[addr], "a traced run must defer like an untraced one")
}

func TestDeferredCredits_TransactionIOTracePrintsTheCredit(t *testing.T) {
	addr := getAddress(40)
	account := accounts.NewAccount()
	account.CodeHash = accounts.InternCodeHash(crypto.Keccak256Hash([]byte{0x00}))
	reader := &accountStateReader{accounts: map[accounts.Address]*accounts.Account{addr: &account}}
	ts := emptyCharIBS(reader, NewVersionMap(nil), 3)
	ts.SetTrace(true)
	ts.EnableDeferredCredits(getAddress(41), getAddress(42))

	traceIO, stdout := dbg.TraceTransactionIO, os.Stdout
	r, w, err := os.Pipe()
	require.NoError(t, err)
	dbg.TraceTransactionIO, os.Stdout = true, w
	addErr := ts.AddBalance(addr, *uint256.NewInt(7), tracing.BalanceChangeTransfer)
	dbg.TraceTransactionIO, os.Stdout = traceIO, stdout
	require.NoError(t, w.Close())
	out, err := io.ReadAll(r)
	require.NoError(t, err)
	require.NoError(t, addErr)

	require.Equal(t, *uint256.NewInt(7), ts.DeferredCredits()[addr])
	require.Contains(t, string(out), fmt.Sprintf("AddBalance %x, deferred +7", addr))
}

func TestDeferredCredits_EmptyCoinbaseStaysNonEmpty(t *testing.T) {
	t.Parallel()
	coinbase := getAddress(42)
	account := accounts.NewAccount()
	reader := &accountStateReader{accounts: map[accounts.Address]*accounts.Account{coinbase: &account}}
	ts := emptyCharIBS(reader, NewVersionMap(nil), 3)
	ts.EnableDeferredCredits(getAddress(41), coinbase)
	require.NoError(t, ts.AddBalance(coinbase, *uint256.NewInt(7), tracing.BalanceChangeTransfer))
	empty, err := ts.Empty(coinbase)
	require.NoError(t, err)
	require.False(t, empty, "Empty does not see a deferred credit, so an account whose emptiness depends on its balance must not defer")
}

// An authority whose delegation an earlier tx cleared keeps a non-zero nonce, so a credit to
// it may stay deferred, and lands like a serial credit.
func TestDeferredCredits_ToClearedDelegation(t *testing.T) {
	t.Parallel()
	addr := getAddress(40)
	account := accounts.NewAccount()
	account.Balance = *uint256.NewInt(100)
	account.Nonce = 5
	delegation := types.AddressToDelegation(getAddress(43))
	account.CodeHash = accounts.InternCodeHash(crypto.Keccak256Hash(delegation))
	reader := &codeReader{addr: addr, account: &account, code: delegation}
	rules := (&evmtypes.BlockContext{BlockNumber: 1}).Rules(chain.TestChainOsakaConfig)
	vm := NewVersionMap(nil)
	clear := NewWithVersionMap(reader, vm)
	clear.WithTxContext(0, 1)
	require.NoError(t, clear.SetNonce(addr, 6, tracing.NonceChangeUnspecified))
	require.NoError(t, clear.SetCode(addr, nil, tracing.CodeChangeUnspecified))
	writes, err := clear.FinalizedWrites(rules)
	require.NoError(t, err)
	vm.FlushWrites(writes, true)

	for _, deferCredits := range []bool{false, true} {
		t.Run(fmt.Sprintf("defer=%v", deferCredits), func(t *testing.T) {
			ts := NewWithVersionMap(reader, vm)
			ts.WithTxContext(0, 3)
			if deferCredits {
				ts.EnableDeferredCredits(getAddress(41), getAddress(42))
			}
			empty, err := ts.Empty(addr)
			require.NoError(t, err)
			require.False(t, empty)
			require.NoError(t, ts.AddBalance(addr, *uint256.NewInt(7), tracing.BalanceChangeTransfer))
			if deferCredits {
				require.Equal(t, map[accounts.Address]uint256.Int{addr: *uint256.NewInt(7)}, ts.DeferredCredits())
				reads := ts.Reads()
				codeHash, ok := reads.GetCodeHash(addr)
				require.True(t, ok)
				require.Equal(t, 1, codeHash.Version.TxIndex)
				require.True(t, codeHash.Val.IsEmpty())
				nonce, ok := reads.GetNonce(addr)
				require.True(t, ok)
				require.Equal(t, 1, nonce.Version.TxIndex)
				require.Equal(t, uint64(6), nonce.Val)
			} else {
				require.Nil(t, ts.DeferredCredits())
			}
			balance, err := ts.GetBalance(addr)
			require.NoError(t, err)
			require.Equal(t, *uint256.NewInt(107), balance)
		})
	}
}
