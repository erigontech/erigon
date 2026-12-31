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

package jsonrpc

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math/big"
	"strings"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cmd/rpcdaemon/rpcdaemontest"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/kv/prune"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/commitment/commitmentdb"
	"github.com/erigontech/erigon/execution/commitment/eip8297"
	"github.com/erigontech/erigon/execution/commitment/trie"
	"github.com/erigontech/erigon/execution/commitment/witness/opstream"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/protocol/rules/aura"
	"github.com/erigontech/erigon/execution/protocol/rules/ethash"
	"github.com/erigontech/erigon/execution/protocol/rules/merge"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/program"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/rpccfg"
	"github.com/erigontech/erigon/rpc/transactions"
)

// fakeStateReader is a minimal state.StateReader backed by an in-memory account
// map, used to exercise RecordingState predicates without a database.
type fakeStateReader struct {
	accounts map[common.Address]*accounts.Account
	codes    map[common.Address][]byte
}

func (r *fakeStateReader) ReadAccountData(address accounts.Address) (*accounts.Account, error) {
	return r.accounts[address.Value()], nil
}

func (r *fakeStateReader) ReadAccountByPlainAddr(address common.Address) (*accounts.Account, error) {
	return r.ReadAccountData(accounts.InternAddress(address))
}

func (r *fakeStateReader) HasAccount(address common.Address) (bool, error) {
	acc, err := r.ReadAccountByPlainAddr(address)
	return acc != nil, err
}

func (r *fakeStateReader) ReadAccountDataForDebug(address accounts.Address) (*accounts.Account, error) {
	return r.accounts[address.Value()], nil
}

func (r *fakeStateReader) ReadAccountStorage(address accounts.Address, key accounts.StorageKey) (uint256.Int, bool, error) {
	return uint256.Int{}, false, nil
}

func (r *fakeStateReader) ReadAccountCode(address accounts.Address) ([]byte, error) {
	return r.codes[address.Value()], nil
}

func (r *fakeStateReader) ReadAccountCodeSize(address accounts.Address) (int, error) {
	return len(r.codes[address.Value()]), nil
}

func (r *fakeStateReader) ReadAccountIncarnation(address accounts.Address) (uint64, error) {
	return 0, nil
}
func (r *fakeStateReader) SetTrace(_ bool, _ string) {}
func (r *fakeStateReader) Trace() bool               { return false }
func (r *fakeStateReader) TracePrefix() string       { return "" }

// countingStateReader counts ReadAccountData calls per address so a test can pin that the
// witness-keys gate consults the pre-block reader at most once.
type countingStateReader struct {
	*fakeStateReader
	reads map[common.Address]int
}

func (r *countingStateReader) ReadAccountData(address accounts.Address) (*accounts.Account, error) {
	r.reads[address.Value()]++
	return r.fakeStateReader.ReadAccountData(address)
}

// TestRecordingState_hasWitnessLeaf_SingleInnerRead pins the gate's single-read property:
// an account absent from both pre- and post-state is excluded with exactly one inner read,
// not the two a plain accountExists() || existedPreBlock() composition would issue.
func TestRecordingState_hasWitnessLeaf_SingleInnerRead(t *testing.T) {
	never := common.HexToAddress("0x2222222222222222222222222222222222222222")
	reader := &countingStateReader{
		fakeStateReader: &fakeStateReader{accounts: map[common.Address]*accounts.Account{}},
		reads:           map[common.Address]int{},
	}
	rs := NewRecordingState(reader)

	if rs.hasWitnessLeaf(never) {
		t.Fatal("account absent from pre- and post-state must be excluded from keys[]")
	}
	if got := reader.reads[never]; got != 1 {
		t.Fatalf("hasWitnessLeaf consulted the pre-block reader %d times, want 1", got)
	}
}

func TestRecordingState_accountExists(t *testing.T) {
	existing := common.HexToAddress("0x1111111111111111111111111111111111111111")
	missing := common.HexToAddress("0x2222222222222222222222222222222222222222")
	created := common.HexToAddress("0x3333333333333333333333333333333333333333")
	deleted := common.HexToAddress("0x4444444444444444444444444444444444444444")
	createdThenDeleted := common.HexToAddress("0x5555555555555555555555555555555555555555")

	inner := &fakeStateReader{accounts: map[common.Address]*accounts.Account{
		existing:           {Nonce: 1},
		deleted:            {Nonce: 1},
		createdThenDeleted: nil,
	}}
	rs := NewRecordingState(inner)

	// created in-block: present in the write overlay
	rs.accountOverlay[created] = &accounts.Account{Nonce: 1}
	// deleted in-block
	rs.DeletedAccounts[deleted] = struct{}{}
	// created in-block then deleted: overlay cleared, recorded as deleted
	rs.DeletedAccounts[createdThenDeleted] = struct{}{}

	cases := []struct {
		name string
		addr common.Address
		want bool
	}{
		{"exists in inner", existing, true},
		{"nonexistent", missing, false},
		{"created in overlay", created, true},
		{"deleted", deleted, false},
		{"created then deleted", createdThenDeleted, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := rs.accountExists(tc.addr); got != tc.want {
				t.Fatalf("accountExists(%s) = %v, want %v", tc.addr.Hex(), got, tc.want)
			}
		})
	}
}

func TestRecordingStateDeleteAccountClearsModifiedCode(t *testing.T) {
	address := common.HexToAddress("0x5600000000000000000000000000000000000000")
	code := []byte{0x60, 0x01, 0x00}
	rs := newPBinRecordingState(&fakeStateReader{accounts: map[common.Address]*accounts.Account{address: {Nonce: 1}}})
	require.NoError(t, rs.UpdateAccountCode(accounts.InternAddress(address), 0, accounts.InternCodeHash(crypto.Keccak256Hash(code)), code))
	require.NoError(t, rs.DeleteAccount(accounts.InternAddress(address), nil))
	funded := &accounts.Account{Balance: *uint256.NewInt(1)}
	require.NoError(t, rs.UpdateAccountData(accounts.InternAddress(address), nil, funded))

	input, err := buildPBinWitnessInput(rs)
	require.NoError(t, err)
	require.Len(t, input.Accounts, 1)
	require.Nil(t, input.Accounts[0].Code)
	basic, err := eip8297.EncodeBasicData(0, &funded.Balance, 0)
	require.NoError(t, err)
	require.Equal(t, basic[:], input.Accounts[0].Values[eip8297.BasicDataLeafKey])
}

// hasEmptyCode reports whether the legacy code set carries the single empty `0x`
// bytecode entry.
func hasEmptyCode(accessed *accessedState) bool {
	for _, c := range accessed.SortedCodes {
		if len(c) == 0 {
			return true
		}
	}
	return false
}

// TestEmptyCodeTrigger_OnAccountLoad asserts the legacy empty-`0x` entry is
// emitted when an empty-code account is materialized, which happens on a plain
// account load (ReadAccountData) as well as on a code load (ReadAccountCode).
func TestEmptyCodeTrigger_OnAccountLoad(t *testing.T) {
	emptyAcc := common.HexToAddress("0x1111111111111111111111111111111111111111")
	inner := &fakeStateReader{accounts: map[common.Address]*accounts.Account{
		emptyAcc: {Nonce: 1},
	}}

	t.Run("data read triggers", func(t *testing.T) {
		rs := NewRecordingState(inner)
		if _, err := rs.ReadAccountData(accounts.InternAddress(emptyAcc)); err != nil {
			t.Fatal(err)
		}
		if !rs.emptyCodeAccessed {
			t.Error("emptyCodeAccessed not set by an empty-code account data read")
		}
		if !hasEmptyCode(collectAccessedState(rs, witnessModeLegacy)) {
			t.Error("empty 0x code entry missing after an empty-code account load")
		}
	})

	t.Run("code load triggers", func(t *testing.T) {
		rs := NewRecordingState(inner)
		if _, err := rs.ReadAccountCode(accounts.InternAddress(emptyAcc)); err != nil {
			t.Fatal(err)
		}
		if !rs.emptyCodeAccessed {
			t.Error("emptyCodeAccessed not set by a code load")
		}
		if !hasEmptyCode(collectAccessedState(rs, witnessModeLegacy)) {
			t.Error("empty 0x code entry missing after a code load")
		}
	})
}

// A legacy witness needs the original EIP-7702 delegation indicator to verify
// the state root, even when AccessedCode holds only the delegate's code.
func TestCollectAccessedState_Legacy7702Designator(t *testing.T) {
	eoa := common.HexToAddress("0x1111111111111111111111111111111111111111")
	target := common.HexToAddress("0x3fc8c2b6e4ea901721aef251c67bc7c2591a1e1f")
	designator := append([]byte{0xef, 0x01, 0x00}, target[:]...)
	targetCode := []byte{0x60, 0x00, 0x60, 0x00, 0xfd}

	inner := &fakeStateReader{accounts: map[common.Address]*accounts.Account{
		eoa: {Nonce: 1},
	}}
	rs := NewRecordingState(inner)
	rs.PreStateCode[eoa] = designator
	rs.AccessedCode[eoa] = targetCode

	accessed := collectAccessedState(rs, witnessModeLegacy)

	var sawDesignator bool
	for _, c := range accessed.SortedCodes {
		if bytes.Equal(c, designator) {
			sawDesignator = true
		}
	}
	if !sawDesignator {
		t.Fatal("legacy witness codes missing the EIP-7702 designator (present only in PreStateCode)")
	}
}

func TestRecordingStateCodeReadAfterRevertedWrite(t *testing.T) {
	for _, operation := range []string{"code", "size", "delegation"} {
		t.Run(operation, func(t *testing.T) {
			writer := accounts.InternAddress(common.HexToAddress("0x11"))
			reader := accounts.InternAddress(common.HexToAddress("0x22"))
			code := []byte{0x60, 0x01, 0x00}
			codeHash := accounts.InternCodeHash(crypto.Keccak256Hash(code))
			inner := &fakeStateReader{
				accounts: map[common.Address]*accounts.Account{
					writer.Value(): {Nonce: 1, Root: empty.RootHash, CodeHash: accounts.EmptyCodeHash},
					reader.Value(): {Nonce: 1, Root: empty.RootHash, CodeHash: codeHash},
				},
				codes: map[common.Address][]byte{reader.Value(): code},
			}
			recorded := NewRecordingState(inner)
			ts := state.New(recorded)
			defer ts.Close()
			transactions.VersionedBlockState(ts)
			ts.WithTxContext(1, 0)
			read := func() error {
				switch operation {
				case "size":
					_, err := ts.GetCodeSize(reader)
					return err
				case "delegation":
					_, _, err := ts.GetDelegatedDesignation(reader, false)
					return err
				default:
					_, err := ts.GetCode(reader)
					return err
				}
			}
			snapshot := ts.PushSnapshot()
			require.NoError(t, ts.SetCode(writer, code, tracing.CodeChangeContractCreation))
			require.NoError(t, read())
			require.Empty(t, collectAccessedState(recorded, witnessModeCanonical).SortedCodes)
			ts.RevertToSnapshot(snapshot, nil)
			require.NoError(t, read())
			require.Equal(t, []hexutil.Bytes{code}, collectAccessedState(recorded, witnessModeCanonical).SortedCodes)
		})
	}
}

func TestWitnessReplayRevertsCodeWrites(t *testing.T) {
	replay := &witnessStateless{t: trie.NewInMemoryTrie(nil), codeUpdates: make(map[common.Hash][]byte)}
	ts := state.NewVersionedBlock(replay)
	defer ts.Close()
	ts.WithTxContext(1, 0)

	code := accounts.NewCode([]byte{byte(vm.STOP)})
	outer := ts.PushSnapshot()
	require.NoError(t, ts.SetCode(accounts.InternAddress(common.Address{1}), code.Bytes, tracing.CodeChangeContractCreation))
	inner := ts.PushSnapshot()
	require.NoError(t, ts.SetCode(accounts.InternAddress(common.Address{2}), code.Bytes, tracing.CodeChangeContractCreation))

	ts.RevertToSnapshot(inner, nil)
	require.Equal(t, code.Bytes, replay.codeUpdates[code.Hash.Value()])
	ts.RevertToSnapshot(outer, nil)
	require.Empty(t, replay.codeUpdates)
}

func TestWitnessReplayRevertsRedelegation(t *testing.T) {
	replay := &witnessStateless{t: trie.NewInMemoryTrie(nil), codeUpdates: make(map[common.Hash][]byte)}
	ts := state.NewVersionedBlock(replay)
	defer ts.Close()
	ts.WithTxContext(1, 0)

	authority := accounts.InternAddress(common.Address{1})
	first := accounts.NewCode(types.AddressToDelegation(accounts.InternAddress(common.Address{2})))
	second := accounts.NewCode(types.AddressToDelegation(accounts.InternAddress(common.Address{3})))
	require.NoError(t, ts.SetCode(authority, first.Bytes, tracing.CodeChangeAuthorization))
	snapshot := ts.PushSnapshot()
	require.NoError(t, ts.SetCode(authority, second.Bytes, tracing.CodeChangeAuthorization))
	require.Equal(t, second.Bytes, replay.codeUpdates[second.Hash.Value()])

	ts.RevertToSnapshot(snapshot, nil)
	require.NotContains(t, replay.codeUpdates, second.Hash.Value())
	require.Equal(t, first.Bytes, replay.codeUpdates[first.Hash.Value()])
}

// TestCollectAccessedState_KeysOnlyExistingAccounts asserts that a 20-byte address
// key is emitted only for accounts represented in the witness trie (present in pre-
// or post-state); an address that exists in neither is excluded, while its accessed
// storage slots are still emitted.
func TestCollectAccessedState_KeysOnlyExistingAccounts(t *testing.T) {
	existing := common.HexToAddress("0x1111111111111111111111111111111111111111")
	missing := common.HexToAddress("0x2222222222222222222222222222222222222222")
	slot := common.HexToHash("0x00000000000000000000000000000000000000000000000000000000000000aa")

	inner := &fakeStateReader{accounts: map[common.Address]*accounts.Account{
		existing: {Nonce: 1},
	}}
	rs := NewRecordingState(inner)
	rs.AccessedAccounts[existing] = struct{}{}
	rs.AccessedAccounts[missing] = struct{}{}
	rs.AccessedStorage[missing] = map[common.Hash]struct{}{slot: {}}

	accessed := collectAccessedState(rs, witnessModeLegacy)

	var sawExisting, sawMissing, sawSlot bool
	for _, k := range accessed.WitnessKeys {
		switch {
		case len(k) == 20 && common.BytesToAddress(k) == existing:
			sawExisting = true
		case len(k) == 20 && common.BytesToAddress(k) == missing:
			sawMissing = true
		case len(k) == 32 && common.BytesToHash(k) == slot:
			sawSlot = true
		}
	}
	if !sawExisting {
		t.Error("expected key for existing account, missing")
	}
	if sawMissing {
		t.Error("address key emitted for nonexistent account; should be excluded")
	}
	if !sawSlot {
		t.Error("expected storage slot key to still be emitted for nonexistent account")
	}
}

// TestCollectAccessedState_KeysIncludeDeletedPreExisting is a regression test for the
// missing-preimage bug: an account present in the parent state but emptied and
// state-cleared in-block (EIP-161) keeps its leaf in the parent-state witness trie,
// so its 20-byte preimage must stay in keys[] even though it no longer exists
// post-state. An account that never existed pre-state and is deleted in-block has no
// parent-trie leaf and stays excluded.
func TestCollectAccessedState_KeysIncludeDeletedPreExisting(t *testing.T) {
	preExistingDeleted := common.HexToAddress("0x16fd7629978addaf41c426601176c37977a0faa7")
	createdThenDeleted := common.HexToAddress("0x2222222222222222222222222222222222222222")

	inner := &fakeStateReader{accounts: map[common.Address]*accounts.Account{
		preExistingDeleted: {Balance: *uint256.NewInt(1)},
	}}
	rs := NewRecordingState(inner)
	rs.AccessedAccounts[preExistingDeleted] = struct{}{}
	rs.DeletedAccounts[preExistingDeleted] = struct{}{}
	rs.AccessedAccounts[createdThenDeleted] = struct{}{}
	rs.DeletedAccounts[createdThenDeleted] = struct{}{}

	accessed := collectAccessedState(rs, witnessModeLegacy)

	var sawPreExisting, sawCreatedThenDeleted bool
	for _, k := range accessed.WitnessKeys {
		if len(k) != 20 {
			continue
		}
		switch common.BytesToAddress(k) {
		case preExistingDeleted:
			sawPreExisting = true
		case createdThenDeleted:
			sawCreatedThenDeleted = true
		}
	}
	if !sawPreExisting {
		t.Error("preimage for a pre-existing account deleted in-block must remain in keys[]")
	}
	if sawCreatedThenDeleted {
		t.Error("preimage for an account that never existed pre-state and was deleted in-block must be excluded")
	}
}

// TestCheckWitnessKeysComplete pins the internal verifier's keys[]-completeness check:
// every account/storage leaf the stateless re-execution resolved from the witness trie
// must have its preimage in keys[]; the protocol system address is exempt.
func TestCheckWitnessKeysComplete(t *testing.T) {
	addrA := common.HexToAddress("0x16fd7629978addaf41c426601176c37977a0faa7")
	addrB := common.HexToAddress("0x2222222222222222222222222222222222222222")
	slotS := common.HexToHash("0x00000000000000000000000000000000000000000000000000000000000000aa")
	sys := common.Address(params.SystemAddress.Value())
	key20 := func(a common.Address) hexutil.Bytes { return bytes.Clone(a[:]) }
	key32 := func(h common.Hash) hexutil.Bytes { return bytes.Clone(h[:]) }

	t.Run("missing account preimage flagged", func(t *testing.T) {
		used := map[common.Address]struct{}{addrA: {}}
		if err := checkWitnessKeysComplete(used, nil, nil); err == nil {
			t.Fatal("expected error: accessed account leaf missing from keys[]")
		}
	})
	t.Run("present account preimage ok", func(t *testing.T) {
		used := map[common.Address]struct{}{addrA: {}}
		if err := checkWitnessKeysComplete(used, nil, []hexutil.Bytes{key20(addrA)}); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})
	t.Run("system address exempt", func(t *testing.T) {
		used := map[common.Address]struct{}{sys: {}}
		if err := checkWitnessKeysComplete(used, nil, nil); err != nil {
			t.Fatalf("system address must not require a preimage: %v", err)
		}
	})
	t.Run("missing slot preimage flagged", func(t *testing.T) {
		usedS := map[common.Hash]struct{}{slotS: {}}
		if err := checkWitnessKeysComplete(nil, usedS, []hexutil.Bytes{key20(addrB)}); err == nil {
			t.Fatal("expected error: accessed storage leaf missing from keys[]")
		}
	})
	t.Run("present slot preimage ok", func(t *testing.T) {
		usedS := map[common.Hash]struct{}{slotS: {}}
		if err := checkWitnessKeysComplete(nil, usedS, []hexutil.Bytes{key32(slotS)}); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})
	t.Run("large missing list truncated, total preserved", func(t *testing.T) {
		used := make(map[common.Address]struct{})
		for i := range 50 {
			var a common.Address
			a[19] = byte(i)
			used[a] = struct{}{}
		}
		err := checkWitnessKeysComplete(used, nil, nil)
		if err == nil {
			t.Fatal("expected error: 50 accessed account leaves missing from keys[]")
		}
		msg := err.Error()
		if !strings.Contains(msg, "50 preimage(s)") {
			t.Errorf("error must report the full count; got: %s", msg)
		}
		if !strings.Contains(msg, "more)") {
			t.Errorf("error must mark the list as truncated; got: %s", msg)
		}
		if n := strings.Count(msg, "0x"); n > 16 {
			t.Errorf("error listed %d preimages; want the list capped at 16", n)
		}
	})
}

func TestResolveWitnessMode(t *testing.T) {
	str := func(s string) *string { return &s }

	t.Run("param selects mode", func(t *testing.T) {
		got, err := resolveWitnessMode(str("legacy"))
		if err != nil {
			t.Fatal(err)
		}
		if got != witnessModeLegacy {
			t.Errorf("param legacy should resolve to legacy mode, got %v", got)
		}

		got, err = resolveWitnessMode(str("canonical"))
		if err != nil {
			t.Fatal(err)
		}
		if got != witnessModeCanonical {
			t.Errorf("param canonical, got %v", got)
		}
	})

	t.Run("unknown param rejected", func(t *testing.T) {
		if _, err := resolveWitnessMode(str("bogus")); err == nil {
			t.Error("expected error for unknown mode param")
		}
	})

	t.Run("legacy default when param nil", func(t *testing.T) {
		got, err := resolveWitnessMode(nil)
		if err != nil {
			t.Fatal(err)
		}
		if got != witnessModeLegacy {
			t.Errorf("default should be legacy, got %v", got)
		}
	})
}

// TestWitnessReaderComposition pins the per-phase reader the two build phases install:
// head-capture reads commitment from the pinned parent and plain state at the phase's
// txNum (block-end for collapse detection, parent for the trie), while the durable path
// reads both planes from a single committed tx.
func TestWitnessReaderComposition(t *testing.T) {
	t.Parallel()

	const (
		firstTxNumInBlock = uint64(500)
		endTxNum          = uint64(1000)
	)
	hc := &headCaptureSource{}

	collapse := collapseReaderFor(hc, nil, kv.CommitmentDomain, firstTxNumInBlock, endTxNum)
	hcCollapse, ok := collapse.(*commitmentdb.CommitmentReplayStateReader)
	require.True(t, ok, "head-capture collapse phase must install the dual-tx reader")
	asOf, ok := hcCollapse.PlainStateAsOf()
	require.True(t, ok)
	require.Equal(t, endTxNum, asOf, "collapse detection reads plain state at block end")
	require.False(t, collapse.WithHistory())

	trie := trieReaderFor(hc, nil, kv.CommitmentDomain, firstTxNumInBlock)
	hcTrie, ok := trie.(*commitmentdb.CommitmentReplayStateReader)
	require.True(t, ok, "head-capture trie phase must install the dual-tx reader")
	asOf, ok = hcTrie.PlainStateAsOf()
	require.True(t, ok)
	require.Equal(t, firstTxNumInBlock, asOf, "trie phase reads plain state at the parent")
	require.True(t, trie.WithHistory(), "trie phase is read-only: PutBranch must no-op during witness capture")

	durableCollapse := collapseReaderFor(nil, nil, kv.CommitmentDomain, firstTxNumInBlock, endTxNum)
	splitReader, ok := durableCollapse.(*commitmentdb.SplitStateReader)
	require.True(t, ok, "durable collapse phase installs the split-history reader")
	asOf, ok = splitReader.PlainStateAsOf()
	require.True(t, ok)
	require.Equal(t, endTxNum, asOf, "durable collapse reads plain state at block end")

	durableTrie := trieReaderFor(nil, nil, kv.CommitmentDomain, firstTxNumInBlock)
	historyReader, ok := durableTrie.(*commitmentdb.HistoryStateReader)
	require.True(t, ok, "durable trie phase installs a plain history reader")
	require.Equal(t, firstTxNumInBlock, historyReader.AsOf())
}

// TestBuildWitnessResultHeadCapture_FailsClosedOnBadParent drives the head-capture build
// with a tip-pinned tx used as the parent of an older block, so the pinned commitment
// plane does not match parent(B). The build must fail a validation gate and return no
// result — a wrong witness is never produced. On a cache-only head-capture node nothing
// is cached and the block serves out-of-window: a miss never falls through to a history
// recompute.
func TestBuildWitnessResultHeadCapture_FailsClosedOnBadParent(t *testing.T) {
	for _, tc := range []struct {
		name      string
		cacheOnly bool
	}{
		{"nil cache", false},
		{"cache only", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			previousSchema := statecfg.Schema
			statecfg.EnableHistoricalCommitment()
			t.Cleanup(func() { statecfg.Schema = previousSchema })

			m, _, _ := rpcdaemontest.CreateTestExecModule(t)
			ctx := context.Background()

			require.NoError(t, m.DB.Update(ctx, func(tx kv.RwTx) error {
				return rawdb.WriteDBCommitmentHistoryEnabled(tx, true)
			}))

			api := NewPrivateDebugAPI(newBaseApiForTest(m), m.DB, nil, &rpccfg.DebugApiConfig{})
			if tc.cacheOnly {
				api.witnessCache = newWitnessResultCache(96, 0, true /*headCapture*/, true /*cacheOnly*/)
			}

			tx, err := api.db.BeginTemporalRo(ctx)
			require.NoError(t, err)
			defer tx.Rollback()

			// Block 3 is a non-empty old block; a tx pinned at the committed tip carries the
			// wrong parent commitment for it.
			const blockNum = uint64(3)
			bn := rpc.BlockNumber(blockNum)
			info, err := api.resolveWitnessBlock(ctx, tx, rpc.BlockNumberOrHash{BlockNumber: &bn})
			require.NoError(t, err)

			result, err := api.buildWitnessResultHeadCapture(ctx, tx, &rollingPin{tx: tx}, nil, info, witnessModeLegacy, witnessTrieMPT)
			require.Error(t, err, "a mispinned parent must fail a validation gate")
			require.Nil(t, result, "no witness is produced on gate failure")
			if !tc.cacheOnly {
				return
			}
			require.Equal(t, 0, api.witnessCache.Len(), "a gate failure caches nothing")

			served, err := api.ExecutionWitness(ctx, rpc.BlockNumberOrHash{BlockNumber: &bn}, nil, nil)
			require.ErrorIs(t, err, errWitnessOutOfWindow, "cache-only never recomputes a failed block from history")
			require.Nil(t, served)
		})
	}
}

// TestExecutionWitnessCacheOnlyServe pins the Task 7 cache-only serve contract for a
// head-capture minimal node (no commitment history, never recomputes): a by-number miss
// is out-of-window, a by-number hit serves the cached pointer, and a by-hash request for
// a still-resident but no-longer-canonical hash is rejected as reorged-away rather than
// served as canonical.
func TestExecutionWitnessCacheOnlyServe(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := NewPrivateDebugAPI(newBaseApiForTest(m), m.DB, nil, &rpccfg.DebugApiConfig{})
	ctx := context.Background()

	var block1Hash common.Hash
	require.NoError(t, m.DB.View(ctx, func(tx kv.Tx) error {
		var err error
		block1Hash, _, err = m.BlockReader.CanonicalHash(ctx, tx, 1)
		return err
	}))

	bn := rpc.BlockNumber(1)
	sentinel := &ExecutionWitnessResult{State: []hexutil.Bytes{{0xde, 0xad, 0xbe, 0xef}}}

	t.Run("by-number miss returns out-of-window, never recomputes", func(t *testing.T) {
		api.witnessCache = newWitnessResultCache(96, 0, true /*headCapture*/, true /*cacheOnly*/)
		t.Cleanup(func() { api.witnessCache = nil })

		result, err := api.ExecutionWitness(ctx, rpc.BlockNumberOrHash{BlockNumber: &bn}, nil, nil)
		require.ErrorIs(t, err, errWitnessOutOfWindow)
		require.Nil(t, result, "a cache-only miss must not build a witness")
		result, err = api.ExecutionWitness(ctx, rpc.BlockNumberOrHashWithNumber(1_000_000), nil, nil)
		require.ErrorIs(t, err, errWitnessOutOfWindow)
		require.Nil(t, result)
	})

	t.Run("canonical mode returns canonical-unavailable, not out-of-window", func(t *testing.T) {
		api.witnessCache = newWitnessResultCache(96, 0, true /*headCapture*/, true /*cacheOnly*/)
		t.Cleanup(func() { api.witnessCache = nil })

		canonical := "canonical"
		result, err := api.ExecutionWitness(ctx, rpc.BlockNumberOrHash{BlockNumber: &bn}, &canonical, nil)
		require.ErrorIs(t, err, errWitnessCanonicalUnavailable)
		require.Nil(t, result, "a cache-only node never builds a canonical witness")
	})

	t.Run("by-number hit serves cached pointer", func(t *testing.T) {
		cache := newWitnessResultCache(96, 0, true, true)
		cache.Add(block1Hash, sentinel)
		api.witnessCache = cache
		t.Cleanup(func() { api.witnessCache = nil })

		result, err := api.ExecutionWitness(ctx, rpc.BlockNumberOrHash{BlockNumber: &bn}, nil, nil)
		require.NoError(t, err)
		require.Same(t, sentinel, result, "a cached by-number request serves the stored pointer")
	})

	t.Run("by-number miss waits for the running build", func(t *testing.T) {
		cache := newWitnessResultCache(96, 0, true, true)
		registerFinishedBuild(cache, block1Hash, sentinel)
		api.witnessCache = cache
		t.Cleanup(func() { api.witnessCache = nil })

		hitBefore, awaitBefore := witnessCacheHitCounter.GetValueUint64(), witnessCacheAwaitCounter.GetValueUint64()
		result, err := api.ExecutionWitness(ctx, rpc.BlockNumberOrHash{BlockNumber: &bn}, nil, nil)
		require.NoError(t, err)
		require.Same(t, sentinel, result, "a cache-only miss must serve the running build, not out-of-window")
		require.Equal(t, hitBefore, witnessCacheHitCounter.GetValueUint64(), "a joined build is not a resident hit")
		require.Equal(t, awaitBefore+1, witnessCacheAwaitCounter.GetValueUint64(), "a joined build counts as an await")
	})

	t.Run("by-hash orphan is reorged-away, never serves the resident entry", func(t *testing.T) {
		// Store a non-canonical fork header at height 1 so a by-hash request resolves to
		// block 1 but the hash differs from the canonical one.
		var hdr *types.Header
		require.NoError(t, m.DB.View(ctx, func(tx kv.Tx) error {
			var err error
			hdr, err = m.BlockReader.HeaderByNumber(ctx, tx, 1)
			return err
		}))
		require.NotNil(t, hdr)
		fork := types.CopyHeader(hdr)
		fork.Extra = append(append([]byte{}, fork.Extra...), 0xff)
		forkHash := fork.Hash()
		require.NotEqual(t, block1Hash, forkHash)
		require.NoError(t, m.DB.Update(ctx, func(tx kv.RwTx) error {
			return rawdb.WriteHeader(tx, fork)
		}))

		cache := newWitnessResultCache(96, 0, true, true)
		cache.Add(forkHash, sentinel) // resident under the orphan hash
		api.witnessCache = cache
		t.Cleanup(func() { api.witnessCache = nil })

		byHash := rpc.BlockNumberOrHash{BlockHash: &forkHash}

		tx, err := api.db.BeginTemporalRo(ctx)
		require.NoError(t, err)
		defer tx.Rollback()
		result, hit, reorgedAway := api.serveFromWitnessCache(ctx, tx, byHash, witnessModeLegacy, witnessTrieMPT, witnessTrieMPT)
		require.False(t, hit, "a non-canonical by-hash request must not serve its resident entry")
		require.True(t, reorgedAway, "an orphan hash must be flagged reorged-away")
		require.Nil(t, result)

		_, err = api.ExecutionWitness(ctx, byHash, nil, nil)
		require.ErrorIs(t, err, errWitnessReorgedAway)

		// requireCanonical: true must still land in the reorged-away bucket, not the generic
		// out-of-window one: the serve path owns the canonical check for the orphan signal.
		byHashRequireCanonical := rpc.BlockNumberOrHash{BlockHash: &forkHash, RequireCanonical: true}
		result, hit, reorgedAway = api.serveFromWitnessCache(ctx, tx, byHashRequireCanonical, witnessModeLegacy, witnessTrieMPT, witnessTrieMPT)
		require.False(t, hit)
		require.True(t, reorgedAway, "requireCanonical must not collapse an orphan into a plain miss")
		require.Nil(t, result)

		_, err = api.ExecutionWitness(ctx, byHashRequireCanonical, nil, nil)
		require.ErrorIs(t, err, errWitnessReorgedAway)
	})
}

// TestGetWitnessHeadCaptureOutOfWindow pins that eth_getWitness on a head-capture minimal
// node (no commitment history, RLP/uncached, cannot recompute) returns the typed
// out-of-window error rather than the commitment-history hard gate.
func TestGetWitnessHeadCaptureOutOfWindow(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	ctx := context.Background()

	base := newBaseApiForTest(m)
	base.witnessCache = newWitnessResultCache(96, 0, true /*headCapture*/, true /*cacheOnly*/)
	api := newEthApiForTest(base, m.DB, nil, nil)

	bn := rpc.BlockNumber(1)
	_, err := api.GetWitness(ctx, rpc.BlockNumberOrHash{BlockNumber: &bn})
	require.ErrorIs(t, err, errWitnessOutOfWindow)
}

// TestGetWitnessHeadCaptureOutOfWindowWhenPruned pins that eth_getWitness on a head-capture
// minimal node returns the typed out-of-window error even for a block below the state-history
// prune horizon: the head-capture check must precede the prune-history gate so an old request
// gets one typed signal instead of a prune-history error.
func TestGetWitnessHeadCaptureOutOfWindowWhenPruned(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	ctx := context.Background()

	base := newBaseApiForTest(m)
	base.witnessCache = newWitnessResultCache(96, 0, true /*headCapture*/, true /*cacheOnly*/)
	// A history-distance prune mode that leaves block 1 below the prune horizon, so the
	// prune-history gate would fire first if it were still ahead of the head-capture check.
	mode := prune.Mode{Initialised: true, History: prune.Distance(1)}
	base._pruneMode.Store(&mode)
	api := newEthApiForTest(base, m.DB, nil, nil)

	bn := rpc.BlockNumber(1)
	_, err := api.GetWitness(ctx, rpc.BlockNumberOrHash{BlockNumber: &bn})
	require.ErrorIs(t, err, errWitnessOutOfWindow)
}

// TestGetWitness covers the eth_getWitness / eth_getTxWitness inputs the head-capture
// tests do not reach: genesis, a block hash, an unknown block, and the transaction
// index bound.
func TestGetWitness(t *testing.T) {
	runCommitmentV3Tests(t, testGetWitness)
}

func testGetWitness(t *testing.T, v3 bool) {
	previousAssert, previousSchema := dbg.AssertEnabled, statecfg.Schema
	dbg.AssertEnabled = true
	statecfg.EnableHistoricalCommitment()
	t.Cleanup(func() { dbg.AssertEnabled, statecfg.Schema = previousAssert, previousSchema })

	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	ctx := context.Background()
	require.NoError(t, m.DB.Update(ctx, func(tx kv.RwTx) error {
		return rawdb.WriteDBCommitmentHistoryEnabled(tx, true)
	}))
	requireCommitmentVariant(t, m, v3)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)

	// An empty witness is the one-byte version header, not zero bytes.
	emptyWitness := hexutil.Bytes{0x00}

	var block1Hash common.Hash
	require.NoError(t, m.DB.View(ctx, func(tx kv.Tx) error {
		var err error
		block1Hash, _, err = m.BlockReader.CanonicalHash(ctx, tx, 1)
		return err
	}))

	t.Run("genesis is an empty witness", func(t *testing.T) {
		bn := rpc.BlockNumber(0)
		got, err := api.GetWitness(ctx, rpc.BlockNumberOrHash{BlockNumber: &bn})
		require.NoError(t, err)
		require.Equal(t, emptyWitness, got)
	})

	bn := rpc.BlockNumber(1)
	byNumber, err := api.GetWitness(ctx, rpc.BlockNumberOrHash{BlockNumber: &bn})
	require.NoError(t, err)
	require.NotEqual(t, emptyWitness, byNumber, "block 1 must carry a real witness, not the empty one")

	t.Run("by hash matches by number", func(t *testing.T) {
		got, err := api.GetWitness(ctx, rpc.BlockNumberOrHashWithHash(block1Hash, true))
		require.NoError(t, err)
		require.Equal(t, byNumber, got)
	})

	t.Run("unknown block", func(t *testing.T) {
		unknown := rpc.BlockNumber(999_999)
		got, err := api.GetWitness(ctx, rpc.BlockNumberOrHash{BlockNumber: &unknown})
		var notFound rpc.BlockNotFoundErr
		require.ErrorAs(t, err, &notFound)
		require.Nil(t, got)
	})

	t.Run("tx witness for the first transaction", func(t *testing.T) {
		got, err := api.GetTxWitness(ctx, rpc.BlockNumberOrHash{BlockNumber: &bn}, 0)
		require.NoError(t, err)
		require.Equal(t, byNumber, got, "a tx witness carries the whole block's witness")
	})

	t.Run("tx index out of bounds", func(t *testing.T) {
		got, err := api.GetTxWitness(ctx, rpc.BlockNumberOrHash{BlockNumber: &bn}, 100)
		require.ErrorContains(t, err, "transaction index out of bounds")
		require.Nil(t, got)
	})

	// An index above math.MaxInt64 decodes fine and must not wrap negative past the bound.
	t.Run("tx index overflowing int is out of bounds", func(t *testing.T) {
		got, err := api.GetTxWitness(ctx, rpc.BlockNumberOrHash{BlockNumber: &bn}, hexutil.Uint(1)<<63)
		require.ErrorContains(t, err, "transaction index out of bounds")
		require.Nil(t, got)
	})

	for _, tc := range []struct {
		name            string
		history, blocks prune.BlockAmount
	}{
		{"pruned history", prune.Distance(1), prune.KeepAllBlocksPruneMode},
		{"pruned transactions", prune.KeepAllBlocksPruneMode, prune.Distance(1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := newBaseApiForTest(m)
			base._pruneMode.Store(&prune.Mode{Initialised: true, History: tc.history, Blocks: tc.blocks})
			api := newEthApiForTest(base, m.DB, nil, nil)

			got, err := api.GetWitness(ctx, rpc.BlockNumberOrHash{BlockNumber: &bn})
			require.ErrorIs(t, err, state.ErrPruned)
			require.Nil(t, got)
			got, err = api.GetTxWitness(ctx, rpc.BlockNumberOrHash{BlockNumber: &bn}, 0)
			require.ErrorIs(t, err, state.ErrPruned)
			require.Nil(t, got)
		})
	}
}

func TestGetWitnessV3HistoryPastBlock(t *testing.T) {
	m, testChain := newV3HistoryTestExecModule(t)
	require.NoError(t, m.InsertChain(testChain))
	requireCommitmentVariant(t, m, true)
	ctx := context.Background()
	debugAPI := newDebugApiForTest(m)
	ethAPI := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	bn := rpc.BlockNumber(3)
	at := rpc.BlockNumberOrHash{BlockNumber: &bn}

	witness, err := ethAPI.GetWitness(ctx, at)
	require.NoError(t, err)
	require.NotEmpty(t, witness)
	txWitness, err := ethAPI.GetTxWitness(ctx, at, 0)
	require.NoError(t, err)
	require.Equal(t, witness, txWitness)
	decodedTrie := witnessStreamTrie(t, witness)
	require.Equal(t, testChain.Blocks[1].Root(), decodedTrie.Hash())

	for _, mode := range []string{"legacy", "canonical"} {
		result, err := debugAPI.ExecutionWitness(ctx, at, &mode, nil)
		require.NoError(t, err, "mode %s", mode)
		require.NotEmpty(t, result.State, "mode %s state", mode)
		require.NotEmpty(t, result.Keys, "mode %s keys", mode)
		encoded, err := json.Marshal(result)
		require.NoError(t, err)
		var roundTrip ExecutionWitnessResult
		require.NoError(t, json.Unmarshal(encoded, &roundTrip))
		var accountKeys int
		for _, key := range result.Keys {
			if len(key) != len(common.Address{}) {
				continue
			}
			accountKeys++
			_, resolved := decodedTrie.GetAccount(crypto.Keccak256(key))
			require.True(t, resolved, "mode %s account %x must resolve from eth_getWitness", mode, key)
		}
		require.NotZero(t, accountKeys, "mode %s account keys", mode)
		root, err := ReplayExecutionWitness(&roundTrip, testChain.Blocks[2], m.ChainConfig, m.Engine)
		require.NoError(t, err, "mode %s stateless replay", mode)
		require.Equal(t, testChain.Blocks[2].Root(), root, "mode %s post-state root", mode)
	}
}

// TestGetWitnessRequiresCommitmentHistory pins that eth_getWitness reports the missing
// prerequisite rather than failing deeper in the build.
func TestGetWitnessRequiresCommitmentHistory(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	ctx := context.Background()
	require.NoError(t, m.DB.Update(ctx, func(tx kv.RwTx) error {
		return rawdb.WriteDBCommitmentHistoryEnabled(tx, false)
	}))
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)

	bn := rpc.BlockNumber(1)
	at := rpc.BlockNumberOrHash{BlockNumber: &bn}
	got, err := api.GetWitness(ctx, at)
	require.ErrorContains(t, err, "eth_getWitness requires commitment history: sync the node with --prune.include-commitment-history")
	requirePrunedHistoryCode(t, err)
	require.Nil(t, got)

	got, err = api.GetTxWitness(ctx, at, 0)
	requirePrunedHistoryCode(t, err)
	require.Nil(t, got)

	witness, err := newDebugApiForTest(m).ExecutionWitness(ctx, at, nil, nil)
	require.ErrorContains(t, err, "debug_executionWitness requires commitment history: sync the node with --prune.include-commitment-history")
	requirePrunedHistoryCode(t, err)
	require.Nil(t, witness)

	missing := rpc.BlockNumberOrHashWithNumber(1_000_000)
	_, err = api.GetWitness(ctx, missing)
	require.ErrorContains(t, err, "block not found")
	_, err = newDebugApiForTest(m).ExecutionWitness(ctx, missing, nil, nil)
	require.ErrorContains(t, err, "block not found")
	require.NotErrorIs(t, err, state.ErrPruned)
}

func TestGetWitnessCommitmentNotAtParentBlock(t *testing.T) {
	runCommitmentV3Tests(t, testGetWitnessCommitmentNotAtParentBlock)
}

func testGetWitnessCommitmentNotAtParentBlock(t *testing.T, v3 bool) {
	m, _ := chainWithoutStoredCommitmentHistory(t, v3)
	ctx := t.Context()
	ethAPI := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	at := rpc.BlockNumberOrHashWithNumber(1)

	_, witnessErr := ethAPI.GetWitness(ctx, at)
	_, txWitnessErr := ethAPI.GetTxWitness(ctx, at, 0)
	_, executionWitnessErr := newDebugApiForTest(m).ExecutionWitness(ctx, at, nil, nil)
	for name, err := range map[string]error{
		"eth_getWitness":         witnessErr,
		"eth_getTxWitness":       txWitnessErr,
		"debug_executionWitness": executionWitnessErr,
	} {
		t.Run(name, func(t *testing.T) {
			require.ErrorContains(t, err, "commitment trie for block 1")
			requirePrunedHistoryCode(t, err)
		})
	}
}

func TestGetWitnessRejectsPrunedCommitmentHistory(t *testing.T) {
	previousSchema := statecfg.Schema
	statecfg.EnableHistoricalCommitment()
	t.Cleanup(func() { statecfg.Schema = previousSchema })

	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	ctx := context.Background()
	require.NoError(t, m.DB.Update(ctx, func(tx kv.RwTx) error {
		return rawdb.WriteDBCommitmentHistoryEnabled(tx, true)
	}))
	ethAPI := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	debugAPI := newDebugApiForTest(m)

	const blockNumber = 3
	var firstTxNum uint64
	require.NoError(t, m.DB.ViewTemporal(ctx, func(tx kv.TemporalTx) (err error) {
		firstTxNum, err = ethAPI._txNumReader.Min(ctx, tx, blockNumber)
		return err
	}))
	at := rpc.BlockNumberOrHashWithNumber(blockNumber)
	calls := map[string]func() error{
		"eth_getWitness":         func() error { _, err := ethAPI.GetWitness(ctx, at); return err },
		"eth_getTxWitness":       func() error { _, err := ethAPI.GetTxWitness(ctx, at, 0); return err },
		"debug_executionWitness": func() error { _, err := debugAPI.ExecutionWitness(ctx, at, nil, nil); return err },
	}
	setCommitmentStart := func(txNum uint64) {
		db := historyFloorDB{TemporalRoDB: m.DB, starts: map[kv.Domain]uint64{kv.CommitmentDomain: txNum}}
		ethAPI.db, debugAPI.db = db, db
	}

	setCommitmentStart(firstTxNum)
	for name, call := range calls {
		require.NoError(t, call(), name)
	}
	setCommitmentStart(firstTxNum + 1)
	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			err := call()
			require.ErrorContains(t, err, "commitment history pruned")
			requirePrunedHistoryCode(t, err)
		})
	}
}

// A witness whose state nodes are wrong is caught only by the stateless replay, so the
// assert gate is what separates the two modes: off it is accepted, on it fails closed.
func TestWitnessStatelessVerifyOnlyRunsUnderAssert(t *testing.T) {
	previousAssert, previousSchema := dbg.AssertEnabled, statecfg.Schema
	statecfg.EnableHistoricalCommitment()
	t.Cleanup(func() { dbg.AssertEnabled, statecfg.Schema = previousAssert, previousSchema })

	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	ctx := context.Background()
	require.NoError(t, m.DB.Update(ctx, func(tx kv.RwTx) error {
		return rawdb.WriteDBCommitmentHistoryEnabled(tx, true)
	}))
	api := NewPrivateDebugAPI(newBaseApiForTest(m), m.DB, nil, &rpccfg.DebugApiConfig{})

	tx, err := api.db.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	block, err := api.blockByNumberWithSenders(ctx, tx, 1)
	require.NoError(t, err)
	require.NotNil(t, block)

	fullEngine, ok := api.engine().(rules.Engine)
	require.True(t, ok)

	bad := &ExecutionWitnessResult{State: []hexutil.Bytes{{0xde, 0xad, 0xbe, 0xef}}}

	dbg.AssertEnabled = false
	require.NoError(t, api.verifyWitnessStateless(ctx, tx, bad, block, fullEngine, block.Root(), common.Hash{}))

	t.Setenv("ERIGON_WITNESS_NO_VERIFY", "true")
	dbg.AssertEnabled = true
	require.Error(t, api.verifyWitnessStateless(ctx, tx, bad, block, fullEngine, block.Root(), common.Hash{}),
		"under the gate the stateless replay rejects a wrong witness")
}

func TestCanonicalWitnessReplaysCodeDeployedInTransaction(t *testing.T) {
	factory, existing := common.Address{0xa1}, common.Address{0xb1}
	runtimeCode := program.New().Sstore(1, 42).Op(vm.STOP).Bytes()
	initcode := program.New().ReturnData(runtimeCode).Bytes()
	factoryCode := program.New().Mstore(initcode, 0).
		Push(len(initcode)).Push(0).Push(0).Op(vm.CREATE, vm.POP).
		Call(nil, existing, 0, 0, 0, 0, 0).Op(vm.STOP).Bytes()
	eth, at := replayCanonicalWitnessWithCalls(t, types.GenesisAlloc{
		factory:  {Nonce: 1, Code: factoryCode},
		existing: {Nonce: 1, Code: runtimeCode},
	}, runtimeCode, factory)
	stored, err := eth.GetStorageAt(t.Context(), existing, "0x1", &at)
	require.NoError(t, err)
	require.Equal(t, common.HexToHash("0x2a"), stored)
}

func TestCanonicalWitnessReplaysCodeDestroyedInEarlierTransaction(t *testing.T) {
	factory, existing, beneficiary := common.Address{0xa1}, common.Address{0xb1}, common.Address{0xc1}
	runtimeCode := program.New().Selfdestruct(beneficiary).Bytes()
	initcode := program.New().ReturnData(runtimeCode).Bytes()
	eth, at := replayCanonicalWitnessWithCalls(t, types.GenesisAlloc{
		factory:  {Nonce: 1, Code: program.New().Create2ThenCall(initcode, 0).Bytes()},
		existing: {Nonce: 1, Code: runtimeCode},
	}, runtimeCode, factory, existing)
	created := types.CreateAddress2(factory, [32]byte{}, accounts.NewCode(initcode).Hash)
	code, err := ethGetCode(eth, t.Context(), created, &at)
	require.NoError(t, err)
	require.Empty(t, code)
	balance, err := eth.GetBalance(t.Context(), beneficiary, &at)
	require.NoError(t, err)
	require.Equal(t, uint256.NewInt(1), (*uint256.Int)(balance))
}

func replayCanonicalWitnessWithCalls(t *testing.T, alloc types.GenesisAlloc, deployedCode []byte, calls ...common.Address) (*APIImpl, rpc.BlockNumberOrHash) {
	t.Helper()
	previousSchema := statecfg.Schema
	t.Cleanup(func() { statecfg.Schema = previousSchema })
	statecfg.EnableHistoricalCommitment()

	key, err := crypto.HexToECDSA("0000000000000000000000000000000000000000000000000000000000000001")
	require.NoError(t, err)
	alloc[crypto.PubkeyToAddress(key.PublicKey)] = types.GenesisAccount{Balance: big.NewInt(common.Ether)}
	genesis := &types.Genesis{
		Config:   chain.TestChainBerlinConfig,
		GasLimit: 10_000_000,
		Alloc:    alloc,
	}
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(genesis), execmoduletester.WithKey(key))
	witnessBenchEnableHistory(t, m)
	pack, err := m.GenerateChain(1, func(_ int, b *blockgen.BlockGen) {
		for _, to := range calls {
			b.AddTx(witnessBenchSignedCall(t, b, key, to, nil))
		}
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(pack))

	mode := "canonical"
	block := pack.Blocks[0]
	at := rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(block.NumberU64()))
	witness, err := newDebugApiForTest(m).ExecutionWitness(t.Context(), at, &mode, nil)
	require.NoError(t, err)
	require.NotContains(t, witness.Codes, hexutil.Bytes(deployedCode))
	root, err := ReplayExecutionWitness(witness, block, m.ChainConfig, m.Engine)
	require.NoError(t, err)
	require.Equal(t, block.Root(), root)
	return newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil), at
}

func TestWitnessParentForAuRaGasLimit(t *testing.T) {
	config := &chain.Config{Aura: &chain.AuRaConfig{
		StepDuration:                     common.NewUint64(5),
		Validators:                       &chain.ValidatorSetJson{List: []common.Address{{1}}},
		BlockGasLimitContractTransitions: map[uint64]common.Address{0: {2}},
	}}
	engine, err := aura.NewAuRa(config.Aura, mdbxtest.NewTestDB(t, dbcfg.ChainDB))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, engine.Close()) })

	parent := &types.Header{Number: *uint256.NewInt(1)}
	header := &types.Header{Number: *uint256.NewInt(2), ParentHash: parent.Hash(), Difficulty: *uint256.NewInt(1)}
	reader := witnessHeaderReader{config: config, parent: parent}
	var gasLimitHeader *types.Header
	syscall := func(_ accounts.Address, _ []byte, _ *state.TransactionState, h *types.Header, _ bool) ([]byte, error) {
		gasLimitHeader = h
		return nil, nil
	}
	require.NoError(t, engine.Initialize(config, reader, header, nil, syscall, nil, nil))
	require.NotNil(t, gasLimitHeader)
	require.Equal(t, parent.Hash(), gasLimitHeader.Hash())
	require.Nil(t, reader.GetHeaderByHash(header.Hash()))
}

func TestExecBlockStatelesslyBalancer(t *testing.T) {
	for _, tc := range []struct {
		name        string
		parentTime  uint64
		wantRewrite bool
	}{
		{name: "activation", parentTime: 99, wantRewrite: true},
		{name: "after activation", parentTime: 100},
	} {
		t.Run(tc.name, func(t *testing.T) {
			witness, block, config := balancerReplayWitness(t, tc.parentTime, tc.wantRewrite)
			root, _, err := execBlockStatelessly(witness, block, config, merge.New(ethash.NewFaker()), block.Root(), witness.headerByNumber[block.NumberU64()-1].Root)
			require.NoError(t, err)
			require.Equal(t, block.Root(), root)
		})
	}
}

func TestExecBlockStatelesslyBalancerRejectsInvalidParent(t *testing.T) {
	witness, block, config := balancerReplayWitness(t, 99, true)
	parentNumber := block.NumberU64() - 1
	parent := witness.headerByNumber[parentNumber]
	parentAtWrongHeight := types.CopyHeader(parent)
	parentAtWrongHeight.Number.SetUint64(block.NumberU64())

	for _, tc := range []struct {
		name          string
		parent        *types.Header
		requestedHash common.Hash
	}{
		{name: "missing", requestedHash: parent.Hash()},
		{name: "wrong hash", parent: parent, requestedHash: common.Hash{}},
		{name: "wrong number", parent: parentAtWrongHeight, requestedHash: parentAtWrongHeight.Hash()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testWitness := *witness
			testWitness.headerByNumber = make(map[uint64]*types.Header)
			if tc.parent != nil {
				testWitness.headerByNumber[parentNumber] = tc.parent
			}
			header := block.Header()
			header.ParentHash = tc.requestedHash
			testBlock := types.NewBlockWithHeader(header, nil)
			_, _, err := execBlockStatelessly(&testWitness, testBlock, config, merge.New(ethash.NewFaker()), testBlock.Root(), parent.Root)
			require.ErrorIs(t, err, rules.ErrUnknownAncestor)
		})
	}
}

func TestNewWitnessStatelessRejectsMissingParentRoot(t *testing.T) {
	witness, _, _ := balancerReplayWitness(t, 99, true)
	for _, parentRoot := range []common.Hash{{}, {1}} {
		_, err := newWitnessStateless(witness, parentRoot)
		require.ErrorContains(t, err, "witness state has no node for parent root")
	}
}

func TestWitnessStatelessFinalizeUnwitnessedPaths(t *testing.T) {
	system := params.SystemAddress.Value()
	other := common.Address{0x11}
	untouched := accounts.NewAccount()
	funded := accounts.NewAccount()
	funded.Balance.SetUint64(1)
	stateTrie := trie.NewInMemoryTrie(nil)
	stateTrie.UpdateAccount(crypto.Keccak256(system[:]), &untouched)
	stateTrie.UpdateAccount(crypto.Keccak256(other[:]), &funded)
	nodes, err := stateTrie.RLPEncode()
	require.NoError(t, err)
	parentRoot := stateTrie.Hash()
	witness := &ExecutionWitnessResult{}
	for _, node := range nodes {
		if crypto.Keccak256Hash(node) == parentRoot {
			witness.State = append(witness.State, node)
		}
	}
	finalize := func(address accounts.Address, account accounts.Account, ignore bool) (common.Hash, error) {
		witnessCopy := *witness
		if ignore {
			witnessCopy.auraHistory = witnessHeaderReader{}
		}
		stateless, err := newWitnessStateless(&witnessCopy, parentRoot)
		require.NoError(t, err)
		require.NoError(t, stateless.UpdateAccountData(address, &accounts.Account{}, &account))
		return stateless.Finalize()
	}

	root, err := finalize(params.SystemAddress, untouched, true)
	require.NoError(t, err)
	require.Equal(t, parentRoot, root)
	_, err = finalize(params.SystemAddress, funded, true)
	require.ErrorContains(t, err, "cannot apply unresolved account update")
	_, err = finalize(params.SystemAddress, untouched, false)
	require.ErrorContains(t, err, "cannot apply unresolved account update")
	_, err = finalize(accounts.InternAddress(other), untouched, true)
	require.ErrorContains(t, err, "cannot apply unresolved account update")
}

func balancerReplayWitness(t *testing.T, parentTime uint64, wantRewrite bool) (*ExecutionWitnessResult, *types.Block, *chain.Config) {
	t.Helper()
	target := common.HexToAddress("0xc0de")
	code := accounts.NewCode([]byte{byte(vm.STOP)})
	config := chain.AllProtocolChanges.Copy()
	config.BalancerTime = common.NewUint64(100)
	config.BalancerRewriteBytecode = map[common.Address]hexutil.Bytes{target: code.Bytes}

	rewriteAccount := accounts.NewAccount()
	rewriteAccount.Balance.SetUint64(100)
	stateTrie := trie.NewInMemoryTrie(nil)
	addressHash := crypto.Keccak256(target[:])
	stateTrie.UpdateAccount(addressHash, &rewriteAccount)
	requestContract := accounts.NewAccount()
	requestContract.Nonce = 1
	requestContract.CodeHash = code.Hash
	for _, address := range []accounts.Address{
		config.GetWithdrawalRequestContract(), config.GetConsolidationRequestContract(),
		config.GetBuilderDepositContract(), config.GetBuilderExitContract(),
		config.GetValidatorPQRegistrationContract(), config.GetBuilderPQRegistrationContract(),
	} {
		value := address.Value()
		stateTrie.UpdateAccount(crypto.Keccak256(value[:]), &requestContract)
	}
	nodes, err := stateTrie.RLPEncode()
	require.NoError(t, err)
	witness := &ExecutionWitnessResult{Codes: []hexutil.Bytes{code.Bytes}}
	for _, node := range nodes {
		witness.State = append(witness.State, node)
	}

	parent := &types.Header{Number: *uint256.NewInt(1), Time: parentTime, Root: stateTrie.Hash()}
	witness.headerByNumber = map[uint64]*types.Header{1: parent}

	if wantRewrite {
		rewriteAccount.CodeHash = code.Hash
		stateTrie.UpdateAccount(addressHash, &rewriteAccount)
	}
	header := &types.Header{
		Number: *uint256.NewInt(2), Time: parentTime + 1, ParentHash: parent.Hash(),
		GasLimit: 30_000_000, Root: stateTrie.Hash(),
	}
	return witness, types.NewBlockWithHeader(header, nil), config
}

type fixedParentState struct {
	acc  map[accounts.Address]*accounts.Account
	slot map[accounts.StorageKey][]byte
}

func (p fixedParentState) GetCommittedAccount(addr accounts.Address) (*accounts.Account, bool) {
	a, ok := p.acc[addr]
	return a, ok
}

func (p fixedParentState) GetCommittedStorage(_ accounts.Address, key accounts.StorageKey) ([]byte, bool) {
	v, ok := p.slot[key]
	return v, ok
}

type fixedHistory struct {
	state.StateReader
	acc  map[accounts.Address]*accounts.Account
	slot map[accounts.StorageKey]uint256.Int
}

func (h fixedHistory) ReadAccountData(addr accounts.Address) (*accounts.Account, error) {
	return h.acc[addr], nil
}

func (h fixedHistory) ReadAccountStorage(_ accounts.Address, key accounts.StorageKey) (uint256.Int, bool, error) {
	v, ok := h.slot[key]
	return v, ok, nil
}

func TestParentStateReaderServesTheValidationsParentState(t *testing.T) {
	previous := dbg.AssertEnabled
	t.Cleanup(func() { dbg.AssertEnabled = previous })
	cached, absent, unseen := accounts.InternAddress(common.Address{1}), accounts.InternAddress(common.Address{2}), accounts.InternAddress(common.Address{3})
	full, empty, other := accounts.InternKey(common.Hash{1}), accounts.InternKey(common.Hash{2}), accounts.InternKey(common.Hash{3})
	history := fixedHistory{
		acc:  map[accounts.Address]*accounts.Account{cached: {Nonce: 7}, unseen: {Nonce: 9}},
		slot: map[accounts.StorageKey]uint256.Int{full: *uint256.NewInt(5), other: *uint256.NewInt(6)},
	}
	parent := fixedParentState{
		acc:  map[accounts.Address]*accounts.Account{cached: {Nonce: 7}, absent: nil},
		slot: map[accounts.StorageKey][]byte{full: {5}, empty: nil},
	}
	for _, asserts := range []bool{false, true} {
		dbg.AssertEnabled = asserts
		r := &parentStateReader{StateReader: history, parent: parent}
		acc, err := r.ReadAccountData(cached)
		require.NoError(t, err)
		require.Equal(t, uint64(7), acc.Nonce)
		acc.Nonce = 8
		require.Equal(t, uint64(7), parent.acc[cached].Nonce, "callers get a copy")
		acc, err = r.ReadAccountData(absent)
		require.NoError(t, err)
		require.Nil(t, acc)
		acc, err = r.ReadAccountData(unseen)
		require.NoError(t, err)
		require.Equal(t, uint64(9), acc.Nonce, "a key the validation never read comes from history")
		v, ok, err := r.ReadAccountStorage(cached, full)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, uint64(5), v.Uint64())
		v, ok, err = r.ReadAccountStorage(cached, empty)
		require.NoError(t, err)
		require.False(t, ok)
		require.True(t, v.IsZero())
		v, _, err = r.ReadAccountStorage(cached, other)
		require.NoError(t, err)
		require.Equal(t, uint64(6), v.Uint64())
	}

	dbg.AssertEnabled = true
	wrong := fixedParentState{acc: map[accounts.Address]*accounts.Account{cached: {Nonce: 1}}, slot: map[accounts.StorageKey][]byte{full: {4}}}
	r := &parentStateReader{StateReader: history, parent: wrong}
	_, err := r.ReadAccountData(cached)
	require.Error(t, err, "asserts reject a cached account that differs from history")
	_, _, err = r.ReadAccountStorage(cached, full)
	require.Error(t, err, "asserts reject a cached slot that differs from history")
}

func TestBuildAccessedStateStopsOnCancelledContext(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := NewPrivateDebugAPI(newBaseApiForTest(m), m.DB, nil, &rpccfg.DebugApiConfig{})
	tx, err := api.db.BeginTemporalRo(m.Ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	bn := rpc.BlockNumber(3)
	info, err := api.resolveWitnessBlock(m.Ctx, tx, rpc.BlockNumberOrHash{BlockNumber: &bn})
	require.NoError(t, err)
	require.NotEmpty(t, info.Block.Transactions())
	chainConfig, err := api.chainConfig(m.Ctx, tx)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(m.Ctx)
	cancel()
	_, _, err = api.buildAccessedState(ctx, tx, info.Block, chainConfig, api.engine(), info.FirstTxNumInBlock, witnessModeLegacy, nil, false)
	require.ErrorIs(t, err, context.Canceled)
}

type chainWitnesses struct {
	Legacy     [][]byte
	Canonical  [][]byte
	GetWitness []hexutil.Bytes
}

func requireWitnessStateSuperset(t *testing.T, hph, v3 []hexutil.Bytes, label string) {
	t.Helper()
	missing := countMissing(byteSet(hph), byteSet(v3))
	require.Zero(t, missing, "%s missing %d HPH state nodes", label, missing)
}

func witnessStreamTrie(t *testing.T, witness hexutil.Bytes) *trie.Trie {
	t.Helper()
	decoded, err := opstream.NewWitnessFromReader(bytes.NewReader(witness), false)
	require.NoError(t, err)
	decodedTrie, err := trie.BuildTrieFromWitness(decoded, false)
	require.NoError(t, err)
	return decodedTrie
}

func witnessStreamNodes(t *testing.T, witness hexutil.Bytes) []hexutil.Bytes {
	t.Helper()
	nodes, err := witnessStreamTrie(t, witness).RLPEncode()
	require.NoError(t, err)
	out := make([]hexutil.Bytes, len(nodes))
	for i, node := range nodes {
		out[i] = node
	}
	return out
}

func requireWitnessStreamSuperset(t *testing.T, hph, v3 hexutil.Bytes, label string) {
	t.Helper()
	missing := countMissing(byteSet(witnessStreamNodes(t, hph)), byteSet(witnessStreamNodes(t, v3)))
	require.Zero(t, missing, "%s missing %d HPH witness nodes", label, missing)
}

func collectChainWitnesses(t *testing.T, commitmentV3 bool, m *execmoduletester.ExecModuleTester, testChain *blockgen.ChainPack) chainWitnesses {
	previousAssert := dbg.AssertEnabled
	t.Cleanup(func() { dbg.AssertEnabled = previousAssert })
	dbg.AssertEnabled = true
	t.Cleanup(statecfg.SetCommitmentV3(commitmentV3))
	statecfg.EnableHistoricalCommitment()

	ctx := context.Background()
	require.NoError(t, m.DB.Update(ctx, func(tx kv.RwTx) error {
		return rawdb.WriteDBCommitmentHistoryEnabled(tx, true)
	}))
	var latest uint64
	require.NoError(t, m.DB.View(ctx, func(tx kv.Tx) error {
		var err error
		latest, err = stages.GetStageProgress(tx, stages.Execution)
		return err
	}))
	require.Positive(t, latest)
	require.Equal(t, uint64(testChain.Length()), latest)
	requireCommitmentVariant(t, m, commitmentV3)

	debugAPI := newDebugApiForTest(m)
	ethAPI := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	var out chainWitnesses
	for n := uint64(1); n <= latest; n++ {
		bn := rpc.BlockNumber(n)
		at := rpc.BlockNumberOrHash{BlockNumber: &bn}
		for _, mode := range []string{"legacy", "canonical"} {
			result, err := debugAPI.ExecutionWitness(ctx, at, &mode, nil)
			require.NoError(t, err, "block %d mode %s", n, mode)
			encoded, err := json.Marshal(result)
			require.NoError(t, err)
			if mode == "legacy" {
				out.Legacy = append(out.Legacy, encoded)
			} else {
				out.Canonical = append(out.Canonical, encoded)
			}
		}
		witness, err := ethAPI.GetWitness(ctx, at)
		require.NoError(t, err, "block %d eth_getWitness", n)
		out.GetWitness = append(out.GetWitness, witness)
	}
	return out
}

func assertDualCommitmentState(t *testing.T, m *execmoduletester.ExecModuleTester, blockNum uint64) {
	t.Helper()
	tx, err := m.DB.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	blockHash, _, err := m.BlockReader.CanonicalHash(t.Context(), tx, blockNum)
	require.NoError(t, err)
	shadowRoot, err := rawdb.ReadShadowStateRoot(tx, blockHash, blockNum)
	require.NoError(t, err)
	require.Len(t, shadowRoot, 32)
	require.NotEqual(t, common.Hash{}, common.BytesToHash(shadowRoot))
	maxTxNum, err := m.BlockReader.TxnumReader().Max(t.Context(), tx, blockNum)
	require.NoError(t, err)
	state, ok, err := tx.GetAsOf(kv.CommitmentBinDomain, commitmentdb.KeyCommitmentState, maxTxNum+1)
	require.NoError(t, err)
	require.True(t, ok)
	_, stateBlockNum := commitmentdb.DecodeTxBlockNums(state)
	require.Equal(t, blockNum, stateBlockNum)
}

func TestWitnessesMatchHPHUnderCommitmentV3(t *testing.T) {
	var hph, v3, dual chainWitnesses
	require.True(t, t.Run("hph", func(t *testing.T) {
		t.Cleanup(statecfg.SetCommitmentV3(false))
		statecfg.EnableHistoricalCommitment()
		m, testChain, _ := rpcdaemontest.CreateTestExecModule(t)
		hph = collectChainWitnesses(t, false, m, testChain)
	}))
	require.True(t, t.Run("v3", func(t *testing.T) {
		t.Cleanup(statecfg.SetCommitmentV3(true))
		statecfg.EnableHistoricalCommitment()
		m, testChain, _ := rpcdaemontest.CreateTestExecModule(t)
		v3 = collectChainWitnesses(t, true, m, testChain)
	}))
	require.True(t, t.Run("v3 hex+bin", func(t *testing.T) {
		configurePBTWitnessGlobals(t, true, true)
		m, testChain := rpcdaemontest.CreateTestExecModuleNoInsert(t, execmoduletester.WithEnableDomain(kv.CommitmentBinDomain))
		require.NoError(t, m.InsertChain(testChain))
		dual = collectChainWitnesses(t, true, m, testChain)
		for n := range dual.Legacy {
			assertDualCommitmentState(t, m, uint64(n+1))
		}
	}))
	require.Equal(t, v3, dual)
	require.NotEmpty(t, hph.Legacy)
	for n := range hph.Legacy {
		var hphLegacy, v3Legacy ExecutionWitnessResult
		require.NoError(t, json.Unmarshal(hph.Legacy[n], &hphLegacy))
		require.NoError(t, json.Unmarshal(v3.Legacy[n], &v3Legacy))
		requireWitnessStateSuperset(t, hphLegacy.State, v3Legacy.State, fmt.Sprintf("debug_executionWitness legacy, block %d", n+1))
		require.Equal(t, string(hph.Canonical[n]), string(v3.Canonical[n]), "debug_executionWitness canonical, block %d", n+1)
		requireWitnessStreamSuperset(t, hph.GetWitness[n], v3.GetWitness[n], fmt.Sprintf("eth_getWitness, block %d", n+1))
	}
}

func TestHeadCaptureRejectsWrongTracedRoot(t *testing.T) {
	m, testChain := newV3HistoryTestExecModule(t)
	require.NoError(t, m.InsertChain(testChain.Slice(0, 1)))
	pin, err := openRollingPin(t.Context(), m.DB)
	require.NoError(t, err)
	t.Cleanup(pin.close)
	require.NoError(t, m.InsertChain(testChain.Slice(1, 2)))
	committed, err := m.DB.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer committed.Rollback()
	api := NewPrivateDebugAPI(newBaseApiForTest(m), m.DB, nil, &rpccfg.DebugApiConfig{})
	bn := rpc.BlockNumber(2)
	info, err := api.resolveWitnessBlock(t.Context(), committed, rpc.BlockNumberOrHash{BlockNumber: &bn})
	require.NoError(t, err)
	header := info.Block.Header()
	header.Root = common.Hash{0xde, 0xad}
	info.Block = info.Block.WithSeal(header)
	result, err := api.buildWitnessResultHeadCapture(t.Context(), committed, pin, &commitmentdb.ParentRecords{}, info, witnessModeLegacy, witnessTrieMPT)
	require.ErrorContains(t, err, "commitment root mismatch (traced=true)")
	require.Nil(t, result)
}
