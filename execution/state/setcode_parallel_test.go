package state

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// codeReader is a stub StateReader that returns a pre-configured account with
// code for one address.  All other addresses return nil.
type codeReader struct {
	emptyReader
	addr    accounts.Address
	account *accounts.Account
	code    []byte
}

func (r *codeReader) ReadAccountData(addr accounts.Address) (*accounts.Account, error) {
	if addr == r.addr {
		a := &accounts.Account{}
		a.Copy(r.account)
		return a, nil
	}
	return nil, nil
}

func (r *codeReader) ReadAccountCode(addr accounts.Address) ([]byte, error) {
	if addr == r.addr {
		return r.code, nil
	}
	return nil, nil
}

func (r *codeReader) ReadAccountCodeSize(addr accounts.Address) (int, error) {
	if addr == r.addr {
		return len(r.code), nil
	}
	return 0, nil
}

// TestSetCodeParallel_RevertToOriginalBug verifies that the "revert-to-original"
// optimisation in SetCode does not incorrectly delete CodePath writes when a
// prior transaction within the same block cleared the code.
//
// Scenario (EIP-7702 delegation flip):
//   - Domain has account with delegation code (hash A).
//   - TX 88 clears the code → writes EmptyCodeHash to versionMap.
//   - TX 90 re-sets the same delegation code.
//
// Before the fix, SetCode compared codeHash against stateObject.original.CodeHash
// which holds the *domain* value (hash A), not the versionMap value (empty).
// Because codeHash == original.CodeHash, the optimisation deleted the CodePath
// write, causing subsequent GetCode reads to return empty code via the versionMap.
func TestSetCodeParallel_RevertToOriginalBug(t *testing.T) {
	delegationCode := []byte{
		0xef, 0x01, 0x00,
		0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a,
		0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10, 0x11, 0x12, 0x13, 0x14,
	}
	codeHashA := accounts.InternCodeHash(crypto.Keccak256Hash(delegationCode))

	addr := accounts.InternAddress([20]byte{0xDE, 0xAD})

	// Domain state: account exists with delegation code hash A.
	domainAccount := accounts.NewAccount()
	domainAccount.CodeHash = codeHashA
	domainAccount.Nonce = 1

	reader := &codeReader{
		addr:    addr,
		account: &domainAccount,
		code:    delegationCode,
	}

	vm := NewVersionMap(nil)

	// -----------------------------------------------------------
	// TX 88: clear the code (write EmptyCodeHash + nil code)
	// -----------------------------------------------------------
	ibs88 := NewWithVersionMap(reader, vm)
	defer ibs88.Close()
	ibs88.WithTxContext(100, 88)
	ibs88.SetVersion(0)

	err := ibs88.SetCode(addr, nil, tracing.CodeChangeUnspecified) // clear code
	require.NoError(t, err)

	// Flush TX 88 writes to versionMap
	writes88 := ibs88.Writes()
	vm.FlushWrites(writes88, true)

	// Verify TX 88 wrote empty code hash to versionMap
	ch, rr, ok := vm.ReadCodeHash(addr, 89)
	require.Equal(t, MVReadResultDone, rr.Status(), "TX 88 should have written CodeHashPath")
	require.True(t, ok)
	assert.Equal(t, accounts.EmptyCodeHash, ch, "TX 88 should have written EmptyCodeHash")

	// -----------------------------------------------------------
	// TX 90: re-set the same delegation code (hash A)
	// -----------------------------------------------------------
	ibs90 := NewWithVersionMap(reader, vm)
	defer ibs90.Close()
	ibs90.WithTxContext(100, 90)
	ibs90.SetVersion(0)

	err = ibs90.SetCode(addr, delegationCode, tracing.CodeChangeUnspecified)
	require.NoError(t, err)

	// -----------------------------------------------------------
	// Verify: GetCode on the TX 90 IBS should return the delegation code,
	// NOT empty/nil.
	// -----------------------------------------------------------
	code, err := ibs90.GetCode(addr)
	require.NoError(t, err)
	assert.Equal(t, delegationCode, code,
		"GetCode after SetCode(delegationCode) should return the delegation code, not empty")

	// Also verify that the writes contain the CodePath entry.
	writes90 := ibs90.Writes()
	_, hasCodeWrite := writes90.GetCode(addr)
	assert.True(t, hasCodeWrite,
		"TX 90 should have a CodePath write in writes (the revert-to-original optimisation should NOT have fired)")
}

// TestSetCodeParallel_ValidatedFloorNotSuppressed pins the early-break wrong-root:
// SetCode's net-zero suppression must treat a Validated predecessor floor as
// resolved, not fall back to the stale pre-block original.
//
// Scenario (EIP-7702 re-delegation):
//   - Domain: EOA delegated to A (codehash A).
//   - TX 17 re-delegates to B → writes codehash B, then Validated (not yet Done).
//   - TX 46 re-delegates back to A.
//
// The tx-start baseline seen by TX 46 is B (TX 17's Validated floor), so writing A
// is a real change and must be recorded. Before the fix SetCode only trusted a
// Done floor, so under early-break it took origHash from the pre-block original (A);
// A == origHash made the suppression fire and dropped the codehash write, leaving
// the final codehash stuck at B.
func TestSetCodeParallel_ValidatedFloorNotSuppressed(t *testing.T) {
	delegationCodeA := []byte{
		0xef, 0x01, 0x00,
		0xa1, 0xa2, 0xa3, 0xa4, 0xa5, 0xa6, 0xa7, 0xa8, 0xa9, 0xaa,
		0xab, 0xac, 0xad, 0xae, 0xaf, 0xb0, 0xb1, 0xb2, 0xb3, 0xb4,
	}
	delegationCodeB := []byte{
		0xef, 0x01, 0x00,
		0xc1, 0xc2, 0xc3, 0xc4, 0xc5, 0xc6, 0xc7, 0xc8, 0xc9, 0xca,
		0xcb, 0xcc, 0xcd, 0xce, 0xcf, 0xd0, 0xd1, 0xd2, 0xd3, 0xd4,
	}
	codeHashA := accounts.InternCodeHash(crypto.Keccak256Hash(delegationCodeA))
	codeHashB := accounts.InternCodeHash(crypto.Keccak256Hash(delegationCodeB))

	addr := accounts.InternAddress([20]byte{0x5b, 0x2f})

	domainAccount := accounts.NewAccount()
	domainAccount.CodeHash = codeHashA
	domainAccount.Nonce = 8
	reader := &codeReader{addr: addr, account: &domainAccount, code: delegationCodeA}

	vm := NewVersionMap(nil)

	// TX 17: re-delegate to B, flushed as Validated (pre-seal early-break state).
	ibs17 := NewWithVersionMap(reader, vm)
	defer ibs17.Close()
	ibs17.WithTxContext(100, 17)
	ibs17.SetVersion(0)
	require.NoError(t, ibs17.SetCode(addr, delegationCodeB, tracing.CodeChangeAuthorization))
	writes17 := ibs17.Writes()
	vm.FlushWrites(writes17, false)
	vm.MarkWritesValidated(writes17, nil)

	ch, rr, ok := vm.ReadCodeHash(addr, 46)
	require.True(t, ok)
	require.Equal(t, MVReadResultValidated, rr.Status(), "TX 17 floor must be Validated (early-break)")
	assert.Equal(t, codeHashB, ch)

	// TX 46: re-delegate back to A. A != Validated floor B, so the write stands.
	ibs46 := NewWithVersionMap(reader, vm)
	defer ibs46.Close()
	ibs46.WithTxContext(100, 46)
	ibs46.SetVersion(0)
	require.NoError(t, ibs46.SetCode(addr, delegationCodeA, tracing.CodeChangeAuthorization))

	code, err := ibs46.GetCode(addr)
	require.NoError(t, err)
	assert.Equal(t, delegationCodeA, code, "GetCode must return the re-delegation, not the Validated floor")

	writes46 := ibs46.Writes()
	_, hasCodeWrite := writes46.GetCode(addr)
	assert.True(t, hasCodeWrite, "TX 46 codehash write must NOT be suppressed against a Validated floor")
	_, hasHashWrite := writes46.GetCodeHash(addr)
	assert.True(t, hasHashWrite, "TX 46 must record CodeHashPath so the final codehash is A, not B")
}

// TestSetCodeParallel_NoMaterialize_DelegateThenRevoke pins the within-tx
// delegate-then-revoke net-zero elision on the cache-free (noMaterialize) path
// — the EIP-7702 case that regressed the BAL hive suite.
//
// A single tx sets a delegation on an EOA then revokes it (sets code back to
// empty). The net effect is no code change, so both code writes must fold away.
// Without the current-code seed, the transient stateObject rebuilt for the
// second SetCode saw the tx-start (empty) code as its prev, computed
// written=false for the revoke, and left the first SetCode's cell in place —
// producing wrong code and a receiptHash mismatch.
func TestSetCodeParallel_NoMaterialize_DelegateThenRevoke(t *testing.T) {
	delegationCode := []byte{
		0xef, 0x01, 0x00,
		0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a,
		0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10, 0x11, 0x12, 0x13, 0x14,
	}
	addr := accounts.InternAddress([20]byte{0xDE, 0xAD})

	// EOA with no code at tx start.
	acc := accounts.NewAccount()
	acc.Nonce = 1
	reader := &codeReader{addr: addr, account: &acc}

	ts := NewWithVersionMap(reader, NewVersionMap(nil))
	ts.WithTxContext(100, 5)
	ts.SetVersion(0)

	require.NoError(t, ts.SetCode(addr, delegationCode, tracing.CodeChangeUnspecified))
	require.NoError(t, ts.SetCode(addr, nil, tracing.CodeChangeUnspecified)) // revoke

	code, err := ts.GetCode(addr)
	require.NoError(t, err)
	assert.Empty(t, code, "delegate-then-revoke must leave the code empty")

	writes := ts.Writes()
	_, hasCodeWrite := writes.GetCode(addr)
	assert.False(t, hasCodeWrite, "net-zero delegate-then-revoke must fold away the CodePath write")
}

// Authorization processing reads an absent authority's code hash before the
// first delegation creates it. The revoke is not net-zero for an account created
// in this tx: folding its code writes away would expose that read.
func TestSetCodeParallel_NoMaterialize_DelegateThenRevokeAbsentAccount(t *testing.T) {
	addr := accounts.InternAddress([20]byte{0xDE, 0xAD})
	delegation := types.AddressToDelegation(accounts.InternAddress([20]byte{0x01}))
	ts := NewWithVersionMap(&emptyReader{}, NewVersionMap(nil))

	_, err := ts.GetCodeHash(addr)
	require.NoError(t, err)
	require.NoError(t, ts.SetCode(addr, delegation, tracing.CodeChangeAuthorization))
	require.NoError(t, ts.SetCode(addr, nil, tracing.CodeChangeAuthorizationClear))

	codeHash, err := ts.GetCodeHash(addr)
	require.NoError(t, err)
	assert.Equal(t, accounts.EmptyCodeHash, codeHash)
}

// An account created by an earlier tx exists at tx start through that tx's
// flushed record. Delegating and revoking it is net-zero, so no code write may
// remain: it would become a spurious BAL code change.
func TestSetCodeParallel_NoMaterialize_DelegateThenRevokeBALCreatedAccount(t *testing.T) {
	addr := accounts.InternAddress([20]byte{0xDE, 0xAD})
	delegation := types.AddressToDelegation(accounts.InternAddress([20]byte{0x01}))
	bal := types.BlockAccessList{{
		Address:      addr.Value(),
		NonceChanges: []*types.NonceChange{{Index: 1, Value: 1}},
	}}
	vm := NewVersionMap(bal)
	vm.WriteAddress(addr, Version{TxIndex: 0}, &accounts.Account{Nonce: 1, CodeHash: accounts.EmptyCodeHash}, true)
	ts := NewWithVersionMap(&emptyReader{}, vm)
	ts.WithTxContext(100, 1)

	require.NoError(t, ts.SetCode(addr, delegation, tracing.CodeChangeAuthorization))
	require.NoError(t, ts.SetCode(addr, nil, tracing.CodeChangeAuthorizationClear))

	_, hasCodeWrite := ts.Writes().GetCode(addr)
	assert.False(t, hasCodeWrite)
}

// A later EIP-7702 authorization must see a delegation set earlier in the
// same transaction, even before the write reaches the version map.
func TestGetDelegatedDesignationParallel_NoMaterialize_OwnWrite(t *testing.T) {
	target := accounts.InternAddress([20]byte{0xBB, 0xBB})
	delegationCode := types.AddressToDelegation(target)
	addr := accounts.InternAddress([20]byte{0xAA, 0xAA})

	acc := accounts.NewAccount()
	acc.Nonce = 1
	reader := &codeReader{addr: addr, account: &acc}

	ts := NewWithVersionMap(reader, NewVersionMap(nil))
	ts.WithTxContext(100, 5)
	ts.SetVersion(0)

	require.NoError(t, ts.SetCode(addr, delegationCode, tracing.CodeChangeAuthorization))

	got, ok, err := ts.GetDelegatedDesignation(addr, false)
	require.NoError(t, err)
	assert.True(t, ok, "own-tx delegation must be visible to GetDelegatedDesignation")
	assert.Equal(t, target, got)
}

// TestGetDelegatedDesignation_TracksSplitCodePublish reproduces a narrow
// optimistic concurrency control (OCC) window where a prior transaction's
// CodeHashPath is visible before its CodePath. The speculative read must record
// the missing code size so validation rejects it once the delegation bytecode is
// published.
func TestGetDelegatedDesignation_TracksSplitCodePublish(t *testing.T) {
	t.Parallel()
	authority := accounts.InternAddress([20]byte{0xaa})
	delegate := accounts.InternAddress([20]byte{0xbb})
	delegation := accounts.NewCode(types.AddressToDelegation(delegate))
	domainAccount := accounts.NewAccount()
	domainAccount.Nonce = 1
	domainAccount.CodeHash = accounts.EmptyCodeHash
	reader := &codeReader{addr: authority, account: &domainAccount}
	vm := NewVersionMap(nil)
	priorVersion := Version{TxIndex: 0, Incarnation: 0}
	vm.WriteCodeHash(authority, priorVersion, delegation.Hash, true)
	ts := NewWithVersionMap(reader, vm)
	defer ts.Close()
	ts.WithTxContext(1, 1)
	ts.SetVersion(0)
	hash, err := ts.GetCodeHash(authority)
	require.NoError(t, err)
	require.Equal(t, delegation.Hash, hash)
	_, delegated, err := ts.GetDelegatedDesignation(authority, false)
	require.NoError(t, err)
	require.False(t, delegated)
	reads := ts.Reads()
	_, tracked := reads.GetCodeSize(authority)
	require.True(t, tracked)
	io := NewVersionedIO(1)
	io.RecordReads(Version{TxIndex: 1, Incarnation: 0}, reads)
	vm.WriteCode(authority, priorVersion, delegation, true)
	vm.WriteCodeSize(authority, priorVersion, delegation.Len(), true)
	validity := vm.ValidateVersion(1, io, func(readVersion, writeVersion Version) VersionValidity {
		if readVersion == writeVersion {
			return VersionValid
		}
		return VersionInvalid
	}, false, "")
	require.Equal(t, VersionInvalid, validity)
}

// The stored hash is deliberately not keccak(code): a call must take the hash
// from the same read as the code, not hash the bytes again.
func TestResolveCodeTakesTheHashFromTheRead(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress([20]byte{0xC0, 0xDE})
	code := []byte{0x60, 0x00, 0x60, 0x00, 0xf3}
	hash := accounts.InternCodeHash([32]byte{0x12, 0x34})
	r := &codeReader{addr: addr, account: &accounts.Account{CodeHash: hash, Incarnation: 1}, code: code}
	ts := NewWithVersionMap(r, NewVersionMap(nil))
	got, err := ts.ResolveCode(addr, true)
	require.NoError(t, err)
	require.Equal(t, code, got.Bytes)
	require.Equal(t, hash, got.Hash)
}

func TestSetCodeTracesPrecedingTransactionCode(t *testing.T) {
	addr := accounts.InternAddress([20]byte{1})
	old, preceding := accounts.NewCode([]byte{1}), accounts.NewCode([]byte{2})
	account := accounts.NewAccount()
	account.CodeHash = old.Hash
	reader := &codeReader{addr: addr, account: &account, code: old.Bytes}
	vm := NewVersionMap(nil)
	vm.WriteCode(addr, Version{TxIndex: 0}, preceding, true)
	vm.WriteCodeHash(addr, Version{TxIndex: 0}, preceding.Hash, true)
	ts := NewWithVersionMap(reader, vm)
	defer ts.Close()
	ts.WithTxContext(1, 1)
	var previous accounts.Code
	ts.SetHooks(&tracing.Hooks{OnCodeChangeV2: func(_ accounts.Address, hash accounts.CodeHash, code []byte, _ accounts.CodeHash, _ []byte, _ tracing.CodeChangeReason) {
		previous = accounts.Code{Hash: hash, Bytes: code}
	}})
	require.NoError(t, ts.SetCode(addr, []byte{3}, tracing.CodeChangeSelfDelegation))
	require.Equal(t, preceding, previous)
}

func TestRevertOfWriteBackToOriginalCode(t *testing.T) {
	addr := accounts.InternAddress([20]byte{1})
	original, replacement := accounts.NewCode([]byte{1}), accounts.NewCode([]byte{2})
	account := accounts.NewAccount()
	account.CodeHash = original.Hash
	ts := NewWithVersionMap(&codeReader{addr: addr, account: &account, code: original.Bytes}, NewVersionMap(nil))
	defer ts.Close()
	ts.WithTxContext(1, 0)

	require.NoError(t, ts.SetCode(addr, replacement.Bytes, tracing.CodeChangeSelfDelegation))
	snapshot := ts.PushSnapshot()
	require.NoError(t, ts.SetCode(addr, original.Bytes, tracing.CodeChangeSelfDelegation))
	_, written := ts.writes.GetCode(addr)
	require.False(t, written)
	ts.RevertToSnapshot(snapshot, errors.New("revert"))
	ts.PopSnapshot(snapshot)

	hash, err := ts.GetCodeHash(addr)
	require.NoError(t, err)
	require.Equal(t, replacement.Hash, hash)
	write, written := ts.writes.GetCode(addr)
	require.True(t, written)
	require.Equal(t, replacement, write.Val)
}

func TestPendingDelegationRevertsAndResets(t *testing.T) {
	ts := New(NewNoopReader())
	defer ts.Close()
	authority := accounts.InternAddress([20]byte{1})
	first := accounts.InternAddress([20]byte{2})
	second := accounts.InternAddress([20]byte{3})
	ts.SetPendingDelegation(authority, first)
	snapshot := ts.PushSnapshot()
	ts.SetPendingDelegation(authority, second)
	ts.RevertToSnapshot(snapshot, errors.New("revert"))
	ts.PopSnapshot(snapshot)
	require.NoError(t, ts.CommitPendingDelegations())
	got, err := ts.GetCode(authority)
	require.NoError(t, err)
	require.Equal(t, types.AddressToECDSADisabledDelegation(first), got)

	ts.SetPendingDelegation(authority, second)
	ts.Reset()
	require.NoError(t, ts.CommitPendingDelegations())
	got, err = ts.GetCode(authority)
	require.NoError(t, err)
	require.Empty(t, got)
}

func TestGetDelegatedDesignationReadsCodeOnlyAtDelegationSize(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress([20]byte{0xaa})
	target := accounts.InternAddress([20]byte{0xbb})
	ecdsaDisabled := types.AddressToECDSADisabledDelegation(target)
	for _, tc := range []struct {
		name               string
		code               []byte
		allowECDSADisabled bool
		delegated          bool
	}{
		{name: "empty code"},
		{name: "max-size code", code: make([]byte, params.MaxCodeSize)},
		{name: "delegation-size code", code: make([]byte, types.DelegateDesignationCodeSize)},
		{name: "delegation", code: types.AddressToDelegation(target), delegated: true},
		{name: "ECDSA-disabled delegation", code: ecdsaDisabled},
		{name: "ECDSA-disabled delegation allowed", code: ecdsaDisabled, allowECDSADisabled: true, delegated: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			account := accounts.NewAccount()
			account.Nonce = 1
			account.CodeHash = accounts.NewCode(tc.code).Hash
			ts := NewWithVersionMap(&codeReader{addr: addr, account: &account, code: tc.code}, NewVersionMap(nil))
			defer ts.Close()
			ts.WithTxContext(1, 0)
			ts.SetVersion(0)

			got, delegated, err := ts.GetDelegatedDesignation(addr, tc.allowECDSADisabled)
			require.NoError(t, err)
			require.Equal(t, tc.delegated, delegated)
			if tc.delegated {
				require.Equal(t, target, got)
			}
			reads := ts.Reads()
			_, sizeRead := reads.GetCodeSize(addr)
			_, codeRead := reads.GetCode(addr)
			require.True(t, sizeRead, "the code-size read is not in the read set")
			require.Equal(t, len(tc.code) == types.DelegateDesignationCodeSize, codeRead, "code read")
		})
	}
}
