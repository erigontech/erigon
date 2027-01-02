// Copyright 2016 The go-ethereum Authors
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

package state

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/big"
	"math/rand"
	"reflect"
	"strings"
	"testing"
	"testing/quick"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/u256"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/db/state/execctx/execctxapi"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func TestSnapshotRandom(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	t.Parallel()
	config := &quick.Config{MaxCount: 10}
	ts := &snapshotTest{}
	err := quick.Check(func() bool {
		return ts.run(t)
	}, config)
	if cerr, ok := errors.AsType[*quick.CheckError](err); ok {
		test := cerr.In[0].(*snapshotTest)
		t.Errorf("%v:\n%s", test.err, test)
	} else if err != nil {
		t.Error(err)
	}
}

// A snapshotTest checks that reverting TransactionState snapshots properly undoes all changes
// captured by the snapshot. Instances of this test with pseudorandom content are created
// by Generate.
//
// The test works as follows:
//
// A new state is created and all actions are applied to it. Several snapshots are taken
// in between actions. The test then reverts each snapshot. For each snapshot the actions
// leading up to it are replayed on a fresh, empty state. The behaviour of all public
// accessor methods on the reverted state must match the return value of the equivalent
// methods on the replayed state.
type snapshotTest struct {
	addrs     []accounts.Address // all account addresses
	actions   []testAction       // modifications to the state
	snapshots []int              // actions indexes at which snapshot is taken
	err       error              // failure details are reported through this field
}

type testAction struct {
	name   string
	fn     func(testAction, *TransactionState) error
	args   []int64
	noAddr bool
}

// newTestAction creates a random action that changes state.
func newTestAction(addr accounts.Address, r *rand.Rand) testAction {
	actions := []testAction{
		{
			name: "SetBalance",
			fn: func(a testAction, s *TransactionState) error {
				return s.SetBalance(addr, u256.U64(uint64(a.args[0])), tracing.BalanceChangeUnspecified)
			},
			args: make([]int64, 1),
		},
		{
			name: "AddBalance",
			fn: func(a testAction, s *TransactionState) error {
				return s.AddBalance(addr, u256.U64(uint64(a.args[0])), tracing.BalanceChangeUnspecified)
			},
			args: make([]int64, 1),
		},
		{
			name: "SetNonce",
			fn: func(a testAction, s *TransactionState) error {
				return s.SetNonce(addr, uint64(a.args[0]), tracing.NonceChangeUnspecified)
			},
			args: make([]int64, 1),
		},
		{
			name: "SetState",
			fn: func(a testAction, s *TransactionState) error {
				var key common.Hash
				binary.BigEndian.PutUint16(key[:], uint16(a.args[0]))
				val := uint256.NewInt(uint64(a.args[1]))
				return s.SetState(addr, accounts.InternKey(key), *val)
			},
			args: make([]int64, 2),
		},
		{
			name: "SetCode",
			fn: func(a testAction, s *TransactionState) error {
				code := make([]byte, 16)
				binary.BigEndian.PutUint64(code, uint64(a.args[0]))
				binary.BigEndian.PutUint64(code[8:], uint64(a.args[1]))
				return s.SetCode(addr, code, tracing.CodeChangeUnspecified)
			},
			args: make([]int64, 2),
		},
		{
			name: "CreateAccount",
			fn: func(a testAction, s *TransactionState) error {
				return s.CreateAccount(addr, true)
			},
		},
		{
			name: "Selfdestruct",
			fn: func(a testAction, s *TransactionState) error {
				_, err := s.Selfdestruct(addr, false)
				return err
			},
		},
		{
			name: "AddRefund",
			fn: func(a testAction, s *TransactionState) error {
				s.AddRefund(uint64(a.args[0]))
				return nil
			},
			args:   make([]int64, 1),
			noAddr: true,
		},
		{
			name: "AddLog",
			fn: func(a testAction, s *TransactionState) error {
				data := make([]byte, 2)
				binary.BigEndian.PutUint16(data, uint16(a.args[0]))
				s.AddLog(&types.Log{Address: addr.Value(), Data: data})
				return nil
			},
			args: make([]int64, 1),
		},
		{
			name: "AddAddressToAccessList",
			fn: func(a testAction, s *TransactionState) error {
				s.AddAddressToAccessList(addr)
				return nil
			},
		},
		{
			name: "AddSlotToAccessList",
			fn: func(a testAction, s *TransactionState) error {
				s.AddSlotToAccessList(addr,
					accounts.InternKey(common.Hash{byte(a.args[0])}))
				return nil
			},
			args: make([]int64, 1),
		},
		{
			name: "SetTransientState",
			fn: func(a testAction, s *TransactionState) error {
				key := TransientKey(*uint256.NewInt(uint64(a.args[0])))
				s.SetTransientState(addr, &key, uint256.NewInt(uint64(a.args[1])))
				return nil
			},
			args: make([]int64, 2),
		},
	}
	action := actions[r.Intn(len(actions))]
	var nameargs []string //nolint:prealloc
	if !action.noAddr {
		nameargs = append(nameargs, addr.String())
	}
	for i := range action.args {
		action.args[i] = rand.Int63n(100)
		nameargs = append(nameargs, fmt.Sprint(action.args[i]))
	}
	action.name += strings.Join(nameargs, ", ")
	return action
}

// Generate returns a new snapshot test of the given size. All randomness is
// derived from r.
func (*snapshotTest) Generate(r *rand.Rand, size int) reflect.Value {
	// Generate random actions.
	addrs := make([]accounts.Address, 50)
	for i := range addrs {
		addrs[i] = accounts.InternAddress(common.Address{byte(i)})
	}
	actions := make([]testAction, size)
	for i := range actions {
		addr := addrs[r.Intn(len(addrs))]
		actions[i] = newTestAction(addr, r)
	}
	// Generate snapshot indexes.
	nsnapshots := int(math.Sqrt(float64(size)))
	if size > 0 && nsnapshots == 0 {
		nsnapshots = 1
	}
	snapshots := make([]int, nsnapshots)
	snaplen := len(actions) / nsnapshots
	for i := range snapshots {
		// Try to place the snapshots some number of actions apart from each other.
		snapshots[i] = (i * snaplen) + r.Intn(snaplen)
	}
	return reflect.ValueOf(&snapshotTest{addrs, actions, snapshots, nil})
}

func (test *snapshotTest) String() string {
	out := new(bytes.Buffer)
	sindex := 0
	for i, action := range test.actions {
		if len(test.snapshots) > sindex && i == test.snapshots[sindex] {
			fmt.Fprintf(out, "---- snapshot %d ----\n", sindex)
			sindex++
		}
		fmt.Fprintf(out, "%4d: %s\n", i, action.name)
	}
	return out.String()
}

func (test *snapshotTest) run(t *testing.T) bool {
	_, tx, _ := NewTestRwTx(t)

	err := rawdbv3.TxNums.Append(tx, 1, 1)
	if err != nil {
		test.err = err
		return false
	}
	var (
		state        = New(NewReaderV3(execctx.NewTemporalTxStateGetter(tx)))
		snapshotRevs = make([]int, len(test.snapshots))
		sindex       = 0
	)
	defer state.Close()
	for i, action := range test.actions {
		if len(test.snapshots) > sindex && i == test.snapshots[sindex] {
			snapshotRevs[sindex] = state.PushSnapshot()
			sindex++
		}
		if err := action.fn(action, state); err != nil {
			test.err = err
			return false
		}
	}
	// Revert all snapshots in reverse order. Each revert must yield a state
	// that is equivalent to fresh state with all actions up the snapshot applied.
	for sindex--; sindex >= 0; sindex-- {
		checkstate := New(NewReaderV3(execctx.NewTemporalTxStateGetter(tx)))
		for _, action := range test.actions[:test.snapshots[sindex]] {
			if err := action.fn(action, checkstate); err != nil {
				test.err = err
				checkstate.Close()
				return false
			}
		}
		state.RevertToSnapshot(snapshotRevs[sindex], nil)
		state.PopSnapshot(snapshotRevs[sindex])
		err := test.checkEqual(state, checkstate)
		checkstate.Close()
		if err != nil {
			test.err = fmt.Errorf("state mismatch after revert to snapshot %d\n%w", sindex, err)
			return false
		}
	}
	return true
}

// checkEqual checks that methods of state and checkstate return the same values.
func (test *snapshotTest) checkEqual(state, checkstate *TransactionState) error {
	for _, addr := range test.addrs {
		var err error
		checkeq := func(op string, a, b any) bool {
			if err == nil && !reflect.DeepEqual(a, b) {
				err = fmt.Errorf("got %s(%s) == %v, want %v", op, addr, a, b)
				return false
			}
			return true
		}
		checkeqBigInt := func(op string, a, b *big.Int) bool {
			if err == nil && a.Cmp(b) != 0 {
				err = fmt.Errorf("got %s(%s) == %d, want %d", op, addr, a, b)
				return false
			}
			return true
		}
		// Check basic accessor methods.
		se, err := state.Exist(addr)
		if err != nil {
			return err
		}
		ce, err := checkstate.Exist(addr)
		if err != nil {
			return err
		}
		if !checkeq("Exist", se, ce) {
			return err
		}
		ssd, err := state.HasSelfdestructed(addr)
		if err != nil {
			return err
		}
		csd, err := checkstate.HasSelfdestructed(addr)
		if err != nil {
			return err
		}
		checkeq("HasSelfdestructed", ssd, csd)
		sb, err := state.GetBalance(addr)
		if err != nil {
			return err
		}
		cb, err := checkstate.GetBalance(addr)
		if err != nil {
			return err
		}
		checkeqBigInt("GetBalance", sb.ToBig(), cb.ToBig())
		sn, err := state.GetNonce(addr)
		if err != nil {
			return err
		}
		cn, err := checkstate.GetNonce(addr)
		if err != nil {
			return err
		}
		checkeq("GetNonce", sn, cn)
		sc, err := state.GetCode(addr)
		if err != nil {
			return err
		}
		cc, err := checkstate.GetCode(addr)
		if err != nil {
			return err
		}
		checkeq("GetCode", sc, cc)
		sch, err := state.GetCodeHash(addr)
		if err != nil {
			return err
		}
		cch, err := checkstate.GetCodeHash(addr)
		if err != nil {
			return err
		}
		checkeq("GetCodeHash", sch, cch)
		scs, err := state.GetCodeSize(addr)
		if err != nil {
			return err
		}
		ccs, err := checkstate.GetCodeSize(addr)
		if err != nil {
			return err
		}
		checkeq("GetCodeSize", scs, ccs)
		// Check storage. SetState actions use keys in [0, 100) (see the SetState
		// action generator), so comparing every candidate slot covers the same
		// ground the stateObject's dirtyStorage walk used to.
		for i := range 100 {
			var keyBytes common.Hash
			binary.BigEndian.PutUint16(keyBytes[:], uint16(i))
			key := accounts.InternKey(keyBytes)
			sv, serr := state.GetState(addr, key)
			if serr != nil {
				return serr
			}
			cv, cerr := checkstate.GetState(addr, key)
			if cerr != nil {
				return cerr
			}
			if !checkeq("GetState("+key.String()+")", sv, cv) {
				return err
			}
		}
	}

	if state.GetRefund() != checkstate.GetRefund() {
		return fmt.Errorf("got GetRefund() == %d, want GetRefund() == %d",
			state.GetRefund(), checkstate.GetRefund())
	}
	if !reflect.DeepEqual(state.GetRawLogs(0), checkstate.GetRawLogs(0)) {
		return fmt.Errorf("got GetRawLogs(common.Hash{}) == %v, want GetRawLogs(common.Hash{}) == %v",
			state.GetRawLogs(0), checkstate.GetRawLogs(0))
	}
	return nil
}

func TestTransientStorage(t *testing.T) {
	t.Parallel()
	state := New(nil)
	defer state.Close()

	key := TransientKey(*uint256.NewInt(1))
	value := uint256.NewInt(2)
	addr := accounts.Address{}

	state.SetTransientState(addr, &key, value)
	require.True(t, state.HasTransientSlots(addr))
	require.False(t, state.HasTransientSlots(accounts.InternAddress(common.Address{1})))
	if exp, got := 1, state.journal.length(); exp != got {
		t.Fatalf("journal length mismatch: have %d, want %d", got, exp)
	}
	// the retrieved value should equal what was set
	if got := state.GetTransientState(addr, &key); got != *value {
		t.Fatalf("transient storage mismatch: have %x, want %x", got, value)
	}

	// revert the transient state being set and then check that the
	// value is now the empty hash
	state.journal.revert(state, 0)
	if got, exp := state.GetTransientState(addr, &key), (uint256.Int{}); exp != got {
		t.Fatalf("transient storage mismatch: have %x, want %x", got, exp)
	}
}

func TestTransientHashSpreadsOneWordKeys(t *testing.T) {
	t.Parallel()
	const n, buckets = 512, 1024
	for word := range 4 {
		for _, shift := range []int{0, 32, 55} {
			seen := map[uint64]struct{}{}
			for i := range n {
				var k TransientKey
				k[word] = uint64(i) << shift
				seen[transientHash(&k)%buckets] = struct{}{}
			}
			if len(seen) < n/2 {
				t.Fatalf("keys differing in bits %d.. of word %d fill %d of %d buckets", shift, word, len(seen), buckets)
			}
		}
	}
}

// Crosses transientScanLimit and grows the index several times.
func TestTransientStorageManySlots(t *testing.T) {
	t.Parallel()
	state := New(nil)
	defer state.Close()

	addr := accounts.Address{}
	key := func(i int) TransientKey { return TransientKey(*uint256.NewInt(uint64(i))) }
	const n = 100 * transientScanLimit
	var snap int
	for i := range n {
		if i == transientScanLimit/2 {
			snap = state.PushSnapshot()
		}
		k := key(i)
		state.SetTransientState(addr, &k, uint256.NewInt(uint64(i+1)))
		if index := state.transientStorage[addr].index; index != nil {
			require.LessOrEqual(t, 2*(i+1), len(index), "the index is at most half full after %d slots", i+1)
		}
	}
	check := func(set int) {
		t.Helper()
		for i := range n {
			want := uint64(0)
			if i < set {
				want = uint64(i + 1)
			}
			k := key(i)
			if got := state.GetTransientState(addr, &k); got.Uint64() != want {
				t.Fatalf("slot %d: have %d, want %d", i, got.Uint64(), want)
			}
		}
	}
	check(n)
	index := state.transientStorage[addr].index
	cells := 0
	for _, v := range index {
		if v != 0 {
			cells++
		}
	}
	require.Equal(t, n, cells, "the index has a cell for each slot")
	state.RevertToSnapshot(snap, nil)
	check(transientScanLimit / 2)
}

// A slot is journalled once per snapshot: a revert needs only its value when the snapshot was taken.
func TestTransientStorageJournalsSlotOncePerSnapshot(t *testing.T) {
	t.Parallel()
	state := New(nil)
	defer state.Close()

	addr := accounts.Address{}
	key := TransientKey(*uint256.NewInt(1))
	set := func(v uint64) { state.SetTransientState(addr, &key, uint256.NewInt(v)) }
	get := func() uint64 { v := state.GetTransientState(addr, &key); return v.Uint64() }

	set(1)
	outer := state.PushSnapshot()
	for v := range uint64(1000) {
		set(v + 2)
	}
	require.Equal(t, 2, state.journal.length())

	inner := state.PushSnapshot()
	set(5000)
	set(5001)
	state.PopSnapshot(inner)
	set(5002)
	inner = state.PushSnapshot()
	set(6000)
	state.RevertToSnapshot(inner, nil)
	require.Equal(t, uint64(5002), get())

	set(7000)
	state.RevertToSnapshot(outer, nil)
	require.Equal(t, uint64(1), get())
}

func TestTransientStorageRevertAcrossClear(t *testing.T) {
	t.Parallel()
	for _, clearLast := range []bool{false, true} {
		t.Run(fmt.Sprint(clearLast), func(t *testing.T) {
			state := New(nil)
			defer state.Close()
			snapshot := state.PushSnapshot()
			addr := accounts.Address{}
			const slots = 2 * transientScanLimit
			for frame := range 3 {
				state.Prepare(&chain.Rules{}, addr, addr, addr, nil, nil)
				for i := range slots - frame {
					key := TransientKey(*uint256.NewInt(uint64(frame*slots + i)))
					state.SetTransientState(addr, &key, uint256.NewInt(1))
					state.SetTransientState(addr, &key, uint256.NewInt(2))
				}
			}
			if clearLast {
				state.Prepare(&chain.Rules{}, addr, addr, addr, nil, nil)
			}
			state.RevertToSnapshot(snapshot, nil)
			for i := range 3 * slots {
				key := TransientKey(*uint256.NewInt(uint64(i)))
				require.Equal(t, uint256.Int{}, state.GetTransientState(addr, &key), "slot %d", i)
			}
		})
	}
}

// A revert across Prepare meets entries whose slot index is past the end of the next tx's slots.
func TestTransientStorageRevertAcrossClearToFewerSlots(t *testing.T) {
	t.Parallel()
	addr := accounts.Address{}
	key := func(i uint64) *TransientKey { k := TransientKey(*uint256.NewInt(i)); return &k }
	for _, changeOld := range []bool{false, true} {
		state := New(nil)
		outer := state.PushSnapshot()
		for i := range uint64(5) {
			state.SetTransientState(addr, key(i), uint256.NewInt(1))
		}
		state.PushSnapshot()
		if changeOld {
			state.SetTransientState(addr, key(4), uint256.NewInt(2))
		} else {
			state.SetTransientState(addr, key(5), uint256.NewInt(2))
		}
		state.Prepare(&chain.Rules{}, addr, addr, addr, nil, nil)
		state.SetTransientState(addr, key(9), uint256.NewInt(1))
		state.RevertToSnapshot(outer, nil)
		require.Equal(t, uint256.Int{}, state.GetTransientState(addr, key(9)), "changeOld=%v", changeOld)
		state.Close()
	}
}

func TestCloseResetsRevisions(t *testing.T) {
	t.Parallel()
	state := New(nil)
	t.Cleanup(state.Close)

	state.PushSnapshot()
	require.NotEmpty(t, state.revisions.valid)

	state.Close()
	require.Empty(t, state.revisions.valid)
	require.Zero(t, state.revisions.nextId)
}

// A storage slot is journalled once per snapshot: a revert needs only its value when the snapshot was taken.
func TestStorageJournalsSlotOncePerSnapshot(t *testing.T) {
	t.Parallel()
	state := NewWithVersionMap(&minimalStateReader{}, NewVersionMap(nil))
	t.Cleanup(state.Close)
	state.WithTxContext(1, 0)

	addr := accounts.InternAddress([20]byte{0xe2})
	key := accounts.InternKey([32]byte{31: 1})
	set := func(v uint64) { require.NoError(t, state.SetState(addr, key, *uint256.NewInt(v))) }
	get := func() uint64 {
		v, err := state.GetState(addr, key)
		require.NoError(t, err)
		return v.Uint64()
	}

	first := state.PushSnapshot()
	set(1)
	outer := state.PushSnapshot()
	for v := range uint64(1000) {
		set(v + 2)
	}
	require.Equal(t, 2, state.journal.length())

	inner := state.PushSnapshot()
	set(5000)
	set(5001)
	state.PopSnapshot(inner)
	set(5002)
	require.Equal(t, 3, state.journal.length())
	inner = state.PushSnapshot()
	set(6000)
	state.RevertToSnapshot(inner, nil)
	require.Equal(t, uint64(5002), get())

	set(7000)
	state.RevertToSnapshot(outer, nil)
	require.Equal(t, uint64(1), get())

	state.RevertToSnapshot(first, nil)
	require.Zero(t, get())
	_, written := state.writes.GetStorage(addr, key)
	require.False(t, written)
}

// A write after an inner revert is journalled again, so an outer revert restores a slot that has
// no write between the outer and the inner snapshot.
func TestStorageOuterRevertAfterInnerRevert(t *testing.T) {
	t.Parallel()
	state := NewWithVersionMap(&minimalStateReader{}, NewVersionMap(nil))
	t.Cleanup(state.Close)
	state.WithTxContext(1, 0)

	addr := accounts.InternAddress([20]byte{0xe3})
	key := accounts.InternKey([32]byte{31: 1})
	set := func(v uint64) { require.NoError(t, state.SetState(addr, key, *uint256.NewInt(v))) }

	set(1)
	outer := state.PushSnapshot()
	inner := state.PushSnapshot()
	set(6000)
	state.RevertToSnapshot(inner, nil)
	set(7000)
	state.RevertToSnapshot(outer, nil)

	v, err := state.GetState(addr, key)
	require.NoError(t, err)
	require.Equal(t, uint64(1), v.Uint64())
}

func TestCloseReleasesWrites(t *testing.T) {
	t.Parallel()
	state := NewWithVersionMap(&minimalStateReader{}, NewVersionMap(nil))
	t.Cleanup(state.Close)
	state.WithTxContext(1, 0)

	require.NoError(t, state.TouchAccount(accounts.InternAddress([20]byte{0xe1})))
	require.NotZero(t, state.writes.Count())

	handedOut := state.Writes()
	state.Close()

	require.Zero(t, state.writes.Count())
	require.NotZero(t, handedOut.Count(), "the clone handed to callers must survive Close")
}

func TestCloseIsIdempotent(t *testing.T) {
	t.Parallel()
	state := New(nil)

	state.PushSnapshot()
	state.Close()
	require.NotPanics(t, state.Close)
}

func TestValStatus_OscillationNetVsOrigin(t *testing.T) {
	t.Parallel()

	_, tx, domains := NewTestRwTx(t)
	mvhm := NewVersionMap(nil)
	reader := NewReaderV3(domains.AsStateGetter(tx, execctxapi.StateGetterOptions{}))
	s := NewWithVersionMap(reader, mvhm)
	defer s.Close()
	s.txIndex = 1

	addr := accounts.InternAddress(common.HexToAddress("0x01"))
	a, b := u256.U64(100), u256.U64(200)

	// Origin is 0 (nothing committed). A→B→0 nets 0→0: the intermediate writes must
	// not fool the stamp into Changed — it classifies against the captured origin.
	back := accounts.InternKey(common.HexToHash("0x01"))
	require.NoError(t, s.SetState(addr, back, a))
	require.NoError(t, s.SetState(addr, back, b))
	require.NoError(t, s.SetState(addr, back, uint256.Int{}))
	vw, ok := s.Writes().GetStorage(addr, back)
	require.True(t, ok)
	require.Equal(t, ValueUnchanged, vw.valStatus, "net 0->0 is Unchanged despite A,B in between")

	// A→B→A nets 0→A: a real create, not skipped.
	keep := accounts.InternKey(common.HexToHash("0x02"))
	require.NoError(t, s.SetState(addr, keep, a))
	require.NoError(t, s.SetState(addr, keep, b))
	require.NoError(t, s.SetState(addr, keep, a))
	vw2, ok := s.Writes().GetStorage(addr, keep)
	require.True(t, ok)
	require.Equal(t, ValueCreated, vw2.valStatus, "net 0->A is Created")
}

func TestValStatus_RevertRestamps(t *testing.T) {
	t.Parallel()

	_, tx, domains := NewTestRwTx(t)
	mvhm := NewVersionMap(nil)
	reader := NewReaderV3(domains.AsStateGetter(tx, execctxapi.StateGetterOptions{}))
	s := NewWithVersionMap(reader, mvhm)
	defer s.Close()
	s.txIndex = 1

	addr := accounts.InternAddress(common.HexToAddress("0x01"))
	key := accounts.InternKey(common.HexToHash("0x01"))
	a := u256.U64(100)

	require.NoError(t, s.SetState(addr, key, a)) // origin 0 -> A: Created
	snap := s.PushSnapshot()
	require.NoError(t, s.SetState(addr, key, uint256.Int{})) // A -> 0 (== origin): Unchanged
	vw, ok := s.Writes().GetStorage(addr, key)
	require.True(t, ok)
	require.Equal(t, ValueUnchanged, vw.valStatus)

	s.RevertToSnapshot(snap, nil)
	// The value is A again; valStatus must be re-stamped to Created, not left at the
	// stale Unchanged from the reverted write (which would wrongly skip the write).
	vw, ok = s.Writes().GetStorage(addr, key)
	require.True(t, ok)
	require.Equal(t, a, vw.Val)
	require.Equal(t, ValueCreated, vw.valStatus)
}

// TestValStatus_AccountPathsNeverUnchanged pins the structural reason storage-read
// validation stands on version without a value compare: storageValueStatus stamps
// ValueUnchanged on a net-zero storage write, but balance and nonce writes never carry it,
// so there is no account-path exemption for validation to lean on — a version-equal account
// read is value-equal by construction.
func TestValStatus_AccountPathsNeverUnchanged(t *testing.T) {
	t.Parallel()

	_, tx, domains := NewTestRwTx(t)
	mvhm := NewVersionMap(nil)
	reader := NewReaderV3(domains.AsStateGetter(tx, execctxapi.StateGetterOptions{}))
	s := NewWithVersionMap(reader, mvhm)
	defer s.Close()
	s.txIndex = 1

	addr := accounts.InternAddress(common.HexToAddress("0x01"))

	// Balance 0→100→0 nets to the committed origin — the storage analog is ValueUnchanged.
	require.NoError(t, s.SetBalance(addr, u256.U64(100), tracing.BalanceChangeUnspecified))
	require.NoError(t, s.SetBalance(addr, uint256.Int{}, tracing.BalanceChangeUnspecified))
	bw, ok := s.Writes().GetBalance(addr)
	require.True(t, ok)
	require.NotEqual(t, ValueUnchanged, bw.valStatus, "a net-zero balance write is never ValueUnchanged")

	// Nonce 0→1→0 likewise nets to the origin and is never ValueUnchanged.
	require.NoError(t, s.SetNonce(addr, 1, tracing.NonceChangeUnspecified))
	require.NoError(t, s.SetNonce(addr, 0, tracing.NonceChangeUnspecified))
	nw, ok := s.Writes().GetNonce(addr)
	require.True(t, ok)
	require.NotEqual(t, ValueUnchanged, nw.valStatus, "a net-zero nonce write is never ValueUnchanged")
}

func TestVersionMapReadWriteDelete(t *testing.T) {
	t.Parallel()

	_, tx, domains := NewTestRwTx(t)

	mvhm := NewVersionMap(nil)
	reader := NewReaderV3(domains.AsStateGetter(tx, execctxapi.StateGetterOptions{}))

	s := NewWithVersionMap(reader, mvhm)
	defer s.Close()

	states := []*TransactionState{s}

	// Create copies of the original state for each transition
	for i := 1; i <= 4; i++ {
		sCopy := NewWithVersionMap(reader, mvhm)
		defer sCopy.Close() //nolint:gocritic
		sCopy.txIndex = i
		states = append(states, sCopy)
	}

	addr := accounts.InternAddress(common.HexToAddress("0x01"))
	key := accounts.InternKey(common.HexToHash("0x01"))
	val := u256.U64(1)
	balance := u256.U64(100)

	// Tx0 read
	v, err := states[0].GetState(addr, key)
	assert.NoError(t, err)
	assert.Equal(t, uint256.Int{}, v)

	// Tx1 write
	require.NoError(t, states[1].SetState(addr, key, val))
	require.NoError(t, states[1].SetBalance(addr, balance, tracing.BalanceChangeUnspecified))
	states[1].blockState.FlushWrites(states[1].Writes(), true)

	// Tx1 read
	v, err = states[1].GetState(addr, key)
	assert.NoError(t, err)
	b, err := states[1].GetBalance(addr)
	assert.NoError(t, err)
	assert.Equal(t, val, v)
	assert.Equal(t, balance, b)

	// Tx2 read
	v, err = states[2].GetState(addr, key)
	assert.NoError(t, err)
	b, err = states[2].GetBalance(addr)
	assert.NoError(t, err)
	assert.Equal(t, val, v)
	assert.Equal(t, balance, b)

	// Tx3 delete, published to the versionMap the way the parallel path commits
	// (the cache-free path records the destruct as a versioned write rather than
	// through the materialized-object FinalizeTx commit path).
	_, err = states[3].Selfdestruct(addr, false)
	require.NoError(t, err)

	// Within Tx 3, the slot still reads its pre-destruct value: an existing
	// contract's storage is wiped at finalize (EIP-6780), not on the destruct call.
	v, err = states[3].GetState(addr, key)
	assert.NoError(t, err)
	assert.Equal(t, val, v)

	// Publishing the finalized write-set to the versionMap carries the wipe, so
	// later txs read the destroyed account as empty.
	states[3].blockState.FlushWrites(finalizedWrites(t, states[3], &chain.Rules{}), true)

	// Tx4 read
	v, err = states[4].GetState(addr, key)
	assert.NoError(t, err)
	b, err = states[4].GetBalance(addr)
	assert.NoError(t, err)
	assert.Equal(t, uint256.Int{}, v)
	assert.Equal(t, uint256.Int{}, b)
}

func TestVersionMapRevert(t *testing.T) {
	t.Parallel()

	_, tx, domains := NewTestRwTx(t)

	mvhm := NewVersionMap(nil)
	reader := NewReaderV3(domains.AsStateGetter(tx, execctxapi.StateGetterOptions{}))
	s := NewWithVersionMap(reader, mvhm)
	defer s.Close()

	states := []*TransactionState{s}

	// Create copies of the original state for each transition
	for i := 1; i <= 4; i++ {
		sCopy := NewWithVersionMap(reader, mvhm)
		defer sCopy.Close() //nolint:gocritic
		sCopy.txIndex = i
		states = append(states, sCopy)
	}

	addr := accounts.InternAddress(common.HexToAddress("0x01"))
	key := accounts.InternKey(common.HexToHash("0x01"))
	val := u256.U64(1)
	balance := u256.U64(100)

	// Tx0 write
	require.NoError(t, states[0].SetState(addr, key, val))
	require.NoError(t, states[0].SetBalance(addr, balance, tracing.BalanceChangeUnspecified))
	states[0].blockState.FlushWrites(states[0].Writes(), true)

	// Tx1 perform some ops and then revert
	snapshot := states[1].PushSnapshot()
	require.NoError(t, states[1].AddBalance(addr, u256.U64(100), tracing.BalanceChangeUnspecified))
	require.NoError(t, states[1].SetState(addr, key, u256.U64(1)))
	v, err := states[1].GetState(addr, key)
	assert.NoError(t, err)
	b, err := states[1].GetBalance(addr)
	assert.NoError(t, err)
	assert.Equal(t, u256.U64(200), b)
	assert.Equal(t, u256.U64(1), v)

	_, err = states[1].Selfdestruct(addr, false)
	require.NoError(t, err)

	states[1].RevertToSnapshot(snapshot, nil)
	states[1].PopSnapshot(snapshot)

	v, err = states[1].GetState(addr, key)
	assert.NoError(t, err)
	b, err = states[1].GetBalance(addr)
	assert.NoError(t, err)
	assert.Equal(t, val, v)
	assert.Equal(t, balance, b)
	states[1].EndTransaction()
	states[1].blockState.FlushWrites(states[1].Writes(), true)

	// Tx2 check the state and balance
	v, err = states[2].GetState(addr, key)
	assert.NoError(t, err)
	b, err = states[2].GetBalance(addr)
	assert.NoError(t, err)
	assert.Equal(t, val, v)
	assert.Equal(t, balance, b)
}

func TestEstimateDependencyCaughtAtCommit(t *testing.T) {
	t.Parallel()
	_, tx, domains := NewTestRwTx(t)

	mvhm := NewVersionMap(nil)
	reader := NewReaderV3(domains.AsStateGetter(tx, execctxapi.StateGetterOptions{}))
	s := NewWithVersionMap(reader, mvhm)
	defer s.Close()
	states := []*TransactionState{s}

	// Create copies of the original state for each transition
	for i := 1; i <= 4; i++ {
		sCopy := NewWithVersionMap(reader, mvhm)
		defer sCopy.Close() //nolint:gocritic
		sCopy.txIndex = i
		states = append(states, sCopy)
	}

	addr := accounts.InternAddress(common.HexToAddress("0x01"))
	key := accounts.InternKey(common.HexToHash("0x01"))
	val := u256.U64(1)
	balance := u256.U64(100)

	// Tx0 read
	v, err := states[0].GetState(addr, key)
	assert.NoError(t, err)
	assert.Equal(t, uint256.Int{}, v)

	// Tx0 write
	require.NoError(t, states[0].SetState(addr, key, val))
	v, err = states[0].GetState(addr, key)
	assert.NoError(t, err)
	assert.Equal(t, val, v)
	states[0].blockState.FlushWrites(states[0].Writes(), true)

	// Tx1 speculative write: flushed incomplete, so its cells are born ESTIMATE
	// (the branch never downgrades a completed Done cell back to Estimate).
	require.NoError(t, states[1].SetState(addr, key, val))
	require.NoError(t, states[1].SetBalance(addr, balance, tracing.BalanceChangeUnspecified))
	states[1].blockState.FlushWrites(states[1].Writes(), false)

	// Tx2 read: an estimate cell still carries its value, so the read returns it
	// and records the dependency.
	v, err = states[2].GetState(addr, key)
	assert.NoError(t, err)
	b, err := states[2].GetBalance(addr)
	assert.NoError(t, err)
	assert.Equal(t, val, v)
	assert.Equal(t, balance, b)

	// Read-once (Block-STM): states[2] already recorded its state/balance reads
	// above, so the repeat reads are served from the read-set and no longer abort
	// eagerly on the ESTIMATE dependency. The estimate dependency is caught at
	// commit — ValidateVersion re-reads Tx1's Estimate balance cell
	// (MVReadResultDependency) and returns VersionInvalid, which drives re-execution.
	v, err = states[2].GetState(addr, key)
	assert.NoError(t, err)
	assert.Equal(t, u256.U64(1), v)
	_, err = states[2].GetBalance(addr)
	assert.NoError(t, err)

	var io2 VersionedIO
	states[2].MergeTxIOInto(&io2, states[2].Writes())
	valid := mvhm.ValidateVersion(2, &io2, func(rv, wv Version) VersionValidity {
		if rv == wv {
			return VersionValid
		}
		return VersionInvalid
	}, false, "")
	assert.Equal(t, VersionInvalid, valid, "commit-time validation catches the ESTIMATE dependency")

	// Tx1 read again should get Tx0 vals
	v, err = states[1].GetState(addr, key)
	assert.NoError(t, err)
	assert.Equal(t, val, v)
}

func TestVersionMapOverwrite(t *testing.T) {
	t.Parallel()
	_, tx, domains := NewTestRwTx(t)

	mvhm := NewVersionMap(nil)
	reader := NewReaderV3(domains.AsStateGetter(tx, execctxapi.StateGetterOptions{}))
	s := NewWithVersionMap(reader, mvhm)
	defer s.Close()

	states := []*TransactionState{s}

	// Create copies of the original state for each transition
	for i := 1; i <= 4; i++ {
		sCopy := NewWithVersionMap(reader, mvhm)
		defer sCopy.Close() //nolint:gocritic
		sCopy.txIndex = i
		states = append(states, sCopy)
	}

	addr := accounts.InternAddress(common.HexToAddress("0x01"))
	key := accounts.InternKey(common.HexToHash("0x01"))
	val1 := u256.U64(1)
	balance1 := u256.U64(100)
	val2 := u256.U64(2)
	balance2 := u256.U64(200)

	// Tx0 write
	require.NoError(t, states[0].SetState(addr, key, val1))
	require.NoError(t, states[0].SetBalance(addr, balance1, tracing.BalanceChangeUnspecified))
	states[0].blockState.FlushWrites(states[0].Writes(), true)

	// Tx1 write
	require.NoError(t, states[1].SetState(addr, key, val2))
	require.NoError(t, states[1].SetBalance(addr, balance2, tracing.BalanceChangeUnspecified))
	v, err := states[1].GetState(addr, key)
	assert.NoError(t, err)
	b, err := states[1].GetBalance(addr)
	assert.NoError(t, err)
	states[1].blockState.FlushWrites(states[1].Writes(), true)

	assert.Equal(t, val2, v)
	assert.Equal(t, balance2, b)

	// Tx2 read should get Tx1's value
	v, err = states[2].GetState(addr, key)
	assert.NoError(t, err)
	b, err = states[2].GetBalance(addr)
	assert.NoError(t, err)
	assert.Equal(t, val2, v)
	assert.Equal(t, balance2, b)

	// Tx1 delete
	for h := range states[1].writes.AllHeaders() {
		mvhm.Delete(h.Address, h.Path, h.Key, 1, true)
	}
	states[1].writes = WriteSet{}

	// Tx2 read should get Tx0's value
	states[2].reads = ReadSet{}
	v, err = states[2].GetState(addr, key)
	assert.NoError(t, err)
	b, err = states[2].GetBalance(addr)
	assert.NoError(t, err)
	assert.Equal(t, val1, v)
	assert.Equal(t, balance1, b)

	// Tx1 read should get Tx0's value
	v, err = states[1].GetState(addr, key)
	assert.NoError(t, err)
	b, err = states[1].GetBalance(addr)
	assert.NoError(t, err)
	assert.Equal(t, val1, v)
	assert.Equal(t, balance1, b)

	// Tx0 delete
	for h := range states[0].writes.AllHeaders() {
		mvhm.Delete(h.Address, h.Path, h.Key, 0, true)
	}
	states[0].writes = WriteSet{}

	// Tx2 read again should get default vals
	states[2].reads = ReadSet{}
	v, err = states[2].GetState(addr, key)
	assert.NoError(t, err)
	b, err = states[2].GetBalance(addr)
	assert.NoError(t, err)
	assert.Equal(t, uint256.Int{}, v)
	assert.Equal(t, uint256.Int{}, b)
}

func TestVersionMapWriteNoConflict(t *testing.T) {
	t.Parallel()
	_, tx, domains := NewTestRwTx(t)

	mvhm := NewVersionMap(nil)
	reader := NewReaderV3(domains.AsStateGetter(tx, execctxapi.StateGetterOptions{}))
	s := NewWithVersionMap(reader, mvhm)
	defer s.Close()

	states := []*TransactionState{s}

	// Create copies of the original state for each transition
	for i := 1; i <= 4; i++ {
		sCopy := NewWithVersionMap(reader, mvhm)
		defer sCopy.Close() //nolint:gocritic
		sCopy.txIndex = i
		states = append(states, sCopy)
	}

	addr := accounts.InternAddress(common.HexToAddress("0x01"))
	key1 := accounts.InternKey(common.HexToHash("0x01"))
	key2 := accounts.InternKey(common.HexToHash("0x02"))
	val1 := u256.U64(1)
	balance1 := u256.U64(100)
	val2 := u256.U64(2)

	// Tx0 write
	require.NoError(t, states[0].CreateAccount(addr, false))
	states[0].blockState.FlushWrites(states[0].Writes(), true)

	// Tx2 write
	require.NoError(t, states[2].SetState(addr, key2, val2))
	states[2].blockState.FlushWrites(states[2].Writes(), true)

	// Tx1 write
	tx1Snapshot := states[1].PushSnapshot()
	require.NoError(t, states[1].SetState(addr, key1, val1))
	require.NoError(t, states[1].SetBalance(addr, balance1, tracing.BalanceChangeUnspecified))
	states[1].blockState.FlushWrites(states[1].Writes(), true)

	// Tx1 read
	v, err := states[1].GetState(addr, key1)
	assert.NoError(t, err)
	assert.Equal(t, val1, v)
	b, err := states[1].GetBalance(addr)
	assert.NoError(t, err)
	assert.Equal(t, balance1, b)
	// Tx1 should see empty value in key2
	v, err = states[1].GetState(addr, key2)
	assert.NoError(t, err)
	assert.Equal(t, uint256.Int{}, v)

	// Tx2 read
	// Clear cached reads from Tx2's SetState call above — those reads were
	// recorded when Tx1 hadn't flushed yet (Tx0's version). Now that Tx1 has
	// flushed, re-reading without stale cache simulates a re-execution that the
	// scheduler would trigger on dependency.
	states[2].reads = ReadSet{}
	v, err = states[2].GetState(addr, key2)
	assert.NoError(t, err)
	assert.Equal(t, val2, v)
	// Tx2 should see values written by Tx1
	v, err = states[2].GetState(addr, key1)
	assert.NoError(t, err)
	assert.Equal(t, val1, v)
	b, err = states[2].GetBalance(addr)
	assert.NoError(t, err)
	assert.Equal(t, balance1, b)

	// Tx3 read
	v, err = states[3].GetState(addr, key1)
	assert.NoError(t, err)
	assert.Equal(t, val1, v)
	v, err = states[3].GetState(addr, key2)
	assert.NoError(t, err)
	assert.Equal(t, val2, v)
	b, err = states[3].GetBalance(addr)
	assert.NoError(t, err)
	assert.Equal(t, balance1, b)

	// Tx2 delete
	for h := range states[2].writes.AllHeaders() {
		mvhm.Delete(h.Address, h.Path, h.Key, 2, true)
	}
	states[2].writes = WriteSet{}

	// Tx3 read
	states[3].reads = ReadSet{}
	v, err = states[3].GetState(addr, key1)
	assert.NoError(t, err)
	assert.Equal(t, val1, v)
	b, err = states[3].GetBalance(addr)
	assert.NoError(t, err)
	assert.Equal(t, balance1, b)
	// Tx3 should see empty value in key2
	v, err = states[3].GetState(addr, key2)
	assert.NoError(t, err)
	assert.Equal(t, uint256.Int{}, v)

	// Tx1 revert
	states[1].RevertToSnapshot(tx1Snapshot, nil)
	states[1].PopSnapshot(tx1Snapshot)
	states[1].blockState.FlushWrites(states[1].Writes(), true)
	// map deletes necessary here as they happen in scheduler not ts
	states[1].blockState.Delete(addr, StoragePath, key1, 1, true)
	states[1].blockState.Delete(addr, StoragePath, key2, 1, true)
	states[1].blockState.Delete(addr, BalancePath, accounts.NilKey, 1, true)

	// Tx3 read
	// we need to flush the cached reads as we're not
	// resetting the state - which is artificial for the test
	states[3].reads = ReadSet{}
	v, err = states[3].GetState(addr, key1)
	assert.NoError(t, err)
	assert.Equal(t, uint256.Int{}, v)
	v, err = states[3].GetState(addr, key2)
	assert.NoError(t, err)
	assert.Equal(t, uint256.Int{}, v)
	b, err = states[3].GetBalance(addr)
	assert.NoError(t, err)
	assert.Equal(t, uint256.Int{}, b)

	// Tx1 delete
	for h := range states[1].writes.AllHeaders() {
		mvhm.Delete(h.Address, h.Path, h.Key, 1, true)
	}
	states[1].writes = WriteSet{}

	// Tx3 read
	states[3].reads = ReadSet{}
	v, err = states[3].GetState(addr, key1)
	assert.NoError(t, err)
	assert.Equal(t, uint256.Int{}, v)
	v, err = states[3].GetState(addr, key2)
	assert.NoError(t, err)
	assert.Equal(t, uint256.Int{}, v)
	b, err = states[3].GetBalance(addr)
	assert.NoError(t, err)
	assert.Equal(t, uint256.Int{}, b)
}

func TestNewAndResetBuildAVersionedState(t *testing.T) {
	ts := New(NewNoopReader())
	defer ts.Close()
	require.NotNil(t, ts.VersionMap())
	before := ts.VersionMap()
	ts.Reset()
	require.NotNil(t, ts.VersionMap())
	require.NotSame(t, before, ts.VersionMap(), "Reset drops the previous tx's writes with its map")
}

// TestFinalizedWritesClearsCodeDomainOnEmptyOverride pins that clearing an
// account's code (e.g. an eth_simulateV1 stateOverride of "code":"0x") writes
// through to the CodeDomain, keeping it consistent with the now-empty account
// codeHash. Regression: gating the code write on a non-nil code slice skipped
// the clear, leaving the CodeDomain holding stale code and tripping the
// commitment codeHash-mismatch assert.
func TestFinalizedWritesClearsCodeDomainOnEmptyOverride(t *testing.T) {
	t.Parallel()

	_, tx, domains := NewTestRwTx(t)

	addr := accounts.InternAddress(common.HexToAddress("0xc0de"))
	addrVal := addr.Value()
	code := []byte{0x60, 0x00, 0x60, 0x00, 0xf3}

	rules := &chain.Rules{}
	deploy := New(NewReaderV3(domains.AsStateGetter(tx, execctxapi.StateGetterOptions{})))
	defer deploy.Close()
	require.NoError(t, deploy.CreateAccount(addr, true))
	require.NoError(t, deploy.SetNonce(addr, 1, tracing.NonceChangeUnspecified))
	require.NoError(t, deploy.SetCode(addr, code, tracing.CodeChangeUnspecified))
	deployWrites, err := deploy.FinalizedWrites(rules)
	require.NoError(t, err)
	require.NoError(t, ApplyWrites(deployWrites, domains, tx, 0, 0, false))

	got, _, err := domains.AsStateGetter(tx, execctxapi.StateGetterOptions{}).GetLatest(kv.CodeDomain, addrVal[:], kv.GetLatestOptions{})
	require.NoError(t, err)
	require.Equal(t, code, got)

	clear := New(NewReaderV3(domains.AsStateGetter(tx, execctxapi.StateGetterOptions{})))
	defer clear.Close()
	require.NoError(t, clear.SetCode(addr, []byte{}, tracing.CodeChangeUnspecified))
	clearWrites, err := clear.FinalizedWrites(rules)
	require.NoError(t, err)
	require.NoError(t, ApplyWrites(clearWrites, domains, tx, 0, 1, false))

	got, _, err = domains.AsStateGetter(tx, execctxapi.StateGetterOptions{}).GetLatest(kv.CodeDomain, addrVal[:], kv.GetLatestOptions{})
	require.NoError(t, err)
	require.Empty(t, got, "clearing code must clear the CodeDomain entry")
}

// TestRevertSetCodeOnCodelessAccount pins the revert of a code change whose
// previous code was empty on an account that outlives the revert, e.g. an EOA.
func TestRevertSetCodeOnCodelessAccount(t *testing.T) {
	t.Parallel()

	ts := New(NewNoopReader())
	addr := accounts.InternAddress(common.HexToAddress("0xc0de"))
	require.NoError(t, ts.AddBalance(addr, *uint256.NewInt(1), tracing.BalanceChangeUnspecified))

	snapshot := ts.PushSnapshot()
	require.NoError(t, ts.SetCode(addr, []byte{0x60, 0x00}, tracing.CodeChangeUnspecified))
	ts.RevertToSnapshot(snapshot, nil)

	code, err := ts.GetCode(addr)
	require.NoError(t, err)
	require.Empty(t, code)
	codeHash, err := ts.GetCodeHash(addr)
	require.NoError(t, err)
	require.Equal(t, accounts.EmptyCodeHash, codeHash)
}

// TestSetCodeReusesTheLastEqualCode pins the SetCode memo: an equal code from a
// separate allocation gets the previous code's bytes and hash, a different code
// gets its own.
func TestSetCodeReusesTheLastEqualCode(t *testing.T) {
	t.Parallel()

	ts := New(NewNoopReader())
	codeA := []byte{0x60, 0x01, 0x60, 0x00, 0xf3}
	codeB := []byte{0x60, 0x02, 0x60, 0x00, 0xf3}
	var stored [][]byte
	for i, code := range [][]byte{codeA, bytes.Clone(codeA), codeB, bytes.Clone(codeA)} {
		addr := accounts.InternAddress(common.BigToAddress(big.NewInt(int64(i + 1))))
		require.NoError(t, ts.SetCode(addr, code, tracing.CodeChangeContractCreation))

		got, err := ts.GetCode(addr)
		require.NoError(t, err)
		require.Equal(t, code, got)
		codeHash, err := ts.GetCodeHash(addr)
		require.NoError(t, err)
		require.Equal(t, accounts.InternCodeHash(crypto.Keccak256Hash(code)), codeHash)
		stored = append(stored, got)
	}
	require.Same(t, &stored[0][0], &stored[1][0], "an equal code reuses the previous one")
	require.NotSame(t, &stored[0][0], &stored[3][0], "a different code in between replaces the memo")
}

// A pooled TransactionState serves call after call: nothing of one call may be
// visible to the next, while the read set keeps its maps.
func TestResetForPoolCarriesNothingToTheNextCall(t *testing.T) {
	addr := accounts.InternAddress(common.HexToAddress("0xc0de"))
	key := accounts.InternKey(common.HexToHash("0x01"))
	ts, vm := newNoMaterializeIBS(NewNoopReader())
	startNoMaterializeTx(ts, vm, 0)
	require.NoError(t, ts.AddBalance(addr, *uint256.NewInt(7), tracing.BalanceChangeUnspecified))
	require.NoError(t, ts.SetState(addr, key, *uint256.NewInt(9)))
	ts.AddLog(&types.Log{Address: addr.Value()})
	ts.AddAddressToAccessList(addr)
	vm.FlushWrites(ts.Writes(), true) // an address with no cell is not memoized
	ts.readSelfDestructMemo(addr)
	require.NotEmpty(t, ts.sdProbe)
	require.NotNil(t, ts.reads.address)
	ts.WithTxContext(5, 2)
	ts.SetVersion(3)

	require.True(t, ts.resetForPool(true))
	require.Nil(t, ts.stateReader)
	require.Zero(t, ts.blockNum)
	require.Zero(t, ts.version)
	require.Empty(t, ts.sdProbe)
	require.NotNil(t, ts.reads.address, "the read set keeps its maps")
	require.Empty(t, ts.reads.address)

	ts.stateReader = NewNoopReader()
	balance, err := ts.GetBalance(addr)
	require.NoError(t, err)
	require.True(t, balance.IsZero())
	value, err := ts.GetState(addr, key)
	require.NoError(t, err)
	require.True(t, value.IsZero())
	require.Empty(t, ts.GetRawLogs(0))
	require.False(t, ts.AddressInAccessList(addr))
}

// A finished call tx keeps its read-set maps, so a later tx on the state or a
// pooled release reuses them.
func TestResetCallIOKeepsTheReadMaps(t *testing.T) {
	addr := accounts.InternAddress(common.HexToAddress("0xc0de"))
	key := accounts.InternKey(common.HexToHash("0x01"))
	ts, vm := newNoMaterializeIBS(NewNoopReader())
	startNoMaterializeTx(ts, vm, 0)
	_, err := ts.GetBalance(addr)
	require.NoError(t, err)
	_, err = ts.GetState(addr, key)
	require.NoError(t, err)
	require.NotEmpty(t, ts.reads.address)
	slots := ts.reads.storage[addr]
	require.NotEmpty(t, slots)

	ts.ResetCallIO()
	require.NotNil(t, ts.reads.address, "the read set keeps its maps")
	require.Empty(t, ts.reads.address)
	require.True(t, ts.resetForPool(true))
	require.NotNil(t, ts.reads.address)
	require.Contains(t, ts.reads.storage, addr, "the pooled release keeps the slot map of the finished tx")
	require.Empty(t, ts.reads.storage[addr])
	require.False(t, ts.reads.hasAddr(addr), "a kept empty slot map is not a read")
	require.False(t, ts.reads.hasAnyReadAt(addr), "a kept empty slot map is not a read")
}

// A call re-run on the same base starts from nothing of the previous run, while
// the read set keeps its maps.
func TestResetCallKeepsTheReadMaps(t *testing.T) {
	addr := accounts.InternAddress(common.HexToAddress("0xc0de"))
	key := accounts.InternKey(common.HexToHash("0x01"))
	ts, vm := newNoMaterializeIBS(NewNoopReader())
	startNoMaterializeTx(ts, vm, 0)
	_, err := ts.GetState(addr, key)
	require.NoError(t, err)
	require.NoError(t, ts.AddBalance(addr, *uint256.NewInt(7), tracing.BalanceChangeUnspecified))
	ts.AddLog(&types.Log{Address: addr.Value()})
	ts.AddAddressToAccessList(addr)
	slots := ts.reads.storage[addr]
	require.NotEmpty(t, slots)

	ts.ResetCall()
	require.Empty(t, ts.reads.storage[addr])
	require.False(t, ts.reads.hasAnyReadAt(addr), "a kept empty map is not a read")
	other := accounts.InternKey(common.HexToHash("0x02"))
	slots[other] = VersionedRead[uint256.Int]{}
	require.Contains(t, ts.reads.storage[addr], other, "the read set keeps the same slot map")
	delete(slots, other)

	balance, err := ts.GetBalance(addr)
	require.NoError(t, err)
	require.True(t, balance.IsZero())
	require.Empty(t, ts.GetRawLogs(0))
	require.False(t, ts.AddressInAccessList(addr))
}

// Maps never shrink, so a run that grew the read set past the bound does not keep it.
func TestResetCallDropsAnOversizedReadSet(t *testing.T) {
	ts := New(NewNoopReader())
	for i := range maxPooledEntries + 1 {
		ts.reads.SetCodeSize(accounts.InternAddress(common.BigToAddress(big.NewInt(int64(i+1)))), VersionedRead[int]{})
	}
	ts.ResetCall()
	require.Nil(t, ts.reads.codeSize)
}

// A cleared map keeps its buckets, so a later run that reads less still pins
// what the earlier runs grew.
func TestResetCallCountsMapsGrownByEarlierRuns(t *testing.T) {
	ts := New(NewNoopReader())
	for i := range maxPooledEntries {
		ts.reads.SetCodeSize(accounts.InternAddress(common.BigToAddress(big.NewInt(int64(i+1)))), VersionedRead[int]{})
	}
	ts.ResetCall()
	require.NotNil(t, ts.reads.codeSize, "a run at the bound keeps its maps")

	ts.reads.SetBalance(accounts.InternAddress(common.HexToAddress("0xc0de")), VersionedRead[uint256.Int]{})
	ts.ResetCall()
	require.Nil(t, ts.reads.codeSize, "the map the first run grew must count")
}

func TestResetForPoolCountsReadMapsGrownByEarlierRuns(t *testing.T) {
	ts := New(NewNoopReader())
	for i := range maxPooledEntries {
		ts.reads.SetCodeSize(accounts.InternAddress(common.BigToAddress(big.NewInt(int64(i+1)))), VersionedRead[int]{})
	}
	ts.ResetCall()

	ts.reads.SetBalance(accounts.InternAddress(common.HexToAddress("0xc0de")), VersionedRead[uint256.Int]{})
	require.False(t, ts.resetForPool(true), "the map the first run grew must count")
}

func TestResetForPoolClearsAccessOnlyMarks(t *testing.T) {
	addr := accounts.InternAddress(common.HexToAddress("0xc0de"))
	ts := New(NewNoopReader())
	ts.StartAccessRecording()
	ts.MarkAddressAccess(addr, false)
	require.True(t, ts.AccessedAddr(addr))

	require.True(t, ts.resetForPool(true))
	require.False(t, ts.AccessedAddr(addr))
}

// The caller reads a call's output after its ts goes back to the pool, so the
// next call must not write into that buffer.
func TestResetForPoolDropsTheOutputBuffer(t *testing.T) {
	ts := New(NewNoopReader())
	ts.txOutputFree = true
	out := ts.TxOutputBuffer()
	*out = append((*out)[:0], 1, 2, 3)
	kept := *out

	require.True(t, ts.resetForPool(true))
	ts.txOutputFree = true
	next := ts.TxOutputBuffer()
	*next = append((*next)[:0], 9, 9, 9)
	require.Equal(t, []byte{1, 2, 3}, kept)
}

// Maps never shrink, so a call that grew the state past the bound is not pooled.
func TestResetForPoolDropsAnOversizedState(t *testing.T) {
	ts := New(NewNoopReader())
	for i := range maxPooledEntries + 1 {
		require.NoError(t, ts.AddBalance(accounts.InternAddress(common.BigToAddress(big.NewInt(int64(i+1)))), *uint256.NewInt(1), tracing.BalanceChangeUnspecified))
	}
	require.False(t, ts.resetForPool(true))

	reads := New(NewNoopReader())
	for i := range maxPooledEntries + 1 {
		reads.reads.SetCodeSize(accounts.InternAddress(common.BigToAddress(big.NewInt(int64(i+1)))), VersionedRead[int]{})
	}
	require.False(t, reads.resetForPool(true), "any read-set map counts toward the bound")

	warm := New(NewNoopReader())
	addr := accounts.InternAddress(common.HexToAddress("0xc0de"))
	for i := range maxPooledEntries + 1 {
		warm.AddSlotToAccessList(addr, accounts.InternKey(common.BigToHash(big.NewInt(int64(i)))))
	}
	require.False(t, warm.resetForPool(true), "access-list slots count toward the bound")

	absent := New(NewNoopReader())
	for i := range maxPooledEntries + 1 {
		_, err := absent.GetBalance(accounts.InternAddress(common.BigToAddress(big.NewInt(int64(i + 1)))))
		require.NoError(t, err)
	}
	require.False(t, absent.resetForPool(true), "absent-account memos count toward the bound")
}

func TestResetReaderReleasesAnOversizedJournal(t *testing.T) {
	addr := accounts.InternAddress(common.HexToAddress("0xc0de"))
	ts, vm := newNoMaterializeIBS(NewNoopReader())
	startNoMaterializeTx(ts, vm, 0)
	for range maxKeptJournalEntries + 1 {
		ts.AddRefund(1)
	}
	ts.Reset()
	require.Greater(t, cap(ts.journal.entries), maxKeptJournalEntries, "Reset keeps the journal's peak")

	ts.ResetReader(nil)

	require.Zero(t, cap(ts.journal.entries))
	k := TransientKey(*uint256.NewInt(1))
	ts.SetTransientState(addr, &k, uint256.NewInt(2))
	require.Equal(t, 1, ts.journal.length())
}

func TestResetReaderReleasesAnOversizedTxOutput(t *testing.T) {
	ts, vm := newNoMaterializeIBS(NewNoopReader())
	startNoMaterializeTx(ts, vm, 0)
	ts.txOutput = make([]byte, 0, maxKeptTxOutput+1)

	ts.ResetReader(nil)

	require.Zero(t, cap(ts.txOutput))
}

func TestResetReaderReleasesWhatATransactionGrew(t *testing.T) {
	addr := accounts.InternAddress(common.HexToAddress("0xc0de"))
	ts, vm := newNoMaterializeIBS(NewNoopReader())
	startNoMaterializeTx(ts, vm, 0)
	for i := range 64 {
		ts.AddSlotToAccessList(addr, accounts.InternKey(common.BigToHash(big2(i))))
	}
	require.NoError(t, ts.AddBalance(addr, *uint256.NewInt(7), tracing.BalanceChangeUnspecified))
	vm.FlushWrites(ts.Writes(), true)
	ts.readSelfDestructMemo(addr)
	_, err := ts.committedAccount(addr)
	require.NoError(t, err)
	ts.deferredCredits = map[accounts.Address]uint256.Int{addr: *uint256.NewInt(7)}
	ts.Reset()
	require.NotZero(t, ts.accessList.entries(), "Reset keeps the access list's peak")

	ts.ResetReader(nil)

	require.Zero(t, ts.accessList.entries())
	require.Nil(t, ts.sdProbe)
	require.Nil(t, ts.committedBase)
	require.Nil(t, ts.deferredCredits)
	ts.AddSlotToAccessList(addr, accounts.InternKey(common.BigToHash(big2(1))))
	require.True(t, ts.AddressInAccessList(addr))
}

// sync.Pool may drop any one entry, so the reuse shows over a few round trips.
// slotPool keeps exactly what it was handed, so the release path can be checked
// without sync.Pool's freedom to discard.
type slotPool struct{ held any }

func (p *slotPool) Get() any {
	v := p.held
	p.held = nil
	return v
}
func (p *slotPool) Put(v any) { p.held = v }

func withSlotPool(t *testing.T) *slotPool {
	t.Helper()
	prev := tsPool
	p := &slotPool{}
	tsPool = p
	t.Cleanup(func() { tsPool = prev })
	return p
}

func TestReleasePooledHandsTheStateToNewPooled(t *testing.T) {
	withSlotPool(t)
	ts := NewPooled(NewNoopReader())
	ReleasePooled(ts)
	require.Same(t, ts, NewPooled(NewNoopReader()), "the released state must come back")
}

func TestNewPooledHitStartsLikeMiss(t *testing.T) {
	withSlotPool(t)
	miss := NewPooled(NewNoopReader())
	missNoConflictDetection := miss.noConflictDetection
	ReleasePooled(miss)
	hit := NewPooled(NewNoopReader())
	require.Same(t, miss, hit)
	require.Equal(t, missNoConflictDetection, hit.noConflictDetection)
}

func TestPooledStateWithoutLogsReadsLikeNew(t *testing.T) {
	withSlotPool(t)
	ts := NewPooled(NewNoopReader())
	require.Nil(t, ts.GetLogs(0, common.Hash{}, 1, common.Hash{}))
	require.Nil(t, ts.GetRawLogs(0))
	ts.AllocLog(common.Address{}, 0, 0)
	ReleasePooled(ts)

	reused := NewPooled(NewNoopReader())
	require.Same(t, ts, reused)
	require.Nil(t, reused.GetLogs(0, common.Hash{}, 1, common.Hash{}))
	require.Nil(t, reused.GetRawLogs(0))
}

func TestReleasePooledKeepsAnOversizedStateOutOfThePool(t *testing.T) {
	p := withSlotPool(t)
	ts := NewPooled(NewNoopReader())
	addr := accounts.InternAddress(common.HexToAddress("0xc0de"))
	for i := range maxPooledEntries + 1 {
		ts.AddSlotToAccessList(addr, accounts.InternKey(common.BigToHash(big2(i))))
	}
	ReleasePooled(ts)
	require.Nil(t, p.held, "an oversized state must not be pooled")
	require.NotSame(t, ts, NewPooled(NewNoopReader()))
}

func TestPooledStateRoundTripIsLikeNew(t *testing.T) {
	ts := NewPooled(NewNoopReader())
	ts.WithTxContext(5, 2)
	ReleasePooled(ts)

	// sync.Pool may drop the entry at any GC, so assert the release handed the
	// state on rather than that the next Get returns this one: Close would have
	// dropped the maps.
	require.NotNil(t, ts.journal, "a poolable state must be handed on, not closed")
	require.Nil(t, ts.stateReader, "and must not keep the last call's reader")
	require.Zero(t, ts.blockNum)
	require.Zero(t, ts.txIndex)

	reader := NewNoopReader()
	got := NewPooled(reader)
	defer ReleasePooled(got)
	require.Same(t, reader, got.stateReader)
	require.Zero(t, got.txIndex)
}

// An oversized state must not reach the pool, so the next call does not inherit
// its map capacity.
func TestReleasePooledDropsAnOversizedState(t *testing.T) {
	big := NewPooled(NewNoopReader())
	for i := range maxPooledEntries + 1 {
		require.NoError(t, big.AddBalance(accounts.InternAddress(common.BigToAddress(big2(i+1))), *uint256.NewInt(1), tracing.BalanceChangeUnspecified))
	}
	ReleasePooled(big)

	fresh := NewPooled(NewNoopReader())
	defer ReleasePooled(fresh)
	require.NotSame(t, big, fresh, "an oversized state must not come back from the pool")
}

// A state closed before its release has lost its maps, so it must not reach the
// pool for the next call to write into.
func TestReleasePooledDropsAClosedState(t *testing.T) {
	closed := NewPooled(NewNoopReader())
	closed.Close()
	ReleasePooled(closed)

	fresh := NewPooled(NewNoopReader())
	defer ReleasePooled(fresh)
	require.NotSame(t, closed, fresh, "a closed state must not come back from the pool")
}

// A call that warms slots and then reverts keeps the grown slot maps, so it is
// not poolable even though nothing is live.
func TestResetForPoolDropsARevertedWarmUp(t *testing.T) {
	ts := New(NewNoopReader())
	addr := accounts.InternAddress(common.HexToAddress("0xc0de"))
	snap := ts.PushSnapshot()
	for i := range maxPooledEntries + 1 {
		ts.AddSlotToAccessList(addr, accounts.InternKey(common.BigToHash(big2(i))))
	}
	ts.RevertToSnapshot(snap, nil)
	live := len(ts.accessList.addresses)
	for _, s := range ts.accessList.slots {
		live += len(s)
	}
	require.Zero(t, live, "the revert leaves nothing live")
	require.False(t, ts.resetForPool(true), "the grown slot maps are still retained")
}

// The address map is the same case: a reverted warm-up deletes its keys and the
// buckets stay.
func TestResetForPoolDropsARevertedAddressWarmUp(t *testing.T) {
	ts := New(NewNoopReader())
	snap := ts.PushSnapshot()
	for i := range maxPooledEntries + 1 {
		ts.AddAddressToAccessList(accounts.InternAddress(common.BigToAddress(big2(i))))
	}
	ts.RevertToSnapshot(snap, nil)
	require.Empty(t, ts.accessList.addresses, "the revert leaves nothing live")
	require.False(t, ts.resetForPool(true), "the grown address map is still retained")
}

func big2(i int) *big.Int { return big.NewInt(int64(i)) }

// Slots, not just addresses, decide poolability: one contract's slot map is
// what a reused read set keeps, and Go maps never shrink.
func TestResetForPoolDropsAStateWithTooManySlots(t *testing.T) {
	ts := New(NewNoopReader())
	addr := accounts.InternAddress(common.HexToAddress("0xc0de"))
	for i := range maxPooledEntries + 1 {
		ts.reads.SetStorage(addr, accounts.InternKey(common.BigToHash(big.NewInt(int64(i)))), VersionedRead[uint256.Int]{})
	}
	require.False(t, ts.resetForPool(true), "one address with that many slots must not be pooled")
}

// On a versioned IBS that caches state objects, an account touched and then
// credited in the same tx is not empty and must survive FinalizeTx.
func TestFinalizeTxKeepsTouchedThenCreditedAccount(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress(common.HexToAddress("0x161A"))
	rules := &chain.Rules{IsSpuriousDragon: true}
	vm := NewVersionMap(nil)
	ts := NewWithVersionMap(newAccountStateReader(), vm)
	defer ts.Close()

	ts.WithTxContext(1, 0)
	require.NoError(t, ts.TouchAccount(addr))
	require.NoError(t, ts.AddBalance(addr, *uint256.NewInt(5), tracing.BalanceChangeTransfer))
	ts.EndTransaction()
	vm.FlushWrites(finalizedWrites(t, ts, rules), true)
	ts.ResetIO()

	ts.WithTxContext(1, 1)
	bal, err := ts.GetBalance(addr)
	require.NoError(t, err)
	require.Equal(t, *uint256.NewInt(5), bal)
}

// Each call stays under the bound on its own, yet leaves a grown slot map at
// the next index for addSlotSlow to reuse. The retained maps have to add up, or
// a sequence of such calls pins them all in the pool.
func TestResetForPoolCountsSlotMapsRetainedAcrossCalls(t *testing.T) {
	ts := New(NewNoopReader())
	const perCall = maxPooledEntries / 4

	// Call k warms one slot on every earlier address, then many on its own, so
	// its own map lands at a fresh index.
	for call := range 4 {
		for earlier := range call {
			a := accounts.InternAddress(common.BigToAddress(big2(earlier)))
			ts.AddSlotToAccessList(a, accounts.InternKey(common.BigToHash(big2(0))))
		}
		own := accounts.InternAddress(common.BigToAddress(big2(call)))
		for i := range perCall {
			ts.AddSlotToAccessList(own, accounts.InternKey(common.BigToHash(big2(i))))
		}
		poolable := ts.resetForPool(true)
		if call < 3 {
			require.True(t, poolable, "call %d is under the bound on its own", call)
			continue
		}
		require.False(t, poolable, "the maps retained by earlier calls must count")
	}
}

// estimateGas probes and access-list convergence call Reset between executions.
// A large intermediate execution leaves its grown map behind, so the bound has
// to survive those resets, not just the final release.
func TestResetForPoolCountsMapsLostToAnIntermediateReset(t *testing.T) {
	ts := New(NewNoopReader())
	addr := accounts.InternAddress(common.HexToAddress("0xc0de"))

	// A big intermediate execution, discarded the way a gas probe discards one.
	for i := range maxPooledEntries + 1 {
		ts.AddSlotToAccessList(addr, accounts.InternKey(common.BigToHash(big2(i))))
	}
	ts.Reset()

	// The final execution is tiny, but the grown map is still there to reuse.
	ts.AddSlotToAccessList(addr, accounts.InternKey(common.BigToHash(big2(0))))
	require.False(t, ts.resetForPool(true), "a map lost to an intermediate reset must still count")
}

// SetStorage applies a full state override on the noMaterialize (versioned) path
// too — the RPC eth_call / eth_estimateGas / debug_traceCall override flow relies on
// it. It must record the override to the versionMap, not panic.
func TestSetStorageOnNoMaterialize_AppliesOverride(t *testing.T) {
	ts := NewWithVersionMap(NewNoopReader(), NewVersionMap(nil))
	ts.WithTxContext(0, 0)
	ts.SetVersion(0)
	defer ts.Close()

	addr := accounts.InternAddress([20]byte{0xaa})
	key := accounts.InternKey([32]byte{0x01})
	require.NoError(t, ts.SetStorage(addr, Storage{key: *uint256.NewInt(7)}))

	got, err := ts.GetState(addr, key)
	require.NoError(t, err)
	require.Equal(t, uint64(7), got.Uint64(), "the override must be recorded on the versioned path")
}

func finalizedWrites(t testing.TB, ts *TransactionState, rules *chain.Rules) *WriteSet {
	t.Helper()
	writes, err := ts.FinalizedWrites(rules)
	require.NoError(t, err)
	return writes
}

// finalStateWriter keeps what a StateWriter is left holding: each account's last
// value (nil once deleted), its code and its storage.
type finalStateWriter struct {
	accounts  map[accounts.Address]*accounts.Account
	originals map[accounts.Address]accounts.Account
	code      map[accounts.Address]string
	storage   map[accounts.Address]map[accounts.StorageKey]uint256.Int
}

func newFinalStateWriter() *finalStateWriter {
	return &finalStateWriter{
		accounts:  map[accounts.Address]*accounts.Account{},
		originals: map[accounts.Address]accounts.Account{},
		code:      map[accounts.Address]string{},
		storage:   map[accounts.Address]map[accounts.StorageKey]uint256.Int{},
	}
}

func (w *finalStateWriter) UpdateAccountData(address accounts.Address, original, account *accounts.Account) error {
	a := accounts.Account{Balance: account.Balance, Nonce: account.Nonce, CodeHash: account.CodeHash, Incarnation: account.Incarnation}
	w.accounts[address] = &a
	w.originals[address] = accounts.Account{Balance: original.Balance, Nonce: original.Nonce}
	return nil
}

func (w *finalStateWriter) UpdateAccountCode(address accounts.Address, _ uint64, _ accounts.CodeHash, code []byte) error {
	w.code[address] = string(code)
	return nil
}

func (w *finalStateWriter) DeleteAccount(address accounts.Address, original *accounts.Account) error {
	w.accounts[address] = nil
	w.originals[address] = accounts.Account{Balance: original.Balance, Nonce: original.Nonce}
	delete(w.storage, address)
	return nil
}

func (w *finalStateWriter) WriteAccountStorage(address accounts.Address, _ uint64, key accounts.StorageKey, original, value uint256.Int) error {
	if original == value {
		return nil
	}
	if w.storage[address] == nil {
		w.storage[address] = map[accounts.StorageKey]uint256.Int{}
	}
	w.storage[address][key] = value
	return nil
}

func (w *finalStateWriter) CreateContract(accounts.Address) error { return nil }

func TestSetVersionMapRejectsNil(t *testing.T) {
	ts := New(NewNoopReader())
	require.Panics(t, func() { ts.setVersionMap(nil) }, "a nil version map is an invariant violation")
}

func TestAcquireExecHoldsTheBlocksBlockState(t *testing.T) {
	bs := NewBlockState(nil)
	ts := AcquireExec(NewNoopReader(), bs, 1, 0)
	defer ReleaseExec(ts)
	require.Same(t, bs, ts.blockState)
}

// Close drops the origins a call collected.
func TestCloseReleasesOriginCells(t *testing.T) {
	ts := NewWithVersionMap(NewNoopReader(), NewVersionMap(nil))
	ts.recordStorageOrigin(accounts.InternAddress([20]byte{0xc0, 0xde}), accounts.InternKey([32]byte{1}), uint256.Int{})
	ts.Close()
	require.Empty(t, ts.origins.slots, "Close kept the origins")
}

func TestApplyWritesDeletedBalanceWithoutSelfDestruct(t *testing.T) {
	_, tx, domains := NewTestRwTx(t)
	address := common.Address{1}
	addr := accounts.InternAddress(address)
	domains.SetTxNum(1)
	require.NoError(t, domains.DomainPut(kv.AccountsDomain, tx, address[:], accounts.SerialiseV3(acctBal(1)), 1, nil))
	writes := &WriteSet{}
	writes.SetEmptyRemoval(addr, Version{TxIndex: 1})
	writes.DelSelfDestruct(addr)
	domains.SetTxNum(2)
	require.NoError(t, ApplyWrites(writes, domains, tx, 1, 2, false))
	data, _, err := domains.GetLatest(kv.AccountsDomain, tx, address[:])
	require.NoError(t, err)
	require.Empty(t, data)
}

type priorIncarnationReader struct{ fakeBaseReader }

func (*priorIncarnationReader) ReadAccountIncarnation(accounts.Address) (uint64, error) {
	return 7, nil
}

func TestVersionedReaderSkipsBALExistenceMarker(t *testing.T) {
	addr := accounts.InternAddress(common.Address{1})
	vm := NewVersionMap(types.BlockAccessList{{
		Address:      addr.Value(),
		NonceChanges: []*types.NonceChange{{Index: 1, Value: 1}},
	}})
	vm.SeedAddresses()
	base := &priorIncarnationReader{}
	ts := NewWithVersionMap(base, vm)
	defer ts.Close()
	ts.WithTxContext(1, 2)
	exists, err := ts.Exist(addr)
	require.NoError(t, err)
	require.True(t, exists)
	reads := ts.Reads()
	r, ok := reads.GetAddress(addr)
	require.True(t, ok)
	require.Equal(t, AccountFromBAL, r.accSource)
	reader := NewVersionedStateReader(2, reads, vm, base)
	incarnation, err := reader.ReadAccountIncarnation(addr)
	require.NoError(t, err)
	require.Equal(t, uint64(7), incarnation)
	debug, err := reader.ReadAccountDataForDebug(addr)
	require.NoError(t, err)
	require.Nil(t, debug)
	account, err := reader.ReadAccountData(addr)
	require.NoError(t, err)
	require.NotNil(t, account)
	require.Equal(t, uint64(1), account.Nonce)
}

// A versioned state hands a finished tx to a StateWriter: the touched empty account is removed.
func TestWriteFlushedToRemovesTouchedEmptyAccount(t *testing.T) {
	t.Parallel()
	a, b, c, d, empty := accounts.InternAddress(common.Address{1}), accounts.InternAddress(common.Address{2}),
		accounts.InternAddress(common.Address{3}), accounts.InternAddress(common.Address{4}), accounts.InternAddress(common.Address{5})
	slot1, slot2 := accounts.InternKey(common.Hash{1}), accounts.InternKey(common.Hash{2})
	reader := &fakeBaseReader{
		accts: map[accounts.Address]*accounts.Account{a: acctBal(100), b: acctBal(5), c: acctBal(1), empty: acctBal(0)},
		storage: map[accounts.Address]map[accounts.StorageKey]uint256.Int{
			c: {slot1: *uint256.NewInt(7)},
		},
	}
	rules := &chain.Rules{IsSpuriousDragon: true, IsByzantium: true}

	versioned := NewWithVersionMap(reader, NewVersionMap(nil))
	defer versioned.Close()
	versioned.WithTxContext(1, 0)
	require.NoError(t, versioned.SubBalance(a, *uint256.NewInt(10), tracing.BalanceChangeTransfer))
	require.NoError(t, versioned.AddBalance(b, *uint256.NewInt(10), tracing.BalanceChangeTransfer))
	require.NoError(t, versioned.SetState(c, slot1, *uint256.NewInt(9)))
	require.NoError(t, versioned.SetState(c, slot2, *uint256.NewInt(3)))
	require.NoError(t, versioned.CreateAccount(d, true))
	require.NoError(t, versioned.SetNonce(d, 1, tracing.NonceChangeContractCreator))
	require.NoError(t, versioned.SetCode(d, []byte{0x60, 0x00}, tracing.CodeChangeContractCreation))
	require.NoError(t, versioned.AddBalance(empty, uint256.Int{}, tracing.BalanceChangeTransfer))
	writes, err := versioned.FinalizedWrites(rules)
	require.NoError(t, err)
	versioned.FlushWritesToVersionMap(writes)
	after := NewVersionedAccountView(empty, 1, versioned.blockState.VersionMap, reader)
	require.Nil(t, after.Account())
	require.NoError(t, after.Err())
	got := newFinalStateWriter()
	require.NoError(t, versioned.WriteFlushedTo(writes, got))

	require.Equal(t, *uint256.NewInt(90), got.accounts[a].Balance)
	require.Equal(t, *uint256.NewInt(15), got.accounts[b].Balance)
	require.Equal(t, map[accounts.StorageKey]uint256.Int{slot1: *uint256.NewInt(9), slot2: *uint256.NewInt(3)}, got.storage[c])
	require.Equal(t, uint64(1), got.accounts[d].Nonce)
	require.Equal(t, string([]byte{0x60, 0x00}), got.code[d])
	require.Contains(t, got.accounts, empty)
	require.Nil(t, got.accounts[empty], "the touched empty account is removed")
}

// A later tx's writer sees each account as the earlier tx left it: the original of a
// twice-debited account, and the delete of a destroyed account with storage.
func TestWriteFlushedToAcrossTxs(t *testing.T) {
	t.Parallel()
	a, c := accounts.InternAddress(common.Address{1}), accounts.InternAddress(common.Address{3})
	slot := accounts.InternKey(common.Hash{1})
	reader := &fakeBaseReader{
		accts:   map[accounts.Address]*accounts.Account{a: acctBal(100), c: acctBal(1)},
		storage: map[accounts.Address]map[accounts.StorageKey]uint256.Int{c: {slot: *uint256.NewInt(7)}},
	}
	rules := &chain.Rules{IsSpuriousDragon: true, IsByzantium: true}

	versioned := NewWithVersionMap(reader, NewVersionMap(nil))
	defer versioned.Close()
	finalize := func(w StateWriter) {
		writes, err := versioned.FinalizedWrites(rules)
		require.NoError(t, err)
		versioned.FlushWritesToVersionMap(writes)
		require.NoError(t, versioned.WriteFlushedTo(writes, w))
		versioned.EndTransaction()
		versioned.ResetIO()
	}
	versioned.WithTxContext(1, 0)
	require.NoError(t, versioned.SubBalance(a, *uint256.NewInt(10), tracing.BalanceChangeTransfer))
	require.NoError(t, versioned.SetState(c, slot, *uint256.NewInt(9)))
	finalize(newFinalStateWriter())
	versioned.WithTxContext(1, 1)
	require.NoError(t, versioned.SubBalance(a, *uint256.NewInt(5), tracing.BalanceChangeTransfer))
	_, err := versioned.Selfdestruct(c, false)
	require.NoError(t, err)
	got := newFinalStateWriter()
	finalize(got)

	require.Equal(t, *uint256.NewInt(90), got.originals[a].Balance, "the original carries tx 0's debit")
	require.Nil(t, got.accounts[c], "the destroyed account is deleted")
}

// A balance-preserving SELFDESTRUCT (EIP-8246) leaves a balance-only account.
func TestWriteFlushedToPreservedBalance(t *testing.T) {
	t.Parallel()
	c := accounts.InternAddress(common.Address{3})
	slot := accounts.InternKey(common.Hash{1})
	withCode := acctBal(50)
	withCode.Nonce = 2
	withCode.CodeHash = accounts.InternCodeHash(common.Hash{9})
	reader := &fakeBaseReader{
		accts:   map[accounts.Address]*accounts.Account{c: withCode},
		storage: map[accounts.Address]map[accounts.StorageKey]uint256.Int{c: {slot: *uint256.NewInt(7)}},
	}
	rules := &chain.Rules{IsSpuriousDragon: true, IsByzantium: true, IsAmsterdam: true}

	versioned := NewWithVersionMap(reader, NewVersionMap(nil))
	defer versioned.Close()
	versioned.WithTxContext(1, 0)
	_, err := versioned.Selfdestruct(c, true)
	require.NoError(t, err)
	writes, err := versioned.FinalizedWrites(rules)
	require.NoError(t, err)
	versioned.FlushWritesToVersionMap(writes)
	got := newFinalStateWriter()
	require.NoError(t, versioned.WriteFlushedTo(writes, got))

	require.NotNil(t, got.accounts[c], "the balance survives")
	require.Equal(t, *uint256.NewInt(50), got.accounts[c].Balance)
}

// downRevClearingWriter clears an account's code and storage on an incarnation decrease, as Writer does.
type downRevClearingWriter struct{ *finalStateWriter }

func (w downRevClearingWriter) UpdateAccountData(address accounts.Address, original, account *accounts.Account) error {
	if original.Incarnation > account.Incarnation {
		delete(w.code, address)
		delete(w.storage, address)
	}
	return w.finalStateWriter.UpdateAccountData(address, original, account)
}

// A recreate below the original incarnation keeps the new code: the account write that clears
// the old code and storage must land first.
func TestWriteFlushedToIncarnationDecrease(t *testing.T) {
	t.Parallel()
	c := accounts.InternAddress(common.Address{3})
	slot := accounts.InternKey(common.Hash{1})
	emptied := acctBal(0)
	emptied.Incarnation = 2
	reader := &fakeBaseReader{accts: map[accounts.Address]*accounts.Account{c: emptied}}
	rules := &chain.Rules{IsSpuriousDragon: true, IsByzantium: true}

	versioned := NewWithVersionMap(reader, NewVersionMap(nil))
	defer versioned.Close()
	versioned.WithTxContext(1, 0)
	require.NoError(t, versioned.CreateAccount(c, true))
	require.NoError(t, versioned.SetNonce(c, 1, tracing.NonceChangeContractCreator))
	require.NoError(t, versioned.SetCode(c, []byte{0x60, 0x00}, tracing.CodeChangeContractCreation))
	require.NoError(t, versioned.SetState(c, slot, *uint256.NewInt(5)))
	writes, err := versioned.FinalizedWrites(rules)
	require.NoError(t, err)
	versioned.FlushWritesToVersionMap(writes)
	got := downRevClearingWriter{newFinalStateWriter()}
	require.NoError(t, versioned.WriteFlushedTo(writes, got))

	require.Less(t, got.accounts[c].Incarnation, emptied.Incarnation, "the scenario lowers the incarnation")
	require.Contains(t, got.code, c, "the new code survives the account write")
	require.Equal(t, *uint256.NewInt(5), got.storage[c][slot], "the new storage survives the account write")
}

func TestFinalizedWritesKeepsStorageForDeferredCreditAfterSpeculativeDestruct(t *testing.T) {
	addr := accounts.InternAddress(common.HexToAddress("0xc0de"))
	sender := accounts.InternAddress(common.HexToAddress("0x01"))
	coinbase := accounts.InternAddress(common.HexToAddress("0xcb"))
	slot := accounts.InternKey(common.HexToHash("0x01"))
	account := accounts.NewAccount()
	account.Balance = *uint256.NewInt(100)
	account.CodeHash = accounts.InternCodeHash(crypto.Keccak256Hash([]byte{0x00}))
	reader := &accountStateReader{accounts: map[accounts.Address]*accounts.Account{addr: &account}}
	vm := NewVersionMap(nil)
	ts := NewWithVersionMap(reader, vm)
	defer ts.Close()
	ts.WithTxContext(1, 3)
	ts.EnableDeferredCredits(sender, coinbase)
	require.NoError(t, ts.AddBalance(addr, *uint256.NewInt(7), tracing.BalanceChangeTransfer))
	_, err := ts.ResolveCode(addr, true)
	require.NoError(t, err)
	require.NoError(t, ts.SetState(addr, slot, *uint256.NewInt(9)))

	predecessor := &WriteSet{}
	predecessor.SetSelfDestruct(addr, &VersionedWrite[bool]{
		WriteHeader: WriteHeader{Address: addr, Path: SelfDestructPath, Version: Version{TxIndex: 1}},
		Val:         true,
	})
	predecessor.SetBalance(addr, &VersionedWrite[uint256.Int]{
		WriteHeader: WriteHeader{Address: addr, Path: BalancePath, Version: Version{TxIndex: 1}, valStatus: ValueDeleted},
	})
	vm.FlushWrites(predecessor, false)

	writes, err := ts.FinalizedWrites(&chain.Rules{IsSpuriousDragon: true, IsBerlin: true, IsLondon: true})
	require.NoError(t, err)
	_, hasSelfDestruct := writes.GetSelfDestruct(addr)
	require.False(t, hasSelfDestruct)
	_, hasStorage := writes.GetStorage(addr, slot)
	require.True(t, hasStorage)
	require.Equal(t, VersionInvalid, vm.ValidateReadSet(ts.TxIndex(), ts.Reads(), validateEqualVersion, false, ""))

	vm.DropWrite(addr, SelfDestructPath, accounts.NilKey, Version{TxIndex: 1})
	vm.DropWrite(addr, BalancePath, accounts.NilKey, Version{TxIndex: 1})
	require.Equal(t, VersionValid, vm.ValidateReadSet(ts.TxIndex(), ts.Reads(), validateEqualVersion, false, ""))
}

func TestResetReaderReplacesTransientStorageMap(t *testing.T) {
	ts := New(NewNoopReader())
	defer ts.Close()
	addr := accounts.InternAddress(common.HexToAddress("0xa1"))
	key := TransientKey(*uint256.NewInt(1))
	ts.SetTransientState(addr, &key, uint256.NewInt(2))
	previousMap := ts.transientStorage
	ts.ResetReader(nil)
	ts.SetTransientState(addr, &key, uint256.NewInt(3))
	require.Empty(t, previousMap, "ResetReader keeps the largest tx's transient storage map")
}

// The executor and the RPC calls share one pool, so a state that the executor released
// must not defer the credits of the next call: nothing would apply them.
func TestReleaseExecTurnsCreditDeferralOff(t *testing.T) {
	withSlotPool(t)
	hub := accounts.InternAddress(common.HexToAddress("0xc0de"))
	account := accounts.NewAccount()
	account.Balance = *uint256.NewInt(100)
	account.CodeHash = accounts.InternCodeHash(crypto.Keccak256Hash([]byte{0x00}))
	reader := &accountStateReader{accounts: map[accounts.Address]*accounts.Account{hub: &account}}

	run := AcquireExec(reader, nil, 1, 0)
	run.EnableDeferredCredits(accounts.InternAddress(common.HexToAddress("0x5e")), accounts.InternAddress(common.HexToAddress("0xcb")))
	require.NoError(t, run.AddBalance(hub, *uint256.NewInt(7), tracing.BalanceChangeTransfer))
	require.Equal(t, *uint256.NewInt(7), run.DeferredCredits()[hub])
	ReleaseExec(run)

	call := NewPooled(reader)
	defer ReleasePooled(call)
	require.Same(t, run, call, "the call reuses the executor's state")
	require.NoError(t, call.AddBalance(hub, *uint256.NewInt(7), tracing.BalanceChangeTransfer))
	require.Nil(t, call.DeferredCredits())
	balance, err := call.GetBalance(hub)
	require.NoError(t, err)
	require.Equal(t, *uint256.NewInt(107), balance)
	require.True(t, call.hasWrite(hub, BalancePath, accounts.NilKey))
}

func TestFinalizedWritesRemovalVerdictIgnoresSpeculativeDestruct(t *testing.T) {
	t.Parallel()
	target := accounts.InternAddress(common.HexToAddress("0xe2"))
	slot := accounts.InternKey(common.HexToHash("0x01"))
	contract := accounts.NewAccount()
	contract.Nonce = 1
	contract.CodeHash = accounts.InternCodeHash(crypto.Keccak256Hash([]byte{0x00}))
	reader := &accountStateReader{accounts: map[accounts.Address]*accounts.Account{target: &contract}}
	rules := &chain.Rules{IsSpuriousDragon: true}
	vm := NewVersionMap(nil)

	ts := NewWithVersionMap(reader, vm)
	defer ts.Close()
	ts.WithTxContext(1, 2)
	_, err := ts.ResolveCode(target, true)
	require.NoError(t, err)
	exists, err := ts.Exist(target)
	require.NoError(t, err)
	require.True(t, exists)
	require.NoError(t, ts.SetState(target, slot, *uint256.NewInt(9)))

	destructor := NewWithVersionMap(reader, vm)
	defer destructor.Close()
	destructor.WithTxContext(1, 1)
	_, err = destructor.Selfdestruct(target, false)
	require.NoError(t, err)
	vm.FlushWrites(finalizedWrites(t, destructor, rules), false)

	writes := finalizedWrites(t, ts, rules)
	_, removed := writes.GetSelfDestruct(target)
	require.False(t, removed, "tx 2 only wrote the storage of a contract its reads saw live")
	stored, ok := writes.GetStorage(target, slot)
	require.True(t, ok)
	require.Equal(t, *uint256.NewInt(9), stored.Val)
	require.Equal(t, 1, ts.DepTxIndex(), "the verdict read tx 1's in-flight destruct")
}

func TestFinalizedWritesRemovalVerdictIgnoresSpeculativeNonce(t *testing.T) {
	t.Parallel()
	target := accounts.InternAddress(common.HexToAddress("0xe5"))
	empty := accounts.NewAccount()
	reader := &accountStateReader{accounts: map[accounts.Address]*accounts.Account{target: &empty}}
	rules := &chain.Rules{IsSpuriousDragon: true}
	vm := NewVersionMap(nil)

	ts := NewWithVersionMap(reader, vm)
	defer ts.Close()
	ts.WithTxContext(1, 2)
	require.NoError(t, ts.AddBalance(target, uint256.Int{}, tracing.BalanceChangeTransfer))

	speculative := NewWithVersionMap(reader, vm)
	defer speculative.Close()
	speculative.WithTxContext(1, 1)
	require.NoError(t, speculative.SetNonce(target, 1, tracing.NonceChangeEoACall))
	vm.FlushWrites(finalizedWrites(t, speculative, rules), false)

	writes := finalizedWrites(t, ts, rules)
	_, removed := writes.GetSelfDestruct(target)
	require.True(t, removed, "tx 2 touched an account its reads saw empty")
}

func TestDeferredDebit(t *testing.T) {
	hub := accounts.InternAddress(common.HexToAddress("0xc0de"))
	account := accounts.NewAccount()
	account.Balance = *uint256.NewInt(10)
	account.CodeHash = accounts.InternCodeHash(crypto.Keccak256Hash([]byte{0x00}))
	reader := &accountStateReader{accounts: map[accounts.Address]*accounts.Account{hub: &account}}
	var vm *VersionMap
	start := func(t *testing.T) *TransactionState {
		vm = NewVersionMap(nil)
		ts := NewWithVersionMap(reader, vm)
		t.Cleanup(ts.Close)
		ts.WithTxContext(1, 3)
		ts.EnableDeferredCredits(accounts.InternAddress(common.HexToAddress("0x5e")), accounts.InternAddress(common.HexToAddress("0xcb")))
		return ts
	}

	t.Run("left to validation", func(t *testing.T) {
		ts := start(t)
		can, err := ts.DebitMayDefer(hub, *uint256.NewInt(4))
		require.NoError(t, err)
		require.True(t, can)
		require.NoError(t, ts.SubBalance(hub, *uint256.NewInt(4), tracing.BalanceChangeTransfer))
		require.Equal(t, u256.Sub(uint256.Int{}, *uint256.NewInt(4)), ts.DeferredCredits()[hub], "a debit is a negative delta")
		reads := ts.Reads()
		_, read := reads.GetBalance(hub)
		require.False(t, read)
		can, err = ts.DebitMayDefer(hub, *uint256.NewInt(7))
		require.NoError(t, err)
		require.False(t, can, "the base balance covers only 10 in total")
	})

	t.Run("reverted", func(t *testing.T) {
		ts := start(t)
		snap := ts.PushSnapshot()
		require.NoError(t, ts.SubBalance(hub, *uint256.NewInt(4), tracing.BalanceChangeTransfer))
		ts.RevertToSnapshot(snap, nil)
		require.Nil(t, ts.DeferredCredits())
	})

	t.Run("read after the debit", func(t *testing.T) {
		ts := start(t)
		require.NoError(t, ts.SubBalance(hub, *uint256.NewInt(4), tracing.BalanceChangeTransfer))
		balance, err := ts.GetBalance(hub)
		require.NoError(t, err)
		require.Equal(t, *uint256.NewInt(6), balance)
		require.Nil(t, ts.DeferredCredits())
		require.Equal(t, UnknownDep, ts.DepTxIndex())
	})

	t.Run("credit of 2^255 or more", func(t *testing.T) {
		ts := start(t)
		huge := *new(uint256.Int).SetAllOne()
		huge.Rsh(&huge, 1)
		huge.AddUint64(&huge, 2)
		require.NoError(t, ts.AddBalance(hub, huge, tracing.BalanceChangeTransfer))
		balance, err := ts.GetBalance(hub)
		require.NoError(t, err)
		require.Equal(t, u256.Add(huge, *uint256.NewInt(10)), balance)
		require.Equal(t, UnknownDep, ts.DepTxIndex())
	})

	t.Run("balance lowered by a lower tx during the run", func(t *testing.T) {
		ts := start(t)
		require.NoError(t, ts.SubBalance(hub, *uint256.NewInt(8), tracing.BalanceChangeTransfer))
		writeFor(vm, hub, BalancePath, accounts.NilKey, Version{TxIndex: 1}, *uint256.NewInt(5), true)
		balance, err := ts.GetBalance(hub)
		require.NoError(t, err)
		require.True(t, balance.IsZero())
		require.Equal(t, 2, ts.DepTxIndex(), "the run re-runs once every lower tx is committed")
	})
}
