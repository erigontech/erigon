// Copyright 2022 The go-ethereum Authors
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

package native

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"sync/atomic"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/tracing/tracers"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/jsonstream/ethjson"
)

func init() {
	register("prestateTracer", newPrestateTracer)
}

type state = map[accounts.Address]*account

type account struct {
	Balance *hexutil.U256 `json:"balance,omitempty"`
	// Code is a pointer so omitempty can omit unchanged code (nil) while
	// still emitting "0x" when code is cleared (e.g. EIP-7702 deauth).
	Code     *hexutil.Bytes              `json:"code,omitempty"`
	CodeHash *common.Hash                `json:"codeHash,omitempty"`
	Nonce    uint64                      `json:"nonce,omitempty"`
	Storage  map[common.Hash]common.Hash `json:"storage,omitempty"`
	// empty records whether the account existed before the tx, decided at first
	// lookup (before Storage is populated by SLOAD/SSTORE) so that later reads of
	// its own storage during the tx don't retroactively make it look non-empty.
	empty          bool
	selfdestructed bool
}

// writeStorage writes the slots in key order, as encoding/json orders map keys.
func writeStorage(s *jsonstream.Stream, storage map[common.Hash]common.Hash) {
	s.WriteObjectStart()
	for _, k := range slices.SortedFunc(maps.Keys(storage), common.Hash.Cmp) {
		v := storage[k]
		jsonstream.HexKey(s, k[:])
		s.WriteHex(v[:])
	}
	s.WriteObjectEnd()
}

// writeAccount writes what encoding/json writes for account; the nonce is a JSON number.
func writeAccount(s *jsonstream.Stream, a *account) {
	s.WriteObjectStart()
	if a.Balance != nil {
		ethjson.Quantity256(s, "balance", (*uint256.Int)(a.Balance))
	}
	if a.Code != nil {
		ethjson.Data(s, "code", *a.Code)
	}
	if a.CodeHash != nil {
		ethjson.Data(s, "codeHash", a.CodeHash[:])
	}
	if a.Nonce != 0 {
		s.Field("nonce").Uint(a.Nonce)
	}
	if len(a.Storage) > 0 {
		s.Field("storage")
		writeStorage(s, a.Storage)
	}
	s.WriteObjectEnd()
}

func writeState(s *jsonstream.Stream, st state) {
	s.WriteObjectStart()
	for _, addr := range slices.SortedFunc(maps.Keys(st), accounts.Address.Cmp) {
		key := addr.Value()
		jsonstream.HexKey(s, key[:])
		writeAccount(s, st[addr])
	}
	s.WriteObjectEnd()
}

func (a *account) exists() bool {
	return a.Nonce > 0 || a.CodeHash != nil || len(a.Storage) > 0 || (a.Balance != nil && !(*uint256.Int)(a.Balance).IsZero())
}

type prestateTracer struct {
	env       *tracing.VMContext
	pre       state
	post      state
	config    prestateTracerConfig
	frameTx   *types.FrameTransaction
	interrupt atomic.Bool           // Atomic flag to signal execution interruption
	reason    atomic.Pointer[error] // Reason for the interruption, populated by Stop
}

type prestateTracerConfig struct {
	DiffMode       bool `json:"diffMode"`       // If true, this tracer will return state modifications
	DisableCode    bool `json:"disableCode"`    // If true, this tracer will not return the contract code
	DisableStorage bool `json:"disableStorage"` // If true, this tracer will not return the contract storage
	IncludeEmpty   bool `json:"includeEmpty"`   // If true, this tracer will return empty state objects
}

func newPrestateTracer(ctx *tracers.Context, cfg json.RawMessage) (*tracers.Tracer, error) {
	var config prestateTracerConfig
	if cfg != nil {
		if err := json.Unmarshal(cfg, &config); err != nil {
			return nil, err
		}
	}
	// Diff mode has special semantics around account creating and deletion which
	// requires it to include empty accounts and storage.
	if config.DiffMode && config.IncludeEmpty {
		return nil, fmt.Errorf("cannot use diffMode with includeEmpty")
	}

	t := &prestateTracer{
		pre:    state{},
		post:   state{},
		config: config,
	}

	return &tracers.Tracer{
		Hooks: &tracing.Hooks{
			OnTxStart:           t.OnTxStart,
			OnSystemCallStartV2: t.OnSystemCallStartV2,
			OnTxEndV2:           t.OnTxEndV2,
			OnOpcodeV2:          t.OnOpcodeV2,
			OnOpcodeMask:        tracers.StateAccessOpcodes,
			OnEnterV2:           t.OnEnterV2,
			OnExitV2:            t.OnExitV2,
			OnAccountRead:       t.OnAccountRead,
			OnStorageAccess:     t.OnStorageAccess,
		},
		GetResult:         t.GetResult,
		MarshalFastJSONTo: t.MarshalFastJSONTo,
		Stop:              t.Stop,
	}, nil
}

// Capture the journaled status after call and atomic batch rollbacks.
// Finalization can clear these markers before OnTxEnd runs.
func (t *prestateTracer) OnExitV2(depth int, output []byte, gasUsed mdgas.MdGasUsage, err error, reverted bool) {
	if depth != 0 || !t.config.DiffMode {
		return
	}
	for addr, account := range t.pre {
		selfdestructed, err := t.env.TransactionState.HasSelfdestructed(addr)
		if t.readFailed(err) {
			return
		}
		account.selfdestructed = selfdestructed
	}
}

// Each EIP-8141 frame enters directly from the protocol. An earlier frame can
// change which delegate supplies the code for the next frame.
func (t *prestateTracer) OnEnterV2(depth int, typ byte, _ accounts.Address, to accounts.Address, precompile bool, _ []byte, _ mdgas.MdGas, _ uint256.Int, _ []byte) {
	if t.frameTx == nil || depth != 1 || precompile || t.interrupt.Load() {
		return
	}
	op := vm.OpCode(typ)
	if op != vm.CALL && op != vm.STATICCALL {
		return
	}
	// A frame at a keyed account loads nothing from its delegate.
	code, err := t.env.TransactionState.GetCode(to)
	if t.readFailed(err) {
		return
	}
	if !bytes.Equal(code, types.FrameKeyedAccountCode) {
		t.lookupDelegate(to)
	}
}

// OnOpcodeV2 implements the EVMLogger interface to trace a single step of VM execution.
func (t *prestateTracer) OnOpcodeV2(pc uint64, opcode byte, gas mdgas.MdGas, cost mdgas.MdGasCost, scope tracing.OpContext, rData []byte, depth int, err error) {
	// A faulted opcode (e.g. out-of-gas at the opcode itself) never performs its
	// account/storage access in consensus terms, so it must not contribute to the
	// prestate. Mirrors go-ethereum (PR #26848).
	if err != nil {
		return
	}
	// Skip if tracing was interrupted
	if t.interrupt.Load() {
		return
	}
	op := vm.OpCode(opcode)
	stackData := scope.StackData()
	stackLen := len(stackData)
	caller := scope.Address()
	switch {
	case stackLen >= 1 && (op == vm.SLOAD || op == vm.SSTORE):
		slot := common.Hash(stackData[stackLen-1].Bytes32())
		t.lookupStorage(caller, slot)
	case stackLen >= 1 && (op == vm.EXTCODECOPY || op == vm.EXTCODEHASH || op == vm.EXTCODESIZE || op == vm.BALANCE || op == vm.SELFDESTRUCT):
		addr := accounts.InternAddress(stackData[stackLen-1].Bytes20())
		t.lookupAccount(addr)

	case stackLen >= 5 && (op == vm.DELEGATECALL || op == vm.CALL || op == vm.STATICCALL || op == vm.CALLCODE):
		addr := accounts.InternAddress(stackData[stackLen-2].Bytes20())
		t.lookupAccount(addr)
		t.lookupDelegate(addr)

	case op == vm.CREATE:
		nonce, err := t.env.TransactionState.GetNonce(caller)
		if t.readFailed(err) {
			return
		}
		addr := accounts.InternAddress(types.CreateAddress(caller.Value(), nonce))
		t.lookupAccount(addr)
	case stackLen >= 4 && op == vm.CREATE2:
		offset := stackData[stackLen-2]
		size := stackData[stackLen-3]
		init, err := tracers.GetMemoryCopyPadded(scope.MemoryData(), int64(offset.Uint64()), int64(size.Uint64()))
		if err != nil {
			return
		}
		inithash := accounts.InternCodeHash(crypto.Keccak256Hash(init))
		salt := stackData[stackLen-4]
		addr := accounts.InternAddress(types.CreateAddress2(caller.Value(), salt.Bytes32(), inithash))
		t.lookupAccount(addr)
	}
}

func (t *prestateTracer) OnAccountRead(addr accounts.Address) {
	if !t.interrupt.Load() {
		t.lookupAccount(addr)
	}
}

func (t *prestateTracer) OnStorageAccess(addr accounts.Address, slot accounts.StorageKey) {
	if !t.interrupt.Load() {
		t.lookupAccount(addr)
		t.lookupStorage(addr, slot.Value())
	}
}

func (t *prestateTracer) OnTxStart(env *tracing.VMContext, tx types.Transaction, from accounts.Address) {
	t.env = env
	t.frameTx, _ = tx.Unwrap().(*types.FrameTransaction)
	t.lookupAccount(from)
	t.lookupAccount(env.Coinbase)
	if frameTx := t.frameTx; frameTx != nil {
		// Capture the original state of all frame targets before execution can change them.
		for _, frame := range frameTx.Frames {
			target := accounts.InternAddress(frame.ResolvedTarget(frameTx.SenderAddress))
			t.lookupAccount(target)
			code, err := env.TransactionState.GetCode(target)
			if t.readFailed(err) {
				return
			}
			if !bytes.Equal(code, types.FrameKeyedAccountCode) {
				t.lookupDelegate(target)
			}
		}
	} else if tx.IsContractDeploy() {
		nonce, err := env.TransactionState.GetNonce(from)
		if t.readFailed(err) {
			return
		}
		t.lookupAccount(accounts.InternAddress(types.CreateAddress(from.Value(), nonce)))
	} else if tx.GetTo() != nil {
		to := accounts.InternAddress(*tx.GetTo())
		t.lookupAccount(to)
		t.lookupDelegate(to)
	}

	// Add accounts with authorizations to the prestate before they get applied.
	auths := tx.GetAuthorizations()
	for i := range auths {
		auth := &auths[i]
		addr, err := auth.RecoverSigner()
		if err != nil {
			continue
		}
		t.lookupAccount(accounts.InternAddress(addr))
	}
}

func (t *prestateTracer) OnSystemCallStartV2(env *tracing.VMContext) {
	t.env = env
	t.frameTx = nil
	t.lookupAccount(env.Coinbase)
}

func (t *prestateTracer) OnTxEndV2(receipt *types.Receipt, txnGasUsage mdgas.TxnGasUsage, err error) {
	if err != nil || t.interrupt.Load() {
		return
	}
	if t.config.DiffMode {
		t.processDiffState()
	}
	// Remove accounts that were empty prior to execution. Unless
	// user requested to include empty accounts.
	if t.config.IncludeEmpty {
		return
	}
	for addr, s := range t.pre {
		if s.empty {
			delete(t.pre, addr)
		}
	}
}

func (t *prestateTracer) processDiffState() {
	for addr, state := range t.pre {
		newBalance, err := t.env.TransactionState.GetBalance(addr)
		if t.readFailed(err) {
			return
		}
		// A deleted account belongs only in the prestate.
		if state.selfdestructed && (!t.env.ChainConfig.IsAmsterdam(t.env.Time) || newBalance.IsZero()) {
			continue
		}
		modified := false
		postAccount := &account{
			Storage: make(map[common.Hash]common.Hash),
		}

		// EIP-8246 keeps the balance but clears nonce, code and storage.
		// OnTxEnd can run before finalization, so do not read those fields back.
		var newNonce uint64
		newCodeHash := empty.CodeHash
		if !state.selfdestructed {
			newNonce, err = t.env.TransactionState.GetNonce(addr)
			if t.readFailed(err) {
				return
			}
			// GetCode returns empty bytes for both deleted and codeless accounts;
			// GetCodeHash distinguishes them (deleted → zero hash).
			codeHash, err := t.env.TransactionState.GetCodeHash(addr)
			if t.readFailed(err) {
				return
			}
			newCodeHash = codeHash.Value()
		}

		if newBalance != uint256.Int(*state.Balance) {
			modified = true
			postAccount.Balance = (*hexutil.U256)(&newBalance)
		}
		if newNonce != state.Nonce {
			modified = true
			postAccount.Nonce = newNonce
		}

		prevCodeHash := empty.CodeHash
		if state.CodeHash != nil {
			prevCodeHash = *state.CodeHash
		}

		if newCodeHash != prevCodeHash {
			modified = true
			postAccount.CodeHash = &newCodeHash
		}

		if !t.config.DisableCode {
			var newCode []byte
			if !state.selfdestructed {
				newCode, err = t.env.TransactionState.GetCode(addr)
				if t.readFailed(err) {
					return
				}
			}
			prevCode := common.Deref(state.Code)
			if !bytes.Equal(newCode, prevCode) {
				modified = true
				postAccount.Code = (*hexutil.Bytes)(&newCode)
			}
		}

		if !t.config.DisableStorage {
			for key, val := range state.Storage {
				// don't include the empty slot
				if val == (common.Hash{}) {
					delete(state.Storage, key)
				}

				var newVal uint256.Int
				if !state.selfdestructed {
					newVal, err = t.env.TransactionState.GetState(addr, accounts.InternKey(key))
					if t.readFailed(err) {
						return
					}
				}
				if new(uint256.Int).SetBytes(val[:]).Eq(&newVal) {
					// Omit unchanged slots
					delete(state.Storage, key)
				} else {
					modified = true
					if !newVal.IsZero() {
						postAccount.Storage[key] = newVal.Bytes32()
					}
				}
			}
		}

		if modified {
			t.post[addr] = postAccount
		} else {
			// if state is not modified, then no need to include into the pre state
			delete(t.pre, addr)
		}
	}
}

// GetResult returns the json-encoded nested list of call traces, and any
// error arising from the encoding or forceful termination (via `Stop`).
func (t *prestateTracer) GetResult() (json.RawMessage, error) {
	var res []byte
	var err error
	if t.config.DiffMode {
		res, err = json.Marshal(struct {
			Post state `json:"post"`
			Pre  state `json:"pre"`
		}{t.post, t.pre})
	} else {
		res, err = json.Marshal(t.pre)
	}
	if err != nil {
		return nil, err
	}
	if p := t.reason.Load(); p != nil {
		return json.RawMessage(res), *p
	}
	return json.RawMessage(res), nil
}

func (t *prestateTracer) MarshalFastJSONTo(s *jsonstream.Stream) error {
	if p := t.reason.Load(); p != nil {
		return *p
	}
	if !t.config.DiffMode {
		writeState(s, t.pre)
		return nil
	}
	s.WriteObjectStart()
	s.Field("post")
	writeState(s, t.post)
	s.Field("pre")
	writeState(s, t.pre)
	s.WriteObjectEnd()
	return nil
}

// Stop terminates execution of the tracer at the first opportune moment.
func (t *prestateTracer) Stop(err error) {
	// Keep the first reason: a later read can fail too after the trace stops.
	t.reason.CompareAndSwap(nil, &err)
	t.interrupt.Store(true)
}

// readFailed stops the trace with a failed state read, so that a zero value is never
// reported as the state of an account.
func (t *prestateTracer) readFailed(err error) bool {
	if err == nil {
		return false
	}
	t.Stop(err)
	return true
}

func (t *prestateTracer) lookupDelegate(addr accounts.Address) {
	if t.interrupt.Load() || !t.env.ChainConfig.IsPrague(t.env.Time) {
		return
	}
	code, err := t.env.TransactionState.GetCode(addr)
	if t.readFailed(err) {
		return
	}
	if delegate, ok := types.ParseDelegationForExecution(code, t.env.ChainConfig.IsBogota(t.env.Time)); ok {
		t.lookupAccount(delegate)
	}
}

// lookupAccount fetches details of an account and adds it to the prestate
// if it doesn't exist there.
func (t *prestateTracer) lookupAccount(addr accounts.Address) {
	if _, ok := t.pre[addr]; ok || t.interrupt.Load() {
		return
	}

	balance, err := t.env.TransactionState.GetBalance(addr)
	if t.readFailed(err) {
		return
	}
	nonce, err := t.env.TransactionState.GetNonce(addr)
	if t.readFailed(err) {
		return
	}
	code, err := t.env.TransactionState.GetCode(addr)
	if t.readFailed(err) {
		return
	}

	acc := &account{
		Balance: (*hexutil.U256)(&balance),
		Nonce:   nonce,
	}

	if len(code) > 0 {
		acc.Code = (*hexutil.Bytes)(&code)
		codeHash, err := t.env.TransactionState.GetCodeHash(addr)
		if t.readFailed(err) {
			return
		}
		hash := codeHash.Value()
		acc.CodeHash = &hash
	}
	acc.empty = !acc.exists()
	// The code must be fetched first for the emptiness check.
	if t.config.DisableCode {
		acc.Code = nil
	}

	if !t.config.DisableStorage {
		acc.Storage = make(map[common.Hash]common.Hash)
	}

	t.pre[addr] = acc
}

// lookupStorage fetches the requested storage slot and adds
// it to the prestate of the given contract. It assumes `lookupAccount`
// has been performed on the contract before.
func (t *prestateTracer) lookupStorage(addr accounts.Address, key common.Hash) {
	// An interrupted lookupAccount may have left addr out of the prestate.
	if t.config.DisableStorage || t.interrupt.Load() {
		return
	}

	if _, ok := t.pre[addr].Storage[key]; ok {
		return
	}
	val, err := t.env.TransactionState.GetState(addr, accounts.InternKey(key))
	if t.readFailed(err) {
		return
	}
	t.pre[addr].Storage[key] = val.Bytes32()
}
