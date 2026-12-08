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

package state

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// A serial TransactionState (no versionMap) reports a usable stamp, so the vm
// frame slot cache is on; read tracing disables it, since tracing must observe
// every read.
// Not parallel: it toggles the global dbg.TraceTransactionIO, which other tests
// read (e.g. CreateAccount), so a parallel run would data-race on it.
func TestReadStamp_Gating(t *testing.T) {
	ts := New(&emptyReader{})
	defer ts.Close()

	_, ok := ts.ReadStamp()
	require.True(t, ok, "serial TransactionState must report a usable stamp")

	prev := dbg.TraceTransactionIO
	dbg.TraceTransactionIO = true
	t.Cleanup(func() { dbg.TraceTransactionIO = prev })
	_, ok = ts.ReadStamp()
	require.False(t, ok, "read tracing must disable the slot cache")
}

type codeAccessReader struct{ sdAccountReader }

func (r *codeAccessReader) OnCodeAccess(accounts.Address, []byte) {}

// A frame reuses its earlier CALL to a callee only while this tx has not created, destroyed, written or
// set the code of the callee, nothing tracks code access, and reads are not traced.
// Not parallel: it toggles the global dbg.TraceTransactionIO.
func TestReusesCallee(t *testing.T) {
	callee := accounts.InternAddress([20]byte{0xCA})
	absent := accounts.InternAddress([20]byte{0xAB})
	acc := accounts.NewAccount()
	acc.Nonce = 1
	reader := &sdAccountReader{addr: callee, account: &acc}
	for _, tc := range []struct {
		name   string
		reader StateReader
		addr   accounts.Address
		write  func(ts *TransactionState) error
		want   bool
	}{
		{name: "untouched", want: true},
		{name: "create", write: func(ts *TransactionState) error { return ts.CreateAccount(callee, true) }},
		{name: "self-destruct", write: func(ts *TransactionState) error { _, err := ts.Selfdestruct(callee, false); return err }},
		{name: "account write", addr: absent, write: func(ts *TransactionState) error {
			return ts.SetNonce(absent, 1, tracing.NonceChangeUnspecified)
		}},
		{name: "code write", write: func(ts *TransactionState) error {
			return ts.SetCode(callee, []byte{0x00}, tracing.CodeChangeUnspecified)
		}},
		{name: "code access", reader: &codeAccessReader{*reader}},
		{name: "read tracing", write: func(*TransactionState) error {
			prev := dbg.TraceTransactionIO
			dbg.TraceTransactionIO = true
			t.Cleanup(func() { dbg.TraceTransactionIO = prev })
			return nil
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.reader == nil {
				tc.reader = reader
			}
			if tc.addr == (accounts.Address{}) {
				tc.addr = callee
			}
			ts, vm := newNoMaterializeIBS(tc.reader)
			defer ts.Close()
			startNoMaterializeTx(ts, vm, 0)
			if tc.write != nil {
				require.NoError(t, tc.write(ts))
			}
			require.Equal(t, tc.want, ts.ReusesCallee(tc.addr))
		})
	}
}
