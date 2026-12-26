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

package ethapi

import (
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/rpc"
)

type overrideTestBase struct {
	*state.NoopReader
	account *accounts.Account
	storage map[accounts.StorageKey]uint256.Int
	code    []byte
}

func (b *overrideTestBase) ReadAccountData(accounts.Address) (*accounts.Account, error) {
	return b.account, nil
}

func (b *overrideTestBase) HasAccount(common.Address) (bool, error) { return b.account != nil, nil }

func (b *overrideTestBase) ReadAccountStorage(_ accounts.Address, key accounts.StorageKey) (uint256.Int, bool, error) {
	v, ok := b.storage[key]
	return v, ok, nil
}

func (b *overrideTestBase) ReadAccountCode(accounts.Address) ([]byte, error) { return b.code, nil }

func TestOverrideReader(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress(common.HexToAddress("0xaa"))
	listed, unlisted := common.HexToHash("0x01"), common.HexToHash("0x02")
	baseAccount := accounts.NewAccount()
	baseAccount.Nonce = 7
	baseAccount.Balance = *uint256.NewInt(100)
	baseStorage := map[accounts.StorageKey]uint256.Int{
		accounts.InternKey(listed):   *uint256.NewInt(1),
		accounts.InternKey(unlisted): *uint256.NewInt(2),
	}
	overrideSlots := map[common.Hash]common.Hash{listed: common.HexToHash("0x09")}
	balance := (*hexutil.U256)(uint256.NewInt(5))
	code := hexutil.Bytes{0x60, 0x00}
	moveTo := common.HexToAddress("0xbb")
	zeroNonce, zeroBalance, noCode := hexutil.Uint64(0), new(hexutil.U256), hexutil.Bytes{}

	tests := []struct {
		name         string
		base         *accounts.Account
		override     Account
		wantExists   bool
		wantNonce    uint64
		wantBalance  uint64
		wantListed   uint64
		wantUnlisted uint64
		wantCode     []byte
		eip161       bool
	}{
		{
			name: "full state hides unlisted slots", base: &baseAccount, override: Account{State: &overrideSlots},
			wantExists: true, wantNonce: 7, wantBalance: 100, wantListed: 9, wantUnlisted: 0,
		},
		{
			name: "state diff keeps unlisted slots", base: &baseAccount, override: Account{StateDiff: &overrideSlots},
			wantExists: true, wantNonce: 7, wantBalance: 100, wantListed: 9, wantUnlisted: 2,
		},
		{
			name: "absent base account", override: Account{Balance: &balance},
			wantExists: true, wantBalance: 5, wantListed: 1, wantUnlisted: 2,
		},
		{
			name: "code only", base: &baseAccount, override: Account{Code: &code},
			wantExists: true, wantNonce: 7, wantBalance: 100, wantListed: 1, wantUnlisted: 2, wantCode: code,
		},
		{
			name: "precompile move only", base: &baseAccount, override: Account{MovePrecompileTo: &moveTo},
			wantExists: true, wantNonce: 7, wantBalance: 100, wantListed: 1, wantUnlisted: 2, wantCode: []byte{0xfe},
		},
		{
			name: "precompile move only, absent base account", override: Account{MovePrecompileTo: &moveTo},
			wantListed: 1, wantUnlisted: 2, wantCode: []byte{0xfe},
		},
		{
			name: "emptied account is removed with its storage", base: &baseAccount, eip161: true,
			override: Account{Nonce: &zeroNonce, Balance: &zeroBalance, Code: &noCode}, wantCode: []byte{},
		},
		{
			name: "emptied account with a non-zero slot is kept", base: &baseAccount, eip161: true,
			override:   Account{Nonce: &zeroNonce, Balance: &zeroBalance, Code: &noCode, StateDiff: &overrideSlots},
			wantExists: true, wantListed: 9, wantUnlisted: 2, wantCode: []byte{},
		},
		{
			name: "emptied account before EIP-161 is kept", base: &baseAccount,
			override:   Account{Nonce: &zeroNonce, Balance: &zeroBalance, Code: &noCode},
			wantExists: true, wantListed: 1, wantUnlisted: 2, wantCode: []byte{},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			base := &overrideTestBase{account: tt.base, storage: baseStorage, code: []byte{0xfe}}
			r, err := NewOverrideReader(base, &StateOverrides{addr: tt.override}, &chain.Rules{IsSpuriousDragon: tt.eip161})
			require.NoError(t, err)

			exists, err := r.HasAccount(addr.Value())
			require.NoError(t, err)
			require.Equal(t, tt.wantExists, exists)
			account, err := r.ReadAccountData(addr)
			require.NoError(t, err)
			if !tt.wantExists {
				require.Nil(t, account)
			} else {
				require.Equal(t, tt.wantNonce, account.Nonce)
				require.Equal(t, tt.wantBalance, account.Balance.Uint64())
			}
			for key, want := range map[common.Hash]uint64{listed: tt.wantListed, unlisted: tt.wantUnlisted} {
				v, _, err := r.ReadAccountStorage(addr, accounts.InternKey(key))
				require.NoError(t, err)
				require.Equal(t, want, v.Uint64(), "slot %x", key)
			}
			gotCode, err := r.ReadAccountCode(addr)
			require.NoError(t, err)
			if tt.wantCode == nil {
				tt.wantCode = []byte{0xfe}
			}
			require.Equal(t, string(tt.wantCode), string(gotCode))
		})
	}

	_, err := NewOverrideReader(&overrideTestBase{}, &StateOverrides{addr: {State: &overrideSlots, StateDiff: &overrideSlots}}, &chain.Rules{})
	require.ErrorContains(t, err, "has both 'state' and 'stateDiff'")
	var rpcErr *rpc.InvalidParamsError
	require.ErrorAs(t, err, &rpcErr)
}
