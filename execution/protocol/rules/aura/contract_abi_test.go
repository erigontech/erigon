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

package aura

import (
	"errors"
	"fmt"
	"math/big"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// Regression test for #21066: getCertifier must fail closed (return nil)
// instead of panicking when the EVM syscall into the registrar returns an
// error or unexpected bytes. Prior to the fix this crashed the eth_call RPC
// handler on Gnosis with "invalid opcode: SHR" propagating up as a panic.
func TestGetCertifierFailsClosed(t *testing.T) {
	registrar := common.HexToAddress("0x6B53721D4f2Fb9514B85f5C49b197D857e36Cf03")

	tests := []struct {
		name    string
		syscall rules.SystemCall
	}{
		{
			name: "syscall returns error",
			syscall: func(_ accounts.Address, _ []byte) ([]byte, error) {
				return nil, errors.New("invalid opcode: SHR")
			},
		},
		{
			name: "syscall returns malformed bytes (unpack fails)",
			syscall: func(_ accounts.Address, _ []byte) ([]byte, error) {
				return []byte{0xde, 0xad, 0xbe, 0xef}, nil
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.NotPanics(t, func() {
				got := getCertifier(registrar, tc.syscall)
				assert.Nil(t, got, "expected nil certifier on syscall/unpack failure")
			})
		})
	}
}

func TestIsServiceTransactionSyscallDoesNotHoldCertifierLock(t *testing.T) {
	certifier := common.HexToAddress("0x5000000000000000000000000000000000000001")
	c := &AuRa{}
	c.certifier.Store(&certifier)
	certified := common.LeftPadBytes([]byte{1}, 32)
	inner := make(chan bool, 1)
	outer := func(_ accounts.Address, _ []byte) ([]byte, error) {
		go func() {
			inner <- c.IsServiceTransaction(accounts.InternAddress(common.Address{2}), func(_ accounts.Address, _ []byte) ([]byte, error) { return certified, nil })
		}()
		select {
		case <-inner:
		case <-time.After(5 * time.Second):
			return nil, errors.New("a certifier syscall waiting on another service tx check deadlocked")
		}
		return certified, nil
	}
	assert.True(t, c.IsServiceTransaction(accounts.InternAddress(common.Address{1}), outer))
}

// A failing call to the block reward, block gas limit or validator set contract returns an error rather than panic.
func TestSystemContractCallErrors(t *testing.T) {
	contract := common.Address{0xaa}
	reverted := errors.New("execution reverted")
	header := &types.Header{Number: *uint256.NewInt(2)}
	setProof, err := rlp.EncodeToBytes(&FirstValidatorSetProof{ContractAddress: contract, Header: header})
	require.NoError(t, err)
	validators := newValidatorSetFromJson(&chain.ValidatorSetJson{Multi: map[uint64]*chain.ValidatorSetJson{
		0: {List: []common.Address{{1}}},
		2: {SafeContract: &contract},
	}}, nil)
	calls := []struct {
		name string
		call func(rules.SystemCall) error
	}{
		{"block reward", func(syscall rules.SystemCall) error {
			c := &AuRa{cfg: AuthorityRoundParams{BlockRewardContractTransitions: BlockRewardContractList{{blockNum: 1, address: contract}}}}
			_, err := c.CalculateRewards(nil, header, nil, syscall)
			return err
		}},
		{"block gas limit", func(syscall rules.SystemCall) error {
			c := &AuRa{cfg: AuthorityRoundParams{BlockGasLimitContractTransitions: map[uint64]common.Address{0: contract}}}
			_, err := c.GetBlockGasLimitFromContract(nil, syscall)
			return err
		}},
		{"validator set", func(syscall rules.SystemCall) error {
			_, _, err := validators.epochSet(false, 2, setProof, syscall)
			return err
		}},
	}
	for _, c := range calls {
		t.Run(c.name+"/call fails", func(t *testing.T) {
			err := c.call(func(accounts.Address, []byte) ([]byte, error) { return nil, reverted })
			require.ErrorIs(t, err, reverted)
		})
		t.Run(c.name+"/output does not decode", func(t *testing.T) {
			err := c.call(func(accounts.Address, []byte) ([]byte, error) { return []byte{1}, nil })
			require.ErrorContains(t, err, "contract: abi: ")
		})
	}
	for _, n := range [][2]int{{1, 2}, {2, 1}} {
		t.Run(fmt.Sprintf("block reward/%d beneficiaries and %d rewards", n[0], n[1]), func(t *testing.T) {
			rewards := make([]*big.Int, n[1])
			for i := range rewards {
				rewards[i] = big.NewInt(1)
			}
			out, err := blockRewardAbi().Methods["reward"].Outputs.Pack(make([]common.Address, n[0]), rewards)
			require.NoError(t, err)
			err = calls[0].call(func(accounts.Address, []byte) ([]byte, error) { return out, nil })
			require.ErrorContains(t, err, fmt.Sprintf("block reward contract: %d beneficiaries but %d rewards", n[0], n[1]))
		})
	}
}
