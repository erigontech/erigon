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

package aura

import (
	"fmt"
	"math/big"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/abi"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/protocol/rules/aura/contracts"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func callBlockRewardAbi(contractAddr common.Address, syscall rules.SystemCall, beneficiaries []common.Address, rewardKind []rules.RewardKind) ([]common.Address, []*uint256.Int, error) {
	castedKind := make([]uint16, len(rewardKind))
	for i := range rewardKind {
		castedKind[i] = uint16(rewardKind[i])
	}
	packed, err := blockRewardAbi().Pack("reward", beneficiaries, castedKind)
	if err != nil {
		panic(err)
	}
	out, err := syscall(accounts.InternAddress(contractAddr), packed)
	if err != nil {
		return nil, nil, fmt.Errorf("block reward contract: %w", err)
	}
	if len(out) == 0 {
		return nil, nil, nil
	}
	res, err := blockRewardAbi().Unpack("reward", out)
	if err != nil {
		return nil, nil, fmt.Errorf("block reward contract: %w", err)
	}
	beneficiariesRes := res[0].([]common.Address)
	rewardsBig := res[1].([]*big.Int)
	if len(beneficiariesRes) != len(rewardsBig) {
		return nil, nil, fmt.Errorf("block reward contract: %d beneficiaries but %d rewards", len(beneficiariesRes), len(rewardsBig))
	}
	rewardsU256 := make([]*uint256.Int, len(rewardsBig))
	for i := range rewardsBig {
		var overflow bool
		rewardsU256[i], overflow = uint256.FromBig(rewardsBig[i])
		if overflow {
			panic("Overflow in callBlockRewardAbi")
		}
	}
	return beneficiariesRes, rewardsU256, nil
}

func callBlockGasLimitAbi(contractAddr common.Address, syscall rules.SystemCall) (*uint256.Int, error) {
	packed, err := blockGasLimitAbi().Pack("blockGasLimit")
	if err != nil {
		panic(err)
	}
	out, err := syscall(accounts.InternAddress(contractAddr), packed)
	if err != nil {
		return nil, fmt.Errorf("block gas limit contract: %w", err)
	}
	if len(out) == 0 {
		return uint256.NewInt(0), nil
	}
	res, err := blockGasLimitAbi().Unpack("blockGasLimit", out)
	if err != nil {
		return nil, fmt.Errorf("block gas limit contract: %w", err)
	}

	val, overflow := uint256.FromBig(res[0].(*big.Int))
	if overflow {
		panic("Overflow casting bigInt value to uint256")
	}
	return val, nil
}

func blockGasLimitAbi() abi.ABI { return contracts.BlockGasLimitABI }
func blockRewardAbi() abi.ABI   { return contracts.BlockRewardABI }
func certifierAbi() abi.ABI     { return contracts.CertifierABI }
func registrarAbi() abi.ABI     { return contracts.RegistrarABI }
func withdrawalAbi() abi.ABI    { return contracts.WithdrawalABI }

var serviceTransactionCheckerHashedKey = crypto.Keccak256Hash([]byte("service_transaction_checker"))

func getCertifier(registrar common.Address, syscall rules.SystemCall) *common.Address {
	packed, err := registrarAbi().Pack("getAddress", serviceTransactionCheckerHashedKey, "A")
	if err != nil {
		panic(err)
	}
	out, err := syscall(accounts.InternAddress(registrar), packed)
	if err != nil {
		// Failing closed (no certifier) lets the caller treat the txn as non-service rather than crash the RPC handler.
		log.Warn("[aura] failed to call registrar for certifier address", "registrar", registrar, "err", err)
		return nil
	}
	if len(out) == 0 {
		return nil
	}
	res, err := registrarAbi().Unpack("getAddress", out)
	if err != nil {
		log.Warn("[aura] failed to unpack registrar getAddress response", "registrar", registrar, "err", err)
		return nil
	}
	certifier := res[0].(common.Address)
	return &certifier
}
