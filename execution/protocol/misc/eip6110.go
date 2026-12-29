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

package misc

import (
	"errors"
	"fmt"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/abi"
	"github.com/erigontech/erigon/execution/types"
)

const (
	BLSPubKeyLen             = 48
	WithdrawalCredentialsLen = 32 // withdrawalCredentials size
	BLSSigLen                = 96 // signature size
	DepositLogLen            = 576
	depositRequestDataLen    = BLSPubKeyLen + WithdrawalCredentialsLen + 8 + BLSSigLen + 8
)

var depositTopic = common.HexToHash("0x649bbc62d0e31342afea4e5cd82d4049e7e1ee912fc0889aa790803be39038c5")

var (
	// DepositABI is an ABI instance of beacon chain deposit events.
	DepositABI   = abi.ABI{Events: map[string]abi.Event{"DepositEvent": depositEvent}}
	bytesT, _    = abi.NewType("bytes", "", nil)
	depositEvent = abi.NewEvent(
		"DepositEvent", "DepositEvent", false, abi.Arguments{
			{Name: "pubkey", Type: bytesT, Indexed: false},
			{Name: "withdrawal_credentials", Type: bytesT, Indexed: false},
			{Name: "amount", Type: bytesT, Indexed: false},
			{Name: "signature", Type: bytesT, Indexed: false},
			{Name: "index", Type: bytesT, Indexed: false},
		},
	)
)

// field type overrides for abi upacking
type depositUnpacking struct {
	Pubkey                []byte
	WithdrawalCredentials []byte
	Amount                []byte
	Signature             []byte
	Index                 []byte
}

var ErrInvalidDepositLog = errors.New("invalid deposit log: unsupported data layout")

func validateDepositLog(data []byte) error {
	if len(data) != DepositLogLen {
		return ErrInvalidDepositLog
	}
	pubkeyOffset := uint256.NewInt(0).SetBytes(data[0:32])
	withdrawalCredentialsOffset := uint256.NewInt(0).SetBytes(data[32:64])
	amountOffset := uint256.NewInt(0).SetBytes(data[64:96])
	signatureOffset := uint256.NewInt(0).SetBytes(data[96:128])
	indexOffset := uint256.NewInt(0).SetBytes(data[128:160])

	if pubkeyOffset.CmpUint64(160) != 0 ||
		withdrawalCredentialsOffset.CmpUint64(256) != 0 ||
		amountOffset.CmpUint64(320) != 0 ||
		signatureOffset.CmpUint64(384) != 0 ||
		indexOffset.CmpUint64(512) != 0 {
		return ErrInvalidDepositLog
	}

	pubkeySize := uint256.NewInt(0).SetBytes(data[160:192])
	withdrawalCredentialsSize := uint256.NewInt(0).SetBytes(data[256:288])
	amountSize := uint256.NewInt(0).SetBytes(data[320:352])
	signatureSize := uint256.NewInt(0).SetBytes(data[384:416])
	indexSize := uint256.NewInt(0).SetBytes(data[512:544])

	if pubkeySize.CmpUint64(BLSPubKeyLen) != 0 ||
		withdrawalCredentialsSize.CmpUint64(WithdrawalCredentialsLen) != 0 ||
		amountSize.CmpUint64(8) != 0 ||
		signatureSize.CmpUint64(BLSSigLen) != 0 ||
		indexSize.CmpUint64(8) != 0 {
		return ErrInvalidDepositLog
	}
	return nil
}

// unpackDepositLog unpacks a serialized DepositEvent.
func unpackDepositLog(data []byte) (*depositUnpacking, error) {
	var du depositUnpacking
	if err := validateDepositLog(data); err != nil {
		return nil, err
	}
	if err := DepositABI.UnpackIntoInterface(&du, "DepositEvent", data); err != nil {
		return nil, err
	}
	return &du, nil
}

// ParseDepositLogs extracts the EIP-6110 deposit values from logs emitted by
// BeaconDepositContract and returns a FlatRequest object ptr
func ParseDepositLogs(logs []*types.Log, depositContractAddress common.Address) (*types.FlatRequest, error) {
	return ParseDepositReceipts(types.Receipts{{Logs: logs}}, depositContractAddress)
}

func ParseDepositReceipts(receipts types.Receipts, depositContractAddress common.Address) (*types.FlatRequest, error) {
	if depositContractAddress == (common.Address{}) {
		log.Warn("Error in ParseDepositLogs - depositContractAddress is 0x0")
	}
	var deposits []*depositUnpacking
	for _, receipt := range receipts {
		for _, l := range receipt.Logs {
			if l.Address != depositContractAddress || len(l.Topics) == 0 || l.Topics[0] != depositTopic {
				continue
			}
			d, err := unpackDepositLog(l.Data)
			if err != nil {
				return nil, fmt.Errorf("unable to parse deposit data: %w", err)
			}
			deposits = append(deposits, d)
		}
	}
	if len(deposits) == 0 {
		return nil, nil
	}
	reqData := make([]byte, 0, len(deposits)*depositRequestDataLen)
	for _, d := range deposits {
		reqData = append(reqData, d.Pubkey...)
		reqData = append(reqData, d.WithdrawalCredentials...)
		reqData = append(reqData, d.Amount...)
		reqData = append(reqData, d.Signature...)
		reqData = append(reqData, d.Index...)
	}
	return &types.FlatRequest{Type: types.DepositRequestType, RequestData: reqData}, nil
}
