// Copyright 2014 The go-ethereum Authors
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

package mdgas

import (
	"bytes"

	"github.com/erigontech/erigon/common/math"
	"github.com/erigontech/erigon/execution/protocol/params"
)

type IntrinsicGasCalcArgs struct {
	Data               []byte
	DataNonZeroLen     uint64
	AuthorizationsLen  uint64
	AccessListLen      uint64
	StorageKeysLen     uint64
	IsContractCreation bool
	IsSelfTransfer     bool
	HasValue           bool
	IsEIP2             bool
	IsEIP2028          bool
	IsEIP3860          bool
	IsEIP7623          bool
	IsEIP7976          bool
	IsEIP7981          bool
	IsEIP2780          bool
}

type IntrinsicGasCalcResult struct {
	ExecutionGas uint64
	FloorGasCost uint64
}

// RequiredGas is the minimum gas limit for the intrinsic gas check. The gas
// floor can raise this minimum above the execution cost charged up front.
func (r IntrinsicGasCalcResult) RequiredGas() uint64 {
	return max(r.ExecutionGas, r.FloorGasCost)
}

func (r IntrinsicGasCalcResult) ExceedsGasLimit(gasLimit uint64) bool {
	return r.RequiredGas() > gasLimit
}

// ExceedsExecutionGasCap reports whether the intrinsic execution cost or the gas
// floor exceeds Amsterdam's execution gas cap. EIP-8037 reserves gas above
// that cap for state operations.
func (r IntrinsicGasCalcResult) ExceedsExecutionGasCap(isAmsterdam bool) bool {
	return isAmsterdam && r.ExceedsGasLimit(params.MaxTxnGasLimit)
}

type FrameIntrinsicGasCalcArgs struct {
	FramesLen         uint64
	EncodedFramesLen  uint64 // Sum of the RLP-encoded frame lengths, excluding the enclosing list prefix.
	SignatureBytes    uint64 // Proof bytes of proof frames targeting a protocol verifier, priced at the signature floor.
	ValueTransfersLen uint64
	DataLen           uint64
	DataNonZeroLen    uint64
	IntrinsicGas      uint64 // Frame intrinsic base; 0 defaults to params.FrameIntrinsicGas (devnet-1). The tree hash sets the lower devnet-2 value.
}

// CalcFrameIntrinsicGas charges transaction overhead before any frame executes.
func CalcFrameIntrinsicGas(args FrameIntrinsicGasCalcArgs) IntrinsicGasCalcResult {
	const floorGasPerByte = params.TxTotalCostFloorPerTokenEIP7976 * params.TxStandardTokensPerByte
	intrinsic := args.IntrinsicGas
	if intrinsic == 0 {
		intrinsic = params.FrameIntrinsicGas
	}
	base := intrinsic + params.FrameOverheadGas*args.FramesLen
	base += args.ValueTransfersLen * params.TxValueCostEIP2780
	dataGas := (args.DataLen-args.DataNonZeroLen)*params.TxDataZeroGas + args.DataNonZeroLen*params.TxDataNonZeroGasEIP2028
	floor := intrinsic + floorGasPerByte*(args.EncodedFramesLen-args.SignatureBytes) + params.SignatureFloorGasPerByte*args.SignatureBytes
	return IntrinsicGasCalcResult{
		ExecutionGas: base + dataGas,
		FloorGasCost: floor,
	}
}

// CountNonZeroBytes returns the number of non-zero bytes in data.
func CountNonZeroBytes(data []byte) int {
	return len(data) - bytes.Count(data, zeroByte)
}

var zeroByte = []byte{0}

// IntrinsicGas computes the 'intrinsic gas' for a message with the given data.
// It counts the non-zero bytes in args.Data and then calls CalcIntrinsicGas.
func IntrinsicGas(args IntrinsicGasCalcArgs) (IntrinsicGasCalcResult, bool) {
	args.DataNonZeroLen = uint64(CountNonZeroBytes(args.Data))
	return CalcIntrinsicGas(args)
}

// CalcIntrinsicGas computes the 'intrinsic gas' for a message with the given data.
// Unlike IntrinsicGas, it expects args.DataNonZeroLen to be pre-computed by the caller.
func CalcIntrinsicGas(args IntrinsicGasCalcArgs) (IntrinsicGasCalcResult, bool) {
	var result IntrinsicGasCalcResult
	dataLen := uint64(len(args.Data))
	// Set the starting gas for the raw transaction
	switch {
	case args.IsEIP2780:
		result.ExecutionGas = params.TxBaseEIP2780
		if args.IsContractCreation {
			result.ExecutionGas += params.CreateAccessEIP2780
		} else if !args.IsSelfTransfer {
			result.ExecutionGas += params.ColdAccountAccessEIP2780
			if args.HasValue {
				result.ExecutionGas += params.TxValueCostEIP2780
			}
		}
	case args.IsContractCreation && args.IsEIP2:
		result.ExecutionGas = params.TxGasContractCreation
	default:
		result.ExecutionGas = params.TxGas
	}
	if args.IsEIP2780 {
		result.FloorGasCost = result.ExecutionGas
	} else {
		result.FloorGasCost = params.TxGas
	}
	nz := args.DataNonZeroLen
	// Bump the required gas by the amount of transactional data
	if dataLen > 0 {
		// Zero and non-zero bytes are priced differently
		// Make sure we don't exceed uint64 for all data combinations
		nonZeroGas := params.TxDataNonZeroGasFrontier
		if args.IsEIP2028 {
			nonZeroGas = params.TxDataNonZeroGasEIP2028
		}

		product, overflow := math.SafeMul(nz, nonZeroGas)
		if overflow {
			return IntrinsicGasCalcResult{}, true
		}
		result.ExecutionGas, overflow = math.SafeAdd(result.ExecutionGas, product)
		if overflow {
			return IntrinsicGasCalcResult{}, true
		}

		z := dataLen - nz

		product, overflow = math.SafeMul(z, params.TxDataZeroGas)
		if overflow {
			return IntrinsicGasCalcResult{}, true
		}
		result.ExecutionGas, overflow = math.SafeAdd(result.ExecutionGas, product)
		if overflow {
			return IntrinsicGasCalcResult{}, true
		}

		if args.IsContractCreation && args.IsEIP3860 {
			numWords := toWordSize(dataLen)
			product, overflow = math.SafeMul(numWords, params.InitCodeWordGas)
			if overflow {
				return IntrinsicGasCalcResult{}, true
			}
			result.ExecutionGas, overflow = math.SafeAdd(result.ExecutionGas, product)
			if overflow {
				return IntrinsicGasCalcResult{}, true
			}
		}
	}
	if args.AccessListLen > 0 {
		var addressGas, storageKeyGas uint64
		if args.IsEIP2780 {
			addressGas = params.TxAccessListAddressGasEIP8038
			storageKeyGas = params.TxAccessListStorageKeyGasEIP8038
		} else {
			addressGas = params.TxAccessListAddressGas
			storageKeyGas = params.TxAccessListStorageKeyGas
		}
		product, overflow := math.SafeMul(args.AccessListLen, addressGas)
		if overflow {
			return IntrinsicGasCalcResult{}, true
		}
		result.ExecutionGas, overflow = math.SafeAdd(result.ExecutionGas, product)
		if overflow {
			return IntrinsicGasCalcResult{}, true
		}

		product, overflow = math.SafeMul(args.StorageKeysLen, storageKeyGas)
		if overflow {
			return IntrinsicGasCalcResult{}, true
		}
		result.ExecutionGas, overflow = math.SafeAdd(result.ExecutionGas, product)
		if overflow {
			return IntrinsicGasCalcResult{}, true
		}
	}

	// Floor data gas cost.
	//
	// Three EIPs layer here — each covers an independent contribution, and they
	// can be combined (EIP-7976 + EIP-7981 both activate at Glamsterdam):
	//   - EIP-7623 (Prague): legacy calldata floor using zero/non-zero byte
	//     tokens (zero_bytes + 4*nonzero_bytes) at 10 gas/token.
	//   - EIP-7976 (Glamsterdam): supersedes the EIP-7623 calldata formula —
	//     every byte of calldata counts as 4 tokens regardless of value, priced
	//     at 16 gas/token.
	//   - EIP-7981 (Glamsterdam): extends floor coverage to access-list data
	//     (addresses + storage keys) on top of the calldata floor, using the
	//     same 4 tokens-per-byte / 16 gas-per-token rate. Also charges the
	//     access-list data cost at floor rate in the execution intrinsic gas path
	//     so access lists cannot be used to bypass calldata floor pricing.
	//
	// Compute calldata floor tokens (EIP-7623 or EIP-7976) independently from
	// access-list floor tokens (EIP-7981), then combine at the appropriate cost
	// per token so both EIPs are exercised when both are active.
	var (
		calldataFloorTokens   uint64
		accessListFloorTokens uint64
		costPerToken          uint64
	)
	// EIP-7976 and EIP-7981 share the same per-token rate (16 gas/token), and
	// EIP-7981 spec requires EIP-7976 as a precondition. Selecting the rate on
	// either flag keeps the access-list floor surcharge (charged at floor rate
	// in ExecutionGas) consistent with the FloorGasCost rate.
	if args.IsEIP7976 || args.IsEIP7981 {
		costPerToken = params.TxTotalCostFloorPerTokenEIP7976
	} else {
		costPerToken = params.TxTotalCostFloorPerToken
	}
	if args.IsEIP7623 && dataLen > 0 {
		if args.IsEIP7976 {
			var overflow bool
			calldataFloorTokens, overflow = math.SafeMul(dataLen, params.TxStandardTokensPerByte)
			if overflow {
				return IntrinsicGasCalcResult{}, true
			}
		} else {
			nzTokens, overflow := math.SafeMul(3, nz)
			if overflow {
				return IntrinsicGasCalcResult{}, true
			}
			calldataFloorTokens, overflow = math.SafeAdd(dataLen, nzTokens)
			if overflow {
				return IntrinsicGasCalcResult{}, true
			}
		}
	}
	if args.IsEIP7981 {
		accessListBytes, overflow := math.SafeMul(args.AccessListLen, params.TxAccessListAddressBytes)
		if overflow {
			return IntrinsicGasCalcResult{}, true
		}
		storageKeyBytes, overflow := math.SafeMul(args.StorageKeysLen, params.TxAccessListStorageKeyBytes)
		if overflow {
			return IntrinsicGasCalcResult{}, true
		}
		accessListBytes, overflow = math.SafeAdd(accessListBytes, storageKeyBytes)
		if overflow {
			return IntrinsicGasCalcResult{}, true
		}
		accessListFloorTokens, overflow = math.SafeMul(accessListBytes, params.TxStandardTokensPerByte)
		if overflow {
			return IntrinsicGasCalcResult{}, true
		}

		// Always charge the access list data cost in the standard intrinsic gas
		// path so access list data is charged at floor rate regardless of
		// execution level.
		if accessListFloorTokens > 0 {
			accessListDataGas, overflow := math.SafeMul(accessListFloorTokens, costPerToken)
			if overflow {
				return IntrinsicGasCalcResult{}, true
			}
			result.ExecutionGas, overflow = math.SafeAdd(result.ExecutionGas, accessListDataGas)
			if overflow {
				return IntrinsicGasCalcResult{}, true
			}
		}
	}
	totalFloorTokens, overflow := math.SafeAdd(calldataFloorTokens, accessListFloorTokens)
	if overflow {
		return IntrinsicGasCalcResult{}, true
	}
	if totalFloorTokens > 0 {
		dataGas, overflow := math.SafeMul(totalFloorTokens, costPerToken)
		if overflow {
			return IntrinsicGasCalcResult{}, true
		}
		result.FloorGasCost, overflow = math.SafeAdd(result.FloorGasCost, dataGas)
		if overflow {
			return IntrinsicGasCalcResult{}, true
		}
	}

	// Add the cost of authorizations
	var perAuthCost uint64
	if args.IsEIP2780 {
		perAuthCost = params.ExecutionPerAuthBaseCostEIP8038
	} else {
		perAuthCost = params.PerEmptyAccountCost
	}
	authCost, overflow := math.SafeMul(args.AuthorizationsLen, perAuthCost)
	if overflow {
		return IntrinsicGasCalcResult{}, true
	}
	result.ExecutionGas, overflow = math.SafeAdd(result.ExecutionGas, authCost)
	if overflow {
		return IntrinsicGasCalcResult{}, true
	}

	return result, false
}

// MinTxGas is the least intrinsic gas of any transaction: the cost of a
// zero-value self-transfer.
func MinTxGas(isEIP2780 bool) uint64 {
	if isEIP2780 {
		return params.TxBaseEIP2780
	}
	return params.TxGas
}

// MinTxBlockGas is a lower bound on block gas per transaction: MinTxGas less
// the largest refund. Since Prague the EIP-7623 floor is not refundable, and
// since Amsterdam block gas does not count refunds (EIP-7778).
func MinTxBlockGas(isLondon, isPrague, isAmsterdam bool) uint64 {
	minTxGas := MinTxGas(isAmsterdam)
	switch {
	case isPrague || isAmsterdam:
		return minTxGas
	case isLondon:
		return minTxGas - minTxGas/params.RefundQuotientEIP3529
	default:
		return minTxGas - minTxGas/params.RefundQuotient
	}
}

// toWordSize returns the ceiled word size required for memory expansion.
func toWordSize(size uint64) uint64 {
	if size > math.MaxUint64-31 {
		return math.MaxUint64/32 + 1
	}
	return (size + 31) / 32
}
