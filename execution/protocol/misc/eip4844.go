// Copyright 2021 The go-ethereum Authors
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

package misc

import (
	"cmp"
	"errors"
	"fmt"
	"sync/atomic"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto/kzg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/types"
)

var (
	ErrNilBlobHashes        = errors.New("nil blob hashes array")
	ErrMaxBlobGasUsed       = errors.New("blobs/blobgas exceeds max")
	ErrMismatchBlobHashes   = errors.New("mismatch blob hashes")
	ErrInvalidVersionedHash = errors.New("invalid blob versioned hash, must start with VERSIONED_HASH_VERSION_KZG")
)

// RPC callers see this message verbatim. Forkchoice checks the wrapped error.
type excessBlobGasMismatchError struct{ have, want uint64 }

func (e excessBlobGasMismatchError) Error() string {
	return fmt.Sprintf("invalid excessBlobGas: have %d, want %d", e.have, e.want)
}

func (excessBlobGasMismatchError) Unwrap() error { return rules.ErrInvalidBlock }

var (
	blobBaseCost = uint256.NewInt(params.BlobBaseCost)
	gasPerBlob   = uint256.NewInt(params.GasPerBlob)
)

// CalcExcessBlobGas computes the child's excess blob gas from its parent, using
// the blob schedule active at the child's timestamp.
func CalcExcessBlobGas(config *chain.Config, parent *types.Header, currentHeaderTime uint64) uint64 {
	return calcExcessBlobGas(config, parent, currentHeaderTime, common.Deref(config.GetBlobConfig(currentHeaderTime)))
}

func calcExcessBlobGas(config *chain.Config, parent *types.Header, currentHeaderTime uint64, blobConfig params.BlobConfig) uint64 {
	parentExcessBlobGas := common.Deref(parent.ExcessBlobGas)
	parentBlobGasUsed := common.Deref(parent.BlobGasUsed)
	targetBlobGas := blobConfig.Target * params.GasPerBlob

	if parentExcessBlobGas+parentBlobGasUsed < targetBlobGas {
		return 0
	}
	if config.IsOsaka(currentHeaderTime) {
		// EIP-7918: Blob base fee bounded by execution cost
		// A blob base fee that overflows is far above the reserve price.
		refBlobBaseFee, overflow := blobGasPrice(config, parentExcessBlobGas, blobConfig.BaseFeeUpdateFraction)
		if !overflow && uint256.NewInt(0).Mul(blobBaseCost, parent.BaseFee).Cmp(uint256.NewInt(0).Mul(gasPerBlob, &refBlobBaseFee)) > 0 {
			return parentExcessBlobGas + parentBlobGasUsed*(blobConfig.Max-blobConfig.Target)/blobConfig.Max
		}
	}
	return parentExcessBlobGas + parentBlobGasUsed - targetBlobGas
}

// FakeExponential approximates factor * e ** (num / denom) using a taylor expansion
// as described in the EIP-4844 spec. The bool reports an overflow of the 256-bit arithmetic.
func FakeExponential(factor, denom *uint256.Int, excessBlobGas uint64) (uint256.Int, bool) {
	numerator := uint256.NewInt(excessBlobGas)
	output := uint256.NewInt(0)
	numeratorAccum := new(uint256.Int)
	if _, overflow := numeratorAccum.MulOverflow(factor, denom); overflow {
		return uint256.Int{}, true
	}
	divisor := new(uint256.Int)
	for i := 1; !numeratorAccum.IsZero(); i++ {
		if _, overflow := output.AddOverflow(output, numeratorAccum); overflow {
			return uint256.Int{}, true
		}
		if _, overflow := divisor.MulOverflow(denom, uint256.NewInt(uint64(i))); overflow {
			return uint256.Int{}, true
		}
		if _, overflow := numeratorAccum.MulDivOverflow(numeratorAccum, numerator, divisor); overflow {
			return uint256.Int{}, true
		}
	}
	return *output.Div(output, denom), false
}

// VerifyCancunHeaderFields checks the required fields and validates blob gas under the child header's schedule.
func VerifyCancunHeaderFields(config *chain.Config, parent, header *types.Header) error {
	if err := VerifyPresenceOfCancunHeaderFields(header); err != nil {
		return err
	}
	blobConfig := common.Deref(config.GetBlobConfig(header.Time))
	blobGasUsed := *header.BlobGasUsed
	if maxBlobGas := blobConfig.Max * params.GasPerBlob; blobGasUsed > maxBlobGas {
		return fmt.Errorf("%w: %w: blobGasUsed %d, max %d", rules.ErrInvalidBlock, ErrMaxBlobGasUsed, blobGasUsed, maxBlobGas)
	}
	if blobGasUsed%params.GasPerBlob != 0 {
		return fmt.Errorf("%w: blobGasUsed %d must be a multiple of %d", rules.ErrInvalidBlock, blobGasUsed, params.GasPerBlob)
	}
	if want := calcExcessBlobGas(config, parent, header.Time, blobConfig); *header.ExcessBlobGas != want {
		return excessBlobGasMismatchError{have: *header.ExcessBlobGas, want: want}
	}
	return nil
}

// VerifyPresenceOfCancunHeaderFields checks that the fields introduced in Cancun (EIP-4844, EIP-4788) are present.
func VerifyPresenceOfCancunHeaderFields(header *types.Header) error {
	if header.BlobGasUsed == nil {
		return errors.New("header is missing blobGasUsed")
	}
	if header.ExcessBlobGas == nil {
		return errors.New("header is missing excessBlobGas")
	}
	if header.ParentBeaconBlockRoot == nil {
		return errors.New("header is missing parentBeaconBlockRoot")
	}
	return nil
}

// VerifyAbsenceOfCancunHeaderFields checks that the header doesn't have any fields added in Cancun (EIP-4844, EIP-4788).
func VerifyAbsenceOfCancunHeaderFields(header *types.Header) error {
	if header.BlobGasUsed != nil {
		return fmt.Errorf("invalid blobGasUsed before fork: have %v, expected 'nil'", header.BlobGasUsed)
	}
	if header.ExcessBlobGas != nil {
		return fmt.Errorf("invalid excessBlobGas before fork: have %v, expected 'nil'", header.ExcessBlobGas)
	}
	if header.ParentBeaconBlockRoot != nil {
		return fmt.Errorf("invalid parentBeaconBlockRoot before fork: have %v, expected 'nil'", header.ParentBeaconBlockRoot)
	}
	return nil
}

func GetBlobGasPrice(config *chain.Config, excessBlobGas uint64, headerTime uint64) (uint256.Int, error) {
	price, overflow := blobGasPrice(config, excessBlobGas, config.GetBlobGasPriceUpdateFraction(headerTime))
	if overflow {
		return uint256.Int{}, fmt.Errorf("blob gas price overflow: excessBlobGas %d", excessBlobGas)
	}
	return price, nil
}

// NextBlobGasPrice returns the blob base fee of the block after header. It uses the blob parameters at header's
// timestamp, also when a fork changes them at the next block, as eth_blobBaseFee and eth_feeHistory define it.
func NextBlobGasPrice(config *chain.Config, header *types.Header) (uint256.Int, error) {
	return GetBlobGasPrice(config, CalcExcessBlobGas(config, header, header.Time), header.Time)
}

func blobGasPrice(config *chain.Config, excessBlobGas, updateFraction uint64) (uint256.Int, bool) {
	key := blobGasPriceKey{config.GetMinBlobGasPrice(), updateFraction, excessBlobGas}
	if last := lastBlobGasPrice.Load(); last != nil && last.key == key {
		return last.price, false
	}
	price, overflow := FakeExponential(uint256.NewInt(key.minPrice), uint256.NewInt(key.updateFraction), excessBlobGas)
	if !overflow {
		lastBlobGasPrice.Store(&blobGasPriceResult{key, price})
	}
	return price, overflow
}

type blobGasPriceKey struct{ minPrice, updateFraction, excessBlobGas uint64 }

type blobGasPriceResult struct {
	key   blobGasPriceKey
	price uint256.Int
}

// lastBlobGasPrice keeps the last price: every block context of one head (each eth_call
// builds one) asks for the same inputs, and FakeExponential costs a 512-bit division per term.
var lastBlobGasPrice atomic.Pointer[blobGasPriceResult]

func GetBlobGasUsed(numBlobs int) uint64 {
	return uint64(numBlobs) * params.GasPerBlob
}

// ValidatePayloadBlobs checks blob versions, the count limit and declared blob gas.
// It compares expected hashes in transaction order. A nil list skips the comparison.
// An empty, non-nil list requires zero blobs.
//
// hashErr means the lists differ and requires a null latestValidHash. blockErr
// means the block itself is invalid and can be marked bad regardless of hashErr.
func ValidatePayloadBlobs(config *chain.Config, headerTime, blobGasUsed uint64, expectedBlobHashes []common.Hash, transactions []types.Transaction) (hashErr, blockErr error) {
	return validateBlobs(config.GetMaxBlobsPerBlock(headerTime), &blobGasUsed, expectedBlobHashes, transactions)
}

// ValidateBlobHashes checks the version and count of blob hashes and compares them with
// the expected hashes in commitment order. Pass a non-nil empty slice when there are no commitments.
func ValidateBlobHashes(maxBlobsPerBlock uint64, expected, actual []common.Hash) error {
	if expected == nil {
		return ErrNilBlobHashes
	}
	v := blobHashValidator{expected: expected}
	v.add(actual)
	hashErr, blockErr := v.finish(maxBlobsPerBlock, nil)
	return cmp.Or(hashErr, blockErr)
}

func validateBlobs(maxBlobsPerBlock uint64, blobGasUsed *uint64, expectedBlobHashes []common.Hash, transactions []types.Transaction) (hashErr, blockErr error) {
	v := blobHashValidator{expected: expectedBlobHashes}
	for _, txn := range transactions {
		v.add(txn.GetBlobHashes())
	}
	return v.finish(maxBlobsPerBlock, blobGasUsed)
}

type blobHashValidator struct {
	expected []common.Hash
	count    int
	hashErr  error
	blockErr error
}

func (v *blobHashValidator) add(hashes []common.Hash) {
	for _, h := range hashes {
		if h[0] != kzg.BlobCommitmentVersionKZG {
			v.blockErr = ErrInvalidVersionedHash
		}
		if v.count < len(v.expected) && h != v.expected[v.count] {
			v.hashErr = ErrMismatchBlobHashes
		}
		v.count++
	}
}

func (v *blobHashValidator) finish(maxBlobsPerBlock uint64, blobGasUsed *uint64) (hashErr, blockErr error) {
	hashErr, blockErr = v.hashErr, v.blockErr
	if v.expected != nil && v.count != len(v.expected) {
		hashErr = ErrMismatchBlobHashes
	}
	if blockErr != nil {
		return hashErr, blockErr
	}
	if uint64(v.count) > maxBlobsPerBlock {
		log.Debug("Block exceeds blob count limit", "blobs", v.count, "maxBlobsPerBlock", maxBlobsPerBlock)
		return hashErr, ErrMaxBlobGasUsed
	}
	if want := GetBlobGasUsed(v.count); blobGasUsed != nil && *blobGasUsed != want {
		return hashErr, fmt.Errorf("blobGasUsed by execution: %d, in header: %d", want, *blobGasUsed)
	}
	return hashErr, nil
}
