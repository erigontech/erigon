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

package types

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"sync/atomic"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	libmath "github.com/erigontech/erigon/common/math"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types/accounts"
)

const (
	FrameDefault = iota
	FrameVerify
	FrameSender
	FrameAssert
	FrameProof
)

const (
	FrameApprovePayment   = 1
	FrameApproveExecution = 2
	FrameApproveBoth      = 3
	FrameAtomicBatch      = 4
	FrameProofCommit      = 8
	FrameMaxCount         = 64
	FrameMaxNonceKeys     = 16
)

var FrameExpiryVerifier = common.HexToAddress("0x81413f0cF12e9b6a49B1D0439E081c577D57FfFf")

var FrameNonceManager = common.HexToAddress("0x8250968C12e01A19d6F667b9B2F3b3A4d0e51cB7")

var FrameRecentRootVerifier = common.HexToAddress("0x8272D9679689Ea2f307140CdF9002D27dC00Ffff")

// Frame is a call with its own caller mode, approval scope and gas budgets.
// A nil target denotes the transaction sender; creation happens inside a frame call.
type Frame struct {
	Mode   uint8
	Flags  uint8
	Target *common.Address `rlp:"nil"`
	Limits mdgas.MdGas
	Value  uint256.Int
	Data   []byte
}

type FrameFees struct {
	MaxFee uint256.Int
	TipCap uint256.Int
}

type FrameFeeBudget struct {
	MaxCost  uint256.Int
	BlobCost uint256.Int
	GasPrice uint256.Int
}

var ErrFrameFeeBudget = errors.New("frame fee budget below base fees")

// ExecutionFeeCap uses the combined execution and state gas limit to price the
// budget left after paying for blobs.
func (fees *FrameFees) ExecutionFeeCap(gasLimit, blobGas uint64, blobBaseFee *uint256.Int) *uint256.Int {
	var blobCost uint256.Int
	if _, overflow := blobCost.MulOverflow(uint256.NewInt(blobGas), blobBaseFee); overflow || blobCost.Gt(&fees.MaxFee) {
		return new(uint256.Int)
	}
	return new(uint256.Int).Div(new(uint256.Int).Sub(&fees.MaxFee, &blobCost), uint256.NewInt(gasLimit))
}

// RequiredCost returns the total base-fee charge at the declared gas limit and
// the portion spent on blobs. MaxFee must cover the total.
func (fees *FrameFees) RequiredCost(gasLimit, blobGas uint64, baseFee, blobBaseFee *uint256.Int) (required, blobCost uint256.Int, err error) {
	if _, overflow := blobCost.MulOverflow(uint256.NewInt(blobGas), blobBaseFee); overflow {
		return required, blobCost, ErrFrameFeeBudget
	}
	if _, overflow := required.MulOverflow(uint256.NewInt(gasLimit), baseFee); overflow {
		return required, blobCost, ErrFrameFeeBudget
	}
	if _, overflow := required.AddOverflow(&required, &blobCost); overflow || required.Gt(&fees.MaxFee) {
		return required, blobCost, ErrFrameFeeBudget
	}
	return required, blobCost, nil
}

// Budget reserves base fees and as much of the priority fee as MaxFee permits.
// GASPRICE rounds the reserved priority fee down; settlement uses the remaining
// budget directly rather than multiplying that rounded price by gas used.
func (fees *FrameFees) Budget(gasLimit, blobGas uint64, baseFee, blobBaseFee *uint256.Int) (budget FrameFeeBudget, err error) {
	var required uint256.Int
	required, budget.BlobCost, err = fees.RequiredCost(gasLimit, blobGas, baseFee, blobBaseFee)
	if err != nil {
		return budget, err
	}
	available := new(uint256.Int).Sub(&fees.MaxFee, &required)
	priority := framePriorityCost(gasLimit, &fees.TipCap, available)
	budget.MaxCost.Add(&required, &priority)
	budget.GasPrice.Div(&priority, uint256.NewInt(gasLimit))
	budget.GasPrice.Add(&budget.GasPrice, baseFee)
	return budget, nil
}

// Settle returns the fee for the gas actually charged and the proposer's share,
// both in wei. The blob fee is accounted for separately in BlobCost.
func (budget *FrameFeeBudget) Settle(gasUsed uint64, baseFee, tipCap *uint256.Int) (gasFee, tip uint256.Int) {
	gasFee.Mul(uint256.NewInt(gasUsed), baseFee)
	var available uint256.Int
	available.Sub(&budget.MaxCost, &budget.BlobCost).Sub(&available, &gasFee)
	tip = framePriorityCost(gasUsed, tipCap, &available)
	gasFee.Add(&gasFee, &tip)
	return gasFee, tip
}

func framePriorityCost(gas uint64, tipCap, available *uint256.Int) uint256.Int {
	var priority uint256.Int
	if _, overflow := priority.MulOverflow(tipCap, uint256.NewInt(gas)); overflow || priority.Gt(available) {
		return *available
	}
	return priority
}

// FrameTransaction carries an explicit sender and a sequence of calls that
// authorize execution, select a payer and perform the requested work.
// Its format combines EIP-8141 frames with EIP-8250 nonce keys:
// https://eips.ethereum.org/EIPS/eip-8141 and https://eips.ethereum.org/EIPS/eip-8250.
type FrameTransaction struct {
	TransactionMisc     `rlp:"-"`
	ChainID             uint256.Int
	NonceKeys           []uint256.Int
	Nonce               uint64
	SenderAddress       common.Address
	Frames              []Frame
	Fees                FrameFees
	BlobVersionedHashes []common.Hash
	verifiedProofs      atomic.Pointer[common.Hash] `rlp:"-"`
}

type frameTransactionRLP FrameTransaction

func (frame *Frame) ResolvedTarget(sender common.Address) common.Address {
	if frame.Target == nil {
		return sender
	}
	return *frame.Target
}

// VERIFY permits APPROVE in static execution. ASSERT and PROOF also forbid APPROVE.
func (frame *Frame) IsStatic() bool {
	return frame.Mode == FrameVerify || frame.Mode == FrameAssert || frame.Mode == FrameProof
}

func (frame *Frame) IsExpiryVerifier() bool {
	return frame.Mode == FrameVerify && frame.Target != nil && *frame.Target == FrameExpiryVerifier
}

func (frame *Frame) IsRecentRootVerifier() bool {
	return frame.Mode == FrameVerify && frame.Flags == 0 && frame.Target != nil && *frame.Target == FrameRecentRootVerifier
}

// ExpiryFrame returns the optional expiry verifier at the start of the validation prefix.
func (tx *FrameTransaction) ExpiryFrame() *Frame {
	for i := range tx.Frames {
		f := &tx.Frames[i]
		if f.IsExpiryVerifier() {
			return f
		}
		if f.Mode != FrameProof {
			break
		}
	}
	return nil
}

// Validate checks structure, gas limits and native proofs without reading state.
// Authorization, nonce consumption and payment are checked during frame execution.
func (tx *FrameTransaction) Validate() error {
	if err := tx.validateNonceKeys(); err != nil {
		return err
	}
	if len(tx.Frames) == 0 || len(tx.Frames) > FrameMaxCount {
		return errors.New("invalid frame count")
	}
	if len(tx.BlobVersionedHashes) > params.MaxBlobsPerTxn {
		return errors.New("too many frame transaction blobs")
	}
	for _, hash := range tx.BlobVersionedHashes {
		if hash[0] != 1 {
			return errors.New("invalid blob versioned hash")
		}
	}
	var expirySeen bool
	for i := range tx.Frames {
		frame := &tx.Frames[i]
		if !validFrameFlags(frame.Mode, frame.Flags) {
			return fmt.Errorf("invalid frame %d mode or flags", i)
		}
		if frame.Mode == FrameProof {
			if i > 0 && tx.Frames[i-1].Mode != FrameProof {
				return fmt.Errorf("invalid frame %d mode or flags: PROOF frames must precede all other modes", i)
			}
			if frame.Limits.State != 0 || len(frame.Data) < 64 || common.Hash(frame.Data[:32]) == (common.Hash{}) {
				return fmt.Errorf("invalid frame %d mode or flags: PROOF requires a nonzero key, a message field and zero state gas", i)
			}
			if frame.Flags&FrameProofCommit != 0 && common.Hash(frame.Data[32:64]) == (common.Hash{}) {
				return fmt.Errorf("invalid frame %d mode or flags: a committed proof requires an explicit message", i)
			}
		}
		if i > 0 && tx.Frames[i-1].Mode == FrameAssert && frame.Mode != FrameAssert {
			return fmt.Errorf("invalid frame %d mode or flags: ASSERT frames must form a trailing suffix", i)
		}
		if frame.Mode != FrameSender && !frame.Value.IsZero() {
			return fmt.Errorf("frame %d value requires sender mode", i)
		}
		if frame.Flags&FrameApproveExecution != 0 && frame.ResolvedTarget(tx.SenderAddress) != tx.SenderAddress {
			return fmt.Errorf("frame %d execution approval requires sender target", i)
		}
		atomic := frame.Flags&FrameAtomicBatch != 0
		if atomic && (frame.IsStatic() || i+1 == len(tx.Frames) || tx.Frames[i+1].IsStatic()) {
			return fmt.Errorf("invalid atomic batch at frame %d", i)
		}
		if (atomic || i > 0 && tx.Frames[i-1].Flags&FrameAtomicBatch != 0) && frame.Flags&FrameApproveBoth != 0 {
			return fmt.Errorf("approval in atomic batch at frame %d", i)
		}
		if frame.IsExpiryVerifier() {
			if expirySeen || frame.Flags != 0 || frame.Limits.State != 0 || len(frame.Data) != 8 {
				return errors.New("invalid expiry verifier frame")
			}
			expirySeen = true
		}
	}
	_, _, limits, err := tx.GasLimits()
	if err != nil {
		return err
	}
	if limits.Execution > params.MaxTxnGasLimit {
		return errors.New("frame transaction exceeds execution gas cap")
	}
	return tx.validateProtocolProofs()
}

func (tx *FrameTransaction) Type() byte { return FrameTxType }

func (tx *FrameTransaction) GetChainID() *uint256.Int { return &tx.ChainID }

func (tx *FrameTransaction) GetNonce() uint64 { return tx.Nonce }

func (tx *FrameTransaction) GetTipCap() *uint256.Int { return &tx.Fees.TipCap }

func (tx *FrameTransaction) GetFeeCap() *uint256.Int {
	return tx.ExecutionFeeCap(new(uint256.Int))
}

// ExecutionFeeCap converts the total fee budget to a per-gas bound after blobs.
func (tx *FrameTransaction) ExecutionFeeCap(blobBaseFee *uint256.Int) *uint256.Int {
	return tx.Fees.ExecutionFeeCap(tx.GetGasLimit(), tx.GetBlobGas(), blobBaseFee)
}

func (tx *FrameTransaction) GetEffectiveGasTip(baseFee *uint256.Int) uint256.Int {
	return CalcEffectiveGasTip(baseFee, tx.GetTipCap, tx.GetFeeCap)
}

func (tx *FrameTransaction) GetBlobHashes() []common.Hash {
	if len(tx.BlobVersionedHashes) == 0 {
		return nil
	}
	return tx.BlobVersionedHashes
}

func (tx *FrameTransaction) GetBlobGas() uint64 {
	return uint64(len(tx.BlobVersionedHashes)) * params.GasPerBlob
}

func (tx *FrameTransaction) GetGasLimit() uint64 {
	_, _, limits, err := tx.GasLimits()
	if err != nil {
		// The interface cannot return an error. Saturate so invalid limits
		// cannot wrap to a small value and pass gas-cap checks.
		return math.MaxUint64
	}
	return limits.Total()
}

// GasLimits includes transaction overhead in the execution limit and sums state
// limits separately. The calldata floor raises only the execution limit; neither
// dimension can borrow capacity from the other.
func (tx *FrameTransaction) GasLimits() (intrinsic, floor uint64, limits mdgas.MdGas, err error) {
	args := mdgas.FrameIntrinsicGasCalcArgs{FramesLen: uint64(len(tx.Frames))}
	if !tx.UsesLegacyNonce() {
		args.KeyedNoncesLen = uint64(len(tx.NonceKeys))
	}
	// EIP-8250 charges the RLP-encoded nonce key list, including its prefix, as
	// calldata. Only a single-use keyed nonce (MaxUint64) omits the nonce value
	// from that charge.
	args.DataLen, args.DataNonZeroLen = tx.nonceDataCounts()
	addData := func(data []byte) {
		args.DataLen += uint64(len(data))
		args.DataNonZeroLen += uint64(mdgas.CountNonZeroBytes(data))
	}
	var total uint64
	for i := range tx.Frames {
		frame := &tx.Frames[i]
		var overflow bool
		if total, overflow = libmath.SafeAdd(total, frame.Limits.Execution); overflow {
			return 0, 0, limits, errors.New("frame gas limit overflow")
		}
		if total, overflow = libmath.SafeAdd(total, frame.Limits.State); overflow {
			return 0, 0, limits, errors.New("frame gas limit overflow")
		}
		limits.Execution += frame.Limits.Execution
		limits.State += frame.Limits.State
		if !frame.Value.IsZero() && frame.ResolvedTarget(tx.SenderAddress) != tx.SenderAddress {
			args.ValueTransfersLen++
		}
		if frame.Mode == FrameProof && len(frame.Data) >= 64 {
			addData(frame.Data[:64])
			proofLen := uint64(len(frame.Data) - 64)
			// All witness bytes are priced as nonzero, including committed proofs.
			args.DataLen += proofLen
			args.DataNonZeroLen += proofLen
		} else {
			addData(frame.Data)
		}
	}
	intrinsicGas := mdgas.CalcFrameIntrinsicGas(args)
	intrinsic, floor = intrinsicGas.ExecutionGas, intrinsicGas.FloorGasCost
	var overflow bool
	if limits.Execution, overflow = libmath.SafeAdd(limits.Execution, intrinsic); overflow {
		return 0, 0, limits, errors.New("frame gas limit overflow")
	}
	limits.Execution = max(limits.Execution, floor)
	if _, overflow = libmath.SafeAdd(limits.Execution, limits.State); overflow {
		return 0, 0, limits, errors.New("frame gas limit overflow")
	}
	return intrinsic, floor, limits, nil
}

func (tx *FrameTransaction) nonceDataCounts() (size, nonZero uint64) {
	payloadLen := 0
	for _, key := range tx.NonceKeys {
		keyLen := rlp.Uint256Len(key)
		payloadLen += keyLen
		// Single-byte integers (including zero as 0x80) and integer prefixes
		// each contribute one nonzero byte.
		nonZero++
		if keyLen > 1 {
			keyBytes := key.Bytes32()
			nonZero += uint64(mdgas.CountNonZeroBytes(keyBytes[:]))
		}
	}
	var buf [9]byte
	prefixLen := rlp.EncodeListPrefixToBuf(payloadLen, buf[:])
	nonZero += uint64(mdgas.CountNonZeroBytes(buf[:prefixLen]))
	var nonceLen int
	if !tx.UsesSingleUseNonce() {
		nonceLen = rlp.EncodeU64ToBuf(tx.Nonce, buf[:])
	}
	nonZero += uint64(mdgas.CountNonZeroBytes(buf[:nonceLen]))
	return uint64(payloadLen + prefixLen + nonceLen), nonZero
}

func (tx *FrameTransaction) GetValue() *uint256.Int { return new(uint256.Int) }

// GetTo has no single destination to return. Use IsContractDeploy to distinguish
// contract creation from transactions whose destinations are in their frames.
func (tx *FrameTransaction) GetTo() *common.Address { return nil }

func (tx *FrameTransaction) GetData() []byte { return nil }

func (tx *FrameTransaction) GetAccessList() AccessList { return nil }

func (tx *FrameTransaction) GetAuthorizations() []Authorization { return nil }

func (tx *FrameTransaction) Protected() bool { return true }

func (tx *FrameTransaction) IsContractDeploy() bool { return false }

func (tx *FrameTransaction) Unwrap() Transaction { return tx }

func (tx *FrameTransaction) Sender(signer Signer) (accounts.Address, error) {
	return signer.Sender(tx)
}

func (tx *FrameTransaction) cachedSender() (accounts.Address, bool) {
	return accounts.InternAddress(tx.SenderAddress), true
}

func (tx *FrameTransaction) GetSender() (accounts.Address, bool) { return tx.cachedSender() }

func (tx *FrameTransaction) SetSender(accounts.Address) {}

func (tx *FrameTransaction) RawSignatureValues() (*uint256.Int, *uint256.Int, *uint256.Int) {
	return new(uint256.Int), new(uint256.Int), new(uint256.Int)
}

func (tx *FrameTransaction) WithSignature(Signer, []byte) (Transaction, error) {
	return nil, ErrInvalidTxType
}

func (tx *FrameTransaction) AsMessage(_ Signer, baseFee *uint256.Int, rules *chain.Rules) (*Message, error) {
	if !rules.IsBogota {
		return nil, ErrTxTypeNotSupported
	}
	if rules.ChainID != nil && !tx.ChainID.Eq(rules.ChainID) {
		return nil, ErrInvalidChainId
	}
	if err := tx.Validate(); err != nil {
		return nil, err
	}
	feeCap := *tx.GetFeeCap()
	msg := &Message{
		from: accounts.InternAddress(tx.SenderAddress), nonce: tx.Nonce,
		gasLimit: tx.GetGasLimit(), gasPrice: feeCap, feeCap: feeCap, tipCap: tx.Fees.TipCap,
		blobHashes: tx.BlobVersionedHashes,
		checkNonce: true, checkTransaction: true, checkGas: true,
		frameTransaction: tx,
	}
	if baseFee != nil {
		tip := CalcEffectiveGasTip(baseFee, msg.TipCap, msg.FeeCap)
		msg.gasPrice.Add(baseFee, &tip)
		if msg.gasPrice.Gt(&msg.feeCap) {
			msg.gasPrice.Set(&msg.feeCap)
		}
	}
	return msg, nil
}

func (tx *FrameTransaction) DecodeRLP(s *rlp.Stream) error {
	if err := s.Decode((*frameTransactionRLP)(tx)); err != nil {
		return err
	}
	return tx.validateNonceKeys()
}

func (tx *FrameTransaction) validateNonceKeys() error {
	if len(tx.NonceKeys) > FrameMaxNonceKeys {
		return errors.New("invalid nonce key count")
	}
	if tx.UsesLegacyNonce() && tx.Nonce == math.MaxUint64 {
		return errors.New("nonce has max value")
	}
	for i := 1; i < len(tx.NonceKeys); i++ {
		if !tx.NonceKeys[i-1].Lt(&tx.NonceKeys[i]) {
			return errors.New("nonce keys not strictly increasing")
		}
	}
	return nil
}

// UsesLegacyNonce identifies the empty key set, which consumes the sender's account
// nonce. Every explicit key, including zero, selects FrameNonceManager storage.
func (tx *FrameTransaction) UsesLegacyNonce() bool {
	return len(tx.NonceKeys) == 0
}

// UsesSingleUseNonce reports whether each nonce key must start at zero and is
// consumed by setting its sequence to MaxUint64.
func (tx *FrameTransaction) UsesSingleUseNonce() bool {
	return tx.Nonce == math.MaxUint64 && !tx.UsesLegacyNonce()
}

func FrameNonceSlot(sender common.Address, key uint256.Int) common.Hash {
	var input [64]byte
	copy(input[12:32], sender[:])
	key.PutUint256(input[32:])
	return crypto.Keccak256Hash(input[:])
}

// NonceKeysHash uses fixed-width words for the count and keys, as required by
// transaction introspection. This commitment is distinct from the RLP encoding.
func (tx *FrameTransaction) NonceKeysHash() common.Hash {
	input := make([]byte, 32*(1+len(tx.NonceKeys)))
	uint256.NewInt(uint64(len(tx.NonceKeys))).PutUint256(input[:32])
	for i := range tx.NonceKeys {
		tx.NonceKeys[i].PutUint256(input[32*(i+1):])
	}
	return crypto.Keccak256Hash(input)
}

func (tx *FrameTransaction) MarshalBinary(w io.Writer) error {
	if _, err := w.Write([]byte{FrameTxType}); err != nil {
		return err
	}
	return rlp.Encode(w, (*frameTransactionRLP)(tx))
}

func (tx *FrameTransaction) EncodeRLP(w io.Writer) error {
	var payload bytes.Buffer
	if err := tx.MarshalBinary(&payload); err != nil {
		return err
	}
	return rlp.Encode(w, payload.Bytes())
}

func (tx *FrameTransaction) EncodingSize() int {
	payloadSize := rlp.Uint256Len(tx.ChainID)
	nonceKeysSize := 0
	for _, key := range tx.NonceKeys {
		nonceKeysSize += rlp.Uint256Len(key)
	}
	payloadSize += rlp.ListLen(nonceKeysSize)
	payloadSize += rlp.U64Len(tx.Nonce) + rlp.StringLen(tx.SenderAddress[:])

	framesSize := 0
	for i := range tx.Frames {
		frame := &tx.Frames[i]
		targetSize := 1
		if frame.Target != nil {
			targetSize += len(*frame.Target)
		}
		frameSize := rlp.U64Len(uint64(frame.Mode)) + rlp.U64Len(uint64(frame.Flags)) + targetSize
		frameSize += rlp.ListLen(rlp.U64Len(frame.Limits.Execution) + rlp.U64Len(frame.Limits.State))
		frameSize += rlp.Uint256Len(frame.Value) + rlp.StringLen(frame.Data)
		framesSize += rlp.ListLen(frameSize)
	}
	payloadSize += rlp.ListLen(framesSize)

	payloadSize += rlp.ListLen(rlp.Uint256Len(tx.Fees.MaxFee) + rlp.Uint256Len(tx.Fees.TipCap))
	payloadSize += rlp.ListLen(blobVersionedHashesSize(tx.BlobVersionedHashes))
	return 1 + rlp.ListLen(payloadSize)
}

func (tx *FrameTransaction) Hash() common.Hash {
	if hash := tx.hash.Load(); hash != nil {
		return *hash
	}
	hash := tx.transactionHash(tx.SigningHash(nil))
	tx.hash.Store(&hash)
	return hash
}

func (tx *FrameTransaction) transactionHash(signingHash common.Hash) common.Hash {
	var digests []byte
	for i := range tx.Frames {
		frame := &tx.Frames[i]
		if frame.Mode == FrameProof && len(frame.Data) >= 64 {
			digest := crypto.Keccak256Hash(frame.Data[64:])
			digests = append(digests, digest[:]...)
		}
	}
	return prefixedRlpHash(FrameTxType, [2]common.Hash{signingHash, crypto.Keccak256Hash(digests)})
}

func (tx *FrameTransaction) SigningHash(*uint256.Int) common.Hash {
	frames := make([]any, len(tx.Frames))
	for i := range tx.Frames {
		frame := &tx.Frames[i]
		if frame.Mode != FrameProof || len(frame.Data) < 64 {
			frames[i] = frame
			continue
		}
		proof := frame.Data[64:]
		data := []any{frame.Data[:64], uint64(len(proof))}
		if frame.Flags&FrameProofCommit != 0 {
			data = append(data, crypto.Keccak256Hash(proof))
		}
		var target []byte
		if frame.Target != nil {
			target = frame.Target[:]
		}
		frames[i] = []any{frame.Mode, frame.Flags, target, frame.Limits, frame.Value, data}
	}
	return prefixedRlpHash(FrameTxType, []any{tx.ChainID, tx.NonceKeys, tx.Nonce, tx.SenderAddress, frames, tx.Fees, tx.BlobVersionedHashes})
}
