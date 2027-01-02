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
	"crypto/sha3"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"sync/atomic"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/length"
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
	FrameProof
)

const (
	FrameApprovePayment   = 1
	FrameApproveExecution = 2
	FrameApproveBoth      = 3
	FrameAtomicBatch      = 4
	FrameMaxCount         = 64
)

func validModeAndFlags(mode, flags uint8) bool {
	if mode == FrameProof {
		return flags == 0
	}
	return mode <= FrameSender && flags&^(FrameApproveBoth|FrameAtomicBatch) == 0
}

// FrameTxPayloadFields is the number of RLP fields in a bare frame transaction.
const FrameTxPayloadFields = 7

// frameIntrinsicGas is the frame-transaction intrinsic: the devnet-1 value, or
// the lower value the EIP-8141 tree hash uses.
func frameIntrinsicGas() uint64 {
	if frameSSZTreeHashEnabled() {
		return params.FrameTreeHashIntrinsicGas
	}
	return params.FrameIntrinsicGas
}

// frameFloorFixedBytes is the per-frame floor overhead under the EIP-8141 tree
// hash: the summed byte sizes of a BasicFrame's non-data fields (mode 1, flags
// 1, target 20, two limits 8 each, value 32).
const frameFloorFixedBytes = 70

var FrameExpiryVerifier = common.HexToAddress("0x81413f0cF12e9b6a49B1D0439E081c577D57FfFf")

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
type FrameTransaction struct {
	TransactionMisc     `rlp:"-"`
	ChainID             uint256.Int
	NonceKeys           FrameNonceKeys
	Nonce               uint64
	SenderAddress       common.Address
	Frames              []Frame
	Fees                FrameFees
	BlobVersionedHashes []common.Hash
	verifiedProofs      atomic.Pointer[[]nativeProofKey] `rlp:"-"`
}

type frameTransactionRLP FrameTransaction

// FrameNonceKeys is a reserved list. Its zero value encodes the required empty
// list. Keep a non-empty list intact so the fetcher can verify the transaction
// root before execution rejects the block.
type FrameNonceKeys struct {
	raw *rlp.RawValue
}

var (
	emptyFrameNonceKeys = rlp.RawValue{rlp.EmptyListCode}
	errFrameNonceKeys   = errors.New("frame nonce keys must be empty")
)

func (keys *FrameNonceKeys) DecodeRLP(s *rlp.Stream) error {
	kind, size, err := s.Kind()
	if err != nil {
		return err
	}
	if kind == rlp.List && size > 0 {
		keys.raw = new(rlp.RawValue)
		return s.Decode(keys.raw)
	}
	// Consume the valid empty list without allocating a copy.
	if _, err := s.List(); err != nil {
		return err
	}
	keys.raw = nil
	return s.ListEnd()
}

func (keys FrameNonceKeys) encoding() []byte {
	if keys.raw == nil {
		return emptyFrameNonceKeys
	}
	return *keys.raw
}

func (keys FrameNonceKeys) EncodeRLP(w io.Writer) error {
	_, err := w.Write(keys.encoding())
	return err
}

func (frame *Frame) ResolvedTarget(sender common.Address) common.Address {
	if frame.Target == nil {
		return sender
	}
	return *frame.Target
}

// VERIFY runs in static context with APPROVE enabled. PROOF runs in pure context.
func (frame *Frame) IsStatic() bool {
	return frame.Mode == FrameVerify || frame.Mode == FrameProof
}

func (frame *Frame) IsExpiryVerifier() bool {
	return frame.Mode == FrameVerify && frame.Target != nil && *frame.Target == FrameExpiryVerifier
}

// ExpiryFrame returns the expiry verifier if it is the first non-PROOF frame.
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
	_, err := tx.ValidatedGasLimits()
	return err
}

// ValidatedGasLimits performs the same checks as Validate and returns the
// execution and state limits without scanning the frame data a second time.
func (tx *FrameTransaction) ValidatedGasLimits() (mdgas.MdGas, error) {
	if err := tx.validateStructure(); err != nil {
		return mdgas.MdGas{}, err
	}
	_, _, limits, err := tx.GasLimits()
	if err != nil {
		return mdgas.MdGas{}, err
	}
	if limits.Execution > params.MaxTxnGasLimit {
		return mdgas.MdGas{}, errors.New("frame transaction exceeds execution gas cap")
	}
	total, overflow := libmath.SafeAdd(limits.Execution, limits.State)
	if overflow || total > params.MaxTxnTotalGasLimit {
		return mdgas.MdGas{}, errors.New("gas limit too high")
	}
	return limits, tx.validateProtocolProofs()
}

func (tx *FrameTransaction) validateStructure() error {
	if err := tx.ValidateNonce(); err != nil {
		return err
	}
	// Both fee fields must fit 128 bits so no fee-times-gas product overflows 256 bits.
	if tx.Fees.MaxFee.BitLen() > 128 {
		return errors.New("frame transaction max fee exceeds 128 bits")
	}
	if tx.Fees.TipCap.BitLen() > 128 {
		return errors.New("frame transaction priority fee exceeds 128 bits")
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
		if !validModeAndFlags(frame.Mode, frame.Flags) {
			return fmt.Errorf("invalid frame %d mode or flags", i)
		}
		if frame.Mode == FrameProof {
			if i > 0 && tx.Frames[i-1].Mode != FrameProof {
				return fmt.Errorf("invalid frame %d mode or flags: PROOF frames must precede all other modes", i)
			}
			if frame.Limits.State != 0 {
				return fmt.Errorf("invalid frame %d mode or flags: PROOF requires zero state gas", i)
			}
			if _, err := ClaimLength(frame.Data); err != nil {
				return fmt.Errorf("invalid frame %d mode or flags: %w", i, err)
			}
		}
		if frameSSZTreeHashEnabled() && frame.Target == nil {
			return fmt.Errorf("invalid frame %d mode or flags: target must be present", i)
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
	return nil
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
// limits separately. The floor on encoded frame bytes raises only the execution
// limit. Each dimension has its own budget.
func (tx *FrameTransaction) GasLimits() (intrinsic, floor uint64, limits mdgas.MdGas, err error) {
	args := mdgas.FrameIntrinsicGasCalcArgs{FramesLen: uint64(len(tx.Frames)), IntrinsicGas: frameIntrinsicGas()}
	var total uint64
	for i := range tx.Frames {
		frame := &tx.Frames[i]
		var overflow bool
		if total, overflow = libmath.SafeAdd(total, frame.Limits.Execution); overflow {
			return 0, 0, limits, errors.New("gas limit too high")
		}
		if total, overflow = libmath.SafeAdd(total, frame.Limits.State); overflow {
			return 0, 0, limits, errors.New("gas limit too high")
		}
		limits.Execution += frame.Limits.Execution
		limits.State += frame.Limits.State
		if frameSSZTreeHashEnabled() {
			args.EncodedFramesLen += frameFloorFixedBytes + uint64(len(frame.Data))
		} else {
			args.EncodedFramesLen += uint64(frame.encodingSize())
		}
		if !frame.Value.IsZero() && frame.ResolvedTarget(tx.SenderAddress) != tx.SenderAddress {
			args.ValueTransfersLen++
		}
		data := frame.Data
		args.DataLen += uint64(len(data))
		if claim, proof, ok := frame.proofParts(); ok {
			// Only the claim gets the zero-byte discount; the proof is priced as all non-zero.
			data = claim
			args.DataNonZeroLen += uint64(len(proof))
			if IsProtocolVerifier(accounts.InternAddress(frame.ResolvedTarget(tx.SenderAddress))) {
				args.SignatureBytes += uint64(len(proof))
			}
		}
		args.DataNonZeroLen += uint64(mdgas.CountNonZeroBytes(data))
	}
	intrinsicGas := mdgas.CalcFrameIntrinsicGas(args)
	intrinsic, floor = intrinsicGas.ExecutionGas, intrinsicGas.FloorGasCost
	var overflow bool
	if limits.Execution, overflow = libmath.SafeAdd(limits.Execution, intrinsic); overflow {
		return 0, 0, limits, errors.New("gas limit too high")
	}
	limits.Execution = max(limits.Execution, floor)
	if _, overflow = libmath.SafeAdd(limits.Execution, limits.State); overflow {
		return 0, 0, limits, errors.New("gas limit too high")
	}
	return intrinsic, floor, limits, nil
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
	limits, err := tx.ValidatedGasLimits()
	if err != nil {
		return nil, err
	}
	gasLimit := limits.Total()
	feeCap := *tx.Fees.ExecutionFeeCap(gasLimit, tx.GetBlobGas(), new(uint256.Int))
	msg := &Message{
		from: accounts.InternAddress(tx.SenderAddress), nonce: tx.Nonce,
		gasLimit: gasLimit, gasPrice: feeCap, feeCap: feeCap, tipCap: tx.Fees.TipCap,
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
	return s.Decode((*frameTransactionRLP)(tx))
}

// ValidateNonce checks the reserved list and whether the sender nonce can be incremented.
func (tx *FrameTransaction) ValidateNonce() error {
	if tx.NonceKeys.raw != nil {
		return errFrameNonceKeys
	}
	if tx.Nonce == math.MaxUint64 {
		return errors.New("nonce has max value")
	}
	return nil
}

func (tx *FrameTransaction) MarshalBinary(w io.Writer) error {
	if frameSSZWireEnabled() {
		_, err := w.Write(tx.MarshalSSZ())
		return err
	}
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

func (frame *Frame) encodingSize() int {
	targetSize := 1
	if frame.Target != nil {
		targetSize += len(*frame.Target)
	}
	size := rlp.U64Len(uint64(frame.Mode)) + rlp.U64Len(uint64(frame.Flags)) + targetSize
	size += rlp.ListLen(rlp.U64Len(frame.Limits.Execution) + rlp.U64Len(frame.Limits.State))
	size += rlp.Uint256Len(frame.Value) + rlp.StringLen(frame.Data)
	return rlp.ListLen(size)
}

func (tx *FrameTransaction) EncodingSize() int {
	payloadSize := rlp.Uint256Len(tx.ChainID) + len(tx.NonceKeys.encoding())
	payloadSize += rlp.U64Len(tx.Nonce) + rlp.StringLen(tx.SenderAddress[:])

	framesSize := 0
	for i := range tx.Frames {
		framesSize += tx.Frames[i].encodingSize()
	}
	payloadSize += rlp.ListLen(framesSize)

	payloadSize += rlp.ListLen(rlp.Uint256Len(tx.Fees.MaxFee) + rlp.Uint256Len(tx.Fees.TipCap))
	payloadSize += rlp.ListLen(blobVersionedHashesSize(tx.BlobVersionedHashes))
	return 1 + rlp.ListLen(payloadSize)
}

// ElidedFlag marks a proof frame whose proof is elided in the signature-hash
// preimage. A submitted transaction that sets it is invalid.
const ElidedFlag = 0x40

// SigHash40Size is the length of the 40-byte (320-bit) SHAKE256 signature hash.
const SigHash40Size = 40

// Hash returns the transaction hash, which is the signature hash. Transactions
// that differ only in the bytes of proofs of the same length share it.
func (tx *FrameTransaction) Hash() common.Hash {
	if hash := tx.hash.Load(); hash != nil {
		return *hash
	}
	hash := tx.SigningHash(nil)
	tx.hash.Store(&hash)
	return hash
}

// SigningHash is the canonical 32-byte signature hash, the first 32 bytes of the
// 40-byte SHAKE256 hash of the elided transaction preimage.
func (tx *FrameTransaction) SigningHash(*uint256.Int) common.Hash {
	h := tx.SigHash40()
	return common.BytesToHash(h[:length.Hash])
}

type frameSigHashRLP struct {
	ChainID             *uint256.Int
	NonceKeys           FrameNonceKeys
	Nonce               uint64
	SenderAddress       *common.Address
	Frames              []elidedFrame
	Fees                *FrameFees
	BlobVersionedHashes []common.Hash
}

// elidedFrame mirrors Frame but holds its data as raw, so a proof frame can
// carry its elided data (claim followed by uint32be proof length) and the
// ELIDED_FLAG without the proof.
type elidedFrame struct {
	Mode   uint8
	Flags  uint8
	Target *common.Address `rlp:"nil"`
	Limits mdgas.MdGas
	Value  *uint256.Int
	Data   []byte
}

// elide returns the signature-hash form of a frame. A proof frame that is not
// already elided commits to its claim and to its proof's length, with
// ELIDED_FLAG set. Every other frame is hashed as encoded.
func (frame *Frame) elide() elidedFrame {
	data := frame.Data
	flags := frame.Flags
	if claim, proof, ok := frame.proofParts(); ok && frame.Flags&ElidedFlag == 0 {
		elided := make([]byte, len(claim)+4)
		copy(elided, claim)
		binary.BigEndian.PutUint32(elided[len(claim):], uint32(len(proof)))
		data = elided
		flags |= ElidedFlag
	}
	return elidedFrame{
		Mode:   frame.Mode,
		Flags:  flags,
		Target: frame.Target,
		Limits: frame.Limits,
		Value:  &frame.Value,
		Data:   data,
	}
}

// sigHash40 is the 40-byte SHAKE256 hash of FRAME_TX_TYPE followed by the RLP of
// the elided transaction.
// signingPreimage is FRAME_TX_TYPE followed by the RLP of the elided transaction.
func signingPreimage(tx *FrameTransaction) []byte {
	frames := make([]elidedFrame, len(tx.Frames))
	for i := range tx.Frames {
		frames[i] = tx.Frames[i].elide()
	}
	preimage := &frameSigHashRLP{
		ChainID:             &tx.ChainID,
		NonceKeys:           tx.NonceKeys,
		Nonce:               tx.Nonce,
		SenderAddress:       &tx.SenderAddress,
		Frames:              frames,
		Fees:                &tx.Fees,
		BlobVersionedHashes: tx.BlobVersionedHashes,
	}
	var buf bytes.Buffer
	buf.Write(prefixSlices[FrameTxType])
	if err := rlp.Encode(&buf, preimage); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

func (tx *FrameTransaction) SigHash40() [SigHash40Size]byte {
	if frameSSZTreeHashEnabled() {
		return tx.sszSigHash40()
	}
	sha := sha3.NewSHAKE256()
	sha.Write(signingPreimage(tx)) //nolint:errcheck
	var out [SigHash40Size]byte
	sha.Read(out[:]) //nolint:errcheck
	return out
}
