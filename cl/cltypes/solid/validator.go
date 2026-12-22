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

package solid

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/erigontech/erigon/cl/merkle_tree"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/clonable"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/length"
)

// The Validator type represents an Ethereum 2.0 validator.
// It is stored as a flat buffer, which is a serialized representation of the struct.
// A flat buffer enables efficient read and write operations, as well as memory storage, without the need for serialization or deserialization.
// The buffer length selects its layout through LayoutForRecordLen.
type Validator []byte

// ValidatorView is a read-only window onto registry storage. It aliases the
// registry, so it is not a stable snapshot; use Clone for an owned copy.
type ValidatorView struct{ b []byte }

func (v Validator) View() ValidatorView {
	return ValidatorView{b: v}
}

func (v ValidatorView) Clone() Validator {
	return append(Validator(nil), v.b...)
}

func (v ValidatorView) HashSSZ() ([32]byte, error) {
	return Validator(v.b).HashSSZ()
}

func (v ValidatorView) EncodeSSZ(dst []byte) ([]byte, error) {
	return append(dst, v.b...), nil
}

// PublicKeyBytes aliases the registry: callers must not write to it, and it is valid only until the state is next written.
func (v ValidatorView) PublicKeyBytes() []byte {
	return slices.Clip(Validator(v.b).PublicKeyBytes())
}

// PublicKey returns the key of a BLS record. It panics on any other layout:
// layout-generic callers must use PublicKeyBytes.
func (v ValidatorView) PublicKey() [48]byte {
	return Validator(v.b).PublicKey()
}

func (v ValidatorView) XMSSPublicKey() common.Bytes40 {
	return Validator(v.b).XMSSPublicKey()
}

func (v ValidatorView) VrfRoot() common.Bytes40 {
	return Validator(v.b).VrfRoot()
}

func (v ValidatorView) WithdrawalCredentials() common.Hash {
	return Validator(v.b).WithdrawalCredentials()
}

func (v ValidatorView) EffectiveBalance() uint64 {
	return Validator(v.b).EffectiveBalance()
}

func (v ValidatorView) Slashed() bool {
	return Validator(v.b).Slashed()
}

func (v ValidatorView) ActivationEligibilityEpoch() uint64 {
	return Validator(v.b).ActivationEligibilityEpoch()
}

func (v ValidatorView) ActivationEpoch() uint64 {
	return Validator(v.b).ActivationEpoch()
}

func (v ValidatorView) ExitEpoch() uint64 {
	return Validator(v.b).ExitEpoch()
}

func (v ValidatorView) WithdrawableEpoch() uint64 {
	return Validator(v.b).WithdrawableEpoch()
}

func (v ValidatorView) Active(epoch uint64) bool {
	return Validator(v.b).Active(epoch)
}

func (v ValidatorView) IsSlashable(epoch uint64) bool {
	return Validator(v.b).IsSlashable(epoch)
}

func (v ValidatorView) MarshalJSON() ([]byte, error) {
	return Validator(v.b).MarshalJSON()
}

func NewValidator() Validator {
	return make([]byte, ValidatorSize)
}

// NewValidatorPQ returns an empty PQ record.
func NewValidatorPQ() Validator {
	return make(Validator, ValidatorSizePQ)
}

// NewValidatorFromParameters creates a new BLS Validator object from the provided parameters.
// It is represented as a flat buffer.
func NewValidatorFromParameters(
	publicKey [48]byte,
	withdrawalCredentials [32]byte,
	effectiveBalance uint64,
	slashed bool,
	activationEligibilityEpoch uint64,
	activationEpoch uint64,
	exitEpoch uint64,
	withdrawableEpoch uint64,
) Validator {
	return newValidatorWithLayout(blsValidatorLayout, publicKey[:], withdrawalCredentials, effectiveBalance, slashed, activationEligibilityEpoch, activationEpoch, exitEpoch, withdrawableEpoch)
}

// NewValidatorWithKey creates a Validator whose layout follows the public key
// length: 48 bytes selects BLS, 32 bytes selects the PQ layout with a vrf root.
func NewValidatorWithKey(
	publicKey []byte,
	withdrawalCredentials [32]byte,
	effectiveBalance uint64,
	slashed bool,
	activationEligibilityEpoch uint64,
	activationEpoch uint64,
	exitEpoch uint64,
	withdrawableEpoch uint64,
) Validator {
	var layout ValidatorLayout
	switch len(publicKey) {
	case blsValidatorLayout.PubKeySize:
		layout = blsValidatorLayout
	case pqValidatorLayout.PubKeySize:
		layout = pqValidatorLayout
	default:
		panic(fmt.Sprintf("unsupported validator public key size %d", len(publicKey)))
	}
	return newValidatorWithLayout(layout, publicKey, withdrawalCredentials, effectiveBalance, slashed, activationEligibilityEpoch, activationEpoch, exitEpoch, withdrawableEpoch)
}

func newValidatorWithLayout(
	layout ValidatorLayout,
	publicKey []byte,
	withdrawalCredentials [32]byte,
	effectiveBalance uint64,
	slashed bool,
	activationEligibilityEpoch uint64,
	activationEpoch uint64,
	exitEpoch uint64,
	withdrawableEpoch uint64,
) Validator {
	v := make(Validator, layout.RecordSize())
	v.SetPublicKeyBytes(publicKey)
	v.SetWithdrawalCredentials(withdrawalCredentials)
	v.SetEffectiveBalance(effectiveBalance)
	v.SetSlashed(slashed)
	v.SetActivationEligibilityEpoch(activationEligibilityEpoch)
	v.SetActivationEpoch(activationEpoch)
	v.SetExitEpoch(exitEpoch)
	v.SetWithdrawableEpoch(withdrawableEpoch)
	return v
}

// Layout returns the record layout of v. An empty or unknown-length record is
// an error; nothing about it identifies a layout.
func (v Validator) Layout() (ValidatorLayout, error) {
	layout, ok := LayoutForRecordLen(len(v))
	if !ok {
		return ValidatorLayout{}, fmt.Errorf("%w: %d bytes", errUnknownValidatorLen, len(v))
	}
	return layout, nil
}

// CopyTo copies v into dst. Both records must use the same layout: copying
// across layouts would keep the destination's fields at the wrong offsets.
func (v Validator) CopyTo(dst Validator) {
	if len(dst) != len(v) {
		panic(fmt.Sprintf("validator copy: record size %d, want %d", len(dst), len(v)))
	}
	copy(dst, v)
}

func (v Validator) HashSSZ() ([32]byte, error) {
	layout, err := v.Layout()
	if err != nil {
		return [32]byte{}, err
	}
	hashBuffer := make([]byte, layout.HashLeafCount()*32)
	if err := v.CopyHashBufferTo(hashBuffer); err != nil {
		return [32]byte{}, err
	}
	if err := merkle_tree.MerkleRootFromFlatLeaves(hashBuffer, hashBuffer); err != nil {
		return [32]byte{}, err
	}
	return common.BytesToHash(hashBuffer[:length.Hash]), nil
}

func (v Validator) EncodeSSZ(dst []byte) ([]byte, error) {
	return append(dst, v[:]...), nil
}

func (v Validator) DecodeSSZ(buf []byte, _ int) error {
	if _, ok := LayoutForRecordLen(len(v)); !ok {
		return fmt.Errorf("%w: %d bytes", errUnknownValidatorLen, len(v))
	}
	if len(buf) != len(v) {
		return fmt.Errorf("validator decode: buffer size %d does not match record size %d", len(buf), len(v))
	}
	copy(v[:], buf)
	return nil
}

// Clone returns an empty record of the same width. A zero value has no layout,
// so it clones as a BLS record: the generic list decoders allocate elements by
// cloning the zero value before decoding into them.
func (v Validator) Clone() clonable.Clonable {
	if len(v) == 0 {
		return NewValidator()
	}
	return make(Validator, len(v))
}

func (v Validator) EncodingSizeSSZ() int {
	return len(v)
}

// PublicKeyBytes aliases v's public key. An unknown record length yields nil.
func (v Validator) PublicKeyBytes() []byte {
	layout, ok := LayoutForRecordLen(len(v))
	if !ok {
		return nil
	}
	return v[:layout.PubKeySize]
}

// PublicKey returns the 48-byte public key. A PQ record returns its XMSS key after 8 zero bytes, the form
// that execution requests use. It panics on an unknown layout.
func (v Validator) PublicKey() (o [48]byte) {
	key := v.PublicKeyBytes()
	if key == nil {
		panic(fmt.Sprintf("%v: %d bytes", errUnknownValidatorLen, len(v)))
	}
	copy(o[len(o)-len(key):], key)
	return o
}

// SetPublicKey takes the key in the form that PublicKey returns.
func (v Validator) SetPublicKey(o [48]byte) {
	layout, err := v.Layout()
	if err != nil {
		panic(err)
	}
	v.SetPublicKeyBytes(o[len(o)-layout.PubKeySize:])
}

// XMSSPublicKey returns the key of a PQ record.
func (v Validator) XMSSPublicKey() (o common.Bytes40) {
	copy(o[:], v[:pqValidatorLayout.PubKeySize])
	return o
}

// VrfRoot returns the VRF root of a PQ record, and zero for a BLS record.
func (v Validator) VrfRoot() (o common.Bytes40) {
	if layout, ok := LayoutForRecordLen(len(v)); ok && layout.HasVrfRoot {
		copy(o[:], v[layout.PubKeySize:layout.PubKeySize+validatorVrfRootSize])
	}
	return o
}

// SetVrfRoot writes the VRF root of a PQ record. It does nothing on a BLS record.
func (v Validator) SetVrfRoot(o common.Bytes40) {
	if layout, ok := LayoutForRecordLen(len(v)); ok && layout.HasVrfRoot {
		copy(v[layout.PubKeySize:layout.PubKeySize+validatorVrfRootSize], o[:])
	}
}

func (v Validator) WithdrawalCredentials() (o common.Hash) {
	off := len(v) - validatorTailSize
	copy(o[:], v[off:off+32])
	return o
}

func (v Validator) EffectiveBalance() uint64 {
	off := len(v) - validatorTailSize + 32
	return binary.LittleEndian.Uint64(v[off : off+8])
}

func (v Validator) Slashed() bool {
	return v[len(v)-validatorTailSize+40] != 0
}

func (v Validator) ActivationEligibilityEpoch() uint64 {
	return v.epochAt(41)
}

func (v Validator) ActivationEpoch() uint64 {
	return v.epochAt(49)
}

func (v Validator) ExitEpoch() uint64 {
	return v.epochAt(57)
}

func (v Validator) WithdrawableEpoch() uint64 {
	return v.epochAt(65)
}

func (v Validator) epochAt(offset int) uint64 {
	off := len(v) - validatorTailSize + offset
	return binary.LittleEndian.Uint64(v[off : off+8])
}

// CopyHashBufferTo writes one 32-byte leaf per Validator field into o.
// len(o) must be at least layout.HashLeafCount()*32.
func (v Validator) CopyHashBufferTo(o []byte) error {
	layout, err := v.Layout()
	if err != nil {
		return err
	}
	if len(o) < layout.HashLeafCount()*32 {
		return errShortHashBuffer
	}

	var pos, dst int
	if layout.PubKeySize == 48 {
		clear(o[:64])
		copy(o[:48], v[:48])
		if err := merkle_tree.InPlaceRoot(o[:64]); err != nil {
			return err
		}
		pos, dst = 48, 32
	} else {
		if err := bytesVectorRoot(o[:32], v[:layout.PubKeySize]); err != nil {
			return err
		}
		pos, dst = layout.PubKeySize, 32
	}
	if layout.HasVrfRoot {
		if err := bytesVectorRoot(o[dst:dst+32], v[pos:pos+validatorVrfRootSize]); err != nil {
			return err
		}
		pos, dst = pos+validatorVrfRootSize, dst+32
	}

	copy(o[dst:dst+32], v[pos:pos+32])
	pos, dst = pos+32, dst+32

	clear(o[dst : dst+32])
	copy(o[dst:dst+8], v[pos:pos+8])
	pos, dst = pos+8, dst+32

	clear(o[dst : dst+32])
	o[dst] = v[pos]
	pos, dst = pos+1, dst+32

	for range 4 {
		clear(o[dst : dst+32])
		copy(o[dst:dst+8], v[pos:pos+8])
		pos, dst = pos+8, dst+32
	}
	return nil
}

// bytesVectorRoot writes the SSZ root of b, a byte vector of 33 to 64 bytes, to out.
func bytesVectorRoot(out, b []byte) error {
	var chunks [64]byte
	copy(chunks[:], b)
	if err := merkle_tree.InPlaceRoot(chunks[:]); err != nil {
		return err
	}
	copy(out, chunks[:32])
	return nil
}

// SetPublicKeyBytes writes key into v. The key length must match v's layout.
func (v Validator) SetPublicKeyBytes(key []byte) {
	layout, err := v.Layout()
	if err != nil {
		panic(err)
	}
	if len(key) != layout.PubKeySize {
		panic(fmt.Sprintf("validator public key size %d does not match layout %d", len(key), layout.PubKeySize))
	}
	copy(v[:layout.PubKeySize], key)
}

func (v Validator) SetWithdrawalCredentials(o common.Hash) {
	off := len(v) - validatorTailSize
	copy(v[off:off+32], o[:])
}

func (v Validator) SetEffectiveBalance(i uint64) {
	off := len(v) - validatorTailSize + 32
	binary.LittleEndian.PutUint64(v[off:off+8], i)
}

func (v Validator) SetSlashed(b bool) {
	off := len(v) - validatorTailSize + 40
	if b {
		v[off] = 1
		return
	}
	v[off] = 0
}

func (v Validator) SetActivationEligibilityEpoch(i uint64) {
	v.setEpochAt(41, i)
}

func (v Validator) SetActivationEpoch(i uint64) {
	v.setEpochAt(49, i)
}

func (v Validator) SetExitEpoch(i uint64) {
	v.setEpochAt(57, i)
}

func (v Validator) SetWithdrawableEpoch(i uint64) {
	v.setEpochAt(65, i)
}

func (v Validator) setEpochAt(offset int, i uint64) {
	off := len(v) - validatorTailSize + offset
	binary.LittleEndian.PutUint64(v[off:off+8], i)
}

// Active returns if validator is active for given epoch
func (v Validator) Active(epoch uint64) bool {
	return v.ActivationEpoch() <= epoch && epoch < v.ExitEpoch()
}

func (v Validator) IsSlashable(epoch uint64) bool {
	return !v.Slashed() && (v.ActivationEpoch() <= epoch) && (epoch < v.WithdrawableEpoch())
}

func (v Validator) MarshalJSON() ([]byte, error) {
	var vrfRoot hexutil.Bytes
	if layout, ok := LayoutForRecordLen(len(v)); ok && layout.HasVrfRoot {
		vrfRoot = hexutil.Bytes(v[layout.PubKeySize : layout.PubKeySize+validatorVrfRootSize])
	}
	return json.Marshal(struct {
		PublicKey                  hexutil.Bytes `json:"pubkey"`
		VrfRoot                    hexutil.Bytes `json:"vrf_root,omitempty"`
		WithdrawalCredentials      common.Hash   `json:"withdrawal_credentials"`
		EffectiveBalance           uint64        `json:"effective_balance,string"`
		Slashed                    bool          `json:"slashed"`
		ActivationEligibilityEpoch uint64        `json:"activation_eligibility_epoch,string"`
		ActivationEpoch            uint64        `json:"activation_epoch,string"`
		ExitEpoch                  uint64        `json:"exit_epoch,string"`
		WithdrawableEpoch          uint64        `json:"withdrawable_epoch,string"`
	}{
		PublicKey:                  v.PublicKeyBytes(),
		VrfRoot:                    vrfRoot,
		WithdrawalCredentials:      v.WithdrawalCredentials(),
		EffectiveBalance:           v.EffectiveBalance(),
		Slashed:                    v.Slashed(),
		ActivationEligibilityEpoch: v.ActivationEligibilityEpoch(),
		ActivationEpoch:            v.ActivationEpoch(),
		ExitEpoch:                  v.ExitEpoch(),
		WithdrawableEpoch:          v.WithdrawableEpoch(),
	})
}

func (v *Validator) UnmarshalJSON(input []byte) error {
	var tmp struct {
		PublicKey                  hexutil.Bytes `json:"pubkey"`
		VrfRoot                    hexutil.Bytes `json:"vrf_root"`
		WithdrawalCredentials      common.Hash   `json:"withdrawal_credentials"`
		EffectiveBalance           uint64        `json:"effective_balance,string"`
		Slashed                    bool          `json:"slashed"`
		ActivationEligibilityEpoch uint64        `json:"activation_eligibility_epoch,string"`
		ActivationEpoch            uint64        `json:"activation_epoch,string"`
		ExitEpoch                  uint64        `json:"exit_epoch,string"`
		WithdrawableEpoch          uint64        `json:"withdrawable_epoch,string"`
	}
	if err := json.Unmarshal(input, &tmp); err != nil {
		return err
	}
	key := tmp.PublicKey
	if key == nil {
		key = make([]byte, blsValidatorLayout.PubKeySize)
	}
	var layout ValidatorLayout
	switch len(key) {
	case blsValidatorLayout.PubKeySize:
		layout = blsValidatorLayout
		if len(tmp.VrfRoot) != 0 {
			return errors.New("validator json: vrf_root is not part of the BLS layout")
		}
	case pqValidatorLayout.PubKeySize:
		layout = pqValidatorLayout
		if len(tmp.VrfRoot) != validatorVrfRootSize {
			return fmt.Errorf("validator json: vrf_root size %d, want %d", len(tmp.VrfRoot), validatorVrfRootSize)
		}
	default:
		return fmt.Errorf("validator json: unsupported public key size %d", len(key))
	}
	*v = newValidatorWithLayout(layout, key, tmp.WithdrawalCredentials, tmp.EffectiveBalance, tmp.Slashed, tmp.ActivationEligibilityEpoch, tmp.ActivationEpoch, tmp.ExitEpoch, tmp.WithdrawableEpoch)
	if layout.HasVrfRoot {
		copy((*v)[layout.PubKeySize:], tmp.VrfRoot)
	}
	return nil
}
