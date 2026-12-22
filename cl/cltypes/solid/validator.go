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
	"github.com/erigontech/erigon/common/crypto"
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

// PublicKey returns the 48-byte key; see Validator.PublicKey.
func (v ValidatorView) PublicKey() [48]byte {
	return Validator(v.b).PublicKey()
}

func (v ValidatorView) XMSSPublicKey() common.Bytes40 {
	return Validator(v.b).XMSSPublicKey()
}

func (v ValidatorView) VrfRoot() common.Bytes40 {
	return Validator(v.b).VrfRoot()
}

func (v ValidatorView) Version() uint8 {
	return Validator(v.b).Version()
}

func (v ValidatorView) ExecutionAddress() common.Address {
	return Validator(v.b).ExecutionAddress()
}

func (v ValidatorView) MaxEffectiveBalance() uint64 {
	return Validator(v.b).MaxEffectiveBalance()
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

// NewValidatorPQ returns an empty Izar record.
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
	v := NewValidator()
	v.SetPublicKey(publicKey)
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
	if layout.Izar {
		return izarValidatorRootFromLeaves(hashBuffer)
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
	off := layout.pubKeyOffset()
	return v[off : off+layout.PubKeySize]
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

// XMSSPublicKey returns the key of an Izar record.
func (v Validator) XMSSPublicKey() (o common.Bytes40) {
	copy(o[:], v[izarPubKeyOffset:izarVrfRootOffset])
	return o
}

func (v Validator) isIzar() bool {
	return len(v) == ValidatorSizePQ
}

// Version returns the version of an Izar record, and zero for a BLS record.
func (v Validator) Version() uint8 {
	if !v.isIzar() {
		return 0
	}
	return v[0]
}

// SetVersion writes the version of an Izar record. It does nothing on a BLS record.
func (v Validator) SetVersion(version uint8) {
	if v.isIzar() {
		v[0] = version
	}
}

// VrfRoot returns the VRF root of an Izar record, and zero for a BLS record.
func (v Validator) VrfRoot() (o common.Bytes40) {
	if v.isIzar() {
		copy(o[:], v[izarVrfRootOffset:izarExecutionAddressOffset])
	}
	return o
}

// SetVrfRoot writes the VRF root of an Izar record. It does nothing on a BLS record.
func (v Validator) SetVrfRoot(o common.Bytes40) {
	if v.isIzar() {
		copy(v[izarVrfRootOffset:izarExecutionAddressOffset], o[:])
	}
}

// ExecutionAddress returns the execution address of an Izar record, and zero for a BLS record.
func (v Validator) ExecutionAddress() (o common.Address) {
	if v.isIzar() {
		copy(o[:], v[izarExecutionAddressOffset:izarMaxEffectiveBalanceOffset])
	}
	return o
}

// SetExecutionAddress writes the execution address of an Izar record. It does nothing on a BLS record.
func (v Validator) SetExecutionAddress(o common.Address) {
	if v.isIzar() {
		copy(v[izarExecutionAddressOffset:izarMaxEffectiveBalanceOffset], o[:])
	}
}

// MaxEffectiveBalance returns the max effective balance of an Izar record, and zero for a BLS record.
func (v Validator) MaxEffectiveBalance() uint64 {
	if !v.isIzar() {
		return 0
	}
	return binary.LittleEndian.Uint64(v[izarMaxEffectiveBalanceOffset:izarHeadSize])
}

// SetMaxEffectiveBalance writes the max effective balance of an Izar record. It does nothing on a BLS record.
func (v Validator) SetMaxEffectiveBalance(i uint64) {
	if v.isIzar() {
		binary.LittleEndian.PutUint64(v[izarMaxEffectiveBalanceOffset:izarHeadSize], i)
	}
}

// WithdrawalCredentials returns the withdrawal credentials of a BLS record, and zero for an Izar record.
func (v Validator) WithdrawalCredentials() (o common.Hash) {
	if len(v) == ValidatorSize {
		off := len(v) - validatorTailSize - validatorWithdrawalCredentialsSize
		copy(o[:], v[off:off+validatorWithdrawalCredentialsSize])
	}
	return o
}

func (v Validator) EffectiveBalance() uint64 {
	off := len(v) - validatorTailSize
	return binary.LittleEndian.Uint64(v[off : off+8])
}

func (v Validator) Slashed() bool {
	return v[len(v)-validatorTailSize+8] != 0
}

func (v Validator) ActivationEligibilityEpoch() uint64 {
	return v.epochAt(9)
}

func (v Validator) ActivationEpoch() uint64 {
	return v.epochAt(17)
}

func (v Validator) ExitEpoch() uint64 {
	return v.epochAt(25)
}

func (v Validator) WithdrawableEpoch() uint64 {
	return v.epochAt(33)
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
	if layout.Izar {
		clear(o[:32])
		o[0] = v[0]
		if err := bytesVectorRoot(o[32:64], v[izarPubKeyOffset:izarVrfRootOffset]); err != nil {
			return err
		}
		if err := bytesVectorRoot(o[64:96], v[izarVrfRootOffset:izarExecutionAddressOffset]); err != nil {
			return err
		}
		clear(o[96:160])
		copy(o[96:128], v[izarExecutionAddressOffset:izarMaxEffectiveBalanceOffset])
		copy(o[128:160], v[izarMaxEffectiveBalanceOffset:izarHeadSize])
		pos, dst = izarHeadSize, 160
	} else {
		clear(o[:64])
		copy(o[:48], v[:48])
		if err := merkle_tree.InPlaceRoot(o[:64]); err != nil {
			return err
		}
		copy(o[32:64], v[48:80])
		pos, dst = 80, 64
	}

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

// izarValidatorActiveFields is the packed active_fields bitvector of the Izar Validator: all 11 fields are active.
var izarValidatorActiveFields = [32]byte{0xff, 0x07}

func izarValidatorRootFromLeaves(leaves []byte) ([32]byte, error) {
	chunks := make([][32]byte, pqValidatorLayout.HashLeafCount())
	for i := range chunks {
		copy(chunks[i][:], leaves[i*32:])
	}
	root, err := merkle_tree.MerkleizeProgressive(chunks)
	if err != nil {
		return [32]byte{}, err
	}
	return crypto.Sha256(root[:], izarValidatorActiveFields[:]), nil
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
	off := layout.pubKeyOffset()
	copy(v[off:off+layout.PubKeySize], key)
}

// SetWithdrawalCredentials writes the withdrawal credentials of a BLS record. It does nothing on an Izar record.
func (v Validator) SetWithdrawalCredentials(o common.Hash) {
	if len(v) == ValidatorSize {
		off := len(v) - validatorTailSize - validatorWithdrawalCredentialsSize
		copy(v[off:off+validatorWithdrawalCredentialsSize], o[:])
	}
}

func (v Validator) SetEffectiveBalance(i uint64) {
	off := len(v) - validatorTailSize
	binary.LittleEndian.PutUint64(v[off:off+8], i)
}

func (v Validator) SetSlashed(b bool) {
	off := len(v) - validatorTailSize + 8
	if b {
		v[off] = 1
		return
	}
	v[off] = 0
}

func (v Validator) SetActivationEligibilityEpoch(i uint64) {
	v.setEpochAt(9, i)
}

func (v Validator) SetActivationEpoch(i uint64) {
	v.setEpochAt(17, i)
}

func (v Validator) SetExitEpoch(i uint64) {
	v.setEpochAt(25, i)
}

func (v Validator) SetWithdrawableEpoch(i uint64) {
	v.setEpochAt(33, i)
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

type validatorJSONTail struct {
	EffectiveBalance           uint64 `json:"effective_balance,string"`
	Slashed                    bool   `json:"slashed"`
	ActivationEligibilityEpoch uint64 `json:"activation_eligibility_epoch,string"`
	ActivationEpoch            uint64 `json:"activation_epoch,string"`
	ExitEpoch                  uint64 `json:"exit_epoch,string"`
	WithdrawableEpoch          uint64 `json:"withdrawable_epoch,string"`
}

type blsValidatorJSON struct {
	PublicKey             hexutil.Bytes `json:"pubkey"`
	WithdrawalCredentials common.Hash   `json:"withdrawal_credentials"`
	validatorJSONTail
}

type izarValidatorJSON struct {
	Version             uint8          `json:"version,string"`
	PublicKey           hexutil.Bytes  `json:"pubkey"`
	VrfRoot             common.Bytes40 `json:"vrf_root"`
	ExecutionAddress    common.Address `json:"execution_address"`
	MaxEffectiveBalance uint64         `json:"max_effective_balance,string"`
	validatorJSONTail
}

func (v Validator) jsonTail() validatorJSONTail {
	return validatorJSONTail{
		EffectiveBalance:           v.EffectiveBalance(),
		Slashed:                    v.Slashed(),
		ActivationEligibilityEpoch: v.ActivationEligibilityEpoch(),
		ActivationEpoch:            v.ActivationEpoch(),
		ExitEpoch:                  v.ExitEpoch(),
		WithdrawableEpoch:          v.WithdrawableEpoch(),
	}
}

func (v Validator) setJSONTail(t validatorJSONTail) {
	v.SetEffectiveBalance(t.EffectiveBalance)
	v.SetSlashed(t.Slashed)
	v.SetActivationEligibilityEpoch(t.ActivationEligibilityEpoch)
	v.SetActivationEpoch(t.ActivationEpoch)
	v.SetExitEpoch(t.ExitEpoch)
	v.SetWithdrawableEpoch(t.WithdrawableEpoch)
}

func (v Validator) MarshalJSON() ([]byte, error) {
	if v.isIzar() {
		return json.Marshal(izarValidatorJSON{
			Version:             v.Version(),
			PublicKey:           v.PublicKeyBytes(),
			VrfRoot:             v.VrfRoot(),
			ExecutionAddress:    v.ExecutionAddress(),
			MaxEffectiveBalance: v.MaxEffectiveBalance(),
			validatorJSONTail:   v.jsonTail(),
		})
	}
	return json.Marshal(blsValidatorJSON{
		PublicKey:             v.PublicKeyBytes(),
		WithdrawalCredentials: v.WithdrawalCredentials(),
		validatorJSONTail:     v.jsonTail(),
	})
}

// UnmarshalJSON picks the layout from the public key size: 48 bytes is a BLS record, 40 bytes an Izar record.
func (v *Validator) UnmarshalJSON(input []byte) error {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(input, &fields); err != nil {
		return err
	}
	var key hexutil.Bytes
	if raw, ok := fields["pubkey"]; ok {
		if err := json.Unmarshal(raw, &key); err != nil {
			return err
		}
	} else {
		key = make([]byte, blsValidatorLayout.PubKeySize)
	}
	switch len(key) {
	case blsValidatorLayout.PubKeySize:
		for _, name := range []string{"version", "vrf_root", "execution_address", "max_effective_balance"} {
			if _, ok := fields[name]; ok {
				return fmt.Errorf("validator json: %s is not part of the BLS layout", name)
			}
		}
		var tmp blsValidatorJSON
		if err := json.Unmarshal(input, &tmp); err != nil {
			return err
		}
		*v = NewValidator()
		v.SetPublicKeyBytes(key)
		v.SetWithdrawalCredentials(tmp.WithdrawalCredentials)
		v.setJSONTail(tmp.validatorJSONTail)
	case pqValidatorLayout.PubKeySize:
		for _, name := range []string{"version", "vrf_root", "execution_address", "max_effective_balance"} {
			if _, ok := fields[name]; !ok {
				return fmt.Errorf("validator json: %s is missing", name)
			}
		}
		if _, ok := fields["withdrawal_credentials"]; ok {
			return errors.New("validator json: withdrawal_credentials is not part of the Izar layout")
		}
		var tmp izarValidatorJSON
		if err := json.Unmarshal(input, &tmp); err != nil {
			return err
		}
		*v = NewValidatorPQ()
		v.SetVersion(tmp.Version)
		v.SetPublicKeyBytes(key)
		v.SetVrfRoot(tmp.VrfRoot)
		v.SetExecutionAddress(tmp.ExecutionAddress)
		v.SetMaxEffectiveBalance(tmp.MaxEffectiveBalance)
		v.setJSONTail(tmp.validatorJSONTail)
	default:
		return fmt.Errorf("validator json: unsupported public key size %d", len(key))
	}
	return nil
}
