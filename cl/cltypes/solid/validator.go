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
	"encoding/hex"
	"encoding/json"
	"strconv"

	"github.com/erigontech/erigon/cl/merkle_tree"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/clonable"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/ssz"
)

// PublicKey 48
// WithdrawalCredentials 32
// EffectiveBalance 8
// Slashed 1
// ActivationEligibilityEpoch 8
// ActivationEpoch 8
// ExitEpoch 8
// WithdrawableEpoch 8
//
// total: 121
const ValidatorSize = 48 + 32 + 8 + 1 + 8 + 8 + 8 + 8

const validatorJSONMaxSize = 440

// The Validator type represents an Ethereum 2.0 validator.
// It is stored as a flat buffer, which is a serialized representation of the struct.
// A flat buffer enables efficient read and write operations, as well as memory storage, without the need for serialization or deserialization.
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

func (v ValidatorView) PublicKey() [48]byte {
	return Validator(v.b).PublicKey()
}

// PublicKeyBytes aliases the registry: callers must not write to it, and it is valid only until the state is next written.
func (v ValidatorView) PublicKeyBytes() []byte {
	return v.b[:48:48]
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

func (v ValidatorView) AppendJSON(dst []byte) []byte {
	dst = append(dst, `{"pubkey":"0x`...)
	dst = hex.AppendEncode(dst, v.PublicKeyBytes())
	dst = append(dst, `","withdrawal_credentials":"0x`...)
	credentials := v.WithdrawalCredentials()
	dst = hex.AppendEncode(dst, credentials[:])
	dst = append(dst, `","effective_balance":"`...)
	dst = strconv.AppendUint(dst, v.EffectiveBalance(), 10)
	dst = append(dst, `","slashed":`...)
	dst = strconv.AppendBool(dst, v.Slashed())
	dst = append(dst, `,"activation_eligibility_epoch":"`...)
	dst = strconv.AppendUint(dst, v.ActivationEligibilityEpoch(), 10)
	dst = append(dst, `","activation_epoch":"`...)
	dst = strconv.AppendUint(dst, v.ActivationEpoch(), 10)
	dst = append(dst, `","exit_epoch":"`...)
	dst = strconv.AppendUint(dst, v.ExitEpoch(), 10)
	dst = append(dst, `","withdrawable_epoch":"`...)
	dst = strconv.AppendUint(dst, v.WithdrawableEpoch(), 10)
	return append(dst, `"}`...)
}

func (v ValidatorView) MarshalJSON() ([]byte, error) {
	return v.AppendJSON(make([]byte, 0, validatorJSONMaxSize)), nil
}

func NewValidator() Validator {
	return make([]byte, ValidatorSize)
}

// NewValidatorFromParameters creates a new Validator object from the provided parameters.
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

func (v Validator) CopyTo(dst Validator) {
	copy(dst[:], v[:])
}

func (v Validator) HashSSZ() ([32]byte, error) {
	hashBuffer := make([]byte, 8*32)
	if err := v.CopyHashBufferTo(hashBuffer); err != nil {
		return [32]byte{}, err
	}
	hashBuffer = hashBuffer[:(8 * 32)]
	if err := merkle_tree.MerkleRootFromFlatLeaves(hashBuffer, hashBuffer); err != nil {
		return [32]byte{}, err
	}
	return common.BytesToHash(hashBuffer[:length.Hash]), nil
}

func (v Validator) EncodeSSZ(dst []byte) ([]byte, error) {
	return append(dst, v[:]...), nil
}

func (v Validator) DecodeSSZ(buf []byte, _ int) error {
	if len(buf) < v.EncodingSizeSSZ() {
		return ssz.ErrLowBufferSize
	}
	copy(v[:], buf)
	return nil
}

func (v Validator) Clone() clonable.Clonable {
	return NewValidator()
}

func (v Validator) EncodingSizeSSZ() int {
	return 121
}

func (v Validator) PublicKey() (o [48]byte) {
	copy(o[:], v[:48])
	return
}

func (v Validator) WithdrawalCredentials() (o common.Hash) {
	copy(o[:], v[48:80])
	return
}

func (v Validator) EffectiveBalance() uint64 {
	return binary.LittleEndian.Uint64(v[80:88])
}

func (v Validator) Slashed() bool {
	return v[88] != 0
}

func (v Validator) ActivationEligibilityEpoch() uint64 {
	return binary.LittleEndian.Uint64(v[89:97])
}

func (v Validator) ActivationEpoch() uint64 {
	return binary.LittleEndian.Uint64(v[97:105])
}

func (v Validator) ExitEpoch() uint64 {
	return binary.LittleEndian.Uint64(v[105:113])
}

func (v Validator) WithdrawableEpoch() uint64 {
	return binary.LittleEndian.Uint64(v[113:121])
}

func (v Validator) CopyHashBufferTo(o []byte) error {
	for i := range 64 {
		o[i] = 0
	}
	copy(o[:64], v[:48])
	err := merkle_tree.InPlaceRoot(o[:64])
	if err != nil {
		return err
	}
	copy(o[32:64], v[48:80])
	copy(o[64:96], v[80:88])
	o[96] = v[88]
	copy(o[128:160], v[89:97])
	copy(o[160:192], v[97:105])
	copy(o[192:224], v[105:113])
	copy(o[224:256], v[113:121])
	return nil
}

func (v Validator) SetPublicKey(o [48]byte) {
	copy(v[:48], o[:])
}

func (v Validator) SetWithdrawalCredentials(o common.Hash) {
	copy(v[48:80], o[:])
}

func (v Validator) SetEffectiveBalance(i uint64) {
	binary.LittleEndian.PutUint64(v[80:88], i)
}

func (v Validator) SetSlashed(b bool) {
	if b {
		v[88] = 1
		return
	}
	v[88] = 0
}

func (v Validator) SetActivationEligibilityEpoch(i uint64) {
	binary.LittleEndian.PutUint64(v[89:97], i)
}

func (v Validator) SetActivationEpoch(i uint64) {
	binary.LittleEndian.PutUint64(v[97:105], i)
}

func (v Validator) SetExitEpoch(i uint64) {
	binary.LittleEndian.PutUint64(v[105:113], i)
}

func (v Validator) SetWithdrawableEpoch(i uint64) {
	binary.LittleEndian.PutUint64(v[113:121], i)
}

// Active returns if validator is active for given epoch
func (v Validator) Active(epoch uint64) bool {
	return v.ActivationEpoch() <= epoch && epoch < v.ExitEpoch()
}

func (v Validator) IsSlashable(epoch uint64) bool {
	return !v.Slashed() && (v.ActivationEpoch() <= epoch) && (epoch < v.WithdrawableEpoch())
}

func (v Validator) MarshalJSON() ([]byte, error) {
	return v.View().MarshalJSON()
}

func (v *Validator) UnmarshalJSON(input []byte) error {
	var tmp struct {
		PublicKey                  common.Bytes48 `json:"pubkey"`
		WithdrawalCredentials      common.Hash    `json:"withdrawal_credentials"`
		EffectiveBalance           uint64         `json:"effective_balance,string"`
		Slashed                    bool           `json:"slashed"`
		ActivationEligibilityEpoch uint64         `json:"activation_eligibility_epoch,string"`
		ActivationEpoch            uint64         `json:"activation_epoch,string"`
		ExitEpoch                  uint64         `json:"exit_epoch,string"`
		WithdrawableEpoch          uint64         `json:"withdrawable_epoch,string"`
	}
	if err := json.Unmarshal(input, &tmp); err != nil {
		return err
	}
	*v = NewValidatorFromParameters(tmp.PublicKey, tmp.WithdrawalCredentials, tmp.EffectiveBalance, tmp.Slashed, tmp.ActivationEligibilityEpoch, tmp.ActivationEpoch, tmp.ExitEpoch, tmp.WithdrawableEpoch)
	return nil
}
