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

	"github.com/erigontech/erigon/cl/merkle_tree"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/clonable"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/ssz"
)

// A validator record is the public key, then (from PQ) the VRF root, then the
// fields from WithdrawalCredentials on, which end every record at the same
// distance from its end.
const (
	validatorTailSize = 32 + 8 + 1 + 8 + 8 + 8 + 8
	ValidatorSize     = 48 + validatorTailSize
	ValidatorSizePQ   = length.Bytes40 + length.Bytes40 + validatorTailSize
)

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

// PublicKeyBytes returns the public key field as stored: 48 bytes before PQ, 40 from PQ.
// It aliases the registry: callers must not write to it, and it is valid only until the state is next written.
func (v ValidatorView) PublicKeyBytes() []byte {
	n := pubkeySize(len(v.b))
	return v.b[:n:n]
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

func NewValidatorPQ() Validator {
	return make([]byte, ValidatorSizePQ)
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
	hashBuffer := make([]byte, v.hashLeaves()*32)
	if err := v.CopyHashBufferTo(hashBuffer); err != nil {
		return [32]byte{}, err
	}
	if err := merkle_tree.MerkleRootFromFlatLeaves(hashBuffer, hashBuffer); err != nil {
		return [32]byte{}, err
	}
	return common.BytesToHash(hashBuffer[:length.Hash]), nil
}

// hashLeaves is the leaf count of the container's merkle tree: 8 fields before PQ, 9 padded to 16 from PQ.
func (v Validator) hashLeaves() int {
	if len(v) == ValidatorSizePQ {
		return 16
	}
	return 8
}

// CopyHashBufferTo writes the hashLeaves() field chunks of v to o.
func (v Validator) CopyHashBufferTo(o []byte) error {
	clear(o[:v.hashLeaves()*32])
	c := 1
	if len(v) == ValidatorSizePQ {
		if err := bytesVectorRoot(o[:32], v[:length.Bytes40]); err != nil {
			return err
		}
		if err := bytesVectorRoot(o[32:64], v[length.Bytes40:2*length.Bytes40]); err != nil {
			return err
		}
		c = 2
	} else if err := bytesVectorRoot(o[:32], v[:length.Bytes48]); err != nil {
		return err
	}
	t, o := v.tail(), o[c*32:]
	copy(o[:32], v[t:t+32])
	copy(o[32:40], v[t+32:t+40])
	o[64] = v[t+40]
	for i := range 4 {
		copy(o[96+i*32:104+i*32], v[t+41+i*8:t+49+i*8])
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
	if len(v) == ValidatorSizePQ {
		return NewValidatorPQ()
	}
	return NewValidator()
}

func (v Validator) EncodingSizeSSZ() int {
	if len(v) == ValidatorSizePQ {
		return ValidatorSizePQ
	}
	return ValidatorSize
}

func pubkeySize(recordSize int) int {
	return recordSize - validatorTailSize - vrfRootSize(recordSize)
}

func vrfRootSize(recordSize int) int {
	if recordSize == ValidatorSizePQ {
		return length.Bytes40
	}
	return 0
}

// tail is the offset of WithdrawalCredentials.
func (v Validator) tail() int {
	return len(v) - validatorTailSize
}

// PublicKey returns the 48-byte public key. From PQ it is the XMSS key after 8 zero bytes, the form that
// execution requests use.
func (v Validator) PublicKey() (o [48]byte) {
	n := pubkeySize(len(v))
	copy(o[48-n:], v[:n])
	return
}

func (v Validator) XMSSPublicKey() (o common.Bytes40) {
	copy(o[:], v[:length.Bytes40])
	return
}

func (v Validator) VrfRoot() (o common.Bytes40) {
	copy(o[:], v[length.Bytes40:length.Bytes40+vrfRootSize(len(v))])
	return
}

func (v Validator) WithdrawalCredentials() (o common.Hash) {
	t := v.tail()
	copy(o[:], v[t:t+32])
	return
}

func (v Validator) EffectiveBalance() uint64 {
	t := v.tail()
	return binary.LittleEndian.Uint64(v[t+32 : t+40])
}

func (v Validator) Slashed() bool {
	return v[v.tail()+40] != 0
}

func (v Validator) ActivationEligibilityEpoch() uint64 {
	t := v.tail()
	return binary.LittleEndian.Uint64(v[t+41 : t+49])
}

func (v Validator) ActivationEpoch() uint64 {
	t := v.tail()
	return binary.LittleEndian.Uint64(v[t+49 : t+57])
}

func (v Validator) ExitEpoch() uint64 {
	t := v.tail()
	return binary.LittleEndian.Uint64(v[t+57 : t+65])
}

func (v Validator) WithdrawableEpoch() uint64 {
	t := v.tail()
	return binary.LittleEndian.Uint64(v[t+65 : t+73])
}

// SetPublicKey takes the key in the form that PublicKey returns.
func (v Validator) SetPublicKey(o [48]byte) {
	n := pubkeySize(len(v))
	copy(v[:n], o[48-n:])
}

func (v Validator) SetVrfRoot(o common.Bytes40) {
	copy(v[length.Bytes40:length.Bytes40+vrfRootSize(len(v))], o[:])
}

func (v Validator) SetWithdrawalCredentials(o common.Hash) {
	t := v.tail()
	copy(v[t:t+32], o[:])
}

func (v Validator) SetEffectiveBalance(i uint64) {
	t := v.tail()
	binary.LittleEndian.PutUint64(v[t+32:t+40], i)
}

func (v Validator) SetSlashed(b bool) {
	v[v.tail()+40] = 0
	if b {
		v[v.tail()+40] = 1
	}
}

func (v Validator) SetActivationEligibilityEpoch(i uint64) {
	t := v.tail()
	binary.LittleEndian.PutUint64(v[t+41:t+49], i)
}

func (v Validator) SetActivationEpoch(i uint64) {
	t := v.tail()
	binary.LittleEndian.PutUint64(v[t+49:t+57], i)
}

func (v Validator) SetExitEpoch(i uint64) {
	t := v.tail()
	binary.LittleEndian.PutUint64(v[t+57:t+65], i)
}

func (v Validator) SetWithdrawableEpoch(i uint64) {
	t := v.tail()
	binary.LittleEndian.PutUint64(v[t+65:t+73], i)
}

// Active returns if validator is active for given epoch
func (v Validator) Active(epoch uint64) bool {
	return v.ActivationEpoch() <= epoch && epoch < v.ExitEpoch()
}

func (v Validator) IsSlashable(epoch uint64) bool {
	return !v.Slashed() && (v.ActivationEpoch() <= epoch) && (epoch < v.WithdrawableEpoch())
}

func (v Validator) MarshalJSON() ([]byte, error) {
	var vrfRoot *common.Bytes40
	if vrfRootSize(len(v)) > 0 {
		root := v.VrfRoot()
		vrfRoot = &root
	}
	return json.Marshal(struct {
		PublicKey                  hexutil.Bytes   `json:"pubkey"`
		VrfRoot                    *common.Bytes40 `json:"vrf_root,omitempty"`
		WithdrawalCredentials      common.Hash     `json:"withdrawal_credentials"`
		EffectiveBalance           uint64          `json:"effective_balance,string"`
		Slashed                    bool            `json:"slashed"`
		ActivationEligibilityEpoch uint64          `json:"activation_eligibility_epoch,string"`
		ActivationEpoch            uint64          `json:"activation_epoch,string"`
		ExitEpoch                  uint64          `json:"exit_epoch,string"`
		WithdrawableEpoch          uint64          `json:"withdrawable_epoch,string"`
	}{
		PublicKey:                  hexutil.Bytes(v[:pubkeySize(len(v))]),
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
