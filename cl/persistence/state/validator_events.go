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

package state_accessors

import (
	"bytes"
	"encoding/binary"
	"errors"
	"sync"

	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/length"
)

// THIS IS EXPERMIENTAL, IT MAY CHANGE

var ErrUnknownEvent = errors.New("unknown event")

type stateEvent int64

const (
	addValidator stateEvent = iota
	changeExitEpoch
	changeWithdrawableEpoch
	changeWithdrawalCredentials
	changeActivationEpoch
	changeActivationEligibilityEpoch
	changeSlashed
	addValidatorPQ
	changeMaxEffectiveBalance
)

type StateEvents struct {
	buf []byte
	mu  sync.Mutex
}

func NewStateEvents() *StateEvents {
	return &StateEvents{}
}

func NewStateEventsFromBytes(buf []byte) *StateEvents {
	return &StateEvents{buf: bytes.Clone(buf)}
}

func (se *StateEvents) AddValidator(validatorIndex uint64, validator solid.ValidatorView) {
	se.mu.Lock()
	defer se.mu.Unlock()
	event := addValidator
	if len(validator.PublicKeyBytes()) == length.Bytes40 {
		event = addValidatorPQ
	}
	se.buf = append(se.buf, byte(event))
	se.buf = binary.BigEndian.AppendUint64(se.buf, validatorIndex)
	se.buf, _ = validator.EncodeSSZ(se.buf)
}

func (se *StateEvents) ChangeExitEpoch(validatorIndex uint64, exitEpoch uint64) {
	se.mu.Lock()
	defer se.mu.Unlock()
	se.buf = append(se.buf, byte(changeExitEpoch))
	se.buf = binary.BigEndian.AppendUint64(se.buf, validatorIndex)
	se.buf = binary.BigEndian.AppendUint64(se.buf, exitEpoch)
}

func (se *StateEvents) ChangeWithdrawableEpoch(validatorIndex uint64, withdrawableEpoch uint64) {
	se.mu.Lock()
	defer se.mu.Unlock()
	se.buf = append(se.buf, byte(changeWithdrawableEpoch))
	se.buf = binary.BigEndian.AppendUint64(se.buf, validatorIndex)
	se.buf = binary.BigEndian.AppendUint64(se.buf, withdrawableEpoch)
}

func (se *StateEvents) ChangeWithdrawalCredentials(validatorIndex uint64, withdrawalCredentials common.Hash) {
	se.mu.Lock()
	defer se.mu.Unlock()
	se.buf = append(se.buf, byte(changeWithdrawalCredentials))
	se.buf = binary.BigEndian.AppendUint64(se.buf, validatorIndex)
	se.buf = append(se.buf, withdrawalCredentials[:]...)
}

func (se *StateEvents) ChangeActivationEpoch(validatorIndex uint64, activationEpoch uint64) {
	se.mu.Lock()
	defer se.mu.Unlock()
	se.buf = append(se.buf, byte(changeActivationEpoch))
	se.buf = binary.BigEndian.AppendUint64(se.buf, validatorIndex)
	se.buf = binary.BigEndian.AppendUint64(se.buf, activationEpoch)
}

func (se *StateEvents) ChangeActivationEligibilityEpoch(validatorIndex uint64, activationEligibilityEpoch uint64) {
	se.mu.Lock()
	defer se.mu.Unlock()
	se.buf = append(se.buf, byte(changeActivationEligibilityEpoch))
	se.buf = binary.BigEndian.AppendUint64(se.buf, validatorIndex)
	se.buf = binary.BigEndian.AppendUint64(se.buf, activationEligibilityEpoch)
}

func (se *StateEvents) ChangeSlashed(validatorIndex uint64, slashed bool) {
	se.mu.Lock()
	defer se.mu.Unlock()
	se.buf = append(se.buf, byte(changeSlashed))
	se.buf = binary.BigEndian.AppendUint64(se.buf, validatorIndex)
	se.buf = append(se.buf, byte(0))
	if slashed {
		se.buf[len(se.buf)-1] = byte(1)
	}
}

func (se *StateEvents) ChangeMaxEffectiveBalance(validatorIndex uint64, maxEffectiveBalance uint64) {
	se.mu.Lock()
	defer se.mu.Unlock()
	se.buf = append(se.buf, byte(changeMaxEffectiveBalance))
	se.buf = binary.BigEndian.AppendUint64(se.buf, validatorIndex)
	se.buf = binary.BigEndian.AppendUint64(se.buf, maxEffectiveBalance)
}

func (se *StateEvents) CopyBytes() []byte {
	se.mu.Lock()
	defer se.mu.Unlock()
	return bytes.Clone(se.buf)
}

func (se *StateEvents) Reset() {
	se.mu.Lock()
	defer se.mu.Unlock()
	se.buf = se.buf[:0]
}

// ReplayEvents replays the events in the buffer and will return the err on handler failure
func ReplayEvents(onAddValidator func(validatorIndex uint64, validator solid.ValidatorView) error,
	onChangeExitEpoch func(validatorIndex uint64, exitEpoch uint64) error,
	onChangeWithdrawableEpoch func(validatorIndex uint64, withdrawableEpoch uint64) error,
	onChangeWithdrawalCredentials func(validatorIndex uint64, withdrawalCredentials common.Hash) error,
	onChangeActivationEpoch func(validatorIndex uint64, activationEpoch uint64) error,
	onChangeActivationEligibilityEpoch func(validatorIndex uint64, activationEligibilityEpoch uint64) error,
	onChangeSlashed func(validatorIndex uint64, slashed bool) error,
	onChangeMaxEffectiveBalance func(validatorIndex uint64, maxEffectiveBalance uint64) error,
	e *StateEvents,
) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	buf := e.buf
	for len(buf) > 0 {
		event := stateEvent(buf[0])
		buf = buf[1:]
		switch event {
		case addValidator, addValidatorPQ:
			size := solid.ValidatorSize
			if event == addValidatorPQ {
				size = solid.ValidatorSizePQ
			}
			validatorIndex := binary.BigEndian.Uint64(buf)
			buf = buf[8:]
			validator := solid.Validator(buf[:size]).View()
			buf = buf[size:]
			if err := onAddValidator(validatorIndex, validator); err != nil {
				return err
			}
		case changeExitEpoch:
			validatorIndex := binary.BigEndian.Uint64(buf)
			buf = buf[8:]
			exitEpoch := binary.BigEndian.Uint64(buf)
			buf = buf[8:]
			if err := onChangeExitEpoch(validatorIndex, exitEpoch); err != nil {
				return err
			}
		case changeWithdrawableEpoch:
			validatorIndex := binary.BigEndian.Uint64(buf)
			buf = buf[8:]
			withdrawableEpoch := binary.BigEndian.Uint64(buf)
			buf = buf[8:]
			if err := onChangeWithdrawableEpoch(validatorIndex, withdrawableEpoch); err != nil {
				return err
			}
		case changeWithdrawalCredentials:
			validatorIndex := binary.BigEndian.Uint64(buf)
			buf = buf[8:]
			var withdrawalCredentials [32]byte
			copy(withdrawalCredentials[:], buf)
			buf = buf[32:]
			if err := onChangeWithdrawalCredentials(validatorIndex, withdrawalCredentials); err != nil {
				return err
			}
		case changeActivationEpoch:
			validatorIndex := binary.BigEndian.Uint64(buf)
			buf = buf[8:]
			activationEpoch := binary.BigEndian.Uint64(buf)
			buf = buf[8:]
			if err := onChangeActivationEpoch(validatorIndex, activationEpoch); err != nil {
				return err
			}
		case changeActivationEligibilityEpoch:
			validatorIndex := binary.BigEndian.Uint64(buf)
			buf = buf[8:]
			activationEligibilityEpoch := binary.BigEndian.Uint64(buf)
			buf = buf[8:]
			if err := onChangeActivationEligibilityEpoch(validatorIndex, activationEligibilityEpoch); err != nil {
				return err
			}
		case changeSlashed:
			validatorIndex := binary.BigEndian.Uint64(buf)
			buf = buf[8:]
			slashed := buf[0] == 1
			buf = buf[1:]
			if err := onChangeSlashed(validatorIndex, slashed); err != nil {
				return err
			}
		case changeMaxEffectiveBalance:
			validatorIndex := binary.BigEndian.Uint64(buf)
			buf = buf[8:]
			maxEffectiveBalance := binary.BigEndian.Uint64(buf)
			buf = buf[8:]
			if err := onChangeMaxEffectiveBalance(validatorIndex, maxEffectiveBalance); err != nil {
				return err
			}
		default:
			return ErrUnknownEvent
		}
	}
	return nil
}
