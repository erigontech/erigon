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

package cltypes

import (
	"encoding/json"
	"errors"

	"github.com/erigontech/erigon/common"
)

// ValidatorRegistration is used as request payload for validator registration in builder client.
type ValidatorRegistration struct {
	Message   ValidatorRegistrationMessage `json:"message"`
	Signature common.Bytes96               `json:"signature"`
}

type ValidatorRegistrationMessage struct {
	FeeRecipient common.Address `json:"fee_recipient"`
	GasLimit     string         `json:"gas_limit"`
	Timestamp    string         `json:"timestamp"`
	PubKey       common.Bytes48 `json:"pubkey"`
}

func (r *ValidatorRegistration) UnmarshalJSON(data []byte) error {
	var value struct {
		Message   *ValidatorRegistrationMessage `json:"message"`
		Signature *common.Bytes96               `json:"signature"`
	}
	if err := json.Unmarshal(data, &value); err != nil {
		return err
	}
	if value.Message == nil || value.Signature == nil {
		return errors.New("validator registration is missing a required field")
	}
	*r = ValidatorRegistration{Message: *value.Message, Signature: *value.Signature}
	return nil
}

func (m *ValidatorRegistrationMessage) UnmarshalJSON(data []byte) error {
	var value struct {
		FeeRecipient *common.Address `json:"fee_recipient"`
		GasLimit     *string         `json:"gas_limit"`
		Timestamp    *string         `json:"timestamp"`
		PubKey       *common.Bytes48 `json:"pubkey"`
	}
	if err := json.Unmarshal(data, &value); err != nil {
		return err
	}
	if value.FeeRecipient == nil || value.GasLimit == nil || value.Timestamp == nil || value.PubKey == nil {
		return errors.New("validator registration message is missing a required field")
	}
	*m = ValidatorRegistrationMessage{FeeRecipient: *value.FeeRecipient, GasLimit: *value.GasLimit, Timestamp: *value.Timestamp, PubKey: *value.PubKey}
	return nil
}
