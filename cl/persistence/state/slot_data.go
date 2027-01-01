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
	"encoding/binary"
	"errors"
	"io"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	ssz2 "github.com/erigontech/erigon/cl/ssz"
	"github.com/erigontech/erigon/common"
)

type SlotData struct {
	// Block Header and Execution Headers can be retrieved from block snapshots
	Version clparams.StateVersion
	// Lengths
	ValidatorLength uint64
	Eth1DataLength  uint64
	// Phase0
	Eth1Data         *cltypes.Eth1Data
	Eth1DepositIndex uint64
	Fork             *cltypes.Fork
	// Capella
	NextWithdrawalIndex          uint64
	NextWithdrawalValidatorIndex uint64
	// Electra
	DepositRequestsStartIndex     uint64
	DepositBalanceToConsume       uint64
	ExitBalanceToConsume          uint64
	EarliestExitEpoch             uint64
	ConsolidationBalanceToConsume uint64
	EarliestConsolidationEpoch    uint64
	// GLOAS (EIP-7732)
	NextWithdrawalBuilderIndex uint64
	LatestBlockHash            common.Hash

	// BlockRewards for proposer
	AttestationsRewards  uint64
	SyncAggregateRewards uint64
	ProposerSlashings    uint64
	AttesterSlashings    uint64
}

func SlotDataFromBeaconState(s *state.CachingBeaconState) *SlotData {
	justificationCopy := &cltypes.JustificationBits{}
	jj := s.JustificationBits()
	copy(justificationCopy[:], jj[:])
	return &SlotData{
		ValidatorLength: uint64(s.ValidatorLength()),
		Eth1DataLength:  uint64(s.Eth1DataVotes().Len()),

		Version:                      s.Version(),
		Eth1Data:                     s.Eth1Data(),
		Eth1DepositIndex:             s.Eth1DepositIndex(),
		NextWithdrawalIndex:          s.NextWithdrawalIndex(),
		NextWithdrawalValidatorIndex: s.NextWithdrawalValidatorIndex(),
		// Electra
		DepositRequestsStartIndex:     s.DepositRequestsStartIndex(),
		DepositBalanceToConsume:       s.DepositBalanceToConsume(),
		ExitBalanceToConsume:          s.ExitBalanceToConsume(),
		EarliestExitEpoch:             s.EarliestExitEpoch(),
		ConsolidationBalanceToConsume: s.ConsolidationBalanceToConsume(),
		EarliestConsolidationEpoch:    s.EarliestConsolidationEpoch(),
		// GLOAS
		NextWithdrawalBuilderIndex: s.GetNextWithdrawalBuilderIndex(),
		LatestBlockHash:            s.GetLatestBlockHash(),
		Fork:                       s.Fork(),
	}
}

// Serialize serializes the state into a byte slice with zstd compression.
func (m *SlotData) Serialize(w io.Writer) error {
	buf, err := ssz2.MarshalSSZ(nil, m.getSchema()...)
	if err != nil {
		return err
	}
	lenB := make([]byte, 8)
	binary.BigEndian.PutUint64(lenB, uint64(len(buf)))
	if _, err = w.Write([]byte{byte(m.Version)}); err != nil {
		return err
	}
	if _, err = w.Write(lenB); err != nil {
		return err
	}
	_, err = w.Write(buf)
	if err != nil {
		return err
	}
	return nil
}

// Deserialize deserializes the state from a byte slice with zstd compression.
func (m *SlotData) Deserialize(r io.Reader) error {
	var header [9]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return err
	}
	version := clparams.StateVersion(header[0])
	length := binary.BigEndian.Uint64(header[1:])
	prefix, err := slotDataPrefixSize(version, length)
	if err != nil {
		return err
	}
	buf := make([]byte, prefix)
	if _, err := io.ReadFull(r, buf); err != nil {
		if errors.Is(err, io.EOF) {
			return io.ErrUnexpectedEOF
		}
		return err
	}
	if err := validateSlotDataQueues(buf, slotDataPayloadSizes[version], length); err != nil {
		return err
	}
	if length > prefix {
		if _, err := io.CopyN(io.Discard, r, int64(length-prefix)); err != nil {
			if errors.Is(err, io.EOF) {
				return io.ErrUnexpectedEOF
			}
			return err
		}
	}
	return m.decode(version, buf)
}

func (m *SlotData) decode(version clparams.StateVersion, payload []byte) error {
	*m = SlotData{Version: version, Eth1Data: &cltypes.Eth1Data{}, Fork: &cltypes.Fork{}}
	return ssz2.UnmarshalSSZ(payload[:slotDataPayloadSizes[version]], int(version), m.getSchema()...)
}

func (m *SlotData) getSchema() []any {
	schema := []any{m.Eth1Data, m.Fork, &m.Eth1DepositIndex, &m.ValidatorLength, &m.Eth1DataLength, &m.AttestationsRewards, &m.SyncAggregateRewards, &m.ProposerSlashings, &m.AttesterSlashings}
	if m.Version >= clparams.CapellaVersion {
		schema = append(schema, &m.NextWithdrawalIndex, &m.NextWithdrawalValidatorIndex)
	}

	if m.Version >= clparams.ElectraVersion {
		schema = append(
			schema,
			&m.DepositRequestsStartIndex,
			&m.DepositBalanceToConsume,
			&m.ExitBalanceToConsume,
			&m.EarliestExitEpoch,
			&m.ConsolidationBalanceToConsume,
			&m.EarliestConsolidationEpoch,
		)
	}
	if m.Version >= clparams.GloasVersion {
		schema = append(
			schema,
			&m.NextWithdrawalBuilderIndex,
			m.LatestBlockHash[:],
		)
	}
	return schema
}
