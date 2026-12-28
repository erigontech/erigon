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

package state_accessors

import (
	"encoding/binary"
	"fmt"
	"io"
	"math"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	ssz2 "github.com/erigontech/erigon/cl/ssz"
)

var slotDataPayloadSizes = func() [clparams.HighestStateVersion + 1]uint64 {
	var sizes [clparams.HighestStateVersion + 1]uint64
	row := SlotData{Eth1Data: &cltypes.Eth1Data{}, Fork: &cltypes.Fork{}}
	for version := range sizes {
		row.Version = clparams.StateVersion(version)
		sizes[version] = fixedCaplinRowSize(row.getSchema())
	}
	return sizes
}()

var epochDataBasePayloadSize = fixedCaplinRowSize((&EpochData{JustificationBits: &cltypes.JustificationBits{}}).getSchema())

func fixedCaplinRowSize(schema []any) uint64 {
	var size uint64
	for _, field := range schema {
		switch field := field.(type) {
		case *uint64:
			size += 8
		case []byte:
			size += uint64(len(field))
		case ssz2.SizedObjectSSZ:
			if !field.Static() {
				panic(fmt.Sprintf("dynamic field %T in fixed Caplin state row", field))
			}
			size += uint64(field.EncodingSizeSSZ())
		default:
			panic(fmt.Sprintf("unsupported Caplin state row field %T", field))
		}
	}
	return size
}

const legacyElectraOffsets = 3 * 4

func slotDataPrefixSize(version clparams.StateVersion, length uint64) (uint64, error) {
	if version > clparams.HighestStateVersion {
		return 0, fmt.Errorf("unsupported state version %d", version)
	}
	fixed := slotDataPayloadSizes[version]
	if length == fixed {
		return fixed, nil
	}
	prefix := fixed + legacyElectraOffsets
	if version == clparams.ElectraVersion && length >= prefix && length <= math.MaxUint32 && (length-prefix)%8 == 0 {
		return prefix, nil
	}
	return 0, fmt.Errorf("slot payload length %d, expected %d", length, fixed)
}

func ValidateSlotDataWord(word []byte) error {
	if len(word) < 9 {
		return io.ErrUnexpectedEOF
	}
	version := clparams.StateVersion(word[0])
	payload := word[9:]
	length := binary.BigEndian.Uint64(word[1:9])
	if length != uint64(len(payload)) {
		return fmt.Errorf("declared payload length %d, got %d bytes", length, len(payload))
	}
	if _, err := slotDataPrefixSize(version, length); err != nil {
		return err
	}
	return validateSlotDataQueues(payload, slotDataPayloadSizes[version], length)
}

// Older Electra rows append three SSZ offsets and pending queue lists to the fixed fields.
func validateSlotDataQueues(payload []byte, fixedSize, length uint64) error {
	if length == fixedSize {
		return nil
	}
	itemSizes := [...]uint64{
		uint64((&solid.PendingDeposit{}).EncodingSizeSSZ()),
		uint64((&solid.PendingPartialWithdrawal{}).EncodingSizeSSZ()),
		uint64((&solid.PendingConsolidation{}).EncodingSizeSSZ()),
	}
	var offsets [4]uint64
	for i := range itemSizes {
		offsets[i] = uint64(binary.LittleEndian.Uint32(payload[fixedSize+uint64(i)*4:]))
	}
	offsets[3] = length
	if offsets[0] != fixedSize+legacyElectraOffsets {
		return fmt.Errorf("invalid first Electra queue offset %d", offsets[0])
	}
	for i, size := range itemSizes {
		if offsets[i+1] < offsets[i] || (offsets[i+1]-offsets[i])%size != 0 {
			return fmt.Errorf("invalid Electra queue %d offsets %d and %d", i, offsets[i], offsets[i+1])
		}
	}
	return nil
}

// IsPreUpgradeEpochBoundary reports whether slot is the exact positive Fulu fork slot,
// where the epoch row can hold the pre-upgrade (Electra) layout.
func IsPreUpgradeEpochBoundary(cfg *clparams.BeaconChainConfig, slot uint64) bool {
	return cfg.FuluForkEpoch != 0 && slot%cfg.SlotsPerEpoch == 0 && slot/cfg.SlotsPerEpoch == cfg.FuluForkEpoch
}

func ValidateEpochDataWord(word []byte, version clparams.StateVersion, cfg *clparams.BeaconChainConfig) error {
	if len(word) < 8 {
		return io.ErrUnexpectedEOF
	}
	if version > clparams.HighestStateVersion {
		return fmt.Errorf("unsupported state version %d", version)
	}
	expected := epochDataBasePayloadSize
	if version >= clparams.FuluVersion {
		if cfg == nil {
			return fmt.Errorf("beacon chain config is missing for version %s", version)
		}
		if cfg.SlotsPerEpoch == 0 || cfg.MinSeedLookahead == math.MaxUint64 ||
			cfg.MinSeedLookahead+1 > (math.MaxUint64-expected)/8/cfg.SlotsPerEpoch {
			return fmt.Errorf("invalid proposer lookahead size")
		}
		expected += 8 * (cfg.MinSeedLookahead + 1) * cfg.SlotsPerEpoch
	}
	length := binary.LittleEndian.Uint64(word[:8])
	if length != uint64(len(word)-8) {
		return fmt.Errorf("declared payload length %d, got %d bytes", length, len(word)-8)
	}
	if length != expected {
		return fmt.Errorf("epoch payload length %d, expected %d", length, expected)
	}
	return nil
}
