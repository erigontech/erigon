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
	"fmt"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/merkle_tree"
	ssz2 "github.com/erigontech/erigon/cl/ssz"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/ssz"
	"github.com/erigontech/erigon/execution/types"
)

// ETH1Header represents the ethereum 1 header structure CL-side.
type Eth1Header struct {
	ParentHash    common.Hash      `json:"parent_hash"`
	FeeRecipient  common.Address   `json:"fee_recipient"`
	StateRoot     common.Hash      `json:"state_root"`
	ReceiptsRoot  common.Hash      `json:"receipts_root"`
	LogsBloom     types.Bloom      `json:"logs_bloom"`
	PrevRandao    common.Hash      `json:"prev_randao"`
	BlockNumber   uint64           `json:"block_number,string"`
	GasLimit      uint64           `json:"gas_limit,string"`
	GasUsed       uint64           `json:"gas_used,string"`
	Time          uint64           `json:"time,string"`
	Extra         *solid.ExtraData `json:"extra_data"`
	BaseFeePerGas common.Hash      `json:"base_fee_per_gas"`
	// Extra fields
	BlockHash           common.Hash `json:"block_hash"`
	TransactionsRoot    common.Hash `json:"transactions_root"`
	WithdrawalsRoot     common.Hash `json:"withdrawals_root"`
	BlobGasUsed         uint64      `json:"blob_gas_used,string"`
	ExcessBlobGas       uint64      `json:"excess_blob_gas,string"`
	BlockAccessListRoot common.Hash `json:"block_access_list_root,omitempty"` // [New in Gloas:EIP7928]
	SlotNumber          uint64      `json:"slot_number,string"`               // [New in Gloas:EIP7843]
	// internals
	version         clparams.StateVersion
	versionInferred bool
}

// NewEth1Header creates new header with given version.
func NewEth1Header(version clparams.StateVersion) *Eth1Header {
	return &Eth1Header{
		version: version,
		Extra:   solid.NewExtraData(),
	}
}

func (h *Eth1Header) SetPreMergeTransactionsRoot() error {
	if h.BlockHash != (common.Hash{}) || h.TransactionsRoot != (common.Hash{}) {
		return nil
	}
	root, err := (&solid.TransactionsSSZ{}).HashSSZ()
	if err != nil {
		return err
	}
	h.TransactionsRoot = root
	return nil
}

func (h *Eth1Header) SetVersion(v clparams.StateVersion) {
	h.version = v
	h.versionInferred = false
}

func (h *Eth1Header) Copy() *Eth1Header {
	copied := *h
	copied.Extra = solid.NewExtraData()
	if h.Extra != nil {
		copied.Extra.SetBytes(h.Extra.Bytes())
	}
	// BlockAccessListRoot and SlotNumber are value types, copied by *h above.
	return &copied
}

// Capella converts the header to capella version.
func (h *Eth1Header) Capella() {
	h.SetVersion(clparams.CapellaVersion)
	h.WithdrawalsRoot = common.Hash{}
}

// Deneb converts the header to deneb version.
func (h *Eth1Header) Deneb() {
	h.SetVersion(clparams.DenebVersion)
	h.BlobGasUsed = 0
	h.ExcessBlobGas = 0
}

func (h *Eth1Header) IsZero() bool {
	if h.Extra == nil {
		h.Extra = solid.NewExtraData()
	}
	return h.ParentHash == common.Hash{} && h.FeeRecipient == common.Address{} && h.StateRoot == common.Hash{} &&
		h.ReceiptsRoot == common.Hash{} && h.LogsBloom == types.Bloom{} && h.PrevRandao == common.Hash{} && h.BlockNumber == 0 &&
		h.GasLimit == 0 && h.GasUsed == 0 && h.Time == 0 && h.Extra.EncodingSizeSSZ() == 0 && h.BaseFeePerGas == [32]byte{} &&
		h.BlockHash == common.Hash{} && h.TransactionsRoot == common.Hash{} && h.WithdrawalsRoot == common.Hash{} &&
		h.BlobGasUsed == 0 && h.ExcessBlobGas == 0 &&
		h.BlockAccessListRoot == common.Hash{} && h.SlotNumber == 0
}

// EncodeSSZ encodes the header in SSZ format.
func (h *Eth1Header) EncodeSSZ(dst []byte) ([]byte, error) {
	return ssz2.MarshalSSZ(dst, h.getSchema()...)
}

// DecodeSSZ decodes given SSZ slice.
func (h *Eth1Header) DecodeSSZ(buf []byte, version int) error {
	h.SetVersion(clparams.StateVersion(version))
	if len(buf) < h.EncodingSizeSSZ() {
		return fmt.Errorf("[Eth1Header] err: %w", ssz.ErrLowBufferSize)
	}
	return ssz2.UnmarshalSSZ(buf, version, h.getSchema()...)
}

// EncodingSizeSSZ returns the ssz encoded size in bytes for the Header object
func (h *Eth1Header) EncodingSizeSSZ() int {
	size := 536

	if h.version >= clparams.CapellaVersion {
		size += 32
	}

	if h.version >= clparams.DenebVersion {
		size += 8 * 2 // BlobGasUsed + ExcessBlobGas
	}
	if h.Extra == nil {
		h.Extra = solid.NewExtraData()
	}

	return size + h.Extra.EncodingSizeSSZ()
}

// HashSSZ encodes the header in SSZ tree format.
func (h *Eth1Header) HashSSZ() ([32]byte, error) {
	return merkle_tree.HashTreeRoot(h.getSchema()...)
}

func (h *Eth1Header) getSchema() []any {
	s := []any{
		h.ParentHash[:], h.FeeRecipient[:], h.StateRoot[:], h.ReceiptsRoot[:], h.LogsBloom[:],
		h.PrevRandao[:], &h.BlockNumber, &h.GasLimit, &h.GasUsed, &h.Time, h.Extra, h.BaseFeePerGas[:], h.BlockHash[:], h.TransactionsRoot[:],
	}
	if h.version >= clparams.CapellaVersion {
		s = append(s, h.WithdrawalsRoot[:])
	}
	if h.version >= clparams.DenebVersion {
		s = append(s, &h.BlobGasUsed, &h.ExcessBlobGas)
	}
	return s
}

func (h *Eth1Header) Static() bool {
	return false
}

func (h *Eth1Header) MarshalJSON() ([]byte, error) {
	baseFeePerGas := new(uint256.Int)
	_ = baseFeePerGas.UnmarshalSSZ(h.BaseFeePerGas[:])

	type basePayload struct {
		ParentHash       common.Hash      `json:"parent_hash"`
		FeeRecipient     common.Address   `json:"fee_recipient"`
		StateRoot        common.Hash      `json:"state_root"`
		ReceiptsRoot     common.Hash      `json:"receipts_root"`
		LogsBloom        types.Bloom      `json:"logs_bloom"`
		PrevRandao       common.Hash      `json:"prev_randao"`
		BlockNumber      uint64           `json:"block_number,string"`
		GasLimit         uint64           `json:"gas_limit,string"`
		GasUsed          uint64           `json:"gas_used,string"`
		Time             uint64           `json:"timestamp,string"`
		Extra            *solid.ExtraData `json:"extra_data"`
		BaseFeePerGas    string           `json:"base_fee_per_gas"`
		BlockHash        common.Hash      `json:"block_hash"`
		TransactionsRoot common.Hash      `json:"transactions_root"`
		WithdrawalsRoot  *common.Hash     `json:"withdrawals_root,omitempty"`
		BlobGasUsed      *uint64          `json:"blob_gas_used,string,omitempty"`
		ExcessBlobGas    *uint64          `json:"excess_blob_gas,string,omitempty"`
	}
	base := basePayload{
		ParentHash:       h.ParentHash,
		FeeRecipient:     h.FeeRecipient,
		StateRoot:        h.StateRoot,
		ReceiptsRoot:     h.ReceiptsRoot,
		LogsBloom:        h.LogsBloom,
		PrevRandao:       h.PrevRandao,
		BlockNumber:      h.BlockNumber,
		GasLimit:         h.GasLimit,
		GasUsed:          h.GasUsed,
		Time:             h.Time,
		Extra:            h.Extra,
		BaseFeePerGas:    baseFeePerGas.Dec(),
		BlockHash:        h.BlockHash,
		TransactionsRoot: h.TransactionsRoot,
	}
	if h.version == 0 || h.version >= clparams.CapellaVersion {
		base.WithdrawalsRoot = &h.WithdrawalsRoot
	}
	if h.version == 0 || h.version >= clparams.DenebVersion {
		base.BlobGasUsed = &h.BlobGasUsed
		base.ExcessBlobGas = &h.ExcessBlobGas
	}

	return json.Marshal(base)
}

func (h *Eth1Header) UnmarshalJSON(data []byte) error {
	var aux struct {
		ParentHash          common.Hash     `json:"parent_hash"`
		FeeRecipient        common.Address  `json:"fee_recipient"`
		StateRoot           common.Hash     `json:"state_root"`
		ReceiptsRoot        common.Hash     `json:"receipts_root"`
		LogsBloom           hexutil.Bytes   `json:"logs_bloom"`
		PrevRandao          common.Hash     `json:"prev_randao"`
		BlockNumber         uint64          `json:"block_number,string"`
		GasLimit            uint64          `json:"gas_limit,string"`
		GasUsed             uint64          `json:"gas_used,string"`
		Time                uint64          `json:"timestamp,string"`
		Extra               hexutil.Bytes   `json:"extra_data"`
		BaseFeePerGas       string          `json:"base_fee_per_gas"`
		BlockHash           common.Hash     `json:"block_hash"`
		TransactionsRoot    common.Hash     `json:"transactions_root"`
		WithdrawalsRoot     json.RawMessage `json:"withdrawals_root"`
		BlobGasUsed         *uint64         `json:"blob_gas_used,string"`
		ExcessBlobGas       *uint64         `json:"excess_blob_gas,string"`
		BlockAccessListRoot common.Hash     `json:"block_access_list_root"`
		SlotNumber          uint64          `json:"slot_number,string"`
	}
	if err := json.Unmarshal(data, &aux); err != nil {
		return err
	}
	var withdrawalsRoot common.Hash
	if aux.WithdrawalsRoot != nil {
		if err := withdrawalsRoot.UnmarshalJSON(aux.WithdrawalsRoot); err != nil {
			return err
		}
	}
	extra := solid.NewExtraData()
	extra.SetBytes(aux.Extra)
	h.ParentHash = aux.ParentHash
	h.FeeRecipient = aux.FeeRecipient
	h.StateRoot = aux.StateRoot
	h.ReceiptsRoot = aux.ReceiptsRoot
	h.LogsBloom = types.BytesToBloom(aux.LogsBloom)
	h.PrevRandao = aux.PrevRandao
	h.BlockNumber = aux.BlockNumber
	h.GasLimit = aux.GasLimit
	h.GasUsed = aux.GasUsed
	h.Time = aux.Time
	h.Extra = extra
	tmp := uint256.NewInt(0)
	if err := tmp.SetFromDecimal(aux.BaseFeePerGas); err != nil {
		return err
	}
	_, _ = tmp.MarshalSSZAppend(h.BaseFeePerGas[:0])
	h.BlockHash = aux.BlockHash
	h.TransactionsRoot = aux.TransactionsRoot
	h.WithdrawalsRoot = withdrawalsRoot
	h.BlobGasUsed = common.Deref(aux.BlobGasUsed)
	h.ExcessBlobGas = common.Deref(aux.ExcessBlobGas)
	h.BlockAccessListRoot = aux.BlockAccessListRoot
	h.SlotNumber = aux.SlotNumber
	if h.version == 0 || h.versionInferred {
		h.versionInferred = true
		switch {
		case aux.BlobGasUsed != nil || aux.ExcessBlobGas != nil:
			h.version = clparams.DenebVersion
		case aux.WithdrawalsRoot != nil:
			h.version = clparams.CapellaVersion
		default:
			h.version = clparams.BellatrixVersion
		}
	}
	return nil
}
