// Copyright 2014 The go-ethereum Authors
// (original work)
// Copyright 2024 The Erigon Authors
// (modifications)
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
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync/atomic"
	"unsafe"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/pool"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/rlp"
)

//(go:generate gencodec -type Receipt -field-override receiptMarshaling -out gen_receipt_json.go)

var errShortTypedReceipt = errors.New("typed receipt too short")

var (
	receiptStatusFailedRLP     = []byte{}
	receiptStatusSuccessfulRLP = []byte{0x01}
)

const (
	// ReceiptStatusFailed is the status code of a transaction if execution failed.
	ReceiptStatusFailed = uint64(0)

	// ReceiptStatusSuccessful is the status code of a transaction if execution succeeded.
	ReceiptStatusSuccessful = uint64(1)
	ReceiptStatusSkipped    = uint64(2)
)

type FrameReceipt struct {
	Status  uint64
	GasUsed mdgas.MdGas
	Logs    Logs
}

// Receipt represents the results of a transaction.
// DESCRIBED: docs/programmers_guide/guide.md#organising-ethereum-state-into-a-merkle-tree
type Receipt struct {
	// Consensus fields: These fields are defined by the Yellow Paper
	Type              uint8           `json:"type,omitempty"`
	PostState         []byte          `json:"root" codec:"1"`
	Status            uint64          `json:"status" codec:"2"`
	CumulativeGasUsed uint64          `json:"cumulativeGasUsed" gencodec:"required"`
	Bloom             Bloom           `json:"logsBloom"         gencodec:"required"`
	Logs              Logs            `json:"logs"              gencodec:"required"`
	Payer             *common.Address `json:"payer,omitempty"`
	FrameReceipts     []FrameReceipt  `json:"frameReceipts,omitempty"`

	// Implementation fields: These fields are added by geth when processing a transaction.
	// They are stored in the chain database.
	TxHash          common.Hash    `json:"transactionHash" gencodec:"required"`
	ContractAddress common.Address `json:"contractAddress"`
	GasUsed         uint64         `json:"gasUsed" gencodec:"required"`
	BlobGasUsed     uint64         `json:"blobGasUsed,omitempty"`

	// Inclusion information: These fields provide information about the inclusion of the
	// transaction corresponding to this receipt.
	BlockHash        common.Hash  `json:"blockHash,omitempty"`
	BlockNumber      *uint256.Int `json:"blockNumber,omitempty"`
	TransactionIndex uint         `json:"transactionIndex"`

	FirstLogIndexWithinBlock uint32 `json:"-"` // field which used to store in db and re-calc

	// derivedBloom caches LogsBloom; Bloom is never written because cached receipts are shared.
	derivedBloom atomic.Pointer[Bloom]
}

type receiptMarshaling struct {
	Type              hexutil.Uint64
	PostState         hexutil.Bytes
	Status            hexutil.Uint64
	CumulativeGasUsed hexutil.Uint64
	GasUsed           hexutil.Uint64
	BlobGasUsed       hexutil.Uint64
	BlockNumber       *hexutil.U256
	TransactionIndex  hexutil.Uint
}

// receiptRLP is the consensus encoding of a receipt.
type receiptRLP struct {
	PostStateOrStatus []byte
	CumulativeGasUsed uint64
	Bloom             Bloom
	Logs              []*Log
}

// encode writes the same bytes as rlp.Encode, without reflection and without buffering the whole receipt.
func (d *receiptRLP) encode(w io.Writer) error {
	b := rlp.NewEncodingBuf()
	defer b.Release()
	logs := Logs(d.Logs)
	logsLen := logs.payloadSize()
	payloadLen := rlp.StringLen(d.PostStateOrStatus) + rlp.U64Len(d.CumulativeGasUsed) + rlp.StringLen(d.Bloom[:]) + rlp.ListLen(logsLen)
	if err := rlp.EncodeListPrefix(payloadLen, w, b[:]); err != nil {
		return err
	}
	if err := rlp.EncodeString(d.PostStateOrStatus, w, b[:]); err != nil {
		return err
	}
	if err := rlp.EncodeU64(d.CumulativeGasUsed, w, b[:]); err != nil {
		return err
	}
	if err := rlp.EncodeString(d.Bloom[:], w, b[:]); err != nil {
		return err
	}
	return logs.encodeRLP(logsLen, w, b[:])
}

// receiptRLP69 is the eth/69 wire encoding for legacy and standard typed receipts.
// It includes the type in the list and omits the bloom filter. Frame receipts
// use a different payload with the payer and per-frame results.
type receiptRLP69 struct {
	Type              uint8
	PostStateOrStatus []byte
	CumulativeGasUsed uint64
	Logs              []*Log
}

// SetLogs preserves frame boundaries and shares log objects between the combined
// log list and frame receipts, so metadata updates apply to both.
// The input must keep the existing per-frame log counts and order.
func (r *Receipt) SetLogs(logs Logs) {
	r.Logs = logs
	for i := range r.FrameReceipts {
		if n := len(r.FrameReceipts[i].Logs); n > 0 {
			r.FrameReceipts[i].Logs = logs[:n:n]
			logs = logs[n:]
		}
	}
}

// EncodeRLP implements rlp.Encoder, and flattens the consensus fields of a receipt
// into an RLP stream. If no post state is present, byzantium fork is assumed.
func (r *Receipt) EncodeRLP(w io.Writer) error {
	data := &receiptRLP{r.statusEncoding(), r.CumulativeGasUsed, *r.LogsBloom(), r.Logs}
	if r.Type == LegacyTxType {
		return data.encode(w)
	}
	if r.Type != FrameTxType && !hasStandardReceiptPayload(r.Type) {
		return ErrTxTypeNotSupported
	}
	buf := pool.GetBuffer()
	defer pool.PutBuffer(buf)
	if err := r.encodeTyped(data, buf); err != nil {
		return err
	}
	return rlp.Encode(w, buf.Bytes())
}

// EncodeRLP69 writes the eth/69 receipt format without a bloom filter.
// Legacy and standard typed receipts encode [type, post-state-or-status, cumulative-gas, logs].
// Frame receipts encode [type, cumulative-gas, payer, frame-receipts].
func (r *Receipt) EncodeRLP69(w io.Writer) error {
	if r.Type == FrameTxType {
		return rlp.Encode(w, []any{r.Type, r.CumulativeGasUsed, r.Payer, r.FrameReceipts})
	}
	if r.Type != LegacyTxType && !hasStandardReceiptPayload(r.Type) {
		return ErrTxTypeNotSupported
	}
	data := &receiptRLP69{r.Type, r.statusEncoding(), r.CumulativeGasUsed, r.Logs}
	return rlp.Encode(w, data)
}

// encodeTyped writes the canonical encoding of a typed receipt to w.
func (r *Receipt) encodeTyped(data *receiptRLP, w *bytes.Buffer) error {
	w.WriteByte(r.Type)
	if r.Type == FrameTxType {
		return rlp.Encode(w, &frameReceiptRLP{r.CumulativeGasUsed, r.Payer, r.FrameReceipts})
	}
	return data.encode(w)
}

// MarshalBinary returns the consensus encoding of the receipt.
func (r *Receipt) MarshalBinary() ([]byte, error) {
	if r.Type == LegacyTxType {
		return rlp.EncodeToBytes(r)
	}
	if r.Type != FrameTxType && !hasStandardReceiptPayload(r.Type) {
		return nil, ErrTxTypeNotSupported
	}
	data := &receiptRLP{r.statusEncoding(), r.CumulativeGasUsed, *r.LogsBloom(), r.Logs}
	var buf bytes.Buffer
	err := r.encodeTyped(data, &buf)
	return buf.Bytes(), err
}

// UnmarshalBinary decodes the consensus encoding of receipts.
// It supports legacy RLP receipts and EIP-2718 typed receipts.
func (r *Receipt) UnmarshalBinary(b []byte) error {
	r.derivedBloom.Store(nil)
	r.Payer, r.FrameReceipts = nil, nil
	if len(b) > 0 && b[0] > 0x7f {
		// It's a legacy receipt decode the RLP
		var data receiptRLP
		err := rlp.DecodeBytes(b, &data)
		if err != nil {
			return err
		}
		r.Type = LegacyTxType
		return r.setFromRLP(data)
	}
	// It's an EIP2718 typed transaction envelope.
	return r.decodeTyped(b)
}

func (r *Receipt) setFromRLP(data receiptRLP) error {
	r.CumulativeGasUsed, r.Bloom, r.Logs = data.CumulativeGasUsed, data.Bloom, data.Logs
	return r.setStatus(data.PostStateOrStatus)
}

// decodeTyped decodes a typed receipt from the canonical format.
func (r *Receipt) decodeTyped(b []byte) error {
	if len(b) <= 1 {
		return errShortTypedReceipt
	}
	if b[0] == FrameTxType {
		var data frameReceiptRLP
		if err := rlp.DecodeBytes(b[1:], &data); err != nil {
			return err
		}
		r.Type, r.CumulativeGasUsed, r.Payer, r.FrameReceipts = FrameTxType, data.CumulativeGasUsed, data.Payer, data.Frames
		r.deriveFrameFields()
		r.Bloom = CreateBloom(Receipts{r})
		return nil
	}
	if !hasStandardReceiptPayload(b[0]) {
		return ErrTxTypeNotSupported
	}
	var data receiptRLP
	if err := rlp.DecodeBytes(b[1:], &data); err != nil {
		return err
	}
	r.Type = b[0]
	return r.setFromRLP(data)
}

func (r *Receipt) decodePayload(s *rlp.Stream) error {
	_, err := s.List()
	if err != nil {
		return err
	}
	var b []byte
	if b, err = s.Bytes(); err != nil {
		return fmt.Errorf("read PostStateOrStatus: %w", err)
	}
	if err := r.setStatus(b); err != nil {
		return err
	}
	if r.CumulativeGasUsed, err = s.Uint64(); err != nil {
		return fmt.Errorf("read CumulativeGasUsed: %w", err)
	}
	if err = s.ReadBytes(r.Bloom[:]); err != nil {
		return fmt.Errorf("read Bloom: %w", err)
	}
	// decode logs
	if _, err = s.List(); err != nil {
		return fmt.Errorf("open Logs: %w", err)
	}
	if len(r.Logs) > 0 {
		r.Logs = r.Logs[:0]
	}
	for _, err = s.List(); err == nil; _, err = s.List() {
		r.Logs = append(r.Logs, &Log{})
		log := r.Logs[len(r.Logs)-1]
		if err = s.ReadBytes(log.Address[:]); err != nil {
			return fmt.Errorf("read Address: %w", err)
		}
		if log.Topics, err = decodeHashListTo(s, nil); err != nil {
			return fmt.Errorf("read Topics: %w", err)
		}
		if log.Data, err = s.Bytes(); err != nil {
			return fmt.Errorf("read Data: %w", err)
		}
		// end of Log
		if err = s.ListEnd(); err != nil {
			return fmt.Errorf("close Log: %w", err)
		}
	}
	if err != rlp.EOL { //nolint:errorlint // intentional bare sentinel check
		return fmt.Errorf("open Log: %w", err)
	}
	if err = s.ListEnd(); err != nil {
		return fmt.Errorf("close Logs: %w", err)
	}
	if err := s.ListEnd(); err != nil {
		return fmt.Errorf("close receipt payload: %w", err)
	}
	return nil
}

// DecodeRLP implements rlp.Decoder, and loads the consensus fields of a receipt
// from an RLP stream.
func (r *Receipt) DecodeRLP(s *rlp.Stream) error {
	r.derivedBloom.Store(nil)
	r.Payer, r.FrameReceipts = nil, nil
	kind, size, err := s.Kind()
	if err != nil {
		return err
	}
	switch kind {
	case rlp.List:
		// It's a legacy receipt.
		if err := r.decodePayload(s); err != nil {
			return err
		}
		r.Type = LegacyTxType
	case rlp.String:
		// EIP-2718 typed txn receipt. Read the envelope as raw bytes,
		// then decode from them using a fresh stream.
		if size <= 1 {
			// A type byte with no payload is not a valid typed receipt, and
			// neither is the empty string. Return a real error rather than
			// rlp.EOL: as a slice element EOL would be read as end-of-list
			// and silently drop the receipt.
			return errShortTypedReceipt
		}
		b := make([]byte, size)
		if err = s.ReadBytes(b); err != nil {
			return fmt.Errorf("read typed receipt: %w", err)
		}
		if b[0] == FrameTxType {
			return r.decodeTyped(b)
		}
		if !hasStandardReceiptPayload(b[0]) {
			return ErrTxTypeNotSupported
		}
		r.Type = b[0]
		inner := rlp.NewStream(bytes.NewReader(b[1:]), uint64(len(b)-1))
		if err := r.decodePayload(inner); err != nil {
			return err
		}
	default:
		return rlp.ErrExpectedList
	}
	return nil
}

func (r *Receipt) setStatus(postStateOrStatus []byte) error {
	switch {
	case bytes.Equal(postStateOrStatus, receiptStatusSuccessfulRLP):
		r.Status = ReceiptStatusSuccessful
	case bytes.Equal(postStateOrStatus, receiptStatusFailedRLP):
		r.Status = ReceiptStatusFailed
	case len(postStateOrStatus) == len(common.Hash{}):
		r.PostState = postStateOrStatus
	default:
		return fmt.Errorf("invalid receipt status %x", postStateOrStatus)
	}
	return nil
}

func (r *Receipt) statusEncoding() []byte {
	if len(r.PostState) == 0 {
		if r.Status == ReceiptStatusFailed {
			return receiptStatusFailedRLP
		}
		return receiptStatusSuccessfulRLP
	}
	return r.PostState
}

// Size returns the approximate memory held by the receipt and its logs.
func (r *Receipt) Size() int {
	n := int(unsafe.Sizeof(*r)) + len(r.PostState) + len(r.FrameReceipts)*int(unsafe.Sizeof(FrameReceipt{}))
	if r.Payer != nil {
		n += int(unsafe.Sizeof(*r.Payer))
	}
	for _, frame := range r.FrameReceipts {
		n += len(frame.Logs) * int(unsafe.Sizeof((*Log)(nil)))
	}
	if r.BlockNumber != nil {
		n += int(unsafe.Sizeof(*r.BlockNumber))
	}
	for _, l := range r.Logs {
		n += int(unsafe.Sizeof(l)) + int(unsafe.Sizeof(*l)) + len(l.Topics)*length.Hash + len(l.Data)
	}
	// LogsBloom stores the bloom it derives on the heap, also after the receipt enters a byte LRU,
	// which weighs it only once: count it up front.
	if len(r.Logs) > 0 && r.Bloom.IsEmpty() {
		n += BloomByteLength
	}
	return n
}

// LogsBloom returns a pointer into the receipt, or to the bloom derived from the logs and
// cached when Bloom is unset, so a caller that only reads it copies nothing.
func (r *Receipt) LogsBloom() *Bloom {
	if !r.Bloom.IsEmpty() || len(r.Logs) == 0 {
		return &r.Bloom
	}
	if b := r.derivedBloom.Load(); b != nil {
		return b
	}
	b := CreateBloom(Receipts{r})
	r.derivedBloom.Store(&b)
	return &b
}

// Copy creates a deep copy of the Receipt.
func (r *Receipt) Copy() *Receipt {
	if r == nil {
		return nil
	}
	frames := slices.Clone(r.FrameReceipts)
	var logs Logs
	for i := range frames {
		frames[i].Logs = frames[i].Logs.Copy()
		logs = append(logs, frames[i].Logs...)
	}
	if r.Type != FrameTxType {
		logs = r.Logs.Copy()
	}
	var payer *common.Address
	if r.Payer != nil {
		payer = new(common.Address)
		*payer = *r.Payer
	}
	return &Receipt{
		Type:              r.Type,
		PostState:         slices.Clone(r.PostState),
		Status:            r.Status,
		CumulativeGasUsed: r.CumulativeGasUsed,
		Bloom:             r.Bloom,
		Logs:              logs,
		Payer:             payer,
		FrameReceipts:     frames,
		TxHash:            r.TxHash,
		ContractAddress:   r.ContractAddress,
		GasUsed:           r.GasUsed,
		BlobGasUsed:       r.BlobGasUsed,
		BlockHash:         r.BlockHash,
		BlockNumber:       new(uint256.Int).Set(r.BlockNumber),
		TransactionIndex:  r.TransactionIndex,

		FirstLogIndexWithinBlock: r.FirstLogIndexWithinBlock,
	}
}

type ReceiptsForStorage []*ReceiptForStorage

// ReceiptForStorage is a wrapper around a Receipt with RLP serialization
// that omits the Bloom field.
type ReceiptForStorage Receipt

// EncodeRLP implements rlp.Encoder, and flattens all content fields of a receipt
// into an RLP stream.
func (r *ReceiptForStorage) EncodeRLP(w io.Writer) error {
	if r.Type == FrameTxType {
		return r.encodeFrameStorage(w)
	}
	if !storableReceiptType(r.Type) {
		return fmt.Errorf("invalid receipt type %d", r.Type)
	}
	if r.FirstLogIndexWithinBlock == 0 && len(r.Logs) > 0 {
		r.FirstLogIndexWithinBlock = uint32(r.Logs[0].Index)
	}

	b := rlp.NewEncodingBuf()
	defer b.Release()
	status := (*Receipt)(r).statusEncoding()
	logsLen := r.Logs.payloadSize()
	payloadLen := rlp.U64Len(uint64(r.Type)) + rlp.StringLen(status) + rlp.U64Len(r.CumulativeGasUsed) +
		rlp.U64Len(uint64(r.FirstLogIndexWithinBlock)) + rlp.ListLen(logsLen) + rlp.U64Len(uint64(r.TransactionIndex)) +
		rlp.StringLen(r.ContractAddress[:]) + rlp.U64Len(r.GasUsed)
	if err := rlp.EncodeListPrefix(payloadLen, w, b[:]); err != nil {
		return err
	}
	if err := rlp.EncodeU64(uint64(r.Type), w, b[:]); err != nil {
		return err
	}
	if err := rlp.EncodeString(status, w, b[:]); err != nil {
		return err
	}
	if err := rlp.EncodeU64(r.CumulativeGasUsed, w, b[:]); err != nil {
		return err
	}
	if err := rlp.EncodeU64(uint64(r.FirstLogIndexWithinBlock), w, b[:]); err != nil {
		return err
	}
	if err := r.Logs.encodeRLP(logsLen, w, b[:]); err != nil {
		return err
	}
	if err := rlp.EncodeU64(uint64(r.TransactionIndex), w, b[:]); err != nil {
		return err
	}
	if err := rlp.EncodeString(r.ContractAddress[:], w, b[:]); err != nil {
		return err
	}
	return rlp.EncodeU64(r.GasUsed, w, b[:])
}

func (r *ReceiptForStorage) encodeFrameStorage(w io.Writer) error {
	b := rlp.NewEncodingBuf()
	defer b.Release()
	var payer []byte
	if r.Payer != nil {
		payer = r.Payer[:]
	}
	framesLen := 0
	for i := range r.FrameReceipts {
		framesLen += rlp.ListLen(r.FrameReceipts[i].payloadSize())
	}
	payloadLen := rlp.U64Len(uint64(r.Type)) + rlp.U64Len(r.CumulativeGasUsed) + rlp.StringLen(payer) + rlp.ListLen(framesLen) +
		rlp.U64Len(uint64(r.FirstLogIndexWithinBlock)) + rlp.U64Len(uint64(r.TransactionIndex)) + rlp.U64Len(r.GasUsed)
	if err := rlp.EncodeListPrefix(payloadLen, w, b[:]); err != nil {
		return err
	}
	if err := rlp.EncodeU64(uint64(r.Type), w, b[:]); err != nil {
		return err
	}
	if err := rlp.EncodeU64(r.CumulativeGasUsed, w, b[:]); err != nil {
		return err
	}
	if err := rlp.EncodeString(payer, w, b[:]); err != nil {
		return err
	}
	if err := rlp.EncodeListPrefix(framesLen, w, b[:]); err != nil {
		return err
	}
	for i := range r.FrameReceipts {
		if err := r.FrameReceipts[i].encodeRLP(w, b[:]); err != nil {
			return err
		}
	}
	if err := rlp.EncodeU64(uint64(r.FirstLogIndexWithinBlock), w, b[:]); err != nil {
		return err
	}
	if err := rlp.EncodeU64(uint64(r.TransactionIndex), w, b[:]); err != nil {
		return err
	}
	return rlp.EncodeU64(r.GasUsed, w, b[:])
}

func (r *FrameReceipt) gasPayloadSize() int {
	return rlp.U64Len(r.GasUsed.Execution) + rlp.U64Len(r.GasUsed.State)
}

func (r *FrameReceipt) payloadSize() int {
	return rlp.U64Len(r.Status) + rlp.ListLen(r.gasPayloadSize()) + rlp.ListLen(r.Logs.payloadSize())
}

func (r *FrameReceipt) encodeRLP(w io.Writer, b []byte) error {
	if err := rlp.EncodeListPrefix(r.payloadSize(), w, b); err != nil {
		return err
	}
	if err := rlp.EncodeU64(r.Status, w, b); err != nil {
		return err
	}
	if err := rlp.EncodeListPrefix(r.gasPayloadSize(), w, b); err != nil {
		return err
	}
	if err := rlp.EncodeU64(r.GasUsed.Execution, w, b); err != nil {
		return err
	}
	if err := rlp.EncodeU64(r.GasUsed.State, w, b); err != nil {
		return err
	}
	return r.Logs.encodeRLP(r.Logs.payloadSize(), w, b)
}

func decodeLogsForStorage(s *rlp.Stream) (Logs, error) {
	l, err := s.List()
	if err != nil {
		return nil, err
	}
	if l == 0 {
		return Logs{}, s.ListEnd()
	}
	// One arena backs every Log, so a log costs no allocation of its own.
	// CountItems is exact for a well-formed list but counts items, not logs, so
	// minStoredLogSize bounds what a crafted payload can size.
	const minStoredLogSize = 24 // list header, 21-byte address, empty topics, empty data
	var arena []Log
	if raw := s.Peek(); uint64(len(raw)) >= l {
		arena = make([]Log, min(rlp.CountItems(raw[:l]), int(l/minStoredLogSize)))
	}
	logs := make(Logs, 0, len(arena))
	for s.MoreDataInList() {
		if len(arena) == 0 {
			arena = make([]Log, 1)
		}
		log := &arena[0]
		arena = arena[1:]
		if err := (*LogForStorage)(log).DecodeRLP(s); err != nil {
			return nil, err
		}
		logs = append(logs, log)
	}
	return logs, s.ListEnd()
}

// DecodeRLP implements rlp.Decoder, and loads both consensus and implementation
// fields of a receipt from an RLP stream
func (r *ReceiptForStorage) DecodeRLP(s *rlp.Stream) error {
	*r = ReceiptForStorage{}
	_, err := s.List()
	if err != nil {
		return err
	}
	if r.Type, err = s.Uint8(); err != nil {
		return fmt.Errorf("read Type: %w", err)
	}
	if r.Type == FrameTxType {
		return r.decodeFrameStorage(s)
	}
	if !storableReceiptType(r.Type) {
		return fmt.Errorf("invalid receipt type %d", r.Type)
	}
	kind, size, err := s.Kind()
	if err != nil {
		return fmt.Errorf("read PostStateOrStatus: %w", err)
	}
	if kind == rlp.String && size == uint64(len(common.Hash{})) {
		r.PostState = make([]byte, size)
		if err := s.ReadBytes(r.PostState); err != nil {
			return fmt.Errorf("read PostStateOrStatus: %w", err)
		}
	} else {
		status, err := s.Uint64()
		if err != nil {
			return fmt.Errorf("read PostStateOrStatus: %w", err)
		}
		if status != ReceiptStatusSuccessful && status != ReceiptStatusFailed {
			return fmt.Errorf("invalid receipt status %d", status)
		}
		r.Status = status
	}
	if r.CumulativeGasUsed, err = s.Uint64(); err != nil {
		return fmt.Errorf("read CumulativeGasUsed: %w", err)
	}
	if r.FirstLogIndexWithinBlock, err = s.Uint32(); err != nil {
		return fmt.Errorf("read FirstLogIndex: %w", err)
	}
	if r.Logs, err = decodeLogsForStorage(s); err != nil {
		return fmt.Errorf("read Logs: %w", err)
	}
	txnIdx, err := s.Uint64()
	if err != nil {
		return fmt.Errorf("read TransactionIndex: %w", err)
	}
	if uint64(uint(txnIdx)) != txnIdx {
		return fmt.Errorf("read TransactionIndex: %d overflows uint", txnIdx)
	}
	r.TransactionIndex = uint(txnIdx)
	if r.ContractAddress, err = s.Addr(); err != nil {
		return fmt.Errorf("read ContractAddress: %w", err)
	}
	if r.GasUsed, err = s.Uint64(); err != nil {
		return fmt.Errorf("read GasUsed: %w", err)
	}
	if err := s.ListEnd(); err != nil {
		return err
	}
	return nil
}

// Receipts implements DerivableList for receipts.
type Receipts []*Receipt

// Len returns the number of receipts in this list.
func (rs Receipts) Len() int { return len(rs) }

func (rs Receipts) Copy() Receipts {
	if rs == nil {
		return nil
	}
	rsCopy := make(Receipts, rs.Len())
	for i, r := range rs {
		rsCopy[i] = r.Copy()
	}
	return rsCopy
}

// EncodeIndex encodes the i'th receipt to w.
func (rs Receipts) EncodeIndex(i int, w *bytes.Buffer) {
	r := rs[i]
	// The receipt-trie leaf is distinct from the wire encoding: under the
	// EIP-8141 tree-hash it is FRAME_TX_TYPE ‖ hash_tree_root(ssz_receipt).
	if r.Type == FrameTxType && frameSSZTreeHashEnabled() {
		w.Write(r.sszReceiptTrieValue())
		return
	}
	data := &receiptRLP{r.statusEncoding(), r.CumulativeGasUsed, *r.LogsBloom(), r.Logs}
	if r.Type == LegacyTxType {
		if err := data.encode(w); err != nil {
			panic(err)
		}
		return
	}
	if r.Type != FrameTxType && !hasStandardReceiptPayload(r.Type) {
		// Write nothing, as before. This runs under DeriveSha on the block
		// path, so a type with no encoding here has to surface as a receipts
		// root mismatch that rejects the block, not as a panic a peer can
		// reach by sending one.
		return
	}
	if err := r.encodeTyped(data, w); err != nil {
		panic(err)
	}
}

func (rs Receipts) AssertLogIndex(blockNum uint64) {
	if !dbg.AssertEnabled {
		return
	}
	logIndex := 0
	seen := make(map[hexutil.Uint]struct{}, 16)
	for _, r := range rs {
		// ensure valid field
		if logIndex != int(r.FirstLogIndexWithinBlock) {
			panic(fmt.Sprintf("assert: bn=%d, len(t.BlockReceipts)=%d, lastReceipt.FirstLogIndexWithinBlock=%d, logs=%d", blockNum, len(rs), r.FirstLogIndexWithinBlock, logIndex))
		}
		logIndex += len(r.Logs)

		// no duplicates
		if len(r.Logs) <= 1 {
			continue
		}

		for i := 0; i < len(r.Logs); i++ {
			if _, ok := seen[r.Logs[i].Index]; ok {
				panic(fmt.Sprintf("assert: duplicated log_index %d,  bn=%d", r.Logs[i].Index, blockNum))
			}
			seen[r.Logs[i].Index] = struct{}{}
		}
	}
}

func (rs Receipts) CumulativeGasUsed() uint64 {
	if rs.Len() == 0 {
		return 0
	}
	return rs[rs.Len()-1].CumulativeGasUsed
}

// receiptEncoder69 wraps a receipt to delegate to EncodeRLP69 during list encoding.
type receiptEncoder69 struct{ r *Receipt }

func (e receiptEncoder69) EncodeRLP(w io.Writer) error { return e.r.EncodeRLP69(w) }

func (rs Receipts) EncodeRLP69(w io.Writer) error {
	encs := make([]receiptEncoder69, len(rs))
	for i := range rs {
		encs[i] = receiptEncoder69{r: rs[i]}
	}
	return rlp.Encode(w, encs)
}

// DeriveFieldsV3ForSingleReceipt fills the receipts with their computed fields based on consensus
// data and contextual infos like containing block and transactions.
func (r *Receipt) DeriveFieldsV3ForSingleReceipt(txnIdx int, blockHash common.Hash, blockNum uint64, txn Transaction, prevCumulativeGasUsed uint64) error {
	logIndex := r.FirstLogIndexWithinBlock // logIdx is unique within the block and starts from 0

	sender, ok := txn.cachedSender()
	if !ok {
		return errors.New("tx must have cached sender")
	}

	// The transaction type and hash can be retrieved from the transaction itself
	r.Type = txn.Type()
	r.TxHash = txn.Hash()

	// block location fields
	r.BlockHash = blockHash
	r.BlockNumber = uint256.NewInt(blockNum)
	r.TransactionIndex = uint(txnIdx)

	// The contract address can be derived from the transaction itself
	if txn.IsContractDeploy() {
		// If one wants to deploy a contract, one needs to send a transaction that does not have `To` field
		// and then the address of the contract one is creating this way will depend on the `tx.From`
		// and the nonce of the creating account (which is `tx.From`).
		r.ContractAddress = CreateAddress(sender.Value(), txn.GetNonce())
	}
	// The used gas can be calculated based on previous r
	if txnIdx == 0 {
		r.GasUsed = r.CumulativeGasUsed
	} else {
		r.GasUsed = r.CumulativeGasUsed - prevCumulativeGasUsed
	}

	// The derived log fields can simply be set from the block and transaction
	for j := 0; j < len(r.Logs); j++ {
		r.Logs[j].BlockNumber = hexutil.Uint64(blockNum)
		r.Logs[j].BlockHash = blockHash
		r.Logs[j].TxHash = r.TxHash
		r.Logs[j].TxIndex = hexutil.Uint(txnIdx)
		r.Logs[j].Index = hexutil.Uint(logIndex)
		logIndex++
	}
	return nil
}

// DeriveFieldsV4ForCachedReceipt fills the receipts with their computed fields based on consensus
// data and contextual infos like containing block and transactions.
func (r *Receipt) DeriveFieldsV4ForCachedReceipt(blockHash common.Hash, blockNum uint64, txnHash common.Hash, calcBloom bool) {
	logIndex := r.FirstLogIndexWithinBlock // logIdx is unique within the block and starts from 0

	r.BlockHash = blockHash
	r.BlockNumber = uint256.NewInt(blockNum)
	r.TxHash = txnHash

	// The derived log fields can simply be set from the block and transaction
	for j := 0; j < len(r.Logs); j++ {
		r.Logs[j].BlockNumber = hexutil.Uint64(blockNum)
		r.Logs[j].BlockHash = r.BlockHash
		r.Logs[j].TxHash = r.TxHash
		r.Logs[j].TxIndex = hexutil.Uint(r.TransactionIndex)
		r.Logs[j].Index = hexutil.Uint(logIndex)
		logIndex++
	}
	if calcBloom {
		r.Bloom = CreateBloom(Receipts{r})
	}
}

// TODO: maybe make it more prettier (only for debug purposes)
func (r *Receipt) String() string {
	j, err := json.Marshal(r)
	if err != nil {
		return fmt.Sprintf("Error during JSON marshalling, receipt of txn %x: %s", r.TxHash, err)
	}
	return string(j)
}
