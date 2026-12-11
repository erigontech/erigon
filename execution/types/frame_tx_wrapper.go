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

package types

import (
	"errors"
	"io"

	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/rlp"
)

// FrameTxWrapper carries blob sidecars for pool and network transport. Hashing
// and execution use the embedded transaction; sidecars are outside its signed payload.
type FrameTxWrapper struct {
	*FrameTransaction
	WrapperVersion byte
	Blobs          Blobs
	Commitments    BlobKzgs
	Proofs         KZGProofs
}

type frameTxWrapperRLP struct {
	Transaction []byte
	Version     byte
	Blobs       Blobs
	Commitments BlobKzgs
	Proofs      KZGProofs
}

// FramePayloadBounds locates the SSZ transaction payload inside a pooled frame
// wrapper or a bare transaction. payload starts immediately after the type byte.
func FramePayloadBounds(payload []byte) (start, end int, err error) {
	if len(payload) == 0 {
		return 0, 0, io.ErrUnexpectedEOF
	}
	if payload[0] < 0xc0 {
		return 0, len(payload), nil
	}
	pos, size, err := rlp.ParseList(payload, 0)
	if err != nil {
		return 0, 0, err
	}
	if pos+size != len(payload) {
		return 0, 0, errTrailingBytes
	}
	pos, size, err = rlp.ParseString(payload, pos)
	if err != nil {
		return 0, 0, err
	}
	return pos, pos + size, nil
}

func (tx *FrameTxWrapper) Unwrap() Transaction { return tx.FrameTransaction }

func (tx *FrameTxWrapper) DecodeRLP(s *rlp.Stream) error {
	var wrapped frameTxWrapperRLP
	if err := s.Decode(&wrapped); err != nil {
		return err
	}
	tx.FrameTransaction = new(FrameTransaction)
	if err := tx.FrameTransaction.decodeSSZ(wrapped.Transaction); err != nil {
		return err
	}
	tx.WrapperVersion, tx.Blobs, tx.Commitments, tx.Proofs = wrapped.Version, wrapped.Blobs, wrapped.Commitments, wrapped.Proofs
	if err := tx.validateSidecarShape(); err != nil {
		return err
	}
	return tx.ValidateNonce()
}

func (tx *FrameTxWrapper) MarshalBinaryWrapped(w io.Writer) error {
	if err := tx.validateSidecarShape(); err != nil {
		return err
	}
	if _, err := w.Write([]byte{FrameTxType}); err != nil {
		return err
	}
	payload, err := tx.FrameTransaction.appendSSZ(nil)
	if err != nil {
		return err
	}
	return rlp.Encode(w, frameTxWrapperRLP{payload, tx.WrapperVersion, tx.Blobs, tx.Commitments, tx.Proofs})
}

func (tx *FrameTxWrapper) validateSidecarShape() error {
	if tx.FrameTransaction == nil || tx.WrapperVersion != 1 {
		return errors.New("frame blobs require wrapper version 1")
	}
	n := len(tx.BlobVersionedHashes)
	if n == 0 || n != len(tx.Blobs) || n != len(tx.Commitments) || n*int(params.CellsPerExtBlob) != len(tx.Proofs) {
		return errors.New("invalid frame blob sidecar lengths")
	}
	return nil
}
