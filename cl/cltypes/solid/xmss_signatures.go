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

package solid

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/merkle_tree"
	"github.com/erigontech/erigon/common/clonable"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/ssz"
)

const DefaultXMSSSignaturesLimit = clparams.MaxSupportedCommitteesPerSlot * maxValidatorsPerCommittee

type XMSSSignature [clparams.XMSSSignatureSize]byte

func (s *XMSSSignature) HashSSZ() ([32]byte, error) {
	return merkle_tree.BytesRoot(s[:])
}

type XMSSSignatures struct {
	sigs  []XMSSSignature
	limit int
}

func NewXMSSSignatures(limit int) *XMSSSignatures {
	if limit <= 0 {
		limit = DefaultXMSSSignaturesLimit
	}
	return &XMSSSignatures{limit: limit}
}

func (x *XMSSSignatures) Len() int {
	if x == nil {
		return 0
	}
	return len(x.sigs)
}

func (x *XMSSSignatures) Limit() int {
	if x == nil || x.limit <= 0 {
		return DefaultXMSSSignaturesLimit
	}
	return x.limit
}

func (x *XMSSSignatures) SetLimit(limit int) {
	if x == nil || limit <= 0 {
		return
	}
	x.limit = limit
}

func (x *XMSSSignatures) Get(index int) XMSSSignature {
	return x.sigs[index]
}

func (x *XMSSSignatures) Append(sig *XMSSSignature) {
	x.sigs = append(x.sigs, *sig)
}

func (x *XMSSSignatures) Copy() *XMSSSignatures {
	if x == nil {
		return nil
	}
	return &XMSSSignatures{
		sigs:  slices.Clone(x.sigs),
		limit: x.Limit(),
	}
}

func (*XMSSSignatures) Static() bool {
	return false
}

func (x *XMSSSignatures) EncodingSizeSSZ() int {
	if x == nil {
		return 0
	}
	return len(x.sigs) * clparams.XMSSSignatureSize
}

func (x *XMSSSignatures) EncodeSSZ(dst []byte) ([]byte, error) {
	if x == nil {
		return dst, nil
	}
	if len(x.sigs) > x.Limit() {
		return nil, fmt.Errorf("XMSS signatures length %d exceeds limit %d", len(x.sigs), x.Limit())
	}
	for i := range x.sigs {
		dst = append(dst, x.sigs[i][:]...)
	}
	return dst, nil
}

func (x *XMSSSignatures) DecodeSSZ(buf []byte, _ int) error {
	if len(buf)%clparams.XMSSSignatureSize != 0 {
		return fmt.Errorf("%w: XMSS signatures length %d is not a multiple of %d", ssz.ErrBadDynamicLength, len(buf), clparams.XMSSSignatureSize)
	}
	count := len(buf) / clparams.XMSSSignatureSize
	if count > x.Limit() {
		return fmt.Errorf("XMSS signatures length %d exceeds limit %d", count, x.Limit())
	}
	if count == 0 {
		x.sigs = nil
		return nil
	}
	sigs := make([]XMSSSignature, count)
	for i := range count {
		start := i * clparams.XMSSSignatureSize
		copy(sigs[i][:], buf[start:start+clparams.XMSSSignatureSize])
	}
	x.sigs = sigs
	return nil
}

func (x *XMSSSignatures) DecodeSSZStrict(buf []byte, version int) error {
	return x.DecodeSSZ(buf, version)
}

func (x *XMSSSignatures) HashSSZ() ([32]byte, error) {
	if x == nil || len(x.sigs) == 0 {
		return merkle_tree.ProgressiveListRoot(nil, 0)
	}
	roots := make([][32]byte, len(x.sigs))
	for i := range x.sigs {
		root, err := x.sigs[i].HashSSZ()
		if err != nil {
			return [32]byte{}, err
		}
		roots[i] = root
	}
	return merkle_tree.ProgressiveListRoot(roots, uint64(len(x.sigs)))
}

func (x *XMSSSignatures) Clone() clonable.Clonable {
	return NewXMSSSignatures(x.Limit())
}

func (x *XMSSSignatures) MarshalJSON() ([]byte, error) {
	if x == nil || len(x.sigs) == 0 {
		return []byte("[]"), nil
	}
	out := make([]hexutil.Bytes, len(x.sigs))
	for i := range x.sigs {
		out[i] = x.sigs[i][:]
	}
	return json.Marshal(out)
}

func (x *XMSSSignatures) UnmarshalJSON(data []byte) error {
	if bytes.Equal(bytes.TrimSpace(data), []byte("null")) {
		return errors.New("XMSS signatures must be a JSON array")
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	if delim, ok := token.(json.Delim); !ok || delim != '[' {
		return errors.New("XMSS signatures must be a JSON array")
	}
	limit := x.Limit()
	var sigs []XMSSSignature
	for decoder.More() {
		if len(sigs) >= limit {
			return fmt.Errorf("XMSS signatures length exceeds limit %d", limit)
		}
		var raw json.RawMessage
		if err := decoder.Decode(&raw); err != nil {
			return err
		}
		if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
			return errors.New("null XMSS signature")
		}
		var b hexutil.Bytes
		if err := json.Unmarshal(raw, &b); err != nil {
			return err
		}
		if len(b) != clparams.XMSSSignatureSize {
			return errXMSSSignatureSize
		}
		var sig XMSSSignature
		copy(sig[:], b)
		sigs = append(sigs, sig)
	}
	if _, err := decoder.Token(); err != nil {
		return err
	}
	if err := requireJSONEOF(decoder); err != nil {
		return err
	}
	x.sigs = sigs
	return nil
}
