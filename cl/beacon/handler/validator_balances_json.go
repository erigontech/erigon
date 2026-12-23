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

package handler

import (
	"bytes"
	"strconv"
	"sync"

	"github.com/erigontech/erigon/cl/beacon/beaconhttp"
	"github.com/erigontech/erigon/rpc/jsonstream"
)

const (
	balanceChunkCap   = 4096
	maxBalanceJSONLen = len(`{"index":"18446744073709551615","balance":"18446744073709551615"},`)
)

var balanceChunkPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, balanceChunkCap)
		return &b
	},
}

var _ beaconhttp.FastJSONMarshaler = (*validatorBalances)(nil)

type validatorBalance struct {
	index   uint64
	balance uint64
}

type validatorBalances struct {
	dense []uint64
	pairs []validatorBalance
}

func (v *validatorBalances) MarshalBeaconJSONTo(s *jsonstream.Stream) error {
	if v == nil {
		s.WriteNil()
		return s.Err()
	}
	s.WriteArrayStart()
	if len(v.dense) == 0 && len(v.pairs) == 0 {
		s.WriteArrayEnd()
		return s.Err()
	}

	bp := balanceChunkPool.Get().(*[]byte)
	defer balanceChunkPool.Put(bp)
	chunk := (*bp)[:0]

	if len(v.dense) > 0 {
		for i, balance := range v.dense {
			var err error
			if chunk, err = writeBalanceItem(s, chunk, uint64(i), balance); err != nil {
				return err
			}
		}
	} else {
		for _, pair := range v.pairs {
			var err error
			if chunk, err = writeBalanceItem(s, chunk, pair.index, pair.balance); err != nil {
				return err
			}
		}
	}

	if len(chunk) > 0 {
		s.WriteRawBytes(chunk)
		if err := s.Err(); err != nil {
			return err
		}
	}
	s.WriteArrayEnd()
	return s.Err()
}

func (v *validatorBalances) MarshalJSON() ([]byte, error) {
	if v == nil {
		return []byte("null"), nil
	}
	s := jsonstream.Get(nil)
	defer jsonstream.Put(s)
	if err := v.MarshalBeaconJSONTo(s); err != nil {
		return nil, err
	}
	if err := s.Err(); err != nil {
		return nil, err
	}
	return bytes.Clone(s.Buffer()), nil
}

func writeBalanceItem(s *jsonstream.Stream, chunk []byte, index, balance uint64) ([]byte, error) {
	if len(chunk) > 0 {
		chunk = append(chunk, ',')
	}
	chunk = appendBalanceJSON(chunk, index, balance)
	if len(chunk) < balanceChunkCap-maxBalanceJSONLen {
		return chunk, nil
	}
	s.WriteRawBytes(chunk)
	return chunk[:0], s.Err()
}

func appendBalanceJSON(dst []byte, index, balance uint64) []byte {
	dst = append(dst, `{"index":"`...)
	dst = strconv.AppendUint(dst, index, 10)
	dst = append(dst, `","balance":"`...)
	dst = strconv.AppendUint(dst, balance, 10)
	return append(dst, `"}`...)
}
