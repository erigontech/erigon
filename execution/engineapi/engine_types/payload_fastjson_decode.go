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

package engine_types

import (
	"bytes"
	"encoding/json"
	"errors"

	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/rpc"
)

type executionPayloadJSON ExecutionPayload

var errSlowPath = errors.New("payload needs the generic decoder")

// UnmarshalJSON expects valid JSON, as both encoding/json and the rpc server validate a value before they call it.
func (p *ExecutionPayload) UnmarshalJSON(input []byte) error {
	if dbg.IntakeFast {
		orig := *p
		if p.unmarshalFast(input) == nil {
			return nil
		}
		// The generic decoder returns the same errors as without the fast path.
		*p = orig
	}
	return json.Unmarshal(input, (*executionPayloadJSON)(p))
}

// unmarshalFast decodes the transactions and the block access list in one hex pass and leaves the small fields to
// encoding/json, which would otherwise scan the large hex strings twice.
func (p *ExecutionPayload) unmarshalFast(input []byte) error {
	if trimmed := bytes.TrimLeft(input, " \t\r\n"); len(trimmed) == 0 || trimmed[0] != '{' {
		return errSlowPath
	}
	rest := make([]byte, 0, 4096)
	rest = append(rest, '{')
	var txsVal, balVal []byte
	var err error
	rpc.ForEachJSONField(input, func(key, val []byte) {
		switch {
		case err != nil:
		case bytes.IndexByte(key, '\\') >= 0:
			err = errSlowPath
		case string(key) == "transactions":
			if txsVal != nil {
				err = errSlowPath
			}
			txsVal = val
		case string(key) == "blockAccessList":
			if balVal != nil {
				err = errSlowPath
			}
			balVal = val
		case bytes.EqualFold(key, []byte("transactions")) || bytes.EqualFold(key, []byte("blockAccessList")):
			err = errSlowPath
		default:
			if len(rest) > 1 {
				rest = append(rest, ',')
			}
			rest = append(rest, '"')
			rest = append(rest, key...)
			rest = append(rest, '"', ':')
			rest = append(rest, val...)
		}
	})
	if err != nil {
		return err
	}
	rest = append(rest, '}')
	if err := json.Unmarshal(rest, (*executionPayloadJSON)(p)); err != nil {
		return err
	}
	if txsVal != nil {
		if p.Transactions, err = decodeHexList(txsVal); err != nil {
			return err
		}
	}
	if balVal != nil {
		if string(balVal) == "null" {
			p.BlockAccessList = nil
		} else {
			bal := new(hexutil.Bytes)
			if err := bal.UnmarshalJSON(balVal); err != nil {
				return err
			}
			p.BlockAccessList = bal
		}
	}
	return nil
}

// decodeHexList decodes a JSON array of 0x-prefixed hex strings into slices of one backing buffer.
func decodeHexList(val []byte) ([]hexutil.Bytes, error) {
	if string(val) == "null" {
		return nil, nil
	}
	if val[0] != '[' {
		return nil, errSlowPath
	}
	// Two hex digits decode to one byte, so len(val)/2 bounds the output.
	buf := make([]byte, 0, len(val)/2)
	var out []hexutil.Bytes
	var err error
	rpc.ForEachJSONElement(val, func(elem []byte) bool {
		if len(elem) < 4 || elem[0] != '"' || elem[1] != '0' || (elem[2] != 'x' && elem[2] != 'X') || len(elem)%2 != 0 || bytes.IndexByte(elem, '\\') >= 0 {
			err = errSlowPath
			return false
		}
		hex := elem[3 : len(elem)-1]
		start := len(buf)
		buf = buf[:start+len(hex)/2]
		dst := buf[start:len(buf):len(buf)]
		if err = hexutil.DecodeInto(dst, hex); err != nil {
			return false
		}
		out = append(out, dst)
		return true
	})
	if err == nil && out == nil {
		out = []hexutil.Bytes{}
	}
	return out, err
}
