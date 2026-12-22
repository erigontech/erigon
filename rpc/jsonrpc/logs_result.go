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

package jsonrpc

import (
	"bytes"
	"encoding/json"
	"slices"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/rpc/jsonstream"
)

// LogsResult is the eth_getLogs result. It encodes as the bare array of Logs, written from
// encoded when the logs were encoded ahead: encoded[i] is the JSON object of Logs[i].
type LogsResult struct {
	Logs    types.Logs
	encoded [][]byte
}

func (r LogsResult) MarshalFastJSONTo(s *jsonstream.Stream) error {
	if r.encoded == nil {
		return r.Logs.MarshalFastJSONTo(s)
	}
	s.WriteArrayStart()
	for _, e := range r.encoded {
		s.WriteRawBytes(e)
	}
	s.WriteArrayEnd()
	return nil
}

func (r LogsResult) MarshalJSON() ([]byte, error) {
	if r.encoded == nil {
		return json.Marshal(r.Logs)
	}
	return append(append([]byte{'['}, bytes.Join(r.encoded, []byte{','})...), ']'), nil
}

// headBlockLogs holds all the logs of one block with the JSON object of each, so that any filter
// on the block is answered without reading receipts or encoding again.
type headBlockLogs struct {
	hash    common.Hash
	num     uint64
	logs    types.Logs
	encoded [][]byte
	// byAddress lists the positions in logs of the logs of each address, in block order.
	byAddress map[common.Address][]int
	// tooMany marks a block with more logs than rpc.logs.maxresults: its logs are not kept, and
	// queries on it read the block with their own filter.
	tooMany bool
}

func newHeadBlockLogs(hash common.Hash, num uint64, logs types.Logs) (*headBlockLogs, error) {
	encoded := make([][]byte, len(logs))
	byAddress := make(map[common.Address][]int)
	for i, l := range logs {
		e, err := jsonstream.Marshal(types.Logs{l})
		if err != nil {
			return nil, err
		}
		encoded[i] = e[1 : len(e)-1]
		byAddress[l.Address] = append(byAddress[l.Address], i)
	}
	return &headBlockLogs{hash: hash, num: num, logs: logs, encoded: encoded, byAddress: byAddress}, nil
}

// filter returns the logs matching addrs and f, in block order, with their JSON. f must be built
// from addrs: only the logs of addrs are checked against it.
func (h *headBlockLogs) filter(addrs []common.Address, f *types.LogFilter) LogsResult {
	if len(addrs) == 0 {
		return matchLogs(h.logs, h.encoded, f)
	}
	positions := h.positions(addrs)
	candidates := make(types.Logs, len(positions))
	encoded := make([][]byte, len(positions))
	for k, i := range positions {
		candidates[k], encoded[k] = h.logs[i], h.encoded[i]
	}
	return matchLogs(candidates, encoded, f)
}

// matchLogs returns the logs matching f, with encoded[i] as the JSON of logs[i].
func matchLogs(logs types.Logs, encoded [][]byte, f *types.LogFilter) LogsResult {
	matched := logs.FilterWith(f, 0)
	res := LogsResult{Logs: matched, encoded: make([][]byte, 0, len(matched))}
	for i, j := 0, 0; j < len(matched); i++ {
		if logs[i] == matched[j] {
			res.encoded = append(res.encoded, encoded[i])
			j++
		}
	}
	return res
}

// positions returns the positions of the logs of addrs, a non-empty list, in block order.
func (h *headBlockLogs) positions(addrs []common.Address) []int {
	if len(addrs) > 1 {
		addrs = slices.Clone(addrs)
		slices.SortFunc(addrs, func(a, b common.Address) int { return bytes.Compare(a[:], b[:]) })
		addrs = slices.Compact(addrs)
	}
	if len(addrs) == 1 {
		return h.byAddress[addrs[0]]
	}
	n := 0
	for _, a := range addrs {
		n += len(h.byAddress[a])
	}
	positions := make([]int, 0, n)
	for _, a := range addrs {
		positions = append(positions, h.byAddress[a]...)
	}
	slices.Sort(positions)
	return positions
}
