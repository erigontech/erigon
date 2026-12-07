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

package state

import (
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

type TxIndexTables struct {
	LogAddr   bool
	LogTopic  bool
	TraceFrom bool
	TraceTo   bool
}

var AllTxIndexTables = TxIndexTables{LogAddr: true, LogTopic: true, TraceFrom: true, TraceTo: true}

type IndexAdder interface {
	IndexAdd(table kv.InvertedIdx, key []byte, txNum uint64) error
}

// TxIndexes writes the log and trace index rows of one transaction at a time.
// Logs of a transaction often repeat an address or topic, so each distinct one
// is written once. Not safe for concurrent use.
type TxIndexes struct {
	logAddrs  keySet[common.Address]
	logTopics keySet[common.Hash]
	traceAddr common.Address
}

func (x *TxIndexes) Write(w IndexAdder, txNum uint64, logs []*types.Log, traceFroms, traceTos map[accounts.Address]struct{}, tables TxIndexTables) error {
	if tables.TraceFrom {
		if err := x.writeTraceAddrs(w, kv.TracesFromIdx, traceFroms, txNum); err != nil {
			return err
		}
	}
	if tables.TraceTo {
		if err := x.writeTraceAddrs(w, kv.TracesToIdx, traceTos, txNum); err != nil {
			return err
		}
	}
	defer x.resetLogKeys()
	for _, lg := range logs {
		if tables.LogAddr && x.logAddrs.add(lg.Address) {
			if err := w.IndexAdd(kv.LogAddrIdx, lg.Address[:], txNum); err != nil {
				return err
			}
		}
		if !tables.LogTopic {
			continue
		}
		for i := range lg.Topics {
			if x.logTopics.add(lg.Topics[i]) {
				if err := w.IndexAdd(kv.LogTopicIdx, lg.Topics[i][:], txNum); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (x *TxIndexes) resetLogKeys() {
	x.logAddrs.reset()
	x.logTopics.reset()
}

func (x *TxIndexes) writeTraceAddrs(w IndexAdder, table kv.InvertedIdx, addrs map[accounts.Address]struct{}, txNum uint64) error {
	for addr := range addrs {
		x.traceAddr = addr.Value()
		if err := w.IndexAdd(table, x.traceAddr[:], txNum); err != nil {
			return err
		}
	}
	return nil
}

// keySet scans a short slice, which beats a map for the few keys of a usual
// transaction; keys past it go to a map that lives for one transaction.
type keySet[K comparable] struct {
	few  []K
	many map[K]struct{}
}

// maxFewKeys covers the distinct log addresses and topics of 99% of mainnet
// transactions.
const maxFewKeys = 64

func (s *keySet[K]) add(k K) bool {
	for _, f := range s.few {
		if f == k {
			return false
		}
	}
	if len(s.few) < maxFewKeys {
		s.few = append(s.few, k)
		return true
	}
	if _, ok := s.many[k]; ok {
		return false
	}
	if s.many == nil {
		s.many = make(map[K]struct{})
	}
	s.many[k] = struct{}{}
	return true
}

func (s *keySet[K]) reset() {
	s.few = s.few[:0]
	s.many = nil
}
