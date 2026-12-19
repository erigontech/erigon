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

package kv

import (
	"errors"

	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/db/kv/stream"
)

// IndexKey is a key of an inverted index.
type IndexKey struct {
	Idx InvertedIdx
	Key []byte
}

// IndexQuery selects the timestamps in [FromTs, ToTs) that match every clause; a clause matches the
// timestamps of any of its keys. FromTs, ToTs and Asc have the semantics of TemporalTx.IndexRange.
type IndexQuery struct {
	Clauses [][]IndexKey
	FromTs  int
	ToTs    int
	Asc     order.By
}

var ErrEmptyIndexQuery = errors.New("index query needs at least one clause, and each clause at least one key")

// JoinIndexRanges evaluates q over the streams that indexRange returns for each key.
func JoinIndexRanges(q IndexQuery, indexRange func(name InvertedIdx, k []byte, fromTs, toTs int, asc order.By, limit int) (stream.U64, error)) (stream.U64, error) {
	if len(q.Clauses) == 0 {
		return nil, ErrEmptyIndexQuery
	}
	keys := 0
	for _, clause := range q.Clauses {
		keys += len(clause)
		if len(clause) == 0 {
			return nil, ErrEmptyIndexQuery
		}
	}
	opened := make([]stream.U64, 0, keys)
	unions := make([]stream.U64, len(q.Clauses))
	for i, clause := range q.Clauses {
		for _, k := range clause {
			it, err := indexRange(k.Idx, k.Key, q.FromTs, q.ToTs, q.Asc, Unlim)
			if err != nil {
				for _, o := range opened {
					o.Close()
				}
				return nil, err
			}
			opened = append(opened, it)
			unions[i] = stream.Union[uint64](unions[i], it, q.Asc, Unlim)
		}
	}
	joined := &joinedIndexRanges{U64: stream.EmptyU64, opened: opened}
	var first uint64
	var found bool
	for i := 2; i < len(unions); i++ {
		it := unions[i]
		if _, paginated := it.(*stream.Paginated[uint64]); !paginated && !it.HasNext() {
			return joined, nil
		}
		if p, ok := it.(interface{ PeekTxNum() (uint64, bool) }); ok {
			n, ok := p.PeekTxNum()
			if ok && (!found || (bool(q.Asc) && n > first) || (!bool(q.Asc) && n < first)) {
				first, found = n, true
			}
		}
	}
	if found {
		if seek, ok := unions[0].(stream.Seeker[uint64]); ok && seek.CanSeek() {
			if err := seek.Seek(first); err != nil {
				joined.Close()
				return nil, err
			}
		}
	}
	res := unions[0]
	for _, it := range unions[1:] {
		res = stream.Intersect[uint64](res, it, q.Asc, Unlim)
	}
	joined.U64 = res
	return joined, nil
}

// joinedIndexRanges closes every opened stream: Union and Intersect drop empty inputs without closing them.
type joinedIndexRanges struct {
	stream.U64
	opened []stream.U64
}

func (j *joinedIndexRanges) CanSeek() bool {
	s, ok := j.U64.(stream.Seeker[uint64])
	return ok && s.CanSeek()
}

func (j *joinedIndexRanges) Seek(v uint64) error {
	return j.U64.(stream.Seeker[uint64]).Seek(v)
}

func (j *joinedIndexRanges) Close() {
	for _, o := range j.opened {
		o.Close()
	}
}
