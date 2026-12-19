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

package integrity

import (
	"context"
	"fmt"
	"math"
	"time"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	v3 "github.com/erigontech/erigon/execution/commitment/v3"
)

// CheckCommitmentClaims asks the store for every child record a commitment
// record names. A record carries a hash per non-leaf child nibble, and that
// hash asserts a record at the child's path: a layer answering with a delete
// marker, or no layer answering at all, is a disagreement the trie cannot be
// folded over. Records are read as the store resolves them, so a parent an
// unwind or a newer file has replaced makes no claim here.
func CheckCommitmentClaims(ctx context.Context, db kv.TemporalRoDB, failFast bool, logger log.Logger) error {
	tx, err := db.BeginTemporalRo(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	debugTx := tx.Debug()

	read := func(key []byte) ([]byte, string, error) {
		value, step, found, readErr := debugTx.GetLatestFromDB(kv.CommitmentDomain, key)
		if readErr != nil {
			return nil, "", readErr
		}
		if found {
			return held(value), fmt.Sprintf("db step %d", step), nil
		}
		value, found, fromTxNum, toTxNum, readErr := debugTx.GetLatestFromFiles(kv.CommitmentDomain, key, math.MaxUint64)
		if readErr != nil {
			return nil, "", readErr
		}
		if !found {
			return nil, "", nil
		}
		return held(value), fmt.Sprintf("file txnum %d-%d", fromTxNum, toTxNum), nil
	}

	records, err := debugTx.RangeLatest(kv.CommitmentDomain, nil, nil, kv.Unlim)
	if err != nil {
		return err
	}
	defer records.Close()

	logEvery := time.NewTicker(20 * time.Second)
	defer logEvery.Stop()

	var checked, notNodeKeys, broken uint64
	var integrityErr error
	for records.HasNext() {
		if err := ctx.Err(); err != nil {
			return err
		}
		key, value, err := records.Next()
		if err != nil {
			return err
		}
		if _, _, _, isNodeKey := v3.ParseNodeKey(key); !isNodeKey {
			notNodeKeys++
			continue
		}
		if len(value) == 0 {
			continue
		}
		checked++
		claims, err := v3.CheckClaims(key, value, "", read)
		if err != nil {
			return fmt.Errorf("%w: commitment record %x: %w", ErrIntegrity, key, err)
		}
		for _, claim := range claims {
			if _, layer, err := read(claim.ParentKey); err == nil {
				claim.ParentLayer = layer
			}
			broken++
			claimErr := fmt.Errorf("%w: %s", ErrIntegrity, claim)
			if failFast {
				return claimErr
			}
			logger.Warn("[integrity] CommitmentClaims", "broken", claim.String())
			integrityErr = claimErr
		}
		select {
		case <-logEvery.C:
			logger.Info("[integrity] CommitmentClaims", "records", checked, "broken", broken)
		default:
		}
	}

	logger.Info("[integrity] CommitmentClaims done", "records", checked, "broken", broken, "otherKeys", notNodeKeys)
	if checked == 0 {
		logger.Warn("[integrity] CommitmentClaims checked no records: the commitment domain holds no v3 node keys", "otherKeys", notNodeKeys)
	}
	return integrityErr
}

// held keeps a found value distinguishable from a key no layer answered: the
// store reports a delete as a zero-length value, which must not read as absence.
func held(value []byte) []byte {
	if value == nil {
		return []byte{}
	}
	return value
}
