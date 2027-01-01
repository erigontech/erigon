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

package commitmenttest

import (
	"fmt"

	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/commitment/v3/pbt"
)

type StoredRecord struct {
	Key   []byte
	Value []byte
}

func ValidateEngineIdentity(state []byte, records []StoredRecord) error {
	if err := ValidateEngineStateBlob(state); err != nil {
		return err
	}
	for i, record := range records {
		if err := validateStoredRecord(i, record.Key, record.Value); err != nil {
			return err
		}
	}
	return nil
}

func validateStoredRecord(i int, key, value []byte) error {
	if len(value) == 0 || commitment.IsCommitmentStateKey(key) {
		return nil
	}
	if _, err := pbt.DecodeRecord(key, value); err != nil {
		return fmt.Errorf("stored record %d key %x: %w", i, key, err)
	}
	return nil
}

func ValidateEngineStateBlob(state []byte) error {
	_, err := commitment.PBinStateRootRecord(state)
	return err
}

func ValidateEngineIdentityFromTx(tx kv.TemporalTx, domain kv.Domain) error {
	var state []byte
	for _, key := range commitment.CommitmentStateKeys {
		value, _, err := tx.GetLatest(domain, key, kv.GetLatestOptions{})
		if err != nil {
			return err
		}
		if len(value) == 0 {
			continue
		}
		state = value
		break
	}
	if err := ValidateEngineStateBlob(state); err != nil {
		return err
	}
	iterator, err := tx.Debug().RangeLatest(domain, nil, nil, kv.Unlim)
	if err != nil {
		return err
	}
	defer iterator.Close()
	for i := 0; iterator.HasNext(); i++ {
		key, value, err := iterator.Next()
		if err != nil {
			return err
		}
		if err := validateStoredRecord(i, key, value); err != nil {
			return err
		}
	}
	return nil
}
