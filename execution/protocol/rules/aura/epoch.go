// Copyright 2024 The Erigon Authors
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

package aura

import (
	"context"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/rawdb"
)

type NonTransactionalEpochReader struct {
	db       kv.RwDB
	readonly bool
	// When set, writes stay in these maps instead of the database, and reads look here first. They are kept by number:
	// they come from one chain being built, whose block hashes change once the state root is set after finalization.
	epochs, pendingEpochs map[uint64]memoryEpoch
}

type memoryEpoch struct {
	hash  common.Hash // the block's hash from before its state root was set
	proof []byte
}

func newEpochReader(db kv.RwDB) *NonTransactionalEpochReader {
	return &NonTransactionalEpochReader{db: db}
}

// withMemoryWrites returns a reader over the same database that keeps its own writes in memory.
func (cr *NonTransactionalEpochReader) withMemoryWrites() *NonTransactionalEpochReader {
	return &NonTransactionalEpochReader{db: cr.db, epochs: map[uint64]memoryEpoch{}, pendingEpochs: map[uint64]memoryEpoch{}}
}

func (cr *NonTransactionalEpochReader) GetEpoch(hash common.Hash, number uint64) (v []byte, err error) {
	if e, ok := cr.epochs[number]; ok {
		return e.proof, nil
	}
	return v, cr.db.View(context.Background(), func(tx kv.Tx) error {
		v, err = rawdb.ReadEpoch(tx, number, hash)
		return err
	})
}

func (cr *NonTransactionalEpochReader) PutEpoch(hash common.Hash, number uint64, proof []byte) error {
	if cr.epochs != nil {
		cr.epochs[number] = memoryEpoch{hash, proof}
		return nil
	}
	if cr.readonly {
		return nil
	}
	return cr.db.UpdateNosync(context.Background(), func(tx kv.RwTx) error {
		return rawdb.WriteEpoch(tx, number, hash, proof)
	})
}

func (cr *NonTransactionalEpochReader) GetPendingEpoch(hash common.Hash, number uint64) (v []byte, err error) {
	if e, ok := cr.pendingEpochs[number]; ok {
		return e.proof, nil
	}
	return v, cr.db.View(context.Background(), func(tx kv.Tx) error {
		v, err = rawdb.ReadPendingEpoch(tx, number, hash)
		return err
	})
}

func (cr *NonTransactionalEpochReader) PutPendingEpoch(hash common.Hash, number uint64, proof []byte) error {
	if cr.pendingEpochs != nil {
		cr.pendingEpochs[number] = memoryEpoch{hash, proof}
		return nil
	}
	if cr.readonly {
		return nil
	}
	return cr.db.UpdateNosync(context.Background(), func(tx kv.RwTx) error {
		return rawdb.WritePendingEpoch(tx, number, hash, proof)
	})
}

// hasPendingEpochAt reports whether a pending epoch is stored at number on any branch.
func (cr *NonTransactionalEpochReader) hasPendingEpochAt(number uint64) (has bool, err error) {
	if _, ok := cr.pendingEpochs[number]; ok {
		return true, nil
	}
	return has, cr.db.View(context.Background(), func(tx kv.Tx) error {
		has, err = rawdb.HasPendingEpochAt(tx, number)
		return err
	})
}

func (cr *NonTransactionalEpochReader) FindBeforeOrEqualNumber(number uint64) (blockNum uint64, blockHash common.Hash, transitionProof []byte, err error) {
	if err := cr.db.View(context.Background(), func(tx kv.Tx) (err error) {
		blockNum, blockHash, transitionProof, err = rawdb.FindEpochBeforeOrEqualNumber(tx, number)
		return err
	}); err != nil {
		return 0, common.Hash{}, nil, err
	}
	// An epoch kept in memory belongs to the chain being built, so it wins over a stored one at the same number.
	for n, e := range cr.epochs {
		if n <= number && (transitionProof == nil || n >= blockNum) {
			blockNum, blockHash, transitionProof = n, e.hash, e.proof
		}
	}
	return blockNum, blockHash, transitionProof, nil
}
