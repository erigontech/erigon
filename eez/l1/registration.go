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

package l1

import (
	"context"
	"errors"
	"fmt"

	"golang.org/x/sync/errgroup"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/eez/protocol"
)

var (
	// ErrNoManager reports a rollup the registry records no manager for yet.
	ErrNoManager = errors.New("rollup has no manager")
	// ErrNotManager reports an answer of a manager, or of a proof system it
	// keys, that does not decode.
	ErrNotManager = errors.New("not a rollup manager's answer")
)

// Key is a proof system's verification key in a manager, and the address
// its attestations recover to: zero for a proof system whose signer()
// reverts or returns no address.
type Key struct {
	VKey   common.Hash
	Signer common.Address
}

// Registration is what a rollup's manager holds at a block: the number of
// proofs it requires of a batch, and the proof systems it accepts.
type Registration struct {
	Threshold uint64
	Keys      map[common.Address]Key
}

// registrationReads bounds the reads of a registration run at once.
const registrationReads = 16

// ReadRecord reads the registry's record of rollupID after blockHash.
func ReadRecord(ctx context.Context, sr StateReader, registry common.Address, rollupID uint64, blockHash common.Hash) (*protocol.RollupConfig, error) {
	out, err := sr.CallAt(ctx, Call{To: registry, Data: protocol.EncodeRollups(rollupID)}, blockHash)
	if err != nil {
		return nil, fmt.Errorf("rollups(%d): %w", rollupID, err)
	}
	record, err := protocol.DecodeRollupsReturn(out)
	if err != nil {
		return nil, fmt.Errorf("%w: %x answered rollups(%d) at L1 block %x: %w", ErrNotRollups, registry, rollupID, blockHash, err)
	}
	return record, nil
}

// RegisteredRecord reads the registry's record of rollupID after blockHash,
// nil when the block holds no registry code or no record of the rollup.
func RegisteredRecord(ctx context.Context, sr StateReader, registry common.Address, rollupID uint64, blockHash common.Hash) (*protocol.RollupConfig, error) {
	code, err := sr.CodeAt(ctx, registry, blockHash)
	if err != nil {
		return nil, fmt.Errorf("registry code: %w", err)
	}
	if len(code) == 0 {
		return nil, nil
	}
	record, err := ReadRecord(ctx, sr, registry, rollupID, blockHash)
	if err != nil || record.RollupContract == (common.Address{}) {
		return nil, err
	}
	return record, nil
}

// ReadKey reads, after blockHash, manager's verificationKey of proofSystem
// and, when nonzero, the proof system's signer().
func ReadKey(ctx context.Context, sr StateReader, manager, proofSystem common.Address, blockHash common.Hash) (Key, error) {
	vkey, err := readManager(ctx, sr, manager, protocol.EncodeVerificationKey(proofSystem), "verificationKey", protocol.DecodeVerificationKey, blockHash)
	if err != nil || vkey == (common.Hash{}) {
		return Key{}, err
	}
	// One that names no signer is still keyed: the others may reach the
	// threshold.
	signer, err := readManager(ctx, sr, proofSystem, protocol.EncodeSigner(), "signer", protocol.DecodeSigner, blockHash)
	if errors.Is(err, ErrReverted) || errors.Is(err, ErrNotManager) {
		return Key{VKey: vkey}, nil
	}
	if err != nil {
		return Key{}, err
	}
	return Key{VKey: vkey, Signer: signer}, nil
}

func readManager[T any](ctx context.Context, sr StateReader, to common.Address, data []byte, what string, decode func([]byte) (T, error), blockHash common.Hash) (v T, err error) {
	// A read run with others is not sent once one failed.
	if err := ctx.Err(); err != nil {
		return v, err
	}
	out, err := sr.CallAt(ctx, Call{To: to, Data: data}, blockHash)
	if err != nil {
		return v, fmt.Errorf("%s of %x: %w", what, to, err)
	}
	if v, err = decode(out); err != nil {
		return v, fmt.Errorf("%w: %s of %x at L1 block %x: %w", ErrNotManager, what, to, blockHash, err)
	}
	return v, nil
}

// ReadRegistration reads, after blockHash, the registration of proofSystems
// by rollupID's manager: threshold() and each proof system's key. A zero key
// leaves a proof system out. Once the manager is known, the reads run
// registrationReads at a time.
func ReadRegistration(ctx context.Context, sr StateReader, registry common.Address, rollupID uint64, proofSystems []common.Address, blockHash common.Hash) (Registration, error) {
	record, err := ReadRecord(ctx, sr, registry, rollupID, blockHash)
	if err != nil {
		return Registration{}, err
	}
	manager := record.RollupContract
	if manager == (common.Address{}) {
		return Registration{}, fmt.Errorf("%w: rollup %d", ErrNoManager, rollupID)
	}
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(registrationReads)
	reg := Registration{Keys: map[common.Address]Key{}}
	g.Go(func() (err error) {
		reg.Threshold, err = readManager(gctx, sr, manager, protocol.EncodeThreshold(), "threshold", protocol.DecodeThreshold, blockHash)
		return err
	})
	keys := make([]Key, len(proofSystems))
	for i, ps := range proofSystems {
		g.Go(func() (err error) {
			keys[i], err = ReadKey(gctx, sr, manager, ps, blockHash)
			return err
		})
	}
	if err := g.Wait(); err != nil {
		return Registration{}, err
	}
	for i, k := range keys {
		if k.VKey != (common.Hash{}) {
			reg.Keys[proofSystems[i]] = k
		}
	}
	return reg, nil
}
