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

// ErrNoManager reports a rollup the registry records no manager for yet.
var ErrNoManager = errors.New("rollup has no manager")

// Key is a proof system's verification key in a manager, and the address
// its attestations recover to: zero for a proof system whose signer()
// reverts or returns no address.
type Key struct {
	VKey   common.Hash
	Signer common.Address
}

// Registration is what L1 holds of a rollup at a block: the L2 block hash
// the registry settled it at, the number of proofs its manager requires of
// a batch, and the proof systems it accepts.
type Registration struct {
	Root      common.Hash
	Threshold uint64
	Keys      map[common.Address]Key
}

// registrationReads bounds the reads of a registration run at once.
const registrationReads = 16

// ReadRegistration reads, after blockHash, the root of rollupID and the
// registration of proofSystems by its manager: threshold(), each proof system's
// verificationKey and, for one the manager keys, its signer(). A zero key
// leaves a proof system out. Once the manager is known, the reads run
// registrationReads at a time.
func ReadRegistration(ctx context.Context, sr StateReader, registry common.Address, rollupID uint64, proofSystems []common.Address, blockHash common.Hash) (Registration, error) {
	out, err := sr.CallAt(ctx, Call{To: registry, Data: protocol.EncodeRollups(rollupID)}, blockHash)
	if err != nil {
		return Registration{}, fmt.Errorf("rollups(%d): %w", rollupID, err)
	}
	record, err := protocol.DecodeRollupsReturn(out)
	if err != nil {
		return Registration{}, fmt.Errorf("%w: %x answered rollups(%d): %w", ErrNotRollups, registry, rollupID, err)
	}
	manager := record.RollupContract
	if manager == (common.Address{}) {
		return Registration{}, fmt.Errorf("%w: rollup %d", ErrNoManager, rollupID)
	}
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(registrationReads)
	read := func(to common.Address, data []byte, what string) ([]byte, error) {
		// A read failed: those queued are not sent.
		if err := gctx.Err(); err != nil {
			return nil, err
		}
		out, err := sr.CallAt(gctx, Call{To: to, Data: data}, blockHash)
		if err != nil {
			return nil, fmt.Errorf("%s of %x: %w", what, to, err)
		}
		return out, nil
	}
	var threshold uint64
	g.Go(func() error {
		out, err := read(manager, protocol.EncodeThreshold(), "threshold")
		if err != nil {
			return err
		}
		threshold, err = protocol.DecodeThreshold(out)
		return err
	})
	keys := make([]Key, len(proofSystems))
	for i, ps := range proofSystems {
		g.Go(func() error {
			out, err := read(manager, protocol.EncodeVerificationKey(ps), "verificationKey")
			if err != nil {
				return err
			}
			vkey, err := protocol.DecodeVerificationKey(out)
			if err != nil || vkey == (common.Hash{}) {
				return err
			}
			keys[i] = Key{VKey: vkey}
			// One that names no signer is still keyed: the others may reach
			// the threshold.
			out, err = read(ps, protocol.EncodeSigner(), "signer")
			if errors.Is(err, ErrReverted) {
				return nil
			}
			if err != nil {
				return err
			}
			keys[i].Signer, _ = protocol.DecodeSigner(out)
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return Registration{}, err
	}
	reg := Registration{Root: record.Root, Threshold: threshold, Keys: map[common.Address]Key{}}
	for i, k := range keys {
		if k.VKey != (common.Hash{}) {
			reg.Keys[proofSystems[i]] = k
		}
	}
	return reg, nil
}
