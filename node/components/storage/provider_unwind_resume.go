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

package storage

import (
	"context"
	"fmt"

	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/kvcfg"
)

// resumeRecordedUnwind finishes the removal a committed cut left owing. The
// list of what to remove dies with the process that staged it; the target does
// not, and the removal is a function of the target and the directory, so the
// record is enough to derive the work again.
func (p *Provider) resumeRecordedUnwind(ctx context.Context) error {
	if p.ChainDB == nil {
		return nil
	}
	var (
		toBlock uint64
		owed    bool
	)
	if err := p.ChainDB.View(ctx, func(tx kv.Tx) error {
		var err error
		toBlock, owed, err = kvcfg.UnwindTo(tx)
		return err
	}); err != nil {
		return fmt.Errorf("storage.Provider: read unwind record: %w", err)
	}
	if !owed {
		return nil
	}

	removed := p.sweepBlockOrphansPastBlock(toBlock)
	if p.logger != nil {
		p.logger.Info("[storage] resuming the trim a committed unwind left owing",
			"toBlock", toBlock, "removed", len(removed))
	}
	return p.clearUnwindRecord(ctx)
}
