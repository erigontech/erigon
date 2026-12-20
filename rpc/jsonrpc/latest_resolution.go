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
	"context"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/membatchwithdb"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/rpchelper"
)

// latestResolution is how the "latest" tag resolved in one committed DB view.
type latestResolution struct {
	viewID uint64
	number uint64
	hash   common.Hash
	latest bool
}

// resolveExecutedBlock is rpchelper.ResolveExecutedBlock with the "latest" tag
// resolved once per committed DB view: a view does not change until the next
// commit, so every tx opened on it resolves "latest" the same way. A tx pinned
// to an overlay is not cached, because its view ID names only the committed part.
func (api *BaseAPI) resolveExecutedBlock(ctx context.Context, tx kv.Tx, blockNrOrHash rpc.BlockNumberOrHash) (uint64, common.Hash, bool, error) {
	if number, ok := blockNrOrHash.Number(); !ok || number != rpc.LatestBlockNumber {
		return rpchelper.ResolveExecutedBlock(ctx, true, blockNrOrHash, tx, api._blockReader)
	}
	overlay, _ := membatchwithdb.ViewOverlay(tx)
	viewID := tx.ViewID()
	cacheable := overlay == nil && viewID != 0
	if cacheable {
		if r := api._latestResolution.Load(); r != nil && r.viewID == viewID {
			return r.number, r.hash, r.latest, nil
		}
	}
	number, hash, latest, err := rpchelper.ResolveExecutedBlock(ctx, true, blockNrOrHash, tx, api._blockReader)
	if err != nil {
		return 0, common.Hash{}, false, err
	}
	if cacheable {
		api._latestResolution.Store(&latestResolution{viewID: viewID, number: number, hash: hash, latest: latest})
	}
	return number, hash, latest, nil
}
