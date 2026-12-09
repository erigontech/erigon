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

package manifest_exchange

import (
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/downloader"
)

// AnchorValidatorFn filters a peer manifest to the entries whose chain anchor
// this node does not know to be wrong.
type AnchorValidatorFn func(*downloader.ChainTomlV2) *downloader.ChainTomlV2

// AnchorValidator drops every entry whose published state root contradicts
// the root this node's chain records for the block the claim names.
//
// The check costs nothing and runs before any download, because the claim is
// about a block rather than about bytes. An entry this node cannot check yet
// is kept: it is behind the claim, which is not the same as the claim being
// false.
func AnchorValidator(headerRoot downloader.HeaderStateRootFn, logger log.Logger) AnchorValidatorFn {
	return func(adv *downloader.ChainTomlV2) *downloader.ChainTomlV2 {
		if adv == nil {
			return nil
		}
		bad := downloader.FindMismatchedAnchors(adv, headerRoot)
		if len(bad) == 0 {
			return adv
		}
		drop := make(map[string]struct{}, len(bad))
		for _, b := range bad {
			drop[b.Name] = struct{}{}
			if logger != nil {
				logger.Warn("[manifest_exchange] entry dropped — anchor contradicts the chain",
					"file", b.Name, "atBlock", b.AtBlock,
					"claimed", b.Manifest, "chain", b.ChainState)
			}
		}
		adv.Withhold(drop)
		return adv
	}
}
