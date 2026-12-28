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

package app

import (
	"context"
	"fmt"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/snaptype"
)

type caplinIntegrityFloors struct {
	blocks         uint64
	statesFromZero bool
	blobs          uint64
	blobArchive    bool
}

func caplinFloorsAt(retention clparams.CaplinRetention, beaconCfg *clparams.BeaconChainConfig, currentSlot, blobsFromSlot uint64) caplinIntegrityFloors {
	blobFloor := retention.Sidecars.Slot
	if !retention.Sidecars.Archive {
		blobFloor = beaconCfg.BlobBackfillFloor(currentSlot, retention.Sidecars)
	}
	floors := caplinIntegrityFloors{
		statesFromZero: retention.States,
		blobs:          max(blobsFromSlot, blobFloor),
		blobArchive:    retention.Sidecars.Archive,
	}
	if !retention.Blocks {
		floors.blocks = snaptype.RoundUpToCaplinMergeLimit(beaconCfg.BlockServeRangeStartSlot(currentSlot))
	}
	return floors
}

func readCaplinIntegrityFloors(ctx context.Context, indexDB kv.RoDB, beaconCfg *clparams.BeaconChainConfig, loadGenesisTime func() (*uint64, error), blobsFromSlot uint64, logger log.Logger) (caplinIntegrityFloors, error) {
	var retention *clparams.CaplinRetention
	if indexDB != nil {
		if err := indexDB.View(ctx, func(tx kv.Tx) error {
			var err error
			retention, err = beacon_indicies.ReadCaplinRetention(tx)
			if err == nil && retention == nil {
				retention, err = beacon_indicies.ReadCaplinRetentionPending(tx)
			}
			return err
		}); err != nil {
			return caplinIntegrityFloors{}, fmt.Errorf("read Caplin retention: %w", err)
		}
	}
	if retention == nil {
		return caplinIntegrityFloors{statesFromZero: true, blobs: blobsFromSlot, blobArchive: true}, nil
	}
	genesisTime, err := loadGenesisTime()
	if err != nil {
		return caplinIntegrityFloors{}, err
	}
	if genesisTime == nil {
		genesisTime = &beaconCfg.MinGenesisTime
	}
	currentSlot := eth_clock.NewEthereumClock(*genesisTime, common.Hash{}, beaconCfg).GetCurrentSlot()
	floors := caplinFloorsAt(*retention, beaconCfg, currentSlot, blobsFromSlot)
	logger.Info("[integrity] using Caplin retention", "flags", retention.Flags(), "blocksFrom", floors.blocks, "blobsFrom", floors.blobs)
	return floors, nil
}
