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

package antiquary

import (
	"context"
	"encoding/binary"
	"fmt"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
)

func OldestStored(ctx context.Context, db kv.RoDB, snapshots *freezeblocks.CaplinSnapshots, stateSnapshots *snapshotsync.CaplinStateSnapshots, blobStorage blob_storage.BlobStorage, columnStorage blob_storage.DataColumnStorage, beaconConfigs ...*clparams.BeaconChainConfig) (clparams.OldestStoredResult, error) {
	result := clparams.OldestStoredResult{StateTables: make(map[string]clparams.StoredSlot)}
	var tx kv.Tx
	tables := make(map[string]struct{})
	if db != nil {
		var err error
		tx, err = db.BeginRo(ctx)
		if err != nil {
			return result, err
		}
		defer tx.Rollback()
		names, err := tx.ListTables()
		if err != nil {
			return result, err
		}
		for _, name := range names {
			tables[name] = struct{}{}
		}
	}

	if snapshots != nil {
		view := snapshots.View()
		result.Blocks = lowestVisibleSlot(view.BeaconBlocks())
		result.Sidecars = lowestVisibleSlot(view.BlobSidecars())
		view.Close()
	}

	blockRows, err := tableSlot(tx, tables, kv.BeaconBlocks, 8, kv.FirstKey, func(key []byte) uint64 {
		return binary.BigEndian.Uint64(key)
	})
	if err != nil {
		return result, err
	}
	result.Blocks = lowerStoredSlot(result.Blocks, blockRows)

	result.Sidecars, err = addHotSlot(result.Sidecars, blobStorage)
	if err != nil {
		return result, err
	}
	result.Sidecars, err = addHotSlot(result.Sidecars, columnStorage)
	if err != nil {
		return result, err
	}

	stateView := stateSnapshots.View()
	if stateView != nil {
		defer stateView.Close()
	}
	stateNames := snapshotsync.MakeCaplinStateSnapshotsTypes(nil, nil).KeyValueGetters
	for table := range stateNames {
		stored := clparams.StoredSlot{}
		if stateView != nil {
			stored = lowestVisibleSlot(stateView.VisibleSegments(table))
		}
		rows, err := tableSlot(tx, tables, table, 4, kv.FirstKey, base_encoding.Decode64FromBytes4)
		if err != nil {
			return result, err
		}
		stored = lowerStoredSlot(stored, rows)
		result.StateTables[table] = stored
	}
	last, err := tableSlot(tx, tables, kv.StateEvents, 4, kv.LastKey, base_encoding.Decode64FromBytes4)
	if err != nil {
		return result, err
	}
	if stateView != nil {
		segments := stateView.VisibleSegments(kv.StateEvents)
		if len(segments) > 0 {
			last = clparams.StoredSlot{Slot: max(last.Slot, segments[len(segments)-1].To()-1), Holds: true}
		}
	}
	if last.Holds {
		var beaconCfg *clparams.BeaconChainConfig
		switch {
		case len(beaconConfigs) > 0:
			beaconCfg = beaconConfigs[0]
		case stateSnapshots != nil:
			_, beaconCfg, _, _ = clparams.GetConfigsByNetworkName(stateSnapshots.Cfg().ChainName)
		case snapshots != nil:
			_, beaconCfg, _, _ = clparams.GetConfigsByNetworkName(snapshots.Cfg().ChainName)
		}
		result.States = oldestStateCoverage(result.StateTables, last.Slot, beaconCfg)
	}

	return result, nil
}

func oldestStateCoverage(tables map[string]clparams.StoredSlot, lastSlot uint64, cfg *clparams.BeaconChainConfig) clparams.StoredSlot {
	var start uint64
	if cfg != nil {
		start = cfg.GenesisSlot
	}
	for table, stored := range tables {
		var forkSlot uint64
		if cfg != nil && cfg.SlotsPerEpoch > 0 {
			forkEpoch := cfg.GetForkEpochByVersion(stateTableFork(table))
			if forkEpoch > lastSlot/cfg.SlotsPerEpoch {
				continue
			}
			forkSlot = forkEpoch * cfg.SlotsPerEpoch
		}
		if !stored.Holds || stored.Slot > lastSlot {
			return clparams.StoredSlot{}
		}
		if stored.Slot > forkSlot {
			start = max(start, stored.Slot)
		}
	}
	return clparams.StoredSlot{Slot: start, Holds: true}
}

func stateTableFork(table string) clparams.StateVersion {
	switch table {
	case kv.InactivityScores, kv.NextSyncCommittee, kv.CurrentSyncCommittee:
		return clparams.AltairVersion
	case kv.PendingConsolidations, kv.PendingPartialWithdrawals, kv.PendingDeposits,
		kv.PendingConsolidationsDump, kv.PendingPartialWithdrawalsDump, kv.PendingDepositsDump:
		return clparams.ElectraVersion
	case kv.Builders, kv.BuildersDump, kv.BuilderPendingWithdrawals, kv.BuilderPendingWithdrawalsDump,
		kv.PayloadExpectedWithdrawals, kv.PayloadExpectedWithdrawalsDump, kv.ExecutionPayloadAvailabilityTable,
		kv.BuilderPendingPaymentsTable, kv.LatestExecutionPayloadBidTable, kv.PtcWindowEpochTable:
		return clparams.GloasVersion
	default:
		return clparams.Phase0Version
	}
}

func lowestVisibleSlot(segments []*snapshotsync.VisibleSegment) clparams.StoredSlot {
	if len(segments) == 0 {
		return clparams.StoredSlot{}
	}
	return clparams.StoredSlot{Slot: segments[0].From(), Holds: true}
}

func lowerStoredSlot(left, right clparams.StoredSlot) clparams.StoredSlot {
	if !right.Holds || left.Holds && left.Slot <= right.Slot {
		return left
	}
	return right
}

func addHotSlot(stored clparams.StoredSlot, source interface{ EarliestStoredSlot() (uint64, bool, error) }) (clparams.StoredSlot, error) {
	if source == nil {
		return stored, nil
	}
	slot, found, err := source.EarliestStoredSlot()
	if err != nil {
		return stored, err
	}
	if !found {
		return stored, nil
	}
	return lowerStoredSlot(stored, clparams.StoredSlot{Slot: slot, Holds: true}), nil
}

func tableSlot(tx kv.Tx, tables map[string]struct{}, table string, keyLength int, readKey func(kv.Tx, string) ([]byte, error), decode func([]byte) uint64) (clparams.StoredSlot, error) {
	if tx == nil {
		return clparams.StoredSlot{}, nil
	}
	if _, ok := tables[table]; !ok {
		return clparams.StoredSlot{}, nil
	}
	key, err := readKey(tx, table)
	if err != nil {
		return clparams.StoredSlot{}, fmt.Errorf("read %s key: %w", table, err)
	}
	if key == nil {
		return clparams.StoredSlot{}, nil
	}
	if len(key) < keyLength {
		return clparams.StoredSlot{}, fmt.Errorf("invalid %s key length: %d", table, len(key))
	}
	return clparams.StoredSlot{Slot: decode(key[:keyLength]), Holds: true}, nil
}
