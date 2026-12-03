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
	"bytes"
	"context"
	"errors"
	"fmt"

	"github.com/klauspost/compress/zstd"
	"golang.org/x/sync/errgroup"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/persistence/format/snapshot_format"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/estimate"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/snaptype"
)

type caplinBlockSegmentResult struct {
	from            uint64
	to              uint64
	firstSlot       uint64
	firstParentRoot common.Hash
	firstRoot       common.Hash
	predecessor     caplinPredecessor
	failure         error
}

type caplinChainState uint8

const (
	caplinChainStart caplinChainState = iota
	caplinChainKnown
	caplinChainUnknown
)

type caplinPredecessor struct {
	state caplinChainState
	root  common.Hash
}

type caplinBlockWordCallback func(uint64, *cltypes.SignedBeaconBlockHeader, common.Hash, caplinPredecessor) error

type (
	caplinBlockWorkerHookKey struct{}
	caplinWorkerLimitKey     struct{}
)

type caplinBlockWorkerHook func(context.Context, *snapshotsync.VisibleSegment)

func withCaplinBlockWorkerHook(ctx context.Context, hook caplinBlockWorkerHook) context.Context {
	return context.WithValue(ctx, caplinBlockWorkerHookKey{}, hook)
}

func withCaplinWorkerLimit(ctx context.Context, limit int) context.Context {
	return context.WithValue(ctx, caplinWorkerLimitKey{}, limit)
}

func caplinWorkerLimit(ctx context.Context) int {
	if limit, ok := ctx.Value(caplinWorkerLimitKey{}).(int); ok && limit > 0 {
		return limit
	}
	return estimate.AlmostAllCPUs()
}

func checkCaplinHiddenSegments(ctx context.Context, snapshots caplinSnapshotWalker, visible snapshotsync.VisibleSegments, snapshotName, checkName string, segmentType snaptype.Enum, failFast bool, report func(error) error) error {
	visibleSegments := make(map[*snapshotsync.DirtySegment]struct{}, len(visible))
	for _, segment := range visible {
		visibleSegments[segment.Src()] = struct{}{}
	}
	var stopErr error
	snapshots.WalkDirtySegments(segmentType, func(segment *snapshotsync.DirtySegment) bool {
		if segment.Decompressor == nil {
			return true
		}
		if _, ok := visibleSegments[segment]; ok {
			return true
		}
		if err := checkCaplinSnapshotSegmentTo(ctx, snapshotName, segment, nil, segment.To(), failFast); err != nil {
			err = fmt.Errorf("%s: %s: %w", checkName, segment.FileName(), err)
			if reportErr := report(err); reportErr != nil {
				stopErr = reportErr
				return false
			}
		}
		return true
	})
	return stopErr
}

func CheckCaplinBlocks(ctx context.Context, snapshots *freezeblocks.CaplinSnapshots, beaconCfg *clparams.BeaconChainConfig, genesisBlockRoot *common.Hash, failFast bool, logger log.Logger) error {
	if snapshots == nil {
		return fmt.Errorf("beacon snapshot integrity: caplin snapshots are unavailable")
	}
	if beaconCfg == nil {
		return fmt.Errorf("beacon snapshot integrity: beacon chain config is missing")
	}

	view := snapshots.View()
	defer view.Close()

	var firstErr error
	report := caplinIntegrityReporter("CaplinBlocks", logger, failFast, &firstErr)

	if err := checkCaplinSnapshotFiles(snapshots, snapshots.Dir(), snaptype.BeaconBlocks.Enum(), "beacon", report); err != nil {
		return err
	}
	if err := checkCaplinSnapshotIndexes(snapshots, snapshots.Dir(), snaptype.BeaconBlocks.Enum(), "beacon", 0, report); err != nil {
		return err
	}
	for _, visibleErr := range checkCaplinSnapshotsVisible(snapshots, view.BeaconBlocks(), snaptype.BeaconBlocks.Enum(), "beacon") {
		if reportErr := report(visibleErr); reportErr != nil {
			return reportErr
		}
	}
	if err := checkCaplinHiddenSegments(ctx, snapshots, view.BeaconBlocks(), "beacon", "CaplinBlocks", snaptype.BeaconBlocks.Enum(), failFast, report); err != nil {
		return err
	}

	beaconSegments := view.BeaconBlocks()
	if len(beaconSegments) == 0 {
		if firstErr == nil {
			logger.Warn("[integrity] CaplinBlocks: no beacon block segments found")
		}
		return firstErr
	}
	if genesisBlockRoot == nil {
		logger.Warn("[integrity] CaplinBlocks: genesis block root unavailable, skipping genesis anchor")
	}
	if from := beaconSegments[0].From(); from != 0 {
		err := fmt.Errorf("beacon snapshot segments start at slot %d, expected slot 0", from)
		if reportErr := report(err); reportErr != nil {
			return reportErr
		}
	}
	results := make([]caplinBlockSegmentResult, len(beaconSegments))
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(caplinWorkerLimit(ctx))
	for i, segment := range beaconSegments {
		g.Go(func() error {
			result, err := checkCaplinBlockSegmentOnePass(gctx, segment, beaconCfg, nil, segment.To(), "CaplinBlocks", failFast)
			results[i] = result
			if err != nil && (failFast || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
				return err
			}
			return nil
		})
	}
	waitErr := g.Wait()
	for i := range results {
		if reportErr := report(results[i].failure); reportErr != nil {
			return reportErr
		}
	}
	if waitErr != nil {
		if firstErr != nil {
			return errors.Join(firstErr, waitErr)
		}
		logger.Error("[integrity] CaplinBlocks", "err", waitErr)
		return waitErr
	}

	chainState := caplinChainStart
	if beaconSegments[0].From() != 0 {
		chainState = caplinChainUnknown
	}
	var previousRoot common.Hash
	for i := range results {
		result := &results[i]
		if result.failure != nil {
			chainState = caplinChainUnknown
			continue
		}
		if result.predecessor.state == caplinChainKnown {
			switch chainState {
			case caplinChainStart:
				if genesisBlockRoot != nil {
					if result.firstSlot == 0 {
						if result.firstRoot != *genesisBlockRoot {
							err := fmt.Errorf("beacon snapshot segment %d-%d slot %d: expected genesis block root %s, got header root %s", result.from, result.to, result.firstSlot, genesisBlockRoot.Hex(), result.firstRoot.Hex())
							if reportErr := report(err); reportErr != nil {
								return reportErr
							}
						}
					} else if result.firstParentRoot != *genesisBlockRoot {
						err := fmt.Errorf("beacon snapshot segment %d-%d slot %d: expected genesis parent root %s, got %s", result.from, result.to, result.firstSlot, genesisBlockRoot.Hex(), result.firstParentRoot.Hex())
						if reportErr := report(err); reportErr != nil {
							return reportErr
						}
					}
				}
			case caplinChainKnown:
				if result.firstParentRoot != previousRoot {
					err := fmt.Errorf("beacon snapshot segment %d-%d slot %d: expected parent root %s, got %s", result.from, result.to, result.firstSlot, previousRoot.Hex(), result.firstParentRoot.Hex())
					if reportErr := report(err); reportErr != nil {
						return reportErr
					}
				}
			}
		}
		if result.predecessor.state == caplinChainKnown {
			previousRoot = result.predecessor.root
			chainState = caplinChainKnown
		}
	}
	return firstErr
}

func checkCaplinBlockSegmentOnePass(ctx context.Context, segment *snapshotsync.VisibleSegment, beaconCfg *clparams.BeaconChainConfig, onWord caplinBlockWordCallback, decodeTo uint64, checkName string, failFast bool) (caplinBlockSegmentResult, error) {
	from, to := segment.Src().GetRange()
	result := caplinBlockSegmentResult{from: from, to: to, predecessor: caplinPredecessor{state: caplinChainStart}}
	if hook, ok := ctx.Value(caplinBlockWorkerHookKey{}).(caplinBlockWorkerHook); ok {
		hook(ctx, segment)
	}
	decoder, err := zstd.NewReader(nil)
	if err != nil {
		result.failure = fmt.Errorf("%s: %s: beacon snapshot segment %d-%d: create zstd decoder: %w", checkName, segment.Src().FileName(), from, to, err)
		return result, result.failure
	}
	defer decoder.Close()
	structureErr := checkCaplinSnapshotSegmentTo(ctx, "beacon", segment.Src(), func(ordinal uint64, word []byte) error {
		return processCaplinBlockWord(&result, decoder, beaconCfg, from, to, ordinal, word, onWord)
	}, decodeTo, failFast)
	if structureErr != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return result, ctxErr
		}
		result.failure = fmt.Errorf("%s: %s: %w", checkName, segment.Src().FileName(), structureErr)
		return result, result.failure
	}
	return result, nil
}

func processCaplinBlockWord(result *caplinBlockSegmentResult, decoder *zstd.Decoder, beaconCfg *clparams.BeaconChainConfig, from, to, ordinal uint64, word []byte, onWord caplinBlockWordCallback) error {
	slot := from + ordinal
	if len(word) == 0 {
		if onWord != nil {
			return onWord(slot, nil, common.Hash{}, result.predecessor)
		}
		return nil
	}
	if err := decoder.Reset(bytes.NewReader(word)); err != nil {
		return fmt.Errorf("beacon snapshot segment %d-%d slot %d: reset block decoder: %w", from, to, slot, err)
	}
	expectedVersion := beaconCfg.GetCurrentStateVersion(slot / beaconCfg.SlotsPerEpoch)
	header, decodedBodyRoot, err := snapshot_format.ReadBlockHeaderFromSnapshotForIntegrity(decoder, beaconCfg, slot, expectedVersion)
	if err != nil {
		return fmt.Errorf("beacon snapshot segment %d-%d slot %d: read block header: %w", from, to, slot, err)
	}
	if header.Header.Slot != slot {
		return fmt.Errorf("beacon snapshot segment %d-%d slot %d: expected header slot %d, got %d", from, to, slot, slot, header.Header.Slot)
	}
	if header.Header.BodyRoot != decodedBodyRoot {
		return fmt.Errorf("beacon snapshot segment %d-%d slot %d: expected body root %s, got %s", from, to, slot, header.Header.BodyRoot.Hex(), decodedBodyRoot.Hex())
	}
	root, err := header.Header.HashSSZ()
	if err != nil {
		return fmt.Errorf("beacon snapshot segment %d-%d slot %d: hash block header: %w", from, to, slot, err)
	}
	previous := result.predecessor
	if previous.state == caplinChainKnown && header.Header.ParentRoot != previous.root {
		return fmt.Errorf("beacon snapshot segment %d-%d slot %d: expected parent root %s, got %s", from, to, slot, previous.root.Hex(), header.Header.ParentRoot.Hex())
	}
	if result.predecessor.state != caplinChainKnown {
		result.firstSlot = slot
		result.firstParentRoot = header.Header.ParentRoot
		result.firstRoot = root
	}
	result.predecessor = caplinPredecessor{state: caplinChainKnown, root: root}
	if onWord != nil {
		if err := onWord(slot, header, root, previous); err != nil {
			return err
		}
	}
	return nil
}
