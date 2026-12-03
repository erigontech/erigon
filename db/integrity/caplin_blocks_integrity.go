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
	"github.com/erigontech/erigon/cl/persistence/format/snapshot_format"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/estimate"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/snaptype"
)

// caplinBlockSegmentResult holds the ends of the chain a segment carries: the first block links it to
// its predecessor, the last block root links the next segment to it.
type caplinBlockSegmentResult struct {
	firstSlot       uint64
	firstParentRoot common.Hash
	firstRoot       common.Hash
	lastRoot        common.Hash
	hasBlock        bool
	failure         error
}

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

func CheckCaplinBlocks(ctx context.Context, snapshots *freezeblocks.CaplinSnapshots, beaconCfg *clparams.BeaconChainConfig, genesisBlockRoot *common.Hash, failFast bool, logger log.Logger) error {
	if err := ctx.Err(); err != nil {
		return err
	}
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
	if err := checkCaplinSnapshotIndexes(snapshots, snapshots.Dir(), snaptype.BeaconBlocks.Enum(), "beacon", 0, report, logger); err != nil {
		return err
	}
	for _, visibleErr := range checkCaplinSnapshotsVisible(snapshots, view.BeaconBlocks(), snaptype.BeaconBlocks.Enum(), "beacon", logger) {
		if reportErr := report(visibleErr); reportErr != nil {
			return reportErr
		}
	}

	beaconSegments := view.BeaconBlocks()
	if len(beaconSegments) == 0 {
		if firstErr == nil {
			logger.Warn("[integrity] CaplinBlocks: no beacon block segments found")
		}
		return errors.Join(firstErr, ctx.Err())
	}
	if genesisBlockRoot == nil {
		logger.Warn("[integrity] CaplinBlocks: genesis block root unavailable, skipping genesis anchor")
	}
	if from := beaconSegments[0].From(); from != 0 {
		if reportErr := report(fmt.Errorf("beacon snapshot segments start at slot %d, expected slot 0", from)); reportErr != nil {
			return reportErr
		}
	}

	results := make([]caplinBlockSegmentResult, len(beaconSegments))
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(estimate.AlmostAllCPUs())
	for i, segment := range beaconSegments {
		g.Go(func() error {
			if hook, ok := gctx.Value(caplinBlockWorkerHookKey{}).(caplinBlockWorkerHook); ok {
				hook(gctx, segment)
			}
			results[i] = checkCaplinBlockSegment(gctx, segment, beaconCfg, failFast)
			err := results[i].failure
			if err != nil && (failFast || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
				return err
			}
			return nil
		})
	}
	waitErr := g.Wait()
	// A sibling failure cancels the group, so the other workers report the cancellation instead of
	// their own result; the real failure is reported from its own segment.
	groupFailed := waitErr != nil && !errors.Is(waitErr, context.Canceled) && !errors.Is(waitErr, context.DeadlineExceeded)
	for i := range results {
		failure := results[i].failure
		if groupFailed && (errors.Is(failure, context.Canceled) || errors.Is(failure, context.DeadlineExceeded)) {
			continue
		}
		if reportErr := report(failure); reportErr != nil {
			return reportErr
		}
	}
	if waitErr != nil {
		if firstErr != nil {
			return errors.Join(firstErr, waitErr)
		}
		return waitErr
	}

	// expected is the parent root the next read block must carry. It is unknown until a block is read
	// and becomes unknown again after a gap or a failed segment, while a segment whose slots were all
	// missed keeps the last known root.
	var expected common.Hash
	hasExpected := genesisBlockRoot != nil && beaconSegments[0].From() == 0
	if hasExpected {
		expected = *genesisBlockRoot
	}
	fromGenesis := hasExpected
	for i := range results {
		result := &results[i]
		if result.failure != nil {
			hasExpected, fromGenesis = false, false
			continue
		}
		if hasExpected && result.hasBlock {
			fileName := beaconSegments[i].Src().FileName()
			if result.firstSlot == 0 {
				if result.firstRoot != expected {
					if reportErr := report(fmt.Errorf("beacon snapshot segment %s slot %d: expected genesis block root %s, got header root %s", fileName, result.firstSlot, expected.Hex(), result.firstRoot.Hex())); reportErr != nil {
						return reportErr
					}
				}
			} else if result.firstParentRoot != expected {
				anchor := "parent"
				if fromGenesis {
					anchor = "genesis parent"
				}
				if reportErr := report(fmt.Errorf("beacon snapshot segment %s slot %d: expected %s root %s, got %s", fileName, result.firstSlot, anchor, expected.Hex(), result.firstParentRoot.Hex())); reportErr != nil {
					return reportErr
				}
			}
		}
		if result.hasBlock {
			expected, hasExpected, fromGenesis = result.lastRoot, true, false
		}
	}
	return errors.Join(firstErr, ctx.Err())
}

func checkCaplinBlockSegment(ctx context.Context, segment *snapshotsync.VisibleSegment, beaconCfg *clparams.BeaconChainConfig, failFast bool) (result caplinBlockSegmentResult) {
	decoder, err := zstd.NewReader(nil)
	if err != nil {
		result.failure = fmt.Errorf("CaplinBlocks: %s: create zstd decoder: %w", segment.Src().FileName(), err)
		return result
	}
	defer decoder.Close()
	from, fileName := segment.From(), segment.Src().FileName()
	err = checkCaplinSnapshotSegment(ctx, "beacon", segment.Src(), failFast, func(ordinal uint64, word []byte) error {
		return checkCaplinBlockWord(&result, decoder, beaconCfg, from+ordinal, fileName, word)
	})
	if err != nil {
		result.failure = fmt.Errorf("CaplinBlocks: %w", err)
	}
	return result
}

func checkCaplinBlockWord(result *caplinBlockSegmentResult, decoder *zstd.Decoder, beaconCfg *clparams.BeaconChainConfig, slot uint64, fileName string, word []byte) error {
	if len(word) == 0 {
		return nil
	}
	if err := decoder.Reset(bytes.NewReader(word)); err != nil {
		return fmt.Errorf("beacon snapshot segment %s slot %d: reset block decoder: %w", fileName, slot, err)
	}
	expectedVersion := beaconCfg.GetCurrentStateVersion(slot / beaconCfg.SlotsPerEpoch)
	header, decodedBodyRoot, err := snapshot_format.ReadBlockHeaderFromSnapshotForIntegrity(decoder, beaconCfg, slot, expectedVersion)
	if err != nil {
		return fmt.Errorf("beacon snapshot segment %s slot %d: read block header: %w", fileName, slot, err)
	}
	if header.Header.Slot != slot {
		return fmt.Errorf("beacon snapshot segment %s slot %d: expected header slot %d, got %d", fileName, slot, slot, header.Header.Slot)
	}
	if header.Header.BodyRoot != decodedBodyRoot {
		return fmt.Errorf("beacon snapshot segment %s slot %d: expected body root %s, got %s", fileName, slot, header.Header.BodyRoot.Hex(), decodedBodyRoot.Hex())
	}
	root, err := header.Header.HashSSZ()
	if err != nil {
		return fmt.Errorf("beacon snapshot segment %s slot %d: hash block header: %w", fileName, slot, err)
	}
	if result.hasBlock && header.Header.ParentRoot != result.lastRoot {
		return fmt.Errorf("beacon snapshot segment %s slot %d: expected parent root %s, got %s", fileName, slot, result.lastRoot.Hex(), header.Header.ParentRoot.Hex())
	}
	if !result.hasBlock {
		result.firstSlot = slot
		result.firstParentRoot = header.Header.ParentRoot
		result.firstRoot = common.Hash(root)
	}
	result.hasBlock = true
	result.lastRoot = common.Hash(root)
	return nil
}
