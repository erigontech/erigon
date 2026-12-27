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
	"cmp"
	"context"
	"crypto/sha1"
	"errors"
	"fmt"
	"math"

	"golang.org/x/sync/errgroup"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/estimate"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/snaptype"
)

// CheckCaplinBlobSidecars verifies frozen blob snapshot coverage, canonical identity, and cryptographic proofs.
func CheckCaplinBlobSidecars(ctx context.Context, db kv.RoDB, snapshots *freezeblocks.CaplinSnapshots, beaconCfg *clparams.BeaconChainConfig, blobsFromSlot uint64, blobArchive bool, failFast bool, cache *IntegrityCache, logger log.Logger) error {
	if snapshots == nil {
		return fmt.Errorf("blob snapshot integrity: caplin snapshots are unavailable")
	}
	if beaconCfg == nil {
		return fmt.Errorf("blob snapshot integrity: beacon chain config is missing")
	}
	if db == nil {
		return fmt.Errorf("blob snapshot integrity: canonical database is unavailable")
	}
	var firstErr error
	report := caplinIntegrityReporter("CaplinBlobSidecars", logger, failFast, &firstErr)
	if err := checkCaplinSnapshotFiles(snapshots, snapshots.Dir(), snaptype.BlobSidecars.Enum(), "blob", report); err != nil {
		return err
	}
	if err := checkCaplinSnapshotIndexes(snapshots, snapshots.Dir(), snaptype.BlobSidecars.Enum(), "blob", 0, report, logger); err != nil {
		return err
	}
	if beaconCfg.DenebForkEpoch != math.MaxUint64 && beaconCfg.SlotsPerEpoch != 0 && beaconCfg.DenebForkEpoch <= math.MaxUint64/beaconCfg.SlotsPerEpoch {
		denebSlot := beaconCfg.DenebForkEpoch * beaconCfg.SlotsPerEpoch
		expectedFrom := denebSlot / snaptype.CaplinMergeLimit * snaptype.CaplinMergeLimit
		if err := checkCaplinSnapshotIndexes(snapshots, snapshots.Dir(), snaptype.BeaconBlocks.Enum(), "beacon", expectedFrom, report, logger); err != nil {
			return err
		}
	}
	view := snapshots.View()
	defer view.Close()

	for _, visibleErr := range checkCaplinSnapshotsVisible(snapshots, view.BlobSidecars(), snaptype.BlobSidecars.Enum(), "blob", logger) {
		if reportErr := report(visibleErr); reportErr != nil {
			return reportErr
		}
	}
	if coverageErr := checkCaplinBlobSnapshotCoverage(view, beaconCfg, blobsFromSlot, blobArchive); coverageErr != nil {
		if reportErr := report(coverageErr); reportErr != nil {
			return reportErr
		}
	}
	return checkCaplinBlobSegments(ctx, db, snapshots, beaconCfg, view.BlobSidecars(), view.BeaconBlocks(), failFast, cache, logger, firstErr)
}

func CheckCaplinBlobSegment(ctx context.Context, db kv.RoDB, snapshots *freezeblocks.CaplinSnapshots, beaconCfg *clparams.BeaconChainConfig, from, to uint64, logger log.Logger) error {
	view := snapshots.View()
	defer view.Close()
	for _, segment := range view.BlobSidecars() {
		if segment.From() == from && segment.To() == to {
			return checkCaplinBlobSegments(ctx, db, snapshots, beaconCfg, []*snapshotsync.VisibleSegment{segment}, view.BeaconBlocks(), true, nil, logger, nil)
		}
	}
	return fmt.Errorf("blob snapshot segment %d-%d is not visible", from, to)
}

func checkCaplinBlobSegments(ctx context.Context, db kv.RoDB, snapshots *freezeblocks.CaplinSnapshots, beaconCfg *clparams.BeaconChainConfig, blobs, beacons []*snapshotsync.VisibleSegment, failFast bool, cache *IntegrityCache, logger log.Logger, firstErr error) error {
	if err := checkCaplinBlobSnapshotLayout(ctx, blobs, beacons, failFast); err != nil {
		logger.Error("[integrity] CaplinBlobSidecars", "err", err)
		return err
	}
	type blobRange struct {
		from, to uint64
		fps      []fileFingerprint
		src      *snapshotsync.DirtySegment
	}
	var ranges []blobRange
	if err := db.View(ctx, func(tx kv.Tx) error {
		for _, segment := range blobs {
			from, to := segment.Src().GetRange()
			var fps []fileFingerprint
			if cache != nil {
				var err error
				if fps, err = caplinBlobFingerprints(tx, segment, beacons); err != nil {
					return err
				}
				if cache.has(string(CaplinBlobSidecars), fps) {
					logger.Info("[integrity] CaplinBlobSidecars skipping (cache hit)", "from", from, "to", to)
					continue
				}
			}
			ranges = append(ranges, blobRange{from, to, fps, segment.Src()})
		}
		return nil
	}); err != nil {
		return err
	}

	reader := freezeblocks.NewBeaconSnapshotReader(snapshots, nil, beaconCfg)
	rangeErrs := make([]error, len(ranges))
	passed := make([]bool, len(ranges))
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(estimate.AlmostAllCPUs())
	for i, r := range ranges {
		g.Go(func() error {
			defer r.src.MadvSequential().DisableReadAhead()
			return db.View(gctx, func(tx kv.Tx) error {
				var dependsOnChild bool
				for slot := r.from; slot < r.to; slot++ {
					skippedPayload, slotErr := checkCaplinBlobSnapshotSlot(gctx, tx, snapshots, reader, slot)
					if slotErr == nil {
						dependsOnChild = dependsOnChild || skippedPayload
						continue
					}
					if errors.Is(slotErr, context.Canceled) || errors.Is(slotErr, context.DeadlineExceeded) {
						return slotErr
					}
					logger.Error("[integrity] CaplinBlobSidecars", "err", slotErr)
					if failFast {
						return slotErr
					}
					if rangeErrs[i] == nil {
						rangeErrs[i] = slotErr
					}
				}
				passed[i] = rangeErrs[i] == nil && !dependsOnChild
				return nil
			})
		})
	}
	waitErr := g.Wait()
	for i, r := range ranges {
		if passed[i] {
			cache.add(string(CaplinBlobSidecars), r.fps)
		}
	}
	return cmp.Or(waitErr, ctx.Err(), firstErr, cmp.Or(rangeErrs...))
}

func caplinBlobFingerprints(tx kv.Tx, blob *snapshotsync.VisibleSegment, beacon []*snapshotsync.VisibleSegment) ([]fileFingerprint, error) {
	from, to := blob.Src().GetRange()
	paths := []string{blob.Src().FilePath()}
	for _, segment := range beacon {
		beaconFrom, beaconTo := segment.Src().GetRange()
		if beaconTo > from && beaconFrom < to {
			paths = append(paths, segment.Src().FilePath())
		}
	}
	fps, err := fingerprintsOf(paths...)
	if err != nil {
		return nil, err
	}
	roots := sha1.New()
	for slot := from; slot < to; slot++ {
		var root common.Hash
		if root, err = beacon_indicies.ReadCanonicalBlockRoot(tx, slot); err != nil {
			return nil, err
		}
		roots.Write(root[:])
	}
	return append(fps, fileFingerprint{basename: "canonical-roots", hash: [20]byte(roots.Sum(nil))}), nil
}

func checkCaplinBlobSnapshotLayout(ctx context.Context, blobSegments, beaconSegments []*snapshotsync.VisibleSegment, failFast bool) error {
	for _, segment := range blobSegments {
		if err := checkCaplinSnapshotSegment(ctx, "blob", segment.Src(), failFast, nil); err != nil {
			return err
		}
	}

	walked := make(map[*snapshotsync.VisibleSegment]bool, len(beaconSegments))
	for _, blobSegment := range blobSegments {
		from, to := blobSegment.Src().GetRange()
		next := from
		for _, beaconSegment := range beaconSegments {
			beaconFrom, beaconTo := beaconSegment.Src().GetRange()
			if beaconTo <= next || beaconFrom >= to {
				continue
			}
			if beaconFrom > next {
				return fmt.Errorf("beacon snapshot coverage missing %d-%d for blob range %d-%d", next, beaconFrom, from, to)
			}
			if !walked[beaconSegment] {
				if err := checkCaplinSnapshotSegment(ctx, "beacon", beaconSegment.Src(), failFast, nil); err != nil {
					return err
				}
				walked[beaconSegment] = true
			}
			next = min(to, beaconTo)
			if next == to {
				break
			}
		}
		if next < to {
			return fmt.Errorf("beacon snapshot coverage missing %d-%d for blob range %d-%d", next, to, from, to)
		}
	}
	return nil
}

func checkCaplinBlobSnapshotSlot(ctx context.Context, tx kv.Tx, snapshots *freezeblocks.CaplinSnapshots, reader freezeblocks.BeaconSnapshotReader, slot uint64) (skippedPayload bool, err error) {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return false, ctxErr
	}
	canonicalRoot, err := beacon_indicies.ReadCanonicalBlockRoot(tx, slot)
	if err != nil {
		return false, fmt.Errorf("blob snapshot slot %d: read canonical root: %w", slot, err)
	}
	block, err := snapshots.ReadFrozenBeaconBlockBodyForIntegrity(slot)
	if err != nil {
		return false, fmt.Errorf("blob snapshot slot %d: read beacon block: %w", slot, err)
	}
	sidecars, err := snapshots.ReadBlobSidecars(slot)
	if err != nil {
		return false, fmt.Errorf("blob snapshot slot %d: read sidecars: %w", slot, err)
	}
	if block == nil {
		if canonicalRoot != (common.Hash{}) {
			return false, fmt.Errorf("blob snapshot slot %d: canonical block is missing from beacon snapshots", slot)
		}
		if len(sidecars) != 0 {
			return false, fmt.Errorf("blob snapshot slot %d: beacon block is missing but found %d sidecars", slot, len(sidecars))
		}
		return false, nil
	}
	if block.Block == nil || block.Block.Body == nil {
		return false, fmt.Errorf("blob snapshot slot %d: beacon block is incomplete", slot)
	}
	if block.Block.Slot != slot {
		return false, fmt.Errorf("blob snapshot slot %d: beacon block has slot %d", slot, block.Block.Slot)
	}
	if canonicalRoot == (common.Hash{}) {
		return false, fmt.Errorf("blob snapshot slot %d: canonical block root is missing", slot)
	}

	beaconHeader, _, _, err := snapshots.ReadHeader(slot, tx)
	if err != nil {
		return false, fmt.Errorf("blob snapshot slot %d: read beacon header: %w", slot, err)
	}
	if beaconHeader == nil || beaconHeader.Header == nil {
		return false, fmt.Errorf("blob snapshot slot %d: beacon snapshot header is missing", slot)
	}
	beaconRoot, err := beaconHeader.Header.HashSSZ()
	if err != nil {
		return false, fmt.Errorf("blob snapshot slot %d: hash beacon header: %w", slot, err)
	}
	if beaconRoot != canonicalRoot {
		return false, fmt.Errorf("blob snapshot slot %d: beacon snapshot root does not match canonical root", slot)
	}
	commitments := block.GetBlobKzgCommitments()
	expected := 0
	if commitments != nil {
		expected = commitments.Len()
	}
	if expected > 0 && len(sidecars) == 0 && block.Version() >= clparams.GloasVersion {
		skippedPayload, err = freezeblocks.PayloadSkipped(ctx, tx, snapshots, reader, block, canonicalRoot)
		if err != nil {
			return false, fmt.Errorf("blob snapshot slot %d: payload status: %w", slot, err)
		}
		if skippedPayload {
			expected = 0
		}
	}
	if len(sidecars) != expected {
		return false, fmt.Errorf("blob snapshot slot %d: expected %d sidecars, got %d", slot, expected, len(sidecars))
	}
	for i, sidecar := range sidecars {
		if sidecar == nil || sidecar.SignedBlockHeader == nil || sidecar.SignedBlockHeader.Header == nil {
			return false, fmt.Errorf("blob snapshot slot %d index %d: incomplete sidecar", slot, i)
		}
		if sidecar.Index != uint64(i) {
			return false, fmt.Errorf("blob snapshot slot %d: expected index %d, got %d", slot, i, sidecar.Index)
		}
		commitment := commitments.Get(i)
		if commitment == nil || sidecar.KzgCommitment != common.Bytes48(*commitment) {
			return false, fmt.Errorf("blob snapshot slot %d index %d: sidecar commitment does not match beacon block", slot, i)
		}
		if sidecar.SignedBlockHeader.Header.Slot != slot {
			return false, fmt.Errorf("blob snapshot slot %d index %d: header has slot %d", slot, i, sidecar.SignedBlockHeader.Header.Slot)
		}
		if sidecar.SignedBlockHeader.Signature != beaconHeader.Signature {
			return false, fmt.Errorf("blob snapshot slot %d index %d: sidecar header signature does not match beacon snapshot", slot, i)
		}
		sidecarRoot, err := sidecar.SignedBlockHeader.Header.HashSSZ()
		if err != nil {
			return false, fmt.Errorf("blob snapshot slot %d index %d: hash sidecar header: %w", slot, i, err)
		}
		if sidecarRoot != canonicalRoot {
			return false, fmt.Errorf("blob snapshot slot %d index %d: sidecar block root does not match canonical root", slot, i)
		}
	}
	if err := blob_storage.VerifyBlobSidecars(sidecars, block.Version(), nil); err != nil {
		return false, fmt.Errorf("blob snapshot slot %d: KZG/proof verification failed: %w", slot, err)
	}
	return skippedPayload, nil
}

func checkCaplinBlobSnapshotCoverage(view *freezeblocks.CaplinView, beaconCfg *clparams.BeaconChainConfig, blobsFromSlot uint64, blobArchive bool) error {
	blobSegments := view.BlobSidecars()
	if beaconCfg.DenebForkEpoch == math.MaxUint64 {
		if len(blobSegments) != 0 {
			return fmt.Errorf("unexpected blob snapshot coverage before Deneb")
		}
		return nil
	}
	if beaconCfg.SlotsPerEpoch == 0 || beaconCfg.DenebForkEpoch > math.MaxUint64/beaconCfg.SlotsPerEpoch {
		return fmt.Errorf("blob snapshot coverage: invalid Deneb fork slot")
	}

	beaconSegments := view.BeaconBlocks()
	if len(beaconSegments) == 0 {
		if len(blobSegments) != 0 {
			return fmt.Errorf("blob snapshots exist without beacon snapshot coverage")
		}
		return nil
	}
	denebSlot := beaconCfg.DenebForkEpoch * beaconCfg.SlotsPerEpoch
	expectedFrom := denebSlot / snaptype.CaplinMergeLimit * snaptype.CaplinMergeLimit
	beaconTo := beaconSegments[len(beaconSegments)-1].To()
	var requiredTo uint64
	if beaconTo > 0 {
		requiredTo = (beaconTo - 1) / snaptype.CaplinMergeLimit * snaptype.CaplinMergeLimit
	}

	floor := max(expectedFrom, blobsFromSlot)
	if blobArchive {
		floor = snaptype.FirstBlobSegmentStart(denebSlot, blobsFromSlot)
	}
	next := expectedFrom
	for _, segment := range blobSegments {
		from, to := segment.Src().GetRange()
		if from < next {
			return fmt.Errorf("overlapping or pre-Deneb blob snapshot range %d-%d; expected next slot %d", from, to, next)
		}
		if from > max(next, floor) {
			return fmt.Errorf("missing blob snapshot coverage %d-%d", max(next, floor), from)
		}
		if to <= from || to > beaconTo {
			return fmt.Errorf("invalid blob snapshot range %d-%d; beacon snapshots end at %d", from, to, beaconTo)
		}
		next = to
	}
	if blobArchive && max(next, floor) < requiredTo {
		return fmt.Errorf("missing blob snapshot coverage %d-%d", max(next, floor), requiredTo)
	}
	return nil
}
