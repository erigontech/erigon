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
	"cmp"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"

	"github.com/klauspost/compress/zstd"
	"golang.org/x/sync/errgroup"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/persistence/format/snapshot_format"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/estimate"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/snaptype"
)

// caplinDenseRootTables are the caplin state snapshot types that carry one 32-byte
// root per slot: process_slot writes block_roots/state_roots every slot, so an empty
// word is always a reconstruction gap, never valid state. A blank segment shadows the
// DB (snapshots take read precedence) and breaks historical-state reads for its range.
var caplinDenseRootTables = []snaptype.Enum{snaptype.BlockRoot.Enum(), snaptype.StateRoot.Enum()}

func CheckCaplinStateWithBlocks(ctx context.Context, snapshots *snapshotsync.CaplinStateSnapshots, beaconSnapshots *freezeblocks.CaplinSnapshots, beaconCfg *clparams.BeaconChainConfig, genesisBlockRoot, genesisStateRoot *common.Hash, requireStartAtZero, failFast bool, logger log.Logger) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if snapshots == nil {
		return fmt.Errorf("state snapshot integrity: caplin state snapshots are unavailable")
	}
	if beaconCfg == nil {
		return fmt.Errorf("state snapshot integrity: beacon chain config is missing")
	}

	view := snapshots.View()
	defer view.Close()

	var firstErr error
	report := caplinIntegrityReporter("CaplinState", logger, failFast, &firstErr)

	type validationJob struct {
		name      string
		segment   *snapshotsync.VisibleSegment
		wordCheck func(ordinal uint64, word []byte) error
	}
	var jobs []validationJob
	var commonEnd uint64
	var commonTable string
	tableEnds := make(map[string]uint64)
	for _, table := range snapshots.Types() {
		name := table.Name()
		if err := checkCaplinSnapshotFiles(snapshots, snapshots.Dir(), table.Enum(), name, report); err != nil {
			return err
		}
		if err := checkCaplinSnapshotIndexes(snapshots, snapshots.Dir(), table.Enum(), name, 0, report, logger); err != nil {
			return err
		}
		visible := view.VisibleSegments(name)
		for _, visibleErr := range checkCaplinSnapshotsVisible(snapshots, visible, table.Enum(), name, logger) {
			if reportErr := report(visibleErr); reportErr != nil {
				return reportErr
			}
		}
		if len(visible) == 0 {
			continue
		}
		if from := visible[0].From(); requireStartAtZero && from != 0 {
			err := fmt.Errorf("CaplinState: table %s starts at slot %d, expected slot 0", name, from)
			if reportErr := report(err); reportErr != nil {
				return reportErr
			}
		}
		wordLength, dense := snapshotsync.CaplinStateWordRule(name, beaconCfg.SyncCommitteeSize)
		for _, segment := range visible {
			from, _ := segment.Src().GetRange()
			var wordCheck func(uint64, []byte) error
			if caplinStateNeedsWordCheck(table.Enum(), wordLength) {
				fileName := segment.Src().FileName()
				wordCheck = func(ordinal uint64, word []byte) error {
					return checkCaplinStateTableWord(beaconCfg, table.Enum(), fileName, from+ordinal, word, wordLength, dense)
				}
			}
			if table.Enum() == snaptype.ValidatorEffectiveBalance.Enum() {
				wordCheck = func(ordinal uint64, word []byte) error {
					return checkEffectiveBalanceWord(beaconCfg, view, from+ordinal, word)
				}
			}
			jobs = append(jobs, validationJob{name: name, segment: segment, wordCheck: wordCheck})
		}
		_, to, _ := caplinVisibleRange(visible)
		tableEnds[name] = to
		if commonTable == "" {
			commonEnd = to
			commonTable = name
		}
	}

	unusableSegments := make(map[*snapshotsync.DirtySegment]bool)
	jobErrs := make([]error, len(jobs))
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(estimate.AlmostAllCPUs())
	for i := range jobs {
		job := &jobs[i]
		g.Go(func() error {
			jobErrs[i] = checkCaplinSnapshotSegment(gctx, job.name, job.segment.Src(), failFast, job.wordCheck)
			if jobErrs[i] != nil && (failFast || errors.Is(jobErrs[i], context.Canceled) || errors.Is(jobErrs[i], context.DeadlineExceeded)) {
				return jobErrs[i]
			}
			return nil
		})
	}
	waitErr := g.Wait()
	groupFailed := waitErr != nil && !errors.Is(waitErr, context.Canceled) && !errors.Is(waitErr, context.DeadlineExceeded)
	for i := range jobs {
		if jobErrs[i] == nil {
			continue
		}
		unusableSegments[jobs[i].segment.Src()] = true
		if groupFailed && (errors.Is(jobErrs[i], context.Canceled) || errors.Is(jobErrs[i], context.DeadlineExceeded)) {
			continue
		}
		if reportErr := report(fmt.Errorf("CaplinState: %s: %w", jobs[i].segment.Src().FileName(), jobErrs[i])); reportErr != nil {
			return reportErr
		}
	}
	if waitErr != nil {
		return errors.Join(firstErr, waitErr)
	}

	if commonTable != "" {
		for _, table := range snapshots.Types() {
			name := table.Name()
			to, ok := tableEnds[name]
			forkName, forkSlot := "", uint64(0)
			switch name {
			case kv.PtcWindowEpochTable:
				forkName, forkSlot = "Gloas", snapshots.GloasForkSlot()
			case kv.PQRegistrations:
				forkName, forkSlot = "Heze", snapshots.HezeForkSlot()
			}
			if forkName != "" && commonEnd <= forkSlot {
				continue
			}
			var err error
			switch {
			case !ok && forkName != "":
				err = fmt.Errorf("CaplinState: table %s is missing; expected it to end at slot %d after %s slot %d", name, commonEnd, forkName, forkSlot)
			case !ok:
				err = fmt.Errorf("CaplinState: table %s is missing; expected it to end at slot %d", name, commonEnd)
			case to != commonEnd:
				err = fmt.Errorf("CaplinState: table %s ends at slot %d, expected %s to end at slot %d", name, to, commonTable, commonEnd)
			}
			if reportErr := report(err); reportErr != nil {
				return reportErr
			}
		}
	}
	if beaconSnapshots != nil {
		blockFrom, blockTo, blockOK := caplinVisibleRange(view.VisibleSegments(kv.BlockRoot))
		stateFrom, stateTo, stateOK := caplinVisibleRange(view.VisibleSegments(kv.StateRoot))
		if blockOK || stateOK {
			// Each cursor skips slots its own table does not cover, so the walk spans the
			// union of both ranges and every available root word is compared.
			from, to := blockFrom, blockTo
			if !blockOK {
				from, to = stateFrom, stateTo
			} else if stateOK {
				from, to = min(blockFrom, stateFrom), max(blockTo, stateTo)
			}
			if from < to {
				if err := checkCaplinStateRootsAgainstBlocks(ctx, view, beaconSnapshots, beaconCfg, genesisBlockRoot, genesisStateRoot, unusableSegments, from, to, failFast, logger, report, &firstErr); err != nil {
					return err
				}
			}
		}
	}
	return firstErr
}

func caplinStateNeedsWordCheck(table snaptype.Enum, wordLength int) bool {
	switch table {
	case snaptype.PtcWindowEpoch.Enum(), snaptype.PQRegistrations.Enum(), snaptype.SlotData.Enum(), snaptype.EpochData.Enum():
		return true
	default:
		return wordLength > 0
	}
}

func checkEffectiveBalanceWord(cfg *clparams.BeaconChainConfig, view *snapshotsync.CaplinStateView, slot uint64, word []byte) error {
	if len(word) != 0 {
		return nil
	}
	required, err := snapshotsync.EffectiveBalanceDiffRequired(cfg, slot, func(slot uint64) ([]byte, bool, error) {
		segment, ok := view.VisibleSegment(slot, kv.SlotData)
		if !ok {
			return nil, false, nil
		}
		word, err := segment.Get(slot)
		return word, true, err
	})
	if err != nil {
		return fmt.Errorf("state table %s slot %d: %w", kv.ValidatorEffectiveBalance, slot, err)
	}
	if required {
		return fmt.Errorf("state table %s slot %d: required row is missing", kv.ValidatorEffectiveBalance, slot)
	}
	return nil
}

func checkCaplinStateTableWord(cfg *clparams.BeaconChainConfig, table snaptype.Enum, fileName string, slot uint64, word []byte, wordLength int, dense bool) error {
	switch table {
	case snaptype.PtcWindowEpoch.Enum():
		return checkPtcWindowEpochWord(cfg, fileName, slot, word)
	case snaptype.PQRegistrations.Enum():
		return checkPQRegistrationsWord(cfg, fileName, slot, word)
	}
	if len(word) == 0 {
		if dense || (table == snaptype.RandaoMixes.Enum() && slot%cfg.SlotsPerEpoch == 0 && slot >= cfg.RoundSlotToEpoch(cfg.GenesisSlot)) {
			return fmt.Errorf("state table %s slot %d: expected %d bytes, got 0", table.String(), slot, wordLength)
		}
		return nil
	}
	switch table {
	case snaptype.SlotData.Enum():
		if err := state_accessors.ValidateSlotDataWord(word); err != nil {
			return fmt.Errorf("state table %s slot %d: %w", table.String(), slot, err)
		}
		return nil
	case snaptype.EpochData.Enum():
		version := cfg.GetCurrentStateVersion(slot / cfg.SlotsPerEpoch)
		err := state_accessors.ValidateEpochDataWord(word, version, cfg)
		if err != nil && state_accessors.IsPreUpgradeEpochBoundary(cfg, slot) {
			err = state_accessors.ValidateEpochDataWord(word, clparams.ElectraVersion, cfg)
		}
		if err != nil {
			return fmt.Errorf("state table %s slot %d: %w", table.String(), slot, err)
		}
		return nil
	default:
		if !caplinStateWordValid(len(word), wordLength, dense) {
			return fmt.Errorf("state table %s slot %d: expected %d bytes, got %d", table.String(), slot, wordLength, len(word))
		}
		return nil
	}
}

type caplinStateRootSegmentResult struct {
	segment           *snapshotsync.VisibleSegment
	block             caplinBlockSegmentResult
	rootFailures      []caplinStateRootFailure
	failedRootFiles   map[string]bool
	checkedFrom       uint64
	checkedTo         uint64
	missedStateRoots  uint64
	leadingMissedRuns []caplinLeadingMissedRun
	boundaryRoot      common.Hash
	boundarySet       bool
	failure           error
}

type caplinLeadingMissedRun struct {
	from, to uint64
	root     common.Hash
	file     string
}

type caplinStateRootFailure struct {
	source *snapshotsync.DirtySegment
	err    error
}

type caplinStateWordCursor struct {
	segments snapshotsync.VisibleSegments
	index    int
	getter   *seg.Getter
	offset   uint64
	word     []byte
}

func (c *caplinStateWordCursor) Source(slot uint64) *snapshotsync.DirtySegment {
	for c.index < len(c.segments) && slot >= c.segments[c.index].To() {
		c.index++
		c.getter = nil
	}
	if c.index >= len(c.segments) || slot < c.segments[c.index].From() {
		return nil
	}
	return c.segments[c.index].Src()
}

func (c *caplinStateWordCursor) Read(slot uint64, source *snapshotsync.DirtySegment) (word []byte, err error) {
	if c.getter == nil {
		index := source.Index()
		if index == nil {
			return nil, fmt.Errorf("state snapshot %s slot %d: index is missing", source.FileName(), slot)
		}
		c.getter = source.MakeGetter()
		c.offset = index.OrdinalLookup(slot - source.From())
	}
	word, next, err := readCaplinWord(c.getter, c.word, c.offset, source.FileName(), slot)
	if err != nil {
		return nil, err
	}
	c.word, c.offset = word, next
	return word, nil
}

func checkCaplinStateRootsAgainstBlocks(ctx context.Context, stateView *snapshotsync.CaplinStateView, beaconSnapshots *freezeblocks.CaplinSnapshots, beaconCfg *clparams.BeaconChainConfig, genesisBlockRoot, genesisStateRoot *common.Hash, unusableSegments map[*snapshotsync.DirtySegment]bool, rootFrom, rootTo uint64, failFast bool, logger log.Logger, report func(error) error, firstErr *error) error {
	beaconView := beaconSnapshots.View()
	defer beaconView.Close()
	allBeaconSegments := beaconView.BeaconBlocks()
	start := len(allBeaconSegments)
	end := start
	for i, segment := range allBeaconSegments {
		if segment.To() > rootFrom && segment.From() < rootTo {
			start, end = i, i+1
			break
		}
	}
	if start == len(allBeaconSegments) {
		return nil
	}
	if start > 0 && allBeaconSegments[start-1].To() == rootFrom {
		start--
	}
	for end < len(allBeaconSegments) && allBeaconSegments[end].From() < rootTo {
		end++
	}
	beaconSegments := allBeaconSegments[start:end]
	blockSegments := stateView.VisibleSegments(kv.BlockRoot)
	stateSegments := stateView.VisibleSegments(kv.StateRoot)

	results := make([]caplinStateRootSegmentResult, len(beaconSegments))
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(estimate.AlmostAllCPUs())
	for i := range beaconSegments {
		segment := beaconSegments[i]
		g.Go(func() error {
			results[i] = checkCaplinStateRootBeaconSegment(gctx, segment, i == 0, beaconCfg, genesisStateRoot, blockSegments, stateSegments, unusableSegments, rootFrom, rootTo, failFast)
			if results[i].failure != nil && (failFast || errors.Is(results[i].failure, context.Canceled) || errors.Is(results[i].failure, context.DeadlineExceeded)) {
				return results[i].failure
			}
			return nil
		})
	}
	waitErr := g.Wait()
	if failFast && waitErr != nil {
		return report(waitErr)
	}
	reportedRootFiles := make(map[string]struct{})
	for i := range results {
		if !failFast {
			for _, rootFailure := range results[i].rootFailures {
				file := rootFailure.source.FileName()
				if _, reported := reportedRootFiles[file]; reported {
					continue
				}
				reportedRootFiles[file] = struct{}{}
				if reportErr := report(rootFailure.err); reportErr != nil {
					return reportErr
				}
			}
		}
		if results[i].failure == nil {
			continue
		}
		if reportErr := report(results[i].failure); reportErr != nil {
			if waitErr != nil && (errors.Is(waitErr, context.Canceled) || errors.Is(waitErr, context.DeadlineExceeded)) {
				return errors.Join(reportErr, waitErr)
			}
			return reportErr
		}
	}
	if waitErr != nil {
		if *firstErr != nil {
			return errors.Join(*firstErr, waitErr)
		}
		return waitErr
	}

	var predecessor *common.Hash
	if len(beaconSegments) > 0 && beaconSegments[0].From() == 0 {
		predecessor = genesisBlockRoot
	}
	pendingLeading := make([]*caplinStateRootSegmentResult, 0)
	var checkedFrom, checkedTo uint64
	var missedStateRoots uint64
	reportLeading := func(result *caplinStateRootSegmentResult, expected common.Hash) error {
		for _, run := range result.leadingMissedRuns {
			if _, failed := result.failedRootFiles[run.file]; failed {
				continue
			}
			if _, reported := reportedRootFiles[run.file]; reported {
				continue
			}
			if run.root == expected {
				continue
			}
			slot := fmt.Sprintf("%d", run.from)
			if run.to-run.from > 1 {
				slot = fmt.Sprintf("%d-%d", run.from, run.to-1)
			}
			reportedRootFiles[run.file] = struct{}{}
			if err := report(fmt.Errorf("CaplinState: %s slot %s: expected block root %s, got %s", run.file, slot, expected.Hex(), run.root.Hex())); err != nil {
				return err
			}
		}
		return nil
	}
	reportPendingDifferentRoots := func() error {
		var previous caplinLeadingMissedRun
		havePrevious := false
		for _, result := range pendingLeading {
			for _, run := range result.leadingMissedRuns {
				if _, failed := result.failedRootFiles[run.file]; failed {
					havePrevious = false
					continue
				}
				if havePrevious && previous.to == run.from && previous.root != run.root {
					if _, reported := reportedRootFiles[run.file]; !reported {
						reportedRootFiles[run.file] = struct{}{}
						if err := report(fmt.Errorf("CaplinState: %s slot %d: consecutive missed slots have different block roots", run.file, run.from)); err != nil {
							return err
						}
					}
				}
				previous = run
				havePrevious = true
			}
		}
		return nil
	}
	for i := range results {
		result := &results[i]
		if result.checkedTo != 0 {
			if checkedTo == 0 {
				checkedFrom = result.checkedFrom
			}
			checkedTo = max(checkedTo, result.checkedTo)
		}
		missedStateRoots += result.missedStateRoots
		compareSegment := result.segment.To() > rootFrom && result.segment.From() < rootTo
		// expected is the root the leading missed slots must repeat and the first block must name as
		// its parent. Without an authenticated predecessor from an earlier segment, a boundary word
		// from state coverage joins the walk only when the worker proved the join.
		expected := predecessor
		if expected == nil && result.boundarySet {
			boundary := result.boundaryRoot
			expected = &boundary
		}
		if compareSegment {
			if expected != nil {
				if err := reportLeading(result, *expected); err != nil {
					return err
				}
			} else if len(result.leadingMissedRuns) > 0 {
				if result.block.hasBlock {
					if err := reportLeading(result, result.block.firstParentRoot); err != nil {
						return err
					}
				} else {
					pendingLeading = append(pendingLeading, result)
				}
			}
			if result.block.hasBlock && predecessor == nil && len(pendingLeading) > 0 {
				for _, pending := range pendingLeading {
					if err := reportLeading(pending, result.block.firstParentRoot); err != nil {
						return err
					}
				}
				pendingLeading = pendingLeading[:0]
			}
		}
		if result.failure != nil {
			if len(pendingLeading) > 0 {
				if err := reportPendingDifferentRoots(); err != nil {
					return err
				}
				pendingLeading = nil
			}
			predecessor = nil
			continue
		}
		if compareSegment && result.block.hasBlock {
			if result.block.firstSlot == 0 && genesisBlockRoot != nil {
				if result.block.firstRoot != *genesisBlockRoot {
					if err := report(fmt.Errorf("CaplinState: %s slot %d: expected block root %s, got %s", result.segment.Src().FileName(), result.block.firstSlot, genesisBlockRoot.Hex(), result.block.firstRoot.Hex())); err != nil {
						return err
					}
				}
			} else if expected != nil && result.block.firstParentRoot != *expected {
				if err := report(fmt.Errorf("CaplinState: %s slot %d: expected parent root %s, got %s", result.segment.Src().FileName(), result.block.firstSlot, expected.Hex(), result.block.firstParentRoot.Hex())); err != nil {
					return err
				}
			}
		}
		if result.block.hasBlock {
			root := result.block.lastRoot
			predecessor = &root
		} else if result.boundarySet {
			verifiedTo := result.segment.From()
			for _, run := range result.leadingMissedRuns {
				if run.from != verifiedTo || run.root != result.boundaryRoot || result.failedRootFiles[run.file] {
					break
				}
				verifiedTo = run.to
			}
			if verifiedTo == result.segment.To() {
				predecessor = &result.boundaryRoot
			}
		}
	}
	if err := reportPendingDifferentRoots(); err != nil {
		return err
	}
	if checkedTo != 0 {
		logger.Info("[integrity] CaplinState: checked roots", "from", checkedFrom, "to", checkedTo)
	}
	logger.Info("[integrity] CaplinState: state roots not checked for missed slots", "slots", missedStateRoots)
	return nil
}

func checkCaplinStateRootBeaconSegment(ctx context.Context, segment *snapshotsync.VisibleSegment, isFirst bool, beaconCfg *clparams.BeaconChainConfig, genesisStateRoot *common.Hash, blockSegments, stateSegments snapshotsync.VisibleSegments, unusableSegments map[*snapshotsync.DirtySegment]bool, rootFrom, rootTo uint64, failFast bool) (result caplinStateRootSegmentResult) {
	fileName := segment.Src().FileName()
	result = caplinStateRootSegmentResult{segment: segment, failedRootFiles: make(map[string]bool)}
	decoder, err := zstd.NewReader(nil)
	if err != nil {
		result.failure = fmt.Errorf("CaplinState: %s: create zstd decoder: %w", fileName, err)
		return result
	}
	defer decoder.Close()

	blockCursor := caplinStateWordCursor{segments: blockSegments}
	stateCursor := caplinStateWordCursor{segments: stateSegments}
	recordRootFailure := func(source *snapshotsync.DirtySegment, err error) error {
		if result.failedRootFiles[source.FileName()] {
			return nil
		}
		result.failedRootFiles[source.FileName()] = true
		result.rootFailures = append(result.rootFailures, caplinStateRootFailure{source: source, err: err})
		if failFast {
			return err
		}
		return nil
	}
	readRoot := func(cursor *caplinStateWordCursor, slot uint64) (*snapshotsync.DirtySegment, []byte, error) {
		if slot < rootFrom || slot >= rootTo {
			return nil, nil, nil
		}
		source := cursor.Source(slot)
		if source == nil || unusableSegments[source] || result.failedRootFiles[source.FileName()] {
			return nil, nil, nil
		}
		word, err := cursor.Read(slot, source)
		return source, word, err
	}
	// onWord runs for every beacon word of the segment up to rootTo, so headers before rootFrom
	// authenticate the predecessor of the first compared slot. Only state words inside the walked
	// range are compared; header tracking never depends on them.
	onWord := func(slot uint64, word []byte) error {
		blockSource, blockWord, blockErr := readRoot(&blockCursor, slot)
		stateSource, stateWord, stateErr := readRoot(&stateCursor, slot)
		blockUsable := blockSource != nil
		stateUsable := stateSource != nil
		if blockErr != nil {
			if reportErr := recordRootFailure(blockSource, blockErr); reportErr != nil {
				return reportErr
			}
			blockUsable = false
		}
		if stateErr != nil {
			if reportErr := recordRootFailure(stateSource, stateErr); reportErr != nil {
				return reportErr
			}
			stateUsable = false
		}
		covered := slot >= rootFrom && slot < rootTo
		if blockUsable || stateUsable {
			if result.checkedTo == 0 {
				result.checkedFrom = slot
			}
			result.checkedTo = slot + 1
		}
		blockWordHash := common.BytesToHash(blockWord)
		stateWordHash := common.BytesToHash(stateWord)
		if len(word) != 0 {
			if err := decoder.Reset(bytes.NewReader(word)); err != nil {
				return fmt.Errorf("beacon snapshot segment %s slot %d: reset block decoder: %w", fileName, slot, err)
			}
			header, _, _, err := snapshot_format.ReadBlockHeaderFromSnapshotWithExecutionData(decoder, beaconCfg)
			if err != nil {
				return fmt.Errorf("beacon snapshot segment %s slot %d: read block header: %w", fileName, slot, err)
			}
			if header.Header.Slot != slot {
				return fmt.Errorf("beacon snapshot segment %s slot %d: expected header slot %d, got %d", fileName, slot, slot, header.Header.Slot)
			}
			root, err := header.Header.HashSSZ()
			if err != nil {
				return fmt.Errorf("beacon snapshot segment %s slot %d: hash block header: %w", fileName, slot, err)
			}
			if blockUsable && blockWordHash != common.Hash(root) {
				err := fmt.Errorf("CaplinState: %s slot %d: expected block root %s, got %s", blockSource.FileName(), slot, common.Hash(root).Hex(), blockWordHash.Hex())
				if reportErr := recordRootFailure(blockSource, err); reportErr != nil {
					return reportErr
				}
			}
			if stateUsable && stateWordHash != header.Header.Root {
				err := fmt.Errorf("CaplinState: %s slot %d: expected state root %s, got %s", stateSource.FileName(), slot, header.Header.Root.Hex(), stateWordHash.Hex())
				if reportErr := recordRootFailure(stateSource, err); reportErr != nil {
					return reportErr
				}
			}
			if result.block.hasBlock && header.Header.ParentRoot != result.block.lastRoot {
				return fmt.Errorf("beacon snapshot segment %s slot %d: expected parent root %s, got %s", fileName, slot, result.block.lastRoot.Hex(), header.Header.ParentRoot.Hex())
			}
			if !result.block.hasBlock {
				result.block.firstSlot = slot
				result.block.firstParentRoot = header.Header.ParentRoot
				result.block.firstRoot = common.Hash(root)
			}
			result.block.hasBlock = true
			result.block.lastRoot = common.Hash(root)
			return nil
		}
		if !covered {
			return nil
		}
		if stateUsable {
			result.missedStateRoots++
			if slot == 0 && genesisStateRoot != nil && stateWordHash != *genesisStateRoot {
				err := fmt.Errorf("CaplinState: %s slot %d: expected state root %s, got %s", stateSource.FileName(), slot, genesisStateRoot.Hex(), stateWordHash.Hex())
				if reportErr := recordRootFailure(stateSource, err); reportErr != nil {
					return reportErr
				}
			}
		}
		if blockUsable && result.block.hasBlock {
			if blockWordHash != result.block.lastRoot {
				err := fmt.Errorf("CaplinState: %s slot %d: expected block root %s, got %s", blockSource.FileName(), slot, result.block.lastRoot.Hex(), blockWordHash.Hex())
				if reportErr := recordRootFailure(blockSource, err); reportErr != nil {
					return reportErr
				}
			}
			return nil
		}
		if !blockUsable || result.block.hasBlock {
			return nil
		}
		if len(result.leadingMissedRuns) > 0 {
			last := &result.leadingMissedRuns[len(result.leadingMissedRuns)-1]
			if last.root == blockWordHash && last.to == slot && last.file == blockSource.FileName() {
				last.to++
				return nil
			}
		}
		result.leadingMissedRuns = append(result.leadingMissedRuns, caplinLeadingMissedRun{from: slot, to: slot + 1, root: blockWordHash, file: blockSource.FileName()})
		return nil
	}
	from, to := segment.From(), min(segment.To(), rootTo)
	if isFirst && from > rootFrom {
		boundarySource, boundaryWord, boundaryErr := readRoot(&blockCursor, from-1)
		if boundaryErr != nil {
			if reportErr := recordRootFailure(boundarySource, boundaryErr); reportErr != nil {
				result.failure = reportErr
				return result
			}
		} else if boundarySource != nil && len(boundaryWord) == length.Hash {
			result.boundaryRoot = common.BytesToHash(boundaryWord)
			result.boundarySet = true
		}
	}
	walkErr := checkCaplinSnapshotSegmentTo(ctx, "beacon", segment.Src(), to, failFast, func(ordinal uint64, word []byte) error {
		return onWord(from+ordinal, word)
	})
	if result.boundarySet {
		// The boundary word can only be joined to the walk when the first covered slot is known
		// to follow it: a block at the walk start, or a missed run that starts there.
		switch {
		case result.block.hasBlock && result.block.firstSlot == from:
		case len(result.leadingMissedRuns) > 0 && result.leadingMissedRuns[0].from == from:
		default:
			result.boundarySet = false
		}
	}
	if walkErr != nil {
		result.failure = fmt.Errorf("CaplinState: %s: %w", fileName, walkErr)
	}
	return result
}

func caplinStateWordValid(wordLength, expectedLength int, dense bool) bool {
	return expectedLength == 0 || wordLength == expectedLength || (!dense && wordLength == 0)
}

// CheckCaplinStateRoots verifies frozen caplin block_roots/state_roots snapshots hold a
// 32-byte root for every slot, catching ranges frozen before they were reconstructed.
func CheckCaplinStateRoots(ctx context.Context, dirs datadir.Dirs, failFast bool, logger log.Logger) error {
	var firstErr error
	report := caplinIntegrityReporter("CaplinStateRoots", logger, failFast, &firstErr)
	for _, table := range caplinDenseRootTables {
		files, err := caplinSnapshotFiles(dirs.SnapCaplin, table, ".seg")
		if err != nil {
			return err
		}
		for _, path := range files {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			blank, total, firstBlankSlot, err := scanBlankRoots(ctx, path, table)
			if err != nil {
				if reportErr := report(err); reportErr != nil {
					return reportErr
				}
				continue
			}
			if blank == 0 {
				continue
			}
			err = fmt.Errorf("caplin %s snapshot %s: %d/%d slots have a missing or invalid root (first at slot %d)", table.String(), filepath.Base(path), blank, total, firstBlankSlot)
			if reportErr := report(err); reportErr != nil {
				return reportErr
			}
		}
	}
	return firstErr
}

// CheckPtcWindowEpoch verifies that required epoch rows are present in snapshots.
func CheckPtcWindowEpoch(ctx context.Context, dirs datadir.Dirs, cfg *clparams.BeaconChainConfig) error {
	return checkSparseTableRows(ctx, dirs, snaptype.PtcWindowEpoch, cfg, checkPtcWindowEpochWord)
}

// CheckPQRegistrations verifies that snapshots have a readable full row at every slot required by
// snapshotsync.PQRegistrationsRowRequired and that every other non-empty row can be read. It also replays the rows in
// slot order across the files: each row must name the row before it, and each diff must apply to its base.
func CheckPQRegistrations(ctx context.Context, dirs datadir.Dirs, cfg *clparams.BeaconChainConfig) error {
	var replay *snapshotsync.PQRegistrationsReplay
	return checkSparseTableRows(ctx, dirs, snaptype.PQRegistrations, cfg, func(cfg *clparams.BeaconChainConfig, fileName string, slot uint64, word []byte) error {
		if err := checkPQRegistrationsWord(cfg, fileName, slot, word); err != nil {
			return err
		}
		if cfg == nil {
			return nil
		}
		if replay == nil {
			replay = snapshotsync.NewPQRegistrationsReplay(cfg)
		}
		if len(word) == 0 {
			return nil
		}
		if err := replay.Add(slot, word); err != nil {
			return fmt.Errorf("caplin %s snapshot %s: %w", kv.PQRegistrations, fileName, err)
		}
		return nil
	})
}

func checkSparseTableRows(ctx context.Context, dirs datadir.Dirs, typ snaptype.Type, cfg *clparams.BeaconChainConfig, checkWord func(*clparams.BeaconChainConfig, string, uint64, []byte) error) error {
	paths, err := caplinSnapshotFiles(dirs.SnapCaplin, typ.Enum(), ".seg")
	if err != nil {
		return err
	}
	files := make([]snaptype.FileInfo, 0, len(paths))
	for _, path := range paths {
		info, _, ok := snaptype.ParseFileName(filepath.Dir(path), filepath.Base(path))
		if !ok {
			return fmt.Errorf("invalid %s snapshot filename %s", typ.Name(), filepath.Base(path))
		}
		files = append(files, info)
	}
	slices.SortFunc(files, func(a, b snaptype.FileInfo) int { return cmp.Compare(a.From, b.From) })
	for i := range files {
		info := &files[i]
		path := info.Path
		d, err := seg.NewDecompressor(path)
		if err != nil {
			return err
		}
		getter := d.MakeGetter()
		offset, pos := uint64(0), uint64(0)
		var wordBuf []byte
		for ; getter.HasNext(); offset++ {
			if offset%8192 == 0 && ctx.Err() != nil {
				d.Close()
				return ctx.Err()
			}
			word, next, err := readCaplinWord(getter, wordBuf, pos, filepath.Base(path), info.From+offset)
			if err != nil {
				d.Close()
				return err
			}
			wordBuf, pos = word, next
			slot := info.From + offset
			if err := checkWord(cfg, filepath.Base(path), slot, word); err != nil {
				d.Close()
				return err
			}
		}
		if expected := info.To - info.From; offset != expected {
			d.Close()
			return fmt.Errorf("caplin %s snapshot %s: word count %d, expected %d", typ.Name(), filepath.Base(path), offset, expected)
		}
		d.Close()
	}
	return nil
}

func checkPtcWindowEpochWord(cfg *clparams.BeaconChainConfig, fileName string, slot uint64, word []byte) error {
	if slot%cfg.SlotsPerEpoch == 0 && slot/cfg.SlotsPerEpoch >= cfg.GloasForkEpoch && len(word) == 0 {
		return fmt.Errorf("caplin %s snapshot %s: missing row at slot %d", kv.PtcWindowEpochTable, fileName, slot)
	}
	return nil
}

func checkPQRegistrationsWord(cfg *clparams.BeaconChainConfig, fileName string, slot uint64, word []byte) error {
	if err := snapshotsync.CheckPQRegistrationsRow(cfg, slot, word); err != nil {
		return fmt.Errorf("caplin %s snapshot %s: %w", kv.PQRegistrations, fileName, err)
	}
	return nil
}

func scanBlankRoots(ctx context.Context, path string, table snaptype.Enum) (blank, total, firstBlankSlot uint64, err error) {
	from := uint64(0)
	if info, _, ok := snaptype.ParseFileName(filepath.Dir(path), filepath.Base(path)); ok {
		from = info.From
	}
	d, err := seg.NewDecompressor(path)
	if err != nil {
		return 0, 0, 0, err
	}
	defer d.Close()
	g := d.MakeGetter()
	wordLength, dense := snapshotsync.CaplinStateWordRule(table.String(), 0)
	var wordBuf []byte
	var pos uint64
	for g.HasNext() {
		if total%8192 == 0 && ctx.Err() != nil {
			return 0, 0, 0, ctx.Err()
		}
		w, next, err := readCaplinWord(g, wordBuf, pos, filepath.Base(path), from+total)
		if err != nil {
			return 0, 0, 0, err
		}
		wordBuf, pos = w, next
		if !caplinStateWordValid(len(w), wordLength, dense) {
			if blank == 0 {
				firstBlankSlot = from + total
			}
			blank++
		}
		total++
	}
	return blank, total, firstBlankSlot, nil
}

// readCaplinWord reads the word at offset. It walks the encoded length and end position before
// decoding, so a corrupt length cannot drive the allocation, and rejects a word that does not decode
// instead of returning an empty slice that a caller would read as a missed slot.
func readCaplinWord(getter *seg.Getter, buf []byte, offset uint64, fileName string, slot uint64) (word []byte, next uint64, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			word, err = nil, fmt.Errorf("snapshot file %s slot %d: word read: %v", fileName, slot, recovered)
		}
	}()
	getter.Reset(offset)
	next, wordLen := getter.Skip()
	if wordLen < 0 {
		return nil, 0, fmt.Errorf("snapshot file %s slot %d: word has an invalid length", fileName, slot)
	}
	if next > uint64(getter.DataLen()) {
		return nil, 0, fmt.Errorf("snapshot file %s slot %d: word ends at offset %d beyond data size %d", fileName, slot, next, getter.DataLen())
	}
	getter.Reset(offset)
	word, decoded := getter.Next(buf[:0])
	if word == nil || decoded != next {
		return nil, 0, fmt.Errorf("snapshot file %s slot %d: word at offset %d could not be decoded", fileName, slot, offset)
	}
	return word, next, nil
}
