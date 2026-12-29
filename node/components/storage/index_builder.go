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
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/node/components/storage/snapshot"
	"github.com/erigontech/erigon/node/components/storage/validation"
)

// productionIndexBuilder satisfies lifecycle.IndexBuilder by triggering
// the existing global BuildMissedIndices and BuildMissedAccessors
// invocations. Per-file calls from the lifecycle driver are coalesced
// into a single in-flight build via a mutex guard — multiple files
// arriving at LifecycleDownloaded only fire one global build cycle.
//
// After the build, OnFilesChange callbacks (registered separately on
// ChainDB) propagate newly-built file names into the Inventory; the
// driver's next sweep observes the satisfied dependencies and advances
// each file from LifecycleDownloaded → LifecycleIndexed.
//
// This is the storage-owned home for what was previously
// stage_snapshots.go's buildOrDeferE2Indices /
// buildOrDeferE3Accessors. Activated only when
// Config.Snapshot.LifecycleDrivenByStorage is true.
//
// E2 path uses BlockRetire.BuildMissedIndicesIfNeed; E3 path uses
// Aggregator.BuildMissedAccessors. Both are nil-safe: a nil
// dependency skips that side of the build (useful for tests and
// tools that only construct one half of the storage stack).
type productionIndexBuilder struct {
	blockRetire dbservices.BlockRetire
	agg         StateAggregator
	// chainDB is the read surface Aggregator.BuildMissedAccessors needs
	// to consult prune progress; nil skips the E3 side.
	chainDB      kv.RoDB
	notifier     dbservices.DBEventNotifier
	logger       log.Logger
	indexWorkers int

	// inFlight guards against re-entry. The first per-file call fires
	// the global build; concurrent calls return immediately and let
	// the in-flight invocation cover their files too. The driver's
	// next sweep retries any file whose deps still aren't visible.
	inFlight sync.Mutex
}

// BuildMissedIndices implements lifecycle.IndexBuilder.
//
// Invokes BlockRetire.BuildMissedIndicesIfNeed for E2 (block) indices
// and Aggregator.BuildMissedAccessors for E3 (state) accessors. The
// primary parameter is logged for traceability — both builders scan
// globally for missing files; a per-file API would require refactoring
// those builders, which is out of scope for this branch.
//
// Logs at Info on entry and exit so operators can distinguish
// storage-lifecycle-driven invocations from stage/retire-driven ones
// (those use different prefixes).
//
// Both builds always run: they scan independently, and a block index that
// cannot be built would otherwise block every state accessor for as long as it
// stays broken. Returns their errors joined. Caller (lifecycle.Driver) leaves
// the file at LifecycleDownloaded for retry on next sweep.
func (b *productionIndexBuilder) BuildMissedIndices(ctx context.Context, primary *snapshot.FileEntry) error {
	b.inFlight.Lock()
	defer b.inFlight.Unlock()

	logger := b.logger
	if logger == nil {
		logger = log.Root()
	}

	primaryName := ""
	if primary != nil {
		primaryName = primary.Name
	}
	logger.Info("[storage-lifecycle] BuildMissedIndices start",
		"trigger", primaryName,
		"e2", b.blockRetire != nil,
		"e3", b.agg != nil)
	start := time.Now()

	var e2Err, e3Err error
	if b.blockRetire != nil {
		if e2Err = b.blockRetire.BuildMissedIndicesIfNeed(ctx, "storage-lifecycle", b.notifier); e2Err != nil {
			logger.Warn("[storage-lifecycle] E2 BuildMissedIndicesIfNeed failed",
				"trigger", primaryName, "elapsed", time.Since(start), "err", e2Err)
		}
	}
	if b.agg != nil {
		if e3Err = b.agg.BuildMissedAccessors(ctx, b.chainDB, b.indexWorkers); e3Err != nil {
			logger.Warn("[storage-lifecycle] E3 BuildMissedAccessors failed",
				"trigger", primaryName, "elapsed", time.Since(start), "err", e3Err)
		}
	}
	if err := errors.Join(asPause(e2Err), asPause(e3Err)); err != nil {
		return err
	}

	logger.Info("[storage-lifecycle] BuildMissedIndices done",
		"trigger", primaryName, "elapsed", time.Since(start))
	return nil
}

// asPause marks the build failures the driver must retry rather than count
// toward quarantine. Two reasons qualify. A bootstrap scan runs before the
// inputs it needs have all arrived — each salt lands as a file of its own, and
// the segments are still downloading — and it fails for every file at once, so
// treating those as final strands the whole set. Files present but unindexed
// are a fact about the datadir's coverage rather than about the file being
// built, so they must not be charged to whichever file happened to trigger the
// sweep.
//
// state.ErrFilesDBGap is deliberately absent: the range it names is in neither
// files nor DB, so no build discharges the retry a pause asks for. It travels
// on to the gate that stops the node.
func asPause(err error) error {
	switch {
	case errors.Is(err, snaptype.ErrSaltNotFound),
		errors.Is(err, state.ErrStateSaltNotFound),
		errors.Is(err, snapshotsync.ErrSegmentsNotReady),
		errors.Is(err, state.ErrFilesUnreadable):
		return fmt.Errorf("%w: %w", validation.ErrPause, err)
	}
	return err
}
