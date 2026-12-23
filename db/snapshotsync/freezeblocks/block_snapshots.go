// Copyright 2024 The Erigon Authors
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

package freezeblocks

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/background"
	"github.com/erigontech/erigon/common/concurrent"
	"github.com/erigontech/erigon/common/dbg"
	dir2 "github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/estimate"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/rawdb/blockio"
	"github.com/erigontech/erigon/db/recsplit"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snapshotsync/blocksnapshots"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/snaptype2"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/node/ethconfig"
)

// headers
// value: first_byte_of_header_hash + header_rlp
// header_hash       -> headers_segment_offset

// bodies
// value: rlp(types.BodyForStorage)
// block_num_u64     -> bodies_segment_offset

// transactions
// value: first_byte_of_transaction_hash + sender_address + transaction_rlp
// transaction_hash  -> transactions_segment_offset
// transaction_hash  -> block_number

func chooseSegmentEnd(from, to uint64, snapType snaptype.Enum, snCfg *snapcfg.Cfg) uint64 {
	blocksPerFile := snapcfg.MergeLimitFromCfg(snCfg, snapType, from)

	next := (from/blocksPerFile + 1) * blocksPerFile
	to = min(next, to)

	// Block-aligned mode emits files whose To is the literal block
	// requested — no rounding to 1k boundaries. Eliminates partial-
	// block straddles by construction. snCfg can be nil in some test
	// paths; treat nil as legacy (rounded).
	if snCfg != nil && snCfg.BlockAlignedBoundaries {
		return to
	}

	if to < snaptype.Erigon2MinSegmentSize {
		return to
	}

	return to - (to % snaptype.Erigon2MinSegmentSize) // round down to the nearest 1k
}

type BlockRetire struct {
	retireRequest atomic.Pointer[blockRetireRequest]
	// maxScheduledBlock is the highest block a scheduled retire will reach.
	// setHead's mode-B path reads it to decide whether an in-flight retire
	// crosses the unwind target and must be cancelled.
	maxScheduledBlock  atomic.Uint64
	working            atomic.Bool
	lastRetireGapStart atomic.Uint64

	// retireCancel holds the cancel func for the currently-running
	// retire goroutine so SetHead's mode-B can abort retire before it
	// writes .seg/.idx files for blocks the unwind is about to remove.
	// Read/written via Load/Store on the atomic.
	retireCancel atomic.Pointer[context.CancelFunc]

	// shared semaphore with AggregatorV3 to allow only one type of snapshot building at a time
	snBuildAllowed *semaphore.Weighted

	workers atomic.Int32
	tmpDir  string
	// db is the read surface. May be wrapped with a commit gate
	// (SetCommitGate) so retirement read-txs serialize against the
	// aggregator commit+prune path's brief writer-Lock.
	db kv.RoDB
	// filesNotifier is the SnapshotNotifier surface (from the same
	// temporal DB the read surface comes from). retireBlocks fires
	// NotifyOnFilesChange on it after DumpBlocks so produced
	// block-snapshot files flow through the same callback the
	// Aggregator already fires for state files — single
	// notification path, no parallel channel for block files. Kept
	// separate from db so wrapping db with the gate doesn't have to
	// extend through the temporal interface.
	filesNotifier kv.SnapshotNotifier

	notifier    dbservices.DBEventNotifier
	logger      log.Logger
	blockReader dbservices.FullBlockReader
	blockWriter *blockio.BlockWriter
	dirs        datadir.Dirs
	chainConfig *chain.Config
	config      *ethconfig.Config

	snCfg *snapcfg.Cfg

	// Close cancels the in-flight retire (ctx/stopFn) and waits for it (background).
	background concurrent.ClosingWaitGroup
	ctx        context.Context
	stopFn     context.CancelFunc
}

// NewBlockRetire — db is the read surface. If db also satisfies
// kv.SnapshotNotifier (which kv.TemporalRoDB does), retireBlocks
// will fire NotifyOnFilesChange on it after DumpBlocks so the
// retire-output filenames flow through the same callback the
// Aggregator already fires for state files. Plain kv.RoDB (CLI tools
// that don't carry temporal state) silently skip the notify.
type blockRetireRequest struct {
	minBlockNum   uint64
	retireToBlock uint64
}

func NewBlockRetire(
	ctx context.Context,
	compressWorkers int,
	dirs datadir.Dirs,
	blockReader dbservices.FullBlockReader,
	blockWriter *blockio.BlockWriter,
	db kv.RoDB,
	chainConfig *chain.Config,
	config *ethconfig.Config,
	notifier dbservices.DBEventNotifier,
	snBuildAllowed *semaphore.Weighted,
	logger log.Logger,
) *BlockRetire {
	var chainName string
	if chainConfig != nil {
		chainName = chainConfig.ChainName
	}
	// Shallow-copy the cached cfg so the per-instance BlockAligned
	// override doesn't mutate the package-global registry. The slice
	// fields (Preverified, PreverifiedParsed) are shared read-only —
	// safe to alias since BlockRetire never mutates them.
	cached := snapcfg.KnownCfgOrDevnet(chainName)
	cfgCopy := *cached
	if config != nil {
		cfgCopy.BlockAlignedBoundaries = config.Snapshot.BlockAlignedBoundaries
	}
	snCfg := &cfgCopy
	// Type-assert the SnapshotNotifier surface. Production wiring
	// passes kv.TemporalRwDB (satisfies the assertion); CLI tools
	// that pass plain kv.RwDB do not — they silently skip the
	// notify, which is fine because they're one-shot operations
	// without a running inventory subscriber.
	filesNotifier, _ := db.(kv.SnapshotNotifier)
	r := &BlockRetire{
		tmpDir:         dirs.Tmp,
		dirs:           dirs,
		blockReader:    blockReader,
		blockWriter:    blockWriter,
		db:             db,
		filesNotifier:  filesNotifier,
		snBuildAllowed: snBuildAllowed,
		chainConfig:    chainConfig,
		config:         config,
		snCfg:          snCfg,
		notifier:       notifier,
		logger:         logger,
	}
	r.ctx, r.stopFn = context.WithCancel(ctx)
	r.workers.Store(int32(compressWorkers))
	return r
}

func (br *BlockRetire) SetWorkers(workers int) { br.workers.Store(int32(workers)) }
func (br *BlockRetire) GetWorkers() int        { return int(br.workers.Load()) }

// CleanOrphanSegsPastTarget removes v1.1-*.seg block-snapshot files
// past targetBlock that have no .torrent companion — the post-cancel
// retire residue. Companion .idx files (if any) are removed with the
// .seg. Returns the sorted list of removed .seg basenames.
//
// Called from SetHead Mode-B's quiesceRetireIfPastTarget after
// CancelInFlight returns: when retire was cancelled mid-build (.seg
// written, .torrent not yet built), the .seg files persist as
// orphans the next step's findInventoryOrphansPastBlock would
// refuse on. Cleaning them up here unblocks Mode-B's preflight
// without weakening the orphan-detection check elsewhere.
//
// Scope: only orphan .seg files PAST targetBlock are removed. Below
// target is out of scope (cleaned via general FS reconciliation, not
// this per-SetHead path). Complete .seg + .torrent pairs are left
// alone (they're handled via the standard snapshot-trim path which
// knows about Inventory).
//
// nil-safe when dirs.Snap is empty (CLI / harness path).
func (br *BlockRetire) CleanOrphanSegsPastTarget(targetBlock uint64) ([]string, error) {
	if br == nil || br.dirs.Snap == "" {
		return nil, nil
	}
	entries, err := os.ReadDir(br.dirs.Snap)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("read snapDir %s: %w", br.dirs.Snap, err)
	}
	// First pass: index .torrent companions so we can quickly tell
	// whether a .seg has its pair.
	hasTorrent := make(map[string]struct{}, len(entries))
	for _, de := range entries {
		if de.IsDir() {
			continue
		}
		name := de.Name()
		if !strings.HasPrefix(name, "v1.1-") {
			continue
		}
		if !strings.HasSuffix(name, ".seg.torrent") {
			continue
		}
		hasTorrent[strings.TrimSuffix(name, ".torrent")] = struct{}{}
	}
	// Second pass: find orphan .seg files past target.
	var removed []string
	for _, de := range entries {
		if de.IsDir() {
			continue
		}
		name := de.Name()
		if !strings.HasPrefix(name, "v1.1-") {
			continue
		}
		if !strings.HasSuffix(name, ".seg") {
			continue
		}
		if _, ok := hasTorrent[name]; ok {
			continue // complete pair — leave alone
		}
		info, _, ok := snaptype.ParseFileName(br.dirs.Snap, name)
		if !ok {
			continue
		}
		if info.From <= targetBlock {
			continue // below target — out of scope
		}
		segPath := filepath.Join(br.dirs.Snap, name)
		if err := dir2.RemoveFile(segPath); err != nil {
			return removed, fmt.Errorf("remove orphan .seg %s: %w", segPath, err)
		}
		// Remove companion .idx if present. Index naming varies by
		// type; the simplest correct check is to walk the dir entries
		// matching the same range prefix.
		idxPrefix := strings.TrimSuffix(name, ".seg")
		for _, ide := range entries {
			if ide.IsDir() {
				continue
			}
			n := ide.Name()
			if strings.HasPrefix(n, idxPrefix) && strings.HasSuffix(n, ".idx") {
				_ = dir2.RemoveFile(filepath.Join(br.dirs.Snap, n))
			}
		}
		removed = append(removed, name)
	}
	sort.Strings(removed)
	return removed, nil
}

// NotifyMergedSnapshotFiles fires the registered NotifyOnFilesChange
// callback for the given block-snapshot names. MergeBlocks calls this
// after a merge produces a wider .seg so Inventory picks up the
// merged entry; without it, straddleBlockFileForType returns nil at
// unwind time and the pre-merge chunks survive past the new tip.
// nil-safe against a nil notifier / empty names / nil callback.
func (br *BlockRetire) NotifyMergedSnapshotFiles(names []string) {
	if br == nil || br.filesNotifier == nil || len(names) == 0 {
		return
	}
	br.filesNotifier.NotifyOnFilesChange(names)
}

// NotifyDeletedSnapshotFiles fires the registered NotifyOnFilesDelete
// callback for the given block-snapshot names. MergeBlocks calls this
// after consolidating sub-chunks so Inventory drops entries pointing
// at files merge already removed; without it, seedLeftoverBlocks
// tries to open paths that no longer exist. nil-safe against a nil
// notifier / empty names / nil callback.
func (br *BlockRetire) NotifyDeletedSnapshotFiles(names []string) {
	if br == nil || br.filesNotifier == nil || len(names) == 0 {
		return
	}
	br.filesNotifier.NotifyOnFilesDelete(names)
}

// Working reports whether a retire goroutine is currently running.
// Mirror accessor for the unexported atomic; ExecModule needs it via
// the narrow retireCanceller interface to decide whether to call
// CancelInFlight before a Mode-B unwind.
func (br *BlockRetire) Working() bool { return br.working.Load() }

// MaxScheduledBlock returns the upper bound of the in-flight retire's
// requested range. SetHead uses it to skip CancelInFlight when retire's
// range is entirely below toBlock — that work survives the unwind.
func (br *BlockRetire) MaxScheduledBlock() uint64 { return br.maxScheduledBlock.Load() }

// setRetireCancel installs the cancel func for the just-launched retire
// goroutine. Internal helper to make the launch/clear sites and tests
// easier to read; the underlying storage is an atomic.Pointer so this
// is safe to call from any goroutine.
func (br *BlockRetire) setRetireCancel(cancel context.CancelFunc) {
	if cancel == nil {
		br.retireCancel.Store(nil)
		return
	}
	br.retireCancel.Store(&cancel)
}

// CancelInFlight aborts an in-flight retire goroutine and waits up to
// timeout for it to drain (working drops to false). Returns nil if the
// retire was idle or drained in time, or an error if the goroutine
// ignored cancellation past the deadline.
//
// The caller is SetHead's Mode-B path: when an unwind target is below
// retire's range, every snapshot/.idx file retire is building is
// destined for blocks the unwind will remove. Letting retire finish is
// pure waste plus a tail of "Building recsplit. Collision happened."
// retries because the unwind wipes EthTx underneath retire's indexer.
func (br *BlockRetire) CancelInFlight(timeout time.Duration) error {
	if !br.working.Load() {
		return nil
	}
	if cancelPtr := br.retireCancel.Load(); cancelPtr != nil && *cancelPtr != nil {
		(*cancelPtr)()
	}
	// Poll for the goroutine to clear working. Use a short fixed
	// poll interval so the wait terminates promptly when retire's
	// next ctx.Done check fires.
	const pollInterval = 20 * time.Millisecond
	deadline := time.Now().Add(timeout)
	for br.working.Load() {
		if time.Now().After(deadline) {
			return fmt.Errorf("BlockRetire.CancelInFlight: in-flight retire did not drain within %s after cancel", timeout)
		}
		time.Sleep(pollInterval)
	}
	return nil
}

// SetCommitGate wraps the retirement's chain DB reads with the given gate so
// each db.View acquires RLock, serializing against a writer (Aggregator
// commit+prune path) that briefly holds Lock during MDBX commit. Prevents a
// retirement RO tx from pinning the freelist and blocking page reclamation.
// Safe to call with nil — no-op. Must be called before retirement starts.
func (br *BlockRetire) SetCommitGate(gate *sync.RWMutex) {
	if gate == nil {
		return
	}
	br.db = kv.NewGatedRoDB(br.db, gate)
}

func (br *BlockRetire) IO() (dbservices.FullBlockReader, *blockio.BlockWriter) {
	return br.blockReader, br.blockWriter
}

func (br *BlockRetire) snapshots() *blocksnapshots.RoSnapshots {
	return br.blockReader.Snapshots().(*blocksnapshots.RoSnapshots)
}

// canRetire computes the block range to retire, up to and including retireToBlock.
func (br *BlockRetire) canRetire(blocksInSnapshots, retireToBlock uint64, snapType snaptype.Enum) (blockFrom, blockTo uint64, can bool) {
	blockTo = retireToBlock + 1
	blockFrom = blocksInSnapshots + 1
	blockFrom, blockTo, can = snapshotsync.CanRetire(blockFrom, blockTo, snapType, br.snCfg, br.config.Snapshot.E2RetireStep)
	return blockFrom, blockTo, can
}

func CanDeleteTo(curBlockNum uint64, blocksInSnapshots uint64) (blockTo uint64) {
	if blocksInSnapshots == 0 {
		return 0
	}

	var keep uint64 = 1024 // params.FullImmutabilityThreshold //TODO: we will increase this value after db optimizations - about on-chain-tip prune speed
	if curBlockNum+999 < keep {
		// To prevent overflow of uint64 below
		return blocksInSnapshots + 1
	}
	hardLimit := (curBlockNum/1_000)*1_000 - keep
	return min(hardLimit, blocksInSnapshots+1)
}

func (br *BlockRetire) dbHasEnoughDataForBlocksRetire(ctx context.Context) (bool, error) {
	// pre-check if db has enough data
	var haveGap bool
	if err := br.db.View(ctx, func(tx kv.Tx) error {
		firstInDB, ok, err := rawdb.ReadFirstNonGenesisHeaderNumber(tx)
		if err != nil {
			return err
		}
		if !ok {
			return nil
		}
		nextBlockInSnapshots := br.snapshots().SegmentsMax() + 1
		haveGap = nextBlockInSnapshots < firstInDB
		if haveGap {
			// Log once per unique gap: Swap stores firstInDB and returns the previous
			// value. If it matches, we already logged for this exact gap — skip.
			if br.lastRetireGapStart.Swap(firstInDB) != firstInDB {
				br.logger.Debug("skipping block snapshot retirement: db does not contain the next block after snapshots",
					"nextBlockInSnapshots", nextBlockInSnapshots,
					"firstBlockInDB", firstInDB,
					"gapBlocks", firstInDB-nextBlockInSnapshots,
					"recommendation", "retirement will resume once matching snapshots are downloaded or the gap is covered")
			}
		} else {
			br.lastRetireGapStart.Store(0)
		}
		return nil
	}); err != nil {
		return false, err
	}
	return !haveGap, nil
}

// canonicalHashesCoverRange returns true when kv.HeaderCanonical has an
// entry for every block in [blockFrom, blockTo). Called after CanRetire
// resolves a candidate range and before DumpBlocks: DumpHeaders reads
// kv.HeaderCanonical and silently skips missing entries, so a range
// that looks eligible via the higher-level dbHasEnoughDataForBlocksRetire
// (which reads kv.Headers) can still yield a partial file if FCU hasn't
// yet written canonical hashes for the full range. Skip retire in that
// window; the next retire tick will find the range fully covered as FCU
// catches up.
func (br *BlockRetire) canonicalHashesCoverRange(ctx context.Context, blockFrom, blockTo uint64) (bool, error) {
	if blockTo <= blockFrom {
		return true, nil
	}
	// kv.BigChunks opens its own inner db.View per batch (see
	// db/kv/helpers.go). Wrapping this in an outer db.View recursively
	// takes the commit-gate RLock on the same goroutine, which is
	// illegal against a pending writer.
	var count uint64
	from := hexutil.EncodeTs(blockFrom)
	if err := kv.BigChunks(br.db, kv.HeaderCanonical, from, func(_ kv.Tx, k, _ []byte) (bool, error) {
		blockNum := binary.BigEndian.Uint64(k)
		if blockNum >= blockTo {
			return false, nil
		}
		count++
		return true, nil
	}); err != nil {
		return false, err
	}
	return count == (blockTo - blockFrom), nil
}

func (br *BlockRetire) buildFiles(
	ctx context.Context,
	minBlockNum uint64,
	retireToBlock uint64,
	lvl log.Lvl,
	seeder dbservices.SeederClient,
) (bool, error) {
	select {
	case <-ctx.Done():
		return false, ctx.Err()
	default:
	}

	notifier, logger, blockReader, tmpDir, db, workers := br.notifier, br.logger, br.blockReader, br.tmpDir, br.db, br.workers.Load()
	snapshots := br.snapshots()

	blockFrom, blockTo, ok := br.canRetire(minBlockNum, retireToBlock, snaptype.Unknown)
	if ok {
		if has, err := br.dbHasEnoughDataForBlocksRetire(ctx); err != nil {
			return false, err
		} else if !has {
			return false, nil
		}
		if covered, err := br.canonicalHashesCoverRange(ctx, blockFrom, blockTo); err != nil {
			return false, err
		} else if !covered {
			// FCU hasn't finished writing canonical hashes for this
			// range yet — kv.HeaderCanonical is sparse. DumpHeaders
			// would iterate a subset and write a partial file whose
			// name advertises the full range. Skip this tick; next
			// retire round will find the range dense.
			return false, nil
		}
		logger.Log(lvl, "[snapshots] Retire Blocks", "range",
			fmt.Sprintf("%s-%s", common.PrettyExact(blockFrom), common.PrettyExact(blockTo)))
		// in future we will do it in background
		producedFiles, err := DumpBlocks(ctx, blockFrom, blockTo, br.chainConfig, tmpDir, snapshots.Dir(), db, int(workers), lvl, logger, blockReader, br.snCfg, &snapshots.BaseRoSnapshots)
		if err != nil {
			return false, fmt.Errorf("DumpBlocks: %w", err)
		}

		// Progress is what was produced, not what CanRetire offered. A
		// chunk already covered by a mode-C/D v4 emit is skipped by
		// DumpBlocks and yields nothing, leaving FrozenBlocks() — and so
		// the next pass's blockFrom — unchanged. Reporting "did work"
		// there makes RetireBlocks' loop re-select the same range with
		// no exit condition it can ever reach, and the resulting spin
		// holds buildingFiles=true against any later quiescence wait.
		ok = len(producedFiles) > 0

		if err := snapshots.OpenFolder(); err != nil {
			return false, fmt.Errorf("open: %w", err)
		}
		snapshots.LogStat("blocks:retire")
		if notifier != nil && !reflect.ValueOf(notifier).IsNil() { // notify about new snapshots of any size
			notifier.OnNewSnapshot()
		}
		// Two-arm announcement to handle both lifecycle modes:
		//
		//   - LifecycleDrivenByStorage=ON: the lifecycle driver runs
		//     async validation; new files land at LifecycleIndexed and
		//     advance to Advertisable once their accessor + cross-file
		//     bindings verify. The Advertisable-transition hook
		//     (lifecycle.BuildOnBatchValidationWithHook in provider.go)
		//     fires NotifyOnFilesChange then.
		//
		//   - LifecycleDrivenByStorage=OFF (legacy / soak default):
		//     no async validation path exists. retireBlocks just
		//     completed BuildMissedIndicesIfNeed inline (see end of
		//     RetireBlocks); by the time we get here the .seg + .idx
		//     pair is on disk. Fire the notify directly so the OnFiles-
		//     Change callback's inv.AddFile / seeder.Seed / chain.toml
		//     republish path picks the files up.
		//
		// OnFilesChange is idempotent on duplicate names (it checks
		// inv.LifecycleState before AddFile), so both arms firing for
		// the same file is harmless.
		if br.filesNotifier != nil && len(producedFiles) > 0 {
			br.filesNotifier.NotifyOnFilesChange(producedFiles)
		}
	}

	merged, err := br.MergeBlocks(ctx, lvl, seeder)
	return ok || merged, err
}

func (br *BlockRetire) MergeBlocks(
	ctx context.Context,
	lvl log.Lvl,
	seeder dbservices.SeederClient,
) (merged bool, err error) {
	notifier, logger, _, tmpDir, db, workers := br.notifier, br.logger, br.blockReader, br.tmpDir, br.db, br.workers.Load()
	snapshots := br.snapshots()

	merger := snapshotsync.NewMerger(tmpDir, int(workers), seg.Encoding{Compressed: true, Cfg: seg.DefaultCfg}, lvl, db, br.chainConfig, logger)
	rangesToMerge := merger.FindMergeRanges(snapshots.Ranges(true), snaptype.Unknown, snapshots.BlocksAvailable())
	if len(rangesToMerge) == 0 {
		//TODO: enable, but optimize to reduce chain-tip impact
		//if err := snapshots.RemoveOverlaps(); err != nil {
		//	return false, err
		//}
		return false, nil
	}
	merged = true
	// Capture every merged-file name so we can fire
	// NotifyOnFilesChange after the merge — drives the Provider's
	// onChange hook (inv.AddFile). Without it the merged entry never
	// lands in Inventory, straddleBlockFileForType returns nil at
	// unwind time, the rebuild loop is empty, and the stale wider
	// .seg stays on disk past the new EL head (live-caught 2026-06-17
	// soak v11 iter 1 mode_b).
	var mergedFiles []string
	onMerge := func(mergedFileNames []string) error {
		if notifier != nil && !reflect.ValueOf(notifier).IsNil() { // notify about new snapshots of any size
			notifier.OnNewSnapshot()
		}
		// merger.Merge passes FULL PATHS via newDirtySegment.FilePath().
		// NotifyOnFilesChange consumers (Provider.onChange → inv.AddFile)
		// expect basenames so straddleBlockFileForType can later
		// filepath.Join(snapDir, e.Name) without doubling the path.
		// Convert here rather than at the notify call so seeder.Seed
		// keeps the full-path contract it was built against.
		for _, p := range mergedFileNames {
			mergedFiles = append(mergedFiles, filepath.Base(p))
		}
		return seeder.Seed(ctx, mergedFileNames)
	}
	// Capture every deleted sub-chunk so NotifyOnFilesDelete drives
	// Provider.onDelete (inv.RemoveFile); otherwise Inventory keeps
	// stale per-step entries pointing at consolidated-away files.
	var deletedSubChunks []string
	captureDelete := func(ctx context.Context, names []string) error {
		// Move before notifying: the seeder decides between dropping the
		// torrent and re-pointing it at the merged copy by looking for the
		// bytes there, so they have to have arrived first. The later
		// close-and-unlink then finds nothing, which it treats as removed.
		snapshotsync.MoveSupersededToMerged(snapshots.Dir(), names)
		// Convert to basenames so the eventual NotifyOnFilesDelete →
		// Provider.onDelete → inv.RemoveFile lookup matches the entry
		// keys (Inventory stores basenames). merger.Merge passes the
		// merger.FilePaths(snapDir) form; RemoveOverlaps passes
		// snapshots.toRelativePaths form. Normalise both to basename.
		for _, p := range names {
			deletedSubChunks = append(deletedSubChunks, filepath.Base(p))
		}
		return seeder.Delete(ctx, names)
	}
	if err := merger.Merge(ctx, &snapshots.BaseRoSnapshots, snapshots.Types(), rangesToMerge, snapshots.Dir(), true /* doIndex */, onMerge, captureDelete); err != nil {
		return false, err
	}

	// remove old garbage files
	if err := snapshots.RemoveOverlaps(func(l []string) error {
		snapshotsync.MoveSupersededToMerged(snapshots.Dir(), l)
		for _, p := range l {
			deletedSubChunks = append(deletedSubChunks, filepath.Base(p))
		}
		return seeder.Delete(ctx, l)
	}); err != nil {
		return false, err
	}

	br.NotifyMergedSnapshotFiles(mergedFiles)
	br.NotifyDeletedSnapshotFiles(deletedSubChunks)
	return
}

func (br *BlockRetire) PruneAncientBlocks(tx kv.RwTx, limit int, timeout time.Duration) (deleted int, err error) {
	if br.blockReader.FreezingCfg().KeepBlocks {
		return deleted, nil
	}
	currentProgress, err := stages.GetStageProgress(tx, stages.Senders)
	if err != nil {
		return deleted, err
	}

	t := time.Now()

	// PruneBlocks deletes the whole [from, to) range capped at limit in a
	// single cursor pass; the sync loop re-enters each cycle, so no inner loop is needed.
	if canDeleteTo := CanDeleteTo(currentProgress, br.blockReader.FrozenBlocks()); canDeleteTo > 0 {
		if deleted, err = br.blockWriter.PruneBlocks(tx, canDeleteTo, limit); err != nil {
			return deleted, err
		}
	}

	if deleted > 0 {
		br.logger.Debug("[snapshots] Prune Blocks", "deleted", deleted, "took", time.Since(t))
	}

	return deleted, nil
}

func (br *BlockRetire) BuildFilesInBackground(
	ctx context.Context,
	retireToBlock uint64,
	lvl log.Lvl,
	seeder dbservices.SeederClient,
	onFinishRetire func() error,
	onDone func(),
) bool {
	br.scheduleRetire(&blockRetireRequest{retireToBlock: retireToBlock})

	if !br.working.CompareAndSwap(false, true) {
		return false
	}

	// Wrap the caller's ctx so SetHead's CancelInFlight can abort the
	// retire goroutine independently of stagedsync's ctx — without
	// this lever, an admin Mode-B unwind targeting a block below
	// retire's range would race the indexer (recsplit retry loop on
	// half-wiped EthTx, inv_extras = orphan files past target).
	retireCtx, retireCancel := context.WithCancel(ctx)
	br.setRetireCancel(retireCancel)

	started := br.background.TryGo(func() {
		defer onDone()
		defer br.working.Store(false)
		defer br.setRetireCancel(nil)
		defer retireCancel()

		// Cancel on Close too (br.ctx). retireCancel already cancels on
		// caller ctx via WithCancel above; the AfterFunc adds the Close path.
		stopOnClose := context.AfterFunc(br.ctx, retireCancel)
		defer stopOnClose()

		if br.snBuildAllowed != nil {
			// we are inside own goroutine - it's fine to block here
			if err := br.snBuildAllowed.Acquire(retireCtx, 1); err != nil {
				if !errors.Is(err, context.Canceled) && !errors.Is(err, common.ErrStopped) {
					br.logger.Warn("[snapshots] retire blocks", "err", err)
				}
				return
			}
			defer br.snBuildAllowed.Release(1)
		}

		err := br.BuildFiles(retireCtx, 0, retireToBlock, lvl, seeder, onFinishRetire)
		if errors.Is(err, snapshotsync.ErrRangeBuildInProgress) {
			br.logger.Debug("[snapshots] retire blocks: deferred to in-flight build", "err", err)
			return
		}
		if errors.Is(err, ErrRangePublished) {
			br.logger.Debug("[snapshots] retire blocks: the manifest publishes this range; waiting for the fetch", "err", err)
			return
		}
		if errors.Is(err, ErrRangeOwnedByDownloader) {
			br.logger.Debug("[snapshots] retire blocks: deferred to a download in flight; will retry", "err", err)
			return
		}
		if errors.Is(err, ErrRangeAheadOfHead) {
			// Range extends past what forward exec has flushed to DB. Retire
			// re-tries the range on the next scheduling tick once head
			// catches up. Common after deep unwind while forward re-exec
			// is still catching up to a straddler .seg's original range.
			br.logger.Debug("[snapshots] retire blocks: range ahead of bodies stage; will retry", "err", err)
			return
		}
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, common.ErrStopped) {
				br.logger.Debug("[snapshots] retire blocks canceled", "err", err)
				return
			}
			br.logger.Error("[snapshots] retire blocks", "err", err)
			return
		}
	})
	if !started { // Close has latched; no retire was started
		br.working.Store(false)
		return false
	}

	return true
}

func (br *BlockRetire) scheduleRetire(request *blockRetireRequest) {
	for {
		current := br.retireRequest.Load()
		if current != nil && current.retireToBlock >= request.retireToBlock {
			return
		}
		if br.retireRequest.CompareAndSwap(current, request) {
			return
		}
	}
}

// Close cancels the in-flight background retire and waits for it, so the DB and
// snapshots can be torn down safely afterwards. Idempotent.
func (br *BlockRetire) Close() {
	if !br.background.BeginClose() {
		return
	}
	br.stopFn()
	br.background.Wait()
}

func (br *BlockRetire) BuildFiles(
	ctx context.Context,
	requestedMinBlockNum uint64,
	retireToBlock uint64,
	lvl log.Lvl,
	seeder dbservices.SeederClient,
	onFinish func() error,
) error {
	br.scheduleRetire(&blockRetireRequest{minBlockNum: requestedMinBlockNum, retireToBlock: retireToBlock})
	if err := br.BuildMissedIndicesIfNeed(ctx, "BuildFiles", br.notifier); err != nil {
		return err
	}

	var err error
	for {
		var ok bool
		current := br.retireRequest.Load()
		minBlockNum := max(br.blockReader.FrozenBlocks(), current.minBlockNum)
		ok, err = br.buildFiles(ctx, minBlockNum, current.retireToBlock, lvl, seeder)
		if err != nil {
			return err
		}

		if onFinish != nil {
			if err := onFinish(); err != nil {
				return err
			}
		}

		if !ok {
			break
		}
	}
	return nil
}

func (br *BlockRetire) BuildMissedIndicesIfNeed(ctx context.Context, logPrefix string, notifier dbservices.DBEventNotifier) error {
	if err := br.snapshots().BuildMissedIndices(ctx, logPrefix, notifier, br.dirs, br.chainConfig, br.logger); err != nil {
		return err
	}

	return nil
}

// RetireTransactionFiles expires transaction segments ending below blockTo — the
// minimal/full-node step that drops old bodies once state no longer needs them.
func (br *BlockRetire) RetireTransactionFiles(blockTo uint64, onDelete func(l []string) error) (bool, error) {
	return br.snapshots().RetireFilesBelow(snaptype2.Transactions, blockTo, onDelete)
}

func (br *BlockRetire) RemoveOverlaps(onDelete func(l []string) error) error {
	if err := br.snapshots().RemoveOverlaps(onDelete); err != nil {
		return err
	}
	return nil
}

func (br *BlockRetire) MadvNormal() *BlockRetire {
	br.snapshots().MadvNormal()
	return br
}

func (br *BlockRetire) DisableReadAhead() {
	br.snapshots().DisableReadAhead()
}

// DumpBlocks writes the headers / bodies / transactions snapshot files
// for [blockFrom, blockTo) and returns the basenames of every file
// produced. Caller fires NotifyOnFilesChange with these names so the
// inventory + chain.toml stay in sync without a disk scan.
// ErrRangeAheadOfHead is returned by DumpBlocks when the caller
// requests blocks that haven't been written to the chain DB yet
// (blockTo > bodies stage progress + 1). Retire treats this as
// retriable — the range gets picked up on the next cycle once
// forward exec catches up.
var ErrRangeAheadOfHead = errors.New("dumpblocks: requested range extends past bodies stage progress")

// ErrRangeOwnedByDownloader is returned by DumpBlocks when the downloader
// already has the range's data file in flight. Retire treats it as retriable.
var ErrRangeOwnedByDownloader = errors.New("dumpblocks: the range's file is coming by download")

// ErrRangePublished is returned by DumpBlocks when the manifest already
// publishes the range. Retire treats it as retriable.
var ErrRangePublished = errors.New("dumpblocks: the range is published by the manifest")

// ErrBodyTxnIDNotAdvancing is returned by DumpTxs when a body reopens the
// transaction window the previous block already used.
var ErrBodyTxnIDNotAdvancing = errors.New("dumptxs: a body's baseTxnID does not advance past the previous block's")

// publishedByManifest reports whether the manifest already publishes this
// range. A local build holds the same records but compresses differently, so
// its bytes can never match the published content under that name. Headers is
// authoritative: an emit is always a triple.
func publishedByManifest(snCfg *snapcfg.Cfg, from, to uint64) bool {
	if snCfg == nil {
		return false
	}
	for _, info := range snCfg.PreverifiedParsed {
		// A parsed entry can carry a nil Type for a type this build does not
		// recognise, as chooseRetireTailStart's own guard notes.
		if info == nil || info.Type == nil || info.Type.Enum() != snaptype2.Enums.Headers {
			continue
		}
		if info.From == from && info.To == to {
			return true
		}
	}
	return false
}

func DumpBlocks(ctx context.Context, blockFrom, blockTo uint64, chainConfig *chain.Config, tmpDir, snapDir string, chainDB kv.RoDB, workers int, lvl log.Lvl, logger log.Logger, blockReader dbservices.FullBlockReader, snCfg *snapcfg.Cfg, inProgress *snapshotsync.BaseRoSnapshots) ([]string, error) {
	var firstTxNum uint64
	var bodiesProgress uint64
	if err := chainDB.View(ctx, func(tx kv.Tx) error {
		firstTxNum = blockReader.FirstTxnNumNotInSnapshots(tx)
		var innerErr error
		bodiesProgress, innerErr = stages.GetStageProgress(tx, stages.Bodies)
		return innerErr
	}); err != nil {
		return nil, err
	}
	// Head-bound guard: refuse to dump a range whose end exceeds
	// bodies stage progress. Building past the head produces phantom
	// tail bodies (BaseTxnID=0) that TxsAmountBasedOnBodiesSnapshots
	// then rejects with `negative txs count`, leaving orphan
	// bodies+headers.seg with no matching transactions.seg. Post-
	// deep-unwind, forward re-exec may still be catching up when
	// retire fires for a range straddling the unwind target.
	if blockTo > 0 && blockTo-1 > bodiesProgress {
		return nil, fmt.Errorf("%w: blockTo=%d bodiesProgress=%d",
			ErrRangeAheadOfHead, blockTo, bodiesProgress)
	}

	var produced []string
	for i := blockFrom; i < blockTo; {
		segEnd := chooseSegmentEnd(i, blockTo, snaptype2.Enums.Headers, snCfg)
		// Two-v4-then-merge tail detection: if a mode-C/D unwind emit
		// left a v4 #1 for this chunk covering [i, cut), skip that
		// prefix and emit v4 #2 covering [cut, segEnd) instead. The
		// background merger later consolidates the pair into the
		// standard 1000-aligned .seg. When no v4 #1 exists, emitFrom
		// stays == i and we produce the standard chunk output.
		emitFrom := chooseRetireTailStart(snapDir, i, segEnd)
		if emitFrom >= segEnd {
			// Chunk fully covered by an existing v4 #1 whose To
			// reaches segEnd (or overshoots) — nothing to emit for
			// this iteration.
			i = segEnd
			continue
		}
		if publishedByManifest(snCfg, emitFrom, segEnd) {
			return produced, fmt.Errorf("%w: %d-%d", ErrRangePublished, emitFrom, segEnd)
		}
		lastTxNum, segFiles, err := dumpBlocksRange(ctx, emitFrom, segEnd, BlockEncoding(emitFrom, segEnd), tmpDir, snapDir, firstTxNum, chainDB, chainConfig, blockReader, workers, lvl, logger, inProgress)
		if err != nil {
			return produced, err
		}
		produced = append(produced, segFiles...)
		firstTxNum = lastTxNum + 1
		i = segEnd
	}
	return produced, nil
}

// chooseRetireTailStart returns the block from which retire should emit
// the segment for chunk [chunkFrom, chunkEnd). Under the universal
// two-v4-then-merge lifecycle, if a mode-C/D unwind emit left a v4 #1
// on disk that covers any prefix of the chunk, retire emits only the
// complementary tail so the pair can be merged in the background.
// When no v4 #1 covers any prefix, returns chunkFrom (standard chunk
// output).
//
// The straddle-rebuild path (rebuildBlockStraddles) can leave a WIDE
// v4 #1 whose From is far below the retire chunk (e.g. a merged
// straddle covering [3400000, 3498391) after mode-C truncation to
// target 3498390) — any headers .seg whose range overlaps
// [chunkFrom, chunkEnd) counts as a cover, not only those with
// From == chunkFrom. Returns the largest cover-end (capped at
// chunkEnd) so retire skips the pre-cut prefix. When the returned
// value equals chunkEnd, the DumpBlocks caller's `if emitFrom >= segEnd`
// branch skips the chunk entirely — nothing to emit.
//
// Headers is authoritative — a v4 #1 emit is always a triple, and
// later bodies / transactions retire produce their v4 #2 files against
// the same tail range.
func chooseRetireTailStart(snapDir string, chunkFrom, chunkEnd uint64) uint64 {
	entries, err := os.ReadDir(snapDir)
	if err != nil {
		return chunkFrom
	}
	maxCut := chunkFrom
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), "-headers.seg") {
			continue
		}
		info, _, ok := snaptype.ParseFileName(snapDir, e.Name())
		if !ok || info.Type == nil || info.Type.Enum() != snaptype2.Enums.Headers {
			continue
		}
		// Any overlap of the chunk with a covering .seg counts.
		// Ignore files that end at or before the chunk, and files
		// that start at or after the chunk end — neither can cover
		// a prefix of [chunkFrom, chunkEnd).
		if info.To <= chunkFrom || info.From >= chunkEnd {
			continue
		}
		cut := min(info.To, chunkEnd)
		if cut > maxCut {
			maxCut = cut
		}
	}
	return maxCut
}

func dumpBlocksRange(ctx context.Context, blockFrom, blockTo uint64, enc seg.Encoding, tmpDir, snapDir string, firstTxNum uint64, chainDB kv.RoDB, chainConfig *chain.Config, blockReader dbservices.FullBlockReader, workers int, lvl log.Lvl, logger log.Logger, inProgress *snapshotsync.BaseRoSnapshots) (lastTxNum uint64, producedFiles []string, err error) {
	logEvery := time.NewTicker(20 * time.Second)
	defer logEvery.Stop()

	if blockFrom > 0 && firstTxNum == 0 {
		err := fmt.Errorf("firstTxNum is 0 (blocks=%d-%d); must be a mistake, aborting files build", blockFrom, blockTo)
		logger.Error("DumpBodies", "err", err)
		return lastTxNum, nil, err
	}

	// The triple is built in a staging directory and promoted once every
	// member verifies, so a partial generation never carries a real name.
	// The staging directory is under tmpDir rather than snapDir because the
	// snapshots directory is walked recursively in several places, and a
	// final name inside it would read as a finished file.
	salt, saltErr := snaptype.GetIndexSalt(snapDir, logger)
	if saltErr != nil {
		return 0, nil, saltErr
	}
	partDir := filepath.Join(tmpDir, fmt.Sprintf("%d-%d-staging%s", blockFrom, blockTo, snaptype.PartSuffix))
	if rmErr := dir2.RemoveAll(partDir); rmErr != nil {
		return 0, nil, rmErr
	}
	dir2.MustExist(partDir)
	defer func() {
		if err != nil {
			_ = dir2.RemoveAll(partDir)
			producedFiles = nil
		}
	}()

	hdrFI := snaptype2.Headers.FileInfo(partDir, blockFrom, blockTo)
	headersDump := func(ctx context.Context, db kv.RoDB, cc *chain.Config, from, to uint64, fk firstKeyGetter, collect func([]byte) error, w int, l log.Lvl, lg log.Logger) (uint64, error) {
		return DumpHeadersRaw(ctx, db, cc, from, to, fk, collect, w, l, lg, false, blockReader)
	}
	if _, err = dumpRange(ctx, hdrFI, enc, salt,
		headersDump, nil, chainDB, chainConfig, tmpDir, workers, lvl, logger, inProgress); err != nil {
		return 0, nil, err
	}

	bodyFI := snaptype2.Bodies.FileInfo(partDir, blockFrom, blockTo)
	if lastTxNum, err = dumpRange(ctx, bodyFI, enc, salt,
		DumpBodies, func(context.Context) uint64 { return firstTxNum }, chainDB, chainConfig, tmpDir, workers, lvl, logger, inProgress); err != nil {
		return lastTxNum, nil, err
	}

	txFI := snaptype2.Transactions.FileInfo(partDir, blockFrom, blockTo)
	if _, err = dumpRange(ctx, txFI, enc, salt,
		DumpTxs, func(context.Context) uint64 { return firstTxNum }, chainDB, chainConfig, tmpDir, workers, lvl, logger, inProgress); err != nil {
		return lastTxNum, nil, err
	}

	staged := []snaptype.FileInfo{hdrFI, bodyFI, txFI}
	for i := range staged {
		if verifyErr := VerifyCountsAgainstName(staged[i]); verifyErr != nil {
			return lastTxNum, nil, verifyErr
		}
		if verifyErr := VerifyAccessorsAgainstPrimary(staged[i]); verifyErr != nil {
			return lastTxNum, nil, verifyErr
		}
	}

	if producedFiles, err = promoteStagedGroup(staged, snapDir); err != nil {
		return lastTxNum, nil, err
	}
	_ = dir2.RemoveAll(partDir)

	return lastTxNum, producedFiles, nil
}

type (
	firstKeyGetter func(ctx context.Context) uint64
	dumpFunc       func(ctx context.Context, db kv.RoDB, chainConfig *chain.Config, blockFrom, blockTo uint64, firstKey firstKeyGetter, collector func(v []byte) error, workers int, lvl log.Lvl, logger log.Logger) (uint64, error)
)

// promoteStagedGroup moves a verified generation out of staging under its real
// names. Accessors go before their primary, so a primary that has become
// visible always has the accessors built from it. A failure part way retracts
// what it has already moved rather than leaving a half-visible generation.
func promoteStagedGroup(staged []snaptype.FileInfo, snapDir string) (names []string, err error) {
	var moved []string
	defer func() {
		if err == nil {
			return
		}
		for _, p := range moved {
			_ = dir2.RemoveFile(p)
		}
		names = nil
	}()

	for i := range staged {
		f := &staged[i]
		members := append(f.Type.IdxFileNames(f.From, f.To), f.Name())
		for _, m := range members {
			src := filepath.Join(f.Dir(), m)
			if exists, existErr := dir2.FileExist(src); existErr != nil {
				return nil, existErr
			} else if !exists {
				continue
			}
			dst := filepath.Join(snapDir, m)
			if err = os.Rename(src, dst); err != nil {
				return nil, fmt.Errorf("promote %s: %w", m, err)
			}
			moved = append(moved, dst)
		}
		names = append(names, f.Name())
	}
	return names, nil
}

func BlockEncoding(from, to uint64) seg.Encoding {
	return seg.Encoding{
		Compressed: to-from >= snaptype.Erigon2MergeLimit-1,
		Cfg:        BlockCompressCfg,
	}
}

var BlockCompressCfg = seg.Cfg{
	MinPatternScore: 1_000,
	MinPatternLen:   8, // `5` - reducing ratio because producing too much prefixes
	MaxPatternLen:   128,
	SamplingFactor:  4,         // not 1 - just to save my time
	MaxDictPatterns: 16 * 1024, // the lower RAM used by huffman tree (arrays)

	DictReducerSoftLimit: 1_000_000,
	Workers:              1,
}

// oneEntryPerBlock reports whether a block snapshot type emits exactly
// one entry per block, making a dump's word count comparable against the
// file's block range. Transactions emit one entry per transaction and so
// carry no such relation.
func oneEntryPerBlock(t snaptype.Type) bool {
	if t == nil {
		return false
	}
	switch t.Enum() {
	case snaptype2.Enums.Headers, snaptype2.Enums.Bodies:
		return true
	default:
		return false
	}
}

func dumpRange(ctx context.Context, f snaptype.FileInfo, enc seg.Encoding, salt uint32, dumper dumpFunc, firstKey firstKeyGetter, chainDB kv.RoDB, chainConfig *chain.Config, tmpDir string, workers int, lvl log.Lvl, logger log.Logger, inProgress *snapshotsync.BaseRoSnapshots) (uint64, error) {
	// Claim this (type, range) so a concurrent OpenFolder doesn't pick up the
	// .seg before its index is built and race our BuildIndexes below.
	if inProgress != nil {
		// TryAcquireRange serialises local producers; it says nothing about a
		// name the swarm has already published, which is the downloader's.
		if inProgress.IsDownloadable(f.Name()) {
			return 0, fmt.Errorf("dump %s: %w", f.Name(), ErrRangeOwnedByDownloader)
		}
		if !inProgress.TryAcquireRange(f.Type.Enum(), f.From, f.To) {
			return 0, fmt.Errorf("dump %s: %w", f.Name(), snapshotsync.ErrRangeBuildInProgress)
		}
		defer inProgress.ReleaseRange(f.Type.Enum(), f.From, f.To)
	}
	var lastKeyValue uint64

	compressCfg := enc.Cfg
	compressCfg.Workers = workers
	sn, err := seg.NewCompressor(ctx, "Snapshot "+f.Type.Name(), f.Path, tmpDir, compressCfg, log.LvlTrace, logger)
	if err != nil {
		return lastKeyValue, err
	}
	defer sn.Close()

	var emitted uint64
	lastKeyValue, err = dumper(ctx, chainDB, chainConfig, f.From, f.To, firstKey, func(v []byte) error {
		emitted++
		return enc.Add(sn, v)
	}, workers, lvl, logger)
	if err != nil {
		// A partial-content file at f.Path advertises the requested
		// range in its name but doesn't hold the promised entries.
		// Later reads/rebuilds trust the filename and hit "source ran
		// out at entry N (wanted M)". Remove the file so retire can
		// retry cleanly once the DB catches up (e.g. mode-B recovery
		// re-fills the canonical-hash range).
		sn.Close()
		_ = dir2.RemoveFile(f.Path)
		return lastKeyValue, fmt.Errorf("dump %s: %w", f.Name(), err)
	}

	// The file is named from the requested range, so for the types that
	// emit one entry per block the two must agree. kv.BigChunks skips
	// missing canonical-hash entries silently, so a sparse range (typical
	// below pruneMarkerBlockThreshold under --prune.mode=minimal) yields a
	// short stream under a full-range name. Checked here rather than in
	// each dumper because this is where the name and the content meet —
	// the dumpers themselves keep their "return what exists" contract.
	if oneEntryPerBlock(f.Type) && emitted != (f.To-f.From) {
		sn.Close()
		_ = dir2.RemoveFile(f.Path)
		return lastKeyValue, fmt.Errorf("%s sparse in requested range: got %d entries for [%d, %d) (expected %d)",
			f.Type.Name(), emitted, f.From, f.To, f.To-f.From)
	}

	ext := filepath.Ext(f.Name())
	logger.Log(lvl, "[snapshots] Compression start", "file", f.Name()[:len(f.Name())-len(ext)], "workers", sn.WorkersAmount())

	if err := sn.Compress(); err != nil {
		sn.Close()
		_ = dir2.RemoveFile(f.Path)
		return lastKeyValue, fmt.Errorf("compress: %w", err)
	}

	p := &background.Progress{}

	logger.Info("[accessor-origin] building an accessor", "site", "block-dump", "file", f.Name())
	if err := f.Type.BuildIndexesWithSalt(ctx, f, salt, nil, chainConfig, tmpDir, p, lvl, logger); err != nil {
		// Compress succeeded, .seg is on disk, .idx build failed
		// (including ctx.Canceled from CancelInFlight). Remove the .seg
		// + any partial accessor so the next retire attempt starts
		// clean instead of stumbling over the leftover .seg (which
		// looks valid by name but has no accessor).
		sn.Close()
		_ = dir2.RemoveFile(f.Path)
		for _, idxName := range f.Type.IdxFileNames(f.From, f.To) {
			_ = dir2.RemoveFile(filepath.Join(f.Dir(), idxName))
		}
		return lastKeyValue, err
	}

	return lastKeyValue, nil
}

var bufPool = sync.Pool{
	New: func() any {
		bytes := [16 * 4096]byte{}
		return &bytes
	},
}

// DumpTxs - [from, to)
// Format: hash[0]_1byte + sender_address_20bytes + txnRlp
func DumpTxs(ctx context.Context, db kv.RoDB, chainConfig *chain.Config, blockFrom, blockTo uint64, _ firstKeyGetter, collect func([]byte) error, workers int, lvl log.Lvl, logger log.Logger) (lastTx uint64, err error) {
	logEvery := time.NewTicker(20 * time.Second)
	defer logEvery.Stop()
	warmupCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	numBuf := make([]byte, 8)
	parse := func(v, valueBuf []byte, senders []common.Address, j int) ([]byte, error) {
		var sender [20]byte
		txn2, err := types.DecodeTransaction(v)
		if err != nil {
			return nil, err
		}
		hash := txn2.Hash()
		hashFirstByte := hash[:1]
		if len(senders) > 0 {
			txn2.SetSender(accounts.InternAddress(senders[j]))
			sender = senders[j]
		} else {
			signer := types.LatestSignerForChainID(chainConfig.ChainID)
			s, err := txn2.Sender(*signer)
			if err != nil {
				return nil, err
			}
			sender = s.Value()
		}

		valueBuf = valueBuf[:0]
		valueBuf = append(valueBuf, hashFirstByte...)
		valueBuf = append(valueBuf, sender[:]...)
		valueBuf = append(valueBuf, v...)
		return valueBuf, nil
	}

	addSystemTx := func(tx kv.Tx, txId types.BaseTxnID) error {
		binary.BigEndian.PutUint64(numBuf, txId.U64())
		tv, err := tx.GetOne(kv.EthTx, numBuf)
		if err != nil {
			return err
		}
		if tv == nil {
			if err := collect(nil); err != nil {
				return err
			}
			return nil
		}

		valueBuf := bufPool.Get().(*[16 * 4096]byte)
		defer bufPool.Put(valueBuf)

		parsed, err := parse(tv, valueBuf[:], nil, 0)
		if err != nil {
			return err
		}
		if err := collect(parsed); err != nil {
			return err
		}
		return nil
	}

	doWarmup, warmupTxs, warmupSenders := blockTo-blockFrom >= 100_000 && workers > 4, &atomic.Bool{}, &atomic.Bool{}
	from := hexutil.EncodeTs(blockFrom)
	var prevBaseTxnID uint64
	var havePrevBody bool
	if err := kv.BigChunks(db, kv.HeaderCanonical, from, func(tx kv.Tx, k, v []byte) (bool, error) {
		blockNum := binary.BigEndian.Uint64(k)
		if blockNum >= blockTo { // [from, to)
			return false, nil
		}

		h := common.BytesToHash(v)
		dataRLP := rawdb.ReadStorageBodyRLP(tx, h, blockNum)
		if dataRLP == nil {
			return false, fmt.Errorf("body not found: %d, %x", blockNum, h)
		}
		var body types.BodyOnlyTxn
		if e := body.DecodeRLPBytes(dataRLP); e != nil {
			return false, e
		}
		if body.TxCount == 0 {
			return true, nil
		}
		if body.TxCount < 2 {
			return false, fmt.Errorf("block %d: invalid transaction count %d", blockNum, body.TxCount)
		}
		// Txn ids are global and monotonic, so each body holding transactions
		// opens a window past the one before it. A body that does not reopens
		// its predecessor's window and writes those transactions again under
		// this block, which nothing downstream can tell from real ones - only
		// the index build notices, as keys no salt separates. An empty body
		// opens no window, so it is neither checked nor the predecessor.
		if havePrevBody && body.BaseTxnID.U64() <= prevBaseTxnID {
			return false, fmt.Errorf("%w: block %d opens at %d, the block before it opened at %d",
				ErrBodyTxnIDNotAdvancing, blockNum, body.BaseTxnID.U64(), prevBaseTxnID)
		}
		prevBaseTxnID, havePrevBody = body.BaseTxnID.U64(), true

		if doWarmup && !warmupSenders.Load() && blockNum%1_000 == 0 {
			clean := kv.ReadAheadDeprecated(warmupCtx, db, warmupSenders, kv.Senders, hexutil.EncodeTs(blockNum), 10_000)
			defer clean()
		}
		if doWarmup && !warmupTxs.Load() && blockNum%1_000 == 0 {
			clean := kv.ReadAheadDeprecated(warmupCtx, db, warmupTxs, kv.EthTx, body.BaseTxnID.Bytes(), 100*10_000)
			defer clean()
		}
		senders, err := rawdb.ReadSenders(tx, h, blockNum)
		if err != nil {
			return false, err
		}

		workers := estimate.AlmostAllCPUs()

		if workers > 3 {
			workers = workers / 3 * 2
		}

		if workers > int(body.TxCount-2) {
			workers = max(int(body.TxCount-2), 1)
		}

		parsers := errgroup.Group{}
		parsers.SetLimit(workers)

		valueBufs := make([][]byte, workers)
		rawBufs := make([]*[16 * 4096]byte, workers)
		for i := 0; i < workers; i++ {
			rawBufs[i] = bufPool.Get().(*[16 * 4096]byte)
			valueBufs[i] = rawBufs[i][:]
		}
		defer func() {
			for _, buf := range rawBufs {
				bufPool.Put(buf)
			}
		}()

		if err := addSystemTx(tx, body.BaseTxnID); err != nil {
			return false, err
		}

		binary.BigEndian.PutUint64(numBuf, body.BaseTxnID.First())

		collected := -1
		collectorLock := sync.Mutex{}
		collections := sync.NewCond(&collectorLock)
		failed := false
		var j int

		cursorErr := tx.ForAmount(kv.EthTx, numBuf, body.TxCount-2, func(tk, tv []byte) error {
			tx := j
			j++
			// The walk is positioned by a seek, so a body whose rows are gone
			// would otherwise be dumped with whichever transactions survive
			// above the hole - and a segment keeps them.
			if want := body.BaseTxnID.At(tx); len(tk) < 8 || binary.BigEndian.Uint64(tk) != want {
				failed = true
				return fmt.Errorf("%w: block %d asked for txnID %d, got %x", rawdb.ErrTxnRangeDisplaced, blockNum, want, tk)
			}

			parsers.Go(func() error {
				valueBuf, err := parse(tv, valueBufs[tx%workers], senders, tx)
				collectorLock.Lock()
				defer collectorLock.Unlock()
				for collected < tx-1 {
					collections.Wait()
				}
				collected = tx
				defer collections.Broadcast()
				if failed {
					return nil
				}
				if err != nil {
					failed = true
					return fmt.Errorf("%w, block: %d", err, blockNum)
				}

				// first tx byte => sender address => tx rlp
				if err := collect(valueBuf); err != nil {
					failed = true
					return fmt.Errorf("%w, block: %d", err, blockNum)
				}
				return nil
			})

			return nil
		})

		if err := parsers.Wait(); err != nil {
			return false, fmt.Errorf("ForAmount parser: %w", err)
		}
		if cursorErr != nil {
			return false, fmt.Errorf("ForAmount: %w, block: %d", cursorErr, blockNum)
		}

		if err := addSystemTx(tx, types.BaseTxnID(body.BaseTxnID.LastSystemTx(body.TxCount))); err != nil {
			return false, err
		}

		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-logEvery.C:
			if lvl >= log.LvlInfo {
				alloc, sys := dbg.MemUsage()
				logger.Log(lvl, "[snapshots] Dumping txs", "blockNum", blockNum, "alloc", common.ByteCount(alloc), "sys", common.ByteCount(sys))
			} else {
				logger.Log(lvl, "[snapshots] Dumping txs", "blockNum", blockNum)
			}
		default:
		}
		return true, nil
	}); err != nil {
		return 0, fmt.Errorf("BigChunks: %w", err)
	}
	return 0, nil
}

func DumpHeaders(ctx context.Context, db kv.RoDB, _ *chain.Config, blockFrom, blockTo uint64, _ firstKeyGetter, collect func([]byte) error, workers int, lvl log.Lvl, logger log.Logger) (uint64, error) {
	return DumpHeadersRaw(ctx, db, nil, blockFrom, blockTo, nil, collect, workers, lvl, logger, false, nil)
}

// DumpHeadersRaw - [from, to)
func DumpHeadersRaw(ctx context.Context, db kv.RoDB, _ *chain.Config, blockFrom, blockTo uint64, _ firstKeyGetter, collect func([]byte) error, workers int, lvl log.Lvl, logger log.Logger, test bool, blockReader dbservices.FullBlockReader) (uint64, error) {
	logEvery := time.NewTicker(20 * time.Second)
	defer logEvery.Stop()

	// do hash sanity check
	var (
		prevHash  common.Hash
		emptyHash common.Hash
	)

	// Make sure the canonical chain is not broken.
	if blockFrom > 0 && !test {
		if err := db.View(ctx, func(tx kv.Tx) error {
			blockNum := blockFrom - 1
			h, err := rawdb.ReadCanonicalHash(tx, blockNum)
			if err != nil {
				return err
			}
			if h != emptyHash {
				prevHash = h
				return nil
			}
			// Canonical for blockNum was pruned from MDBX (pruneCanonicalMarkers
			// under --prune.mode=minimal). The header still lives in a frozen
			// .seg file — read it there so the parent-hash anchor is available.
			if blockReader != nil {
				parent, err := blockReader.HeaderByNumber(ctx, tx, blockNum)
				if err != nil {
					return err
				}
				if parent != nil {
					prevHash = parent.Hash()
					return nil
				}
			}
			return fmt.Errorf("header not found: %d", blockNum)
		}); err != nil {
			return 0, err
		}
	}

	key := make([]byte, 8+32)
	from := hexutil.EncodeTs(blockFrom)
	if err := kv.BigChunks(db, kv.HeaderCanonical, from, func(tx kv.Tx, k, v []byte) (bool, error) {
		blockNum := binary.BigEndian.Uint64(k)
		if blockNum >= blockTo {
			return false, nil
		}
		copy(key, k)
		copy(key[8:], v)
		dataRLP, err := tx.GetOne(kv.Headers, key)
		if err != nil {
			return false, err
		}
		if dataRLP == nil {
			return false, fmt.Errorf("header missed in db: block_num=%d,  hash=%x", blockNum, v)
		}
		h := types.Header{}
		if err := rlp.DecodeBytes(dataRLP, &h); err != nil {
			return false, err
		}
		// Make sure the canonical chain is not broken.
		if prevHash != emptyHash && prevHash != h.ParentHash && !test {
			return false, fmt.Errorf("header hash mismatch: %d, %x != %x", blockNum, prevHash, h.ParentHash)
		}
		prevHash = h.Hash()

		value := make([]byte, len(dataRLP)+1) // first_byte_of_header_hash + header_rlp
		value[0] = h.Hash()[0]
		copy(value[1:], dataRLP)
		if err := collect(value); err != nil {
			return false, err
		}

		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-logEvery.C:
			alloc, sys := dbg.MemUsage()
			logger.Log(
				lvl, "[snapshots] Dumping headers", "blockNum", blockNum,
				"alloc", common.ByteCount(alloc), "sys", common.ByteCount(sys),
			)
		default:
		}
		return true, nil
	}); err != nil {
		return 0, err
	}

	// Make sure the canonical chain is not broken.
	if err := db.View(ctx, func(tx kv.Tx) error {
		if test {
			return nil
		}
		blockNum := blockTo
		h := rawdb.ReadHeaderByNumber(tx, blockNum)
		if h == nil {
			return fmt.Errorf("last header not found: %d", blockNum)
		}
		if prevHash != h.ParentHash {
			return fmt.Errorf("header hash mismatch: %d, %x != %x", blockNum, prevHash, h.ParentHash)
		}
		return nil
	}); err != nil {
		return 0, err
	}
	return 0, nil
}

// DumpBodies - [from, to)
func DumpBodies(ctx context.Context, db kv.RoDB, _ *chain.Config, blockFrom, blockTo uint64, firstTxNum firstKeyGetter, collect func([]byte) error, workers int, lvl log.Lvl, logger log.Logger) (uint64, error) {
	logEvery := time.NewTicker(20 * time.Second)
	defer logEvery.Stop()

	blockNumByteLength := 8
	blockHashByteLength := 32
	key := make([]byte, blockNumByteLength+blockHashByteLength)
	from := hexutil.EncodeTs(blockFrom)

	lastTxNum := firstTxNum(ctx)
	if err := kv.BigChunks(db, kv.HeaderCanonical, from, func(tx kv.Tx, k, v []byte) (bool, error) {
		blockNum := binary.BigEndian.Uint64(k)
		if blockNum >= blockTo {
			return false, nil
		}
		copy(key, k)
		copy(key[8:], v)

		// Important: DB does store canonical and non-canonical txs in same table. And using same body.BaseTxnID
		// But snapshots using canonical TxNum in field body.BaseTxnID
		// So, we manually calc this field here and serialize again.
		//
		// FYI: we also have other table to map canonical BlockNum->TxNum: kv.MaxTxNum
		body, err := rawdb.ReadBodyForStorageByKey(tx, key)
		if err != nil {
			return false, err
		}
		if body == nil {
			logger.Warn("body missed", "block_num", blockNum, "hash", fmt.Sprintf("%x", v))
			return true, nil
		}
		body.BaseTxnID = types.BaseTxnID(lastTxNum)
		lastTxNum = body.BaseTxnID.LastSystemTx(body.TxCount) + 1 // +1 to set it on first systemTxn of next block

		dataRLP, err := rlp.EncodeToBytes(body)
		if err != nil {
			return false, err
		}

		if err := collect(dataRLP); err != nil {
			return false, err
		}

		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-logEvery.C:
			alloc, sys := dbg.MemUsage()
			logger.Log(
				lvl, "[snapshots] Wrote into file", "blockNum", blockNum,
				"alloc", common.ByteCount(alloc), "sys", common.ByteCount(sys),
			)
		default:
		}
		return true, nil
	}); err != nil {
		return lastTxNum, err
	}

	return lastTxNum, nil
}

func ForEachHeader(s *blocksnapshots.RoSnapshots, walker func(header *types.Header) error) error {
	word := make([]byte, 0, 2*4096)

	view := s.View()
	defer view.Close()

	// header is hoisted: walker must not retain &header beyond its callback.
	var header types.Header

	for _, sn := range view.Headers() {
		if err := sn.Src().WithReadAhead(func(g *seg.Getter) error {
			for i := 0; g.HasNext(); i++ {
				word, _ = g.Next(word[:0])
				if err := types.DecodeHeader(word[1:], &header); err != nil {
					return fmt.Errorf("%w, file=%s, record=%d", err, sn.Src().FileName(), i)
				}
				if err := walker(&header); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return err
		}
	}

	return nil
}

func RemoveIncompatibleIndices(dirs datadir.Dirs) error {
	l, err := dir2.ListFiles(dirs.Snap, ".idx")
	if err != nil {
		return err
	}
	l1, err := dir2.ListFiles(dirs.SnapAccessors, ".efi")
	if err != nil {
		return err
	}
	l2, err := dir2.ListFiles(dirs.SnapAccessors, ".vi")
	if err != nil {
		return err
	}
	l = append(l, l1...)
	for _, fPath := range l2 {
		if v, err := version.ParseVersion(filepath.Base(fPath)); err == nil && v.GreaterOrEqual(version.V2_0) {
			continue // positional accessor, not recsplit
		}
		l = append(l, fPath)
	}

	for _, fPath := range l {
		index, err := recsplit.OpenIndex(fPath)
		if err != nil {
			if errors.Is(err, recsplit.ErrIncompatible) {
				_, fName := filepath.Split(fPath)
				if err = dir2.RemoveFile(fPath); err != nil {
					log.Warn("Removing incompatible index", "file", fName, "err", err)
				} else {
					log.Info("Removing incompatible index", "file", fName)
				}
				if err = dir2.RemoveFile(fPath + ".torrent"); err != nil {
					log.Warn("Removing incompatible index", "file", fName, "err", err)
				} else {
					log.Info("Removing incompatible index", "file", fName)
				}
				continue
			}
			return fmt.Errorf("%w, %s", err, fPath)
		}
		index.Close()
	}
	return nil
}
