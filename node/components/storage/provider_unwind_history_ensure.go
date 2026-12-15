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
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/node/components/storage/snapshot"
)

// walkDomains lists the state domains whose history the mode-B unwind
// needs on-disk. Two consumers:
//
//   - The commitment recompute walks accounts/storage/code history via
//     HistoryKeyTxNumRange to build the touch set (see
//     execution/commitment/commitmentdb/recompute_sdless.go).
//   - The mode-C/D boundary-step emit walks EVERY state domain's
//     history with a straddling file (accounts/storage/code + receipt).
//     Without receipt's history on disk, overrideActionForDomain
//     deflects the receipt straddler to actionRemove and the old wide
//     receipt file is deleted with no replacement, opening a permanent
//     gap in the aggregator's visible-file set for that step range
//     (leg-M iter 4 mode-d recovery wedge 2026-08-16).
//
// Non-history files (block seg, tracesfrom/tracesto/logaddrs/logtopics)
// are never consulted by either consumer and stay excluded.
var walkDomains = map[string]struct{}{
	"accounts": {},
	"storage":  {},
	"code":     {},
	"receipt":  {},
}

// walkStateDomains is walkDomains in kv terms, for the checks that ask a
// domain rather than read a file name. One set, so a probe cannot quantify
// over fewer domains than the gate it feeds.
var walkStateDomains = []kv.Domain{
	kv.AccountsDomain,
	kv.StorageDomain,
	kv.CodeDomain,
	kv.ReceiptDomain,
}

// ensureHistoryForUnwindWalk downloads any preverified history files
// needed for the mode-B compute walk (baselineStep, walkEndStep] that
// aren't currently present on disk, and returns a cleanup callback
// that removes those temp-downloaded files. Under
// `--prune.mode=minimal` preverified state history is deliberately not
// downloaded at bootstrap (db/snapshotsync/preverified_filter.go), so
// the compute walking from a step-aligned baseline needs the missing
// files pulled in on demand for the duration of the compute.
//
// Cleanup MUST be deferred by the caller — leaving temp files across
// unwinds produces non-deterministic starting state for subsequent
// iters and reproduces the "works sometimes" flakiness the whole
// investigation traced back to. See
// memory/mode-b-temp-history-cleanup-decision.md.
//
// No-op paths (return a no-op cleanup):
//   - Aggregator nil (tools/tests without state).
//   - downloaderClient nil (`--no-downloader` or offline tools).
//   - ChainConfig nil.
//   - StepSize() == 0.
//   - baselineStep couldn't be determined (no local commitment .kv
//     with endStep ≤ walkEndStep — unusual, means fresh bootstrap
//     hasn't completed).
//   - No preverified items intersect the walk range.
//   - Every intersecting item is already on disk.
func (p *Provider) ensureHistoryForUnwindWalk(ctx context.Context, opts UnwindOpts, toBlock uint64) (func(), error) {
	noop := func() {}
	// Declining to fetch is the failure mode that costs a soak cycle: the
	// compute then walks a range with no history and refuses the unwind with
	// "zero touches", far from the decision that caused it. Every decline
	// says which one it was.
	skip := func(reason string, kv ...any) (func(), error) {
		if p.logger != nil {
			p.logger.Info("[storage] Provider.Unwind: history ensure skipped",
				append([]any{"toBlock", toBlock, "reason", reason}, kv...)...)
		}
		return noop, nil
	}

	if p.Aggregator == nil || p.downloaderClient == nil || p.ChainConfig == nil {
		return skip("provider not wired for download")
	}
	stepSize := p.Aggregator.StepSize()
	if stepSize == 0 {
		return skip("step size unknown")
	}

	toBlockLastTxNum, err := rawdbv3.TxNums.Max(ctx, opts.Tx, toBlock)
	if err != nil {
		return noop, fmt.Errorf("TxNums.Max(%d): %w", toBlock, err)
	}
	baselineMaxStep := baselineMaxStepFor(toBlockLastTxNum, stepSize)
	walkEndStep := coverageEndStepFor(toBlockLastTxNum, stepSize)
	if walkEndStep == 0 {
		return skip("walk end step is zero", "lastTxNum", toBlockLastTxNum)
	}

	// baselineStep is the endStep of the widest local commitment .kv file
	// with endStep ≤ walkEndStep — the same file the compute picks up as
	// its baseline. History for txN < baselineStep*stepSize is already
	// captured in the trie state encoded in that baseline, so downloading
	// pre-baseline history files (e.g. .0-256.v/.ef/.efi/.vi ≈ hundreds of
	// GB across all domains) would be pure waste.
	baselineStep, ok := localCommitmentBaselineStep(p.snapDir, baselineMaxStep, stepSize)
	if !ok {
		return skip("no local commitment baseline", "baselineMaxStep", baselineMaxStep)
	}
	if baselineStep >= walkEndStep {
		// Baseline is already at/past the walk end — the compute's
		// touch range is empty and it will just re-encode the baseline
		// trie state. No history walk needed.
		return skip("walk range empty", "baselineStep", baselineStep, "walkEndStep", walkEndStep)
	}

	chainName := p.ChainConfig.ChainName
	cfg := snapcfg.KnownCfgOrDevnet(chainName)
	if cfg == nil {
		return skip("no preverified config for chain", "chain", chainName)
	}

	historyStart := walkDomainHistoryStart(opts.Tx.Debug())
	if !walkNeedsHistoryFiles(baselineStep*stepSize, historyStart) {
		return skip("walk already readable",
			"walkStartTxNum", baselineStep*stepSize, "historyStartTxNum", historyStart)
	}

	// Contiguity extension. The compute walks (baselineStep, walkEndStep]
	// but the visible-set gap between our walk range and any locally-built
	// tip .v file (from forward execution before the unwind) corrupts
	// HistorySeek even for keys the walk owns. Download every step from
	// baseline up through the highest local .v step so the visible-file
	// set stays contiguous. See root-cause investigation 2026-08-13.
	coverEndStep := walkEndStep
	if tipStep, hasTip := highestLocalHistoryStep(p.snapDir, stepSize); hasTip && tipStep > coverEndStep {
		coverEndStep = tipStep
	}

	needed := neededPreverifiedHistoryForWalk(cfg.Preverified.Items, baselineStep, coverEndStep, stepSize)

	// Fast path: walk range fully covered by files already on disk.
	// Preverified need not carry it — locally-retired .v/.ef from
	// forward-exec (post any earlier iter) satisfy the compute walk
	// without a download. Only fires the preverified-starvation error
	// when neither preverified NOR local coverage exists (the real
	// failure the guard was meant to catch: source publisher has no
	// history retention AND we have no local production).
	if localHistoryCoversWalk(p.snapDir, baselineStep, coverEndStep, stepSize) {
		return skip("local history covers walk", "baselineStep", baselineStep, "coverEndStep", coverEndStep)
	}

	// The contiguity extension is only as good as what it can draw on.
	// Where the registry's coverage ends below the node's own history
	// production, the steps between are in neither, and HistorySeek
	// reads through them to a later value. Fill them from what peers
	// advertise; refuse the unwind if they cannot be filled, because
	// the alternative is a recomputed root that is wrong rather than
	// missing.
	if holes := findContiguityHoles(needed, p.snapDir, baselineStep, coverEndStep, stepSize); len(holes) > 0 {
		available := p.availableFiles()
		needed = append(needed, itemsForHoles(available, holes, stepSize)...)
		if remaining := findContiguityHoles(needed, p.snapDir, baselineStep, coverEndStep, stepSize); len(remaining) > 0 {
			return noop, historyGapError(baselineStep, coverEndStep, remaining, len(available) > 0)
		}
		if p.logger != nil {
			p.logger.Info("[storage] Provider.Unwind: filled history contiguity gap from peers",
				"toBlock", toBlock, "holes", formatHoles(holes))
		}
	}

	if len(needed) == 0 {
		// File starvation is a first-class error, not a silent noop:
		// the walk range is non-empty, preverified has no coverage,
		// AND local files don't cover it either. Aborting is strictly
		// better than letting the compute run against missing history
		// (0 touches → baseline root returned unchanged → header
		// mismatch cascade). Recovery is a config problem — either
		// the source publisher class lacks history retention (add an
		// archive publisher) or the preverified registry is stale
		// (LoadRemotePreverified didn't repopulate).
		return noop, fmt.Errorf(
			"history starvation: walk range (%d, %d] × {accounts,storage,code,receipt} is non-empty but neither the preverified registry nor local files cover it (baseline=%d walkEnd=%d spanSteps=%d)",
			baselineStep, walkEndStep, baselineStep, walkEndStep, walkEndStep-baselineStep)
	}

	// Per-domain coverage check: for each walked step in (baselineStep,
	// walkEndStep], every walkDomains entry must have at least one history
	// file whose step range covers that step. Missing coverage for any
	// (domain, step) tuple is starvation — abort loud before wasting the
	// download round-trip. The fill above ranges over the same set, which
	// is what makes this gate satisfiable rather than a refusal no supplier
	// can lift.
	if missingCoverage := findStarvedCoverage(needed, baselineStep, walkEndStep); len(missingCoverage) > 0 {
		return noop, fmt.Errorf(
			"history starvation: preverified coverage gaps in walk range (%d, %d]: %s",
			baselineStep, walkEndStep, strings.Join(missingCoverage, ", "))
	}

	missing, downloadedPaths, downloadedNames := filterMissingOnDisk(needed, p.snapDir)
	if len(missing) == 0 {
		return skip("every needed file already on disk", "needed", len(needed))
	}

	if p.logger != nil {
		p.logger.Info("[storage] Provider.Unwind: downloading missing preverified history for compute walk",
			"toBlock", toBlock, "baselineStep", baselineStep, "walkEndStep", walkEndStep, "files", len(missing))
	}

	if err := snapshotsync.RequestSnapshotsDownload(ctx, missing, p.downloaderClient, "mode-b-history-ensure"); err != nil {
		return noop, fmt.Errorf("RequestSnapshotsDownload: %w", err)
	}

	if err := p.Aggregator.OpenFolder(p.ChainDB); err != nil {
		p.discardDownloadedHistory(ctx, downloadedPaths, downloadedNames)
		return noop, fmt.Errorf("OpenFolder after history download: %w", err)
	}
	// OpenFolder publishes a new visible-file generation carrying the just-
	// downloaded history files, but opts.Tx still pins the generation captured
	// at BeginTemporalRw time. Repin it so the compute walk (which reads
	// through opts.Tx) sees the new files. Safe under the retire+refcount
	// mechanism — the old generation stays live until every reader releases.
	reopener, ok := opts.Tx.(kv.CanReopenUnderlyingFilesTx)
	if !ok {
		p.discardDownloadedHistory(ctx, downloadedPaths, downloadedNames)
		return noop, fmt.Errorf("opts.Tx (%T) does not implement kv.CanReopenUnderlyingFilesTx", opts.Tx)
	}
	reopener.ForceReopenUnderlyingFilesTx()

	return func() {
		// TEMPORARY DEBUG — ERIGON_KEEP_UNWIND_HISTORY=1 makes cleanup a
		// no-op so the postmortem datadir retains the .v/.ef files that
		// the compute walked. Lets `integration commitment recompute-at`
		// iterate on the same on-disk state without re-triggering the
		// download. Remove after root-cause of deep-unwind wrong-root.
		if os.Getenv("ERIGON_KEEP_UNWIND_HISTORY") == "1" {
			if p.logger != nil {
				p.logger.Warn("[storage] Provider.Unwind: ERIGON_KEEP_UNWIND_HISTORY=1 — SKIPPING history cleanup",
					"files", len(downloadedNames))
			}
			return
		}
		p.discardDownloadedHistory(ctx, downloadedPaths, downloadedNames)
		if err := p.Aggregator.OpenFolder(p.ChainDB); err != nil && p.logger != nil {
			p.logger.Warn("[storage] Provider.Unwind: OpenFolder after temp-history cleanup failed", "err", err)
		}
	}, nil
}

// discardDownloadedHistory removes the given files, their .torrent
// sidecars, AND drops the corresponding torrents from the downloader
// client's internal state. The Delete step is load-bearing: without
// it, the torrent client keeps the torrents marked as "complete" from
// the previous download, and the next mode-B ensure call reports
// 100%/instant success even though the files were unlinked — the
// compute then walks over an empty visible file set and produces the
// baseline root instead of the target root. Errors are logged and
// swallowed — cleanup is best-effort. Callers own the aggregator
// refresh (this function does not call OpenFolder so it can be reused
// on the error path where the caller hasn't yet done the initial
// OpenFolder either).
func (p *Provider) discardDownloadedHistory(ctx context.Context, paths []string, names []string) {
	if p.downloaderClient != nil && len(names) > 0 {
		if err := p.downloaderClient.Delete(ctx, names); err != nil && p.logger != nil {
			p.logger.Warn("[storage] Provider.Unwind: downloader.Delete temp history failed", "count", len(names), "err", err)
		}
	}
	for _, path := range paths {
		if err := dir.RemoveFile(path); err != nil && !errors.Is(err, os.ErrNotExist) && p.logger != nil {
			p.logger.Warn("[storage] Provider.Unwind: remove temp history file failed", "path", path, "err", err)
		}
		torrentPath := path + ".torrent"
		if err := dir.RemoveFile(torrentPath); err != nil && !errors.Is(err, os.ErrNotExist) && p.logger != nil {
			p.logger.Debug("[storage] Provider.Unwind: remove temp history torrent failed", "path", torrentPath, "err", err)
		}
	}
}

// localHistoryCoversWalk reports whether the compute walk range
// (baselineStep, walkEndStep] is fully covered by .v files already on
// disk for every walk domain (accounts/storage/code/receipt). Each
// step in the range must have at least one .v file whose [fromStep,
// toStep) range contains it, for every domain.
//
// Coverage math for a step S in the walk range: at least one file with
// fromStep <= S AND toStep > S. Merged files (spans > 1 step) and mode-C
// v4 files (raw-txN naming with mid-step endTxN) both qualify —
// parseStateFileStepRange normalises both to step coords, and any file
// whose step range brackets S is a valid coverage source.
//
// Returns true only when EVERY (domain, step) tuple has coverage.
// Called by ensureHistoryForUnwindWalk as a fast path: local coverage
// means no download is needed, even when the preverified registry has
// nothing for the range (which is normal past preverified's horizon).
// baselineMaxStepFor mirrors the compute's stepBoundary derivation in
// execution/commitment/commitmentdb/recompute_sdless.go — the maxStep it
// passes to getLatestFromFilesUpToStep when picking its baseline commitment
// file. Ensure must cap its own baseline lookup identically, or it reasons
// about a different walk than the one that will run.
func baselineMaxStepFor(targetTxNum, stepSize uint64) uint64 {
	return (targetTxNum + 1) / stepSize
}

// coverageEndStepFor returns the EXCLUSIVE end of the step range the walk
// needs history for. v4 files are cut mid-step, so the target commonly sits
// inside a step; that step is touched and must be covered. This differs from
// the baseline cap exactly when the target is mid-step — sharing one value
// between the two either drops the target's step from coverage or lets the
// baseline lookup run past where the compute stopped.
func coverageEndStepFor(targetTxNum, stepSize uint64) uint64 {
	return targetTxNum/stepSize + 1
}

// walkNeedsHistoryFiles reports whether the compute's walk starts below what
// is already readable. The compute reads history from snapshot files AND from
// MDBX, so a walk inside the step the node is currently executing needs no
// file — and no publisher can have one for a step still being produced.
func walkNeedsHistoryFiles(walkStartTxNum, historyStartTxNum uint64) bool {
	return walkStartTxNum < historyStartTxNum
}

// spec:Lookup.the_first_record_is_not_the_coverage_start
//
// walkDomainHistoryStart is the lowest txNum the walk can read. A domain
// answers for a range, and the first txNum it holds a record at sits above
// that range's start whenever its opening transactions changed nothing —
// pruning stops on a step boundary and the boundary txNum is the last of the
// step below, so no domain records a change on the floor itself. Each domain
// answers for its own range and the walk reads all of them, so the latest
// start binds.
func walkDomainHistoryStart(store historyCoverage) uint64 {
	var start uint64
	for _, d := range walkStateDomains {
		if s := store.HistoryCoverageStart(d); s > start {
			start = s
		}
	}
	return start
}

// historyCoverage is the single question the walk puts to the live store, named
// so that the broader debug surface cannot answer a different one by accident.
type historyCoverage interface {
	HistoryCoverageStart(kv.Domain) uint64
}

// walkDomainNames is walkDomains in iteration order. Every check that
// quantifies over domains and every fill that closes their holes uses this
// one list: a gate wider than its fill refuses on the difference whatever
// the suppliers offer.
var walkDomainNames = []string{"accounts", "storage", "code", "receipt"}

// localHistoryCoverage maps domain -> step -> covered, from the .v files
// on disk.
func localHistoryCoverage(snapDir string, stepSize uint64) map[string]map[uint64]bool {
	coverage := make(map[string]map[uint64]bool, len(walkDomainNames))
	for _, dom := range walkDomainNames {
		coverage[dom] = make(map[uint64]bool)
	}
	entries, err := os.ReadDir(filepath.Join(snapDir, "history"))
	if err != nil {
		return coverage
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if !strings.HasSuffix(name, ".v") || !isWalkDomain("history/"+name) {
			continue
		}
		fromStep, toStep, ok := parseStateFileStepRange(name, stepSize)
		if !ok {
			continue
		}
		var dom string
		for _, d := range walkDomainNames {
			if strings.Contains(name, "-"+d+".") {
				dom = d
				break
			}
		}
		if dom == "" {
			continue
		}
		for s := fromStep; s < toStep; s++ {
			coverage[dom][s] = true
		}
	}
	return coverage
}

func localHistoryCoversWalk(snapDir string, baselineStep, walkEndStep, stepSize uint64) bool {
	if baselineStep >= walkEndStep {
		return true
	}
	if _, err := os.ReadDir(filepath.Join(snapDir, "history")); err != nil {
		return false
	}
	coverage := localHistoryCoverage(snapDir, stepSize)
	for _, dom := range walkDomainNames {
		for s := baselineStep; s < walkEndStep; s++ {
			if !coverage[dom][s] {
				return false
			}
		}
	}
	return true
}

// highestLocalHistoryStep scans snapDir/history for `.v` files of the
// walk domains (accounts/storage/code) and returns the largest toStep
// across all of them. Used by ensureHistoryForUnwindWalk to extend the
// download range so the aggregator's visible-file set stays contiguous
// through any tip-region file (typically the locally-built per-step
// file from forward execution). A visible-set gap corrupts HistorySeek
// even for walks that don't span the gap, producing wrong-root failures
// (root-cause bisected 2026-08-13 on hoodi with .288-304 walked while
// .304-308 missing between it and locally-built .308-309).
//
// Returns (0, false) when no walk-domain history file is on disk.
func highestLocalHistoryStep(snapDir string, stepSize uint64) (uint64, bool) {
	historyDir := filepath.Join(snapDir, "history")
	entries, err := os.ReadDir(historyDir)
	if err != nil {
		return 0, false
	}
	var best uint64
	found := false
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if !strings.HasSuffix(name, ".v") {
			continue
		}
		if !isWalkDomain("history/" + name) {
			continue
		}
		_, toStep, ok := parseStateFileStepRange(name, stepSize)
		if !ok {
			continue
		}
		if !found || toStep > best {
			best = toStep
			found = true
		}
	}
	return best, found
}

// localCommitmentBaselineStep scans snapDir/domain for `*-commitment.*.kv`
// files, returning the largest endStep with endStep ≤ walkEndStep. That
// endStep is the compute's baseline: getLatestFromFilesUpToStep picks
// the same file. Returns (0, false) when no eligible commitment file is
// on disk — the mode-B compute would then fail to find a baseline
// anyway; the ensure step just no-ops so we don't paper over the
// upstream problem.
// localCommitmentBaselineStep returns the endStep of the widest local
// commitment .kv with endStep <= baselineMaxStep — the same file the compute
// picks, whose cap is baselineMaxStepFor, NOT the walk's coverage end.
func localCommitmentBaselineStep(snapDir string, baselineMaxStep, stepSize uint64) (uint64, bool) {
	domainDir := filepath.Join(snapDir, "domain")
	entries, err := os.ReadDir(domainDir)
	if err != nil {
		return 0, false
	}
	var best uint64
	found := false
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if !strings.HasSuffix(name, ".kv") {
			continue
		}
		if !strings.Contains(name, "-commitment.") {
			continue
		}
		_, toStep, ok := parseStateFileStepRange(name, stepSize)
		if !ok {
			continue
		}
		if toStep > baselineMaxStep {
			continue
		}
		if !found || toStep > best {
			best = toStep
			found = true
		}
	}
	return best, found
}

// findStarvedCoverage enumerates every (domain, step) tuple in the
// walk range and returns the list of tuples for which `needed` has no
// covering history entry. Empty return means full coverage. A non-empty
// return means the preverified registry can't satisfy the walk — the
// caller should abort the unwind loudly instead of proceeding with a
// partial download that would leave the compute short of touches.
//
// The domain assumption mirrors ensureHistoryForUnwindWalk: both the
// compute walk (accounts/storage/code) and the mode-C/D boundary emit
// (accounts/storage/code + receipt) require these histories on disk.
// Non-walked domains (rcache) are excluded — their coverage is not
// the mode-B unwind's business.
// findStarvedCoverage reports (domain, step) tuples in the walk that no
// preverified item covers. The step range is [baselineStep, baselineMaxStep) —
// half-open, the same convention a history file's own [fromStep, toStep)
// carries, and the same range localHistoryCoversWalk checks against disk.
// The two are asked the same question about the same walk, so a difference
// between them shows up as starvation only one of them can see.
func findStarvedCoverage(needed []snapcfg.PreverifiedItem, baselineStep, walkEndStep uint64) []string {
	type key struct {
		domain string
		step   uint64
	}
	covered := make(map[key]struct{}, len(needed))
	for _, item := range needed {
		domain := historyDomainOf(item.Name)
		if domain == "" {
			continue
		}
		fromStep, toStep, ok := parseStateFileStepRange(item.Name, stepSizeFromName(item.Name))
		if !ok {
			continue
		}
		for s := fromStep; s < toStep; s++ {
			if s < baselineStep || s >= walkEndStep {
				continue
			}
			covered[key{domain: domain, step: s}] = struct{}{}
		}
	}
	var missing []string
	for domain := range walkDomains {
		for s := baselineStep; s < walkEndStep; s++ {
			if _, ok := covered[key{domain: domain, step: s}]; ok {
				continue
			}
			missing = append(missing, fmt.Sprintf("%s@%d", domain, s))
		}
	}
	return missing
}

// findContiguityHoles reports (domain, step) pairs in [baselineStep,
// coverEndStep) that neither the preverified selection nor the files on
// disk cover. HistorySeek walks the whole visible file set, not just the
// steps the compute touches, so an uncovered step in between makes it
// answer with a later value and the recompute returns a wrong root.
// Receipt is excluded: the compute reads accounts/storage/code only, and
// a minimal node prunes receipt history by design.
// historyHole is one (domain, step) the walk's file set does not cover.
type historyHole struct {
	domain string
	step   uint64
}

func (h historyHole) String() string { return fmt.Sprintf("%s@%d", h.domain, h.step) }

func formatHoles(holes []historyHole) string {
	out := make([]string, len(holes))
	for i, h := range holes {
		out[i] = h.String()
	}
	return strings.Join(out, ", ")
}

// itemsForHoles returns download items for every advertised file that
// covers a hole. The preverified registry is a fixed list; a peer holding
// a step the registry never carried is the only source for the seam
// between the registry's end and the node's own history production.
func itemsForHoles(advertised map[string]*snapshot.FileEntry, holes []historyHole, stepSize uint64) []snapcfg.PreverifiedItem {
	var zero [20]byte
	out := make([]snapcfg.PreverifiedItem, 0, len(holes)*2)
	for name, e := range advertised {
		if e == nil || e.TorrentHash == zero {
			continue
		}
		if !isHistoryOrIdxOrAccessor(name) || !isWalkDomain(name) {
			continue
		}
		domain := historyDomainOf(name)
		if domain == "" {
			continue
		}
		fromStep, toStep, ok := parseStateFileStepRange(name, stepSize)
		if !ok {
			continue
		}
		for _, h := range holes {
			if h.domain == domain && h.step >= fromStep && h.step < toStep {
				out = append(out, snapcfg.PreverifiedItem{
					Name: snapshot.RelPathForName(name),
					Hash: hex.EncodeToString(e.TorrentHash[:]),
				})
				break
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// availableFiles is every coordinate this node can get: what trusted peers
// advertise, what the local registry already knows, and what the ledger
// names. The last is the archive: a supplier it needs may not be reached
// yet, which costs latency, so leaving the ledger out would measure how many
// peers happen to be connected and call the difference missing.
func (p *Provider) availableFiles() map[string]*snapshot.FileEntry {
	out := map[string]*snapshot.FileEntry{}
	if p.Orchestrator != nil {
		maps.Copy(out, p.Orchestrator.AdvertisedEntries())
	}
	if p.Inventory != nil {
		for _, domain := range p.Inventory.Domains() {
			for _, e := range p.Inventory.AllDomainFiles(domain) {
				if _, ok := out[e.Name]; !ok {
					out[e.Name] = e
				}
			}
		}
	}
	if p.Orchestrator != nil {
		for name, e := range p.Orchestrator.CatalogueEntries() {
			if _, ok := out[name]; !ok {
				out[name] = e
			}
		}
	}
	return out
}

// spec:Availability.an_unread_catalogue_is_not_an_empty_one
//
// historyGapError says what a gap the fetch could not fill means. An empty
// supply view is ambiguous: a catalogue nobody has read yet and one that names
// nothing are the same emptiness from here, and only the second is evidence
// about what suppliers hold.
func historyGapError(baselineStep, coverEndStep uint64, remaining []historyHole, supplyRead bool) error {
	if !supplyRead {
		return fmt.Errorf(
			"history contiguity gap in [%d, %d): %s — no catalogue has been read yet, so whether a supplier offers these steps is unknown",
			baselineStep, coverEndStep, formatHoles(remaining))
	}
	return fmt.Errorf(
		"history contiguity gap in [%d, %d): %s — no supplier offers these steps and neither the registry nor the ledger names them",
		baselineStep, coverEndStep, formatHoles(remaining))
}

func findContiguityHoles(needed []snapcfg.PreverifiedItem, snapDir string, baselineStep, coverEndStep, stepSize uint64) []historyHole {
	if baselineStep >= coverEndStep {
		return nil
	}
	covered := localHistoryCoverage(snapDir, stepSize)
	for _, item := range needed {
		domain := historyDomainOf(item.Name)
		if domain == "" {
			continue
		}
		fromStep, toStep, ok := parseStateFileStepRange(item.Name, stepSizeFromName(item.Name))
		if !ok {
			continue
		}
		if covered[domain] == nil {
			covered[domain] = make(map[uint64]bool)
		}
		for s := fromStep; s < toStep; s++ {
			covered[domain][s] = true
		}
	}
	var holes []historyHole
	for _, domain := range walkDomainNames {
		for s := baselineStep; s < coverEndStep; s++ {
			if !covered[domain][s] {
				holes = append(holes, historyHole{domain: domain, step: s})
			}
		}
	}
	return holes
}

// historyDomainOf extracts the domain segment ("accounts"/"storage"/
// "code"/…) from a preverified history-file name like
// "history/v2.1-accounts.307-308.v". Returns "" when the name doesn't
// parse or when the domain isn't in the walk set.
func historyDomainOf(name string) string {
	base := filepath.Base(name)
	_, after, ok := strings.Cut(base, "-")
	if !ok {
		return ""
	}
	dot := strings.IndexByte(after, '.')
	if dot <= 0 {
		return ""
	}
	dom := after[:dot]
	if _, ok := walkDomains[dom]; !ok {
		return ""
	}
	return dom
}

// stepSizeFromName is a small shim so findStarvedCoverage can reuse
// parseStateFileStepRange without threading the Aggregator step size
// through every helper. Pre-v4.0 names carry step indices directly;
// v4.0+ names carry raw txNums but the aggregator step size is the
// authoritative divisor. Callers of findStarvedCoverage today only
// pass v2.x/v3.x names — the pre-v4 path — where the divisor is unused.
func stepSizeFromName(name string) uint64 {
	// parseStateFileStepRange short-circuits on Version.Cmp < TxNumNamingPivot
	// and returns From/To directly; the stepSize argument is only consulted
	// on the v4+ branch. Return 1 as a safe non-zero sentinel to avoid a
	// false "no ok" return there — findStarvedCoverage's caller ignores
	// the v4+ items today because they don't appear in walk-history sets.
	return 1
}

// neededPreverifiedHistoryForWalk returns preverified items that
// (a) live under history/, idx/, or accessor/ AND belong to a
// compute-walked domain (accounts/storage/code), and (b) have a step
// range overlapping (baselineStep, walkEndStep]. Extracted so unit
// tests can drive it with a synthetic PreverifiedItems slice without a
// full Provider.
func neededPreverifiedHistoryForWalk(items snapcfg.PreverifiedItems, baselineStep, walkEndStep, stepSize uint64) []snapcfg.PreverifiedItem {
	if baselineStep >= walkEndStep {
		return nil
	}
	out := make([]snapcfg.PreverifiedItem, 0, 16)
	for _, item := range items {
		if !isHistoryOrIdxOrAccessor(item.Name) {
			continue
		}
		if !isWalkDomain(item.Name) {
			continue
		}
		fromStep, toStep, ok := parseStateFileStepRange(item.Name, stepSize)
		if !ok {
			continue
		}
		if fromStep >= toStep {
			continue
		}
		// Walk steps are [baselineStep, walkEndStep); a file [fromStep, toStep)
		// intersects that iff toStep > baselineStep AND fromStep < walkEndStep.
		if toStep <= baselineStep {
			continue
		}
		if fromStep >= walkEndStep {
			continue
		}
		out = append(out, item)
	}
	return out
}

// filterMissingOnDisk returns the subset of `needed` whose destination
// path under snapDir does not yet exist, plus the parallel list of
// absolute destination paths and snap-dir-relative names (both used by
// discardDownloadedHistory — the paths for FS unlink, the names for
// downloader.Delete so the torrent client drops the torrent from its
// internal state; without the Delete step the next mode-B ensure call
// sees the torrent as "have complete" from the prior download and
// returns immediately even though the actual files were unlinked).
func filterMissingOnDisk(needed []snapcfg.PreverifiedItem, snapDir string) ([]dbservices.DownloadRequest, []string, []string) {
	missing := make([]dbservices.DownloadRequest, 0, len(needed))
	paths := make([]string, 0, len(needed))
	names := make([]string, 0, len(needed))
	for _, item := range needed {
		absPath := filepath.Join(snapDir, item.Name)
		if _, err := os.Stat(absPath); err == nil {
			continue
		}
		missing = append(missing, dbservices.DownloadRequest{Path: item.Name, TorrentHash: item.Hash})
		paths = append(paths, absPath)
		names = append(names, item.Name)
	}
	return missing, paths, names
}

// walkFileExts are the files the compute walk reads: history values, the
// inverted index, and the accessors of both. Domain values (.kv, .bt, .kvi,
// .kvei) are not walked.
var walkFileExts = map[string]struct{}{"v": {}, "ef": {}, "efi": {}, "vi": {}}

// isHistoryOrIdxOrAccessor reports whether name is a file the compute walk
// reads. The subdirectory is the local layout rather than part of the name, so
// the registry carries "history/<file>" while a peer advertises the bare
// "<file>" for the same thing: deciding on the extension admits both, and
// deciding on the prefix silently admits only the registry.
func isHistoryOrIdxOrAccessor(name string) bool {
	_, ext, ok := strings.CutLast(filepath.Base(name), ".")
	if !ok {
		return false
	}
	_, walked := walkFileExts[ext]
	return walked
}

// isWalkDomain reports whether the state file's domain is one of walkDomains.
// Names shape: "<subdir>/vX.Y-<domain>.<from>-<to>.<ext>".
func isWalkDomain(name string) bool {
	base := filepath.Base(name)
	_, after, ok0 := strings.Cut(base, "-")
	if !ok0 {
		return false
	}
	afterVersion := after
	dot := strings.IndexByte(afterVersion, '.')
	if dot <= 0 {
		return false
	}
	_, ok := walkDomains[afterVersion[:dot]]
	return ok
}

// parseStateFileStepRange returns the file's [fromStep, toStep) step range.
// State files' From/To in the parsed FileInfo are step indices for legacy
// (pre-v4.0) naming and raw txNums for v4.0+; this helper converts either
// to steps using stepSize when needed.
func parseStateFileStepRange(name string, stepSize uint64) (fromStep, toStep uint64, ok bool) {
	base := filepath.Base(name)
	info, _, parsed := snaptype.ParseFileName("", base)
	if !parsed || info.From >= info.To {
		return 0, 0, false
	}
	if info.Version.Cmp(version.TxNumNamingPivot) < 0 {
		return info.From, info.To, true
	}
	if stepSize == 0 {
		return 0, 0, false
	}
	return info.From / stepSize, info.To / stepSize, true
}
