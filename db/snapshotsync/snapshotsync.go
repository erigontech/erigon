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

package snapshotsync

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/downloader/downloadergrpc"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/prune"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/snaptype2"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/node/gointerfaces/downloaderproto"
	"github.com/erigontech/erigon/node/gointerfaces/grpcutil"
)

type CaplinMode int

const (

	// CaplinModeNone - no caplin mode
	NoCaplin   CaplinMode = 1
	OnlyCaplin CaplinMode = 2
	AlsoCaplin CaplinMode = 3
)

func BuildDownloadRequest(
	downloadRequest []dbservices.DownloadRequest,
	logTarget string,
) *downloaderproto.DownloadRequest {
	req := &downloaderproto.DownloadRequest{
		Items:     make([]*downloaderproto.DownloadItem, 0, len(snaptype2.BlockSnapshotTypes)),
		LogTarget: logTarget,
	}
	for _, r := range downloadRequest {
		req.Items = append(req.Items, &downloaderproto.DownloadItem{
			TorrentHash: downloadergrpc.String2Proto(r.TorrentHash),
			Path:        r.Path,
		})
	}
	return req
}

// RequestSnapshotsDownload - builds the snapshots download request and downloads them
func RequestSnapshotsDownload(
	ctx context.Context,
	downloadRequest []dbservices.DownloadRequest,
	downloaderClient dbservices.DownloaderClient,
	logTarget string,
) error {
	// start seed large .seg of large size
	req := BuildDownloadRequest(downloadRequest, logTarget)
	if err := downloaderClient.Download(ctx, req); err != nil {
		return err
	}
	return nil
}

func adjustBlockPrune(epoch bool, blocks, minBlocksToDownload uint64) uint64 {
	mergeLimit := uint64(snaptype.Erigon2MergeLimit)
	if epoch {
		mergeLimit = snaptype.EpochMergeLimit
	}
	if minBlocksToDownload < mergeLimit {
		minBlocksToDownload = mergeLimit
	}
	if blocks > minBlocksToDownload {
		blocks = minBlocksToDownload
	}
	return blocks - blocks%mergeLimit
}

func isStateSnapshot(name string) bool {
	return isStateHistory(name) || strings.HasPrefix(name, "domain")
}
func isStateHistory(name string) bool {
	return strings.HasPrefix(name, "idx") || strings.HasPrefix(name, "history") || strings.HasPrefix(name, "accessor")
}
func canSnapshotBePruned(name string) bool {
	return isStateHistory(name) || strings.Contains(name, "transactions")
}

// buildBlackListForPruning returns preverified snapshot names to skip at
// download time: state history past the History window; commitment and rcache
// history past their own windows (independent of History); tx segments past the
// Blocks window, or pre-merge under chain history-expiry. Bodies, headers and
// domain files are never blacklisted.
func buildBlackListForPruning(
	pruneMode prune.Mode,
	cc *chain.Config,
	historyStepPrune, minCommitmentHistoryStep, minReceiptsStep kv.Step, minBlockToDownload, blockPrune uint64,
	preverified snapcfg.Preverified,
) (map[string]struct{}, error) {

	blackList := make(map[string]struct{})

	historyEnabled := pruneMode.History.Enabled()
	blocksEnabled := pruneMode.Blocks.Enabled()
	commitmentHistoryEnabled := minCommitmentHistoryStep > 0
	receiptsEnabled := minReceiptsStep > 0
	applyChainHistoryExpiry := pruneMode.Blocks == prune.KeepPostMergeBlocksPruneMode && cc != nil && cc.MergeHeight != nil

	if !historyEnabled && !blocksEnabled && !commitmentHistoryEnabled && !receiptsEnabled && !applyChainHistoryExpiry {
		return blackList, nil
	}

	if blocksEnabled {
		blockPrune = adjustBlockPrune(snaptype2.RegimeFor(cc), blockPrune, minBlockToDownload)
	}

	for _, p := range preverified.Items {
		name := p.Name
		// Don't prune unprunable files
		if !canSnapshotBePruned(name) {
			continue
		}
		if isStateSnapshot(name) {
			// parse "from" (0) and "to" (64) from the name
			// parse the snapshot "kind". e.g kind of 'idx/v1.0-accounts.0-64.ef' is "idx/v1.0-accounts"
			res, _, ok := snaptype.ParseFileName("", name)
			if !ok {
				return blackList, errors.New("invalid state snapshot name")
			}
			// rcache history: pruned by its own receipts window, not History.
			if isStateHistory(name) && strings.Contains(name, kv.RCacheDomain.String()) {
				if receiptsEnabled && minReceiptsStep >= kv.Step(res.To) {
					blackList[name] = struct{}{}
				}
				continue
			}
			// commitment history: pruned by its own window, not History.
			if commitmentHistoryEnabled && isStateHistory(name) && strings.Contains(name, kv.CommitmentDomain.String()) && minCommitmentHistoryStep >= kv.Step(res.To) {
				blackList[name] = struct{}{}
				continue
			}
			if !historyEnabled {
				continue
			}
			if historyStepPrune < kv.Step(res.To) {
				continue
			}
			blackList[name] = struct{}{}
			continue
		}
		// Block segment (transactions only — canSnapshotBePruned filters bodies/headers/domains).
		// e.g 'v1.0-000000-000100-transactions.seg'
		// parse "from" (000000) and "to" (000100) from the name. 100 is 100'000 blocks
		res, _, ok := snaptype.ParseFileName("", name)
		if !ok {
			continue
		}
		switch {
		case blocksEnabled:
			if blockPrune >= res.To {
				blackList[name] = struct{}{}
			}
		case applyChainHistoryExpiry:
			if cc.IsPreMerge(res.To - 1) {
				blackList[name] = struct{}{}
			}
		}
	}

	return blackList, nil
}

type blockReader interface {
	Snapshots() dbservices.BlockSnapshots
	IterateFrozenBodies(tx kv.Getter, _ func(blockNum uint64, baseTxNum uint64, txCount uint64) error) error
	FreezingCfg() ethconfig.BlocksFreezing
	AllTypes() []snaptype.Type
	TxnumReader() rawdbv3.TxNumsReader
}

func stepAtTxNum(txNum, stepSize uint64) kv.Step {
	if txNum < stepSize-1 {
		return 0
	}
	return kv.Step((txNum - (stepSize - 1)) / stepSize)
}

func getMinimumBlocksToDownload(
	ctx context.Context,
	blockReader blockReader,
	tx kv.Getter,
	maxStateStep, stepSize uint64,
	stateHistoryPruneTo, commitmentHistoryPruneTo, receiptsHistoryPruneTo uint64,
) (minBlockToDownload uint64, minHistoryStep, minCommitmentHistoryStep, minReceiptsStep kv.Step, err error) {
	started := time.Now()
	var iterations int64
	defer func() {
		log.Debug("getMinimumBlocksToDownload finished",
			"timeTaken", time.Since(started),
			"iterations", iterations,
			"err", err)
	}()
	frozenBlocks := blockReader.Snapshots().SegmentsMax()
	minToDownload := uint64(math.MaxUint64)
	minHistoryStep = kv.Step(math.MaxUint32)
	minCommitmentHistoryStep = kv.Step(math.MaxUint32)
	minReceiptsStep = kv.Step(math.MaxUint32)
	stateTxNum := maxStateStep * stepSize
	if err := blockReader.IterateFrozenBodies(tx, func(blockNum, baseTxNum, txAmount uint64) error {
		if iterations%1e6 == 0 {
			if ctx.Err() != nil {
				return context.Cause(ctx)
			}
		}
		iterations++
		if blockNum == stateHistoryPruneTo {
			minHistoryStep = stepAtTxNum(baseTxNum, stepSize)
		}
		if blockNum == commitmentHistoryPruneTo {
			minCommitmentHistoryStep = stepAtTxNum(baseTxNum, stepSize)
		}
		if blockNum == receiptsHistoryPruneTo {
			minReceiptsStep = stepAtTxNum(baseTxNum, stepSize)
		}
		if stateTxNum <= baseTxNum { // only consider the block if it
			return nil
		}
		newMinToDownload := uint64(0)
		if frozenBlocks > blockNum {
			newMinToDownload = frozenBlocks - blockNum
		}
		if newMinToDownload < minToDownload {
			minToDownload = newMinToDownload
		}
		return nil
	}); err != nil {
		return 0, 0, 0, 0, err
	}

	// A prune-to boundary below the first frozen body is never hit above, leaving
	// its step at the MaxUint32 sentinel. Resolve it to 0 (disable the filter,
	// keep everything) so an unfound cutoff can't blacklist every matching file.
	minHistoryStep = clearUnsetStep(minHistoryStep)
	minCommitmentHistoryStep = clearUnsetStep(minCommitmentHistoryStep)
	minReceiptsStep = clearUnsetStep(minReceiptsStep)

	return frozenBlocks - minToDownload, minHistoryStep, minCommitmentHistoryStep, minReceiptsStep, nil
}

func clearUnsetStep(s kv.Step) kv.Step {
	if s == kv.Step(math.MaxUint32) {
		return 0
	}
	return s
}

func getMaxStepRangeInSnapshots(preverified snapcfg.Preverified) (uint64, error) {
	maxTo := uint64(0)
	for _, p := range preverified.Items {
		// take the "to" from "domain" snapshot
		if !strings.HasPrefix(p.Name, "domain") {
			continue
		}
		info, _, ok := snaptype.ParseFileName("", p.Name)
		if !ok {
			return 0, fmt.Errorf("invalid domain snapshot filename: %s", p.Name)
		}
		if info.To > maxTo {
			maxTo = info.To
		}
	}
	return maxTo, nil
}

func computeBlocksToPrune(blockReader blockReader, p prune.Mode) (blocksToPrune uint64, historyToPrune uint64) {
	frozenBlocks := blockReader.Snapshots().SegmentsMax()
	return p.Blocks.PruneTo(frozenBlocks), p.History.PruneTo(frozenBlocks)
}

// downloadFilteringApplies reports whether buildBlackListForPruning would
// produce any blacklist entries for pruneMode + chain. Mirrors the function's
// own early-return predicate so the (slow) getMinimumBlocksToDownload call
// is skipped for modes where no filtering happens. Notably, an
// operator-supplied hybrid like
//
//	--prune.mode=archive --prune.distance.blocks=18446744073709551615
//
// produces {Blocks: KeepPostMergeBlocksPruneMode, History: KeepPostMergeBlocksPruneMode}
// — neither field's Enabled() is true, but the operator opted into
// chain-history-expiry for blocks. The KeepPostMergeBlocksPruneMode + MergeHeight
// branch covers that.
func downloadFilteringApplies(pruneMode prune.Mode, cc *chain.Config) bool {
	if pruneMode.History.Enabled() || pruneMode.Blocks.Enabled() || pruneMode.CommitmentHistoryAmount().Enabled() || pruneMode.ReceiptsAmount().Enabled() {
		return true
	}
	return pruneMode.Blocks == prune.KeepPostMergeBlocksPruneMode && cc != nil && cc.MergeHeight != nil
}

// blocksRetentionCutoff returns the block height below which block-data
// segments (transactions and receipt-related state) are considered expired
// under pruneMode:
//   - finite Distance (full/minimal): head - distance, the EIP-8252-style
//     window.
//   - KeepPostMergeBlocksPruneMode with a chain MergeHeight: the merge height
//     (chain history-expiry policy — pre-merge data is expired).
//   - Otherwise (KeepAllBlocksPruneMode, or KeepPostMergeBlocksPruneMode without a
//     merge height): 0, meaning "nothing is expired".
//
// Both the transaction-segment blacklist and the receipts-segment filter use
// this to pick their cutoff in a consistent way.
func blocksRetentionCutoff(pruneMode prune.Mode, cc *chain.Config, head uint64) uint64 {
	switch pruneMode.Blocks {
	case prune.KeepAllBlocksPruneMode:
		return 0
	case prune.KeepPostMergeBlocksPruneMode:
		if cc != nil && cc.MergeHeight != nil {
			return *cc.MergeHeight
		}
		return 0
	default:
		return pruneMode.Blocks.PruneTo(head)
	}
}

func historyRetentionCutoff(pruneMode prune.Mode, head uint64) uint64 {
	if pruneMode.History == nil || !pruneMode.History.Enabled() {
		return 0
	}
	return pruneMode.History.PruneTo(head)
}

// receiptsSegmentRetentionCutoff picks the download cutoff for a receipt-related
// segment, matching what historyRetireCutoffs later retires it by: rcache
// history follows state history, and so do the log indexes, which are plain
// inverted indexes and take RetireCutoffs.Default. Downloading them on the
// block window instead would fetch a keep-all node's full history only to
// delete everything outside the state-history window.
func receiptsSegmentRetentionCutoff(pruneMode prune.Mode, cc *chain.Config, head uint64, name string) uint64 {
	isLogIndex := strings.Contains(name, kv.LogAddrIdx.String()) ||
		strings.Contains(name, kv.LogTopicIdx.String())
	isRcacheHistory := pruneMode.ReceiptsFollowHistory() && strings.Contains(name, kv.RCacheDomain.String())
	if isLogIndex || isRcacheHistory {
		return historyRetentionCutoff(pruneMode, head)
	}
	return blocksRetentionCutoff(pruneMode, cc, head)
}

// isReceiptsSegmentPruned reports whether a receipt-related segment predates
// pruneHeight (0 = keep everything) and should be skipped at download time.
func isReceiptsSegmentPruned(ctx context.Context, tx kv.RwTx, txNumsReader rawdbv3.TxNumsReader, p snapcfg.PreverifiedItem, stepSize, pruneHeight uint64) bool {
	if strings.Contains(p.Name, "domain") {
		return false // domain snapshots are never pruned
	}
	if pruneHeight == 0 {
		return false
	}
	s, _, ok := snaptype.ParseFileName("", p.Name)
	if !ok {
		return false
	}
	minTxNum, err := txNumsReader.Min(ctx, tx, pruneHeight)
	if err != nil {
		log.Crit("Failed to get minimum transaction number", "err", err)
		return false
	}
	minStep := minTxNum / stepSize
	return s.To <= minStep // files storing data [from, to)
}

// unblackListFilesBySubstring - removes files from the blacklist that match any of the provided substrings.
func unblackListFilesBySubstring(blackList map[string]struct{}, strs ...string) {
	for _, str := range strs {
		for k := range blackList {
			if strings.Contains(k, str) {
				delete(blackList, k)
			}
		}
	}
}

// SyncSnapshots - Check snapshot states, determine what needs to be requested from the downloader
// then wait for downloads to complete.
//
// snapDir is the absolute path of the snapshot directory. Used by the
// local-preverified branch to reconcile preverified.toml against
// actual on-disk files — see [ReconcilePreverifiedAgainstDisk]. Empty
// string disables the reconciliation (the legacy behaviour: trust the
// manifest verbatim).
func SyncSnapshots(
	ctx context.Context,
	logPrefix, task string,
	headerchain, blobs, caplinState bool,
	prune prune.Mode,
	caplin CaplinMode,
	tx kv.RwTx,
	blockReader blockReader,
	cc *chain.Config,
	snapshotDownloader dbservices.DownloaderClient,
	syncCfg ethconfig.Sync,
	stepSize uint64,
	snapDir string,
) error {
	if blockReader.FreezingCfg().NoDownloader || snapshotDownloader == nil {
		return nil
	}
	snapCfg := snapcfg.KnownCfgOrDevnet(cc.ChainName)
	// Skip getMinimumBlocksToDownload if we can because it's slow.
	if snapCfg.Local {
		// Local-preverified: preverified.toml is the authoritative
		// list of files for this datadir. Don't re-pull a fresh
		// manifest from webseeds; that's what "local" means. But DO
		// cross-check the advertised list against actual on-disk files
		// — a silently-failed download leaves the manifest claiming a
		// file that's not there, and downstream consumers
		// (DeriveManifestTips → Caplin's canonical-block-tip) treat
		// the advertisement as ground truth and walk past the gap.
		//
		// Reconciliation queues a re-download for any preverified
		// entry missing from disk. The downloader's existing retry
		// loop drives them to completion.
		//
		// snapDir == "" disables reconciliation — used by call sites
		// that haven't yet plumbed dirs.Snap through (test paths,
		// degenerate configs).
		if !headerchain {
			log.Info(fmt.Sprintf("[%s] Skipping SyncSnapshots, local preverified. Use snapshots reset to resync", logPrefix))
			if snapDir != "" {
				// Apply the prune-mode filter so we don't re-request
				// files that this node legitimately doesn't need
				// (state-history under minimal mode, pre-merge
				// transactions, etc). Same filter the
				// bootstrap-from-preverified path uses, kept in lockstep.
				items := FilterPreverifiedByPruneMode(snapCfg.Preverified.Items, cc, prune)
				// Apply the local-tip gate: drop entries that extend
				// past our locally-processed tip. Without this gate,
				// post-mode-B-sweep we re-request files we just
				// swept (because preverified still advertises them
				// after a peer-driven SetToml merge). Re-downloading
				// recreates overlapping-file state that the maximality
				// invariant prohibits. The gate is a pass-through at
				// cold-start (localTip = 0). See
				// db/downloader/chaintoml_consumer.go's
				// filterDiscoveredByLocalTip for the symmetric filter
				// on the discovery-merge path.
				localTip := blockReader.Snapshots().SegmentsMax()
				items = filterPreverifiedByLocalTip(items, localTip)
				if missing := ReconcilePreverifiedAgainstDisk(items, snapDir); len(missing) > 0 {
					log.Info(fmt.Sprintf("[%s] local preverified: %d advertised file(s) missing from disk; requesting download", logPrefix, len(missing)),
						"first", missing[0].Name)
					reqs := make([]dbservices.DownloadRequest, 0, len(missing))
					for _, m := range missing {
						reqs = append(reqs, dbservices.DownloadRequest{Path: m.Name, TorrentHash: m.Hash})
					}
					if err := RequestSnapshotsDownload(ctx, reqs, snapshotDownloader, "reconcile-missing"); err != nil {
						log.Warn(fmt.Sprintf("[%s] reconcile-missing download failed (will retry on next launch)", logPrefix), "err", err)
					}
				}
			}
		}
	} else {
		toBlock := syncCfg.SnapshotDownloadToBlock // exclusive [0, toBlock)
		toStep := kv.Step(math.MaxUint64)          // exclusive [0, toStep)
		if !headerchain && toBlock > 0 {
			toTxNum, err := blockReader.TxnumReader().Min(ctx, tx, syncCfg.SnapshotDownloadToBlock)
			if err != nil {
				return err
			}
			toStep = kv.Step(toTxNum / stepSize)
			log.Debug(fmt.Sprintf("[%s] filtering", logPrefix), "toBlock", toBlock, "toStep", toStep, "toTxNum", toTxNum)
			// we downloaded extra seg files during the header chain download (the ones containing the toBlock)
			// so that we can correctly calculate toTxNum above (now we should delete these)
			if err := blockReader.Snapshots().RetireFilesAbove(toBlock, func(files []string) error {
				return snapshotDownloader.Delete(ctx, files)
			}); err != nil {
				return err
			}
			// re-open headers and bodies with alignMin=false after deletes,
			// otherwise no headers/bodies will be visible since transactions are not downloaded yet
			err = blockReader.Snapshots().OpenSegments([]snaptype.Type{snaptype2.Headers, snaptype2.Bodies}, false)
			if err != nil {
				return fmt.Errorf("error opening segments after to block filter deletion: %w", err)
			}
			// RetireFilesAbove + OpenSegments changed the on-disk file set; refresh the
			// tx's pinned view so getMinimumBlocksToDownload below reads the new set.
			tx.(kv.CanReopenUnderlyingFilesTx).ForceReopenUnderlyingFilesTx()
		}

		txNumsReader := blockReader.TxnumReader()

		// This clause belongs in another function. We can take a long time here to determine what
		// requests to send to the Downloader. Need to communicate that.
		log.Info(fmt.Sprintf("[%s] Preparing snapshots request for %s", logPrefix, task))

		frozenBlocks := blockReader.Snapshots().SegmentsMax()
		//Corner cases:
		// - Erigon generated file X with hash H1. User upgraded Erigon. New version has preverified file X with hash H2. Must ignore H2 (don't send to Downloader)
		// - Erigon "download once": means restart/upgrade/downgrade must not download files (and will be fast)
		// - After "download once" - Erigon will produce and seed new files

		// send all hashes to the Downloader service
		preverifiedBlockSnapshots := snapCfg.Preverified
		if err := checkManifestRegime(preverifiedBlockSnapshots.Items, snaptype2.RegimeFor(cc), requiredBlockTypes(headerchain, caplin)); err != nil {
			return fmt.Errorf("[%s] %w", logPrefix, err)
		}
		// Drop entries subsumed by a wider local file (and entries whose
		// own file is already on disk). Without this, a peer-driven
		// SetToml(local=false) drops us into this branch and OtterSync's
		// header-chain fallback re-requests narrow files whose data is
		// already covered by a broader local file — retire's next merge
		// then feeds the union set into recsplit, producing duplicate
		// tx-hash keys and a runaway retry loop.
		items := FilterPreverifiedBySubsumingLocal(preverifiedBlockSnapshots.Items, snapDir)
		// Symmetric to the snapCfg.Local branch above: drop preverified
		// block entries whose upper bound extends past our locally-
		// processed tip. Post mode-B unwind the trimmed pre-unwind wide
		// files still live in the preverified list, and if a peer
		// chain.toml merge flipped snapCfg.Local to false we land here
		// on the next reconcile — without this filter the download would
		// re-materialise every file unwind just swept, they'd enter the
		// aggregator visible set, FrozenBlocks() would jump past the EL
		// head, and InsertBlocks would silently skip every Caplin-fed
		// recovery block.
		items = filterPreverifiedByLocalTip(items, blockReader.Snapshots().SegmentsMax())
		downloadRequest := make([]dbservices.DownloadRequest, 0, len(items))

		blockPrune, historyPrune := computeBlocksToPrune(blockReader, prune)
		blackListForPruning := make(map[string]struct{})
		wantToPrune := downloadFilteringApplies(prune, cc)
		if !headerchain && wantToPrune {
			maxStateStep, err := getMaxStepRangeInSnapshots(preverifiedBlockSnapshots)
			if err != nil {
				return err
			}
			commitmentHistoryPrune := prune.CommitmentHistoryAmount().PruneTo(frozenBlocks)
			receiptsPrune := prune.ReceiptsAmount().PruneTo(frozenBlocks)
			minBlockToDownload, minHistoryStep, minCommitmentHistoryStep, minReceiptsStep, err := getMinimumBlocksToDownload(
				ctx, blockReader, tx, maxStateStep, stepSize, historyPrune, commitmentHistoryPrune, receiptsPrune)
			if err != nil {
				return err
			}
			// Commitment-history filtering is opt-in; a zero step disables it in
			// buildBlackListForPruning, so clear it when the window is unbounded.
			if !prune.CommitmentHistoryAmount().Enabled() {
				minCommitmentHistoryStep = 0
			} else if minCommitmentHistoryStep > 0 {
				log.Info(fmt.Sprintf("[%s] Filtering old commitment-history segments", logPrefix),
					"pruneToBlock", commitmentHistoryPrune,
					"minStep", minCommitmentHistoryStep)
			}
			// Receipts filtering is opt-in (requires --prune.include-receipts); a zero
			// step disables it in buildBlackListForPruning.
			if !prune.ReceiptsAmount().Enabled() {
				minReceiptsStep = 0
			} else if minReceiptsStep > 0 {
				log.Info(fmt.Sprintf("[%s] Filtering old receipt-cache segments", logPrefix),
					"pruneToBlock", receiptsPrune,
					"minStep", minReceiptsStep)
			}

			blackListForPruning, err = buildBlackListForPruning(prune, cc, minHistoryStep, minCommitmentHistoryStep, minReceiptsStep, minBlockToDownload, blockPrune, preverifiedBlockSnapshots)
			if err != nil {
				return err
			}
		}

		// If we want to get all receipts, we also need to unblack list log indexes (otherwise eth_getLogs won't work).
		if syncCfg.PersistReceiptsCacheV2 {
			unblackListFilesBySubstring(blackListForPruning, kv.LogAddrIdx.String(), kv.LogTopicIdx.String())
		}

		// build all download requests
		for _, p := range items {
			if caplin == NoCaplin && (strings.Contains(p.Name, "beaconblocks") || strings.Contains(p.Name, "blobsidecars") || strings.Contains(p.Name, "caplin")) {
				continue
			}
			if caplin == OnlyCaplin && !strings.Contains(p.Name, "beaconblocks") && !strings.Contains(p.Name, "blobsidecars") && !strings.Contains(p.Name, "caplin") {
				continue
			}

			if isStateSnapshot(p.Name) && blockReader.FreezingCfg().DisableDownloadE3 {
				continue
			}
			if !blobs && strings.Contains(p.Name, snaptype.BlobSidecars.Name()) {
				continue
			}
			if !caplinState && strings.Contains(p.Name, "caplin/") {
				continue
			}
			if headerchain &&
				!(strings.Contains(p.Name, "headers") || strings.Contains(p.Name, "bodies") || p.Name == "salt-blocks.txt" || p.Name == "erigondb.toml") {
				continue
			}
			if !syncCfg.KeepExecutionProofs && isStateHistory(p.Name) && strings.Contains(p.Name, kv.CommitmentDomain.String()) {
				continue
			}

			if !syncCfg.PersistReceiptsCacheV2 && isStateSnapshot(p.Name) && strings.Contains(p.Name, kv.RCacheDomain.String()) {
				continue
			}

			// rcache reaches this filter only in the follow-history default;
			// explicit receipts windows are handled by the blacklist above.
			isLogIndexSegment := strings.Contains(p.Name, kv.LogAddrIdx.String()) ||
				strings.Contains(p.Name, kv.LogTopicIdx.String())
			isRcacheHistorySegment := prune.ReceiptsFollowHistory() && strings.Contains(p.Name, kv.RCacheDomain.String())
			if isLogIndexSegment || isRcacheHistorySegment {
				cutoff := receiptsSegmentRetentionCutoff(prune, cc, frozenBlocks, p.Name)
				if isReceiptsSegmentPruned(ctx, tx, txNumsReader, p, stepSize, cutoff) {
					log.Debug(fmt.Sprintf("[%s] skipping expired receipt-related segment", logPrefix),
						"name", p.Name, "cutoffBlock", cutoff, "rcacheHistory", isRcacheHistorySegment)
					continue
				}
			}

			if _, ok := blackListForPruning[p.Name]; ok {
				continue
			}

			if filterToBlock(p.Name, toBlock, toStep, headerchain) {
				continue
			}

			if snaptype.EpochRegimeMismatch(p.Name, snaptype2.RegimeFor(cc)) {
				continue
			}

			downloadRequest = append(downloadRequest, dbservices.DownloadRequest{
				Path:        p.Name,
				TorrentHash: p.Hash,
			})
		}

		// Only add the preverified hashes until the initial sync completed for the first time.

		log.Info(fmt.Sprintf("[%s] Requesting %s from downloader", logPrefix, task))
		for {
			err := RequestSnapshotsDownload(ctx, downloadRequest, snapshotDownloader, task)
			if err == nil {
				break
			}
			if ctx.Err() != nil {
				return err
			}
			if !grpcutil.IsRetryLater(err) {
				return err
			}
			log.Error(fmt.Sprintf("[%s] error requesting snapshots download from downloader", logPrefix), "err", err)
			select {
			case <-ctx.Done():
				return context.Cause(ctx)
			case <-time.After(10 * time.Second):
			}
		}
		log.Info(fmt.Sprintf("[%s] Downloader completed %s", logPrefix, task))
	}

	return nil
}

// ErrNoBlockSegmentsInRegime means the snapshot manifest lists a block type only in the other segment
// layout, so a download would fetch none of it.
var ErrNoBlockSegmentsInRegime = errors.New("snapshot manifest has no block segments in this chain's layout")

// requiredBlockTypes are the block types a download cannot go without: headers and bodies for the
// header chain, and transactions too for a full sync. A Caplin-only download needs none.
func requiredBlockTypes(headerchain bool, caplin CaplinMode) []snaptype.Type {
	if caplin == OnlyCaplin {
		return nil
	}
	if headerchain {
		return []snaptype.Type{snaptype2.Headers, snaptype2.Bodies}
	}
	return []snaptype.Type{snaptype2.Headers, snaptype2.Bodies, snaptype2.Transactions}
}

// checkManifestRegime fails when the manifest lists a required block type, but none of it in the
// chain's segment layout. Requesting nothing would leave the node without block files, and the
// manifest would then be pinned in preverified.toml.
func checkManifestRegime(items snapcfg.PreverifiedItems, epoch bool, required []snaptype.Type) error {
	for _, t := range required {
		var listed, usable bool
		for _, p := range items {
			fi, _, ok := snaptype.ParseFileName("", p.Name)
			if !ok || fi.Type == nil || fi.Type.Enum() != t.Enum() || fi.Ext != ".seg" {
				continue
			}
			listed = true
			if fi.Epoch == epoch {
				usable = true
				break
			}
		}
		if listed && !usable {
			layout := "decimal"
			if epoch {
				layout = "epoch"
			}
			return fmt.Errorf("%w: %s segments are listed only in the other layout, and this chain uses the %s layout; "+
				"this build cannot sync from the manifest until it lists %s segments", ErrNoBlockSegmentsInRegime, t.Name(), layout, layout)
		}
	}
	return nil
}

// BlockFileRetainedUnderCap reports whether a block-segment file ending at
// `to` survives a download capped at toBlock; toBlock == 0 means no cap.
// Callers deriving a block target must use this same rule, so the target and
// the downloaded byte total describe the same file set.
func BlockFileRetainedUnderCap(to, toBlock uint64) bool {
	return toBlock == 0 || to <= toBlock
}

func filterToBlock(name string, toBlock uint64, toStep kv.Step, headerchain bool) bool {
	if toBlock == 0 {
		return false // toBlock filtering is not enabled
	}
	fileInfo, stateFile, ok := snaptype.ParseFileName("", name)
	if !ok {
		return true
	}
	if strings.HasPrefix(name, "salt") {
		return false // not applicable
	}
	if strings.HasPrefix(name, "caplin/") {
		return false // not applicable, caplin files are slot-based
	}
	if stateFile {
		return kv.Step(fileInfo.To) > toStep
	}
	if headerchain {
		// if we are downloading the header chain, we want to download the seg file which contains our toBlock
		// so that we can correctly calculate its maxTxNum from the body segment files (we will later on delete this file)
		return fileInfo.From > toBlock
	}
	return !BlockFileRetainedUnderCap(fileInfo.To, toBlock)
}
