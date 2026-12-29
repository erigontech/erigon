package stages

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	network "github.com/erigontech/erigon/cl/phase1/network"
	"github.com/erigontech/erigon/cl/sentinel/httpreqresp"
	"github.com/erigontech/erigon/cl/sentinel/peers"
	"github.com/erigontech/erigon/cl/transition/impl/eth2"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
)

const (
	maxGloasVerificationSweepPerCycle = 32
	maxGloasAncestorVisitsPerCycle    = 32
	maxGloasEnvelopeRecoveryPending   = 128
	maxPendingGloasPayloadsPerCycle   = 32
	gloasPayloadRetryBudget           = 2 * time.Second
	// Pause after a failed block request, e.g. a peer rate-limiting us. Same pacing as forward
	// sync (forwardRequestRetryInterval); retrying at once floods peers until the stage deadline.
	chainTipRequestRetryInterval = 300 * time.Millisecond
	chainTipNoPeersRetryInterval = 2 * time.Second
	chainTipPollInterval         = time.Second
	chainTipPresenceInterval     = 20 * time.Millisecond
	chainTipTimeout              = 25 * time.Second
)

func validPendingGloasPayload(p forkchoice.PendingELPayload) bool {
	return p.Block != nil && p.Block.Block != nil && p.Envelope != nil && p.Envelope.Message != nil && p.Envelope.Message.Payload != nil
}

func gloasEnvelopePayloadHash(envelope *cltypes.SignedExecutionPayloadEnvelope) (common.Hash, bool) {
	if envelope == nil || envelope.Message == nil || envelope.Message.Payload == nil {
		return common.Hash{}, false
	}
	return envelope.Message.Payload.BlockHash, true
}

func canValidateGloasPayloads(cfg *Cfg) bool {
	return cfg.executionClient != nil
}

var errUnexpectedProposerSignature = errors.New("block is not signed by its slot's proposer")

// childProposerSignature reads from the branch state s what the check of child needs and returns
// the check itself, which does not touch s. The check reports whether child is signed by the
// proposer that s expects; ok is false when s cannot tell.
func childProposerSignature(beaconCfg *clparams.BeaconChainConfig, s *state.CachingBeaconState, child *cltypes.SignedBeaconBlock) func() (ok bool, err error) {
	unknown := func() (bool, error) { return false, nil }
	if beaconCfg.GetCurrentStateVersion(child.Block.Slot/beaconCfg.SlotsPerEpoch) != s.Version() {
		return unknown
	}
	expected, found := s.ProposerIndexFromLookahead(child.Block.Slot)
	if !found {
		return unknown
	}
	if child.Block.ProposerIndex != expected {
		return func() (bool, error) { return true, errUnexpectedProposerSignature }
	}
	proposer, err := s.ValidatorForValidatorIndex(int(child.Block.ProposerIndex))
	if err != nil {
		return unknown
	}
	domain, err := s.GetDomain(beaconCfg.DomainBeaconProposer, state.GetEpochAtSlot(beaconCfg, child.Block.Slot))
	if err != nil {
		return unknown
	}
	pk := proposer.PublicKey()
	return func() (bool, error) {
		signingRoot, err := fork.ComputeSigningRoot(child.Block, domain)
		if err != nil {
			return false, nil
		}
		valid, err := bls.Verify(child.Signature[:], signingRoot[:], pk[:])
		if errors.Is(err, bls.ErrDeserializeSignature) || errors.Is(err, bls.ErrNotGroupSignature) || (err == nil && !valid) {
			return true, errUnexpectedProposerSignature
		}
		return err == nil, nil
	}
}

// uncheckedEnvelopeFetchBudget bounds a fetch that no checked child asked for.
func uncheckedEnvelopeFetchBudget(cfg *Cfg) time.Duration {
	return time.Duration(cfg.beaconCfg.SecondsPerSlot) * time.Second / 2
}

// checkChildProposerSignature checks child against the fork graph's current state at the first
// ancestor of child that is outside the batch.
func checkChildProposerSignature(cfg *Cfg, batchBlockByRoot map[common.Hash]*cltypes.SignedBeaconBlock, child *cltypes.SignedBeaconBlock) (ok bool, err error) {
	root := common.Hash(child.Block.ParentRoot)
	for range len(batchBlockByRoot) + 1 {
		parent, inBatch := batchBlockByRoot[root]
		if !inBatch {
			var check func() (bool, error)
			_ = cfg.forkChoice.ViewCurrentStateAtBlockRoot(root, func(s *state.CachingBeaconState) error {
				check = childProposerSignature(cfg.beaconCfg, s, child)
				return nil
			})
			if check == nil {
				return false, nil
			}
			return check()
		}
		root = common.Hash(parent.Block.ParentRoot)
	}
	return false, nil
}

// admitParentEnvelopeFetches splits roots into those with a child whose proposer signature passed
// (checked) and those with a child that could not be checked (unchecked). Roots whose children all
// fail the check are dropped, and the failing children are returned in invalid.
func admitParentEnvelopeFetches(cfg *Cfg, blocks []*cltypes.SignedBeaconBlock, roots [][32]byte, batchBlockByRoot map[common.Hash]*cltypes.SignedBeaconBlock) (checked, unchecked [][32]byte, invalid map[*cltypes.SignedBeaconBlock]error) {
	invalid = make(map[*cltypes.SignedBeaconBlock]error)
	for _, root := range roots {
		parent, ok := cfg.forkChoice.GetBlock(common.Hash(root))
		if !ok {
			parent = batchBlockByRoot[common.Hash(root)]
		}
		var passed, unknown bool
		for _, child := range blocks {
			if child == nil || child.Block == nil || child.Block.ParentRoot != root || !parentEnvelopeRequired(child, parent) {
				continue
			}
			ok, err := checkChildProposerSignature(cfg, batchBlockByRoot, child)
			switch {
			case !ok:
				unknown = true
			case err != nil:
				invalid[child] = err
			default:
				passed = true
			}
			if passed {
				break
			}
		}
		if passed {
			checked = append(checked, root)
		} else if unknown {
			unchecked = append(unchecked, root)
		}
	}
	return checked, unchecked, invalid
}

func rememberBlockAfterProcess(err error) bool {
	return !errors.Is(err, forkchoice.ErrParentEnvelopePending)
}

// waitForExecutionEngineToBeFinished checks if the execution engine is ready within a specified timeout.
// It periodically checks the readiness of the execution client and returns true if the client is ready before
// the timeout occurs. If the context is canceled or a timeout occurs, it returns false with the corresponding error.
func waitForExecutionEngineToBeFinished(ctx context.Context, cfg *Cfg) (ready bool, err error) {
	// If no execution client is set, then we can skip this step
	if cfg.executionClient == nil {
		return true, nil
	}

	// Setup the timers
	readyTimeout := time.NewTimer(10 * time.Second)
	readyInterval := time.NewTicker(50 * time.Millisecond)

	// Ensure the timers are stopped to release resources
	defer readyTimeout.Stop()
	defer readyInterval.Stop()

	// Loop to check the readiness status
	for {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		ready, err := cfg.executionClient.Ready(ctx)
		if err != nil {
			return false, err
		}
		if ready {
			return true, nil
		}
		select {
		case <-ctx.Done():
			// Context canceled or timed out
			return false, ctx.Err()
		case <-readyTimeout.C:
			// Timeout reached without the execution engine being ready
			return false, nil
		case <-readyInterval.C:
		}
	}
}

const (
	// maxChainTipRequestCount keeps a by-range request under the sentinel's bulk weight, so backfill cannot park it.
	maxChainTipRequestCount   = httpreqresp.MaxResponseChunks/2 - 1
	ancestorLookupWindow      = 64
	maxAncestorLookupRequests = 4
)

var (
	errAncestorsNotInWindow = errors.New("window does not link the orphan to a known block")
	errAncestorRequestLimit = errors.New("ancestor lookup request limit reached")
)

// fetchBlocksFromReqResp requests blocks for a slot range, retrying on error while the context is active.
// It returns the blocks with the responding peer's ID, or nil for an empty reply.
func fetchBlocksFromReqResp(ctx context.Context, cfg *Cfg, from uint64, count uint64) (*peers.PeeredObject[[]*cltypes.SignedBeaconBlock], error) {
	blocks, pid, err := cfg.rpc.SendBeaconBlocksByRangeReq(ctx, from, count)
	for err != nil {
		retryInterval := chainTipRequestRetryInterval
		if errors.Is(err, peers.ErrNoPeers) {
			retryInterval = chainTipNoPeersRetryInterval
		}
		log.Debug("[Caplin] block request failed, backing off before retrying", "from", from, "count", count, "retryIn", retryInterval, "err", err)
		select {
		case <-time.After(retryInterval):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		blocks, pid, err = cfg.rpc.SendBeaconBlocksByRangeReq(ctx, from, count)
	}

	// If no blocks are returned, return nil without error
	if len(blocks) == 0 {
		return nil, nil
	}

	// Return the blocks and the peer ID wrapped in a PeeredObject
	return &peers.PeeredObject[[]*cltypes.SignedBeaconBlock]{
		Data: blocks,
		Peer: pid,
	}, nil
}

// startFetchingBlocksMissedByGossipAfterSomeTime starts fetching blocks that might have been missed by gossip after a delay.
// It periodically fetches blocks from the highest seen block up to the current slot and sends the results or errors to the provided channels.
func startFetchingBlocksMissedByGossipAfterSomeTime(ctx context.Context, cfg *Cfg, targetSlot *uint64, delay time.Duration, respCh chan<- *peers.PeeredObject[[]*cltypes.SignedBeaconBlock], errCh chan error) {
	select {
	case <-time.After(delay):
	case <-ctx.Done():
		return
	}

	// Continuously fetch and process blocks
	for {
		// Calculate the range of blocks to fetch
		highestSeen := cfg.forkChoice.HighestSeen()
		var from uint64
		if highestSeen >= 2 {
			from = highestSeen - 2
		}
		from = max(from, cfg.chainTipResumeSlot.Load())
		currentSlot := cfg.ethClock.GetCurrentSlot()
		var count uint64
		if currentSlot >= from {
			count = min((currentSlot-from)+4, maxChainTipRequestCount)
		} else {
			count = 4
		}
		var next uint64
		if currentSlot >= from && currentSlot-from >= maxChainTipRequestCount {
			next = from + count
		}

		// Stop fetching if the highest seen block is greater than or equal to the target slot
		if targetSlot != nil && cfg.forkChoice.HighestSeen() >= *targetSlot {
			return
		}

		// Fetch blocks from the specified range
		blocks, err := fetchBlocksFromReqResp(ctx, cfg, from, count)
		if err != nil {
			select {
			case errCh <- err:
			case <-ctx.Done():
			}
			return
		}
		// Send fetched blocks to the response channel or handle context cancellation
		select {
		case respCh <- blocks:
			cfg.chainTipResumeSlot.Store(next)
		case <-ctx.Done():
			return
		}
		select {
		case <-time.After(chainTipPollInterval):
		case <-ctx.Done():
			return
		}
	}
}

type chainTipFetch struct {
	blocks chan *peers.PeeredObject[[]*cltypes.SignedBeaconBlock]
	errors chan error
	cancel context.CancelFunc
}

func startChainTipFetch(ctx context.Context, cfg *Cfg, args Args) *chainTipFetch {
	delay := time.Duration(cfg.beaconCfg.SecondsPerSlot) * time.Second / 2
	targetSlot := &args.targetSlot
	buffer := 1024
	if cfg.safeUpdatePending {
		// A retained fetch serves later passes. The stage checks each pass's target.
		targetSlot = nil
		delay = 0
		buffer = 0 // Keep at most one batch while the stage retries publication.
	}
	requestCtx, cancel := context.WithTimeout(ctx, chainTipTimeout)
	fetch := &chainTipFetch{
		blocks: make(chan *peers.PeeredObject[[]*cltypes.SignedBeaconBlock], buffer),
		errors: make(chan error),
		cancel: cancel,
	}
	go func() {
		defer close(fetch.blocks)
		defer cancel()
		startFetchingBlocksMissedByGossipAfterSomeTime(requestCtx, cfg, targetSlot, delay, fetch.blocks, fetch.errors)
	}()
	return fetch
}

// listenToIncomingBlocksUntilANewBlockIsReceived listens for incoming blocks until a new block with a slot greater than or equal to the target slot is received.
// It processes blocks, checks their validity, and publishes them. It also handles context cancellation and logs progress periodically.
func listenToIncomingBlocksUntilANewBlockIsReceived(importCtx, fetchCtx context.Context, logger log.Logger, cfg *Cfg, args Args, respCh <-chan *peers.PeeredObject[[]*cltypes.SignedBeaconBlock], errCh chan error) error {
	// Timer to log progress every 30 seconds
	logTicker := time.NewTicker(30 * time.Second)
	defer logTicker.Stop()

	presenceTicker := time.NewTicker(chainTipPresenceInterval)
	defer presenceTicker.Stop()

	// Map to keep track of seen block roots
	seenBlockRoots := make(map[common.Hash]struct{})
	// Why a block was not imported, so its children report the cause instead of a missing parent.
	rejected := make(map[common.Hash]error)
	// An index commit wakes the loop, which returns once the highest seen block is indexed.
	indicesChanged := cfg.emitter.BlockIndicesChanged()
	if highestSeenBlockIndexed(importCtx, cfg, args.targetSlot) {
		return nil
	}
MainLoop:
	for {
		if err := retryPendingBlockWrite(importCtx, cfg); err != nil {
			return err
		}
		select {
		case <-cfg.forkChoice.FastConfirmationChanged():
			if !cfg.safeUpdatePending {
				cfg.safeUpdatePending = true
				break MainLoop
			}
		case <-presenceTicker.C:
			// Check if the highest seen block is greater than or equal to the target slot
			if cfg.forkChoice.HighestSeen() >= args.targetSlot {
				break MainLoop
			}
		case <-indicesChanged:
			indicesChanged = cfg.emitter.BlockIndicesChanged()
			if highestSeenBlockIndexed(importCtx, cfg, args.targetSlot) {
				break MainLoop
			}
		case <-fetchCtx.Done():
			// Handle context cancellation
			return fetchCtx.Err()
		case err := <-errCh:
			// Handle errors received on the error channel
			return err
		case blocks, ok := <-respCh:
			if !ok {
				return fetchCtx.Err()
			}
			if blocks == nil {
				continue
			}
			if processChainTipBatch(importCtx, fetchCtx, cfg, args, withMissingAncestors(fetchCtx, cfg, blocks, rejected), seenBlockRoots, rejected) {
				break MainLoop
			}
		case <-logTicker.C:
			// Log progress periodically
			logger.Info("[Caplin] Progress", "progress", cfg.forkChoice.HighestSeen(), "from", args.seenSlot, "to", args.targetSlot)
		}
	}
	return nil
}

func highestSeenBlockIndexed(ctx context.Context, cfg *Cfg, targetSlot uint64) bool {
	if cfg.forkChoice.HighestSeen() < targetSlot {
		return false
	}
	root := cfg.forkChoice.HighestSeenRoot()
	var slot *uint64
	err := cfg.indiciesDB.View(ctx, func(tx kv.Tx) (err error) {
		slot, err = beacon_indicies.ReadBlockSlotByBlockRoot(tx, root)
		return err
	})
	return err == nil && slot != nil && *slot >= targetSlot
}

// withMissingAncestors puts the ancestors of a batch's first block with an unknown parent before the
// batch. The peer that served the batch has them on its chain, so it is the one asked.
func withMissingAncestors(ctx context.Context, cfg *Cfg, batch *peers.PeeredObject[[]*cltypes.SignedBeaconBlock], rejected map[common.Hash]error) []*cltypes.SignedBeaconBlock {
	if cfg.rpc == nil || batch.Peer == "" {
		return batch.Data
	}
	orphan := firstBlockWithMissingParent(cfg, batch.Data, rejected)
	if orphan == nil || cfg.ethClock.GetCurrentSlot() == cfg.ancestorLookupFailedSlot {
		return batch.Data
	}
	finalizedStart := cfg.forkChoice.FinalizedCheckpoint().Epoch * cfg.beaconCfg.SlotsPerEpoch
	floor := max(finalizedStart+1, cfg.forkChoice.AnchorSlot()+1)
	start := max(max(orphan.Block.Slot, ancestorLookupWindow)-ancestorLookupWindow, floor)
	if start >= orphan.Block.Slot {
		return batch.Data
	}
	// Bound each lookup to half a slot so the loop can still react to the gossip block.
	lookupCtx, cancel := context.WithTimeout(ctx, time.Duration(cfg.beaconCfg.SecondsPerSlot)*time.Second/2)
	defer cancel()
	ancestors, err := fetchLinkedAncestors(lookupCtx, cfg, batch.Peer, orphan, start)
	if err != nil {
		log.Debug("[chainTipSync] ancestor lookup failed", "peer", batch.Peer, "startSlot", start, "orphanSlot", orphan.Block.Slot, "err", err)
		if !cfg.safeUpdatePending || ctx.Err() == nil {
			cfg.ancestorLookupFailedSlot = cfg.ethClock.GetCurrentSlot()
		}
		// A capped lookup still has unanswered slots even if the window starts at the floor.
		if errors.Is(err, errAncestorRequestLimit) || (errors.Is(err, errAncestorsNotInWindow) && start > floor) {
			recordChainTipGap(cfg, batch.Peer, orphan, start)
		}
		return batch.Data
	}
	return append(ancestors, batch.Data...)
}

// A chainTipGap keeps the fork point search and download cursors across ForwardSync parts.
type chainTipGap struct {
	parent        common.Hash                                // the block's missing parent
	slot          uint64                                     // the block's slot
	peer          string                                     // the peer that served the block
	need          common.Hash                                // the lowest unknown root on the block's branch while the fork point is searched
	low           uint64                                     // the searched branch has no unknown block below need from this slot up
	rest          uint64                                     // the first slot of the unanswered rest of the page below low; zero for a new page
	page          map[common.Hash]*cltypes.SignedBeaconBlock // the blocks answered so far for the page below low
	fork          *cltypes.SignedBeaconBlock                 // the lowest unknown block on the branch; nil until it is found
	next          uint64                                     // the first slot of the next download part
	retriedHead   bool
	searchParts   int
	pendingParts  int
	flushFails    int // consecutive parts that could not flush their payloads
	envelopeFails int // the parts that could not recover the fork parent's envelope
}

// Partial answers from one peer can advance the search without proving a link.
const chainTipGapSearchParts = 3

// A queued envelope can wait for columns independently of failed fetches.
const chainTipGapPendingParts = 3

// chainTipGapEnvelopeFails is the number of parts that could not recover the fork parent's envelope, after which a gap
// ends.
const chainTipGapEnvelopeFails = 3

// A failed flush leaves the cursor in place. Replaying a known prefix can
// otherwise keep the gap open indefinitely.
const chainTipGapFlushFails = 3

const chainTipGapUnlinkedBackoffEpochs = 4

func recordChainTipGap(cfg *Cfg, peer string, orphan *cltypes.SignedBeaconBlock, windowStart uint64) {
	if chainTipGapOpen(cfg) {
		return
	}
	if cfg.ethClock.GetCurrentSlot() < max(cfg.chainTipGapRetrySlot, cfg.chainTipGapPeerRetrySlot[peer]) {
		return
	}
	log.Info("[chainTipSync] the ancestor lookup window does not link a chain-tip block, recording a gap for forward sync",
		"orphanSlot", orphan.Block.Slot, "windowStart", windowStart)
	cfg.chainTipGap = &chainTipGap{
		parent: orphan.Block.ParentRoot,
		slot:   orphan.Block.Slot,
		peer:   peer,
		need:   orphan.Block.ParentRoot,
		low:    orphan.Block.Slot,
	}
}

// chainTipGapOpen reports whether a recorded chain-tip gap still needs ForwardSync. It ends the gap once fork choice
// knows the block's parent or the block's slot is finalized.
func chainTipGapOpen(cfg *Cfg) bool {
	gap := cfg.chainTipGap
	if gap == nil {
		return false
	}
	if _, linked := cfg.forkChoice.GetHeader(gap.parent); linked {
		endChainTipGap(cfg, false)
		return false
	}
	if gap.slot <= cfg.forkChoice.FinalizedCheckpoint().Epoch*cfg.beaconCfg.SlotsPerEpoch {
		endChainTipGap(cfg, true)
		return false
	}
	return true
}

// Only the peer that served an unlinked branch waits longer. Spacing gap
// completions by at least one epoch bounds the map to four peers.
func endChainTipGap(cfg *Cfg, unlinked bool) {
	// This gap started at or after the previous deadline, even if the clock moved back.
	slot := max(cfg.ethClock.GetCurrentSlot(), cfg.chainTipGapRetrySlot)
	slotsPerEpoch := cfg.beaconCfg.SlotsPerEpoch
	cfg.chainTipGapRetrySlot = slot + slotsPerEpoch
	maps.DeleteFunc(cfg.chainTipGapPeerRetrySlot, func(_ string, retry uint64) bool { return retry <= slot })
	if unlinked {
		if cfg.chainTipGapPeerRetrySlot == nil {
			cfg.chainTipGapPeerRetrySlot = make(map[string]uint64)
		}
		cfg.chainTipGapPeerRetrySlot[cfg.chainTipGap.peer] = slot + chainTipGapUnlinkedBackoffEpochs*slotsPerEpoch
	}
	cfg.chainTipGap = nil
}

var errChainTipGapNotLinked = errors.New("the branch of the chain-tip gap does not link to fork choice")

// findChainTipGapForkPoint walks the gap's branch down from the block, one range page at a time, until a block's parent
// is known to fork choice. A peer can answer with only the first blocks of a page, so the blocks of a page are kept and
// the rest of the page is asked for, until the page holds gap.need, an answer is empty, or an answer reaches the top
// of the page. Then the page is walked by parent roots. On a consistent chain every block of the page below the branch
// is then on the walked part, so a block left over means the peer is on another branch. The search state stays in gap
// when a request fails.
func findChainTipGapForkPoint(ctx context.Context, cfg *Cfg, gap *chainTipGap) error {
	floor := max(cfg.forkChoice.FinalizedCheckpoint().Epoch*cfg.beaconCfg.SlotsPerEpoch, cfg.forkChoice.AnchorSlot())
	for gap.low > floor {
		pageStart := max(gap.low-min(gap.low, maxChainTipRequestCount), floor)
		start := max(pageStart, gap.rest)
		blocks, err := cfg.rpc.SendBeaconBlocksByRangeReqToPeer(ctx, gap.peer, start, gap.low-start)
		if err != nil {
			return err
		}
		if gap.page == nil {
			gap.page = make(map[common.Hash]*cltypes.SignedBeaconBlock)
		}
		answered := start
		for _, signed := range blocks {
			root, err := signed.Block.HashSSZ()
			if err != nil {
				return err
			}
			gap.page[root] = signed
			answered = max(answered, signed.Block.Slot+1)
		}
		if _, hasNeed := gap.page[gap.need]; !hasNeed && answered > start && answered < gap.low {
			gap.rest = answered
			continue
		}
		for signed, ok := gap.page[gap.need]; ok; signed, ok = gap.page[gap.need] {
			block := signed.Block
			delete(gap.page, gap.need)
			gap.low = block.Slot
			if _, known := cfg.forkChoice.GetHeader(block.ParentRoot); known {
				gap.fork = signed
				gap.next = block.Slot - 1
				gap.page = nil
				return nil
			}
			gap.need = block.ParentRoot
		}
		for _, signed := range gap.page {
			return fmt.Errorf("%w: the block at slot %d is on another branch", errChainTipGapNotLinked, signed.Block.Slot)
		}
		gap.low, gap.rest = pageStart, 0
	}
	return errChainTipGapNotLinked
}

var errForkParentEnvelopeMissing = errors.New("the envelope of the fork block's parent is missing")

// forkParentEnvelopeMissing reports whether the fork block builds on its parent's payload and the parent's envelope is
// not stored. The download can start above the parent, so no batch brings that envelope.
func forkParentEnvelopeMissing(cfg *Cfg, fork *cltypes.SignedBeaconBlock) bool {
	if cfg.forkChoice.HasEnvelope(common.Hash(fork.Block.ParentRoot)) {
		return false
	}
	roots, _ := determineParentEnvelopeRoots(cfg, []*cltypes.SignedBeaconBlock{fork})
	return len(roots) > 0
}

// A download can start above a FULL parent. Recover its envelope before
// importing the child. Only a non-anchor parent has a block for custody backfill.
func recoverForkParentEnvelope(partCtx, ctx context.Context, cfg *Cfg, fork *cltypes.SignedBeaconBlock) error {
	if fork.Block.ParentRoot == cfg.forkChoice.AnchorRoot() {
		return recoverForkAnchorEnvelope(partCtx, ctx, cfg, fork)
	}
	if !forkParentEnvelopeMissing(cfg, fork) {
		return nil
	}
	blocks, roots := []*cltypes.SignedBeaconBlock{fork}, [][32]byte{fork.Block.ParentRoot}
	checked, _, invalid := admitParentEnvelopeFetches(cfg, blocks, roots, nil)
	if err := invalid[fork]; err != nil {
		return err
	}
	fetchCtx := partCtx
	if len(checked) == 0 {
		var cancel context.CancelFunc
		fetchCtx, cancel = context.WithTimeout(partCtx, uncheckedEnvelopeFetchBudget(cfg))
		defer cancel()
	}
	root := common.Hash(fork.Block.ParentRoot)
	received := cfg.forkChoice.HasPendingExecutionPayloadEnvelope(root)
	if !received {
		received = fetchAndApplyEnvelopes(fetchCtx, ctx, cfg, roots)
	}
	if !cfg.forkChoice.HasEnvelope(root) && cfg.forkChoice.HasPendingExecutionPayloadEnvelope(root) {
		if parent, ok := cfg.forkChoice.GetBlock(root); ok && cfg.peerDas != nil {
			if err := cfg.peerDas.SyncColumnDataLater(parent); err != nil {
				log.Warn("[chainTipSync] failed to schedule fork parent column download", "root", root, "err", err)
			}
		}
		if err := waitForForkParentEnvelope(partCtx, ctx, cfg, root); err != nil {
			return err
		}
	}
	if forkParentEnvelopeMissing(cfg, fork) {
		// A local import can fail without leaving a queued copy. In particular,
		// a retry drops envelopes older than the finalized epoch start.
		if received {
			return errForkParentEnvelopePending
		}
		return errForkParentEnvelopeMissing
	}
	if parent, ok := cfg.forkChoice.GetBlock(root); ok && cfg.peerDas != nil {
		cfg.peerDas.BackfillCustodyColumns(parent.Block.Slot, parent.Block.Slot)
	}
	return nil
}

// A pending envelope can also be waiting for a local engine verdict.
// Only confirmed missing columns justify the longer wait for this peer.
func forkParentColumnsMissing(cfg *Cfg, root common.Hash) bool {
	parent, ok := cfg.forkChoice.GetBlock(root)
	if !ok || cfg.peerDas == nil {
		return false
	}
	if commitments := parent.GetBlobKzgCommitments(); commitments == nil || commitments.Len() == 0 {
		return false
	}
	available, err := cfg.peerDas.IsDataAvailable(parent.Block.Slot, root)
	return err == nil && !available
}

var errForkParentEnvelopePending = errors.New("fork parent envelope pending")

// Give the column worker time to respond without spending a whole gap part waiting.
func waitForForkParentEnvelope(partCtx, ctx context.Context, cfg *Cfg, root common.Hash) error {
	waitCtx, cancel := context.WithTimeout(partCtx, time.Duration(cfg.beaconCfg.SecondsPerSlot)*time.Second)
	defer cancel()
	for waitCtx.Err() == nil {
		next := cfg.forkChoice.RetryPendingExecutionPayloadEnvelope(ctx, root)
		if next.IsZero() || cfg.forkChoice.HasEnvelope(root) {
			return nil
		}
		_ = common.Sleep(waitCtx, time.Until(next))
	}
	if cfg.forkChoice.HasEnvelope(root) {
		return nil
	}
	return errForkParentEnvelopePending
}

func recoverForkAnchorEnvelope(partCtx, ctx context.Context, cfg *Cfg, fork *cltypes.SignedBeaconBlock) error {
	var recoveryErr error
	resolved := ensureAnchorEnvelopeForChild(partCtx, cfg.forkChoice, func(recoveryCtx context.Context) error {
		recoveryErr = ensureAnchorEnvelopeOnce(recoveryCtx, ctx, cfg, fork)
		return recoveryErr
	}, fork)
	switch {
	case resolved:
		return nil
	case recoveryErr != nil:
		return fmt.Errorf("%w: %w", errForkParentEnvelopeMissing, recoveryErr)
	default:
		return errForkParentEnvelopeMissing
	}
}

// A flush error requires replay. On success the collector owns any rows it kept for a later flush.
func finishChainTipGapPart(cfg *Cfg, gap *chainTipGap, start, reached uint64, flushed, hadParentEnvelope bool) {
	if !chainTipGapOpen(cfg) {
		return
	}
	// A newly stored envelope is progress even when the first range request ran out of time.
	if reached == start && !hadParentEnvelope && cfg.forkChoice.HasEnvelope(gap.fork.Block.ParentRoot) {
		return
	}
	if reached <= start || reached >= gap.slot {
		endChainTipGap(cfg, true)
		return
	}
	if flushed {
		gap.next = reached
		gap.flushFails = 0
		return
	}
	gap.flushFails++
	if gap.flushFails >= chainTipGapFlushFails {
		endChainTipGap(cfg, true)
	}
}

// fetchLinkedAncestors requests slots from start through the slot before the orphan.
// It returns the missing blocks once they connect the orphan to a block known to fork choice.
func fetchLinkedAncestors(ctx context.Context, cfg *Cfg, peer string, orphan *cltypes.SignedBeaconBlock, start uint64) ([]*cltypes.SignedBeaconBlock, error) {
	var fetched []*cltypes.SignedBeaconBlock
	next, end := start, orphan.Block.Slot
	for requests := 0; next < end && requests < maxAncestorLookupRequests; requests++ {
		count := min(end-next, maxChainTipRequestCount)
		blocks, err := cfg.rpc.SendBeaconBlocksByRangeReqToPeer(ctx, peer, next, count)
		switch {
		case err != nil:
			return nil, err
		case len(blocks) == 0 && next+count < end:
			next += count
			continue
		case len(blocks) == 0:
			return nil, fmt.Errorf("%w: empty response, blocks fetched before: %d", errAncestorsNotInWindow, len(fetched))
		}
		fetched = append(fetched, blocks...)
		if linked, ok := linkedAncestors(cfg, fetched, orphan.Block.ParentRoot); ok {
			return linked, nil
		}
		next = blocks[len(blocks)-1].Block.Slot + 1
	}
	if next < end {
		return nil, errAncestorRequestLimit
	}
	return nil, errAncestorsNotInWindow
}

// linkedAncestors returns the blocks that chain by parent root from missing down to a block fork
// choice knows, oldest first.
func linkedAncestors(cfg *Cfg, blocks []*cltypes.SignedBeaconBlock, missing common.Hash) ([]*cltypes.SignedBeaconBlock, bool) {
	byRoot := make(map[common.Hash]*cltypes.SignedBeaconBlock, len(blocks))
	for _, block := range blocks {
		root, _ := block.Block.HashSSZ()
		byRoot[root] = block
	}
	var linked []*cltypes.SignedBeaconBlock
	for root := missing; ; {
		if _, known := cfg.forkChoice.GetHeader(root); known {
			slices.Reverse(linked)
			return linked, true
		}
		block, ok := byRoot[root]
		if !ok {
			return nil, false
		}
		linked = append(linked, block)
		root = block.Block.ParentRoot
	}
}

func firstBlockWithMissingParent(cfg *Cfg, blocks []*cltypes.SignedBeaconBlock, rejected map[common.Hash]error) *cltypes.SignedBeaconBlock {
	roots := make([]common.Hash, len(blocks))
	inBatch := make(map[common.Hash]struct{}, len(blocks))
	for i, block := range blocks {
		roots[i], _ = block.Block.HashSSZ()
		inBatch[roots[i]] = struct{}{}
	}
	for i, block := range blocks {
		if _, ok := cfg.forkChoice.GetHeader(roots[i]); ok {
			continue
		}
		parentRoot := block.Block.ParentRoot
		if _, ok := inBatch[parentRoot]; ok || rejected[parentRoot] != nil && !errors.Is(rejected[parentRoot], errUnexpectedProposerSignature) {
			continue
		}
		if _, ok := cfg.forkChoice.GetHeader(parentRoot); !ok {
			return block
		}
	}
	return nil
}

func processChainTipBatch(importCtx, fetchCtx context.Context, cfg *Cfg, args Args, blocks []*cltypes.SignedBeaconBlock, seenBlockRoots map[common.Hash]struct{}, rejected map[common.Hash]error) bool {
	// [GLOAS] Batch-determine and fetch parent envelopes before processing blocks.
	envelopeRoots, batchBlockByRoot := determineParentEnvelopeRoots(cfg, blocks)
	parentBlockByRoot := func(root common.Hash) *cltypes.SignedBeaconBlock {
		if parentBlock, ok := cfg.forkChoice.GetBlock(root); ok {
			return parentBlock
		}
		return batchBlockByRoot[root]
	}
	validateEnvelope := network.NewEnvelopeBlockValidator(cfg.beaconCfg, func(root common.Hash) (*cltypes.SignedBeaconBlock, bool) {
		block := parentBlockByRoot(root)
		return block, block != nil
	})
	envelopes, storedEnvelopeRoots := storedParentEnvelopes(envelopeRoots, cfg.forkChoice.HasEnvelope, cfg.forkChoice.ReadEnvelopeFromDisk)
	if anchorRoot := cfg.forkChoice.AnchorRoot(); slices.Contains(envelopeRoots, [32]byte(anchorRoot)) && envelopes[anchorRoot] == nil {
		if held := localAnchorEnvelope(cfg, anchorRoot); held != nil {
			envelopes[anchorRoot] = held
		}
	}
	ban := network.BanOnce(cfg.rpc.BanPeerForInvalidData)
	servedBy := make(map[common.Hash]string)
	var invalid map[*cltypes.SignedBeaconBlock]error
	if remaining := network.FilterReceived(envelopeRoots, envelopes); len(remaining) > 0 {
		var checked, unchecked [][32]byte
		checked, unchecked, invalid = admitParentEnvelopeFetches(cfg, blocks, remaining, batchBlockByRoot)
		budgetCtx, cancel := context.WithTimeout(fetchCtx, 30*time.Second)
		if len(unchecked) > 0 {
			shortCtx, cancelShort := context.WithTimeout(budgetCtx, uncheckedEnvelopeFetchBudget(cfg))
			fetchParentEnvelopes(shortCtx, cfg, append(slices.Clone(unchecked), checked...), envelopes, servedBy, validateEnvelope, ban)
			cancelShort()
		}
		fetchParentEnvelopes(budgetCtx, cfg, checked, envelopes, servedBy, validateEnvelope, ban)
		cancel()
	}
	storedReplayRoots := storedParentReplayRoots(
		blocks,
		args.targetSlot,
		envelopes,
		storedEnvelopeRoots,
		parentBlockByRoot,
		func(root common.Hash) bool {
			_, ok := cfg.forkChoice.GetHeader(root)
			return ok
		},
		func(root common.Hash) bool {
			_, ok := seenBlockRoots[root]
			return ok
		},
	)
	payloadReplay := storedParentPayloadReplay{
		budget:    gloasPayloadRetryBudget,
		remaining: len(storedReplayRoots),
		results:   make(map[common.Hash]error),
	}
	var imported importedSlots
	defer imported.requestCustodyBackfill(cfg)

	for _, block := range blocks {
		blockRoot, _ := block.Block.HashSSZ() // Ignoring error as block would not process if HashSSZ failed
		var anchorErr error
		if !ensureAnchorEnvelopeForChild(fetchCtx, cfg.forkChoice, func(recoveryCtx context.Context) error {
			anchorErr = ensureAnchorEnvelopeOnce(recoveryCtx, importCtx, cfg, block)
			return anchorErr
		}, block) {
			cause := errAnchorEnvelopeUnavailable
			if errors.Is(anchorErr, errUnexpectedProposerSignature) {
				cause = anchorErr
			}
			rejectChainTipBlock(importCtx, cfg, rejected, block, blockRoot, cause.Error(), cause)
			continue
		}
		if _, ok := cfg.forkChoice.GetHeader(blockRoot); ok {
			if block.Block.Slot >= args.targetSlot {
				return true
			}
			continue
		}

		if _, ok := cfg.forkChoice.GetHeader(block.Block.ParentRoot); !ok {
			rejectChainTipBlock(importCtx, cfg, rejected, block, blockRoot, "parent not in fork graph", rejected[block.Block.ParentRoot])
			time.Sleep(time.Millisecond)
			continue
		}

		if _, ok := seenBlockRoots[blockRoot]; ok {
			continue
		}

		if err := invalid[block]; err != nil {
			rejectChainTipBlock(importCtx, cfg, rejected, block, blockRoot, "invalid proposer signature", err)
			continue
		}

		// [GLOAS] Apply parent's envelope before processBlock so that
		// latestBlockHash is up-to-date for bid validation.
		if block.Version() >= clparams.GloasVersion && len(envelopes) > 0 {
			parentRoot := common.Hash(block.Block.ParentRoot)
			if env, ok := envelopes[parentRoot]; ok {
				_, wasStored := storedEnvelopeRoots[parentRoot]
				envErr := cfg.forkChoice.OnExecutionPayload(importCtx, env, false, canValidateGloasPayloads(cfg) && !wasStored)
				if envErr != nil {
					log.Debug("[chainTipSync] failed to apply parent envelope", "slot", block.Block.Slot, "err", envErr)
					banEnvelopePeerForBadSignature(context.WithoutCancel(importCtx), ban, servedBy, parentRoot, envErr)
				}
				parentBlock := parentBlockByRoot(parentRoot)
				if parentBlock != nil {
					imported.add(parentBlock.Block.Slot)
				}
				if wasStored && parentEnvelopeRequired(block, parentBlock) {
					if reason := payloadReplay.rejection(importCtx, cfg, cfg.forkChoice, parentRoot, env, envErr); reason != nil {
						rejectChainTipBlock(importCtx, cfg, rejected, block, blockRoot, "parent payload not accepted", reason)
						continue
					}
				}
			}
		}

		// Process the block without its data; the deferred requestCustodyBackfill fetches it.
		if err := processBlock(importCtx, cfg, block, true); err != nil {
			if cfg.pendingBlockWrite != nil {
				return false
			}
			if parentEnvelopeUnavailable(cfg, block, envelopes, parentBlockByRoot) {
				rejectChainTipBlock(importCtx, cfg, rejected, block, blockRoot, errParentEnvelopeUnavailable.Error(), errParentEnvelopeUnavailable)
			} else {
				rejectChainTipBlock(importCtx, cfg, rejected, block, blockRoot, "process block failed", err)
			}
			if rememberBlockAfterProcess(err) {
				seenBlockRoots[blockRoot] = struct{}{}
			}
			continue
		}

		imported.add(block.Block.Slot)
		delete(rejected, blockRoot)
		seenBlockRoots[blockRoot] = struct{}{}
		if block.Block.Slot >= args.targetSlot {
			return true
		}
	}
	return false
}

// importedSlots is the slot range of the blocks a chain tip batch imported and of the parents whose
// envelopes it applied or found applied.
type importedSlots struct {
	from, to uint64
	any      bool
}

func (s *importedSlots) add(slot uint64) {
	if !s.any {
		s.from, s.to, s.any = slot, slot, true
		return
	}
	s.from, s.to = min(s.from, slot), max(s.to, slot)
}

// requestCustodyBackfill asks for the custody columns of what the batch imported: it skips their
// data availability check, and the blob history downloader that would fetch them later runs only
// on nodes that backfill blobs.
func (s *importedSlots) requestCustodyBackfill(cfg *Cfg) {
	if s.any && cfg.peerDas != nil {
		cfg.peerDas.BackfillCustodyColumns(s.from, s.to)
	}
}

// fetchAndApplyEnvelopes reports whether any requested envelope reached local import.
func fetchAndApplyEnvelopes(fetchCtx, ctx context.Context, cfg *Cfg, roots [][32]byte) bool {
	ban := network.BanOnce(cfg.rpc.BanPeerForInvalidData)
	envelopes, servedBy, err := network.RequestEnvelopesFrantically(fetchCtx, cfg.rpc, roots, network.NewEnvelopeBlockValidator(cfg.beaconCfg, cfg.forkChoice.GetBlock), ban)
	if err != nil {
		log.Debug("[chainTipSync] failed to request GLOAS envelopes", "err", err)
		return false
	}
	for root, env := range envelopes {
		if err := cfg.forkChoice.OnExecutionPayload(ctx, env, true, canValidateGloasPayloads(cfg)); err != nil {
			log.Debug("[chainTipSync] failed to apply recovered GLOAS envelope", "beaconBlockRoot", env.Message.BeaconBlockRoot, "err", err)
			banEnvelopePeerForBadSignature(context.WithoutCancel(ctx), ban, servedBy, root, err)
		}
	}
	return len(envelopes) > 0
}

// determineParentEnvelopeRoots identifies FULL parent blocks whose envelopes are required.
func determineParentEnvelopeRoots(cfg *Cfg, blocks []*cltypes.SignedBeaconBlock) ([][32]byte, map[common.Hash]*cltypes.SignedBeaconBlock) {
	batchBlockByRoot := make(map[common.Hash]*cltypes.SignedBeaconBlock)
	for _, b := range blocks {
		if b == nil || b.Block == nil {
			continue
		}
		if r, err := b.Block.HashSSZ(); err == nil {
			batchBlockByRoot[common.Hash(r)] = b
		}
	}

	var roots [][32]byte
	seen := make(map[[32]byte]struct{})
	for _, block := range blocks {
		if block == nil || block.Block == nil {
			continue
		}
		parentRoot := block.Block.ParentRoot
		if cfg.forkChoice.IsEnvelopeRejected(parentRoot) {
			continue
		}
		if _, ok := seen[parentRoot]; ok {
			continue
		}
		// Look up parent bid from fork choice or current batch
		var parentBlock *cltypes.SignedBeaconBlock
		if pb, ok := cfg.forkChoice.GetBlock(common.Hash(parentRoot)); ok {
			parentBlock = pb
		} else if pb, ok := batchBlockByRoot[common.Hash(parentRoot)]; ok {
			parentBlock = pb
		}
		if parentBlock == nil {
			continue
		}
		hasEnvelope := cfg.forkChoice.HasEnvelope(common.Hash(parentRoot))
		status, statusFound := cfg.forkChoice.GetRecentExecutionPayloadStatusByRoot(common.Hash(parentRoot))
		if parentEnvelopeNeedsRecovery(block, parentBlock, hasEnvelope, status, statusFound) {
			roots = append(roots, parentRoot)
			seen[parentRoot] = struct{}{}
		}
	}
	return roots, batchBlockByRoot
}

// parentEnvelopeUnavailable reports a missing envelope required by a child on its parent's FULL branch.
// Terminal parent failures return false so the original validation error is preserved.
func parentEnvelopeUnavailable(cfg *Cfg, block *cltypes.SignedBeaconBlock, envelopes map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope, parentBlockByRoot func(common.Hash) *cltypes.SignedBeaconBlock) bool {
	parentRoot := common.Hash(block.Block.ParentRoot)
	if _, fetched := envelopes[parentRoot]; fetched || envelopeResolved(cfg.forkChoice, parentRoot) {
		return false
	}
	return parentEnvelopeRequired(block, parentBlockByRoot(parentRoot))
}

func parentEnvelopeRequired(child, parent *cltypes.SignedBeaconBlock) bool {
	if child == nil || child.Block == nil || child.Block.Body == nil || child.Version() < clparams.GloasVersion || parent == nil || parent.Block == nil || parent.Block.Body == nil {
		return false
	}
	childBid := child.Block.Body.GetSignedExecutionPayloadBid()
	parentBid := parent.Block.Body.GetSignedExecutionPayloadBid()
	return childBid != nil && childBid.Message != nil && parentBid != nil && parentBid.Message != nil && childBid.Message.ParentBlockHash == parentBid.Message.BlockHash
}

func parentEnvelopeNeedsRecovery(child, parent *cltypes.SignedBeaconBlock, stored bool, status execution_client.PayloadStatus, statusFound bool) bool {
	if !parentEnvelopeRequired(child, parent) || (statusFound && status == execution_client.PayloadStatusInvalidated) {
		return false
	}
	return !stored || !statusFound || status == execution_client.PayloadStatusNone
}

// fetchParentEnvelopes batch-fetches execution payload envelopes for the given roots into envelopes.
func fetchParentEnvelopes(ctx context.Context, cfg *Cfg, roots [][32]byte, envelopes map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope, servedBy map[common.Hash]string, validate network.EnvelopeValidator, ban func(context.Context, string)) {
	remaining := network.FilterReceived(roots, envelopes)
	if len(remaining) == 0 {
		return
	}
	result, resultServedBy, err := network.RequestEnvelopesFrantically(ctx, cfg.rpc, remaining, validate, ban)
	maps.Copy(envelopes, result)
	maps.Copy(servedBy, resultServedBy)
	if missing := len(network.FilterReceived(remaining, envelopes)); missing > 0 {
		log.Debug("[chainTipSync] some parent envelopes still missing", "missing", missing, "err", err)
	}
}

func banEnvelopePeerForBadSignature(ctx context.Context, ban func(context.Context, string), servedBy map[common.Hash]string, root common.Hash, err error) {
	if peer := servedBy[root]; peer != "" && errors.Is(err, eth2.ErrInvalidEnvelopeSignature) {
		ban(ctx, peer)
	}
}

func storedParentEnvelopes(
	roots [][32]byte,
	hasEnvelope func(common.Hash) bool,
	readEnvelope func(common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error),
) (map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope, map[common.Hash]struct{}) {
	envelopes := make(map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope)
	storedRoots := make(map[common.Hash]struct{})
	for _, requested := range roots {
		root := common.Hash(requested)
		if !hasEnvelope(root) {
			continue
		}
		envelope, err := readEnvelope(root)
		if err != nil || envelope == nil || envelope.Message == nil || envelope.Message.BeaconBlockRoot != root {
			if hasEnvelope(root) {
				storedRoots[root] = struct{}{}
			}
			continue
		}
		storedRoots[root] = struct{}{}
		envelopes[root] = envelope
	}
	return envelopes, storedRoots
}

func storedParentReplayRoots(
	blocks []*cltypes.SignedBeaconBlock,
	targetSlot uint64,
	envelopes map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope,
	storedRoots map[common.Hash]struct{},
	parentBlock func(common.Hash) *cltypes.SignedBeaconBlock,
	knownBlock func(common.Hash) bool,
	seenBlock func(common.Hash) bool,
) map[common.Hash]struct{} {
	replayRoots := make(map[common.Hash]struct{})
	for _, block := range blocks {
		if block == nil || block.Block == nil {
			continue
		}
		if block.Version() >= clparams.GloasVersion {
			parentRoot := common.Hash(block.Block.ParentRoot)
			if _, stored := storedRoots[parentRoot]; stored && envelopes[parentRoot] != nil {
				blockRoot, err := block.Block.HashSSZ()
				if err == nil && !knownBlock(common.Hash(blockRoot)) && !seenBlock(common.Hash(blockRoot)) &&
					parentEnvelopeRequired(block, parentBlock(parentRoot)) {
					replayRoots[parentRoot] = struct{}{}
				}
			}
		}
		if block.Block.Slot >= targetSlot {
			break
		}
	}
	return replayRoots
}

// recoverMissingEnvelopes incrementally scans from the selected head for missing FULL-block envelopes.
func recoverMissingEnvelopes(ctx context.Context, cfg *Cfg) {
	if cfg.gloasEnvelopeRecoveryBusy.Load() {
		return
	}
	headRoot, err := gloasVerificationHeadRoot(cfg.forkChoice)
	if err != nil || headRoot == (common.Hash{}) {
		return
	}

	childBlock, ok := cfg.forkChoice.GetBlock(headRoot)
	if !ok {
		log.Debug("[chainTipSync] envelope recovery: head block not in fork graph", "headRoot", headRoot)
		return
	}

	epoch := childBlock.Block.Slot / cfg.beaconCfg.SlotsPerEpoch
	if cfg.beaconCfg.GetCurrentStateVersion(epoch) < clparams.GloasVersion {
		return
	}

	isResolved := func(root common.Hash) bool {
		return envelopeResolved(cfg.forkChoice, root)
	}
	pendingBeforePrune := len(cfg.gloasEnvelopeRecoveryPending)
	cfg.gloasEnvelopeRecoveryPending = retainActionableGloasEnvelopeRecoveryRoots(
		cfg.gloasEnvelopeRecoveryPending,
		isResolved,
		func(root common.Hash) bool {
			block, ok := cfg.forkChoice.GetBlock(root)
			return ok && block != nil && block.Block != nil
		},
	)
	if removed := pendingBeforePrune - len(cfg.gloasEnvelopeRecoveryPending); removed > 0 {
		log.Debug("[chainTipSync] envelope recovery: released resolved or pruned roots", "count", removed)
	}
	var directExtensionParent common.Hash
	if cfg.gloasEnvelopeRecoveryHead != (common.Hash{}) && cfg.gloasEnvelopeRecoveryHead != headRoot {
		newHeadBlock, ok := cfg.forkChoice.GetBlock(headRoot)
		directExtension := ok && common.Hash(newHeadBlock.Block.ParentRoot) == cfg.gloasEnvelopeRecoveryHead
		if directExtension {
			directExtensionParent = cfg.gloasEnvelopeRecoveryHead
			oldHeadBlock, oldOK := cfg.forkChoice.GetBlock(cfg.gloasEnvelopeRecoveryHead)
			newBid := newHeadBlock.Block.Body.GetSignedExecutionPayloadBid()
			if oldOK && oldHeadBlock != nil && newBid != nil && newBid.Message != nil {
				oldBid := oldHeadBlock.Block.Body.GetSignedExecutionPayloadBid()
				if oldBid != nil && oldBid.Message != nil && newBid.Message.ParentBlockHash == oldBid.Message.BlockHash && !isResolved(cfg.gloasEnvelopeRecoveryHead) {
					if !trackGloasEnvelopeRecoveryRoot(cfg, cfg.gloasEnvelopeRecoveryHead) {
						directExtensionParent = common.Hash{}
					}
				}
			}
		}
		if !directExtension {
			cfg.gloasEnvelopeRecoveryCursor = common.Hash{}
		}
	}
	cfg.gloasEnvelopeRecoveryHead = headRoot
	scanRoot := cfg.gloasEnvelopeRecoveryCursor
	if scanRoot == (common.Hash{}) {
		if directExtensionParent != (common.Hash{}) {
			scanRoot = directExtensionParent
			if cursorBlock, ok := cfg.forkChoice.GetBlock(scanRoot); ok {
				childBlock = cursorBlock
			}
		} else {
			scanRoot = headRoot
		}
	} else if cursorBlock, cursorOK := cfg.forkChoice.GetBlock(scanRoot); cursorOK {
		childBlock = cursorBlock
	} else {
		scanRoot = headRoot
	}

	scanRoot, completedScan := scanGloasEnvelopeRecoveryAncestors(
		cfg,
		childBlock,
		scanRoot,
		cfg.forkChoice.GetBlock,
		isResolved,
	)
	missingRoots := nextGloasEnvelopeRecoveryBatch(cfg)
	if len(missingRoots) > 0 {
		log.Info("[chainTipSync] envelope recovery: fetching missing envelopes", "count", len(missingRoots))
		finishGloasEnvelopeRecoveryBatch(cfg, missingRoots, isResolved)
		cfg.gloasEnvelopeRecoveryBusy.Store(true)
		go func() {
			defer cfg.gloasEnvelopeRecoveryBusy.Store(false)
			defer func() {
				if r := recover(); r != nil {
					log.Error("[chainTipSync] envelope recovery: panic", "err", r, "stack", dbg.Stack())
				}
			}()
			fetchAndApplyEnvelopes(ctx, ctx, cfg, missingRoots)
		}()
	}
	advanceGloasEnvelopeRecoveryCursor(cfg, scanRoot, completedScan)
}

func scanGloasEnvelopeRecoveryAncestors(
	cfg *Cfg,
	childBlock *cltypes.SignedBeaconBlock,
	scanRoot common.Hash,
	getBlock func(common.Hash) (*cltypes.SignedBeaconBlock, bool),
	envelopeResolved func(common.Hash) bool,
) (common.Hash, bool) {
	for visited := 1; visited < maxGloasAncestorVisitsPerCycle; visited++ {
		parentRoot := childBlock.Block.ParentRoot
		parentBlock, ok := getBlock(parentRoot)
		if !ok || parentBlock == nil || parentBlock.Block == nil {
			return scanRoot, true
		}

		parentEpoch := parentBlock.Block.Slot / cfg.beaconCfg.SlotsPerEpoch
		if cfg.beaconCfg.GetCurrentStateVersion(parentEpoch) < clparams.GloasVersion {
			return scanRoot, true
		}

		childBid := childBlock.Block.Body.GetSignedExecutionPayloadBid()
		parentBid := parentBlock.Block.Body.GetSignedExecutionPayloadBid()
		if childBid == nil || childBid.Message == nil || parentBid == nil || parentBid.Message == nil {
			childBlock = parentBlock
			scanRoot = common.Hash(parentRoot)
			continue
		}

		if childBid.Message.ParentBlockHash == parentBid.Message.BlockHash {
			if !envelopeResolved(common.Hash(parentRoot)) && !trackGloasEnvelopeRecoveryRoot(cfg, common.Hash(parentRoot)) {
				return scanRoot, false
			}
		}
		childBlock = parentBlock
		scanRoot = common.Hash(parentRoot)
	}
	return scanRoot, false
}

func trackGloasEnvelopeRecoveryRoot(cfg *Cfg, root common.Hash) bool {
	if slices.Contains(cfg.gloasEnvelopeRecoveryPending, root) {
		return true
	}
	if len(cfg.gloasEnvelopeRecoveryPending) >= maxGloasEnvelopeRecoveryPending {
		idx := cfg.gloasEnvelopeRecoveryReplace % len(cfg.gloasEnvelopeRecoveryPending)
		cfg.gloasEnvelopeRecoveryPending[idx] = root
		cfg.gloasEnvelopeRecoveryReplace = (idx + 1) % maxGloasEnvelopeRecoveryPending
		return true
	}
	cfg.gloasEnvelopeRecoveryPending = append(cfg.gloasEnvelopeRecoveryPending, root)
	return true
}

func retainActionableGloasEnvelopeRecoveryRoots(
	pending []common.Hash,
	envelopeResolved func(common.Hash) bool,
	hasBlock func(common.Hash) bool,
) []common.Hash {
	retained := pending[:0]
	for _, root := range pending {
		if envelopeResolved(root) {
			continue
		}
		if !hasBlock(root) {
			continue
		}
		retained = append(retained, root)
	}
	return retained
}

func nextGloasEnvelopeRecoveryBatch(cfg *Cfg) [][32]byte {
	count := min(len(cfg.gloasEnvelopeRecoveryPending), maxGloasAncestorVisitsPerCycle)
	roots := make([][32]byte, count)
	for i := range count {
		roots[i] = cfg.gloasEnvelopeRecoveryPending[i]
	}
	return roots
}

func finishGloasEnvelopeRecoveryBatch(cfg *Cfg, roots [][32]byte, envelopeResolved func(common.Hash) bool) {
	attempted := make(map[common.Hash]struct{}, len(roots))
	for _, root := range roots {
		attempted[common.Hash(root)] = struct{}{}
	}
	retained := make([]common.Hash, 0, len(cfg.gloasEnvelopeRecoveryPending))
	for _, root := range cfg.gloasEnvelopeRecoveryPending {
		if _, ok := attempted[root]; !ok {
			retained = append(retained, root)
		}
	}
	for _, root := range roots {
		if !envelopeResolved(common.Hash(root)) {
			retained = append(retained, common.Hash(root))
		}
	}
	cfg.gloasEnvelopeRecoveryPending = retained
}

func advanceGloasEnvelopeRecoveryCursor(cfg *Cfg, scanRoot common.Hash, completedScan bool) {
	if completedScan {
		cfg.gloasEnvelopeRecoveryCursor = common.Hash{}
	} else {
		cfg.gloasEnvelopeRecoveryCursor = scanRoot
	}
}

type envelopeStatusReader interface {
	HasEnvelope(common.Hash) bool
	IsEnvelopeRejected(common.Hash) bool
	IsBlockInvalid(common.Hash) bool
	GetRecentExecutionPayloadStatusByRoot(common.Hash) (execution_client.PayloadStatus, bool)
}

// envelopeResolved reports whether fetching or waiting for an envelope can stop.
// This includes terminal failures and stored envelopes that still need execution validation.
func envelopeResolved(store envelopeStatusReader, root common.Hash) bool {
	return store.HasEnvelope(root) || payloadInvalid(store, root)
}

func payloadInvalid(store envelopeStatusReader, root common.Hash) bool {
	if store.IsEnvelopeRejected(root) || store.IsBlockInvalid(root) {
		return true
	}
	status, _ := store.GetRecentExecutionPayloadStatusByRoot(root)
	return status == execution_client.PayloadStatusInvalidated
}

type selectedHeadEnvelopeStore interface {
	envelopeStatusReader
	OnExecutionPayload(context.Context, *cltypes.SignedExecutionPayloadEnvelope, bool, bool) error
}

type anchorEnvelopeStore interface {
	envelopeStatusReader
	AnchorRoot() common.Hash
	ViewStateAtBlockRoot(common.Hash, func(*state.CachingBeaconState) error) error
}

type anchorEnvelopeRecoverer func(context.Context) error

// A checkpoint can cross the fork on skipped slots. Its state then contains
// a bid copied from the last inline payload, which has no envelope.
func anchorHasNoEnvelope(anchor *state.CachingBeaconState) bool {
	cfg := anchor.BeaconConfig()
	if bid := anchor.GetLatestExecutionPayloadBid(); bid != nil && bid.Slot == cfg.GenesisSlot {
		return true
	}
	return state.GetEpochAtSlot(cfg, anchor.LatestBlockHeader().Slot) < cfg.GloasForkEpoch
}

// ensureAnchorEnvelopeForChild reports whether the child can proceed to block validation.
// Only children that build on the anchor's FULL payload require envelope recovery.
func ensureAnchorEnvelopeForChild(
	ctx context.Context,
	store anchorEnvelopeStore,
	recoverAnchor anchorEnvelopeRecoverer,
	child *cltypes.SignedBeaconBlock,
) bool {
	if child == nil || child.Block == nil || child.Block.Body == nil {
		return false
	}
	if child.Version() < clparams.GloasVersion {
		return true
	}
	anchorRoot := store.AnchorRoot()
	if anchorRoot == (common.Hash{}) || common.Hash(child.Block.ParentRoot) != anchorRoot {
		return true
	}
	if envelopeResolved(store, anchorRoot) {
		return true
	}
	var noEnvelope bool
	var anchorBid *cltypes.ExecutionPayloadBid
	if err := store.ViewStateAtBlockRoot(anchorRoot, func(s *state.CachingBeaconState) error {
		noEnvelope = anchorHasNoEnvelope(s)
		if bid := s.GetLatestExecutionPayloadBid(); bid != nil {
			anchorBid = bid.Copy()
		}
		return nil
	}); err != nil {
		return false
	}
	if noEnvelope {
		return true
	}
	childBid := child.Block.Body.GetSignedExecutionPayloadBid()
	if anchorBid == nil || childBid == nil || childBid.Message == nil {
		return false
	}
	if childBid.Message.ParentBlockHash != anchorBid.BlockHash {
		return true
	}
	if recoverAnchor == nil {
		return false
	}
	if err := recoverAnchor(ctx); err != nil {
		log.Debug("[chainTipSync] failed to recover anchor envelope", "anchorRoot", anchorRoot, "err", err)
	}
	return envelopeResolved(store, anchorRoot)
}

type envelopeRequestFunc func(context.Context, [][32]byte) (map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope, map[common.Hash]string, error)

type selectedHeadEnvelopeRequestHooks struct {
	done func()
	ban  func(context.Context, string)
}

func waitForSelectedHeadEnvelope(
	ctx context.Context,
	store selectedHeadEnvelopeStore,
	requestEnvelopes envelopeRequestFunc,
	headRoot common.Hash,
	timeout time.Duration,
	requestFromPeer bool,
	validatePayload bool,
	hooks selectedHeadEnvelopeRequestHooks,
) {
	pollCtx, pollCancel := context.WithTimeout(ctx, timeout)
	defer pollCancel()
	if envelopeResolved(store, headRoot) {
		if hooks.done != nil {
			hooks.done()
		}
		return
	}
	if requestFromPeer {
		go func() {
			if hooks.done != nil {
				defer hooks.done()
			}
			envelopes, servedBy, err := requestEnvelopes(pollCtx, [][32]byte{headRoot})
			if err != nil {
				log.Debug("[chainTipSync] failed to request selected head envelope", "headRoot", headRoot, "err", err)
				return
			}
			envelope := envelopes[headRoot]
			if envelope == nil {
				return
			}
			if pollCtx.Err() != nil {
				return
			}
			if err := store.OnExecutionPayload(pollCtx, envelope, true, validatePayload); err != nil {
				log.Debug("[chainTipSync] failed to apply selected head envelope", "headRoot", headRoot, "err", err)
				banEnvelopePeerForBadSignature(context.WithoutCancel(pollCtx), hooks.ban, servedBy, headRoot, err)
			}
		}()
	}

	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-pollCtx.Done():
			return
		case <-ticker.C:
			if envelopeResolved(store, headRoot) {
				return
			}
		}
	}
}

type selectedHeadEnvelopeRequestClaim struct {
	root common.Hash
	id   uint64
}

func observeSelectedHeadEnvelopeRequest(cfg *Cfg, headRoot common.Hash) {
	cfg.gloasHeadEnvelopeRequestMu.Lock()
	defer cfg.gloasHeadEnvelopeRequestMu.Unlock()
	if cfg.gloasHeadEnvelopeRequestHead != headRoot {
		cfg.gloasHeadEnvelopeRequestHead = headRoot
	}
}

func claimSelectedHeadEnvelopeRequest(cfg *Cfg, headRoot common.Hash) (selectedHeadEnvelopeRequestClaim, bool, bool) {
	cfg.gloasHeadEnvelopeRequestMu.Lock()
	defer cfg.gloasHeadEnvelopeRequestMu.Unlock()
	if cfg.gloasHeadEnvelopeRequestHead != headRoot {
		cfg.gloasHeadEnvelopeRequestHead = headRoot
	}
	if _, ok := cfg.gloasHeadEnvelopeRequests[headRoot]; ok {
		return selectedHeadEnvelopeRequestClaim{}, false, true
	}
	if cfg.gloasHeadEnvelopeRequests == nil {
		cfg.gloasHeadEnvelopeRequests = make(map[common.Hash]uint64)
	}
	cfg.gloasHeadEnvelopeRequestID++
	id := cfg.gloasHeadEnvelopeRequestID
	cfg.gloasHeadEnvelopeRequests[headRoot] = id
	return selectedHeadEnvelopeRequestClaim{root: headRoot, id: id}, true, true
}

func releaseSelectedHeadEnvelopeRequest(cfg *Cfg, claim selectedHeadEnvelopeRequestClaim) {
	cfg.gloasHeadEnvelopeRequestMu.Lock()
	defer cfg.gloasHeadEnvelopeRequestMu.Unlock()
	if cfg.gloasHeadEnvelopeRequests[claim.root] == claim.id {
		delete(cfg.gloasHeadEnvelopeRequests, claim.root)
	}
}

func waitForClaimedSelectedHeadEnvelope(
	ctx context.Context,
	cfg *Cfg,
	store selectedHeadEnvelopeStore,
	requestEnvelopes envelopeRequestFunc,
	ban func(context.Context, string),
	headRoot common.Hash,
	timeout time.Duration,
	validatePayload bool,
) {
	claim, requestFromPeer, waitForEnvelope := claimSelectedHeadEnvelopeRequest(cfg, headRoot)
	if !waitForEnvelope {
		return
	}
	hooks := selectedHeadEnvelopeRequestHooks{ban: ban}
	if requestFromPeer {
		hooks.done = func() { releaseSelectedHeadEnvelopeRequest(cfg, claim) }
	}
	waitForSelectedHeadEnvelope(ctx, store, requestEnvelopes, headRoot, timeout, requestFromPeer, validatePayload, hooks)
}

func shouldRecoverMissingEnvelopes(beaconCfg *clparams.BeaconChainConfig, targetSlot uint64) bool {
	if beaconCfg == nil || beaconCfg.SlotsPerEpoch == 0 {
		return false
	}
	return beaconCfg.GetCurrentStateVersion(targetSlot/beaconCfg.SlotsPerEpoch) >= clparams.GloasVersion
}

func blockSupportsExecutionPayloadEnvelope(block *cltypes.SignedBeaconBlock) bool {
	return block != nil && block.Block != nil && block.Version() >= clparams.GloasVersion
}

type gloasPayloadValidator interface {
	NewPayloadWithAdmission(context.Context, *cltypes.Eth1Block, *common.Hash, []common.Hash, []hexutil.Bytes) (execution_client.PayloadStatus, error)
}

type gloasPayloadRetryResultStore interface {
	RecordGloasPayloadResult(common.Hash, *cltypes.Eth1Block, execution_client.PayloadStatus, error) (execution_client.PayloadStatus, bool)
	RequeuePendingELPayload(forkchoice.PendingELPayload)
}

type storedParentPayloadStore interface {
	gloasPayloadRetryResultStore
	RestoreGloasPayloadStatus(common.Hash, *cltypes.Eth1Block, execution_client.PayloadStatus) (execution_client.PayloadStatus, bool)
	HasEnvelope(common.Hash) bool
	GetRecentExecutionPayloadStatusByRoot(common.Hash) (execution_client.PayloadStatus, bool)
	GetBlock(common.Hash) (*cltypes.SignedBeaconBlock, bool)
}

type storedParentPayloadReplay struct {
	budget    time.Duration
	deadline  time.Time
	remaining int
	results   map[common.Hash]error
}

func (r *storedParentPayloadReplay) attemptContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if r.deadline.IsZero() {
		r.deadline = time.Now().Add(r.budget)
	}
	attemptDeadline := r.deadline
	if r.remaining > 1 {
		now := time.Now()
		if budget := r.deadline.Sub(now); budget > 0 {
			attemptDeadline = now.Add(budget / time.Duration(r.remaining))
		}
	}
	if r.remaining > 0 {
		r.remaining--
	}
	return context.WithDeadline(ctx, attemptDeadline)
}

// rejection returns why the stored parent payload is not accepted, or nil when it is.
func (r *storedParentPayloadReplay) rejection(
	ctx context.Context,
	cfg *Cfg,
	store storedParentPayloadStore,
	root common.Hash,
	envelope *cltypes.SignedExecutionPayloadEnvelope,
	applyErr error,
) error {
	if reason, ok := r.results[root]; ok {
		return reason
	}
	if applyErr != nil && !errors.Is(applyErr, forkchoice.ErrIgnore) {
		if r.remaining > 0 {
			r.remaining--
		}
		r.results[root] = applyErr
		return applyErr
	}
	retryCtx, cancel := r.attemptContext(ctx)
	reason := ensureStoredParentPayloadAccepted(retryCtx, cfg, store, root, envelope)
	cancel()
	r.results[root] = reason
	return reason
}

// ensureStoredParentPayloadAccepted returns nil when the parent payload has an accepted EL
// status, and otherwise the reason it has not.
func ensureStoredParentPayloadAccepted(
	ctx context.Context,
	cfg *Cfg,
	store storedParentPayloadStore,
	root common.Hash,
	envelope *cltypes.SignedExecutionPayloadEnvelope,
) error {
	if envelope == nil || envelope.Message == nil || envelope.Message.Payload == nil {
		return errors.New("parent envelope has no payload")
	}
	if status, ok := store.GetRecentExecutionPayloadStatusByRoot(root); ok {
		switch status {
		case execution_client.PayloadStatusNotValidated, execution_client.PayloadStatusValidated:
			return acceptedParentPayloadStatus(store.RestoreGloasPayloadStatus(root, envelope.Message.Payload, status))
		case execution_client.PayloadStatusInvalidated:
			return errors.New("parent payload invalid")
		}
	}
	if !store.HasEnvelope(root) {
		return errors.New("parent envelope not stored")
	}
	if !canValidateGloasPayloads(cfg) {
		return acceptedParentPayloadStatus(store.RestoreGloasPayloadStatus(root, envelope.Message.Payload, execution_client.PayloadStatusNotValidated))
	}
	block, ok := store.GetBlock(root)
	if !ok || block == nil || block.Block == nil {
		return errors.New("parent block body not retained")
	}
	if ctx.Err() != nil {
		return fmt.Errorf("replay budget exhausted: %w", ctx.Err())
	}
	depth := elValidationDepth(ctx, cfg.executionClient)
	status, err := retryGloasPayloadWithEL(ctx, cfg, block, envelope)
	// Running out of replay budget is not an EL verdict; recording None would mark a
	// locally available payload unavailable.
	if errors.Is(err, forkchoice.ErrPayloadValidationInterrupted) {
		return fmt.Errorf("replay interrupted: %w", err)
	}
	if err != nil {
		log.Warn("[chainTipSync] persisted parent GLOAS NewPayload failed", "slot", block.Block.Slot, "blockRoot", root, "status", status, "err", err)
	}
	status, recorded := recordGloasPayloadRetryResult(store, forkchoice.PendingELPayload{Block: block, Envelope: envelope}, status, err, depth)
	reason := acceptedParentPayloadStatus(status, recorded)
	if reason != nil && err != nil {
		return fmt.Errorf("%w: %w", reason, err)
	}
	return reason
}

func acceptedParentPayloadStatus(status execution_client.PayloadStatus, recorded bool) error {
	if !recorded {
		return errors.New("parent payload status not recorded: block not retained or envelope rejected")
	}
	switch status {
	case execution_client.PayloadStatusNotValidated, execution_client.PayloadStatusValidated:
		return nil
	case execution_client.PayloadStatusInvalidated:
		return errors.New("parent payload invalid")
	case execution_client.PayloadStatusNone:
		return errors.New("parent payload has no EL verdict")
	default:
		return fmt.Errorf("parent payload status %d", status)
	}
}

// recordGloasPayloadRetryResult records validation results for retained roots and requeues retryable payloads.
func recordGloasPayloadRetryResult(
	store gloasPayloadRetryResultStore,
	payload forkchoice.PendingELPayload,
	answer execution_client.PayloadStatus,
	validationErr error,
	depth validationDepth,
) (execution_client.PayloadStatus, bool) {
	if !validPendingGloasPayload(payload) {
		return execution_client.PayloadStatusNone, false
	}
	beaconRoot := payload.Envelope.Message.BeaconBlockRoot
	executionPayload := payload.Envelope.Message.Payload
	status, recorded := store.RecordGloasPayloadResult(beaconRoot, executionPayload, answer, validationErr)
	pending := status == execution_client.PayloadStatusNone || status == execution_client.PayloadStatusNotValidated
	if recorded && pending && !notValidatedBelowDepth(answer, status, executionPayload.BlockNumber, depth) {
		store.RequeuePendingELPayload(payload)
	}
	return status, recorded
}

// notValidatedBelowDepth reports a block below the EL's validation depth that the EL itself answered
// NotValidated, with that status recorded: the EL does not validate it, so a retry changes nothing.
// A recorded NotValidated alone is not enough, because it outlives an error answer.
func notValidatedBelowDepth(answer, recorded execution_client.PayloadStatus, blockNumber uint64, depth validationDepth) bool {
	return answer == execution_client.PayloadStatusNotValidated && recorded == execution_client.PayloadStatusNotValidated && depth.skips(blockNumber)
}

// skippedValidation is a payload the EL answered NotValidated below its validation depth.
type skippedValidation struct {
	slot, blockNumber uint64
}

// skippedAnchorValidation is the anchor payload the EL answered NotValidated below its validation
// depth.
type skippedAnchorValidation struct {
	root        common.Hash
	blockNumber uint64
}

// validationDepthEL is an EL client that inserts a block below a number, deep under its head, but
// answers NotValidated without validating it.
type validationDepthEL interface {
	SkipsValidationBelow(ctx context.Context) (below uint64, known bool)
}

// validationDepth is the block number below which the EL answers NotValidated without validating.
// It is unknown while the EL head cannot be read.
type validationDepth struct {
	below uint64
	known bool
}

func (d validationDepth) skips(blockNumber uint64) bool {
	return blockNumber < d.below
}

// keeps reports whether a block remembered below the depth stays remembered: an unknown depth keeps it.
func (d validationDepth) keeps(blockNumber uint64) bool {
	return !d.known || blockNumber < d.below
}

// elValidationDepth returns el's validation depth. It follows the EL head; an EL without one
// validates every block.
func elValidationDepth(ctx context.Context, el execution_client.ExecutionEngine) validationDepth {
	depthEL, ok := el.(validationDepthEL)
	if !ok {
		return validationDepth{known: true}
	}
	below, known := depthEL.SkipsValidationBelow(ctx)
	return validationDepth{below: below, known: known}
}

// skipsRememberedRoot reports whether the sweep remembered root below the depth and it still is; a
// root back above a known depth is forgotten.
func skipsRememberedRoot(cfg *Cfg, root common.Hash, depth validationDepth) bool {
	skipped, ok := cfg.gloasSkippedValidation[root]
	if !ok {
		return false
	}
	if depth.keeps(skipped.blockNumber) {
		return true
	}
	delete(cfg.gloasSkippedValidation, root)
	return false
}

func buildGloasNewPayloadArgs(cfg *Cfg, block *cltypes.SignedBeaconBlock, envelope *cltypes.SignedExecutionPayloadEnvelope) ([]common.Hash, []hexutil.Bytes, error) {
	if block == nil || block.Block == nil {
		return nil, nil, errors.New("missing beacon block")
	}
	if envelope == nil || envelope.Message == nil || envelope.Message.Payload == nil {
		return nil, nil, errors.New("missing execution payload envelope")
	}

	committedBid := block.Block.Body.GetSignedExecutionPayloadBid()
	if committedBid == nil || committedBid.Message == nil {
		return nil, nil, errors.New("missing execution payload bid")
	}

	return committedBid.Message.VersionedHashes(), cltypes.GetExecutionRequestsList(cfg.beaconCfg, envelope.Message.ExecutionRequests), nil
}

func retryGloasPayloadWithEL(ctx context.Context, cfg *Cfg, block *cltypes.SignedBeaconBlock, envelope *cltypes.SignedExecutionPayloadEnvelope) (execution_client.PayloadStatus, error) {
	versionedHashes, executionRequestsList, err := buildGloasNewPayloadArgs(cfg, block, envelope)
	if err != nil {
		return execution_client.PayloadStatusNone, err
	}
	parentRoot := block.Block.ParentRoot
	return cfg.gloasPayloadValidator.NewPayloadWithAdmission(ctx, envelope.Message.Payload, &parentRoot, versionedHashes, executionRequestsList)
}

func drainPendingGloasPayloads(ctx context.Context, cfg *Cfg) {
	pending := cfg.forkChoice.DrainPendingELPayloadsLimit(maxPendingGloasPayloadsPerCycle)
	if len(pending) == 0 {
		return
	}
	depth := elValidationDepth(ctx, cfg.executionClient)
	requeueFrom := func(i int) {
		for _, deferred := range pending[i:] {
			cfg.forkChoice.RequeuePendingELPayload(deferred)
		}
	}
	for i, p := range pending {
		if ctx.Err() != nil {
			requeueFrom(i)
			return
		}
		if !validPendingGloasPayload(p) {
			continue
		}
		beaconRoot := p.Envelope.Message.BeaconBlockRoot
		if cfg.forkChoice.IsPayloadVerified(beaconRoot) || cfg.forkChoice.IsEnvelopeRejected(beaconRoot) {
			continue
		}
		status, err := retryGloasPayloadWithEL(ctx, cfg, p.Block, p.Envelope)
		if errors.Is(err, forkchoice.ErrPayloadValidationInterrupted) {
			requeueFrom(i)
			return
		}
		if err != nil {
			log.Warn("[chainTipSync] pending GLOAS NewPayload failed", "slot", p.Block.Block.Slot, "status", status, "err", err)
		}
		status, recorded := recordGloasPayloadRetryResult(cfg.forkChoice, p, status, err, depth)
		if !recorded {
			continue
		}
		if status == execution_client.PayloadStatusInvalidated {
			log.Warn("[chainTipSync] pending GLOAS payload invalidated by EL", "slot", p.Block.Block.Slot, "blockRoot", beaconRoot)
		}
	}
}

type gloasHeadReader interface {
	GetHead(*state.CachingBeaconState) (common.Hash, uint64, error)
}

func gloasVerificationHeadRoot(forkChoice gloasHeadReader) (common.Hash, error) {
	headRoot, _, err := forkChoice.GetHead(nil)
	return headRoot, err
}

func continueGloasVerificationAfterItemFailure(ctx context.Context, completeBatch *bool) bool {
	if ctx.Err() == nil {
		return true
	}
	*completeBatch = false
	return false
}

type gloasVerificationItem struct {
	root  common.Hash
	block *cltypes.SignedBeaconBlock
}

func processImmediateGloasVerificationItems(selectedHead, immediateHead *gloasVerificationItem, process func(gloasVerificationItem) bool, completeBatch *bool) {
	for _, item := range []*gloasVerificationItem{selectedHead, immediateHead} {
		if item != nil && !process(*item) {
			*completeBatch = false
			return
		}
	}
}

func verifyUnverifiedGloasPayloads(ctx context.Context, cfg *Cfg) {
	headRoot, err := gloasVerificationHeadRoot(cfg.forkChoice)
	if err != nil {
		log.Debug("[chainTipSync] failed to select GLOAS verification head", "err", err)
		return
	}
	if headRoot == (common.Hash{}) {
		return
	}

	finalizedSlot := cfg.forkChoice.FinalizedSlot()
	if cfg.gloasSkippedValidation == nil {
		cfg.gloasSkippedValidation = make(map[common.Hash]skippedValidation)
	}
	for root, skipped := range cfg.gloasSkippedValidation {
		if skipped.slot <= finalizedSlot {
			delete(cfg.gloasSkippedValidation, root)
		}
	}
	depth := elValidationDepth(ctx, cfg.executionClient)
	var blocks []gloasVerificationItem
	var immediateHead *gloasVerificationItem

	root := cfg.gloasVerificationCursor
	var directExtensionParentRoot common.Hash
	if cfg.gloasVerificationHead != (common.Hash{}) && cfg.gloasVerificationHead != headRoot {
		newHeadBlock, ok := cfg.forkChoice.GetBlock(headRoot)
		directExtension := ok && common.Hash(newHeadBlock.Block.ParentRoot) == cfg.gloasVerificationHead
		if directExtension {
			directExtensionParentRoot = cfg.gloasVerificationHead
			oldHeadBlock, oldOK := cfg.forkChoice.GetBlock(cfg.gloasVerificationHead)
			if oldOK && oldHeadBlock != nil && cfg.forkChoice.HasEnvelope(cfg.gloasVerificationHead) && !cfg.forkChoice.IsPayloadVerified(cfg.gloasVerificationHead) {
				immediateHead = &gloasVerificationItem{root: cfg.gloasVerificationHead, block: oldHeadBlock}
			}
		}
		if !directExtension {
			root = headRoot
			cfg.gloasVerificationCursor = common.Hash{}
		}
	}
	cfg.gloasVerificationHead = headRoot
	visitLimit := maxGloasAncestorVisitsPerCycle
	if immediateHead != nil {
		visitLimit--
	}
	var selectedHead *gloasVerificationItem
	if root == (common.Hash{}) {
		if directExtensionParentRoot != (common.Hash{}) {
			oldHeadBlock, ok := cfg.forkChoice.GetBlock(directExtensionParentRoot)
			if ok && oldHeadBlock != nil {
				root = common.Hash(oldHeadBlock.Block.ParentRoot)
			} else {
				root = headRoot
			}
		} else {
			root = headRoot
		}
	} else if _, ok := cfg.forkChoice.GetBlock(root); !ok {
		root = headRoot
	}
	if root != headRoot {
		headBlock, headOK := cfg.forkChoice.GetBlock(headRoot)
		if headOK && headBlock != nil && cfg.forkChoice.HasEnvelope(headRoot) && !cfg.forkChoice.IsPayloadVerified(headRoot) {
			selectedHead = &gloasVerificationItem{root: headRoot, block: headBlock}
		}
		visitLimit--
	}
	completedScan := false
	for visited := 0; root != (common.Hash{}) && visited < visitLimit; visited++ {
		block, ok := cfg.forkChoice.GetBlock(root)
		if !ok || block == nil {
			completedScan = true
			break
		}
		if block.Block.Slot <= finalizedSlot {
			completedScan = true
			break
		}
		epoch := block.Block.Slot / cfg.beaconCfg.SlotsPerEpoch
		if cfg.beaconCfg.GetCurrentStateVersion(epoch) < clparams.GloasVersion {
			completedScan = true
			break
		}
		// A remembered root is skipped, not its ancestors: an interrupted batch may have left them unsent.
		if !skipsRememberedRoot(cfg, root, depth) && cfg.forkChoice.HasEnvelope(root) && !cfg.forkChoice.IsPayloadVerified(root) {
			blocks = append(blocks, gloasVerificationItem{root: root, block: block})
		}
		root = common.Hash(block.Block.ParentRoot)
	}
	swept := 0
	completeBatch := true
	processItem := func(item gloasVerificationItem) bool {
		if ctx.Err() != nil {
			return false
		}
		if cfg.forkChoice.IsPayloadVerified(item.root) || skipsRememberedRoot(cfg, item.root, depth) {
			return true
		}
		envelope, err := cfg.forkChoice.ReadEnvelopeFromDisk(item.root)
		if err != nil {
			log.Debug("[chainTipSync] failed to read GLOAS envelope for verification sweep", "slot", item.block.Block.Slot, "blockRoot", item.root, "err", err)
			return continueGloasVerificationAfterItemFailure(ctx, &completeBatch)
		}
		executionBlockHash, ok := gloasEnvelopePayloadHash(envelope)
		if !ok {
			log.Warn("[chainTipSync] missing GLOAS envelope payload during verification sweep", "slot", item.block.Block.Slot, "blockRoot", item.root)
			return continueGloasVerificationAfterItemFailure(ctx, &completeBatch)
		}
		cachedStatus, known := cfg.forkChoice.GetRecentExecutionPayloadStatus(executionBlockHash)
		if known && cachedStatus == execution_client.PayloadStatusInvalidated {
			cfg.forkChoice.RecordGloasPayloadResult(item.root, envelope.Message.Payload, execution_client.PayloadStatusInvalidated, nil)
			return true
		}
		answer, err := retryGloasPayloadWithEL(ctx, cfg, item.block, envelope)
		if errors.Is(err, forkchoice.ErrPayloadValidationInterrupted) {
			return false
		}
		if err != nil {
			log.Warn("[chainTipSync] GLOAS verification sweep NewPayload failed", "slot", item.block.Block.Slot, "blockRoot", item.root, "status", answer, "err", err)
		}
		status, recorded := recordGloasPayloadRetryResult(
			cfg.forkChoice,
			forkchoice.PendingELPayload{Block: item.block, Envelope: envelope},
			answer,
			err,
			depth,
		)
		if !recorded {
			return true
		}
		if blockNumber := envelope.Message.Payload.BlockNumber; notValidatedBelowDepth(answer, status, blockNumber, depth) {
			cfg.gloasSkippedValidation[item.root] = skippedValidation{slot: item.block.Block.Slot, blockNumber: blockNumber}
		}
		if status == execution_client.PayloadStatusInvalidated {
			log.Warn("[chainTipSync] GLOAS verification sweep found invalid payload", "slot", item.block.Block.Slot, "blockRoot", item.root)
		}
		swept++
		return true
	}
	processImmediateGloasVerificationItems(selectedHead, immediateHead, processItem, &completeBatch)
	for _, item := range slices.Backward(blocks) {
		if !processItem(item) {
			completeBatch = false
			break
		}
	}
	if completeBatch {
		if completedScan || root == (common.Hash{}) {
			cfg.gloasVerificationCursor = common.Hash{}
		} else {
			cfg.gloasVerificationCursor = root
		}
	}
	if swept > 0 || len(blocks) >= maxGloasVerificationSweepPerCycle {
		log.Info("[chainTipSync] GLOAS verification sweep", "swept", swept, "queued", len(blocks), "limit", maxGloasVerificationSweepPerCycle)
	}
}

func retryUnverifiedAnchorPayload(ctx context.Context, cfg *Cfg) {
	if ctx.Err() != nil {
		return
	}
	anchorSlot := cfg.forkChoice.AnchorSlot()
	epoch := anchorSlot / cfg.beaconCfg.SlotsPerEpoch
	if cfg.beaconCfg.GetCurrentStateVersion(epoch) < clparams.GloasVersion {
		return
	}
	anchorRoot := cfg.forkChoice.AnchorRoot()
	if anchorRoot == (common.Hash{}) || cfg.forkChoice.IsPayloadVerified(anchorRoot) {
		return
	}
	if !cfg.forkChoice.HasEnvelope(anchorRoot) {
		if anchorEnvelopeMatches(cfg.gloasHeldAnchor.envelope, anchorRoot) {
			if err := ensureAnchorEnvelopeOnce(ctx, ctx, cfg, nil); err != nil {
				log.Warn("[chainTipSync] held anchor envelope not resolved", "anchorRoot", anchorRoot, "err", err)
			}
		}
		return
	}
	if status, ok := cfg.forkChoice.GetRecentExecutionPayloadStatusByRoot(anchorRoot); ok && status == execution_client.PayloadStatusInvalidated {
		return
	}
	depth := elValidationDepth(ctx, cfg.executionClient)
	if skipped := cfg.gloasSkippedAnchorValidation; skipped.root == anchorRoot && depth.keeps(skipped.blockNumber) {
		return
	}
	anchorState, err := cfg.forkChoice.GetStateAtBlockRoot(anchorRoot)
	if err != nil || anchorState == nil {
		log.Debug("[chainTipSync] anchor state not available for payload retry", "anchorRoot", anchorRoot, "err", err)
		return
	}
	bid := anchorState.GetLatestExecutionPayloadBid()
	if bid == nil {
		return
	}
	envelope, err := cfg.forkChoice.ReadEnvelopeFromDisk(anchorRoot)
	if err != nil {
		log.Debug("[chainTipSync] failed to read anchor envelope for payload retry", "anchorRoot", anchorRoot, "err", err)
		return
	}
	if _, err := validateAndRecordAnchorEnvelope(cfg, anchorState, anchorRoot, bid, envelope); err != nil {
		log.Warn("[chainTipSync] invalid anchor envelope during payload retry", "anchorRoot", anchorRoot, "err", err)
		return
	}
	answer, err := validateAnchorPayloadWithEL(ctx, cfg, bid, envelope)
	if errors.Is(err, forkchoice.ErrPayloadValidationInterrupted) {
		return
	}
	if err != nil {
		log.Warn("[chainTipSync] anchor payload NewPayload retry failed", "anchorRoot", anchorRoot, "status", answer, "err", err)
	}
	status, recorded := cfg.forkChoice.RecordGloasPayloadResult(anchorRoot, envelope.Message.Payload, answer, err)
	if !recorded {
		return
	}
	if blockNumber := envelope.Message.Payload.BlockNumber; notValidatedBelowDepth(answer, status, blockNumber, depth) {
		cfg.gloasSkippedAnchorValidation = skippedAnchorValidation{root: anchorRoot, blockNumber: blockNumber}
	}
	if status == execution_client.PayloadStatusInvalidated {
		log.Warn("[chainTipSync] anchor payload invalidated by EL", "anchorRoot", anchorRoot)
	}
}

func runGloasPayloadRetryPhases(ctx context.Context, budget time.Duration, offset uint32, phases ...func(context.Context)) {
	if len(phases) == 0 {
		return
	}
	parentCtx, cancelParent := context.WithTimeout(ctx, budget)
	defer cancelParent()
	for i := range phases {
		if parentCtx.Err() != nil {
			return
		}
		phases[(int(offset)+i)%len(phases)](parentCtx)
	}
}

// chainTipSync synchronizes the chain tip by fetching blocks from the highest seen block up to the target slot by listening to incoming blocks.
// or by fetching blocks that might have been missed by gossip after a delay.
func chainTipSync(ctx context.Context, logger log.Logger, cfg *Cfg, args Args) error {
	if err := retryPendingBlockWrite(ctx, cfg); err != nil {
		return err
	}
	cfg.chainTipRejections.logIfDue(chainTipHeadSlot(cfg))
	if shouldRecoverMissingEnvelopes(cfg.beaconCfg, args.targetSlot) {
		recoverMissingEnvelopes(ctx, cfg)
	}
	canValidatePayloads := canValidateGloasPayloads(cfg)
	retryPhases := []func(context.Context){func(retryCtx context.Context) {
		cfg.forkChoice.RetryPendingExecutionPayloadEnvelopeIndices(retryCtx, maxPendingGloasPayloadsPerCycle)
	}}
	if canValidatePayloads {
		retryPhases = append(
			retryPhases,
			func(retryCtx context.Context) {
				cfg.forkChoice.RetryPendingExecutionPayloadEnvelopes(retryCtx, maxPendingGloasPayloadsPerCycle)
			},
			func(retryCtx context.Context) {
				drainPendingGloasPayloads(retryCtx, cfg)
			},
			func(retryCtx context.Context) {
				retryUnverifiedAnchorPayload(retryCtx, cfg)
			},
		)
	}
	offset := cfg.gloasPayloadRetryOffset.Add(1) - 1
	runGloasPayloadRetryPhases(ctx, gloasPayloadRetryBudget, offset, retryPhases...)

	if canValidatePayloads {
		// [New in Gloas:EIP7732] Drain execution blocks whose CL transition succeeded
		// but whose EL newPayload previously returned SYNCING/ACCEPTED.
		drainPendingGloasPayloads(ctx, cfg)
		retryUnverifiedAnchorPayload(ctx, cfg)
		// A flush on a cancelled context panics in the embedded EL's first call.
		if cfg.executionClient.SupportInsertion() && ctx.Err() == nil {
			// Flush must be bounded: it waits for the EL to accept the inserted
			// blocks, while the EL stage waits for a forkchoice update that only
			// this goroutine can send. A deadline lets the loop move on and issue
			// the FCU that unblocks the EL.
			flushCtx, flushCancel := context.WithTimeout(ctx, 30*time.Second)
			if err := cfg.blockCollector.Flush(flushCtx); err != nil && !errors.Is(err, context.Canceled) {
				log.Warn("[chainTipSync] blockCollector.Flush failed (EL may still be catching up)", "err", err)
			}
			flushCancel()
		}
	}

	if args.seenSlot >= args.targetSlot {
		if cfg.pendingTipFetch != nil {
			cfg.pendingTipFetch.cancel()
			cfg.pendingTipFetch = nil
		}
		// [GLOAS] Wait for the head's execution payload envelope before proceeding to ForkChoice.
		// The block was already processed by gossip during SleepForSlot, but the envelope
		// may still be in-flight. Without this, FCU sends the parent's execution hash.
		headEpoch := args.targetSlot / cfg.beaconCfg.SlotsPerEpoch
		if cfg.beaconCfg.GetCurrentStateVersion(headEpoch) >= clparams.GloasVersion {
			headRoot, _, err := cfg.forkChoice.GetHead(nil)
			if err != nil {
				return err
			}
			headBlock, _ := cfg.forkChoice.GetBlock(headRoot)
			observeSelectedHeadEnvelopeRequest(cfg, headRoot)
			if headRoot != (common.Hash{}) && blockSupportsExecutionPayloadEnvelope(headBlock) && !cfg.forkChoice.HasEnvelope(headRoot) {
				ban := network.BanOnce(cfg.rpc.BanPeerForInvalidData)
				waitForClaimedSelectedHeadEnvelope(ctx, cfg, cfg.forkChoice, func(requestCtx context.Context, roots [][32]byte) (map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope, map[common.Hash]string, error) {
					return network.RequestEnvelopesFrantically(requestCtx, cfg.rpc, roots, network.NewEnvelopeBlockValidator(cfg.beaconCfg, cfg.forkChoice.GetBlock), ban)
				}, ban, headRoot, 2*time.Second, canValidateGloasPayloads(cfg))
			}
			if canValidateGloasPayloads(cfg) {
				verifyCtx, cancelVerify := context.WithTimeout(ctx, gloasPayloadRetryBudget)
				cfg.forkChoice.ProcessPendingExecutionPayloadEnvelope(verifyCtx, headRoot, true)
				verifyUnverifiedGloasPayloads(verifyCtx, cfg)
				cancelVerify()
			}
		}
		return nil
	}

	totalRequest := args.targetSlot - args.seenSlot
	log.Debug("[chainTipSync] totalRequest", "totalRequest", totalRequest, "seenSlot", args.seenSlot, "targetSlot", args.targetSlot)
	// If the execution engine is not ready, wait for it to be ready.
	ready, err := waitForExecutionEngineToBeFinished(ctx, cfg)
	if err != nil {
		log.Warn("[chainTipSync] error waiting for execution engine to be ready", "err", err)
		return err
	}
	if !ready {
		log.Debug("[chainTipSync] execution engine is not ready yet")
		return nil
	}

	log.Debug("[chainTipSync] execution engine is ready")
	if canValidatePayloads && shouldRecoverMissingEnvelopes(cfg.beaconCfg, args.targetSlot) {
		// Recheck persisted envelopes because payload verification state is not durable.
		verifyCtx, cancelVerify := context.WithTimeout(ctx, gloasPayloadRetryBudget)
		verifyUnverifiedGloasPayloads(verifyCtx, cfg)
		cancelVerify()
	}

	logger.Debug(
		"waiting for blocks...",
		"seenSlot", args.seenSlot,
		"targetSlot", args.targetSlot,
		"requestedSlots", totalRequest,
	)
	importCtx, cancel := context.WithTimeout(ctx, chainTipTimeout)
	defer cancel()
	fetch := cfg.pendingTipFetch
	cfg.pendingTipFetch = nil
	if fetch == nil {
		fetch = startChainTipFetch(ctx, cfg, args)
	}
	defer func() {
		if cfg.pendingTipFetch == nil {
			fetch.cancel()
		}
	}()
	waitCtx := importCtx
	if cfg.safeUpdatePending {
		var stopWait context.CancelFunc
		waitCtx, stopWait = context.WithTimeout(importCtx, sleepForSlotRewakeInterval)
		defer stopWait()
	}

	err = listenToIncomingBlocksUntilANewBlockIsReceived(importCtx, waitCtx, logger, cfg, args, fetch.blocks, fetch.errors)
	if cfg.safeUpdatePending && errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
		if waitCtx.Err() == context.DeadlineExceeded && importCtx.Err() == nil {
			cfg.pendingTipFetch = fetch
		}
		return nil
	}
	if err == nil {
		// The fetch can end before importCtx sees that ctx is done.
		return ctx.Err()
	}
	return err
}
