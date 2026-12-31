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

// Package follower runs derivation against an L1 chain: boot catch-up, the
// watcher-driven loop, and the policy that tells a halt from a retry.
package follower

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez/announce"
	"github.com/erigontech/erigon/eez/config"
	"github.com/erigontech/erigon/eez/deriver"
	"github.com/erigontech/erigon/eez/l1"
	"github.com/erigontech/erigon/eez/seqsig"
	"github.com/erigontech/erigon/execution/chain"
)

var (
	// ErrL1ChainID reports an L1 source on another chain than the
	// configured one.
	ErrL1ChainID = errors.New("L1 source serves another chain")
	// ErrL1Reference reports an L1 whose canonical block differs from the
	// rollupX genesis's L1 reference.
	ErrL1Reference = errors.New("L1 does not hold the genesis's L1 reference")
	// ErrSeedReorged reports an L1 reorg below L1's finalized block at a boot
	// in peers mode.
	ErrSeedReorged = errors.New("L1 reorg below the seed at L1 finality")
	// ErrNotOnL1Chain reports a local chain whose finalized block is not on
	// the chain of the root L1 finalized.
	ErrNotOnL1Chain = errors.New("datadir is not on L1's chain")
	// ErrL1HistoryIncomplete reports L1-only derivation that needs history
	// L1 no longer serves, or did not end holding the root L1 finalized.
	ErrL1HistoryIncomplete = errors.New("L1 history incomplete")
	// ErrUnknownRollup reports an L1 that knows the rollup neither at its
	// finalized block nor at its head while the local chain has history:
	// the rollup id or registry is wrong, or the datadir belongs to another
	// deployment or a reset L1.
	ErrUnknownRollup = errors.New("L1 does not know the rollup of the local chain")
)

// Config tunes a Follower.
type Config struct {
	// Dir holds the reconcile checkpoint; empty keeps none, and so does peers
	// mode.
	Dir string
	// Poll is the interval between L1 head reads.
	Poll time.Duration
	// FinalityEvery is the number of head reads per finality read.
	FinalityEvery int
	// ReorgDepth is the deepest L1 reorg the follower survives.
	ReorgDepth int
	// LogChunk is the widest block range of one log query; zero is
	// l1.LogChunk.
	LogChunk uint64
	// Retry and MaxRetry bound the pause before retrying a failed step,
	// which doubles from Retry up to MaxRetry.
	Retry, MaxRetry time.Duration
	// BootAttempts bounds the consecutive failures boot tolerates; zero
	// retries until a failure halts or ctx ends.
	BootAttempts int
	// Sequencer, when set, supplies the unsafe head: its latest block,
	// read every SequencerPoll, while it descends from the safe block.
	Sequencer     Sequencer
	SequencerPoll time.Duration
	// Heads, when set, delivers the verified heads of the signed-head
	// overlay; the head follows the best of them. It excludes Sequencer.
	Heads <-chan *seqsig.VerifiedHead
	// Fetcher fetches the missing blocks of signed heads from L2 peers;
	// without it only heads whose blocks are local or attached are followed.
	Fetcher BlockFetcher
	// HeadRetry is the interval between retries of the signed heads, zero
	// for the L2 block interval; HeadRequest bounds each peer request that
	// fetches their missing blocks.
	HeadRetry, HeadRequest time.Duration
	// Announcements, when set, has the overlay take only the blocks the
	// sequencer serves a valid App. D.6 announcement for, and keeps those
	// announcements, within the store's window, until L1 finality passes
	// their blocks, for the node to serve.
	Announcements *announce.Store
	// Blobs serves the blobs of blob-backed batches; without it the
	// follower cannot derive them.
	Blobs l1.BlobSource
	// Progress is the interval between info-level progress lines; zero logs
	// none.
	Progress time.Duration
	// Peers, when set, puts the follower in peers mode: boot takes the
	// history below the root L1's finalized block holds from the chain's L2
	// peers, never from L1, and derivation starts at that block.
	Peers *Fetcher
	// LoopBlockLimit is the number of blocks a sync from peers inserts
	// between head moves; zero moves the head once, at the root.
	LoopBlockLimit uint64
	// PeerCount, when set, counts the connected devp2p peers the status
	// reports, in the background at most every PeerRefresh; zero is
	// DefaultConfig's. OverlayPeerCount, when set, counts the overlay's.
	PeerCount        func(ctx context.Context) (uint64, error)
	PeerRefresh      time.Duration
	OverlayPeerCount func() int
	// DropUnsettledTail has Run move the head back to the safe block after
	// boot, before OnHead hears of L1: a restarted composer has lost the
	// batches it had in flight.
	DropUnsettledTail bool
	// OnHead, when set, receives from Run the L1 head boot caught up to, then
	// every new one; derived reports that derivation has reached its parent. It
	// must not block.
	OnHead func(h l1.Header, derived bool)
	// OnL2Head, when set, receives from Run the hash of the head boot ended
	// at, then that of every head the local chain moves to, whichever writer
	// moves it; it must not block.
	OnL2Head func(common.Hash)
}

// DefaultConfig is the reference client's tuning.
var DefaultConfig = Config{
	Poll:          2 * time.Second,
	FinalityEvery: 6,
	ReorgDepth:    l1.DefaultReorgDepth,
	Retry:         2 * time.Second,
	MaxRetry:      30 * time.Second,
	SequencerPoll: time.Second,
	HeadRequest:   2 * time.Second,
	Progress:      30 * time.Second,
	PeerRefresh:   5 * time.Second,
}

// overlayLimit bounds the sequencer blocks one overlay step inserts, and the
// blocks whose announcements it checks again.
const overlayLimit = 256

// Follower derives an EEZ chain from its settlements on L1.
type Follower struct {
	cfg     Config
	l2      *config.L2Config
	reader  l1.ChainReader
	scanner *l1.Scanner
	watcher *l1.Watcher
	chain   deriver.Chain
	watch   *headWatch
	deriver *deriver.Deriver
	overlay *overlay
	heads   *signedHeads
	peers   *peerCount
	funnel  *headFunnel
	logger  log.Logger
	// commands are the other writers' work, which Run performs.
	commands chan command
	// scanned is the last L1 block whose batches were reconciled, target
	// the L1 head to scan to and l1Finalized the latest finalized L1 block.
	scanned, target, l1Finalized uint64
	resumed                      bool
	// floor is L1's finalized block at a boot in peers mode: a reorg below
	// it drops the evidence of the history from peers.
	floor uint64
	// rootRead is the last L1 finalized block whose root finalize read.
	rootRead uint64
	// progress is the state at the last progress line.
	progress progress

	statusMu sync.Mutex
	status   Status
}

// Status is a snapshot of a follower's progress.
type Status struct {
	// L1Scanned is the last L1 block whose settlements are derived,
	// L1Finalized the latest finalized L1 block seen.
	L1Scanned, L1Finalized uint64
	// Cursor is the L2 block the latest settlement ended at; Safe and
	// Finalized are the safe and finalized L2 blocks.
	Cursor, Safe, Finalized uint64
	// Last is the latest derived settlement.
	Last *deriver.Record
	// Mode is where boot takes the history below L1 finality from, and
	// Phase how far the follower is.
	Mode  SyncMode
	Phase Phase
	// Anchor is L1's finalized block and root as boot last read them, nil
	// before.
	Anchor *Anchor
	// Peers and OverlayPeers are the connected devp2p and overlay peers;
	// OverlayPeers is nil without an overlay.
	Peers        uint64
	OverlayPeers *uint64
	// SignedHeads are the latest head of each tracked signing source,
	// highest version first; nil without signed heads.
	SignedHeads []*seqsig.VerifiedHead
	// HeadSource is what moved the head last, empty while nothing has since
	// boot.
	HeadSource HeadSource
}

func (f *Follower) publish() {
	var last *deriver.Record
	if r, ok := f.deriver.Last(); ok {
		last = &r
	}
	f.statusMu.Lock()
	f.status.L1Scanned, f.status.L1Finalized = f.scanned, f.l1Finalized
	f.status.Cursor, f.status.Safe, f.status.Finalized = f.deriver.Cursor(), f.deriver.Safe(), f.deriver.Finalized()
	f.status.Last = last
	s := f.status
	f.statusMu.Unlock()

	f.logProgress(s)

	m := loadMetrics()
	m.l1Head.SetUint64(f.target)
	m.l1Scanned.SetUint64(s.L1Scanned)
	m.l1Finalized.SetUint64(s.L1Finalized)
	m.l1Lag.SetUint64(f.target - min(f.target, s.L1Scanned))
	m.l2Cursor.SetUint64(s.Cursor)
	m.l2Safe.SetUint64(s.Safe)
	m.l2Finalized.SetUint64(s.Finalized)
}

type progress struct {
	at              time.Time
	batches, blocks uint64
}

// logProgress logs s at most every cfg.Progress, with the batches derived
// since the last line and the blocks they carry.
func (f *Follower) logProgress(s Status) {
	now := time.Now()
	if f.cfg.Progress <= 0 || now.Sub(f.progress.at) < f.cfg.Progress {
		return
	}
	batches, blocks := f.deriver.Derived()
	f.logger.Info("[eez] following", "l1Scanned", s.L1Scanned, "l1Head", f.target, "l1Finalized", s.L1Finalized,
		"safe", s.Safe, "finalized", s.Finalized, "batches", batches-f.progress.batches, "blocks", blocks-f.progress.blocks)
	f.progress = progress{at: now, batches: batches, blocks: blocks}
}

// New returns a follower of the EEZ chain cfg, local in chain, settled on
// the L1 that reader serves.
func New(reader l1.ChainReader, chain deriver.Chain, cfg *chain.Config, c Config, logger log.Logger) (*Follower, error) {
	l2, ok := cfg.L2.(*config.L2Config)
	if !ok {
		return nil, fmt.Errorf("chain %s is not an EEZ chain", cfg.ChainName)
	}
	if c.Sequencer != nil && c.Heads != nil {
		return nil, errors.New("a sequencer and signed heads both set the unsafe head")
	}
	dir, mode := c.Dir, SyncL1Only
	if c.Peers != nil {
		// A checkpoint over history from peers would let an L1-only boot
		// skip deriving it.
		dir, mode = "", SyncPeers
	}
	watch := &headWatch{Chain: chain}
	chain = watch
	var funnel *headFunnel
	if c.OnL2Head != nil {
		// Outside the watch, so that a head reaches OnL2Head once the status
		// reports its source.
		funnel = &headFunnel{Chain: chain, sink: c.OnL2Head, logger: logger}
		chain = funnel
	}
	d, err := deriver.New(chain, cfg, dir, c.Blobs, reader, logger)
	if err != nil {
		return nil, err
	}
	scanner := l1.NewScanner(reader, l2.Registry, l2.RollupID)
	if l2.RollupX != nil {
		scanner.UseRollupX()
	}
	if c.LogChunk > 0 {
		scanner.SetChunk(c.LogChunk)
	}
	f := &Follower{
		cfg:      c,
		l2:       l2,
		reader:   reader,
		scanner:  scanner,
		watcher:  l1.NewWatcher(reader, c.ReorgDepth, logger),
		chain:    chain,
		watch:    watch,
		deriver:  d,
		funnel:   funnel,
		logger:   logger,
		commands: make(chan command),
		status:   Status{Mode: mode, Phase: PhaseBooting},
	}
	watch.f = f
	publishPhase(PhaseBooting)
	if c.PeerCount != nil {
		f.peers = &peerCount{count: c.PeerCount, every: cmp.Or(c.PeerRefresh, DefaultConfig.PeerRefresh)}
	}
	if c.Sequencer != nil {
		f.overlay = &overlay{
			seq: c.Sequencer, chain: chain, deriver: d, chainID: cfg.ChainID, store: c.Announcements,
			limit: overlayLimit, logger: logger,
		}
		if c.Announcements != nil {
			// A previous run may have taken blocks without keeping their
			// announcements.
			f.overlay.gap = 1
		}
	}
	if c.Heads != nil {
		f.heads = &signedHeads{
			chain:   chain,
			deriver: d,
			fetcher: c.Fetcher,
			retry:   cmp.Or(c.HeadRetry, time.Duration(l2.BlockInterval)*time.Second),
			request: cmp.Or(c.HeadRequest, DefaultConfig.HeadRequest),
			logger:  logger,
		}
	}
	return f, nil
}

// StepOverlay moves the head toward the unsafe-head source: the sequencer's
// latest block, or the best of the signed heads received.
func (f *Follower) StepOverlay(ctx context.Context) error {
	switch {
	case f.overlay != nil:
		defer f.moving(HeadSequencerRPC)()
		return f.overlay.step(ctx)
	case f.heads != nil:
		defer f.moving(HeadSignedHead)()
		f.drainHeads()
		return f.heads.follow(ctx)
	}
	return nil
}

// drainHeads tracks every signed head received, so that one decision, and
// one fetch, serves the newest.
func (f *Follower) drainHeads() {
	for {
		select {
		case h, ok := <-f.cfg.Heads:
			if !ok {
				return
			}
			f.heads.observe(h)
		default:
			return
		}
	}
}

// trackHeads tracks the signed heads as they arrive, through boot and long
// derivation steps, and wakes the loop to decide on them.
func (f *Follower) trackHeads(ctx context.Context, wake chan<- struct{}) {
	for {
		select {
		case <-ctx.Done():
			return
		case h, ok := <-f.cfg.Heads:
			if !ok {
				return
			}
			f.heads.observe(h)
			select {
			case wake <- struct{}{}:
			default:
			}
		}
	}
}

// stepUnsafe steps the unsafe-head source, which retries on its next step.
func (f *Follower) stepUnsafe(ctx context.Context) {
	if err := f.StepOverlay(ctx); err != nil && ctx.Err() == nil {
		f.logger.Warn("[eez] unsafe head step failed", "event", "eez.node.follower.advance.failed", "err", err)
	}
}

// Deriver is the follower's deriver.
func (f *Follower) Deriver() *deriver.Deriver { return f.deriver }

// dropTail moves the head back to the safe block, logging the transactions
// of the blocks it drops. It runs before Run's loop, which serves HeadTo.
func (f *Follower) dropTail(ctx context.Context) error {
	head, err := f.chain.Head(ctx)
	if err != nil {
		return err
	}
	safe, to := f.deriver.Safe(), head.Number.Uint64()
	if to <= safe {
		return nil
	}
	var txs []common.Hash
	for n := safe + 1; n <= to; n++ {
		b, err := f.chain.BlockByNumber(ctx, n)
		if err != nil {
			return fmt.Errorf("unsettled block %d: %w", n, err)
		}
		for _, tx := range b.Transactions() {
			txs = append(txs, tx.Hash())
		}
	}
	hash, ok, err := f.chain.CanonicalHash(ctx, safe)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("safe block %d is not canonical", safe)
	}
	if err := f.deriver.ForkChoiceTo(ctx, hash); err != nil {
		return err
	}
	f.logger.Warn("[eez] unsettled tail dropped at restart", "event", "eez.follower.unsettled_tail.dropped",
		"from", safe+1, "to", to, "txs", len(txs), "txHashes", txs)
	return nil
}

// Run boots and follows L1 until ctx ends or the follower must halt: on a
// divergence from canonical L1, an L1 reorg it cannot follow, or a boot
// that exhausts BootAttempts. Once booted it also performs the commands of
// the chain's other writers, between its own steps.
func (f *Follower) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var wake chan struct{}
	if f.heads != nil {
		wake = make(chan struct{}, 1)
		go f.trackHeads(ctx, wake)
	}
	if f.peers != nil {
		go f.peers.run(ctx)
	}
	if err := f.Boot(ctx); err != nil {
		return err
	}
	if f.cfg.DropUnsettledTail {
		if err := f.dropTail(ctx); err != nil {
			return err
		}
	}
	if f.funnel != nil {
		f.funnel.start(ctx)
	}
	if f.cfg.OnHead != nil {
		f.cfg.OnHead(f.watcher.Tip(), true)
	}
	events := make(chan l1.Event, 64)
	watched := make(chan error, 1)
	var heads <-chan struct{}
	if n, ok := f.reader.(l1.HeadNotifier); ok {
		var err error
		if heads, err = n.Heads(ctx); err != nil {
			f.logger.Warn("[eez] L1 head notifications unavailable, polling", "err", err)
		}
	}
	go func() { watched <- f.watcher.Run(ctx, f.cfg.Poll, f.cfg.FinalityEvery, heads, events) }()

	var unsafeTick <-chan time.Time
	switch {
	case f.overlay != nil:
		t := time.NewTicker(f.cfg.SequencerPoll)
		defer t.Stop()
		unsafeTick = t.C
	case f.heads != nil:
		t := time.NewTicker(f.heads.retry)
		defer t.Stop()
		unsafeTick = t.C
	}
	var retry <-chan time.Time
	// failing is when the failing streak began, reset when it fails again
	// after a batch derived; derived is the batches derived at its last
	// failure.
	var failing time.Time
	var derived uint64
	// loud reports whether a retry of the failing streak logged above debug
	// level; the recovery logs at debug level after a quiet streak.
	var loud bool
	pause := f.cfg.Retry
	for {
		var err error
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-watched:
			return err
		case e := <-events:
			err = f.Handle(ctx, e)
		case <-retry:
			err = f.Sync(ctx)
		case <-wake:
			f.stepUnsafe(ctx)
			continue
		case <-unsafeTick:
			f.stepUnsafe(ctx)
			continue
		case c := <-f.commands:
			f.perform(ctx, c)
			continue
		}
		if err = f.recover(ctx, err); err != nil {
			if halts(err) {
				return err
			}
			batches, _ := f.deriver.Derived()
			switch {
			case retry == nil:
				failing, loud = time.Now(), false
			case batches != derived:
				// A failure past a derived batch is a new one.
				failing, pause = time.Now(), f.cfg.Retry
			}
			derived = batches
			if f.logRetry("[eez] follower step failed, retrying", err, failing, "event", "eez.deriver.resync.failed", "in", pause) {
				loud = true
			}
			retry, pause = time.After(pause), min(2*pause, f.cfg.MaxRetry)
			continue
		}
		if retry != nil {
			logFn := f.logger.Debug
			if loud {
				logFn = f.logger.Info
			}
			logFn("[eez] follower recovered", "event", "eez.deriver.resync.recovered", "l1Scanned", f.scanned)
		}
		retry, pause = nil, f.cfg.Retry
	}
}

// Boot resumes derivation where the local chain left it and catches up with
// the L1 head, retrying failures that may pass.
func (f *Follower) Boot(ctx context.Context) error {
	defer f.moving(HeadDerivation)()
	pause := f.cfg.Retry
	var failing time.Time
	var derived uint64
	for attempt := 1; ; attempt++ {
		err := f.recover(ctx, f.boot(ctx))
		if err == nil {
			f.setPhase(PhaseFollowing)
		}
		if err == nil || halts(err) || (f.cfg.BootAttempts > 0 && attempt >= f.cfg.BootAttempts) {
			return err
		}
		// An attempt that failed past a derived batch failed anew.
		if batches, _ := f.deriver.Derived(); attempt == 1 || batches != derived {
			failing, pause, derived = time.Now(), f.cfg.Retry, batches
		}
		f.logRetry("[eez] boot catch-up failed, retrying", err, failing, "event", "eez.node.deriver.boot_catch_up.failed", "attempt", attempt, "in", pause)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pause):
		}
		pause = min(2*pause, f.cfg.MaxRetry)
	}
}

func (f *Follower) boot(ctx context.Context) error {
	if err := f.watch.seed(ctx); err != nil {
		return err
	}
	if err := f.executeGenesis(ctx); err != nil {
		return err
	}
	id, err := f.reader.ChainID(ctx)
	if err != nil {
		return err
	}
	if id != f.l2.L1ChainID {
		return fmt.Errorf("%w: chain %d, want %d", ErrL1ChainID, id, f.l2.L1ChainID)
	}
	if err := f.readFinalized(ctx); err != nil {
		return err
	}
	if x := f.l2.RollupX; x != nil {
		if err := f.checkL1Reference(ctx, &x.L1Reference); err != nil {
			return err
		}
	}
	var before *l1.Commitment
	if f.l1Only() {
		if before, err = f.finalizedRoot(ctx); err != nil {
			return err
		}
		if err := f.checkKnown(ctx, before); err != nil {
			return err
		}
	}
	if !f.resumed {
		from, err := f.start(ctx)
		if err != nil {
			return f.historyIncomplete(ctx, err)
		}
		f.scanned, f.resumed = from-1, true
	}
	f.setPhase(PhaseDeriving)
	head, err := f.reader.Head(ctx)
	if err != nil {
		return err
	}
	f.target = head.Number
	if err := f.Sync(ctx); err != nil {
		return err
	}
	if err := f.checkRoot(ctx, before); err != nil {
		return err
	}
	return f.watcher.Seed(ctx, f.scanned)
}

// start seeds derivation and returns the L1 block to scan from.
func (f *Follower) start(ctx context.Context) (uint64, error) {
	if f.cfg.Peers != nil {
		f.logger.Info("[eez] booting the L2 chain", "event", "eez.node.sync.mode", "mode", "peers")
		return f.bootFromPeers(ctx)
	}
	f.logger.Info("[eez] booting the L2 chain", "event", "eez.node.sync.mode", "mode", "l1_only")
	head, err := f.reader.Head(ctx)
	if err != nil {
		return 0, err
	}
	return f.resume(ctx, head.Number)
}

// executeGenesis executes the genesis of a chain still at it, which a node
// writes without the state that block building, derivation and witness pins
// read. A genesis whose gas limit is not the l2 section's fails it: every
// block's gas limit is the genesis one.
func (f *Follower) executeGenesis(ctx context.Context) error {
	genesis, err := f.chain.HeaderByNumber(ctx, 0)
	if err != nil {
		return err
	}
	if genesis == nil {
		return errors.New("no L2 genesis block")
	}
	if err := f.l2.CheckGenesisGasLimit(genesis.GasLimit); err != nil {
		return err
	}
	head, err := f.chain.Head(ctx)
	if err != nil {
		return err
	}
	if head.Number.Sign() > 0 {
		return nil
	}
	return f.deriver.ForkChoiceTo(ctx, head.Hash())
}

// resume seeds the deriver and returns the L1 block to scan from: the
// checkpoint's when L1 and the local chain still hold it, else the newest
// settlement whose block the local chain holds, else the deploy block.
func (f *Follower) resume(ctx context.Context, head uint64) (uint64, error) {
	r, err := f.checkpointSeed(ctx)
	if err != nil {
		return 0, err
	}
	if r != nil {
		f.logger.Info("[eez] resuming from checkpoint", "l1Block", r.L1Block, "l2Block", r.LastL2Block)
		return r.L1Block, f.seed(ctx, r)
	}
	deploy := f.l2.RegistryDeployBlock
	if r, err = deriver.FindResumePoint(ctx, f.reader, f.l2.Registry, f.l2.RollupID, deploy, head, f.chain.CanonicalNumber); err != nil {
		return 0, err
	}
	if r != nil {
		f.logger.Info("[eez] resuming from local settled block", "l1Block", r.L1Block, "l2Block", r.LastL2Block)
		return r.L1Block, f.seed(ctx, r)
	}
	f.logger.Info("[eez] deriving from the registry deploy block", "l1Block", deploy)
	return max(deploy, 1), nil
}

// checkL1Reference checks that L1 finalized the rollupX genesis's L1
// reference: its canonical block at the reference's number has the
// reference's hash, timestamp and mixHash.
func (f *Follower) checkL1Reference(ctx context.Context, ref *config.L1Reference) error {
	if f.l1Finalized < ref.Number {
		return fmt.Errorf("L1 finalized block %d is below the genesis's L1 reference %d", f.l1Finalized, ref.Number)
	}
	h, err := f.reader.HeaderByNumber(ctx, ref.Number)
	if err != nil {
		return err
	}
	if h.Hash != ref.Hash || h.Time != ref.Timestamp || h.MixDigest != ref.PrevRandao {
		return fmt.Errorf("%w: block %d is %x at time %d with mixHash %x", ErrL1Reference, ref.Number, h.Hash, h.Time, h.MixDigest)
	}
	return nil
}

// seed starts the deriver after r, with its L1 block's timestamp and mixHash.
func (f *Follower) seed(ctx context.Context, r *deriver.Record) error {
	h, err := f.reader.HeaderByHash(ctx, r.L1BlockHash)
	if err != nil {
		return err
	}
	r.L1Time, r.L1MixDigest = h.Time, h.MixDigest
	return f.deriver.Seed(ctx, *r)
}

// checkpointSeed returns the checkpoint's settlement when L1 and the local
// chain still hold it. A checkpoint that cannot be read is not used.
func (f *Follower) checkpointSeed(ctx context.Context) (*deriver.Record, error) {
	// Peers mode keeps none: one an L1-only run left may lie below the
	// history L1 still serves.
	if f.cfg.Dir == "" || f.cfg.Peers != nil {
		return nil, nil
	}
	cp, err := deriver.LoadCheckpoint(f.cfg.Dir)
	if err != nil {
		f.logger.Warn("[eez] checkpoint unreadable", "err", err)
		return nil, nil
	}
	if cp == nil {
		return nil, nil
	}
	var canonicalL1, localL2 *common.Hash
	if h, err := f.reader.HeaderByNumber(ctx, cp.L1Block); err == nil {
		canonicalL1 = &h.Hash
	} else if !errors.Is(err, l1.ErrNotFound) {
		return nil, err
	}
	if h, ok, err := f.chain.CanonicalHash(ctx, cp.L2Cursor); err != nil {
		return nil, err
	} else if ok {
		localL2 = &h
	}
	if err := cp.UsableWith(canonicalL1, localL2); err != nil {
		f.logger.Info("[eez] checkpoint unusable", "err", err)
		return nil, nil
	}
	return &deriver.Record{L1Block: cp.L1Block, L1BlockHash: cp.L1BlockHash, TxHash: cp.TxHash, LastL2Block: cp.L2Cursor}, nil
}

// Handle applies an L1 event.
func (f *Follower) Handle(ctx context.Context, e l1.Event) error {
	switch e := e.(type) {
	case l1.NewHead:
		f.target = max(f.target, e.Head.Number)
		if f.cfg.OnHead != nil {
			f.cfg.OnHead(e.Head, f.scanned+1 >= e.Head.Number)
		}
	case l1.Reorg:
		f.logger.Info("[eez] L1 reorg", "event", "eez.l1_watcher.reorg.detected", "ancestor", e.Ancestor.Number, "oldHead", e.OldHead.Number)
		if err := f.rewind(ctx, e.Ancestor.Number); err != nil {
			return err
		}
		f.target = e.Ancestor.Number
	case l1.Finalized:
		f.l1Finalized = max(f.l1Finalized, e.Head.Number)
	}
	return f.Sync(ctx)
}

// Sync reconciles the batches of the L1 blocks up to the target and applies
// L1 finality. A block L1 no longer serves stops L1-only derivation, as at
// boot.
func (f *Follower) Sync(ctx context.Context) error {
	return f.historyIncomplete(ctx, f.sync(ctx))
}

func (f *Follower) sync(ctx context.Context) error {
	defer f.moving(HeadDerivation)()
	defer f.publish()
	defer loadMetrics().sync.ObserveDuration(time.Now())
	if !f.resumed {
		if err := f.resumeAgain(ctx); err != nil {
			return err
		}
	}
	if err := f.revalidate(ctx); err != nil {
		return err
	}
	for f.scanned < f.target {
		batches, reached, err := f.scanner.Scan(ctx, f.scanned+1, f.target)
		if err != nil {
			return err
		}
		// One L1 block at a time keeps the status, the metrics and the
		// progress line current through a long range.
		for len(batches) > 0 {
			n := 1
			for n < len(batches) && batches[n].L1Block == batches[0].L1Block {
				n++
			}
			if err := f.deriver.Reconcile(ctx, batches[:n]); err != nil {
				return err
			}
			batches = batches[n:]
			f.publish()
		}
		f.scanned = reached
		// Finality applied per range advances the finalized block and
		// prunes the index through a long catch-up.
		if err := f.readFinalized(ctx); err != nil {
			return err
		}
		if err := f.finalize(ctx); err != nil {
			return err
		}
		f.publish()
	}
	return f.finalize(ctx)
}

// finalize applies L1's finalized block. Past a restart, the rebuilt index
// holds no settlement at or below it until L1 finalizes the resume point;
// meanwhile the finalized block is the parent of the root L1's finalized
// block holds, read once per L1 finalized block, again at the next step
// after a failed read.
func (f *Follower) finalize(ctx context.Context) error {
	if err := f.deriver.OnFinalized(ctx, f.l1Finalized); err != nil {
		return err
	}
	if f.l2.RollupX != nil || f.l1Finalized == f.rootRead || f.deriver.Settles(f.l1Finalized) {
		return nil
	}
	c, err := l1.FinalizedCommitment(ctx, f.reader, f.l2.Registry, f.l2.RollupID)
	switch {
	case err == nil && c.Outcome == l1.CommitmentWait:
		f.logger.Debug("[eez] L1's finalized root is unreadable; read again at the next step", "l1Finalized", f.l1Finalized, "cause", c.Cause)
		return ctx.Err()
	case err != nil || c.Outcome != l1.CommitmentAnchor:
		f.rootRead = f.l1Finalized
		f.logger.Debug("[eez] L1's finalized root names no block; finalized waits for a settlement", "l1Finalized", f.l1Finalized, "err", err)
		return ctx.Err()
	}
	number, ok, err := f.chain.CanonicalNumber(ctx, c.Root)
	if err != nil {
		return err
	}
	f.rootRead = f.l1Finalized
	if !ok {
		return nil
	}
	return f.deriver.RaiseFinalized(ctx, number)
}

// readFinalized reads the latest finalized L1 block; there is none until L1
// finalizes one.
func (f *Follower) readFinalized(ctx context.Context) error {
	h, err := f.reader.Finalized(ctx)
	if errors.Is(err, l1.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	f.l1Finalized = max(f.l1Finalized, h.Number)
	return nil
}

// revalidate rewinds to below the latest settlement whose L1 block is no
// longer canonical, which a reorg the watcher did not see can leave.
func (f *Follower) revalidate(ctx context.Context) error {
	r, ok := f.deriver.Last()
	if !ok {
		return nil
	}
	h, err := f.reader.HeaderByNumber(ctx, r.L1Block)
	if err != nil && !errors.Is(err, l1.ErrNotFound) {
		return err
	}
	if err == nil && h.Hash == r.L1BlockHash {
		return nil
	}
	return f.rewind(ctx, r.L1Block-1)
}

// rewind drops what derivation took from the L1 blocks above ancestor.
func (f *Follower) rewind(ctx context.Context, ancestor uint64) error {
	defer f.moving(HeadDerivation)()
	defer f.publish()
	loadMetrics().reorgs.Inc()
	f.scanned = min(f.scanned, ancestor)
	err := f.deriver.OnReorg(ctx, ancestor)
	if !errors.Is(err, deriver.ErrResumeReorged) {
		return err
	}
	if f.cfg.Peers != nil && ancestor < f.floor {
		return fmt.Errorf("%w: L1 reorg to block %d, below L1 block %d, finalized at boot", ErrSeedReorged, ancestor, f.floor)
	}
	f.logger.Info("[eez] L1 reorg dropped the resume point, resuming again", "ancestor", ancestor)
	f.resumed = false
	return f.resumeAgain(ctx)
}

// resumeAgain seeds derivation again after a reorg dropped its resume point,
// and moves the head back to the new one.
func (f *Follower) resumeAgain(ctx context.Context) error {
	head, err := f.reader.Head(ctx)
	if err != nil {
		return err
	}
	from, err := f.resume(ctx, head.Number)
	if err != nil {
		return err
	}
	if err := f.deriver.Retreat(ctx); err != nil {
		return err
	}
	f.scanned, f.resumed = from-1, true
	return nil
}

// recover turns a divergence found on an L1 block that is no longer
// canonical into a rewind: the evidence is gone, not contradicted.
func (f *Follower) recover(ctx context.Context, err error) error {
	var div *deriver.DivergenceError
	if !errors.As(err, &div) {
		return err
	}
	loadMetrics().divergences.Inc()
	h, herr := f.reader.HeaderByNumber(ctx, div.L1Block)
	if herr != nil && !errors.Is(herr, l1.ErrNotFound) {
		// Canonicality unknown: retry rather than halt.
		return fmt.Errorf("%w (L1 block %d unreadable: %w)", retryable{err}, div.L1Block, herr)
	}
	if herr == nil && h.Hash == div.L1BlockHash {
		f.logger.Crit("[eez] local chain diverged from L1", "event", div.Event, "err", err)
		return err
	}
	f.logger.Warn("[eez] divergence on a reorged L1 block, rewinding", "l1Block", div.L1Block, "err", err)
	if err := f.rewind(ctx, div.L1Block-1); err != nil {
		return err
	}
	return retryable{err}
}

// A beacon node serves the blobs of a slot seconds after the L1 execution
// node has its block: retries of a missing blob log at debug level for
// blobQuiet, then at warning level, and at error level after blobGrace.
const (
	blobQuiet = 30 * time.Second
	blobGrace = time.Minute
)

// logRetry logs err, failing since failing, before a retry, and reports
// whether it logged above debug level. A lost blob, or one missing for over
// blobGrace, logs at error level, since derivation cannot pass it until an
// operator supplies it.
func (f *Follower) logRetry(msg string, err error, failing time.Time, ctx ...any) bool {
	logFn, loud := f.logger.Warn, true
	switch missing := errors.Is(err, l1.ErrBlobUnavailable); {
	case errors.Is(err, l1.ErrBlobLost), missing && time.Since(failing) > blobGrace:
		logFn = f.logger.Error
	case missing && time.Since(failing) <= blobQuiet:
		logFn, loud = f.logger.Debug, false
	}
	logFn(msg, append(ctx, "err", err)...)
	return loud
}

// retryable marks an error whose cause may pass.
type retryable struct{ error }

// halts reports whether err stops the follower.
func halts(err error) bool {
	if _, ok := errors.AsType[retryable](err); ok {
		return false
	}
	return errors.Is(err, deriver.ErrDiverged) || errors.Is(err, deriver.ErrFinalizedReorged) ||
		errors.Is(err, l1.ErrReorgTooDeep) || errors.Is(err, l1.ErrFinalityViolation) ||
		errors.Is(err, l1.ErrUndecodable) || errors.Is(err, l1.ErrUnsupported) || errors.Is(err, ErrL1ChainID) || errors.Is(err, ErrL1Reference) ||
		errors.Is(err, ErrSeedReorged) || errors.Is(err, ErrNotOnL1Chain) || errors.Is(err, ErrL1HistoryIncomplete) ||
		errors.Is(err, l1.ErrNoStateReads) || errors.Is(err, l1.ErrZeroRoot) || errors.Is(err, l1.ErrNotRollups) ||
		errors.Is(err, ErrPeerHistoryRefused) || errors.Is(err, ErrUnknownRollup)
}
