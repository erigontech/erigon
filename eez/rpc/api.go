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

// Package rpc serves the eez JSON-RPC namespace and renders the EEZ system
// transaction types.
package rpc

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/eez/announce"
	"github.com/erigontech/erigon/eez/attester"
	"github.com/erigontech/erigon/eez/compose"
	"github.com/erigontech/erigon/eez/composer"
	"github.com/erigontech/erigon/eez/deriver"
	"github.com/erigontech/erigon/eez/follower"
	"github.com/erigontech/erigon/eez/protocol"
	"github.com/erigontech/erigon/eez/sequencer"
	"github.com/erigontech/erigon/eez/witness"
	"github.com/erigontech/erigon/execution/types"
	erigonrpc "github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/ethapi"
)

// Namespace is the namespace of the EEZ API.
const Namespace = "eez"

var (
	// ErrNoFollower reports a node that runs no follower.
	ErrNoFollower = errors.New("no EEZ follower runs in this node")
	// ErrNoSequencer reports a node that runs no sequencer.
	ErrNoSequencer = errors.New("no EEZ sequencer runs in this node")
	// ErrNoAttester reports a process that runs no attester.
	ErrNoAttester = errors.New("no EEZ attester runs in this process")
	// ErrNoComposer reports a node that runs no composer.
	ErrNoComposer = errors.New("no EEZ composer runs in this node")
	// ErrNoWitnesses reports a node that serves no witnesses: one without a
	// sequencer or the debug namespace.
	ErrNoWitnesses = errors.New("no EEZ witnesses served: they need a sequencer and the debug namespace")
)

var registerOnce sync.Once

// Register renders the system transaction types as the reference clients
// do: the transaction body, the gas, and zero gas price and signature. Type
// 0x45 keeps yParity and an empty access list, type 0x46 yParity. Their
// sourceHash, version and blocks fields are not rendered. The types must be
// registered first.
func Register() {
	registerOnce.Do(func() {
		ethapi.RegisterTxRenderer(protocol.SystemTxType, func(_ types.Transaction, r *ethapi.RPCTransaction) {
			r.GasPrice = new(hexutil.U256)
			r.MaxFeePerGas, r.MaxPriorityFeePerGas, r.YParity, r.Accesses = nil, nil, nil, nil
		})
		ethapi.RegisterTxRenderer(protocol.NativeTxType, func(_ types.Transaction, r *ethapi.RPCTransaction) {
			r.GasPrice = new(hexutil.U256)
			r.MaxFeePerGas, r.MaxPriorityFeePerGas = nil, nil
		})
		ethapi.RegisterTxRenderer(protocol.HistoryTxType, func(_ types.Transaction, r *ethapi.RPCTransaction) {
			r.GasPrice = new(hexutil.U256)
			r.MaxFeePerGas, r.MaxPriorityFeePerGas, r.Accesses = nil, nil, nil
		})
	})
}

// API serves the eez namespace.
type API struct {
	follower      atomic.Pointer[follower.Follower]
	sequencer     atomic.Pointer[sequencer.Sequencer]
	witnesses     atomic.Pointer[witness.Store]
	announcements atomic.Pointer[announce.Store]
	events        atomic.Pointer[Events]
	composer      atomic.Pointer[composerSource]
	settlement    atomic.Pointer[composer.Settlement]

	attestersMu sync.Mutex
	attesters   []*attester.Service
}

type composerSource struct {
	c    *composer.Composer
	link *compose.Client
}

// NewAPI returns an API with no follower attached.
func NewAPI() *API { return &API{} }

// Attach makes the API report on f.
func (a *API) Attach(f *follower.Follower) { a.follower.Store(f) }

// AttachSequencer makes the API report on s.
func (a *API) AttachSequencer(s *sequencer.Sequencer) { a.sequencer.Store(s) }

// AttachWitnesses makes the API serve the witnesses of s.
func (a *API) AttachWitnesses(s *witness.Store) { a.witnesses.Store(s) }

// AttachAnnouncements makes the API serve the announcements of s.
func (a *API) AttachAnnouncements(s *announce.Store) { a.announcements.Store(s) }

// AttachEvents makes the API stream the events of e.
func (a *API) AttachEvents(e *Events) { a.events.Store(e) }

// AttachComposer makes the API report on c and its compose.v1 link, nil
// for a composer in the sequencer's process.
func (a *API) AttachComposer(c *composer.Composer, link *compose.Client) {
	a.composer.Store(&composerSource{c: c, link: link})
}

// AttachSettlement makes eez_sequencerStatus report the batches s posts.
func (a *API) AttachSettlement(s *composer.Settlement) { a.settlement.Store(s) }

// AttachAttester makes the API report on s, together with the services of
// the same attester attached before: a node serves its own composer and the
// others apart.
func (a *API) AttachAttester(s *attester.Service) {
	a.attestersMu.Lock()
	defer a.attestersMu.Unlock()
	a.attesters = append(a.attesters, s)
}

// served declares the methods of the namespace; the setters above stay off
// the wire.
type served interface {
	FollowerStatus(context.Context) (*FollowerStatus, error)
	Settlement(context.Context, hexutil.Uint64) (*Settlement, error)
	SequencerStatus(context.Context) (*SequencerStatus, error)
	ComposerStatus(context.Context) (*ComposerStatus, error)
	AttesterStatus(context.Context) (*AttesterStatus, error)
	ExecutionWitnessByNumber(context.Context, hexutil.Uint64) (json.RawMessage, error)
	GetUnsafeBlockAnnouncement(context.Context, hexutil.Uint64) (*hexutil.Bytes, error)
	DecodeBatch(context.Context, hexutil.Bytes) (*Batch, error)
	Events(context.Context, *EventsOptions) (*erigonrpc.Subscription, error)
}

// API returns the RPC registration of a.
func (a *API) API() erigonrpc.API {
	return erigonrpc.API{Namespace: Namespace, Version: "1.0", Service: a, Public: true, Iface: reflect.TypeFor[served]()}
}

// Settlement is a batch settlement on L1 and the L2 block it ended at.
type Settlement struct {
	L1Block     hexutil.Uint64 `json:"l1Block"`
	L1BlockHash common.Hash    `json:"l1BlockHash"`
	TxHash      common.Hash    `json:"txHash"`
	L2Block     hexutil.Uint64 `json:"l2Block"`
}

func settlement(r deriver.Record) *Settlement {
	return &Settlement{L1Block: hexutil.Uint64(r.L1Block), L1BlockHash: r.L1BlockHash, TxHash: r.TxHash, L2Block: hexutil.Uint64(r.LastL2Block)}
}

// Anchor is L1's finalized block and the rollup's root there, as the
// follower's boot read them. Root is null when the rollup is not registered
// at that block, l2Block until the local chain holds the root.
type Anchor struct {
	L1Block     hexutil.Uint64  `json:"l1Block"`
	L1BlockHash common.Hash     `json:"l1BlockHash"`
	Root        *common.Hash    `json:"root"`
	L2Block     *hexutil.Uint64 `json:"l2Block"`
}

// SignedHead is the latest head of a signing source: a signer and the
// epoch its signing process started at.
type SignedHead struct {
	Signer  common.Address `json:"signer"`
	EpochMs hexutil.Uint64 `json:"epochMs"`
	Counter hexutil.Uint64 `json:"counter"`
	Number  hexutil.Uint64 `json:"number"`
	Hash    common.Hash    `json:"hash"`
}

// FollowerStatus is the result of eez_followerStatus. OverlayPeers and
// SignedHeads are null without the signed-head overlay, HeadSource while
// nothing has moved the head since boot.
type FollowerStatus struct {
	L1Scanned      hexutil.Uint64       `json:"l1Scanned"`
	L1Finalized    hexutil.Uint64       `json:"l1Finalized"`
	Cursor         hexutil.Uint64       `json:"cursor"`
	Safe           hexutil.Uint64       `json:"safe"`
	Finalized      hexutil.Uint64       `json:"finalized"`
	LastSettlement *Settlement          `json:"lastSettlement"`
	SyncMode       follower.SyncMode    `json:"syncMode"`
	Phase          follower.Phase       `json:"phase"`
	Anchor         *Anchor              `json:"anchor"`
	Peers          hexutil.Uint64       `json:"peers"`
	OverlayPeers   *hexutil.Uint64      `json:"overlayPeers"`
	SignedHeads    []SignedHead         `json:"signedHeads"`
	HeadSource     *follower.HeadSource `json:"headSource"`
}

// FollowerStatus is eez_followerStatus: how far the follower derived, where
// it takes its history and its head from, and its peers.
func (a *API) FollowerStatus(context.Context) (*FollowerStatus, error) {
	f := a.follower.Load()
	if f == nil {
		return nil, ErrNoFollower
	}
	s := f.Status()
	out := &FollowerStatus{
		L1Scanned:   hexutil.Uint64(s.L1Scanned),
		L1Finalized: hexutil.Uint64(s.L1Finalized),
		Cursor:      hexutil.Uint64(s.Cursor),
		Safe:        hexutil.Uint64(s.Safe),
		Finalized:   hexutil.Uint64(s.Finalized),
		SyncMode:    s.Mode,
		Phase:       s.Phase,
		Peers:       hexutil.Uint64(s.Peers),
	}
	if s.Last != nil {
		out.LastSettlement = settlement(*s.Last)
	}
	if anchor := s.Anchor; anchor != nil {
		out.Anchor = &Anchor{L1Block: hexutil.Uint64(anchor.L1Block), L1BlockHash: anchor.L1BlockHash, Root: anchor.Root}
		if anchor.L2Block != nil {
			n := hexutil.Uint64(*anchor.L2Block)
			out.Anchor.L2Block = &n
		}
	}
	if s.OverlayPeers != nil {
		n := hexutil.Uint64(*s.OverlayPeers)
		out.OverlayPeers = &n
	}
	if s.SignedHeads != nil {
		out.SignedHeads = make([]SignedHead, len(s.SignedHeads))
		for i, h := range s.SignedHeads {
			out.SignedHeads[i] = SignedHead{
				Signer:  h.Signer,
				EpochMs: hexutil.Uint64(h.Head.EpochMs),
				Counter: hexutil.Uint64(h.Head.Counter),
				Number:  hexutil.Uint64(h.Head.Number),
				Hash:    h.Head.BlockHash,
			}
		}
	}
	if s.HeadSource != "" {
		out.HeadSource = &s.HeadSource
	}
	return out, nil
}

// Settlement is eez_settlement: the settlement that settled L2 block
// number, null for genesis, while none has, and when it predates the
// follower's start or the latest finalized settlement.
func (a *API) Settlement(_ context.Context, number hexutil.Uint64) (*Settlement, error) {
	f := a.follower.Load()
	if f == nil {
		return nil, ErrNoFollower
	}
	r, ok := f.Deriver().Settlement(uint64(number))
	if !ok || number == 0 {
		return nil, nil
	}
	return settlement(r), nil
}

// BlockRef names a block.
type BlockRef struct {
	Number hexutil.Uint64 `json:"number"`
	Hash   common.Hash    `json:"hash"`
}

// SequencerStatus is the result of eez_sequencerStatus.
type SequencerStatus struct {
	// Live, Future and Sync count the blocks produced since start.
	Live   hexutil.Uint64 `json:"live"`
	Future hexutil.Uint64 `json:"future"`
	Sync   hexutil.Uint64 `json:"sync"`
	// LastProduced is the latest produced block, null before any.
	LastProduced *BlockRef `json:"lastProduced"`
	// SyncHeight is the Sync block of the latest trigger.
	SyncHeight hexutil.Uint64 `json:"syncHeight"`
	// OffGridSkips counts the consecutive Sync blocks skipped off the grid.
	OffGridSkips hexutil.Uint64 `json:"offGridSkips"`
	// Batches are those the sequencer posted, from their sending until L1
	// finalizes them or recovery takes them; null when it posts none.
	Batches []BatchStatus `json:"batches"`
}

// BatchStatus is a batch a sequencer posted.
type BatchStatus struct {
	To   hexutil.Uint64 `json:"to"`
	Post common.Hash    `json:"post"`
	// L1Block is the L1 block it was sent for, null before it was.
	L1Block *hexutil.Uint64 `json:"l1Block"`
	// State is pending, settled, settled_partially or failed.
	State string `json:"state"`
}

func batchState(r composer.Resolution) string {
	switch r {
	case composer.Settled:
		return "settled"
	case composer.SettledPartial:
		return "settled_partially"
	case composer.Failed, composer.Dropped:
		return "failed"
	}
	return "pending"
}

// SequencerStatus is eez_sequencerStatus: what the sequencer produced.
func (a *API) SequencerStatus(context.Context) (*SequencerStatus, error) {
	s := a.sequencer.Load()
	if s == nil {
		return nil, ErrNoSequencer
	}
	st := s.Status()
	out := &SequencerStatus{
		Live:         hexutil.Uint64(st.Produced[sequencer.Live]),
		Future:       hexutil.Uint64(st.Produced[sequencer.Future]),
		Sync:         hexutil.Uint64(st.Produced[sequencer.Sync]),
		SyncHeight:   hexutil.Uint64(st.SyncHeight),
		OffGridSkips: hexutil.Uint64(st.OffGridSkips),
	}
	if st.Last != nil {
		out.LastProduced = &BlockRef{Number: hexutil.Uint64(st.Last.Number.Uint64()), Hash: st.Last.Hash()}
	}
	if settlement := a.settlement.Load(); settlement != nil {
		out.Batches = []BatchStatus{}
		for _, b := range settlement.Batches() {
			bs := BatchStatus{To: hexutil.Uint64(b.Height), Post: b.Post, State: batchState(b.Resolution)}
			if b.Target != 0 {
				n := hexutil.Uint64(b.Target)
				bs.L1Block = &n
			}
			out.Batches = append(out.Batches, bs)
		}
	}
	return out, nil
}

// HeldStatus is what a composer holds of one direction.
type HeldStatus struct {
	Queued   hexutil.Uint64 `json:"queued"`
	InFlight hexutil.Uint64 `json:"inFlight"`
	// OldestMs is the age of the oldest, null when none is held.
	OldestMs *hexutil.Uint64 `json:"oldestMs"`
}

// HeldPool is what a composer holds.
type HeldPool struct {
	Inbound  HeldStatus `json:"inbound"`
	Outbound HeldStatus `json:"outbound"`
}

// TicketTaken is a ticket a composer process took.
type TicketTaken struct {
	ID        hexutil.Uint64 `json:"id"`
	Kind      string         `json:"kind"`
	Parent    hexutil.Uint64 `json:"parent"`
	Timestamp hexutil.Uint64 `json:"timestamp"`
	AgeMs     hexutil.Uint64 `json:"ageMs"`
}

// ComposeLink is a composer process's compose.v1 link to its sequencer.
type ComposeLink struct {
	Target   string `json:"target"`
	Instance string `json:"instance"`
	Name     string `json:"name"`
	// State is connecting, connected, disconnected or refused, SinceMs the
	// time since it entered it.
	State      string         `json:"state"`
	SinceMs    hexutil.Uint64 `json:"sinceMs"`
	LastTicket *TicketTaken   `json:"lastTicket"`
}

// SyncSlotStatus is the latest rich Sync ticket a composer answered.
type SyncSlotStatus struct {
	Number    hexutil.Uint64 `json:"number"`
	Timestamp hexutil.Uint64 `json:"timestamp"`
	Ticket    hexutil.Uint64 `json:"ticket"`
	// Outcome is built, nothing, late, not_ready or failed.
	Outcome string         `json:"outcome"`
	Held    hexutil.Uint64 `json:"held"`
	AgeMs   hexutil.Uint64 `json:"ageMs"`
}

// ComposerStatus is the result of eez_composerStatus. Link is null for a
// composer in the sequencer's process, LastSyncSlot before its first.
type ComposerStatus struct {
	Held         HeldPool        `json:"held"`
	Link         *ComposeLink    `json:"link"`
	LastSyncSlot *SyncSlotStatus `json:"lastSyncSlot"`
}

func ageMs(t time.Time, now time.Time) hexutil.Uint64 {
	return hexutil.Uint64(max(now.Sub(t), 0).Milliseconds())
}

func heldStatus(c composer.HeldCount, now time.Time) HeldStatus {
	s := HeldStatus{Queued: hexutil.Uint64(c.Queued), InFlight: hexutil.Uint64(c.InFlight)}
	if !c.Oldest.IsZero() {
		age := ageMs(c.Oldest, now)
		s.OldestMs = &age
	}
	return s
}

// ComposerStatus is eez_composerStatus: what the composer holds, its link to
// the sequencer and its latest Sync slot.
func (a *API) ComposerStatus(context.Context) (*ComposerStatus, error) {
	src := a.composer.Load()
	if src == nil {
		return nil, ErrNoComposer
	}
	now := time.Now()
	st := src.c.Status()
	out := &ComposerStatus{Held: HeldPool{Inbound: heldStatus(st.Held[composer.Inbound], now), Outbound: heldStatus(st.Held[composer.Outbound], now)}}
	if src.link != nil {
		l := src.link.Link()
		out.Link = &ComposeLink{Target: l.Target, Instance: l.Instance.String(), Name: l.Name, State: string(l.State), SinceMs: ageMs(l.Since, now)}
		if tk := l.Ticket; tk != nil {
			out.Link.LastTicket = &TicketTaken{ID: hexutil.Uint64(tk.ID), Kind: tk.Kind, Parent: hexutil.Uint64(tk.Parent), Timestamp: hexutil.Uint64(tk.Timestamp), AgeMs: ageMs(tk.Taken, now)}
		}
	}
	if s := st.SyncSlot; s != nil {
		out.LastSyncSlot = &SyncSlotStatus{Number: hexutil.Uint64(s.Number), Timestamp: hexutil.Uint64(s.Time), Ticket: hexutil.Uint64(s.Ticket), Outcome: string(s.Outcome), Held: hexutil.Uint64(s.Held), AgeMs: ageMs(s.Answered, now)}
	}
	return out, nil
}

// ExecutionWitnessByNumber is eez_executionWitnessByNumber: the execution
// witness of the produced canonical block number, in the shape of
// debug_executionWitness with the removal closure; null when the store holds
// none for it.
func (a *API) ExecutionWitnessByNumber(ctx context.Context, number hexutil.Uint64) (json.RawMessage, error) {
	f, s := a.follower.Load(), a.witnesses.Load()
	if f == nil || s == nil {
		return nil, ErrNoWitnesses
	}
	hash, ok, err := f.CanonicalHash(ctx, uint64(number))
	if err != nil || !ok {
		return nil, err
	}
	return s.Get(ctx, uint64(number), hash)
}

// GetUnsafeBlockAnnouncement is eez_getUnsafeBlockAnnouncement: the App. D.6
// announcement of the produced canonical block number; null when the node
// keeps none for it.
func (a *API) GetUnsafeBlockAnnouncement(ctx context.Context, number hexutil.Uint64) (*hexutil.Bytes, error) {
	f, s := a.follower.Load(), a.announcements.Load()
	if f == nil || s == nil {
		return nil, nil
	}
	hash, ok, err := f.CanonicalHash(ctx, uint64(number))
	if err != nil || !ok {
		return nil, err
	}
	env, err := s.Get(ctx, uint64(number), hash)
	if err != nil || env == nil {
		return nil, err
	}
	return (*hexutil.Bytes)(&env), nil
}

// DecodeBatch is eez_decodeBatch: the batch a postAndVerifyBatch input
// posts.
func (a *API) DecodeBatch(_ context.Context, input hexutil.Bytes) (*Batch, error) {
	return DecodeBatch(input)
}

// Events is eez_subscribe("events"): the node's eez.* events, from the one
// after options.after on, as options filters them.
func (a *API) Events(ctx context.Context, options *EventsOptions) (*erigonrpc.Subscription, error) {
	e := a.events.Load()
	if e == nil {
		return nil, ErrNoEvents
	}
	return e.subscribe(ctx, options)
}

// AttesterSessions counts an attester's sessions.
type AttesterSessions struct {
	// Bound are bound to a stream, Retained kept for Resume.
	Bound    hexutil.Uint64 `json:"bound"`
	Retained hexutil.Uint64 `json:"retained"`
}

// AttestedWindow is the latest window an attester found valid.
type AttestedWindow struct {
	From hexutil.Uint64 `json:"from"`
	To   hexutil.Uint64 `json:"to"`
	// Hash is its public-inputs hash.
	Hash   common.Hash    `json:"hash"`
	Signed bool           `json:"signed"`
	AgeMs  hexutil.Uint64 `json:"ageMs"`
}

// AttesterStatus is the result of eez_attesterStatus. Attester is null in
// shadow mode, LastWindow before the first.
type AttesterStatus struct {
	RollupID         hexutil.Uint64            `json:"rollupId"`
	ProofSystem      common.Address            `json:"proofSystem"`
	Attester         *common.Address           `json:"attester"`
	Shadow           bool                      `json:"shadow"`
	Sessions         AttesterSessions          `json:"sessions"`
	BlocksValidated  hexutil.Uint64            `json:"blocksValidated"`
	WindowsValidated hexutil.Uint64            `json:"windowsValidated"`
	WindowsSigned    hexutil.Uint64            `json:"windowsSigned"`
	LastWindow       *AttestedWindow           `json:"lastWindow"`
	Rejections       map[string]hexutil.Uint64 `json:"rejections"`
}

// AttesterStatus is eez_attesterStatus: the attester's profile and what it
// validated, signed and rejected since it started, for this node's composer
// and for others.
func (a *API) AttesterStatus(context.Context) (*AttesterStatus, error) {
	a.attestersMu.Lock()
	services := slices.Clone(a.attesters)
	a.attestersMu.Unlock()
	if len(services) == 0 {
		return nil, ErrNoAttester
	}
	out := &AttesterStatus{Rejections: map[string]hexutil.Uint64{}}
	var last *attester.Window
	for _, s := range services {
		st := s.Status()
		out.RollupID, out.ProofSystem, out.Attester, out.Shadow = hexutil.Uint64(st.RollupID), st.ProofSystem, st.Attester, st.Attester == nil
		out.Sessions.Bound += hexutil.Uint64(st.Bound)
		out.Sessions.Retained += hexutil.Uint64(st.Retained)
		out.BlocksValidated += hexutil.Uint64(st.BlocksValidated)
		out.WindowsValidated += hexutil.Uint64(st.WindowsValidated)
		out.WindowsSigned += hexutil.Uint64(st.WindowsSigned)
		for code, n := range st.Rejections {
			out.Rejections[code.String()] += hexutil.Uint64(n)
		}
		if w := st.Last; w != nil && (last == nil || w.At.After(last.At)) {
			last = w
		}
	}
	if last != nil {
		out.LastWindow = &AttestedWindow{From: hexutil.Uint64(last.From), To: hexutil.Uint64(last.To), Hash: last.Hash, Signed: last.Signed, AgeMs: ageMs(last.At, time.Now())}
	}
	return out, nil
}
