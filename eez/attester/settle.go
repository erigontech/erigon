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

package attester

import (
	"slices"

	"google.golang.org/grpc/codes"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/eez/protocol"
	"github.com/erigontech/erigon/eez/prove/provepb"
)

// profile is the deployment a batch must be shaped for: one rollup under
// one ECDSA proof system (proof-signer SPEC §7).
type profile struct {
	rollupID    uint64
	proofSystem common.Address
	vkey        common.Hash
	// chainID is the L2's EIP-155 chain id, which system transactions carry.
	chainID uint64
}

// settlement is a checked window and the batch submitted to settle it.
type settlement struct {
	profile *profile
	window  []*checked
	// pre is the window's parent, the session anchor.
	pre   common.Hash
	batch *protocol.ProofSystemBatch
	// live binds the batch to the L1 parent its posting extends, with the
	// terminal block's timestamp (§7).
	live   bool
	parent common.Hash
}

func (s *settlement) terminal() *checked { return s.window[len(s.window)-1] }

// input is a Finalize's settlement input, its calldata decoded.
type input struct {
	batch *protocol.ProofSystemBatch
	// context is nil for a timeless batch.
	context *provepb.L1PostingContext
	blobs   int
}

// readInput checks in's encodings before any range is read: calldata of at
// most maxCalldata bytes that is exactly the canonical postAndVerifyBatch
// encoding (§7), a posting context with its fixed fields (control-RPC SPEC
// §3). A composer encoding otherwise learns so from the refusal, which does
// not count towards a ban.
func readInput(in *provepb.SettlementInput) (*input, error) {
	if n := len(in.GetAbiCalldata()); n > maxCalldata {
		return nil, refuse(codes.InvalidArgument, "postAndVerifyBatch calldata of %d bytes, over %d", n, maxCalldata)
	}
	if ctx := in.GetPostingContext(); ctx != nil {
		switch {
		case ctx.GetChainId() != 0 || ctx.GetParentNumber() != 0:
			return nil, refuse(codes.InvalidArgument, "posting context with chain id %d, parent number %d", ctx.GetChainId(), ctx.GetParentNumber())
		case len(ctx.GetParentHash()) != 32 || common.BytesToHash(ctx.GetParentHash()) == (common.Hash{}):
			return nil, refuse(codes.InvalidArgument, "posting context parent must be a nonzero 32-byte hash")
		case ctx.GetTargetTimestamp() == 0:
			return nil, refuse(codes.InvalidArgument, "posting context timestamp must be nonzero")
		}
	}
	b, err := protocol.DecodeCanonicalPostAndVerifyBatch(in.GetAbiCalldata())
	if err != nil {
		return nil, refuse(codes.InvalidArgument, "%w", err)
	}
	return &input{batch: b, context: in.GetPostingContext(), blobs: len(in.GetBlobs())}, nil
}

// admit admits in for window, which pre parents: a posting context must be
// the live one of the terminal block (control-RPC SPEC §3). Blobs are not
// supported.
func admit(p *profile, window []*checked, pre common.Hash, in *input) (*settlement, error) {
	s := &settlement{profile: p, window: window, pre: pre, batch: in.batch}
	if ctx := in.context; ctx != nil {
		if ctx.GetTargetTimestamp() != s.terminal().block.Time() {
			return nil, refuse(codes.InvalidArgument, "posting context timestamp %d, terminal block's %d", ctx.GetTargetTimestamp(), s.terminal().block.Time())
		}
		s.live, s.parent = true, common.BytesToHash(ctx.GetParentHash())
	}
	if in.blobs > 0 {
		return nil, refuse(codes.Unimplemented, "blob settlement is not supported")
	}
	return s, nil
}

// checkProfile requires the batch shape the deployment supports (§1.2,
// §7): the configured proof system and rollup alone, every mutable entry
// for that rollup, no static entries or expected roots, the leading
// zero-proxy run immediate, no blobs, no sender binding, and the block
// number of a timeless batch, or of a live one when the posting context
// binds one. A terminal system transaction needs the live profile.
func (s *settlement) checkProfile() error {
	b, p := s.batch, s.profile
	switch {
	case len(b.ProofSystems) != 1 || b.ProofSystems[0] != p.proofSystem:
		return refuse(codes.FailedPrecondition, "proof systems %v, not %x alone", b.ProofSystems, p.proofSystem)
	case len(b.RollupIDsWithProofSystems) != 1 || b.RollupIDsWithProofSystems[0].RollupID != p.rollupID ||
		!slices.Equal(b.RollupIDsWithProofSystems[0].ProofSystemIndexes, []uint64{0}):
		return refuse(codes.FailedPrecondition, "rollups %v, not rollup %d under proof system 0 alone", b.RollupIDsWithProofSystems, p.rollupID)
	case len(b.ExpectedRootPerRollup) != 0:
		return refuse(codes.FailedPrecondition, "expected roots are not supported")
	case len(b.StaticEntries) != 0 || b.ImmediateStaticEntryCount.Sign() != 0:
		return refuse(codes.FailedPrecondition, "static entries are not supported")
	case len(b.BlobIndices) != 0:
		return refuse(codes.FailedPrecondition, "blob indices without blobs")
	case b.BindMsgSenderInPublicInput:
		return refuse(codes.FailedPrecondition, "sender binding is not supported")
	}
	immediate := 0
	for immediate < len(b.Entries) && b.Entries[immediate].ProxyEntryHash == (common.Hash{}) {
		immediate++
	}
	if !b.ImmediateEntryCount.IsUint64() || b.ImmediateEntryCount.Uint64() != uint64(immediate) {
		return refuse(codes.FailedPrecondition, "immediateEntryCount %v, not the leading %d entries without a proxy", b.ImmediateEntryCount, immediate)
	}
	for i := range b.Entries {
		if b.Entries[i].DestinationRollupID != p.rollupID {
			return refuse(codes.FailedPrecondition, "entry %d for rollup %d", i, b.Entries[i].DestinationRollupID)
		}
	}
	want := uint64(0)
	if s.live {
		want = protocol.LiveBlockNumber
	}
	if b.BlockNumber != want {
		return refuse(codes.FailedPrecondition, "blockNumber %d, live context %t", b.BlockNumber, s.live)
	}
	if !s.live && slices.ContainsFunc(s.terminal().system, func(sys bool) bool { return sys }) {
		return refuse(codes.FailedPrecondition, "a terminal system transaction needs the live profile")
	}
	return nil
}

// checkStateChain requires one update of the rollup per entry, chaining
// from the window's parent to its terminal block (§8.1).
func (s *settlement) checkStateChain() error {
	entries := s.batch.Entries
	if len(entries) == 0 {
		return refuse(codes.FailedPrecondition, "no entries")
	}
	prev := s.pre
	for i := range entries {
		u := entries[i].RollupUpdates
		if len(u) != 1 || u[0].RollupID != s.profile.rollupID {
			return refuse(codes.FailedPrecondition, "entry %d: %d updates, not one of rollup %d", i, len(u), s.profile.rollupID)
		}
		if u[0].CurrentRoot != prev {
			return refuse(codes.FailedPrecondition, "entry %d: current root %x, not %x", i, u[0].CurrentRoot, prev)
		}
		prev = u[0].NewRoot
	}
	if post := s.terminal().block.Hash(); prev != post {
		return refuse(codes.FailedPrecondition, "last new root %x, not the terminal block %x", prev, post)
	}
	return nil
}

// settle runs every settlement gate, in order, over window, which pre
// parents, and in, and returns the public-inputs hash the batch's proof
// system verifies (proof-signer SPEC §7–§12), with the settlement it is of.
// Only a batch every gate passes yields a hash.
func settle(p *profile, window []*checked, pre common.Hash, in *input) (*settlement, common.Hash, error) {
	s, err := admit(p, window, pre, in)
	if err != nil {
		return nil, common.Hash{}, at("post_batch_calldata", err)
	}
	if err := s.checkProfile(); err != nil {
		return nil, common.Hash{}, at("public_inputs", err)
	}
	if err := s.checkStateChain(); err != nil {
		return nil, common.Hash{}, at("state_update_chain", err)
	}
	cands, err := s.checkFraming()
	if err != nil {
		return nil, common.Hash{}, at("block_inspection", err)
	}
	if err := s.checkBinding(cands); err != nil {
		return nil, common.Hash{}, at("effect_prefix", err)
	}
	inbound, err := s.checkInbound(cands)
	if err != nil {
		return nil, common.Hash{}, at("inbound_effects", err)
	}
	outbound, err := s.checkOutbound(cands)
	if err != nil {
		return nil, common.Hash{}, at("outbound_effects", err)
	}
	if err := s.checkDA(cands, outbound, inbound); err != nil {
		return nil, common.Hash{}, at("da_payload", err)
	}
	custom, err := protocol.SettlementCustomData(s.batch.BlockNumber, s.terminal().block.Time(), s.parent)
	if err != nil {
		return nil, common.Hash{}, at("public_inputs", refuse(codes.Internal, "custom data: %w", err))
	}
	hash, err := publicInputsHash(s.batch, p.rollupID, p.vkey, custom)
	if err != nil {
		return nil, common.Hash{}, at("public_inputs", refuse(codes.Internal, "public inputs: %w", err))
	}
	return s, hash, nil
}
