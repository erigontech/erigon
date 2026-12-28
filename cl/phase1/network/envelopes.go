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

package network

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/rpc"
	"github.com/erigontech/erigon/cl/transition/impl/eth2"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
)

// RequestEnvelopesFrantically stops asking for a root with this error and does not ban the peer.
var ErrEnvelopeBlockUnknown = errors.New("beacon block of the envelope is not known")

var (
	requestEnvelopeBatchExpiration = 30 * time.Second
	requestEnvelopeAttemptTimeout  = 21 * time.Second
	requestEnvelopeRetryInterval   = 300 * time.Millisecond
)

type EnvelopeValidator func(*cltypes.SignedExecutionPayloadEnvelope) error

// BanOnce returns ban limited to one call per peer. It is not safe for concurrent use.
func BanOnce(ban func(context.Context, string)) func(context.Context, string) {
	var banned map[string]struct{}
	return func(ctx context.Context, pid string) {
		if _, ok := banned[pid]; ok {
			return
		}
		if banned == nil {
			banned = map[string]struct{}{}
		}
		banned[pid] = struct{}{}
		ban(ctx, pid)
	}
}

// RequestEnvelopesFrantically requests execution payload envelopes from the network for the given beacon block roots.
// It first tries by-root, then falls back to by-range using the slot range of fullBlocks.
// Envelopes that fail validation, except with ErrEnvelopeBlockUnknown, are dropped and requested again within the batch deadline.
// With banPeer, a peer is banned for a complete invalid response (rpc.ErrInvalidResponse, not incomplete), or for an envelope
// that fails the validator with cltypes.ErrEnvelopeBidMismatch or eth2.ErrInvalidEnvelopeSignature. A payload hash mismatch does not ban.
// EMPTY blocks will not have envelopes on the network, so timeout is non-fatal.
// Returns a map of beacon block root -> envelope for all received envelopes, and a map of root -> first peer whose accepted envelope it is.
func RequestEnvelopesFrantically(
	ctx context.Context,
	r *rpc.BeaconRpcP2P,
	roots [][32]byte,
	validate EnvelopeValidator,
	banPeer func(context.Context, string),
	fullBlocks ...*cltypes.SignedBeaconBlock,
) (map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope, map[common.Hash]string, error) {
	servedBy := make(map[common.Hash]string, len(roots))
	requestCtx, cancelRequests := context.WithTimeout(ctx, requestEnvelopeBatchExpiration)
	defer cancelRequests()

	var ban func(string)
	if banPeer != nil {
		ban = func(pid string) { banPeer(requestCtx, pid) }
	}

	received := make(map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope, len(roots))
	needed := make([][32]byte, len(roots))
	copy(needed, roots)

	// Build a set of requested roots so we can reject unsolicited envelopes from peers.
	requestedRoots := make(map[common.Hash]struct{}, len(roots))
	for _, root := range roots {
		requestedRoots[common.Hash(root)] = struct{}{}
	}

	byRootAttempts := 0
	byRangeAttempted := false
	for len(needed) > 0 {
		if err := ctx.Err(); err != nil {
			return received, servedBy, err
		}
		select {
		case <-requestCtx.Done():
			if err := ctx.Err(); err != nil {
				return received, servedBy, err
			}
			log.Debug("RequestEnvelopesFrantically: timeout, some envelopes not received", "missing", len(needed))
			return received, servedBy, nil
		default:
		}

		// Try by-range once after initial by-root attempts as a supplement.
		// Don't keep retrying by-range — on devnets most peers register the
		// protocol but return EOF, wasting the entire 30s timeout budget.
		if byRootAttempts >= 3 && len(fullBlocks) > 0 && !byRangeAttempted {
			byRangeAttempted = true
			rangeCtx, cancelRange := context.WithTimeout(requestCtx, requestEnvelopeAttemptTimeout)
			requestEnvelopesByRangeWithValidator(rangeCtx, r, fullBlocks, requestedRoots, received, servedBy, validate, ban)
			cancelRange()
			needed = remainingEnvelopeRoots(needed, requestedRoots, received)
			if len(needed) == 0 {
				break
			}
		}

		attemptCtx, cancelAttempt := context.WithTimeout(requestCtx, requestEnvelopeAttemptTimeout)
		err := requestEnvelopesByRoot(attemptCtx, r, needed, requestedRoots, received, servedBy, validate, ban)
		attemptTimedOut := errors.Is(attemptCtx.Err(), context.DeadlineExceeded) && requestCtx.Err() == nil
		cancelAttempt()
		needed = remainingEnvelopeRoots(needed, requestedRoots, received)
		if len(needed) == 0 {
			break
		}
		if requestCtx.Err() != nil {
			continue
		}
		if err != nil {
			log.Trace("RequestEnvelopesFrantically: by-root error", "err", err)
			if attemptTimedOut {
				byRootAttempts = 3
				continue
			}
			byRootAttempts++
			waitForEnvelopeRetry(requestCtx)
			continue
		}
		if len(needed) > 0 {
			byRootAttempts++
			waitForEnvelopeRetry(requestCtx)
		}
	}
	return received, servedBy, nil
}

// FetchEnvelopeByRoot requests one envelope by block root. Bans follow RequestEnvelopesFrantically: the block validator checks
// the bid and the payload hash but not the signature, so a bad signature bans at fetch time only if validate returns eth2.ErrInvalidEnvelopeSignature.
// The returned function bans the peer that served the envelope, for a bad signature found later when the envelope is applied.
// It shares the fetch's BanOnce, so it does not ban a peer that the fetch already banned through it.
func FetchEnvelopeByRoot(
	ctx context.Context,
	r *rpc.BeaconRpcP2P,
	beaconCfg *clparams.BeaconChainConfig,
	blockByRoot func(common.Hash) (*cltypes.SignedBeaconBlock, bool),
	root common.Hash,
	validate EnvelopeValidator,
) (*cltypes.SignedExecutionPayloadEnvelope, func(context.Context), error) {
	validateBlock := NewEnvelopeBlockValidator(beaconCfg, blockByRoot)
	ban := BanOnce(r.BanPeerForInvalidData)
	envelopes, servedBy, err := RequestEnvelopesFrantically(ctx, r, [][32]byte{root}, func(envelope *cltypes.SignedExecutionPayloadEnvelope) error {
		if err := validateBlock(envelope); err != nil {
			return err
		}
		return validate(envelope)
	}, ban)
	return envelopes[root], func(ctx context.Context) { ban(ctx, servedBy[root]) }, err
}

func waitForEnvelopeRetry(ctx context.Context) {
	timer := time.NewTimer(requestEnvelopeRetryInterval)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}

func requestEnvelopesByRoot(
	ctx context.Context,
	r *rpc.BeaconRpcP2P,
	roots [][32]byte,
	requestedRoots map[common.Hash]struct{},
	received map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope,
	servedBy map[common.Hash]string,
	validate EnvelopeValidator,
	banPeer func(string),
) error {
	maxRoots := int(r.MaxRequestPayloads())
	if maxRoots <= 0 {
		return errors.New("MAX_REQUEST_PAYLOADS is zero")
	}
	for chunk := range slices.Chunk(roots, maxRoots) {
		responses, pid, err := r.SendExecutionPayloadEnvelopesByRootReq(ctx, chunk)
		acceptEnvelopeResponsesWithValidator(responses, err, requestedRoots, received, servedBy, validate, pid, banPeer)
		if err != nil {
			return err
		}
	}
	return nil
}

func acceptEnvelopeResponsesWithValidator(
	responses []*cltypes.SignedExecutionPayloadEnvelope,
	responseErr error,
	requestedRoots map[common.Hash]struct{},
	received map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope,
	servedBy map[common.Hash]string,
	validate EnvelopeValidator,
	pid string,
	banPeer func(string),
) {
	rejected := errors.Is(responseErr, rpc.ErrInvalidResponse) && !errors.Is(responseErr, rpc.ErrIncompleteResponse)
	for _, env := range responses {
		if env == nil || env.Message == nil {
			continue
		}
		if _, ok := requestedRoots[env.Message.BeaconBlockRoot]; !ok {
			log.Debug("RequestEnvelopesFrantically: ignoring unsolicited envelope", "root", env.Message.BeaconBlockRoot)
			continue
		}
		if err := validate(env); err != nil {
			if errors.Is(err, ErrEnvelopeBlockUnknown) {
				log.Debug("RequestEnvelopesFrantically: not requesting envelope again", "root", env.Message.BeaconBlockRoot, "err", err)
				delete(requestedRoots, env.Message.BeaconBlockRoot)
				continue
			}
			log.Debug("RequestEnvelopesFrantically: ignoring invalid envelope", "root", env.Message.BeaconBlockRoot, "err", err)
			if errors.Is(err, cltypes.ErrEnvelopeBidMismatch) || errors.Is(err, eth2.ErrInvalidEnvelopeSignature) {
				rejected = true
			}
			continue
		}
		if _, ok := received[env.Message.BeaconBlockRoot]; !ok {
			received[env.Message.BeaconBlockRoot] = env
			servedBy[env.Message.BeaconBlockRoot] = pid
		}
	}
	if rejected && banPeer != nil && pid != "" {
		banPeer(pid)
	}
}

func remainingEnvelopeRoots(needed [][32]byte, requestedRoots map[common.Hash]struct{}, received map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) [][32]byte {
	return slices.DeleteFunc(FilterReceived(needed, received), func(root [32]byte) bool {
		_, requested := requestedRoots[root]
		return !requested
	})
}

func FilterReceived(needed [][32]byte, received map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) [][32]byte {
	var remaining [][32]byte
	for _, root := range needed {
		if _, ok := received[common.Hash(root)]; !ok {
			remaining = append(remaining, root)
		}
	}
	return remaining
}

func requestEnvelopesByRangeWithValidator(
	ctx context.Context,
	r *rpc.BeaconRpcP2P,
	blocks []*cltypes.SignedBeaconBlock,
	requestedRoots map[common.Hash]struct{},
	received map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope,
	servedBy map[common.Hash]string,
	validate EnvelopeValidator,
	banPeer func(string),
) {
	maxCount := r.MaxRequestPayloads()
	if maxCount == 0 {
		log.Debug("envelope fetch: by-range disabled, MAX_REQUEST_PAYLOADS is zero")
		return
	}
	ranges := envelopeRequestSlotRanges(blocks, requestedRoots, maxCount)
	if len(ranges) == 0 {
		return
	}
	log.Debug("envelope fetch: falling back to by-range", "ranges", len(ranges))
	for _, slotRange := range ranges {
		if ctx.Err() != nil || len(received) == len(requestedRoots) {
			return
		}
		envelopes, pid, err := r.SendExecutionPayloadEnvelopesByRangeReq(ctx, slotRange.start, slotRange.count)
		acceptEnvelopeResponsesWithValidator(envelopes, err, requestedRoots, received, servedBy, validate, pid, banPeer)
		if err != nil {
			log.Debug("envelope fetch: by-range error", "err", err)
			return
		}
	}
}

type envelopeSlotRange struct {
	start uint64
	count uint64
}

func envelopeRequestSlotRanges(blocks []*cltypes.SignedBeaconBlock, requestedRoots map[common.Hash]struct{}, maxCount uint64) []envelopeSlotRange {
	if maxCount == 0 {
		return nil
	}
	uniqueSlots := make(map[uint64]struct{}, len(requestedRoots))
	for _, block := range blocks {
		if block == nil || block.Block == nil {
			continue
		}
		root, err := block.Block.HashSSZ()
		if err != nil {
			continue
		}
		if _, ok := requestedRoots[root]; ok {
			uniqueSlots[block.Block.Slot] = struct{}{}
		}
	}
	slots := make([]uint64, 0, len(uniqueSlots))
	for slot := range uniqueSlots {
		slots = append(slots, slot)
	}
	slices.Sort(slots)
	if len(slots) == 0 {
		return nil
	}
	ranges := make([]envelopeSlotRange, 0, len(slots))
	start := slots[0]
	end := start
	for _, slot := range slots[1:] {
		if slot == end+1 && slot-start < maxCount {
			end = slot
			continue
		}
		ranges = append(ranges, envelopeSlotRange{start: start, count: end - start + 1})
		start = slot
		end = slot
	}
	return append(ranges, envelopeSlotRange{start: start, count: end - start + 1})
}

func NewEnvelopeBlockValidator(beaconCfg *clparams.BeaconChainConfig, blockByRoot func(common.Hash) (*cltypes.SignedBeaconBlock, bool)) EnvelopeValidator {
	return func(envelope *cltypes.SignedExecutionPayloadEnvelope) error {
		block, _ := blockByRoot(envelope.Message.BeaconBlockRoot)
		return ValidateDownloadedGloasEnvelope(beaconCfg, block, envelope)
	}
}

func blockLookup(blocks []*cltypes.SignedBeaconBlock) func(common.Hash) (*cltypes.SignedBeaconBlock, bool) {
	blocksByRoot := make(map[common.Hash]*cltypes.SignedBeaconBlock, len(blocks))
	for _, block := range blocks {
		if block == nil || block.Block == nil {
			continue
		}
		root, err := block.Block.HashSSZ()
		if err == nil {
			blocksByRoot[root] = block
		}
	}
	return func(root common.Hash) (*cltypes.SignedBeaconBlock, bool) {
		block, ok := blocksByRoot[root]
		return block, ok
	}
}
