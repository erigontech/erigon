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

package handler

import (
	"bytes"
	"cmp"
	"container/heap"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"math/bits"
	"net/http"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	goethkzg "github.com/crate-crypto/go-eth-kzg"
	"github.com/go-chi/chi/v5"
	"golang.org/x/sync/errgroup"

	"github.com/erigontech/erigon/cl/abstract"
	"github.com/erigontech/erigon/cl/beacon/beaconhttp"
	"github.com/erigontech/erigon/cl/beacon/builder"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/das"
	peerdasutils "github.com/erigontech/erigon/cl/das/utils"
	"github.com/erigontech/erigon/cl/gossip"
	"github.com/erigontech/erigon/cl/merkle_tree"
	"github.com/erigontech/erigon/cl/monitor"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	clservices "github.com/erigontech/erigon/cl/phase1/network/services"
	"github.com/erigontech/erigon/cl/phase1/network/subnets"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/transition/impl/eth2"
	"github.com/erigontech/erigon/cl/transition/machine"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/cl/validator/attestation_producer"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/crypto/kzg"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/diagnostics/metrics"
	"github.com/erigontech/erigon/execution/engineapi/engine_types"
	"github.com/erigontech/erigon/execution/execmodule/chainreader"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/gointerfaces/typesproto"
)

type BlockPublishingValidation string

const (
	BlockPublishingValidationGossip                   BlockPublishingValidation = "gossip"
	BlockPublishingValidationConsensus                BlockPublishingValidation = "consensus"
	BlockPublishingValidationConsensusAndEquivocation BlockPublishingValidation = "consensus_and_equivocation"
)

var (
	errBuilderNotEnabled         = errors.New("builder is not enabled")
	errPublishedBlockValidation  = errors.New("published block validation failed")
	errPublishedBlockDataStorage = errors.New("published block data storage failed")
	errPublishedBlockAccepted    = errors.New("published block broadcast before integration rejection")
)

const (
	caplinClientCode = "CN"
	caplinClientName = "caplin"
)

const (
	minPayloadPollingWindow     = 100 * time.Millisecond
	builderHandoffRetryInterval = 500 * time.Millisecond
	// A published block is normally imported as soon as the block service is woken for it, plus OnBlock; the bound caps how
	// long a stalled store can delay the block's data columns and a publish response without the integration wait.
	publishedBlockStoreWaitBeforeColumns = time.Second
)

// Polling for the assembled payload stops attestationDeadline/payloadPublicationDivisor before the
// attestation deadline, reserving that margin for consensus processing, signing and gossip so the
// produced block still reaches attesters in time to earn the proposer boost.
const payloadPublicationDivisor = 4

// An unprepared payload is collected by attestationDeadline/unpreparedPayloadCollectionDivisor, which
// leaves two thirds of the attestation window for block processing, signing, and gossip.
const unpreparedPayloadCollectionDivisor = 3

const minimumPayloadBuildTime = 500 * time.Millisecond

var (
	payloadCollectedSeconds = map[bool]metrics.Summary{
		true:  metrics.GetOrCreateSummary(`caplin_block_production_payload_collected_seconds{window="prepared"}`),
		false: metrics.GetOrCreateSummary(`caplin_block_production_payload_collected_seconds{window="unprepared"}`),
	}
	payloadPollFailures = metrics.GetOrCreateCounterVec("caplin_block_production_payload_poll_failures_total", []string{"reason"})
)

func payloadPollFailureReason(err error) string {
	switch classifyProductionError(err) {
	case productionErrorBusy:
		return "busy"
	case productionErrorUnknownPayload:
		return "unknown_payload"
	case productionErrorCanceled, productionErrorUnexpectedCancellation:
		return "canceled"
	default:
		return "other"
	}
}

// identificationSegment builds the client-version graffiti standard's EL+CL code and commit
// prefix segment, so client-diversity tooling can attribute proposed blocks. See
// https://github.com/ethereum/execution-apis/blob/main/src/engine/identification.md
func (a *ApiHandler) identificationSegment() string {
	return identificationSegmentFor(a.executionClientVersion())
}

func identificationSegmentFor(el *engine_types.ClientVersionV1) string {
	segment := caplinClientCode + graffitiCommitPrefix(version.GitCommit)
	if el != nil {
		segment = graffitiClientCode(el.Code) + graffitiCommitPrefix(el.Commit) + segment
	}
	return segment
}

// defaultGraffiti is used when the validator does not specify a graffiti.
func (a *ApiHandler) defaultGraffiti() common.Hash {
	return graffitiFromString(a.identificationSegment())
}

// combinedGraffiti prefixes the identification segment (see defaultGraffiti) to a
// caller-supplied graffiti, truncating the caller's text to whatever room remains in the
// 32-byte field.
func (a *ApiHandler) combinedGraffiti(custom common.Hash) common.Hash {
	customText := bytes.TrimRight(custom[:], "\x00")
	if len(customText) == 0 {
		return a.defaultGraffiti()
	}
	segment := a.identificationSegment()
	if available := len(custom) - len(segment) - 1; len(customText) > available {
		customText = truncateAtRuneBoundary(customText, available)
		a.warnGraffitiTruncatedOnce()
	}
	return graffitiFromString(segment + " " + string(customText))
}

// truncateAtRuneBoundary cuts text to at most n bytes, backing off up to UTFMax-1 bytes to
// clear a rune the cut would otherwise split. It looks only at the n bytes being kept, so
// invalid bytes beyond the cut (graffiti isn't required to be UTF-8) can't suppress this.
// Go's utf8 package cannot tell a truncated-but-otherwise-valid lead byte apart from a byte
// that is simply never valid, so within that bound this may drop a genuinely standalone
// invalid byte along with a truly split rune; it never drops more than that bound, and it
// keeps the hard cut if no boundary turns up within it.
func truncateAtRuneBoundary(text []byte, n int) []byte {
	cut := text[:n]
	backedOff := cut
	for len(backedOff) > 0 && len(cut)-len(backedOff) < utf8.UTFMax {
		if r, size := utf8.DecodeLastRune(backedOff); r == utf8.RuneError && size == 1 {
			backedOff = backedOff[:len(backedOff)-1]
			continue
		}
		break
	}
	if len(cut)-len(backedOff) < utf8.UTFMax {
		return backedOff
	}
	return cut
}

// warnGraffitiTruncatedOnce warns, once, that supplied graffiti has been truncated to fit the
// identification segment.
func (a *ApiHandler) warnGraffitiTruncatedOnce() {
	if a.logger == nil {
		return
	}
	a.graffitiTruncatedWarnOnce.Do(func() {
		a.logger.Warn("[Beacon API] Supplied graffiti truncated to fit the EL+CL identification segment; set --beacon.api.preserve-graffiti to disable")
	})
}

// graffitiFromHex decodes a hex-encoded graffiti query parameter, right-padding it to match
// the client-version standard instead of common.HexToHash's left-pad-as-a-number convention.
func graffitiFromHex(s string) common.Hash {
	var graffiti common.Hash
	copy(graffiti[:], hexutil.FromHex(s))
	return graffiti
}

// requestGraffiti resolves the graffiti for a block-production request, applying the
// identification standard unless the operator opted out via --beacon.api.preserve-graffiti.
func (a *ApiHandler) requestGraffiti(hasCustom bool, custom common.Hash) common.Hash {
	if !hasCustom {
		return a.defaultGraffiti()
	}
	if a.routerCfg.PreserveGraffiti {
		return custom
	}
	return a.combinedGraffiti(custom)
}

// LogGraffitiIdentification logs the default graffiti identification segment once, intended
// to be called at beacon-node startup, then triggers the execution client's version lookup so
// logGraffitiIdentificationOnce can log it again once that resolves. Logging first, from only
// the cached value, keeps the trigger from racing the log line if the lookup resolves fast.
func (a *ApiHandler) LogGraffitiIdentification() {
	if a.logger != nil {
		a.logger.Info("[Beacon API] Default graffiti", "segment", identificationSegmentFor(a.cachedExecutionClientVersion()))
	}
	a.triggerELClientVersionFetch()
}

// logGraffitiIdentificationOnce logs the resolved default graffiti identification segment
// exactly once, even if a retry after a transient engine error calls it again.
func (a *ApiHandler) logGraffitiIdentificationOnce() {
	if a.logger == nil {
		return
	}
	a.elIdentificationLogOnce.Do(func() {
		a.logger.Info("[Beacon API] Default graffiti updated", "segment", a.identificationSegment())
	})
}

// elClientVersionUnavailable is a sentinel cached when the execution client does not
// implement engine_getClientVersionV1, so the negative outcome is memoized too.
var elClientVersionUnavailable = &engine_types.ClientVersionV1{}

// executionClientVersion returns the connected execution client's version if it is already
// cached, otherwise it kicks off a one-shot background fetch and returns nil. Block
// production never blocks on the engine API: the first proposal after startup falls back to
// consensus-only graffiti and later proposals pick up the execution client code once the
// fetch has populated the cache (the version is static for the lifetime of a connection).
func (a *ApiHandler) executionClientVersion() *engine_types.ClientVersionV1 {
	if cached := a.cachedExecutionClientVersion(); cached != nil {
		return cached
	}
	a.triggerELClientVersionFetch()
	return nil
}

// cachedExecutionClientVersion returns the connected execution client's version if already
// cached, without triggering a fetch.
func (a *ApiHandler) cachedExecutionClientVersion() *engine_types.ClientVersionV1 {
	return normalizeELClientVersion(a.elClientVersion.Load())
}

// triggerELClientVersionFetch starts a single background fetch of the execution client
// version, unless one is already in flight or the version is already cached.
func (a *ApiHandler) triggerELClientVersionFetch() {
	if a.engine == nil || a.elClientVersion.Load() != nil {
		return
	}
	if a.elClientVersionFetching.Swap(true) {
		return
	}
	// The fetch this call raced against may have cached the version and released the
	// slot between the load above and this swap, so recheck before spending another
	// engine round-trip.
	if a.elClientVersion.Load() != nil {
		a.elClientVersionFetching.Store(false)
		return
	}
	go func() {
		defer a.elClientVersionFetching.Store(false)
		a.fetchExecutionClientVersion()
	}()
}

// fetchExecutionClientVersion queries the engine once and caches the outcome. Transient
// errors are left uncached so a later fetch can retry; only a genuinely unsupported method
// (JSON-RPC -32601) or an empty result is memoized as unavailable.
func (a *ApiHandler) fetchExecutionClientVersion() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	caplin := engine_types.NewClientVersionV1(caplinClientCode, caplinClientName, a.version, version.GitCommit)
	versions, err := a.engine.GetClientVersionV1(ctx, &caplin)
	if err != nil {
		if methodNotFound(err) {
			a.elClientVersion.Store(elClientVersionUnavailable)
		}
		return
	}
	if len(versions) == 0 {
		a.elClientVersion.Store(elClientVersionUnavailable)
		return
	}
	el := versions[0]
	a.elClientVersion.Store(&el)
	// Only this path changes the logged segment: the unavailable sentinel above still
	// resolves to the same consensus-only segment already logged at startup.
	a.logGraffitiIdentificationOnce()
}

func normalizeELClientVersion(v *engine_types.ClientVersionV1) *engine_types.ClientVersionV1 {
	if v == nil || v == elClientVersionUnavailable {
		return nil
	}
	return v
}

// graffitiClientCode clamps a client code to the 2 bytes the graffiti standard reserves for
// it, guarding against a non-conforming execution client returning an over-long code.
func graffitiClientCode(code string) string {
	if len(code) > 2 {
		return code[:2]
	}
	return code
}

// methodNotFound reports whether err is a JSON-RPC "method not found" (-32601) error.
func methodNotFound(err error) bool {
	var coder interface{ ErrorCode() int }
	return errors.As(err, &coder) && coder.ErrorCode() == -32601
}

// graffitiCommitPrefix returns the leading 2 bytes (4 hex chars) of a commit hash.
func graffitiCommitPrefix(commit string) string {
	commit = strings.TrimPrefix(commit, "0x")
	if len(commit) >= 4 {
		return commit[:4]
	}
	return commit + strings.Repeat("0", 4-len(commit))
}

func graffitiFromString(s string) common.Hash {
	var graffiti common.Hash
	copy(graffiti[:], s)
	return graffiti
}

type blockBuilderWindow struct {
	firstGetAt time.Time
	// earliestGetAt is the first collection once collectEarly is closed: after the builder's minimum build time, but
	// never after firstGetAt, so a late start can give the builder less.
	earliestGetAt time.Time
	pollUntil     time.Time
	collectEarly  <-chan struct{}
}

func attestationDue(cfg *clparams.BeaconChainConfig, stateVersion clparams.StateVersion) time.Duration {
	return time.Duration(cfg.AttestationDueMs(stateVersion.AfterOrEqual(clparams.GloasVersion))) * time.Millisecond
}

// preparedGrabOffset is the normal payload collection deadline measured from the slot start. It
// reserves the final publication share of the attestation window for processing, signing, and gossip.
func preparedGrabOffset(due time.Duration) time.Duration {
	return due - payloadPublicationMargin(due)
}

func payloadPublicationMargin(due time.Duration) time.Duration {
	return due / payloadPublicationDivisor
}

// maximumPreparedAdvance caps collection advance so a warm builder can still include recent
// transactions. The earliest collection window is one publication margin into the slot,
// with its first poll minPayloadPollingWindow earlier to allow a brief retry.
func maximumPreparedAdvance(cfg *clparams.BeaconChainConfig, stateVersion clparams.StateVersion) time.Duration {
	due := attestationDue(cfg, stateVersion)
	return max(preparedGrabOffset(due)-payloadPublicationMargin(due), 0)
}

// computeBlockBuilderWindow returns when to first poll for the assembled payload and when to stop,
// reserving a publication margin before the attestation deadline. Any work completed before
// production moves pollUntil to the prepared collection point. It also moves the first poll that
// much before the prepared first poll, up to the advance cap, when that is earlier than the
// unprepared first poll.
func computeBlockBuilderWindow(now, slotStart time.Time, cfg *clparams.BeaconChainConfig, stateVersion clparams.StateVersion, warmup time.Duration) blockBuilderWindow {
	due := attestationDue(cfg, stateVersion)
	preparedBy := slotStart.Add(preparedGrabOffset(due))
	// A builder that starts less than minimumPayloadBuildTime before the unprepared collection point
	// is collected that long after its start, but never later than the prepared collection point.
	grabBy := slotStart.Add(due / unpreparedPayloadCollectionDivisor)
	if lateGrab := now.Add(minimumPayloadBuildTime); lateGrab.After(grabBy) {
		grabBy = lateGrab
		if grabBy.After(preparedBy) {
			grabBy = preparedBy
		}
	}
	firstGetAt := grabBy.Add(-minPayloadPollingWindow)
	if warmup > 0 {
		advance := min(warmup, maximumPreparedAdvance(cfg, stateVersion))
		if preparedFirst := preparedBy.Add(-minPayloadPollingWindow).Add(-advance); preparedFirst.Before(firstGetAt) {
			firstGetAt = preparedFirst
		}
		grabBy = preparedBy
	}
	if firstGetAt.Before(now) {
		firstGetAt = now
	}
	pollUntil := grabBy
	if pollUntil.Before(firstGetAt) {
		pollUntil = firstGetAt
	}
	earliestGetAt := now.Add(max(minimumPayloadBuildTime-warmup, 0))
	if earliestGetAt.After(firstGetAt) {
		earliestGetAt = firstGetAt
	}
	return blockBuilderWindow{
		firstGetAt:    firstGetAt,
		earliestGetAt: earliestGetAt,
		pollUntil:     pollUntil,
	}
}

// payloadAttributes builds the attributes for a version of the forkchoice call, which is the one
// place that decides which fields each version carries. A field the chosen version does not define
// is left unpopulated rather than filled in and ignored: V1 has no withdrawals and V1 and V2 no
// parent beacon block root, and an execution client rejects a request that supplies them.
func payloadAttributes(
	version clparams.StateVersion,
	timestamp hexutil.Uint64,
	prevRandao common.Hash,
	feeRecipient common.Address,
	withdrawals []*types.Withdrawal,
	parentRoot *common.Hash,
	slotNumber, targetGasLimit *hexutil.Uint64,
) *engine_types.PayloadAttributes {
	attrs := &engine_types.PayloadAttributes{
		Timestamp:             timestamp,
		PrevRandao:            prevRandao,
		SuggestedFeeRecipient: feeRecipient,
	}
	if version.AfterOrEqual(clparams.CapellaVersion) {
		attrs.Withdrawals = withdrawals
	}
	if version.AfterOrEqual(clparams.DenebVersion) {
		attrs.ParentBeaconBlockRoot = parentRoot
	}
	if version.AfterOrEqual(clparams.GloasVersion) {
		attrs.SlotNumber = slotNumber
		attrs.TargetGasLimit = targetGasLimit
	}
	return attrs
}

// expectedWithdrawals computes a fresh sweep when computationState is present.
// Otherwise it uses the cached expectation for a Gloas EMPTY parent.
func (a *ApiHandler) expectedWithdrawals(
	baseState, computationState *state.CachingBeaconState,
	targetSlot uint64,
) ([]*types.Withdrawal, error) {
	epoch := targetSlot / a.beaconChainCfg.SlotsPerEpoch
	if computationState != nil {
		clWithdrawals, err := state.GetExpectedWithdrawals(computationState, epoch)
		if err != nil {
			return nil, err
		}
		return cltypes.ConvertConsensusWithdrawalsToExecutionWithdrawals(clWithdrawals.Withdrawals), nil
	}
	cached := baseState.GetPayloadExpectedWithdrawals()
	if cached == nil {
		return nil, nil
	}
	consensusWithdrawals := make([]*cltypes.Withdrawal, cached.Len())
	for i := range consensusWithdrawals {
		consensusWithdrawals[i] = cached.Get(i)
	}
	return cltypes.ConvertConsensusWithdrawalsToExecutionWithdrawals(consensusWithdrawals), nil
}

func resolveFeeRecipient(preference *cltypes.ProposerPreferences, registeredRecipient common.Address, registered bool) (common.Address, bool) {
	if preference != nil {
		return preference.FeeRecipient, true
	}
	return registeredRecipient, registered
}

// Falling back to the zero address gives the proposal's fees away. The bounded cache suppresses
// duplicate warnings until their entries are evicted.
func (a *ApiHandler) feeRecipientForProposal(
	baseState *state.CachingBeaconState,
	targetSlot, proposerIndex uint64,
	stateVersion clparams.StateVersion,
) common.Address {
	preference := a.proposerPreferencesForProposal(baseState, targetSlot, proposerIndex, stateVersion)
	registeredRecipient, registered := a.validatorParams.GetFeeRecipient(proposerIndex)
	feeRecipient, found := resolveFeeRecipient(preference, registeredRecipient, registered)
	if found {
		return feeRecipient
	}
	firstTime := true
	if a.unregisteredProposers != nil {
		// Check and add atomically so matching requests cannot both claim the same absent entry.
		alreadyWarned, _ := a.unregisteredProposers.ContainsOrAdd(proposerIndex, struct{}{})
		firstTime = !alreadyWarned
	}
	if firstTime {
		log.Warn("BlockProduction: no fee recipient from proposer preferences or prepare_beacon_proposer, using zero address",
			"proposerIndex", proposerIndex, "slot", targetSlot)
	}
	return common.Address{}
}

type productionErrorPriority uint8

// A terminal unknown-payload response takes priority over transient contention.
const (
	productionErrorNone productionErrorPriority = iota
	productionErrorCanceled
	productionErrorBusy
	productionErrorUnknownPayload
	productionErrorUnexpectedCancellation
	productionErrorActionable
)

var errProductionOperationCanceled = errors.New("canceled while request remained active")

func classifyProductionError(err error) productionErrorPriority {
	switch {
	case err == nil:
		return productionErrorNone
	case errors.Is(err, errProductionOperationCanceled):
		return productionErrorUnexpectedCancellation
	case errors.Is(err, context.Canceled):
		return productionErrorCanceled
	case execution_client.IsUnknownPayloadError(err):
		return productionErrorUnknownPayload
	case errors.Is(err, chainreader.ErrExecutionBusy):
		return productionErrorBusy
	default:
		return productionErrorActionable
	}
}

// mostActionableProductionError returns the higher-priority error, keeping the first argument on ties.
func mostActionableProductionError(first, second error) error {
	if classifyProductionError(second) > classifyProductionError(first) {
		return second
	}
	return first
}

// The request handler owns retries and logging for fork-choice head changes.
func reportProductionFailure(err error, targetSlot uint64) {
	if errors.Is(err, errForkChoiceHeadChanged) {
		return
	}
	switch classifyProductionError(err) {
	case productionErrorNone:
	case productionErrorCanceled:
		log.Debug("BlockProduction: abandoned by its caller", "err", err, "slot", targetSlot)
	case productionErrorUnknownPayload:
		log.Warn("BlockProduction: execution payload is unknown", "err", err, "slot", targetSlot)
	case productionErrorBusy, productionErrorUnexpectedCancellation, productionErrorActionable:
		log.Error("BlockProduction: failed to produce block", "err", err, "slot", targetSlot)
	}
}

// preserveProductionCancellation marks an operation cancellation observed while the request was active.
// The marker keeps it distinct from caller cancellation even if the request is canceled
// before the failure is reported.
func preserveProductionCancellation(requestErr, err error) error {
	if requestErr == nil && errors.Is(err, context.Canceled) {
		return fmt.Errorf("%w: %w", errProductionOperationCanceled, err)
	}
	return err
}

func shouldRetryGetPayload(now, deadline time.Time) bool {
	return now.Before(deadline)
}

func waitForFirstCollection(ctx context.Context, window blockBuilderWindow) error {
	collectAt, collectEarly := window.firstGetAt, window.collectEarly
	for {
		wait := time.Until(collectAt)
		if wait <= 0 {
			return nil
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
			return nil
		case <-collectEarly:
			timer.Stop()
			collectAt, collectEarly = window.earliestGetAt, nil
		}
	}
}

// pollAssembledPayload returns a payload or an error without logging; the caller owns reporting.
// A successful collection discards earlier failures.
func pollAssembledPayload(
	ctx context.Context,
	window blockBuilderWindow,
	retryTime time.Duration,
	get func() (*cltypes.Eth1Block, *engine_types.BlobsBundle, *typesproto.RequestsBundle, *big.Int, error),
) (*cltypes.Eth1Block, *engine_types.BlobsBundle, *typesproto.RequestsBundle, *big.Int, error) {
	if err := waitForFirstCollection(ctx, window); err != nil {
		return nil, nil, nil, nil, err
	}
	deadlineTimer := time.NewTimer(time.Until(window.pollUntil))
	defer deadlineTimer.Stop()
	retryTicker := time.NewTicker(retryTime)
	defer retryTicker.Stop()

	var (
		attempts int
		failures int
		bestErr  error
	)
	for {
		// A collection attempt stops the builder; do not start one after the caller has gone.
		if ctx.Err() != nil {
			return nil, nil, nil, nil, terminalCause(ctx, attempts, failures, bestErr)
		}
		// Grab at least once, even past the deadline, so a late produce request still gets a payload.
		payload, bundles, requestsBundle, blockValue, err := get()
		attempts++
		if err != nil {
			requestErr := ctx.Err()
			if requestErr == nil || !errors.Is(err, requestErr) {
				failures++
				failure := preserveProductionCancellation(requestErr, err)
				bestErr = mostActionableProductionError(bestErr, failure)
			}
			if execution_client.IsUnknownPayloadError(err) || errors.Is(err, execution_client.ErrInvalidGetPayloadResponse) {
				return nil, nil, nil, nil, terminalCause(ctx, attempts, failures, bestErr)
			}
		} else if payload != nil {
			return payload, bundles, requestsBundle, blockValue, nil
		}
		select {
		case <-ctx.Done():
			return nil, nil, nil, nil, terminalCause(ctx, attempts, failures, bestErr)
		case <-deadlineTimer.C:
			return nil, nil, nil, nil, terminalCause(ctx, attempts, failures, bestErr)
		case <-retryTicker.C:
		}
		// Re-check here, not before get(): the select may pick the ticker after
		// deadlineTimer fired, and get() stops the builder, so it must not run past pollUntil.
		if !shouldRetryGetPayload(time.Now(), window.pollUntil) {
			return nil, nil, nil, nil, terminalCause(ctx, attempts, failures, bestErr)
		}
	}
}

// terminalCause returns the highest-priority failure, even if the request was later canceled.
// Without a recorded failure, it returns the context error when present or a no-payload error.
func terminalCause(ctx context.Context, attempts, failures int, bestErr error) error {
	if failures == 0 && ctx.Err() != nil {
		return ctx.Err()
	}
	if bestErr != nil {
		return fmt.Errorf("no payload after %s, %d failed: %w", attemptsMade(attempts), failures, bestErr)
	}
	return fmt.Errorf("no payload after %s", attemptsMade(attempts))
}

func attemptsMade(attempts int) string {
	if attempts == 1 {
		return "1 attempt"
	}
	return fmt.Sprintf("%d attempts", attempts)
}

const (
	defaultImportWait  = time.Second
	importPollInterval = 5 * time.Millisecond
)

func (a *ApiHandler) importInProgress(slot uint64) bool {
	return a.forkchoiceStore.HighestSeen() < slot && a.forkchoiceStore.PayloadImportInProgress(slot)
}

// waitForImportedHead returns the fork choice head once the import of the slot's block ends. waitedSlot records the
// slot whose wait reached the cap, so later callers sharing it do not wait again for that slot.
func (a *ApiHandler) waitForImportedHead(ctx context.Context, slot uint64, waitedSlot *atomic.Uint64) (forkchoice.ForkChoiceNode, bool) {
	spentMarker := slot + 1
	deadline := time.Now().Add(a.importWait)
	for {
		waitSpent := waitedSlot.Load() == spentMarker
		if !waitSpent && !time.Now().Before(deadline) {
			waitedSlot.Store(spentMarker)
			waitSpent = true
		}
		if !a.importInProgress(slot) || waitSpent {
			if head, ok := a.forkchoiceStore.TryGetHeadNode(); ok {
				return head, true
			}
			if waitSpent {
				return forkchoice.ForkChoiceNode{}, false
			}
		}
		select {
		case <-ctx.Done():
			return forkchoice.ForkChoiceNode{}, false
		case <-time.After(importPollInterval):
		}
	}
}

func (a *ApiHandler) GetEthV1ValidatorAttestationData(
	w http.ResponseWriter,
	r *http.Request,
) (*beaconhttp.BeaconResponse, error) {
	if err := a.refuseLaggingHead(); err != nil {
		return nil, err
	}
	slot, err := beaconhttp.Uint64FromQueryParams(r, "slot")
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}
	start := time.Now()

	committeeIndex, err := beaconhttp.Uint64FromQueryParams(r, "committee_index")
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}
	if slot == nil {
		return nil, beaconhttp.NewEndpointError(
			http.StatusBadRequest,
			errors.New("slot is required"),
		)
	}
	if *slot > a.ethClock.GetCurrentSlot() {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, errors.New("slot is in the future"))
	}
	head, haveHead := a.waitForImportedHead(r.Context(), *slot, &a.attestationDataWaitedSlot)
	if err := r.Context().Err(); err != nil {
		return nil, err
	}

	var attestationData solid.AttestationData
	var ok, cached bool
	if haveHead {
		attestationData, ok = a.forkchoiceStore.AttestationData(head.Root, *slot)
		if !ok {
			if header, known := a.forkchoiceStore.GetHeader(head.Root); known {
				headEpoch := header.Slot / a.beaconChainCfg.SlotsPerEpoch
				slotEpoch := *slot / a.beaconChainCfg.SlotsPerEpoch
				if *slot < header.Slot && headEpoch-slotEpoch <= 1 {
					ancestor := a.forkchoiceStore.Ancestor(head.Root, *slot)
					if ancestor.Root != (common.Hash{}) && ancestor.Root != head.Root {
						attestationData, ok = a.forkchoiceStore.AttestationData(ancestor.Root, *slot)
					}
				}
			}
		}
	}
	if !ok {
		cacheHeadRoot, haveCacheHead := head.Root, haveHead
		if !haveCacheHead {
			cacheHeadRoot, _, haveCacheHead = a.syncedData.StateHead()
		}
		if haveCacheHead {
			attestationData, ok = a.attestationProducer.CachedAttestationData(cacheHeadRoot, *slot)
			cached = ok
		}
	}

	clversion := a.beaconChainCfg.GetCurrentStateVersion(*slot / a.beaconChainCfg.SlotsPerEpoch)
	defer func() {
		if committeeIndex == nil {
			return
		}
		epoch := *slot / a.beaconChainCfg.SlotsPerEpoch
		committeesPerSlot := a.syncedData.CommitteeCount(epoch)
		subnet := subnets.ComputeSubnetForAttestation(
			committeesPerSlot, *slot, *committeeIndex,
			a.beaconChainCfg.SlotsPerEpoch, a.netConfig.AttestationSubnetCountForVersion(clversion),
		)
		a.logger.Debug("Produced Attestation", "slot", *slot,
			"committee_index", *committeeIndex, "subnet", subnet, "cached", cached, "beacon_block_root",
			attestationData.BeaconBlockRoot, "duration", time.Since(start))
	}()

	if clversion.BeforeOrEqual(clparams.DenebVersion) && committeeIndex == nil {
		return nil, beaconhttp.NewEndpointError(
			http.StatusBadRequest,
			errors.New("committee_index is required for pre-Deneb versions"),
		)
	} else if clversion.AfterOrEqual(clparams.ElectraVersion) {
		// electra case
		zero := uint64(0)
		committeeIndex = &zero
	}

	if !ok {
		if err := a.viewHeadStateWithIdentity(func(headState *state.CachingBeaconState, headRoot common.Hash, _ uint64) error {
			if haveHead && headRoot != head.Root {
				return synced_data.ErrNotSynced
			}
			attestationData, err = a.attestationProducer.ProduceAndCacheAttestationData(
				headState,
				headRoot,
				*slot,
			)

			if errors.Is(err, attestation_producer.ErrHeadStateBehind) {
				return beaconhttp.NewEndpointError(
					http.StatusServiceUnavailable,
					synced_data.ErrNotSynced,
				)
			} else if err != nil {
				return beaconhttp.NewEndpointError(http.StatusInternalServerError, err)
			}
			return nil
		}); err != nil {
			return nil, err
		}
	}

	// Cached data is shared across committees and keeps CommitteeIndex at zero.
	// The API returns the requested index before Electra, leaves it zero in Electra
	// and Fulu, and uses it to signal payload presence from Gloas.
	if clversion.AfterOrEqual(clparams.GloasVersion) {
		attestationData.CommitteeIndex, err = a.gloasAttestationIndex(*slot, attestationData.BeaconBlockRoot, head, haveHead)
		if err != nil {
			return nil, err
		}
	} else if committeeIndex != nil {
		attestationData.CommitteeIndex = *committeeIndex
	}
	if a.aggregatePool != nil && clversion.AfterOrEqual(clparams.ElectraVersion) && clversion.Before(clparams.IzarVersion) {
		// Our aggregators ask for the aggregate of exactly this data; gossip votes for other data must
		// not keep it out of the pool.
		if err := a.aggregatePool.PinAttestationData(&attestationData); err != nil {
			a.logger.Debug("Failed to pin attestation data", "slot", *slot, "err", err)
		}
	}
	return newBeaconResponse(attestationData), nil
}

// gloasAttestationIndex returns attestation_data.index for Gloas: 0 when the attested block is from the attestation
// slot, otherwise 1 if the head's chain has the block FULL and 0 if not. A FULL block whose payload is not verified
// is optimistic, so it gets a 503 instead, as does a fork-choice head that cannot be read.
func (a *ApiHandler) gloasAttestationIndex(slot uint64, root common.Hash, head forkchoice.ForkChoiceNode, haveHead bool) (uint64, error) {
	header, ok := a.forkchoiceStore.GetHeader(root)
	if !ok || header.Slot == slot {
		return 0, nil
	}
	if !haveHead {
		head, haveHead = a.forkchoiceStore.TryGetHeadNode()
		if !haveHead {
			return 0, beaconhttp.NewEndpointError(
				http.StatusServiceUnavailable,
				errors.New("fork-choice head unavailable"),
			)
		}
	}
	// The attested block can be an ancestor of the selected head. Its payload status
	// must come from that head's chain.
	if head.Root != root {
		head = a.forkchoiceStore.Ancestor(head.Root, header.Slot)
	}
	if head.Root != root || head.PayloadStatus != cltypes.PayloadStatusFull {
		return 0, nil
	}
	if !a.forkchoiceStore.IsPayloadVerified(root) {
		return 0, beaconhttp.NewEndpointError(
			http.StatusServiceUnavailable,
			errors.New("payload of the beacon block root is not verified"),
		)
	}
	return 1, nil
}

// checkBlockProductionSlot rejects a slot after the next one: production advances the head state slot by slot to
// it, without a context.
func checkBlockProductionSlot(targetSlot, currentSlot uint64) error {
	if targetSlot > currentSlot+1 {
		return beaconhttp.NewEndpointError(http.StatusBadRequest,
			fmt.Errorf("block slot %d is after the next slot %d", targetSlot, currentSlot+1))
	}
	return nil
}

func (a *ApiHandler) GetEthV3ValidatorBlock(
	w http.ResponseWriter,
	r *http.Request,
) (*beaconhttp.BeaconResponse, error) {
	ctx := r.Context()
	gloasOptions := gloasBlockOptionsFromContext(ctx)
	defer func() {
		if gloasOptions != nil && gloasOptions.builderRouteReserved && a.builderRoutes != nil {
			a.builderRoutes.ReleaseReservation()
			gloasOptions.builderRouteReserved = false
		}
	}()
	// parse request data
	query := r.URL.Query()
	var randaoRevealBytes hexutil.Bytes
	if err := randaoRevealBytes.UnmarshalText([]byte(query.Get("randao_reveal"))); err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, fmt.Errorf("invalid randao_reveal: %w", err))
	}
	targetSlotStr := chi.URLParam(r, "slot")
	targetSlot, err := strconv.ParseUint(targetSlotStr, 10, 64)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(
			http.StatusBadRequest,
			fmt.Errorf("invalid slot: %w", err),
		)
	}
	targetVersion := a.beaconChainCfg.GetCurrentStateVersion(targetSlot / a.beaconChainCfg.SlotsPerEpoch)
	if gloasOptions == nil && targetVersion >= clparams.GloasVersion {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, errors.New("block production from Gloas requires POST /eth/v4/validator/blocks/{slot}"))
	}
	// From PQ the randao reveal is a VRF proof, not a BLS signature.
	revealSize := len(common.Bytes96{})
	if targetVersion >= clparams.IzarVersion {
		revealSize = clparams.VRFProofSize
	}
	if len(randaoRevealBytes) != revealSize {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest,
			fmt.Errorf("invalid randao_reveal: %d bytes, want %d", len(randaoRevealBytes), revealSize))
	}
	var randaoReveal common.Bytes96
	switch {
	case targetVersion >= clparams.IzarVersion:
		gloasOptions.vrfProof = randaoRevealBytes
	case query.Has("skip_randao_verification"):
		randaoReveal = common.Bytes96{0xc0} // infinity bls signature
	default:
		randaoReveal = common.Bytes96(randaoRevealBytes)
	}
	graffiti := a.requestGraffiti(query.Has("graffiti"), graffitiFromHex(query.Get("graffiti")))

	if err := checkBlockProductionSlot(targetSlot, a.ethClock.GetCurrentSlot()); err != nil {
		return nil, err
	}

	builderBoostFactor := uint64(100)
	if gloasOptions != nil {
		builderBoostFactor = gloasOptions.builderConfig.BuilderBoostFactor
	}
	builderBoostFactorStr := r.URL.Query().Get("builder_boost_factor")
	if builderBoostFactorStr != "" && gloasOptions == nil {
		builderBoostFactor, err = strconv.ParseUint(builderBoostFactorStr, 10, 64)
		if err != nil {
			return nil, beaconhttp.NewEndpointError(
				http.StatusBadRequest,
				fmt.Errorf("invalid builder_boost_factor: %w", err),
			)
		}
	}
	if targetSlot < a.ethClock.GetCurrentSlot() {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, errors.New("cannot produce a block for a historic slot"))
	}
	if err := a.refuseLaggingHead(); err != nil {
		return nil, err
	}
	log.Debug("[Beacon API] Producing block", "slot", targetSlot)
	finishBlockWork := a.payloadPreparationGate.beginBlockWork()
	defer finishBlockWork()

	start := time.Now()

	var (
		baseBlockRoot common.Hash
		baseState     *state.CachingBeaconState
		block         *cltypes.BlindOrExecutionBeaconBlock
	)
	// A head change during production is retried once, from the new head's state.
	for attempt := range 2 {
		if attempt > 0 {
			if !a.awaitHeadStateAfterChange(ctx, targetSlot) {
				break
			}
			log.Info("BlockProduction: fork choice head changed during production, retrying on the new head", "slot", targetSlot, "err", err)
		}
		if err := a.viewHeadStateWithIdentity(func(headState *state.CachingBeaconState, root common.Hash, _ uint64) error {
			var err error
			baseBlockRoot = root
			baseState, err = headState.Copy()
			return err
		}); err != nil {
			return nil, err
		}
		if baseState == nil {
			return nil, beaconhttp.NewEndpointError(
				http.StatusNotFound,
				fmt.Errorf("state not found %x", baseBlockRoot),
			)
		}

		// Get the base block slot from the state header (avoids needing ReadBlockByRoot at genesis).
		baseBlockSlot := baseState.LatestBlockHeader().Slot

		if err := transition.DefaultMachine.ProcessSlots(baseState, targetSlot); err != nil {
			return nil, err
		}
		log.Info("[Beacon API] Found BeaconState object for block production", "slot", targetSlot, "duration", time.Since(start))
		block, err = a.produceBlock(ctx, builderBoostFactor, baseBlockSlot, baseBlockRoot, baseState, targetSlot, randaoReveal, graffiti)
		if !errors.Is(err, errForkChoiceHeadChanged) {
			break
		}
	}
	if err != nil {
		// produceBlock owns the record of other errors; repeating it here made one failure two.
		if errors.Is(err, errForkChoiceHeadChanged) && ctx.Err() == nil {
			log.Warn("BlockProduction: fork choice head changed during production", "slot", targetSlot, "err", err)
		}
		return nil, err
	}

	startConsensusProcessing := time.Now()

	var postState *state.CachingBeaconState
	var blockBuildingMachine *eth2.Impl
	if gloasOptions != nil {
		postState, blockBuildingMachine, err = a.processProducedBlock(baseState, block, gloasOptions.selectedBid)
	} else {
		postState, blockBuildingMachine, err = a.processProducedBlock(baseState, block)
	}
	if err != nil {
		log.Warn("Failed to process execution block", "err", err, "slot", targetSlot)
		return nil, err
	}
	if gloasOptions != nil && gloasOptions.selectedBid != nil &&
		block.BeaconBody.SignedExecutionPayloadBid == gloasOptions.selectedBid.bid {
		gloasOptions.selectedBuilderURL = gloasOptions.selectedBid.builderURL
	}
	log.Info("[Beacon API] Built block consensus-state", "slot", targetSlot, "duration", time.Since(startConsensusProcessing))
	startConsensusProcessing = time.Now()
	block.StateRoot, err = postState.HashSSZ()
	if err != nil {
		log.Warn("Failed to get state root", "err", err)
		return nil, err
	}
	log.Info("[Beacon API] Computed state root while producing slot", "slot", targetSlot, "duration", time.Since(startConsensusProcessing))

	log.Info(
		"BlockProduction: Block produced",
		"proposerIndex", block.ProposerIndex,
		"slot", targetSlot,
		"state_root", block.StateRoot,
		"execution_value", block.GetExecutionValue().String(),
		"version", block.Version(),
		"blinded", block.IsBlinded(),
		"took", time.Since(start),
	)

	rewardsCollector := blockBuildingMachine.BlockRewardsCollector
	consensusValue := consensusBlockValueWei(rewardsCollector)
	var resp *beaconhttp.BeaconResponse
	switch {
	case block.IsBlinded():
		resp = newBeaconResponse(block.ToBlinded())
	case block.Version() >= clparams.GloasVersion:
		// [Modified in Gloas:EIP7732] Return bare BeaconBlock (not BlockContents wrapper).
		// In GLOAS/ePBS, blobs are delivered via the ExecutionPayloadEnvelope, not the
		// block production response. The VC (Lighthouse v4) expects a plain BeaconBlock.
		resp = newBeaconResponse(block.ToExecution().Block)
	default:
		resp = newBeaconResponse(block.ToExecution())
	}
	resp = resp.WithVersion(block.Version()).With("execution_payload_blinded", block.IsBlinded()).
		With("execution_payload_value", block.GetExecutionValue().String()).
		With("consensus_block_value", consensusValue.String())

	executionPayloadIncluded := false
	// [New in Gloas:EIP7732] For self-build blocks, compute the unsigned ExecutionPayloadEnvelope
	// and include it in the response so the validator client can sign it.
	// The beacon block root can only be computed here (after the state root is set).
	if block.Version() >= clparams.GloasVersion && !block.IsBlinded() {
		if bid := block.BeaconBody.GetSignedExecutionPayloadBid(); bid != nil && bid.Message != nil &&
			bid.Message.BuilderIndex == clparams.BuilderIndexSelfBuild {
			// Compute the beacon block root from the finalized unsigned block.
			denebBlock := block.ToExecution()
			beaconBlockRoot, err := denebBlock.Block.HashSSZ()
			if err != nil {
				log.Warn("Failed to compute beacon block root for self-build envelope", "err", err)
			} else {
				a.telemetry.Built(targetSlot, beaconBlockRoot)
				if cached := gloasOptions.selfBuildPayload; cached != nil {
					envelope := &cltypes.ExecutionPayloadEnvelope{
						Payload:               cached.Payload,
						ExecutionRequests:     cached.ExecutionRequests,
						BuilderIndex:          clparams.BuilderIndexSelfBuild,
						BeaconBlockRoot:       beaconBlockRoot,
						ParentBeaconBlockRoot: denebBlock.Block.ParentRoot,
					}
					a.selfBuildEnvelopes.Add(selfBuildEnvelopeKey{Slot: targetSlot, BeaconBlockRoot: beaconBlockRoot}, envelope)
					if gloasOptions.includePayload {
						contents := cltypes.NewGloasBlockContents(a.beaconChainCfg, targetSlot)
						contents.Block = denebBlock.Block
						contents.ExecutionPayloadEnvelope = envelope
						contents.KZGProofs = denebBlock.KZGProofs
						contents.Blobs = denebBlock.Blobs
						resp = newBeaconResponse(contents).
							WithVersion(block.Version()).
							With("execution_payload_blinded", block.IsBlinded()).
							With("execution_payload_value", block.GetExecutionValue().String()).
							With("consensus_block_value", consensusValue.String())
						executionPayloadIncluded = true
					}
					log.Info("BlockProduction: included unsigned execution payload envelope in response",
						"slot", targetSlot, "beaconBlockRoot", beaconBlockRoot, "blockHash", bid.Message.BlockHash)
				}
			}
		}
	}
	if block.Version() >= clparams.GloasVersion {
		resp = resp.With("execution_payload_included", executionPayloadIncluded)
	}
	a.setupHeaderReponseForBlockProduction(
		w,
		block.Version(),
		block.IsBlinded(),
		executionPayloadIncluded,
		block.GetExecutionValue(),
		consensusValue,
	)
	if options := gloasBlockOptionsFromContext(ctx); options != nil && options.selectedBuilderURL != "" {
		root, err := block.ToExecution().Block.HashSSZ()
		if err != nil {
			return nil, err
		}
		if options.builderRouteReserved {
			if a.builderRoutes == nil || !a.builderRoutes.CommitReservation(root, options.selectedBuilderURL) {
				return nil, beaconhttp.NewEndpointError(http.StatusServiceUnavailable, errors.New("builder handoff reservation unavailable"))
			}
			options.builderRouteReserved = false
		}
		if err := a.setBuilderRouteHeader(w, root, options.selectedBuilderURL); err != nil {
			return nil, err
		}
	}
	signingWindow := payloadPublicationMargin(attestationDue(a.beaconChainCfg, block.Version()))
	completedAt := time.Now()
	a.payloadPreparationGate.noteProducedBlock(
		a.ethClock.GetCurrentSlot(), targetSlot,
		completedAt,
		producedBlockSigningExpiry(completedAt, a.ethClock.GetSlotTime(targetSlot), signingWindow),
	)

	return resp, nil
}

func (a *ApiHandler) setBuilderRouteHeader(w http.ResponseWriter, root common.Hash, builderURL string) error {
	if a.builderRoutes == nil || !a.builderRoutes.Add(root, builderURL) {
		return beaconhttp.NewEndpointError(http.StatusServiceUnavailable, errors.New("builder handoff capacity unavailable"))
	}
	w.Header().Set("Eth-Builder-Url", builderURL)
	return nil
}

// relayCanReplaceLocalPayload reports whether a relay bid may make the block after the local payload failed. Only a
// busy execution module qualifies: a syncing EL did not validate the head, and a payload that the EL returned but that
// failed a check is a local fault that must surface as an error. A busy error says nothing about the head, so the EL
// must have validated the head's payload, which also rules out an optimistic or invalidated head, and the relay must
// still have time to reveal the payload.
func (a *ApiHandler) relayCanReplaceLocalPayload(ctx context.Context, localErr error, baseBlockRoot common.Hash, targetSlot uint64, stateVersion clparams.StateVersion) bool {
	if ctx.Err() != nil || classifyProductionError(localErr) != productionErrorBusy {
		return false
	}
	if status, _ := a.forkchoiceStore.GetRecentExecutionPayloadStatusByRoot(baseBlockRoot); status != execution_client.PayloadStatusValidated {
		return false
	}
	cutoff := a.ethClock.GetSlotTime(targetSlot).Add(relayFallbackCutoff(attestationDue(a.beaconChainCfg, stateVersion)))
	return time.Now().Before(cutoff)
}

// relayFallbackCutoff is the latest offset from the slot start at which a relay bid may replace a failed local payload.
// It keeps half of the publication margin for the work after it: the state transition and state root of the block,
// signing the blinded block, and the relay revealing and publishing it before the attestation deadline. The other half
// lets a collection that stayed busy until the prepared collection point still qualify.
func relayFallbackCutoff(due time.Duration) time.Duration {
	return due - payloadPublicationMargin(due)/2
}

func (a *ApiHandler) produceBlock(
	ctx context.Context,
	boostFactor uint64,
	baseBlockSlot uint64,
	baseBlockRoot common.Hash,
	baseState *state.CachingBeaconState,
	targetSlot uint64,
	randaoReveal common.Bytes96,
	graffiti common.Hash,
) (block *cltypes.BlindOrExecutionBeaconBlock, err error) {
	defer func() { reportProductionFailure(err, targetSlot) }()

	stateVersion := a.beaconChainCfg.GetCurrentStateVersion(targetSlot / a.beaconChainCfg.SlotsPerEpoch)
	if err := a.awaitPendingParentPayload(ctx, baseState, baseBlockRoot, targetSlot, stateVersion); err != nil {
		return nil, err
	}
	var wg sync.WaitGroup
	// A bid that can win is not held for the local build window: the local payload is collected early, and the bid is
	// compared with that earlier, usually lower, value.
	winningBidReady := make(chan struct{})
	localCtx := context.WithValue(ctx, winningBidReadyKey{}, (<-chan struct{})(winningBidReady))
	// produce beacon body
	var (
		beaconBody     *cltypes.BeaconBody
		localExecValue *big.Int
		localErr       error
		blobs          []*cltypes.Blob
		kzgProofs      []common.Bytes48
	)
	wg.Go(func() {
		start := time.Now()
		defer func() {
			a.logger.Debug("Produced BeaconBody", "slot", targetSlot, "duration", time.Since(start))
		}()
		beaconBody, localExecValue, localErr = a.produceBeaconBody(localCtx, baseBlockSlot, baseBlockRoot, baseState, targetSlot, randaoReveal, graffiti)
		// collect blobs
		if beaconBody != nil {
			if options := gloasBlockOptionsFromContext(ctx); options != nil && options.selfBuildPayload != nil {
				for _, bundle := range options.selfBuildPayload.BlobBundles {
					blobs = append(blobs, bundle.Blob)
					kzgProofs = append(kzgProofs, bundle.KzgProofs...)
				}
				return
			}
			commitments := beaconBody.GetBlobKzgCommitments()
			if commitments == nil {
				commitments = solid.NewStaticListSSZ[*cltypes.KZGCommitment](0, 48)
			}
			for i := 0; i < commitments.Len(); i++ {
				c := commitments.Get(i)
				if c == nil {
					log.Warn("Nil commitment", "slot", targetSlot, "index", i)
					continue
				}
				blobBundle, ok := a.blobBundles.Get(common.Bytes48(*c))
				if !ok {
					log.Warn("Blob not found", "slot", targetSlot, "commitment", c)
					continue
				}

				if len(blobBundle.KzgProofs) == 0 {
					log.Warn("Blob bundle has no KZG proofs", "slot", targetSlot, "commitment", c)
					continue
				}
				blobs = append(blobs, blobBundle.Blob)
				kzgProofs = append(kzgProofs, blobBundle.KzgProofs...)
			}
		}
	})

	// get the builder payload
	var (
		builderHeader *builder.ExecutionHeader
		builderValue  *big.Int
		builderErr    error
	)
	wg.Go(func() {
		start := time.Now()
		defer func() {
			a.logger.Debug("MevBoost", "slot", targetSlot, "duration", time.Since(start))
		}()
		if shouldRequestBuilderHeader(stateVersion) {
			builderHeader, builderValue, builderErr = a.getBuilderPayload(ctx, baseState, targetSlot)
			if builderErr != nil && !errors.Is(builderErr, errBuilderNotEnabled) {
				log.Warn("Failed to get builder payload", "err", builderErr)
			}
			if builderErr == nil && builderBidCanWin(builderValue, boostFactor) {
				close(winningBidReady)
			}
		}
	})
	// wait for both tasks to finish
	wg.Wait()

	relayBid := builderHeader != nil && builderErr == nil && a.builderRelayEnabled() && stateVersion.Before(clparams.GloasVersion)
	relayReplacesLocalPayload := relayBid && boostFactor > 0 && a.relayCanReplaceLocalPayload(ctx, localErr, baseBlockRoot, targetSlot, stateVersion)
	if localErr != nil && (beaconBody == nil || (stateVersion.Before(clparams.GloasVersion) && !relayReplacesLocalPayload)) {
		return nil, localErr
	}
	if localErr != nil {
		blobs = nil
		kzgProofs = nil
	}
	// prepare basic block
	// Always use the post-ProcessSlots state to get the proposer index.
	// The state has been advanced to targetSlot, so GetBeaconProposerIndex
	// reads from the correctly-updated proposer lookahead vector (Fulu+)
	// and matches what the state transition will expect.
	proposerIndex, err := baseState.GetBeaconProposerIndex()
	if err != nil {
		return nil, err
	}
	block = &cltypes.BlindOrExecutionBeaconBlock{
		Slot:          targetSlot,
		ProposerIndex: proposerIndex,
		ParentRoot:    baseBlockRoot,
		Cfg:           a.beaconChainCfg,
	}
	if !relayBid {
		// Gloas compares P2P and configured builder bids against the local value.
		if stateVersion.AfterOrEqual(clparams.GloasVersion) {
			selfBid := beaconBody.SignedExecutionPayloadBid.Message
			options := gloasBlockOptionsFromContext(ctx)
			p2pMinBid := uint64(0)
			if options != nil && options.builderConfig != nil {
				p2pMinBid = options.builderConfig.MinBid
			}
			candidates := make([]gloasBidCandidate, 0, 1)
			if options != nil && options.builderConfig != nil && a.epbsPool != nil {
				bidKey := pool.HighestBidKey{
					Slot:            targetSlot,
					ParentBlockHash: selfBid.ParentBlockHash,
					ParentBlockRoot: selfBid.ParentBlockRoot,
				}
				if externalBid, found := a.epbsPool.HighestBids.Get(bidKey); found {
					candidates = append(candidates, gloasBidCandidate{
						bid:                 externalBid,
						boostFactor:         options.builderConfig.BuilderBoostFactor,
						maxExecutionPayment: math.MaxUint64,
						minBid:              p2pMinBid,
					})
				}
			}
			if options != nil && options.builderConfig != nil && a.builderClient != nil {
				proposerPubkey, pubkeyErr := baseState.ValidatorPublicKey(int(proposerIndex))
				if pubkeyErr == nil {
					candidates = append(candidates, a.requestConfiguredBuilderBids(ctx, baseState, targetSlot, common.Bytes48(proposerPubkey), selfBid, options.builderConfig.Builders)...)
				}
			}
			selected := selectGloasBid(localExecValue, candidates)
			if selected != nil && selected.builderURL != "" {
				if options == nil || a.builderRoutes == nil || !a.builderRoutes.Reserve() {
					log.Warn("GLOAS: builder handoff capacity unavailable, using self-build", "slot", targetSlot)
					selected = nil
				} else {
					options.builderRouteReserved = true
				}
			}
			if selected != nil {
				selected.selfBuildErr = localErr
				options.selectedBid = selected
				block.BeaconBody = beaconBody
				block.Blobs = blobs
				block.KzgProofs = kzgProofs
				block.ExecutionValue = new(big.Int)
				if localExecValue != nil {
					block.ExecutionValue.Set(localExecValue)
				}
				return block, nil
			}
			if localErr != nil {
				return nil, localErr
			}
		} else if stateVersion.AfterOrEqual(clparams.BellatrixVersion) {
			observeLocalWithoutBid(builderErr)
		}

		block.BeaconBody = beaconBody
		block.Blobs = blobs
		block.KzgProofs = kzgProofs
		block.ExecutionValue = new(big.Int).Set(localExecValue)
		return block, nil
	}

	// determine whether to use local execution node or builder
	// if exec_node_payload_value >= builder_boost_factor * (builder_payload_value // 100), then return a full (unblinded) block containing the execution node payload.
	// otherwise, return a blinded block containing the builder payload header.
	useLocalExec := localErr == nil && preferLocalExecutionValue(localExecValue, builderValue, boostFactor)
	if localErr != nil {
		log.Warn("BlockProduction: no local payload, using the relay bid", "slot", targetSlot, "err", localErr)
	}
	log.Info("Check mev bid", "useLocalExec", useLocalExec, "execValue", localExecValue, "builderValue", builderValue, "boostFactor", boostFactor, "targetSlot", targetSlot)

	if useLocalExec {
		block.BeaconBody = beaconBody
		block.Blobs = blobs
		block.KzgProofs = kzgProofs
		block.ExecutionValue = localExecValue
	} else {
		// prepare blinded block
		blindedBody, err := beaconBody.BlindedWithHeader(builderHeader.Data.Message.Header)
		if err != nil {
			return nil, err
		}
		// cpy commitments
		cpyCommitments := solid.NewStaticListSSZ[*cltypes.KZGCommitment](cltypes.MaxBlobsCommittmentsPerBlock, 48)
		for i := 0; i < builderHeader.Data.Message.BlobKzgCommitments.Len(); i++ {
			c := builderHeader.Data.Message.BlobKzgCommitments.Get(i)
			cpy := cltypes.KZGCommitment{}
			copy(cpy[:], c[:])
			cpyCommitments.Append(&cpy)
		}
		// setup blinded block
		block.BlindedBeaconBody = blindedBody.
			SetBlobKzgCommitments(cpyCommitments).
			SetExecutionRequests(builderHeader.Data.Message.ExecutionRequests)
		block.ExecutionValue = builderValue
	}
	observePayloadSelection(useLocalExec, localErr, localExecValue, builderValue)
	return block, nil
}

// Keep lookup failures distinct from rejected bids without changing the logged error.
type builderLookupError struct{ error }

func (e builderLookupError) Unwrap() error { return e.error }

func observeLocalWithoutBid(err error) {
	_, lookupFailed := errors.AsType[builderLookupError](err)
	switch {
	case errors.Is(err, errBuilderNotEnabled):
		monitor.LocalBuilderDisabled.Inc()
	case errors.Is(err, builder.ErrNoContent):
		monitor.LocalNoBid.Inc()
	case lookupFailed:
		monitor.LocalBuilderError.Inc()
	default:
		monitor.LocalInvalidBid.Inc()
	}
}

func observePayloadSelection(useLocalExec bool, localErr error, localValue, builderValue *big.Int) {
	if localErr != nil {
		monitor.BuilderLocalUnavailable.Inc()
		return
	}
	// The boost factor only explains the choice when it changed the winner.
	cmp := localValue.Cmp(builderValue)
	switch {
	case useLocalExec && cmp < 0:
		monitor.LocalByBoost.Inc()
	case useLocalExec && cmp == 0:
		monitor.LocalTie.Inc()
	case useLocalExec:
		monitor.LocalHigherValue.Inc()
	case cmp >= 0:
		monitor.BuilderByBoost.Inc()
	default:
		monitor.BuilderHigherValue.Inc()
	}
}

func shouldRequestBuilderHeader(stateVersion clparams.StateVersion) bool {
	// Gloas receives external builder bids through ePBS gossip instead of the legacy Builder API.
	return stateVersion.Before(clparams.GloasVersion)
}

type winningBidReadyKey struct{}

// winningBidReadyFromContext returns the channel that is closed once a builder bid that can win has
// arrived, or nil when production has no such bid to wait for.
func winningBidReadyFromContext(ctx context.Context) <-chan struct{} {
	ready, _ := ctx.Value(winningBidReadyKey{}).(<-chan struct{})
	return ready
}

// builderBidCanWin reports whether a bid could be selected over the local payload: its boosted
// value must be positive.
func builderBidCanWin(valueWei *big.Int, boostFactor uint64) bool {
	return valueWei != nil && !preferLocalExecutionValue(new(big.Int), valueWei, boostFactor)
}

func preferLocalExecutionValue(localValueWei, builderValueWei *big.Int, boostFactor uint64) bool {
	if builderValueWei == nil {
		return true
	}
	localWeightedValue := new(big.Int).Mul(localValueWei, big.NewInt(100))
	builderWeightedValue := new(big.Int).Mul(builderValueWei, new(big.Int).SetUint64(boostFactor))
	return localWeightedValue.Cmp(builderWeightedValue) >= 0
}

func selectHigherGloasP2PBidValue(
	localValueWei *big.Int,
	externalBid *cltypes.SignedExecutionPayloadBid,
) (*big.Int, bool) {
	if externalBid == nil || externalBid.Message == nil {
		return localValueWei, false
	}
	externalValueWei := gweiToWei(new(big.Int).SetUint64(externalBid.Message.Value))
	if localValueWei.Cmp(externalValueWei) >= 0 {
		return localValueWei, false
	}
	return externalValueWei, true
}

func (a *ApiHandler) processProducedBlock(
	baseState *state.CachingBeaconState,
	block *cltypes.BlindOrExecutionBeaconBlock,
	selectedCandidates ...*gloasBidCandidate,
) (*state.CachingBeaconState, *eth2.Impl, error) {
	return a.processProducedBlockWithProcessor(baseState, block, processBlockForProduction, selectedCandidates...)
}

func (a *ApiHandler) processProducedBlockWithProcessor(
	baseState *state.CachingBeaconState,
	block *cltypes.BlindOrExecutionBeaconBlock,
	processBlock func(*state.CachingBeaconState, *cltypes.BlindOrExecutionBeaconBlock) (*eth2.Impl, error),
	selectedCandidates ...*gloasBidCandidate,
) (*state.CachingBeaconState, *eth2.Impl, error) {
	if block == nil {
		return baseState, nil, errors.New("cannot process nil block")
	}
	if block.BeaconBody == nil && block.BlindedBeaconBody == nil {
		return baseState, nil, errors.New("cannot process block without body")
	}
	// Gloas carries its signed builder bid in the full body and has no blinded block form.
	if block.Version().AfterOrEqual(clparams.GloasVersion) && block.BeaconBody == nil {
		return baseState, nil, errors.New("cannot process blinded Gloas block")
	}
	hasSelectedCandidate := len(selectedCandidates) > 0 && selectedCandidates[0] != nil
	if block.Version().Before(clparams.GloasVersion) || (a.epbsPool == nil && !hasSelectedCandidate) {
		blockMachine, err := processBlock(baseState, block)
		return baseState, blockMachine, err
	}

	selfBid := block.BeaconBody.GetSignedExecutionPayloadBid()
	if selfBid == nil || selfBid.Message == nil {
		blockMachine, err := processBlock(baseState, block)
		return baseState, blockMachine, err
	}
	if !hasSelectedCandidate && selfBid.Message.BuilderIndex != clparams.BuilderIndexSelfBuild {
		blockMachine, err := processBlock(baseState, block)
		return baseState, blockMachine, err
	}
	bidKey := pool.HighestBidKey{
		Slot:            block.Slot,
		ParentBlockHash: selfBid.Message.ParentBlockHash,
		ParentBlockRoot: selfBid.Message.ParentBlockRoot,
	}
	selfExecutionValue := block.GetExecutionValue()
	var externalBid *cltypes.SignedExecutionPayloadBid
	var selectedValueWei *big.Int
	var selected bool
	var selfBuildErr error
	if len(selectedCandidates) > 0 {
		candidate := selectedCandidates[0]
		if candidate != nil {
			externalBid = candidate.bid
			selectedValueWei = candidate.executionValueWei
			selected = externalBid != nil && externalBid.Message != nil && selectedValueWei != nil
			selfBuildErr = candidate.selfBuildErr
		}
	} else {
		externalBid, _ = a.epbsPool.GetHighestBid(bidKey)
		selectedValueWei, selected = selectHigherGloasP2PBidValue(selfExecutionValue, externalBid)
	}
	if !selected {
		blockMachine, err := processBlock(baseState, block)
		return baseState, blockMachine, err
	}

	// Process the external candidate on copies so the self-build remains available as a fallback.
	candidateState, err := baseState.Copy()
	if err != nil {
		if selfBuildErr != nil {
			return baseState, nil, fmt.Errorf("external builder state copy failed: %w; self-build unavailable: %w", err, selfBuildErr)
		}
		log.Warn("GLOAS: failed to copy state for external bid; using self-build",
			"slot", block.Slot,
			"builderIndex", externalBid.Message.BuilderIndex,
			"bidValueGwei", externalBid.Message.Value,
			"err", err)
		blockMachine, processErr := processBlock(baseState, block)
		return baseState, blockMachine, processErr
	}

	candidateBlock := *block
	candidateBody := *block.BeaconBody
	candidateBlock.BeaconBody = &candidateBody
	candidateBlock.BeaconBody.SignedExecutionPayloadBid = externalBid
	candidateBlock.Blobs = nil
	candidateBlock.KzgProofs = nil
	candidateBlock.ExecutionValue = selectedValueWei

	candidateMachine, candidateErr := processBlock(candidateState, &candidateBlock)
	if candidateErr == nil {
		*block = candidateBlock
		log.Info("GLOAS: selected external builder bid over self-build",
			"slot", block.Slot,
			"builderIndex", externalBid.Message.BuilderIndex,
			"bidValueWei", selectedValueWei,
			"localValueWei", selfExecutionValue)
		return candidateState, candidateMachine, nil
	}

	// Candidate processing includes work unrelated to the bid. Evict only errors
	// marked as deterministic bid-validation failures.
	bidEvicted := false
	if a.epbsPool != nil && errors.Is(candidateErr, machine.ErrInvalidExecutionPayloadBid) {
		bidEvicted = a.epbsPool.RemoveHighestBid(bidKey, externalBid)
	}
	if selfBuildErr != nil {
		return baseState, nil, fmt.Errorf(
			"external builder transition failed (bid evicted: %t): %w; self-build unavailable: %w",
			bidEvicted,
			candidateErr,
			selfBuildErr,
		)
	}
	selfBuildMachine, fallbackErr := processBlock(baseState, block)
	if fallbackErr != nil {
		return baseState, selfBuildMachine, fmt.Errorf(
			"external builder transition failed (bid evicted: %t): %w; self-build fallback failed: %w",
			bidEvicted,
			candidateErr,
			fallbackErr,
		)
	}

	log.Warn("GLOAS: external builder bid failed production transition; using self-build",
		"slot", block.Slot,
		"builderIndex", externalBid.Message.BuilderIndex,
		"bidValueGwei", externalBid.Message.Value,
		"evicted", bidEvicted,
		"err", candidateErr)
	return baseState, selfBuildMachine, nil
}

func processBlockForProduction(productionState *state.CachingBeaconState, block *cltypes.BlindOrExecutionBeaconBlock) (*eth2.Impl, error) {
	blockMachine := &eth2.Impl{BlockRewardsCollector: &eth2.BlockRewardsCollector{}}
	return blockMachine, machine.ProcessBlock(blockMachine, productionState, block.ToGeneric())
}

func gweiToWei(value *big.Int) *big.Int {
	return new(big.Int).Mul(value, big.NewInt(common.GWei))
}

func consensusBlockValueWei(rewards *eth2.BlockRewardsCollector) *big.Int {
	total := new(big.Int).SetUint64(rewards.Attestations)
	total.Add(total, new(big.Int).SetUint64(rewards.ProposerSlashings))
	total.Add(total, new(big.Int).SetUint64(rewards.AttesterSlashings))
	total.Add(total, new(big.Int).SetUint64(rewards.SyncAggregate))
	return gweiToWei(total)
}

type gloasBidCandidate struct {
	bid                 *cltypes.SignedExecutionPayloadBid
	boostFactor         uint64
	maxExecutionPayment uint64
	minBid              uint64
	builderURL          string
	executionValueWei   *big.Int
	selfBuildErr        error
}

type executionPayloadBidValidator interface {
	ValidateBid(context.Context, *cltypes.SignedExecutionPayloadBid) error
}

func selectGloasBid(localExecutionValueWei *big.Int, candidates []gloasBidCandidate) *gloasBidCandidate {
	var localWeighted *big.Int
	if localExecutionValueWei != nil {
		localWeighted = new(big.Int).Mul(new(big.Int).Set(localExecutionValueWei), big.NewInt(100))
	}
	var best *gloasBidCandidate
	bestWeighted := new(big.Int)
	for i := range candidates {
		candidate := &candidates[i]
		if candidate.bid == nil || candidate.bid.Message == nil {
			continue
		}
		countedExecutionPayment := min(candidate.bid.Message.ExecutionPayment, candidate.maxExecutionPayment)
		selectionValue, carry := bits.Add64(candidate.bid.Message.Value, countedExecutionPayment, 0)
		if carry != 0 {
			selectionValue = math.MaxUint64
		}
		if selectionValue < candidate.minBid {
			continue
		}
		selectionValueWei := new(big.Int).Mul(new(big.Int).SetUint64(selectionValue), big.NewInt(1_000_000_000))
		weighted := new(big.Int).Mul(selectionValueWei, new(big.Int).SetUint64(candidate.boostFactor))
		if best == nil || weighted.Cmp(bestWeighted) > 0 {
			actualValue := new(big.Int).Add(
				new(big.Int).SetUint64(candidate.bid.Message.Value),
				new(big.Int).SetUint64(candidate.bid.Message.ExecutionPayment),
			)
			candidate.executionValueWei = new(big.Int).Mul(actualValue, big.NewInt(1_000_000_000))
			best = candidate
			bestWeighted.Set(weighted)
		}
	}
	if best == nil || localWeighted != nil && localWeighted.Cmp(bestWeighted) >= 0 {
		return nil
	}
	return best
}

func (a *ApiHandler) requestConfiguredBuilderBids(
	ctx context.Context,
	baseState *state.CachingBeaconState,
	targetSlot uint64,
	proposerPubkey common.Bytes48,
	parentBid *cltypes.ExecutionPayloadBid,
	entries []*cltypes.BuilderEntry,
) []gloasBidCandidate {
	if parentBid == nil || len(entries) == 0 {
		return nil
	}
	parentGasLimit, ok := a.forkchoiceStore.GetExecutionPayloadGasLimit(parentBid.ParentBlockHash)
	if !ok {
		a.logger.Debug("Skipping configured builder bids because parent gas limit is unavailable", "parentBlockHash", parentBid.ParentBlockHash)
		return nil
	}
	proposerIndex, err := baseState.GetBeaconProposerIndexForSlot(targetSlot)
	if err != nil {
		return nil
	}
	expectedFeeRecipient := a.feeRecipientForProposal(baseState, targetSlot, proposerIndex, clparams.GloasVersion)
	targetGasLimit := parentBid.GasLimit
	if configured := a.targetGasLimitForProposal(baseState, targetSlot, proposerIndex, clparams.GloasVersion); configured != nil {
		targetGasLimit = uint64(*configured)
	}
	timeout := time.Second
	if deadline, ok := ctx.Deadline(); ok {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return nil
		}
		timeout = min(timeout, remaining)
	}
	type result struct {
		entry *cltypes.BuilderEntry
		bid   *cltypes.SignedExecutionPayloadBid
	}
	results := make(chan result, len(entries))
	var wg sync.WaitGroup
	for _, entry := range entries {
		if entry == nil {
			continue
		}
		wg.Go(func() {
			bid, err := a.builderClient.RequestExecutionPayloadBid(ctx, entry.URL, targetSlot,
				parentBid.ParentBlockHash, parentBid.ParentBlockRoot, proposerPubkey, entry.Auth, timeout)
			if err != nil {
				a.logger.Debug("Builder API bid request failed", "url", entry.URL, "err", err)
				return
			}
			results <- result{entry: entry, bid: bid}
		})
	}
	wg.Wait()
	close(results)

	builders := baseState.GetBuilders()
	candidates := make([]gloasBidCandidate, 0, len(results))
	for result := range results {
		bid := result.bid
		if bid == nil || bid.Message == nil || bid.Message.Slot != targetSlot ||
			bid.Message.ParentBlockHash != parentBid.ParentBlockHash || bid.Message.ParentBlockRoot != parentBid.ParentBlockRoot {
			continue
		}
		if bid.Message.FeeRecipient != expectedFeeRecipient {
			continue
		}
		if !clservices.IsGasLimitTargetCompatible(parentGasLimit, bid.Message.GasLimit, targetGasLimit) {
			continue
		}
		if builders == nil || bid.Message.BuilderIndex >= uint64(builders.Len()) {
			continue
		}
		builderRecord := builders.Get(int(bid.Message.BuilderIndex))
		if builderRecord == nil || len(result.entry.BuilderPubkeys) != 0 && !slices.Contains(result.entry.BuilderPubkeys, builderRecord.Pubkey) {
			continue
		}
		validator, ok := a.executionPayloadBidService.(executionPayloadBidValidator)
		if !ok {
			continue
		}
		if err := validator.ValidateBid(ctx, bid); err != nil {
			a.logger.Debug("Builder API returned invalid bid", "url", result.entry.URL, "err", err)
			continue
		}
		candidates = append(candidates, gloasBidCandidate{
			bid:                 bid,
			boostFactor:         result.entry.BuilderBoostFactor,
			maxExecutionPayment: result.entry.MaxExecutionPayment,
			minBid:              result.entry.MinBid,
			builderURL:          result.entry.URL,
		})
	}
	return candidates
}

func (a *ApiHandler) getBuilderPayload(
	ctx context.Context,
	baseState *state.CachingBeaconState,
	targetSlot uint64,
) (*builder.ExecutionHeader, *big.Int, error) {
	if !a.builderRelayEnabled() {
		return nil, nil, errBuilderNotEnabled
	}

	proposerIndex, err := baseState.GetBeaconProposerIndexForSlot(targetSlot)
	if err != nil {
		return nil, nil, builderLookupError{err}
	}
	// pub key of the proposer
	pubKey, err := baseState.ValidatorPublicKey(int(proposerIndex))
	if err != nil {
		return nil, nil, builderLookupError{err}
	}
	parentHash := baseState.LatestExecutionPayloadHeader().BlockHash
	header, err := a.builderClient.GetHeader(ctx, int64(targetSlot), parentHash, common.Bytes48(pubKey))
	if err != nil {
		return nil, nil, builderLookupError{err}
	} else if header == nil {
		return nil, nil, errors.New("no error but nil header")
	}

	// check the version
	curVersion := baseState.Version().String()
	if !strings.EqualFold(header.Version, curVersion) {
		return nil, nil, fmt.Errorf("invalid version %s, expected %s", header.Version, curVersion)
	}
	blockValue := header.BlockValue()
	if blockValue == nil {
		return nil, nil, fmt.Errorf("invalid builder block value %q", header.Data.Message.Value)
	}
	message := &header.Data.Message
	if message.Header == nil {
		return nil, nil, errors.New("missing execution payload header")
	}
	if message.Header.ParentHash != parentHash {
		return nil, nil, fmt.Errorf(
			"builder payload parent hash %s does not match requested parent %s",
			message.Header.ParentHash,
			parentHash,
		)
	}
	if message.Header.BlockHash == (common.Hash{}) {
		return nil, nil, errors.New("builder payload has zero block hash")
	}
	// A relay bid must describe the payload requested for this slot. Reject mismatches
	// before bid selection so production can keep the valid local payload.
	targetEpoch := targetSlot / a.beaconChainCfg.SlotsPerEpoch
	expectedPrevRandao := common.Hash(baseState.GetRandaoMixes(targetEpoch))
	if message.Header.PrevRandao != expectedPrevRandao {
		return nil, nil, fmt.Errorf(
			"builder payload prev randao %s does not match expected %s",
			message.Header.PrevRandao,
			expectedPrevRandao,
		)
	}
	expectedTimestamp := state.ComputeTimestampAtSlot(baseState, targetSlot)
	if message.Header.Time != expectedTimestamp {
		return nil, nil, fmt.Errorf(
			"builder payload timestamp %d does not match expected %d",
			message.Header.Time,
			expectedTimestamp,
		)
	}
	if baseState.Version().AfterOrEqual(clparams.CapellaVersion) {
		// Withdrawals are fixed by the beacon state; the relay cannot choose a different list.
		expected, err := state.GetExpectedWithdrawals(baseState, targetEpoch)
		if err != nil {
			return nil, nil, builderLookupError{err}
		}
		expectedRoot, err := merkle_tree.ListObjectSSZRoot(expected.Withdrawals, a.beaconChainCfg.MaxWithdrawalsPerPayload)
		if err != nil {
			return nil, nil, builderLookupError{err}
		}
		if message.Header.WithdrawalsRoot != expectedRoot {
			return nil, nil, fmt.Errorf("builder payload withdrawals root %s does not match expected %s", message.Header.WithdrawalsRoot, common.Hash(expectedRoot))
		}
	}
	if message.BlobKzgCommitments == nil {
		return nil, nil, errors.New("missing blob KZG commitments")
	}
	if baseState.Version() >= clparams.ElectraVersion && message.ExecutionRequests == nil {
		return nil, nil, errors.New("missing execution requests")
	}
	message.Header.SetVersion(baseState.Version())
	// A non-nil commitment list can still contain nil entries, including before Deneb.
	for i := 0; i < message.BlobKzgCommitments.Len(); i++ {
		c := message.BlobKzgCommitments.Get(i)
		if c == nil {
			return nil, nil, errors.New("nil blob kzg commitment")
		}
	}
	// Blob schedules can change the limit without changing the state version.
	if baseState.Version() >= clparams.DenebVersion {
		maxBlobs := a.beaconChainCfg.MaxBlobsPerBlockByVersion(baseState.Version())
		if baseState.Version() >= clparams.FuluVersion {
			maxBlobs = a.beaconChainCfg.GetBlobParameters(targetEpoch).MaxBlobsPerBlock
		}
		if uint64(message.BlobKzgCommitments.Len()) > maxBlobs {
			return nil, nil, fmt.Errorf("too many blob kzg commitments: %d", message.BlobKzgCommitments.Len())
		}
	}
	if baseState.Version() >= clparams.ElectraVersion && header.Data.Message.ExecutionRequests != nil {
		if err := validateBuilderExecutionRequests(a.beaconChainCfg, baseState.Version(), header.Data.Message.ExecutionRequests); err != nil {
			return nil, nil, err
		}
	}
	if err := header.VerifySignature(a.beaconChainCfg, baseState.Version()); err != nil {
		return nil, nil, err
	}

	return header, blockValue, nil
}

func validateBuilderExecutionRequests(cfg *clparams.BeaconChainConfig, version clparams.StateVersion, requests *cltypes.ExecutionRequests) error {
	depositLimit := int(cfg.MaxDepositRequestsPerPayload)
	if version >= clparams.GloasVersion {
		depositLimit = int(clparams.MaxChunkSize) / solid.SizeDepositRequest
	}
	if requests.Deposits != nil && requests.Deposits.Len() > depositLimit {
		return fmt.Errorf("too many deposit requests: %d", requests.Deposits.Len())
	}
	if requests.Withdrawals != nil && requests.Withdrawals.Len() > int(cfg.MaxWithdrawalRequestsPerPayload) {
		return fmt.Errorf("too many withdrawal requests: %d", requests.Withdrawals.Len())
	}
	if requests.Consolidations != nil && requests.Consolidations.Len() > int(cfg.MaxConsolidationRequestsPerPayload) {
		return fmt.Errorf("too many consolidation requests: %d", requests.Consolidations.Len())
	}
	return nil
}

func (a *ApiHandler) produceBeaconBody(
	ctx context.Context,
	baseBlockSlot uint64,
	baseBlockRoot common.Hash,
	baseState *state.CachingBeaconState,
	targetSlot uint64,
	randaoReveal common.Bytes96,
	graffiti common.Hash,
) (*cltypes.BeaconBody, *big.Int, error) {
	if targetSlot <= baseBlockSlot {
		return nil, nil, fmt.Errorf(
			"target slot %d must be greater than base block slot %d",
			targetSlot,
			baseBlockSlot,
		)
	}
	var wg sync.WaitGroup
	stateVersion := a.beaconChainCfg.GetCurrentStateVersion(
		targetSlot / a.beaconChainCfg.SlotsPerEpoch,
	)
	beaconBody := cltypes.NewBeaconBody(a.beaconChainCfg, stateVersion)
	// Setup body.
	beaconBody.RandaoReveal = randaoReveal
	if options := gloasBlockOptionsFromContext(ctx); options != nil && options.vrfProof != nil {
		beaconBody.VRFProof = (*cltypes.VRFProof)(options.vrfProof)
	}
	beaconBody.Graffiti = graffiti
	beaconBody.Version = stateVersion
	if stateVersion.AfterOrEqual(clparams.FuluVersion) && !stateVersion.IsHezeLineage() {
		beaconBody.Eth1Data = baseState.Eth1Data().Copy()
	}

	payloadSource, err := a.resolveExecutionPayloadSource(baseState, baseBlockRoot, targetSlot, stateVersion)
	if err != nil {
		return nil, nil, err
	}
	if stateVersion.AfterOrEqual(clparams.GloasVersion) {
		switch payloadSource.gloasPath {
		case gloasPayloadPathPending, gloasPayloadPathEmpty, gloasPayloadPathReorgToEmpty:
			fields := []any{
				"slot", targetSlot,
				"head", baseBlockRoot,
				"path", payloadSource.gloasPath.String(),
			}
			logFallback := a.logger.Info
			if payloadSource.gloasPath == gloasPayloadPathPending {
				logFallback = a.logger.Warn
				if payloadSource.fallbackCause != nil {
					fields = append(fields, "err", payloadSource.fallbackCause)
				}
			}
			logFallback("BlockProduction: building on EMPTY Gloas parent", fields...)
		}
		pendingBid := beaconBody.SignedExecutionPayloadBid
		if pendingBid == nil || pendingBid.Message == nil {
			return nil, nil, errors.New("produceBeaconBody: missing Gloas execution payload bid")
		}
		pendingBid.Message.Slot = targetSlot
		pendingBid.Message.ParentBlockRoot = baseBlockRoot
		pendingBid.Message.ParentBlockHash = payloadSource.head
	}
	head := payloadSource.head
	parentPayloadState, err := parentPayloadAppliedState(baseState, payloadSource)
	if err != nil {
		return nil, nil, fmt.Errorf("produceBeaconBody: derive parent payload state: %w", err)
	}
	// Block processing applies a FULL parent payload before the operations: its execution requests can
	// start an exit, and it sets the payload availability bit that the head flag of a vote reads.
	operationsState := cmp.Or(parentPayloadState, baseState)
	if payloadSource.parentExecutionRequests != nil {
		beaconBody.ParentExecutionRequests = payloadSource.parentExecutionRequests
	}
	finalizedHash, safeHash := a.payloadBuildFinalityHashes(baseState, baseBlockRoot, head)
	proposerIndex, err := baseState.GetBeaconProposerIndexForSlot(targetSlot)
	if err != nil {
		return nil, nil, err
	}
	targetGasLimit := a.targetGasLimitForProposal(baseState, targetSlot, proposerIndex, stateVersion)
	var executionPayload *cltypes.Eth1Block
	// Keep the produced block's value independent from the engine-owned value.
	executionValue := new(big.Int)
	var gloasBlobBundles []BlobBundle
	// One collector per concurrent body step. Sharing one would be a write-write race whenever
	// two steps fail together.
	var executionErr, syncAggregateErr error
	var executionRequestsRoot common.Hash
	// [New in Gloas:EIP7732] saved for envelope construction.
	// Always initialize for GLOAS so EncodeSSZ never sees nil sub-fields.
	var gloasExecRequests *cltypes.ExecutionRequests
	if stateVersion.AfterOrEqual(clparams.GloasVersion) {
		gloasExecRequests = cltypes.NewExecutionRequestsWithVersion(a.beaconChainCfg, stateVersion)
	}

	blockRoot := baseBlockRoot
	// Process the execution data in a thread.
	wg.Go(func() {
		start := time.Now()
		defer func() {
			log.Info("BlockProduction: ForkChoiceUpdate&GetPayload took", "duration", time.Since(start))
		}()
		retryTime := 10 * time.Millisecond
		var feeRecipient common.Address
		if options := gloasBlockOptionsFromContext(ctx); options != nil && options.payloadFeeRecipient != nil {
			feeRecipient = *options.payloadFeeRecipient
		} else {
			feeRecipient = a.feeRecipientForProposal(baseState, targetSlot, proposerIndex, stateVersion)
		}
		withdrawals, err := a.expectedWithdrawals(baseState, parentPayloadState, targetSlot)
		if err != nil {
			executionErr = fmt.Errorf("produceBeaconBody: expected withdrawals: %w", err)
			return
		}
		slotNumber := hexutil.Uint64(targetSlot)
		attrs := a.payloadBuildAttributes(
			baseState, blockRoot, targetSlot, feeRecipient, withdrawals, &slotNumber, targetGasLimit, stateVersion,
		)
		idBytes, err := a.engine.ForkChoiceUpdate(
			ctx,
			finalizedHash,
			safeHash,
			head,
			attrs,
			stateVersion,
		)
		if err != nil {
			executionErr = fmt.Errorf("produceBeaconBody: forkchoice update: %w",
				preserveProductionCancellation(ctx.Err(), err))
			return
		}
		if len(idBytes) == 0 {
			executionErr = errors.New("produceBeaconBody: forkchoice update returned no payload ID (EL may be syncing)")
			return
		}
		// The builder starts building once the forkchoice update returns, so a slow update must not
		// use up its build time.
		builderStartedAt := time.Now()
		slotStart := a.ethClock.GetSlotTime(targetSlot)
		warmup, preparedHead, preparedIDMismatch := a.preparedPayload.warmupAndMismatch(targetSlot, idBytes, builderStartedAt)
		if preparedIDMismatch {
			a.logger.Info(
				"PayloadPreparation: prepared payload ID did not match production",
				"slot", targetSlot,
				"preparedHead", preparedHead,
				"productionHead", blockRoot,
			)
		}
		buildWindow := computeBlockBuilderWindow(builderStartedAt, slotStart, a.beaconChainCfg, stateVersion, warmup)
		buildWindow.collectEarly = winningBidReadyFromContext(ctx)
		options := gloasBlockOptionsFromContext(ctx)
		recordMetrics := options == nil || !options.bidRequest
		payload, bundles, requestsBundle, blockValue, err := pollAssembledPayload(
			ctx, buildWindow, retryTime,
			func() (*cltypes.Eth1Block, *engine_types.BlobsBundle, *typesproto.RequestsBundle, *big.Int, error) {
				p, b, rb, v, getErr := a.engine.GetAssembledBlock(ctx, idBytes, stateVersion)
				if getErr != nil && recordMetrics {
					payloadPollFailures.WithLabelValues(payloadPollFailureReason(getErr)).Inc()
				}
				return p, b, rb, v, getErr
			},
		)
		if err == nil && payload != nil && recordMetrics {
			payloadCollectedSeconds[warmup > 0].Observe(time.Since(slotStart).Seconds())
		}
		if err != nil {
			executionErr = fmt.Errorf("produceBeaconBody: %w", err)
			return
		}
		if bundles == nil {
			if stateVersion.AfterOrEqual(clparams.DenebVersion) {
				executionErr = fmt.Errorf("produceBeaconBody: %w: missing blobs bundle", execution_client.ErrInvalidGetPayloadResponse)
				return
			}
			bundles = &engine_types.BlobsBundle{}
		}
		// Determine block value
		if blockValue != nil {
			executionValue.Set(blockValue)
		}

		if stateVersion.Before(clparams.FuluVersion) {
			if len(bundles.Blobs) != len(bundles.Proofs) ||
				len(bundles.Commitments) != len(bundles.Proofs) {
				executionErr = errors.New("produceBeaconBody: invalid blobs bundle")
				return
			}
		} else {
			if len(bundles.Blobs) != len(bundles.Commitments) ||
				len(bundles.Proofs) != len(bundles.Blobs)*int(a.beaconChainCfg.NumberOfColumns) {
				executionErr = errors.New("produceBeaconBody: invalid peerdas bundle")
				return
			}
			for _, proof := range bundles.Proofs {
				if len(proof) != length.Bytes48 {
					executionErr = errors.New("produceBeaconBody: invalid proof length")
					return
				}
			}
		}

		for i := range bundles.Blobs {
			if len(bundles.Commitments[i]) != length.Bytes48 {
				executionErr = errors.New("produceBeaconBody: invalid commitment length")
				return
			}
			if stateVersion.Before(clparams.FuluVersion) && len(bundles.Proofs[i]) != length.Bytes48 {
				executionErr = errors.New("produceBeaconBody: invalid proof length")
				return
			}
			if len(bundles.Blobs[i]) != cltypes.BYTES_PER_BLOB {
				executionErr = errors.New("produceBeaconBody: invalid blob length")
				return
			}

			var blobBundle BlobBundle
			// TODO: after the hard fork, remove this legacy code
			if stateVersion.Before(clparams.FuluVersion) {
				blobBundle = BlobBundle{
					Blob:       (*cltypes.Blob)(bundles.Blobs[i]),
					KzgProofs:  []common.Bytes48{common.Bytes48(bundles.Proofs[i])},
					Commitment: common.Bytes48(bundles.Commitments[i]),
				}
			} else {
				kzgProofs := make([]common.Bytes48, a.beaconChainCfg.NumberOfColumns)
				for j := uint64(0); j < a.beaconChainCfg.NumberOfColumns; j++ {
					kzgProofs[j] = common.Bytes48(bundles.Proofs[i*int(a.beaconChainCfg.NumberOfColumns)+int(j)])
				}
				blobBundle = BlobBundle{
					Blob:       (*cltypes.Blob)(bundles.Blobs[i]),
					KzgProofs:  kzgProofs,
					Commitment: common.Bytes48(bundles.Commitments[i]),
				}
			}
			a.blobBundles.Add(blobBundle.Commitment, blobBundle)
			if stateVersion.AfterOrEqual(clparams.GloasVersion) {
				gloasBlobBundles = append(gloasBlobBundles, blobBundle)
			}

			// Assemble the KZG commitments list
			if stateVersion.Before(clparams.GloasVersion) {
				// Pre-GLOAS: commitments in BeaconBody
				var c cltypes.KZGCommitment
				copy(c[:], bundles.Commitments[i])
				beaconBody.BlobKzgCommitments.Append(&c)
			} else {
				// GLOAS: commitments in the bid
				var c cltypes.KZGCommitment
				copy(c[:], bundles.Commitments[i])
				beaconBody.SignedExecutionPayloadBid.Message.BlobKzgCommitments.Append(&c)
			}
		}

		if requestsBundle != nil && requestsBundle.GetRequests() != nil {
			requests := requestsBundle.GetRequests()
			if len(requests) > 0 {
				log.Info("BlockProduction: Received requests bundle", "len", len(requests))
			}

			requestList := make([]hexutil.Bytes, len(requests))
			for i := range requests {
				requestList[i] = requests[i]
			}
			execReqs, err := cltypes.DecodeExecutionRequestsList(a.beaconChainCfg, requestList, stateVersion)
			if err != nil {
				executionErr = fmt.Errorf("produceBeaconBody: invalid execution requests bundle: %w", err)
				return
			}
			if stateVersion.Before(clparams.GloasVersion) {
				beaconBody.ExecutionRequests = execReqs
			} else {
				gloasExecRequests = execReqs
			}
		}

		// GLOAS: compute the bid's ExecutionRequestsRoot from the envelope request container.
		if stateVersion.AfterOrEqual(clparams.GloasVersion) {
			// Always compute the root from the (possibly empty) gloasExecRequests
			// so the bid's ExecutionRequestsRoot matches the envelope's actual root.
			root, err := gloasExecRequests.HashSSZ()
			if err != nil {
				executionErr = fmt.Errorf("produceBeaconBody: execution requests root: %w", err)
			} else {
				executionRequestsRoot = common.Hash(root)
			}
		}

		// Setup executionPayload
		executionPayload = cltypes.NewEth1Block(beaconBody.Version, a.beaconChainCfg)
		executionPayload.BlockHash = payload.BlockHash
		executionPayload.ParentHash = payload.ParentHash
		executionPayload.StateRoot = payload.StateRoot
		executionPayload.ReceiptsRoot = payload.ReceiptsRoot
		executionPayload.LogsBloom = payload.LogsBloom
		executionPayload.BlockNumber = payload.BlockNumber
		executionPayload.GasLimit = payload.GasLimit
		executionPayload.GasUsed = payload.GasUsed
		executionPayload.Time = payload.Time
		executionPayload.Extra = payload.Extra
		executionPayload.BlobGasUsed = payload.BlobGasUsed
		executionPayload.ExcessBlobGas = payload.ExcessBlobGas
		executionPayload.BaseFeePerGas = payload.BaseFeePerGas
		executionPayload.BlockHash = payload.BlockHash
		executionPayload.FeeRecipient = payload.FeeRecipient
		executionPayload.PrevRandao = payload.PrevRandao
		// Reset the limit of withdrawals
		executionPayload.Withdrawals = solid.NewStaticListSSZ[*cltypes.Withdrawal](
			int(a.beaconChainCfg.MaxWithdrawalsPerPayload),
			44,
		)
		if payload.Withdrawals == nil {
			// Before Capella the execution payload has no withdrawals field; from Capella on the
			// engine API makes it mandatory, so its absence is a structurally invalid response.
			if stateVersion.AfterOrEqual(clparams.CapellaVersion) {
				executionErr = fmt.Errorf("produceBeaconBody: %w: missing withdrawals", execution_client.ErrInvalidGetPayloadResponse)
				return
			}
		} else {
			payload.Withdrawals.Range(
				func(index int, value *cltypes.Withdrawal, length int) bool {
					executionPayload.Withdrawals.Append(value)
					return true
				},
			)
		}
		executionPayload.Transactions = payload.Transactions
		executionPayload.BlockAccessList = payload.BlockAccessList
		executionPayload.SlotNumber = payload.SlotNumber
		// Cache the block body so the beacon API can return transactions
		// immediately, before the EL commits to its database.
		a.cacheExecutionBody(payload)
	})
	// process the sync aggregate in parallel
	wg.Go(func() {
		if !stateVersion.HasSyncCommittee() {
			return
		}
		start := time.Now()
		defer func() {
			log.Info("BlockProduction: GetSyncAggregate took", "duration", time.Since(start))
		}()
		aggregate, err := a.syncMessagePool.GetSyncAggregate(targetSlot-1, blockRoot)
		if err != nil {
			syncAggregateErr = fmt.Errorf("produceBeaconBody: sync aggregate: %w", err)
			return
		}
		beaconBody.SyncAggregate = aggregate
	})
	// Process operations all in parallel with each other.
	wg.Go(func() {
		start := time.Now()
		defer func() {
			poolSize := len(a.operationsPool.AttestationsPool.Raw())
			localAggregates := 0
			if a.aggregatePool != nil {
				localAggregates = len(a.aggregatePool.Aggregates())
			}
			attCount := 0
			if beaconBody.Attestations != nil {
				attCount = beaconBody.Attestations.Len()
			}
			log.Info("BlockProduction: GetBlockOperations&findBestAttestations took", "duration", time.Since(start), "poolSize", poolSize, "localAggregates", localAggregates, "selectedAtts", attCount)
		}()
		attesterSlashings, proposerSlashings, voluntaryExits, executionChanges := a.getBlockOperations(
			operationsState,
			targetSlot,
		)
		beaconBody.AttesterSlashings, beaconBody.ProposerSlashings = attesterSlashings, proposerSlashings
		if stateVersion < clparams.IzarVersion {
			beaconBody.VoluntaryExits, beaconBody.ExecutionChanges = voluntaryExits, executionChanges
			beaconBody.Attestations = a.findBestAttestationsForBlockProduction(operationsState)
		} else {
			var singles []*solid.SingleAttestation
			if a.operationsPool.PQAttestations != nil {
				singles = a.operationsPool.PQAttestations.Singles()
			}
			beaconBody.Attestations = a.computeBlockAttestationsIzar(operationsState, singles, attesterSlashings)
		}
	})
	wg.Wait()
	if syncAggregateErr != nil {
		if classifyProductionError(executionErr) == productionErrorActionable &&
			classifyProductionError(syncAggregateErr) == productionErrorActionable {
			// Keep the secondary failure as text so only the primary error controls classification.
			return nil, nil, fmt.Errorf("%w (also: %s)", executionErr, syncAggregateErr.Error())
		}
		return nil, nil, mostActionableProductionError(executionErr, syncAggregateErr)
	}
	// [New in Gloas:EIP7732] Aggregate PTC votes into PayloadAttestations after the payload
	// wait: votes for the parent slot keep arriving until shortly after this slot starts, so
	// a snapshot taken when production begins misses the late ones.
	// The spec requires data.slot + 1 == state.slot, so we collect PTC votes
	// for slot targetSlot-1 (= state.slot - 1), NOT baseBlockSlot. When slots
	// are skipped the two differ and using baseBlockSlot produces invalid blocks.
	if stateVersion.AfterOrEqual(clparams.GloasVersion) && stateVersion < clparams.IzarVersion {
		start := time.Now()
		beaconBody.PayloadAttestations = a.aggregatePayloadAttestations(baseState, targetSlot-1, baseBlockRoot)
		log.Debug("BlockProduction: aggregatePayloadAttestations took", "duration", time.Since(start), "selectedPAs", beaconBody.PayloadAttestations.Len())
	}
	if executionErr != nil {
		// The consensus part of the body is still valid, so before Gloas a relay payload can complete it: drop the
		// commitments and requests of the rejected payload.
		empty := cltypes.NewBeaconBody(a.beaconChainCfg, stateVersion)
		beaconBody.BlobKzgCommitments = empty.BlobKzgCommitments
		beaconBody.ExecutionRequests = empty.ExecutionRequests
		return beaconBody, nil, executionErr
	}
	if executionPayload == nil {
		return nil, nil, errors.New("failed to produce execution payload")
	}

	if stateVersion.AfterOrEqual(clparams.GloasVersion) {
		// GLOAS self-build: populate the bid with payload metadata.
		bid := beaconBody.SignedExecutionPayloadBid.Message
		bid.Slot = targetSlot
		bid.ParentBlockRoot = baseBlockRoot
		bid.ParentBlockHash = executionPayload.ParentHash
		bid.BlockHash = executionPayload.BlockHash
		bid.PrevRandao = executionPayload.PrevRandao
		bid.FeeRecipient = executionPayload.FeeRecipient
		bid.GasLimit = executionPayload.GasLimit
		bid.BuilderIndex = clparams.BuilderIndexSelfBuild
		bid.Value = 0
		bid.ExecutionPayment = 0
		bid.ExecutionRequestsRoot = executionRequestsRoot
		// BlobKzgCommitments are already populated during bundle processing above.
		// From PQ a new body already has the empty XMSS signature of a self-build bid.
		if stateVersion < clparams.IzarVersion {
			beaconBody.SignedExecutionPayloadBid.Signature = common.Bytes96(bls.InfiniteSignature)
		}

		// Retain the payload until the validator publishes its signed envelope.
		cachedPayload := &selfBuildPayload{
			Payload:           executionPayload,
			ExecutionRequests: gloasExecRequests,
			BlobBundles:       gloasBlobBundles,
		}
		options := gloasBlockOptionsFromContext(ctx)
		if options != nil {
			options.selfBuildPayload = cachedPayload
		}
		if options == nil || !options.deferPayloadCache {
			a.selfBuildPayloads.Add(executionPayload.BlockHash, cachedPayload)
		}

		return beaconBody, executionValue, nil
	}

	beaconBody.ExecutionPayload = executionPayload
	return beaconBody, executionValue, nil
}

func (a *ApiHandler) payloadBuildFinalityHashes(baseState *state.CachingBeaconState, headRoot, parentHash common.Hash) (common.Hash, common.Hash) {
	finalizedHash := a.forkchoiceStore.GetFinalizedExecutionHash(baseState.FinalizedCheckpoint().Root)
	if finalizedHash == (common.Hash{}) {
		finalizedHash = parentHash
	}
	safeHash := a.forkchoiceStore.GetFinalizedExecutionHash(baseState.CurrentJustifiedCheckpoint().Root)
	if safeHash == (common.Hash{}) {
		safeHash = parentHash
	}
	return a.forkchoiceStore.GetExecutionFinalityHashes(headRoot, finalizedHash, safeHash)
}

func (a *ApiHandler) getBlockOperations(s *state.CachingBeaconState, targetSlot uint64) (
	*solid.ListSSZ[*cltypes.AttesterSlashing],
	*solid.ListSSZ[*cltypes.ProposerSlashing],
	*solid.ListSSZ[*cltypes.SignedVoluntaryExit],
	*solid.ListSSZ[*cltypes.SignedBLSToExecutionChange],
) {
	targetEpoch := targetSlot / a.beaconChainCfg.SlotsPerEpoch
	targetVersion := a.beaconChainCfg.GetCurrentStateVersion(targetEpoch)
	var maxAttesterSlashings uint64
	switch {
	case targetVersion.BeforeOrEqual(clparams.DenebVersion):
		maxAttesterSlashings = a.beaconChainCfg.MaxAttesterSlashings
	case targetVersion >= clparams.IzarVersion:
		maxAttesterSlashings = a.beaconChainCfg.MaxAttesterSlashingsIzar
	default:
		maxAttesterSlashings = a.beaconChainCfg.MaxAttesterSlashingsElectra
	}

	attesterSlashings := solid.NewDynamicListSSZ[*cltypes.AttesterSlashing](int(maxAttesterSlashings))
	slashedIndicies := []uint64{}
	// AttesterSlashings
	var candidates []*cltypes.AttesterSlashing
	if !a.beaconChainCfg.AttesterSlashingsDisabled(targetSlot) {
		candidates = a.operationsPool.AttesterSlashingsPool.Raw()
	}
	if targetVersion >= clparams.IzarVersion {
		attesterSlashings, slashedIndicies = packAttesterSlashingsIzar(s, targetEpoch, candidates, maxAttesterSlashings)
		candidates = nil
	}
AttLoop:
	for _, slashing := range candidates {
		idxs := slashing.Attestation_1.AttestingIndices
		rawIdxs := []uint64{}
		for i := 0; i < idxs.Length(); i++ {
			currentValidatorIndex := idxs.Get(i)
			if slices.Contains(slashedIndicies, currentValidatorIndex) || slices.Contains(rawIdxs, currentValidatorIndex) {
				continue AttLoop
			}
			v := s.ValidatorSet().Get(int(currentValidatorIndex))
			if !v.IsSlashable(targetSlot / a.beaconChainCfg.SlotsPerEpoch) {
				continue AttLoop
			}
			rawIdxs = append(rawIdxs, currentValidatorIndex)
		}
		encoded, err := slashing.EncodeSSZ(nil)
		if err != nil {
			continue
		}
		normalized := new(cltypes.AttesterSlashing)
		if err := normalized.DecodeSSZWithConfig(encoded, int(targetVersion), a.beaconChainCfg); err != nil {
			continue
		}
		// Nested attestation decoders reset the limits to mainnet defaults.
		normalized.SetVersionWithConfig(targetVersion, a.beaconChainCfg)
		slashedIndicies = append(slashedIndicies, rawIdxs...)
		attesterSlashings.Append(normalized)
		if attesterSlashings.Len() >= int(maxAttesterSlashings) {
			break
		}
	}
	// ProposerSlashings
	proposerSlashings := solid.NewStaticListSSZ[*cltypes.ProposerSlashing](
		int(a.beaconChainCfg.MaxProposerSlashings),
		416,
	)
	for _, slashing := range a.operationsPool.ProposerSlashingsPool.Raw() {
		proposerIndex := slashing.Header1.Header.ProposerIndex
		if slices.Contains(slashedIndicies, proposerIndex) {
			continue
		}
		v := s.ValidatorSet().Get(int(proposerIndex))
		if !v.IsSlashable(targetSlot / a.beaconChainCfg.SlotsPerEpoch) {
			continue
		}
		proposerSlashings.Append(slashing)
		slashedIndicies = append(slashedIndicies, proposerIndex)
		if proposerSlashings.Len() >= int(a.beaconChainCfg.MaxProposerSlashings) {
			break
		}
	}
	// Voluntary Exits
	voluntaryExits := solid.NewStaticListSSZ[*cltypes.SignedVoluntaryExit](
		int(a.beaconChainCfg.MaxVoluntaryExits),
		112,
	)
	for _, exit := range a.operationsPool.VoluntaryExitsPool.Raw() {
		if slices.Contains(slashedIndicies, exit.VoluntaryExit.ValidatorIndex) {
			continue
		}
		if err := eth2.IsVoluntaryExitApplicable(s, exit.VoluntaryExit); err != nil {
			continue // Not applicable right now, skip.
		}
		voluntaryExits.Append(exit)
		slashedIndicies = append(slashedIndicies, exit.VoluntaryExit.ValidatorIndex)
		if voluntaryExits.Len() >= int(a.beaconChainCfg.MaxVoluntaryExits) {
			break
		}
	}
	// BLS Executions Changes
	blsToExecutionChanges := solid.NewStaticListSSZ[*cltypes.SignedBLSToExecutionChange](
		int(a.beaconChainCfg.MaxBlsToExecutionChanges),
		172,
	)
	for _, blsExecutionChange := range a.operationsPool.BLSToExecutionChangesPool.Raw() {
		if slices.Contains(slashedIndicies, blsExecutionChange.Message.ValidatorIndex) {
			continue
		}
		if blsExecutionChange.Message.ValidatorIndex >= uint64(s.ValidatorLength()) {
			continue
		}
		wc := s.ValidatorSet().
			Get(int(blsExecutionChange.Message.ValidatorIndex)).
			WithdrawalCredentials()
		// A change is only valid while the validator still has BLS withdrawal credentials.
		if wc[0] != byte(a.beaconChainCfg.BLSWithdrawalPrefixByte) {
			continue
		}

		// Check the validator's withdrawal credentials against the provided message.
		hashedFrom := crypto.Sha256(blsExecutionChange.Message.From[:])
		if !bytes.Equal(hashedFrom[1:], wc[1:]) {
			continue
		}
		blsToExecutionChanges.Append(blsExecutionChange)
		slashedIndicies = append(slashedIndicies, blsExecutionChange.Message.ValidatorIndex)
		if blsToExecutionChanges.Len() >= int(a.beaconChainCfg.MaxBlsToExecutionChanges) {
			break
		}
	}
	return attesterSlashings, proposerSlashings, voluntaryExits, blsToExecutionChanges
}

func (a *ApiHandler) setupHeaderReponseForBlockProduction(
	w http.ResponseWriter,
	consensusVersion clparams.StateVersion,
	blinded bool,
	executionPayloadIncluded bool,
	executionBlockValue *big.Int,
	consensusBlockValue *big.Int,
) {
	if executionBlockValue == nil {
		executionBlockValue = new(big.Int)
	}
	w.Header().Set("Eth-Execution-Payload-Value", executionBlockValue.String())
	w.Header().Set("Eth-Consensus-Block-Value", consensusBlockValue.String())
	w.Header().Set("Eth-Consensus-Version", clparams.ClVersionToString(consensusVersion))
	w.Header().Set("Eth-Execution-Payload-Blinded", strconv.FormatBool(blinded))
	if consensusVersion >= clparams.GloasVersion {
		w.Header().Set("Eth-Execution-Payload-Included", strconv.FormatBool(executionPayloadIncluded))
	}
}

func (a *ApiHandler) PostEthV1BeaconBlocks(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	resp, err := a.postBeaconBlocks(r, 1)
	if err != nil {
		log.Warn("Failed to post beacon block in v1 path", "err", err)
	}
	return resp, err
}

func (a *ApiHandler) PostEthV2BeaconBlocks(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	resp, err := a.postBeaconBlocks(r, 2)
	if err != nil {
		log.Warn("Failed to post beacon block in v2 path", "err", err)
	}
	return resp, err
}

func (a *ApiHandler) postBeaconBlocks(r *http.Request, apiVersion int) (*beaconhttp.BeaconResponse, error) {
	ctx := r.Context()
	version, err := a.parseEthConsensusVersion(r.Header.Get("Eth-Consensus-Version"), apiVersion)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}
	validation, err := a.parseBlockPublishingValidation(r, apiVersion)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}
	// Decode the block
	block, err := a.parseRequestBeaconBlock(version, r)
	if err != nil {
		if _, ok := errors.AsType[*beaconhttp.EndpointError](err); ok {
			return nil, err
		}
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}
	requestBundles, err := a.requestBlobBundles(block)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}
	waitForIntegration := apiVersion == 2
	forwardToBuilder := func() {
		a.forwardPublishedBlockToBuilder(r.Header.Get("Eth-Builder-Url"), block.SignedBlock)
	}
	if err := a.broadcastBlockWithIntegrationWaitAndPublication(ctx, block.SignedBlock, requestBundles, validation, waitForIntegration, forwardToBuilder); err != nil {
		if errors.Is(err, errPublishedBlockAccepted) {
			return beaconhttp.NewAcceptedResponse(), nil
		}
		if errors.Is(err, errPublishedBlockValidation) {
			return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
		}
		return nil, beaconhttp.NewEndpointError(http.StatusInternalServerError, err)
	}
	return newBeaconResponse(nil), nil
}

// requestBlobBundles returns the blob bundles for every commitment of a published block, so that a
// beacon node that did not produce the block can still build its sidecars.
func (a *ApiHandler) requestBlobBundles(block *cltypes.DenebSignedBeaconBlock) (map[common.Bytes48]BlobBundle, error) {
	if block == nil || block.SignedBlock == nil || block.SignedBlock.Block == nil || block.SignedBlock.Block.Body == nil ||
		block.Blobs == nil || block.Blobs.Len() == 0 {
		return nil, nil
	}
	version := block.SignedBlock.Version()
	epoch := block.SignedBlock.Block.Slot / a.beaconChainCfg.SlotsPerEpoch
	if slotVersion := a.beaconChainCfg.GetCurrentStateVersion(epoch); version != slotVersion {
		return nil, fmt.Errorf("block is labelled %s but its slot is in %s", version, slotVersion)
	}
	maxBlobs := a.beaconChainCfg.MaxBlobsPerBlockByVersion(version)
	cellProofs := version >= clparams.FuluVersion
	proofsPerBlob := 1
	if cellProofs {
		maxBlobs = a.beaconChainCfg.GetBlobParameters(epoch).MaxBlobsPerBlock
		proofsPerBlob = goethkzg.CellsPerExtBlob
	}
	commitments := block.SignedBlock.Block.Body.GetBlobKzgCommitments()
	if commitments == nil {
		return nil, errors.New("request has blobs but the block has no blob_kzg_commitments")
	}
	if commitments.Len() > int(maxBlobs) {
		return nil, fmt.Errorf("block has more than %d blob commitments", maxBlobs)
	}
	if commitments.Len() != block.Blobs.Len() || block.KZGProofs == nil || block.KZGProofs.Len() != block.Blobs.Len()*proofsPerBlob {
		return nil, errors.New("blobs and kzg_proofs do not match the block's blob commitments")
	}
	return a.blobBundlesFor(commitments, block.Blobs, block.KZGProofs, proofsPerBlob, cellProofs)
}

// blobBundlesFor returns a bundle for every commitment. A bundle this node already has is taken from
// its cache; the rest come from blobs and proofs and are KZG-verified. Nothing is written to the cache,
// since the caller accepts the data only later. The callers check that the list lengths agree.
func (a *ApiHandler) blobBundlesFor(
	commitments *solid.ListSSZ[*cltypes.KZGCommitment],
	blobs *solid.ListSSZ[*cltypes.Blob],
	proofs *solid.ListSSZ[*cltypes.KZGProof],
	proofsPerBlob int,
	cellProofs bool,
) (map[common.Bytes48]BlobBundle, error) {
	requested := make([]BlobBundle, blobs.Len())
	for i := range requested {
		commitment, blob := commitments.Get(i), blobs.Get(i)
		if commitment == nil || blob == nil {
			return nil, fmt.Errorf("commitment or blob %d is nil", i)
		}
		blobProofs := make([]common.Bytes48, proofsPerBlob)
		for j := range blobProofs {
			proof := proofs.Get(i*proofsPerBlob + j)
			if proof == nil {
				return nil, fmt.Errorf("proof %d of blob %d is nil", j, i)
			}
			blobProofs[j] = common.Bytes48(*proof)
		}
		requested[i] = BlobBundle{Commitment: common.Bytes48(*commitment), Blob: blob, KzgProofs: blobProofs}
	}
	bundles := make(map[common.Bytes48]BlobBundle, len(requested))
	var unverified []BlobBundle
	for _, bundle := range requested {
		if cached, ok := a.blobBundles.Get(bundle.Commitment); ok && len(cached.KzgProofs) == proofsPerBlob && cached.Blob != nil {
			bundles[bundle.Commitment] = cached
			continue
		}
		unverified = append(unverified, bundle)
	}
	if err := verifyBlobBundles(unverified, cellProofs); err != nil {
		return nil, fmt.Errorf("invalid blob kzg proofs: %w", err)
	}
	for _, bundle := range unverified {
		bundles[bundle.Commitment] = bundle
	}
	return bundles, nil
}

// verifyBlobBundles checks the bundles' KZG proofs. From Fulu on it verifies one cell-proof batch per
// blob, the blobs in parallel, and keeps each blob's cells on its bundle, so the column build does not
// compute them again.
func verifyBlobBundles(bundles []BlobBundle, cellProofs bool) error {
	if len(bundles) == 0 {
		return nil
	}
	if !cellProofs {
		blobs := make([]*goethkzg.Blob, len(bundles))
		commitments := make([]goethkzg.KZGCommitment, len(bundles))
		proofs := make([]goethkzg.KZGProof, len(bundles))
		for i, bundle := range bundles {
			blobs[i] = (*goethkzg.Blob)(bundle.Blob)
			commitments[i] = goethkzg.KZGCommitment(bundle.Commitment)
			proofs[i] = goethkzg.KZGProof(bundle.KzgProofs[0])
		}
		return kzg.Ctx().VerifyBlobKZGProofBatch(blobs, commitments, proofs)
	}
	g, ctx := errgroup.WithContext(context.Background())
	g.SetLimit(runtime.GOMAXPROCS(0))
	for i := range bundles {
		g.Go(func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			bundle := &bundles[i]
			blobCells, err := peerdasutils.ComputeCells(bundle.Blob)
			if err != nil {
				return err
			}
			bundle.Cells = blobCells
			if len(bundle.KzgProofs) != len(blobCells) {
				return fmt.Errorf("blob has %d kzg proofs for %d cells", len(bundle.KzgProofs), len(blobCells))
			}
			commitments := make([]goethkzg.KZGCommitment, len(blobCells))
			cellIndices := make([]uint64, len(blobCells))
			cells := make([]*goethkzg.Cell, len(blobCells))
			proofs := make([]goethkzg.KZGProof, len(blobCells))
			for j := range blobCells {
				commitments[j] = goethkzg.KZGCommitment(bundle.Commitment)
				cellIndices[j] = uint64(j)
				cells[j] = (*goethkzg.Cell)(&blobCells[j])
				proofs[j] = goethkzg.KZGProof(bundle.KzgProofs[j])
			}
			return kzg.Ctx().VerifyCellKZGProofBatch(commitments, cellIndices, cells, proofs)
		})
	}
	return g.Wait()
}

func (a *ApiHandler) forwardPublishedBlockToBuilder(builderURL string, block *cltypes.SignedBeaconBlock) {
	if builderURL == "" || block == nil || block.Block == nil || block.Version() < clparams.GloasVersion || a.builderClient == nil || a.builderRoutes == nil {
		return
	}
	root, err := block.Block.HashSSZ()
	if err != nil {
		return
	}
	deadline := a.builderHandoffDeadline(block.Block.Slot)
	if !time.Now().Before(deadline) {
		return
	}
	claimID, trustedRoute, claimed := a.builderRoutes.ClaimOrAdd(root, builderURL)
	if !claimed {
		return
	}
	handoffCtx, cancel := context.WithDeadline(context.Background(), deadline)
	if !a.builderRoutes.BindClaimCancellation(root, builderURL, claimID, cancel) {
		cancel()
		return
	}
	go func() {
		var err error
		for time.Now().Before(deadline) {
			if trustedRoute {
				err = a.builderClient.SubmitSignedBeaconBlock(handoffCtx, builderURL, block)
			} else {
				err = a.builderClient.SubmitSignedBeaconBlockPublic(handoffCtx, builderURL, block)
			}
			if err == nil {
				a.builderRoutes.Complete(root, builderURL, claimID, true)
				return
			}
			if handoffCtx.Err() != nil {
				break
			}
			retryDelay := min(builderHandoffRetryInterval, time.Until(deadline))
			timer := time.NewTimer(retryDelay)
			select {
			case <-timer.C:
			case <-handoffCtx.Done():
				timer.Stop()
			}
			if handoffCtx.Err() != nil {
				break
			}
		}
		if trustedRoute {
			a.builderRoutes.Complete(root, builderURL, claimID, false)
		} else {
			a.builderRoutes.Complete(root, builderURL, claimID, true)
		}
		a.logger.Warn("Failed to forward signed block to builder", "err", err)
	}()
}

func (a *ApiHandler) builderHandoffDeadline(slot uint64) time.Time {
	if a.ethClock == nil || a.beaconChainCfg == nil || a.beaconChainCfg.SecondsPerSlot == 0 {
		return time.Now()
	}
	payloadDue := time.Duration(a.beaconChainCfg.BpsToMs(a.beaconChainCfg.PayloadDueBps)) * time.Millisecond
	return a.ethClock.GetSlotTime(slot).Add(payloadDue)
}

func (a *ApiHandler) PostEthV1BlindedBlocks(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	resp, err := a.publishBlindedBlocks(r, 1)
	if err != nil {
		log.Warn("Failed to publish blinded block in v1 path", "err", err)
	}
	return resp, err
}

func (a *ApiHandler) PostEthV2BlindedBlocks(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	resp, err := a.publishBlindedBlocks(r, 2)
	if err != nil {
		log.Warn("Failed to publish blinded block in v2 path", "err", err)
	}
	return resp, err
}

func validateBlindedBlockRequest(block *cltypes.SignedBlindedBeaconBlock, version clparams.StateVersion) error {
	if version < clparams.BellatrixVersion {
		return errors.New("blinded blocks are unsupported before Bellatrix")
	}
	if block == nil || block.Block == nil {
		return errors.New("missing block")
	}
	if block.Block.Body == nil {
		return errors.New("missing block body")
	}
	if block.Block.Body.ExecutionPayload == nil {
		return errors.New("missing execution payload header")
	}
	return nil
}

func validateBuilderPayload(blockPayload *cltypes.Eth1Block, executionRequests *cltypes.ExecutionRequests, expectedVersion clparams.StateVersion) error {
	if blockPayload == nil {
		return errors.New("builder returned nil execution payload")
	}
	if blockPayload.Version() != expectedVersion {
		return fmt.Errorf("builder execution payload version mismatch: got %s, expected %s", blockPayload.Version(), expectedVersion)
	}
	if blockPayload.Extra == nil {
		return errors.New("builder execution payload missing extra data")
	}
	if blockPayload.Transactions == nil {
		return errors.New("builder execution payload missing transactions")
	}
	if expectedVersion.AfterOrEqual(clparams.CapellaVersion) && blockPayload.Withdrawals == nil {
		return errors.New("builder execution payload missing withdrawals")
	}
	if expectedVersion.AfterOrEqual(clparams.ElectraVersion) && executionRequests == nil {
		return errors.New("builder response missing execution requests")
	}
	return nil
}

func (a *ApiHandler) publishBlindedBlocks(r *http.Request, apiVersion int) (*beaconhttp.BeaconResponse, error) {
	ethVersion := r.Header.Get("Eth-Consensus-Version")
	version, err := a.parseEthConsensusVersion(ethVersion, apiVersion)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}
	if version >= clparams.GloasVersion {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, cltypes.ErrGloasCannotBlind)
	}
	defer r.Body.Close()
	contentType, err := publishedBlockContentType(r)
	if err != nil {
		return nil, err
	}
	isJSON := contentType == "application/json"

	// todo: broadcast_validation

	signedBlindedBlock := cltypes.NewSignedBlindedBeaconBlock(a.beaconChainCfg, version)
	signedBlindedBlock.Block.SetVersion(version)
	limit, err := a.publishedBlockBodyLimit(version, true)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusInternalServerError, err)
	}
	b, err := readBoundedBody(r, limit)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}
	if isJSON {
		signedBlindedBlock.Block.Body.ExecutionPayload = nil
		if err := json.Unmarshal(b, signedBlindedBlock); err != nil {
			return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
		}
	} else {
		if err := signedBlindedBlock.DecodeSSZ(b, int(version)); err != nil {
			return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
		}
	}
	if err := validateBlindedBlockRequest(signedBlindedBlock, version); err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}
	if err := solid.RangeErr(signedBlindedBlock.Block.Body.Attestations, func(_ int, attestation *solid.Attestation, _ int) error {
		return attestation.ValidateForConfig(a.beaconChainCfg, version)
	}); err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}
	if isJSON {
		signedBlindedBlock.Block.SetVersion(version)
	}
	// submit and unblind the signedBlindedBlock
	blockPayload, blobsBundle, executionRequests, err := a.builderClient.SubmitBlindedBlocks(r.Context(), signedBlindedBlock)
	if err != nil {
		monitor.BlindedSubmissionError.Inc()
		return nil, beaconhttp.NewEndpointError(http.StatusInternalServerError, err)
	}
	monitor.BlindedSubmissionSuccess.Inc()

	if signedBlindedBlock.Version().AfterOrEqual(clparams.FuluVersion) {
		log.Info("Successfully submitted blinded block", "block_num", signedBlindedBlock.Block.Body.ExecutionPayload.BlockNumber, "api_version", apiVersion)
		return newBeaconResponse(nil), nil
	}
	if err := validateBuilderPayload(blockPayload, executionRequests, version); err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusInternalServerError, err)
	}

	signedBlock, err := signedBlindedBlock.Unblind(blockPayload)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusInternalServerError, err)
	}

	// check blob bundle
	if blobsBundle != nil && blockPayload.Version() >= clparams.DenebVersion {
		err := func(b *engine_types.BlobsBundle) error {
			// check the length of the blobs bundle
			if len(b.Commitments) != len(b.Proofs) || len(b.Commitments) != len(b.Blobs) {
				return errors.New("commitments, proofs and blobs must have the same length")
			}
			for i := range b.Commitments {
				// check the length of each blob
				if len(b.Commitments[i]) != length.Bytes48 {
					return errors.New("commitment must be 48 bytes long")
				}

				// Finish KzGProofs and blob checks
				if blockPayload.Version() < clparams.FuluVersion { //nolint:staticcheck // https://github.com/erigontech/erigon/issues/17943
				}
				if len(b.Proofs[i]) != length.Bytes48 {
					return errors.New("proof must be 48 bytes long")
				}
				if len(b.Blobs[i]) != 4096*32 {
					return errors.New("blob must be 4096 * 32 bytes long")
				}
			}
			return nil
		}(blobsBundle)
		if err != nil {
			return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
		}
		// check commitments
		// [Modified in Gloas:EIP7732] BlobKzgCommitments is nil in GLOAS blocks (commitments are in the bid).
		// Blinded block flow is not used in GLOAS, but guard defensively.
		blockCommitments := signedBlindedBlock.Block.Body.BlobKzgCommitments
		if blockCommitments == nil {
			return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, errors.New("blinded block missing blob_kzg_commitments (not supported for GLOAS blocks)"))
		}
		if len(blobsBundle.Commitments) != blockCommitments.Len() {
			return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, errors.New("commitments length mismatch"))
		}
		for i := range blobsBundle.Commitments {
			if version < clparams.FuluVersion {
				// add the bundle to recently produced blobs
				a.blobBundles.Add(common.Bytes48(blobsBundle.Commitments[i]), BlobBundle{
					Blob:       (*cltypes.Blob)(blobsBundle.Blobs[i]),
					KzgProofs:  []common.Bytes48{common.Bytes48(blobsBundle.Proofs[i])},
					Commitment: common.Bytes48(blobsBundle.Commitments[i]),
				})
			} else {
				kzgProofs := make([]common.Bytes48, a.beaconChainCfg.NumberOfColumns)
				for j := uint64(0); j < a.beaconChainCfg.NumberOfColumns; j++ {
					kzgProofs[j] = common.Bytes48(blobsBundle.Proofs[i*int(a.beaconChainCfg.NumberOfColumns)+int(j)])
				}
				// add the bundle to recently produced blobs
				a.blobBundles.Add(common.Bytes48(blobsBundle.Commitments[i]), BlobBundle{
					Blob:       (*cltypes.Blob)(blobsBundle.Blobs[i]),
					KzgProofs:  kzgProofs,
					Commitment: common.Bytes48(blobsBundle.Commitments[i]),
				})
			}
		}
	}

	if blockPayload.Version() >= clparams.ElectraVersion {
		signedBlock.Block.Body.ExecutionRequests = executionRequests
	}

	// broadcast the block
	if err := a.broadcastBlockWithIntegrationWait(r.Context(), signedBlock, BlockPublishingValidationGossip, false); err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusInternalServerError, err)
	}

	log.Info("successfully publish blinded block", "block_num", signedBlock.Block.Body.ExecutionPayload.BlockNumber, "api_version", apiVersion)
	return newBeaconResponse(nil), nil
}

func (a *ApiHandler) parseEthConsensusVersion(
	str string,
	apiVersion int,
) (clparams.StateVersion, error) {
	if str == "" && apiVersion == 2 {
		return 0, errors.New("Eth-Consensus-Version header is required")
	}
	if str == "" && apiVersion == 1 {
		currentEpoch := a.ethClock.GetCurrentEpoch()
		return a.beaconChainCfg.GetCurrentStateVersion(currentEpoch), nil
	}
	return clparams.StringToClVersion(str)
}

func (a *ApiHandler) parseBlockPublishingValidation(r *http.Request, apiVersion int) (BlockPublishingValidation, error) {
	str := r.URL.Query().Get("broadcast_validation")
	if apiVersion == 1 {
		return BlockPublishingValidationGossip, nil
	}
	switch BlockPublishingValidation(str) {
	case "", BlockPublishingValidationGossip:
		return BlockPublishingValidationGossip, nil
	case BlockPublishingValidationConsensus:
		return BlockPublishingValidationConsensus, nil
	case BlockPublishingValidationConsensusAndEquivocation:
		return BlockPublishingValidationConsensusAndEquivocation, nil
	default:
		return "", fmt.Errorf("invalid broadcast_validation %q", str)
	}
}

func (a *ApiHandler) parseRequestBeaconBlock(
	version clparams.StateVersion,
	r *http.Request,
) (*cltypes.DenebSignedBeaconBlock, error) {
	// [Modified in Gloas:EIP7732] In GLOAS, the VC sends just a SignedBeaconBlock
	// (not wrapped in DenebSignedBeaconBlock with KZGProofs/Blobs), because blobs
	// are part of the ExecutionPayloadEnvelope. The VC may also include a signed
	// ExecutionPayloadEnvelope in JSON mode.
	if version >= clparams.GloasVersion {
		return a.parseGloasRequestBeaconBlock(version, r)
	}
	block := cltypes.NewDenebSignedBeaconBlock(a.beaconChainCfg, version)
	if block == nil {
		return nil, errors.New("failed to create block")
	}
	contentType, err := publishedBlockContentType(r)
	if err != nil {
		return nil, err
	}
	limit, err := a.publishedBlockBodyLimit(version, false)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusInternalServerError, err)
	}
	body, err := readBoundedBody(r, limit)
	if err != nil {
		return nil, err
	}
	if contentType == "application/json" {
		err = json.Unmarshal(body, block)
	} else {
		err = block.DecodeSSZ(body, int(version))
	}
	if err != nil {
		return nil, err
	}
	return block, nil
}

// publishedBlockBodyLimit uses the larger JSON budget for JSON and SSZ bodies.
// Hex bytes need twice the space and quoted uint64s less than three times;
// the rest covers keys and formatting. Blob contents have a separate budget.
func (a *ApiHandler) publishedBlockBodyLimit(version clparams.StateVersion, blinded bool) (int64, error) {
	blockSize := clparams.MaxChunkSize
	if a.netConfig != nil {
		blockSize = max(blockSize, a.netConfig.GossipMaxSize, a.netConfig.GossipMaxSizeBellatrix)
	}
	if blockSize > (math.MaxInt64-1)/4 {
		return 0, errors.New("block body limit exceeds supported range")
	}
	limit := int64(blockSize * 4)
	if blinded || version < clparams.DenebVersion {
		return limit, nil
	}
	blobs := a.beaconChainCfg.MaxBlobsPerBlockByVersion(version)
	proofsPerBlob := uint64(1)
	if version >= clparams.FuluVersion {
		// The slot is inside the unread body. Admit every configured blob schedule.
		blobs = a.beaconChainCfg.MaxBlobsPerBlockUpperBound()
		proofsPerBlob = a.beaconChainCfg.NumberOfColumns
	}
	// Hex prefix, quotes, comma and whitespace are included for each list entry.
	const blobJSONSize = 2*cltypes.BYTES_PER_BLOB + 8
	const proofJSONSize = 2*cltypes.BYTES_KZG_PROOF + 8
	if proofsPerBlob > (math.MaxInt64-blobJSONSize)/proofJSONSize {
		return 0, errors.New("blob proof body limit exceeds supported range")
	}
	bytesPerBlob := int64(blobJSONSize + proofsPerBlob*proofJSONSize)
	if blobs > uint64((math.MaxInt64-1-limit)/bytesPerBlob) {
		return 0, errors.New("block contents body limit exceeds supported range")
	}
	return limit + int64(blobs)*bytesPerBlob, nil
}

const maxGloasPublishedBlockSize = 10 << 20

func (a *ApiHandler) parseGloasRequestBeaconBlock(
	version clparams.StateVersion,
	r *http.Request,
) (*cltypes.DenebSignedBeaconBlock, error) {
	contentType, err := publishedBlockContentType(r)
	if err != nil {
		return nil, err
	}
	signedBlock := cltypes.NewSignedBeaconBlock(a.beaconChainCfg, version)

	switch contentType {
	case "application/json":
		body, err := readBoundedBody(r, maxGloasPublishedBlockSize)
		if err != nil {
			return nil, err
		}
		decoder := json.NewDecoder(bytes.NewReader(body))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(signedBlock); err != nil {
			return nil, fmt.Errorf("json: %w", err)
		}
		if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
			return nil, errors.New("request body contains trailing data")
		}
		return &cltypes.DenebSignedBeaconBlock{
			SignedBlock: signedBlock,
		}, nil

	default:
		octect, err := readBoundedBody(r, maxGloasPublishedBlockSize)
		if err != nil {
			return nil, err
		}
		if err := signedBlock.DecodeSSZStrict(octect, int(version)); err != nil {
			return nil, fmt.Errorf("ssz(%w)", err)
		}
		return &cltypes.DenebSignedBeaconBlock{
			SignedBlock: signedBlock,
		}, nil
	}
}

func publishedBlockContentType(r *http.Request) (string, error) {
	contentType, err := requestContentType(r)
	if err != nil {
		return "", beaconhttp.NewEndpointError(http.StatusUnsupportedMediaType, err)
	}
	if contentType != "application/json" && contentType != "application/octet-stream" {
		return "", beaconhttp.NewEndpointError(http.StatusUnsupportedMediaType, fmt.Errorf("unsupported content type: %s", contentType))
	}
	return contentType, nil
}

func readBoundedBody(r *http.Request, limit int64) ([]byte, error) {
	if r.ContentLength > limit {
		return nil, fmt.Errorf("request body exceeds %d bytes", limit)
	}
	body, err := readChunked(limitedRequestBody(nil, r, limit))
	if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
		return nil, fmt.Errorf("request body exceeds %d bytes", limit)
	}
	return body, err
}

// readChunked is io.ReadAll with chunks that stop growing at 1 MiB: a large body wastes at most
// 1 MiB, and a body that ends in an error is never joined.
func readChunked(r io.Reader) ([]byte, error) {
	size := 512
	var chunks [][]byte
	c := make([]byte, 0, size)
	for {
		k, err := r.Read(c[len(c):cap(c)])
		c = c[:len(c)+k]
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		if len(c) == cap(c) {
			chunks = append(chunks, c)
			size = min(size+size/2, 1<<20)
			c = make([]byte, 0, size)
		}
	}
	if len(c) > 0 || len(chunks) == 0 {
		chunks = append(chunks, c)
	}
	if len(chunks) == 1 {
		return chunks[0], nil
	}
	return bytes.Join(chunks, nil), nil
}

func (a *ApiHandler) broadcastBlockWithIntegrationWait(ctx context.Context, blk *cltypes.SignedBeaconBlock, validation BlockPublishingValidation, waitForIntegration bool) error {
	return a.broadcastBlockWithIntegrationWaitAndPublication(ctx, blk, nil, validation, waitForIntegration, nil)
}

// requestBundles, when non-nil, holds the blob bundles for every commitment of blk; otherwise they
// come from the cache of bundles this node produced.
func (a *ApiHandler) broadcastBlockWithIntegrationWaitAndPublication(
	ctx context.Context,
	blk *cltypes.SignedBeaconBlock,
	requestBundles map[common.Bytes48]BlobBundle,
	validation BlockPublishingValidation,
	waitForIntegration bool,
	onBlockPublished func(),
) error {
	finishBlockWork := a.payloadPreparationGate.beginBlockWork()
	defer finishBlockWork()
	lookupBundle := func(commitment common.Bytes48) (BlobBundle, bool) {
		if requestBundles != nil {
			bundle, ok := requestBundles[commitment]
			return bundle, ok
		}
		return a.blobBundles.Get(commitment)
	}

	if a.blockService == nil {
		return errors.New("block integration service unavailable")
	}
	releaseGossipReservation := false
	if validation == BlockPublishingValidationGossip {
		if err := a.blockService.ValidateGossip(ctx, blk); err != nil {
			return fmt.Errorf("%w: %w", errPublishedBlockValidation, err)
		}
		releaseGossipReservation = true
		defer func() {
			if releaseGossipReservation {
				a.blockService.ReleaseGossipReservation(blk)
			}
		}()
	} else {
		rejectEquivocation := validation == BlockPublishingValidationConsensusAndEquivocation
		if err := a.forkchoiceStore.ValidateBlockForPublishing(blk, rejectEquivocation); err != nil {
			if errors.Is(err, forkchoice.ErrBlockInvalid) {
				return fmt.Errorf("%w: %w", errPublishedBlockValidation, err)
			}
			return err
		}
	}
	blockRoot, err := blk.Block.HashSSZ()
	if err != nil {
		return err
	}
	publishCtx, publication := a.telemetry.SubmitBlock(ctx, blk.Block, blockRoot)
	defer publication.Abandon()
	publishCtx, proposal := a.pqTelemetry.SubmitBlock(publishCtx, blk.Block.Slot, blk.Block.ParentRoot, nil)
	defer proposal.Abandon()
	blkSSZ, err := blk.EncodeSSZ(nil)
	if err != nil {
		return err
	}
	blkCommitments := blk.Block.Body.GetBlobKzgCommitments()
	blkCommitmentsLen := 0
	if blkCommitments != nil {
		blkCommitmentsLen = blkCommitments.Len()
	}
	blobsSidecarsBytes := make([][]byte, 0, blkCommitmentsLen)
	blobsSidecars := make([]*cltypes.BlobSidecar, 0, blkCommitmentsLen)
	var columnsSidecars []*cltypes.DataColumnSidecar

	if blk.Version() >= clparams.DenebVersion && blk.Version() < clparams.FuluVersion {
		header := blk.SignedBeaconBlockHeader()
		for i := 0; i < blk.Block.Body.BlobKzgCommitments.Len(); i++ {
			blobSidecar := &cltypes.BlobSidecar{}
			commitment := blk.Block.Body.BlobKzgCommitments.Get(i)
			if commitment == nil {
				return fmt.Errorf("missing commitment %d", i)
			}
			bundle, has := lookupBundle(common.Bytes48(*commitment))
			if !has {
				return fmt.Errorf("missing blob bundle for commitment %x", commitment)
			}
			// Assemble inclusion proof
			inclusionProofRaw, err := blk.Block.Body.KzgCommitmentMerkleProof(i)
			if err != nil {
				return err
			}
			blobSidecar.CommitmentInclusionProof = solid.NewHashVector(cltypes.CommitmentBranchSize)
			for i, h := range inclusionProofRaw {
				blobSidecar.CommitmentInclusionProof.Set(i, h)
			}
			blobSidecar.Index = uint64(i)
			blobSidecar.Blob = *bundle.Blob
			blobSidecar.KzgCommitment = bundle.Commitment
			blobSidecar.KzgProof = bundle.KzgProofs[0]
			blobSidecar.SignedBlockHeader = header
			blobSidecarSSZ, err := blobSidecar.EncodeSSZ(nil)
			if err != nil {
				return err
			}
			blobsSidecarsBytes = append(blobsSidecarsBytes, blobSidecarSSZ)
			blobsSidecars = append(blobsSidecars, blobSidecar)
		}
	}

	// Handle Fulu+ data column sidecars
	if blk.Version() >= clparams.FuluVersion {
		// Get kzgCommitments based on version
		var kzgCommitments *solid.ListSSZ[*cltypes.KZGCommitment]
		isGloas := blk.Version() >= clparams.GloasVersion

		if isGloas {
			// External builders publish their payload data. Only a self-built bid has
			// blob data in the proposer's local cache.
			if bid := blk.Block.Body.GetSignedExecutionPayloadBid(); bid != nil && bid.Message != nil &&
				bid.Message.BuilderIndex == clparams.BuilderIndexSelfBuild {
				kzgCommitments = &bid.Message.BlobKzgCommitments
			}
		} else {
			// Fulu: Get from BlobKzgCommitments
			kzgCommitments = blk.Block.Body.BlobKzgCommitments
		}

		if kzgCommitments != nil && kzgCommitments.Len() > 0 {
			cellsAndProofsPerBlob, payloadDataPending, err := collectPublishedPayloadData(kzgCommitments, isGloas, lookupBundle)
			if err != nil {
				return err
			}

			// Create sidecars based on version
			if isGloas && !payloadDataPending {
				blockRoot, err := blk.Block.HashSSZ()
				if err != nil {
					return fmt.Errorf("failed to compute block root: %w", err)
				}
				columnsSidecars, err = peerdasutils.GetDataColumnSidecarsGloas(a.beaconChainCfg, blk.Block.Slot, blockRoot, cellsAndProofsPerBlob)
				if err != nil {
					return fmt.Errorf("failed to get data column sidecars: %w", err)
				}
			} else if !isGloas {
				// Fulu needs inclusion proof
				header := blk.SignedBeaconBlockHeader()
				inclusionProofRaw, err := blk.Block.Body.KzgCommitmentsInclusionProof()
				if err != nil {
					return err
				}
				commitmentInclusionProof := solid.NewHashVector(cltypes.KzgCommitmentsInclusionProofDepth)
				for i, h := range inclusionProofRaw {
					commitmentInclusionProof.Set(i, h)
				}
				columnsSidecars, err = peerdasutils.GetDataColumnSidecars(header, kzgCommitments, commitmentInclusionProof, cellsAndProofsPerBlob)
				if err != nil {
					return fmt.Errorf("failed to get data column sidecars: %w", err)
				}
			}
		}
	}

	// The store job writes sidecar fields, so column gossip must not encode the sidecars concurrently.
	columnsSidecarsSSZ := make([][]byte, len(columnsSidecars))
	for i, column := range columnsSidecars {
		if columnsSidecarsSSZ[i], err = column.EncodeSSZ(nil); err != nil {
			return err
		}
	}
	servable := make(chan struct{})
	markServable := sync.OnceFunc(func() { close(servable) })
	store := func(ctx context.Context) error {
		finishBlockWork := a.payloadPreparationGate.beginBlockWork()
		defer finishBlockWork()
		return a.storeBlockAndBlobs(ctx, blk, blobsSidecars, columnsSidecars, validation, markServable)
	}
	lenBlobs := 0
	if blk.Version() >= clparams.DenebVersion {
		if c := blk.Block.Body.GetBlobKzgCommitments(); c != nil {
			lenBlobs = c.Len()
		}
	}

	log.Info(
		"BlockPublishing: publishing block and sidecars",
		"slot",
		blk.Block.Slot,
		"blobSidecars",
		len(blobsSidecars),
		"commitments",
		lenBlobs,
		"columnSidecars",
		len(columnsSidecars),
	)
	if validation == BlockPublishingValidationConsensusAndEquivocation &&
		a.forkchoiceStore.HasBlockEquivocation(blk.Block.Slot, blk.Block.ProposerIndex, blockRoot) {
		return fmt.Errorf("%w: block conflicts with a previously validated proposal", errPublishedBlockValidation)
	}
	// Broadcast the block and its blobs
	if err := a.publishGossip(publishCtx, gossip.TopicNameBeaconBlock, blkSSZ); err != nil {
		return err
	}
	if onBlockPublished != nil {
		onBlockPublished()
	}
	if validation == BlockPublishingValidationGossip {
		a.blockService.CommitGossipReservation(blk)
	}
	job := a.blockService.SchedulePublishedBlockForLaterProcessing(blk, store)

	if blk.Version() < clparams.FuluVersion && len(blobsSidecarsBytes) > 0 {
		// Blob topics exist only on pre-Fulu digests, so a late pre-Fulu block's sidecars go to its own digest.
		blockDigest, err := a.ethClock.ComputeForkDigest(blk.Block.Slot / a.beaconChainCfg.SlotsPerEpoch)
		if err != nil {
			return err
		}
		for idx, blob := range blobsSidecarsBytes {
			topic := gossip.TopicNameBlobSidecar(uint64(idx))
			if err := a.gossipManager.PublishToForkDigest(ctx, blockDigest, topic, blob); err != nil {
				return fmt.Errorf("publish %s: %w", topic, err)
			}
		}
	}

	if blk.Version() >= clparams.FuluVersion && len(columnsSidecars) > 0 {
		// A Gloas column has no signed block header. Lighthouse requests an unknown block from the column's peer
		// and penalizes that peer if it cannot serve the block.
		var storeDone chan struct{}
		if blk.Version() >= clparams.GloasVersion && job != nil {
			storeCtx, cancel := context.WithTimeout(ctx, publishedBlockStoreWaitBeforeColumns)
			defer cancel()
			storeDone = make(chan struct{})
			go func() {
				defer close(storeDone)
				_ = job.Wait(storeCtx) // a failed or slow store must not hold back the columns of an already gossiped block
			}()
			select {
			case <-servable:
			case <-storeDone:
			}
		}
		for i, column := range columnsSidecars {
			subnet := das.ComputeSubnetForDataColumnSidecar(column.Index)
			if err := a.publishGossip(ctx, gossip.TopicNameDataColumnSidecar(subnet), columnsSidecarsSSZ[i]); err != nil {
				return err
			}
		}
		// A stateful envelope POST checks the custody columns, so without the integration wait the
		// response still waits for the store job until the deadline.
		if storeDone != nil && !waitForIntegration {
			<-storeDone
		}
	}

	if blk.Version() >= clparams.GloasVersion {
		if err := a.validateSelfBuildPayloadAvailable(blk); err != nil {
			a.logger.Error("Self-build payload unavailable for validator envelope", "err", err)
		}
	}
	releaseGossipReservation = false
	// Gossip success is not local integration. Without waiting, keep the bounded marker until
	// the produced slot becomes head or the marker expires; storage takes the gate when it runs.
	if waitForIntegration {
		if job == nil {
			return errors.New("block integration job unavailable")
		}
		if err := job.Wait(ctx); err != nil {
			if errors.Is(err, forkchoice.ErrBlockInvalid) {
				return fmt.Errorf("%w: %w", errPublishedBlockAccepted, err)
			}
			return err
		}
		a.payloadPreparationGate.clearProducedBlock(blk.Block.Slot)
	}

	return nil
}

func (a *ApiHandler) publishGossip(ctx context.Context, topic string, data []byte) error {
	if a.gossipManager == nil {
		return errors.New("gossip publisher unavailable")
	}
	if err := a.gossipManager.Publish(ctx, topic, data); err != nil {
		return fmt.Errorf("publish %s: %w", topic, err)
	}
	return nil
}

func collectPublishedPayloadData(
	commitments *solid.ListSSZ[*cltypes.KZGCommitment],
	deferMissing bool,
	lookup func(common.Bytes48) (BlobBundle, bool),
) ([]peerdasutils.CellsAndKZGProofs, bool, error) {
	cellsAndProofs := make([]peerdasutils.CellsAndKZGProofs, 0, commitments.Len())
	var withoutCells []int
	var blobsWithoutCells [][]byte
	for i := 0; i < commitments.Len(); i++ {
		commitment := commitments.Get(i)
		if commitment == nil {
			return nil, false, fmt.Errorf("missing commitment %d", i)
		}
		bundle, ok := lookup(common.Bytes48(*commitment))
		if !ok {
			if deferMissing {
				return nil, true, nil
			}
			return nil, false, fmt.Errorf("missing blob bundle for commitment %x", commitment)
		}
		if bundle.Blob == nil {
			return nil, false, fmt.Errorf("nil blob bundle for commitment %x", commitment)
		}
		if bundle.Cells == nil {
			withoutCells = append(withoutCells, i)
			blobsWithoutCells = append(blobsWithoutCells, bundle.Blob[:])
		}
		proofs := make([]cltypes.KZGProof, len(bundle.KzgProofs))
		for i := range proofs {
			proofs[i] = cltypes.KZGProof(bundle.KzgProofs[i])
		}
		cellsAndProofs = append(cellsAndProofs, peerdasutils.CellsAndKZGProofs{Blobs: bundle.Cells, Proofs: proofs})
	}
	cells, err := peerdasutils.ComputeBlobsCells(blobsWithoutCells)
	if err != nil {
		return nil, false, err
	}
	for j, i := range withoutCells {
		cellsAndProofs[i].Blobs = cells[j]
	}
	return cellsAndProofs, false, nil
}

func (a *ApiHandler) validateSelfBuildPayloadAvailable(blk *cltypes.SignedBeaconBlock) error {
	bid := blk.Block.Body.GetSignedExecutionPayloadBid()
	if bid == nil || bid.Message == nil {
		return nil
	}
	if bid.Message.BuilderIndex != clparams.BuilderIndexSelfBuild {
		return nil
	}

	_, ok := a.selfBuildPayloads.Get(bid.Message.BlockHash)
	if !ok {
		return fmt.Errorf("self-build payload not found in cache for block hash %v", bid.Message.BlockHash)
	}

	return nil
}

func (a *ApiHandler) storeBlockAndBlobs(
	ctx context.Context,
	block *cltypes.SignedBeaconBlock,
	sidecars []*cltypes.BlobSidecar,
	columnSidecars []*cltypes.DataColumnSidecar,
	validation BlockPublishingValidation,
	markServable func(),
) error {
	blockRoot, err := block.Block.HashSSZ()
	if err != nil {
		return err
	}
	knownBlock := false
	rejectEquivocation := validation == BlockPublishingValidationConsensusAndEquivocation
	if _, exists := a.forkchoiceStore.GetHeader(blockRoot); exists {
		stored, ok := a.forkchoiceStore.GetBlock(blockRoot)
		if !ok || !rootKeyedSignedBlockReplayMatches(stored, block) {
			return fmt.Errorf("%w: published block does not match the validated block for its root", forkchoice.ErrBlockInvalid)
		}
		knownBlock = true
		if rejectEquivocation && a.forkchoiceStore.HasBlockEquivocation(block.Block.Slot, block.Block.ProposerIndex, blockRoot) {
			return fmt.Errorf("%w: block conflicts with a previously validated proposal", forkchoice.ErrBlockInvalid)
		}
	} else if validation != BlockPublishingValidationGossip && block.Block.Slot <= a.forkchoiceStore.FinalizedSlot() {
		return fmt.Errorf("%w: block is at or below the finalized validation horizon", forkchoice.ErrBlockInvalid)
	}
	if block.Version() < clparams.FuluVersion {
		if err := a.blobStoage.WriteBlobSidecars(ctx, blockRoot, sidecars); err != nil {
			return fmt.Errorf("%w: %w", errPublishedBlockDataStorage, err)
		}
	}
	currentSlot := a.ethClock.GetCurrentSlot()
	a.forkchoiceStore.OnTick(utils.SecondsToMilliseconds(a.ethClock.GenesisTime() + currentSlot*a.beaconChainCfg.SecondsPerSlot))
	if !knownBlock {
		var blockErr error
		if rejectEquivocation {
			blockErr = a.forkchoiceStore.OnBlockWithEquivocationCheck(ctx, block, true, true, false)
		} else {
			blockErr = a.forkchoiceStore.OnBlock(ctx, block, true, true, false)
		}
		if blockErr != nil {
			return blockErr
		}
		_, knownBlock = a.forkchoiceStore.GetHeader(blockRoot)
	}

	// Cache the execution payload body before writing to DB so the beacon API
	// can return transactions/withdrawals immediately (before the EL commits).
	a.cacheExecutionBody(block.Block.Body.ExecutionPayload)

	if err := a.indiciesDB.Update(ctx, func(tx kv.RwTx) error {
		if err := beacon_indicies.WriteHighestFinalized(tx, a.forkchoiceStore.FinalizedSlot()); err != nil {
			return err
		}
		return beacon_indicies.WriteBeaconBlockAndIndicies(tx, block, false)
	}); err != nil {
		if knownBlock {
			return &clservices.AcceptedBlockWriteError{Block: block, Err: err}
		}
		return err
	}
	a.emitters.NotifyBlockIndicesChanged()
	markServable()
	// Columns are chosen after OnBlock, which can raise the custody group count.
	if err := a.storeDataColumnSidecars(ctx, block.Block.Slot, blockRoot, columnSidecars); err != nil {
		err = fmt.Errorf("%w: %w", errPublishedBlockDataStorage, err)
		if knownBlock {
			return &clservices.AcceptedBlockWriteError{Block: block, Err: err}
		}
		return err
	}

	headRoot, headSlot, headState, err := a.selectedHeadState(blockRoot)
	if err != nil {
		return err
	}
	headVersion := a.beaconChainCfg.GetCurrentStateVersion(headSlot / a.beaconChainCfg.SlotsPerEpoch)
	isGloas := headVersion >= clparams.GloasVersion
	if isGloas {
		unlock, ok := a.forkchoiceStore.TryLockExecutionHead()
		if !ok {
			log.Debug("BlockProduction: the execution head lock is held, skipping the head update", "root", headRoot)
			return nil
		}
		defer unlock()
	}
	finalizedHash := a.forkchoiceStore.GetFinalizedExecutionHash(a.forkchoiceStore.FinalizedCheckpoint().Root)
	safeHash := a.forkchoiceStore.GetFinalizedExecutionHash(a.forkchoiceStore.JustifiedCheckpoint().Root)
	var executionHead common.Hash
	if isGloas {
		// A moved head is left to the canonical stage, so publication never sends an older payload status.
		current, _, headErr := a.forkchoiceStore.GetHeadNode()
		if headErr != nil {
			return headErr
		}
		if current.Root != headRoot {
			return nil
		}
		executionHead = a.forkchoiceStore.GetHeadExecutionHash(current)
	} else {
		executionHead = a.forkchoiceStore.GetEth1Hash(headRoot)
	}
	finalizedHash, safeHash = a.forkchoiceStore.GetExecutionFinalityHashes(headRoot, finalizedHash, safeHash)
	_, err = a.engine.ForkChoiceUpdate(ctx, finalizedHash, safeHash, executionHead, nil, headVersion)
	if isGloas {
		a.forkchoiceStore.RecordExecutionHead(executionHead, err)
	}
	if err != nil {
		// Storing the block does not depend on the execution layer acknowledging the head in time,
		// and the next head sends another update.
		if !errors.Is(err, execution_client.ErrForkChoiceUpdateTimeout) && !errors.Is(err, execution_client.ErrForkChoiceUpdateBusy) && !errors.Is(err, execution_client.ErrForkChoiceUpdateSyncing) {
			return err
		}
		log.Debug("BlockProduction: forkchoice update deferred while storing block", "root", headRoot, "err", err)
	}

	if _, err := a.attestationProducer.ProduceAndCacheAttestationData(headState, headRoot, block.Block.Slot); err != nil {
		return err
	}
	if err := a.syncedData.OnOwnedHeadStateWithBlockRoot(headState, headRoot); err != nil {
		return fmt.Errorf("failed to update synced data: %w", err)
	}

	return nil
}

func rootKeyedSignedBlockReplayMatches(stored, incoming *cltypes.SignedBeaconBlock) bool {
	return stored != nil && incoming != nil && stored.Block != nil && incoming.Block != nil &&
		stored.Version() == incoming.Version() && stored.Signature == incoming.Signature
}

func (a *ApiHandler) storeDataColumnSidecars(ctx context.Context, slot uint64, blockRoot common.Hash, sidecars []*cltypes.DataColumnSidecar) error {
	if len(sidecars) == 0 {
		return nil
	}
	if a.columnStorage == nil {
		return errors.New("data column storage unavailable")
	}
	store := das.ColumnsToStore(a.peerDas)
	toStore := make([]*cltypes.DataColumnSidecar, 0, len(sidecars))
	for _, sidecar := range sidecars {
		if sidecar == nil {
			return errors.New("nil data column sidecar")
		}
		if !store(sidecar.Index) {
			continue
		}
		if sidecar.Index > math.MaxInt64 {
			return fmt.Errorf("data column index %d exceeds storage range", sidecar.Index)
		}
		toStore = append(toStore, sidecar)
	}
	return a.writeColumnSidecarsBatched(ctx, slot, blockRoot, toStore)
}

// writeColumnSidecarsBatched stores the columns in one batch. A failed batch may drop columns it had already
// fsynced, so the columns are then written one at a time, which keeps every column before the first
// failing one.
func (a *ApiHandler) writeColumnSidecarsBatched(ctx context.Context, slot uint64, blockRoot common.Hash, sidecars []*cltypes.DataColumnSidecar) error {
	if len(sidecars) == 0 {
		return nil
	}
	batchErr := a.columnStorage.WriteColumnSidecarsBatch(ctx, blockRoot, sidecars)
	if batchErr == nil {
		return nil
	}
	for _, sidecar := range sidecars {
		if err := a.columnStorage.WriteColumnSidecars(ctx, blockRoot, int64(sidecar.Index), sidecar); err != nil {
			return fmt.Errorf("%w (after a failed batch write: %w)", err, batchErr)
		}
	}
	log.Warn("[Beacon REST] batched data column write failed, the columns were written one at a time", "slot", slot, "blockRoot", blockRoot, "columnCount", len(sidecars), "err", batchErr)
	return nil
}

func (a *ApiHandler) selectedHeadState(auxiliaryRoot common.Hash) (common.Hash, uint64, *state.CachingBeaconState, error) {
	auxiliaryState, err := a.forkchoiceStore.GetOwnedStateAtBlockRoot(auxiliaryRoot, nil)
	if err != nil {
		return common.Hash{}, 0, nil, err
	}
	if auxiliaryState == nil {
		return common.Hash{}, 0, nil, fmt.Errorf("failed to get auxiliary state for root %s", auxiliaryRoot)
	}
	headRoot, headSlot, err := a.forkchoiceStore.GetHead(auxiliaryState)
	if err != nil {
		return common.Hash{}, 0, nil, err
	}
	if headRoot == auxiliaryRoot {
		return headRoot, headSlot, auxiliaryState, nil
	}
	headState, err := a.forkchoiceStore.GetOwnedStateAtBlockRoot(headRoot, nil)
	if err != nil {
		return common.Hash{}, 0, nil, err
	}
	if headState == nil {
		return common.Hash{}, 0, nil, fmt.Errorf("failed to get selected head state for root %s", headRoot)
	}
	return headRoot, headSlot, headState, nil
}

// attestationCandidate holds, per attester, the participation flags the attestation would newly set.
type attestationCandidate struct {
	attestation  *solid.Attestation
	currentEpoch bool
	attesters    []uint64
	baseRewards  []uint64
	newFlags     []uint8
}

// includableSource is the source process_attestation requires for a vote of targetEpoch. Dropping
// other candidates early saves the per-candidate work on votes that can never be included.
func includableSource(s abstract.BeaconState, targetEpoch uint64) solid.Checkpoint {
	if targetEpoch == state.Epoch(s) {
		return s.CurrentJustifiedCheckpoint()
	}
	return s.PreviousJustifiedCheckpoint()
}

// blockInclusionAttestations returns the gossip aggregates together with the aggregates
// built locally from attestations received on subscribed subnets.
func (a *ApiHandler) blockInclusionAttestations(s abstract.BeaconState) []*solid.Attestation {
	attestations := a.operationsPool.AttestationsPool.Raw()
	if a.aggregatePool != nil {
		attestations = append(attestations, a.aggregatePool.Aggregates()...)
	}
	if s.Version() >= clparams.IzarVersion && a.operationsPool.PQAttestations != nil {
		attestations = append(attestations, izarSingleAttestations(s, a.operationsPool.PQAttestations.Singles())...)
	}
	return attestations
}

// izarSingleAttestations turns single attestations into attestations with one aggregation bit, by the committees of s.
// A single attestation whose committee s cannot give is left out.
func izarSingleAttestations(s abstract.BeaconState, singles []*solid.SingleAttestation) []*solid.Attestation {
	attestations := make([]*solid.Attestation, 0, len(singles))
	for _, single := range singles {
		committee, err := s.GetBeaconCommitee(single.Data.Slot, single.CommitteeIndex)
		if err != nil {
			continue
		}
		member := slices.Index(committee, uint32(single.AttesterIndex))
		if member < 0 {
			continue
		}
		att, err := single.ToAttestation(member, len(committee), s.BeaconConfig())
		if err != nil {
			continue
		}
		attestations = append(attestations, att)
	}
	return attestations
}

type indexedXMSSSig struct {
	validatorIndex uint64
	sig            solid.XMSSSignature
}

func mergeAttestationXMSSSignatures(s abstract.BeaconState, atts ...*solid.Attestation) (*solid.XMSSSignatures, error) {
	var pairs []indexedXMSSSig
	limit := 0
	for _, att := range atts {
		if att.XMSSSignatures == nil {
			return nil, errors.New("missing XMSS signatures")
		}
		indices, err := s.GetAttestingIndicies(att, true)
		if err != nil {
			return nil, err
		}
		slices.Sort(indices)
		if att.XMSSSignatures.Len() != len(indices) {
			return nil, errors.New("XMSS signature count does not match attesting indices")
		}
		for i, vIdx := range indices {
			pairs = append(pairs, indexedXMSSSig{validatorIndex: vIdx, sig: att.XMSSSignatures.Get(i)})
		}
		limit = max(limit, att.AggregationBits.Cap())
	}
	slices.SortFunc(pairs, func(a, b indexedXMSSSig) int {
		return cmp.Compare(a.validatorIndex, b.validatorIndex)
	})
	out := solid.NewXMSSSignatures(limit)
	for i := range pairs {
		out.Append(&pairs[i].sig)
	}
	return out, nil
}

func (a *ApiHandler) electraMergedAttestationCandidates(s abstract.BeaconState) (map[common.Hash][]*solid.Attestation, error) {
	pool := map[common.Hash]map[uint64][]*solid.Attestation{} // map root -> committee -> att candidates
	// step 1: Group attestations by data root and committee index for merging
	// so after this step, pool[dataRoot][committeeIndex] will contain all the attestation candidates for that data root and committee index
	izar := s.Version() >= clparams.IzarVersion
	for _, candidate := range a.blockInclusionAttestations(s) {
		if err := eth2.IsAttestationApplicable(s, candidate); err != nil {
			continue // attestation not applicable skip
		}
		if !candidate.Data.Source.Equal(includableSource(s, candidate.Data.Target.Epoch)) {
			continue
		}

		attVersion := a.beaconChainCfg.GetCurrentStateVersion(candidate.Data.Slot / a.beaconChainCfg.SlotsPerEpoch)
		if attVersion.Before(clparams.ElectraVersion) {
			// Because the on chain Attestation container changes, attestations from the prior fork can’t be included
			// into post-electra blocks. Therefore the first block after the fork may have zero attestations.
			// see: https://eips.ethereum.org/EIPS/eip-7549#first-block-after-fork
			continue
		}

		dataRoot, err := candidate.Data.HashSSZ()
		if err != nil {
			log.Warn("cannot hash attestation data", "err", err)
			continue
		}
		if _, ok := pool[dataRoot]; !ok {
			pool[dataRoot] = make(map[uint64][]*solid.Attestation)
		}
		committeeBits := candidate.CommitteeBits.GetOnIndices()
		if len(committeeBits) != 1 {
			log.Warn("invalid candidate committee bit length in attestation pool", "len", len(committeeBits))
			continue
		}
		candCommitteeBit := uint64(committeeBits[0])
		if _, ok := pool[dataRoot][candCommitteeBit]; !ok {
			pool[dataRoot][candCommitteeBit] = []*solid.Attestation{}
		}

		// try to merge the attestation with the existing ones
		var appendCandidate bool = true
		candAggrBits := candidate.AggregationBits.Bytes()
		for _, curAtt := range pool[dataRoot][candCommitteeBit] {
			currAggregationBitsBytes := curAtt.AggregationBits.Bytes()
			if utils.IsNonStrictSupersetBitlist(currAggregationBitsBytes, candAggrBits) {
				// skip the duplicate attestation
				appendCandidate = false
				continue
			}

			if !utils.IsOverlappingSSZBitlist(currAggregationBitsBytes, candAggrBits) {
				var mergeSig []byte
				var mergedXMSS *solid.XMSSSignatures
				if izar {
					var err error
					mergedXMSS, err = mergeAttestationXMSSSignatures(s, curAtt, candidate)
					if err != nil {
						log.Warn("[Block Production] Cannot merge XMSS signatures", "err", err)
						continue
					}
				} else {
					candidateSig := candidate.Signature
					curSig := curAtt.Signature
					var err error
					mergeSig, err = bls.AggregateSignatures([][]byte{candidateSig[:], curSig[:]})
					if err != nil {
						log.Warn("[Block Production] Cannot merge signatures", "err", err)
						continue
					}
				}
				// merge aggregation bits
				mergedAggBits, err := curAtt.AggregationBits.Merge(candidate.AggregationBits)
				if err != nil {
					log.Warn("[Block Production] Cannot merge aggregation bits", "err", err)
					continue
				}
				if izar {
					curAtt.XMSSSignatures = mergedXMSS
				} else {
					var buf [96]byte
					copy(buf[:], mergeSig)
					curAtt.Signature = buf
				}
				curAtt.AggregationBits = mergedAggBits
				appendCandidate = false
			}
		}
		if appendCandidate {
			// no merge case, just append. It might be merged with other attestation later.
			// Candidates it covers add nothing, whatever order the sources come in.
			candidates := slices.DeleteFunc(pool[dataRoot][candCommitteeBit], func(curAtt *solid.Attestation) bool {
				return utils.IsNonStrictSupersetBitlist(candAggrBits, curAtt.AggregationBits.Bytes())
			})
			pool[dataRoot][candCommitteeBit] = append(candidates, candidate.Copy())
		}
	}

	// step 2: sort each candidates list within (root, committee_bit) by number of set bits in aggregation_bits in descending order
	maxAttsPerDataRoot := map[common.Hash]int{}
	type candSort struct {
		att   *solid.Attestation
		count int
	}
	for root := range pool {
		maxAttsPerDataRoot[root] = 0
		for committee := range pool[root] {
			// Skip empty committee lists
			if len(pool[root][committee]) == 0 {
				continue
			}

			cands := make([]candSort, 0, len(pool[root][committee]))
			for _, att := range pool[root][committee] {
				if att == nil {
					continue
				}
				// sort cands by # of on bits
				cands = append(cands, candSort{
					att:   att,
					count: att.AggregationBits.Bits(),
				})
			}

			slices.SortStableFunc(cands, func(a, b candSort) int {
				return cmp.Compare(b.count, a.count)
			})

			// Create new slice with sorted attestations
			resultCands := make([]*solid.Attestation, 0, len(cands))
			for _, cand := range cands {
				resultCands = append(resultCands, cand.att)
			}
			pool[root][committee] = resultCands
			if len(resultCands) > maxAttsPerDataRoot[root] {
				maxAttsPerDataRoot[root] = len(resultCands)
			}
		}
	}

	// step 3: merge attestations from different committees within the same data root
	// Example:
	// For data root 0x123...
	// Committee 0: [Att1{bits: 1100}, Att2{bits: 0011}]
	// Committee 1: [Att3{bits: 1010}, Att4{bits: 0101}]
	// Committee 2: [Att5{bits: 1111}]
	//
	// First merge (index=0):
	// - Take Att1 from Committee 0
	// - Take Att3 from Committee 1
	// - Take Att5 from Committee 2
	// Result: Merged{
	//   committee_bits: 111 (committees 0,1,2 participated)
	//   aggregation_bits: 1100|1010|1111 (concatenated)
	//   signature: aggregate(sig1, sig3, sig5)
	// }
	//
	// Second merge (index=1):
	// - Take Att2 from Committee 0
	// - Take Att4 from Committee 1
	// - Committee 2 empty, skip
	// Result: Merged{
	//   committee_bits: 110 (committees 0,1 participated)
	//   aggregation_bits: 0011|0101
	//   signature: aggregate(sig2, sig4)
	// }

	mergeAttByCommittees := func(root common.Hash, index int) *solid.Attestation {
		signatures := [][]byte{}
		var committeeAtts []*solid.Attestation
		commiteeBits := solid.NewBitVector(int(a.beaconChainCfg.MaxCommitteesPerSlot))
		bitSlice := solid.NewBitSlice()
		var attData *solid.AttestationData
		for cIndex := uint64(0); cIndex < a.beaconChainCfg.MaxCommitteesPerSlot; cIndex++ {
			candidates, ok := pool[root][cIndex]
			if !ok {
				continue
			}
			if index >= len(candidates) {
				continue
			}
			att := candidates[index]
			if attData == nil {
				attData = att.Data
			}
			signatures = append(signatures, att.Signature[:])
			if izar {
				committeeAtts = append(committeeAtts, att)
			}
			// set committee bit; cIndex is always < MaxCommitteesPerSlot, the
			// vector's cap, so this cannot error.
			_ = commiteeBits.SetBitAt(int(cIndex), true)
			// append aggregation bits
			for i := 0; i < att.AggregationBits.Bits(); i++ {
				bitSlice.AppendBit(att.AggregationBits.GetBitAt(i))
			}
		}
		// aggregate signatures
		var buf [96]byte
		var mergedXMSS *solid.XMSSSignatures
		switch {
		case len(signatures) == 0:
			// no candidates to merge
			return nil
		case izar:
			var err error
			mergedXMSS, err = mergeAttestationXMSSSignatures(s, committeeAtts...)
			if err != nil {
				log.Warn("Cannot merge XMSS signatures", "err", err)
				return nil
			}
		case len(signatures) == 1:
			copy(buf[:], signatures[0])
		default:
			aggSig, err := bls.AggregateSignatures(signatures)
			if err != nil {
				log.Warn("Cannot aggregate signatures", "err", err)
				return nil
			}
			copy(buf[:], aggSig)
		}
		bitSlice.AppendBit(true) // set msb to 1
		att := &solid.Attestation{
			AggregationBits: solid.BitlistFromBytes(bitSlice.Bytes(), int(a.beaconChainCfg.MaxCommitteesPerSlot)*int(a.beaconChainCfg.MaxValidatorsPerCommittee)),
			Signature:       buf,
			XMSSSignatures:  mergedXMSS,
			Data:            attData,
			CommitteeBits:   commiteeBits,
		}
		if izar {
			att.SetVersion(s.Version())
		}
		return att
	}
	mergedCandidates := make(map[common.Hash][]*solid.Attestation)
	for root := range pool {
		mergedCandidates[root] = []*solid.Attestation{}
		maxAtts := min(maxAttsPerDataRoot[root], int(a.beaconChainCfg.MaxAttestations)) // limit the max attestations to the max attestations
		for i := range maxAtts {
			att := mergeAttByCommittees(root, i)
			if att == nil {
				continue
			}
			mergedCandidates[root] = append(mergedCandidates[root], att)
		}
	}

	return mergedCandidates, nil
}

func (a *ApiHandler) denebMergedAttestationCandidates(s abstract.BeaconState) (map[common.Hash][]*solid.Attestation, error) {
	// Group attestations by their data root
	hashToAtts := make(map[common.Hash][]*solid.Attestation)
	for _, candidate := range a.operationsPool.AttestationsPool.Raw() {
		if err := eth2.IsAttestationApplicable(s, candidate); err != nil {
			continue // attestation not applicable skip
		}
		if !candidate.Data.Source.Equal(includableSource(s, candidate.Data.Target.Epoch)) {
			continue
		}

		attVersion := a.beaconChainCfg.GetCurrentStateVersion(candidate.Data.Slot / a.beaconChainCfg.SlotsPerEpoch)
		if attVersion >= clparams.ElectraVersion {
			continue
		}

		dataRoot, err := candidate.Data.HashSSZ()
		if err != nil {
			log.Warn("[Block Production] Cannot hash attestation data", "err", err)
			continue
		}
		if _, ok := hashToAtts[dataRoot]; !ok {
			hashToAtts[dataRoot] = []*solid.Attestation{}
		}

		// try to merge the attestation with the existing ones
		mergeAny := false
		candidateAggregationBits := candidate.AggregationBits.Bytes()
		for _, curAtt := range hashToAtts[dataRoot] {
			currAggregationBitsBytes := curAtt.AggregationBits.Bytes()
			if !utils.IsOverlappingSSZBitlist(currAggregationBitsBytes, candidateAggregationBits) {
				// merge signatures
				candidateSig := candidate.Signature
				curSig := curAtt.Signature
				mergeSig, err := bls.AggregateSignatures([][]byte{candidateSig[:], curSig[:]})
				if err != nil {
					log.Warn("[Block Production] Cannot merge signatures", "err", err)
					continue
				}
				// merge aggregation bits
				mergedAggBits, err := curAtt.AggregationBits.Merge(candidate.AggregationBits)
				if err != nil {
					log.Warn("[Block Production] Cannot merge aggregation bits", "err", err)
					continue
				}
				var buf [96]byte
				copy(buf[:], mergeSig)
				curAtt.Signature = buf
				curAtt.AggregationBits = mergedAggBits
				mergeAny = true
			}
		}
		if !mergeAny {
			// no merge case, just append. It might be merged with other attestation later.
			hashToAtts[dataRoot] = append(hashToAtts[dataRoot], candidate.Copy())
		}
	}
	return hashToAtts, nil
}

func (a *ApiHandler) findBestAttestationsForBlockProduction(
	s abstract.BeaconState,
) *solid.ListSSZ[*solid.Attestation] {
	var hashToAtts map[common.Hash][]*solid.Attestation
	if s.Version() < clparams.ElectraVersion {
		var err error
		hashToAtts, err = a.denebMergedAttestationCandidates(s)
		if err != nil {
			log.Warn("[Block Production] Cannot merge deneb attestations", "err", err)
			return nil
		}
	} else {
		var err error
		hashToAtts, err = a.electraMergedAttestationCandidates(s)
		if err != nil {
			log.Warn("[Block Production] Cannot merge electra attestations", "err", err)
			return nil
		}
	}

	candidateCount := 0
	for _, atts := range hashToAtts {
		candidateCount += len(atts)
	}
	attestationCandidates := make([]attestationCandidate, 0, candidateCount)
	for _, atts := range hashToAtts {
		for _, att := range atts {
			candidate, err := newAttestationCandidate(s, att)
			if err != nil {
				log.Debug("[Block Production] Could not compute expected attestation reward", "reason", err)
				continue
			}
			attestationCandidates = append(attestationCandidates, candidate)
		}
	}

	// decide the max attestation length based on the version
	var maxAttLen int
	switch {
	case s.Version().BeforeOrEqual(clparams.DenebVersion):
		maxAttLen = int(a.beaconChainCfg.MaxAttestations)
	case s.Version() >= clparams.IzarVersion:
		maxAttLen = int(a.beaconChainCfg.MaxAttestationsIzar)
	default:
		maxAttLen = int(a.beaconChainCfg.MaxAttestationsElectra)
	}
	ret := solid.NewDynamicListSSZ[*solid.Attestation](maxAttLen)
	selected := selectAttestations(attestationCandidates, s.BeaconConfig().ParticipationWeightsForVersion(s.Version()), proposerRewardDenominator(s.BeaconConfig()), maxAttLen)
	for _, att := range attestationsValidForProposal(s, selected) {
		ret.Append(att)
	}
	return ret
}

// attestationsValidForProposal keeps the attestations whose signature verifies against the
// proposal state. Aggregation bits map to validators by the shuffling an attestation was received
// under; after a reorg that changes it, one such attestation would make the block invalid.
func attestationsValidForProposal(s abstract.BeaconState, atts []*solid.Attestation) []*solid.Attestation {
	valid := make([]*solid.Attestation, 0, len(atts))
	for _, att := range atts {
		if err := verifyAttestationForProposal(s, att); err != nil {
			log.Warn("[Block Production] Dropping an attestation that does not verify against the proposal state",
				"slot", att.Data.Slot, "committees", att.CommitteeBits.GetOnIndices(), "err", err)
			continue
		}
		valid = append(valid, att)
	}
	return valid
}

func verifyAttestationForProposal(s abstract.BeaconState, att *solid.Attestation) error {
	indices, err := s.GetAttestingIndicies(att, true)
	if err != nil {
		return err
	}
	_, err = state.IsValidIndexedAttestation(s, state.GetIndexedAttestation(att, indices))
	return err
}

type scoredCandidate struct {
	candidate *attestationCandidate
	numerator uint64
	round     int
}

// candidateHeap orders by remaining reward, then by signature so ties do not depend on input order.
type candidateHeap []scoredCandidate

func (h candidateHeap) Len() int { return len(h) }
func (h candidateHeap) Less(i, j int) bool {
	if h[i].numerator != h[j].numerator {
		return h[i].numerator > h[j].numerator
	}
	return bytes.Compare(h[i].candidate.attestation.Signature[:], h[j].candidate.attestation.Signature[:]) < 0
}
func (h candidateHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *candidateHeap) Push(x any)   { *h = append(*h, x.(scoredCandidate)) }
func (h *candidateHeap) Pop() any {
	old := *h
	last := old[len(old)-1]
	*h = old[:len(old)-1]
	return last
}

// selectAttestations greedily picks up to limit attestations by the proposer reward
// of participation flags not already set by attestations picked before them.
func selectAttestations(candidates []attestationCandidate, weights []uint64, denominator uint64, limit int) []*solid.Attestation {
	var maxValidatorIndex uint64
	for _, c := range candidates {
		for _, v := range c.attesters {
			maxValidatorIndex = max(maxValidatorIndex, v)
		}
	}
	var covered [2][]uint8 // indexed by candidate.currentEpoch
	covered[0], covered[1] = make([]uint8, maxValidatorIndex+1), make([]uint8, maxValidatorIndex+1)
	epochCovered := func(c *attestationCandidate) []uint8 {
		if c.currentEpoch {
			return covered[1]
		}
		return covered[0]
	}
	remaining := func(c *attestationCandidate) uint64 {
		flagsCovered := epochCovered(c)
		var numerator uint64
		for i, v := range c.attesters {
			fresh := c.newFlags[i] &^ flagsCovered[v]
			for flagIndex, weight := range weights {
				if fresh&(1<<flagIndex) != 0 {
					numerator += c.baseRewards[i] * weight
				}
			}
		}
		return numerator
	}

	// A candidate's remaining reward only shrinks as flags get covered, so a score from an
	// earlier round is an upper bound and only the leader needs re-scoring (lazy greedy).
	h := make(candidateHeap, 0, len(candidates))
	for i := range candidates {
		h = append(h, scoredCandidate{candidate: &candidates[i], numerator: remaining(&candidates[i])})
	}
	heap.Init(&h)
	selected := make([]*solid.Attestation, 0, min(limit, len(candidates)))
	for round := 0; len(selected) < limit && h.Len() > 0; {
		if h[0].round != round {
			h[0].numerator, h[0].round = remaining(h[0].candidate), round
			heap.Fix(&h, 0)
			continue
		}
		if h[0].numerator/denominator == 0 {
			break
		}
		best := heap.Pop(&h).(scoredCandidate).candidate
		flagsCovered := epochCovered(best)
		for i, v := range best.attesters {
			flagsCovered[v] |= best.newFlags[i]
		}
		selected = append(selected, best.attestation)
		round++
	}
	return selected
}

func (a *ApiHandler) aggregatePayloadAttestations(
	baseState *state.CachingBeaconState,
	parentSlot uint64,
	parentRoot common.Hash,
) *solid.ListSSZ[*cltypes.PayloadAttestation] {
	result := solid.NewStaticListSSZ[*cltypes.PayloadAttestation](
		int(a.beaconChainCfg.MaxPayloadAttestations),
		cltypes.PayloadAttestationSSZSizeWithPtcSize(a.beaconChainCfg.PtcSize),
	)
	if a.epbsPool == nil {
		return result
	}

	var msgs []*cltypes.PayloadAttestationMessage
	for _, key := range a.epbsPool.PayloadAttestations.Keys() {
		if key.Slot != parentSlot {
			continue
		}
		msg, ok := a.epbsPool.PayloadAttestations.Get(key)
		if !ok || msg == nil || msg.Data == nil {
			continue
		}
		if msg.Data.BeaconBlockRoot != parentRoot {
			continue
		}
		msgs = append(msgs, msg)
	}
	if len(msgs) == 0 {
		return result
	}

	aggregated, err := aggregatePayloadAttestationMessages(a.beaconChainCfg, baseState.Version(), baseState, msgs)
	if err != nil {
		log.Warn("BlockProduction: failed to aggregate payload attestations", "slot", parentSlot, "err", err)
		return result
	}
	return aggregated
}

func newAttestationCandidate(
	s abstract.BeaconState,
	attestation *solid.Attestation,
) (attestationCandidate, error) {
	baseRewardPerIncrement := s.BaseRewardPerIncrement()
	data := attestation.Data
	stateSlot := s.Slot()
	beaconConfig := s.BeaconConfig()
	var parentSlot uint64
	if s.Version() >= clparams.GloasVersion {
		parentSlot = s.LatestBlockHeader().Slot
	}

	participationFlagsIndicies, err := s.GetAttestationParticipationFlagIndicies(
		data,
		stateSlot-data.Slot,
		parentSlot,
		false,
	)
	if err != nil {
		return attestationCandidate{}, err
	}
	var attestationFlags uint8
	for _, flagIndex := range participationFlagsIndicies {
		attestationFlags |= 1 << flagIndex
	}
	attestingIndicies, err := s.GetAttestingIndicies(attestation, true)
	if err != nil {
		return attestationCandidate{}, err
	}
	candidate := attestationCandidate{
		attestation:  attestation,
		currentEpoch: data.Target.Epoch == state.Epoch(s),
	}
	for _, attesterIndex := range attestingIndicies {
		newFlags := attestationFlags &^ uint8(s.EpochParticipationForValidatorIndex(candidate.currentEpoch, int(attesterIndex)))
		if newFlags == 0 {
			continue
		}
		val, err := s.ValidatorEffectiveBalance(int(attesterIndex))
		if err != nil {
			return attestationCandidate{}, err
		}
		candidate.attesters = append(candidate.attesters, attesterIndex)
		candidate.baseRewards = append(candidate.baseRewards, (val/beaconConfig.EffectiveBalanceIncrement)*baseRewardPerIncrement)
		candidate.newFlags = append(candidate.newFlags, newFlags)
	}
	return candidate, nil
}

func proposerRewardDenominator(beaconConfig *clparams.BeaconChainConfig) uint64 {
	return (beaconConfig.WeightDenominator - beaconConfig.ProposerWeight) * beaconConfig.WeightDenominator / beaconConfig.ProposerWeight
}

// cacheExecutionBody caches the execution payload body so the beacon API
// can return transactions/withdrawals before the EL commits to its database.
func (a *ApiHandler) cacheExecutionBody(payload *cltypes.Eth1Block) {
	if payload == nil {
		return
	}
	var rawTxs [][]byte
	if payload.Transactions != nil {
		payload.Transactions.ForEach(func(tx []byte, idx, total int) bool {
			rawTxs = append(rawTxs, tx)
			return true
		})
	}
	var ws []*types.Withdrawal
	if payload.Withdrawals != nil && payload.Withdrawals.Len() > 0 {
		consensusWithdrawals := make([]*cltypes.Withdrawal, payload.Withdrawals.Len())
		payload.Withdrawals.Range(func(idx int, w *cltypes.Withdrawal, _ int) bool {
			consensusWithdrawals[idx] = w
			return true
		})
		ws = cltypes.ConvertConsensusWithdrawalsToExecutionWithdrawals(consensusWithdrawals)
	}
	a.blockReader.CacheBlockBody(payload.BlockNumber, payload.BlockHash, rawTxs, ws)
}
