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

package handler

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"mime"
	"net/http"
	"slices"
	"strconv"
	"time"

	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/beaconhttp"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/das"
	peerdasutils "github.com/erigontech/erigon/cl/das/utils"
	"github.com/erigontech/erigon/cl/gossip"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/envelope_history"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	clservices "github.com/erigontech/erigon/cl/phase1/network/services"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/db/kv"
	execparams "github.com/erigontech/erigon/execution/protocol/params"
)

const (
	maxProposerPreferencesRequestItems     = 2048
	maxEpbsJSONSize                        = 1 << 20
	maxExecutionPayloadEnvelopeRequestSize = int64(execparams.MaxRlpBlockSize) * 4
	executionPayloadEnvelopeRebuildTimeout = 5 * time.Second
)

func maxSignedExecutionPayloadBidSSZSize() int64 {
	emptyBidSize := (&cltypes.SignedExecutionPayloadBid{Message: &cltypes.ExecutionPayloadBid{}}).EncodingSizeSSZ()
	return int64(emptyBidSize + cltypes.MaxBlobsCommittmentsPerBlock*length.Bytes48)
}

func maxPayloadAttestationMessagesSSZSize(cfg *clparams.BeaconChainConfig) int64 {
	msgSize := (&cltypes.PayloadAttestationMessage{Data: new(cltypes.PayloadAttestationData)}).EncodingSizeSSZ()
	return int64(cfg.PtcSize) * int64(msgSize)
}

func gloasOrLaterVersionHeader(r *http.Request) (clparams.StateVersion, error) {
	version, err := clparams.StringToClVersion(r.Header.Get("Eth-Consensus-Version"))
	if err != nil || version < clparams.GloasVersion {
		return 0, errors.New("an Eth-Consensus-Version header of Gloas or later is required")
	}
	return version, nil
}

func requestContentType(r *http.Request) (string, error) {
	contentTypeHeader := r.Header.Get("Content-Type")
	if contentTypeHeader == "" {
		return "application/json", nil
	}
	contentType, _, err := mime.ParseMediaType(contentTypeHeader)
	if err != nil {
		return "", fmt.Errorf("unsupported content type: %s", contentTypeHeader)
	}
	if contentType == "" {
		return "application/json", nil
	}
	return contentType, nil
}

// ---- PTC Duties ----

// ptcDutyResponse represents a single PTC duty assignment.
type ptcDutyResponse struct {
	Pubkey         common.Bytes48 `json:"pubkey"`
	ValidatorIndex uint64         `json:"validator_index,string"`
	Slot           uint64         `json:"slot,string"`
}

// PostEthV1ValidatorDutiesPtc returns PTC duties for the given epoch.
// POST /eth/v1/validator/duties/ptc/{epoch}
// [New in Gloas:EIP7732]
func (a *ApiHandler) PostEthV1ValidatorDutiesPtc(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	if err := a.refuseLaggingHead(); err != nil {
		return nil, err
	}
	epoch, err := beaconhttp.EpochFromRequest(r)
	if err != nil {
		return nil, err
	}

	if epochSlotOverflows(epoch, a.beaconChainCfg.SlotsPerEpoch) {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, fmt.Errorf("epoch %d overflows slot computation", epoch))
	}

	// PTC duties only available from GLOAS fork onwards
	if epoch < a.beaconChainCfg.GloasForkEpoch {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest,
			fmt.Errorf("PTC duties not available before GLOAS fork (epoch %d)", a.beaconChainCfg.GloasForkEpoch))
	}

	// Parse request body for validator indices (string-encoded per Beacon API spec)
	var idxsStr []string
	if err := readJSONBody(w, r, maxEpbsJSONSize, &idxsStr); err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest,
			fmt.Errorf("invalid request body: %w", err))
	}
	requestedSet := make(map[uint64]struct{})
	for _, s := range idxsStr {
		idx, err := strconv.ParseUint(s, 10, 64)
		if err != nil {
			return nil, beaconhttp.NewEndpointError(http.StatusBadRequest,
				fmt.Errorf("invalid validator index %q: %w", s, err))
		}
		requestedSet[idx] = struct{}{}
	}

	var dependentRoot common.Hash
	duties := make([]ptcDutyResponse, 0)
	fillDuties := func(s *state.CachingBeaconState, headRoot common.Hash, headSlot uint64) error {
		if s.Version() < clparams.GloasVersion {
			return beaconhttp.NewEndpointError(http.StatusServiceUnavailable,
				fmt.Errorf("PTC duties for fork epoch %d are not available until the head reaches the Gloas fork", epoch))
		}

		// Get PTC for each slot in the epoch
		startSlot := epoch * a.beaconChainCfg.SlotsPerEpoch
		endSlot := startSlot + a.beaconChainCfg.SlotsPerEpoch
		emitted := make(map[uint64]struct{})
		for slot := startSlot; slot < endSlot; slot++ {
			ptc, err := s.GetPTC(slot)
			if err != nil {
				return err
			}
			clear(emitted)
			for _, validatorIndex := range ptc {
				if _, ok := requestedSet[validatorIndex]; !ok {
					continue
				}
				if _, ok := emitted[validatorIndex]; ok {
					continue
				}
				emitted[validatorIndex] = struct{}{}
				pk, err := s.ValidatorPublicKey(int(validatorIndex))
				if err != nil {
					return err
				}
				duties = append(duties, ptcDutyResponse{
					Pubkey:         common.Bytes48(pk),
					ValidatorIndex: validatorIndex,
					Slot:           slot,
				})
			}
		}

		// The fork epoch's PTC is computed at the fork, so it depends on the last pre-fork block.
		dependentRootSlot := computeDependentRootSlot(epoch, a.beaconChainCfg.SlotsPerEpoch, epoch != a.beaconChainCfg.GloasForkEpoch)
		if dependentRootSlot == headSlot {
			dependentRoot = headRoot
			return nil
		}
		root, err := s.GetBlockRootAtSlot(dependentRootSlot)
		if err != nil {
			return beaconhttp.NewEndpointError(http.StatusInternalServerError, fmt.Errorf("dependent root for epoch %d: %w", epoch, err))
		}
		dependentRoot = root
		return nil
	}

	var (
		advanced                         *state.CachingBeaconState
		needAdvance                      bool
		advancedHeadRoot                 common.Hash
		advancedHeadSlot, advancedToSlot uint64
	)
	viewHead := func(copyState bool) error {
		return a.viewHeadStateWithIdentity(func(s *state.CachingBeaconState, headRoot common.Hash, headSlot uint64) error {
			stateEpoch := state.Epoch(s)
			clockEpoch := a.ethClock.GetCurrentEpoch()
			nextEpoch := clockEpoch + 1
			if epoch < stateEpoch || epoch > nextEpoch {
				return beaconhttp.NewEndpointError(http.StatusBadRequest,
					fmt.Errorf("PTC duties only available for epochs %d to %d, requested %d", stateEpoch, nextEpoch, epoch))
			}
			if epoch > stateEpoch+2 {
				return beaconhttp.NewEndpointError(http.StatusServiceUnavailable,
					fmt.Errorf("PTC duties for epoch %d are not available while the head is in epoch %d", epoch, stateEpoch))
			}
			// upgrade_to_gloas computes the fork epoch's PTC after the last Fulu epoch processing has updated effective
			// balances, so a pre-Gloas head serves it from a copy advanced into the fork, once the clock is there.
			advanceIntoFork := s.Version() < clparams.GloasVersion && clockEpoch >= epoch
			if epoch < stateEpoch+2 && !advanceIntoFork {
				return fillDuties(s, headRoot, headSlot)
			}
			// The epoch transition computes the PTC of the requested epoch.
			needAdvance = true
			advancedHeadRoot, advancedHeadSlot = headRoot, headSlot
			advancedToSlot = (stateEpoch + 1) * a.beaconChainCfg.SlotsPerEpoch
			if !copyState {
				return nil
			}
			var err error
			advanced, err = a.copyHeadStateForDuties(s)
			return err
		})
	}
	if err := viewHead(false); err != nil {
		return nil, err
	}
	if needAdvance {
		precomputed, err := a.forkchoiceStore.ViewNextEpochState(advancedHeadRoot, advancedToSlot, func(s *state.CachingBeaconState) error {
			return fillDuties(s, advancedHeadRoot, advancedHeadSlot)
		})
		if err != nil {
			return nil, err
		}
		if !precomputed {
			if err := viewHead(true); err != nil {
				return nil, err
			}
			if advanced != nil {
				if err := transition.DefaultMachine.ProcessSlots(advanced, advancedToSlot); err != nil {
					return nil, err
				}
				if err := fillDuties(advanced, advancedHeadRoot, advancedHeadSlot); err != nil {
					return nil, err
				}
			}
		}
	}

	return newBeaconResponse(duties).
		WithOptimistic(a.forkchoiceStore.IsHeadOptimistic()).
		With("dependent_root", dependentRoot), nil
}

// ---- Payload Attestation Data ----

// GetEthV1ValidatorPayloadAttestationData returns PayloadAttestationData for PTC validators.
// [New in Gloas:EIP7732]
func (a *ApiHandler) GetEthV1ValidatorPayloadAttestationData(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	if err := a.refuseLaggingHead(); err != nil {
		return nil, err
	}
	slotStr, err := beaconhttp.StringFromRequest(r, "slot")
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}
	if slotStr == "" {
		slotValues, ok := r.URL.Query()["slot"]
		if !ok || len(slotValues) != 1 || slotValues[0] == "" {
			return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, errors.New("slot query parameter is required exactly once"))
		}
		slotStr = slotValues[0]
	}
	slot, err := strconv.ParseUint(slotStr, 10, 64)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest,
			fmt.Errorf("invalid slot: %w", err))
	}
	// Must be GLOAS epoch
	if a.beaconChainCfg.SlotsPerEpoch == 0 {
		return nil, beaconhttp.NewEndpointError(http.StatusServiceUnavailable, errors.New("slots per epoch is zero"))
	}
	epoch := slot / a.beaconChainCfg.SlotsPerEpoch
	if epoch < a.beaconChainCfg.GloasForkEpoch {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest,
			errors.New("payload attestation data not available before GLOAS fork"))
	}

	// Get the beacon block root for this slot from fork choice
	headRoot, headSlot, statusCode, err := a.getSelectedHead()
	if err != nil {
		return nil, beaconhttp.NewEndpointError(statusCode, err)
	}

	// The PTC attests to the current slot's block
	if slot != headSlot {
		return beaconhttp.NewNoContentResponse(), nil
	}

	payloadDueMs := a.beaconChainCfg.BpsToMs(a.beaconChainCfg.PayloadDueBps)
	payloadDeadline := a.ethClock.GetSlotTime(slot).Add(time.Duration(payloadDueMs) * time.Millisecond)
	payloadPresent := a.forkchoiceStore.ExecutionPayloadReceivedBefore(headRoot, payloadDeadline)

	// Check blob data availability independently via PeerDAS.
	blobDataAvailable := a.forkchoiceStore.IsBlobDataAvailable(headRoot)

	return newBeaconResponse(&cltypes.PayloadAttestationData{
		BeaconBlockRoot:   headRoot,
		Slot:              slot,
		PayloadPresent:    payloadPresent,
		BlobDataAvailable: blobDataAvailable,
	}).WithVersion(a.beaconChainCfg.GetCurrentStateVersion(epoch)), nil
}

// ---- Payload Attestation Pool ----

// GetEthV1BeaconPoolPayloadAttestations returns payload attestations from the pool.
// GET /eth/v1/beacon/pool/payload_attestations
// [New in Gloas:EIP7732]
func (a *ApiHandler) GetEthV1BeaconPoolPayloadAttestations(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	slot, err := beaconhttp.Uint64FromQueryParams(r, "slot")
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}

	epoch := a.ethClock.GetCurrentEpoch()
	if slot != nil {
		epoch = *slot / a.beaconChainCfg.SlotsPerEpoch
	}
	version := max(clparams.GloasVersion, a.beaconChainCfg.GetCurrentStateVersion(epoch))

	results := solid.NewStaticListSSZ[*cltypes.PayloadAttestation](
		int(a.beaconChainCfg.MaxPayloadAttestations),
		cltypes.PayloadAttestationSSZSizeWithPtcSize(a.beaconChainCfg.PtcSize),
	)

	if a.epbsPool == nil {
		return newBeaconResponse(results).WithVersion(version), nil
	}

	var messages []*cltypes.PayloadAttestationMessage
	for _, key := range a.epbsPool.PayloadAttestations.Keys() {
		if slot != nil && key.Slot != *slot {
			continue
		}
		msg, ok := a.epbsPool.PayloadAttestations.Get(key)
		if !ok || msg == nil {
			continue
		}
		messages = append(messages, msg)
	}
	if len(messages) == 0 {
		return newBeaconResponse(results).WithVersion(version), nil
	}

	ptcProvider := payloadAttestationPTCMap{}
	err = a.syncedData.ViewHeadState(func(s *state.CachingBeaconState) error {
		ptcProvider = snapshotPayloadAttestationPTCs(s, messages)
		return nil
	})
	if err == nil {
		var aggregated *solid.ListSSZ[*cltypes.PayloadAttestation]
		if aggregated, err = aggregatePayloadAttestationMessages(a.beaconChainCfg, ptcProvider, messages); err == nil {
			results = aggregated
		}
	}
	if err != nil {
		a.logger.Debug("[Beacon REST] failed to aggregate payload attestations", "err", err)
	}

	return newBeaconResponse(results).WithVersion(version), nil
}

func snapshotPayloadAttestationPTCs(
	ptcProvider payloadAttestationPTCProvider,
	messages []*cltypes.PayloadAttestationMessage,
) payloadAttestationPTCMap {
	slots := map[uint64]struct{}{}
	for _, msg := range messages {
		if msg == nil || msg.Data == nil {
			continue
		}
		slots[msg.Data.Slot] = struct{}{}
	}
	out := make(payloadAttestationPTCMap, len(slots))
	for slot := range slots {
		ptc, err := ptcProvider.GetPTC(slot)
		if err != nil {
			continue
		}
		out[slot] = append([]uint64(nil), ptc...)
	}
	return out
}

func aggregatePayloadAttestationMessages(
	cfg *clparams.BeaconChainConfig,
	ptcProvider payloadAttestationPTCProvider,
	messages []*cltypes.PayloadAttestationMessage,
) (*solid.ListSSZ[*cltypes.PayloadAttestation], error) {
	result := solid.NewStaticListSSZ[*cltypes.PayloadAttestation](
		int(cfg.MaxPayloadAttestations),
		cltypes.PayloadAttestationSSZSizeWithPtcSize(cfg.PtcSize),
	)

	type dataKey struct {
		BeaconBlockRoot   common.Hash
		Slot              uint64
		PayloadPresent    bool
		BlobDataAvailable bool
	}
	type payloadAttestationGroup struct {
		data *cltypes.PayloadAttestationData
		sigs map[int][]byte
	}

	ptcBySlot := make(map[uint64]map[uint64][]int)
	groups := make(map[dataKey]*payloadAttestationGroup)
	for _, msg := range messages {
		if msg == nil || msg.Data == nil {
			continue
		}
		validatorToPTCPositions, ok := ptcBySlot[msg.Data.Slot]
		if !ok {
			ptc, err := ptcProvider.GetPTC(msg.Data.Slot)
			if err != nil {
				ptcBySlot[msg.Data.Slot] = nil
				continue
			}
			validatorToPTCPositions = payloadAttestationPTCPositions(ptc)
			ptcBySlot[msg.Data.Slot] = validatorToPTCPositions
		}
		if validatorToPTCPositions == nil {
			continue
		}
		ptcPositions, ok := validatorToPTCPositions[msg.ValidatorIndex]
		if !ok {
			continue
		}
		key := dataKey{
			BeaconBlockRoot:   msg.Data.BeaconBlockRoot,
			Slot:              msg.Data.Slot,
			PayloadPresent:    msg.Data.PayloadPresent,
			BlobDataAvailable: msg.Data.BlobDataAvailable,
		}
		group, ok := groups[key]
		if !ok {
			group = &payloadAttestationGroup{
				data: msg.Data.Clone().(*cltypes.PayloadAttestationData),
				sigs: make(map[int][]byte),
			}
			groups[key] = group
		}
		for _, ptcIndex := range ptcPositions {
			if _, exists := group.sigs[ptcIndex]; !exists {
				signature := make([]byte, len(msg.Signature))
				copy(signature, msg.Signature[:])
				group.sigs[ptcIndex] = signature
			}
		}
	}

	type candidate struct {
		attestation *cltypes.PayloadAttestation
		weight      int
	}
	candidates := make([]candidate, 0, len(groups))
	for _, group := range groups {
		bits := solid.NewBitVector(int(cfg.PtcSize))
		signatures := make([][]byte, 0, len(group.sigs))
		for ptcIndex, signature := range group.sigs {
			if err := bits.SetBitAt(ptcIndex, true); err != nil {
				return nil, err
			}
			signatures = append(signatures, signature)
		}
		if len(signatures) == 0 {
			continue
		}
		aggregatedSignature, err := bls.AggregateSignatures(signatures)
		if err != nil {
			continue
		}
		var signature common.Bytes96
		copy(signature[:], aggregatedSignature)
		candidates = append(candidates, candidate{
			attestation: &cltypes.PayloadAttestation{
				AggregationBits: bits,
				Data:            group.data,
				Signature:       signature,
			},
			weight: len(group.sigs),
		})
	}

	slices.SortFunc(candidates, func(a, b candidate) int {
		if a.weight != b.weight {
			return cmp.Compare(b.weight, a.weight)
		}
		left := a.attestation.Data
		right := b.attestation.Data
		if left.Slot != right.Slot {
			return cmp.Compare(left.Slot, right.Slot)
		}
		if c := bytes.Compare(left.BeaconBlockRoot[:], right.BeaconBlockRoot[:]); c != 0 {
			return c
		}
		if left.PayloadPresent != right.PayloadPresent {
			if left.PayloadPresent {
				return -1
			}
			return 1
		}
		if left.BlobDataAvailable != right.BlobDataAvailable {
			if left.BlobDataAvailable {
				return -1
			}
			return 1
		}
		return 0
	})
	for i := 0; i < len(candidates) && result.Len() < int(cfg.MaxPayloadAttestations); i++ {
		result.Append(candidates[i].attestation)
	}
	return result, nil
}

type payloadAttestationPTCProvider interface {
	GetPTC(slot uint64) ([]uint64, error)
}

type payloadAttestationPTCMap map[uint64][]uint64

func (m payloadAttestationPTCMap) GetPTC(slot uint64) ([]uint64, error) {
	ptc, ok := m[slot]
	if !ok {
		return nil, fmt.Errorf("ptc unavailable for slot %d", slot)
	}
	return ptc, nil
}

func payloadAttestationPTCPositions(ptc []uint64) map[uint64][]int {
	positions := make(map[uint64][]int, len(ptc))
	for i, validatorIndex := range ptc {
		positions[validatorIndex] = append(positions[validatorIndex], i)
	}
	return positions
}

// PostEthV1BeaconPoolPayloadAttestations submits an array of PayloadAttestationMessages.
// POST /eth/v1/beacon/pool/payload_attestations
// Accepts application/json or application/octet-stream (SSZ).
// [New in Gloas:EIP7732]
func (a *ApiHandler) PostEthV1BeaconPoolPayloadAttestations(w http.ResponseWriter, r *http.Request) {
	if _, err := gloasOrLaterVersionHeader(r); err != nil {
		beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
		return
	}
	var req []*cltypes.PayloadAttestationMessage

	contentType, err := requestContentType(r)
	if err != nil {
		beaconhttp.NewEndpointError(http.StatusUnsupportedMediaType, err).WriteTo(w)
		return
	}

	switch contentType {
	case "application/octet-stream":
		octets, err := io.ReadAll(limitedRequestBody(w, r, maxPayloadAttestationMessagesSSZSize(a.beaconChainCfg)))
		if err != nil {
			beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
			return
		}
		// Each PayloadAttestationMessage is fixed-size SSZ.
		// Lighthouse flat-maps messages into a single byte slice.
		msgSize := (&cltypes.PayloadAttestationMessage{
			Data: new(cltypes.PayloadAttestationData),
		}).EncodingSizeSSZ()
		if len(octets)%msgSize != 0 {
			beaconhttp.NewEndpointError(http.StatusBadRequest,
				fmt.Errorf("SSZ body length %d is not a multiple of PayloadAttestationMessage size %d", len(octets), msgSize)).WriteTo(w)
			return
		}
		count := len(octets) / msgSize
		req = make([]*cltypes.PayloadAttestationMessage, 0, count)
		for i := range count {
			msg := &cltypes.PayloadAttestationMessage{}
			if err := msg.DecodeSSZStrict(octets[i*msgSize:(i+1)*msgSize], int(clparams.GloasVersion)); err != nil {
				beaconhttp.NewEndpointError(http.StatusBadRequest,
					fmt.Errorf("failed to decode SSZ PayloadAttestationMessage at index %d: %w", i, err)).WriteTo(w)
				return
			}
			req = append(req, msg)
		}
	case "application/json":
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxEpbsJSONSize))
		if err := decoder.Decode(&req); err != nil {
			beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
			return
		}
		if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
			beaconhttp.NewEndpointError(http.StatusBadRequest, errors.New("request body contains trailing data")).WriteTo(w)
			return
		}
		if err := checkNoNullElements(req); err != nil {
			beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
			return
		}
		if uint64(len(req)) > a.beaconChainCfg.PtcSize {
			beaconhttp.NewEndpointError(http.StatusBadRequest,
				fmt.Errorf("payload attestation count %d exceeds %d", len(req), a.beaconChainCfg.PtcSize)).WriteTo(w)
			return
		}
	default:
		beaconhttp.NewEndpointError(http.StatusUnsupportedMediaType,
			fmt.Errorf("unsupported content type: %s", r.Header.Get("Content-Type"))).WriteTo(w)
		return
	}

	failures := []poolingFailure{}
	for i, msg := range req {
		if msg.Data == nil {
			failures = append(failures, poolingFailure{
				Index:   i,
				Message: "missing payload attestation message data",
			})
			continue
		}

		if a.payloadAttestationService == nil {
			failures = append(failures, poolingFailure{Index: i, Message: "payload attestation validation unavailable"})
			continue
		}
		encodedSSZ, err := msg.EncodeSSZ(nil)
		if err != nil {
			beaconhttp.NewEndpointError(http.StatusInternalServerError, err).WriteTo(w)
			return
		}
		publishFailed := false
		if err := a.payloadAttestationService.ProcessRESTMessage(r.Context(), msg, func() error {
			err := a.publishGossip(r.Context(), gossip.TopicNamePayloadAttestation, encodedSSZ)
			publishFailed = err != nil
			return err
		}); err != nil {
			if publishFailed {
				beaconhttp.NewEndpointError(http.StatusInternalServerError, err).WriteTo(w)
				return
			}
			if errors.Is(err, clservices.ErrAttestationDuplicate) {
				continue
			}
			failures = append(failures, poolingFailure{
				Index:   i,
				Message: err.Error(),
			})
			continue
		}

	}

	if len(failures) > 0 {
		a.writePoolingFailures(w, failures)
		return
	}
	w.WriteHeader(http.StatusOK)
}

// ---- Proposer Preferences Pool ----

// GetEthV1BeaconPoolProposerPreferences returns proposer preferences from the pool.
// GET /eth/v1/beacon/pool/proposer_preferences
// [New in Gloas:EIP7732]
func (a *ApiHandler) GetEthV1BeaconPoolProposerPreferences(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	slot, err := beaconhttp.Uint64FromQueryParams(r, "slot")
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}

	if a.epbsPool == nil {
		return newBeaconResponse([]any{}), nil
	}

	var results []*cltypes.SignedProposerPreferences
	for _, key := range a.epbsPool.ProposerPreferences.Keys() {
		if slot != nil && key.Slot != *slot {
			continue
		}
		msg, ok := a.epbsPool.ProposerPreferences.Get(key)
		if !ok || msg == nil {
			continue
		}
		results = append(results, msg)
	}
	if results == nil {
		results = make([]*cltypes.SignedProposerPreferences, 0)
	}
	return newBeaconResponse(results), nil
}

// PostEthV1BeaconPoolProposerPreferences submits a SignedProposerPreferences message.
// POST /eth/v1/beacon/pool/proposer_preferences
// Accepts application/json or application/octet-stream (SSZ).
// [New in Gloas:EIP7732]
func (a *ApiHandler) PostEthV1BeaconPoolProposerPreferences(w http.ResponseWriter, r *http.Request) {
	reqs, ok := decodeProposerPreferencesRequest(w, r, false)
	if !ok {
		return
	}
	a.postProposerPreferences(w, r, reqs)
}

// PostEthV1ValidatorProposerPreferences submits proposer preferences for validators.
// POST /eth/v1/validator/proposer_preferences
// [New in Gloas:EIP7732]
func (a *ApiHandler) PostEthV1ValidatorProposerPreferences(w http.ResponseWriter, r *http.Request) {
	if _, err := gloasOrLaterVersionHeader(r); err != nil {
		beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
		return
	}
	reqs, ok := decodeProposerPreferencesRequest(w, r, true)
	if !ok {
		return
	}
	a.recordPreferredFeeRecipients(reqs)
	a.postProposerPreferences(w, r, reqs)
}

func decodeProposerPreferencesRequest(w http.ResponseWriter, r *http.Request, canonical bool) ([]*cltypes.SignedProposerPreferences, bool) {
	contentType, err := requestContentType(r)
	if err != nil {
		beaconhttp.NewEndpointError(http.StatusUnsupportedMediaType, err).WriteTo(w)
		return nil, false
	}
	msgSize := (&cltypes.SignedProposerPreferences{Message: new(cltypes.ProposerPreferences)}).EncodingSizeSSZ()
	maxBodySize := int64(maxProposerPreferencesRequestItems * msgSize * 4)

	switch contentType {
	case "application/octet-stream":
		octets, err := io.ReadAll(http.MaxBytesReader(w, r.Body, int64(maxProposerPreferencesRequestItems*msgSize)))
		if err != nil {
			beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
			return nil, false
		}
		if len(octets)%msgSize != 0 {
			beaconhttp.NewEndpointError(http.StatusBadRequest,
				fmt.Errorf("SSZ body length %d is not a multiple of SignedProposerPreferences size %d", len(octets), msgSize)).WriteTo(w)
			return nil, false
		}
		reqs := make([]*cltypes.SignedProposerPreferences, 0, len(octets)/msgSize)
		for i := 0; i < len(octets)/msgSize; i++ {
			req := &cltypes.SignedProposerPreferences{}
			if err := req.DecodeSSZ(octets[i*msgSize:(i+1)*msgSize], int(clparams.GloasVersion)); err != nil {
				beaconhttp.NewEndpointError(http.StatusBadRequest,
					fmt.Errorf("failed to decode SSZ SignedProposerPreferences at index %d: %w", i, err)).WriteTo(w)
				return nil, false
			}
			reqs = append(reqs, req)
		}
		return reqs, true
	case "application/json":
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodySize))
		if err != nil {
			beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
			return nil, false
		}
		var reqs []*cltypes.SignedProposerPreferences
		err = json.Unmarshal(body, &reqs)
		if err == nil {
			if err := checkNoNullElements(reqs); err != nil {
				beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
				return nil, false
			}
			if len(reqs) > maxProposerPreferencesRequestItems {
				beaconhttp.NewEndpointError(http.StatusBadRequest,
					fmt.Errorf("proposer preferences count %d exceeds %d", len(reqs), maxProposerPreferencesRequestItems)).WriteTo(w)
				return nil, false
			}
			return reqs, true
		}
		if bytes.HasPrefix(bytes.TrimSpace(body), []byte("[")) {
			beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
			return nil, false
		}
		if canonical {
			beaconhttp.NewEndpointError(http.StatusBadRequest, errors.New("proposer preferences request must be a JSON array")).WriteTo(w)
			return nil, false
		}
		req := &cltypes.SignedProposerPreferences{}
		if err := json.Unmarshal(body, req); err != nil {
			beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
			return nil, false
		}
		return []*cltypes.SignedProposerPreferences{req}, true
	default:
		beaconhttp.NewEndpointError(http.StatusUnsupportedMediaType,
			fmt.Errorf("unsupported content type: %s", r.Header.Get("Content-Type"))).WriteTo(w)
		return nil, false
	}
}

// recordPreferredFeeRecipients makes each correctly signed preference the fallback fee recipient
// once Gloas is active, also when gossip validation ignores it. Before that, prepare_beacon_proposer
// stays the only source.
func (a *ApiHandler) recordPreferredFeeRecipients(reqs []*cltypes.SignedProposerPreferences) {
	if a.beaconChainCfg.GetCurrentStateVersion(a.ethClock.GetCurrentEpoch()) < clparams.GloasVersion {
		return
	}
	for _, req := range reqs {
		if req.Message == nil {
			continue
		}
		var pubkey common.Bytes48
		var genesisValidatorsRoot common.Hash
		err := a.syncedData.ViewHeadState(func(headState *state.CachingBeaconState) error {
			var err error
			pubkeyBytes, err := headState.ValidatorPublicKey(int(req.Message.ValidatorIndex))
			if err == nil {
				pubkey = common.Bytes48(pubkeyBytes)
			}
			genesisValidatorsRoot = headState.GenesisValidatorsRoot()
			return err
		})
		if err == nil && clservices.VerifyProposerPreferencesSignature(a.beaconChainCfg, req, pubkey, genesisValidatorsRoot) == nil {
			a.validatorParams.SetFeeRecipient(req.Message.ValidatorIndex, req.Message.FeeRecipient)
		}
	}
}

func (a *ApiHandler) postProposerPreferences(w http.ResponseWriter, r *http.Request, reqs []*cltypes.SignedProposerPreferences) {
	if len(reqs) == 0 {
		beaconhttp.NewEndpointError(http.StatusBadRequest, errors.New("empty proposer preferences request")).WriteTo(w)
		return
	}
	failures := make([]poolingFailure, 0)
	for i, req := range reqs {
		if req.Message == nil {
			failures = append(failures, poolingFailure{Index: i, Message: "missing message in signed proposer preferences"})
			continue
		}

		if a.proposerPreferencesService != nil {
			if err := a.proposerPreferencesService.ProcessMessage(r.Context(), nil, req); err != nil {
				// The service deduplicates by slot and dependent root, so only an identical signed preference is a retry.
				identicalRetry := false
				if errors.Is(err, clservices.ErrProposerPreferenceAlreadySeen) && a.epbsPool != nil {
					stored, ok := a.epbsPool.GetPreference(req.Message.ProposalSlot, req.Message.DependentRoot)
					identicalRetry = ok && stored != nil && stored.Message != nil &&
						*stored.Message == *req.Message && stored.Signature == req.Signature
				}
				if !identicalRetry {
					failures = append(failures, poolingFailure{Index: i, Message: err.Error()})
					continue
				}
			}
		}

		if a.proposerPreferencesService == nil && a.epbsPool != nil {
			if _, err := clservices.ValidateProposerPreferenceSlot(a.ethClock, a.beaconChainCfg, req.Message.ProposalSlot); err != nil {
				failures = append(failures, poolingFailure{Index: i, Message: err.Error()})
				continue
			}
			inserted, err := a.epbsPool.InsertProposerPreference(req)
			if err != nil {
				failures = append(failures, poolingFailure{Index: i, Message: err.Error()})
				continue
			}
			if !inserted {
				continue
			}
		}

		if a.sentinel != nil {
			encodedSSZ, err := req.EncodeSSZ(nil)
			if err != nil {
				beaconhttp.NewEndpointError(http.StatusInternalServerError, err).WriteTo(w)
				return
			}
			proposalEpoch := state.GetEpochAtSlot(a.beaconChainCfg, req.Message.ProposalSlot)
			currentEpoch := a.ethClock.GetCurrentEpoch()
			// Use the proposal epoch before Gloas; afterwards, use the current digest because some peers join the next one late.
			digestEpoch := proposalEpoch
			if a.beaconChainCfg.GetCurrentStateVersion(currentEpoch) >= clparams.GloasVersion {
				digestEpoch = currentEpoch
			}
			forkDigest, err := a.ethClock.ComputeForkDigest(digestEpoch)
			if err != nil {
				beaconhttp.NewEndpointError(http.StatusInternalServerError, err).WriteTo(w)
				return
			}
			if err := a.gossipManager.PublishToForkDigest(r.Context(), forkDigest, gossip.TopicNameProposerPreferences, encodedSSZ); err != nil {
				a.logger.Debug("[Beacon REST] failed to publish proposer preferences to gossip", "err", err)
				failures = append(failures, poolingFailure{Index: i, Message: err.Error()})
				continue
			}
		}
	}
	if len(failures) != 0 {
		a.writePoolingFailures(w, failures)
		return
	}
	w.WriteHeader(http.StatusOK)
}

// ---- Execution Payload Envelope ----

// GetEthV1BeaconExecutionPayloadEnvelope returns the SignedExecutionPayloadEnvelope for a block.
// GET /eth/v1/beacon/execution_payload_envelope/{block_id}
// [New in Gloas:EIP7732]
func (a *ApiHandler) GetEthV1BeaconExecutionPayloadEnvelope(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	blockId, err := beaconhttp.BlockIdFromRequest(r)
	if err != nil {
		return nil, err
	}
	if blockId.Genesis() {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest,
			errors.New("genesis block has no execution payload envelope"))
	}
	var blockRoot common.Hash
	if err := a.indiciesDB.View(r.Context(), func(tx kv.Tx) (err error) {
		blockRoot, err = a.rootFromBlockId(tx, blockId)
		return err
	}); err != nil {
		return nil, err
	}

	if a.beaconChainCfg.SlotsPerEpoch == 0 {
		return nil, beaconhttp.NewEndpointError(http.StatusServiceUnavailable, errors.New("slots per epoch is zero"))
	}
	envelope, slot, fromForkGraph, err := a.executionPayloadEnvelopeForRoot(r.Context(), blockRoot)
	if err != nil {
		return nil, err
	}
	if envelope == nil {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound,
			fmt.Errorf("execution payload envelope not found for block %v", blockRoot))
	}

	epoch := slot / a.beaconChainCfg.SlotsPerEpoch
	var isFinalized bool
	if fromForkGraph {
		finalized := a.forkchoiceStore.FinalizedCheckpoint()
		finalizedSlot := finalized.Epoch * a.beaconChainCfg.SlotsPerEpoch
		isFinalized = slot <= finalizedSlot && a.forkchoiceStore.Ancestor(finalized.Root, slot).Root == blockRoot
	} else {
		tx, err := a.indiciesDB.BeginRo(r.Context())
		if err != nil {
			return nil, err
		}
		defer tx.Rollback()
		canonicalRoot, err := beacon_indicies.ReadCanonicalBlockRoot(tx, slot)
		if err != nil {
			return nil, err
		}
		finalizedSlot := a.forkchoiceStore.FinalizedCheckpoint().Epoch * a.beaconChainCfg.SlotsPerEpoch
		isFinalized = blockRoot == canonicalRoot && slot <= finalizedSlot
	}
	if a.forkchoiceStore.IsEnvelopeRejected(blockRoot) {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound,
			fmt.Errorf("execution payload envelope not found for block %v", blockRoot))
	}
	return newBeaconResponse(envelope).
		WithVersion(a.beaconChainCfg.GetCurrentStateVersion(epoch)).
		WithOptimistic(a.forkchoiceStore.IsNodeOptimistic(forkchoice.ForkChoiceNode{Root: blockRoot, PayloadStatus: cltypes.PayloadStatusFull})).
		WithFinalized(isFinalized), nil
}

func (a *ApiHandler) executionPayloadEnvelopeForRoot(ctx context.Context, blockRoot common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, uint64, bool, error) {
	if a.forkchoiceStore.IsEnvelopeRejected(blockRoot) {
		return nil, 0, false, nil
	}
	var envelope *cltypes.SignedExecutionPayloadEnvelope
	var err error
	if a.forkchoiceStore.HasEnvelope(blockRoot) {
		envelope, err = a.forkchoiceStore.ReadEnvelopeFromDisk(blockRoot)
		if err != nil {
			if a.forkchoiceStore.IsEnvelopeRejected(blockRoot) {
				return nil, 0, false, nil
			}
			return nil, 0, false, err
		}
	}
	block, ok := a.forkchoiceStore.GetBlock(blockRoot)
	blockFromForkGraph := ok && block != nil && block.Block != nil
	if blockFromForkGraph && envelope != nil {
		return envelope, block.Block.Slot, true, nil
	}
	if envelope == nil && a.envelopeRebuilder == nil {
		return nil, 0, false, nil
	}
	var prepared *envelope_history.PreparedRebuild
	var slot uint64
	found := blockFromForkGraph
	if found {
		slot = block.Block.Slot
	}
	err = a.indiciesDB.View(ctx, func(tx kv.Tx) error {
		if !found {
			header, err := a.blockReader.ReadHeaderByRoot(ctx, tx, blockRoot)
			if err != nil || header == nil || header.Header == nil {
				return err
			}
			slot, found = header.Header.Slot, true
		}
		if envelope != nil || slot/a.beaconChainCfg.SlotsPerEpoch < a.beaconChainCfg.GloasForkEpoch {
			return nil
		}
		prepared, err = a.envelopeRebuilder.Prepare(ctx, tx, slot, blockRoot)
		return err
	})
	if err != nil || !found {
		return nil, 0, false, err
	}
	if prepared != nil {
		rebuildCtx, cancel := context.WithTimeout(ctx, executionPayloadEnvelopeRebuildTimeout)
		defer cancel()
		envelope, err = a.envelopeRebuilder.Rebuild(rebuildCtx, prepared)
	}
	return envelope, slot, false, err
}

// PostEthV1BeaconExecutionPayloadEnvelope publishes a SignedExecutionPayloadEnvelope.
// POST /eth/v1/beacon/execution_payload_envelopes
// Accepts application/json or application/octet-stream (SSZ).
// The envelope is processed through forkchoice and broadcast on gossip.
// [New in Gloas:EIP7732]
func (a *ApiHandler) PostEthV1BeaconExecutionPayloadEnvelope(w http.ResponseWriter, r *http.Request) {
	a.postEthV1BeaconExecutionPayloadEnvelope(w, r, true)
}

func (a *ApiHandler) postEthV1BeaconExecutionPayloadEnvelopeLegacy(w http.ResponseWriter, r *http.Request) {
	a.postEthV1BeaconExecutionPayloadEnvelope(w, r, false)
}

func (a *ApiHandler) postEthV1BeaconExecutionPayloadEnvelope(w http.ResponseWriter, r *http.Request, canonical bool) {
	contentType, err := requestContentType(r)
	if err != nil {
		beaconhttp.NewEndpointError(http.StatusUnsupportedMediaType, err).WriteTo(w)
		return
	}
	header := r.Header.Get("Eth-Consensus-Version")
	if canonical && header == "" {
		beaconhttp.NewEndpointError(http.StatusBadRequest, errors.New("the Eth-Consensus-Version header is required")).WriteTo(w)
		return
	}
	var version clparams.StateVersion
	if header != "" {
		if version, err = cltypes.ParseExecutionPayloadEnvelopeVersion(header); err != nil {
			beaconhttp.NewEndpointError(http.StatusBadRequest, fmt.Errorf("invalid Eth-Consensus-Version: %w", err)).WriteTo(w)
			return
		}
	}
	blobDataIncluded := false
	validation := BlockPublishingValidationGossip
	if canonical {
		value := r.Header.Get("Eth-Blob-Data-Included")
		if value == "" {
			beaconhttp.NewEndpointError(http.StatusBadRequest, errors.New("Eth-Blob-Data-Included header is required")).WriteTo(w)
			return
		}
		blobDataIncluded, err = strconv.ParseBool(value)
		if err != nil {
			beaconhttp.NewEndpointError(http.StatusBadRequest, fmt.Errorf("invalid Eth-Blob-Data-Included: %w", err)).WriteTo(w)
			return
		}
		validation, err = a.parseBlockPublishingValidation(r, 2)
		if err != nil {
			beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
			return
		}
	}
	body, err := io.ReadAll(limitedRequestBody(w, r, maxExecutionPayloadEnvelopeRequestSize))
	if err != nil {
		beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
		return
	}
	if version == 0 {
		version = a.unversionedEnvelopeVersion(contentType, body)
	}
	signedEnvelope, contents, err := a.decodeExecutionPayloadEnvelopeRequest(contentType, body, blobDataIncluded, version)
	if err != nil {
		beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
		return
	}

	if err := signedEnvelope.ValidateForConfig(a.beaconChainCfg); err != nil {
		beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
		return
	}
	if err := signedEnvelope.ValidateForPersistence(a.beaconChainCfg); err != nil {
		beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
		return
	}
	gossipMaxSize := gossip.MaxUncompressedSize(gossip.TopicNameExecutionPayload, a.beaconChainCfg, a.netConfig)
	if size := uint64(signedEnvelope.EncodingSizeSSZ()); size > gossipMaxSize {
		beaconhttp.NewEndpointError(http.StatusBadRequest, fmt.Errorf(
			"execution payload envelope encoding size %d exceeds gossip max %d", size, gossipMaxSize,
		)).WriteTo(w)
		return
	}
	receivedAt := time.Now()
	if !blobDataIncluded && contents == nil {
		contents, err = a.pendingLocalExecutionPayloadEnvelopeContents(signedEnvelope)
		if err != nil {
			beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
			return
		}
	}
	block, knownBlock := a.forkchoiceStore.GetBlock(signedEnvelope.Message.BeaconBlockRoot)
	if knownBlock && block != nil {
		if err := cltypes.ValidateExecutionPayloadEnvelopeBuilderIndex(block, signedEnvelope); err != nil {
			beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
			return
		}
	} else if signedEnvelope.Message.BeaconBlockRoot == a.forkchoiceStore.AnchorRoot() {
		if builderIndex, ok := a.forkchoiceStore.AnchorExecutionPayloadBuilderIndex(); ok &&
			builderIndex != signedEnvelope.Message.BuilderIndex {
			beaconhttp.NewEndpointError(http.StatusBadRequest, fmt.Errorf(
				"envelope builder index %d does not match anchor builder index %d",
				signedEnvelope.Message.BuilderIndex,
				builderIndex,
			)).WriteTo(w)
			return
		}
	}
	gossipWithContents := canonical && validation == BlockPublishingValidationGossip && contents != nil
	admissionToken, err := a.forkchoiceStore.ClaimExecutionPayloadEnvelopeForGossip(
		r.Context(),
		signedEnvelope.Message.BeaconBlockRoot,
		signedEnvelope.Message.BuilderIndex,
	)
	gossipKey := executionPayloadEnvelopeGossipKey{
		BeaconBlockRoot: signedEnvelope.Message.BeaconBlockRoot,
		BuilderIndex:    signedEnvelope.Message.BuilderIndex,
	}
	claimed := err == nil
	retry := executionPayloadEnvelopeRetry{}
	retrying := false
	var retryClaimed bool
	if err != nil {
		if errors.Is(err, forkchoice.ErrExecutionPayloadEnvelopeAlreadySeen) {
			lookupRequired := errors.Is(err, forkchoice.ErrExecutionPayloadEnvelopeLookupRequired)
			// The anchor envelope is stored at checkpoint sync without data availability, the state transition or a broadcast by this node.
			answerFromState := gossipWithContents && signedEnvelope.Message.BeaconBlockRoot != a.forkchoiceStore.AnchorRoot()
			var persisted *cltypes.SignedExecutionPayloadEnvelope
			if lookupRequired {
				persisted = a.readExecutionPayloadEnvelopeForAdmissionRetry(gossipKey)
			}
			if lookupRequired && !signedExecutionPayloadEnvelopesEqual(persisted, signedEnvelope) {
				if answerFromState && a.executionPayloadEnvelopeBroadcastOnly(gossipKey, signedEnvelope) {
					w.WriteHeader(http.StatusAccepted)
					return
				}
				beaconhttp.NewEndpointError(http.StatusServiceUnavailable, err).WriteTo(w)
				return
			}
			requestRoot, hashErr := signedEnvelope.HashSSZ()
			if hashErr != nil {
				beaconhttp.NewEndpointError(http.StatusBadRequest, hashErr).WriteTo(w)
				return
			}
			retry, retrying, retryClaimed = a.claimExecutionPayloadEnvelopeRetry(gossipKey, requestRoot)
			if !retrying {
				if answerFromState {
					if !lookupRequired {
						persisted = a.persistedExecutionPayloadEnvelope(gossipKey.BeaconBlockRoot)
					}
					// Fork choice keeps the persisted envelope of a payload that it marks invalid.
					payloadStatus, known := a.forkchoiceStore.GetRecentExecutionPayloadStatusByRoot(gossipKey.BeaconBlockRoot)
					invalidated := known && payloadStatus == execution_client.PayloadStatusInvalidated
					if !invalidated && signedExecutionPayloadEnvelopesEqual(persisted, signedEnvelope) {
						w.WriteHeader(http.StatusOK)
						return
					}
					if a.executionPayloadEnvelopeBroadcasts.Contains(requestRoot) {
						w.WriteHeader(http.StatusAccepted)
						return
					}
				}
				beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
				return
			}
			if !retryClaimed {
				beaconhttp.NewEndpointError(http.StatusServiceUnavailable, forkchoice.ErrExecutionPayloadEnvelopeAdmissionBusy).WriteTo(w)
				return
			}
			defer a.finishExecutionPayloadEnvelopeRetry(gossipKey)
			if !lookupRequired {
				persisted = a.readExecutionPayloadEnvelopeForAdmissionRetry(gossipKey)
				if !signedExecutionPayloadEnvelopesEqual(persisted, signedEnvelope) {
					beaconhttp.NewEndpointError(http.StatusServiceUnavailable, err).WriteTo(w)
					return
				}
			}
		} else {
			status := http.StatusBadRequest
			if errors.Is(err, forkchoice.ErrExecutionPayloadEnvelopeAdmissionBusy) {
				status = http.StatusServiceUnavailable
			}
			beaconhttp.NewEndpointError(status, err).WriteTo(w)
			return
		}
	}
	accepted := false
	if claimed {
		defer func() {
			a.forkchoiceStore.FinishExecutionPayloadEnvelopeForGossip(admissionToken, accepted)
		}()
	}
	contentsRequired := a.executionPayloadEnvelopeContentsRequired(gossipKey, signedEnvelope)
	if contents == nil && contentsRequired {
		beaconhttp.NewEndpointError(http.StatusBadRequest, errExecutionPayloadEnvelopeContentsRequired).WriteTo(w)
		return
	}
	if err := a.forkchoiceStore.ValidateExecutionPayloadEnvelopeForGossip(signedEnvelope); err != nil {
		beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
		return
	}
	if contents == nil {
		a.emitters.NotifyEnvelopeArrived(signedEnvelope.Message.BeaconBlockRoot)
	}
	if validation == BlockPublishingValidationConsensusAndEquivocation {
		block, ok := a.forkchoiceStore.GetBlock(signedEnvelope.Message.BeaconBlockRoot)
		if !ok || block == nil || block.Block == nil {
			beaconhttp.NewEndpointError(http.StatusBadRequest, errors.New("execution payload envelope block is unavailable")).WriteTo(w)
			return
		}
		if a.forkchoiceStore.HasBlockEquivocation(block.Block.Slot, block.Block.ProposerIndex, signedEnvelope.Message.BeaconBlockRoot) {
			beaconhttp.NewEndpointError(http.StatusBadRequest, errors.New("execution payload envelope block has an equivocation")).WriteTo(w)
			return
		}
	}
	// The envelope goes out before its columns and the EL, but only after the contents validation, so that
	// a 400 still means the envelope was not broadcast.
	envelopeFirst := gossipWithContents && (!retrying || retry.GossipRequired)
	workCtx := r.Context()
	if envelopeFirst {
		var cancel context.CancelFunc
		workCtx, cancel = context.WithTimeout(context.WithoutCancel(r.Context()), time.Duration(a.beaconChainCfg.SecondsPerSlot)*time.Second)
		defer cancel()
		releasePreparation := a.forkchoiceStore.BeginPendingPayloadEnvelope(gossipKey.BeaconBlockRoot)
		defer releasePreparation()
		context.AfterFunc(workCtx, releasePreparation)
	}
	var columnWork *envelopeColumnWork
	if contents != nil {
		columnWork, err = a.validateExecutionPayloadEnvelopeContents(workCtx, contents)
		if err == nil && envelopeFirst {
			err = workCtx.Err()
		}
		if err != nil {
			status := http.StatusBadRequest
			if envelopeFirst && errors.Is(err, context.DeadlineExceeded) && errors.Is(workCtx.Err(), context.DeadlineExceeded) {
				status = http.StatusServiceUnavailable
				err = fmt.Errorf("execution payload envelope contents validation did not finish within a slot, nothing was broadcast: %w", err)
			}
			beaconhttp.NewEndpointError(status, err).WriteTo(w)
			return
		}
	}
	blockEquivocated := func() bool {
		block, ok := a.forkchoiceStore.GetBlock(signedEnvelope.Message.BeaconBlockRoot)
		return !ok || block == nil || block.Block == nil ||
			a.forkchoiceStore.HasBlockEquivocation(block.Block.Slot, block.Block.ProposerIndex, signedEnvelope.Message.BeaconBlockRoot)
	}
	if validation != BlockPublishingValidationGossip {
		if err := a.forkchoiceStore.ValidateExecutionPayloadEnvelopeForConsensus(r.Context(), signedEnvelope, columnWork == nil); err != nil {
			if errors.Is(err, forkchoice.ErrExecutionPayloadEnvelopeAdmissionBusy) ||
				errors.Is(err, forkchoice.ErrPayloadValidationInterrupted) {
				beaconhttp.NewEndpointError(http.StatusServiceUnavailable, err).WriteTo(w)
				return
			}
			beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
			return
		}
		if validation == BlockPublishingValidationConsensusAndEquivocation && blockEquivocated() {
			beaconhttp.NewEndpointError(http.StatusBadRequest, errors.New("execution payload envelope block has an equivocation")).WriteTo(w)
			return
		}
	}
	// The envelope slot's digest, not the wall clock's, so that a POST after an epoch boundary still reaches
	// the topics of its slot.
	forkDigest, err := a.ethClock.ComputeForkDigest(signedEnvelope.Message.Payload.SlotNumber / a.beaconChainCfg.SlotsPerEpoch)
	if err != nil {
		beaconhttp.NewEndpointError(http.StatusInternalServerError, err).WriteTo(w)
		return
	}
	if envelopeFirst {
		encodedSSZ, err := signedEnvelope.EncodeSSZ(nil)
		if err == nil {
			err = a.gossipManager.PublishToForkDigest(workCtx, forkDigest, gossip.TopicNameExecutionPayload, encodedSSZ)
		}
		if err != nil {
			beaconhttp.NewEndpointError(http.StatusInternalServerError, err).WriteTo(w)
			return
		}
		a.forkchoiceStore.RecordGossipExecutionPayload(signedEnvelope.Message.Payload.BlockHash, signedEnvelope.Message.Payload.GasLimit)
		a.forkchoiceStore.RecordExecutionPayloadArrival(gossipKey.BeaconBlockRoot, signedEnvelope.Message.Payload.SlotNumber, receivedAt)
		if envelopeRoot, err := signedEnvelope.HashSSZ(); err == nil {
			a.executionPayloadEnvelopeBroadcasts.Add(envelopeRoot, struct{}{})
		}
	}
	contentsIntegrationFailed := false
	columnWriteFailed := false
	var columnPublishErr error
	if columnWork != nil {
		publishCtx := workCtx
		if !envelopeFirst {
			// The columns are still published, within a slot, when the client goes away.
			var cancelPublish context.CancelFunc
			publishCtx, cancelPublish = context.WithTimeout(context.WithoutCancel(r.Context()), time.Duration(a.beaconChainCfg.SecondsPerSlot)*time.Second)
			defer cancelPublish()
		}
		if err := a.publishAndStoreExecutionPayloadEnvelopeColumns(workCtx, publishCtx, columnWork, forkDigest); err != nil {
			columnWriteFailed = errors.Is(err, errExecutionPayloadEnvelopeIntegration)
			if errors.Is(err, errExecutionPayloadColumnPublish) {
				columnPublishErr = err
			} else if !envelopeFirst && !errors.Is(err, errExecutionPayloadEnvelopeIntegration) {
				beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
				return
			}
			contentsIntegrationFailed = true
		}
	}
	consensus := validation != BlockPublishingValidationGossip
	rejectFinalized := func() bool {
		if !consensus {
			return false
		}
		slot := signedEnvelope.Message.Payload.SlotNumber
		finalizedSlot := a.forkchoiceStore.FinalizedCheckpoint().Epoch * a.beaconChainCfg.SlotsPerEpoch
		if slot >= finalizedSlot {
			return false
		}
		beaconhttp.NewEndpointError(http.StatusBadRequest, fmt.Errorf("envelope slot %d is before finalized slot %d", slot, finalizedSlot)).WriteTo(w)
		return true
	}
	if rejectFinalized() {
		return
	}

	status := http.StatusOK
	if contentsIntegrationFailed {
		status = http.StatusAccepted
	}
	gossipValidated := false
	emitGossipEvent := false
	emitIntegrationEvents := false
	var persistenceErr error
	// Set when the EL verdict is pending, or when fork choice ignored an envelope that this request already
	// published. The claim is then not marked as seen.
	integrationPending := false
	err = a.processExecutionPayloadEnvelope(workCtx, signedEnvelope, receivedAt, consensus)
	if rejectFinalized() {
		return
	}
	if err != nil {
		switch {
		case validation != BlockPublishingValidationGossip &&
			a.forkchoiceStore.ExecutionPayloadInvalidated(gossipKey.BeaconBlockRoot, signedEnvelope.Message.Payload.BlockHash):
			// A payload marked invalid after the consensus validation is never accepted or published, whatever error
			// the import returned: an ignored or interrupted import does not recheck it.
			beaconhttp.NewEndpointError(http.StatusBadRequest, errExecutionPayloadInvalidated).WriteTo(w)
			return
		case errors.Is(err, forkchoice.ErrExecutionPayloadEnvelopePersistenceFailed):
			persistenceErr = err
		case errors.Is(err, forkchoice.ErrExecutionPayloadEnvelopeAdmissionBusy),
			errors.Is(err, forkchoice.ErrPayloadValidationInterrupted),
			errors.Is(err, forkchoice.ErrNewPayloadNoStatus):
			integrationPending = true
		case validation != BlockPublishingValidationGossip && columnWriteFailed && errors.Is(err, forkchoice.ErrEIP7594ColumnDataNotAvailable):
			// Consensus validation saw the blob data, so this local write failure remains repairable.
		case !envelopeFirst && !blobDataIncluded && errors.Is(err, forkchoice.ErrEIP7594ColumnDataNotAvailable):
			beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
			return
		case canonical && validation != BlockPublishingValidationGossip &&
			!errors.Is(err, forkchoice.ErrIgnore):
			beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
			return
		}
		switch {
		case persistenceErr != nil:
			gossipValidated = true
		case !integrationPending && errors.Is(err, forkchoice.ErrIgnore):
			persisted := a.persistedExecutionPayloadEnvelope(signedEnvelope.Message.BeaconBlockRoot)
			sameEnvelope := signedExecutionPayloadEnvelopesEqual(persisted, signedEnvelope)
			// Sync may have stored this exact envelope while the POST was in validation.
			// Keep the earlier receipt even when a fresh consensus claim is rejected.
			if sameEnvelope && !a.forkchoiceStore.ExecutionPayloadInvalidated(gossipKey.BeaconBlockRoot, signedEnvelope.Message.Payload.BlockHash) {
				a.forkchoiceStore.RecordExecutionPayloadArrival(gossipKey.BeaconBlockRoot, signedEnvelope.Message.Payload.SlotNumber, receivedAt)
			}
			if canonical && validation != BlockPublishingValidationGossip && !retrying && !contentsRequired {
				beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
				return
			}
			if !sameEnvelope {
				if canonical && !envelopeFirst {
					beaconhttp.NewEndpointError(http.StatusServiceUnavailable, err).WriteTo(w)
					return
				}
				status = http.StatusAccepted
				if envelopeFirst {
					integrationPending = true
					emitGossipEvent = true
				}
				break
			}
			a.logger.Debug("[Beacon REST] OnExecutionPayload queued or ignored", "err", err)
			if !contentsIntegrationFailed {
				status = http.StatusOK
			}
			gossipValidated = true
		case integrationPending, errors.Is(err, forkchoice.ErrEIP7594ColumnDataNotAvailable):
			a.logger.Debug("[Beacon REST] OnExecutionPayload queued or ignored", "err", err)
			status = http.StatusAccepted
			gossipValidated = true
			emitGossipEvent = true
		case validation == BlockPublishingValidationGossip && (canonical || errors.Is(err, forkchoice.ErrExecutionPayloadEnvelopeIndicesPending)):
			status = http.StatusAccepted
			gossipValidated = true
			emitGossipEvent = true
		case canonical:
			beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
			return
		default:
			beaconhttp.WrapEndpointError(err).WriteTo(w)
			return
		}
		// A stored duplicate or failed custody lookup can bypass the import's
		// column check. Busy and interrupted imports already checked custody.
		if validation == BlockPublishingValidationGossip && contents == nil && gossipValidated && !integrationPending {
			if !knownBlock || block == nil {
				block, _ = a.forkchoiceStore.GetBlock(gossipKey.BeaconBlockRoot)
			}
			if (block != nil || errors.Is(err, forkchoice.ErrIgnore)) && !a.envelopeCustodyAvailable(block, gossipKey.BeaconBlockRoot) {
				// A stored duplicate will fail normal admission on the retry. Allow
				// only the matching signed envelope to resume its missing publication.
				if envelopeRoot, hashErr := signedEnvelope.HashSSZ(); hashErr == nil {
					a.recordExecutionPayloadEnvelopeRetry(gossipKey, executionPayloadEnvelopeRetry{EnvelopeRoot: envelopeRoot, GossipRequired: true})
				}
				beaconhttp.NewEndpointError(http.StatusServiceUnavailable, errors.New("custody columns unavailable")).WriteTo(w)
				return
			}
		}
	} else {
		gossipValidated = true
		emitGossipEvent = true
		emitIntegrationEvents = true
	}
	if gossipValidated && (canonical || a.sentinel != nil) && validation == BlockPublishingValidationConsensusAndEquivocation {
		if blockEquivocated() {
			beaconhttp.NewEndpointError(http.StatusBadRequest, errors.New("execution payload envelope block has an equivocation")).WriteTo(w)
			return
		}
	}
	if emitGossipEvent && (canonical || a.sentinel != nil) && a.emitters != nil && signedEnvelope.Message.Payload != nil {
		block, ok := a.forkchoiceStore.GetBlock(signedEnvelope.Message.BeaconBlockRoot)
		if ok && block != nil && block.Block != nil {
			a.emitters.Operation().SendExecutionPayloadGossip(&beaconevents.ExecutionPayloadGossipData{
				Slot: block.Block.Slot, BuilderIndex: signedEnvelope.Message.BuilderIndex,
				BlockHash: signedEnvelope.Message.Payload.BlockHash, BlockRoot: signedEnvelope.Message.BeaconBlockRoot,
			})
		}
	}
	storeEmitsIntegrationEvents := false
	if owner, ok := a.forkchoiceStore.(interface {
		EmitsExecutionPayloadIntegrationEvents() bool
	}); ok {
		storeEmitsIntegrationEvents = owner.EmitsExecutionPayloadIntegrationEvents()
	}
	if emitIntegrationEvents && !storeEmitsIntegrationEvents && a.emitters != nil {
		block, ok := a.forkchoiceStore.GetBlock(signedEnvelope.Message.BeaconBlockRoot)
		if ok && block != nil && block.Block != nil && signedEnvelope.Message.Payload != nil {
			a.emitters.Operation().SendExecutionPayload(&beaconevents.ExecutionPayloadData{
				Slot: block.Block.Slot, BuilderIndex: signedEnvelope.Message.BuilderIndex,
				BlockHash: signedEnvelope.Message.Payload.BlockHash, BlockRoot: signedEnvelope.Message.BeaconBlockRoot,
				ExecutionOptimistic: a.forkchoiceStore.IsNodeOptimistic(forkchoice.ForkChoiceNode{Root: signedEnvelope.Message.BeaconBlockRoot, PayloadStatus: cltypes.PayloadStatusFull}),
			})
			a.emitters.Operation().SendExecutionPayloadAvailable(&beaconevents.ExecutionPayloadAvailableData{
				Slot: block.Block.Slot, BlockRoot: signedEnvelope.Message.BeaconBlockRoot,
			})
			a.emitFullHeadV2(block, signedEnvelope.Message.BeaconBlockRoot)
		}
	}
	published := envelopeFirst
	if !envelopeFirst && gossipValidated && (canonical || a.sentinel != nil) && (!retrying || retry.GossipRequired) {
		encodedSSZ, err := signedEnvelope.EncodeSSZ(nil)
		if err != nil {
			beaconhttp.NewEndpointError(http.StatusInternalServerError, err).WriteTo(w)
			return
		}
		// Invalidation and event lookups can wait for fork choice after import.
		if rejectFinalized() {
			return
		}
		// The client may give up while the EL validates; the envelope is still published, within a slot.
		publishCtx, cancelPublish := context.WithTimeout(context.WithoutCancel(r.Context()), time.Duration(a.beaconChainCfg.SecondsPerSlot)*time.Second)
		if a.gossipManager == nil {
			err = errors.New("gossip publisher unavailable")
		} else {
			err = a.gossipManager.PublishToForkDigest(publishCtx, forkDigest, gossip.TopicNameExecutionPayload, encodedSSZ)
		}
		cancelPublish()
		if err != nil {
			if envelopeRoot, hashErr := signedEnvelope.HashSSZ(); hashErr == nil {
				a.recordExecutionPayloadEnvelopeRetry(gossipKey, executionPayloadEnvelopeRetry{
					EnvelopeRoot: envelopeRoot, GossipRequired: true, ContentsRequired: contentsIntegrationFailed,
				})
			}
			beaconhttp.NewEndpointError(http.StatusInternalServerError, err).WriteTo(w)
			return
		}
		published = true
		a.forkchoiceStore.RecordGossipExecutionPayload(signedEnvelope.Message.Payload.BlockHash, signedEnvelope.Message.Payload.GasLimit)
	}
	switch {
	case contentsIntegrationFailed:
		if envelopeRoot, hashErr := signedEnvelope.HashSSZ(); hashErr == nil {
			a.recordExecutionPayloadEnvelopeRetry(gossipKey, executionPayloadEnvelopeRetry{EnvelopeRoot: envelopeRoot, ContentsRequired: true})
		}
	case !integrationPending:
		a.clearExecutionPayloadEnvelopeRetry(gossipKey)
	case published || columnWork != nil:
		a.finishExecutionPayloadEnvelopePublication(gossipKey, signedEnvelope)
	}
	if persistenceErr != nil {
		beaconhttp.WrapEndpointError(persistenceErr).WriteTo(w)
		return
	}
	if columnPublishErr != nil {
		beaconhttp.NewEndpointError(http.StatusInternalServerError, columnPublishErr).WriteTo(w)
		return
	}

	accepted = !contentsIntegrationFailed && !integrationPending
	w.WriteHeader(status)
}

func (a *ApiHandler) persistedExecutionPayloadEnvelope(blockRoot common.Hash) *cltypes.SignedExecutionPayloadEnvelope {
	persisted, err := a.forkchoiceStore.ReadEnvelopeFromDisk(blockRoot)
	if err != nil || persisted == nil || persisted.Message == nil {
		return nil
	}
	return persisted
}

func (a *ApiHandler) readExecutionPayloadEnvelopeForAdmissionRetry(key executionPayloadEnvelopeGossipKey) *cltypes.SignedExecutionPayloadEnvelope {
	persisted := a.persistedExecutionPayloadEnvelope(key.BeaconBlockRoot)
	if persisted == nil {
		a.forkchoiceStore.ForgetExecutionPayloadEnvelopeForGossip(key.BeaconBlockRoot, key.BuilderIndex)
	}
	return persisted
}

func signedExecutionPayloadEnvelopesEqual(left, right *cltypes.SignedExecutionPayloadEnvelope) bool {
	if left == nil || right == nil {
		return false
	}
	leftSSZ, leftErr := left.EncodeSSZ(nil)
	rightSSZ, rightErr := right.EncodeSSZ(nil)
	return leftErr == nil && rightErr == nil && bytes.Equal(leftSSZ, rightSSZ)
}

func (a *ApiHandler) emitFullHeadV2(block *cltypes.SignedBeaconBlock, blockRoot common.Hash) {
	head, headSlot, err := a.forkchoiceStore.GetHeadNode()
	if err != nil || head.Root != blockRoot || a.beaconChainCfg.SlotsPerEpoch == 0 {
		return
	}
	if head.PayloadStatus != cltypes.PayloadStatusFull {
		return
	}
	optimistic := a.forkchoiceStore.IsNodeOptimistic(head)
	var event *beaconevents.HeadV2Data
	err = a.forkchoiceStore.ViewStateAtBlockRoot(blockRoot, func(headState *state.CachingBeaconState) error {
		event, err = beaconevents.BuildHeadV2Data(a.beaconChainCfg, headState, headSlot, head.Root, block.Block.StateRoot, "full", optimistic)
		return err
	})
	if err != nil || event == nil {
		return
	}
	a.emitters.EmitHeadV2IfCurrent(event, func() bool {
		currentHead, currentSlot, err := a.forkchoiceStore.GetHeadNode()
		if err != nil || currentHead != head || currentSlot != headSlot ||
			a.forkchoiceStore.IsNodeOptimistic(currentHead) != optimistic {
			return false
		}
		return true
	})
}

// unversionedEnvelopeVersion returns the fork of the payload slot of an envelope request without an
// Eth-Consensus-Version header, or of the current slot if the request does not contain it.
func (a *ApiHandler) unversionedEnvelopeVersion(contentType string, body []byte) clparams.StateVersion {
	slot, ok := envelopePayloadSlot(contentType, body)
	if !ok {
		slot = a.ethClock.GetCurrentSlot()
	}
	return max(clparams.GloasVersion, a.beaconChainCfg.GetCurrentStateVersion(slot/a.beaconChainCfg.SlotsPerEpoch))
}

// envelopePayloadSlot reads message.payload.slot_number of a signed envelope without decoding it,
// because the decoder needs the fork to be known first.
func envelopePayloadSlot(contentType string, body []byte) (uint64, bool) {
	if contentType != "application/octet-stream" {
		var envelope struct {
			Message struct {
				Payload struct {
					SlotNumber *uint64 `json:"slot_number,string"`
				} `json:"payload"`
			} `json:"message"`
		}
		if json.Unmarshal(body, &envelope) != nil || envelope.Message.Payload.SlotNumber == nil {
			return 0, false
		}
		return *envelope.Message.Payload.SlotNumber, true
	}
	// slot_number is the last fixed field of the Gloas payload, after the block access list offset
	const slotOffsetInPayload = 532
	if len(body) < 4 {
		return 0, false
	}
	message := uint64(binary.LittleEndian.Uint32(body))
	if message+4 > uint64(len(body)) {
		return 0, false
	}
	slotAt := message + uint64(binary.LittleEndian.Uint32(body[message:])) + slotOffsetInPayload
	if slotAt+8 > uint64(len(body)) {
		return 0, false
	}
	return binary.LittleEndian.Uint64(body[slotAt:]), true
}

func (a *ApiHandler) decodeExecutionPayloadEnvelopeRequest(contentType string, body []byte, blobDataIncluded bool, version clparams.StateVersion) (*cltypes.SignedExecutionPayloadEnvelope, *cltypes.SignedExecutionPayloadEnvelopeContents, error) {
	signedEnvelope := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelopeWithVersion(a.beaconChainCfg, version)}
	var contents *cltypes.SignedExecutionPayloadEnvelopeContents
	if blobDataIncluded {
		contents = newSignedExecutionPayloadEnvelopeContentsForDecoding(a.beaconChainCfg, a.ethClock.GetCurrentSlot(), version)
	}
	switch contentType {
	case "application/json":
		target := any(signedEnvelope)
		if contents != nil {
			target = contents
		}
		if err := json.Unmarshal(body, target); err != nil {
			return nil, nil, err
		}
	case "application/octet-stream":
		if contents != nil {
			if err := contents.DecodeSSZStrict(body, int(version)); err != nil {
				return nil, nil, err
			}
		} else if err := signedEnvelope.DecodeSSZStrict(body, int(version)); err != nil {
			return nil, nil, err
		}
	default:
		return nil, nil, fmt.Errorf("unsupported content type: %s", contentType)
	}
	if contents != nil {
		signedEnvelope = contents.SignedExecutionPayloadEnvelope
	}
	return signedEnvelope, contents, nil
}

func newSignedExecutionPayloadEnvelopeContentsForDecoding(cfg *clparams.BeaconChainConfig, currentSlot uint64, version clparams.StateVersion) *cltypes.SignedExecutionPayloadEnvelopeContents {
	contents := cltypes.NewSignedExecutionPayloadEnvelopeContents(cfg, currentSlot)
	contents.SignedExecutionPayloadEnvelope.Message = cltypes.NewExecutionPayloadEnvelopeWithVersion(cfg, version)
	maxBlobs := int(min(cfg.MaxBlobsPerBlockUpperBound(), uint64(cltypes.MaxBlobsCommittmentsPerBlock)))
	contents.KZGProofs = solid.NewStaticListSSZ[*cltypes.KZGProof](maxBlobs*int(cfg.NumberOfColumns), cltypes.BYTES_KZG_PROOF)
	contents.Blobs = solid.NewStaticListSSZ[*cltypes.Blob](maxBlobs, int(cltypes.BYTES_PER_BLOB))
	return contents
}

func (a *ApiHandler) pendingLocalExecutionPayloadEnvelopeContents(signedEnvelope *cltypes.SignedExecutionPayloadEnvelope) (*cltypes.SignedExecutionPayloadEnvelopeContents, error) {
	if signedEnvelope == nil || signedEnvelope.Message == nil || signedEnvelope.Message.Payload == nil || a.pendingBuilderPayloads == nil {
		return nil, nil
	}
	block, ok := a.forkchoiceStore.GetBlock(signedEnvelope.Message.BeaconBlockRoot)
	if !ok || block == nil || block.Block == nil || block.Block.Body == nil {
		return nil, nil
	}
	bid := block.Block.Body.GetSignedExecutionPayloadBid()
	if bid == nil || bid.Message == nil || bid.Message.BuilderIndex == clparams.BuilderIndexSelfBuild {
		return nil, nil
	}
	cached, ok := a.pendingBuilderPayloads.Get(a.ethClock.GetCurrentSlot(), bid.Message)
	if !ok || cached == nil || len(cached.BlobBundles) == 0 {
		return nil, nil
	}
	if signedEnvelope.Message.BuilderIndex != bid.Message.BuilderIndex ||
		signedEnvelope.Message.Payload.BlockHash != bid.Message.BlockHash {
		return nil, errors.New("signed execution payload envelope does not match the selected local bid")
	}
	if err := validateLocalExecutionPayloadBid(block.Block.Slot, bid.Message, cached); err != nil {
		return nil, err
	}
	bundles := make(map[common.Bytes48]BlobBundle, len(cached.BlobBundles))
	for _, bundle := range cached.BlobBundles {
		bundles[bundle.Commitment] = bundle
	}
	contents := newSignedExecutionPayloadEnvelopeContentsForDecoding(a.beaconChainCfg, block.Block.Slot, block.Version())
	contents.SignedExecutionPayloadEnvelope = signedEnvelope
	commitments := &bid.Message.BlobKzgCommitments
	for i := 0; i < commitments.Len(); i++ {
		commitment := commitments.Get(i)
		if commitment == nil {
			return nil, fmt.Errorf("selected local bid commitment %d is nil", i)
		}
		bundle, ok := bundles[common.Bytes48(*commitment)]
		if !ok || bundle.Blob == nil || len(bundle.KzgProofs) != int(a.beaconChainCfg.NumberOfColumns) {
			return nil, fmt.Errorf("selected local bid blob data %d is unavailable", i)
		}
		contents.Blobs.Append(bundle.Blob)
		for j := range bundle.KzgProofs {
			proof := cltypes.KZGProof(bundle.KzgProofs[j])
			contents.KZGProofs.Append(&proof)
		}
	}
	return contents, nil
}

type envelopeColumnWork struct {
	slot        uint64
	blockRoot   common.Hash
	commitments *solid.ListSSZ[*cltypes.KZGCommitment]
	bundles     map[common.Bytes48]BlobBundle
}

func (a *ApiHandler) validateExecutionPayloadEnvelopeContents(ctx context.Context, contents *cltypes.SignedExecutionPayloadEnvelopeContents) (*envelopeColumnWork, error) {
	if contents == nil || contents.SignedExecutionPayloadEnvelope == nil {
		return nil, errors.New("execution payload envelope contents has nil envelope")
	}
	if err := contents.SignedExecutionPayloadEnvelope.ValidateForPersistence(a.beaconChainCfg); err != nil {
		return nil, err
	}
	if err := a.forkchoiceStore.ValidateExecutionPayloadEnvelope(ctx, contents.SignedExecutionPayloadEnvelope); err != nil {
		return nil, err
	}
	envelope := contents.SignedExecutionPayloadEnvelope.Message
	block, ok := a.forkchoiceStore.GetBlock(envelope.BeaconBlockRoot)
	if !ok || block == nil || block.Block == nil || block.Block.Body == nil {
		return nil, errors.New("execution payload envelope references an unknown block")
	}
	bid := block.Block.Body.GetSignedExecutionPayloadBid()
	if bid == nil || bid.Message == nil {
		return nil, errors.New("execution payload envelope block has no bid")
	}
	commitments := &bid.Message.BlobKzgCommitments
	if contents.Blobs == nil || contents.KZGProofs == nil || contents.Blobs.Len() != commitments.Len() ||
		contents.KZGProofs.Len() != commitments.Len()*int(a.beaconChainCfg.NumberOfColumns) {
		return nil, errors.New("execution payload envelope blob, proof, and commitment counts do not match")
	}
	bundles, err := a.blobBundlesFor(commitments, contents.Blobs, contents.KZGProofs, int(a.beaconChainCfg.NumberOfColumns), true)
	if err != nil {
		return nil, err
	}
	return &envelopeColumnWork{slot: block.Block.Slot, blockRoot: envelope.BeaconBlockRoot, commitments: commitments, bundles: bundles}, nil
}

var (
	errExecutionPayloadEnvelopeIntegration      = errors.New("execution payload envelope integration failed")
	errExecutionPayloadColumnPublish            = errors.New("execution payload data columns were not published")
	errExecutionPayloadEnvelopeContentsRequired = errors.New("blob data is required to repair the columns of this execution payload envelope")
	errExecutionPayloadInvalidated              = errors.New("execution payload was marked invalid")
)

func (a *ApiHandler) publishAndStoreExecutionPayloadEnvelopeColumns(storeCtx, publishCtx context.Context, work *envelopeColumnWork, forkDigest common.Bytes4) error {
	if work.commitments.Len() == 0 {
		return nil
	}
	cellsAndProofs, _, err := collectPublishedPayloadData(work.commitments, false, func(commitment common.Bytes48) (BlobBundle, bool) {
		bundle, ok := work.bundles[commitment]
		return bundle, ok
	})
	if err != nil {
		return err
	}
	columns, err := peerdasutils.GetDataColumnSidecarsGloas(a.beaconChainCfg, work.slot, work.blockRoot, cellsAndProofs)
	if err != nil {
		return err
	}
	var publishErr error
	if a.sentinel != nil {
		publishErr = a.publishEnvelopeColumns(publishCtx, forkDigest, work.slot, work.blockRoot, columns)
	}
	if len(columns) != 0 && a.columnStorage == nil {
		return errors.Join(publishErr, fmt.Errorf("%w: data column storage unavailable", errExecutionPayloadEnvelopeIntegration))
	}
	if err := a.writeColumnSidecarsBatched(storeCtx, work.slot, work.blockRoot, columns); err != nil {
		return errors.Join(publishErr, fmt.Errorf("%w: %w", errExecutionPayloadEnvelopeIntegration, err))
	}
	for _, bundle := range work.bundles {
		a.blobBundles.Add(bundle.Commitment, bundle)
	}
	return publishErr
}

func (a *ApiHandler) publishEnvelopeColumns(ctx context.Context, forkDigest common.Bytes4, slot uint64, blockRoot common.Hash, columns []*cltypes.DataColumnSidecar) error {
	var failed []uint64
	var firstErr error
	for _, column := range columns {
		encoded, err := column.EncodeSSZ(nil)
		if err == nil {
			err = a.gossipManager.PublishToForkDigest(ctx, forkDigest, gossip.TopicNameDataColumnSidecar(das.ComputeSubnetForDataColumnSidecar(column.Index)), encoded)
		}
		if err != nil {
			failed = append(failed, column.Index)
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	if len(failed) == 0 {
		return nil
	}
	a.logger.Warn("failed to publish execution payload data columns", "slot", slot, "blockRoot", blockRoot, "columns", failed, "err", firstErr)
	return fmt.Errorf("%w: %v: %w", errExecutionPayloadColumnPublish, failed, firstErr)
}

func (a *ApiHandler) envelopeCustodyAvailable(block *cltypes.SignedBeaconBlock, root common.Hash) bool {
	if block == nil || block.Block == nil || block.Block.Body == nil {
		return false
	}
	if columns := block.GetBlobKzgCommitments(); columns == nil || columns.Len() == 0 {
		return true
	}
	if a.peerDas == nil {
		return false
	}
	available, err := a.peerDas.IsDataAvailable(block.Block.Slot, root)
	return err == nil && available
}

func (a *ApiHandler) processExecutionPayloadEnvelope(ctx context.Context, signedEnvelope *cltypes.SignedExecutionPayloadEnvelope, receivedAt time.Time, consensus bool) error {
	finishBlockWork := a.payloadPreparationGate.beginBlockWork()
	defer finishBlockWork()
	if consensus {
		return a.forkchoiceStore.ImportConsensusEnvelope(ctx, signedEnvelope, receivedAt)
	}
	if store, ok := a.forkchoiceStore.(interface {
		OnExecutionPayloadAt(context.Context, *cltypes.SignedExecutionPayloadEnvelope, bool, bool, time.Time) error
	}); ok {
		return store.OnExecutionPayloadAt(ctx, signedEnvelope, true, true, receivedAt)
	}
	return a.forkchoiceStore.OnExecutionPayload(ctx, signedEnvelope, true, true)
}

// ---- Execution Payload Bid ----

// PostEthV1BeaconExecutionPayloadBid publishes a SignedExecutionPayloadBid.
// POST /eth/v1/beacon/execution_payload_bid
// [New in Gloas:EIP7732]
func (a *ApiHandler) PostEthV1BeaconExecutionPayloadBid(w http.ResponseWriter, r *http.Request) {
	a.postEthV1BeaconExecutionPayloadBid(w, r, true)
}

func (a *ApiHandler) postEthV1BeaconExecutionPayloadBidLegacy(w http.ResponseWriter, r *http.Request) {
	a.postEthV1BeaconExecutionPayloadBid(w, r, false)
}

func (a *ApiHandler) postEthV1BeaconExecutionPayloadBid(w http.ResponseWriter, r *http.Request, canonical bool) {
	header := r.Header.Get("Eth-Consensus-Version")
	version := clparams.GloasVersion
	if header != "" || canonical {
		var err error
		version, err = gloasOrLaterVersionHeader(r)
		if err != nil {
			beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
			return
		}
	}
	req := new(cltypes.SignedExecutionPayloadBid)
	contentType, err := requestContentType(r)
	if err != nil {
		beaconhttp.NewEndpointError(http.StatusUnsupportedMediaType, err).WriteTo(w)
		return
	}
	switch contentType {
	case "application/json":
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxEpbsJSONSize))
		if err := decoder.Decode(req); err != nil {
			beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
			return
		}
		if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
			beaconhttp.NewEndpointError(http.StatusBadRequest, errors.New("request body contains trailing data")).WriteTo(w)
			return
		}
	case "application/octet-stream":
		octets, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxSignedExecutionPayloadBidSSZSize()))
		if err != nil {
			beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
			return
		}
		if err := req.DecodeSSZStrict(octets, int(version)); err != nil {
			beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
			return
		}
	default:
		beaconhttp.NewEndpointError(http.StatusUnsupportedMediaType,
			fmt.Errorf("unsupported content type: %s", r.Header.Get("Content-Type"))).WriteTo(w)
		return
	}
	if req.Message == nil {
		beaconhttp.NewEndpointError(http.StatusBadRequest, errors.New("missing message in signed execution payload bid")).WriteTo(w)
		return
	}
	bidEpoch := req.Message.Slot / a.beaconChainCfg.SlotsPerEpoch
	bidVersion := a.beaconChainCfg.GetCurrentStateVersion(bidEpoch)
	if bidVersion < clparams.GloasVersion {
		beaconhttp.NewEndpointError(http.StatusBadRequest, errors.New("execution payload bids are not available before Gloas")).WriteTo(w)
		return
	}
	if header != "" && version != bidVersion {
		beaconhttp.NewEndpointError(http.StatusBadRequest, fmt.Errorf("Eth-Consensus-Version %s does not match the fork %s of the bid slot", header, bidVersion)).WriteTo(w)
		return
	}

	// Validate via the bid service (checks signature, slot timing, proposer preferences, etc.)
	if a.executionPayloadBidService != nil {
		if err := a.executionPayloadBidService.ProcessMessage(r.Context(), nil, req); err != nil {
			beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
			return
		}
	}

	// Broadcast to gossip
	if a.sentinel != nil {
		encodedSSZ, err := req.EncodeSSZ(nil)
		if err != nil {
			beaconhttp.NewEndpointError(http.StatusInternalServerError, err).WriteTo(w)
			return
		}
		forkDigest, err := a.ethClock.ComputeForkDigest(bidEpoch)
		if err == nil {
			err = a.gossipManager.PublishToForkDigest(r.Context(), forkDigest, gossip.TopicNameExecutionPayloadBid, encodedSSZ)
		}
		if err != nil {
			a.logger.Debug("[Beacon REST] failed to publish execution payload bid to gossip", "err", err)
		}
	}
	w.WriteHeader(http.StatusOK)
}

// GetEthV1ValidatorExecutionPayloadBid produces an unsigned bid for a registered builder.
// GET /eth/v1/validator/execution_payload_bids/{slot}/{builder_index}
// [New in Gloas:EIP7732]
func (a *ApiHandler) GetEthV1ValidatorExecutionPayloadBid(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	slotStr, err := beaconhttp.StringFromRequest(r, "slot")
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}
	slot, err := strconv.ParseUint(slotStr, 10, 64)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest,
			fmt.Errorf("invalid slot: %w", err))
	}
	builderIndexStr, err := beaconhttp.StringFromRequest(r, "builder_index")
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}
	builderIndex, err := strconv.ParseUint(builderIndexStr, 10, 64)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest,
			fmt.Errorf("invalid builder_index: %w", err))
	}

	if a.beaconChainCfg.SlotsPerEpoch == 0 {
		return nil, beaconhttp.NewEndpointError(http.StatusServiceUnavailable, errors.New("slots per epoch is zero"))
	}
	// Must be GLOAS epoch
	epoch := slot / a.beaconChainCfg.SlotsPerEpoch
	if epoch < a.beaconChainCfg.GloasForkEpoch {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest,
			errors.New("execution payload bids not available before GLOAS fork"))
	}
	currentSlot := a.ethClock.GetCurrentSlot()
	if slot < currentSlot || slot-currentSlot > 1 {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest,
			fmt.Errorf("execution payload bid slot %d is not current or next", slot))
	}
	finishBlockWork := a.payloadPreparationGate.beginBlockWork()
	defer finishBlockWork()
	var (
		baseBlockRoot common.Hash
		baseBlockSlot uint64
		baseState     *state.CachingBeaconState
	)
	if a.syncedData != nil {
		if err := a.viewHeadStateWithIdentity(func(headState *state.CachingBeaconState, root common.Hash, _ uint64) error {
			baseBlockRoot = root
			baseBlockSlot = headState.LatestBlockHeader().Slot
			var copyErr error
			baseState, copyErr = headState.Copy()
			return copyErr
		}); err != nil {
			return nil, beaconhttp.NewEndpointError(http.StatusServiceUnavailable, err)
		}
	}
	if baseState == nil {
		return nil, beaconhttp.NewEndpointError(http.StatusServiceUnavailable, errors.New("head state is unavailable"))
	}
	if err := transition.DefaultMachine.ProcessSlots(baseState, slot); err != nil {
		return nil, err
	}
	builders := baseState.GetBuilders()
	if builders == nil || builderIndex >= uint64(builders.Len()) || builders.Get(int(builderIndex)) == nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest,
			fmt.Errorf("builder index %d is not registered", builderIndex))
	}
	if !state.IsActiveBuilder(baseState, builderIndex) {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest,
			fmt.Errorf("builder index %d is not active", builderIndex))
	}
	if builders.Get(int(builderIndex)).Version != a.beaconChainCfg.PayloadBuilderVersion {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest,
			fmt.Errorf("builder index %d has an unsupported version", builderIndex))
	}
	proposerIndex, err := baseState.GetBeaconProposerIndexForSlot(slot)
	if err != nil {
		return nil, err
	}
	dependentRoot, err := state.GetProposerDependentRoot(baseState, epoch)
	if err != nil {
		return nil, err
	}
	if a.epbsPool == nil {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound,
			fmt.Errorf("proposer preferences are unavailable for slot %d", slot))
	}
	preferences, ok := a.epbsPool.GetPreference(slot, dependentRoot)
	if !ok || preferences == nil || preferences.Message == nil ||
		preferences.Message.ProposalSlot != slot || preferences.Message.DependentRoot != dependentRoot ||
		preferences.Message.ValidatorIndex != proposerIndex {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound,
			fmt.Errorf("proposer preferences are unavailable for slot %d", slot))
	}
	ctx := context.WithValue(r.Context(), gloasBlockProductionOptionsKey{}, &gloasBlockProductionOptions{
		payloadFeeRecipient: &preferences.Message.FeeRecipient,
		deferPayloadCache:   true,
		bidRequest:          true,
	})
	options := gloasBlockOptionsFromContext(ctx)
	beaconBody, executionValue, err := a.produceBeaconBody(
		ctx, baseBlockSlot, baseBlockRoot, baseState, slot, common.Bytes96{}, common.Hash{},
	)
	if err != nil {
		if errors.Is(err, errForkChoiceHeadChanged) {
			return nil, beaconhttp.NewEndpointError(http.StatusNotFound, err)
		}
		return nil, err
	}
	if beaconBody == nil || beaconBody.SignedExecutionPayloadBid == nil || beaconBody.SignedExecutionPayloadBid.Message == nil {
		return nil, errors.New("local execution payload bid is unavailable")
	}
	value, err := executionPayloadValueGwei(executionValue)
	if err != nil {
		return nil, err
	}
	latestSlot := a.ethClock.GetCurrentSlot()
	if slot < latestSlot || slot-latestSlot > 1 {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest,
			fmt.Errorf("execution payload bid slot %d is not current or next", slot))
	}
	bid := beaconBody.SignedExecutionPayloadBid.Message
	// Bind the beacon-root check and execution-parent decision to one head snapshot.
	// Separate reads can pair the same root with different FULL/EMPTY decisions.
	latestHeadNode, _, err := a.forkchoiceStore.GetHeadNode()
	if err != nil {
		return nil, err
	}
	if latestHeadNode.Root != baseBlockRoot {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound,
			errors.New("execution payload bid is unavailable because the head changed"))
	}
	path := gloasPayloadPathPreFork
	if baseState.GetLatestExecutionPayloadBid() != nil && !a.isPreGloasParent(baseState) {
		path = a.gloasPayloadPathForHead(latestHeadNode, slot)
	}
	// Keep production's EMPTY fallback when a FULL envelope is still unreadable.
	payloadSource := a.executionPayloadSourceForGloasPath(baseState, baseBlockRoot, path)
	if bid.ParentBlockHash != payloadSource.head {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound,
			errors.New("execution payload bid is unavailable because the execution parent changed"))
	}
	// Envelope reads can block while the head or PTC decision changes. Current-slot votes
	// can change the next-slot parent path without changing the cached root or FULL status.
	headAfterResolution, _, err := a.forkchoiceStore.GetHeadNode()
	if err != nil {
		return nil, err
	}
	if headAfterResolution != latestHeadNode {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound,
			errors.New("execution payload bid is unavailable because the head changed"))
	}
	if path != gloasPayloadPathPreFork && a.gloasPayloadPathForHead(headAfterResolution, slot) != path {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound,
			errors.New("execution payload bid is unavailable because the execution parent changed"))
	}
	bid.BuilderIndex = builderIndex
	bid.Value = 0
	bid.ExecutionPayment = value
	if options.selfBuildPayload == nil {
		return nil, errors.New("local execution payload is unavailable")
	}
	if err := validateLocalExecutionPayloadBid(slot, bid, options.selfBuildPayload); err != nil {
		return nil, err
	}
	storedBid, ok := a.pendingBuilderPayloads.Add(latestSlot, bid, options.selfBuildPayload)
	if !ok {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound,
			errors.New("pending execution payload bid capacity is unavailable"))
	}
	return newBeaconResponse(storedBid).WithVersion(baseState.Version()), nil
}

func executionPayloadValueGwei(value *big.Int) (uint64, error) {
	if value == nil || value.Sign() <= 0 {
		return 0, nil
	}
	gwei := new(big.Int).Quo(value, big.NewInt(1_000_000_000))
	if !gwei.IsUint64() {
		return 0, errors.New("execution payload value exceeds uint64 gwei")
	}
	return gwei.Uint64(), nil
}

func validateLocalExecutionPayloadBid(slot uint64, bid *cltypes.ExecutionPayloadBid, cached *selfBuildPayload) error {
	if bid == nil || cached == nil || cached.Payload == nil {
		return errors.New("local execution payload bid is incomplete")
	}
	if cached.Payload.SlotNumber != slot || cached.Payload.BlockHash != bid.BlockHash {
		return errors.New("local execution payload does not match its bid")
	}
	requestsRoot, err := cached.ExecutionRequests.HashSSZ()
	if err != nil {
		return err
	}
	if common.Hash(requestsRoot) != bid.ExecutionRequestsRoot {
		return errors.New("local execution requests do not match their bid")
	}
	return nil
}

// ---- Validator Execution Payload Envelope ----

// GetEthV1ValidatorExecutionPayloadEnvelope returns the unsigned ExecutionPayloadEnvelope
// for a given slot and builder index. Used by the validator client to retrieve the
// self-build envelope for signing after block production.
// GET /eth/v1/validator/execution_payload_envelope/{slot}/{builder_index}
// [New in Gloas:EIP7732]
func (a *ApiHandler) GetEthV1ValidatorExecutionPayloadEnvelope(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	slotStr, err := beaconhttp.StringFromRequest(r, "slot")
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}
	slot, err := strconv.ParseUint(slotStr, 10, 64)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest,
			fmt.Errorf("invalid slot: %w", err))
	}
	builderIndexStr, err := beaconhttp.StringFromRequest(r, "builder_index")
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}
	builderIndex, err := strconv.ParseUint(builderIndexStr, 10, 64)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest,
			fmt.Errorf("invalid builder_index: %w", err))
	}

	// Must be GLOAS epoch
	epoch := slot / a.beaconChainCfg.SlotsPerEpoch
	if epoch < a.beaconChainCfg.GloasForkEpoch {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest,
			errors.New("execution payload envelopes not available before GLOAS fork"))
	}

	envelope, ok := a.selfBuildEnvelopeForSlot(slot, func(envelope *cltypes.ExecutionPayloadEnvelope) bool {
		return envelope.BuilderIndex == builderIndex
	})
	if !ok || envelope == nil {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound,
			fmt.Errorf("no execution payload envelope found for slot %d with builder_index %d", slot, builderIndex))
	}

	return newBeaconResponse(envelope).WithVersion(a.beaconChainCfg.GetCurrentStateVersion(epoch)), nil
}

// GetEthV1ValidatorExecutionPayloadEnvelopeBySlot returns the unsigned ExecutionPayloadEnvelope for a slot.
// GET /eth/v1/validator/execution_payload_envelopes/{slot}
// [New in Gloas:EIP7732]
func (a *ApiHandler) GetEthV1ValidatorExecutionPayloadEnvelopeBySlot(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	slotStr, err := beaconhttp.StringFromRequest(r, "slot")
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}
	slot, err := strconv.ParseUint(slotStr, 10, 64)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest,
			fmt.Errorf("invalid slot: %w", err))
	}

	epoch := slot / a.beaconChainCfg.SlotsPerEpoch
	if epoch < a.beaconChainCfg.GloasForkEpoch {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest,
			errors.New("execution payload envelopes not available before GLOAS fork"))
	}

	envelope, ok := a.selfBuildEnvelopeForSlot(slot, nil)
	if !ok || envelope == nil {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound,
			fmt.Errorf("no execution payload envelope found for slot %d", slot))
	}

	return newBeaconResponse(envelope).WithVersion(a.beaconChainCfg.GetCurrentStateVersion(epoch)), nil
}

func (a *ApiHandler) GetEthV1ValidatorExecutionPayloadEnvelopeByBlockRoot(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	slotStr, err := beaconhttp.StringFromRequest(r, "slot")
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}
	slot, err := strconv.ParseUint(slotStr, 10, 64)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, fmt.Errorf("invalid slot: %w", err))
	}
	rootStr, err := beaconhttp.StringFromRequest(r, "beacon_block_root")
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}
	var root common.Hash
	if err := root.UnmarshalText([]byte(rootStr)); err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, fmt.Errorf("invalid beacon_block_root: %w", err))
	}
	if slot != a.ethClock.GetCurrentSlot() {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound, errors.New("execution payload envelope is only retained for the current slot"))
	}
	if slot/a.beaconChainCfg.SlotsPerEpoch < a.beaconChainCfg.GloasForkEpoch {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, errors.New("execution payload envelopes not available before GLOAS fork"))
	}
	headRoot, _, err := a.forkchoiceStore.GetHead(nil)
	if err != nil {
		return nil, err
	}
	if headRoot != root {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound,
			fmt.Errorf("no execution payload envelope found for slot %d and block root %s", slot, root))
	}
	key := selfBuildEnvelopeKey{Slot: slot, BeaconBlockRoot: root}
	envelope, ok := a.selfBuildEnvelopes.Get(key)
	if !ok {
		block, found := a.forkchoiceStore.GetBlock(root)
		if !found || block == nil || block.Block == nil || block.Block.Slot != slot {
			return nil, beaconhttp.NewEndpointError(http.StatusNotFound,
				fmt.Errorf("no execution payload envelope found for slot %d and block root %s", slot, root))
		}
		envelope, err = a.localExecutionPayloadEnvelope(root, block)
		if err != nil {
			return nil, err
		}
		if envelope != nil {
			a.selfBuildEnvelopes.Add(key, envelope)
			ok = true
		}
	}
	if !ok || envelope == nil {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("no execution payload envelope found for slot %d and block root %s", slot, root))
	}
	return newBeaconResponse(envelope).WithVersion(a.beaconChainCfg.GetCurrentStateVersion(slot / a.beaconChainCfg.SlotsPerEpoch)), nil
}

func (a *ApiHandler) localExecutionPayloadEnvelope(root common.Hash, block *cltypes.SignedBeaconBlock) (*cltypes.ExecutionPayloadEnvelope, error) {
	computedRoot, err := block.Block.HashSSZ()
	if err != nil {
		return nil, err
	}
	if common.Hash(computedRoot) != root {
		return nil, errors.New("fork choice block does not match its root")
	}
	bid := block.Block.Body.GetSignedExecutionPayloadBid()
	if bid == nil || bid.Message == nil {
		return nil, nil
	}
	var cached *selfBuildPayload
	var ok bool
	if bid.Message.BuilderIndex == clparams.BuilderIndexSelfBuild {
		cached, ok = a.selfBuildPayloads.Get(bid.Message.BlockHash)
	} else if a.pendingBuilderPayloads != nil {
		cached, ok = a.pendingBuilderPayloads.Get(a.ethClock.GetCurrentSlot(), bid.Message)
	}
	if !ok {
		return nil, nil
	}
	if err := validateLocalExecutionPayloadBid(block.Block.Slot, bid.Message, cached); err != nil {
		return nil, err
	}
	return &cltypes.ExecutionPayloadEnvelope{
		Payload:               cached.Payload,
		ExecutionRequests:     cached.ExecutionRequests,
		BuilderIndex:          bid.Message.BuilderIndex,
		BeaconBlockRoot:       root,
		ParentBeaconBlockRoot: block.Block.ParentRoot,
	}, nil
}

func (a *ApiHandler) selfBuildEnvelopeForSlot(slot uint64, accept func(*cltypes.ExecutionPayloadEnvelope) bool) (*cltypes.ExecutionPayloadEnvelope, bool) {
	keys := a.selfBuildEnvelopes.Keys()
	for _, key := range slices.Backward(keys) {
		if key.Slot != slot {
			continue
		}
		envelope, ok := a.selfBuildEnvelopes.Get(key)
		if ok && envelope != nil && (accept == nil || accept(envelope)) {
			return envelope, true
		}
	}
	return nil, false
}
