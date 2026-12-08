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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"time"

	"github.com/erigontech/erigon/cl/beacon/beaconhttp"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/gossip"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	networkgossip "github.com/erigontech/erigon/cl/phase1/network/gossip"
	"github.com/erigontech/erigon/cl/phase1/network/services"
	"github.com/erigontech/erigon/cl/phase1/network/subnets"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/ssz"
)

// Above the largest request the spec allows, about 17 MB: MAX_COMMITTEES_PER_SLOT * TARGET_AGGREGATORS_PER_COMMITTEE
// aggregates, each with a full Electra aggregation bitlist.
const maxAggregateAndProofsRequestSize = 32 << 20

const (
	attesterSlashingJSONOverhead = 4 << 10
	// Each of the two lists carries decimal uint64 strings with JSON delimiters.
	attesterSlashingJSONBytesPerIndexPair = 2 * 32
)

// Each element budget fits an indented element with the widest field values. Hex bitfields, which grow with the
// chain configuration, are added to it.
const (
	poolJSONOverhead              = 4 << 10
	attestationJSONBytes          = 1 << 10
	singleAttestationJSONBytes    = 1 << 10
	voluntaryExitJSONBytes        = 1 << 10
	proposerSlashingJSONBytes     = 2 << 10
	blsToExecutionChangeJSONBytes = 1 << 10
	aggregateAndProofJSONBytes    = 2 << 10
	syncCommitteeMessageJSONBytes = 1 << 10
	contributionAndProofJSONBytes = 2 << 10
	// The protocol does not bound a batch of BLS-to-execution changes, and the handler validates and gossips
	// every item whatever the pool holds, so this is a DoS bound well above realistic batches.
	maxBLSToExecutionChangesJSONBytes = 16384 * blsToExecutionChangeJSONBytes
)

var errJSONBodyLimitExceedsRange = errors.New("request body limit exceeds supported range")

// jsonBodyLimit returns the byte limit of a JSON body that holds at most maxElements elements of elementBytes
// bytes each. A limit past math.MaxInt64 is rejected because http.MaxBytesReader reads a non-positive limit as
// zero, which would reject every body.
func jsonBodyLimit(overhead, maxElements, elementBytes uint64) (int64, error) {
	if elementBytes == 0 || maxElements > (math.MaxInt64-overhead)/elementBytes {
		return 0, errJSONBodyLimitExceedsRange
	}
	return int64(overhead + maxElements*elementBytes), nil
}

func maxPoolJSONSize(maxElements, elementBytes uint64) (int64, error) {
	return jsonBodyLimit(poolJSONOverhead, maxElements, elementBytes)
}

// checkedMul returns a*b, or errJSONBodyLimitExceedsRange when the product wraps. A wrapped count
// would size the limit from a small number and accept a body the caller meant to bound.
func checkedMul(a, b uint64) (uint64, error) {
	if a != 0 && b > math.MaxUint64/a {
		return 0, errJSONBodyLimitExceedsRange
	}
	return a * b, nil
}

// decodeJSONBody reads body to EOF, so a size limit on body also covers bytes after the JSON value.
func decodeJSONBody(body io.Reader, v any) error {
	data, err := io.ReadAll(body)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, v)
}

// decodeBoundedJSONList is decodeJSONList over a body that is read to EOF, so the size limit
// also covers bytes after the JSON value.
func decodeBoundedJSONList[T any](body io.Reader) ([]*T, error) {
	data, err := io.ReadAll(body)
	if err != nil {
		return nil, err
	}
	list := []*T{}
	if err := json.Unmarshal(data, &list); err != nil {
		return nil, err
	}
	if err := checkNoNullElements(list); err != nil {
		return nil, err
	}
	return list, nil
}

// hexBitlistJSONBytes is the hex length of an SSZ bitlist of up to maxBits bits.
func hexBitlistJSONBytes(maxBits uint64) uint64 {
	return 2 * (maxBits/8 + 1)
}

// A slot has at most one attestation per committee member.
func maxAttestationsPerSlot(cfg *clparams.BeaconChainConfig) uint64 {
	return cfg.MaxCommitteesPerSlot * cfg.MaxValidatorsPerCommittee
}

const blockArrivalPollInterval = 50 * time.Millisecond

// maxFutureSlotLookahead bounds how far beyond the current slot a
// sync-committee message's slot is entertained before its expiry is even
// computed. Far larger than any legitimate lookahead, but still small
// enough that GetSlotTime's own internal genesisTime+SecondsPerSlot*slot
// arithmetic (uint64) cannot overflow for slot values within this bound.
const maxFutureSlotLookahead = 1 << 32

// syncCommitteeMessageExpiry returns the latest wall-clock time a
// sync-committee message for the given slot is still worth publishing: the
// slot's end, plus the protocol's maximum gossip clock disparity allowance.
// Mirrors the exact inclusive boundary the consensus spec's gossip
// validation uses (reject only once now exceeds this instant).
//
// A slot far beyond the current one is always treated as already expired
// rather than handed to GetSlotTime: slot+1 or GetSlotTime's own
// multiplication can otherwise overflow uint64 and alias to an arbitrary,
// not-necessarily-past timestamp instead of erroring.
func syncCommitteeMessageExpiry(clock eth_clock.EthereumClock, cfg *clparams.NetworkConfig, slot uint64) time.Time {
	if slot > clock.GetCurrentSlot()+maxFutureSlotLookahead {
		return time.Unix(0, 0)
	}
	return clock.GetSlotTime(slot + 1).Add(time.Duration(cfg.MaximumGossipClockDisparity))
}

func (a *ApiHandler) GetEthV1BeaconPoolVoluntaryExits(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	return newBeaconResponse(a.operationsPool.VoluntaryExitsPool.Raw()), nil
}

func (a *ApiHandler) GetEthV1BeaconPoolAttesterSlashings(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	return newBeaconResponse(a.operationsPool.AttesterSlashingsPool.Raw()), nil
}

func (a *ApiHandler) GetEthV1BeaconPoolProposerSlashings(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	return newBeaconResponse(a.operationsPool.ProposerSlashingsPool.Raw()), nil
}

func (a *ApiHandler) GetEthV1BeaconPoolBLSExecutionChanges(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	return newBeaconResponse(a.operationsPool.BLSToExecutionChangesPool.Raw()), nil
}

func (a *ApiHandler) GetEthV1BeaconPoolAttestations(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	slot, err := beaconhttp.Uint64FromQueryParams(r, "slot")
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}
	committeeIndex, err := beaconhttp.Uint64FromQueryParams(r, "committee_index")
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}
	atts := a.operationsPool.AttestationsPool.Raw()
	if slot == nil && committeeIndex == nil {
		return newBeaconResponse(atts), nil
	}
	ret := make([]any, 0, len(atts))
	for i := range atts {
		if slot != nil && atts[i].Data.Slot != *slot {
			continue
		}
		cIndex := atts[i].Data.CommitteeIndex
		if committeeIndex != nil && cIndex != *committeeIndex {
			continue
		}
		ret = append(ret, atts[i])
	}

	return newBeaconResponse(ret), nil
}

func (a *ApiHandler) GetEthV2BeaconPoolAttestations(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	slot, err := beaconhttp.Uint64FromQueryParams(r, "slot")
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}
	committeeIndex, err := beaconhttp.Uint64FromQueryParams(r, "committee_index")
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}
	atts := a.operationsPool.AttestationsPool.Raw()
	if slot == nil && committeeIndex == nil {
		return newBeaconResponse(atts), nil
	}
	ret := make([]any, 0, len(atts))
	for i := range atts {
		if slot != nil && atts[i].Data.Slot != *slot {
			continue
		}
		if committeeIndex != nil {
			indices := atts[i].CommitteeBits.GetOnIndices()
			if len(indices) != 1 || uint64(indices[0]) != *committeeIndex {
				continue
			}
		}
		ret = append(ret, atts[i])
	}

	return newBeaconResponse(ret), nil
}

func (a *ApiHandler) PostEthV1BeaconPoolAttestations(w http.ResponseWriter, r *http.Request) {
	maxBodySize, err := maxPoolJSONSize(maxAttestationsPerSlot(a.beaconChainCfg), attestationJSONBytes+hexBitlistJSONBytes(a.beaconChainCfg.MaxValidatorsPerCommittee))
	if err != nil {
		beaconhttp.NewEndpointError(http.StatusInternalServerError, err).WriteTo(w)
		return
	}
	req, err := decodeBoundedJSONList[solid.Attestation](http.MaxBytesReader(w, r.Body, maxBodySize))
	if err != nil {
		beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
		return
	}

	blockDeadline := time.Now().Add(time.Duration(a.beaconChainCfg.SecondsPerSlot) * time.Second)
	failures := []poolingFailure{}
	for i, attestation := range req {
		if a.syncedData.Syncing() {
			beaconhttp.NewEndpointError(http.StatusServiceUnavailable, errors.New("head state not available")).WriteTo(w)
			return
		}
		var (
			slot                      = attestation.Data.Slot
			epoch                     = slot / a.beaconChainCfg.SlotsPerEpoch
			cIndex                    = attestation.Data.CommitteeIndex
			committeeCountPerSlot     = a.syncedData.CommitteeCount(epoch)
			attestationWithGossipData = &services.AttestationForGossip{
				Attestation:      attestation,
				ImmediateProcess: true, // we want to process attestation immediately
			}
		)
		topicForkDigest, err := a.ethClock.ComputeForkDigest(epoch)
		if err != nil {
			beaconhttp.NewEndpointError(http.StatusInternalServerError, err).WriteTo(w)
			return
		}
		attestationWithGossipData.TopicForkDigest = &topicForkDigest
		subnet := subnets.ComputeSubnetForAttestation(committeeCountPerSlot, slot, cIndex, a.beaconChainCfg.SlotsPerEpoch, a.netConfig.AttestationSubnetCount)
		encodedSSZ, err := attestation.EncodeSSZ(nil)
		if err != nil {
			beaconhttp.NewEndpointError(http.StatusInternalServerError, err).WriteTo(w)
			return
		}

		if err := a.processPoolAttestation(r.Context(), blockDeadline, &subnet, attestationWithGossipData, attestation.Data.BeaconBlockRoot); errors.Is(err, services.ErrAttestationAlreadySeen) {
			continue
		} else if err != nil {
			if errors.Is(err, services.ErrIgnore) {
				log.Debug("[Beacon REST] ignored attestation in attestation service", "err", err, "slot", slot, "committeeIndex", cIndex)
			} else {
				log.Warn("[Beacon REST] failed to process attestation in attestation service", "err", err)
			}
			failures = append(failures, poolingFailure{
				Index:   i,
				Message: err.Error(),
			})
			continue
		}
		if err := a.gossipManager.PublishToForkDigest(r.Context(), topicForkDigest, gossip.TopicNameBeaconAttestation(subnet), encodedSSZ); err != nil {
			a.logger.Debug("[Beacon REST] failed to publish attestation to gossip", "err", err)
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

func (a *ApiHandler) PostEthV2BeaconPoolAttestations(w http.ResponseWriter, r *http.Request) {
	log.Debug("[Beacon REST] posting attestations")
	v := r.Header.Get("Eth-Consensus-Version")
	if v == "" {
		beaconhttp.NewEndpointError(http.StatusBadRequest, errors.New("missing version header")).WriteTo(w)
		return
	}
	clVersion, err := clparams.StringToClVersion(v)
	if err != nil {
		beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
		return
	}

	if clVersion < clparams.ElectraVersion {
		a.PostEthV1BeaconPoolAttestations(w, r)
		return
	}

	maxBodySize, err := maxPoolJSONSize(maxAttestationsPerSlot(a.beaconChainCfg), singleAttestationJSONBytes)
	if err != nil {
		beaconhttp.NewEndpointError(http.StatusInternalServerError, err).WriteTo(w)
		return
	}
	req, err := decodeBoundedJSONList[solid.SingleAttestation](http.MaxBytesReader(w, r.Body, maxBodySize))
	if err != nil {
		beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
		return
	}
	blockDeadline := time.Now().Add(time.Duration(a.beaconChainCfg.SecondsPerSlot) * time.Second)
	failures := []poolingFailure{}
	for i, attestation := range req {
		if a.syncedData.Syncing() {
			beaconhttp.NewEndpointError(http.StatusServiceUnavailable, errors.New("head state not available")).WriteTo(w)
			return
		}
		if attestation.Data == nil {
			failures = append(failures, poolingFailure{Index: i, Message: "attestation is missing data"})
			continue
		}
		var (
			slot                      = attestation.AttestationData().Slot
			epoch                     = slot / a.beaconChainCfg.SlotsPerEpoch
			cIndex                    = attestation.CommitteeIndex
			committeeCountPerSlot     = a.syncedData.CommitteeCount(epoch)
			attestationWithGossipData = &services.AttestationForGossip{
				SingleAttestation: attestation,
				ImmediateProcess:  true, // we want to process attestation immediately
			}
		)
		topicForkDigest, err := a.ethClock.ComputeForkDigest(epoch)
		if err != nil {
			beaconhttp.NewEndpointError(http.StatusInternalServerError, err).WriteTo(w)
			return
		}
		attestationWithGossipData.TopicForkDigest = &topicForkDigest
		subnet := subnets.ComputeSubnetForAttestation(committeeCountPerSlot, slot, cIndex, a.beaconChainCfg.SlotsPerEpoch, a.netConfig.AttestationSubnetCount)
		encodedSSZ, err := attestation.EncodeSSZ(nil)
		if err != nil {
			beaconhttp.NewEndpointError(http.StatusInternalServerError, err).WriteTo(w)
			return
		}

		if err := a.processPoolAttestation(r.Context(), blockDeadline, &subnet, attestationWithGossipData, attestation.AttestationData().BeaconBlockRoot); errors.Is(err, services.ErrAttestationAlreadySeen) {
			continue
		} else if err != nil {
			if errors.Is(err, services.ErrIgnore) {
				log.Debug("[Beacon REST] ignored attestation in attestation service", "err", err, "slot", slot, "committeeIndex", cIndex)
			} else {
				log.Warn("[Beacon REST] failed to process attestation in attestation service", "err", err)
			}
			failures = append(failures, poolingFailure{
				Index:   i,
				Message: err.Error(),
			})
			continue
		}
		if err := a.gossipManager.PublishToForkDigest(r.Context(), topicForkDigest, gossip.TopicNameBeaconAttestation(subnet), encodedSSZ); err != nil {
			a.logger.Debug("[Beacon REST] failed to publish attestation to gossip", "err", err)
			failures = append(failures, poolingFailure{
				Index:   i,
				Message: err.Error(),
			})
			continue
		}
		log.Debug("[Beacon REST] published attestation to gossip", "slot", slot, "committeeIndex", cIndex)
	}
	if len(failures) > 0 {
		a.writePoolingFailures(w, failures)
		return
	}
	w.WriteHeader(http.StatusOK)
}

// processPoolAttestation processes a submitted attestation. A validator client may attest before the node imports the
// block it votes for, e.g. while blob data is still awaited, so it waits for that block until the deadline and retries.
func (a *ApiHandler) processPoolAttestation(ctx context.Context, blockDeadline time.Time, subnet *uint64, att *services.AttestationForGossip, blockRoot common.Hash) error {
	err := a.attestationService.ProcessMessage(ctx, subnet, att)
	if !errors.Is(err, services.ErrBlockNotSeen) || !a.awaitBlock(ctx, blockDeadline, blockRoot) {
		return err
	}
	return a.attestationService.ProcessMessage(ctx, subnet, att)
}

func (a *ApiHandler) awaitBlock(ctx context.Context, deadline time.Time, blockRoot common.Hash) bool {
	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	ticker := time.NewTicker(blockArrivalPollInterval)
	defer ticker.Stop()
	for {
		if _, ok := a.forkchoiceStore.GetHeader(blockRoot); ok {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-ticker.C:
		}
	}
}

func (a *ApiHandler) PostEthV1BeaconPoolVoluntaryExits(w http.ResponseWriter, r *http.Request) {
	req := cltypes.SignedVoluntaryExit{}
	maxBodySize, err := maxPoolJSONSize(1, voluntaryExitJSONBytes)
	if err != nil {
		beaconhttp.NewEndpointError(http.StatusInternalServerError, err).WriteTo(w)
		return
	}
	if err := decodeJSONBody(http.MaxBytesReader(w, r.Body, maxBodySize), &req); err != nil {
		beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
		return
	}

	encodedSSZ, err := req.EncodeSSZ(nil)
	if err != nil {
		beaconhttp.NewEndpointError(http.StatusInternalServerError, err).WriteTo(w)
		return
	}

	err = a.voluntaryExitService.ProcessMessage(r.Context(), nil, &services.SignedVoluntaryExitForGossip{
		SignedVoluntaryExit:   &req,
		ImmediateVerification: true,
	})
	if errors.Is(err, services.ErrIgnore) {
		// The request itself was not verified, so only an exit already verified into the pool may be gossiped.
		pooled, ok := a.operationsPool.VoluntaryExitsPool.Get(req.VoluntaryExit.ValidatorIndex)
		if !ok {
			w.WriteHeader(http.StatusOK)
			return
		}
		if encodedSSZ, err = pooled.EncodeSSZ(nil); err != nil {
			beaconhttp.NewEndpointError(http.StatusInternalServerError, err).WriteTo(w)
			return
		}
	} else if err != nil {
		beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
		return
	}
	if err := a.gossipManager.Publish(r.Context(), gossip.TopicNameVoluntaryExit, encodedSSZ); err != nil {
		a.logger.Debug("[Beacon REST] failed to publish voluntary exit to gossip", "err", err)
	}
	// Only write 200
	w.WriteHeader(http.StatusOK)
}

func (a *ApiHandler) PostEthV1BeaconPoolAttesterSlashings(w http.ResponseWriter, r *http.Request) {
	clVersion := a.beaconChainCfg.GetCurrentStateVersion(a.ethClock.GetCurrentEpoch())
	req, err := a.readAttesterSlashing(w, r, clVersion)
	if err != nil {
		err.WriteTo(w)
		return
	}
	a.submitAttesterSlashing(w, r, req)
}

func (a *ApiHandler) PostEthV2BeaconPoolAttesterSlashings(w http.ResponseWriter, r *http.Request) {
	version, err := clparams.StringToClVersion(r.Header.Get("Eth-Consensus-Version"))
	if err != nil {
		beaconhttp.NewEndpointError(http.StatusBadRequest, fmt.Errorf("invalid Eth-Consensus-Version header: %w", err)).WriteTo(w)
		return
	}
	req, endpointErr := a.readAttesterSlashing(w, r, version)
	if endpointErr != nil {
		endpointErr.WriteTo(w)
		return
	}
	a.submitAttesterSlashing(w, r, req)
}

func (a *ApiHandler) readAttesterSlashing(w http.ResponseWriter, r *http.Request, version clparams.StateVersion) (*cltypes.AttesterSlashing, *beaconhttp.EndpointError) {
	maxIndices := state.MaxIndexedAttestationIndices(a.beaconChainCfg, version)
	if maxIndices > uint64(math.MaxInt) {
		return nil, beaconhttp.NewEndpointError(http.StatusInternalServerError, errors.New("attester slashing limits exceed supported range"))
	}
	maxBodySize, err := jsonBodyLimit(attesterSlashingJSONOverhead, maxIndices, attesterSlashingJSONBytesPerIndexPair)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusInternalServerError, err)
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodySize))
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}
	req := cltypes.NewAttesterSlashing(version)
	req.Attestation_1.AttestingIndices.SetCap(int(maxIndices))
	req.Attestation_2.AttestingIndices.SetCap(int(maxIndices))
	if err := json.Unmarshal(body, req); err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}
	return req, nil
}

func (a *ApiHandler) submitAttesterSlashing(w http.ResponseWriter, r *http.Request, req *cltypes.AttesterSlashing) {
	if err := a.forkchoiceStore.OnAttesterSlashing(req, false); errors.Is(err, forkchoice.ErrIgnore) {
		pooled, ok := a.operationsPool.AttesterSlashingsPool.Get(pool.ComputeKeyForAttesterSlashing(req))
		if !ok {
			w.WriteHeader(http.StatusOK)
			return
		}
		req = pooled
	} else if err != nil {
		beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
		return
	}
	// Broadcast to gossip
	if a.sentinel != nil {
		encodedSSZ, err := req.EncodeSSZ(nil)
		if err != nil {
			beaconhttp.NewEndpointError(http.StatusInternalServerError, err).WriteTo(w)
			return
		}
		if err := a.gossipManager.Publish(r.Context(), gossip.TopicNameAttesterSlashing, encodedSSZ); err != nil {
			a.logger.Debug("[Beacon REST] failed to publish attester slashing to gossip", "err", err)
		}
	}
	// Only write 200
	w.WriteHeader(http.StatusOK)
}

func (a *ApiHandler) PostEthV1BeaconPoolProposerSlashings(w http.ResponseWriter, r *http.Request) {
	req := cltypes.ProposerSlashing{}
	maxBodySize, err := maxPoolJSONSize(1, proposerSlashingJSONBytes)
	if err != nil {
		beaconhttp.NewEndpointError(http.StatusInternalServerError, err).WriteTo(w)
		return
	}
	if err := decodeJSONBody(http.MaxBytesReader(w, r.Body, maxBodySize), &req); err != nil {
		beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
		return
	}
	err = a.proposerSlashingService.ProcessMessage(r.Context(), nil, &req)
	if errors.Is(err, services.ErrIgnore) {
		w.WriteHeader(http.StatusOK)
		return
	}
	if err != nil {
		beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
		return
	}
	// Broadcast to gossip
	if a.sentinel != nil {
		encodedSSZ, err := req.EncodeSSZ(nil)
		if err != nil {
			beaconhttp.NewEndpointError(http.StatusInternalServerError, err).WriteTo(w)
			return
		}
		if err := a.gossipManager.Publish(r.Context(), gossip.TopicNameProposerSlashing, encodedSSZ); err != nil {
			a.logger.Debug("[Beacon REST] failed to publish proposer slashing to gossip", "err", err)
		}
	}
	// Only write 200
	w.WriteHeader(http.StatusOK)
}

type poolingFailure struct {
	Index   int    `json:"index"`
	Message string `json:"message"`
}

type poolingError struct {
	Code     int              `json:"code"`
	Message  string           `json:"message"`
	Failures []poolingFailure `json:"failures,omitempty"`
}

// writePoolingFailures reports partial failures as 400 with the failure list.
// logger is nil on handlers built by struct literal, which the package tests do.
func (a *ApiHandler) writePoolingFailures(w http.ResponseWriter, failures []poolingFailure) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusBadRequest)
	if err := json.NewEncoder(w).Encode(poolingError{Code: http.StatusBadRequest, Message: "some failures", Failures: failures}); err != nil && a.logger != nil {
		a.logger.Debug("[Beacon REST] failed to encode pooling error", "err", err)
	}
}

func (a *ApiHandler) PostEthV1BeaconPoolBlsToExecutionChanges(w http.ResponseWriter, r *http.Request) {
	maxBodySize := int64(poolJSONOverhead + maxBLSToExecutionChangesJSONBytes)
	req, err := decodeBoundedJSONList[cltypes.SignedBLSToExecutionChange](http.MaxBytesReader(w, r.Body, maxBodySize))
	if err != nil {
		beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
		return
	}
	failures := []poolingFailure{}
	ctx := r.Context()
	for idx, change := range req {
		if ctx.Err() != nil {
			return
		}

		err := a.blsToExecutionChangeService.ProcessMessage(ctx, nil, &services.SignedBLSToExecutionChangeForGossip{
			SignedBLSToExecutionChange: change,
			ImmediateVerification:      true,
		})
		if errors.Is(err, services.ErrIgnore) {
			// Gossip only a change the pool holds; a verified change that was not stored stays unpublished.
			pooled, ok := a.operationsPool.BLSToExecutionChangesPool.Get(change.Signature)
			if !ok {
				continue
			}
			change = pooled
		} else if err != nil {
			failures = append(failures, poolingFailure{Index: idx, Message: err.Error()})
			continue
		}

		encodedSSZ, err := change.EncodeSSZ(nil)
		if err != nil {
			beaconhttp.NewEndpointError(http.StatusInternalServerError, err).WriteTo(w)
			return
		}
		if err := a.gossipManager.Publish(ctx, gossip.TopicNameBlsToExecutionChange, encodedSSZ); err != nil {
			a.logger.Debug("[Beacon REST] failed to publish bls-to-execution-change to gossip", "err", err)
		}
	}

	if len(failures) > 0 {
		a.writePoolingFailures(w, failures)
		return
	}
	// Only write 200
	w.WriteHeader(http.StatusOK)
}

func (a *ApiHandler) decodeSignedAggregatesAndProofs(w http.ResponseWriter, r *http.Request) ([]*cltypes.SignedAggregateAndProof, error) {
	contentType, err := requestContentType(r)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusUnsupportedMediaType, err)
	}
	if contentType != "application/octet-stream" {
		maxAggregates, err := checkedMul(a.beaconChainCfg.MaxCommitteesPerSlot, a.beaconChainCfg.TargetAggregatorsPerCommittee)
		if err != nil {
			return nil, beaconhttp.NewEndpointError(http.StatusInternalServerError, err)
		}
		maxBodySize, err := maxPoolJSONSize(maxAggregates, aggregateAndProofJSONBytes+hexBitlistJSONBytes(maxAttestationsPerSlot(a.beaconChainCfg)))
		if err != nil {
			return nil, beaconhttp.NewEndpointError(http.StatusInternalServerError, err)
		}
		req, err := decodeBoundedJSONList[cltypes.SignedAggregateAndProof](http.MaxBytesReader(w, r.Body, maxBodySize))
		if err != nil {
			return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
		}
		return req, nil
	}
	version, err := clparams.StringToClVersion(r.Header.Get("Eth-Consensus-Version"))
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, fmt.Errorf("invalid Eth-Consensus-Version header: %w", err))
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxAggregateAndProofsRequestSize))
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}
	limit := a.beaconChainCfg.MaxCommitteesPerSlot * a.beaconChainCfg.TargetAggregatorsPerCommittee
	req, err := ssz.DecodeDynamicListStrict[*cltypes.SignedAggregateAndProof](body, 0, uint32(len(body)), limit, int(version))
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}
	return req, nil
}

func (a *ApiHandler) PostEthV1ValidatorAggregatesAndProof(w http.ResponseWriter, r *http.Request) {
	req, err := a.decodeSignedAggregatesAndProofs(w, r)
	if err != nil {
		beaconhttp.WrapEndpointError(err).WriteTo(w)
		return
	}

	failures := []poolingFailure{}
	for idx, v := range req {
		if v.Message == nil || v.Message.Aggregate == nil || v.Message.Aggregate.Data == nil || v.Message.Aggregate.AggregationBits == nil {
			failures = append(failures, poolingFailure{Index: idx, Message: "invalid aggregate and proof"})
			continue
		}
		epoch := v.Message.Aggregate.Data.Slot / a.beaconChainCfg.SlotsPerEpoch
		version := a.beaconChainCfg.GetCurrentStateVersion(epoch)
		if version >= clparams.ElectraVersion && v.Message.Aggregate.CommitteeBits == nil {
			failures = append(failures, poolingFailure{Index: idx, Message: "invalid aggregate and proof: missing committee bits"})
			continue
		}
		v.SetVersion(version)
		if err := v.Message.Aggregate.ValidateForConfig(a.beaconChainCfg, version); err != nil {
			failures = append(failures, poolingFailure{Index: idx, Message: err.Error()})
			continue
		}
		topicForkDigest, err := a.ethClock.ComputeForkDigest(epoch)
		if err != nil {
			beaconhttp.NewEndpointError(http.StatusInternalServerError, err).WriteTo(w)
			return
		}
		encodedSSZ, err := v.EncodeSSZ(nil)
		if err != nil {
			beaconhttp.NewEndpointError(http.StatusInternalServerError, err).WriteTo(w)
			log.Warn("[Beacon REST] failed to encode aggregate and proof", "err", err)
			return
		}

		err = a.aggregateAndProofsService.ProcessMessage(r.Context(), nil, &services.SignedAggregateAndProofForGossip{
			SignedAggregateAndProof: v,
			ImmediateProcess:        true, // we want to process aggregate and proof immediately
			TopicForkDigest:         &topicForkDigest,
		})
		switch {
		case errors.Is(err, services.ErrAggregatorAlreadySeen):
			// The service validated this exact aggregate earlier; its publication may have failed.
		case errors.Is(err, services.ErrAggregatorAlreadyKnown):
			log.Debug("[Beacon REST] aggregate ignored", "err", err, "slot", v.Message.Aggregate.Data.Slot)
			continue
		case errors.Is(err, services.ErrIgnore):
			log.Debug("[Beacon REST] aggregate ignored", "err", err, "slot", v.Message.Aggregate.Data.Slot)
			failures = append(failures, poolingFailure{Index: idx, Message: err.Error()})
			continue
		case err != nil:
			log.Warn("[Beacon REST] failed to process aggregate", "err", err)
			failures = append(failures, poolingFailure{Index: idx, Message: err.Error()})
			continue
		}
		if err := a.gossipManager.PublishToForkDigest(r.Context(), topicForkDigest, gossip.TopicNameBeaconAggregateAndProof, encodedSSZ); err != nil {
			a.logger.Debug("[Beacon REST] failed to publish aggregate and proof to gossip", "err", err)
			failures = append(failures, poolingFailure{Index: idx, Message: err.Error()})
		}
	}

	if len(failures) > 0 {
		a.writePoolingFailures(w, failures)
		return
	}
	// Only write 200
	w.WriteHeader(http.StatusOK)
}

// PostEthV1BeaconPoolSyncCommittees is a handler for POST /eth/v1/beacon/pool/sync_committees.
// it receives a list of sync committee messages and adds them to the sync committee pool.
func (a *ApiHandler) PostEthV1BeaconPoolSyncCommittees(w http.ResponseWriter, r *http.Request) {
	maxBodySize, err := maxPoolJSONSize(a.beaconChainCfg.SyncCommitteeSize, syncCommitteeMessageJSONBytes)
	if err != nil {
		beaconhttp.NewEndpointError(http.StatusInternalServerError, err).WriteTo(w)
		return
	}
	msgs, err := decodeBoundedJSONList[cltypes.SyncCommitteeMessage](http.MaxBytesReader(w, r.Body, maxBodySize))
	if err != nil {
		beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
		return
	}

	failures := []poolingFailure{}
	var admissionErr error
	var admissionFailureCount int
	for idx, v := range msgs {
		var publishingSubnets []uint64
		if err := a.syncedData.ViewHeadState(func(headState *state.CachingBeaconState) error {
			// A phase0 head has zero-filled sync committees, so no validator would be found in them.
			if headState.Version() < clparams.AltairVersion {
				return errors.New("head state is before Altair and has no sync committee")
			}
			publishingSubnets, err = subnets.ComputeSubnetsForSyncCommittee(headState, v.Slot, v.ValidatorIndex)
			if err != nil {
				return err
			}
			return nil
		}); err != nil {
			if errors.Is(err, synced_data.ErrNotSynced) {
				beaconhttp.WrapEndpointError(err).WriteTo(w)
				return
			}
			failures = append(failures, poolingFailure{Index: idx, Message: err.Error()})
			continue
		}
		if len(publishingSubnets) == 0 {
			failures = append(failures, poolingFailure{Index: idx, Message: fmt.Sprintf("validator %d is not in the sync committee for slot %d", v.ValidatorIndex, v.Slot)})
			continue
		}

		expiry := syncCommitteeMessageExpiry(a.ethClock, a.netConfig, v.Slot)

		for _, subnet := range publishingSubnets {

			var syncCommitteeMessageWithGossipData services.SyncCommitteeMessageForGossip
			syncCommitteeMessageWithGossipData.SyncCommitteeMessage = v
			syncCommitteeMessageWithGossipData.ImmediateVerification = true

			encodedSSZ, err := syncCommitteeMessageWithGossipData.SyncCommitteeMessage.EncodeSSZ(nil)
			if err != nil {
				beaconhttp.NewEndpointError(http.StatusInternalServerError, err).WriteTo(w)
				return
			}

			subnetId := subnet

			if err = a.syncCommitteeMessagesService.ProcessMessage(r.Context(), &subnet, &syncCommitteeMessageWithGossipData); err != nil {
				if errors.Is(err, services.ErrIgnore) {
					// Nothing to publish: ErrIgnore means this subnet has no
					// action to take on this message, not a fault.
					continue
				}
				log.Warn("[Beacon REST] failed to process attestation in syncCommittee service", "err", err)
				failures = append(failures, poolingFailure{Index: idx, Message: err.Error()})
				break
			}
			// A non-nil return is a known admission failure, surfaced below
			// rather than swallowed behind a 200; ErrPublishJobExpired is
			// excluded since a closed window isn't a server-side fault.
			pubErr := a.gossipManager.PublishBackground(
				gossip.TopicNameSyncCommittee(int(subnetId)), encodedSSZ, expiry,
				"validatorIndex", v.ValidatorIndex, "subnet", subnetId, "slot", v.Slot,
			)
			if pubErr == nil {
				// So a later duplicate submission of this same, already-verified
				// content can be ignored instead of spending another admission
				// attempt on it.
				a.syncCommitteeMessagesService.MarkPublished(subnetId, v.Slot, v.ValidatorIndex, v.BeaconBlockRoot, v.Signature)
			} else if !errors.Is(pubErr, networkgossip.ErrPublishJobExpired) {
				admissionFailureCount++
				if admissionErr == nil {
					admissionErr = pubErr
				}
			}
		}
	}
	if admissionFailureCount > 0 {
		log.Warn("[Beacon REST] sync-committee publish admission failed", "count", admissionFailureCount, "err", admissionErr)
	}
	if len(failures) > 0 {
		// Validation failures take precedence over admission failures in the
		// response: the indexed 400 detail is more actionable, and admission
		// failures are still logged and counted regardless of which response
		// is written.
		a.writePoolingFailures(w, failures)
		return
	}
	if admissionErr != nil {
		beaconhttp.NewEndpointError(http.StatusInternalServerError, admissionErr).WriteTo(w)
		return
	}
	// Only write 200
	w.WriteHeader(http.StatusOK)
}

// PostEthV1ValidatorContributionsAndProofs is a handler for POST /eth/v1/validator/contributions_and_proofs.
// it receives a list of signed contributions and proofs and adds them to the sync committee pool.
func (a *ApiHandler) PostEthV1ValidatorContributionsAndProofs(w http.ResponseWriter, r *http.Request) {
	contributionBytes := contributionAndProofJSONBytes + 2*uint64(a.beaconChainCfg.SyncCommitteeAggregationBitsSize())
	maxBodySize, err := maxPoolJSONSize(a.beaconChainCfg.SyncCommitteeSize, contributionBytes)
	if err != nil {
		beaconhttp.NewEndpointError(http.StatusInternalServerError, err).WriteTo(w)
		return
	}
	msgs, err := decodeBoundedJSONList[cltypes.SignedContributionAndProof](http.MaxBytesReader(w, r.Body, maxBodySize))
	if err != nil {
		beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
		return
	}
	failures := []poolingFailure{}
	bitsSize := a.beaconChainCfg.SyncCommitteeAggregationBitsSize()
	for idx, v := range msgs {
		if v.Message == nil || v.Message.Contribution == nil {
			failures = append(failures, poolingFailure{Index: idx, Message: "missing contribution"})
			continue
		}
		// An empty contribution of the wrong length goes to the service, which rejects its length.
		if bits := v.Message.Contribution.AggregationBits; len(bits) == bitsSize && bytes.Equal(bits, make([]byte, bitsSize)) {
			continue // skip empty contributions
		}

		var signedContributionAndProofWithGossipData services.SignedContributionAndProofForGossip
		signedContributionAndProofWithGossipData.SignedContributionAndProof = v
		signedContributionAndProofWithGossipData.ImmediateVerification = true

		encodedSSZ, err := signedContributionAndProofWithGossipData.SignedContributionAndProof.EncodeSSZ(nil)
		if err != nil {
			beaconhttp.NewEndpointError(http.StatusInternalServerError, err).WriteTo(w)
			log.Warn("[Beacon REST] failed to encode aggregate and proof", "err", err)
			return
		}

		// An ignored contribution was not verified, so it is reported rather than published.
		if err = a.syncContributionAndProofsService.ProcessMessage(r.Context(), nil, &signedContributionAndProofWithGossipData); err != nil {
			log.Warn("[Beacon REST] failed to process sync contribution", "err", err)
			failures = append(failures, poolingFailure{Index: idx, Message: err.Error()})
			continue
		}

		if err := a.gossipManager.Publish(r.Context(), gossip.TopicNameSyncCommitteeContributionAndProof, encodedSSZ); err != nil {
			a.logger.Debug("[Beacon REST] failed to publish sync committee contribution to gossip", "err", err)
		}
	}

	if len(failures) > 0 {
		a.writePoolingFailures(w, failures)
		return
	}
	// Only write 200
	w.WriteHeader(http.StatusOK)
}
