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

package cltypes

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/merkle_tree"
	ssz2 "github.com/erigontech/erigon/cl/ssz"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/clonable"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/ssz"
)

var (
	_ ssz2.SizedObjectSSZ = (*BeaconBody)(nil)
	_ ssz2.SizedObjectSSZ = (*BeaconBlock)(nil)
	_ ssz2.SizedObjectSSZ = (*SignedBeaconBlock)(nil)
	_ ssz2.SizedObjectSSZ = (*DenebBeaconBlock)(nil)
	_ ssz2.SizedObjectSSZ = (*DenebSignedBeaconBlock)(nil)
)

// ErrGloasCannotBlind is returned when Blinded() is called on a GLOAS block.
// In GLOAS (EIP-7732/ePBS), the execution payload is delivered via a separate
// SignedExecutionPayloadEnvelope, so the blinded block concept doesn't apply.
// Callers should check the block version before calling Blinded() or handle this error.
var ErrGloasCannotBlind = errors.New("blinded beacon block not supported for GLOAS blocks")

const (
	MaxAttesterSlashings         = 2
	MaxProposerSlashings         = 16
	MaxAttestations              = 128
	MaxDeposits                  = 16
	MaxVoluntaryExits            = 16
	MaxExecutionChanges          = 16
	MaxBlobsCommittmentsPerBlock = 4096

	// For electra fork
	MaxAttesterSlashingsElectra = 1
	MaxAttestationsElectra      = 8

	// For izar fork
	MaxAttesterSlashingsIzar = 64
	MaxAttestationsIzar      = 16
)

var (
	_ GenericBeaconBlock = (*BeaconBlock)(nil)
	_ GenericBeaconBlock = (*DenebBeaconBlock)(nil)

	_ GenericBeaconBody = (*BeaconBody)(nil)
)

// Definition of SignedBeaconBlock
type SignedBeaconBlock struct {
	Block         *BeaconBlock   `json:"message"`
	Signature     common.Bytes96 `json:"signature"`
	XMSSSignature []byte         `json:"-"` // replaces Signature from PQ
}

func NewSignedBeaconBlock(beaconCfg *clparams.BeaconChainConfig, version clparams.StateVersion) *SignedBeaconBlock {
	b := &SignedBeaconBlock{Block: NewBeaconBlock(beaconCfg, version)}
	if version >= clparams.IzarVersion {
		b.XMSSSignature = make([]byte, clparams.XMSSSignatureSize)
	}
	return b
}

func (b *SignedBeaconBlock) Blinded() (*SignedBlindedBeaconBlock, error) {
	blindedBlock, err := b.Block.Blinded()
	if err != nil {
		return nil, err
	}
	return &SignedBlindedBeaconBlock{
		Signature: b.Signature,
		Block:     blindedBlock,
	}, nil
}

func (b *SignedBeaconBlock) SignedBeaconBlockHeader() *SignedBeaconBlockHeader {
	bodyRoot, err := b.Block.Body.HashSSZ()
	if err != nil {
		panic(err)
	}
	return b.SignedBeaconBlockHeaderWithBodyRoot(bodyRoot)
}

// SignedBeaconBlockHeaderWithBodyRoot is SignedBeaconBlockHeader for a body root the caller already has.
func (b *SignedBeaconBlock) SignedBeaconBlockHeaderWithBodyRoot(bodyRoot common.Hash) *SignedBeaconBlockHeader {
	return &SignedBeaconBlockHeader{
		Signature:     b.Signature,
		XMSSSignature: bytes.Clone(b.XMSSSignature),
		pq:            b.Version() >= clparams.IzarVersion,
		Header: &BeaconBlockHeader{
			Slot:          b.Block.Slot,
			ProposerIndex: b.Block.ProposerIndex,
			ParentRoot:    b.Block.ParentRoot,
			Root:          b.Block.StateRoot,
			BodyRoot:      bodyRoot,
		},
	}
}

func (b *SignedBeaconBlock) MarshalJSON() ([]byte, error) {
	type plain SignedBeaconBlock
	return json.Marshal(struct {
		*plain
		Signature hexutil.Bytes `json:"signature"`
	}{(*plain)(b), solid.SignatureJSON(b.Signature, b.XMSSSignature)})
}

// UnmarshalJSON decodes the signature of the version given to NewSignedBeaconBlock. It rejects unknown fields,
// because the DisallowUnknownFields setting of a caller's decoder does not reach a custom UnmarshalJSON.
func (b *SignedBeaconBlock) UnmarshalJSON(data []byte) error {
	type plain SignedBeaconBlock
	aux := struct {
		*plain
		Signature json.RawMessage `json:"signature"`
	}{plain: (*plain)(b)}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&aux); err != nil {
		return err
	}
	if aux.Signature == nil {
		return nil
	}
	return solid.UnmarshalSignatureJSON(b.Version(), aux.Signature, &b.Signature, &b.XMSSSignature)
}

// Version returns beacon block version.
func (b *SignedBeaconBlock) Version() clparams.StateVersion {
	return b.Block.Body.Version
}

func (b *SignedBeaconBlock) EncodeSSZ(buf []byte) ([]byte, error) {
	sig, err := solid.EncodeSignatureField(b.Version(), &b.Signature, b.XMSSSignature)
	if err != nil {
		return nil, err
	}
	return ssz2.MarshalSSZ(buf, b.Block, sig)
}

func (b *SignedBeaconBlock) EncodingSizeSSZ() int {
	if b.Block == nil {
		return 100
	}
	return 4 + solid.SignatureSize(b.Version()) + b.Block.EncodingSizeSSZ()
}

func (b *SignedBeaconBlock) DecodeSSZ(buf []byte, s int) error {
	return ssz2.UnmarshalSSZ(buf, s, b.Block, solid.DecodeSignatureField(clparams.StateVersion(s), &b.Signature, &b.XMSSSignature))
}

func (b *SignedBeaconBlock) DecodeSSZStrict(buf []byte, version int) error {
	return ssz2.UnmarshalSSZStrict(buf, version, b.Block, solid.DecodeSignatureField(clparams.StateVersion(version), &b.Signature, &b.XMSSSignature))
}

func (b *SignedBeaconBlock) HashSSZ() ([32]byte, error) {
	sig, err := solid.EncodeSignatureField(b.Version(), &b.Signature, b.XMSSSignature)
	if err != nil {
		return [32]byte{}, err
	}
	return merkle_tree.HashTreeRoot(b.Block, sig)
}

func (b *SignedBeaconBlock) Static() bool {
	return false
}

// GetSlot returns the slot of the inner block.
// Implements ColumnSyncableSignedBlock interface.
func (b *SignedBeaconBlock) GetSlot() uint64 {
	return b.Block.Slot
}

// BlockHashSSZ returns the hash of the inner block (not the signed block).
// Implements ColumnSyncableSignedBlock interface.
func (b *SignedBeaconBlock) BlockHashSSZ() ([32]byte, error) {
	return b.Block.HashSSZ()
}

// GetBlobKzgCommitments returns blob KZG commitments from the block body.
// Implements ColumnSyncableSignedBlock interface.
// [Modified in Gloas:EIP7732] For GLOAS, commitments are in SignedExecutionPayloadBid.
func (b *SignedBeaconBlock) GetBlobKzgCommitments() *solid.ListSSZ[*KZGCommitment] {
	return b.Block.Body.GetBlobKzgCommitments()
}

// Definition of BeaconBlock
type BeaconBlock struct {
	Slot          uint64      `json:"slot,string"`
	ProposerIndex uint64      `json:"proposer_index,string"`
	ParentRoot    common.Hash `json:"parent_root"`
	StateRoot     common.Hash `json:"state_root"`
	Body          *BeaconBody `json:"body"`
}

func NewBeaconBlock(beaconCfg *clparams.BeaconChainConfig, version clparams.StateVersion) *BeaconBlock {
	return &BeaconBlock{Body: NewBeaconBody(beaconCfg, version)}
}

func (b *BeaconBlock) Blinded() (*BlindedBeaconBlock, error) {
	body, err := b.Body.Blinded()
	if err != nil {
		return nil, err
	}
	return &BlindedBeaconBlock{
		Slot:          b.Slot,
		ProposerIndex: b.ProposerIndex,
		ParentRoot:    b.ParentRoot,
		StateRoot:     b.StateRoot,
		Body:          body,
	}, nil
}

// Version returns beacon block version.
func (b *BeaconBlock) Version() clparams.StateVersion {
	return b.Body.Version
}

func (b *BeaconBlock) EncodeSSZ(buf []byte) (dst []byte, err error) {
	return ssz2.MarshalSSZ(buf, b.Slot, b.ProposerIndex, b.ParentRoot[:], b.StateRoot[:], b.Body)
}

func (b *BeaconBlock) EncodingSizeSSZ() int {
	if b.Body == nil {
		return 84
	}
	return 84 + b.Body.EncodingSizeSSZ()
}

func (b *BeaconBlock) DecodeSSZ(buf []byte, version int) error {
	return ssz2.UnmarshalSSZ(buf, version, &b.Slot, &b.ProposerIndex, b.ParentRoot[:], b.StateRoot[:], b.Body)
}

func (b *BeaconBlock) DecodeSSZStrict(buf []byte, version int) error {
	return ssz2.UnmarshalSSZStrict(buf, version, &b.Slot, &b.ProposerIndex, b.ParentRoot[:], b.StateRoot[:], b.Body)
}

func (b *BeaconBlock) HashSSZ() ([32]byte, error) {
	return merkle_tree.HashTreeRoot(b.Slot, b.ProposerIndex, b.ParentRoot[:], b.StateRoot[:], b.Body)
}

func (*BeaconBlock) Static() bool {
	return false
}

func (b *BeaconBlock) GetSlot() uint64 {
	return b.Slot
}

func (b *BeaconBlock) GetProposerIndex() uint64 {
	return b.ProposerIndex
}

func (b *BeaconBlock) GetParentRoot() common.Hash {
	return b.ParentRoot
}

func (b *BeaconBlock) GetBody() GenericBeaconBody {
	return b.Body
}

// Definition of BeaconBody
type BeaconBody struct {
	// A byte array used for randomness in the beacon chain
	RandaoReveal common.Bytes96 `json:"randao_reveal"`
	// Data related to the Ethereum 1.0 chain
	Eth1Data *Eth1Data `json:"eth1_data"`
	// A byte array used to customize validators' behavior
	Graffiti common.Hash `json:"graffiti"`
	// A list of slashing events for validators who included invalid blocks in the chain
	ProposerSlashings *solid.ListSSZ[*ProposerSlashing] `json:"proposer_slashings"`
	// A list of slashing events for validators who included invalid attestations in the chain
	AttesterSlashings *solid.ListSSZ[*AttesterSlashing] `json:"attester_slashings"`
	// A list of attestations included in the block
	Attestations *solid.ListSSZ[*solid.Attestation] `json:"attestations"`
	// A list of deposits made to the Ethereum 1.0 chain
	Deposits *solid.ListSSZ[*Deposit] `json:"deposits"`
	// A list of validators who have voluntarily exited the beacon chain
	VoluntaryExits *solid.ListSSZ[*SignedVoluntaryExit] `json:"voluntary_exits"`
	// A summary of the current state of the beacon chain
	SyncAggregate *SyncAggregate `json:"sync_aggregate,omitempty"`
	// Data related to crosslink records and executing operations on the Ethereum 2.0 chain
	ExecutionPayload *Eth1Block `json:"execution_payload,omitempty"` // will be removed after Gloas fork for EPBS
	// Withdrawals Diffs for Execution Layer
	ExecutionChanges *solid.ListSSZ[*SignedBLSToExecutionChange] `json:"bls_to_execution_changes,omitempty"`
	// The commitments for beacon chain blobs
	// With a max of 4 per block
	BlobKzgCommitments *solid.ListSSZ[*KZGCommitment] `json:"blob_kzg_commitments,omitempty"` // will be removed after Gloas fork for EPBS
	ExecutionRequests  *ExecutionRequests             `json:"execution_requests,omitempty"`   // will be removed after Gloas fork for EPBS
	// Gloas
	SignedExecutionPayloadBid *SignedExecutionPayloadBid          `json:"signed_execution_payload_bid,omitempty"`
	PayloadAttestations       *solid.ListSSZ[*PayloadAttestation] `json:"payload_attestations,omitempty"`
	ParentExecutionRequests   *ExecutionRequests                  `json:"parent_execution_requests,omitempty"`
	// PQ
	VRFProof *VRFProof `json:"-"` // replaces RandaoReveal from PQ

	// The version of the beacon chain
	Version   clparams.StateVersion       `json:"-"`
	beaconCfg *clparams.BeaconChainConfig `json:"-"`
	rootCache *atomic.Pointer[beaconBodyRootCacheEntry]
}

type beaconBodyRootCacheEntry struct {
	encoding []byte
	root     [32]byte
}

func NewBeaconBody(beaconCfg *clparams.BeaconChainConfig, version clparams.StateVersion) *BeaconBody {
	limits := beaconBodyLimitsForConfig(beaconCfg, version)

	body := &BeaconBody{
		beaconCfg:         beaconCfg,
		rootCache:         new(atomic.Pointer[beaconBodyRootCacheEntry]),
		Eth1Data:          &Eth1Data{},
		ProposerSlashings: solid.NewStaticListSSZ[*ProposerSlashing](limits.proposerSlashings, 416),
		AttesterSlashings: solid.NewDynamicListSSZ[*AttesterSlashing](limits.attesterSlashings),
		Attestations:      solid.NewDynamicListSSZ[*solid.Attestation](limits.attestations),
		Deposits:          solid.NewStaticListSSZ[*Deposit](limits.deposits, 1240),
		VoluntaryExits:    solid.NewStaticListSSZ[*SignedVoluntaryExit](limits.voluntaryExits, 112),
		ExecutionChanges:  solid.NewStaticListSSZ[*SignedBLSToExecutionChange](limits.executionChanges, 172),
		Version:           version,
	}

	// [Modified in Gloas:EIP7732] Version-specific fields
	if version < clparams.GloasVersion {
		// Pre-GLOAS: ExecutionPayload, BlobKzgCommitments in BeaconBody
		body.ExecutionPayload = NewEth1Block(version, beaconCfg)
		body.BlobKzgCommitments = solid.NewStaticListSSZ[*KZGCommitment](MaxBlobCommitmentsForConfig(beaconCfg), 48)
		if version >= clparams.ElectraVersion {
			body.ExecutionRequests = NewExecutionRequestsWithVersion(beaconCfg, version)
		}
	} else {
		body.resetGloasProgressiveLists()
		// GLOAS: SignedExecutionPayloadBid and PayloadAttestations replace above
		body.SignedExecutionPayloadBid = &SignedExecutionPayloadBid{
			Message: &ExecutionPayloadBid{
				BlobKzgCommitments: *solid.NewStaticProgressiveListSSZ[*KZGCommitment](MaxBlobCommitmentsForConfig(beaconCfg), 48),
			},
		}
		body.ParentExecutionRequests = NewExecutionRequestsWithVersion(beaconCfg, version)
	}
	if version >= clparams.IzarVersion {
		body.VRFProof = &VRFProof{}
		body.SignedExecutionPayloadBid.pq = true
		body.SignedExecutionPayloadBid.XMSSSignature = make([]byte, clparams.XMSSSignatureSize)
	}

	return body
}

func proposerSlashingSize(version clparams.StateVersion) int {
	return 2 * (length.Hash*3 + length.BlockNum*2 + solid.SignatureSize(version))
}

func MaxBlobCommitmentsForConfig(beaconCfg *clparams.BeaconChainConfig) int {
	if beaconCfg != nil && beaconCfg.MaxBlobCommittmentsPerBlock > 0 {
		return saturatingPositiveInt(beaconCfg.MaxBlobCommittmentsPerBlock, MaxBlobsCommittmentsPerBlock)
	}
	return MaxBlobsCommittmentsPerBlock
}

func maxPayloadAttestationsForConfig(beaconCfg *clparams.BeaconChainConfig) int {
	fallback := int(clparams.MainnetBeaconConfig.MaxPayloadAttestations)
	if globalCfg := clparams.GetBeaconConfig(); globalCfg != nil {
		fallback = saturatingPositiveInt(globalCfg.MaxPayloadAttestations, fallback)
	}
	if beaconCfg != nil && beaconCfg.MaxPayloadAttestations > 0 {
		return saturatingPositiveInt(beaconCfg.MaxPayloadAttestations, fallback)
	}
	return fallback
}

type beaconBodyListLimits struct {
	proposerSlashings int
	attesterSlashings int
	attestations      int
	deposits          int
	voluntaryExits    int
	executionChanges  int
}

func beaconBodyLimitsForConfig(beaconCfg *clparams.BeaconChainConfig, version clparams.StateVersion) beaconBodyListLimits {
	limits := beaconBodyListLimits{
		proposerSlashings: MaxProposerSlashings,
		attesterSlashings: MaxAttesterSlashings,
		attestations:      MaxAttestations,
		deposits:          MaxDeposits,
		voluntaryExits:    MaxVoluntaryExits,
		executionChanges:  MaxExecutionChanges,
	}
	if version.AfterOrEqual(clparams.IzarVersion) {
		limits.attesterSlashings = MaxAttesterSlashingsIzar
		limits.attestations = MaxAttestationsIzar
	} else if version.AfterOrEqual(clparams.ElectraVersion) {
		limits.attesterSlashings = MaxAttesterSlashingsElectra
		limits.attestations = MaxAttestationsElectra
	}
	if beaconCfg == nil {
		return limits
	}
	limits.proposerSlashings = saturatingPositiveInt(beaconCfg.MaxProposerSlashings, limits.proposerSlashings)
	limits.deposits = saturatingPositiveInt(beaconCfg.MaxDeposits, limits.deposits)
	limits.voluntaryExits = saturatingPositiveInt(beaconCfg.MaxVoluntaryExits, limits.voluntaryExits)
	limits.executionChanges = saturatingPositiveInt(beaconCfg.MaxBlsToExecutionChanges, limits.executionChanges)
	switch {
	case version.AfterOrEqual(clparams.IzarVersion):
		limits.attesterSlashings = saturatingPositiveInt(beaconCfg.MaxAttesterSlashingsIzar, limits.attesterSlashings)
		limits.attestations = saturatingPositiveInt(beaconCfg.MaxAttestationsIzar, limits.attestations)
	case version.AfterOrEqual(clparams.ElectraVersion):
		limits.attesterSlashings = saturatingPositiveInt(beaconCfg.MaxAttesterSlashingsElectra, limits.attesterSlashings)
		limits.attestations = saturatingPositiveInt(beaconCfg.MaxAttestationsElectra, limits.attestations)
	default:
		limits.attesterSlashings = saturatingPositiveInt(beaconCfg.MaxAttesterSlashings, limits.attesterSlashings)
		limits.attestations = saturatingPositiveInt(beaconCfg.MaxAttestations, limits.attestations)
	}
	return limits
}

func saturatingPositiveInt(value uint64, fallback int) int {
	if value == 0 {
		return fallback
	}
	return limitToInt(value)
}

// limitToInt converts a configured list limit to int, saturating at MaxInt. Zero stays zero.
func limitToInt(value uint64) int {
	maxInt := int(^uint(0) >> 1)
	if value > uint64(maxInt) {
		return maxInt
	}
	return int(value)
}

// newGloasDeposits returns the deposits list, whose limit is 0 from Gloas.
func newGloasDeposits() *solid.ListSSZ[*Deposit] {
	return solid.NewStaticProgressiveListSSZ[*Deposit](0, 1240)
}

func (b *BeaconBody) resetGloasProgressiveLists() {
	limits := beaconBodyLimitsForConfig(b.beaconCfg, b.Version)
	b.ProposerSlashings = solid.NewStaticProgressiveListSSZ[*ProposerSlashing](limits.proposerSlashings, proposerSlashingSize(b.Version))
	b.AttesterSlashings = solid.NewDynamicProgressiveListSSZ[*AttesterSlashing](limits.attesterSlashings)
	b.Attestations = solid.NewDynamicProgressiveListSSZ[*solid.Attestation](limits.attestations)
	b.Deposits = newGloasDeposits()
	b.VoluntaryExits = solid.NewStaticProgressiveListSSZ[*SignedVoluntaryExit](limits.voluntaryExits, 112)
	b.ExecutionChanges = solid.NewStaticProgressiveListSSZ[*SignedBLSToExecutionChange](limits.executionChanges, 172)
	ptcSize := clparams.MaxPtcSize
	if b.beaconCfg != nil && b.beaconCfg.PtcSize > 0 {
		ptcSize = b.beaconCfg.PtcSize
	}
	b.PayloadAttestations = solid.NewStaticProgressiveListSSZ[*PayloadAttestation](maxPayloadAttestationsForConfig(b.beaconCfg), PayloadAttestationSSZSizeWithPtcSize(ptcSize))
}

// resetPreGloasLists drops the fields whose type changes at Gloas so ensureNilFields recreates them for b.Version.
func (b *BeaconBody) resetPreGloasLists() {
	b.ProposerSlashings = nil
	b.AttesterSlashings = nil
	b.Attestations = nil
	b.Deposits = nil
	b.VoluntaryExits = nil
	b.ExecutionChanges = nil
	b.PayloadAttestations = nil
	b.SignedExecutionPayloadBid = nil
	b.ParentExecutionRequests = nil
	b.ensureNilFields()
}

// ensureNilFields initializes any nil fields that must be present for SSZ encoding,
// hashing, and size computation. It is idempotent and safe to call multiple times.
func (b *BeaconBody) ensureNilFields() {
	limits := beaconBodyLimitsForConfig(b.beaconCfg, b.Version)
	if b.Eth1Data == nil {
		b.Eth1Data = &Eth1Data{}
	}
	if b.Version.HasSyncCommittee() && b.SyncAggregate == nil {
		b.SyncAggregate = newSyncAggregateForConfig(b.beaconCfg)
	}
	if b.ProposerSlashings == nil {
		if b.Version >= clparams.GloasVersion {
			b.ProposerSlashings = solid.NewStaticProgressiveListSSZ[*ProposerSlashing](limits.proposerSlashings, proposerSlashingSize(b.Version))
		} else {
			b.ProposerSlashings = solid.NewStaticListSSZ[*ProposerSlashing](limits.proposerSlashings, 416)
		}
	}
	if b.AttesterSlashings == nil {
		if b.Version >= clparams.GloasVersion {
			b.AttesterSlashings = solid.NewDynamicProgressiveListSSZ[*AttesterSlashing](limits.attesterSlashings)
		} else {
			b.AttesterSlashings = solid.NewDynamicListSSZ[*AttesterSlashing](limits.attesterSlashings)
		}
	}
	if b.Attestations == nil {
		if b.Version >= clparams.GloasVersion {
			b.Attestations = solid.NewDynamicProgressiveListSSZ[*solid.Attestation](limits.attestations)
		} else {
			b.Attestations = solid.NewDynamicListSSZ[*solid.Attestation](limits.attestations)
		}
	}
	if b.Deposits == nil {
		if b.Version >= clparams.GloasVersion {
			b.Deposits = newGloasDeposits()
		} else {
			b.Deposits = solid.NewStaticListSSZ[*Deposit](limits.deposits, 1240)
		}
	}
	if b.VoluntaryExits == nil {
		if b.Version >= clparams.GloasVersion {
			b.VoluntaryExits = solid.NewStaticProgressiveListSSZ[*SignedVoluntaryExit](limits.voluntaryExits, 112)
		} else {
			b.VoluntaryExits = solid.NewStaticListSSZ[*SignedVoluntaryExit](limits.voluntaryExits, 112)
		}
	}
	// [Modified in Gloas:EIP7732] ExecutionPayload removed in GLOAS
	if b.ExecutionPayload == nil && b.Version < clparams.GloasVersion {
		b.ExecutionPayload = NewEth1Block(b.Version, b.beaconCfg)
	}
	if b.ExecutionChanges == nil {
		if b.Version >= clparams.GloasVersion {
			b.ExecutionChanges = solid.NewStaticProgressiveListSSZ[*SignedBLSToExecutionChange](limits.executionChanges, 172)
		} else {
			b.ExecutionChanges = solid.NewStaticListSSZ[*SignedBLSToExecutionChange](limits.executionChanges, 172)
		}
	}
	// [Modified in Gloas:EIP7732] BlobKzgCommitments removed in GLOAS
	if b.BlobKzgCommitments == nil && b.Version < clparams.GloasVersion {
		b.BlobKzgCommitments = solid.NewStaticListSSZ[*KZGCommitment](MaxBlobCommitmentsForConfig(b.beaconCfg), 48)
	}
	// [New in Electra] ExecutionRequests — removed in GLOAS
	if b.ExecutionRequests == nil && b.Version.AfterOrEqual(clparams.ElectraVersion) && b.Version < clparams.GloasVersion {
		if b.beaconCfg != nil {
			b.ExecutionRequests = NewExecutionRequestsWithVersion(b.beaconCfg, b.Version)
		}
	}
	// [New in Gloas:EIP7732] Initialize GLOAS fields if nil
	if b.Version >= clparams.GloasVersion {
		if b.SignedExecutionPayloadBid == nil {
			b.SignedExecutionPayloadBid = &SignedExecutionPayloadBid{
				Message: &ExecutionPayloadBid{
					BlobKzgCommitments: *solid.NewStaticProgressiveListSSZ[*KZGCommitment](MaxBlobCommitmentsForConfig(b.beaconCfg), 48),
				},
			}
		}
		if b.PayloadAttestations == nil {
			ptcSize := clparams.MaxPtcSize
			if b.beaconCfg != nil && b.beaconCfg.PtcSize > 0 {
				ptcSize = b.beaconCfg.PtcSize
			}
			b.PayloadAttestations = solid.NewStaticProgressiveListSSZ[*PayloadAttestation](maxPayloadAttestationsForConfig(b.beaconCfg), PayloadAttestationSSZSizeWithPtcSize(ptcSize))
		}
		if b.ParentExecutionRequests == nil {
			b.ParentExecutionRequests = NewExecutionRequestsWithVersion(b.beaconCfg, b.Version)
		}
	}
	if b.Version >= clparams.IzarVersion {
		if b.VRFProof == nil {
			b.VRFProof = &VRFProof{}
		}
		if !b.SignedExecutionPayloadBid.pq {
			b.SignedExecutionPayloadBid.pq = true
		}
		if b.SignedExecutionPayloadBid.XMSSSignature == nil {
			b.SignedExecutionPayloadBid.XMSSSignature = make([]byte, clparams.XMSSSignatureSize)
		}
	}
}

func (b *BeaconBody) EncodeSSZ(dst []byte) ([]byte, error) {
	b.ensureNilFields()
	return ssz2.MarshalSSZ(dst, b.getSchema(false)...)
}

func (b *BeaconBody) EncodingSizeSSZ() int {
	return b.sszSize(true)
}

func (b *BeaconBody) sszSize(withDynamic bool) (size int) {
	b.ensureNilFields()
	for _, field := range b.getSchema(false) {
		switch f := field.(type) {
		case []byte:
			size += len(f)
		case ssz2.SizedObjectSSZ:
			if f.Static() {
				size += f.EncodingSizeSSZ()
			} else {
				size += 4
				if withDynamic {
					size += f.EncodingSizeSSZ()
				}
			}
		}
	}
	return
}

func (b *BeaconBody) DecodeSSZ(buf []byte, version int) error {
	return b.decodeSSZ(buf, version, false)
}

func (b *BeaconBody) DecodeSSZStrict(buf []byte, version int) error {
	return b.decodeSSZ(buf, version, true)
}

func (b *BeaconBody) decodeSSZ(buf []byte, version int, strict bool) error {
	previousVersion := b.Version
	b.Version = clparams.StateVersion(version)
	if len(buf) < b.sszSize(false) {
		b.Version = previousVersion
		return fmt.Errorf("[BeaconBody] err: %w", ssz.ErrLowBufferSize)
	}
	if b.Version >= clparams.GloasVersion {
		b.resetGloasProgressiveLists()
	} else if previousVersion >= clparams.GloasVersion {
		b.resetPreGloasLists()
	}
	if b.Version.IsHezeLineage() {
		b.Eth1Data = &Eth1Data{}
	}

	// [Modified in Gloas:EIP7732] ExecutionPayload removed in GLOAS
	if b.Version < clparams.GloasVersion {
		b.ExecutionPayload = NewEth1Block(b.Version, b.beaconCfg)
	}
	// [New in Gloas:EIP7732] Initialize GLOAS fields for decoding
	if b.Version >= clparams.GloasVersion {
		b.SignedExecutionPayloadBid = &SignedExecutionPayloadBid{
			Message: &ExecutionPayloadBid{
				BlobKzgCommitments: *solid.NewStaticProgressiveListSSZ[*KZGCommitment](MaxBlobCommitmentsForConfig(b.beaconCfg), 48),
			},
		}
		b.ParentExecutionRequests = NewExecutionRequestsWithVersion(b.beaconCfg, b.Version)
	}
	if b.Version >= clparams.IzarVersion {
		b.VRFProof = &VRFProof{}
	}
	var err error
	if strict {
		err = ssz2.UnmarshalSSZStrict(buf, version, slashingDecodeSchema(b.getSchema(false), b.beaconCfg)...)
	} else {
		err = ssz2.UnmarshalSSZ(buf, version, slashingDecodeSchema(b.getSchema(false), b.beaconCfg)...)
	}
	if err != nil {
		return err
	}

	// Post-decode fixup: propagate preset-aware limits to decoded attestations.
	// DecodeDynamicList calls DecodeSSZ on each element with hardcoded mainnet limits.
	// We must override those limits for minimal preset compatibility.
	if b.beaconCfg != nil && b.Version.AfterOrEqual(clparams.ElectraVersion) {
		if err := solid.RangeErr(b.Attestations, func(_ int, att *solid.Attestation, _ int) error {
			return att.ValidateForConfig(b.beaconCfg, b.Version)
		}); err != nil {
			return err
		}
	}
	return nil
}

func (b *BeaconBody) Blinded() (*BlindedBeaconBody, error) {
	// [Modified in Gloas:EIP7732] Blinded concept not applicable to GLOAS blocks
	// In GLOAS, execution payload is delivered via SignedExecutionPayloadEnvelope
	if b.Version >= clparams.GloasVersion {
		return nil, ErrGloasCannotBlind
	}

	header, err := b.ExecutionPayload.PayloadHeader()
	if err != nil {
		return nil, err
	}
	return b.BlindedWithHeader(header)
}

// BlindedWithHeader returns the blinded body with header in place of the execution payload, so the body's own
// payload is not read.
func (b *BeaconBody) BlindedWithHeader(header *Eth1Header) (*BlindedBeaconBody, error) {
	if b.Version >= clparams.GloasVersion {
		return nil, ErrGloasCannotBlind
	}
	return &BlindedBeaconBody{
		RandaoReveal:       b.RandaoReveal,
		Eth1Data:           b.Eth1Data,
		Graffiti:           b.Graffiti,
		ProposerSlashings:  b.ProposerSlashings,
		AttesterSlashings:  b.AttesterSlashings,
		Attestations:       b.Attestations,
		Deposits:           b.Deposits,
		VoluntaryExits:     b.VoluntaryExits,
		SyncAggregate:      b.SyncAggregate,
		ExecutionPayload:   header,
		ExecutionChanges:   b.ExecutionChanges,
		BlobKzgCommitments: b.BlobKzgCommitments,
		ExecutionRequests:  b.ExecutionRequests,
		Version:            b.Version,
		beaconCfg:          b.beaconCfg,
	}, nil
}

func (b *BeaconBody) HashSSZ() ([32]byte, error) {
	b.ensureNilFields()
	if b.Version >= clparams.GloasVersion {
		if b.rootCache == nil {
			return b.hashSSZGloas()
		}
		entry := b.rootCache.Load()
		var encodingCapacity int
		if entry == nil {
			encodingCapacity = b.EncodingSizeSSZ()
		} else {
			encodingCapacity = len(entry.encoding)
		}
		encoding, err := b.EncodeSSZ(make([]byte, 0, encodingCapacity))
		if err != nil {
			return b.hashSSZGloas()
		}
		if entry != nil && bytes.Equal(entry.encoding, encoding) {
			return entry.root, nil
		}
		root, err := b.hashSSZGloas()
		if err == nil {
			b.rootCache.Store(&beaconBodyRootCacheEntry{encoding: bytes.Clone(encoding), root: root})
		}
		return root, err
	}
	return merkle_tree.HashTreeRoot(b.getSchema(false)...)
}

// pqBodyActiveFields keeps the slots of voluntary_exits, sync_aggregate, bls_to_execution_changes
// and payload_attestations as gaps.
var pqBodyActiveFields = []bool{true, false, true, true, true, true, false, false, false, false, true, false, true}

func (b *BeaconBody) hashSSZGloas() ([32]byte, error) {
	schema, err := b.gloasHashSchema()
	if err != nil {
		return [32]byte{}, err
	}
	return merkle_tree.ProgressiveContainerRoot(b.activeFields(), schema...)
}

var gloasBodyActiveFields = slices.Repeat([]bool{true}, 13)

// hezeBodyActiveFields marks the eth1_data and deposits slots removed in Heze as gaps.
var hezeBodyActiveFields = func() []bool {
	active := slices.Clone(gloasBodyActiveFields)
	active[1], active[6] = false, false
	return active
}()

func (b *BeaconBody) activeFields() []bool {
	if b.Version >= clparams.IzarVersion {
		return pqBodyActiveFields
	}
	if b.Version.IsHezeLineage() {
		return hezeBodyActiveFields
	}
	return gloasBodyActiveFields
}

// lazyRoot is a body list root that gloasHashSchema computes only at the positions that a fork has.
type lazyRoot func() ([32]byte, error)

func (b *BeaconBody) gloasHashSchema() ([]any, error) {
	var randao any = b.RandaoReveal[:]
	if b.Version >= clparams.IzarVersion {
		randao = b.VRFProof
	}
	schema := keepActive(b.activeFields(), []any{
		randao, b.Eth1Data, b.Graffiti[:],
		lazyRoot(func() ([32]byte, error) { return b.ProposerSlashings.HashSSZProgressive(nil) }),
		lazyRoot(func() ([32]byte, error) {
			return b.AttesterSlashings.HashSSZProgressive(func(slashing *AttesterSlashing) ([32]byte, error) {
				return slashing.HashSSZProgressive()
			})
		}),
		lazyRoot(func() ([32]byte, error) {
			return b.Attestations.HashSSZProgressive(func(att *solid.Attestation) ([32]byte, error) { return att.HashSSZProgressive() })
		}),
		lazyRoot(func() ([32]byte, error) { return b.Deposits.HashSSZProgressive(nil) }),
		lazyRoot(func() ([32]byte, error) { return b.VoluntaryExits.HashSSZProgressive(nil) }),
		b.SyncAggregate,
		lazyRoot(func() ([32]byte, error) { return b.ExecutionChanges.HashSSZProgressive(nil) }),
		b.SignedExecutionPayloadBid,
		lazyRoot(func() ([32]byte, error) { return b.PayloadAttestations.HashSSZProgressive(nil) }),
		b.ParentExecutionRequests,
	})
	for i, field := range schema {
		if root, ok := field.(lazyRoot); ok {
			r, err := root()
			if err != nil {
				return nil, err
			}
			schema[i] = r[:]
		}
	}
	return schema, nil
}

// progressiveFields returns the body fields at every position of the progressive container from Gloas on.
// activeFields selects the positions a fork has.
func (b *BeaconBody) progressiveFields() []any {
	return []any{
		b.randaoField(), b.Eth1Data, b.Graffiti[:], b.ProposerSlashings, b.AttesterSlashings, b.Attestations, b.Deposits,
		b.VoluntaryExits, b.SyncAggregate, b.ExecutionChanges, b.SignedExecutionPayloadBid, b.PayloadAttestations, b.ParentExecutionRequests,
	}
}

// randaoField returns the field at the randao_reveal position: from PQ on, the VRF proof takes it.
func (b *BeaconBody) randaoField() any {
	if b.Version >= clparams.IzarVersion {
		return b.VRFProof[:]
	}
	return b.RandaoReveal[:]
}

func keepActive(active []bool, fields []any) []any {
	s := make([]any, 0, len(active))
	for i, on := range active {
		if on {
			s = append(s, fields[i])
		}
	}
	return s
}

func (b *BeaconBody) getSchema(storage bool) []any {
	if b.Version >= clparams.GloasVersion {
		return keepActive(b.activeFields(), b.progressiveFields())
	}
	s := []any{b.RandaoReveal[:], b.Eth1Data, b.Graffiti[:], b.ProposerSlashings, b.AttesterSlashings, b.Attestations, b.Deposits, b.VoluntaryExits}
	if b.Version.HasSyncCommittee() {
		s = append(s, b.SyncAggregate)
	}
	if b.Version >= clparams.BellatrixVersion && !storage {
		s = append(s, b.ExecutionPayload)
	}
	if b.Version >= clparams.CapellaVersion {
		s = append(s, b.ExecutionChanges)
	}
	if b.Version >= clparams.DenebVersion {
		s = append(s, b.BlobKzgCommitments)
	}
	if b.Version >= clparams.ElectraVersion {
		s = append(s, b.ExecutionRequests)
	}
	return s
}

func (*BeaconBody) Static() bool {
	return false
}

func (b *BeaconBody) ExecutionPayloadMerkleProof() ([][32]byte, error) {
	// [Modified in Gloas:EIP7732] ExecutionPayload not present in GLOAS blocks
	if b.Version >= clparams.GloasVersion {
		return nil, errors.New("execution payload merkle proof not available for GLOAS blocks")
	}
	return merkle_tree.MerkleProof(4, 9, b.getSchema(false)...)
}

func (b *BeaconBody) ExecutionBlockHashMerkleProof() ([][32]byte, error) {
	if b.Version < clparams.GloasVersion || b.SignedExecutionPayloadBid == nil || b.SignedExecutionPayloadBid.Message == nil {
		return nil, errors.New("execution block hash merkle proof requires a GLOAS execution payload bid")
	}
	if b.Version >= clparams.IzarVersion {
		return nil, errors.New("execution block hash merkle proof is not supported for PQ blocks")
	}
	// The Gloas execution proof targets ParentBlockHash through bid, signed-bid, and body layers.
	bidProof, err := b.SignedExecutionPayloadBid.Message.ParentBlockHashMerkleProof()
	if err != nil {
		return nil, err
	}
	signedBidProof, err := merkle_tree.MerkleProof(1, 0, b.SignedExecutionPayloadBid.Message, b.SignedExecutionPayloadBid.Signature[:])
	if err != nil {
		return nil, err
	}
	schema, err := b.gloasHashSchema()
	if err != nil {
		return nil, err
	}
	bodyProof, err := merkle_tree.ProgressiveContainerProof(b.activeFields(), 10, schema...)
	if err != nil {
		return nil, err
	}
	return append(append(bidProof, signedBidProof...), bodyProof...), nil
}

func (b *BeaconBody) KzgCommitmentMerkleProof(index int) ([][32]byte, error) {
	// [Modified in Gloas:EIP7732] BlobKzgCommitments not in BeaconBody for GLOAS
	if b.Version >= clparams.GloasVersion {
		return nil, errors.New("kzg commitment merkle proof not available for GLOAS blocks; use SignedExecutionPayloadBid")
	}
	if b.BlobKzgCommitments == nil || index >= b.BlobKzgCommitments.Len() {
		return nil, errors.New("index out of range")
	}
	kzgCommitmentsProof, err := merkle_tree.MerkleProof(4, 11, b.getSchema(false)...)
	if err != nil {
		return nil, err
	}
	branch := b.BlobKzgCommitments.ElementProof(index)
	return append(branch, kzgCommitmentsProof...), nil
}

func (b *BeaconBody) KzgCommitmentsInclusionProof() ([][32]byte, error) {
	// [Modified in Gloas:EIP7732] BlobKzgCommitments not in BeaconBody for GLOAS
	if b.Version >= clparams.GloasVersion {
		return nil, errors.New("kzg commitments inclusion proof not available for GLOAS blocks; use SignedExecutionPayloadBid")
	}
	return merkle_tree.MerkleProof(4, 11, b.getSchema(false)...)
}

type requiredBodyField struct {
	name   string
	isNull bool
}

// rejectNullBodyFields expects decoding targets to preallocate every required
// field, so a nil field after decoding means an explicit JSON null, while an
// omitted key keeps its preallocated value.
func rejectNullBodyFields(body string, fields ...requiredBodyField) error {
	for _, field := range fields {
		if field.isNull {
			return fmt.Errorf("%s contains null %s", body, field.name)
		}
	}
	return nil
}

// MarshalJSON omits fields unavailable before Bellatrix or removed in Heze and PQ.
func (b *BeaconBody) MarshalJSON() ([]byte, error) {
	body := *b
	if !body.Version.HasSyncCommittee() {
		body.SyncAggregate = nil
	}
	if body.Version < clparams.BellatrixVersion {
		body.ExecutionPayload = nil
	}
	if body.Version < clparams.CapellaVersion {
		body.ExecutionChanges = nil
	}
	if body.Version < clparams.DenebVersion {
		body.BlobKzgCommitments = nil
	}
	if body.Version >= clparams.IzarVersion {
		body.ExecutionChanges, body.PayloadAttestations = nil, nil
	}
	b = &body
	type plain BeaconBody
	if !b.Version.IsHezeLineage() {
		return json.Marshal((*plain)(b))
	}
	// The outer fields shadow the embedded fields of the same JSON name.
	out := struct {
		*plain
		RandaoReveal   any                                  `json:"randao_reveal"`
		Eth1Data       *Eth1Data                            `json:"eth1_data,omitempty"`
		Deposits       *solid.ListSSZ[*Deposit]             `json:"deposits,omitempty"`
		VoluntaryExits *solid.ListSSZ[*SignedVoluntaryExit] `json:"voluntary_exits,omitempty"`
	}{plain: (*plain)(b), RandaoReveal: b.RandaoReveal, VoluntaryExits: b.VoluntaryExits}
	if b.Version >= clparams.IzarVersion {
		out.RandaoReveal, out.VoluntaryExits = b.VRFProof, nil
	}
	return json.Marshal(out)
}

func unmarshalIzarBodyLists(
	slashings *solid.ListSSZ[*AttesterSlashing],
	attestations *solid.ListSSZ[*solid.Attestation],
	rawSlashings []json.RawMessage,
	rawAttestations []json.RawMessage,
	version clparams.StateVersion,
	cfg *clparams.BeaconChainConfig,
) error {
	if len(rawSlashings) > slashings.Cap() {
		return fmt.Errorf("attester slashings exceed limit: %d > %d", len(rawSlashings), slashings.Cap())
	}
	for i, raw := range rawSlashings {
		slashing := &AttesterSlashing{
			Attestation_1: NewIndexedAttestationWithConfig(version, cfg),
			Attestation_2: NewIndexedAttestationWithConfig(version, cfg),
		}
		if err := json.Unmarshal(raw, slashing); err != nil {
			return fmt.Errorf("attester slashing %d: %w", i, err)
		}
		slashings.Append(slashing)
	}
	if len(rawAttestations) > attestations.Cap() {
		return fmt.Errorf("attestations exceed limit: %d > %d", len(rawAttestations), attestations.Cap())
	}
	for i, raw := range rawAttestations {
		att := &solid.Attestation{}
		att.SetVersion(version)
		if cfg != nil {
			att.AggregationBits = solid.NewBitList(0, int(cfg.MaxCommitteesPerSlot*cfg.MaxValidatorsPerCommittee))
		}
		if err := json.Unmarshal(raw, att); err != nil {
			return fmt.Errorf("attestation %d: %w", i, err)
		}
		attestations.Append(att)
	}
	return nil
}

func (b *BeaconBody) UnmarshalJSON(buf []byte) error {
	limits := beaconBodyLimitsForConfig(b.beaconCfg, b.Version)
	ptcSize := clparams.MaxPtcSize
	if b.beaconCfg != nil && b.beaconCfg.PtcSize > 0 {
		ptcSize = b.beaconCfg.PtcSize
	}

	var tmp struct {
		RandaoReveal       json.RawMessage                             `json:"randao_reveal"`
		Eth1Data           *Eth1Data                                   `json:"eth1_data"`
		Graffiti           common.Hash                                 `json:"graffiti"`
		ProposerSlashings  *solid.ListSSZ[*ProposerSlashing]           `json:"proposer_slashings"`
		AttesterSlashings  *solid.ListSSZ[*AttesterSlashing]           `json:"attester_slashings"`
		Attestations       *solid.ListSSZ[*solid.Attestation]          `json:"attestations"`
		Deposits           *solid.ListSSZ[*Deposit]                    `json:"deposits"`
		VoluntaryExits     *solid.ListSSZ[*SignedVoluntaryExit]        `json:"voluntary_exits"`
		SyncAggregate      *SyncAggregate                              `json:"sync_aggregate,omitempty"`
		ExecutionPayload   *Eth1Block                                  `json:"execution_payload,omitempty"`
		ExecutionChanges   *solid.ListSSZ[*SignedBLSToExecutionChange] `json:"bls_to_execution_changes,omitempty"`
		BlobKzgCommitments *solid.ListSSZ[*KZGCommitment]              `json:"blob_kzg_commitments,omitempty"`
		ExecutionRequests  *ExecutionRequests                          `json:"execution_requests,omitempty"`
		// [New in Gloas:EIP7732]
		SignedExecutionPayloadBid *SignedExecutionPayloadBid          `json:"signed_execution_payload_bid,omitempty"`
		PayloadAttestations       *solid.ListSSZ[*PayloadAttestation] `json:"payload_attestations,omitempty"`
		ParentExecutionRequests   *ExecutionRequests                  `json:"parent_execution_requests,omitempty"`
	}
	tmp.Eth1Data = &Eth1Data{}
	if b.Version.HasSyncCommittee() {
		tmp.SyncAggregate = newSyncAggregateForConfig(b.beaconCfg)
	}
	tmp.ProposerSlashings = solid.NewStaticListSSZ[*ProposerSlashing](limits.proposerSlashings, 416)
	tmp.AttesterSlashings = solid.NewDynamicListSSZ[*AttesterSlashing](limits.attesterSlashings)
	tmp.Attestations = solid.NewDynamicListSSZ[*solid.Attestation](limits.attestations)
	tmp.Deposits = solid.NewStaticListSSZ[*Deposit](limits.deposits, 1240)
	tmp.VoluntaryExits = solid.NewStaticListSSZ[*SignedVoluntaryExit](limits.voluntaryExits, 112)
	tmp.ExecutionChanges = solid.NewStaticListSSZ[*SignedBLSToExecutionChange](limits.executionChanges, 172)
	// [Modified in Gloas:EIP7732] Only initialize pre-GLOAS fields when needed
	if b.Version < clparams.GloasVersion {
		tmp.BlobKzgCommitments = solid.NewStaticListSSZ[*KZGCommitment](MaxBlobCommitmentsForConfig(b.beaconCfg), 48)
		tmp.ExecutionRequests = NewExecutionRequestsWithVersion(b.beaconCfg, b.Version)
		tmp.ExecutionPayload = NewEth1Block(b.Version, b.beaconCfg)
	}
	// [New in Gloas:EIP7732] Initialize GLOAS fields
	if b.Version >= clparams.GloasVersion {
		tmp.ProposerSlashings = solid.NewStaticProgressiveListSSZ[*ProposerSlashing](limits.proposerSlashings, proposerSlashingSize(b.Version))
		tmp.AttesterSlashings = solid.NewDynamicProgressiveListSSZ[*AttesterSlashing](limits.attesterSlashings)
		tmp.Attestations = solid.NewDynamicProgressiveListSSZ[*solid.Attestation](limits.attestations)
		tmp.Deposits = newGloasDeposits()
		tmp.VoluntaryExits = solid.NewStaticProgressiveListSSZ[*SignedVoluntaryExit](limits.voluntaryExits, 112)
		tmp.ExecutionChanges = solid.NewStaticProgressiveListSSZ[*SignedBLSToExecutionChange](limits.executionChanges, 172)
		tmp.SignedExecutionPayloadBid = &SignedExecutionPayloadBid{
			Message: &ExecutionPayloadBid{
				BlobKzgCommitments: *solid.NewStaticProgressiveListSSZ[*KZGCommitment](MaxBlobCommitmentsForConfig(b.beaconCfg), 48),
			},
			pq: b.Version >= clparams.IzarVersion,
		}
		tmp.PayloadAttestations = solid.NewStaticProgressiveListSSZ[*PayloadAttestation](maxPayloadAttestationsForConfig(b.beaconCfg), PayloadAttestationSSZSizeWithPtcSize(ptcSize))
		tmp.ParentExecutionRequests = NewExecutionRequestsWithVersion(b.beaconCfg, b.Version)
	}

	isHeze := b.Version.IsHezeLineage()
	if isHeze {
		// A presence check, because a null value would leave a typed field unchanged.
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(buf, &fields); err != nil {
			return err
		}
		removed := []string{"eth1_data", "deposits"}
		if b.Version >= clparams.IzarVersion {
			removed = append(removed, "voluntary_exits", "sync_aggregate", "bls_to_execution_changes", "payload_attestations")
		}
		for field := range fields {
			// encoding/json matches field names without case.
			if i := slices.IndexFunc(removed, func(name string) bool { return strings.EqualFold(name, field) }); i >= 0 {
				return fmt.Errorf("%s beacon body contains removed field %s", b.Version, removed[i])
			}
		}
	}

	if b.Version >= clparams.IzarVersion {
		var raw struct {
			AttesterSlashings *[]json.RawMessage `json:"attester_slashings"`
			Attestations      *[]json.RawMessage `json:"attestations"`
		}
		if err := json.Unmarshal(buf, &raw); err != nil {
			return err
		}
		if raw.AttesterSlashings == nil {
			return errors.New("beacon body contains null attester slashings")
		}
		if raw.Attestations == nil {
			return errors.New("beacon body contains null attestations")
		}
		if err := unmarshalIzarBodyLists(tmp.AttesterSlashings, tmp.Attestations, *raw.AttesterSlashings, *raw.Attestations, b.Version, b.beaconCfg); err != nil {
			return err
		}
		var noLists struct {
			RandaoReveal              json.RawMessage                   `json:"randao_reveal,omitempty"`
			Graffiti                  common.Hash                       `json:"graffiti"`
			ProposerSlashings         *solid.ListSSZ[*ProposerSlashing] `json:"proposer_slashings"`
			SignedExecutionPayloadBid *SignedExecutionPayloadBid        `json:"signed_execution_payload_bid,omitempty"`
			ParentExecutionRequests   *ExecutionRequests                `json:"parent_execution_requests,omitempty"`
		}
		noLists.ProposerSlashings = tmp.ProposerSlashings
		noLists.SignedExecutionPayloadBid = tmp.SignedExecutionPayloadBid
		noLists.ParentExecutionRequests = tmp.ParentExecutionRequests
		if err := json.Unmarshal(buf, &noLists); err != nil {
			return err
		}
		tmp.RandaoReveal = noLists.RandaoReveal
		tmp.Graffiti = noLists.Graffiti
		tmp.ProposerSlashings = noLists.ProposerSlashings
		tmp.SignedExecutionPayloadBid = noLists.SignedExecutionPayloadBid
		tmp.ParentExecutionRequests = noLists.ParentExecutionRequests
	} else if err := json.Unmarshal(buf, &tmp); err != nil {
		return err
	}
	if err := rejectNullBodyFields("beacon body",
		requiredBodyField{"eth1 data", !isHeze && tmp.Eth1Data == nil},
		requiredBodyField{"proposer slashings", tmp.ProposerSlashings == nil},
		requiredBodyField{"attester slashings", tmp.AttesterSlashings == nil},
		requiredBodyField{"attestations", tmp.Attestations == nil},
		requiredBodyField{"deposits", !isHeze && tmp.Deposits == nil},
		requiredBodyField{"voluntary exits", tmp.VoluntaryExits == nil},
		requiredBodyField{"sync aggregate", b.Version.HasSyncCommittee() && tmp.SyncAggregate == nil},
		requiredBodyField{"execution payload", b.Version >= clparams.BellatrixVersion && b.Version < clparams.GloasVersion && tmp.ExecutionPayload == nil},
		requiredBodyField{"bls to execution changes", b.Version >= clparams.CapellaVersion && tmp.ExecutionChanges == nil},
		requiredBodyField{"blob kzg commitments", b.Version >= clparams.DenebVersion && b.Version < clparams.GloasVersion && tmp.BlobKzgCommitments == nil},
		requiredBodyField{"execution requests", b.Version >= clparams.ElectraVersion && b.Version < clparams.GloasVersion && tmp.ExecutionRequests == nil},
	); err != nil {
		return err
	}
	if b.Version >= clparams.GloasVersion {
		if tmp.SignedExecutionPayloadBid == nil || tmp.SignedExecutionPayloadBid.Message == nil {
			return errors.New("gloas beacon body contains a null execution payload bid")
		}
		if err := solid.RangeErr(&tmp.SignedExecutionPayloadBid.Message.BlobKzgCommitments, func(i int, commitment *KZGCommitment, _ int) error {
			if commitment == nil {
				return fmt.Errorf("blob KZG commitment %d is null", i)
			}
			return nil
		}); err != nil {
			return err
		}
		if tmp.PayloadAttestations == nil {
			return errors.New("gloas beacon body contains null payload attestations")
		}
		if err := solid.RangeErr(tmp.PayloadAttestations, func(i int, attestation *PayloadAttestation, _ int) error {
			if attestation == nil || attestation.AggregationBits == nil || attestation.Data == nil {
				return fmt.Errorf("payload attestation %d is incomplete", i)
			}
			if err := attestation.AggregationBits.ValidateSize(int(ptcSize)); err != nil {
				return fmt.Errorf("payload attestation %d aggregation bits: %w", i, err)
			}
			return nil
		}); err != nil {
			return err
		}
		if tmp.ParentExecutionRequests == nil {
			return errors.New("gloas beacon body contains null parent execution requests")
		}
	}
	if err := solid.RangeErr(tmp.AttesterSlashings, func(i int, slashing *AttesterSlashing, _ int) error {
		if err := slashing.setVersionAndValidate(b.Version, b.beaconCfg); err != nil {
			return fmt.Errorf("attester slashing %d: %w", i, err)
		}
		return nil
	}); err != nil {
		return err
	}
	tmp.Attestations.Range(func(_ int, att *solid.Attestation, _ int) bool {
		att.SetVersion(b.Version)
		return true
	})
	if b.beaconCfg != nil && b.Version.AfterOrEqual(clparams.ElectraVersion) {
		if err := solid.RangeErr(tmp.Attestations, func(_ int, att *solid.Attestation, _ int) error {
			return att.ValidateForConfig(b.beaconCfg, b.Version)
		}); err != nil {
			return err
		}
	}
	var randaoReveal common.Bytes96
	var vrfProof *VRFProof
	if b.Version >= clparams.IzarVersion {
		vrfProof = &VRFProof{}
		if err := json.Unmarshal(tmp.RandaoReveal, vrfProof); err != nil {
			return fmt.Errorf("pq beacon body randao_reveal: %w", err)
		}
	} else if tmp.RandaoReveal != nil {
		if err := json.Unmarshal(tmp.RandaoReveal, &randaoReveal); err != nil {
			return err
		}
	}

	b.RandaoReveal = randaoReveal
	b.VRFProof = vrfProof
	b.Graffiti = tmp.Graffiti
	b.ProposerSlashings = tmp.ProposerSlashings
	b.AttesterSlashings = tmp.AttesterSlashings
	b.Attestations = tmp.Attestations
	b.Eth1Data = tmp.Eth1Data
	b.Deposits = tmp.Deposits
	b.VoluntaryExits = tmp.VoluntaryExits
	b.SyncAggregate = tmp.SyncAggregate
	b.ExecutionChanges = tmp.ExecutionChanges

	// [Modified in Gloas:EIP7732] Version-specific field assignment
	if b.Version < clparams.GloasVersion {
		b.ExecutionPayload = tmp.ExecutionPayload
		b.BlobKzgCommitments = tmp.BlobKzgCommitments
		if b.Version >= clparams.ElectraVersion {
			b.ExecutionRequests = tmp.ExecutionRequests
		}
	}
	// [New in Gloas:EIP7732]
	if b.Version >= clparams.GloasVersion {
		b.SignedExecutionPayloadBid = tmp.SignedExecutionPayloadBid
		b.PayloadAttestations = tmp.PayloadAttestations
		b.ParentExecutionRequests = tmp.ParentExecutionRequests
	}
	return nil
}

func (b *BeaconBody) GetPayloadHeader() (*Eth1Header, error) {
	// [Modified in Gloas:EIP7732] ExecutionPayload not present in GLOAS blocks
	if b.Version >= clparams.GloasVersion || b.ExecutionPayload == nil {
		return nil, errors.New("execution payload not available for GLOAS blocks")
	}
	return b.ExecutionPayload.PayloadHeader()
}

func (b *BeaconBody) GetVRFProof() []byte {
	if b.VRFProof == nil {
		return nil
	}
	return b.VRFProof[:]
}

func (b *BeaconBody) GetRandaoReveal() common.Bytes96 {
	return b.RandaoReveal
}

func (b *BeaconBody) GetEth1Data() *Eth1Data {
	return b.Eth1Data
}

func (b *BeaconBody) GetSyncAggregate() *SyncAggregate {
	return b.SyncAggregate
}

func (b *BeaconBody) GetProposerSlashings() *solid.ListSSZ[*ProposerSlashing] {
	return b.ProposerSlashings
}

func (b *BeaconBody) GetAttesterSlashings() *solid.ListSSZ[*AttesterSlashing] {
	return b.AttesterSlashings
}

func (b *BeaconBody) GetAttestations() *solid.ListSSZ[*solid.Attestation] {
	return b.Attestations
}

func (b *BeaconBody) GetDeposits() *solid.ListSSZ[*Deposit] {
	return b.Deposits
}

func (b *BeaconBody) GetVoluntaryExits() *solid.ListSSZ[*SignedVoluntaryExit] {
	return b.VoluntaryExits
}

func (b *BeaconBody) GetBlobKzgCommitments() *solid.ListSSZ[*KZGCommitment] {
	// [Modified in Gloas:EIP7732] In GLOAS, blob_kzg_commitments moved to signed_execution_payload_bid.message
	if b.Version >= clparams.GloasVersion {
		if b.SignedExecutionPayloadBid != nil && b.SignedExecutionPayloadBid.Message != nil {
			return &b.SignedExecutionPayloadBid.Message.BlobKzgCommitments
		}
		return nil
	}
	return b.BlobKzgCommitments
}

func (b *BeaconBody) GetExecutionChanges() *solid.ListSSZ[*SignedBLSToExecutionChange] {
	return b.ExecutionChanges
}

func (b *BeaconBody) GetExecutionRequests() *ExecutionRequests {
	return b.ExecutionRequests
}

func (b *BeaconBody) GetSignedExecutionPayloadBid() *SignedExecutionPayloadBid {
	return b.SignedExecutionPayloadBid
}

func (b *BeaconBody) GetPayloadAttestations() *solid.ListSSZ[*PayloadAttestation] {
	return b.PayloadAttestations
}

func (b *BeaconBody) GetParentExecutionRequests() *ExecutionRequests {
	if b.Version >= clparams.GloasVersion {
		return b.ParentExecutionRequests
	}
	return nil
}

func (b *BeaconBody) GetExecutionRequestsList() []hexutil.Bytes {
	requestsList := GetExecutionRequestsList(b.beaconCfg, b.ExecutionRequests)
	if b.Version >= clparams.ElectraVersion && requestsList == nil {
		return []hexutil.Bytes{}
	}
	return requestsList
}

func GetExecutionRequestsList(beaconCfg *clparams.BeaconChainConfig, r *ExecutionRequests) []hexutil.Bytes {
	if r == nil {
		return nil
	}
	ret := []hexutil.Bytes{}
	appendRequests := func(typ byte, requests ssz.EncodableSSZ) bool {
		encoded, err := requests.EncodeSSZ([]byte{})
		if err != nil {
			log.Warn("Error encoding execution requests", "type", typ, "err", err)
			return false
		}
		if len(encoded) > 0 {
			ret = append(ret, append(hexutil.Bytes{typ}, encoded...))
		}
		return true
	}
	if r.Deposits != nil && !appendRequests(byte(beaconCfg.DepositRequestType), r.Deposits) {
		return nil
	}
	if r.Withdrawals != nil && !appendRequests(byte(beaconCfg.WithdrawalRequestType), r.Withdrawals) {
		return nil
	}
	if r.Consolidations != nil && !appendRequests(byte(beaconCfg.ConsolidationRequestType), r.Consolidations) {
		return nil
	}
	if r.effectiveVersion() >= clparams.GloasVersion {
		if r.BuilderDeposits != nil && !appendRequests(byte(beaconCfg.BuilderDepositRequestType), r.BuilderDeposits) {
			return nil
		}
		if r.BuilderExits != nil && !appendRequests(byte(beaconCfg.BuilderExitRequestType), r.BuilderExits) {
			return nil
		}
	}
	if r.isHeze() {
		if r.ValidatorPQRegistrations != nil && !appendRequests(byte(beaconCfg.ValidatorPQRegistrationRequestType), r.ValidatorPQRegistrations) {
			return nil
		}
		if r.BuilderPQRegistrations != nil && !appendRequests(byte(beaconCfg.BuilderPQRegistrationRequestType), r.BuilderPQRegistrations) {
			return nil
		}
	}
	return ret
}

type DenebBeaconBlock struct {
	Block     *BeaconBlock              `json:"block"`
	KZGProofs *solid.ListSSZ[*KZGProof] `json:"kzg_proofs"`
	Blobs     *solid.ListSSZ[*Blob]     `json:"blobs"`
}

func NewDenebBeaconBlock(beaconCfg *clparams.BeaconChainConfig, version clparams.StateVersion, slot uint64) *DenebBeaconBlock {
	maxBlobsPerBlock := int(beaconCfg.MaxBlobsPerBlockByVersion(version))
	if version >= clparams.FuluVersion {
		maxBlobsPerBlock = int(beaconCfg.GetBlobParameters(slot / beaconCfg.SlotsPerEpoch).MaxBlobsPerBlock)
	}
	b := &DenebBeaconBlock{
		Block:     NewBeaconBlock(beaconCfg, version),
		KZGProofs: solid.NewStaticListSSZ[*KZGProof](maxBlobsPerBlock, BYTES_KZG_PROOF),
		Blobs:     solid.NewStaticListSSZ[*Blob](maxBlobsPerBlock, int(BYTES_PER_BLOB)),
	}
	return b
}

func (b *DenebBeaconBlock) EncodeSSZ(buf []byte) ([]byte, error) {
	return ssz2.MarshalSSZ(buf, b.Block, b.KZGProofs, b.Blobs)
}

func (b *DenebBeaconBlock) DecodeSSZ(buf []byte, version int) error {
	return ssz2.UnmarshalSSZ(buf, version, b.Block, b.KZGProofs, b.Blobs)
}

func (b *DenebBeaconBlock) EncodingSizeSSZ() int {
	return b.Block.EncodingSizeSSZ() + b.KZGProofs.EncodingSizeSSZ() + b.Blobs.EncodingSizeSSZ()
}

func (b *DenebBeaconBlock) Clone() clonable.Clonable {
	return &DenebBeaconBlock{}
}

func (b *DenebBeaconBlock) Static() bool {
	// it's variable size
	return false
}

func (b *DenebBeaconBlock) Version() clparams.StateVersion {
	return b.Block.Version()
}

func (b *DenebBeaconBlock) GetSlot() uint64 {
	return b.Block.GetSlot()
}

func (b *DenebBeaconBlock) GetProposerIndex() uint64 {
	return b.Block.GetProposerIndex()
}

func (b *DenebBeaconBlock) GetParentRoot() common.Hash {
	return b.Block.GetParentRoot()
}

func (b *DenebBeaconBlock) GetBody() GenericBeaconBody {
	return b.Block.Body
}

type DenebSignedBeaconBlock struct {
	SignedBlock *SignedBeaconBlock        `json:"signed_block"`
	KZGProofs   *solid.ListSSZ[*KZGProof] `json:"kzg_proofs"`
	Blobs       *solid.ListSSZ[*Blob]     `json:"blobs"`
}

func NewDenebSignedBeaconBlock(beaconCfg *clparams.BeaconChainConfig, version clparams.StateVersion) *DenebSignedBeaconBlock {
	if version < clparams.DenebVersion {
		log.Warn("DenebSignedBeaconBlock: version is not after DenebVersion")
		return nil
	}

	maxBlobCommitments := MaxBlobsCommittmentsPerBlock
	if beaconCfg != nil && beaconCfg.MaxBlobCommittmentsPerBlock > 0 {
		maxBlobCommitments = int(beaconCfg.MaxBlobCommittmentsPerBlock)
	}
	b := &DenebSignedBeaconBlock{
		SignedBlock: NewSignedBeaconBlock(beaconCfg, version),
		KZGProofs:   solid.NewStaticListSSZ[*KZGProof](maxBlobCommitments*int(beaconCfg.NumberOfColumns), BYTES_KZG_PROOF),
		Blobs:       solid.NewStaticListSSZ[*Blob](maxBlobCommitments, int(BYTES_PER_BLOB)),
	}
	return b
}

func (b *DenebSignedBeaconBlock) EncodeSSZ(buf []byte) ([]byte, error) {
	return ssz2.MarshalSSZ(buf, b.SignedBlock, b.KZGProofs, b.Blobs)
}

func (b *DenebSignedBeaconBlock) DecodeSSZ(buf []byte, version int) error {
	return ssz2.UnmarshalSSZ(buf, version, b.SignedBlock, b.KZGProofs, b.Blobs)
}

func (b *DenebSignedBeaconBlock) EncodingSizeSSZ() int {
	return b.SignedBlock.EncodingSizeSSZ() + b.KZGProofs.EncodingSizeSSZ() + b.Blobs.EncodingSizeSSZ()
}

func (b *DenebSignedBeaconBlock) Clone() clonable.Clonable {
	return &DenebSignedBeaconBlock{}
}

func (b *DenebSignedBeaconBlock) Static() bool {
	// it's variable size
	return false
}

// BlockSignature implements ColumnSyncableSignedBlock.
func (b *SignedBeaconBlock) BlockSignature() common.Bytes96 {
	return b.Signature
}
