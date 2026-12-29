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
	"encoding/json"
	"errors"
	"fmt"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/merkle_tree"
	ssz2 "github.com/erigontech/erigon/cl/ssz"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/clonable"
	"github.com/erigontech/erigon/common/ssz"
)

// make sure that the type implements the interface ssz2.ObjectSSZ
var (
	_ ssz2.HashableSizedObjectSSZ = (*BlindedBeaconBody)(nil)
	_ ssz2.HashableSizedObjectSSZ = (*BlindedBeaconBlock)(nil)
	_ ssz.EncodableSSZ            = (*SignedBlindedBeaconBlock)(nil)

	_ GenericBeaconBlock = (*BlindedBeaconBlock)(nil)
	_ GenericBeaconBody  = (*BlindedBeaconBody)(nil)
)

var (
	errAttestationsAcrossElectra  = errors.New("attestations cannot change layout across the Electra fork")
	errAttesterSlashingsOverLimit = errors.New("attester slashings exceed the target fork limits")
)

// Definitions of SignedBlindedBeaconBlock
// SignedBlindedBeaconBlock contains a signature and a BlindedBeaconBlock.
type SignedBlindedBeaconBlock struct {
	Signature common.Bytes96      `json:"signature"`
	Block     *BlindedBeaconBlock `json:"message"`
}

func NewSignedBlindedBeaconBlock(beaconCfg *clparams.BeaconChainConfig, version clparams.StateVersion) *SignedBlindedBeaconBlock {
	return &SignedBlindedBeaconBlock{
		Signature: common.Bytes96{},
		Block:     NewBlindedBeaconBlock(beaconCfg, version),
	}
}

func (b *SignedBlindedBeaconBlock) SignedBeaconBlockHeader() *SignedBeaconBlockHeader {
	bodyRoot, err := b.Block.Body.HashSSZ()
	if err != nil {
		panic(err)
	}
	return &SignedBeaconBlockHeader{
		Signature: b.Signature,
		Header: &BeaconBlockHeader{
			Slot:          b.Block.Slot,
			ProposerIndex: b.Block.ProposerIndex,
			ParentRoot:    b.Block.ParentRoot,
			Root:          b.Block.StateRoot,
			BodyRoot:      bodyRoot,
		},
	}
}

func (b *SignedBlindedBeaconBlock) Clone() clonable.Clonable {
	return NewSignedBlindedBeaconBlock(b.Block.Body.beaconCfg, b.Version())
}

func (b *SignedBlindedBeaconBlock) Unblind(blockPayload *Eth1Block) (*SignedBeaconBlock, error) {
	if b == nil {
		return nil, errors.New("nil block")
	}
	// check root
	blindedRoot := b.Block.Body.ExecutionPayload.StateRoot
	payloadRoot := blockPayload.StateRoot
	if blindedRoot != payloadRoot {
		return nil, fmt.Errorf("root mismatch: %s != %s", blindedRoot, payloadRoot)
	}

	signedBeaconBlock := b.Full(blockPayload.Transactions, blockPayload.Withdrawals)
	return signedBeaconBlock, nil
}

func (b *SignedBlindedBeaconBlock) EncodeSSZ(buf []byte) ([]byte, error) {
	return ssz2.MarshalSSZ(buf, b.Block, b.Signature[:])
}

func (b *SignedBlindedBeaconBlock) EncodingSizeSSZ() int {
	if b.Block == nil {
		return 100
	}
	return 100 + b.Block.EncodingSizeSSZ()
}

func (b *SignedBlindedBeaconBlock) DecodeSSZ(buf []byte, s int) error {
	return ssz2.UnmarshalSSZ(buf, s, b.Block, b.Signature[:])
}

func (b *SignedBlindedBeaconBlock) HashSSZ() ([32]byte, error) {
	return merkle_tree.HashTreeRoot(b.Block, b.Signature[:])
}

func (b *SignedBlindedBeaconBlock) Version() clparams.StateVersion {
	return b.Block.Body.Version
}

func (b *SignedBlindedBeaconBlock) Full(txs *solid.TransactionsSSZ, withdrawals *solid.ListSSZ[*Withdrawal]) *SignedBeaconBlock {
	return &SignedBeaconBlock{
		Signature: b.Signature,
		Block:     b.Block.Full(txs, withdrawals),
	}
}

// GetSlot returns the slot of the inner block.
// Implements ColumnSyncableSignedBlock interface.
func (b *SignedBlindedBeaconBlock) GetSlot() uint64 {
	return b.Block.Slot
}

// BlockHashSSZ returns the hash of the inner block (not the signed block).
// Implements ColumnSyncableSignedBlock interface.
func (b *SignedBlindedBeaconBlock) BlockHashSSZ() ([32]byte, error) {
	return b.Block.HashSSZ()
}

// GetBlobKzgCommitments returns blob KZG commitments from the block body.
// Implements ColumnSyncableSignedBlock interface.
// Note: BlindedBeaconBlock cannot exist for GLOAS (Blinded() returns error),
// so this always returns the pre-GLOAS commitments.
func (b *SignedBlindedBeaconBlock) GetBlobKzgCommitments() *solid.ListSSZ[*KZGCommitment] {
	return b.Block.Body.GetBlobKzgCommitments()
}

// Definitions of BlindedBeaconBlock
type BlindedBeaconBlock struct {
	Slot          uint64             `json:"slot,string"`
	ProposerIndex uint64             `json:"proposer_index,string"`
	ParentRoot    common.Hash        `json:"parent_root"`
	StateRoot     common.Hash        `json:"state_root"`
	Body          *BlindedBeaconBody `json:"body"`
}

func NewBlindedBeaconBlock(beaconCfg *clparams.BeaconChainConfig, version clparams.StateVersion) *BlindedBeaconBlock {
	return &BlindedBeaconBlock{
		Body: NewBlindedBeaconBody(beaconCfg, version),
	}
}

func (b *BlindedBeaconBlock) Full(txs *solid.TransactionsSSZ, withdrawals *solid.ListSSZ[*Withdrawal]) *BeaconBlock {
	return &BeaconBlock{
		Slot:          b.Slot,
		ProposerIndex: b.ProposerIndex,
		ParentRoot:    b.ParentRoot,
		StateRoot:     b.StateRoot,
		Body:          b.Body.Full(txs, withdrawals),
	}
}

func (b *BlindedBeaconBlock) SetVersion(version clparams.StateVersion) error {
	return b.Body.SetVersion(version)
}

func (b *BlindedBeaconBlock) EncodeSSZ(buf []byte) (dst []byte, err error) {
	return ssz2.MarshalSSZ(buf, b.Slot, b.ProposerIndex, b.ParentRoot[:], b.StateRoot[:], b.Body)
}

func (b *BlindedBeaconBlock) EncodingSizeSSZ() int {
	if b.Body == nil {
		return 80
	}
	return 80 + b.Body.EncodingSizeSSZ()
}

func (b *BlindedBeaconBlock) DecodeSSZ(buf []byte, version int) error {
	return ssz2.UnmarshalSSZ(buf, version, &b.Slot, &b.ProposerIndex, b.ParentRoot[:], b.StateRoot[:], b.Body)
}

func (b *BlindedBeaconBlock) HashSSZ() ([32]byte, error) {
	return merkle_tree.HashTreeRoot(b.Slot, b.ProposerIndex, b.ParentRoot[:], b.StateRoot[:], b.Body)
}

func (*BlindedBeaconBlock) Static() bool {
	return false
}

func (b *BlindedBeaconBlock) Clone() clonable.Clonable {
	return NewBlindedBeaconBlock(b.Body.beaconCfg, b.Version())
}

func (b *BlindedBeaconBlock) Version() clparams.StateVersion {
	return b.Body.Version
}

func (b *BlindedBeaconBlock) GetProposerIndex() uint64 {
	return b.ProposerIndex
}

func (b *BlindedBeaconBlock) GetSlot() uint64 {
	return b.Slot
}

func (b *BlindedBeaconBlock) GetParentRoot() common.Hash {
	return b.ParentRoot
}

func (b *BlindedBeaconBlock) GetBody() GenericBeaconBody {
	return b.Body
}

// Definitions of BlindedBeaconBody
type BlindedBeaconBody struct {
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
	ExecutionPayload *Eth1Header `json:"execution_payload_header,omitempty"`
	// Withdrawals Diffs for Execution Layer
	ExecutionChanges *solid.ListSSZ[*SignedBLSToExecutionChange] `json:"bls_to_execution_changes,omitempty"`
	// The commitments for beacon chain blobs
	// With a max of 4 per block
	BlobKzgCommitments *solid.ListSSZ[*KZGCommitment] `json:"blob_kzg_commitments,omitempty"`
	ExecutionRequests  *ExecutionRequests             `json:"execution_requests,omitempty"`

	// The version of the beacon chain
	Version   clparams.StateVersion `json:"-"`
	beaconCfg *clparams.BeaconChainConfig
}

func NewBlindedBeaconBody(beaconCfg *clparams.BeaconChainConfig, version clparams.StateVersion) *BlindedBeaconBody {
	body := &BlindedBeaconBody{Version: version, beaconCfg: beaconCfg}
	body.ensureNilFields()
	return body
}

func (b *BlindedBeaconBody) MarshalJSON() ([]byte, error) {
	type bodyJSON BlindedBeaconBody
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
	if body.Version < clparams.ElectraVersion {
		body.ExecutionRequests = nil
	}
	return json.Marshal((*bodyJSON)(&body))
}

func (b *BlindedBeaconBody) UnmarshalJSON(buf []byte) error {
	if err := rejectFieldsOfOtherBodies(buf, b.Version, true); err != nil {
		return err
	}
	type bodyJSON BlindedBeaconBody
	if err := json.Unmarshal(buf, (*bodyJSON)(b)); err != nil {
		return err
	}
	if err := rejectNullBodyFields("blinded beacon body",
		requiredBodyField{"eth1 data", b.Eth1Data == nil},
		requiredBodyField{"proposer slashings", b.ProposerSlashings == nil},
		requiredBodyField{"attester slashings", b.AttesterSlashings == nil},
		requiredBodyField{"attestations", b.Attestations == nil},
		requiredBodyField{"deposits", b.Deposits == nil},
		requiredBodyField{"voluntary exits", b.VoluntaryExits == nil},
		requiredBodyField{"sync aggregate", b.Version.HasSyncCommittee() && b.SyncAggregate == nil},
		requiredBodyField{"execution payload header", b.Version >= clparams.BellatrixVersion && b.ExecutionPayload == nil},
		requiredBodyField{"bls to execution changes", b.Version >= clparams.CapellaVersion && b.ExecutionChanges == nil},
		requiredBodyField{"blob kzg commitments", b.Version >= clparams.DenebVersion && b.BlobKzgCommitments == nil},
		requiredBodyField{"execution requests", b.Version >= clparams.ElectraVersion && b.ExecutionRequests == nil},
	); err != nil {
		return err
	}
	return solid.RangeErr(b.AttesterSlashings, func(i int, slashing *AttesterSlashing, _ int) error {
		if err := slashing.setVersionAndValidate(b.Version, b.beaconCfg); err != nil {
			return fmt.Errorf("attester slashing %d: %w", i, err)
		}
		return nil
	})
}

func (b *BlindedBeaconBody) checkAttesterSlashings(version clparams.StateVersion) error {
	if b.AttesterSlashings == nil {
		return nil
	}
	if n, limit := b.AttesterSlashings.Len(), beaconBodyLimitsForConfig(b.beaconCfg, version).attesterSlashings; n > limit {
		return fmt.Errorf("%w: %d slashings > %d", errAttesterSlashingsOverLimit, n, limit)
	}
	limit := indexedAttestationLimit(version, b.beaconCfg)
	return solid.RangeErr(b.AttesterSlashings, func(i int, s *AttesterSlashing, _ int) error {
		for j, att := range []*IndexedAttestation{s.Attestation_1, s.Attestation_2} {
			if n := att.AttestingIndices.Length(); n > limit {
				return fmt.Errorf("%w: slashing %d attestation_%d: %d attesting indices > %d", errAttesterSlashingsOverLimit, i, j+1, n, limit)
			}
		}
		return nil
	})
}

func (b *BlindedBeaconBody) resetAttesterLists(version clparams.StateVersion) {
	limits := beaconBodyLimitsForConfig(b.beaconCfg, version)
	copyIndexed := func(src *IndexedAttestation) *IndexedAttestation {
		dst := NewIndexedAttestationWithConfig(version, b.beaconCfg)
		src.AttestingIndices.CopyTo(dst.AttestingIndices)
		dst.Data, dst.Signature = src.Data, src.Signature
		return dst
	}
	slashings := solid.NewDynamicListSSZ[*AttesterSlashing](limits.attesterSlashings)
	if b.AttesterSlashings != nil {
		for i := range b.AttesterSlashings.Len() {
			s := b.AttesterSlashings.Get(i)
			slashings.Append(&AttesterSlashing{Attestation_1: copyIndexed(s.Attestation_1), Attestation_2: copyIndexed(s.Attestation_2)})
		}
	}
	b.AttesterSlashings = slashings
	b.Attestations = solid.NewDynamicListSSZ[*solid.Attestation](limits.attestations)
}

// SetVersion rejects a change across Electra while the body holds attestations, because Electra changed the Attestation
// container and they cannot be converted without changing signed data. It also rejects attester slashings that do not
// fit the limits of the target fork.
func (b *BlindedBeaconBody) SetVersion(version clparams.StateVersion) error {
	if b.Version.AfterOrEqual(clparams.ElectraVersion) != version.AfterOrEqual(clparams.ElectraVersion) {
		if b.Attestations != nil && b.Attestations.Len() > 0 {
			return errAttestationsAcrossElectra
		}
		if err := b.checkAttesterSlashings(version); err != nil {
			return err
		}
		b.resetAttesterLists(version)
		if version < clparams.ElectraVersion {
			b.ExecutionRequests = nil
		} else if b.ExecutionRequests == nil && b.beaconCfg != nil {
			b.ExecutionRequests = NewExecutionRequestsWithVersion(b.beaconCfg, version)
		}
	} else if b.AttesterSlashings != nil {
		b.AttesterSlashings.Range(func(index int, slashing *AttesterSlashing, _ int) bool {
			slashing.SetVersionWithConfig(version, b.beaconCfg)
			b.AttesterSlashings.Set(index, slashing)
			return true
		})
	}
	b.Version = version
	if b.ExecutionPayload == nil {
		b.ExecutionPayload = NewEth1Header(version)
	} else {
		b.ExecutionPayload.SetVersion(version)
	}
	return nil
}

// ensureNilFields initializes any nil fields required for SSZ encoding/hashing.
func (b *BlindedBeaconBody) ensureNilFields() {
	limits := beaconBodyLimitsForConfig(b.beaconCfg, b.Version)
	if b.Eth1Data == nil {
		b.Eth1Data = &Eth1Data{}
	}
	if b.Version.HasSyncCommittee() && b.SyncAggregate == nil {
		b.SyncAggregate = newSyncAggregateForConfig(b.beaconCfg)
	}
	if b.ExecutionPayload == nil {
		b.ExecutionPayload = NewEth1Header(b.Version)
	}
	if b.ProposerSlashings == nil {
		b.ProposerSlashings = solid.NewStaticListSSZ[*ProposerSlashing](limits.proposerSlashings, 416)
	}
	if b.AttesterSlashings == nil {
		b.AttesterSlashings = solid.NewDynamicListSSZ[*AttesterSlashing](limits.attesterSlashings)
	}
	if b.Attestations == nil {
		b.Attestations = solid.NewDynamicListSSZ[*solid.Attestation](limits.attestations)
	}
	if b.Deposits == nil {
		b.Deposits = solid.NewStaticListSSZ[*Deposit](limits.deposits, 1240)
	}
	if b.VoluntaryExits == nil {
		b.VoluntaryExits = solid.NewStaticListSSZ[*SignedVoluntaryExit](limits.voluntaryExits, 112)
	}
	if b.ExecutionChanges == nil {
		b.ExecutionChanges = solid.NewStaticListSSZ[*SignedBLSToExecutionChange](limits.executionChanges, 172)
	}
	if b.BlobKzgCommitments == nil {
		b.BlobKzgCommitments = solid.NewStaticListSSZ[*KZGCommitment](MaxBlobCommitmentsForConfig(b.beaconCfg), 48)
	}
	if b.Version.AfterOrEqual(clparams.ElectraVersion) && b.ExecutionRequests == nil && b.beaconCfg != nil {
		b.ExecutionRequests = NewExecutionRequestsWithVersion(b.beaconCfg, b.Version)
	}
}

func (b *BlindedBeaconBody) EncodeSSZ(dst []byte) ([]byte, error) {
	b.ensureNilFields()
	return ssz2.MarshalSSZ(dst, b.getSchema(false)...)
}

func (b *BlindedBeaconBody) EncodingSizeSSZ() (size int) {
	b.ensureNilFields()

	size += b.ProposerSlashings.EncodingSizeSSZ()
	size += b.AttesterSlashings.EncodingSizeSSZ()
	size += b.Attestations.EncodingSizeSSZ()
	size += b.Deposits.EncodingSizeSSZ()
	size += b.VoluntaryExits.EncodingSizeSSZ()
	if b.Version >= clparams.BellatrixVersion {
		size += b.ExecutionPayload.EncodingSizeSSZ()
	}
	if b.Version >= clparams.CapellaVersion {
		size += b.ExecutionChanges.EncodingSizeSSZ()
	}
	if b.Version >= clparams.DenebVersion {
		size += b.BlobKzgCommitments.EncodingSizeSSZ()
	}
	if b.Version >= clparams.ElectraVersion {
		if b.ExecutionRequests != nil {
			size += b.ExecutionRequests.EncodingSizeSSZ()
		}
	}
	return
}

func (b *BlindedBeaconBody) DecodeSSZ(buf []byte, version int) error {
	if v := clparams.StateVersion(version); v != b.Version {
		*b = BlindedBeaconBody{Version: v, beaconCfg: b.beaconCfg}
	}
	b.ExecutionPayload = NewEth1Header(b.Version)
	b.ensureNilFields()

	if err := ssz2.UnmarshalSSZ(buf, version, slashingDecodeSchema(b.getSchema(false), b.beaconCfg)...); err != nil {
		return err
	}

	// Post-decode fixup: propagate preset-aware limits to decoded attestations.
	if b.beaconCfg != nil && b.Version.AfterOrEqual(clparams.ElectraVersion) {
		if err := solid.RangeErr(b.Attestations, func(_ int, att *solid.Attestation, _ int) error {
			return att.ValidateForConfig(b.beaconCfg, b.Version)
		}); err != nil {
			return err
		}
	}
	return nil
}

func (b *BlindedBeaconBody) HashSSZ() ([32]byte, error) {
	b.ensureNilFields()
	return merkle_tree.HashTreeRoot(b.getSchema(false)...)
}

func (b *BlindedBeaconBody) getSchema(storage bool) []any {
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

func (b *BlindedBeaconBody) SetBlobKzgCommitments(commitments *solid.ListSSZ[*KZGCommitment]) *BlindedBeaconBody {
	b.BlobKzgCommitments = commitments
	return b
}

func (b *BlindedBeaconBody) SetExecutionRequests(requests *ExecutionRequests) *BlindedBeaconBody {
	b.ExecutionRequests = requests
	return b
}

func (b *BlindedBeaconBody) Full(txs *solid.TransactionsSSZ, withdrawals *solid.ListSSZ[*Withdrawal]) *BeaconBody {
	// Recover the execution payload
	executionPayload := &Eth1Block{
		ParentHash:    b.ExecutionPayload.ParentHash,
		BlockNumber:   b.ExecutionPayload.BlockNumber,
		StateRoot:     b.ExecutionPayload.StateRoot,
		Time:          b.ExecutionPayload.Time,
		GasLimit:      b.ExecutionPayload.GasLimit,
		GasUsed:       b.ExecutionPayload.GasUsed,
		Extra:         b.ExecutionPayload.Extra,
		ReceiptsRoot:  b.ExecutionPayload.ReceiptsRoot,
		LogsBloom:     b.ExecutionPayload.LogsBloom,
		BaseFeePerGas: b.ExecutionPayload.BaseFeePerGas,
		BlockHash:     b.ExecutionPayload.BlockHash,
		BlobGasUsed:   b.ExecutionPayload.BlobGasUsed,
		ExcessBlobGas: b.ExecutionPayload.ExcessBlobGas,
		FeeRecipient:  b.ExecutionPayload.FeeRecipient,
		PrevRandao:    b.ExecutionPayload.PrevRandao,
		Transactions:  txs,
		Withdrawals:   withdrawals,
		SlotNumber:    b.ExecutionPayload.SlotNumber,
		version:       b.ExecutionPayload.version,
		beaconCfg:     b.beaconCfg,
	}
	if b.ExecutionPayload.version >= clparams.GloasVersion {
		executionPayload.BlockAccessList = solid.NewByteListSSZ(b.beaconCfg.MaxBytesPerTransaction)
	}

	return &BeaconBody{
		RandaoReveal:       b.RandaoReveal,
		Eth1Data:           b.Eth1Data,
		Graffiti:           b.Graffiti,
		ProposerSlashings:  b.ProposerSlashings,
		AttesterSlashings:  b.AttesterSlashings,
		Attestations:       b.Attestations,
		Deposits:           b.Deposits,
		VoluntaryExits:     b.VoluntaryExits,
		SyncAggregate:      b.SyncAggregate,
		ExecutionPayload:   executionPayload,
		ExecutionChanges:   b.ExecutionChanges,
		BlobKzgCommitments: b.BlobKzgCommitments,
		ExecutionRequests:  b.ExecutionRequests,
		Version:            b.Version,
		beaconCfg:          b.beaconCfg,
	}
}

func (*BlindedBeaconBody) Static() bool {
	return false
}

func (b *BlindedBeaconBody) Clone() clonable.Clonable {
	return NewBlindedBeaconBody(b.beaconCfg, b.Version)
}

func (b *BlindedBeaconBody) ExecutionPayloadMerkleProof() ([][32]byte, error) {
	return merkle_tree.MerkleProof(4, 9, b.getSchema(false)...)
}

func (b *BlindedBeaconBody) KzgCommitmentMerkleProof(index int) ([][32]byte, error) {
	if b.BlobKzgCommitments == nil || index >= b.BlobKzgCommitments.Len() {
		return nil, errors.New("index out of range")
	}
	kzgCommitmentsProof, err := merkle_tree.MerkleProof(4, 11, b.getSchema(false)...)
	if err != nil {
		return nil, err
	}
	return append(b.BlobKzgCommitments.ElementProof(index), kzgCommitmentsProof...), nil
}

func (b *BlindedBeaconBody) GetPayloadHeader() (*Eth1Header, error) {
	return b.ExecutionPayload, nil
}

func (b *BlindedBeaconBody) GetRandaoReveal() common.Bytes96 {
	return b.RandaoReveal
}

func (b *BlindedBeaconBody) GetEth1Data() *Eth1Data {
	return b.Eth1Data
}

func (b *BlindedBeaconBody) GetSyncAggregate() *SyncAggregate {
	return b.SyncAggregate
}

func (b *BlindedBeaconBody) GetProposerSlashings() *solid.ListSSZ[*ProposerSlashing] {
	return b.ProposerSlashings
}

func (b *BlindedBeaconBody) GetAttesterSlashings() *solid.ListSSZ[*AttesterSlashing] {
	return b.AttesterSlashings
}

func (b *BlindedBeaconBody) GetAttestations() *solid.ListSSZ[*solid.Attestation] {
	return b.Attestations
}

func (b *BlindedBeaconBody) GetDeposits() *solid.ListSSZ[*Deposit] {
	return b.Deposits
}

func (b *BlindedBeaconBody) GetVoluntaryExits() *solid.ListSSZ[*SignedVoluntaryExit] {
	return b.VoluntaryExits
}

func (b *BlindedBeaconBody) GetBlobKzgCommitments() *solid.ListSSZ[*KZGCommitment] {
	// [Modified in Gloas:EIP7732] BlindedBeaconBody does not support GLOAS
	// In GLOAS, blob_kzg_commitments are in signed_execution_payload_bid.message,
	// which is not available in blinded blocks
	if b.Version >= clparams.GloasVersion {
		return nil
	}
	return b.BlobKzgCommitments
}

func (b *BlindedBeaconBody) GetExecutionChanges() *solid.ListSSZ[*SignedBLSToExecutionChange] {
	return b.ExecutionChanges
}

func (b *BlindedBeaconBody) GetExecutionRequests() *ExecutionRequests {
	return b.ExecutionRequests
}

func (b *BlindedBeaconBody) GetSignedExecutionPayloadBid() *SignedExecutionPayloadBid {
	return nil
}

func (b *BlindedBeaconBody) GetPayloadAttestations() *solid.ListSSZ[*PayloadAttestation] {
	return nil
}

func (b *BlindedBeaconBody) GetParentExecutionRequests() *ExecutionRequests {
	return nil
}

// BlockSignature implements ColumnSyncableSignedBlock.
func (b *SignedBlindedBeaconBlock) BlockSignature() common.Bytes96 {
	return b.Signature
}
