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

package solid

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/merkle_tree"
	ssz2 "github.com/erigontech/erigon/cl/ssz"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/clonable"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/ssz"
)

const (
	maxValidatorsPerCommittee  = 2048
	aggregationBitsSizeDeneb   = maxValidatorsPerCommittee
	aggregationBitsSizeElectra = clparams.MaxSupportedCommitteesPerSlot * maxValidatorsPerCommittee
)

var errCommitteeBitsTooWide = errors.New("committee bits wider than the mainnet preset")

var errIncompleteAttestationJSON = errors.New("attestation is missing aggregation bits or data")

// Attestation type represents a statement or confirmation of some occurrence or phenomenon.
type Attestation struct {
	AggregationBits *BitList         `json:"aggregation_bits"`
	Data            *AttestationData `json:"data"`
	Signature       common.Bytes96   `json:"signature"`
	XMSSSignatures  *XMSSSignatures  `json:"-"`
	CommitteeBits   *BitVector       `json:"committee_bits,omitempty"` // Electra EIP-7549
	version         clparams.StateVersion
}

func maxCommitteesPerSlot(cfg *clparams.BeaconChainConfig) int {
	if cfg == nil {
		return 0
	}
	return int(cfg.MaxCommitteesPerSlot)
}

func (a *Attestation) xmssSignatures() *XMSSSignatures {
	if a.XMSSSignatures != nil {
		return a.XMSSSignatures
	}
	return NewXMSSSignatures(0)
}

func (a *Attestation) signatureSize() int {
	if a.version >= clparams.IzarVersion {
		return 4
	}
	return length.Bytes96
}

func (a *Attestation) SetVersion(version clparams.StateVersion) {
	a.version = version
}

func (a *Attestation) Version() clparams.StateVersion {
	return a.version
}

func (a *Attestation) GetCommitteeIndexFromBits() (uint64, error) {
	bits := a.CommitteeBits.GetOnIndices()
	if len(bits) == 0 {
		return 0, errors.New("no committee bits set in electra attestation")
	}
	return uint64(bits[0]), nil
}

// SetBeaconConfig sets the beacon config for preset-aware hash computation.
// This must be called on Electra attestations before computing HashSSZ when the
// AggregationBits limit needs to match a specific preset (e.g. minimal vs mainnet).
func (a *Attestation) SetBeaconConfig(cfg *clparams.BeaconChainConfig) {
	if a == nil || cfg == nil || a.AggregationBits == nil || a.CommitteeBits == nil {
		return
	}
	a.AggregationBits.SetLimit(maxCommitteesPerSlot(cfg) * maxValidatorsPerCommittee)
}

func (a *Attestation) ValidateForConfig(cfg *clparams.BeaconChainConfig, version clparams.StateVersion) error {
	if a == nil || cfg == nil || a.AggregationBits == nil || a.Data == nil {
		return errors.New("invalid attestation")
	}
	aggregationBitsLimit := maxValidatorsPerCommittee
	if version >= clparams.ElectraVersion {
		aggregationBitsLimit = maxCommitteesPerSlot(cfg) * maxValidatorsPerCommittee
	}
	if a.AggregationBits.Bits() > aggregationBitsLimit {
		return fmt.Errorf("aggregation bits length exceeds limit: %d > %d", a.AggregationBits.Bits(), aggregationBitsLimit)
	}
	a.AggregationBits.SetLimit(aggregationBitsLimit)
	if version < clparams.ElectraVersion {
		if a.CommitteeBits != nil {
			return errors.New("committee bits before Electra")
		}
		return nil
	}
	if a.CommitteeBits == nil {
		return errors.New("missing committee bits after Electra")
	}
	if err := a.CommitteeBits.ValidateSize(maxCommitteesPerSlot(cfg)); err != nil {
		return fmt.Errorf("invalid committee bits: %w", err)
	}
	return nil
}

// Static returns whether the attestation is static or not. For Attestation, it's always false.
func (*Attestation) Static() bool {
	return false
}

func (a *Attestation) Copy() *Attestation {
	new := &Attestation{}
	new.AggregationBits = a.AggregationBits.Copy()
	new.Data = &AttestationData{}
	*new.Data = *a.Data
	copy(new.Signature[:], a.Signature[:])
	new.XMSSSignatures = a.XMSSSignatures.Copy()
	new.CommitteeBits = a.CommitteeBits.Copy()
	new.version = a.version
	return new
}

// EncodingSizeSSZ returns the size of the Attestation instance when encoded in SSZ format.
func (a *Attestation) EncodingSizeSSZ() (size int) {
	if a.version >= clparams.IzarVersion {
		return 4 + AttestationDataSize + 4 +
			a.CommitteeBits.EncodingSizeSSZ() +
			a.AggregationBits.EncodingSizeSSZ() +
			a.xmssSignatures().EncodingSizeSSZ()
	}
	if a.CommitteeBits != nil {
		// Electra case
		return 4 + AttestationDataSize + a.signatureSize() +
			a.CommitteeBits.EncodingSizeSSZ() +
			a.AggregationBits.EncodingSizeSSZ()
	}
	// Deneb case
	size = AttestationDataSize + length.Bytes96
	if a == nil || a.AggregationBits == nil {
		return
	}
	return size + a.AggregationBits.EncodingSizeSSZ() + 4 // 4 bytes for the length of the size offset
}

// DecodeSSZ infers the committee vector width for preset-agnostic nested decoding; trust boundaries must call ValidateForConfig.
func (a *Attestation) DecodeSSZ(buf []byte, version int) error {
	return a.DecodeSSZWithConfig(buf, version, nil)
}

func (a *Attestation) DecodeSSZStrict(buf []byte, version int) error {
	return a.DecodeSSZStrictWithConfig(buf, version, nil)
}

// DecodeSSZWithConfig decodes the provided buffer using cfg when it is available.
func (a *Attestation) DecodeSSZWithConfig(buf []byte, version int, cfg *clparams.BeaconChainConfig) error {
	return a.decodeSSZWithConfig(buf, version, cfg, false)
}

func (a *Attestation) DecodeSSZStrictWithConfig(buf []byte, version int, cfg *clparams.BeaconChainConfig) error {
	return a.decodeSSZWithConfig(buf, version, cfg, true)
}

func (a *Attestation) decodeSSZWithConfig(buf []byte, version int, cfg *clparams.BeaconChainConfig, strict bool) error {
	clversion := clparams.StateVersion(version)
	a.version = clversion
	if clversion.AfterOrEqual(clparams.ElectraVersion) {
		// The CommitteeBits size depends on a preset value. Without a config, infer the
		// CommitteeBits byte count from the SSZ offset table, bounded by the mainnet width
		// so a corrupt offset cannot size the allocation.
		// Layout:
		// Pre-Izar: [4-byte offset][AttestationData][BLSSignature][CommitteeBits][AggregationBits]
		// Izar:     [4-byte offset][AttestationData][4-byte offset][CommitteeBits][AggregationBits][XMSSSignatures]
		fixedHeaderSize := 4 + AttestationDataSize + a.signatureSize()
		if len(buf) < fixedHeaderSize+1 {
			return ssz.ErrLowBufferSize
		}
		aggrBitsOffsetUint32 := binary.LittleEndian.Uint32(buf[:4])
		if uint64(aggrBitsOffsetUint32) > uint64(len(buf)) {
			return ssz.ErrBadOffset
		}
		aggrBitsOffset := int(aggrBitsOffsetUint32)
		committeeBitsBytes := aggrBitsOffset - fixedHeaderSize
		if committeeBitsBytes <= 0 {
			return ssz.ErrLowBufferSize
		}
		committeeBitsLimit := committeeBitsBytes * 8
		committees := maxCommitteesPerSlot(cfg)
		if committees > 0 {
			committeeBitsLimit = committees
			expectedBytes := (committeeBitsLimit + 7) / 8
			if committeeBitsBytes != expectedBytes {
				return fmt.Errorf("invalid committee bits byte length: %d != %d", committeeBitsBytes, expectedBytes)
			}
		} else if committeeBitsBytes > (clparams.MaxSupportedCommitteesPerSlot+7)/8 {
			return errCommitteeBitsTooWide
		}
		aggrBitsLimit := aggregationBitsSizeElectra
		if committees > 0 {
			aggrBitsLimit = committees * maxValidatorsPerCommittee
		}
		a.AggregationBits = NewBitList(0, aggrBitsLimit)
		a.Data = &AttestationData{}
		a.CommitteeBits = NewBitVector(committeeBitsLimit)
		schema := []any{a.AggregationBits, a.Data, a.Signature[:], a.CommitteeBits}
		if clversion >= clparams.IzarVersion {
			a.XMSSSignatures = NewXMSSSignatures(aggrBitsLimit)
			schema = []any{a.AggregationBits, a.Data, a.XMSSSignatures, a.CommitteeBits}
		}
		if strict {
			return ssz2.UnmarshalSSZStrict(buf, version, schema...)
		}
		return ssz2.UnmarshalSSZ(buf, version, schema...)
	}

	// Deneb case
	if len(buf) < a.EncodingSizeSSZ() {
		return ssz.ErrLowBufferSize
	}
	a.AggregationBits = NewBitList(0, aggregationBitsSizeDeneb)
	a.Data = &AttestationData{}
	if strict {
		return ssz2.UnmarshalSSZStrict(buf, version, a.AggregationBits, a.Data, a.Signature[:])
	}
	return ssz2.UnmarshalSSZ(buf, version, a.AggregationBits, a.Data, a.Signature[:])
}

// EncodeSSZ encodes the Attestation instance into the provided buffer.
func (a *Attestation) EncodeSSZ(dst []byte) ([]byte, error) {
	if a.version >= clparams.IzarVersion {
		return ssz2.MarshalSSZ(dst, a.AggregationBits, a.Data, a.xmssSignatures(), a.CommitteeBits)
	}
	if a.CommitteeBits != nil {
		// Electra case
		return ssz2.MarshalSSZ(dst, a.AggregationBits, a.Data, a.Signature[:], a.CommitteeBits)
	}
	return ssz2.MarshalSSZ(dst, a.AggregationBits, a.Data, a.Signature[:])
}

// HashSSZ hashes the Attestation instance using SSZ.
func (a *Attestation) HashSSZ() (o [32]byte, err error) {
	if a.version >= clparams.GloasVersion {
		return a.HashSSZProgressive()
	}
	if a.CommitteeBits != nil {
		// Electra case
		return merkle_tree.HashTreeRoot(a.AggregationBits, a.Data, a.Signature[:], a.CommitteeBits)
	}
	return merkle_tree.HashTreeRoot(a.AggregationBits, a.Data, a.Signature[:])
}

func (a *Attestation) HashSSZProgressive() ([32]byte, error) {
	aggregationBitsRoot, err := a.AggregationBits.HashSSZProgressive()
	if err != nil {
		return [32]byte{}, err
	}
	if a.version >= clparams.IzarVersion {
		return merkle_tree.ProgressiveContainerRootAll(aggregationBitsRoot[:], a.Data, a.xmssSignatures(), a.CommitteeBits)
	}
	if a.CommitteeBits != nil {
		return merkle_tree.ProgressiveContainerRootAll(aggregationBitsRoot[:], a.Data, a.Signature[:], a.CommitteeBits)
	}
	return merkle_tree.ProgressiveContainerRootAll(aggregationBitsRoot[:], a.Data, a.Signature[:])
}

// Clone creates a new clone of the Attestation instance.
func (a *Attestation) Clone() clonable.Clonable {
	return &Attestation{}
}

func (a *Attestation) MarshalJSON() ([]byte, error) {
	type plain Attestation
	if a.version < clparams.IzarVersion {
		return json.Marshal((*plain)(a))
	}
	return json.Marshal(struct {
		AggregationBits *BitList         `json:"aggregation_bits"`
		Data            *AttestationData `json:"data"`
		Signature       *XMSSSignatures  `json:"signature"`
		CommitteeBits   *BitVector       `json:"committee_bits"`
	}{a.AggregationBits, a.Data, a.xmssSignatures(), a.CommitteeBits})
}

// Implement custom json unmarshalling for Attestation.
func (a *Attestation) UnmarshalJSON(data []byte) error {
	if a.version >= clparams.IzarVersion {
		aggrBitsLimit := aggregationBitsSizeElectra
		if a.AggregationBits != nil && a.AggregationBits.Cap() > 0 {
			aggrBitsLimit = a.AggregationBits.Cap()
		}
		temp := struct {
			AggregationBits *BitList         `json:"aggregation_bits"`
			Data            *AttestationData `json:"data"`
			Signature       *XMSSSignatures  `json:"signature"`
			CommitteeBits   *BitVector       `json:"committee_bits"`
		}{
			AggregationBits: NewBitList(0, aggrBitsLimit),
			Signature:       NewXMSSSignatures(aggrBitsLimit),
			CommitteeBits:   &BitVector{},
		}
		if err := json.Unmarshal(data, &temp); err != nil {
			return err
		}
		if temp.AggregationBits == nil || temp.AggregationBits.Length() == 0 || temp.Data == nil {
			return errIncompleteAttestationJSON
		}
		if temp.CommitteeBits == nil || temp.CommitteeBits.BitCap() == 0 {
			return errors.New("attestation is missing committee bits")
		}
		if temp.Signature == nil {
			return errors.New("attestation is missing signature")
		}
		a.AggregationBits = temp.AggregationBits
		a.Data = temp.Data
		a.XMSSSignatures = temp.Signature
		a.CommitteeBits = temp.CommitteeBits
		return nil
	}

	// Unmarshal as normal into a temporary struct
	type tempAttestation struct {
		AggregationBits *BitList         `json:"aggregation_bits"`
		Data            *AttestationData `json:"data"`
		Signature       common.Bytes96   `json:"signature"`
		CommitteeBits   *BitVector       `json:"committee_bits,omitempty"`
	}

	// For Electra, the committee bits are present in the JSON
	withCommitteeBits := bytes.Contains(data, []byte("committee_bits"))
	var temp tempAttestation
	if withCommitteeBits {
		// Electra case — preserve existing limit if SetBeaconConfig was called
		aggrBitsLimit := aggregationBitsSizeElectra
		if a.AggregationBits != nil && a.AggregationBits.Cap() > 0 {
			aggrBitsLimit = a.AggregationBits.Cap()
		}
		temp.AggregationBits = NewBitList(0, aggrBitsLimit)
		temp.CommitteeBits = &BitVector{} // UnmarshalJSON self-sizes from the hex bytes
	} else {
		// Deneb case
		temp.AggregationBits = NewBitList(0, aggregationBitsSizeDeneb)
	}
	if err := json.Unmarshal(data, &temp); err != nil {
		return err
	}
	if temp.AggregationBits == nil || temp.AggregationBits.Length() == 0 || temp.Data == nil {
		return errIncompleteAttestationJSON
	}
	a.AggregationBits = temp.AggregationBits
	a.Data = temp.Data
	a.Signature = temp.Signature
	if withCommitteeBits {
		a.CommitteeBits = temp.CommitteeBits
	}
	return nil
}

// class SingleAttestation(Container):
//
//	committee_index: CommitteeIndex
//	attester_index: ValidatorIndex
//	data: AttestationData
//	signature: BLSSignature
type SingleAttestation struct {
	CommitteeIndex uint64           `json:"committee_index,string"`
	AttesterIndex  uint64           `json:"attester_index,string"`
	Data           *AttestationData `json:"data"`
	Signature      common.Bytes96   `json:"signature"`
	XMSSSignature  []byte           `json:"-"` // replaces Signature from PQ
	version        clparams.StateVersion
}

func (s *SingleAttestation) SetVersion(version clparams.StateVersion) {
	s.version = version
}

var errXMSSSignatureSize = fmt.Errorf("XMSS signature must be %d bytes", clparams.XMSSSignatureSize)

// EncodeSignatureField returns the SSZ signature field of a container that has a BLS
// signature before PQ and an XMSS signature from PQ.
func EncodeSignatureField(version clparams.StateVersion, bls *common.Bytes96, xmss []byte) ([]byte, error) {
	if version < clparams.IzarVersion {
		return bls[:], nil
	}
	if len(xmss) != clparams.XMSSSignatureSize {
		return nil, errXMSSSignatureSize
	}
	return xmss, nil
}

// DecodeSignatureField is EncodeSignatureField for decoding: from PQ it allocates *xmss.
func DecodeSignatureField(version clparams.StateVersion, bls *common.Bytes96, xmss *[]byte) []byte {
	if version < clparams.IzarVersion {
		return bls[:]
	}
	*xmss = make([]byte, clparams.XMSSSignatureSize)
	return *xmss
}

// SignatureJSON is EncodeSignatureField for JSON: the XMSS signature if the container has one.
func SignatureJSON(bls common.Bytes96, xmss []byte) hexutil.Bytes {
	if xmss != nil {
		return xmss
	}
	return bls[:]
}

// UnmarshalSignatureJSON is DecodeSignatureField for JSON. A missing (nil) raw signature leaves a zero BLS
// signature, but is an error from PQ: a container without its XMSS signature cannot be encoded.
func UnmarshalSignatureJSON(version clparams.StateVersion, raw json.RawMessage, bls *common.Bytes96, xmss *[]byte) error {
	if version < clparams.IzarVersion {
		if raw == nil {
			return nil
		}
		return json.Unmarshal(raw, bls)
	}
	var sig hexutil.Bytes
	if raw != nil {
		if err := json.Unmarshal(raw, &sig); err != nil {
			return err
		}
	}
	if len(sig) != clparams.XMSSSignatureSize {
		return errXMSSSignatureSize
	}
	*xmss = sig
	return nil
}

func (s *SingleAttestation) MarshalJSON() ([]byte, error) {
	type plain SingleAttestation
	return json.Marshal(struct {
		*plain
		Signature hexutil.Bytes `json:"signature"`
	}{(*plain)(s), SignatureJSON(s.Signature, s.XMSSSignature)})
}

// UnmarshalJSON decodes the signature of the version set by SetVersion.
func (s *SingleAttestation) UnmarshalJSON(data []byte) error {
	type plain SingleAttestation
	decoded := struct {
		*plain
		Signature json.RawMessage `json:"signature"`
	}{plain: (*plain)(s)}
	if err := json.Unmarshal(data, &decoded); err != nil {
		return err
	}
	if decoded.Signature == nil {
		return nil
	}
	return UnmarshalSignatureJSON(s.version, decoded.Signature, &s.Signature, &s.XMSSSignature)
}

// SignatureSize returns the SSZ size of a validator signature in version.
func SignatureSize(version clparams.StateVersion) int {
	if version >= clparams.IzarVersion {
		return clparams.XMSSSignatureSize
	}
	return length.Bytes96
}

func (s *SingleAttestation) EncodeSSZ(dst []byte) ([]byte, error) {
	sig, err := EncodeSignatureField(s.version, &s.Signature, s.XMSSSignature)
	if err != nil {
		return nil, err
	}
	return ssz2.MarshalSSZ(dst, &s.CommitteeIndex, &s.AttesterIndex, s.Data, sig)
}

func (s *SingleAttestation) DecodeSSZ(buf []byte, version int) error {
	s.version = clparams.StateVersion(version)
	s.Data = &AttestationData{}
	sig := DecodeSignatureField(s.version, &s.Signature, &s.XMSSSignature)
	return ssz2.UnmarshalSSZ(buf, version, &s.CommitteeIndex, &s.AttesterIndex, s.Data, sig)
}

func (s *SingleAttestation) EncodingSizeSSZ() (size int) {
	return 8 + 8 + AttestationDataSize + SignatureSize(s.version)
}

func (s *SingleAttestation) HashSSZ() (o [32]byte, err error) {
	sig, err := EncodeSignatureField(s.version, &s.Signature, s.XMSSSignature)
	if err != nil {
		return o, err
	}
	return merkle_tree.HashTreeRoot(&s.CommitteeIndex, &s.AttesterIndex, s.Data, sig)
}

func (s *SingleAttestation) Clone() clonable.Clonable {
	return &SingleAttestation{
		Data:    &AttestationData{},
		version: s.version,
	}
}

func (s *SingleAttestation) Static() bool {
	return true
}

func (s *SingleAttestation) ToAttestation(memberIndexInCommittee int, committeeLen int, cfg *clparams.BeaconChainConfig) (*Attestation, error) {
	versionKnown := cfg != nil && cfg.SlotsPerEpoch > 0 && s.Data != nil
	version := clparams.ElectraVersion
	if versionKnown {
		version = cfg.GetCurrentStateVersion(s.Data.Slot / cfg.SlotsPerEpoch)
	}
	maxCommittees := maxCommitteesPerSlot(cfg)
	if maxCommittees == 0 {
		maxCommittees = clparams.MaxSupportedCommitteesPerSlot
	}
	committeeBits := NewBitVector(maxCommittees)
	if err := committeeBits.SetBitAt(int(s.CommitteeIndex), true); err != nil {
		return nil, fmt.Errorf("committee index out of range: %w", err)
	}
	if memberIndexInCommittee < 0 || memberIndexInCommittee >= committeeLen {
		return nil, fmt.Errorf("member index %d out of range for committee of length %d", memberIndexInCommittee, committeeLen)
	}
	// flip the bit for the validator and also mark the last bit
	bytes := make([]byte, committeeLen/8+1)
	bytes[memberIndexInCommittee/8] |= 1 << (memberIndexInCommittee % 8)
	bytes[committeeLen/8] |= 1 << (committeeLen % 8)
	aggregationBits := BitlistFromBytes(bytes, maxCommittees*maxValidatorsPerCommittee)
	attestation := &Attestation{
		AggregationBits: aggregationBits,
		Data:            s.Data,
		Signature:       s.Signature,
		CommitteeBits:   committeeBits,
	}
	if versionKnown {
		attestation.SetVersion(version)
		if version >= clparams.IzarVersion && len(s.XMSSSignature) == clparams.XMSSSignatureSize {
			sigs := NewXMSSSignatures(maxCommittees * maxValidatorsPerCommittee)
			var sig XMSSSignature
			copy(sig[:], s.XMSSSignature)
			sigs.Append(&sig)
			attestation.XMSSSignatures = sigs
		}
	}
	return attestation, nil
}

func (s *SingleAttestation) AttestationData() *AttestationData {
	return s.Data
}
