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
	"strconv"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/merkle_tree"
	ssz2 "github.com/erigontech/erigon/cl/ssz"
	"github.com/erigontech/erigon/common"
)

const (
	attestingIndicesLimit        = 2048
	attestingIndicesLimitElectra = 2048 * 64 // MAX_VALIDATORS_PER_COMMITTEE * MAX_COMMITTEES_PER_SLOT
)

func indexedAttestationLimit(version clparams.StateVersion, cfg *clparams.BeaconChainConfig) int {
	validators, committees := attestingIndicesLimit, attestingIndicesLimitElectra/attestingIndicesLimit
	if cfg != nil {
		if cfg.MaxValidatorsPerCommittee > 0 {
			validators = int(cfg.MaxValidatorsPerCommittee)
		}
		if cfg.MaxCommitteesPerSlot > 0 {
			committees = int(cfg.MaxCommitteesPerSlot)
		}
	}
	if version >= clparams.ElectraVersion {
		return validators * committees
	}
	return validators
}

/*
 * IndexedAttestation are attestantions sets to prove that someone misbehaved.
 */
type IndexedAttestation struct {
	AttestingIndices *solid.RawUint64List   `json:"attesting_indices"`
	Data             *solid.AttestationData `json:"data"`
	Signature        common.Bytes96         `json:"signature"`
	XMSSSignatures   *solid.XMSSSignatures  `json:"-"`
	version          clparams.StateVersion
}

func (i *IndexedAttestation) xmssSignatures() *solid.XMSSSignatures {
	if i.XMSSSignatures != nil {
		return i.XMSSSignatures
	}
	return solid.NewXMSSSignatures(0)
}

func NewIndexedAttestation(version clparams.StateVersion) *IndexedAttestation {
	return NewIndexedAttestationWithConfig(version, nil)
}

// NewIndexedAttestationWithConfig creates a new IndexedAttestation with preset-aware limits.
// If cfg is nil, mainnet defaults are used.
func NewIndexedAttestationWithConfig(version clparams.StateVersion, cfg *clparams.BeaconChainConfig) *IndexedAttestation {
	limit := indexedAttestationLimit(version, cfg)
	ia := &IndexedAttestation{
		AttestingIndices: solid.NewRawUint64List(limit, nil),
		Data:             &solid.AttestationData{},
		version:          version,
	}
	if version >= clparams.IzarVersion {
		ia.XMSSSignatures = solid.NewXMSSSignatures(limit)
	}
	return ia
}

func (i *IndexedAttestation) SetVersion(v clparams.StateVersion) {
	i.SetVersionWithConfig(v, nil)
}

// SetVersionWithConfig sets the version and adjusts the attesting indices limit based on config.
// If cfg is nil, mainnet defaults are used.
func (i *IndexedAttestation) SetVersionWithConfig(v clparams.StateVersion, cfg *clparams.BeaconChainConfig) {
	limit := indexedAttestationLimit(v, cfg)
	i.version = v
	i.AttestingIndices.SetCap(limit)
	if v >= clparams.IzarVersion {
		if i.XMSSSignatures == nil {
			i.XMSSSignatures = solid.NewXMSSSignatures(limit)
		} else {
			i.XMSSSignatures.SetLimit(limit)
		}
	}
}

func (i *IndexedAttestation) Version() clparams.StateVersion {
	return i.version
}

func (i *IndexedAttestation) Static() bool {
	return false
}

func (i *IndexedAttestation) MarshalJSON() ([]byte, error) {
	type plain IndexedAttestation
	if i.version < clparams.IzarVersion {
		return json.Marshal((*plain)(i))
	}
	return json.Marshal(struct {
		AttestingIndices *solid.RawUint64List   `json:"attesting_indices"`
		Data             *solid.AttestationData `json:"data"`
		Signature        *solid.XMSSSignatures  `json:"signature"`
	}{i.AttestingIndices, i.Data, i.xmssSignatures()})
}

func (i *IndexedAttestation) UnmarshalJSON(buf []byte) error {
	limit, enforceLimit := attestingIndicesLimit, false
	if i.AttestingIndices != nil {
		limit, enforceLimit = i.AttestingIndices.Cap(), true
	}
	if i.version >= clparams.IzarVersion {
		sigs := solid.NewXMSSSignatures(limit)
		var tmp struct {
			AttestingIndices json.RawMessage        `json:"attesting_indices"`
			Data             *solid.AttestationData `json:"data"`
			Signature        json.RawMessage        `json:"signature"`
		}
		tmp.Data = &solid.AttestationData{}
		if err := json.Unmarshal(buf, &tmp); err != nil {
			return err
		}
		indices, err := decodeAttestingIndices(tmp.AttestingIndices, limit, enforceLimit)
		if err != nil {
			return err
		}
		if tmp.Data == nil {
			return errors.New("indexed attestation data is null")
		}
		if len(tmp.Signature) == 0 {
			return errors.New("indexed attestation is missing signature")
		}
		if err := json.Unmarshal(tmp.Signature, sigs); err != nil {
			return err
		}
		i.AttestingIndices = solid.NewRawUint64List(limit, indices)
		i.Data = tmp.Data
		i.XMSSSignatures = sigs
		return nil
	}

	var tmp struct {
		AttestingIndices json.RawMessage        `json:"attesting_indices"`
		Data             *solid.AttestationData `json:"data"`
		Signature        common.Bytes96         `json:"signature"`
	}
	tmp.Data = &solid.AttestationData{}
	if err := json.Unmarshal(buf, &tmp); err != nil {
		return err
	}
	indices, err := decodeAttestingIndices(tmp.AttestingIndices, limit, enforceLimit)
	if err != nil {
		return err
	}
	if tmp.Data == nil {
		return errors.New("indexed attestation data is null")
	}
	i.AttestingIndices = solid.NewRawUint64List(limit, indices)
	i.Data = tmp.Data
	i.Signature = tmp.Signature
	return nil
}

// decodeAttestingIndices decodes one index at a time and, when enforceLimit is set,
// rejects oversized arrays before decoding indices beyond the limit.
func decodeAttestingIndices(raw json.RawMessage, limit int, enforceLimit bool) ([]uint64, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, nil
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	if tok, err := dec.Token(); err != nil {
		return nil, err
	} else if tok != json.Delim('[') {
		return nil, fmt.Errorf("attesting indices: expected an array, got %v", tok)
	}
	var indices []uint64
	for dec.More() {
		if enforceLimit && len(indices) == limit {
			return nil, fmt.Errorf("attesting indices exceed limit: more than %d", limit)
		}
		var index string
		if err := dec.Decode(&index); err != nil {
			return nil, err
		}
		v, err := strconv.ParseUint(index, 10, 64)
		if err != nil {
			return nil, err
		}
		indices = append(indices, v)
	}
	return indices, nil
}

func (i *IndexedAttestation) EncodeSSZ(buf []byte) (dst []byte, err error) {
	if i.version >= clparams.IzarVersion {
		return ssz2.MarshalSSZ(buf, i.AttestingIndices, i.Data, i.xmssSignatures())
	}
	return ssz2.MarshalSSZ(buf, i.AttestingIndices, i.Data, i.Signature[:])
}

// DecodeSSZ ssz unmarshals the IndexedAttestation object
func (i *IndexedAttestation) DecodeSSZ(buf []byte, version int) error {
	return i.DecodeSSZWithConfig(buf, version, nil)
}

func (i *IndexedAttestation) DecodeSSZStrict(buf []byte, version int) error {
	return i.DecodeSSZStrictWithConfig(buf, version, nil)
}

// DecodeSSZWithConfig ssz unmarshals the IndexedAttestation object with preset-aware limits.
// If cfg is nil, mainnet defaults are used.
func (i *IndexedAttestation) DecodeSSZWithConfig(buf []byte, version int, cfg *clparams.BeaconChainConfig) error {
	return i.decodeSSZWithConfig(buf, version, cfg, false)
}

func (i *IndexedAttestation) DecodeSSZStrictWithConfig(buf []byte, version int, cfg *clparams.BeaconChainConfig) error {
	return i.decodeSSZWithConfig(buf, version, cfg, true)
}

func (i *IndexedAttestation) decodeSSZWithConfig(buf []byte, version int, cfg *clparams.BeaconChainConfig, strict bool) error {
	i.version = clparams.StateVersion(version)
	limit := indexedAttestationLimit(i.version, cfg)
	i.Data = &solid.AttestationData{}
	i.AttestingIndices = solid.NewRawUint64List(limit, nil)

	if i.version >= clparams.IzarVersion {
		i.XMSSSignatures = solid.NewXMSSSignatures(limit)
		if strict {
			return ssz2.UnmarshalSSZStrict(buf, version, i.AttestingIndices, i.Data, i.XMSSSignatures)
		}
		return ssz2.UnmarshalSSZ(buf, version, i.AttestingIndices, i.Data, i.XMSSSignatures)
	}
	if strict {
		return ssz2.UnmarshalSSZStrict(buf, version, i.AttestingIndices, i.Data, i.Signature[:])
	}
	return ssz2.UnmarshalSSZ(buf, version, i.AttestingIndices, i.Data, i.Signature[:])
}

// EncodingSizeSSZ returns the ssz encoded size in bytes for the IndexedAttestation object
func (i *IndexedAttestation) EncodingSizeSSZ() int {
	if i.version >= clparams.IzarVersion {
		return 4 + solid.AttestationDataSize + 4 + i.AttestingIndices.EncodingSizeSSZ() + i.xmssSignatures().EncodingSizeSSZ()
	}
	return 228 + i.AttestingIndices.EncodingSizeSSZ()
}

// HashSSZ ssz hashes the IndexedAttestation object
func (i *IndexedAttestation) HashSSZ() ([32]byte, error) {
	if i.version >= clparams.GloasVersion {
		return i.HashSSZProgressive()
	}
	return merkle_tree.HashTreeRoot(i.AttestingIndices, i.Data, i.Signature[:])
}

func (i *IndexedAttestation) HashSSZProgressive() ([32]byte, error) {
	indices, err := i.AttestingIndices.HashSSZProgressive()
	if err != nil {
		return [32]byte{}, err
	}
	if i.version >= clparams.IzarVersion {
		return merkle_tree.ProgressiveContainerRootAll(indices[:], i.Data, i.xmssSignatures())
	}
	return merkle_tree.ProgressiveContainerRootAll(indices[:], i.Data, i.Signature[:])
}

func IsSlashableAttestationData(d1, d2 *solid.AttestationData) bool {
	return (!d1.Equal(d2) && d1.Target.Epoch == d2.Target.Epoch) ||
		(d1.Source.Epoch < d2.Source.Epoch && d2.Target.Epoch < d1.Target.Epoch)
}
