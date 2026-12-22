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
	"fmt"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/merkle_tree"
	ssz2 "github.com/erigontech/erigon/cl/ssz"
)

type ProposerSlashing struct {
	Header1 *SignedBeaconBlockHeader `json:"signed_header_1"`
	Header2 *SignedBeaconBlockHeader `json:"signed_header_2"`
}

func (p *ProposerSlashing) UnmarshalJSON(buf []byte) error {
	type proposerSlashingJSON ProposerSlashing
	var tmp proposerSlashingJSON
	if err := json.Unmarshal(buf, &tmp); err != nil {
		return err
	}
	for i, header := range []*SignedBeaconBlockHeader{tmp.Header1, tmp.Header2} {
		if header == nil || header.Header == nil {
			return fmt.Errorf("proposer slashing signed_header_%d is missing or has no message", i+1)
		}
	}
	*p = ProposerSlashing(tmp)
	return nil
}

func (p *ProposerSlashing) EncodeSSZ(dst []byte) ([]byte, error) {
	return ssz2.MarshalSSZ(dst, p.Header1, p.Header2)
}

func (p *ProposerSlashing) DecodeSSZ(buf []byte, version int) error {
	pq := version >= int(clparams.IzarVersion)
	p.Header1 = &SignedBeaconBlockHeader{pq: pq}
	p.Header2 = &SignedBeaconBlockHeader{pq: pq}
	return ssz2.UnmarshalSSZ(buf, version, p.Header1, p.Header2)
}

func (p *ProposerSlashing) EncodingSizeSSZ() int {
	return p.Header1.EncodingSizeSSZ() * 2
}

func (p *ProposerSlashing) HashSSZ() ([32]byte, error) {
	return merkle_tree.HashTreeRoot(p.Header1, p.Header2)
}

type AttesterSlashing struct {
	Attestation_1 *IndexedAttestation `json:"attestation_1"`
	Attestation_2 *IndexedAttestation `json:"attestation_2"`
}

func NewAttesterSlashing(version clparams.StateVersion) *AttesterSlashing {
	return &AttesterSlashing{
		Attestation_1: NewIndexedAttestation(version),
		Attestation_2: NewIndexedAttestation(version),
	}
}

func (a *AttesterSlashing) SetVersion(v clparams.StateVersion) {
	a.Attestation_1.SetVersion(v)
	a.Attestation_2.SetVersion(v)
}

// SetVersionWithConfig sets the version on both indexed attestations with preset-aware limits.
func (a *AttesterSlashing) SetVersionWithConfig(v clparams.StateVersion, cfg *clparams.BeaconChainConfig) {
	a.Attestation_1.SetVersionWithConfig(v, cfg)
	a.Attestation_2.SetVersionWithConfig(v, cfg)
}

// setVersionAndValidate applies the fork and preset limits to both indexed
// attestations, which JSON decoding cannot know, and rejects lists over them.
func (a *AttesterSlashing) setVersionAndValidate(v clparams.StateVersion, cfg *clparams.BeaconChainConfig) error {
	a.SetVersionWithConfig(v, cfg)
	for i, att := range []*IndexedAttestation{a.Attestation_1, a.Attestation_2} {
		if n, limit := att.AttestingIndices.Length(), att.AttestingIndices.Cap(); n > limit {
			return fmt.Errorf("attestation_%d: attesting indices exceed limit: %d > %d", i+1, n, limit)
		}
	}
	return nil
}

func (a *AttesterSlashing) UnmarshalJSON(buf []byte) error {
	var raw struct {
		Attestation1 *json.RawMessage `json:"attestation_1"`
		Attestation2 *json.RawMessage `json:"attestation_2"`
	}
	if err := json.Unmarshal(buf, &raw); err != nil {
		return err
	}
	if err := decodeIndexedAttestationJSON("attestation_1", raw.Attestation1, &a.Attestation_1); err != nil {
		return err
	}
	return decodeIndexedAttestationJSON("attestation_2", raw.Attestation2, &a.Attestation_2)
}

func decodeIndexedAttestationJSON(name string, raw *json.RawMessage, target **IndexedAttestation) error {
	if raw == nil {
		return fmt.Errorf("attester slashing is missing %s", name)
	}
	if *target == nil {
		*target = &IndexedAttestation{}
	}
	if err := json.Unmarshal(*raw, *target); err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	return nil
}

func (a *AttesterSlashing) EncodeSSZ(dst []byte) ([]byte, error) {
	return ssz2.MarshalSSZ(dst, a.Attestation_1, a.Attestation_2)
}

func (a *AttesterSlashing) DecodeSSZ(buf []byte, version int) error {
	return a.DecodeSSZWithConfig(buf, version, nil)
}

func (a *AttesterSlashing) DecodeSSZStrict(buf []byte, version int) error {
	return a.DecodeSSZStrictWithConfig(buf, version, nil)
}

// DecodeSSZWithConfig decodes an AttesterSlashing with preset-aware limits.
func (a *AttesterSlashing) DecodeSSZWithConfig(buf []byte, version int, cfg *clparams.BeaconChainConfig) error {
	return a.decodeSSZWithConfig(buf, version, cfg, false)
}

func (a *AttesterSlashing) DecodeSSZStrictWithConfig(buf []byte, version int, cfg *clparams.BeaconChainConfig) error {
	return a.decodeSSZWithConfig(buf, version, cfg, true)
}

func (a *AttesterSlashing) decodeSSZWithConfig(buf []byte, version int, cfg *clparams.BeaconChainConfig, strict bool) error {
	a.Attestation_1 = NewIndexedAttestationWithConfig(clparams.StateVersion(version), cfg)
	a.Attestation_2 = NewIndexedAttestationWithConfig(clparams.StateVersion(version), cfg)
	if strict {
		return ssz2.UnmarshalSSZStrict(buf, version, withSSZConfig(a.Attestation_1, cfg), withSSZConfig(a.Attestation_2, cfg))
	}
	return ssz2.UnmarshalSSZ(buf, version, withSSZConfig(a.Attestation_1, cfg), withSSZConfig(a.Attestation_2, cfg))
}

func (a *AttesterSlashing) EncodingSizeSSZ() int {
	return 8 + a.Attestation_1.EncodingSizeSSZ() + a.Attestation_2.EncodingSizeSSZ()
}

func (a *AttesterSlashing) HashSSZ() ([32]byte, error) {
	return merkle_tree.HashTreeRoot(a.Attestation_1, a.Attestation_2)
}

func (a *AttesterSlashing) HashSSZProgressive() ([32]byte, error) {
	first, err := a.Attestation_1.HashSSZProgressive()
	if err != nil {
		return [32]byte{}, err
	}
	second, err := a.Attestation_2.HashSSZProgressive()
	if err != nil {
		return [32]byte{}, err
	}
	return merkle_tree.HashTreeRoot(first[:], second[:])
}
