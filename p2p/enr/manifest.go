package enr

import (
	"io"

	"github.com/erigontech/erigon/execution/rlp"
)

// Manifest is the "manifest" ENR key. It advertises the node's snapshot
// manifest as a torrent info-hash, with enough coverage detail for a consumer
// to skip a peer without fetching anything.
//
// It carries one mutable pointer and no attestations. Who is advertising is
// the "scid" entry's question, and what they may advertise is answered by the
// manifest's own sidecars — so a key rotation or a new delegation rewrites
// nothing here. That is what pays for the SCID entry inside the 300-byte
// record budget.
//
// AuthoritativeBlocks and KnownBlocks distinguish two classes of entry, in
// block-count units: entries the node can vouch for from its own disk, and
// all entries including those heard from peers (>= AuthoritativeBlocks).
//
// RLP encoding is positional — field order must be preserved across versions,
// and new fields append rather than reorder.
type Manifest struct {
	AuthoritativeBlocks uint64
	KnownBlocks         uint64
	InfoHash            [20]byte // the typed manifest torrent; the one entry point
	DomainSteps         uint64   // total domain steps covered
	MergeDepth          uint64   // largest canonical file size in steps
	MinStep             uint64   // prune-window floor in steps; 0 = full history

	// AttestationHash names the torrent carrying this node's attestation
	// over the manifest bytes. The record is signed, so finding the
	// attestation this way is a transport convenience; what the attestation
	// says is checked against the bytes themselves, which is what keeps the
	// guarantee from resting on any one transport.
	AttestationHash [20]byte

	// ResidencyHash names the torrent carrying this node's residency
	// document: which pieces it holds and will serve. It is separate from the
	// manifest because the two change on different cadences - the manifest
	// per generation, residency as pieces arrive or a lease is renewed.
	ResidencyHash [20]byte
}

func (v Manifest) ENRKey() string { return "manifest" }

func (v Manifest) EncodeRLP(w io.Writer) error {
	return rlp.Encode(w, &manifestRLP{
		AuthoritativeBlocks: v.AuthoritativeBlocks,
		KnownBlocks:         v.KnownBlocks,
		InfoHash:            v.InfoHash,
		DomainSteps:         v.DomainSteps,
		MergeDepth:          v.MergeDepth,
		MinStep:             v.MinStep,
		AttestationHash:     v.AttestationHash,
		ResidencyHash:       v.ResidencyHash,
	})
}

// DecodeRLP leaves absent trailing fields at their zero values. The entry is
// read from records a stranger signed, so a short one is incomplete rather
// than corrupt.
func (v *Manifest) DecodeRLP(s *rlp.Stream) error {
	var dec manifestRLP
	if err := s.Decode(&dec); err != nil {
		return err
	}
	v.AuthoritativeBlocks = dec.AuthoritativeBlocks
	v.KnownBlocks = dec.KnownBlocks
	v.InfoHash = dec.InfoHash
	v.DomainSteps = dec.DomainSteps
	v.MergeDepth = dec.MergeDepth
	v.MinStep = dec.MinStep
	v.AttestationHash = dec.AttestationHash
	v.ResidencyHash = dec.ResidencyHash
	return nil
}

type manifestRLP struct {
	AuthoritativeBlocks uint64
	KnownBlocks         uint64
	InfoHash            [20]byte `rlp:"optional"`
	DomainSteps         uint64   `rlp:"optional"`
	MergeDepth          uint64   `rlp:"optional"`
	MinStep             uint64   `rlp:"optional"`
	AttestationHash     [20]byte `rlp:"optional"`
	ResidencyHash       [20]byte `rlp:"optional"`
}
