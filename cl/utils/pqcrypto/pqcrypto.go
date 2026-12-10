// Package pqcrypto verifies the post-quantum signatures, proofs and VRF reveals of the PQ fork.
package pqcrypto

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	leanpq "leanvm.org/go"
)

const (
	PubkeyLength    = 32
	SignatureLength = len(leanpq.XmssSignature{})
	VRFProofLength  = len(leanpq.VrfProof{})
)

// XMSS leaf layout: reserved leaves, one attestation leaf per target epoch, builder bid leaves, then
// XMSS_LEAVES_PER_SLOT leaves per slot, one per message type (the LeafOffset values).
const (
	xmssReservedLeaves    = 1 << 15
	xmssAttestationLeaves = 1 << 29
	xmssBuilderBidLeaves  = 1 << 30
	xmssLeavesPerSlot     = 8

	LeafOffsetBeaconProposer           = 0
	LeafOffsetAggregateAndProof        = 1
	LeafOffsetPtcAttester              = 2
	LeafOffsetProposerPreferences      = 3
	LeafOffsetExecutionPayloadEnvelope = 4
)

// AttestationLeafIndex is the spec compute_xmss_attestation_leaf_index.
func AttestationLeafIndex(targetEpoch uint64) uint64 {
	return xmssReservedLeaves + targetEpoch
}

// SlotLeafIndex is the spec compute_xmss_leaf_index.
func SlotLeafIndex(slot, leafOffset uint64) uint64 {
	return xmssReservedLeaves + xmssAttestationLeaves + xmssBuilderBidLeaves + slot*xmssLeavesPerSlot + leafOffset
}

var (
	ErrInvalidSignature = errors.New("invalid XMSS signature")
	ErrInvalidProof     = errors.New("invalid STARK proof")
	ErrInvalidVRFProof  = errors.New("invalid VRF proof")
)

// Statement is the spec XMSSAggregateStatement. A proof does not commit to LeafIndex, so only the prover
// checks it, against the leaf each signature carries.
type Statement struct {
	Pubkeys   [][PubkeyLength]byte
	LeafIndex uint64
	Message   [32]byte
}

// Sign is the spec xmss_sign. leanVM leaf indices are 32 bits wide.
func Sign(key *leanpq.XmssSecretKey, leafIndex uint64, message [32]byte) ([]byte, error) {
	if leafIndex > math.MaxUint32 {
		return nil, fmt.Errorf("leaf index %d does not fit in 32 bits", leafIndex)
	}
	sig, err := key.Sign(message, uint32(leafIndex))
	if err != nil {
		return nil, err
	}
	return sig[:], nil
}

// VerifyXMSS is the spec xmss_verify. leanVM verifies at the leaf the signature names, so the leaf is checked here.
func VerifyXMSS(pubkey [PubkeyLength]byte, leafIndex uint64, message [32]byte, sig []byte) error {
	if len(sig) != SignatureLength {
		return fmt.Errorf("%w: length %d, want %d", ErrInvalidSignature, len(sig), SignatureLength)
	}
	if signedLeaf := signatureLeafIndex(sig); signedLeaf != leafIndex {
		return fmt.Errorf("%w: signed at leaf %d, want %d", ErrInvalidSignature, signedLeaf, leafIndex)
	}
	if err := leanpq.XmssVerify(pubkey, message, leanpq.XmssSignature(sig)); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidSignature, err)
	}
	return nil
}

// VerifyBuilderBid is the XMSS check of the spec verify_execution_payload_bid_signature: a bid may be
// signed at any builder bid leaf.
func VerifyBuilderBid(pubkey [PubkeyLength]byte, message [32]byte, sig []byte) error {
	if len(sig) != SignatureLength {
		return fmt.Errorf("%w: length %d, want %d", ErrInvalidSignature, len(sig), SignatureLength)
	}
	const firstBidLeaf = xmssReservedLeaves + xmssAttestationLeaves
	leafIndex := signatureLeafIndex(sig)
	if leafIndex < firstBidLeaf || leafIndex >= firstBidLeaf+xmssBuilderBidLeaves {
		return fmt.Errorf("%w: leaf %d is not a builder bid leaf", ErrInvalidSignature, leafIndex)
	}
	return VerifyXMSS(pubkey, leafIndex, message, sig)
}

// signatureLeafIndex is the spec xmss_get_leaf_index.
func signatureLeafIndex(sig []byte) uint64 {
	return uint64(binary.LittleEndian.Uint32(sig))
}

// VerifyAggregates is the spec stark_verify_aggregates. No statements and an empty proof are valid.
func VerifyAggregates(statements []Statement, proof []byte) error {
	claims := statementClaims(statements)
	if len(claims) == 0 || len(proof) == 0 {
		if len(claims) == len(proof) {
			return nil
		}
		return fmt.Errorf("%w: %d claims, proof of %d bytes", ErrInvalidProof, len(claims), len(proof))
	}
	aggregate, err := leanpq.AggregateFromBytes(proof, claims, nil)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidProof, err)
	}
	aggregate.Close()
	return nil
}

func statementClaims(statements []Statement) []leanpq.Claim {
	var claims []leanpq.Claim
	for _, s := range statements {
		for _, pubkey := range s.Pubkeys {
			claims = append(claims, leanpq.Claim{PublicKey: pubkey, Message: s.Message})
		}
	}
	return claims
}

// VerifyVRF is the spec is_valid_vrf_proof against the validator's vrf_root.
func VerifyVRF(root [32]byte, slot uint64, proof []byte) error {
	if len(proof) != VRFProofLength {
		return fmt.Errorf("%w: length %d, want %d", ErrInvalidVRFProof, len(proof), VRFProofLength)
	}
	if err := leanpq.VrfVerify(root, slot, leanpq.VrfProof(proof)); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidVRFProof, err)
	}
	return nil
}
