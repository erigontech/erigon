package eth2

import (
	"fmt"

	"github.com/erigontech/erigon/cl/abstract"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/cl/utils/pqcrypto"
)

// verifyExecutionPayloadEnvelopeSignature verifies the signature of a signed execution payload envelope.
// If builder_index is BUILDER_INDEX_SELF_BUILD, the proposer's pubkey is used; otherwise the builder's pubkey.
// [New in Gloas:EIP7732]
func verifyExecutionPayloadEnvelopeSignature(s abstract.BeaconState, signedEnvelope *cltypes.SignedExecutionPayloadEnvelope) (bool, error) {
	builderIndex := signedEnvelope.Message.BuilderIndex

	var pk [48]byte
	if builderIndex == clparams.BuilderIndexSelfBuild {
		// Self-build: use the proposer's pubkey
		proposerIndex := s.LatestBlockHeader().ProposerIndex
		validator, err := s.ValidatorForValidatorIndex(int(proposerIndex))
		if err != nil {
			return false, fmt.Errorf("verifyExecutionPayloadEnvelopeSignature: failed to get proposer validator: %w", err)
		}
		pk = validator.PublicKey()
	} else {
		// Builder: use the builder's pubkey
		builders := s.GetBuilders()
		if builders == nil || builderIndex >= uint64(builders.Len()) {
			return false, fmt.Errorf("verifyExecutionPayloadEnvelopeSignature: invalid builder index %d", builderIndex)
		}
		pk = builders.Get(int(builderIndex)).Pubkey
	}

	domain, err := s.GetDomain(s.BeaconConfig().DomainBeaconBuilder, state.Epoch(s))
	if err != nil {
		return false, fmt.Errorf("verifyExecutionPayloadEnvelopeSignature: failed to get domain: %w", err)
	}
	signingRoot, err := fork.ComputeSigningRoot(signedEnvelope.Message, domain)
	if err != nil {
		return false, fmt.Errorf("verifyExecutionPayloadEnvelopeSignature: failed to compute signing root: %w", err)
	}
	if s.Version() >= clparams.PQVersion {
		// [Modified in PQ] state keys are 16 zero bytes followed by the XMSS key
		leafIndex := pqcrypto.SlotLeafIndex(s.LatestBlockHeader().Slot, pqcrypto.LeafOffsetExecutionPayloadEnvelope)
		return pqcrypto.VerifyXMSS([pqcrypto.PubkeyLength]byte(pk[16:]), leafIndex, signingRoot, signedEnvelope.XMSSSignature) == nil, nil
	}
	return bls.Verify(signedEnvelope.Signature[:], signingRoot[:], pk[:])
}
