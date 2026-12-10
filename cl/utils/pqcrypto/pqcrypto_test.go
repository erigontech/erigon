package pqcrypto

import (
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/sha3"
	leanpq "leanvm.org/go"

	"github.com/erigontech/erigon/cl/clparams"
)

type signer struct {
	key    *leanpq.XmssSecretKey
	pubkey [PubkeyLength]byte
}

func newSigner(t testing.TB, seed byte) signer {
	t.Helper()
	key, err := leanpq.XmssSecretKeyFromSeed([32]byte{seed})
	require.NoError(t, err)
	t.Cleanup(key.Close)
	pubkey, err := key.PublicKey()
	require.NoError(t, err)
	return signer{key: key, pubkey: pubkey}
}

func (s signer) sign(t *testing.T, message [32]byte, leafIndex uint32) leanpq.XmssSignature {
	t.Helper()
	sig, err := s.key.Sign(message, leafIndex)
	require.NoError(t, err)
	return sig
}

func TestSignatureLengthMatchesSSZ(t *testing.T) {
	require.Equal(t, clparams.XMSSSignatureSize, SignatureLength)
	require.Equal(t, clparams.VRFProofSize, VRFProofLength)
}

func TestLeafIndex(t *testing.T) {
	require.Equal(t, uint64(32_768+3), AttestationLeafIndex(3))
	slotLeaves := uint64(32_768 + 536_870_912 + 1_073_741_824)
	require.Equal(t, slotLeaves+10*8, SlotLeafIndex(10, LeafOffsetBeaconProposer))
	require.Equal(t, slotLeaves+10*8+4, SlotLeafIndex(10, LeafOffsetExecutionPayloadEnvelope))
}

func TestVerifyXMSS(t *testing.T) {
	const leafIndex = 70_000
	s := newSigner(t, 1)
	message := [32]byte{2}
	sig := s.sign(t, message, leafIndex)

	require.NoError(t, VerifyXMSS(s.pubkey, leafIndex, message, sig[:]))
	require.ErrorIs(t, VerifyXMSS(s.pubkey, leafIndex+1, message, sig[:]), ErrInvalidSignature)
	require.ErrorIs(t, VerifyXMSS(s.pubkey, 1<<32+leafIndex, message, sig[:]), ErrInvalidSignature)
	require.ErrorIs(t, VerifyXMSS(s.pubkey, leafIndex, [32]byte{3}, sig[:]), ErrInvalidSignature)
	require.ErrorIs(t, VerifyXMSS(s.pubkey, leafIndex, message, sig[:100]), ErrInvalidSignature)

	otherLeaf := sig
	binary.LittleEndian.PutUint32(otherLeaf[:4], leafIndex+1)
	require.ErrorIs(t, VerifyXMSS(s.pubkey, leafIndex+1, message, otherLeaf[:]), ErrInvalidSignature)

	flipped := sig
	flipped[100] ^= 1
	require.ErrorIs(t, VerifyXMSS(s.pubkey, leafIndex, message, flipped[:]), ErrInvalidSignature)
}

func TestVerifyBuilderBid(t *testing.T) {
	const firstBidLeaf = 32_768 + 536_870_912
	s := newSigner(t, 1)
	message := [32]byte{2}

	for _, leafIndex := range []uint32{firstBidLeaf, firstBidLeaf + 1_073_741_823} {
		sig := s.sign(t, message, leafIndex)
		require.NoError(t, VerifyBuilderBid(s.pubkey, message, sig[:]))
		require.ErrorIs(t, VerifyBuilderBid(s.pubkey, [32]byte{3}, sig[:]), ErrInvalidSignature)
	}
	for _, leafIndex := range []uint32{firstBidLeaf - 1, firstBidLeaf + 1_073_741_824} {
		sig := s.sign(t, message, leafIndex)
		require.ErrorIs(t, VerifyBuilderBid(s.pubkey, message, sig[:]), ErrInvalidSignature, "leaf %d", leafIndex)
	}
	require.ErrorIs(t, VerifyBuilderBid(s.pubkey, message, make([]byte, 4)), ErrInvalidSignature)
}

func TestVerifyAggregates(t *testing.T) {
	const leafIndex = uint32(5)
	a, b, c := newSigner(t, 1), newSigner(t, 2), newSigner(t, 3)
	msg1, msg2 := [32]byte{0x11}, [32]byte{0x22}

	statements := []Statement{
		{Pubkeys: [][PubkeyLength]byte{a.pubkey, b.pubkey}, Message: msg1},
		{Pubkeys: [][PubkeyLength]byte{c.pubkey}, Message: msg2},
	}
	signed := []leanpq.XmssSignedMessage{
		{PublicKey: a.pubkey, Message: msg1, Signature: a.sign(t, msg1, leafIndex)},
		{PublicKey: b.pubkey, Message: msg1, Signature: b.sign(t, msg1, leafIndex)},
		{PublicKey: c.pubkey, Message: msg2, Signature: c.sign(t, msg2, leafIndex)},
	}
	require.NoError(t, leanpq.Setup(0))
	aggregate, err := leanpq.AggregateSignatures(nil, signed, nil)
	require.NoError(t, err)
	defer aggregate.Close()
	proof, err := aggregate.Bytes()
	require.NoError(t, err)

	require.NoError(t, VerifyAggregates(statements, proof))
	require.NoError(t, VerifyAggregates(nil, nil))

	wrongMessage := []Statement{statements[0], {Pubkeys: statements[1].Pubkeys, Message: msg1}}
	require.ErrorIs(t, VerifyAggregates(wrongMessage, proof), ErrInvalidProof)
	require.ErrorIs(t, VerifyAggregates(statements[:1], proof), ErrInvalidProof)
	require.ErrorIs(t, VerifyAggregates(nil, proof), ErrInvalidProof)
	require.ErrorIs(t, VerifyAggregates(statements, nil), ErrInvalidProof)

	flipped := append([]byte(nil), proof...)
	flipped[len(flipped)/2] ^= 1
	require.ErrorIs(t, VerifyAggregates(statements, flipped), ErrInvalidProof)
}

func TestVerifyVRF(t *testing.T) {
	const slot = uint32(37)
	key, err := leanpq.VrfKeyFromSeed([32]byte{7}, 0, 64)
	require.NoError(t, err)
	defer key.Close()
	root, err := key.Root()
	require.NoError(t, err)
	proof, err := key.Proof(slot)
	require.NoError(t, err)

	require.Equal(t, root, specVRFRoot(proof[:], uint64(slot)))
	require.NoError(t, VerifyVRF(root, uint64(slot), proof[:]))
	require.ErrorIs(t, VerifyVRF(root, uint64(slot)+1, proof[:]), ErrInvalidVRFProof)
	require.ErrorIs(t, VerifyVRF(root, uint64(slot), proof[:VRFProofLength-1]), ErrInvalidVRFProof)

	flipped := proof
	flipped[0] ^= 1
	require.ErrorIs(t, VerifyVRF(root, uint64(slot), flipped[:]), ErrInvalidVRFProof)
}

// specVRFRoot is is_valid_vrf_proof from the consensus specs, returning the computed root.
func specVRFRoot(proof []byte, slot uint64) [32]byte {
	keccak := func(parts ...[]byte) (out [32]byte) {
		h := sha3.NewLegacyKeccak256()
		for _, p := range parts {
			h.Write(p)
		}
		h.Sum(out[:0])
		return out
	}
	value := keccak([]byte("VRF_LEAF"), proof[:32], binary.LittleEndian.AppendUint64(nil, slot))
	for height := range 31 {
		sibling := proof[32*(height+1) : 32*(height+2)]
		if (slot>>height)&1 == 1 {
			value = keccak(sibling, value[:])
		} else {
			value = keccak(value[:], sibling)
		}
	}
	return value
}
