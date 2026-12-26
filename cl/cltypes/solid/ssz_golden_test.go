package solid

import (
	"bytes"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
)

// These fixtures pin the encoded bytes and hash roots of the containers that
// the validator registry plumbing touches, so a storage-layout change cannot
// silently move a consensus byte.
const (
	validatorGoldenHex = "0x11111111111111111111111111111111111111111111111111111111111111" +
		"1111111111111111111111111111111111222222222222222222222222222222" +
		"2222222222222222222222222222222222004059730700000000000000000000" +
		"00000000000000000000ffffffffffffffffffffffffffffffff"
	validatorGoldenRoot  = "0xbe4317687fca96ed9481fdeddfb4de78a4156c2db37c4dbd843f2c60245c39f0"
	attestationGoldenHex = "0xe400000040e201000000000007000000000000007777777777777777777777" +
		"7777777777777777777777777777777777777777776400000000000000888888" +
		"8888888888888888888888888888888888888888888888888888888888650000" +
		"0000000000999999999999999999999999999999999999999999999999999999" +
		"9999999999aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" +
		"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" +
		"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" +
		"aaaaaaaaaa29"
	attestationGoldenRoot = "0x3e545cac7c038e5abe787cc864ca44cd56c317d2b0885ab4783618578a8abd1f"
	validatorSetGoldenHex = "0x11111111111111111111111111111111111111111111111111111111111111" +
		"1111111111111111111111111111111111222222222222222222222222222222" +
		"2222222222222222222222222222222222004059730700000000000000000000" +
		"00000000000000000000ffffffffffffffffffffffffffffffff333333333333" +
		"3333333333333333333333333333333333333333333333333333333333333333" +
		"3333333333333333333344444444444444444444444444444444444444444444" +
		"444444444444444444440076be37070000000101000000000000000200000000" +
		"0000000300000000000000040000000000000055555555555555555555555555" +
		"5555555555555555555555555555555555555555555555555555555555555555" +
		"5555556666666666666666666666666666666666666666666666666666666666" +
		"66666600ac23fc060000000005000000000000000600000000000000ffffffff" +
		"ffffffffffffffffffffffff"
	validatorSetGoldenRoot            = "0x2572d0129f33042c83c69d600cd8c3d0ced12df36358d00416781ce81d739abe"
	validatorSetProgressiveGoldenRoot = "0x5f082041556cc2cc07f6ca7090ee3640b9f9ed7f4b723ea1ee2e2af540218b77"
)

func goldenHash(b byte) common.Hash {
	return common.Hash(bytes.Repeat([]byte{b}, 32))
}

func goldenPubkey(b byte) [48]byte {
	return [48]byte(bytes.Repeat([]byte{b}, 48))
}

func goldenSignature(b byte) common.Bytes96 {
	return common.Bytes96(bytes.Repeat([]byte{b}, 96))
}

func goldenValidator(pub, credentials byte, balance uint64, slashed bool, activationEligibility, activation, exit, withdrawable uint64) Validator {
	return NewValidatorFromParameters(goldenPubkey(pub), goldenHash(credentials), balance, slashed, activationEligibility, activation, exit, withdrawable)
}

func goldenAttestation() *Attestation {
	att := &Attestation{
		AggregationBits: BitlistFromBytes([]byte{0x29}, 2048),
		Data: &AttestationData{
			Slot:            123_456,
			CommitteeIndex:  7,
			BeaconBlockRoot: goldenHash(0x77),
			Source:          Checkpoint{Epoch: 100, Root: goldenHash(0x88)},
			Target:          Checkpoint{Epoch: 101, Root: goldenHash(0x99)},
		},
		Signature: goldenSignature(0xaa),
	}
	att.SetVersion(clparams.Phase0Version)
	return att
}

func TestSSZGoldenValidator(t *testing.T) {
	v := goldenValidator(0x11, 0x22, 32_000_000_000, false, 0, 0, math.MaxUint64, math.MaxUint64)

	encoded, err := v.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, hexutil.MustDecode(validatorGoldenHex), encoded)

	root, err := v.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, hexutil.MustDecode(validatorGoldenRoot), root[:])
}

func TestSSZGoldenValidatorSet(t *testing.T) {
	set := NewValidatorSet(int(clparams.MainnetBeaconConfig.ValidatorRegistryLimit))
	set.Append(goldenValidator(0x11, 0x22, 32_000_000_000, false, 0, 0, math.MaxUint64, math.MaxUint64))
	set.Append(goldenValidator(0x33, 0x44, 31_000_000_000, true, 1, 2, 3, 4))
	set.Append(goldenValidator(0x55, 0x66, 30_000_000_000, false, 5, 6, math.MaxUint64, math.MaxUint64))
	require.Equal(t, 3, set.Length())

	encoded, err := set.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, hexutil.MustDecode(validatorSetGoldenHex), encoded)

	root, err := set.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, hexutil.MustDecode(validatorSetGoldenRoot), root[:])

	set.SetProgressiveHashing(true)
	progressiveRoot, err := set.HashSSZProgressive()
	require.NoError(t, err)
	require.Equal(t, hexutil.MustDecode(validatorSetProgressiveGoldenRoot), progressiveRoot[:])
}

func TestSSZGoldenValidatorDecode(t *testing.T) {
	encoded := hexutil.MustDecode(validatorGoldenHex)
	v := make(Validator, len(encoded))
	require.NoError(t, v.DecodeSSZ(encoded, int(clparams.Phase0Version)))

	reencoded, err := v.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, encoded, reencoded)

	root, err := v.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, hexutil.MustDecode(validatorGoldenRoot), root[:])
}

func TestSSZGoldenAttestationDecode(t *testing.T) {
	encoded := hexutil.MustDecode(attestationGoldenHex)
	att := new(Attestation)
	require.NoError(t, att.DecodeSSZ(encoded, int(clparams.Phase0Version)))

	reencoded, err := att.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, encoded, reencoded)

	root, err := att.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, hexutil.MustDecode(attestationGoldenRoot), root[:])
}

func TestSSZGoldenValidatorSetDecode(t *testing.T) {
	encoded := hexutil.MustDecode(validatorSetGoldenHex)
	set := NewValidatorSet(int(clparams.MainnetBeaconConfig.ValidatorRegistryLimit))
	require.NoError(t, set.DecodeSSZ(encoded, int(clparams.Phase0Version)))
	require.Equal(t, 3, set.Length())

	reencoded, err := set.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, encoded, reencoded)

	flatRoot, err := set.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, hexutil.MustDecode(validatorSetGoldenRoot), flatRoot[:])

	set.SetProgressiveHashing(true)
	progressiveRoot, err := set.HashSSZProgressive()
	require.NoError(t, err)
	require.Equal(t, hexutil.MustDecode(validatorSetProgressiveGoldenRoot), progressiveRoot[:])

	set.SetProgressiveHashing(false)
	flatRoot, err = set.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, hexutil.MustDecode(validatorSetGoldenRoot), flatRoot[:])

	set.SetProgressiveHashing(true)
	progressiveRoot, err = set.HashSSZProgressive()
	require.NoError(t, err)
	require.Equal(t, hexutil.MustDecode(validatorSetProgressiveGoldenRoot), progressiveRoot[:])
}

func TestSSZGoldenAttestation(t *testing.T) {
	att := goldenAttestation()

	encoded, err := att.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, hexutil.MustDecode(attestationGoldenHex), encoded)

	root, err := att.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, hexutil.MustDecode(attestationGoldenRoot), root[:])
}
