package cltypes_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
)

// These fixtures pin the encoded bytes and hash roots of the block-level
// containers, so a storage-layout change cannot silently move a consensus byte.
const (
	signedBeaconBlockGoldenHex = "0x64000000999999999999999999999999999999999999999999999999999999" +
		"9999999999999999999999999999999999999999999999999999999999999999" +
		"9999999999999999999999999999999999999999999999999999999999999999" +
		"999999999940e20100000000000700000000000000aaaaaaaaaaaaaaaaaaaaaa" +
		"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaabbbbbbbbbbbbbbbbbbbbbb" +
		"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb54000000cccccccccccccc" +
		"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc" +
		"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc" +
		"ccccccccccccccccccccccccccccccccccccccccccccccccccdddddddddddddd" +
		"dddddddddddddddddddddddddddddddddddddddddddddddddd05000000000000" +
		"00eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee" +
		"eeffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff" +
		"ffdc000000dc000000dc000000c5010000c501000004000000e400000040e201" +
		"0000000000070000000000000077777777777777777777777777777777777777" +
		"7777777777777777777777777764000000000000008888888888888888888888" +
		"8888888888888888888888888888888888888888886500000000000000999999" +
		"9999999999999999999999999999999999999999999999999999999999aaaaaa" +
		"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" +
		"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" +
		"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa29"
	signedBeaconBlockGoldenRoot = "0xfb9df2289ebef3af02101f4920cd8d63b1b503d24ef15ce6beda80afa3a2d4f1"
	aggregateAndProofGoldenHex  = "0x2a000000000000006c00000055555555555555555555555555555555555555" +
		"5555555555555555555555555555555555555555555555555555555555555555" +
		"5555555555555555555555555555555555555555555555555555555555555555" +
		"55555555555555555555555555e400000040e201000000000007000000000000" +
		"0077777777777777777777777777777777777777777777777777777777777777" +
		"7764000000000000008888888888888888888888888888888888888888888888" +
		"8888888888888888886500000000000000999999999999999999999999999999" +
		"9999999999999999999999999999999999aaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" +
		"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" +
		"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" +
		"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa29"
	aggregateAndProofGoldenRoot = "0xa6b99c0698071707fbb06b653b360db5c06d206735e37d8b7872b359e4fce79e"
	depositGoldenHex            = "0x00000000000000000000000000000000000000000000000000000000000000" +
		"0001010101010101010101010101010101010101010101010101010101010101" +
		"0102020202020202020202020202020202020202020202020202020202020202" +
		"0203030303030303030303030303030303030303030303030303030303030303" +
		"0304040404040404040404040404040404040404040404040404040404040404" +
		"0405050505050505050505050505050505050505050505050505050505050505" +
		"0506060606060606060606060606060606060606060606060606060606060606" +
		"0607070707070707070707070707070707070707070707070707070707070707" +
		"0708080808080808080808080808080808080808080808080808080808080808" +
		"0809090909090909090909090909090909090909090909090909090909090909" +
		"090a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a" +
		"0a0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b" +
		"0b0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c" +
		"0c0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d" +
		"0d0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e" +
		"0e0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f" +
		"0f10101010101010101010101010101010101010101010101010101010101010" +
		"1011111111111111111111111111111111111111111111111111111111111111" +
		"1112121212121212121212121212121212121212121212121212121212121212" +
		"1213131313131313131313131313131313131313131313131313131313131313" +
		"1314141414141414141414141414141414141414141414141414141414141414" +
		"1415151515151515151515151515151515151515151515151515151515151515" +
		"1516161616161616161616161616161616161616161616161616161616161616" +
		"1617171717171717171717171717171717171717171717171717171717171717" +
		"1718181818181818181818181818181818181818181818181818181818181818" +
		"1819191919191919191919191919191919191919191919191919191919191919" +
		"191a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a" +
		"1a1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b" +
		"1b1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c" +
		"1c1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d" +
		"1d1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e" +
		"1e1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f" +
		"1f20202020202020202020202020202020202020202020202020202020202020" +
		"2001010101010101010101010101010101010101010101010101010101010101" +
		"0101010101010101010101010101010101020202020202020202020202020202" +
		"0202020202020202020202020202020202004059730700000003030303030303" +
		"0303030303030303030303030303030303030303030303030303030303030303" +
		"0303030303030303030303030303030303030303030303030303030303030303" +
		"03030303030303030303030303030303030303030303030303"
	depositGoldenRoot             = "0x8370fad2425a5a9c86753b1732a24335882c77838a43f52a729173c234835236"
	voluntaryExitGoldenHex        = "0x00010000000000002a00000000000000"
	voluntaryExitGoldenRoot       = "0x93f13fe05819b30190a3fd213863cc71d4c8186401e26403999380b75ef4a0ff"
	blsToExecutionChangeGoldenHex = "0x2a000000000000000404040404040404040404040404040404040404040404" +
		"0404040404040404040404040404040404040404040404040405050505050505" +
		"05050505050505050505050505"
	blsToExecutionChangeGoldenRoot = "0x86ebbb720ca14a678976280fee26fc9165dd94af9e3a7626c6c2a71d714f3f30"
)

func goldenHash(b byte) (h common.Hash) {
	for i := range h {
		h[i] = b
	}
	return h
}

func goldenPubkey(b byte) (p [48]byte) {
	for i := range p {
		p[i] = b
	}
	return p
}

func goldenAddress(b byte) (a [20]byte) {
	for i := range a {
		a[i] = b
	}
	return a
}

func goldenSignature(b byte) (s common.Bytes96) {
	for i := range s {
		s[i] = b
	}
	return s
}

func goldenAttestation() *solid.Attestation {
	att := &solid.Attestation{
		AggregationBits: solid.BitlistFromBytes([]byte{0x29}, 2048),
		Data: &solid.AttestationData{
			Slot:            123_456,
			CommitteeIndex:  7,
			BeaconBlockRoot: goldenHash(0x77),
			Source:          solid.Checkpoint{Epoch: 100, Root: goldenHash(0x88)},
			Target:          solid.Checkpoint{Epoch: 101, Root: goldenHash(0x99)},
		},
		Signature: goldenSignature(0xaa),
	}
	att.SetVersion(clparams.Phase0Version)
	return att
}

func TestSSZGoldenSignedBeaconBlock(t *testing.T) {
	block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.Phase0Version)
	block.Block.Slot = 123_456
	block.Block.ProposerIndex = 7
	block.Block.ParentRoot = goldenHash(0xaa)
	block.Block.StateRoot = goldenHash(0xbb)
	block.Block.Body.RandaoReveal = goldenSignature(0xcc)
	block.Block.Body.Eth1Data = &cltypes.Eth1Data{Root: goldenHash(0xdd), DepositCount: 5, BlockHash: goldenHash(0xee)}
	block.Block.Body.Graffiti = goldenHash(0xff)
	block.Block.Body.Attestations.Append(goldenAttestation())
	block.Signature = goldenSignature(0x99)

	encoded, err := block.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, hexutil.MustDecode(signedBeaconBlockGoldenHex), encoded)

	root, err := block.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, hexutil.MustDecode(signedBeaconBlockGoldenRoot), root[:])
}

func TestSSZGoldenAggregateAndProof(t *testing.T) {
	agg := &cltypes.AggregateAndProof{
		AggregatorIndex: 42,
		Aggregate:       goldenAttestation(),
		SelectionProof:  goldenSignature(0x55),
	}
	agg.SetVersion(clparams.Phase0Version)

	encoded, err := agg.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, hexutil.MustDecode(aggregateAndProofGoldenHex), encoded)

	root, err := agg.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, hexutil.MustDecode(aggregateAndProofGoldenRoot), root[:])
}

func TestSSZGoldenDeposit(t *testing.T) {
	proof := solid.NewHashVector(cltypes.DepositProofLength)
	for i := range cltypes.DepositProofLength {
		proof.Set(i, goldenHash(byte(i)))
	}
	deposit := &cltypes.Deposit{
		Proof: proof,
		Data: &cltypes.DepositData{
			PubKey:                common.Bytes48(goldenPubkey(0x01)),
			WithdrawalCredentials: goldenHash(0x02),
			Amount:                32_000_000_000,
			Signature:             goldenSignature(0x03),
		},
	}

	encoded, err := deposit.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, hexutil.MustDecode(depositGoldenHex), encoded)

	root, err := deposit.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, hexutil.MustDecode(depositGoldenRoot), root[:])
}

func TestSSZGoldenVoluntaryExit(t *testing.T) {
	exit := &cltypes.VoluntaryExit{Epoch: 256, ValidatorIndex: 42}

	encoded, err := exit.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, hexutil.MustDecode(voluntaryExitGoldenHex), encoded)

	root, err := exit.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, hexutil.MustDecode(voluntaryExitGoldenRoot), root[:])
}

func TestSSZGoldenBLSToExecutionChange(t *testing.T) {
	change := &cltypes.BLSToExecutionChange{
		ValidatorIndex: 42,
		From:           common.Bytes48(goldenPubkey(0x04)),
		To:             common.Address(goldenAddress(0x05)),
	}

	encoded, err := change.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, hexutil.MustDecode(blsToExecutionChangeGoldenHex), encoded)

	root, err := change.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, hexutil.MustDecode(blsToExecutionChangeGoldenRoot), root[:])
}
