package cltypes_test

import (
	"bytes"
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
	signedBeaconBlockGoldenHex = "0x6400000099999999999999999999999999999999999999999999999999" +
		"999999999999999999999999999999999999999999999999999999999999" +
		"999999999999999999999999999999999999999999999999999999999999" +
		"999999999999999999999940e20100000000000700000000000000aaaaaa" +
		"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaabb" +
		"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb" +
		"bb54000000cccccccccccccccccccccccccccccccccccccccccccccccccc" +
		"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc" +
		"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc" +
		"ccccccccccccccccccccccdddddddddddddddddddddddddddddddddddddd" +
		"dddddddddddddddddddddddddd0500000000000000eeeeeeeeeeeeeeeeee" +
		"eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeffffffffffffff" +
		"ffffffffffffffffffffffffffffffffffffffffffffffffffdc0000007c" +
		"0200007c020000650300003d0800000a000000000000000b000000000000" +
		"001212121212121212121212121212121212121212121212121212121212" +
		"121212131313131313131313131313131313131313131313131313131313" +
		"131313131314141414141414141414141414141414141414141414141414" +
		"141414141414141515151515151515151515151515151515151515151515" +
		"151515151515151515151515151515151515151515151515151515151515" +
		"151515151515151515151515151515151515151515151515151515151515" +
		"151515151515151515151515151400000000000000150000000000000022" +
		"222222222222222222222222222222222222222222222222222222222222" +
		"222323232323232323232323232323232323232323232323232323232323" +
		"232323242424242424242424242424242424242424242424242424242424" +
		"242424242425252525252525252525252525252525252525252525252525" +
		"252525252525252525252525252525252525252525252525252525252525" +
		"252525252525252525252525252525252525252525252525252525252525" +
		"252525252525252525252504000000e400000040e2010000000000070000" +
		"000000000077777777777777777777777777777777777777777777777777" +
		"777777777777776400000000000000888888888888888888888888888888" +
		"888888888888888888888888888888888865000000000000009999999999" +
		"999999999999999999999999999999999999999999999999999999aaaaaa" +
		"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" +
		"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" +
		"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" +
		"aaaaaa293131313131313131313131313131313131313131313131313131" +
		"313131313131323232323232323232323232323232323232323232323232" +
		"323232323232323233333333333333333333333333333333333333333333" +
		"333333333333333333333434343434343434343434343434343434343434" +
		"343434343434343434343434353535353535353535353535353535353535" +
		"353535353535353535353535353536363636363636363636363636363636" +
		"363636363636363636363636363636363737373737373737373737373737" +
		"373737373737373737373737373737373737383838383838383838383838" +
		"383838383838383838383838383838383838383839393939393939393939" +
		"393939393939393939393939393939393939393939393a3a3a3a3a3a3a3a" +
		"3a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3b3b3b3b3b3b" +
		"3b3b3b3b3b3b3b3b3b3b3b3b3b3b3b3b3b3b3b3b3b3b3b3b3b3b3c3c3c3c" +
		"3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3d3d" +
		"3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d" +
		"3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e3e" +
		"3e3e3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f" +
		"3f3f3f3f4040404040404040404040404040404040404040404040404040" +
		"404040404040414141414141414141414141414141414141414141414141" +
		"414141414141414142424242424242424242424242424242424242424242" +
		"424242424242424242424343434343434343434343434343434343434343" +
		"434343434343434343434343444444444444444444444444444444444444" +
		"444444444444444444444444444445454545454545454545454545454545" +
		"454545454545454545454545454545454646464646464646464646464646" +
		"464646464646464646464646464646464646474747474747474747474747" +
		"474747474747474747474747474747474747474748484848484848484848" +
		"484848484848484848484848484848484848484848484949494949494949" +
		"4949494949494949494949494949494949494949494949494a4a4a4a4a4a" +
		"4a4a4a4a4a4a4a4a4a4a4a4a4a4a4a4a4a4a4a4a4a4a4a4a4a4a4b4b4b4b" +
		"4b4b4b4b4b4b4b4b4b4b4b4b4b4b4b4b4b4b4b4b4b4b4b4b4b4b4b4b4c4c" +
		"4c4c4c4c4c4c4c4c4c4c4c4c4c4c4c4c4c4c4c4c4c4c4c4c4c4c4c4c4c4c" +
		"4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d" +
		"4d4d4e4e4e4e4e4e4e4e4e4e4e4e4e4e4e4e4e4e4e4e4e4e4e4e4e4e4e4e" +
		"4e4e4e4e4f4f4f4f4f4f4f4f4f4f4f4f4f4f4f4f4f4f4f4f4f4f4f4f4f4f" +
		"4f4f4f4f4f4f505050505050505050505050505050505050505050505050" +
		"505050505050505051515151515151515151515151515151515151515151" +
		"515151515151515151510b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b" +
		"0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0c0c" +
		"0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c" +
		"00ac23fc060000000d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d" +
		"0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d" +
		"0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d" +
		"0d0d0d0d0d0d0d0d0d0d0d0d0d0d2c010000000000004d00000000000000" +
		"262626262626262626262626262626262626262626262626262626262626" +
		"262626262626262626262626262626262626262626262626262626262626" +
		"262626262626262626262626262626262626262626262626262626262626" +
		"262626262626"
	signedBeaconBlockGoldenRoot = "0x98a3aa78c8bd344bb315583c0512e9b6e2985498bdb44b9504c8845ff5bb8a96"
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

func goldenHash(b byte) common.Hash {
	return common.Hash(bytes.Repeat([]byte{b}, 32))
}

func goldenPubkey(b byte) [48]byte {
	return [48]byte(bytes.Repeat([]byte{b}, 48))
}

func goldenAddress(b byte) [20]byte {
	return [20]byte(bytes.Repeat([]byte{b}, 20))
}

func goldenSignature(b byte) common.Bytes96 {
	return common.Bytes96(bytes.Repeat([]byte{b}, 96))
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

func goldenDeposit() *cltypes.Deposit {
	proof := solid.NewHashVector(cltypes.DepositProofLength)
	for i := range cltypes.DepositProofLength {
		proof.Set(i, goldenHash(0x31+byte(i)))
	}
	return &cltypes.Deposit{
		Proof: proof,
		Data: &cltypes.DepositData{
			PubKey:                common.Bytes48(goldenPubkey(0x0b)),
			WithdrawalCredentials: goldenHash(0x0c),
			Amount:                30_000_000_000,
			Signature:             goldenSignature(0x0d),
		},
	}
}

func goldenSignedBeaconBlock() *cltypes.SignedBeaconBlock {
	block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.Phase0Version)
	block.Block.Slot = 123_456
	block.Block.ProposerIndex = 7
	block.Block.ParentRoot = goldenHash(0xaa)
	block.Block.StateRoot = goldenHash(0xbb)
	block.Block.Body.RandaoReveal = goldenSignature(0xcc)
	block.Block.Body.Eth1Data = &cltypes.Eth1Data{Root: goldenHash(0xdd), DepositCount: 5, BlockHash: goldenHash(0xee)}
	block.Block.Body.Graffiti = goldenHash(0xff)
	block.Block.Body.ProposerSlashings.Append(&cltypes.ProposerSlashing{
		Header1: &cltypes.SignedBeaconBlockHeader{
			Header: &cltypes.BeaconBlockHeader{
				Slot:          10,
				ProposerIndex: 11,
				ParentRoot:    goldenHash(0x12),
				Root:          goldenHash(0x13),
				BodyRoot:      goldenHash(0x14),
			},
			Signature: goldenSignature(0x15),
		},
		Header2: &cltypes.SignedBeaconBlockHeader{
			Header: &cltypes.BeaconBlockHeader{
				Slot:          20,
				ProposerIndex: 21,
				ParentRoot:    goldenHash(0x22),
				Root:          goldenHash(0x23),
				BodyRoot:      goldenHash(0x24),
			},
			Signature: goldenSignature(0x25),
		},
	})
	block.Block.Body.Attestations.Append(goldenAttestation())
	block.Block.Body.Deposits.Append(goldenDeposit())
	block.Block.Body.VoluntaryExits.Append(&cltypes.SignedVoluntaryExit{
		VoluntaryExit: &cltypes.VoluntaryExit{Epoch: 300, ValidatorIndex: 77},
		Signature:     goldenSignature(0x26),
	})
	block.Signature = goldenSignature(0x99)
	return block
}

func TestSSZGoldenSignedBeaconBlock(t *testing.T) {
	block := goldenSignedBeaconBlock()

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
