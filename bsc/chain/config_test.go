// Copyright 2026 The Erigon Authors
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

package chain_test

import (
	"maps"
	"math/big"
	"slices"
	"strconv"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	bscchain "github.com/erigontech/erigon/bsc/chain"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/chain/networkname"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
	"github.com/erigontech/erigon/p2p/enode"
)

// TestChapelForkPrecompiles pins that Chapel's fork schedule actually reaches the
// EVM. A fork block parsed into the config but never gated resolves to the previous
// fork's precompile set, which under-charges gas and diverges the state root.
func TestChapelForkPrecompiles(t *testing.T) {
	t.Parallel()

	spec, err := chainspec.ChainSpecByName(networkname.Chapel)
	require.NoError(t, err)

	addr := func(b ...byte) accounts.Address { return accounts.InternAddress(common.BytesToAddress(b)) }
	blsVerify, cometBFT, doubleSign, secp256k1Recover := addr(102), addr(103), addr(104), addr(105)
	pointEvaluation, p256Verify, blsG1Add := addr(0x0a), addr(0x01, 0x00), addr(0x0b)

	for _, tc := range []struct {
		name       string
		block      uint64
		time       uint64
		bls        bool
		cometBFT   string
		doubleSign bool
		cancun     bool
		haber      bool
		prague     bool
	}{
		{"planck", 28196022, 1679276104, false, "", false, false, false, false},
		{"luban", 29613785, 1683534184, true, "CometBFTLightBlockValidate", false, false, false, false},
		{"plato", 29861024, 1684276126, true, "CometBFTLightBlockValidate", false, false, false, false},
		{"hertz", 31103030, 1688004519, true, "CometBFTLightBlockValidateHertz", false, false, false, false},
		{"feynman", 39000000, 1711712272, true, "CometBFTLightBlockValidateHertz", true, false, false, false},
		{"cancun", 40000000, 1714713485, true, "CometBFTLightBlockValidateHertz", true, true, false, false},
		{"haber", 42000000, 1720719209, true, "CometBFTLightBlockValidateHertz", true, true, true, false},
		{"prague", 49000000, 1741722894, true, "CometBFTLightBlockValidateHertz", true, true, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			blockContext := evmtypes.BlockContext{BlockNumber: tc.block, Time: tc.time}
			set := vm.Precompiles(blockContext.Rules(spec.Config))
			assert.Equal(t, tc.doubleSign, set[doubleSign] != nil)
			assert.Equal(t, tc.doubleSign, set[secp256k1Recover] != nil)
			assert.Equal(t, tc.cancun, set[pointEvaluation] != nil)
			assert.Equal(t, tc.prague, set[blsG1Add] != nil)
			if tc.haber {
				require.Contains(t, set, p256Verify)
				assert.Equal(t, params.P256VerifyGas, set[p256Verify].RequiredGas(nil))
			} else {
				assert.NotContains(t, set, p256Verify)
			}
			if !tc.bls {
				require.NotContains(t, set, blsVerify)
				return
			}
			require.Contains(t, set, blsVerify)
			require.Contains(t, set, cometBFT)
			assert.Equal(t, tc.cometBFT, set[cometBFT].Name())
		})
	}
}

// TestChapelMendelActivatesOsaka pins that Mendel is BSC's Osaka: without
// osakaTime the Mendel blocks run under Prague rules.
func TestChapelMendelActivatesOsaka(t *testing.T) {
	t.Parallel()

	spec, err := chainspec.ChainSpecByName(networkname.Chapel)
	require.NoError(t, err)
	cfg := spec.Config

	require.NotNil(t, cfg.MendelTime)
	require.NotNil(t, cfg.OsakaTime)
	assert.Equal(t, *cfg.MendelTime, *cfg.OsakaTime)
	assert.False(t, cfg.IsOsaka(*cfg.MendelTime-1))
	assert.True(t, cfg.IsOsaka(*cfg.MendelTime))

	assert.Equal(t, &params.BlobConfig{Target: 3, Max: 6, BaseFeeUpdateFraction: 3338477}, cfg.GetBlobConfig(*cfg.MendelTime))
}

// TestChapelMendelPrecompiles pins BSC's Osaka precompile set: the Prague BSC set
// with EIP-7823/7883 MODEXP and EIP-7951 P256VERIFY pricing.
func TestChapelMendelPrecompiles(t *testing.T) {
	t.Parallel()

	spec, err := chainspec.ChainSpecByName(networkname.Chapel)
	require.NoError(t, err)

	addr := func(b ...byte) accounts.Address { return accounts.InternAddress(common.BytesToAddress(b)) }
	modExp, p256Verify := addr(0x05), addr(0x01, 0x00)

	// secp256k1 square root, as computed by VRF proof verification:
	// base^((P+1)/4) mod P with 32-byte base, exponent and modulus.
	secp256k1P, _ := new(big.Int).SetString("fffffffffffffffffffffffffffffffffffffffffffffffffffffffefffffc2f", 16)
	sqrtPower := new(big.Int).Rsh(new(big.Int).Add(secp256k1P, big.NewInt(1)), 2)
	word := func(x *big.Int) []byte { return x.FillBytes(make([]byte, 32)) }
	sqrtInput := slices.Concat(word(big.NewInt(32)), word(big.NewInt(32)), word(big.NewInt(32)),
		word(big.NewInt(2)), word(sqrtPower), word(secp256k1P))

	for _, tc := range []struct {
		name      string
		block     uint64
		time      uint64
		modExpGas uint64
		p256Gas   uint64
	}{
		{"fermi", 97510088, 1774319399, 1349, params.P256VerifyGas},
		{"mendel", 97510144, 1774319424, 4048, params.P256VerifyGasEIP7951},
	} {
		t.Run(tc.name, func(t *testing.T) {
			blockContext := evmtypes.BlockContext{BlockNumber: tc.block, Time: tc.time}
			rules := blockContext.Rules(spec.Config)
			set := vm.Precompiles(rules)
			for b := byte(100); b <= 105; b++ {
				require.Contains(t, set, addr(b))
			}
			assert.Equal(t, "CometBFTLightBlockValidateHertz", set[addr(103)].Name())
			assert.Equal(t, tc.modExpGas, set[modExp].RequiredGas(sqrtInput))
			assert.Equal(t, tc.p256Gas, set[p256Verify].RequiredGas(nil))
			assert.ElementsMatch(t, slices.Collect(maps.Keys(set)), vm.ActivePrecompiles(rules))
		})
	}
}

func TestChapelIsPasteur(t *testing.T) {
	t.Parallel()

	spec, err := chainspec.ChainSpecByName(networkname.Chapel)
	require.NoError(t, err)
	cfg := spec.Config

	require.NotNil(t, cfg.PasteurTime)
	assert.Equal(t, uint64(1784601000), *cfg.PasteurTime)
	assert.False(t, cfg.IsPasteur(120346348, 1784600999))
	assert.True(t, cfg.IsPasteur(120346349, 1784601000))
	assert.False(t, cfg.IsPasteur(*cfg.LondonBlock-1, *cfg.PasteurTime))
}

func TestChapelIsJenner(t *testing.T) {
	t.Parallel()

	spec, err := chainspec.ChainSpecByName(networkname.Chapel)
	require.NoError(t, err)
	cfg := spec.Config

	require.NotNil(t, cfg.JennerTime)
	assert.Equal(t, uint64(1793241000), *cfg.JennerTime)
	assert.False(t, cfg.IsJenner(139533775, 1793240999))
	assert.True(t, cfg.IsJenner(139533776, 1793241000))
	assert.False(t, cfg.IsJenner(*cfg.LondonBlock-1, *cfg.JennerTime))

	assert.False(t, (&evmtypes.BlockContext{BlockNumber: 139533775, Time: 1793240999}).Rules(cfg).IsJenner)
	assert.True(t, (&evmtypes.BlockContext{BlockNumber: 139533776, Time: 1793241000}).Rules(cfg).IsJenner)
}

// TestChapelPasteurPrecompiles pins the Pasteur precompile set on the first Pasteur
// block: the legacy Tendermint precompiles are deprecated and the CometBFT light-block
// precompile is priced per input byte.
func TestChapelPasteurPrecompiles(t *testing.T) {
	t.Parallel()

	spec, err := chainspec.ChainSpecByName(networkname.Chapel)
	require.NoError(t, err)

	addr := func(b ...byte) accounts.Address { return accounts.InternAddress(common.BytesToAddress(b)) }
	tmHeader, iavlProof, cometBFT := addr(0x64), addr(0x65), addr(0x67)
	input := make([]byte, 1000)

	for _, tc := range []struct {
		name        string
		block       uint64
		time        uint64
		tmHeader    string
		iavlProof   string
		cometBFT    string
		cometBFTGas uint64
	}{
		{"mendel", 120346348, 1784600999, "TMHeaderValidate", "IAVLMerkleProofValidatePlato", "CometBFTLightBlockValidateHertz", 3000},
		{"pasteur", 120346349, 1784601000, "TMHeaderValidateDeprecated", "IAVLMerkleProofValidateDeprecated", "CometBFTLightBlockValidatePasteur", 3000 + 16*1000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			blockContext := evmtypes.BlockContext{BlockNumber: tc.block, Time: tc.time}
			rules := blockContext.Rules(spec.Config)
			set := vm.Precompiles(rules)
			assert.ElementsMatch(t, slices.Collect(maps.Keys(set)), vm.ActivePrecompiles(rules))
			assert.ElementsMatch(t, slices.Collect(maps.Keys(vm.PrecompiledContractsOsakaForBSC)), vm.ActivePrecompiles(rules))

			assert.Equal(t, tc.tmHeader, set[tmHeader].Name())
			assert.Equal(t, tc.iavlProof, set[iavlProof].Name())
			assert.Equal(t, tc.cometBFT, set[cometBFT].Name())
			assert.Equal(t, params.TendermintHeaderValidateGas, set[tmHeader].RequiredGas(input))
			assert.Equal(t, params.IAVLMerkleProofValidateGas, set[iavlProof].RequiredGas(input))
			assert.Equal(t, tc.cometBFTGas, set[cometBFT].RequiredGas(input))
		})
	}
}

// TestChapelJennerPrecompiles pins the Jenner precompile set on the first Jenner
// block: the Pasteur set with double-sign evidence priced per input byte and the
// millisecond-timestamp precompile at 0x70.
func TestChapelJennerPrecompiles(t *testing.T) {
	t.Parallel()

	spec, err := chainspec.ChainSpecByName(networkname.Chapel)
	require.NoError(t, err)

	addr := func(b ...byte) accounts.Address { return accounts.InternAddress(common.BytesToAddress(b)) }
	doubleSign, milliTimestamp := addr(0x68), addr(0x70)
	input := make([]byte, 1000)

	pasteur := evmtypes.BlockContext{BlockNumber: 139533775, Time: 1793240999}
	set := vm.Precompiles(pasteur.Rules(spec.Config))
	assert.Equal(t, "VerifyDoubleSignEvidence", set[doubleSign].Name())
	assert.Equal(t, params.DoubleSignEvidenceVerifyGas, set[doubleSign].RequiredGas(input))
	assert.NotContains(t, set, milliTimestamp)

	jenner := evmtypes.BlockContext{BlockNumber: 139533776, Time: 1793241000}
	rules := jenner.Rules(spec.Config)
	set = vm.Precompiles(rules)
	assert.ElementsMatch(t, slices.Collect(maps.Keys(set)), vm.ActivePrecompiles(rules))
	assert.ElementsMatch(t, append(slices.Collect(maps.Keys(vm.PrecompiledContractsPasteurForBSC)), milliTimestamp), vm.ActivePrecompiles(rules))

	assert.Equal(t, "VerifyDoubleSignEvidenceJenner", set[doubleSign].Name())
	assert.Equal(t, params.DoubleSignEvidenceVerifyGas+16*1000, set[doubleSign].RequiredGas(input))
	assert.Equal(t, "MilliTimestamp", set[milliTimestamp].Name())
	assert.Equal(t, uint64(20), set[milliTimestamp].RequiredGas(input))
}

func TestChapelIsHooke(t *testing.T) {
	t.Parallel()

	spec, err := chainspec.ChainSpecByName(networkname.Chapel)
	require.NoError(t, err)
	cfg := spec.Config

	require.NotNil(t, cfg.HookeTime)
	assert.Equal(t, uint64(1797834600), *cfg.HookeTime)
	assert.False(t, cfg.IsHooke(149720800, 1797834599))
	assert.True(t, cfg.IsHooke(149720959, 1797834600))

	assert.False(t, (&evmtypes.BlockContext{BlockNumber: 149720800, Time: 1797834599}).Rules(cfg).IsHooke)
	assert.True(t, (&evmtypes.BlockContext{BlockNumber: 149720959, Time: 1797834600}).Rules(cfg).IsHooke)
}

// TestChapelHookePrecompiles pins the Hooke precompile set: the Jenner set with the
// BEP-736 post-quantum signature verifiers at 0x71 and 0x72.
func TestChapelHookePrecompiles(t *testing.T) {
	t.Parallel()

	spec, err := chainspec.ChainSpecByName(networkname.Chapel)
	require.NoError(t, err)

	addr := func(b ...byte) accounts.Address { return accounts.InternAddress(common.BytesToAddress(b)) }
	mlDSA, slhDSA := addr(0x71), addr(0x72)

	jenner := evmtypes.BlockContext{BlockNumber: 149720800, Time: 1797834599}
	set := vm.Precompiles(jenner.Rules(spec.Config))
	assert.NotContains(t, set, mlDSA)
	assert.NotContains(t, set, slhDSA)

	hooke := evmtypes.BlockContext{BlockNumber: 149720959, Time: 1797834600}
	rules := hooke.Rules(spec.Config)
	set = vm.Precompiles(rules)
	assert.ElementsMatch(t, slices.Collect(maps.Keys(set)), vm.ActivePrecompiles(rules))
	assert.ElementsMatch(t, append(slices.Collect(maps.Keys(vm.PrecompiledContractsJennerForBSC)), mlDSA, slhDSA), vm.ActivePrecompiles(rules))

	assert.Equal(t, "MLDSA65Verify", set[mlDSA].Name())
	assert.Equal(t, uint64(9000), set[mlDSA].RequiredGas(nil))
	assert.Equal(t, "SLHDSASHA2128sVerify", set[slhDSA].Name())
	assert.Equal(t, uint64(30000), set[slhDSA].RequiredGas(nil))
}

func TestChapelSpec(t *testing.T) {
	t.Parallel()

	spec, err := chainspec.ChainSpecByName(networkname.Chapel)
	require.NoError(t, err)
	require.False(t, spec.IsEmpty())

	assert.Equal(t, uint64(97), spec.Config.ChainID.Uint64())
	assert.Equal(t, chain.ParliaRules, spec.Config.Rules)
	assert.Equal(t, bscchain.Chapel.GenesisHash, spec.GenesisHash)
}

// TestChapelStaticPeers covers the path setStaticPeers takes when --staticpeers
// is not given: Chapel publishes no bootnodes of its own, so losing this lookup
// would leave the node with nothing to dial.
func TestChapelStaticPeers(t *testing.T) {
	t.Parallel()

	peers := chainspec.StaticPeerURLsOfChain(networkname.Chapel)
	require.Len(t, peers, 4)
	assert.Equal(t, bscchain.Chapel.StaticPeers, peers)

	nodes, err := enode.ParseNodesFromURLs(peers)
	require.NoError(t, err)
	require.Len(t, nodes, 4)
	for _, n := range nodes {
		assert.Equal(t, 30311, n.TCP())
	}
}

func TestChapelForkHelpers(t *testing.T) {
	t.Parallel()

	spec, err := chainspec.ChainSpecByName(networkname.Chapel)
	require.NoError(t, err)
	cfg := spec.Config

	const londonBlock = 31103030
	for _, tc := range []struct {
		name   string
		active func(num, time uint64) bool
		time   uint64
	}{
		{"bohr", cfg.IsBohr, *cfg.BohrTime},
		{"lorentz", cfg.IsLorentz, *cfg.LorentzTime},
		{"maxwell", cfg.IsMaxwell, *cfg.MaxwellTime},
		{"fermi", cfg.IsFermi, *cfg.FermiTime},
	} {
		assert.False(t, tc.active(londonBlock, tc.time-1), tc.name)
		assert.True(t, tc.active(londonBlock, tc.time), tc.name)
		assert.True(t, tc.active(londonBlock, tc.time+1), tc.name)
		assert.False(t, tc.active(londonBlock-1, tc.time), tc.name)
	}
}

func TestBSCSpec(t *testing.T) {
	t.Parallel()

	spec, err := chainspec.ChainSpecByName(networkname.BSC)
	require.NoError(t, err)
	require.False(t, spec.IsEmpty())

	assert.Equal(t, uint64(56), spec.Config.ChainID.Uint64())
	assert.Equal(t, chain.ParliaRules, spec.Config.Rules)
	assert.Equal(t, common.HexToHash("0x0d21840abff46b96c84b2ac9e10e4f5cdaeb5693cb665db62a2f3b02d2d57b5b"), spec.GenesisHash)
	assert.Equal(t, uint64(34140700), *spec.Config.HertzfixBlock)
	assert.Equal(t, uint64(1768357800), *spec.Config.FermiTime)
}

// TestBSCStaticPeers mirrors the Chapel test: the mainnet static peers come from
// bsc-geth's mainnet.zip and the discv4 bootnodes from its params/bootnodes.go,
// all on the devp2p listener port 30311.
func TestBSCStaticPeers(t *testing.T) {
	t.Parallel()

	peers := chainspec.StaticPeerURLsOfChain(networkname.BSC)
	require.Len(t, peers, 6)

	spec, err := chainspec.ChainSpecByName(networkname.BSC)
	require.NoError(t, err)
	require.Len(t, spec.Bootnodes, 6)

	nodes, err := enode.ParseNodesFromURLs(slices.Concat(peers, spec.Bootnodes))
	require.NoError(t, err)
	require.Len(t, nodes, 12)
	for _, n := range nodes {
		assert.Equal(t, 30311, n.TCP())
	}
}

// TestBSCForkPrecompiles is the mainnet counterpart of TestChapelForkPrecompiles.
// Haber shares Cancun's timestamp on mainnet, so P256VERIFY arrives with Cancun.
func TestBSCForkPrecompiles(t *testing.T) {
	t.Parallel()

	spec, err := chainspec.ChainSpecByName(networkname.BSC)
	require.NoError(t, err)

	addr := func(b ...byte) accounts.Address { return accounts.InternAddress(common.BytesToAddress(b)) }
	blsVerify, cometBFT, doubleSign, secp256k1Recover := addr(102), addr(103), addr(104), addr(105)
	pointEvaluation, p256Verify, blsG1Add := addr(0x0a), addr(0x01, 0x00), addr(0x0b)

	for _, tc := range []struct {
		name       string
		block      uint64
		time       uint64
		bls        bool
		cometBFT   string
		doubleSign bool
		cancun     bool
		haber      bool
		prague     bool
	}{
		{"planck", 27281024, 1681259000, false, "", false, false, false, false},
		{"luban", 29020050, 1686460000, true, "CometBFTLightBlockValidate", false, false, false, false},
		{"plato", 30720096, 1691600000, true, "CometBFTLightBlockValidate", false, false, false, false},
		{"hertz", 31302048, 1693350000, true, "CometBFTLightBlockValidateHertz", false, false, false, false},
		{"feynman", 37500000, 1713419340, true, "CometBFTLightBlockValidateHertz", true, false, false, false},
		{"cancun", 39500000, 1718863500, true, "CometBFTLightBlockValidateHertz", true, true, true, false},
		{"prague", 47500000, 1742436600, true, "CometBFTLightBlockValidateHertz", true, true, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			blockContext := evmtypes.BlockContext{BlockNumber: tc.block, Time: tc.time}
			set := vm.Precompiles(blockContext.Rules(spec.Config))
			assert.Equal(t, tc.doubleSign, set[doubleSign] != nil)
			assert.Equal(t, tc.doubleSign, set[secp256k1Recover] != nil)
			assert.Equal(t, tc.cancun, set[pointEvaluation] != nil)
			assert.Equal(t, tc.prague, set[blsG1Add] != nil)
			if tc.haber {
				require.Contains(t, set, p256Verify)
				assert.Equal(t, params.P256VerifyGas, set[p256Verify].RequiredGas(nil))
			} else {
				assert.NotContains(t, set, p256Verify)
			}
			if !tc.bls {
				require.NotContains(t, set, blsVerify)
				return
			}
			require.Contains(t, set, blsVerify)
			require.Contains(t, set, cometBFT)
			assert.Equal(t, tc.cometBFT, set[cometBFT].Name())
		})
	}
}

func TestBSCMendelActivatesOsaka(t *testing.T) {
	t.Parallel()

	spec, err := chainspec.ChainSpecByName(networkname.BSC)
	require.NoError(t, err)
	cfg := spec.Config

	require.NotNil(t, cfg.MendelTime)
	require.NotNil(t, cfg.OsakaTime)
	assert.Equal(t, uint64(1777343400), *cfg.MendelTime)
	assert.Equal(t, *cfg.MendelTime, *cfg.OsakaTime)
	assert.False(t, cfg.IsOsaka(*cfg.MendelTime-1))
	assert.True(t, cfg.IsOsaka(*cfg.MendelTime))

	assert.Equal(t, &params.BlobConfig{Target: 3, Max: 6, BaseFeeUpdateFraction: 3338477}, cfg.GetBlobConfig(*cfg.MendelTime))
}

func TestBSCIsPasteur(t *testing.T) {
	t.Parallel()

	spec, err := chainspec.ChainSpecByName(networkname.BSC)
	require.NoError(t, err)
	cfg := spec.Config

	require.NotNil(t, cfg.PasteurTime)
	assert.Equal(t, uint64(1787625000), *cfg.PasteurTime)
	assert.False(t, cfg.IsPasteur(66000000, 1787624999))
	assert.True(t, cfg.IsPasteur(66000001, 1787625000))
	assert.False(t, cfg.IsPasteur(*cfg.LondonBlock-1, *cfg.PasteurTime))
}

func TestBSCIsJenner(t *testing.T) {
	t.Parallel()

	spec, err := chainspec.ChainSpecByName(networkname.BSC)
	require.NoError(t, err)
	cfg := spec.Config

	require.NotNil(t, cfg.JennerTime)
	assert.Equal(t, uint64(1796697000), *cfg.JennerTime)
	assert.False(t, cfg.IsJenner(*cfg.LondonBlock, 1796696999))
	assert.True(t, cfg.IsJenner(*cfg.LondonBlock, 1796697000))
}

func TestBSCPasteurPrecompiles(t *testing.T) {
	t.Parallel()

	spec, err := chainspec.ChainSpecByName(networkname.BSC)
	require.NoError(t, err)

	addr := func(b ...byte) accounts.Address { return accounts.InternAddress(common.BytesToAddress(b)) }
	tmHeader, iavlProof, cometBFT := addr(0x64), addr(0x65), addr(0x67)
	input := make([]byte, 1000)

	for _, tc := range []struct {
		name        string
		block       uint64
		time        uint64
		tmHeader    string
		iavlProof   string
		cometBFT    string
		cometBFTGas uint64
	}{
		{"mendel", 66000000, 1787624999, "TMHeaderValidate", "IAVLMerkleProofValidatePlato", "CometBFTLightBlockValidateHertz", 3000},
		{"pasteur", 66000001, 1787625000, "TMHeaderValidateDeprecated", "IAVLMerkleProofValidateDeprecated", "CometBFTLightBlockValidatePasteur", 3000 + 16*1000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			blockContext := evmtypes.BlockContext{BlockNumber: tc.block, Time: tc.time}
			rules := blockContext.Rules(spec.Config)
			set := vm.Precompiles(rules)
			assert.ElementsMatch(t, slices.Collect(maps.Keys(set)), vm.ActivePrecompiles(rules))
			assert.ElementsMatch(t, slices.Collect(maps.Keys(vm.PrecompiledContractsOsakaForBSC)), vm.ActivePrecompiles(rules))

			assert.Equal(t, tc.tmHeader, set[tmHeader].Name())
			assert.Equal(t, tc.iavlProof, set[iavlProof].Name())
			assert.Equal(t, tc.cometBFT, set[cometBFT].Name())
			assert.Equal(t, tc.cometBFTGas, set[cometBFT].RequiredGas(input))
		})
	}
}

// TestParliaUpgradeSchedule pins that every system-contract upgrade set is keyed on
// a fork boundary of the same chain config, and that every fork bsc-geth ships
// contract code for has one. A fork at genesis (mainnet Ramanujan and Niels) is
// already in the genesis alloc and has no upgrade entry.
func TestParliaUpgradeSchedule(t *testing.T) {
	t.Parallel()

	for _, network := range []string{networkname.BSC, networkname.Chapel} {
		t.Run(network, func(t *testing.T) {
			spec, err := chainspec.ChainSpecByName(network)
			require.NoError(t, err)
			cfg := spec.Config

			want := map[string]struct{}{}
			for _, v := range []*uint64{
				cfg.RamanujanBlock, cfg.NielsBlock, cfg.MirrorSyncBlock, cfg.BrunoBlock, cfg.EulerBlock, cfg.GibbsBlock,
				cfg.MoranBlock, cfg.PlanckBlock, cfg.LubanBlock, cfg.PlatoBlock,
				cfg.KeplerTime, cfg.FeynmanTime, cfg.FeynmanFixTime, cfg.HaberFixTime, cfg.BohrTime, cfg.PascalTime,
				cfg.LorentzTime, cfg.MaxwellTime, cfg.FermiTime, cfg.PasteurTime,
			} {
				require.NotNil(t, v)
				if *v != 0 {
					want[strconv.FormatUint(*v, 10)] = struct{}{}
				}
			}
			if cfg.JennerTime != nil {
				want[strconv.FormatUint(*cfg.JennerTime, 10)] = struct{}{}
			}
			got := map[string]struct{}{}
			for k := range cfg.Parlia.BlockAlloc {
				got[k] = struct{}{}
			}
			assert.Equal(t, want, got)
		})
	}
}

func TestBSCSpecsForkOrder(t *testing.T) {
	t.Parallel()

	for _, network := range []string{networkname.BSC, networkname.Chapel} {
		spec, err := chainspec.ChainSpecByName(network)
		require.NoError(t, err)
		require.NoError(t, spec.Config.CheckConfigForkOrder(), network)
	}
}

func TestChapelTimestampForkChangeIsIncompatible(t *testing.T) {
	t.Parallel()

	spec, err := chainspec.ChainSpecByName(networkname.Chapel)
	require.NoError(t, err)
	stored := spec.Config
	head, headTime := uint64(139533775), uint64(1793240999)

	require.Nil(t, stored.CheckCompatible(stored, head, headTime))

	movedPasteur := *stored
	movedPasteur.PasteurTime = common.NewUint64(*stored.PasteurTime + 1)
	compatErr := stored.CheckCompatible(&movedPasteur, head, headTime)
	require.NotNil(t, compatErr)
	assert.Equal(t, *stored.PasteurTime-1, compatErr.RewindToTime)

	laterJenner := *stored
	laterJenner.JennerTime = common.NewUint64(*stored.JennerTime + 1)
	require.Nil(t, stored.CheckCompatible(&laterJenner, head, headTime))
}

func TestChapelRoutesCAS20FromJenner(t *testing.T) {
	spec, err := chainspec.ChainSpecByName(networkname.Chapel)
	require.NoError(t, err)

	registry := accounts.InternAddress(common.HexToAddress("0x7020000000000000000000000000000000000001"))
	isActivated := make([]byte, 4+32)
	copy(isActivated, crypto.Keccak256([]byte("isActivated(bytes32)"))[:4])
	call := func(number, time uint64) []byte {
		ibs := state.New(state.NewNoopReader())
		defer ibs.Close()
		bc := evmtypes.BlockContext{
			CanTransfer: func(evmtypes.IntraBlockState, accounts.Address, uint256.Int) (bool, error) { return true, nil },
			BlockNumber: number,
			Time:        time,
		}
		evm := vm.NewEVM(bc, evmtypes.TxContext{}, ibs, spec.Config, vm.Config{})
		ret, _, _, err := evm.StaticCall(accounts.ZeroAddress, registry, isActivated, mdgas.MdGas{Execution: 100_000})
		require.NoError(t, err)
		return ret
	}

	assert.Empty(t, call(139533775, 1793240999))
	assert.Equal(t, make([]byte, 32), call(139533776, 1793241000))
}
