// Copyright 2017 The go-ethereum Authors
// (original work)
// Copyright 2024 The Erigon Authors
// (modifications)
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

package vm

import (
	"bytes"
	"crypto/elliptic"
	"fmt"
	"math/big"
	"slices"
	"strings"
	"testing"
	"time"

	bls "github.com/consensys/gnark-crypto/ecc/bls12-381"
	"github.com/consensys/gnark-crypto/ecc/bls12-381/fr"
	"github.com/consensys/gnark-crypto/ecc/bn254"
	bn254fp "github.com/consensys/gnark-crypto/ecc/bn254/fp"
	bn254fr "github.com/consensys/gnark-crypto/ecc/bn254/fr"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
)

// Benchmarks the sample inputs from the SHA256 precompile.
func BenchmarkPrecompiledSha256(bench *testing.B) {
	t := precompiledTest{
		Input:    "38d18acb67d25c8bb9942764b62f18e17054f66a817bd4295423adf9ed98873e000000000000000000000000000000000000000000000000000000000000001b38d18acb67d25c8bb9942764b62f18e17054f66a817bd4295423adf9ed98873e789d1dd423d25f0772d2748d60f7e4b81bb14d086eba8e8e8efb6dcff8a4ae02",
		Expected: "811c7003375852fabd0d362e40e68607a12bdabae61a7d068fe5fdd1dbbf2a5d",
		Name:     "128",
	}
	benchmarkPrecompiled(bench, "02", t)
}

// Benchmarks the sample inputs from the RIPEMD precompile.
func BenchmarkPrecompiledRipeMD(b *testing.B) {
	t := precompiledTest{
		Input:    "38d18acb67d25c8bb9942764b62f18e17054f66a817bd4295423adf9ed98873e000000000000000000000000000000000000000000000000000000000000001b38d18acb67d25c8bb9942764b62f18e17054f66a817bd4295423adf9ed98873e789d1dd423d25f0772d2748d60f7e4b81bb14d086eba8e8e8efb6dcff8a4ae02",
		Expected: "0000000000000000000000009215b8d9882ff46f0dfde6684d78e831467f65e6",
		Name:     "128",
	}
	benchmarkPrecompiled(b, "03", t)
}

// Benchmarks the sample inputs from the identiy precompile.
func BenchmarkPrecompiledIdentity(b *testing.B) {
	t := precompiledTest{
		Input:    "38d18acb67d25c8bb9942764b62f18e17054f66a817bd4295423adf9ed98873e000000000000000000000000000000000000000000000000000000000000001b38d18acb67d25c8bb9942764b62f18e17054f66a817bd4295423adf9ed98873e789d1dd423d25f0772d2748d60f7e4b81bb14d086eba8e8e8efb6dcff8a4ae02",
		Expected: "38d18acb67d25c8bb9942764b62f18e17054f66a817bd4295423adf9ed98873e000000000000000000000000000000000000000000000000000000000000001b38d18acb67d25c8bb9942764b62f18e17054f66a817bd4295423adf9ed98873e789d1dd423d25f0772d2748d60f7e4b81bb14d086eba8e8e8efb6dcff8a4ae02",
		Name:     "128",
	}
	benchmarkPrecompiled(b, "04", t)
}

func BenchmarkPrecompiledModExp(b *testing.B) { benchJson("modexp", "05", b) }

func BenchmarkPrecompiledModExpEip2565(b *testing.B) { benchJson("modexp_eip2565", "a5", b) }

func BenchmarkPrecompiledModExpEip7883(b *testing.B) { benchJson("modexp_eip7883", "b5", b) }

func BenchmarkPrecompiledBn254Add(b *testing.B) { benchJson("bn254Add", "06", b) }

func BenchmarkPrecompiledBn254ScalarMul(b *testing.B) { benchJson("bn254ScalarMul", "07", b) }

func BenchmarkPrecompiledBn254ScalarMulInfinity(b *testing.B) {
	input := make([]byte, 96)
	copy(input[64:], bytes.Repeat([]byte{0xff}, 32))
	benchmarkPrecompiled(b, "07", precompiledTest{
		Input:    common.Bytes2Hex(input),
		Expected: common.Bytes2Hex(make([]byte, 64)),
		Name:     "infinity-large-scalar",
	})
}

func BenchmarkPrecompiledBn254Pairing(b *testing.B) { benchJson("bn254Pairing", "08", b) }

func BenchmarkPrecompiledBlake2F(b *testing.B) { benchJson("blake2F", "09", b) }

func BenchmarkPrecompiledEcrecover(b *testing.B) { benchJson("ecRecover", "01", b) }

func BenchmarkPrecompiledBLS12381G1Add(b *testing.B) { benchJson("blsG1Add", "0b", b) }

func BenchmarkPrecompiledBLS12381G1MultiExp(b *testing.B) { benchJson("blsG1MultiExp", "0c", b) }

func BenchmarkPrecompiledBLS12381G2Add(b *testing.B) { benchJson("blsG2Add", "0d", b) }

func BenchmarkPrecompiledBLS12381G2MultiExp(b *testing.B) { benchJson("blsG2MultiExp", "0e", b) }

func BenchmarkPrecompiledBLS12381Pairing(b *testing.B) { benchJson("blsPairing", "0f", b) }

func BenchmarkPrecompiledBLS12381MapG1(b *testing.B) { benchJson("blsMapG1", "10", b) }

func BenchmarkPrecompiledBLS12381MapG2(b *testing.B) { benchJson("blsMapG2", "11", b) }

func BenchmarkPrecompiledPointEvaluation(b *testing.B) { benchJson("pointEvaluation", "0a", b) }

// BenchmarkPrecompiledBLS12381G1MultiExpWorstCase benchmarks the worst case we could find that still fits a gaslimit of 10MGas.
func BenchmarkPrecompiledBLS12381G1MultiExpWorstCase(b *testing.B) {
	task := "0000000000000000000000000000000008d8c4a16fb9d8800cce987c0eadbb6b3b005c213d44ecb5adeed713bae79d606041406df26169c35df63cf972c94be1" +
		"0000000000000000000000000000000011bc8afe71676e6730702a46ef817060249cd06cd82e6981085012ff6d013aa4470ba3a2c71e13ef653e1e223d1ccfe9" +
		"FFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFF"
	input := strings.Repeat(task, 4788)
	testcase := precompiledTest{
		Input:       input,
		Expected:    "0000000000000000000000000000000005a6310ea6f2a598023ae48819afc292b4dfcb40aabad24a0c2cb6c19769465691859eeb2a764342a810c5038d700f18000000000000000000000000000000001268ac944437d15923dc0aec00daa9250252e43e4b35ec7a19d01f0d6cd27f6e139d80dae16ba1c79cc7f57055a93ff5",
		Name:        "WorstCaseG1",
		NoBenchmark: false,
	}
	benchmarkPrecompiled(b, "0c", testcase)
}

// BenchmarkPrecompiledBLS12381G2MultiExpWorstCase benchmarks the worst case we could find that still fits a gaslimit of 10MGas.
func BenchmarkPrecompiledBLS12381G2MultiExpWorstCase(b *testing.B) {
	task := "000000000000000000000000000000000d4f09acd5f362e0a516d4c13c5e2f504d9bd49fdfb6d8b7a7ab35a02c391c8112b03270d5d9eefe9b659dd27601d18f" +
		"000000000000000000000000000000000fd489cb75945f3b5ebb1c0e326d59602934c8f78fe9294a8877e7aeb95de5addde0cb7ab53674df8b2cfbb036b30b99" +
		"00000000000000000000000000000000055dbc4eca768714e098bbe9c71cf54b40f51c26e95808ee79225a87fb6fa1415178db47f02d856fea56a752d185f86b" +
		"000000000000000000000000000000001239b7640f416eb6e921fe47f7501d504fadc190d9cf4e89ae2b717276739a2f4ee9f637c35e23c480df029fd8d247c7" +
		"FFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFF"
	input := strings.Repeat(task, 1041)

	testcase := precompiledTest{
		Input:       input,
		Expected:    "0000000000000000000000000000000018f5ea0c8b086095cfe23f6bb1d90d45de929292006dba8cdedd6d3203af3c6bbfd592e93ecb2b2c81004961fdcbb46c00000000000000000000000000000000076873199175664f1b6493a43c02234f49dc66f077d3007823e0343ad92e30bd7dc209013435ca9f197aca44d88e9dac000000000000000000000000000000000e6f07f4b23b511eac1e2682a0fc224c15d80e122a3e222d00a41fab15eba645a700b9ae84f331ae4ed873678e2e6c9b000000000000000000000000000000000bcb4849e460612aaed79617255fd30c03f51cf03d2ed4163ca810c13e1954b1e8663157b957a601829bb272a4e6c7b8",
		Name:        "WorstCaseG2",
		NoBenchmark: false,
	}
	benchmarkPrecompiled(b, "0e", testcase)
}

// Benchmarks the sample inputs from the P256VERIFY precompile.
func BenchmarkPrecompiledP256Verify(b *testing.B) {
	testcase := precompiledTest{
		Input:    "4cee90eb86eaa050036147a12d49004b6b9c72bd725d39d4785011fe190f0b4da73bd4903f0ce3b639bbbf6e8e80d16931ff4bcf5993d58468e8fb19086e8cac36dbcd03009df8c59286b162af3bd7fcc0450c9aa81be5d10d312af6c66b1d604aebd3099c618202fcfe16ae7770b0c49ab5eadf74b754204a3bb6060e44eff37618b065f9832de4ca6ca971a7a1adc826d0f7c00181a5fb2ddf79ae00b4e10e",
		Expected: "0000000000000000000000000000000000000000000000000000000000000001",
		Name:     "p256Verify",
	}
	benchmarkPrecompiled(b, "100", testcase)
}

func benchmarkPrecompiled(b *testing.B, addr string, test precompiledTest) {
	if test.NoBenchmark {
		return
	}
	p := allPrecompiles[common.HexToAddress(addr)]
	in := common.Hex2Bytes(test.Input)
	reqGas := p.RequiredGas(in)

	var (
		res  []byte
		err  error
		data = make([]byte, len(in))
	)

	b.Run(fmt.Sprintf("%s-Gas=%d", test.Name, reqGas), func(bench *testing.B) {
		bench.ReportAllocs()
		start := time.Now()
		bench.ResetTimer()
		for i := 0; i < bench.N; i++ {
			copy(data, in)
			res, _, err = RunPrecompiledContract(p, data, mdgas.MdGas{Execution: reqGas}, nil, nil)
		}
		bench.StopTimer()
		elapsed := max(uint64(time.Since(start)), 1)
		gasUsed := reqGas * uint64(bench.N)
		bench.ReportMetric(float64(reqGas), "gas/op")
		// Keep it as uint64, multiply 100 to get two digit float later
		mgasps := (100 * 1000 * gasUsed) / elapsed
		bench.ReportMetric(float64(mgasps)/100, "mgas/s")
		// Check if it is correct
		if err != nil {
			bench.Error(err)
			return
		}
		if common.Bytes2Hex(res) != test.Expected {
			bench.Errorf("Expected %v, got %v", test.Expected, common.Bytes2Hex(res))
			return
		}
	})
}

func benchJson(name, addr string, b *testing.B) {
	tests, err := loadJson(name)
	if err != nil {
		b.Fatal(err)
	}
	for _, test := range tests {
		benchmarkPrecompiled(b, addr, test)
	}
}

func BenchmarkBLSRepeatedPoints(b *testing.B) {
	_, _, g1, g2 := bls.Generators()
	for _, size := range []int{1, 16, 128} {
		for _, tc := range []struct {
			name  string
			point []byte
			p     PrecompiledContract
		}{{"G1", encodePointG1(&g1), &bls12381G1MultiExp{}}, {"G2", encodePointG2(&g2), &bls12381G2MultiExp{}}} {
			b.Run(fmt.Sprintf("%s/%d", tc.name, size), func(b *testing.B) {
				pair := make([]byte, len(tc.point)+32)
				copy(pair, tc.point)
				pair[len(pair)-1] = 1
				input := bytes.Repeat(pair, size)
				b.ReportAllocs()
				for b.Loop() {
					if _, err := tc.p.Run(input); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

func BenchmarkModExpKnownPrimes(b *testing.B) {
	inverse := func(p *big.Int, pad int) []byte {
		mod := append(make([]byte, pad), p.Bytes()...)
		return modExpInput(bytes.Repeat([]byte{0xa7}, 32), new(big.Int).Sub(p, big.NewInt(2)).Bytes(), mod)
	}
	cases := []struct {
		name  string
		input []byte
	}{
		{"bn254_r", inverse(bn254fr.Modulus(), 0)},
		{"bn254_r_padded", inverse(bn254fr.Modulus(), 32)},
		{"bn254_p", inverse(bn254fp.Modulus(), 0)},
		{"bls12381_r", inverse(fr.Modulus(), 0)},
		{"secp256k1_p", inverse(crypto.S256().Params().P, 0)},
		{"secp256k1_n", inverse(crypto.S256().Params().N, 0)},
		{"p256_p", inverse(elliptic.P256().Params().P, 0)},
		{"p256_n", inverse(elliptic.P256().Params().N, 0)},
		{"other_odd_32", modExpInput(bytes.Repeat([]byte{0xa7}, 32), bytes.Repeat([]byte{0x9b}, 32), bytes.Repeat([]byte{0xc5}, 32))},
	}
	p := &bigModExp{eip2565: true, osaka: true}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			for b.Loop() {
				if _, err := p.Run(tc.input); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkBn254PairingRepeatedG2 runs the pairing precompile on inputs shaped like SNARK verifier calls:
// verifying-key G2 points repeat across calls, proof points do not.
func BenchmarkBn254PairingRepeatedG2(b *testing.B) {
	_, _, g1, g2 := bn254.Generators()
	pair := func(k int64, q []byte) []byte {
		var p bn254.G1Affine
		p.ScalarMultiplication(&g1, big.NewInt(k))
		x := p.RawBytes()
		return slices.Concat(x[:], q)
	}
	fresh := make([][]byte, 4096)
	for i := range fresh {
		var q bn254.G2Affine
		q.ScalarMultiplication(&g2, big.NewInt(int64(1000+i)))
		b := q.RawBytes()
		fresh[i] = b[:]
	}
	fixed := fresh[:3]
	fresh = fresh[3:]
	for _, tc := range []struct {
		name  string
		input func(i int) []byte
	}{
		{"4_pairs_repeated", func(int) []byte {
			return slices.Concat(pair(1, fixed[0]), pair(2, fixed[1]), pair(3, fixed[2]), pair(4, fresh[0]))
		}},
		{"4_pairs_3_fixed_g2", func(i int) []byte {
			return slices.Concat(pair(1, fixed[0]), pair(2, fixed[1]), pair(3, fixed[2]), pair(4, fresh[i%len(fresh)]))
		}},
		{"4_pairs_new_g2", func(i int) []byte {
			j := 4 * i % (len(fresh) - 3)
			return slices.Concat(pair(1, fresh[j]), pair(2, fresh[j+1]), pair(3, fresh[j+2]), pair(4, fresh[j+3]))
		}},
		{"4_pairs_new_g2_twice", func(i int) []byte {
			j := 4 * (i / 2) % (len(fresh) - 3)
			return slices.Concat(pair(1, fresh[j]), pair(2, fresh[j+1]), pair(3, fresh[j+2]), pair(4, fresh[j+3]))
		}},
		{"1_pair_new_g2", func(i int) []byte { return pair(1, fresh[i%len(fresh)]) }},
	} {
		inputs := make([][]byte, 512)
		for i := range inputs {
			inputs[i] = tc.input(i)
		}
		b.Run(tc.name, func(b *testing.B) {
			i := 0
			for b.Loop() {
				if _, err := runBn254Pairing(inputs[i%len(inputs)]); err != nil {
					b.Fatal(err)
				}
				i++
			}
		})
	}
}
