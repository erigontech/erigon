// Copyright 2014 The go-ethereum Authors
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
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"math/big"
	"math/bits"
	"runtime"
	"slices"

	"github.com/consensys/gnark-crypto/ecc"
	bls12381 "github.com/consensys/gnark-crypto/ecc/bls12-381"
	"github.com/consensys/gnark-crypto/ecc/bls12-381/fp"
	"github.com/consensys/gnark-crypto/ecc/bls12-381/fr"
	"github.com/consensys/gnark-crypto/ecc/bn254"
	bn254fp "github.com/consensys/gnark-crypto/ecc/bn254/fp"
	bn254fr "github.com/consensys/gnark-crypto/ecc/bn254/fr"
	evmone "github.com/erigontech/evmone_precompiles"
	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/bitutil"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/crypto/blake2b"
	libbls12381 "github.com/erigontech/erigon/common/crypto/bls12381"
	libbn254 "github.com/erigontech/erigon/common/crypto/bn254"
	libkzg "github.com/erigontech/erigon/common/crypto/kzg"
	"github.com/erigontech/erigon/common/crypto/secp256r1"
	"github.com/erigontech/erigon/common/math"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"

	//lint:ignore SA1019 Needed for precompile
	"golang.org/x/crypto/ripemd160"
)

// PrecompiledContract is the input-dependent part of a native Go contract.
// RequiredGas is charged before Run. State-dependent work belongs to
// StatefulPrecompiledContract and is performed by RunPrecompiledContract.
type PrecompiledContract interface {
	RequiredGas(input []byte) uint64
	Run(input []byte) ([]byte, error)
	Name() string
}

// StatefulPrecompiledContract adds a state-dependent step after a successful Run.
// RunState receives the original input, Run's output and the remaining gas.
// Only Run's result may be cached. RunState must run even on cache hits
// because the state can change between calls.
type StatefulPrecompiledContract interface {
	RunState(ts *state.TransactionState, input, output []byte, gas mdgas.MdGas, tracer *tracing.Hooks) ([]byte, mdgas.MdGas, error)
}

// PrecompiledContracts contains the precompiled contracts supported at the given fork.
type PrecompiledContracts map[accounts.Address]PrecompiledContract

func ActivePrecompiledContracts(chainRules *chain.Rules) PrecompiledContracts {
	return maps.Clone(Precompiles(chainRules))
}

// forkTier indexes forkSets. It is derived from chainRules by the single
// switch in forkTierFor, so the contracts map and the address list
// for a fork can never drift apart the way two independent switches could.
type forkTier int8

const (
	forkHomestead forkTier = iota
	forkByzantium
	forkIstanbul
	forkBerlin
	forkCancun
	forkPrague
	forkOsaka
	forkBogota
	forkTierCount
)

type mergedPrecompileSet struct {
	contracts PrecompiledContracts
	addresses []accounts.Address
}

var forkSets [forkTierCount]mergedPrecompileSet

func forkTierFor(chainRules *chain.Rules) forkTier {
	switch {
	case chainRules.IsBogota:
		return forkBogota
	case chainRules.IsOsaka:
		return forkOsaka
	case chainRules.IsPrague:
		return forkPrague
	case chainRules.IsCancun:
		return forkCancun
	case chainRules.IsBerlin:
		return forkBerlin
	case chainRules.IsIstanbul:
		return forkIstanbul
	case chainRules.IsByzantium:
		return forkByzantium
	default:
		return forkHomestead
	}
}

func activeSet(chainRules *chain.Rules) *mergedPrecompileSet {
	return &resolveChainSets(rulesChainID(chainRules))[forkTierFor(chainRules)]
}

// Precompiles returns the precompiles active under chainRules.
func Precompiles(chainRules *chain.Rules) PrecompiledContracts {
	return activeSet(chainRules).contracts
}

// PrecompiledContractsHomestead contains the default set of pre-compiled Ethereum
// contracts used in the Frontier and Homestead releases.
var PrecompiledContractsHomestead = PrecompiledContracts{
	accounts.InternAddress(common.BytesToAddress([]byte{1})): &ecrecover{},
	accounts.InternAddress(common.BytesToAddress([]byte{2})): &sha256hash{},
	accounts.InternAddress(common.BytesToAddress([]byte{3})): &ripemd160hash{},
	accounts.InternAddress(common.BytesToAddress([]byte{4})): &dataCopy{},
}

// PrecompiledContractsByzantium contains the default set of pre-compiled Ethereum
// contracts used in the Byzantium release.
var PrecompiledContractsByzantium = PrecompiledContracts{
	accounts.InternAddress(common.BytesToAddress([]byte{1})): &ecrecover{},
	accounts.InternAddress(common.BytesToAddress([]byte{2})): &sha256hash{},
	accounts.InternAddress(common.BytesToAddress([]byte{3})): &ripemd160hash{},
	accounts.InternAddress(common.BytesToAddress([]byte{4})): &dataCopy{},
	accounts.InternAddress(common.BytesToAddress([]byte{5})): &bigModExp{eip2565: false},
	accounts.InternAddress(common.BytesToAddress([]byte{6})): &bn254AddByzantium{},
	accounts.InternAddress(common.BytesToAddress([]byte{7})): &bn254ScalarMulByzantium{},
	accounts.InternAddress(common.BytesToAddress([]byte{8})): &bn254PairingByzantium{},
}

// PrecompiledContractsIstanbul contains the default set of pre-compiled Ethereum
// contracts used in the Istanbul release.
var PrecompiledContractsIstanbul = PrecompiledContracts{
	accounts.InternAddress(common.BytesToAddress([]byte{1})): &ecrecover{},
	accounts.InternAddress(common.BytesToAddress([]byte{2})): &sha256hash{},
	accounts.InternAddress(common.BytesToAddress([]byte{3})): &ripemd160hash{},
	accounts.InternAddress(common.BytesToAddress([]byte{4})): &dataCopy{},
	accounts.InternAddress(common.BytesToAddress([]byte{5})): &bigModExp{eip2565: false},
	accounts.InternAddress(common.BytesToAddress([]byte{6})): &bn254AddIstanbul{},
	accounts.InternAddress(common.BytesToAddress([]byte{7})): &bn254ScalarMulIstanbul{},
	accounts.InternAddress(common.BytesToAddress([]byte{8})): &bn254PairingIstanbul{},
	accounts.InternAddress(common.BytesToAddress([]byte{9})): &blake2F{},
}

// PrecompiledContractsBerlin contains the default set of pre-compiled Ethereum
// contracts used in the Berlin release.
var PrecompiledContractsBerlin = PrecompiledContracts{
	accounts.InternAddress(common.BytesToAddress([]byte{1})): &ecrecover{},
	accounts.InternAddress(common.BytesToAddress([]byte{2})): &sha256hash{},
	accounts.InternAddress(common.BytesToAddress([]byte{3})): &ripemd160hash{},
	accounts.InternAddress(common.BytesToAddress([]byte{4})): &dataCopy{},
	accounts.InternAddress(common.BytesToAddress([]byte{5})): &bigModExp{eip2565: true},
	accounts.InternAddress(common.BytesToAddress([]byte{6})): &bn254AddIstanbul{},
	accounts.InternAddress(common.BytesToAddress([]byte{7})): &bn254ScalarMulIstanbul{},
	accounts.InternAddress(common.BytesToAddress([]byte{8})): &bn254PairingIstanbul{},
	accounts.InternAddress(common.BytesToAddress([]byte{9})): &blake2F{},
}

var PrecompiledContractsCancun = PrecompiledContracts{
	accounts.InternAddress(common.BytesToAddress([]byte{0x01})): &ecrecover{},
	accounts.InternAddress(common.BytesToAddress([]byte{0x02})): &sha256hash{},
	accounts.InternAddress(common.BytesToAddress([]byte{0x03})): &ripemd160hash{},
	accounts.InternAddress(common.BytesToAddress([]byte{0x04})): &dataCopy{},
	accounts.InternAddress(common.BytesToAddress([]byte{0x05})): &bigModExp{eip2565: true},
	accounts.InternAddress(common.BytesToAddress([]byte{0x06})): &bn254AddIstanbul{},
	accounts.InternAddress(common.BytesToAddress([]byte{0x07})): &bn254ScalarMulIstanbul{},
	accounts.InternAddress(common.BytesToAddress([]byte{0x08})): &bn254PairingIstanbul{},
	accounts.InternAddress(common.BytesToAddress([]byte{0x09})): &blake2F{},
	accounts.InternAddress(common.BytesToAddress([]byte{0x0a})): &pointEvaluation{},
}

var PrecompiledContractsPrague = PrecompiledContracts{
	accounts.InternAddress(common.BytesToAddress([]byte{0x01})): &ecrecover{},
	accounts.InternAddress(common.BytesToAddress([]byte{0x02})): &sha256hash{},
	accounts.InternAddress(common.BytesToAddress([]byte{0x03})): &ripemd160hash{},
	accounts.InternAddress(common.BytesToAddress([]byte{0x04})): &dataCopy{},
	accounts.InternAddress(common.BytesToAddress([]byte{0x05})): &bigModExp{eip2565: true},
	accounts.InternAddress(common.BytesToAddress([]byte{0x06})): &bn254AddIstanbul{},
	accounts.InternAddress(common.BytesToAddress([]byte{0x07})): &bn254ScalarMulIstanbul{},
	accounts.InternAddress(common.BytesToAddress([]byte{0x08})): &bn254PairingIstanbul{},
	accounts.InternAddress(common.BytesToAddress([]byte{0x09})): &blake2F{},
	accounts.InternAddress(common.BytesToAddress([]byte{0x0a})): &pointEvaluation{},
	accounts.InternAddress(common.BytesToAddress([]byte{0x0b})): &bls12381G1Add{},
	accounts.InternAddress(common.BytesToAddress([]byte{0x0c})): &bls12381G1MultiExp{},
	accounts.InternAddress(common.BytesToAddress([]byte{0x0d})): &bls12381G2Add{},
	accounts.InternAddress(common.BytesToAddress([]byte{0x0e})): &bls12381G2MultiExp{},
	accounts.InternAddress(common.BytesToAddress([]byte{0x0f})): &bls12381Pairing{},
	accounts.InternAddress(common.BytesToAddress([]byte{0x10})): &bls12381MapFpToG1{},
	accounts.InternAddress(common.BytesToAddress([]byte{0x11})): &bls12381MapFp2ToG2{},
}

var PrecompiledContractsOsaka = PrecompiledContracts{
	accounts.InternAddress(common.BytesToAddress([]byte{0x01})):       &ecrecover{},
	accounts.InternAddress(common.BytesToAddress([]byte{0x02})):       &sha256hash{},
	accounts.InternAddress(common.BytesToAddress([]byte{0x03})):       &ripemd160hash{},
	accounts.InternAddress(common.BytesToAddress([]byte{0x04})):       &dataCopy{},
	accounts.InternAddress(common.BytesToAddress([]byte{0x05})):       &bigModExp{osaka: true},
	accounts.InternAddress(common.BytesToAddress([]byte{0x06})):       &bn254AddIstanbul{},
	accounts.InternAddress(common.BytesToAddress([]byte{0x07})):       &bn254ScalarMulIstanbul{},
	accounts.InternAddress(common.BytesToAddress([]byte{0x08})):       &bn254PairingIstanbul{},
	accounts.InternAddress(common.BytesToAddress([]byte{0x09})):       &blake2F{},
	accounts.InternAddress(common.BytesToAddress([]byte{0x0a})):       &pointEvaluation{},
	accounts.InternAddress(common.BytesToAddress([]byte{0x0b})):       &bls12381G1Add{},
	accounts.InternAddress(common.BytesToAddress([]byte{0x0c})):       &bls12381G1MultiExp{},
	accounts.InternAddress(common.BytesToAddress([]byte{0x0d})):       &bls12381G2Add{},
	accounts.InternAddress(common.BytesToAddress([]byte{0x0e})):       &bls12381G2MultiExp{},
	accounts.InternAddress(common.BytesToAddress([]byte{0x0f})):       &bls12381Pairing{},
	accounts.InternAddress(common.BytesToAddress([]byte{0x10})):       &bls12381MapFpToG1{},
	accounts.InternAddress(common.BytesToAddress([]byte{0x11})):       &bls12381MapFp2ToG2{},
	accounts.InternAddress(common.BytesToAddress([]byte{0x01, 0x00})): &p256Verify{eip7951: true},
}

var PrecompiledContractsBogota = func() PrecompiledContracts {
	contracts := maps.Clone(PrecompiledContractsOsaka)
	contracts[accounts.InternAddress(common.BytesToAddress([]byte{0x01}))] = &ecrecoverAccountCode{}
	return contracts
}()

// Deprecated: prefer ActivePrecompiles, which includes the registered chain's
// overlay. These are the built-in addresses for a fork and nothing else.
var (
	PrecompiledAddressesHomestead []accounts.Address
	PrecompiledAddressesByzantium []accounts.Address
	PrecompiledAddressesIstanbul  []accounts.Address
	PrecompiledAddressesBerlin    []accounts.Address
	PrecompiledAddressesCancun    []accounts.Address
	PrecompiledAddressesPrague    []accounts.Address
	PrecompiledAddressesOsaka     []accounts.Address
)

func init() {
	for tier, tierSet := range [forkTierCount]struct {
		contracts PrecompiledContracts
		addresses *[]accounts.Address
	}{
		forkHomestead: {PrecompiledContractsHomestead, &PrecompiledAddressesHomestead},
		forkByzantium: {PrecompiledContractsByzantium, &PrecompiledAddressesByzantium},
		forkIstanbul:  {PrecompiledContractsIstanbul, &PrecompiledAddressesIstanbul},
		forkBerlin:    {PrecompiledContractsBerlin, &PrecompiledAddressesBerlin},
		forkCancun:    {PrecompiledContractsCancun, &PrecompiledAddressesCancun},
		forkPrague:    {PrecompiledContractsPrague, &PrecompiledAddressesPrague},
		forkOsaka:     {PrecompiledContractsOsaka, &PrecompiledAddressesOsaka},
		forkBogota:    {PrecompiledContractsBogota, nil},
	} {
		for address, p := range tierSet.contracts {
			tierSet.contracts[address] = cachePrecompile(p, forkTier(tier), address.Value())
		}
		forkSets[tier] = mergedPrecompileSet{tierSet.contracts, slices.Collect(maps.Keys(tierSet.contracts))}
		if tierSet.addresses != nil {
			*tierSet.addresses = forkSets[tier].addresses
		}
	}
}

// ActivePrecompiles returns the addresses of the precompiles enabled with the
// current configuration.
func ActivePrecompiles(rules *chain.Rules) []accounts.Address {
	return activeSet(rules).addresses
}

// RunPrecompiledContract charges the input-dependent gas, runs the precompile,
// then performs its optional state-dependent step. That step requires a non-nil ts.
// It returns the output, remaining gas, and any error. Paid charges are deducted
// even on error; the caller burns any remaining execution gas on exceptional halt.
func RunPrecompiledContract(p PrecompiledContract, input []byte, suppliedGas mdgas.MdGas, ts *state.TransactionState, tracer *tracing.Hooks) ([]byte, mdgas.MdGas, error) {
	gasCost := p.RequiredGas(input)
	if suppliedGas.Execution < gasCost {
		return nil, suppliedGas, ErrOutOfGas
	}

	remaining := suppliedGas
	remaining.Execution -= gasCost
	if tracer.HasGasChangeHook() {
		tracer.EmitGasChange(suppliedGas, remaining, tracing.GasChangeCallPrecompiledContract)
	}
	output, err := p.Run(input)
	if err != nil {
		return output, remaining, err
	}
	if stateful, ok := p.(StatefulPrecompiledContract); ok {
		return stateful.RunState(ts, input, output, remaining, tracer)
	}
	return output, remaining, nil
}

// outputAppender is a precompile that can append its output to a reused buffer. dst must not overlap
// input. The result is memory the caller may write.
type outputAppender interface {
	RunAppend(dst, input []byte) ([]byte, error)
}

// ECRECOVER implemented as a native contract.
type ecrecover struct{}

const ecRecoverInputLength = 128

func (c *ecrecover) RequiredGas(input []byte) uint64 {
	return params.EcrecoverGas
}

func (c *ecrecover) Run(input []byte) ([]byte, error) {
	return c.RunAppend(nil, input)
}

func validEcrecoverInput(input []byte) bool {
	// "input" is (hash, v, r, s), each 32 bytes
	// but for ecrecover we want (r, s, v)

	r := new(uint256.Int).SetBytes(input[64:96])
	s := new(uint256.Int).SetBytes(input[96:128])
	v := input[63] - 27

	// tighter sig s values input homestead only apply to txn sigs
	return !bitutil.TestBytes(input[32:63]) && crypto.TransactionSignatureIsValid(v, r, s, true /* allowPreEip2s */)
}

func (c *ecrecover) RunAppend(dst, input []byte) ([]byte, error) {
	input = common.RightPadBytes(input, ecRecoverInputLength)
	if !validEcrecoverInput(input) {
		return dst, nil
	}
	// We must make sure not to modify the 'input', so placing the 'v' along with
	// the signature needs to be done on a new allocation
	var sig [65]byte
	copy(sig[:], input[64:128])
	sig[64] = input[63] - 27
	// v needs to be at the end for libsecp256k1
	pubKey, err := crypto.Ecrecover(input[:32], sig[:])
	// make sure the public key is a valid one
	if err != nil {
		return dst, nil
	}

	// the first byte of pubkey is bitcoin heritage
	h := crypto.Keccak256Hash(pubKey[1:])
	var pad [12]byte
	return append(append(slices.Grow(dst, 32), pad[:]...), h[12:]...), nil
}

func (c *ecrecover) Name() string {
	return "ECREC"
}

type ecrecoverAccountCode struct {
	ecrecover
}

func (*ecrecoverAccountCode) RunState(ts *state.TransactionState, input, output []byte, gas mdgas.MdGas, tracer *tracing.Hooks) ([]byte, mdgas.MdGas, error) {
	if len(output) == 0 {
		return nil, gas, nil
	}
	signer := accounts.InternAddress(common.BytesToAddress(output))
	accessGas := codeAccessGas(ts, signer, tracer)
	remaining, _, ok := useMdGas(gas, accessGas, mdgas.ExecutionGas, tracer, tracing.GasChangeCallPrecompiledContract)
	if !ok {
		return nil, gas, ErrOutOfGas
	}
	recordCodeAccess(ts, signer, tracer)
	allowed, err := ecrecoverCodeAllowed(ts, signer)
	if err != nil {
		return nil, remaining, fmt.Errorf("%w: %w", ErrTransactionStateFailed, err)
	}
	if !allowed && !hasEcrecoverVouch(ts, signer, input) {
		return nil, remaining, nil
	}
	return output, remaining, nil
}

// ecrecoverCodeAllowed reads the code only when its size fits a delegation indicator.
func ecrecoverCodeAllowed(ts *state.TransactionState, signer accounts.Address) (bool, error) {
	size, err := ts.GetCodeSize(signer)
	if err != nil || size != types.DelegateDesignationCodeSize {
		return size == 0, err
	}
	code, err := ts.GetCode(signer)
	return types.EcrecoverCodeAllowed(code), err
}

var ecrecoverVouchPrefix = crypto.Keccak256Hash([]byte("EIP-8151 vouch"))

func hasEcrecoverVouch(ts *state.TransactionState, signer accounts.Address, input []byte) bool {
	// Deriving the vouch key costs two Keccak permutations even on a recovery cache hit.
	if !ts.HasTransientSlots(signer) {
		return false
	}

	// A vouch covers the 128 bytes ECRECOVER reads. Inputs share a vouch if they
	// match after right-padding with zeros or truncation to that length.
	var preimage [len(ecrecoverVouchPrefix) + ecRecoverInputLength]byte
	copy(preimage[:], ecrecoverVouchPrefix[:])
	copy(preimage[len(ecrecoverVouchPrefix):], input)
	key := state.TransientKey(crypto.Keccak256Hash(preimage[:]).U256())
	vouch := ts.GetTransientState(signer, &key)
	return !vouch.IsZero()
}

func codeAccessGas(ts *state.TransactionState, address accounts.Address, tracer *tracing.Hooks) uint64 {
	if tracer != nil && tracer.OnAccountAccess != nil {
		tracer.OnAccountAccess(address)
	}
	gasCost := params.ExtCodeWarmAccessGasEIP8038
	if !ts.AddressInAccessList(address) {
		gasCost += params.ColdAccountAccessCostEIP8038 - params.WarmStorageReadCostEIP2929
	}
	return gasCost
}

func recordCodeAccess(ts *state.TransactionState, address accounts.Address, tracer *tracing.Hooks) {
	// A frame revert restores the address's previous warmth. The paid read
	// remains in the block access list.
	ts.AddAddressToAccessList(address)
	ts.MarkAddressAccess(address, false)
	if tracer != nil && tracer.OnAccountRead != nil {
		tracer.OnAccountRead(address)
	}
}

// SHA256 implemented as a native contract.
type sha256hash struct{}

// RequiredGas returns the gas required to execute the pre-compiled contract.
//
// This method does not require any overflow checking as the input size gas costs
// required for anything significant is so high it's impossible to pay for.
func (c *sha256hash) RequiredGas(input []byte) uint64 {
	return ToWordSize(uint64(len(input)))*params.Sha256PerWordGas + params.Sha256BaseGas
}

func (c *sha256hash) Run(input []byte) ([]byte, error) {
	return c.RunAppend(nil, input)
}

func (c *sha256hash) RunAppend(dst, input []byte) ([]byte, error) {
	h := sha256.Sum256(input)
	return append(dst, h[:]...), nil
}

func (c *sha256hash) Name() string {
	return "SHA256"
}

// RIPEMD160 implemented as a native contract.
type ripemd160hash struct{}

// RequiredGas returns the gas required to execute the pre-compiled contract.
//
// This method does not require any overflow checking as the input size gas costs
// required for anything significant is so high it's impossible to pay for.
func (c *ripemd160hash) RequiredGas(input []byte) uint64 {
	return ToWordSize(uint64(len(input)))*params.Ripemd160PerWordGas + params.Ripemd160BaseGas
}

func (c *ripemd160hash) Run(input []byte) ([]byte, error) {
	return c.RunAppend(nil, input)
}

func (c *ripemd160hash) RunAppend(dst, input []byte) ([]byte, error) {
	ripemd := ripemd160.New()
	ripemd.Write(input)
	// Sum appends the 20-byte hash after a 12-byte zero prefix for left-padding.
	var pad [12]byte
	return ripemd.Sum(append(slices.Grow(dst, 32), pad[:]...)), nil
}

func (c *ripemd160hash) Name() string {
	return "RIPEMD160"
}

// data copy implemented as a native contract.
type dataCopy struct{}

// RequiredGas returns the gas required to execute the pre-compiled contract.
//
// This method does not require any overflow checking as the input size gas costs
// required for anything significant is so high it's impossible to pay for.
func (c *dataCopy) RequiredGas(input []byte) uint64 {
	return ToWordSize(uint64(len(input)))*params.IdentityPerWordGas + params.IdentityBaseGas
}

func (c *dataCopy) Run(in []byte) ([]byte, error) {
	return bytes.Clone(in), nil
}

func (c *dataCopy) Name() string {
	return "ID"
}

// bigModExp implements a native big integer exponential modular operation.
type bigModExp struct {
	eip2565 bool
	osaka   bool // EIP-7823 & 7883
}

// modExpMultComplexityEip2565 implements modExp multiplication complexity formula, as defined in EIP-2565
//
// def mult_complexity(x):
//
//	words = math.ceil(x / 8)
//	return words**2
//
// where is x is max(base_length, modulus_length)
func modExpMultComplexityEip2565(x uint32) uint64 {
	numWords := (uint64(x) + 7) / 8
	return numWords * numWords
}

// modExpMultComplexityEip7883 implements modExp multiplication complexity formula, as defined in EIP-7883
//
// def mult_complexity(x):
//
// words = math.ceil(x / 8)
// multiplication_complexity = 16
// if x > 32: multiplication_complexity = 2 * words**2
// return multiplication_complexity
//
// where is x is max(base_length, modulus_length)
func modExpMultComplexityEip7883(x uint32) uint64 {
	if x > 32 {
		return modExpMultComplexityEip2565(x) * 2
	}
	return 16
}

// modExpMultComplexityEip198 implements modExp multiplication complexity formula, as defined in EIP-198
//
// def mult_complexity(x):
//
//	if x <= 64: return x ** 2
//	elif x <= 1024: return x ** 2 // 4 + 96 * x - 3072
//	else: return x ** 2 // 16 + 480 * x - 199680
//
// where is x is max(base_length, modulus_length)
func modExpMultComplexityEip198(x uint32) uint64 {
	xx := uint64(x) * uint64(x)
	switch {
	case x <= 64:
		return xx
	case x <= 1024:
		// (x ** 2 // 4 ) + ( 96 * x - 3072)
		return xx/4 + 96*uint64(x) - 3072
	default:
		// (x ** 2 // 16) + (480 * x - 199680)
		// max value: 0x100001df'dffcf220
		return xx/16 + 480*uint64(x) - 199680
	}
}

// RequiredGas returns the gas required to execute the pre-compiled contract.
func (c *bigModExp) RequiredGas(input []byte) uint64 {
	var minGas uint64
	var adjExpFactor uint64
	var finalDivisor uint64
	var calcMultComplexity func(uint32) uint64
	switch {
	case c.osaka:
		minGas = 500
		adjExpFactor = 16
		finalDivisor = 1
		calcMultComplexity = modExpMultComplexityEip7883
	case c.eip2565:
		minGas = 200
		adjExpFactor = 8
		finalDivisor = 3
		calcMultComplexity = modExpMultComplexityEip2565
	default:
		minGas = 0
		adjExpFactor = 8
		finalDivisor = 20
		calcMultComplexity = modExpMultComplexityEip198
	}

	header := getData(input, 0, 3*32)
	baseLen256 := new(uint256.Int).SetBytes32(header[0:32])
	expLen256 := new(uint256.Int).SetBytes32(header[32:64])
	modLen256 := new(uint256.Int).SetBytes32(header[64:96])
	lenLimit := uint64(math.MaxUint32)

	// If base or mod is bigger than uint32, the gas cost will be huge.
	if baseLen256.CmpUint64(lenLimit) > 0 || modLen256.CmpUint64(lenLimit) > 0 {
		return math.MaxUint64
	}

	// If exp is bigger than uint32:
	if expLen256.CmpUint64(lenLimit) > 0 {
		// Before EIP-7883, 0 multiplication complexity cancels the big exp.
		if !c.osaka && baseLen256.IsZero() && modLen256.IsZero() {
			return minGas
		}
		// Otherwise, the gas cost will be huge.
		return math.MaxUint64
	}

	var (
		baseLen = uint32(baseLen256.Uint64())
		expLen  = uint32(expLen256.Uint64())
		modLen  = uint32(modLen256.Uint64())
	)
	if len(input) > 96 {
		input = input[96:]
	} else {
		input = input[:0]
	}
	// Retrieve the head 32 bytes of exp for the adjusted exponent length
	expHeadLen := min(expLen, 32)
	expOffset := baseLen
	var expHeadExplicitBytes []byte
	if expOffset < uint32(len(input)) {
		expHeadExplicitBytes = input[expOffset : expOffset+min(expHeadLen, uint32(len(input))-expOffset)]
	}
	// Compute the exp bit width
	expBitWidth := uint32(0)
	for i := 0; i < len(expHeadExplicitBytes); i++ {
		expByte := expHeadExplicitBytes[i]
		if expByte != 0 {
			expTopByteBitWidth := 8 - uint32(bits.LeadingZeros8(expByte))
			expBitWidth = 8*(expHeadLen-uint32(i)-1) + expTopByteBitWidth
			break
		}
	}
	// Compute the adjusted exp length
	expTailLen := expLen - expHeadLen
	expHeadBits := max(expBitWidth, 1) - 1
	adjExpLen := max(adjExpFactor*uint64(expTailLen)+uint64(expHeadBits), 1)

	maxLen := max(baseLen, modLen)
	multComplexity := calcMultComplexity(maxLen)
	gasHi, gasLo := bits.Mul64(multComplexity, adjExpLen)
	if gasHi != 0 {
		return math.MaxUint64
	}
	gas := gasLo / finalDivisor
	return max(gas, minGas)
}

var (
	errModExpBaseLengthTooLarge     = errors.New("base length is too large")
	errModExpExponentLengthTooLarge = errors.New("exponent length is too large")
	errModExpModulusLengthTooLarge  = errors.New("modulus length is too large")
)

// modExpInversions are 32-byte primes p for which MODEXP with exponent p-2 is answered as an inverse: base^(p-2)
// mod p is the inverse of base for a prime p, and 0 for base 0. PLONK verifiers invert BN254 scalars this way.
var modExpInversions = []modExpInversion{
	newModExpInversion(bn254fr.Modulus(), func(b []byte) [32]byte { var x bn254fr.Element; return x.Inverse(x.SetBytes(b)).Bytes() }),
	newModExpInversion(bn254fp.Modulus(), func(b []byte) [32]byte { var x bn254fp.Element; return x.Inverse(x.SetBytes(b)).Bytes() }),
	newModExpInversion(fr.Modulus(), func(b []byte) [32]byte { var x fr.Element; return x.Inverse(x.SetBytes(b)).Bytes() }),
	bigModExpInversion(crypto.S256().Params().P),
	bigModExpInversion(crypto.S256().Params().N),
	bigModExpInversion(elliptic.P256().Params().P),
	bigModExpInversion(elliptic.P256().Params().N),
}

type modExpInversion struct {
	mod, exp []byte
	inverse  func(base []byte) [32]byte
}

func newModExpInversion(p *big.Int, inverse func(base []byte) [32]byte) modExpInversion {
	return modExpInversion{mod: p.Bytes(), exp: new(big.Int).Sub(p, big.NewInt(2)).Bytes(), inverse: inverse}
}

// bigModExpInversion inverts with math/big, which the gnark elements of these fields call anyway.
func bigModExpInversion(p *big.Int) modExpInversion {
	return newModExpInversion(p, func(b []byte) (out [32]byte) {
		if x := new(big.Int).ModInverse(new(big.Int).SetBytes(b), p); x != nil {
			x.FillBytes(out[:])
		}
		return out
	})
}

// modExpInverse returns the inverse routine when mod is one of modExpInversions and exp is that prime minus 2,
// ignoring leading zero bytes.
func modExpInverse(exp, mod []byte) func(base []byte) [32]byte {
	if len(mod) < 32 || len(exp) < 32 {
		return nil
	}
	modHigh, expHigh := mod[:len(mod)-32], exp[:len(exp)-32]
	mod, exp = mod[len(mod)-32:], exp[len(exp)-32:]
	for i := range modExpInversions {
		if bytes.Equal(mod, modExpInversions[i].mod) && bytes.Equal(exp, modExpInversions[i].exp) {
			if bitutil.TestBytes(modHigh) || bitutil.TestBytes(expHigh) {
				return nil
			}
			return modExpInversions[i].inverse
		}
	}
	return nil
}

func (c *bigModExp) Run(input []byte) ([]byte, error) {
	return c.RunAppend(nil, input)
}

func (c *bigModExp) RunAppend(dst, input []byte) ([]byte, error) {
	// TODO: This can be done without any allocation.
	header := getData(input, 0, 3*32)
	var (
		baseLen = binary.BigEndian.Uint64(header[32-8 : 32])
		expLen  = binary.BigEndian.Uint64(header[64-8 : 64])
		modLen  = binary.BigEndian.Uint64(header[96-8 : 96])

		// 32 - 8 bytes are truncated in the Uint64 conversion above
		baseLenHighBitsAreZero = !bitutil.TestBytes(header[0 : 32-8])
		expLenHighBitsAreZero  = !bitutil.TestBytes(header[32 : 64-8])
		modLenHighBitsAreZero  = !bitutil.TestBytes(header[64 : 96-8])
	)
	if c.osaka {
		// EIP-7823: Set upper bounds for MODEXP
		if !baseLenHighBitsAreZero || baseLen > 1024 {
			return nil, errModExpBaseLengthTooLarge
		}
		if !expLenHighBitsAreZero || expLen > 1024 {
			return nil, errModExpExponentLengthTooLarge
		}
		if !modLenHighBitsAreZero || modLen > 1024 {
			return nil, errModExpModulusLengthTooLarge
		}
	}

	// Handle a special case when mod length is zero
	if modLen == 0 && modLenHighBitsAreZero {
		return dst, nil
	}

	if !baseLenHighBitsAreZero || !expLenHighBitsAreZero || !modLenHighBitsAreZero {
		return nil, ErrOutOfGas
	}

	if len(input) > 96 {
		input = input[96:]
	} else {
		input = input[:0]
	}
	// Retrieve the operands and execute the exponentiation
	base := getData(input, 0, baseLen)
	exp := getData(input, baseLen, expLen)
	mod := getData(input, baseLen+expLen, modLen)

	n := len(dst)
	dst = append(dst, make([]byte, modLen)...)
	result := dst[n:]
	smallExp := len(exp) > 0 && !bitutil.TestBytes(exp[:len(exp)-1])
	switch {
	case !bitutil.TestBytes(mod[:len(mod)-1]) && mod[len(mod)-1] <= 1:
		// Leave the result as zero for mod 0 (undefined) and 1
	case len(base) > 0 && !bitutil.TestBytes(base[:len(base)-1]) && base[len(base)-1] == 1:
		// If base == 1 (and mod > 1), then the result is 1
		result[modLen-1] = 1
	case modLen > 32 && smallExp && (exp[len(exp)-1] <= 1 || modLen > 192), largeModExpPrefersBigInt(exp, mod):
		// math/big computes exponent 1 as a single remainder, while evmone converts the base into
		// Montgomery form. Above 1536-bit moduli, math/big is faster for the smallest exponents.
		baseBig := new(big.Int).SetBytes(base)
		expBig := new(big.Int).SetBytes(exp)
		modBig := new(big.Int).SetBytes(mod)
		baseBig.Exp(baseBig, expBig, modBig).FillBytes(result)
	case smallExp && baseLen <= 32 && modLen <= 32:
		// uint256 avoids evmone's fixed cost (the cgo call and the Montgomery conversions)
		// but costs more per exponent bit.
		var b, e, m uint256.Int
		b.SetBytes(base)
		e.SetUint64(uint64(exp[len(exp)-1]))
		m.SetBytes(mod)
		b.ExpMod(&b, &e, &m).WriteToSlice(result)
	default:
		if inverse := modExpInverse(exp, mod); inverse != nil {
			out := inverse(base)
			copy(result[modLen-32:], out[:])
		} else {
			evmone.ModExp(result, base, exp, mod)
		}
	}
	return dst, nil
}

// math/big is faster than evmone on amd64 for large odd moduli with exponents of 16 bytes and more,
// where its 4-bit window pays off. On arm64 evmone stays faster. It is also faster for a power-of-two
// modulus, so even moduli keep evmone.
func largeModExpPrefersBigInt(exp, mod []byte) bool {
	return runtime.GOARCH == "amd64" && len(mod) >= 512 && len(exp) >= 16 && mod[len(mod)-1]&1 == 1 &&
		len(bytes.TrimLeft(mod, "\x00")) >= 512 && len(bytes.TrimLeft(exp, "\x00")) >= 16
}

func (c *bigModExp) Name() string {
	return "MODEXP"
}

// runBn254Add implements the Bn254Add precompile, referenced by both
// Byzantium and Istanbul operations.
func runBn254Add(dst, input []byte) ([]byte, error) {
	x := bn254.G1Affine{}
	err := libbn254.UnmarshalCurvePointG1(getData(input, 0, 64), &x)
	if err != nil {
		return nil, err
	}

	y := bn254.G1Affine{}
	err = libbn254.UnmarshalCurvePointG1(getData(input, 64, 64), &y)
	if err != nil {
		return nil, err
	}
	sum := libbn254.AddG1(&x, &y)
	return libbn254.AppendCurvePointG1(dst, &sum), nil
}

// bn254Add implements a native elliptic curve point addition conforming to
// Istanbul consensus rules.
type bn254AddIstanbul struct{}

// RequiredGas returns the gas required to execute the pre-compiled contract.
func (c *bn254AddIstanbul) RequiredGas(input []byte) uint64 {
	return params.Bn254AddGasIstanbul
}

func (c *bn254AddIstanbul) Run(input []byte) ([]byte, error) {
	return runBn254Add(nil, input)
}

func (c *bn254AddIstanbul) RunAppend(dst, input []byte) ([]byte, error) {
	return runBn254Add(dst, input)
}

func (c *bn254AddIstanbul) Name() string {
	return "BN254_ADD" // note bn254 is the correct name and is required by eth_config
}

// bn254AddByzantium implements a native elliptic curve point addition
// conforming to Byzantium consensus rules.
type bn254AddByzantium struct{}

// RequiredGas returns the gas required to execute the pre-compiled contract.
func (c *bn254AddByzantium) RequiredGas(input []byte) uint64 {
	return params.Bn254AddGasByzantium
}

func (c *bn254AddByzantium) Run(input []byte) ([]byte, error) {
	return runBn254Add(nil, input)
}

func (c *bn254AddByzantium) RunAppend(dst, input []byte) ([]byte, error) {
	return runBn254Add(dst, input)
}

func (c *bn254AddByzantium) Name() string {
	return "BN254_ADD" // note bn254 is the correct name and is required by eth_config
}

// runBn254ScalarMul implements the Bn254ScalarMul precompile, referenced by
// both Byzantium and Istanbul operations.
func runBn254ScalarMul(dst, input []byte) ([]byte, error) {
	x := bn254.G1Affine{}
	err := libbn254.UnmarshalCurvePointG1(getData(input, 0, 64), &x)
	if err != nil {
		return nil, err
	}
	if x.IsInfinity() {
		return append(dst, make([]byte, 64)...), nil
	}
	return libbn254.AppendCurvePointG1(dst, x.ScalarMultiplication(&x, new(big.Int).SetBytes(getData(input, 64, 32)))), nil
}

// bn254ScalarMulIstanbul implements a native elliptic curve scalar
// multiplication conforming to Istanbul consensus rules.
type bn254ScalarMulIstanbul struct{}

// RequiredGas returns the gas required to execute the pre-compiled contract.
func (c *bn254ScalarMulIstanbul) RequiredGas(input []byte) uint64 {
	return params.Bn254ScalarMulGasIstanbul
}

func (c *bn254ScalarMulIstanbul) Run(input []byte) ([]byte, error) {
	return runBn254ScalarMul(nil, input)
}

func (c *bn254ScalarMulIstanbul) RunAppend(dst, input []byte) ([]byte, error) {
	return runBn254ScalarMul(dst, input)
}

func (c *bn254ScalarMulIstanbul) Name() string {
	return "BN254_MUL" // note bn254 is the correct name and is required by eth_config
}

// bn254ScalarMulByzantium implements a native elliptic curve scalar
// multiplication conforming to Byzantium consensus rules.
type bn254ScalarMulByzantium struct{}

// RequiredGas returns the gas required to execute the pre-compiled contract.
func (c *bn254ScalarMulByzantium) RequiredGas(input []byte) uint64 {
	return params.Bn254ScalarMulGasByzantium
}

func (c *bn254ScalarMulByzantium) Run(input []byte) ([]byte, error) {
	return runBn254ScalarMul(nil, input)
}

func (c *bn254ScalarMulByzantium) RunAppend(dst, input []byte) ([]byte, error) {
	return runBn254ScalarMul(dst, input)
}

func (c *bn254ScalarMulByzantium) Name() string {
	return "BN254_MUL" // note bn254 is the correct name and is required by eth_config
}

var (
	// true32Byte is returned if the bn254 pairing check succeeds.
	true32Byte = []byte{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1}

	// false32Byte is returned if the bn254 pairing check fails.
	false32Byte = make([]byte, 32)

	// errBadPairingInput is returned if the bn254 pairing input is invalid.
	errBadPairingInput = errors.New("bad elliptic curve pairing size")
)

// runBn254Pairing implements the Bn254Pairing precompile, referenced by both
// Byzantium and Istanbul operations.
func runBn254Pairing(input []byte) ([]byte, error) {
	// Handle some corner cases cheaply
	if len(input) == 0 {
		return true32Byte, nil
	}
	if len(input)%192 > 0 {
		return nil, errBadPairingInput
	}

	// Convert the input into a set of coordinates
	as := make([]bn254.G1Affine, 0, len(input)/192)
	bs := make([]bn254.G2Affine, 0, len(input)/192)
	for i := 0; i < len(input); i += 192 {
		ai := bn254.G1Affine{}
		err := libbn254.UnmarshalCurvePointG1(input[i:i+64], &ai)
		if err != nil {
			return nil, err
		}

		bi := bn254.G2Affine{}
		err = libbn254.UnmarshalCurvePointG2(input[i+64:i+192], &bi)
		if err != nil {
			return nil, err
		}
		// A pair with the identity on either side contributes one to the product.
		if ai.IsInfinity() || bi.IsInfinity() {
			continue
		}
		as = append(as, ai)
		bs = append(bs, bi)
	}
	switch len(as) {
	case 0:
		return true32Byte, nil
	case 1:
		// The pairing is non-degenerate on the prime-order subgroups the decoding checked,
		// so one pair of points other than the identity never pairs to one.
		return false32Byte, nil
	}

	success, err := bn254.PairingCheck(as, bs)
	if err != nil {
		return nil, err
	}
	if success {
		return true32Byte, nil
	}

	return false32Byte, nil
}

// bn254PairingIstanbul implements a pairing pre-compile for the bn254 curve
// conforming to Istanbul consensus rules.
type bn254PairingIstanbul struct{}

// RequiredGas returns the gas required to execute the pre-compiled contract.
func (c *bn254PairingIstanbul) RequiredGas(input []byte) uint64 {
	return params.Bn254PairingBaseGasIstanbul + uint64(len(input)/192)*params.Bn254PairingPerPointGasIstanbul
}

func (c *bn254PairingIstanbul) Run(input []byte) ([]byte, error) {
	return runBn254Pairing(input)
}

func (c *bn254PairingIstanbul) Name() string {
	return "BN254_PAIRING" // note bn254 is the correct name and is required by eth_config
}

// bn254PairingByzantium implements a pairing pre-compile for the bn254 curve
// conforming to Byzantium consensus rules.
type bn254PairingByzantium struct{}

// RequiredGas returns the gas required to execute the pre-compiled contract.
func (c *bn254PairingByzantium) RequiredGas(input []byte) uint64 {
	return params.Bn254PairingBaseGasByzantium + uint64(len(input)/192)*params.Bn254PairingPerPointGasByzantium
}

func (c *bn254PairingByzantium) Run(input []byte) ([]byte, error) {
	return runBn254Pairing(input)
}

func (c *bn254PairingByzantium) Name() string {
	return "BN254_PAIRING" // note bn254 is the correct name and is required by eth_config
}

type blake2F struct{}

func (c *blake2F) RequiredGas(input []byte) uint64 {
	// If the input is malformed, we can't calculate the gas, return 0 and let the
	// actual call choke and fault.
	if len(input) != blake2FInputLength {
		return 0
	}
	return uint64(binary.BigEndian.Uint32(input[0:4]))
}

const (
	blake2FInputLength        = 213
	blake2FFinalBlockBytes    = byte(1)
	blake2FNonFinalBlockBytes = byte(0)
)

var (
	errBlake2FInvalidInputLength = errors.New("invalid input length")
	errBlake2FInvalidFinalFlag   = errors.New("invalid final flag")
)

func (c *blake2F) Run(input []byte) ([]byte, error) {
	return c.RunAppend(nil, input)
}

func (c *blake2F) RunAppend(dst, input []byte) ([]byte, error) {
	// Make sure the input is valid (correct length and final flag)
	if len(input) != blake2FInputLength {
		return nil, errBlake2FInvalidInputLength
	}
	if input[212] != blake2FNonFinalBlockBytes && input[212] != blake2FFinalBlockBytes {
		return nil, errBlake2FInvalidFinalFlag
	}
	// Parse the input into the Blake2b call parameters
	var (
		rounds = binary.BigEndian.Uint32(input[0:4])
		final  = input[212] == blake2FFinalBlockBytes

		h [8]uint64
		m [16]uint64
		t [2]uint64
	)
	for i := range 8 {
		offset := 4 + i*8
		h[i] = binary.LittleEndian.Uint64(input[offset : offset+8])
	}
	for i := range 16 {
		offset := 68 + i*8
		m[i] = binary.LittleEndian.Uint64(input[offset : offset+8])
	}
	t[0] = binary.LittleEndian.Uint64(input[196:204])
	t[1] = binary.LittleEndian.Uint64(input[204:212])

	// Execute the compression function, extract and return the result
	blake2b.F(&h, m, t, final, rounds)

	dst = slices.Grow(dst, 64)
	for i := range 8 {
		dst = binary.LittleEndian.AppendUint64(dst, h[i])
	}
	return dst, nil
}

func (c *blake2F) Name() string {
	return "BLAKE2F"
}

var (
	errBLS12381InvalidInputLength          = errors.New("invalid input length")
	errBLS12381InvalidFieldElementTopBytes = errors.New("invalid field element top bytes")
	errBLS12381G1PointSubgroup             = errors.New("g1 point is not on correct subgroup")
	errBLS12381G2PointSubgroup             = errors.New("g2 point is not on correct subgroup")
)

// bls12381G1Add implements EIP-2537 G1Add precompile.
type bls12381G1Add struct{}

// RequiredGas returns the gas required to execute the pre-compiled contract.
func (c *bls12381G1Add) RequiredGas(input []byte) uint64 {
	return params.Bls12381G1AddGas
}

func (c *bls12381G1Add) Run(input []byte) ([]byte, error) {
	return c.RunAppend(nil, input)
}

func (c *bls12381G1Add) RunAppend(dst, input []byte) ([]byte, error) {
	// Implements EIP-2537 G1Add precompile.
	// > G1 addition call expects `256` bytes as an input that is interpreted as byte concatenation of two G1 points (`128` bytes each).
	// > Output is an encoding of addition operation result - single G1 point (`128` bytes).
	if len(input) != 256 {
		return nil, errBLS12381InvalidInputLength
	}
	// Decode G1 point p_0
	p0, err := decodePointG1(input[:128])
	if err != nil {
		return nil, err
	}
	// Decode G1 point p_1
	p1, err := decodePointG1(input[128:])
	if err != nil {
		return nil, err
	}

	// Compute r = p_0 + p_1
	r := libbls12381.AddG1(&p0, &p1)

	// Encode the G1 point result into 128 bytes
	return appendPointG1(dst, &r), nil
}

func (c *bls12381G1Add) Name() string {
	return "BLS12_G1ADD"
}

// bls12381G1MultiExp implements EIP-2537 G1MultiExp precompile.
type bls12381G1MultiExp struct{}

// RequiredGas returns the gas required to execute the pre-compiled contract.
func (c *bls12381G1MultiExp) RequiredGas(input []byte) uint64 {
	// Calculate G1 point, scalar value pair length
	k := len(input) / 160
	if k == 0 {
		// Return 0 gas for small input length
		return 0
	}
	// Lookup discount value for G1 point, scalar value pair length
	var discount uint64
	if dLen := len(params.Bls12381MSMDiscountTableG1); k < dLen {
		discount = params.Bls12381MSMDiscountTableG1[k-1]
	} else {
		discount = params.Bls12381MSMDiscountTableG1[dLen-1]
	}
	// Calculate gas and return the result
	return (uint64(k) * params.Bls12381G1MulGas * discount) / 1000
}

func (c *bls12381G1MultiExp) Run(input []byte) ([]byte, error) {
	return c.RunAppend(nil, input)
}

func (c *bls12381G1MultiExp) RunAppend(dst, input []byte) ([]byte, error) {
	// Implements EIP-2537 G1MultiExp precompile.
	// G1 multiplication call expects `160*k` bytes as an input that is interpreted as byte concatenation of `k` slices each of them being a byte concatenation of encoding of G1 point (`128` bytes) and encoding of a scalar value (`32` bytes).
	// Output is an encoding of multiexponentiation operation result - single G1 point (`128` bytes).
	k := len(input) / 160
	if len(input) == 0 || len(input)%160 != 0 {
		return nil, errBLS12381InvalidInputLength
	}
	points := make([]bls12381.G1Affine, k)
	scalars := make([]fr.Element, k)

	// Decode point scalar pairs
	for i := range k {
		off := 160 * i
		t0, t1, t2 := off, off+128, off+160
		// Decode G1 point
		if i > 0 && bytes.Equal(input[t0:t1], input[t0-160:t1-160]) {
			points[i] = points[i-1]
		} else {
			p, err := decodePointG1(input[t0:t1])
			if err != nil {
				return nil, err
			}
			if !p.IsInSubGroup() {
				return nil, errBLS12381G1PointSubgroup
			}
			points[i] = p
		}
		// Decode scalar value
		scalars[i].SetBytes(input[t1:t2])
	}

	// Compute r = e_0 * p_0 + e_1 * p_1 + ... + e_(k-1) * p_(k-1)
	var r bls12381.G1Affine
	if k == 1 {
		scalarMulG1(&r, &points[0], &scalars[0])
		return appendPointG1(dst, &r), nil
	}
	_, err := r.MultiExp(points, scalars, ecc.MultiExpConfig{})
	if err != nil {
		return nil, err
	}

	// Encode the G1 point to 128 bytes
	return appendPointG1(dst, &r), nil
}

func (c *bls12381G1MultiExp) Name() string {
	return "BLS12_G1MSM"
}

// bls12381G2Add implements EIP-2537 G2Add precompile.
type bls12381G2Add struct{}

// RequiredGas returns the gas required to execute the pre-compiled contract.
func (c *bls12381G2Add) RequiredGas(input []byte) uint64 {
	return params.Bls12381G2AddGas
}

func (c *bls12381G2Add) Run(input []byte) ([]byte, error) {
	return c.RunAppend(nil, input)
}

func (c *bls12381G2Add) RunAppend(dst, input []byte) ([]byte, error) {
	// Implements EIP-2537 G2Add precompile.
	// > G2 addition call expects `512` bytes as an input that is interpreted as byte concatenation of two G2 points (`256` bytes each).
	// > Output is an encoding of addition operation result - single G2 point (`256` bytes).
	if len(input) != 512 {
		return nil, errBLS12381InvalidInputLength
	}
	// Decode G2 point p_0
	p0, err := decodePointG2(input[:256])
	if err != nil {
		return nil, err
	}
	// Decode G2 point p_1
	p1, err := decodePointG2(input[256:])
	if err != nil {
		return nil, err
	}

	// Compute r = p_0 + p_1
	r := libbls12381.AddG2(&p0, &p1)

	// Encode the G2 point into 256 bytes
	return appendPointG2(dst, &r), nil
}

func (c *bls12381G2Add) Name() string {
	return "BLS12_G2ADD"
}

// bls12381G2MultiExp implements EIP-2537 G2MultiExp precompile.
type bls12381G2MultiExp struct{}

// RequiredGas returns the gas required to execute the pre-compiled contract.
func (c *bls12381G2MultiExp) RequiredGas(input []byte) uint64 {
	// Calculate G2 point, scalar value pair length
	k := len(input) / 288
	if k == 0 {
		// Return 0 gas for small input length
		return 0
	}
	// Lookup discount value for G2 point, scalar value pair length
	var discount uint64
	if dLen := len(params.Bls12381MSMDiscountTableG2); k < dLen {
		discount = params.Bls12381MSMDiscountTableG2[k-1]
	} else {
		discount = params.Bls12381MSMDiscountTableG2[dLen-1]
	}
	// Calculate gas and return the result
	return (uint64(k) * params.Bls12381G2MulGas * discount) / 1000
}

func (c *bls12381G2MultiExp) Run(input []byte) ([]byte, error) {
	return c.RunAppend(nil, input)
}

func (c *bls12381G2MultiExp) RunAppend(dst, input []byte) ([]byte, error) {
	// Implements EIP-2537 G2MultiExp precompile logic
	// > G2 multiplication call expects `288*k` bytes as an input that is interpreted as byte concatenation of `k` slices each of them being a byte concatenation of encoding of G2 point (`256` bytes) and encoding of a scalar value (`32` bytes).
	// > Output is an encoding of multiexponentiation operation result - single G2 point (`256` bytes).
	k := len(input) / 288
	if len(input) == 0 || len(input)%288 != 0 {
		return nil, errBLS12381InvalidInputLength
	}
	points := make([]bls12381.G2Affine, k)
	scalars := make([]fr.Element, k)

	// Decode point scalar pairs
	for i := range k {
		off := 288 * i
		t0, t1, t2 := off, off+256, off+288
		// Decode G2 point
		if i > 0 && bytes.Equal(input[t0:t1], input[t0-288:t1-288]) {
			points[i] = points[i-1]
		} else {
			p, err := decodePointG2(input[t0:t1])
			if err != nil {
				return nil, err
			}
			if !p.IsInSubGroup() {
				return nil, errBLS12381G2PointSubgroup
			}
			points[i] = p
		}
		// Decode scalar value
		scalars[i].SetBytes(input[t1:t2])
	}

	// Compute r = e_0 * p_0 + e_1 * p_1 + ... + e_(k-1) * p_(k-1)
	var r bls12381.G2Affine
	if k == 1 {
		scalarMulG2(&r, &points[0], &scalars[0])
		return appendPointG2(dst, &r), nil
	}
	_, err := r.MultiExp(points, scalars, ecc.MultiExpConfig{})
	if err != nil {
		return nil, err
	}

	// Encode the G2 point to 256 bytes.
	return appendPointG2(dst, &r), nil
}

func (c *bls12381G2MultiExp) Name() string {
	return "BLS12_G2MSM"
}

// bls12381Pairing implements EIP-2537 Pairing precompile.
type bls12381Pairing struct{}

// RequiredGas returns the gas required to execute the pre-compiled contract.
func (c *bls12381Pairing) RequiredGas(input []byte) uint64 {
	return params.Bls12381PairingBaseGas + uint64(len(input)/384)*params.Bls12381PairingPerPairGas
}

func (c *bls12381Pairing) Run(input []byte) ([]byte, error) {
	return c.RunAppend(nil, input)
}

func (c *bls12381Pairing) RunAppend(dst, input []byte) ([]byte, error) {
	// Implements EIP-2537 Pairing precompile logic.
	// > Pairing call expects `384*k` bytes as an inputs that is interpreted as byte concatenation of `k` slices. Each slice has the following structure:
	// > - `128` bytes of G1 point encoding
	// > - `256` bytes of G2 point encoding
	// > Output is a `32` bytes where last single byte is `0x01` if pairing result is equal to multiplicative identity in a pairing target field and `0x00` otherwise
	// > (which is equivalent of Big Endian encoding of Solidity values `uint256(1)` and `uin256(0)` respectively).
	k := len(input) / 384
	if len(input) == 0 || len(input)%384 != 0 {
		return nil, errBLS12381InvalidInputLength
	}

	p := make([]bls12381.G1Affine, k)
	q := make([]bls12381.G2Affine, k)

	// Decode pairs
	for i := range k {
		off := 384 * i
		t0, t1, t2 := off, off+128, off+384

		// Decode G1 point
		p1, err := decodePointG1(input[t0:t1])
		if err != nil {
			return nil, err
		}
		// Decode G2 point
		p2, err := decodePointG2(input[t1:t2])
		if err != nil {
			return nil, err
		}

		// 'point is on curve' check already done,
		// Here we need to apply subgroup checks.
		if !p1.IsInSubGroup() {
			return nil, errBLS12381G1PointSubgroup
		}
		if !p2.IsInSubGroup() {
			return nil, errBLS12381G2PointSubgroup
		}
		p[i] = p1
		q[i] = p2
	}
	// Compute pairing and append the 32-byte result
	ok, err := bls12381.PairingCheck(p, q)
	dst = append(dst, make([]byte, 32)...)
	if err == nil && ok {
		dst[len(dst)-1] = 1
	}
	return dst, nil
}

func (c *bls12381Pairing) Name() string {
	return "BLS12_PAIRING_CHECK"
}

// scalarMulG1 sets r to s*p. EIP-2537 has no dedicated MUL precompile, so a plain
// scalar multiplication reaches G1MSM as k == 1, and the spec asks implementations
// to recognise it: gnark's MultiExp pays full Pippenger setup even for one point.
func scalarMulG1(r, p *bls12381.G1Affine, s *fr.Element) {
	var b big.Int
	r.ScalarMultiplication(p, s.BigInt(&b))
}

// scalarMulG2 sets r to s*p, see scalarMulG1.
func scalarMulG2(r, p *bls12381.G2Affine, s *fr.Element) {
	var b big.Int
	r.ScalarMultiplication(p, s.BigInt(&b))
}

func decodePointG1(in []byte) (bls12381.G1Affine, error) {
	if len(in) != 128 {
		return bls12381.G1Affine{}, errors.New("invalid g1 point length")
	}
	// decode x
	x, err := decodeBLS12381FieldElement(in[:64])
	if err != nil {
		return bls12381.G1Affine{}, err
	}
	// decode y
	y, err := decodeBLS12381FieldElement(in[64:])
	if err != nil {
		return bls12381.G1Affine{}, err
	}
	elem := bls12381.G1Affine{X: x, Y: y}
	if !elem.IsOnCurve() {
		return bls12381.G1Affine{}, errors.New("invalid point: not on curve")
	}

	return elem, nil
}

// decodePointG2 given encoded (x, y) coordinates in 256 bytes returns a valid G2 Point.
func decodePointG2(in []byte) (bls12381.G2Affine, error) {
	if len(in) != 256 {
		return bls12381.G2Affine{}, errors.New("invalid g2 point length")
	}
	x0, err := decodeBLS12381FieldElement(in[:64])
	if err != nil {
		return bls12381.G2Affine{}, err
	}
	x1, err := decodeBLS12381FieldElement(in[64:128])
	if err != nil {
		return bls12381.G2Affine{}, err
	}
	y0, err := decodeBLS12381FieldElement(in[128:192])
	if err != nil {
		return bls12381.G2Affine{}, err
	}
	y1, err := decodeBLS12381FieldElement(in[192:])
	if err != nil {
		return bls12381.G2Affine{}, err
	}

	p := bls12381.G2Affine{X: bls12381.E2{A0: x0, A1: x1}, Y: bls12381.E2{A0: y0, A1: y1}}
	if !p.IsOnCurve() {
		return bls12381.G2Affine{}, errors.New("invalid point: not on curve")
	}
	return p, nil
}

// decodeBLS12381FieldElement decodes BLS12-381 elliptic curve field element.
// Removes top 16 bytes of 64 byte input.
func decodeBLS12381FieldElement(in []byte) (fp.Element, error) {
	if len(in) != 64 {
		return fp.Element{}, errors.New("invalid field element length")
	}
	// check top bytes
	for i := range 16 {
		if in[i] != byte(0x00) {
			return fp.Element{}, errBLS12381InvalidFieldElementTopBytes
		}
	}
	var res [48]byte
	copy(res[:], in[16:])

	return fp.BigEndian.Element(&res)
}

// appendPointG1 appends the 128-byte encoding of a point.
func appendPointG1(dst []byte, p *bls12381.G1Affine) []byte {
	n := len(dst)
	dst = append(dst, make([]byte, 128)...)
	out := dst[n:]
	fp.BigEndian.PutElement((*[fp.Bytes]byte)(out[16:]), p.X)
	fp.BigEndian.PutElement((*[fp.Bytes]byte)(out[64+16:]), p.Y)
	return dst
}

// appendPointG2 appends the 256-byte encoding of a point.
func appendPointG2(dst []byte, p *bls12381.G2Affine) []byte {
	n := len(dst)
	dst = append(dst, make([]byte, 256)...)
	out := dst[n:]
	// encode x
	fp.BigEndian.PutElement((*[fp.Bytes]byte)(out[16:16+48]), p.X.A0)
	fp.BigEndian.PutElement((*[fp.Bytes]byte)(out[80:80+48]), p.X.A1)
	// encode y
	fp.BigEndian.PutElement((*[fp.Bytes]byte)(out[144:144+48]), p.Y.A0)
	fp.BigEndian.PutElement((*[fp.Bytes]byte)(out[208:208+48]), p.Y.A1)
	return dst
}

// bls12381MapFpToG1 implements EIP-2537 MapG1 precompile.
type bls12381MapFpToG1 struct{}

// RequiredGas returns the gas required to execute the pre-compiled contract.
func (c *bls12381MapFpToG1) RequiredGas(input []byte) uint64 {
	return params.Bls12381MapFpToG1Gas
}

func (c *bls12381MapFpToG1) Run(input []byte) ([]byte, error) {
	return c.RunAppend(nil, input)
}

func (c *bls12381MapFpToG1) RunAppend(dst, input []byte) ([]byte, error) {
	// Implements EIP-2537 Map_To_G1 precompile.
	// > Field-to-curve call expects `64` bytes as an input that is interpreted as a an element of the base field.
	// > Output of this call is `128` bytes and is G1 point following respective encoding rules.
	if len(input) != 64 {
		return nil, errBLS12381InvalidInputLength
	}

	// Decode input field element
	fe, err := decodeBLS12381FieldElement(input)
	if err != nil {
		return nil, err
	}

	// Compute mapping
	r := bls12381.MapToG1(fe)

	// Encode the G1 point to 128 bytes
	return appendPointG1(dst, &r), nil
}

func (c *bls12381MapFpToG1) Name() string {
	return "BLS12_MAP_FP_TO_G1"
}

// bls12381MapFp2ToG2 implements EIP-2537 MapG2 precompile.
type bls12381MapFp2ToG2 struct{}

// RequiredGas returns the gas required to execute the pre-compiled contract.
func (c *bls12381MapFp2ToG2) RequiredGas(input []byte) uint64 {
	return params.Bls12381MapFp2ToG2Gas
}

func (c *bls12381MapFp2ToG2) Run(input []byte) ([]byte, error) {
	return c.RunAppend(nil, input)
}

func (c *bls12381MapFp2ToG2) RunAppend(dst, input []byte) ([]byte, error) {
	// Implements EIP-2537 Map_FP2_TO_G2 precompile logic.
	// > Field-to-curve call expects `128` bytes as an input that is interpreted as a an element of the quadratic extension field.
	// > Output of this call is `256` bytes and is G2 point following respective encoding rules.
	if len(input) != 128 {
		return nil, errBLS12381InvalidInputLength
	}

	// Decode input field element
	c0, err := decodeBLS12381FieldElement(input[:64])
	if err != nil {
		return nil, err
	}
	c1, err := decodeBLS12381FieldElement(input[64:])
	if err != nil {
		return nil, err
	}

	// Compute mapping
	r := bls12381.MapToG2(bls12381.E2{A0: c0, A1: c1})

	// Encode the G2 point to 256 bytes
	return appendPointG2(dst, &r), nil
}

func (c *bls12381MapFp2ToG2) Name() string {
	return "BLS12_MAP_FP2_TO_G2"
}

// pointEvaluation implements the EIP-4844 point evaluation precompile
// to check if a value is part of a blob at a specific point with a KZG proof.
type pointEvaluation struct{}

// RequiredGas returns the gas required to execute the pre-compiled contract.
func (c *pointEvaluation) RequiredGas(input []byte) uint64 {
	return params.PointEvaluationGas
}

func (c *pointEvaluation) Run(input []byte) ([]byte, error) {
	return libkzg.PointEvaluationPrecompile(input)
}

func (c *pointEvaluation) Name() string {
	return "KZG_POINT_EVALUATION"
}

// P256VERIFY (secp256r1 signature verification)
// implemented as a native contract
type p256Verify struct {
	eip7951 bool
}

// RequiredGas returns the gas required to execute the precompiled contract
func (c *p256Verify) RequiredGas(input []byte) uint64 {
	if c.eip7951 {
		return params.P256VerifyGasEIP7951
	}
	return params.P256VerifyGas
}

// Run executes the precompiled contract with given 160 bytes of param, returning the output and the used gas
func (c *p256Verify) Run(input []byte) ([]byte, error) {
	// Required input length is 160 bytes
	const p256VerifyInputLength = 160
	// Check the input length
	if len(input) != p256VerifyInputLength {
		// Input length is invalid
		return nil, nil
	}

	// Extract the hash, r, s, x, y from the input
	hash := input[0:32]
	var r, s, x, y big.Int
	r.SetBytes(input[32:64])
	s.SetBytes(input[64:96])
	x.SetBytes(input[96:128])
	y.SetBytes(input[128:160])

	// Verify the secp256r1 signature
	if secp256r1.Verify(hash, &r, &s, &x, &y) {
		// Signature is valid
		return true32Byte, nil
	}
	// Signature is invalid
	return nil, nil
}

func (c *p256Verify) Name() string {
	return "P256VERIFY"
}
