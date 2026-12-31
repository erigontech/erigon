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

package execmoduletester

import (
	"bytes"
	"crypto/ecdsa"
	"math/big"
	"testing"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/rawdb"
	dbstate "github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/commitment/eip8297"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/internal/commitmenttest/commitmentflags"
)

type PBTAcceptanceChain struct {
	Tester   *ExecModuleTester
	Chain    *blockgen.ChainPack
	Genesis  *types.Genesis
	Key      *ecdsa.PrivateKey
	Sender   common.Address
	Contract common.Address
}

func NewPBTAcceptanceChain(tb testing.TB, binary bool, dual bool) (*PBTAcceptanceChain, error) {
	return NewPBTAcceptanceChainWithStepSize(tb, binary, dual, 1)
}

func NewPBTAcceptanceChainWithSharedCode(tb testing.TB, binary bool, dual bool, sharedCode []byte) (*PBTAcceptanceChain, error) {
	return NewPBTAcceptanceChainWithSharedCodeAndStepSize(tb, binary, dual, sharedCode, 1)
}

func NewPBTAcceptanceChainWithStepSize(tb testing.TB, binary bool, dual bool, stepSize uint64) (*PBTAcceptanceChain, error) {
	return NewPBTAcceptanceChainWithStepSizeAndBlocks(tb, binary, dual, stepSize, 4)
}

func NewPBTAcceptanceChainWithSharedCodeAndStepSize(tb testing.TB, binary bool, dual bool, sharedCode []byte, stepSize uint64) (*PBTAcceptanceChain, error) {
	return newPBTAcceptanceChain(tb, binary, dual, sharedCode, stepSize, 1, 4, nil)
}

func NewPBTAcceptanceChainWithStepSizeAndBlocks(tb testing.TB, binary bool, dual bool, stepSize uint64, blocks int) (*PBTAcceptanceChain, error) {
	return NewPBTAcceptanceChainWithStepSizeAndFrozenBlocks(tb, binary, dual, stepSize, 1, blocks)
}

func NewPBTAcceptanceChainWithStepSizeAndFrozenBlocks(tb testing.TB, binary bool, dual bool, stepSize, stepsInFrozenFile uint64, blocks int) (*PBTAcceptanceChain, error) {
	return newPBTAcceptanceChain(tb, binary, dual, bytes.Repeat([]byte{1}, 32), stepSize, stepsInFrozenFile, blocks, nil)
}

func NewPBTAcceptanceChainWithTxCounts(tb testing.TB, binary bool, dual bool, stepSize, stepsInFrozenFile uint64, txCounts []int) (*PBTAcceptanceChain, error) {
	return newPBTAcceptanceChain(tb, binary, dual, bytes.Repeat([]byte{1}, 32), stepSize, stepsInFrozenFile, len(txCounts), txCounts)
}

func newPBTAcceptanceChain(tb testing.TB, binary bool, dual bool, sharedCode []byte, stepSize, stepsInFrozenFile uint64, blocks int, txCounts []int) (*PBTAcceptanceChain, error) {
	tb.Helper()
	config := chain.TestChainBerlinConfig.Copy()
	if binary {
		config = chain.AllProtocolChanges.Copy()
		amsterdam := uint64(0)
		config.AmsterdamTime = &amsterdam
		zero := uint64(0)
		config.BinaryTrieTime = &zero
	} else {
		config.BinaryTrieTime = nil
	}
	key, err := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	if err != nil {
		return nil, err
	}
	sender := crypto.PubkeyToAddress(key.PublicKey)
	contract := common.Address{6}
	delegation := append(append([]byte(nil), eip8297.DelegationMarker[:]...), bytes.Repeat([]byte{7}, 20)...)
	genesis := &types.Genesis{
		Config:   config,
		Alloc:    acceptanceAlloc(sender, contract, sharedCode, delegation),
		GasLimit: 30_000_000,
		BaseFee:  uint256.NewInt(0),
	}
	addAmsterdamBuilderContracts(genesis)
	AddPBTRequestContracts(genesis)
	dirs := datadir.New(tb.TempDir())
	refs := false
	variant := dbstate.TrieVariantHex
	settings := &dbstate.ErigonDBSettings{StepSize: stepSize, StepsInFrozenFile: stepsInFrozenFile, ReferencesInCommitmentBranches: &refs, TrieVariant: &variant}
	if binary {
		variant = dbstate.TrieVariantBin
	}
	if dual {
		variant = dbstate.TrieVariantHexBin
	}
	if binary || dual {
		hash := statecfg.BinCommitmentHash
		if hash == "" {
			hash = commitment.PBinHashBlake3
		}
		settings.TrieHash = &hash
	}
	if err := dbstate.WriteErigonDBSettings(dirs, settings); err != nil {
		return nil, err
	}
	options := []Option{WithGenesisSpec(genesis), WithKey(key), WithStepSize(stepSize), WithDataDir(dirs), WithoutAutomaticStateSnapshots()}
	if dual {
		commitmentflags.Restore(tb)
		statecfg.ExperimentalBinCommitment = true
		statecfg.ExperimentalHexBinCommitment = true
		statecfg.ExperimentalCommitmentV3 = true
		statecfg.InitSchemas()
		statecfg.EnableCommitmentV3Records(&statecfg.Schema.CommitmentDomain)
		options = append(options, WithEnableDomain(kv.CommitmentBinDomain))
	}
	tester := New(tb, options...)
	settings, settingsErr := dbstate.ReadErigonDBSettings(dirs)
	if settingsErr != nil {
		tester.Close()
		return nil, settingsErr
	}
	settings.StepSize = stepSize
	settings.StepsInFrozenFile = stepsInFrozenFile
	if writeErr := dbstate.WriteErigonDBSettings(dirs, settings); writeErr != nil {
		tester.Close()
		return nil, writeErr
	}
	nonce := uint64(0)
	pack, err := tester.GenerateChain(blocks, func(i int, b *blockgen.BlockGen) {
		count := 1
		if txCounts != nil {
			count = txCounts[i]
		}
		for j := 0; j < count; j++ {
			data := common.BigToHash(big.NewInt(int64(i + j + 1)))
			tx, txErr := types.SignTx(types.NewTransaction(nonce, contract, uint256.NewInt(0), 2_000_000, uint256.NewInt(0), data[:]), *types.LatestSignerForChainID(config.ChainID), key)
			if txErr != nil {
				tb.Fatal(txErr)
			}
			b.AddTx(tx)
			nonce++
		}
	})
	if err != nil {
		tester.Close()
		return nil, err
	}
	cancunTime := uint64(0)
	commandConfig := config.Copy()
	commandConfig.CancunTime = &cancunTime
	if err := tester.DB.Update(tester.Ctx, func(tx kv.RwTx) error {
		genesisHash, err := rawdb.ReadCanonicalHash(tx, 0)
		if err != nil {
			return err
		}
		return rawdb.WriteChainConfig(tx, genesisHash, commandConfig)
	}); err != nil {
		tester.Close()
		return nil, err
	}
	return &PBTAcceptanceChain{Tester: tester, Chain: pack, Genesis: genesis, Key: key, Sender: sender, Contract: contract}, nil
}

func AddPBTRequestContracts(genesis *types.Genesis) {
	if genesis.Config.AmsterdamTime == nil {
		return
	}
	withdrawal, consolidation := blockgen.PragueRequestContracts()
	genesis.Alloc[genesis.Config.GetWithdrawalRequestContract().Value()] = types.GenesisAccount{
		Balance: new(big.Int),
		Code:    withdrawal,
		Nonce:   1,
	}
	genesis.Alloc[genesis.Config.GetConsolidationRequestContract().Value()] = types.GenesisAccount{
		Balance: new(big.Int),
		Code:    consolidation,
		Nonce:   1,
	}
}

func acceptanceAlloc(sender, contract common.Address, sharedCode, delegation []byte) types.GenesisAlloc {
	return types.GenesisAlloc{
		sender:            {Balance: new(big.Int).Mul(big.NewInt(100), new(big.Int).SetUint64(common.Ether))},
		common.Address{1}: {Nonce: 1, Balance: big.NewInt(2), Storage: map[common.Hash]common.Hash{{}: common.BigToHash(big.NewInt(3)), common.BytesToHash([]byte{0x80}): common.BigToHash(big.NewInt(4))}},
		common.Address{2}: {Balance: new(big.Int), Code: bytes.Clone(sharedCode)},
		common.Address{3}: {Balance: new(big.Int), Code: bytes.Clone(sharedCode)},
		common.Address{4}: {Balance: new(big.Int), Code: make([]byte, 31)},
		common.Address{5}: {Balance: new(big.Int), Code: bytes.Clone(delegation)},
		contract:          {Balance: new(big.Int), Code: common.FromHex("0x60003560005500"), Storage: map[common.Hash]common.Hash{}},
	}
}
