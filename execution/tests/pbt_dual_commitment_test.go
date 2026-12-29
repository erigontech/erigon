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

package executiontests

import (
	"context"
	"crypto/ecdsa"
	"fmt"
	"math/big"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	dbstate "github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/chain"
	pbt "github.com/erigontech/erigon/execution/commitment/v3/pbt"
	"github.com/erigontech/erigon/execution/execmodule"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/stagedsync"
	"github.com/erigontech/erigon/execution/state/genesiswrite"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/internal/commitmenttest/commitmentflags"
	"github.com/erigontech/erigon/rpc/jsonrpc"
	"github.com/erigontech/erigon/rpc/rpccfg"
)

func setPBTTestMode(t *testing.T, dual, useBAL bool) {
	t.Helper()
	commitmentflags.Restore(t)
	batch, ignore, driven := dbg.BatchCommitments, dbg.IgnoreBAL, dbg.BALDrivenCommitment
	t.Cleanup(func() {
		dbg.BatchCommitments, dbg.IgnoreBAL, dbg.BALDrivenCommitment = batch, ignore, driven
	})
	dbg.BatchCommitments, dbg.IgnoreBAL, dbg.BALDrivenCommitment = false, !useBAL, useBAL
	statecfg.ExperimentalBinCommitment = true
	statecfg.ExperimentalHexBinCommitment = dual
	statecfg.ExperimentalCommitmentV3 = dual
	if dual {
		statecfg.EnableCommitmentV3Records(&statecfg.Schema.CommitmentDomain)
	}
	statecfg.BinCommitmentHash = ""
}

func TestPBTDualCommitmentFlipAndReorg(t *testing.T) {
	for _, useBAL := range []bool{true, false} {
		t.Run(fmt.Sprintf("bal=%t", useBAL), func(t *testing.T) {
			testPBTDualCommitmentFlipAndReorg(t, useBAL)
		})
	}
}

func testPBTDualCommitmentFlipAndReorg(t *testing.T, useBAL bool) {
	c := newPBTForkChainWithAlloc(t, nil, useBAL)
	m, debugAPI := c.m, c.api
	mainChain := c.generate(m.Genesis, 4, 0x10, 0)
	mainRoots := c.roots(mainChain, 0, 0)
	prefix := mainChain.Slice(0, 2)
	for i := range prefix.Blocks {
		require.NoError(t, m.InsertChain(prefix.Slice(i, i+1)))
		assertBlockCommitments(t, m, prefix.Blocks[i], mainRoots[i])
	}
	alternateChain := c.generate(prefix.TopBlock, 3, 0x30, 0)
	alternateRoots := c.roots(alternateChain, 2, 0x11+0x12)
	require.NotEqual(t, mainRoots[2], alternateRoots[0])
	for i := 2; i < len(mainChain.Blocks); i++ {
		require.NoError(t, m.InsertChain(mainChain.Slice(i, i+1)))
		assertBlockCommitments(t, m, mainChain.Blocks[i], mainRoots[i])
		require.NoError(t, m.ExecModule.ResetCurrentContext(t.Context()))
	}
	for i, block := range mainChain.Blocks {
		assertShadowRoot(t, m, debugAPI, block, mainRoots[i])
	}
	progress, err := debugAPI.MigrationProgress(context.Background())
	require.NoError(t, err)
	require.True(t, progress.Flipped)
	require.False(t, progress.ShadowStopped)

	agg := m.DB.(dbstate.HasAgg).Agg().(*dbstate.Aggregator)
	freezeTx, err := m.DB.BeginTemporalRo(context.Background())
	require.NoError(t, err)
	defer freezeTx.Rollback()
	_, err = stagedsync.FreezeHexCommitment(freezeTx, agg)
	freezeTx.Rollback()
	require.ErrorContains(t, err, "is above finalized block")
	_, frozen := agg.IsDomainFrozen(kv.CommitmentDomain)
	require.False(t, frozen)

	require.NoError(t, m.InsertChain(alternateChain))
	require.Equal(t, alternateChain.TopBlock.Hash(), currentHead(t, m))
	assertBlockCommitments(t, m, alternateChain.TopBlock, alternateRoots[len(alternateRoots)-1])
	for i, block := range alternateChain.Blocks {
		assertShadowRoot(t, m, debugAPI, block, alternateRoots[i])
	}
	require.NoError(t, m.ExecModule.ResetCurrentContext(t.Context()))
	assertBlockCommitments(t, m, alternateChain.TopBlock, alternateRoots[len(alternateRoots)-1])
}

func TestPBTCommittedHexStopContinuesInSameProcess(t *testing.T) {
	var armed atomic.Bool
	ready, release := make(chan struct{}), make(chan struct{})
	resume := sync.OnceFunc(func() { close(release) })
	defer resume()
	c := newPBTForkChainWithAlloc(t, nil, false,
		execmoduletester.WithDataDir(datadir.New(t.TempDir())),
		execmoduletester.WithMaxReorgDepth(2),
		execmoduletester.WithParallelStateFlushing(true),
		execmoduletester.WithStateTransitionObserver(func(ctx context.Context, point execmodule.StateTransitionPoint) {
			if point == execmodule.StateTransitionCommitReady && armed.Swap(false) {
				close(ready)
				select {
				case <-release:
				case <-ctx.Done():
				}
			}
		}),
	)
	m, debugAPI := c.m, c.api
	pack := c.generate(m.Genesis, 40, 0, 0)
	roots := c.roots(pack, 0, 0)
	last := len(pack.Blocks) - 1
	for i, block := range pack.Blocks[:last-2] {
		require.NoError(t, m.InsertChain(pack.Slice(i, i+1)))
		if i >= 4 {
			assertPBTBinRoot(t, m, block, roots[i])
		}
	}
	progress, err := debugAPI.MigrationProgress(t.Context())
	require.NoError(t, err)
	require.False(t, progress.ShadowStopped, "past the window, the hex shadow must stay live while the activation block is not finalized")
	activation := pack.Blocks[2].Hash()
	c.requireInserted(pack.Blocks[last-2:last-1], activation)
	m.ExecModule.WaitIdle(t.Context())
	assertPBTBinRoot(t, m, pack.Blocks[last-2], roots[last-2])
	status, err := m.InsertBlocks(t.Context(), pack.Blocks[last-1:])
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusSuccess, status)
	parent, child := pack.Blocks[last-1], pack.Blocks[last]
	validation, err := m.ValidateChain(t.Context(), parent)
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusSuccess, validation.ValidationStatus)
	armed.Store(true)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	fcu, err := m.ExecModule.UpdateForkChoice(ctx, parent.Hash(), activation, activation)
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusSuccess, fcu.Status)
	select {
	case <-ready:
	case <-ctx.Done():
		t.Fatal("fork choice did not reach the commit barrier")
	}
	progress, err = debugAPI.MigrationProgress(t.Context())
	require.NoError(t, err)
	require.False(t, progress.ShadowStopped)
	validation, err = m.ExecModule.ValidateChain(ctx, child)
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusBusy, validation.ValidationStatus)
	resume()
	m.ExecModule.WaitIdle(t.Context())
	assertPBTBinRoot(t, m, parent, roots[last-1])
	progress, err = debugAPI.MigrationProgress(t.Context())
	require.NoError(t, err)
	require.True(t, progress.ShadowStopped)
	validation, err = m.ValidateChain(t.Context(), child)
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusSuccess, validation.ValidationStatus)
	fcu, err = m.UpdateForkChoice(t.Context(), child.Header(), execmoduletester.WithSafeHash(activation), execmoduletester.WithFinalisedHash(activation))
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusSuccess, fcu.Status)
	m.ExecModule.WaitIdle(t.Context())
	assertPBTBinRoot(t, m, pack.TopBlock, roots[last])
	progress, err = debugAPI.MigrationProgress(t.Context())
	require.NoError(t, err)
	require.True(t, progress.ShadowStopped, "the hex shadow must stop once the activation block is finalized and the window has passed")
	m.Close()

	reopened := execmoduletester.New(t,
		execmoduletester.WithExistingDataDir(m.Dirs),
		execmoduletester.WithGenesisSpec(c.genesis),
		execmoduletester.WithKey(c.key),
		execmoduletester.WithStepSize(1),
		execmoduletester.WithoutGenesisCommit(),
		execmoduletester.WithEnableDomain(kv.CommitmentBinDomain),
	)
	reopenedAPI := jsonrpc.NewPrivateDebugAPI(
		jsonrpc.NewBaseApi(nil, reopened.StateCache, reopened.BlockReader, reopened.Engine, &rpccfg.BaseApiConfig{Dirs: reopened.Dirs}),
		reopened.DB, nil, &rpccfg.DebugApiConfig{},
	)
	progress, err = reopenedAPI.MigrationProgress(t.Context())
	require.NoError(t, err)
	require.True(t, progress.ShadowStopped)
	assertPBTBinRoot(t, reopened, pack.TopBlock, roots[len(roots)-1])
}

type pbtBlockRoots struct {
	hex common.Hash
	bin common.Hash
}

func pbtRootsFromAllocation(t *testing.T, config *chain.Config, alloc types.GenesisAlloc, activationTime uint64) pbtBlockRoots {
	t.Helper()
	root := func(timestamp uint64) common.Hash {
		block, state, err := genesiswrite.GenesisToBlock(&types.Genesis{Config: config, Alloc: alloc, Timestamp: timestamp})
		require.NoError(t, err)
		state.Close()
		return block.Root()
	}
	roots := pbtBlockRoots{hex: root(0), bin: root(activationTime)}
	require.NotEqual(t, roots.hex, roots.bin)
	return roots
}

func assertBlockCommitments(t *testing.T, m *execmoduletester.ExecModuleTester, block *types.Block, want pbtBlockRoots) {
	t.Helper()
	ctx := context.Background()
	tx, err := m.DB.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	domains, err := execctx.NewSharedDomains(ctx, tx, log.New())
	require.NoError(t, err)
	defer domains.Close()
	hexRoot, err := domains.GetCommitmentCtxForDomain(kv.CommitmentDomain).Trie().RootHash()
	require.NoError(t, err)
	binRoot, err := domains.GetCommitmentCtxForDomain(kv.CommitmentBinDomain).Trie().RootHash()
	require.NoError(t, err)
	require.NoError(t, pbt.ValidateEngineIdentityFromTx(tx, kv.CommitmentBinDomain))
	require.Equal(t, want.hex, common.BytesToHash(hexRoot))
	require.Equal(t, want.bin, common.BytesToHash(binRoot))
	blockRoot := block.Root()
	if m.ChainConfig.IsBinaryTrie(block.Time()) {
		require.Equal(t, blockRoot[:], binRoot)
		require.NotEqual(t, blockRoot[:], hexRoot)
	} else {
		require.Equal(t, blockRoot[:], hexRoot)
		require.NotEqual(t, blockRoot[:], binRoot)
	}
}

func assertPBTBinRoot(t *testing.T, m *execmoduletester.ExecModuleTester, block *types.Block, want pbtBlockRoots) {
	t.Helper()
	binRoot := edgeBinRoot(t, m)
	require.Equal(t, want.bin, binRoot)
	if m.ChainConfig.IsBinaryTrie(block.Time()) {
		require.Equal(t, block.Root(), binRoot)
	}
}

func assertShadowRoot(t *testing.T, m *execmoduletester.ExecModuleTester, api *jsonrpc.DebugAPIImpl, block *types.Block, roots pbtBlockRoots) {
	t.Helper()
	want := roots.bin
	if m.ChainConfig.IsBinaryTrie(block.Time()) {
		want = roots.hex
	}
	got, err := api.ShadowStateRoot(context.Background(), block.Hash())
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, want, *got)
	require.NotEqual(t, block.Root(), *got)
}

func currentHead(t *testing.T, m *execmoduletester.ExecModuleTester) common.Hash {
	t.Helper()
	tx, err := m.DB.BeginTemporalRo(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()
	head, err := m.BlockReader.CurrentBlock(tx)
	require.NoError(t, err)
	return head.Hash()
}

func TestPBinBALGenesisAccountFirstTransactionKeepsStorage(t *testing.T) {
	key, err := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	require.NoError(t, err)
	from := crypto.PubkeyToAddress(key.PublicKey)
	to := common.Address{0x99}
	config := chain.AllProtocolChanges.Copy()
	zero := uint64(0)
	config.BinaryTrieTime = &zero
	config.AmsterdamTime = &zero
	genesis := &types.Genesis{
		Config: config,
		Alloc: types.GenesisAlloc{
			from: {Balance: new(big.Int).Mul(big.NewInt(10), new(big.Int).SetUint64(common.Ether)), Storage: map[common.Hash]common.Hash{{}: common.BigToHash(big.NewInt(7))}},
		},
		GasLimit: 30_000_000,
		BaseFee:  uint256.NewInt(0),
	}

	balRoot := runPBinBALBlock(t, genesis, key, from, to, 1, true)
	plainRoot := runPBinBALBlock(t, genesis, key, from, to, 1, false)
	require.Equal(t, plainRoot, balRoot)
}

func TestPBinBALLegacyContractFirstCreateKeepsStorage(t *testing.T) {
	key, err := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	require.NoError(t, err)
	from := crypto.PubkeyToAddress(key.PublicKey)
	contract := common.Address{0xc0, 0xff, 0xee}
	config := chain.AllProtocolChanges.Copy()
	zero := uint64(0)
	config.BinaryTrieTime = &zero
	config.AmsterdamTime = &zero
	code := common.FromHex("0x600060006000f05000")
	genesis := &types.Genesis{
		Config: config,
		Alloc: types.GenesisAlloc{
			from:     {Balance: new(big.Int).Mul(big.NewInt(10), new(big.Int).SetUint64(common.Ether))},
			contract: {Code: code, Storage: map[common.Hash]common.Hash{{}: common.BigToHash(big.NewInt(7))}},
		},
		GasLimit: 30_000_000,
		BaseFee:  uint256.NewInt(0),
	}

	balRoot := runPBinBALBlock(t, genesis, key, from, contract, 0, true)
	plainRoot := runPBinBALBlock(t, genesis, key, from, contract, 0, false)
	require.Equal(t, plainRoot, balRoot)
}

func runPBinBALBlock(t *testing.T, genesis *types.Genesis, key *ecdsa.PrivateKey, from, to common.Address, value uint64, useBAL bool) common.Hash {
	t.Helper()
	setPBTTestMode(t, false, useBAL)
	options := []execmoduletester.Option{
		execmoduletester.WithGenesisSpec(genesis),
		execmoduletester.WithKey(key),
	}
	m := execmoduletester.New(t, options...)
	pack, err := m.GenerateChain(1, func(_ int, b *blockgen.BlockGen) {
		signer := types.LatestSignerForChainID(genesis.Config.ChainID)
		txn, err := types.SignTx(types.NewTransaction(b.TxNonce(from), to, uint256.NewInt(value), 2_000_000, uint256.NewInt(0), nil), *signer, key)
		require.NoError(t, err)
		b.AddTx(txn)
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(pack))
	tx, err := m.DB.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	domains, err := execctx.NewSharedDomains(t.Context(), tx, log.New())
	require.NoError(t, err)
	defer domains.Close()
	root, err := domains.GetCommitmentContext().Trie().RootHash()
	require.NoError(t, err)
	require.NoError(t, pbt.ValidateEngineIdentityFromTx(tx, kv.CommitmentDomain))
	return common.BytesToHash(root)
}
