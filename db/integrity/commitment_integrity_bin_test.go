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

package integrity_test

import (
	"bytes"
	"context"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/integrity"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/commitment/eip8297"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/internal/commitmenttest/commitmentflags"
	commitmenttemporal "github.com/erigontech/erigon/internal/commitmenttest/temporal"
)

func TestCheckPBinCommitmentStateFilesRejectsMissingState(t *testing.T) {
	selectPBinIntegritySuite(t)
	db, _ := commitmenttemporal.Open(t, 8)
	err := integrity.CheckCommitmentRoot(t.Context(), db, pbinIntegrityBlockReader{}, true, log.New())
	require.ErrorContains(t, err, "commitment state is missing from binary files")
}

func TestCheckCommitmentRootAcceptsConvertedHexBin(t *testing.T) {
	fixture := newPBinIntegrityFixture(t)
	reader := fixture.blockReader(t)
	require.NoError(t, integrity.CheckCommitmentRoot(t.Context(), fixture.db, reader, true, log.New()))
}

func TestCheckCommitmentRootBinaryHeader(t *testing.T) {
	for _, domain := range []kv.Domain{kv.CommitmentDomain, kv.CommitmentBinDomain} {
		t.Run(domain.String(), func(t *testing.T) {
			fixture := newPBinIntegrityFixtureWith(t, domain)
			reader := pbinIntegrityBlockReader{root: fixture.binRoot}
			tx, err := fixture.db.BeginTemporalRw(t.Context())
			require.NoError(t, err)
			defer tx.Rollback()
			genesis := common.Hash{1}
			require.NoError(t, rawdb.WriteCanonicalHash(tx, genesis, 0))
			require.NoError(t, rawdb.WriteChainConfig(tx, genesis, &chain.Config{BinaryTrieTime: new(uint64)}))
			if domain == kv.CommitmentBinDomain {
				fixture.agg.SetCanonicalCommitmentDomain(domain)
				header, err := reader.HeaderByNumber(t.Context(), tx, 1)
				require.NoError(t, err)
				require.NoError(t, rawdb.WriteShadowStateRoot(tx, header.Hash(), 1, fixture.hexRoot))
			}
			require.NoError(t, tx.Commit())
			require.NoError(t, integrity.CheckCommitmentRoot(t.Context(), fixture.db, reader, true, log.New()))
			reader.root[0] ^= 1
			require.ErrorIs(t, integrity.CheckCommitmentRoot(t.Context(), fixture.db, reader, true, log.New()), integrity.ErrIntegrity)
		})
	}
}

func TestCheckCommitmentRootRejectsDualDatadirWithoutLatestBinCheckpoint(t *testing.T) {
	fixture := newPBinIntegrityFixture(t)
	tx, err := fixture.db.BeginTemporalRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	cfg := commitment.DefaultTrieConfig()
	cfg.Variant = commitment.VariantCommitmentV3
	cfg.EnableTrieWarmup = false
	domains, err := execctx.NewSharedDomains(t.Context(), tx, log.New(), execctx.WithTrieConfig(cfg), execctx.WithoutCommitmentSeek())
	require.NoError(t, err)
	previous, _, err := domains.GetLatest(kv.CommitmentBinDomain, tx, commitment.KeyCommitmentState)
	require.NoError(t, err)
	require.NotEmpty(t, previous)
	require.NoError(t, domains.DomainDel(kv.CommitmentBinDomain, tx, commitment.KeyCommitmentState, 9, previous))
	require.NoError(t, domains.Flush(t.Context(), tx))
	require.NoError(t, rawdbv3.TxNums.Append(tx, 2, 9))
	require.NoError(t, tx.Commit())
	domains.Close()
	require.NoError(t, fixture.agg.BuildFiles2(t.Context(), fixture.db, 1, 2, collateAll, false))
	fixture.agg.WaitForFiles()
	require.Error(t, integrity.CheckCommitmentRoot(t.Context(), fixture.db, fixture.blockReader(t), true, log.New()))
}

func TestCheckCommitmentRootRejectsCorruptedBinRow(t *testing.T) {
	fixture := newPBinIntegrityFixture(t)
	corruptPBinIntegrityRow(t, fixture, false)
	require.Error(t, integrity.CheckCommitmentRoot(t.Context(), fixture.db, fixture.blockReader(t), true, log.New()))
}

func TestCheckCommitmentRootRejectsCorruptedBinRoot(t *testing.T) {
	fixture := newPBinIntegrityFixture(t)
	corruptPBinIntegrityRow(t, fixture, true)
	require.Error(t, integrity.CheckCommitmentRoot(t.Context(), fixture.db, fixture.blockReader(t), true, log.New()))
}

func TestCheckCommitmentRootAcceptsZeroBinRoot(t *testing.T) {
	fixture := newPBinIntegrityFixtureWith(t, kv.DomainLen)
	tx, err := fixture.db.BeginTemporalRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	cfg := commitment.DefaultTrieConfig()
	cfg.Variant = commitment.VariantCommitmentV3
	cfg.EnableTrieWarmup = false
	domains, err := execctx.NewSharedDomains(t.Context(), tx, log.New(), execctx.WithTrieConfig(cfg), execctx.WithCommitmentDomain(kv.CommitmentBinDomain), execctx.WithoutCommitmentSeek())
	require.NoError(t, err)
	writer, err := state.NewPBinRangeWriter(fixture.agg, kv.CommitmentBinDomain, 7)
	require.NoError(t, err)
	_, err = writer.WriteAtBlock(t.Context(), tx, domains, func(func(state.PBinLeaf) error) error { return nil }, 1)
	require.NoError(t, err)
	domains.Close()
	tx.Rollback()
	require.NoError(t, integrity.CheckCommitmentRoot(t.Context(), fixture.db, fixture.blockReader(t), true, log.New()))
}

type pbinIntegrityFixture struct {
	db      kv.TemporalRwDB
	agg     *state.Aggregator
	hexRoot []byte
	binRoot common.Hash
}

func newPBinIntegrityFixture(t *testing.T) pbinIntegrityFixture {
	return newPBinIntegrityFixtureWith(t, kv.CommitmentBinDomain)
}

func newPBinIntegrityFixtureWith(t *testing.T, target kv.Domain) pbinIntegrityFixture {
	selectPBinIntegritySuite(t)
	if target == kv.CommitmentDomain {
		statecfg.ExperimentalHexBinCommitment = false
		t.Cleanup(statecfg.SetCommitmentV3(false))
	}
	db, agg := commitmenttemporal.Open(t, 8)
	fixture := pbinIntegrityFixture{db: db, agg: agg}
	tx, err := db.BeginTemporalRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	domains, err := execctx.NewSharedDomains(t.Context(), tx, log.New(), execctx.WithParaTrieDB(db), execctx.WithoutCommitmentSeek())
	require.NoError(t, err)
	address := bytes.Repeat([]byte{0x11}, length.Addr)
	account := accounts.Account{Nonce: 1, Balance: *uint256.NewInt(1), CodeHash: accounts.EmptyCodeHash}
	require.NoError(t, domains.DomainPut(kv.AccountsDomain, tx, address, accounts.SerialiseV3(&account), 1, nil))
	slot := append(bytes.Clone(address), bytes.Repeat([]byte{0x22}, length.Hash)...)
	require.NoError(t, domains.DomainPut(kv.StorageDomain, tx, slot, []byte{1}, 1, nil))
	if target != kv.CommitmentDomain {
		hexCtx := domains.GetCommitmentCtxForDomain(kv.CommitmentDomain)
		fixture.hexRoot, err = hexCtx.ComputeCommitment(t.Context(), tx, true, 1, 7, "integrity-bin-test", nil)
		require.NoError(t, err)
	}
	require.NoError(t, domains.Flush(t.Context(), tx))
	require.NoError(t, rawdbv3.TxNums.Append(tx, 0, 0))
	require.NoError(t, rawdbv3.TxNums.Append(tx, 1, 7))
	require.NoError(t, tx.Commit())
	domains.Close()
	require.NoError(t, agg.BuildFiles2(t.Context(), db, 0, 1, collateAll, false))
	agg.WaitForFiles()
	if target == kv.DomainLen {
		return fixture
	}
	sourceTx, err := db.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer sourceTx.Rollback()
	targetTx, err := db.BeginTemporalRw(t.Context())
	require.NoError(t, err)
	defer targetTx.Rollback()
	fixture.binRoot, err = state.ConvertPBin(t.Context(), state.PBinConvertOptions{
		SourceAggregator: agg,
		SourceTx:         sourceTx,
		TargetAggregator: agg,
		TargetTx:         targetTx,
		TargetDomain:     target,
		BlockNum:         1,
		EndTxNum:         7,
		Hash:             eip8297.HashBytes,
	})
	require.NoError(t, err)
	targetTx.Rollback()
	sourceTx.Rollback()
	return fixture
}

func (f pbinIntegrityFixture) blockReader(t *testing.T) dbservices.FullBlockReader {
	t.Helper()
	at := f.agg.BeginFilesRo()
	defer at.Close()
	value, found, _, _, err := at.DebugGetLatestFromFiles(kv.CommitmentDomain, commitment.KeyCommitmentV3State, ^uint64(0))
	require.NoError(t, err)
	require.True(t, found)
	root, _, _, err := integrity.ExtractCommitmentStateRoot(commitment.KeyCommitmentV3State, value)
	require.NoError(t, err)
	require.Equal(t, f.hexRoot, root)
	return pbinIntegrityBlockReader{root: common.BytesToHash(root)}
}

func corruptPBinIntegrityRow(t *testing.T, fixture pbinIntegrityFixture, root bool) {
	t.Helper()
	at := fixture.agg.BeginFilesRo()
	iter, err := at.DebugRangeLatestFromFiles(kv.CommitmentBinDomain, nil, nil, kv.Unlim)
	require.NoError(t, err)
	var rowKey, rowValue []byte
	for iter.HasNext() {
		key, value, nextErr := iter.Next()
		require.NoError(t, nextErr)
		if root == bytes.Equal(key, []byte{0x08}) || !root && !commitment.IsCommitmentStateKey(key) {
			rowKey, rowValue = bytes.Clone(key), bytes.Clone(value)
			break
		}
	}
	iter.Close()
	at.Close()
	require.NotEmpty(t, rowKey)
	tx, err := fixture.db.BeginTemporalRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	cfg := commitment.DefaultTrieConfig()
	cfg.Variant = commitment.VariantCommitmentV3
	cfg.EnableTrieWarmup = false
	domains, err := execctx.NewSharedDomains(t.Context(), tx, log.New(), execctx.WithTrieConfig(cfg), execctx.WithCommitmentDomain(kv.CommitmentBinDomain), execctx.WithoutCommitmentSeek())
	require.NoError(t, err)
	previous, _, err := domains.GetLatest(kv.CommitmentBinDomain, tx, rowKey)
	require.NoError(t, err)
	corrupted := bytes.Clone(rowValue)
	corrupted[len(corrupted)-1] ^= 1
	require.NoError(t, domains.DomainPut(kv.CommitmentBinDomain, tx, rowKey, corrupted, 9, previous))
	require.NoError(t, domains.Flush(t.Context(), tx))
	require.NoError(t, tx.Commit())
	domains.Close()
}

func selectPBinIntegritySuite(t *testing.T) {
	commitmentflags.Restore(t)
	statecfg.ExperimentalBinCommitment = true
	statecfg.ExperimentalHexBinCommitment = true
	statecfg.ExperimentalCommitmentV3 = true
	statecfg.BinCommitmentHash = commitment.PBinHashBlake3
	require.NoError(t, commitment.SetPBinHashSuite(commitment.PBinHashBlake3))
}

type pbinIntegrityBlockReader struct {
	dbservices.FullBlockReader
	root common.Hash
}

func (r pbinIntegrityBlockReader) HeaderByNumber(_ context.Context, _ kv.Getter, number uint64) (*types.Header, error) {
	return &types.Header{Root: r.root, Number: *uint256.NewInt(number)}, nil
}

func (r pbinIntegrityBlockReader) TxnumReader() rawdbv3.TxNumsReader {
	return rawdbv3.TxNums
}
