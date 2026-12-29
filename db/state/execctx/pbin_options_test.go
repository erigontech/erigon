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

package execctx_test

import (
	"bytes"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	dbstate "github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/changeset"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/commitment/commitmentdb"
	"github.com/erigontech/erigon/internal/commitmenttest/commitmentflags"
)

// Mutates a process-global flag, so no test using it may run in parallel.
func withBinCommitmentFlag(t *testing.T, on bool) {
	t.Helper()
	commitmentflags.Restore(t)
	statecfg.ExperimentalBinCommitment = on
	t.Cleanup(statecfg.SetCommitmentV3(false))
}

func withDualCommitmentFlags(t *testing.T) {
	t.Helper()
	commitmentflags.Restore(t)
	statecfg.ExperimentalBinCommitment = true
	statecfg.ExperimentalHexBinCommitment = true
	t.Cleanup(statecfg.SetCommitmentV3(true))
}

// Bin is a persisted datadir property, so WithSequentialCommitment demotes only the
// experimental parallel/streaming tries: demoting bin would give a hex block-0 root.
func TestPBinWithSequentialCommitmentKeepsBin(t *testing.T) {
	for _, tc := range []struct {
		name string
		flag commitment.TrieVariant
		want commitment.TrieVariant
	}{
		{"hex", commitment.VariantHexPatriciaTrie, commitment.VariantHexPatriciaTrie},
		{"parallel", commitment.VariantParallelHexPatricia, commitment.VariantHexPatriciaTrie},
		{"bin", commitment.VariantBinPatriciaTrie, commitment.VariantBinPatriciaTrie},
	} {
		t.Run(tc.name, func(t *testing.T) {
			withBinCommitmentFlag(t, tc.flag == commitment.VariantBinPatriciaTrie)

			db := newTestDb(t, 16)
			tx, err := db.BeginTemporalRw(t.Context())
			require.NoError(t, err)
			defer tx.Rollback()

			cfg := commitment.DefaultTrieConfig()
			cfg.Variant = tc.flag
			sd, err := execctx.NewSharedDomains(t.Context(), tx, log.New(), execctx.WithTrieConfig(cfg), execctx.WithSequentialCommitment())
			require.NoError(t, err)
			defer sd.Close()

			require.Equal(t, tc.want, sd.GetCommitmentCtx().Trie().Variant())
		})
	}
}

// WithHexCommitmentOnly callers can only read hex branch records, so a bin datadir
// must fail loudly instead of having its bit-path records read as hex ones.
func TestPBinHexOnlyCommitmentRefusesBin(t *testing.T) {
	withBinCommitmentFlag(t, true)

	db := newTestDb(t, 16)
	tx, err := db.BeginTemporalRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()

	sd, err := execctx.NewSharedDomains(t.Context(), tx, log.New(), execctx.WithHexCommitmentOnly())
	require.ErrorIs(t, err, execctx.ErrBinCommitmentUnsupported)
	require.Nil(t, sd)
}

func TestPBinOnlyRequiresRegisteredDomain(t *testing.T) {
	withBinCommitmentFlag(t, false)
	tx, err := newTestDb(t, 16).BeginTemporalRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	sd, err := execctx.NewSharedDomains(t.Context(), tx, log.New(), execctx.WithPBinOnly())
	require.ErrorContains(t, err, "is not registered")
	require.Nil(t, sd)
}

func TestPBinHexOnlyCommitmentDemotesParallel(t *testing.T) {
	withBinCommitmentFlag(t, false)

	db := newTestDb(t, 16)
	tx, err := db.BeginTemporalRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()

	sd, err := execctx.NewSharedDomains(t.Context(), tx, log.New(), execctx.WithHexCommitmentOnly())
	require.NoError(t, err)
	defer sd.Close()

	require.Equal(t, commitment.VariantHexPatriciaTrie, sd.GetCommitmentCtx().Trie().Variant())
}

func TestSharedDomainsHexOnlyUsesConfiguredV3(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(true))

	db := newTestDb(t, 16)
	tx, err := db.BeginTemporalRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()

	sd, err := execctx.NewSharedDomains(t.Context(), tx, log.New(), execctx.WithHexCommitmentOnly())
	require.NoError(t, err)
	defer sd.Close()

	require.Equal(t, commitment.VariantCommitmentV3, sd.GetCommitmentCtx().Trie().Variant())
}

func TestSharedDomainsDualRejectsExplicitHPH(t *testing.T) {
	withDualCommitmentFlags(t)

	for _, variant := range []struct {
		name  string
		value commitment.TrieVariant
	}{
		{name: "empty", value: ""},
		{name: "hph", value: commitment.VariantHexPatriciaTrie},
		{name: "parallel", value: commitment.VariantParallelHexPatricia},
	} {
		t.Run(variant.name, func(t *testing.T) {
			db := newTestDb(t, 16)
			tx, err := db.BeginTemporalRw(t.Context())
			require.NoError(t, err)
			defer tx.Rollback()

			cfg := commitment.TrieConfig{Variant: variant.value}
			sd, err := execctx.NewSharedDomains(t.Context(), tx, log.New(), execctx.WithTrieConfig(cfg))
			require.ErrorIs(t, err, execctx.ErrHexBinRequiresV3)
			require.Nil(t, sd)
		})
	}
}

func TestSharedDomainsV3SeekRestoresCommittedPosition(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(true))

	db := newTestDb(t, 16)
	rwTx, err := db.BeginTemporalRw(t.Context())
	require.NoError(t, err)
	defer rwTx.Rollback()

	sd, err := execctx.NewSharedDomains(t.Context(), rwTx, log.New())
	require.NoError(t, err)
	key := bytes.Repeat([]byte{0x42}, 20)
	require.NoError(t, sd.DomainPut(kv.AccountsDomain, rwTx, key, encAccount(1), 59, nil))
	_, err = sd.ComputeCommitment(t.Context(), rwTx, true, 5, 59, "test", nil)
	require.NoError(t, err)
	require.NoError(t, rawdbv3.TxNums.Append(rwTx, 5, 59))
	require.NoError(t, sd.Commit(t.Context(), rwTx))
	sd.Close()

	roTx, err := db.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer roTx.Rollback()
	restored, err := execctx.NewSharedDomains(t.Context(), roTx, log.New())
	require.NoError(t, err)
	defer restored.Close()

	txNum, blockNum, err := restored.SeekCommitment(t.Context(), roTx)
	require.NoError(t, err)
	require.EqualValues(t, 59, txNum)
	require.EqualValues(t, 5, blockNum)
}

func TestSharedDomainsBuildsContextsForEachCommitmentMode(t *testing.T) {
	for _, tc := range []struct {
		name     string
		bin      bool
		hexBin   bool
		variants map[kv.Domain]commitment.TrieVariant
	}{
		{
			name:     "hex",
			variants: map[kv.Domain]commitment.TrieVariant{kv.CommitmentDomain: commitment.VariantHexPatriciaTrie},
		},
		{
			name:     "bin",
			bin:      true,
			variants: map[kv.Domain]commitment.TrieVariant{kv.CommitmentDomain: commitment.VariantBinPatriciaTrie},
		},
		{
			name:   "hex+bin",
			bin:    true,
			hexBin: true,
			variants: map[kv.Domain]commitment.TrieVariant{
				kv.CommitmentDomain:    commitment.VariantCommitmentV3,
				kv.CommitmentBinDomain: commitment.VariantBinPatriciaTrie,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			commitmentflags.Restore(t)
			statecfg.ExperimentalBinCommitment = tc.bin
			statecfg.ExperimentalHexBinCommitment = tc.hexBin
			t.Cleanup(statecfg.SetCommitmentV3(tc.hexBin))

			db := newTestDb(t, 16)
			tx, err := db.BeginTemporalRw(t.Context())
			require.NoError(t, err)
			defer tx.Rollback()

			sd, err := execctx.NewSharedDomains(t.Context(), tx, log.New())
			require.NoError(t, err)
			defer sd.Close()

			require.Equal(t, kv.CommitmentDomain, sd.GetCommitmentCtx().CommitmentDomain())
			for domain, variant := range tc.variants {
				ctx := sd.GetCommitmentCtxForDomain(domain)
				require.NotNil(t, ctx, "domain %s", domain)
				require.Equal(t, variant, ctx.Trie().Variant(), "domain %s", domain)
			}
			require.Len(t, sd.CommitmentDomains(), len(tc.variants))
		})
	}
}

func TestHexBinDatadirWithoutV3FlagUsesV3HexArm(t *testing.T) {
	commitmentflags.Restore(t)
	statecfg.ExperimentalBinCommitment = true
	statecfg.ExperimentalHexBinCommitment = true
	statecfg.ExperimentalCommitmentV3 = false

	settings, err := dbstate.ResolveErigonDBSettings(datadir.New(t.TempDir()), log.New(), true)
	require.NoError(t, err)
	require.Equal(t, dbstate.TrieVariantHexBin, settings.TrieVariantName())
	require.True(t, statecfg.ExperimentalCommitmentV3)
	require.True(t, statecfg.Schema.CommitmentDomain.CommitmentV3Records)

	db := newTestDb(t, 16)
	tx, err := db.BeginTemporalRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()

	sd, err := execctx.NewSharedDomains(t.Context(), tx, log.New())
	require.NoError(t, err)
	defer sd.Close()
	require.Equal(t, commitment.VariantCommitmentV3, sd.GetCommitmentCtxForDomain(kv.CommitmentDomain).Trie().Variant())
	require.Equal(t, commitment.VariantBinPatriciaTrie, sd.GetCommitmentCtxForDomain(kv.CommitmentBinDomain).Trie().Variant())
}

func TestSharedDomainsHexOnlyOptionSelectsHexArmInDualMode(t *testing.T) {
	withDualCommitmentFlags(t)

	db := newTestDb(t, 16)
	tx, err := db.BeginTemporalRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()

	sd, err := execctx.NewSharedDomains(t.Context(), tx, log.New(), execctx.WithHexCommitmentOnly())
	require.NoError(t, err)
	defer sd.Close()

	require.NotNil(t, sd.GetCommitmentCtxForDomain(kv.CommitmentDomain))
	require.Nil(t, sd.GetCommitmentCtxForDomain(kv.CommitmentBinDomain))
	require.Equal(t, commitment.VariantCommitmentV3, sd.GetCommitmentCtx().Trie().Variant())
}

func TestSharedDomainsExplicitCommitmentDomainSelectsBinArm(t *testing.T) {
	withDualCommitmentFlags(t)

	db := newTestDb(t, 16)
	tx, err := db.BeginTemporalRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()

	sd, err := execctx.NewSharedDomains(t.Context(), tx, log.New(), execctx.WithCommitmentDomain(kv.CommitmentBinDomain))
	require.NoError(t, err)
	defer sd.Close()

	require.Equal(t, kv.CommitmentBinDomain, sd.GetCommitmentCtx().CommitmentDomain())
	require.Equal(t, commitment.VariantBinPatriciaTrie, sd.GetCommitmentCtx().Trie().Variant())
}

func TestSharedDomainsDualDefaultKeepsHexAfterActivation(t *testing.T) {
	withDualCommitmentFlags(t)

	db := newTestDb(t, 16)
	tx, err := db.BeginTemporalRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	tx.AggTx().(interface{ SetCanonicalCommitmentDomain(kv.Domain) }).SetCanonicalCommitmentDomain(kv.CommitmentBinDomain)

	sd, err := execctx.NewSharedDomains(t.Context(), tx, log.New())
	require.NoError(t, err)
	defer sd.Close()
	require.Equal(t, kv.CommitmentDomain, sd.GetCommitmentCtx().CommitmentDomain())
	require.Equal(t, commitment.VariantCommitmentV3, sd.GetCommitmentCtx().Trie().Variant())
	require.NotNil(t, sd.GetCommitmentCtxForDomain(kv.CommitmentBinDomain))
}

func TestSharedDomainsDropsStoppedCommitmentPendingWrites(t *testing.T) {
	for _, withoutChangeset := range []bool{false, true} {
		t.Run(map[bool]string{false: "with changeset", true: "without changeset"}[withoutChangeset], func(t *testing.T) {
			db := newTestDb(t, 16)
			tx, err := db.BeginTemporalRw(t.Context())
			require.NoError(t, err)
			defer tx.Rollback()
			sd, err := execctx.NewSharedDomains(t.Context(), tx, log.New())
			require.NoError(t, err)
			defer sd.Close()
			cs := &changeset.StateChangeSet{}
			sd.SetChangesetAccumulator(cs)
			sd.SetDeferCommitmentUpdates(true)
			for _, b := range []byte{0x11, 0x22} {
				require.NoError(t, sd.DomainPut(kv.AccountsDomain, tx, bytes.Repeat([]byte{b}, 20), encAccount(1), 1, nil))
			}
			_, err = sd.ComputeCommitment(t.Context(), tx, false, 0, 1, "test", nil)
			require.NoError(t, err)
			require.True(t, sd.GetCommitmentCtx().HasPendingUpdate())
			require.Empty(t, cs.Diffs[kv.CommitmentDomain].GetDiffSet())
			tx.AggTx().(interface{ StopCommitmentDomain(kv.Domain) }).StopCommitmentDomain(kv.CommitmentDomain)

			if withoutChangeset {
				err = sd.FlushPendingUpdatesWithoutChangeset(tx)
			} else {
				err = sd.FlushPendingUpdates(tx)
			}
			require.NoError(t, err)
			require.False(t, sd.GetCommitmentCtx().HasPendingUpdate())
			branch, _, err := sd.GetLatest(kv.CommitmentDomain, tx, []byte{0})
			require.NoError(t, err)
			require.Empty(t, branch)
			require.Empty(t, cs.Diffs[kv.CommitmentDomain].GetDiffSet())
		})
	}
}

func TestSharedDomainsRestoresAfterShadowStopsAdvancing(t *testing.T) {
	withDualCommitmentFlags(t)
	for _, mode := range []string{"frozen", "stopped"} {
		t.Run(mode, func(t *testing.T) {
			db := newTestDb(t, 16)
			tx, err := db.BeginTemporalRw(t.Context())
			require.NoError(t, err)
			defer tx.Rollback()
			sd, err := execctx.NewSharedDomains(t.Context(), tx, log.New())
			require.NoError(t, err)
			defer sd.Close()
			key := bytes.Repeat([]byte{0x11}, 20)
			require.NoError(t, sd.DomainPut(kv.AccountsDomain, tx, key, encAccount(1), 1, nil))
			hexRoot, err := sd.ComputeCommitment(t.Context(), tx, true, 0, 1, "test", nil)
			require.NoError(t, err)
			hexRoot = bytes.Clone(hexRoot)
			binCtx := sd.GetCommitmentCtxForDomain(kv.CommitmentBinDomain)
			binCtx.GetUpdates().Close()
			updates := commitment.NewUpdates(commitment.ModeDirect, "", commitment.KeyToHexNibbleHash)
			updates.TouchPlainKey(string(key), nil, nil)
			binCtx.SetUpdates(updates)
			_, err = binCtx.ComputeCommitment(t.Context(), tx, true, 0, 1, "test", nil)
			require.NoError(t, err)
			agg := tx.AggTx().(interface{ Agg() *dbstate.Aggregator }).Agg()
			agg.SetCanonicalCommitmentDomain(kv.CommitmentBinDomain)
			if mode == "frozen" {
				variant, hash := dbstate.TrieVariantHexBin, commitment.PBinHashSuiteName()
				require.NoError(t, dbstate.WriteErigonDBSettings(tx.Debug().Dirs(), &dbstate.ErigonDBSettings{
					StepSize: 16, StepsInFrozenFile: 8, TrieVariant: &variant, TrieHash: &hash,
				}))
				require.NoError(t, agg.FreezeDomain(kv.CommitmentDomain, 1))
			} else {
				agg.StopCommitmentDomain(kv.CommitmentDomain)
			}
			require.NoError(t, sd.DomainPut(kv.AccountsDomain, tx, key, encAccount(2), 3, encAccount(1)))
			binCtx.GetUpdates().Close()
			updates = commitment.NewUpdates(commitment.ModeDirect, "", commitment.KeyToHexNibbleHash)
			updates.TouchPlainKey(string(key), nil, nil)
			binCtx.SetUpdates(updates)
			binRoot, err := binCtx.ComputeCommitment(t.Context(), tx, true, 1, 3, "test", nil)
			require.NoError(t, err)
			binRoot = bytes.Clone(binRoot)
			require.NoError(t, rawdbv3.TxNums.Append(tx, 0, 1))
			require.NoError(t, rawdbv3.TxNums.Append(tx, 1, 3))
			sd.SetTxNum(3)
			require.NoError(t, sd.Commit(t.Context(), tx))
			if mode == "frozen" {
				require.NoError(t, agg.ReloadErigonDBSettings(true))
			}

			roTx, err := db.BeginTemporalRo(t.Context())
			require.NoError(t, err)
			defer roTx.Rollback()
			restored, err := execctx.NewSharedDomains(t.Context(), roTx, log.New())
			require.NoError(t, err)
			defer restored.Close()
			txNum, blockNum, err := restored.SeekCommitment(t.Context(), roTx)
			require.NoError(t, err)
			require.EqualValues(t, 3, txNum)
			require.EqualValues(t, 1, blockNum)
			root, err := restored.GetCommitmentCtxForDomain(kv.CommitmentBinDomain).Trie().RootHash()
			require.NoError(t, err)
			require.Equal(t, binRoot, root)
			if mode == "frozen" {
				root, err = restored.GetCommitmentCtxForDomain(kv.CommitmentDomain).Trie().RootHash()
				require.NoError(t, err)
				require.Equal(t, hexRoot, root)
			}
		})
	}
}

func TestPBinDeferredCommitmentMatchesInlineAfterFlush(t *testing.T) {
	withDualCommitmentFlags(t)
	run := func(deferred bool) (map[string][]byte, []byte) {
		db := newTestDb(t, 16)
		tx, err := db.BeginTemporalRw(t.Context())
		require.NoError(t, err)
		defer tx.Rollback()
		sd, err := execctx.NewSharedDomains(t.Context(), tx, log.New(), execctx.WithCommitmentDomain(kv.CommitmentBinDomain))
		require.NoError(t, err)
		defer sd.Close()
		require.Equal(t, commitment.VariantBinPatriciaTrie, sd.GetCommitmentCtx().Trie().Variant())
		sd.SetDeferCommitmentUpdates(deferred)
		for b := byte(1); b <= 40; b++ {
			require.NoError(t, sd.DomainPut(kv.AccountsDomain, tx, bytes.Repeat([]byte{b}, 20), encAccount(uint64(b)), 1, nil))
		}
		root, err := sd.ComputeCommitment(t.Context(), tx, false, 0, 1, "test", nil)
		require.NoError(t, err)
		if deferred {
			require.True(t, sd.GetCommitmentCtx().HasPendingUpdate())
			upd := sd.GetCommitmentCtx().PeekPendingUpdate()
			require.NotEmpty(t, upd.Deltas)
			require.Equal(t, uint64(1), upd.TxNum)
			for _, part := range upd.Deltas {
				for _, delta := range part {
					latest, _, err := sd.GetLatest(kv.CommitmentBinDomain, tx, delta.Key)
					require.NoError(t, err)
					require.Equal(t, delta.Prev, latest, "record %x was written before the flush", delta.Key)
				}
			}
			require.NoError(t, sd.FlushPendingUpdates(tx))
			require.False(t, sd.GetCommitmentCtx().HasPendingUpdate())
		}
		require.NoError(t, sd.Flush(t.Context(), tx))
		records := make(map[string][]byte)
		for _, domain := range []kv.Domain{kv.CommitmentBinDomain, kv.CommitmentDomain} {
			it, err := tx.Debug().RangeLatest(domain, nil, nil, kv.Unlim)
			require.NoError(t, err)
			for it.HasNext() {
				key, value, err := it.Next()
				require.NoError(t, err)
				records[domain.String()+"/"+string(key)] = bytes.Clone(value)
			}
			it.Close()
		}
		return records, root
	}
	wantRecords, wantRoot := run(false)
	gotRecords, gotRoot := run(true)
	require.NotEmpty(t, wantRecords)
	require.Equal(t, wantRoot, gotRoot)
	require.Equal(t, wantRecords, gotRecords)
	for key := range gotRecords {
		require.True(t, strings.HasPrefix(key, kv.CommitmentBinDomain.String()+"/"), "record %q outside the bin domain", key)
	}
}

func TestEmptyShadowFoldBuffersState(t *testing.T) {
	withDualCommitmentFlags(t)
	tx, err := newTestDb(t, 16).BeginTemporalRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	sd, err := execctx.NewSharedDomains(t.Context(), tx, log.New())
	require.NoError(t, err)
	defer sd.Close()
	for _, domain := range []kv.Domain{kv.CommitmentDomain, kv.CommitmentBinDomain} {
		t.Run(domain.String(), func(t *testing.T) {
			ctx := sd.GetCommitmentCtxForDomain(domain)
			key := commitment.KeyCommitmentV3State
			if domain == kv.CommitmentBinDomain {
				ctx.SetPBinFeed(&commitment.PBinFeed{})
				key = commitment.KeyCommitmentState
			} else {
				ctx.SetFeed(&commitment.Feed{})
			}
			var buffered *commitmentdb.BufferedPatriciaContext
			_, err := ctx.ComputeCommitmentWithDiff(t.Context(), tx, true, 1, 3, "test", nil, nil, nil, func(inner commitment.PatriciaContext) commitment.PatriciaContext {
				buffered = commitmentdb.NewBufferedPatriciaContext(inner)
				return buffered
			})
			require.NoError(t, err)
			state, _, err := sd.GetLatest(domain, tx, key)
			require.NoError(t, err)
			require.Empty(t, state, "shadow state visible before replay")
			require.NotNil(t, buffered)
			require.NoError(t, buffered.Replay())
			state, _, err = sd.GetLatest(domain, tx, key)
			require.NoError(t, err)
			require.NotEmpty(t, state)
		})
	}
}

func TestFrozenCommitmentRejectsBatchAndDelete(t *testing.T) {
	withDualCommitmentFlags(t)
	for _, domain := range []kv.Domain{kv.CommitmentDomain, kv.CommitmentBinDomain} {
		t.Run(domain.String(), func(t *testing.T) {
			tx, err := newTestDb(t, 16).BeginTemporalRw(t.Context())
			require.NoError(t, err)
			defer tx.Rollback()
			sd, err := execctx.NewSharedDomains(t.Context(), tx, log.New(), execctx.WithCommitmentDomain(domain))
			require.NoError(t, err)
			defer sd.Close()
			key, value := []byte{1}, []byte{2}
			require.NoError(t, sd.DomainPut(domain, tx, key, value, 1, nil))
			variant, hash := dbstate.TrieVariantHexBin, commitment.PBinHashSuiteName()
			require.NoError(t, dbstate.WriteErigonDBSettings(tx.Debug().Dirs(), &dbstate.ErigonDBSettings{
				StepSize: 16, StepsInFrozenFile: 8, TrieVariant: &variant, TrieHash: &hash,
			}))
			agg := tx.AggTx().(interface{ Agg() *dbstate.Aggregator }).Agg()
			require.NoError(t, agg.FreezeDomain(domain, 1))
			t.Run("batch", func(t *testing.T) {
				deltas := [][]commitment.BranchDelta{{{Key: []byte{3}, Data: value}}}
				require.ErrorContains(t, sd.PutCommitmentBranches(tx, deltas, 2, nil), "frozen")
			})
			t.Run("delete", func(t *testing.T) {
				require.ErrorContains(t, sd.DomainDel(domain, tx, key, 2, value), "frozen")
			})
			got, _, err := sd.GetLatest(domain, tx, key)
			require.NoError(t, err)
			require.Equal(t, value, got)
			got, _, err = sd.GetLatest(domain, tx, []byte{3})
			require.NoError(t, err)
			require.Empty(t, got)
		})
	}
}
