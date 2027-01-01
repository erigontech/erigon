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

package commands

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	keccak "github.com/erigontech/fastkeccak"
	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	app "github.com/erigontech/erigon/cmd/utils/app"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	dbtemporal "github.com/erigontech/erigon/db/kv/temporal"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	dbstate "github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/commitment/eip8297"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/stagedsync/rawdbreset"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/internal/commitmenttest/commitmentflags"
)

func TestPBTAcceptanceChainTxCountsHeaderRoots(t *testing.T) {
	counts := [][]int{{2}, {0}, {1, 1, 1, 1, 1, 1, 2, 0, 1, 1, 1, 1, 1, 1}}
	for _, dual := range []bool{false, true} {
		for _, txCounts := range counts {
			name := fmt.Sprintf("dual=%t-counts=%v", dual, txCounts)
			t.Run(name, func(t *testing.T) {
				if dual {
					selectPBTCommandSuite(t)
				} else {
					selectPBTBinaryCommandSuite(t)
				}
				fixture, err := execmoduletester.NewPBTAcceptanceChainWithTxCounts(t, true, dual, 1, 1, txCounts)
				require.NoError(t, err)
				require.NoError(t, fixture.Tester.InsertChain(fixture.Chain))
				fixture.Tester.Close()
			})
		}
	}
}

func TestPBTAttachAcceptanceAtConversionPoint(t *testing.T) {
	runPBTAttachAcceptance(t, false)
}

func TestPBTAttachSkipVerifyAcceptanceAtConversionPoint(t *testing.T) {
	runPBTAttachAcceptance(t, true)
}

func runPBTAttachAcceptance(t *testing.T, skipVerify bool) {
	t.Helper()
	selectPBTHexCommandSuite(t)
	node := replayPBTHexChain(t, 2)
	buildPBTAcceptanceFilesAt(t, node, 7)
	resetPBTAcceptanceExecution(t, node)
	node.Tester.Close()
	zero := uint64(0)
	setPBTChainCancunTime(t, node.Tester.Dirs, 2, &zero)

	source, err := execmoduletester.NewPBTAcceptanceChain(t, false, false)
	require.NoError(t, err)
	copyPBTStateSalt(t, node, source)
	require.NoError(t, source.Tester.InsertChain(source.Chain.Slice(0, 2)))
	buildPBTAcceptanceFiles(t, source)
	source.Tester.Close()
	setPBTChainCancunTime(t, source.Tester.Dirs, 1, &zero)
	selectPBTCommandSuite(t)
	published := filepath.Join(t.TempDir(), "published")
	require.NoError(t, convertPBTWithOptions(t.Context(), source.Tester.Dirs.DataDir, published, true, "", log.New(), pbtConvertHooks{skipVerify: skipVerify}))
	publishedSettings, err := dbstate.ReadErigonDBSettings(datadir.Open(published))
	require.NoError(t, err)
	conversionBlock, conversionTx, ok, err := publishedSettings.ConversionPoint()
	require.NoError(t, err)
	require.True(t, ok)
	manifest, err := dbstate.ReadPBTManifest(filepath.Join(datadir.Open(published).Snap, "pbt-manifest.toml"))
	require.NoError(t, err)
	require.NoError(t, attachPBTWithHooks(t.Context(), node.Tester.Dirs.DataDir, published, "", log.New(), pbtAttachHooks{skipVerify: skipVerify}))
	require.Zero(t, readExecutionStageProgress(t, node.Tester.Dirs.Chaindata))
	require.Equal(t, readPBTFilesRoot(t, published), readPBTFilesRoot(t, node.Tester.Dirs.DataDir))
	dual := newPBTTestChain(t, false, true)
	selectPBTCommandSuite(t)
	reopened := reopenPBTDual(t, node)
	attachedRaw := reopened.DB.(interface{ InternalDB() kv.RwDB }).InternalDB()
	dualRaw := dual.Tester.DB.(interface{ InternalDB() kv.RwDB }).InternalDB()
	shadowRoot := func(db kv.RoDB, hash common.Hash, block uint64) []byte {
		t.Helper()
		root := readPBTShadowRoot(t, db, hash, block)
		require.NotEmpty(t, root)
		return root
	}
	attachedAtConversion := shadowRoot(attachedRaw, node.Chain.Blocks[conversionBlock-1].Hash(), conversionBlock)
	manifestRoot := common.HexToHash(manifest.PBTRoot)
	require.Equal(t, manifestRoot[:], attachedAtConversion)
	require.Equal(t, shadowRoot(dualRaw, dual.Chain.Blocks[conversionBlock-1].Hash(), conversionBlock), attachedAtConversion)
	assertPBTAttachHistory(t, reopened, dual.Tester, conversionTx)
	require.NoError(t, reopened.DB.ViewTemporal(t.Context(), func(tx kv.TemporalTx) error {
		latest, _, err := tx.GetLatest(kv.CodeDomain, node.Contract[:], kv.GetLatestOptions{})
		require.NoError(t, err)
		asOf, _, err := tx.GetAsOf(kv.CodeDomain, node.Contract[:], conversionTx+1)
		require.NoError(t, err)
		want := node.Genesis.Alloc[node.Contract].Code
		require.NotEmpty(t, want)
		require.Equal(t, want, latest)
		require.Equal(t, want, asOf)
		return nil
	}))
	for block := conversionBlock + 1; block <= node.Chain.TopBlock.NumberU64(); block++ {
		require.NoError(t, reopened.ReExecuteTo(t.Context(), block))
		attachedRoot := shadowRoot(attachedRaw, node.Chain.Blocks[block-1].Hash(), block)
		require.Equal(t, shadowRoot(dualRaw, dual.Chain.Blocks[block-1].Hash(), block), attachedRoot)
	}
	lastTxNum := pbtAcceptanceLastTxNum(t, reopened)
	assertPBTAttachHistory(t, reopened, dual.Tester, lastTxNum)
	attachedAgg := reopened.DB.(dbstate.HasAgg).Agg().(*dbstate.Aggregator)
	require.NoError(t, attachedAgg.BuildFiles2(t.Context(), reopened.DB, 0, kv.Step(lastTxNum)+1, math.MaxUint64, true))
	attachedAgg.WaitForFiles()
	at := attachedAgg.BeginFilesRo()
	wideRange := false
	for _, file := range at.Files(kv.AccountsDomain) {
		if file.EndRootNum()-file.StartRootNum() > 1 {
			wideRange = true
			break
		}
	}
	at.Close()
	require.True(t, wideRange, "the reopened aggregator must merge a range wider than one step")
	reopened.Close()
	selectPBTCommandSuite(t)
	merged := reopenPBTDual(t, node)
	assertPBTAttachHistory(t, merged, dual.Tester, lastTxNum)
	merged.Close()
}

func newPBTTestChain(t *testing.T, binary, dual bool) *execmoduletester.PBTAcceptanceChain {
	t.Helper()
	node, err := execmoduletester.NewPBTAcceptanceChain(t, binary, dual)
	require.NoError(t, err)
	require.NoError(t, node.Tester.InsertChain(node.Chain))
	return node
}

func replayPBTHexChain(t *testing.T, block uint64) *execmoduletester.PBTAcceptanceChain {
	t.Helper()
	node := newPBTTestChain(t, false, false)
	require.NoError(t, rawdbreset.ResetExec(t.Context(), node.Tester.DB))
	require.NoError(t, node.Tester.ReExecuteTo(t.Context(), block))
	return node
}

func reopenPBTDual(t *testing.T, node *execmoduletester.PBTAcceptanceChain) *execmoduletester.ExecModuleTester {
	t.Helper()
	return execmoduletester.New(
		t,
		execmoduletester.WithExistingDataDir(datadir.Open(node.Tester.Dirs.DataDir)),
		execmoduletester.WithGenesisSpec(node.Genesis),
		execmoduletester.WithKey(node.Key),
		execmoduletester.WithStepSize(1),
		execmoduletester.WithoutGenesisCommit(),
		execmoduletester.WithEnableDomain(kv.CommitmentBinDomain),
	)
}

func readPBTShadowRoot(t *testing.T, db kv.RoDB, hash common.Hash, block uint64) []byte {
	t.Helper()
	var root []byte
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		value, err := rawdb.ReadShadowStateRoot(tx, hash, block)
		root = bytes.Clone(value)
		return err
	}))
	return root
}

func TestPBTAttachPostForkBlockEndShadowRoot(t *testing.T) {
	node, published := newPBTAttachFixture(t, true)
	settings, err := dbstate.ReadErigonDBSettings(datadir.Open(published))
	require.NoError(t, err)
	blockNum, txNum, ok, err := settings.ConversionPoint()
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, attachPBT(t.Context(), node.Tester.Dirs.DataDir, published, "", log.New()))

	dual := newPBTTestChain(t, true, true)
	attached := dbCfg(dbcfg.ChainDB, node.Tester.Dirs.Chaindata).MustOpen()
	defer attached.Close()
	dualRaw := dual.Tester.DB.(interface{ InternalDB() kv.RwDB }).InternalDB()
	attachedRoot := readPBTShadowRoot(t, attached, node.Chain.Blocks[blockNum-1].Hash(), blockNum)
	dualRoot := readPBTShadowRoot(t, dualRaw, dual.Chain.Blocks[blockNum-1].Hash(), blockNum)
	require.NotEmpty(t, attachedRoot)
	require.Equal(t, dualRoot, attachedRoot)
	require.Equal(t, uint64(7), txNum)
}

func TestPBTAttachSkipVerifyRefusesPostForkPoint(t *testing.T) {
	node, published := newPBTAttachFixture(t, true)
	require.NoError(t, attachPBTWithHooks(t.Context(), node.Tester.Dirs.DataDir, published, "", log.New(), pbtAttachHooks{skipVerify: true}))
}

func TestPBTAttachRejectsCorruptedPublishedBinaryRowsWithoutMutation(t *testing.T) {
	enablePBTTestV3(t)
	statecfg.BinCommitmentHash = commitment.PBinHashBlake3
	require.NoError(t, commitment.SetPBinHashSuite(commitment.PBinHashBlake3))
	source, published, _ := publishPBTTestSource(t)
	require.NoError(t, corruptPBTDomain(t.Context(), datadir.Open(published), kv.CommitmentBinDomain))
	setExecutionProgress(t, source.Chaindata, 1)
	before := snapshotTree(t, source.DataDir)
	err := attachPBTWithHooks(t.Context(), source.DataDir, published, "", log.New(), pbtAttachHooks{genesis: pbtAttachNoGenesis})
	require.ErrorContains(t, err, "digest mismatch")
	require.Equal(t, before, snapshotTree(t, source.DataDir))
}

func newPBTAttachFixture(t *testing.T, resetExecution bool) (*execmoduletester.PBTAcceptanceChain, string) {
	t.Helper()
	selectPBTCommandSuite(t)
	node := newPBTTestChain(t, true, true)
	buildPBTAcceptanceFilesAt(t, node, 7)
	if resetExecution {
		resetPBTAcceptanceExecution(t, node)
	}
	node.Tester.Close()
	source, err := execmoduletester.NewPBTAcceptanceChain(t, true, true)
	require.NoError(t, err)
	copyPBTStateSalt(t, node, source)
	require.NoError(t, source.Tester.InsertChain(source.Chain.Slice(0, 2)))
	buildPBTAcceptanceFiles(t, source)
	source.Tester.Close()
	selectPBTCommandSuite(t)
	published := filepath.Join(t.TempDir(), "published")
	require.NoError(t, convertPBT(t.Context(), source.Tester.Dirs.DataDir, published, true, "", log.New()))
	releasePBTDatadirLock(t, node.Tester.Dirs)
	return node, published
}

func TestPBTAttachRejectsWithoutMutation(t *testing.T) {
	for _, test := range []struct {
		name           string
		resetExecution bool
		check          func(*testing.T, *execmoduletester.PBTAcceptanceChain, string)
	}{
		{
			name:           "TestPBTAttachRejectsPublishedRootMismatchWithoutMutation",
			resetExecution: true,
			check: func(t *testing.T, node *execmoduletester.PBTAcceptanceChain, published string) {
				rewritePBTAttachManifest(t, published, func(manifest *dbstate.PBTManifest) {
					manifest.PBTRoot = common.Hash{0xaa}.Hex()
				})
				before := snapshotTree(t, node.Tester.Dirs.DataDir)
				err := attachPBT(t.Context(), node.Tester.Dirs.DataDir, published, "", log.New())
				require.ErrorContains(t, err, "published binary root record")
				require.Equal(t, before, snapshotTree(t, node.Tester.Dirs.DataDir))
			},
		},
		{
			name: "TestPBTAttachRejectsNodePBTStateMismatchWithoutMutation",
			check: func(t *testing.T, node *execmoduletester.PBTAcceptanceChain, published string) {
				before := snapshotTree(t, node.Tester.Dirs.DataDir)
				err := attachPBT(t.Context(), node.Tester.Dirs.DataDir, published, "", log.New())
				require.ErrorContains(t, err, "node checkpoint is block")
				require.NotContains(t, err.Error(), "stage_exec")
				require.ErrorContains(t, err, "cannot be loaded by integration")
				require.Equal(t, before, snapshotTree(t, node.Tester.Dirs.DataDir))
				resetPBTAcceptanceExecution(t, node)
				require.NoError(t, attachPBT(t.Context(), node.Tester.Dirs.DataDir, published, "", log.New()))
			},
		},
		{
			name:           "TestPBTAttachRejectsNodeCheckpointMismatchWithoutMutation",
			resetExecution: true,
			check: func(t *testing.T, node *execmoduletester.PBTAcceptanceChain, published string) {
				overwritePBTImportHexCheckpoint(t, node.Tester.Dirs.DataDir, 1, 6, 8)
				before := snapshotTree(t, node.Tester.Dirs.DataDir)
				err := attachPBT(t.Context(), node.Tester.Dirs.DataDir, published, node.Tester.ChainConfig.ChainName, log.New())
				require.ErrorContains(t, err, "behind conversion point")
				require.ErrorContains(t, err, "txNum 6")
				require.Equal(t, before, snapshotTree(t, node.Tester.Dirs.DataDir))
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			node, published := newPBTAttachFixture(t, test.resetExecution)
			test.check(t, node, published)
		})
	}
}

func TestPBTAttachValidationGuardsWithoutMutation(t *testing.T) {
	for _, test := range []struct {
		name    string
		prepare func(*testing.T, *execmoduletester.PBTAcceptanceChain, string) (string, string)
		want    string
		hooks   pbtAttachHooks
	}{
		{
			name: "overlapping datadirs",
			prepare: func(_ *testing.T, node *execmoduletester.PBTAcceptanceChain, _ string) (string, string) {
				return node.Tester.Dirs.DataDir, node.Tester.Dirs.DataDir
			},
			want: "overlaps node datadir",
		},
		{
			name: "marker header root",
			prepare: func(t *testing.T, node *execmoduletester.PBTAcceptanceChain, published string) (string, string) {
				marker := interruptPBTAttachAtMarker(t, node, published)
				marker.HeaderRoot = common.Hash{0xaa}.Hex()
				require.NoError(t, dbstate.WritePBTAttachMarker(node.Tester.Dirs, marker))
				return node.Tester.Dirs.DataDir, published
			},
			want: "current header root",
		},
		{
			name: "marker manifest digest",
			prepare: func(t *testing.T, node *execmoduletester.PBTAcceptanceChain, published string) (string, string) {
				marker := interruptPBTAttachAtMarker(t, node, published)
				rewritePBTAttachManifest(t, published, func(manifest *dbstate.PBTManifest) {
					manifest.PBTRoot = common.Hash{0xaa}.Hex()
				})
				require.NotEmpty(t, marker.ManifestBlake3)
				return node.Tester.Dirs.DataDir, published
			},
			want: "published manifest digest",
		},
		{
			name: "manifest point",
			prepare: func(t *testing.T, node *execmoduletester.PBTAcceptanceChain, published string) (string, string) {
				rewritePBTAttachManifest(t, published, func(manifest *dbstate.PBTManifest) { manifest.Point.TxNum++ })
				return node.Tester.Dirs.DataDir, published
			},
			want: "manifest point",
		},
		{
			name: "manifest trie hash",
			prepare: func(t *testing.T, node *execmoduletester.PBTAcceptanceChain, published string) (string, string) {
				rewritePBTAttachManifest(t, published, func(manifest *dbstate.PBTManifest) { manifest.TrieHash = "wrong" })
				return node.Tester.Dirs.DataDir, published
			},
			want: "manifest trie_hash",
		},
		{
			name: "marker node root",
			prepare: func(t *testing.T, node *execmoduletester.PBTAcceptanceChain, published string) (string, string) {
				marker := interruptPBTAttachAtMarker(t, node, published)
				marker.NodeHexRoot = common.Hash{0xaa}.Hex()
				require.NoError(t, dbstate.WritePBTAttachMarker(node.Tester.Dirs, marker))
				return node.Tester.Dirs.DataDir, published
			},
			want: "node hex root",
		},
		{
			name: "marker conversion point",
			prepare: func(t *testing.T, node *execmoduletester.PBTAcceptanceChain, published string) (string, string) {
				marker := interruptPBTAttachAtMarker(t, node, published)
				require.NotNil(t, marker.Settings.ConversionTxNum)
				conversionTx := *marker.Settings.ConversionTxNum + 1
				marker.Settings.ConversionTxNum = &conversionTx
				require.NoError(t, dbstate.WritePBTAttachMarker(node.Tester.Dirs, marker))
				return node.Tester.Dirs.DataDir, published
			},
			want: "marker conversion point",
		},
		{
			name: "header root",
			prepare: func(t *testing.T, node *execmoduletester.PBTAcceptanceChain, published string) (string, string) {
				settings, err := dbstate.ReadErigonDBSettings(datadir.Open(published))
				require.NoError(t, err)
				blockNum, _, ok, err := settings.ConversionPoint()
				require.NoError(t, err)
				require.True(t, ok)
				db := dbCfg(dbcfg.ChainDB, node.Tester.Dirs.Chaindata).MustOpen()
				require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
					hash, err := rawdb.ReadCanonicalHash(tx, blockNum)
					if err != nil {
						return err
					}
					header := rawdb.ReadHeader(tx, hash, blockNum)
					if header == nil {
						return errors.New("header is missing")
					}
					header.Root = common.Hash{0xaa}
					if err := rawdb.WriteHeader(tx, header); err != nil {
						return err
					}
					return rawdb.WriteCanonicalHash(tx, header.Hash(), blockNum)
				}))
				db.Close()
				headerFiles, globErr := filepath.Glob(filepath.Join(node.Tester.Dirs.Snap, "*headers.seg"))
				require.NoError(t, globErr)
				for _, headerFile := range headerFiles {
					require.NoError(t, dir.RemoveFile(headerFile))
				}
				reopened := execmoduletester.New(
					t,
					execmoduletester.WithExistingDataDir(node.Tester.Dirs),
					execmoduletester.WithGenesisSpec(node.Genesis),
					execmoduletester.WithKey(node.Key),
					execmoduletester.WithStepSize(1),
					execmoduletester.WithoutGenesisCommit(),
				)
				config := snapcfg.KnownCfgOrDevnet(node.Tester.ChainConfig.ChainName)
				require.NoError(t, freezeblocks.DumpBlocks(t.Context(), 0, blockNum, node.Tester.ChainConfig, node.Tester.Dirs.Tmp, node.Tester.Dirs.Snap, reopened.DB, 1, log.LvlInfo, log.New(), reopened.BlockReader, config, nil))
				reopened.Close()
				return node.Tester.Dirs.DataDir, published
			},
			want: "differs from header root",
		},
		{
			name: "published hex root missing",
			prepare: func(_ *testing.T, node *execmoduletester.PBTAcceptanceChain, published string) (string, string) {
				return node.Tester.Dirs.DataDir, published
			},
			want: "published hex root is missing",
			hooks: pbtAttachHooks{hexRoot: func(context.Context, datadir.Dirs, *dbstate.ErigonDBSettings, uint64, uint64, log.Logger) (common.Hash, bool, error) {
				return common.Hash{}, false, nil
			}},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			node, published := newPBTAttachFixture(t, true)
			nodePath, publishedPath := test.prepare(t, node, published)
			before := snapshotTree(t, node.Tester.Dirs.DataDir)
			hooks := test.hooks
			hooks.genesis = pbtAttachNoGenesis
			err := attachPBTWithHooks(t.Context(), nodePath, publishedPath, "", log.New(), hooks)
			require.ErrorContains(t, err, test.want)
			require.Equal(t, before, snapshotTree(t, node.Tester.Dirs.DataDir))
		})
	}
}

func TestPBTAttachRejectsPreCancunCheckpointWithoutMutation(t *testing.T) {
	for _, test := range []struct {
		name      string
		scheduled bool
	}{
		{name: "scheduled later", scheduled: true},
		{name: "unscheduled", scheduled: false},
	} {
		t.Run(test.name, func(t *testing.T) {
			node, published := newPBTAttachFixture(t, true)
			settings, err := dbstate.ReadErigonDBSettings(datadir.Open(published))
			require.NoError(t, err)
			blockNum, _, ok, err := settings.ConversionPoint()
			require.NoError(t, err)
			require.True(t, ok)
			var cancunTime *uint64
			if test.scheduled {
				value := uint64(math.MaxUint64)
				cancunTime = &value
			}
			headerTime := setPBTChainCancunTime(t, node.Tester.Dirs, blockNum, cancunTime)
			if cancunTime != nil {
				require.Greater(t, *cancunTime, headerTime)
			}
			before := snapshotTree(t, node.Tester.Dirs.DataDir)
			err = attachPBTWithHooks(t.Context(), node.Tester.Dirs.DataDir, published, "", log.New(), pbtAttachHooks{genesis: pbtAttachNoGenesis})
			require.ErrorContains(t, err, "before Cancun")
			require.Equal(t, before, snapshotTree(t, node.Tester.Dirs.DataDir))
		})
	}
}

func TestPBTConvertRejectsPreCancunCheckpoint(t *testing.T) {
	for _, test := range []struct {
		name      string
		scheduled bool
	}{
		{name: "scheduled later", scheduled: true},
		{name: "unscheduled", scheduled: false},
	} {
		t.Run(test.name, func(t *testing.T) {
			selectPBTCommandSuite(t)
			source, _ := newPBTConversionSourceAtWithRows(t, 7, 0, 0, []byte{0x60, 0x01})
			var cancunTime *uint64
			if test.scheduled {
				value := uint64(2)
				cancunTime = &value
			}
			headerTime := setPBTChainCancunTime(t, source.Dirs, 1, cancunTime)
			if cancunTime != nil {
				require.Greater(t, *cancunTime, headerTime)
			}
			output := filepath.Join(t.TempDir(), "output")
			err := convertPBT(t.Context(), source.DataDir, output, true, "", log.New())
			require.ErrorContains(t, err, "before Cancun")
			_, statErr := os.Stat(output)
			require.ErrorIs(t, statErr, os.ErrNotExist)
		})
	}
}

func interruptPBTAttachAtMarker(t *testing.T, node *execmoduletester.PBTAcceptanceChain, published string) *dbstate.PBTAttachMarker {
	t.Helper()
	hooks := pbtAttachHooks{genesis: pbtAttachNoGenesis, step: func(step string) error {
		if step == "marker" {
			return errors.New("interrupted attach")
		}
		return nil
	}}
	require.ErrorContains(t, attachPBTWithHooks(t.Context(), node.Tester.Dirs.DataDir, published, "", log.New(), hooks), "interrupted attach")
	marker, err := dbstate.ReadPBTAttachMarker(node.Tester.Dirs)
	require.NoError(t, err)
	return marker
}

func setPBTChainCancunTime(t *testing.T, dirs datadir.Dirs, blockNum uint64, cancunTime *uint64) uint64 {
	t.Helper()
	rawDB := dbCfg(dbcfg.ChainDB, dirs.Chaindata).MustOpen()
	headerTime := uint64(0)
	require.NoError(t, rawDB.Update(t.Context(), func(tx kv.RwTx) error {
		genesisHash, err := rawdb.ReadCanonicalHash(tx, 0)
		if err != nil {
			return err
		}
		cfg, err := rawdb.ReadChainConfig(tx, genesisHash)
		if err != nil {
			return err
		}
		header := rawdb.ReadHeaderByNumber(tx, blockNum)
		if header == nil {
			return fmt.Errorf("header %d is missing", blockNum)
		}
		headerTime = header.Time
		cfg.CancunTime = cancunTime
		return rawdb.WriteChainConfig(tx, genesisHash, cfg)
	}))
	rawDB.Close()
	return headerTime
}

func releasePBTDatadirLock(t *testing.T, dirs datadir.Dirs) {
	t.Helper()
	unlock, err := dirs.TryFlock()
	require.NoError(t, err)
	unlock()
}

func TestPBTAttachRejectsStateBeyondCheckpointWithoutMutation(t *testing.T) {
	node, published := newPBTAttachFixture(t, true)
	settings, err := dbstate.ReadErigonDBSettings(datadir.Open(published))
	require.NoError(t, err)
	_, conversionTx, ok, err := settings.ConversionPoint()
	require.NoError(t, err)
	require.True(t, ok)
	m := execmoduletester.New(
		t,
		execmoduletester.WithExistingDataDir(datadir.Open(node.Tester.Dirs.DataDir)),
		execmoduletester.WithGenesisSpec(node.Genesis),
		execmoduletester.WithKey(node.Key),
		execmoduletester.WithStepSize(1),
		execmoduletester.WithoutGenesisCommit(),
	)
	tx, err := m.DB.BeginTemporalRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	doms, err := execctx.NewSharedDomains(t.Context(), tx, log.New(), execctx.WithoutCommitmentSeek())
	require.NoError(t, err)
	fresh := common.Address{0xee}
	code := []byte{0x60, 0x00}
	codeHash := common.Hash(keccak.Sum256(code))
	account := accounts.Account{Balance: *uint256.NewInt(5), CodeHash: accounts.InternCodeHash(codeHash)}
	require.NoError(t, doms.DomainPut(kv.AccountsDomain, tx, fresh[:], accounts.SerialiseV3(&account), conversionTx+3, nil))
	slotKey := make([]byte, 20+32)
	copy(slotKey, fresh[:])
	slot := common.Hash{1}
	value := common.Hash{2}
	copy(slotKey[len(fresh):], slot[:])
	require.NoError(t, doms.DomainPut(kv.StorageDomain, tx, slotKey, value[:], conversionTx+3, nil))
	require.NoError(t, doms.DomainPut(kv.CodeDomain, tx, fresh[:], code, conversionTx+3, nil))
	require.NoError(t, doms.Commit(t.Context(), tx))
	doms.Close()
	require.NoError(t, tx.Commit())
	m.Close()
	require.NoError(t, attachPBT(t.Context(), node.Tester.Dirs.DataDir, published, "", log.New()))
	resetPBTAcceptanceExecution(t, node)
	require.NoError(t, attachPBT(t.Context(), node.Tester.Dirs.DataDir, published, "", log.New()))
	dual := newPBTTestChain(t, true, true)
	reopened := reopenPBTDual(t, node)
	defer reopened.Close()
	require.NoError(t, reopened.ReExecuteTo(t.Context(), node.Chain.TopBlock.NumberU64()))
	attachedRaw := reopened.DB.(interface{ InternalDB() kv.RwDB }).InternalDB()
	dualRaw := dual.Tester.DB.(interface{ InternalDB() kv.RwDB }).InternalDB()
	for block := uint64(1); block <= node.Chain.TopBlock.NumberU64(); block++ {
		attachedRoot := readPBTShadowRoot(t, attachedRaw, node.Chain.Blocks[block-1].Hash(), block)
		dualRoot := readPBTShadowRoot(t, dualRaw, dual.Chain.Blocks[block-1].Hash(), block)
		require.Equal(t, dualRoot, attachedRoot, "shadow root at block %d", block)
	}
}

func TestPBTAttachRejectsNodeHexStateMismatchWithoutMutation(t *testing.T) {
	node, published := newPBTAttachFixture(t, true)
	hooks := pbtAttachHooks{hexRoot: func(ctx context.Context, dirs datadir.Dirs, settings *dbstate.ErigonDBSettings, blockNum, txNum uint64, logger log.Logger) (common.Hash, bool, error) {
		if dirs.DataDir == published {
			return common.Hash{0xaa}, true, nil
		}
		return pbtAttachHexRoot(ctx, dirs, settings, blockNum, txNum, logger)
	}}
	before := snapshotTree(t, node.Tester.Dirs.DataDir)
	err := attachPBTWithHooks(t.Context(), node.Tester.Dirs.DataDir, published, "", log.New(), hooks)
	require.ErrorContains(t, err, "published hex root")
	require.Equal(t, before, snapshotTree(t, node.Tester.Dirs.DataDir))
}

func TestValidatePBTAttachGenesisRejectsMissingHeader(t *testing.T) {
	selectPBTCommandSuite(t)
	node := newPBTTestChain(t, true, true)
	published := datadir.New(t.TempDir())
	config := snapcfg.KnownCfgOrDevnet(node.Tester.ChainConfig.ChainName)
	require.NoError(t, os.Link(filepath.Join(node.Tester.Dirs.Snap, "salt-blocks.txt"), filepath.Join(published.Snap, "salt-blocks.txt")))
	require.NoError(t, freezeblocks.DumpBlocks(t.Context(), 0, 3, node.Tester.ChainConfig, node.Tester.Dirs.Tmp, published.Snap, node.Tester.DB, 1, log.LvlInfo, log.New(), node.Tester.BlockReader, config, nil))
	require.NoError(t, filepath.WalkDir(published.Snap, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil || entry.IsDir() || !strings.Contains(entry.Name(), "headers") {
			return walkErr
		}
		return dir.RemoveFile(path)
	}))
	node.Tester.Close()
	require.ErrorContains(t, validatePBTAttachGenesis(t.Context(), node.Tester.Dirs, published, log.New()), "published genesis is missing")
}

func TestPBTAttachRejectsDifferentPublishedGenesis(t *testing.T) {
	selectPBTHexCommandSuite(t)
	node := newPBTTestChain(t, false, false)
	published := datadir.New(t.TempDir())
	require.NoError(t, os.Link(filepath.Join(node.Tester.Dirs.Snap, "salt-blocks.txt"), filepath.Join(published.Snap, "salt-blocks.txt")))
	config := snapcfg.KnownCfgOrDevnet(node.Tester.ChainConfig.ChainName)
	require.NoError(t, freezeblocks.DumpBlocks(t.Context(), 0, 3, node.Tester.ChainConfig, node.Tester.Dirs.Tmp, published.Snap, node.Tester.DB, 1, log.LvlInfo, log.New(), node.Tester.BlockReader, config, nil))
	rawDB := node.Tester.DB.(interface{ InternalDB() kv.RwDB }).InternalDB()
	genesisHash := common.Hash{0xff}
	require.NoError(t, rawDB.Update(t.Context(), func(tx kv.RwTx) error {
		if err := rawdb.WriteCanonicalHash(tx, genesisHash, 0); err != nil {
			return err
		}
		return rawdb.WriteChainConfig(tx, genesisHash, node.Tester.ChainConfig)
	}))
	node.Tester.Close()
	require.ErrorContains(t, validatePBTAttachGenesis(t.Context(), node.Tester.Dirs, published, log.New()), "genesis hash")
}

func TestPBTAttachRunsGenesisValidation(t *testing.T) {
	node, published := newPBTAttachFixture(t, true)
	rawDB := dbCfg(dbcfg.ChainDB, node.Tester.Dirs.Chaindata).MustOpen()
	genesisHash := common.Hash{0xff}
	require.NoError(t, rawDB.Update(t.Context(), func(tx kv.RwTx) error {
		if err := rawdb.WriteCanonicalHash(tx, genesisHash, 0); err != nil {
			return err
		}
		return rawdb.WriteChainConfig(tx, genesisHash, node.Tester.ChainConfig)
	}))
	rawDB.Close()
	before := snapshotTree(t, node.Tester.Dirs.DataDir)
	err := attachPBT(t.Context(), node.Tester.Dirs.DataDir, published, "", log.New())
	require.ErrorContains(t, err, "genesis hash")
	require.Equal(t, before, snapshotTree(t, node.Tester.Dirs.DataDir))
}

func TestPBTAttachRejectsMissingPublishedGenesis(t *testing.T) {
	node, published := newPBTAttachFixture(t, true)
	require.NoError(t, filepath.WalkDir(datadir.Open(published).Snap, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil || entry.IsDir() || !strings.Contains(entry.Name(), "headers") {
			return walkErr
		}
		return dir.RemoveFile(path)
	}))
	before := snapshotTree(t, node.Tester.Dirs.DataDir)
	err := attachPBT(t.Context(), node.Tester.Dirs.DataDir, published, "", log.New())
	require.ErrorContains(t, err, "published genesis is missing")
	require.Equal(t, before, snapshotTree(t, node.Tester.Dirs.DataDir))
}

func TestPBTAttachAcceptanceAtMidBlockConversionPoint(t *testing.T) {
	selectPBTHexCommandSuite(t)
	node := replayPBTHexChain(t, 3)
	buildPBTAcceptanceFilesAt(t, node, 9)
	node.Tester.Close()

	source, err := execmoduletester.NewPBTAcceptanceChain(t, false, false)
	require.NoError(t, err)
	copyPBTStateSalt(t, node, source)
	require.NoError(t, source.Tester.InsertChain(source.Chain))
	buildPBTAcceptanceFilesAt(t, source, 9)
	source.Tester.Close()
	resetNode := execmoduletester.New(
		t,
		execmoduletester.WithExistingDataDir(datadir.Open(node.Tester.Dirs.DataDir)),
		execmoduletester.WithGenesisSpec(node.Genesis),
		execmoduletester.WithKey(node.Key),
		execmoduletester.WithStepSize(1),
		execmoduletester.WithoutGenesisCommit(),
	)
	require.NoError(t, rawdbreset.ResetExec(t.Context(), resetNode.DB))
	resetNode.Close()
	selectPBTCommandSuite(t)
	published := filepath.Join(t.TempDir(), "published")
	require.NoError(t, convertPBT(t.Context(), source.Tester.Dirs.DataDir, published, true, "", log.New()))
	publishedSettings, err := dbstate.ReadErigonDBSettings(datadir.Open(published))
	require.NoError(t, err)
	conversionBlock, conversionTx, ok, err := publishedSettings.ConversionPoint()
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, uint64(3), conversionBlock)
	require.Equal(t, uint64(9), conversionTx)
	publishedFiles, err := pbtAttachFiles(datadir.Open(published))
	require.NoError(t, err)
	for _, file := range publishedFiles {
		require.LessOrEqual(t, file.from*publishedSettings.StepSize, conversionTx)
	}
	require.NoError(t, attachPBT(t.Context(), node.Tester.Dirs.DataDir, published, "", log.New()))

	dual := newPBTTestChain(t, false, true)
	selectPBTCommandSuite(t)
	reopened := reopenPBTDual(t, node)
	assertPBTAttachHistory(t, reopened, dual.Tester, conversionTx)
	for block := conversionBlock; block <= node.Chain.TopBlock.NumberU64(); block++ {
		require.NoError(t, reopened.ReExecuteTo(t.Context(), block))
		attachedRaw := reopened.DB.(interface{ InternalDB() kv.RwDB }).InternalDB()
		attachedRoot := readPBTShadowRoot(t, attachedRaw, node.Chain.Blocks[block-1].Hash(), block)
		dualRaw := dual.Tester.DB.(interface{ InternalDB() kv.RwDB }).InternalDB()
		dualRoot := readPBTShadowRoot(t, dualRaw, dual.Chain.Blocks[block-1].Hash(), block)
		require.Equal(t, dualRoot, attachedRoot)
	}
	assertPBTAttachHistory(t, reopened, dual.Tester, pbtAcceptanceLastTxNum(t, reopened))
	reopened.Close()
}

func TestPBTReplayMatchesConvertedState(t *testing.T) {
	selectPBTHexCommandSuite(t)
	converted := newPBTTestChain(t, false, false)
	buildPBTAcceptanceFiles(t, converted)
	convertedOutput := filepath.Join(t.TempDir(), "converted")
	selectPBTCommandSuite(t)
	require.NoError(t, convertPBT(t.Context(), converted.Tester.Dirs.DataDir, convertedOutput, true, "", log.New()))

	convertedDigest := exportConvertedPBTDigest(t, convertedOutput, converted.Tester.Dirs.Chaindata, converted)

	replayed := newPBTTestChain(t, false, true)
	require.NoError(t, rawdbreset.ResetExec(t.Context(), replayed.Tester.DB))
	require.NoError(t, replayed.Tester.ReExecuteTo(t.Context(), replayed.Chain.TopBlock.NumberU64()))
	replayedExport := exportPBTAcceptance(t, replayed.Tester.DB, replayed)
	require.Equal(t, convertedDigest, readPBTSnapshotDigest(t, replayedExport))
}

func TestPBTAttachedReplayMatchesConvertedState(t *testing.T) {
	selectPBTHexCommandSuite(t)
	node := newPBTTestChain(t, false, false)
	buildPBTAcceptanceFilesAt(t, node, 10)
	resetPBTAcceptanceExecution(t, node)
	node.Tester.Close()

	source, err := execmoduletester.NewPBTAcceptanceChain(t, false, false)
	require.NoError(t, err)
	copyPBTStateSalt(t, node, source)
	require.NoError(t, source.Tester.InsertChain(source.Chain.Slice(0, 3)))
	buildPBTAcceptanceFiles(t, source)
	source.Tester.Close()
	selectPBTCommandSuite(t)
	published := filepath.Join(t.TempDir(), "published")
	require.NoError(t, convertPBT(t.Context(), source.Tester.Dirs.DataDir, published, true, "", log.New()))
	settings, err := dbstate.ReadErigonDBSettings(datadir.Open(published))
	require.NoError(t, err)
	conversionBlock, _, ok, err := settings.ConversionPoint()
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, attachPBT(t.Context(), node.Tester.Dirs.DataDir, published, "", log.New()))

	selectPBTCommandSuite(t)
	reopened := reopenPBTDual(t, node)
	for block := conversionBlock + 1; block <= node.Chain.TopBlock.NumberU64(); block++ {
		require.NoError(t, reopened.ReExecuteTo(t.Context(), block))
	}
	attachedExport := exportPBTAcceptance(t, reopened.DB, node)
	reopened.Close()

	selectPBTHexCommandSuite(t)
	converted := newPBTTestChain(t, false, false)
	buildPBTAcceptanceFiles(t, converted)
	converted.Tester.Close()
	selectPBTCommandSuite(t)
	convertedOutput := filepath.Join(t.TempDir(), "converted")
	require.NoError(t, convertPBT(t.Context(), converted.Tester.Dirs.DataDir, convertedOutput, true, "", log.New()))
	convertedDigest := exportConvertedPBTDigest(t, convertedOutput, converted.Tester.Dirs.Chaindata, converted)
	require.Equal(t, convertedDigest, readPBTSnapshotDigest(t, attachedExport))
}

func exportConvertedPBTDigest(t *testing.T, output, rawPath string, fixture *execmoduletester.PBTAcceptanceChain) string {
	t.Helper()
	convertedRaw := dbCfg(dbcfg.ChainDB, rawPath).MustOpen()
	convertedSettings, err := dbstate.ReadErigonDBSettings(datadir.Open(output))
	require.NoError(t, err)
	convertedAgg := dbstate.New(datadir.Open(output)).WithErigonDBSettings(convertedSettings).Logger(log.New()).MustOpen(t.Context())
	require.NoError(t, convertedAgg.OpenFolder(convertedRaw))
	convertedDB, err := dbtemporal.New(convertedRaw, convertedAgg, nil)
	require.NoError(t, err)
	convertedExport := exportPBTAcceptance(t, convertedDB, fixture)
	convertedDB.Close()
	convertedAgg.Close()
	convertedRaw.Close()
	return readPBTSnapshotDigest(t, convertedExport)
}

func exportPBTAcceptance(t *testing.T, db kv.TemporalRoDB, fixture *execmoduletester.PBTAcceptanceChain) string {
	t.Helper()
	tx, err := db.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	output := filepath.Join(t.TempDir(), "export")
	require.NoError(t, app.RunExportPBT(t.Context(), tx, func(block uint64) (*types.Header, error) {
		return fixture.Chain.Headers[block-1], nil
	}, output, log.New()))
	return output
}

func readPBTSnapshotDigest(t *testing.T, output string) string {
	t.Helper()
	metaBytes, err := os.ReadFile(filepath.Join(output, "pbt-snapshot.meta.json"))
	require.NoError(t, err)
	var meta pbtImportMeta
	require.NoError(t, json.Unmarshal(metaBytes, &meta))
	require.NotEmpty(t, meta.SnapshotDigest)
	return meta.SnapshotDigest
}

func copyPBTStateSalt(t *testing.T, node, source *execmoduletester.PBTAcceptanceChain) {
	t.Helper()
	value, err := os.ReadFile(filepath.Join(node.Tester.Dirs.Snap, "salt-state.txt"))
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(source.Tester.Dirs.Snap, "salt-state.txt"), value, 0o644))
}

func buildPBTAcceptanceFiles(t *testing.T, fixture *execmoduletester.PBTAcceptanceChain) {
	t.Helper()
	fixture.Tester.Close()
	buildPBTAcceptanceFilesAt(t, fixture, pbtAcceptanceLastTxNumRaw(t, fixture.Tester.Dirs.Chaindata))
}

func resetPBTAcceptanceExecution(t *testing.T, fixture *execmoduletester.PBTAcceptanceChain) {
	t.Helper()
	settings, err := dbstate.ReadErigonDBSettings(fixture.Tester.Dirs)
	require.NoError(t, err)
	tester := reopenPBTChain(t, fixture, settings.StepSize, settings.TrieVariantName() == dbstate.TrieVariantHexBin)
	require.NoError(t, rawdbreset.ResetExec(t.Context(), tester.DB))
	tester.Close()
}

func buildPBTAcceptanceFilesAt(t *testing.T, fixture *execmoduletester.PBTAcceptanceChain, lastTxNum uint64) {
	buildPBTAcceptanceFilesAtWithMerge(t, fixture, lastTxNum, false)
}

func buildPBTAcceptanceFilesAtWithMerge(t *testing.T, fixture *execmoduletester.PBTAcceptanceChain, lastTxNum uint64, doMerge bool) {
	t.Helper()
	fixture.Tester.Close()
	dirs := fixture.Tester.Dirs
	rawDB := dbCfg(dbcfg.ChainDB, dirs.Chaindata).MustOpen()
	settings, err := dbstate.ReadErigonDBSettings(dirs)
	require.NoError(t, err)
	agg := dbstate.New(dirs).WithErigonDBSettings(settings).Logger(log.New()).MustOpen(t.Context())
	require.NoError(t, agg.OpenFolder(rawDB))
	db, err := dbtemporal.New(rawDB, agg, nil)
	require.NoError(t, err)
	tx, err := db.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	toStep := kv.Step(lastTxNum/settings.StepSize + 1)
	require.NoError(t, agg.BuildFiles2(t.Context(), db, 0, toStep, math.MaxUint64, doMerge))
	agg.WaitForFiles()
	lastBlock := uint64(0)
	if headers, globErr := filepath.Glob(filepath.Join(dirs.Snap, "*headers.seg")); globErr != nil {
		require.NoError(t, globErr)
	} else if len(headers) == 0 {
		rawTx, rawErr := rawDB.BeginRo(t.Context())
		require.NoError(t, rawErr)
		func() {
			defer rawTx.Rollback()
			for blockNum := uint64(1); ; blockNum++ {
				if rawdb.ReadHeaderByNumber(rawTx, blockNum) == nil {
					break
				}
				lastBlock = blockNum
			}
		}()
	}
	tx.Rollback()
	db.Close()
	agg.Close()
	rawDB.Close()
	if lastBlock != 0 {
		reopened := execmoduletester.New(
			t,
			execmoduletester.WithExistingDataDir(dirs),
			execmoduletester.WithGenesisSpec(fixture.Genesis),
			execmoduletester.WithKey(fixture.Key),
			execmoduletester.WithStepSize(1),
			execmoduletester.WithoutGenesisCommit(),
		)
		config := snapcfg.KnownCfgOrDevnet(fixture.Tester.ChainConfig.ChainName)
		require.NoError(t, freezeblocks.DumpBlocks(t.Context(), 0, lastBlock, fixture.Tester.ChainConfig, dirs.Tmp, dirs.Snap, reopened.DB, 1, log.LvlInfo, log.New(), reopened.BlockReader, config, nil))
		reopened.Close()
	}
}

func assertPBTAttachHistory(t *testing.T, attached, dual *execmoduletester.ExecModuleTester, maxTxNum uint64) {
	t.Helper()
	attachedTx, err := attached.DB.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer attachedTx.Rollback()
	dualTx, err := dual.DB.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer dualTx.Rollback()
	for txNum := uint64(0); txNum <= maxTxNum; txNum++ {
		attachedValues := collectPBTStateAt(t, attachedTx, txNum)
		dualValues := collectPBTStateAt(t, dualTx, txNum)
		require.Equalf(t, dualValues, attachedValues, "state at txNum %d", txNum)
	}
}

func collectPBTStateAt(t *testing.T, tx kv.TemporalTx, txNum uint64) map[string][]byte {
	t.Helper()
	values := make(map[string][]byte)
	for _, domain := range []kv.Domain{kv.AccountsDomain, kv.StorageDomain, kv.CodeDomain} {
		it, err := tx.RangeAsOf(domain, nil, nil, txNum+1, order.Asc, kv.Unlim)
		require.NoError(t, err)
		for it.HasNext() {
			key, value, err := it.Next()
			require.NoError(t, err)
			if len(value) == 0 {
				values[domain.String()+"\x00"+string(key)] = []byte{}
			} else {
				values[domain.String()+"\x00"+string(key)] = bytes.Clone(value)
			}
		}
		it.Close()
	}
	return values
}

func pbtAcceptanceLastTxNum(t *testing.T, fixture *execmoduletester.ExecModuleTester) uint64 {
	t.Helper()
	rawDB := fixture.DB.(interface{ InternalDB() kv.RwDB }).InternalDB()
	var lastTxNum uint64
	require.NoError(t, rawDB.View(t.Context(), func(tx kv.Tx) error {
		var err error
		_, lastTxNum, err = rawdbv3.TxNums.Last(tx)
		return err
	}))
	return lastTxNum
}

func readPBTFilesRoot(t *testing.T, output string) common.Hash {
	t.Helper()
	dirs := datadir.Open(output)
	settings, err := dbstate.ResolveErigonDBSettings(dirs, log.New(), false)
	require.NoError(t, err)
	agg := dbstate.New(dirs).WithErigonDBSettings(settings).Logger(log.New()).MustOpen(t.Context())
	require.NoError(t, agg.OpenFolder(nil))
	defer agg.Close()
	at := agg.BeginFilesRo()
	defer at.Close()
	builder, err := eip8297.NewStreamRootBuilder(eip8297.SelectedHash())
	require.NoError(t, err)
	require.NoError(t, dbstate.ForEachPBinLeaf(at, nil, true, func(leaf dbstate.PBinLeaf) error {
		return builder.Add(leaf.Key, leaf.Value)
	}))
	root, err := builder.RootHash()
	require.NoError(t, err)
	return root
}

func enablePBTTestV3(t *testing.T) {
	t.Helper()
	commitmentflags.Restore(t)
	statecfg.ExperimentalCommitmentV3 = true
	statecfg.EnableCommitmentV3Records(&statecfg.Schema.CommitmentDomain)
}

func publishPBTTestSource(t *testing.T) (pbtConversionSource, string, common.Hash) {
	t.Helper()
	source, root := newPBTConversionSource(t)
	published := filepath.Join(t.TempDir(), "published")
	require.NoError(t, convertPBT(t.Context(), source.DataDir, published, true, "", log.New()))
	releasePBTDatadirLock(t, source.Dirs)
	return source, published, root
}

func selectPBTCommandSuite(t *testing.T) {
	commitmentflags.Restore(t)
	statecfg.ExperimentalBinCommitment = true
	statecfg.ExperimentalHexBinCommitment = true
	statecfg.ExperimentalCommitmentV3 = true
	statecfg.BinCommitmentHash = commitment.PBinHashBlake3
	statecfg.InitSchemas()
	statecfg.EnableCommitmentV3Records(&statecfg.Schema.CommitmentDomain)
	require.NoError(t, commitment.SetPBinHashSuite(commitment.PBinHashBlake3))
}

func selectPBTBinaryCommandSuite(t *testing.T) {
	commitmentflags.Restore(t)
	statecfg.ExperimentalBinCommitment = true
	statecfg.ExperimentalHexBinCommitment = false
	statecfg.ExperimentalCommitmentV3 = false
	statecfg.BinCommitmentHash = commitment.PBinHashBlake3
	require.NoError(t, commitment.SetPBinHashSuite(commitment.PBinHashBlake3))
}

func selectPBTHexCommandSuite(t *testing.T) {
	commitmentflags.Restore(t)
	statecfg.ExperimentalBinCommitment = false
	statecfg.ExperimentalHexBinCommitment = false
	statecfg.ExperimentalCommitmentV3 = true
	statecfg.BinCommitmentHash = ""
	statecfg.InitSchemas()
	statecfg.EnableCommitmentV3Records(&statecfg.Schema.CommitmentDomain)
	require.NoError(t, commitment.SetPBinHashSuite(commitment.PBinHashKeccak))
}

func reopenPBTChain(t *testing.T, fixture *execmoduletester.PBTAcceptanceChain, stepSize uint64, dual bool) *execmoduletester.ExecModuleTester {
	t.Helper()
	options := []execmoduletester.Option{
		execmoduletester.WithExistingDataDir(fixture.Tester.Dirs),
		execmoduletester.WithGenesisSpec(fixture.Genesis),
		execmoduletester.WithKey(fixture.Key),
		execmoduletester.WithStepSize(stepSize),
		execmoduletester.WithoutGenesisCommit(),
	}
	if dual {
		options = append(options, execmoduletester.WithEnableDomain(kv.CommitmentBinDomain))
	}
	return execmoduletester.New(t, options...)
}
