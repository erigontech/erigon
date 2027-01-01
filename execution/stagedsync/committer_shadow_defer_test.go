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

package stagedsync

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/state/changeset"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/commitment/commitmentdb"
	"github.com/erigontech/erigon/execution/commitment/v3/pbt"
	"github.com/erigontech/erigon/execution/types"
)

type shadowDeferredParts struct {
	parts [][]commitment.BranchDelta
}

func (s *shadowDeferredParts) SetDeferCommitmentUpdates(bool) {}

func (s *shadowDeferredParts) TakeDeferredDeltas() [][]commitment.BranchDelta {
	parts := s.parts
	s.parts = nil
	return parts
}

type shadowRecordingContext struct {
	commitment.PatriciaContext
	keys []string
}

func (c *shadowRecordingContext) PutBranch(prefix, _, _ []byte) error {
	c.keys = append(c.keys, string(prefix))
	return nil
}

func TestDualCompletionAppliesShadowPartsOnlyWhenAccepted(t *testing.T) {
	canonicalRoot := dualFoldResult{domain: kv.CommitmentDomain, root: []byte{1}}
	shadowRoot := dualFoldResult{domain: kv.CommitmentBinDomain, root: []byte{2}}
	for _, tc := range []struct {
		name       string
		folds      []dualFoldResult
		wantErr    bool
		wantKeys   []string
		wantStop   bool
		wantStored bool
	}{
		{name: "accepted", folds: []dualFoldResult{canonicalRoot, shadowRoot}, wantKeys: []string{"a", "b", "c", "state"}, wantStored: true},
		{name: "canonical error", folds: []dualFoldResult{{domain: kv.CommitmentDomain, err: errors.New("fold failed")}, shadowRoot}, wantErr: true},
		{name: "cancel", folds: []dualFoldResult{canonicalRoot, {domain: kv.CommitmentBinDomain, err: fmt.Errorf("fold: %w", context.Canceled)}}, wantErr: true},
		{name: "no canonical root", folds: []dualFoldResult{{domain: kv.CommitmentDomain}, shadowRoot}, wantErr: true},
		{name: "shadow fold error", folds: []dualFoldResult{canonicalRoot, {domain: kv.CommitmentBinDomain, err: errors.New("fold failed")}}, wantStop: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inner := &shadowRecordingContext{}
			buffered := commitmentdb.NewBufferedPatriciaContext(inner)
			require.NoError(t, buffered.PutBranch([]byte("state"), []byte{9}, nil))
			deferred := &shadowDeferredParts{parts: [][]commitment.BranchDelta{
				{{Key: []byte("a"), Data: []byte{1}}, {Key: []byte("b"), Data: []byte{2}}},
				{{Key: []byte("c"), Data: []byte{3}}},
			}}
			cc := &commitmentCalculator{}
			result, err := cc.finishDualFolds(kv.CommitmentDomain, kv.CommitmentBinDomain, tc.folds, &commitmentFoldArm{buffered: buffered, deferred: deferred})
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			require.Nil(t, deferred.parts, "the shadow trie kept its parts")
			require.Equal(t, tc.wantKeys, inner.keys)
			if !tc.wantErr {
				require.Equal(t, tc.wantStored, result.shadowRoot != nil)
			}
			require.Equal(t, tc.wantStop, cc.domainStopped(kv.CommitmentBinDomain))
		})
	}
}

type shadowDeferRun struct {
	roots   [][]byte
	records map[string][]byte
}

func shadowAccounts(from, to byte, base uint64) types.BlockAccessList {
	var changes types.BlockAccessList
	for b := from; b <= to; b++ {
		changes = append(changes, nonceBAL(common.Address(bytes.Repeat([]byte{b}, 20)), base+uint64(b))...)
	}
	return changes
}

func runShadowDeferBlocks(t *testing.T, binCanonical bool, perBlockFrom uint64) shadowDeferRun {
	t.Helper()
	db, tx, doms := dualCalculatorTest(t)
	cc, _ := newAheadCalculator(t, doms, db, perBlockFrom)
	if binCanonical {
		cc.chainConfig.BinaryTrieTime = new(uint64)
	}
	var run shadowDeferRun
	for block, span := range [][2]byte{{1, 40}, {20, 60}} {
		blockNum := uint64(block + 1)
		target := commitTarget{blockNum: blockNum, blockHash: common.Hash{byte(blockNum)}, lastTxNum: blockNum}
		if blockNum >= perBlockFrom {
			doms.SavePastChangesetAccumulator(target.blockHash, blockNum, &changeset.StateChangeSet{})
		}
		dual := foldTestBAL(t, cc, target, shadowAccounts(span[0], span[1], blockNum*100))
		root := dual.shadowRoot
		if binCanonical {
			root = dual.canonicalRoot
		}
		require.NotEmpty(t, root, "block %d has no bin root", blockNum)
		run.roots = append(run.roots, root)
	}
	require.NoError(t, doms.Flush(t.Context(), tx))
	run.records = make(map[string][]byte)
	it, err := tx.Debug().RangeLatest(kv.CommitmentBinDomain, nil, nil, kv.Unlim)
	require.NoError(t, err)
	defer it.Close()
	for it.HasNext() {
		key, value, err := it.Next()
		require.NoError(t, err)
		run.records[string(key)] = bytes.Clone(value)
	}
	require.Greater(t, len(run.records), 1)
	return run
}

func TestDualShadowDeferredPartsMatchCanonicalWrites(t *testing.T) {
	for _, tc := range []struct {
		name         string
		perBlockFrom uint64
	}{
		{name: "owned changeset", perBlockFrom: 0},
		{name: "isolated", perBlockFrom: math.MaxUint64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want := runShadowDeferBlocks(t, true, tc.perBlockFrom)
			got := runShadowDeferBlocks(t, false, tc.perBlockFrom)
			require.Equal(t, want.roots, got.roots, "bin roots")
			stateKey := string(commitment.KeyCommitmentState)
			for key, value := range want.records {
				if key != stateKey {
					require.Equal(t, value, got.records[key], "bin record %x", key)
				}
			}
			require.Len(t, got.records, len(want.records))
			rootRecord := got.records[string(pbt.GlobalRootKey())]
			require.NotEmpty(t, rootRecord)
			require.True(t, bytes.HasSuffix(got.records[stateKey], rootRecord), "the bin state does not embed the stored root record")
		})
	}
}

func runShadowWithSelectedContext(t *testing.T, selected kv.Domain, blockTime uint64) (root []byte, records map[string][]byte) {
	t.Helper()
	db, tx, _ := dualCalculatorTest(t)
	doms, err := execctx.NewSharedDomains(t.Context(), tx, log.New(), execctx.WithCommitmentDomain(selected), execctx.WithParaTrieDB(db))
	require.NoError(t, err)
	t.Cleanup(doms.Close)
	doms.SetInMemHistoryReads(true)
	doms.SetDisableInlineTouchKey(true)
	doms.SetDeferCommitmentUpdates(true)
	cc, _ := newAheadCalculator(t, doms, db, math.MaxUint64)
	activation := uint64(10)
	cc.chainConfig.BinaryTrieTime = &activation
	isShadow := cc.canonicalCommitmentDomain(blockTime) != selected
	defers := doms.GetCommitmentCtxForDomain(selected).DeferCommitmentUpdates()
	result := foldTestBAL(t, cc, commitTarget{blockNum: 1, blockHash: common.Hash{1}, lastTxNum: 1, blockTime: blockTime}, shadowAccounts(1, 24, 0))
	root = result.canonicalRoot
	if isShadow {
		root = result.shadowRoot
	}
	require.NotEmpty(t, root)
	if selected == kv.CommitmentBinDomain {
		rootRecord, _, err := doms.GetLatest(selected, tx, pbt.GlobalRootKey())
		require.NoError(t, err)
		require.NotEmpty(t, rootRecord)
	}
	require.True(t, defers)
	require.True(t, doms.GetCommitmentCtxForDomain(selected).DeferCommitmentUpdates(), "the selected context's deferral was not restored")
	require.False(t, doms.GetCommitmentCtxForDomain(selected).HasPendingUpdate(), "the fold left a pending update")
	require.NoError(t, doms.Flush(t.Context(), tx))
	records = make(map[string][]byte)
	it, err := tx.Debug().RangeLatest(selected, nil, nil, kv.Unlim)
	require.NoError(t, err)
	defer it.Close()
	for it.HasNext() {
		key, value, err := it.Next()
		require.NoError(t, err)
		if !bytes.Equal(key, commitment.KeyCommitmentState) && !bytes.Equal(key, commitment.KeyCommitmentV3State) {
			records[string(key)] = bytes.Clone(value)
		}
	}
	require.NotEmpty(t, records)
	return root, records
}

func TestDualShadowDeferralWithShadowContextSelected(t *testing.T) {
	for _, tc := range []struct {
		name          string
		selected      kv.Domain
		blockTime     uint64
		canonicalTime uint64
	}{
		{name: "hex canonical, bin shadow", selected: kv.CommitmentBinDomain, blockTime: 1, canonicalTime: 10},
		{name: "bin canonical, hex shadow", selected: kv.CommitmentDomain, blockTime: 10, canonicalTime: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wantRoot, wantRecords := runShadowWithSelectedContext(t, tc.selected, tc.canonicalTime)
			gotRoot, gotRecords := runShadowWithSelectedContext(t, tc.selected, tc.blockTime)
			require.Equal(t, wantRoot, gotRoot)
			require.Equal(t, wantRecords, gotRecords)
		})
	}
}
