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
	"encoding/binary"
	"encoding/json"
	"flag"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/bal"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tests/testutil"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

var balCheckFixtures = flag.String("bal.fixtures", "", "directory of blockchain test fixtures for TestBlockAccessListCheckAgreesWithBuilder; the in-repo BAL fixtures by default")

// TestBlockAccessListCheckAgreesWithBuilder runs every block access list fixture,
// re-derives each block's reads and writes, and checks that BlockAccessListCheck
// gives the verdict of BlockAccessListBuilder.Matches for the block's list and for
// broken copies of it, which both must reject.
func TestBlockAccessListCheckAgreesWithBuilder(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	files := []string{
		"testdata/delivered_access_list/valid.json",
		"testdata/missing_eest_coverage/reverted_storage_read_after_recreate_has_correct_bal_hash_github_issue_23407.json",
	}
	if dir := *balCheckFixtures; dir != "" {
		files = files[:0]
		require.NoError(t, filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
			if err == nil && !d.IsDir() && strings.HasSuffix(path, ".json") && !strings.Contains(path, string(filepath.Separator)+".meta") {
				files = append(files, path)
			}
			return err
		}))
	}
	var blocks, mutants, failedFixtures atomic.Int64
	t.Run("files", func(t *testing.T) {
		for _, file := range files {
			t.Run(file, func(t *testing.T) {
				t.Parallel()
				src, err := os.ReadFile(file)
				require.NoError(t, err)
				var tests map[string]*testutil.BlockTest
				if !strings.Contains(string(src), "blockAccessList") || json.Unmarshal(src, &tests) != nil {
					return
				}
				names := slices.Sorted(maps.Keys(tests))
				for _, name := range names {
					b, m := checkFixtureBlocks(t, tests[name])
					if b < 0 {
						failedFixtures.Add(1)
						continue
					}
					blocks.Add(int64(b))
					mutants.Add(int64(m))
				}
			})
		}
	})
	t.Logf("fixture files %d, blocks %d, broken lists %d, fixtures that did not run %d", len(files), blocks.Load(), mutants.Load(), failedFixtures.Load())
	require.Positive(t, blocks.Load())
}

// checkFixtureBlocks returns the number of blocks and broken lists checked, or -1
// when the fixture itself does not pass.
func checkFixtureBlocks(t *testing.T, bt *testutil.BlockTest) (int, int) {
	t.Helper()
	m, err := bt.RunWithTesterCLI()
	if m != nil {
		defer m.Close()
	}
	if err != nil {
		return -1, 0
	}
	tx, err := m.DB.BeginTemporalRo(m.Ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	head := rawdb.ReadCurrentBlockNumber(tx)
	require.NotNil(t, head)
	blocks, mutants := 0, 0
	for n := uint64(1); n <= *head; n++ {
		block, err := m.BlockReader.BlockByNumber(m.Ctx, tx, n)
		require.NoError(t, err)
		require.NotNil(t, block)
		h := block.HeaderNoCopy()
		if h.BlockAccessListHash == nil {
			continue
		}
		start, err := m.BlockReader.TxnumReader().Min(m.Ctx, tx, n)
		require.NoError(t, err)
		vio, err := bal.RederiveFromHistory(m.Ctx, m.ChainConfig, m.Engine, m.BlockReader, tx, block, start, log.New())
		require.NoError(t, err)

		built := state.NewBlockAccessListBuilder()
		built.AddRemaining(vio)
		good := built.Build()
		require.Equal(t, *h.BlockAccessListHash, good.Hash(), "block %d: re-derived list differs from the header", n)
		raw, err := types.NewBlockAccessListSidecar(good).Bytes()
		require.NoError(t, err)
		decoded, err := types.DecodeBlockAccessListBytes(raw)
		require.NoError(t, err)

		require.True(t, builderMatches(vio, decoded), "block %d", n)
		require.True(t, checkMatches(vio, decoded), "block %d", n)
		for _, mutant := range brokenLists(decoded) {
			require.NotEqual(t, good.Hash(), mutant.list.Hash(), "block %d: %s", n, mutant.name)
			require.False(t, builderMatches(vio, mutant.list), "block %d: builder accepts %s", n, mutant.name)
			require.False(t, checkMatches(vio, mutant.list), "block %d: check accepts %s", n, mutant.name)
			mutants++
		}
		blocks++
	}
	return blocks, mutants
}

func builderMatches(vio *state.VersionedIO, list types.BlockAccessList) bool {
	b := state.NewBlockAccessListBuilder()
	b.AddRemaining(vio)
	return b.Matches(list)
}

func checkMatches(vio *state.VersionedIO, list types.BlockAccessList) bool {
	c := state.NewBlockAccessListCheck(list)
	c.AddRemaining(vio)
	return c.Matches()
}

type brokenList struct {
	name string
	list types.BlockAccessList
}

// brokenLists returns copies of list with one defect each, for the first and the
// last entry where the defect applies.
func brokenLists(list types.BlockAccessList) []brokenList {
	var out []brokenList
	edit := func(name string, applies func(ac *types.AccountChanges) bool, apply func(l types.BlockAccessList, i int) types.BlockAccessList) {
		var at []int
		for i := range list {
			if applies(&list[i]) {
				at = append(at, i)
			}
		}
		if len(at) == 0 {
			return
		}
		for _, i := range slices.Compact([]int{at[0], at[len(at)-1]}) {
			out = append(out, brokenList{name, apply(list.Copy(), i)})
		}
	}
	every := func(*types.AccountChanges) bool { return true }
	readOnly := func(ac *types.AccountChanges) bool {
		return len(ac.StorageChanges)+len(ac.StorageReads)+len(ac.BalanceChanges)+len(ac.NonceChanges)+len(ac.CodeChanges) == 0
	}
	hasReads := func(ac *types.AccountChanges) bool { return len(ac.StorageReads) > 0 }
	hasBalance := func(ac *types.AccountChanges) bool { return len(ac.BalanceChanges) > 0 }
	hasNonce := func(ac *types.AccountChanges) bool { return len(ac.NonceChanges) > 0 }
	hasCode := func(ac *types.AccountChanges) bool { return len(ac.CodeChanges) > 0 }
	hasSlot := func(ac *types.AccountChanges) bool { return len(ac.StorageChanges) > 0 }
	remove := func(l types.BlockAccessList, i int) types.BlockAccessList { return slices.Delete(l, i, i+1) }
	freshAddr := func(l types.BlockAccessList, i int) common.Address {
		a := l[i].Address
		for {
			binary.BigEndian.PutUint64(a[12:], binary.BigEndian.Uint64(a[12:])+1)
			if _, found := slices.BinarySearchFunc(l, a, func(ac types.AccountChanges, a common.Address) int { return ac.Address.Cmp(a) }); !found {
				return a
			}
		}
	}
	insert := func(l types.BlockAccessList, ac types.AccountChanges) types.BlockAccessList {
		at, _ := slices.BinarySearchFunc(l, ac.Address, func(x types.AccountChanges, a common.Address) int { return x.Address.Cmp(a) })
		return slices.Insert(l, at, ac)
	}
	freshSlot := func(ac *types.AccountChanges) common.Hash {
		s := common.Hash{31: 1}
		for slices.Contains(ac.StorageReads, s) || slices.ContainsFunc(ac.StorageChanges, func(sc types.SlotChanges) bool { return sc.Slot.Value() == s }) {
			binary.BigEndian.PutUint64(s[24:], binary.BigEndian.Uint64(s[24:])+1)
		}
		return s
	}
	lastIndex := func(ac *types.AccountChanges) uint32 {
		var idx uint32
		for _, c := range ac.BalanceChanges {
			idx = max(idx, c.Index)
		}
		for _, c := range ac.NonceChanges {
			idx = max(idx, c.Index)
		}
		for _, c := range ac.CodeChanges {
			idx = max(idx, c.Index)
		}
		for _, sc := range ac.StorageChanges {
			idx = max(idx, sc.Changes[len(sc.Changes)-1].Index)
		}
		return idx
	}

	// A missing read.
	edit("missing read-only account", readOnly, remove)
	edit("missing storage read", hasReads, func(l types.BlockAccessList, i int) types.BlockAccessList {
		l[i].StorageReads = l[i].StorageReads[1:]
		return l
	})
	// An extra read.
	edit("extra read-only account", every, func(l types.BlockAccessList, i int) types.BlockAccessList {
		return insert(l, types.AccountChanges{Address: freshAddr(l, i)})
	})
	edit("extra storage read", every, func(l types.BlockAccessList, i int) types.BlockAccessList {
		l[i].StorageReads = append(l[i].StorageReads, freshSlot(&l[i]))
		slices.SortFunc(l[i].StorageReads, common.Hash.Cmp)
		return l
	})
	// A missing write.
	edit("missing balance change", hasBalance, func(l types.BlockAccessList, i int) types.BlockAccessList {
		l[i].BalanceChanges = l[i].BalanceChanges[1:]
		return l
	})
	edit("missing nonce change", hasNonce, func(l types.BlockAccessList, i int) types.BlockAccessList {
		l[i].NonceChanges = l[i].NonceChanges[1:]
		return l
	})
	edit("missing code change", hasCode, func(l types.BlockAccessList, i int) types.BlockAccessList {
		l[i].CodeChanges = l[i].CodeChanges[1:]
		return l
	})
	edit("missing storage change", hasSlot, func(l types.BlockAccessList, i int) types.BlockAccessList {
		if sc := &l[i].StorageChanges[0]; len(sc.Changes) > 1 {
			sc.Changes = sc.Changes[1:]
		} else {
			l[i].StorageChanges = l[i].StorageChanges[1:]
		}
		return l
	})
	edit("written slot listed as read", hasSlot, func(l types.BlockAccessList, i int) types.BlockAccessList {
		slot := l[i].StorageChanges[0].Slot.Value()
		l[i].StorageChanges = l[i].StorageChanges[1:]
		l[i].StorageReads = append(l[i].StorageReads, slot)
		slices.SortFunc(l[i].StorageReads, common.Hash.Cmp)
		return l
	})
	// A wrong value.
	edit("wrong balance", hasBalance, func(l types.BlockAccessList, i int) types.BlockAccessList {
		v := &l[i].BalanceChanges[0].Value
		v.AddUint64(v, 1)
		return l
	})
	edit("wrong nonce", hasNonce, func(l types.BlockAccessList, i int) types.BlockAccessList {
		l[i].NonceChanges[0].Value++
		return l
	})
	edit("wrong code", hasCode, func(l types.BlockAccessList, i int) types.BlockAccessList {
		l[i].CodeChanges[0].Bytecode = slices.Concat(l[i].CodeChanges[0].Bytecode, []byte{0x00})
		return l
	})
	edit("wrong storage value", hasSlot, func(l types.BlockAccessList, i int) types.BlockAccessList {
		v := &l[i].StorageChanges[0].Changes[0].Value
		v.AddUint64(v, 1)
		return l
	})
	edit("wrong slot", hasSlot, func(l types.BlockAccessList, i int) types.BlockAccessList {
		l[i].StorageChanges[0].Slot = accounts.InternKey(freshSlot(&l[i]))
		slices.SortFunc(l[i].StorageChanges, func(a, b types.SlotChanges) int { return a.Slot.Cmp(b.Slot) })
		return l
	})
	// A wrong order.
	edit("accounts swapped", func(*types.AccountChanges) bool { return len(list) > 1 }, func(l types.BlockAccessList, i int) types.BlockAccessList {
		j := min(i+1, len(l)-1)
		if j == i {
			j = i - 1
		}
		l[i], l[j] = l[j], l[i]
		return l
	})
	edit("storage reads swapped", func(ac *types.AccountChanges) bool { return len(ac.StorageReads) > 1 }, func(l types.BlockAccessList, i int) types.BlockAccessList {
		r := l[i].StorageReads
		r[0], r[1] = r[1], r[0]
		return l
	})
	edit("slots swapped", func(ac *types.AccountChanges) bool { return len(ac.StorageChanges) > 1 }, func(l types.BlockAccessList, i int) types.BlockAccessList {
		s := l[i].StorageChanges
		s[0], s[1] = s[1], s[0]
		return l
	})
	edit("balance changes swapped", func(ac *types.AccountChanges) bool { return len(ac.BalanceChanges) > 1 }, func(l types.BlockAccessList, i int) types.BlockAccessList {
		c := l[i].BalanceChanges
		c[0], c[1] = c[1], c[0]
		return l
	})
	edit("slot changes swapped", func(ac *types.AccountChanges) bool {
		return slices.ContainsFunc(ac.StorageChanges, func(sc types.SlotChanges) bool { return len(sc.Changes) > 1 })
	}, func(l types.BlockAccessList, i int) types.BlockAccessList {
		at := slices.IndexFunc(l[i].StorageChanges, func(sc types.SlotChanges) bool { return len(sc.Changes) > 1 })
		c := l[i].StorageChanges[at].Changes
		c[0], c[1] = c[1], c[0]
		return l
	})
	// An extra entry.
	edit("extra balance change", every, func(l types.BlockAccessList, i int) types.BlockAccessList {
		l[i].BalanceChanges = append(l[i].BalanceChanges, &types.BalanceChange{Index: lastIndex(&l[i]) + 1, Value: *uint256.NewInt(1)})
		return l
	})
	edit("extra nonce change", every, func(l types.BlockAccessList, i int) types.BlockAccessList {
		l[i].NonceChanges = append(l[i].NonceChanges, &types.NonceChange{Index: lastIndex(&l[i]) + 1, Value: 1 << 40})
		return l
	})
	edit("extra code change", every, func(l types.BlockAccessList, i int) types.BlockAccessList {
		l[i].CodeChanges = append(l[i].CodeChanges, &types.CodeChange{Index: lastIndex(&l[i]) + 1, Bytecode: []byte{0xfe}})
		return l
	})
	edit("extra storage change", every, func(l types.BlockAccessList, i int) types.BlockAccessList {
		l[i].StorageChanges = append(l[i].StorageChanges, types.SlotChanges{
			Slot:    accounts.InternKey(freshSlot(&l[i])),
			Changes: []*types.StorageChange{{Index: lastIndex(&l[i]) + 1, Value: *uint256.NewInt(1)}},
		})
		slices.SortFunc(l[i].StorageChanges, func(a, b types.SlotChanges) int { return a.Slot.Cmp(b.Slot) })
		return l
	})
	edit("extra written account", every, func(l types.BlockAccessList, i int) types.BlockAccessList {
		return insert(l, types.AccountChanges{Address: freshAddr(l, i), BalanceChanges: []*types.BalanceChange{{Index: 1, Value: *uint256.NewInt(1)}}})
	})
	// An entry for the wrong tx index.
	edit("balance change at another index", hasBalance, func(l types.BlockAccessList, i int) types.BlockAccessList {
		l[i].BalanceChanges[len(l[i].BalanceChanges)-1].Index++
		return l
	})
	edit("nonce change at another index", hasNonce, func(l types.BlockAccessList, i int) types.BlockAccessList {
		l[i].NonceChanges[len(l[i].NonceChanges)-1].Index++
		return l
	})
	edit("code change at another index", hasCode, func(l types.BlockAccessList, i int) types.BlockAccessList {
		l[i].CodeChanges[len(l[i].CodeChanges)-1].Index++
		return l
	})
	edit("storage change at another index", hasSlot, func(l types.BlockAccessList, i int) types.BlockAccessList {
		c := l[i].StorageChanges[0].Changes
		c[len(c)-1].Index++
		return l
	})
	// A duplicate entry.
	edit("duplicate account", every, func(l types.BlockAccessList, i int) types.BlockAccessList {
		return slices.Insert(l, i, l.Copy()[i])
	})
	edit("duplicate storage read", hasReads, func(l types.BlockAccessList, i int) types.BlockAccessList {
		l[i].StorageReads = slices.Insert(l[i].StorageReads, 0, l[i].StorageReads[0])
		return l
	})
	edit("duplicate slot", hasSlot, func(l types.BlockAccessList, i int) types.BlockAccessList {
		l[i].StorageChanges = slices.Insert(l[i].StorageChanges, 0, l.Copy()[i].StorageChanges[0])
		return l
	})
	edit("duplicate balance change", hasBalance, func(l types.BlockAccessList, i int) types.BlockAccessList {
		c := *l[i].BalanceChanges[0]
		l[i].BalanceChanges = slices.Insert(l[i].BalanceChanges, 0, &c)
		return l
	})
	edit("duplicate storage change", hasSlot, func(l types.BlockAccessList, i int) types.BlockAccessList {
		c := *l[i].StorageChanges[0].Changes[0]
		l[i].StorageChanges[0].Changes = slices.Insert(l[i].StorageChanges[0].Changes, 0, &c)
		return l
	})
	return out
}
