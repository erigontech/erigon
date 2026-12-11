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
	"fmt"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/types/accounts"
)

const foldTestStepSize = uint64(16)

func foldTestAddr(i uint64) []byte {
	addr := make([]byte, length.Addr)
	addr[0] = byte(i)
	addr[1] = byte(i >> 8)
	addr[length.Addr-1] = 0xa1
	return addr
}

// foldTestRootAt writes one account update per txNum in [1, lastTxNum], then
// returns the commitment root at lastTxNum. foldEveryTxNum selects whether the
// trie is folded after each txNum or only once at lastTxNum.
//
// hotKeys recur across txNums so the batched fold's deduplicated update set is
// strictly smaller than the sum of the incremental ones, as it is after an
// unwind in production.
func foldTestRootAt(t *testing.T, lastTxNum uint64, foldEveryTxNum bool) []byte {
	t.Helper()

	ctx := t.Context()
	db := newTestDb(t, foldTestStepSize)
	rwTx, err := db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer rwTx.Rollback()

	trieCfg := commitment.DefaultTrieConfig()
	trieCfg.Variant = commitment.VariantHexPatriciaTrie
	sd, err := execctx.NewSharedDomains(ctx, rwTx, log.New(), execctx.WithTrieConfig(trieCfg))
	require.NoError(t, err)
	defer sd.Close()

	const hotKeys = 4
	var root []byte
	for txNum := uint64(1); txNum <= lastTxNum; txNum++ {
		sd.SetTxNum(txNum)

		for _, key := range [][]byte{foldTestAddr(txNum), foldTestAddr(txNum % hotKeys)} {
			acc := accounts.Account{
				Nonce:    txNum,
				Balance:  *uint256.NewInt(txNum * 1000),
				CodeHash: accounts.EmptyCodeHash,
			}
			prev, _, getErr := sd.GetLatest(kv.AccountsDomain, rwTx, key)
			require.NoError(t, getErr)
			require.NoError(t, sd.DomainPut(kv.AccountsDomain, rwTx, key, accounts.SerialiseV3(&acc), txNum, prev))
		}

		if foldEveryTxNum || txNum == lastTxNum {
			root, err = sd.ComputeCommitment(ctx, rwTx, true, txNum, txNum, "", nil)
			require.NoError(t, err)
			require.NotEmpty(t, root)
		}
	}
	return root
}

// A commitment root is a function of the state at a txNum, so it must not
// depend on how the updates below it were grouped into folds. Production
// violates this when an unwind defers the first fold onto a step's last txNum:
// the fold then carries the whole re-executed range instead of one block's
// touches, and returns a different root for the same txNum.
func TestCommitmentRootIsIndependentOfFoldBatching(t *testing.T) {
	// No t.Parallel: mutates process-global statecfg flags.
	t.Cleanup(statecfg.SetCommitmentV3(true))

	for _, tc := range []struct {
		name      string
		lastTxNum uint64
	}{
		// The last txNum of step 1 — the production fail point's shape.
		{"on step boundary", 2*foldTestStepSize - 1},
		// Mid-step: the shape of the four unwinds that passed in the same leg.
		{"mid step", 2*foldTestStepSize - 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			incremental := foldTestRootAt(t, tc.lastTxNum, true)
			batched := foldTestRootAt(t, tc.lastTxNum, false)
			require.Equal(t, fmt.Sprintf("%x", incremental), fmt.Sprintf("%x", batched),
				"root at txNum %d must not depend on fold batching", tc.lastTxNum)
		})
	}
}
