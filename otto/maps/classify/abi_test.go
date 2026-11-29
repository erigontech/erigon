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

package classify

import (
	"io"
	"os"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/otto/bundle"
	"github.com/erigontech/erigon/otto/mapreduce"
)

const classifyArg = "otto-classify"

func TestMain(m *testing.M) {
	if len(os.Args) == 2 && os.Args[1] == classifyArg {
		if err := Run(os.Stdin, os.Stdout); err != nil {
			_, _ = os.Stderr.WriteString(err.Error())
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

// bundleOf writes a block of an ETH send, an ERC-20 transfer and a revert as a bundle stream.
func bundleOf(gasUsed uint64) mapreduce.Input {
	send := types.NewTransaction(0, common.Address(alice), uint256.NewInt(1), 21_000, uint256.NewInt(1), nil)
	transfer := types.NewTransaction(1, common.Address(token), uint256.NewInt(0), 60_000, uint256.NewInt(1), []byte{0xa9, 0x05, 0x9c, 0xbb})
	revert := types.NewTransaction(2, common.Address(router), uint256.NewInt(0), 60_000, uint256.NewInt(1), []byte{0x38, 0xed, 0x17, 0x39})
	txs := []types.Transaction{send, transfer, revert}
	for _, txn := range txs {
		txn.SetSender(accounts.InternAddress(common.Address{0xaa}))
	}
	block := types.NewBlock(&types.Header{Number: *uint256.NewInt(7), GasLimit: 30_000_000, GasUsed: gasUsed}, txs, nil, nil, nil, nil)
	receipts := types.Receipts{
		{Status: types.ReceiptStatusSuccessful, CumulativeGasUsed: 21_000},
		{Status: types.ReceiptStatusSuccessful, CumulativeGasUsed: 66_000, Logs: []*types.Log{{Address: common.Address(token), Topics: []common.Hash{common.Hash(transferTopic), {}, {}}}}},
		{Status: types.ReceiptStatusFailed, CumulativeGasUsed: 96_000},
	}
	return func(w io.Writer) error {
		bw := bundle.NewWriter(w, 1)
		if err := bw.Write(block, receipts); err != nil {
			return err
		}
		return bw.Close()
	}
}

func classifier() mapreduce.Subprocess {
	return mapreduce.Subprocess{Path: os.Args[0], Args: []string{classifyArg}}
}

func TestRunClassifiesABundleStream(t *testing.T) {
	path, err := mapreduce.Map(t.Context(), classifier(), mapreduce.Range{From: 7, To: 8}, bundleOf(96_000), t.TempDir())
	require.NoError(t, err)
	f, err := os.Open(path)
	require.NoError(t, err)
	defer f.Close()
	r, err := ipc.NewReader(f)
	require.NoError(t, err)
	defer r.Release()
	rules, err := DefaultRules()
	require.NoError(t, err)
	version, ok := r.Schema().Metadata().GetValue(rulesVersionKey)
	require.True(t, ok)
	require.Equal(t, rules.Version, version, "a partial records the taxonomy it was classified under")

	type row struct {
		block   uint64
		index   uint32
		bucket  string
		rule    string
		gasUsed uint64
	}
	var got []row
	for r.Next() {
		rec := r.RecordBatch()
		for i := range int(rec.NumRows()) {
			got = append(got, row{
				rec.Column(0).(*array.Uint64).Value(i), rec.Column(1).(*array.Uint32).Value(i),
				rec.Column(2).(*array.String).Value(i), rec.Column(3).(*array.String).Value(i), rec.Column(4).(*array.Uint64).Value(i),
			})
		}
	}
	require.NoError(t, r.Err())
	require.Equal(t, []row{
		{7, 0, "eth_transfer", "eth-transfer", 21_000},
		{7, 1, "token_transfer", "token-transfer:erc20-transfer", 45_000},
		{7, 2, "reverted", "reverted", 30_000},
	}, got)
}

func TestRunRefusesABlockWhoseGasDoesNotAddUp(t *testing.T) {
	_, err := mapreduce.Map(t.Context(), classifier(), mapreduce.Range{From: 7, To: 8}, bundleOf(96_001), t.TempDir())
	require.ErrorContains(t, err, "the block used 96001")
}

func TestRunRefusesAStreamThatIsNotBundles(t *testing.T) {
	notBundles := func(w io.Writer) error {
		out := newOutputWriter(w, "v")
		defer out.b.Release()
		return out.iw.Close()
	}
	_, err := mapreduce.Map(t.Context(), classifier(), mapreduce.Range{From: 7, To: 8}, notBundles, t.TempDir())
	require.ErrorContains(t, err, "bundle")
}
