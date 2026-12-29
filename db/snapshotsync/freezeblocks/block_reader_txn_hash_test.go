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

package freezeblocks

import (
	"encoding/binary"
	"path/filepath"
	"sync"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/race"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/recsplit"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/snaptype2"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types"
)

// createTestTxnSegment writes a transactions file holding txns as txn ids 0..len(txns)-1,
// stored as the block files store them: hash prefix byte, sender, binary encoding.
func createTestTxnSegment(t testing.TB, from, to uint64, dir string, ver snaptype.Version, baseUnsafeTxNum uint64, txns []types.Transaction, logger log.Logger) {
	t.Helper()
	stored, err := types.MarshalTransactionsBinary(txns)
	require.NoError(t, err)
	createTestStoredTxnSegment(t, from, to, dir, ver, baseUnsafeTxNum, txns, stored, logger)
}

func createTestStoredTxnSegment(t testing.TB, from, to uint64, dir string, ver snaptype.Version, baseUnsafeTxNum uint64, txns []types.Transaction, stored [][]byte, logger log.Logger) {
	t.Helper()
	require.Len(t, stored, len(txns))
	segPath := filepath.Join(dir, snaptype.SegmentFileName(ver, from, to, snaptype2.Enums.Transactions))
	compressCfg := seg.DefaultCfg
	compressCfg.MinPatternScore = 100
	c, err := seg.NewCompressor(t.Context(), "test", segPath, dir, compressCfg, log.LvlDebug, logger)
	require.NoError(t, err)
	defer c.Close()
	c.DisableFsync()
	for i, txn := range txns {
		record := make([]byte, 1+20+len(stored[i]))
		record[0] = txn.Hash()[0]
		copy(record[1+20:], stored[i])
		require.NoError(t, c.AddWord(record))
	}
	require.NoError(t, c.Compress())

	d, err := seg.NewDecompressor(segPath)
	require.NoError(t, err)
	defer d.Close()
	offsets := make([]uint64, 0, len(txns))
	for g, pos := d.MakeGetter(), uint64(0); g.HasNext(); pos, _ = g.Skip() {
		offsets = append(offsets, pos)
	}
	for _, idxName := range []string{snaptype2.Indexes.TxnHash.Name, snaptype2.Indexes.TxnHash2BlockNum.Name} {
		idx, err := recsplit.NewRecSplit(recsplit.RecSplitArgs{
			KeyCount:   len(txns),
			BucketSize: 10,
			TmpDir:     dir,
			IndexFile:  filepath.Join(dir, snaptype.IdxFileName(ver, from, to, idxName)),
			LeafSize:   8,
			Enums:      true,
			BaseDataID: baseUnsafeTxNum,
		}, logger)
		require.NoError(t, err)
		idx.DisableFsync()
		for i, txn := range txns {
			hash := txn.Hash()
			require.NoError(t, idx.AddKey(hash[:], offsets[i]))
		}
		require.NoError(t, idx.Build(t.Context()))
		idx.Close()
	}
}

// createTestBodySegment writes a bodies file for blocks [from, to) whose txns start at baseUnsafeTxNum:
// block b holds txCounts[b] txns, every other block none.
func createTestBodySegment(t testing.TB, from, to uint64, dir string, ver snaptype.Version, baseUnsafeTxNum uint64, txCounts map[uint64]uint32, logger log.Logger) {
	t.Helper()
	createTestBodySegmentWithBody(t, from, to, dir, ver, func(blockNum uint64) *types.BodyForStorage {
		txCount := txCounts[blockNum]
		body := &types.BodyForStorage{BaseUnsafeTxNum: types.UnsafeTxNum(baseUnsafeTxNum), TxCount: txCount}
		baseUnsafeTxNum += uint64(txCount)
		return body
	}, logger)
}

func createTestBodySegmentWithBody(t testing.TB, from, to uint64, dir string, ver snaptype.Version, bodyForHeight func(uint64) *types.BodyForStorage, logger log.Logger) {
	t.Helper()
	segPath := filepath.Join(dir, snaptype.SegmentFileName(ver, from, to, snaptype2.Enums.Bodies))
	c, err := seg.NewCompressor(t.Context(), "test", segPath, dir, seg.DefaultCfg, log.LvlDebug, logger)
	require.NoError(t, err)
	defer c.Close()
	c.DisableFsync()
	blocks := to - from
	for blockNum := from; blockNum < to; blockNum++ {
		body, encodeErr := rlp.EncodeToBytes(bodyForHeight(blockNum))
		require.NoError(t, encodeErr)
		require.NoError(t, c.AddWord(body))
	}
	require.NoError(t, c.Compress())

	d, err := seg.NewDecompressor(segPath)
	require.NoError(t, err)
	defer d.Close()
	idx, err := recsplit.NewRecSplit(recsplit.RecSplitArgs{
		KeyCount:   int(blocks),
		BucketSize: 10,
		TmpDir:     dir,
		IndexFile:  filepath.Join(dir, snaptype.IdxFileName(ver, from, to, snaptype2.Indexes.BodyHash.Name)),
		LeafSize:   8,
		Enums:      true,
		BaseDataID: from,
	}, logger)
	require.NoError(t, err)
	defer idx.Close()
	idx.DisableFsync()
	num := make([]byte, binary.MaxVarintLen64)
	for i, g, pos := uint64(0), d.MakeGetter(), uint64(0); g.HasNext(); i++ {
		require.NoError(t, idx.AddKey(num[:binary.PutUvarint(num, i)], pos))
		pos, _ = g.Skip()
	}
	require.NoError(t, idx.Build(t.Context()))
}

// createTestHeaderSegment writes a headers file holding one header per block of [from, to), stored as
// the block files store them: hash prefix byte, header encoding.
func createTestHeaderSegment(t testing.TB, from, to uint64, dir string, ver snaptype.Version, logger log.Logger) {
	t.Helper()
	createTestHeaderSegmentWithHeader(t, from, to, dir, ver, func(blockNum uint64) *types.Header {
		return &types.Header{Number: *uint256.NewInt(blockNum), Extra: []byte("header")}
	}, logger)
}

func createTestHeaderSegmentWithHeader(t testing.TB, from, to uint64, dir string, ver snaptype.Version, headerForHeight func(uint64) *types.Header, logger log.Logger) {
	t.Helper()
	segPath := filepath.Join(dir, snaptype.SegmentFileName(ver, from, to, snaptype2.Enums.Headers))
	c, err := seg.NewCompressor(t.Context(), "test", segPath, dir, seg.DefaultCfg, log.LvlDebug, logger)
	require.NoError(t, err)
	defer c.Close()
	c.DisableFsync()
	var hashes []common.Hash
	for blockNum := from; blockNum < to; blockNum++ {
		h := headerForHeight(blockNum)
		enc, encodeErr := rlp.EncodeToBytes(h)
		require.NoError(t, encodeErr)
		hashes = append(hashes, h.Hash())
		require.NoError(t, c.AddWord(append([]byte{h.Hash()[0]}, enc...)))
	}
	require.NoError(t, c.Compress())

	d, err := seg.NewDecompressor(segPath)
	require.NoError(t, err)
	defer d.Close()
	idx, err := recsplit.NewRecSplit(recsplit.RecSplitArgs{
		KeyCount:   len(hashes),
		BucketSize: 10,
		TmpDir:     dir,
		IndexFile:  filepath.Join(dir, snaptype.IdxFileName(ver, from, to, snaptype2.Indexes.HeaderHash.Name)),
		LeafSize:   8,
		Enums:      true,
		BaseDataID: from,
	}, logger)
	require.NoError(t, err)
	defer idx.Close()
	idx.DisableFsync()
	for i, g, pos := 0, d.MakeGetter(), uint64(0); g.HasNext(); i++ {
		require.NoError(t, idx.AddKey(hashes[i][:], pos))
		pos, _ = g.Skip()
	}
	require.NoError(t, idx.Build(t.Context()))
}

// A transaction larger than the pooled buffer must not cost an allocation of its
// size on every call: the grown buffer goes back to the pool.
func TestTxnHashByIdxInBlockReusesGrownBuffer(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	db := temporaltest.NewTestDB(t, dirs)
	logger := log.New()
	ver := version.V1_0

	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	signer := types.LatestSignerForChainID(nil)
	sign := func(nonce uint64, data []byte) types.Transaction {
		txn, signErr := types.SignTx(types.NewTransaction(nonce, common.Address{1}, uint256.NewInt(1), 1_000_000, uint256.NewInt(1), data), *signer, key)
		require.NoError(t, signErr)
		return txn
	}
	small, large := sign(0, nil), sign(1, make([]byte, 64*1024))
	createTestSegmentFile(t, 1, 1000, snaptype2.Enums.Headers, dirs.Snap, ver, logger)
	createTestSegmentFile(t, 1, 1000, snaptype2.Enums.Bodies, dirs.Snap, ver, logger)
	createTestTxnSegment(t, 1, 1000, dirs.Snap, ver, 0, []types.Transaction{small, large}, logger)

	snapshots := db.(HasBlockFiles).DebugBlockFiles()
	require.NoError(t, snapshots.OpenFolder())
	blockReader := NewBlockReader(snapshots)
	tx, err := db.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()

	allocs := func(txNum uint64, want common.Hash) float64 {
		hash, ok, err := blockReader.TxnHashByIdxInBlock(t.Context(), tx, 5, txNum, 0)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, want, hash)
		return testing.AllocsPerRun(100, func() {
			_, _, _ = blockReader.TxnHashByIdxInBlock(t.Context(), tx, 5, txNum, 0)
		})
	}
	smallAllocs, largeAllocs := allocs(0, small.Hash()), allocs(1, large.Hash())
	if !race.Enabled { // the race detector drops sync.Pool puts at random
		require.Equal(t, smallAllocs, largeAllocs)
	}
}

// Snapshot lookups hash ordinary transactions without decoding fields such as
// authorization lists. Frame transactions require decoding to compute their ID.
func TestTxnLookupInFilesDoesNotDecodeTheTxn(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	db := temporaltest.NewTestDB(t, dirs)
	logger := log.New()
	ver := version.V1_0

	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	signer := types.LatestSignerForChainID(uint256.NewInt(1))
	to := common.Address{1}
	sign := func(txn types.Transaction) types.Transaction {
		signed, signErr := types.SignTx(txn, *signer, key)
		require.NoError(t, signErr)
		return signed
	}
	legacy := sign(types.NewTransaction(0, to, uint256.NewInt(1), 1_000_000, uint256.NewInt(1), nil))
	setCode := sign(&types.SetCodeTransaction{
		DynamicFeeTransaction: types.DynamicFeeTransaction{
			CommonTx: types.CommonTx{Nonce: 1, To: &to, GasLimit: 1_000_000},
			ChainID:  *uint256.NewInt(1),
			TipCap:   *uint256.NewInt(1),
			FeeCap:   *uint256.NewInt(2),
		},
		Authorizations: make([]types.Authorization, 8),
	})
	createTestSegmentFile(t, 1, 1000, snaptype2.Enums.Headers, dirs.Snap, ver, logger)
	createTestBodySegment(t, 1, 1000, dirs.Snap, ver, 0, map[uint64]uint32{1: 2}, logger)
	createTestTxnSegment(t, 1, 1000, dirs.Snap, ver, 0, []types.Transaction{legacy, setCode}, logger)

	snapshots := db.(HasBlockFiles).DebugBlockFiles()
	require.NoError(t, snapshots.OpenFolder())
	blockReader := NewBlockReader(snapshots)
	tx, err := db.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()

	allocs := func(txn types.Transaction, wantTxNum uint64) float64 {
		_, txNum, ok, err := blockReader.TxnLookup(t.Context(), tx, txn.Hash())
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, wantTxNum, txNum)
		return testing.AllocsPerRun(100, func() {
			_, _, _, _ = blockReader.TxnLookup(t.Context(), tx, txn.Hash())
		})
	}
	require.Equal(t, allocs(legacy, 0), allocs(setCode, 1))
}

// The visible bodies files need not have the transactions files' ranges: a lookup finds the bodies file
// by txNum.
func TestTxnLookupInFilesWithOtherBodiesRanges(t *testing.T) {
	txns := signTxns(t, 2)
	first, second := txns[0], txns[1] // txNum 0 in block 1000, txNum 1 in block 2000
	ver := version.V1_0

	for _, tc := range []struct {
		name string
		make func(dir string, logger log.Logger)
	}{
		{"bodies file covers two transactions files", func(dir string, logger log.Logger) {
			for _, r := range [][2]uint64{{1000, 2000}, {2000, 3000}} {
				createTestSegmentFile(t, r[0], r[1], snaptype2.Enums.Headers, dir, ver, logger)
			}
			createTestTxnSegment(t, 1000, 2000, dir, ver, 0, []types.Transaction{first}, logger)
			createTestTxnSegment(t, 2000, 3000, dir, ver, 1, []types.Transaction{second}, logger)
			createTestBodySegment(t, 1000, 3000, dir, ver, 0, map[uint64]uint32{1000: 1, 2000: 1}, logger)
		}},
		{"transactions file covers two bodies files", func(dir string, logger log.Logger) {
			createTestSegmentFile(t, 1000, 3000, snaptype2.Enums.Headers, dir, ver, logger)
			createTestTxnSegment(t, 1000, 3000, dir, ver, 0, []types.Transaction{first, second}, logger)
			createTestBodySegment(t, 1000, 2000, dir, ver, 0, map[uint64]uint32{1000: 1}, logger)
			createTestBodySegment(t, 2000, 3000, dir, ver, 1, map[uint64]uint32{2000: 1}, logger)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			db := temporaltest.NewTestDB(t, dirs)
			tc.make(dirs.Snap, log.New())
			snapshots := db.(HasBlockFiles).DebugBlockFiles()
			require.NoError(t, snapshots.OpenFolder())
			blockReader := NewBlockReader(snapshots)
			tx, err := db.BeginTemporalRo(t.Context())
			require.NoError(t, err)
			defer tx.Rollback()

			for txNum, txn := range []types.Transaction{first, second} {
				blockNum, gotTxNum, ok, err := blockReader.TxnLookup(t.Context(), tx, txn.Hash())
				require.NoError(t, err)
				require.True(t, ok)
				require.Equal(t, uint64(txNum), gotTxNum)
				require.Equal(t, uint64(1000*(txNum+1)), blockNum)
			}
		})
	}
}

// Alignment can leave a transactions file visible with no visible bodies file for its blocks: the
// files then do not have the txn's block, as for any other read of those blocks.
func TestTxnLookupInFilesWithoutVisibleBodies(t *testing.T) {
	txn := signTxns(t, 1)[0]
	ver := version.V1_0
	dirs := datadir.New(t.TempDir())
	db := temporaltest.NewTestDB(t, dirs)
	logger := log.New()
	createTestSegmentFile(t, 1000, 2000, snaptype2.Enums.Headers, dirs.Snap, ver, logger)
	createTestTxnSegment(t, 1000, 2000, dirs.Snap, ver, 0, []types.Transaction{txn}, logger)
	createTestBodySegment(t, 1000, 3000, dirs.Snap, ver, 0, map[uint64]uint32{1000: 1}, logger)
	snapshots := db.(HasBlockFiles).DebugBlockFiles()
	require.NoError(t, snapshots.OpenFolder())
	blockReader := NewBlockReader(snapshots)
	tx, err := db.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	require.NotEmpty(t, blockReader.view(tx).Segments(snaptype2.Transactions))
	require.Empty(t, blockReader.view(tx).Bodies())

	_, _, ok, err := blockReader.TxnLookup(t.Context(), tx, txn.Hash())
	require.NoError(t, err)
	require.False(t, ok)
}

// Concurrent lookups share the reader's txNum cache; the txns sit at the cache's interval edges
// in a range whose length is not a multiple of the cadence.
func TestTxnLookupInFilesConcurrentAtCacheEdges(t *testing.T) {
	blocks := []uint64{1, 2, 21, 980, 981, 998, 999} // range [1,1000): 999 blocks, last is 999
	txns := signTxns(t, len(blocks))
	counts := map[uint64]uint32{}
	for _, b := range blocks {
		counts[b] = 1
	}
	ver := version.V1_0
	dirs := datadir.New(t.TempDir())
	db := temporaltest.NewTestDB(t, dirs)
	logger := log.New()
	createTestSegmentFile(t, 1, 1000, snaptype2.Enums.Headers, dirs.Snap, ver, logger)
	createTestBodySegment(t, 1, 1000, dirs.Snap, ver, 0, counts, logger)
	createTestTxnSegment(t, 1, 1000, dirs.Snap, ver, 0, txns, logger)
	snapshots := db.(HasBlockFiles).DebugBlockFiles()
	require.NoError(t, snapshots.OpenFolder())
	blockReader := NewBlockReader(snapshots)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			tx, err := db.BeginTemporalRo(t.Context())
			if !assert.NoError(t, err) {
				return
			}
			defer tx.Rollback()
			for range 20 {
				for i, txn := range txns {
					blockNum, txNum, ok, err := blockReader.TxnLookup(t.Context(), tx, txn.Hash())
					if !assert.NoError(t, err) || !assert.True(t, ok) {
						return
					}
					assert.Equal(t, uint64(i), txNum)
					assert.Equal(t, blocks[i], blockNum, "txn %d", i)
				}
			}
		})
	}
	wg.Wait()
}

// The visible bodies files can start after the transactions files: a txn before the first body is
// not in the files, not in the first body's block.
func TestTxnLookupInFilesBeforeFirstBody(t *testing.T) {
	txns := signTxns(t, 2)
	first, second := txns[0], txns[1] // txNum 0 in block 1000, txNum 1 in block 2000
	ver := version.V1_0
	dirs := datadir.New(t.TempDir())
	db := temporaltest.NewTestDB(t, dirs)
	logger := log.New()
	createTestSegmentFile(t, 1000, 3000, snaptype2.Enums.Headers, dirs.Snap, ver, logger)
	createTestTxnSegment(t, 1000, 3000, dirs.Snap, ver, 0, []types.Transaction{first, second}, logger)
	createTestBodySegment(t, 2000, 3000, dirs.Snap, ver, 1, map[uint64]uint32{2000: 1}, logger)
	snapshots := db.(HasBlockFiles).DebugBlockFiles()
	require.NoError(t, snapshots.OpenFolder())
	blockReader := NewBlockReader(snapshots)
	tx, err := db.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	require.Len(t, blockReader.view(tx).Segments(snaptype2.Transactions), 1)
	require.Len(t, blockReader.view(tx).Bodies(), 1)

	_, _, ok, err := blockReader.TxnLookup(t.Context(), tx, first.Hash())
	require.NoError(t, err)
	require.False(t, ok)

	blockNum, txNum, ok, err := blockReader.TxnLookup(t.Context(), tx, second.Hash())
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, uint64(2000), blockNum)
	require.Equal(t, uint64(1), txNum)
}

// signTxns signs n legacy transactions with nonces 0..n-1.
func signTxns(t *testing.T, n int) []types.Transaction {
	t.Helper()
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	signer := types.LatestSignerForChainID(nil)
	txns := make([]types.Transaction, n)
	for i := range txns {
		txns[i], err = types.SignTx(types.NewTransaction(uint64(i), common.Address{1}, uint256.NewInt(1), 1_000_000, uint256.NewInt(1), nil), *signer, key)
		require.NoError(t, err)
	}
	return txns
}

func frameTxnWithProof() *types.FrameTransaction {
	claimKey, claimMsg := common.Hash{1}, common.Hash{}
	claim := types.NewFrameClaim(common.Address{1}, claimKey[:], claimMsg[:])
	return &types.FrameTransaction{Frames: []types.Frame{claim.ProofFrame([]byte{1, 2}, 5_000)}}
}

// IDs cached during a snapshot read must match those computed by the transactions themselves.
func TestTxsFromSnapshotWithTxnHashes(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	db := temporaltest.NewTestDB(t, dirs)
	logger := log.New()
	ver := version.V1_0

	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	signer := types.LatestSignerForChainID(uint256.NewInt(1))
	to := common.Address{1}
	dynFee := func(nonce uint64) types.DynamicFeeTransaction {
		return types.DynamicFeeTransaction{
			CommonTx: types.CommonTx{Nonce: nonce, To: &to, GasLimit: 1_000_000, Data: make([]byte, 200*nonce)},
			ChainID:  *uint256.NewInt(1),
			TipCap:   *uint256.NewInt(1),
			FeeCap:   *uint256.NewInt(2),
		}
	}
	var txns []types.Transaction
	for _, txn := range []types.Transaction{
		types.NewTransaction(0, to, uint256.NewInt(1), 1_000_000, uint256.NewInt(1), nil),
		&types.AccessListTx{
			LegacyTx: types.LegacyTx{CommonTx: types.CommonTx{Nonce: 1, To: &to, GasLimit: 1_000_000}, GasPrice: *uint256.NewInt(1)}, ChainID: *uint256.NewInt(1),
			AccessList: types.AccessList{{Address: to, StorageKeys: []common.Hash{{0x01}}}},
		},
		func() types.Transaction { txn := dynFee(2); return &txn }(),
		&types.BlobTx{DynamicFeeTransaction: dynFee(3), MaxFeePerBlobGas: *uint256.NewInt(3), BlobVersionedHashes: []common.Hash{{0x01}}},
		&types.SetCodeTransaction{DynamicFeeTransaction: dynFee(4), Authorizations: []types.Authorization{{ChainID: *uint256.NewInt(1), Address: to, Nonce: 2}}},
	} {
		signed, signErr := types.SignTx(txn, *signer, key)
		require.NoError(t, signErr)
		txns = append(txns, signed)
	}
	txns = append(txns, frameTxnWithProof())
	createTestSegmentFile(t, 1, 1000, snaptype2.Enums.Headers, dirs.Snap, ver, logger)
	createTestSegmentFile(t, 1, 1000, snaptype2.Enums.Bodies, dirs.Snap, ver, logger)
	createTestTxnSegment(t, 1, 1000, dirs.Snap, ver, 0, txns, logger)

	snapshots := db.(HasBlockFiles).DebugBlockFiles()
	require.NoError(t, snapshots.OpenFolder())
	blockReader := NewBlockReader(snapshots)
	tx, err := db.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	txnSeg, ok := blockReader.viewSingleFile(tx, snaptype2.Transactions, 5)
	require.True(t, ok)

	read, _, err := blockReader.txsFromSnapshot(0, uint32(len(txns)), txnSeg, nil, true)
	require.NoError(t, err)
	require.Len(t, read, len(txns))
	for i, txn := range read {
		require.Equal(t, txns[i].Hash(), txn.Hash(), "txn %d", i)
	}
}

// A block read from the files without decoding its txns has the txn hashes, size, uncles and
// withdrawals of the block BlockWithSenders reads, and a side block at a frozen height is read from the db, like BlockWithSenders reads them.
func TestBlockTxnHashesFromFiles(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	db := temporaltest.NewTestDB(t, dirs)
	logger := log.New()
	ver := version.V1_0

	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	dynFee, err := types.SignTx(&types.DynamicFeeTransaction{
		CommonTx: types.CommonTx{Nonce: 1, To: &common.Address{1}, GasLimit: 1_000_000, Data: make([]byte, 300)},
		ChainID:  *uint256.NewInt(1),
		TipCap:   *uint256.NewInt(1),
		FeeCap:   *uint256.NewInt(2),
	}, *types.LatestSignerForChainID(uint256.NewInt(1)), key)
	require.NoError(t, err)
	txns := signTxns(t, 7) // per block: system txn, txns, system txn
	txns[2] = dynFee
	txns[5] = frameTxnWithProof()
	withdrawalsHash := common.Hash{0x0e}
	createTestHeaderSegmentWithHeader(t, 1, 1000, dirs.Snap, ver, func(blockNum uint64) *types.Header {
		h := &types.Header{Number: *uint256.NewInt(blockNum), Extra: []byte("header")}
		if blockNum == 5 {
			h.WithdrawalsHash = &withdrawalsHash
		}
		return h
	}, logger)
	createTestBodySegmentWithBody(t, 1, 1000, dirs.Snap, ver, func(blockNum uint64) *types.BodyForStorage {
		switch blockNum {
		case 5:
			return &types.BodyForStorage{
				BaseUnsafeTxNum: 0,
				TxCount:         4,
				Uncles:          []*types.Header{{Number: *uint256.NewInt(4), Extra: []byte("uncle")}},
				Withdrawals:     []*types.Withdrawal{{Index: 1, Validator: 2, Address: common.Address{3}, Amount: 4}},
			}
		case 6:
			return &types.BodyForStorage{BaseUnsafeTxNum: 4, TxCount: 3, Withdrawals: []*types.Withdrawal{}} // an empty list, but no withdrawals hash in the header
		}
		return &types.BodyForStorage{BaseUnsafeTxNum: 7}
	}, logger)
	createTestTxnSegment(t, 1, 1000, dirs.Snap, ver, 0, txns, logger)

	side := &types.Header{Number: *uint256.NewInt(5), Extra: []byte("side")}
	rwTx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer rwTx.Rollback()
	require.NoError(t, rawdb.WriteHeader(rwTx, side))
	require.NoError(t, rawdb.WriteBody(rwTx, side.Hash(), 5, &types.Body{Transactions: signTxns(t, 1)}))
	require.NoError(t, rwTx.Commit())

	snapshots := db.(HasBlockFiles).DebugBlockFiles()
	require.NoError(t, snapshots.OpenFolder())
	blockReader := NewBlockReader(snapshots)
	tx, err := db.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()

	frozen5, err := blockReader.HeaderByNumber(t.Context(), tx, 5)
	require.NoError(t, err)
	for _, read := range []struct {
		name string
		hash common.Hash
		num  uint64
	}{
		{"no hash", common.Hash{}, 5},
		{"frozen hash", frozen5.Hash(), 5},
		{"empty withdrawals without a withdrawals hash", common.Hash{}, 6},
		{"side block", side.Hash(), 5},
	} {
		t.Run(read.name, func(t *testing.T) {
			want, _, err := blockReader.BlockWithSenders(t.Context(), tx, read.hash, read.num)
			require.NoError(t, err)
			require.NotNil(t, want)
			require.NotEmpty(t, want.Transactions())
			if read.hash != (common.Hash{}) {
				require.Equal(t, read.hash, want.Hash())
			}

			got, txnHashes, size, err := blockReader.BlockTxnHashes(t.Context(), tx, read.hash, read.num)
			require.NoError(t, err)
			require.NotNil(t, got)
			require.Equal(t, want.Hash(), got.Hash())
			require.Empty(t, got.Transactions())
			wantHashes := make([]common.Hash, len(want.Transactions()))
			for i, txn := range want.Transactions() {
				wantHashes[i] = txn.Hash()
			}
			require.Equal(t, wantHashes, txnHashes)
			require.Equal(t, uint64(want.Size()), size)
			require.Equal(t, len(want.Uncles()), len(got.Uncles()))
			for i, uncle := range want.Uncles() {
				require.Equal(t, uncle.Hash(), got.Uncles()[i].Hash())
			}
			require.Equal(t, want.Withdrawals(), got.Withdrawals())
		})
	}
}

// A block read from the db without decoding its txns has the hashes and size of the full block,
// and its header, uncles and withdrawals. A stored txn that is not framed as a txn is an error,
// not the hash of the damaged bytes.
func TestBlockTxnHashesFromDB(t *testing.T) {
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	blockReader := NewBlockReader(db.(HasBlockFiles).DebugBlockFiles())

	to := common.HexToAddress("0x1234")
	txs := []types.Transaction{
		types.NewTransaction(0, to, uint256.NewInt(100), 21000, uint256.NewInt(1000000000), []byte("legacy")),
		frameTxnWithProof(),
		&types.DynamicFeeTransaction{
			CommonTx: types.CommonTx{Nonce: 1, To: &to, GasLimit: 21000, Data: []byte("dynamic fee")},
			ChainID:  *uint256.NewInt(1),
			TipCap:   *uint256.NewInt(1),
			FeeCap:   *uint256.NewInt(2),
		},
	}
	uncles := []*types.Header{{Number: *uint256.NewInt(1), Extra: []byte("uncle")}}
	withdrawals := []*types.Withdrawal{{Index: 1, Validator: 2, Address: to, Amount: 3}}
	block := types.NewBlock(&types.Header{Number: *uint256.NewInt(1), Extra: []byte("txn hashes")}, txs, uncles, nil, withdrawals, nil)
	damaged := &types.Header{Number: *uint256.NewInt(2), Extra: []byte("damaged")}

	rwTx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer rwTx.Rollback()
	require.NoError(t, rawdb.WriteBlock(rwTx, block))
	require.NoError(t, rawdb.WriteHeader(rwTx, damaged))
	_, err = rawdb.WriteRawBody(rwTx, damaged.Hash(), 2, &types.RawBody{Transactions: [][]byte{{0xc3, 0x01, 0x02}}})
	require.NoError(t, err)
	require.NoError(t, rwTx.Commit())

	tx, err := db.BeginRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()

	read, txnHashes, size, err := blockReader.BlockTxnHashes(t.Context(), tx, block.Hash(), block.NumberU64())
	require.NoError(t, err)
	require.NotNil(t, read)
	require.Equal(t, block.Hash(), read.Hash())
	require.Empty(t, read.Transactions())
	require.Equal(t, []common.Hash{txs[0].Hash(), txs[1].Hash(), txs[2].Hash()}, txnHashes)
	require.Equal(t, uint64(block.Size()), size)
	require.Equal(t, block.Uncles()[0].Hash(), read.Uncles()[0].Hash())
	require.Equal(t, block.Withdrawals(), read.Withdrawals())

	missing, _, _, err := blockReader.BlockTxnHashes(t.Context(), tx, common.Hash{1}, 1)
	require.NoError(t, err)
	require.Nil(t, missing)

	_, _, _, err = blockReader.BlockTxnHashes(t.Context(), tx, damaged.Hash(), 2)
	require.Error(t, err)
}
