// Copyright 2024 The Erigon Authors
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

package freezeblocks_test

import (
	"bytes"
	"context"
	"errors"
	"math/big"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/math"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/kv/prune"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/snaptype"
	snaptype2 "github.com/erigontech/erigon/db/snaptype2"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/chain/networkname"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/ethconfig"
)

func nonceRange(from, to int) []uint64 {
	a := make([]uint64, to-from+1)
	for i := range a {
		a[i] = uint64(from + i)
	}
	return a
}

func baseIdRange(base, indexer, len int) []uint64 {
	a := make([]uint64, len)
	index := 0

	for i := range a {
		a[i] = uint64(base + index)
		index += indexer
	}
	return a
}

func TestDump(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}
	type test struct {
		chainConfig *chain.Config
		chainSize   int
	}

	tests := []test{
		{
			chainSize:   5,
			chainConfig: chain.AllProtocolChanges,
		},
		{
			chainSize:   50,
			chainConfig: chain.AllProtocolChanges,
		},
	}

	for _, test := range tests {
		m := createDumpTestKV(t, test.chainConfig, test.chainSize, 1)
		t.Run("txs", func(t *testing.T) {
			require := require.New(t)

			var systemTxs int
			var nonceList []uint64

			_, err := freezeblocks.DumpTxs(m.Ctx, m.DB, m.ChainConfig, 0, uint64(2*test.chainSize), nil, func(v []byte) error {
				if v == nil {
					systemTxs++
				} else {
					txn, err := types.DecodeTransaction(v[1+20:])
					if err != nil {
						return err
					}
					nonceList = append(nonceList, txn.GetNonce())
				}
				return nil
			}, 1, log.LvlInfo, log.New())
			require.NoError(err)
			require.Equal(2*(test.chainSize+1), systemTxs)
			require.Equal(nonceRange(0, test.chainSize-1), nonceList)
			//require.Equal(2*(test.chainSize+1)+test.chainSize, cnt)
		})
		t.Run("txs_not_from_zero", func(t *testing.T) {
			require := require.New(t)

			var systemTxs int
			var nonceList []uint64
			_, err := freezeblocks.DumpTxs(m.Ctx, m.DB, m.ChainConfig, 2, uint64(test.chainSize), nil, func(v []byte) error {
				if v == nil {
					systemTxs++
				} else {
					txn, err := types.DecodeTransaction(v[1+20:])
					if err != nil {
						return err
					}
					nonceList = append(nonceList, txn.GetNonce())
				}
				return nil
			}, 1, log.LvlInfo, log.New())
			require.NoError(err)
			require.Equal(2*(test.chainSize-2), systemTxs)
			require.Equal(nonceRange(1, test.chainSize-2), nonceList)
			//require.Equal(3*test.chainSize-6, cnt)
		})
		t.Run("headers", func(t *testing.T) {
			require := require.New(t)
			var nonceList []uint64
			_, err := freezeblocks.DumpHeadersRaw(m.Ctx, m.DB, nil, 0, uint64(2*test.chainSize), nil, func(v []byte) error {
				h := types.Header{}
				if err := rlp.DecodeBytes(v[1:], &h); err != nil {
					return err
				}
				nonceList = append(nonceList, h.Number.Uint64())
				return nil
			}, 1, log.LvlInfo, log.New(), true, nil)
			require.NoError(err)
			require.Equal(nonceRange(0, test.chainSize), nonceList)
		})
		t.Run("headers_not_from_zero", func(t *testing.T) {
			require := require.New(t)
			var nonceList []uint64
			_, err := freezeblocks.DumpHeadersRaw(m.Ctx, m.DB, nil, 2, uint64(test.chainSize), nil, func(v []byte) error {
				h := types.Header{}
				if err := rlp.DecodeBytes(v[1:], &h); err != nil {
					return err
				}
				nonceList = append(nonceList, h.Number.Uint64())
				return nil
			}, 1, log.LvlInfo, log.New(), true, nil)
			require.NoError(err)
			require.Equal(nonceRange(2, test.chainSize-1), nonceList)
		})
		t.Run("body", func(t *testing.T) {
			require := require.New(t)
			i := 0
			txsAmount := uint64(0)
			var baseIdList []uint64
			firstTxNum := uint64(0)
			_, err := freezeblocks.DumpBodies(m.Ctx, m.DB, m.ChainConfig, 0, uint64(test.chainSize-3),
				func(context.Context) uint64 { return firstTxNum },
				func(v []byte) error {
					i++
					body := &types.BodyForStorage{}
					require.NoError(rlp.DecodeBytes(v, body))
					txsAmount += uint64(body.TxCount)
					baseIdList = append(baseIdList, body.BaseUnsafeTxNum.U64())
					return nil
				}, 1, log.LvlInfo, log.New())
			require.NoError(err)
			require.Equal(test.chainSize-3, i)
			require.Equal(3*(test.chainSize-3)-1, int(txsAmount))
			require.Equal(append([]uint64{0}, baseIdRange(2, 3, test.chainSize-4)...), baseIdList)

			firstTxNum += txsAmount
			i = 0
			baseIdList = baseIdList[:0]
			_, err = freezeblocks.DumpBodies(m.Ctx, m.DB, m.ChainConfig, 2, uint64(2*test.chainSize), func(context.Context) uint64 { return firstTxNum }, func(v []byte) error {
				i++
				body := &types.BodyForStorage{}
				require.NoError(rlp.DecodeBytes(v, body))
				txsAmount += uint64(body.TxCount)
				baseIdList = append(baseIdList, body.BaseUnsafeTxNum.U64())
				return nil
			}, 1, log.LvlInfo, log.New())
			require.NoError(err)
			require.Equal(test.chainSize-1, i)
			require.Equal(firstTxNum+uint64(3*(test.chainSize-1)), txsAmount)
			require.Equal(baseIdRange(int(firstTxNum), 3, test.chainSize-1), baseIdList)
		})
		t.Run("body_not_from_zero", func(t *testing.T) {
			require := require.New(t)
			i := 0
			var baseIdList []uint64
			firstTxNum := uint64(1000)
			lastTxNum, err := freezeblocks.DumpBodies(m.Ctx, m.DB, m.ChainConfig, 2, uint64(test.chainSize), func(context.Context) uint64 { return firstTxNum }, func(v []byte) error {
				i++
				body := &types.BodyForStorage{}
				require.NoError(rlp.DecodeBytes(v, body))
				baseIdList = append(baseIdList, body.BaseUnsafeTxNum.U64())
				return nil
			}, 1, log.LvlInfo, log.New())
			require.NoError(err)
			require.Equal(test.chainSize-2, i)
			require.Equal(baseIdRange(int(firstTxNum), 3, test.chainSize-2), baseIdList)
			require.Equal(lastTxNum, baseIdList[len(baseIdList)-1]+3)
			require.Equal(lastTxNum, firstTxNum+uint64(i*3))
		})
		t.Run("blocks", func(t *testing.T) {
			if test.chainSize < 1000 || test.chainSize%1000 != 0 {
				t.Skip("Block dump requires chain size to be a multiple of 1000")
			}

			require := require.New(t)

			logger := log.New()

			tmpDir, snapDir := m.Dirs.Tmp, m.Dirs.Snap
			snConfig, _ := snapcfg.KnownCfg(networkname.Mainnet)
			snConfig.ExpectBlocks = math.MaxUint64

			_, err := freezeblocks.DumpBlocks(m.Ctx, 0, uint64(test.chainSize), m.ChainConfig, tmpDir, snapDir, m.DB, 1, log.LvlInfo, logger, m.BlockReader, snConfig, nil)
			require.NoError(err)
		})
	}
}

// TestDumpBlocks_RangeAheadOfHead pins the head-bound guard: dumping
// a range whose blockTo exceeds bodies stage progress returns
// ErrRangeAheadOfHead instead of building a partial .seg triple.
// Retire treats this error as retriable — the range is picked up on
// the next cycle once forward exec catches up. Post-deep-unwind,
// forward re-exec may still be catching up when retire fires for a
// range straddling the unwind target.
func TestDumpBlocks_RangeAheadOfHead(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}
	m := createDumpTestKV(t, chain.AllProtocolChanges, 1000, 1)
	snConfig, _ := snapcfg.KnownCfg(networkname.Mainnet)
	snConfig.ExpectBlocks = math.MaxUint64

	// Request past the actual chain size — bodies stage sits at 1000.
	_, err := freezeblocks.DumpBlocks(
		m.Ctx, 0, uint64(2000),
		m.ChainConfig, m.Dirs.Tmp, m.Dirs.Snap, m.DB,
		1, log.LvlInfo, log.New(), m.BlockReader, snConfig, nil,
	)
	require.Error(t, err)
	require.ErrorIs(t, err, freezeblocks.ErrRangeAheadOfHead)

	// In-range still works — same chain, blockTo == chainSize.
	_, err = freezeblocks.DumpBlocks(
		m.Ctx, 0, uint64(1000),
		m.ChainConfig, m.Dirs.Tmp, m.Dirs.Snap, m.DB,
		1, log.LvlInfo, log.New(), m.BlockReader, snConfig, nil,
	)
	require.NoError(t, err)
}

func createDumpTestKV(t *testing.T, chainConfig *chain.Config, chainSize, txsPerBlock int) *execmoduletester.ExecModuleTester {
	var (
		key, _ = crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
		addr   = crypto.PubkeyToAddress(key.PublicKey)
		gspec  = &types.Genesis{
			Config: chainConfig,
			Alloc:  types.GenesisAlloc{addr: {Balance: (&big.Int{}).Mul(big.NewInt(math.MaxInt64), big.NewInt(int64(chainSize*txsPerBlock)))}},
		}
		signer = types.LatestSigner(gspec.Config)
	)

	m := execmoduletester.New(
		t,
		execmoduletester.WithGenesisSpec(gspec),
		execmoduletester.WithKey(key),
		execmoduletester.WithPruneMode(prune.DefaultMode),
	)

	// Generate testing blocks
	chain, err := m.GenerateChain(chainSize, func(i int, b *blockgen.BlockGen) {
		b.SetCoinbase(common.Address{1})
		for range txsPerBlock {
			tx, txErr := types.SignTx(types.NewTransaction(b.TxNonce(addr), common.HexToAddress("deadbeef"), uint256.NewInt(100), 21000, uint256.NewInt(uint64(int64(i+1)*common.GWei)), nil), *signer, key)
			if txErr != nil {
				t.Fatalf("failed to create tx: %v", txErr)
			}
			b.AddTx(tx)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	// Construct testing chain
	if err = m.InsertChain(chain); err != nil {
		t.Fatal(err)
	}

	return m
}

// A record that is not one whole transaction never becomes frozen: the dump decodes every
// transaction before it writes the segment, so the block files cannot hold a malformed one.
func TestDumpTxsRejectsMalformedStoredTxn(t *testing.T) {
	m := createDumpTestKV(t, chain.AllProtocolChanges, 3, 1)

	rwTx, err := m.DB.BeginRw(m.Ctx)
	require.NoError(t, err)
	defer rwTx.Rollback()
	hash, err := rawdb.ReadCanonicalHash(rwTx, 2)
	require.NoError(t, err)
	_, err = rawdb.WriteRawBody(rwTx, hash, 2, &types.RawBody{Transactions: [][]byte{{0xc0}}})
	require.NoError(t, err)
	require.NoError(t, rwTx.Commit())

	_, err = freezeblocks.DumpTxs(m.Ctx, m.DB, m.ChainConfig, 0, 4, nil, func([]byte) error { return nil }, 1, log.LvlInfo, log.New())
	require.ErrorContains(t, err, "rlp")
}

// A failed collect, such as a compressor cancelled during shutdown, must not leave the parsers of
// later transactions waiting for their turn forever.
func TestDumpTxsCollectsNothingAfterFailedTx(t *testing.T) {
	m := createDumpTestKV(t, chain.AllProtocolChanges, 1, 64)
	errFirst := errors.New("first collect failed")
	errLater := errors.New("later collect failed")

	var txs, afterFailure int
	_, err := freezeblocks.DumpTxs(m.Ctx, m.DB, m.ChainConfig, 0, 2, nil, func(v []byte) error {
		if v == nil {
			return nil
		}
		txs++
		if txs == 1 {
			return errFirst
		}
		afterFailure++
		return errLater
	}, 1, log.LvlInfo, log.New())
	require.ErrorIs(t, err, errFirst)
	require.Zero(t, afterFailure)
}

// A file the downloader has in flight is not missing, so retire must not produce
// it. Producing it anyway leaves whichever copy lands second beside the other's
// accessor, and an accessor's offsets mean nothing against bytes it was not
// built from: every lookup but the first reads mid-word.
func TestDumpBlocks_DefersToAFileComingByDownload(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	m := createDumpTestKV(t, chain.AllProtocolChanges, 1000, 1)
	snConfig, _ := snapcfg.KnownCfg(networkname.Mainnet)
	snConfig.ExpectBlocks = math.MaxUint64

	s := snapshotsync.NewBaseRoSnapshots(
		ethconfig.BlocksFreezing{ChainName: networkname.Mainnet},
		m.Dirs.Snap, snaptype2.BlockSnapshotTypes, snaptype2.Transactions, true, log.New())
	t.Cleanup(s.Close)
	var asked []string
	s.SetDownloadable(func(name string) bool {
		asked = append(asked, name)
		return strings.HasSuffix(name, "-headers.seg")
	})

	_, err := freezeblocks.DumpBlocks(
		m.Ctx, 0, uint64(1000),
		m.ChainConfig, m.Dirs.Tmp, m.Dirs.Snap, m.DB,
		1, log.LvlInfo, log.New(), m.BlockReader, snConfig, s,
	)
	require.ErrorIs(t, err, freezeblocks.ErrRangeOwnedByDownloader)

	var askedSeg bool
	for _, n := range asked {
		if strings.HasSuffix(n, "-headers.seg") {
			askedSeg = true
		}
	}
	require.True(t, askedSeg, "the predicate must be asked about the segment, not only the index")

	produced, globErr := filepath.Glob(filepath.Join(m.Dirs.Snap, "*-headers.seg"))
	require.NoError(t, globErr)
	require.Empty(t, produced, "nothing may be produced while a canonical copy is on its way")
}

// Bytes for a range the manifest publishes belong to the publisher. A local
// build of the same blocks holds the same records but compresses differently,
// so it can never match the published content under that name: the range has
// to be fetched, not built.
func TestDumpBlocks_DefersToAPublishedRange(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	m := createDumpTestKV(t, chain.AllProtocolChanges, 1000, 1)

	info, _, ok := snaptype.ParseFileName("", "v1.1-000000-000001-headers.seg")
	require.True(t, ok)
	snConfig := &snapcfg.Cfg{
		ExpectBlocks:      math.MaxUint64,
		PreverifiedParsed: []*snaptype.FileInfo{&info},
	}

	_, err := freezeblocks.DumpBlocks(
		m.Ctx, 0, uint64(1000),
		m.ChainConfig, m.Dirs.Tmp, m.Dirs.Snap, m.DB,
		1, log.LvlInfo, log.New(), m.BlockReader, snConfig, nil,
	)
	require.ErrorIs(t, err, freezeblocks.ErrRangePublished)

	produced, globErr := filepath.Glob(filepath.Join(m.Dirs.Snap, "*-headers.seg"))
	require.NoError(t, globErr)
	require.Empty(t, produced, "a published range is fetched, never rebuilt")
}

// Every block's transactions are read from the window its body's UnsafeTxNum
// opens. A body whose UnsafeTxNum does not advance past the previous block's
// reopens the same window, so the same transactions are written once per
// block: the segment then holds a handful of distinct transactions repeated
// thousands of times, and only the index build notices, as keys that collide
// under every salt.
func TestDumpBlocks_RejectsABodyWhoseUnsafeTxNumDoesNotAdvance(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	m := createDumpTestKV(t, chain.AllProtocolChanges, 1000, 1)
	snConfig, _ := snapcfg.KnownCfg(networkname.Mainnet)
	snConfig.ExpectBlocks = math.MaxUint64

	// Hold block 3's window open at block 2's, the way a body written with a
	// stale UnsafeTxNum does.
	require.NoError(t, m.DB.Update(m.Ctx, func(tx kv.RwTx) error {
		var prev types.BodyForStorage
		for _, bn := range []uint64{2, 3} {
			h, err := rawdb.ReadCanonicalHash(tx, bn)
			require.NoError(t, err)
			body, err := rawdb.ReadBodyForStorageByKey(tx, dbutils.BlockBodyKey(bn, h))
			require.NoError(t, err)
			require.NotNil(t, body)
			if bn == 2 {
				prev = *body
				continue
			}
			body.BaseUnsafeTxNum = prev.BaseUnsafeTxNum
			require.NoError(t, rawdb.WriteBodyForStorage(tx, h, bn, body))
		}
		return nil
	}))

	_, err := freezeblocks.DumpBlocks(
		m.Ctx, 0, uint64(1000),
		m.ChainConfig, m.Dirs.Tmp, m.Dirs.Snap, m.DB,
		1, log.LvlInfo, log.New(), m.BlockReader, snConfig, nil,
	)
	require.ErrorIs(t, err, freezeblocks.ErrBodyUnsafeTxNumNotAdvancing)
}

// A preverified entry can parse into a FileInfo whose Type is nil, for a type
// this build does not recognise. The published-range guard must skip it rather
// than read through it. Preverified is loaded at run time, so KnownCfg carries
// no entries under test and this path is only reached with a hand-built Cfg -
// which is exactly why it escaped into a soak.
func TestDumpBlocks_PublishedGuardSkipsAnEntryWithNoType(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	m := createDumpTestKV(t, chain.AllProtocolChanges, 1000, 1)

	headers, _, ok := snaptype.ParseFileName("", "v1.1-000000-000001-headers.seg")
	require.True(t, ok)
	typeless := snaptype.FileInfo{From: 0, To: 1000, Type: nil}

	snConfig := &snapcfg.Cfg{
		ExpectBlocks:      math.MaxUint64,
		PreverifiedParsed: []*snaptype.FileInfo{&typeless, &headers},
	}

	_, err := freezeblocks.DumpBlocks(
		m.Ctx, 0, uint64(1000),
		m.ChainConfig, m.Dirs.Tmp, m.Dirs.Snap, m.DB,
		1, log.LvlInfo, log.New(), m.BlockReader, snConfig, nil,
	)
	require.ErrorIs(t, err, freezeblocks.ErrRangePublished)
}

const dumpFixtureBlock = 7

func storedDumpBlock(t *testing.T, records ...[]byte) kv.RwDB {
	t.Helper()
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	hash := common.Hash{dumpFixtureBlock}
	tx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	require.NoError(t, rawdb.WriteCanonicalHash(tx, hash, dumpFixtureBlock))
	_, err = rawdb.WriteRawBody(tx, hash, dumpFixtureBlock, &types.RawBody{Transactions: records})
	require.NoError(t, err)
	senders := make([]common.Address, len(records))
	for i := range senders {
		senders[i] = common.Address{0x51, byte(i + 1)}
	}
	require.NoError(t, rawdb.WriteSenders(tx, hash, dumpFixtureBlock, senders))
	require.NoError(t, tx.Commit())
	return db
}

func storeDumpBodyWithTxCount(t *testing.T, db kv.RwDB, blockNum uint64, txCount uint32) {
	t.Helper()
	hash := common.Hash{byte(blockNum)}
	tx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	require.NoError(t, rawdb.WriteCanonicalHash(tx, hash, blockNum))
	require.NoError(t, rawdb.WriteBodyForStorage(tx, hash, blockNum, &types.BodyForStorage{TxCount: txCount}))
	require.NoError(t, tx.Commit())
}

func TestDumpTxsRejectsTxCountOne(t *testing.T) {
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	storeDumpBodyWithTxCount(t, db, dumpFixtureBlock, 1)
	var calls int
	_, err := freezeblocks.DumpTxs(t.Context(), db, chain.AllProtocolChanges, 0, dumpFixtureBlock+1, nil, func([]byte) error {
		calls++
		return nil
	}, 1, log.LvlError, log.New())
	require.ErrorContains(t, err, "block 7: invalid transaction count 1")
	require.Zero(t, calls)
}

func TestDumpTxsSkipsZeroCountBody(t *testing.T) {
	records := signedDumpRecords(t, 2)
	db := storedDumpBlock(t, records...)
	storeDumpBodyWithTxCount(t, db, 3, 0)
	var got [][]byte
	_, err := freezeblocks.DumpTxs(t.Context(), db, chain.AllProtocolChanges, 0, dumpFixtureBlock+1, nil, func(v []byte) error {
		got = append(got, bytes.Clone(v))
		return nil
	}, 1, log.LvlError, log.New())
	require.NoError(t, err)
	require.Len(t, got, 4)
	require.Nil(t, got[0])
	require.Equal(t, records[0], got[1][1+20:])
	require.Equal(t, records[1], got[2][1+20:])
	require.Nil(t, got[3])
}

func signedDumpRecords(t *testing.T, n int) [][]byte {
	t.Helper()
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	signer := types.LatestSigner(chain.AllProtocolChanges)
	to := common.Address{2}
	records := make([][]byte, n)
	for i := range records {
		txn, signErr := types.SignTx(types.NewTransaction(uint64(i), to, uint256.NewInt(1), 21_000, uint256.NewInt(common.GWei), nil), *signer, key)
		require.NoError(t, signErr)
		var buf bytes.Buffer
		require.NoError(t, txn.MarshalBinary(&buf))
		records[i] = buf.Bytes()
	}
	return records
}

type forAmountObserverDB struct {
	kv.RoDB
	onRow func(row int) error
}

func (d forAmountObserverDB) View(ctx context.Context, f func(tx kv.Tx) error) error {
	return d.RoDB.View(ctx, func(tx kv.Tx) error { return f(forAmountObserverTx{Tx: tx, db: d}) })
}

type forAmountObserverTx struct {
	kv.Tx
	db forAmountObserverDB
}

func (t forAmountObserverTx) ForAmount(table string, prefix []byte, amount uint32, walker func(k, v []byte) error) error {
	row := 0
	return t.Tx.ForAmount(table, prefix, amount, func(k, v []byte) error {
		if err := t.db.onRow(row); err != nil {
			return err
		}
		row++
		return walker(k, v)
	})
}

func TestDumpTxsWaitsForParsersOnCursorError(t *testing.T) {
	records := signedDumpRecords(t, 5)
	errCursor := errors.New("cursor failed")
	db := forAmountObserverDB{RoDB: storedDumpBlock(t, records...), onRow: func(row int) error {
		if row == 3 {
			return errCursor
		}
		return nil
	}}
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		var got [][]byte
		done := make(chan error, 1)
		go func() {
			_, err := freezeblocks.DumpTxs(t.Context(), db, chain.AllProtocolChanges, 0, dumpFixtureBlock+1, nil, func(v []byte) error {
				got = append(got, bytes.Clone(v))
				if len(got) == 4 {
					<-release
				}
				return nil
			}, 1, log.LvlError, log.New())
			done <- err
		}()
		synctest.Wait()
		select {
		case err := <-done:
			close(release)
			t.Fatalf("DumpTxs returned while a collector was still running: %v", err)
		default:
		}
		close(release)
		err := <-done
		require.ErrorIs(t, err, errCursor)
		require.ErrorContains(t, err, "block: 7")
		require.Len(t, got, 4)
		require.Nil(t, got[0])
		for i, v := range got[1:] {
			require.Equal(t, records[i], v[1+20:], "record %d", i)
		}
	})
}

func TestDumpTxsPrefersCollectErrorOverCursorError(t *testing.T) {
	errCursor := errors.New("cursor failed")
	errCollect := errors.New("collector failed")
	var cursorFailed bool
	db := forAmountObserverDB{RoDB: storedDumpBlock(t, signedDumpRecords(t, 5)...), onRow: func(row int) error {
		if row == 4 {
			cursorFailed = true
			return errCursor
		}
		return nil
	}}
	var n int
	_, err := freezeblocks.DumpTxs(t.Context(), db, chain.AllProtocolChanges, 0, dumpFixtureBlock+1, nil, func([]byte) error {
		n++
		if n == 4 {
			return errCollect
		}
		return nil
	}, 1, log.LvlError, log.New())
	require.True(t, cursorFailed)
	require.ErrorIs(t, err, errCollect)
	require.NotErrorIs(t, err, errCursor)
	require.ErrorContains(t, err, "block: 7")
	require.Equal(t, 4, n)
}

// A body in the db carries the identifier span it was handed, which is not a
// dense count: an unwound body keeps its span until it is removed, so the
// canonical bodies written after it open above the hole it leaves. The
// transactions segment addresses its entries as `unsafeTxNum - baseUnsafeTxNum`, so it has
// no way to hold a hole, and the dump is where the two meet - it re-bases each
// body on a running count of the transactions it actually writes.
func TestDumpBodiesRebasesOverAnUnwoundGap(t *testing.T) {
	t.Parallel()
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)

	// Block 2's body opened at 104 on the chain that was unwound; the body that
	// replaced it was handed 110, and block 3 follows from there.
	spans := []struct {
		blockNum uint64
		base     uint64
		txCount  uint32
	}{
		{1, 100, 4},
		{2, 110, 3},
		{3, 113, 5},
	}
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		for _, s := range spans {
			hash := common.Hash{byte(s.blockNum)}
			if err := rawdb.WriteCanonicalHash(tx, hash, s.blockNum); err != nil {
				return err
			}
			if err := rawdb.WriteBodyForStorage(tx, hash, s.blockNum, &types.BodyForStorage{
				BaseUnsafeTxNum: types.UnsafeTxNum(s.base),
				TxCount:         s.txCount,
			}); err != nil {
				return err
			}
		}
		return nil
	}))

	const firstTxNum = uint64(500)
	var dumped []*types.BodyForStorage
	lastTxNum, err := freezeblocks.DumpBodies(t.Context(), db, nil, 1, 4,
		func(context.Context) uint64 { return firstTxNum },
		func(v []byte) error {
			body := new(types.BodyForStorage)
			if err := rlp.DecodeBytes(v, body); err != nil {
				return err
			}
			dumped = append(dumped, body)
			return nil
		}, 1, log.LvlError, log.New())
	require.NoError(t, err)
	require.Len(t, dumped, len(spans))

	want := firstTxNum
	var present int
	for i, body := range dumped {
		require.Equal(t, want, body.BaseUnsafeTxNum.U64(), "body %d opens on the running count", i+1)
		require.Equal(t, spans[i].txCount, body.TxCount)
		want = body.BaseUnsafeTxNum.LastSystemTx(body.TxCount).U64() + 1
		present += int(body.TxCount)
	}
	require.Equal(t, want, lastTxNum)
	require.Equal(t, firstTxNum+uint64(present), lastTxNum,
		"the segment spans exactly the transactions it holds, whatever the db's gaps")
}
