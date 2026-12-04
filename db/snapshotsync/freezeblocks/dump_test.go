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
	"crypto/ecdsa"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math/big"
	"slices"
	"sync/atomic"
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
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/kv/prune"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/chain/networkname"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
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
			_, err := freezeblocks.DumpHeadersRaw(m.Ctx, m.DB, 0, uint64(2*test.chainSize), func(v []byte) error {
				h := types.Header{}
				if err := rlp.DecodeBytes(v[1:], &h); err != nil {
					return err
				}
				nonceList = append(nonceList, h.Number.Uint64())
				return nil
			}, log.LvlInfo, log.New(), true)
			require.NoError(err)
			require.Equal(nonceRange(0, test.chainSize), nonceList)
		})
		t.Run("headers_not_from_zero", func(t *testing.T) {
			require := require.New(t)
			var nonceList []uint64
			_, err := freezeblocks.DumpHeadersRaw(m.Ctx, m.DB, 2, uint64(test.chainSize), func(v []byte) error {
				h := types.Header{}
				if err := rlp.DecodeBytes(v[1:], &h); err != nil {
					return err
				}
				nonceList = append(nonceList, h.Number.Uint64())
				return nil
			}, log.LvlInfo, log.New(), true)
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
					baseIdList = append(baseIdList, body.BaseTxnID.U64())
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
				baseIdList = append(baseIdList, body.BaseTxnID.U64())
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
				baseIdList = append(baseIdList, body.BaseTxnID.U64())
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

			err := freezeblocks.DumpBlocks(m.Ctx, 0, uint64(test.chainSize), m.ChainConfig, tmpDir, snapDir, m.DB, 1, log.LvlInfo, logger, m.BlockReader, snConfig, nil)
			require.NoError(err)
		})
	}
}

func createDumpTestKV(t testing.TB, chainConfig *chain.Config, chainSize, txsPerBlock int) *execmoduletester.ExecModuleTester {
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

func buildDumpTxChain(t *testing.T) (kv.RwDB, []types.Transactions) {
	t.Helper()
	key, err := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	require.NoError(t, err)
	otherKey, err := crypto.HexToECDSA("8a1f9a8f95be41cd7ccb6168179afb4504aefe388d1e14474d32c45c72ce7b7a")
	require.NoError(t, err)
	keys := []*ecdsa.PrivateKey{key, otherKey}
	config := chain.AllProtocolChanges
	blocks := []types.Transactions{nil}
	fee := *uint256.NewInt(2 * common.GWei)
	var nonces [2]uint64
	const unprotected = 0xff
	for _, kinds := range [][]byte{
		{},
		{types.LegacyTxType},
		{unprotected, types.DynamicFeeTxType},
		{unprotected, types.LegacyTxType, types.AccessListTxType, types.DynamicFeeTxType, types.BlobTxType, types.SetCodeTxType},
		{types.SetCodeTxType, types.BlobTxType, types.DynamicFeeTxType, types.AccessListTxType, types.LegacyTxType, unprotected},
	} {
		txns := make(types.Transactions, 0, len(kinds))
		for j, kind := range kinds {
			sender := j % len(keys)
			key, nonce := keys[sender], nonces[sender]
			to := common.Address{0xda, byte(nonce)}
			signer := types.LatestSigner(config)
			fields := func() types.CommonTx {
				return types.CommonTx{To: &to, Nonce: nonce, GasLimit: 200_000, Data: []byte{byte(nonce), kind}}
			}
			dynamic := func() types.DynamicFeeTransaction {
				return types.DynamicFeeTransaction{CommonTx: fields(), ChainID: *config.ChainID, FeeCap: fee, TipCap: *uint256.NewInt(7)}
			}
			var tx types.Transaction
			switch kind {
			case unprotected, types.LegacyTxType:
				if kind == unprotected {
					signer = types.LatestSignerForChainID(nil)
				}
				tx = &types.LegacyTx{CommonTx: fields(), GasPrice: fee}
			case types.AccessListTxType:
				tx = &types.AccessListTx{LegacyTx: types.LegacyTx{CommonTx: fields(), GasPrice: fee}, ChainID: *config.ChainID, AccessList: types.AccessList{{Address: to, StorageKeys: []common.Hash{{byte(nonce)}}}}}
			case types.DynamicFeeTxType:
				d := dynamic()
				tx = &d
			case types.BlobTxType:
				tx = &types.BlobTx{DynamicFeeTransaction: dynamic(), MaxFeePerBlobGas: fee, BlobVersionedHashes: []common.Hash{{1, byte(nonce)}}}
			case types.SetCodeTxType:
				auth, authErr := types.SignAuthorization(key, *config.ChainID, common.Address{}, nonce+1)
				require.NoError(t, authErr)
				tx = &types.SetCodeTransaction{DynamicFeeTransaction: dynamic(), Authorizations: []types.Authorization{auth}}
				nonces[sender]++
			}
			signed, signErr := types.SignTx(tx, *signer, key)
			require.NoError(t, signErr)
			txns = append(txns, signed)
			nonces[sender]++
		}
		blocks = append(blocks, txns)
	}
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	tx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	for i, txns := range blocks {
		raw := make([][]byte, len(txns))
		for j, txn := range txns {
			var buf bytes.Buffer
			require.NoError(t, txn.MarshalBinary(&buf))
			raw[j] = buf.Bytes()
		}
		hash := common.Hash{byte(i + 1)}
		require.NoError(t, rawdb.WriteCanonicalHash(tx, hash, uint64(i)))
		_, err := rawdb.WriteRawBody(tx, hash, uint64(i), &types.RawBody{Transactions: raw})
		require.NoError(t, err)
	}
	require.NoError(t, tx.Commit())
	return db, blocks
}

func collectDumpTxs(t *testing.T, db kv.RoDB, from, to int) ([][]byte, error) {
	values := make([][]byte, 0)
	_, err := freezeblocks.DumpTxs(t.Context(), db, chain.AllProtocolChanges, uint64(from), uint64(to), nil, func(v []byte) error {
		values = append(values, bytes.Clone(v))
		return nil
	}, 3, log.LvlError, log.New())
	return values, err
}

func storeDumpTxVariants(t *testing.T, db kv.RwDB, blocks []types.Transactions, senderParity int) {
	t.Helper()
	tx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	for i, txns := range blocks {
		if len(txns) == 0 {
			continue
		}
		num := uint64(i)
		hash, err := rawdb.ReadCanonicalHash(tx, num)
		require.NoError(t, err)
		body, first, count := rawdb.ReadBody(tx, hash, num)
		require.NotNil(t, body)
		require.EqualValues(t, len(txns), count)
		var senders []common.Address
		for j, txn := range txns {
			if i%2 == senderParity {
				// Distinct stored senders make accidental signature recovery observable.
				senders = append(senders, common.Address{0x51, byte(i), byte(j)})
			}
			var stored bytes.Buffer
			if j%2 == 0 {
				require.NoError(t, txn.EncodeRLP(&stored))
			} else {
				require.NoError(t, txn.MarshalBinary(&stored))
			}
			require.NoError(t, tx.Put(kv.EthTx, binary.BigEndian.AppendUint64(nil, first+uint64(j)), stored.Bytes()))
		}
		require.NoError(t, rawdb.WriteSenders(tx, hash, num, senders))
		if i >= 4 {
			system := txns[len(txns)-1]
			id := first - 1
			if i%2 != 0 {
				system = txns[1]
				id = first + uint64(count)
			}
			encoded, err := rlp.EncodeToBytes(system)
			require.NoError(t, err)
			require.NoError(t, tx.Put(kv.EthTx, binary.BigEndian.AppendUint64(nil, id), encoded))
		}
	}
	require.NoError(t, tx.Commit())
}

func TestDumpTxsPreservesOrderedRecordsAcrossBlockRanges(t *testing.T) {
	db, blocks := buildDumpTxChain(t)
	offsets := []int{0}
	for _, txns := range blocks {
		offsets = append(offsets, offsets[len(offsets)-1]+2+len(txns))
	}
	for mode, digest := range []string{
		"b456b44093db02bfe9235a991072a2444bf809e4864a67262acf72cd9e941148",
		"327af41a8b3e0342d806f82e9f58889284c78c01edb9da5d47aa89aa0ef6729c",
	} {
		t.Run(fmt.Sprintf("stored-senders-on-parity-%d", mode), func(t *testing.T) {
			storeDumpTxVariants(t, db, blocks, mode)
			all, err := collectDumpTxs(t, db, 0, len(blocks))
			require.NoError(t, err)
			require.Len(t, all, offsets[len(blocks)])
			for i, v := range all {
				if v == nil {
					continue
				}
				require.Greater(t, len(v), 21, "record %d", i)
				tx, decodeErr := types.DecodeTransaction(v[21:])
				require.NoError(t, decodeErr, "record %d", i)
				require.Equal(t, tx.Hash()[0], v[0], "record %d hash prefix", i)
			}
			frame, err := rlp.EncodeToBytes(all)
			require.NoError(t, err)
			require.Equal(t, digest, fmt.Sprintf("%x", sha256.Sum256(frame)))
			for from := 0; from <= len(blocks); from++ {
				for to := from; to <= len(blocks)+1; to++ {
					got, err := collectDumpTxs(t, db, from, to)
					require.NoError(t, err)
					require.Equal(t, all[offsets[from]:offsets[min(to, len(blocks))]], got, "range [%d,%d)", from, to)
				}
			}
		})
	}
}

const dumpFixtureBlock = 7

func dumpFixtureSender(i int) common.Address { return common.Address{0x51, byte(i + 1)} }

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
		senders[i] = dumpFixtureSender(i)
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

func TestDumpTxsPrefersRowErrorOverCursorError(t *testing.T) {
	valid := signedDumpRecords(t, 5)
	badChainID, err := rlp.EncodeToBytes([]any{[]any{}, uint64(0), uint64(0), uint64(0), uint64(0), []byte{}, uint64(0), []byte{}, []any{}, uint64(0), uint64(0), uint64(0)})
	require.NoError(t, err)
	malformed := append([]byte{types.DynamicFeeTxType}, badChainID...)
	errCollect := errors.New("collector failed")
	for name, tc := range map[string]struct {
		records   [][]byte
		cursorRow int
		collect   func(n int) error
		cause     error
	}{
		"decode": {slices.Concat(valid[:3], [][]byte{malformed}, valid[3:]), 5, func(int) error { return nil }, rlp.ErrExpectedString},
		"collect": {valid, 4, func(n int) error {
			if n == 4 {
				return errCollect
			}
			return nil
		}, errCollect},
	} {
		t.Run(name, func(t *testing.T) {
			errCursor := errors.New("cursor failed")
			var cursorFailed atomic.Bool
			db := forAmountObserverDB{RoDB: storedDumpBlock(t, tc.records...), onRow: func(row int) error {
				if row == tc.cursorRow {
					cursorFailed.Store(true)
					return errCursor
				}
				return nil
			}}
			var n int
			_, err := freezeblocks.DumpTxs(t.Context(), db, chain.AllProtocolChanges, 0, dumpFixtureBlock+1, nil, func([]byte) error {
				n++
				return tc.collect(n)
			}, 1, log.LvlError, log.New())
			require.True(t, cursorFailed.Load())
			require.ErrorIs(t, err, tc.cause)
			require.NotErrorIs(t, err, errCursor)
			require.ErrorContains(t, err, "block: 7")
			require.Equal(t, 4, n)
		})
	}
}

func TestDumpTxsPreservesFrameRecords(t *testing.T) {
	txn := &types.FrameTransaction{ChainID: *chain.AllProtocolChanges.ChainID, Nonce: 3, Frames: []types.Frame{{}}}
	var bare, wrapped bytes.Buffer
	require.NoError(t, txn.MarshalBinary(&bare))
	require.NoError(t, txn.EncodeRLP(&wrapped))
	stored := [][]byte{bare.Bytes(), wrapped.Bytes()}
	got, err := collectDumpTxs(t, storedDumpBlock(t, stored...), 0, dumpFixtureBlock+1)
	require.NoError(t, err)
	require.Len(t, got, len(stored)+2)
	require.Nil(t, got[0])
	require.Nil(t, got[len(got)-1])
	for i, v := range got[1 : len(got)-1] {
		sender := dumpFixtureSender(i)
		require.Equal(t, slices.Concat([]byte{txn.Hash()[0]}, sender[:], stored[i]), v, "record %d", i)
	}
}
