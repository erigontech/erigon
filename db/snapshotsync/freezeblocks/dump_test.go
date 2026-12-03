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
	"io"
	"math/big"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"weak"

	keccak "github.com/erigontech/fastkeccak"
	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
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
	"github.com/erigontech/erigon/execution/engineapi"
	"github.com/erigontech/erigon/execution/engineapi/engine_types"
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

func buildDumpTxChain(t *testing.T) (*execmoduletester.ExecModuleTester, []types.Transactions) {
	t.Helper()
	key, err := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	require.NoError(t, err)
	otherKey, err := crypto.HexToECDSA("8a1f9a8f95be41cd7ccb6168179afb4504aefe388d1e14474d32c45c72ce7b7a")
	require.NoError(t, err)
	keys := []*ecdsa.PrivateKey{key, otherKey}
	genesis := &types.Genesis{Config: chain.AllProtocolChanges, Alloc: types.GenesisAlloc{}}
	for _, key := range keys {
		genesis.Alloc[crypto.PubkeyToAddress(key.PublicKey)] = types.GenesisAccount{Balance: big.NewInt(common.Ether)}
	}
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(genesis))
	api := engineapi.NewTestingImpl(engineapi.NewEngineServer(m.Log, m.ChainConfig, m.ExecModule, nil, false, false, true, true, nil, nil, 0, 0))
	parent := m.Genesis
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
		raw := make([]hexutil.Bytes, 0, len(kinds))
		for j, kind := range kinds {
			sender := j % len(keys)
			key, nonce := keys[sender], nonces[sender]
			to := common.Address{0xda, byte(nonce)}
			signer := types.LatestSigner(m.ChainConfig)
			fields := func() types.CommonTx {
				return types.CommonTx{To: &to, Nonce: nonce, GasLimit: 200_000, Data: []byte{byte(nonce), kind}}
			}
			dynamic := func() types.DynamicFeeTransaction {
				return types.DynamicFeeTransaction{CommonTx: fields(), ChainID: *m.ChainConfig.ChainID, FeeCap: fee, TipCap: *uint256.NewInt(7)}
			}
			var tx types.Transaction
			switch kind {
			case unprotected, types.LegacyTxType:
				if kind == unprotected {
					signer = types.LatestSignerForChainID(nil)
				}
				tx = &types.LegacyTx{CommonTx: fields(), GasPrice: fee}
			case types.AccessListTxType:
				tx = &types.AccessListTx{LegacyTx: types.LegacyTx{CommonTx: fields(), GasPrice: fee}, ChainID: *m.ChainConfig.ChainID, AccessList: types.AccessList{{Address: to, StorageKeys: []common.Hash{{byte(nonce)}}}}}
			case types.DynamicFeeTxType:
				d := dynamic()
				tx = &d
			case types.BlobTxType:
				tx = &types.BlobTx{DynamicFeeTransaction: dynamic(), MaxFeePerBlobGas: fee, BlobVersionedHashes: []common.Hash{{1, byte(nonce)}}}
			case types.SetCodeTxType:
				auth, err := types.SignAuthorization(key, *m.ChainConfig.ChainID, common.Address{}, nonce+1)
				require.NoError(t, err)
				tx = &types.SetCodeTransaction{DynamicFeeTransaction: dynamic(), Authorizations: []types.Authorization{auth}}
				nonces[sender]++
			}
			signed, err := types.SignTx(tx, *signer, key)
			require.NoError(t, err)
			var buf bytes.Buffer
			require.NoError(t, signed.MarshalBinary(&buf))
			raw = append(raw, buf.Bytes())
			nonces[sender]++
		}
		slot := hexutil.Uint64(len(blocks))
		gasLimit := hexutil.Uint64(parent.GasLimit())
		_, err := api.CommitBlockV1(t.Context(), &engine_types.PayloadAttributes{
			Timestamp:             hexutil.Uint64(parent.Time() + 1),
			Withdrawals:           []*types.Withdrawal{},
			ParentBeaconBlockRoot: &common.Hash{0xab},
			SlotNumber:            &slot,
			TargetGasLimit:        &gasLimit,
		}, &raw, nil)
		require.NoError(t, err)
		parent = m.Current(nil)
		require.Equal(t, uint64(slot), parent.NumberU64())
		require.Len(t, parent.Transactions(), len(kinds))
		blocks = append(blocks, parent.Transactions())
	}
	return m, blocks
}

func collectDumpTxs(m *execmoduletester.ExecModuleTester, from, to int) ([][]byte, error) {
	values := make([][]byte, 0)
	_, err := freezeblocks.DumpTxs(m.Ctx, m.DB, m.ChainConfig, uint64(from), uint64(to), nil, func(v []byte) error {
		values = append(values, bytes.Clone(v))
		return nil
	}, 3, log.LvlError, log.New())
	return values, err
}

func storeDumpTxVariants(t *testing.T, m *execmoduletester.ExecModuleTester, blocks []types.Transactions, senderParity int) {
	t.Helper()
	tx, err := m.DB.BeginRw(t.Context())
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
	m, blocks := buildDumpTxChain(t)
	offsets := []int{0}
	for _, txns := range blocks {
		offsets = append(offsets, offsets[len(offsets)-1]+2+len(txns))
	}
	for mode, digest := range []string{
		"b456b44093db02bfe9235a991072a2444bf809e4864a67262acf72cd9e941148",
		"327af41a8b3e0342d806f82e9f58889284c78c01edb9da5d47aa89aa0ef6729c",
	} {
		t.Run(fmt.Sprintf("stored-senders-on-parity-%d", mode), func(t *testing.T) {
			storeDumpTxVariants(t, m, blocks, mode)
			all, err := collectDumpTxs(m, 0, len(blocks))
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
					got, err := collectDumpTxs(m, from, to)
					require.NoError(t, err)
					require.Equal(t, all[offsets[from]:offsets[min(to, len(blocks))]], got, "range [%d,%d)", from, to)
				}
			}
		})
	}
}

func TestDumpTxsStopsCollectionAtMalformedTransaction(t *testing.T) {
	badRecipient, err := rlp.EncodeToBytes([]any{uint64(1), uint64(9), uint64(21000), []byte{0xfe}, uint64(0), []byte{}, uint64(27), uint64(1), uint64(1)})
	require.NoError(t, err)
	_, err = types.TransactionHashFromEncoding(badRecipient)
	require.NoError(t, err, "the malformed recipient must pass the hash framing check")
	_, batched := types.BuiltinTransactionBinary(badRecipient)
	require.True(t, batched, "the malformed recipient must enter the batch path")
	_, err = types.DecodeTransaction(badRecipient)
	require.Error(t, err)
	for _, tc := range []struct {
		name  string
		index int
		bad   []byte
	}{
		{"invalid-recipient", 3, badRecipient},
		{"typed-fields", 1, []byte{types.DynamicFeeTxType, 0xc0}},
		{"truncated-wrapper", 4, []byte{0xb8, 0x75, types.AccessListTxType}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := createDumpTestKV(t, chain.AllProtocolChanges, 3, 6)
			valid, err := collectDumpTxs(m, 1, 4)
			require.NoError(t, err)
			require.Len(t, valid, 24)
			err = m.DB.Update(t.Context(), func(tx kv.RwTx) error {
				h, readErr := rawdb.ReadCanonicalHash(tx, 2)
				if readErr != nil {
					return readErr
				}
				body, first, count := rawdb.ReadBody(tx, h, 2)
				require.NotNil(t, body)
				senders := make([]common.Address, count)
				for i := range senders {
					senders[i] = m.Address
				}
				require.NoError(t, rawdb.WriteSenders(tx, h, 2, senders))
				return tx.Put(kv.EthTx, binary.BigEndian.AppendUint64(nil, first+uint64(tc.index)), tc.bad)
			})
			require.NoError(t, err)
			got, err := collectDumpTxs(m, 1, 4)
			require.Error(t, err)
			require.Equal(t, valid[:8+1+tc.index], got)
		})
	}
}

func storedDumpBlock(t *testing.T, records ...[]byte) kv.RwDB {
	t.Helper()
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	hash := common.Hash{1}
	tx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	require.NoError(t, rawdb.WriteCanonicalHash(tx, hash, 1))
	_, err = rawdb.WriteRawBody(tx, hash, 1, &types.RawBody{Transactions: records})
	require.NoError(t, err)
	require.NoError(t, rawdb.WriteSenders(tx, hash, 1, make([]common.Address, len(records))))
	require.NoError(t, tx.Commit())
	return db
}

type registeredDumpTx struct{ types.LegacyTx }

func (*registeredDumpTx) Type() byte { return 0x7b }

func (tx *registeredDumpTx) MarshalBinary(w io.Writer) error {
	if _, err := w.Write([]byte{tx.Type()}); err != nil {
		return err
	}
	return tx.LegacyTx.MarshalBinary(w)
}

func (tx *registeredDumpTx) EncodeRLP(w io.Writer) error {
	var raw bytes.Buffer
	if err := tx.MarshalBinary(&raw); err != nil {
		return err
	}
	return rlp.Encode(w, raw.Bytes())
}

var registerDumpTx = sync.OnceFunc(func() {
	types.RegisterTxType((&registeredDumpTx{}).Type(), types.TxTypeSpec{New: func() types.Transaction { return new(registeredDumpTx) }})
})

func TestDumpTxsUsesRegisteredTransactionHash(t *testing.T) {
	registerDumpTx()
	txn := new(registeredDumpTx)
	txn.To = &common.Address{1}
	txn.GasLimit = 21_000
	txn.GasPrice.SetUint64(2 * common.GWei)
	txn.V.SetUint64(27)
	txn.R.SetUint64(1)
	txn.S.SetUint64(1)
	_, err := txn.Sender(*types.LatestSigner(chain.AllProtocolChanges))
	require.NoError(t, err)
	stored, err := rlp.EncodeToBytes(txn)
	require.NoError(t, err)
	db := storedDumpBlock(t, stored)
	var records [][]byte
	_, err = freezeblocks.DumpTxs(t.Context(), db, chain.AllProtocolChanges, 1, 2, nil, func(v []byte) error {
		records = append(records, bytes.Clone(v))
		return nil
	}, 1, log.LvlError, log.New())
	require.NoError(t, err)
	require.Len(t, records, 3)
	require.Equal(t, stored, records[1][21:])
	if got, want := records[1][0], txn.Hash()[0]; got != want {
		t.Fatalf("registered transaction hash prefix = %02x, want %02x", got, want)
	}
}

func TestDumpTxsReportsFirstTransactionError(t *testing.T) {
	wrapper := []byte{0xb8, 0x75, types.AccessListTxType}
	body := []byte{types.DynamicFeeTxType, 0xc0}
	valid, err := rlp.EncodeToBytes(new(types.LegacyTx))
	require.NoError(t, err)
	collectErr := errors.New("collector closed")
	for _, tc := range []struct {
		name    string
		records [][]byte
	}{
		{"wrapper", [][]byte{wrapper}},
		{"body-before-wrapper", [][]byte{body, wrapper}},
		{"collect-before-wrapper", [][]byte{valid, wrapper}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := storedDumpBlock(t, tc.records...)
			_, dumpErr := freezeblocks.DumpTxs(t.Context(), db, chain.AllProtocolChanges, 1, 2, nil, func(v []byte) error {
				if v != nil {
					return collectErr
				}
				return nil
			}, 1, log.LvlError, log.New())
			if tc.name == "collect-before-wrapper" {
				if !errors.Is(dumpErr, collectErr) {
					t.Fatalf("expected collector error, got %v", dumpErr)
				}
				return
			}
			_, decodeErr := types.DecodeTransaction(tc.records[0])
			require.Error(t, decodeErr)
			require.EqualError(t, dumpErr, fmt.Sprintf("BigChunks: ForAmount parser: %v, block: 1", decodeErr))
		})
	}
}

var registerDumpLegacyAlias = sync.OnceFunc(func() {
	types.RegisterTxType(0x68, types.TxTypeSpec{New: func() types.Transaction { return new(types.LegacyTx) }})
})

func TestDumpTxsUsesRegisteredWireType(t *testing.T) {
	registerDumpLegacyAlias()
	legacy, err := rlp.EncodeToBytes(new(types.LegacyTx))
	require.NoError(t, err)
	stored, err := rlp.EncodeToBytes(append([]byte{0x68}, legacy...))
	require.NoError(t, err)
	decoded, err := types.DecodeTransaction(stored)
	require.NoError(t, err)
	db := storedDumpBlock(t, stored)
	var prefix byte
	_, err = freezeblocks.DumpTxs(t.Context(), db, chain.AllProtocolChanges, 1, 2, nil, func(v []byte) error {
		if v != nil {
			prefix = v[0]
		}
		return nil
	}, 1, log.LvlError, log.New())
	require.NoError(t, err)
	if want := decoded.Hash()[0]; prefix != want {
		t.Fatalf("registered wire type 0x68: got prefix %02x, want %02x", prefix, want)
	}
}

func storedDumpBodyWithTxCount(t *testing.T, txCount uint32) kv.RwDB {
	t.Helper()
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	hash := common.Hash{1}
	tx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	require.NoError(t, rawdb.WriteCanonicalHash(tx, hash, 1))
	require.NoError(t, rawdb.WriteBodyForStorage(tx, hash, 1, &types.BodyForStorage{TxCount: txCount}))
	require.NoError(t, tx.Commit())
	return db
}

func TestDumpTxsRejectsTxCountOne(t *testing.T) {
	db := storedDumpBodyWithTxCount(t, 1)
	var calls int
	_, err := freezeblocks.DumpTxs(t.Context(), db, chain.AllProtocolChanges, 1, 2, nil, func([]byte) error {
		calls++
		return nil
	}, 1, log.LvlError, log.New())
	require.ErrorContains(t, err, "block 1: invalid transaction count 1")
	require.Zero(t, calls)
}

func TestDumpTxsCorruptTxCountAllocatesBounded(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	db := storedDumpBodyWithTxCount(t, 1<<24)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, _ = freezeblocks.DumpTxs(t.Context(), db, chain.AllProtocolChanges, 1, 2, nil, func([]byte) error { return nil }, 1, log.LvlError, log.New())
	runtime.ReadMemStats(&after)
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(64<<20), "bytes allocated for a stored transaction count of 1<<24 with no rows")
}

func TestDumpTxsRejectsOversizedRecordWithoutCopy(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	for _, typ := range []byte{0x6f, types.DynamicFeeTxType} {
		t.Run(fmt.Sprintf("type-%02x", typ), func(t *testing.T) {
			record := make([]byte, 4<<20)
			record[0] = typ
			db := storedDumpBlock(t, record)
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			_, err := freezeblocks.DumpTxs(t.Context(), db, chain.AllProtocolChanges, 1, 2, nil, func([]byte) error { return nil }, 1, log.LvlError, log.New())
			runtime.ReadMemStats(&after)
			require.Error(t, err)
			require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(2<<20), "bytes allocated before rejecting a 4 MiB record")
		})
	}
}

func signedDumpRecords(t *testing.T, n int) [][]byte {
	t.Helper()
	return signedDumpRecordsWithData(t, make([]int, n))
}

func signedDumpRecordsWithData(t *testing.T, dataLens []int) [][]byte {
	t.Helper()
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	signer := types.LatestSigner(chain.AllProtocolChanges)
	to := common.Address{2}
	records := make([][]byte, len(dataLens))
	for i := range records {
		txn, signErr := types.SignTx(types.NewTransaction(uint64(i), to, uint256.NewInt(1), 21_000, uint256.NewInt(common.GWei), make([]byte, dataLens[i])), *signer, key)
		require.NoError(t, signErr)
		var buf bytes.Buffer
		require.NoError(t, txn.MarshalBinary(&buf))
		records[i] = buf.Bytes()
	}
	return records
}

type forAmountObserverDB struct {
	kv.RoDB
	onRow    func(row int) error
	heapCopy func(row int, v []byte)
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
		if t.db.heapCopy != nil {
			v = bytes.Clone(v)
			t.db.heapCopy(row, v)
		}
		row++
		return walker(k, v)
	})
}

func TestDumpTxsKeepsOrderAcrossHashGroups(t *testing.T) {
	records := signedDumpRecords(t, 300)
	db := storedDumpBlock(t, records...)
	var got [][]byte
	_, err := freezeblocks.DumpTxs(t.Context(), db, chain.AllProtocolChanges, 1, 2, nil, func(v []byte) error {
		if v != nil {
			got = append(got, bytes.Clone(v))
		}
		return nil
	}, 1, log.LvlError, log.New())
	require.NoError(t, err)
	require.Len(t, got, len(records))
	for i, v := range got {
		require.Equal(t, records[i], v[1+20:], "record %d", i)
		txn, decodeErr := types.DecodeTransaction(records[i])
		require.NoError(t, decodeErr)
		require.Equal(t, txn.Hash()[0], v[0], "record %d hash prefix", i)
	}
}

func TestDumpTxsCollectsGroupBeforeReadingPastIt(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	for _, tc := range []struct {
		name     string
		dataLens []int
		row      int
	}{
		{"count", make([]int, 300), 256},
		{"bytes", []int{300 << 10, 300 << 10, 300 << 10}, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			records := signedDumpRecordsWithData(t, tc.dataLens)
			var collected atomic.Int64
			collectedAtRow := int64(-1)
			db := forAmountObserverDB{RoDB: storedDumpBlock(t, records...), onRow: func(row int) error {
				if row == tc.row {
					collectedAtRow = collected.Load()
				}
				return nil
			}}
			_, err := freezeblocks.DumpTxs(t.Context(), db, chain.AllProtocolChanges, 1, 2, nil, func(v []byte) error {
				if v != nil {
					collected.Add(1)
				}
				return nil
			}, 1, log.LvlError, log.New())
			require.NoError(t, err)
			require.Positive(t, collectedAtRow, "user records collected before the cursor delivered row %d", tc.row+1)
			require.EqualValues(t, len(records), collected.Load())
		})
	}
}

func TestDumpTxsCollectsReadRowsBeforeCursorError(t *testing.T) {
	records := signedDumpRecords(t, 300)
	errCursor := errors.New("cursor failed")
	db := forAmountObserverDB{RoDB: storedDumpBlock(t, records...), onRow: func(row int) error {
		if row == 260 {
			return errCursor
		}
		return nil
	}}
	var returned atomic.Bool
	var got [][]byte
	_, err := freezeblocks.DumpTxs(t.Context(), db, chain.AllProtocolChanges, 1, 2, nil, func(v []byte) error {
		if returned.Load() {
			t.Error("collect called after DumpTxs returned")
		}
		if v != nil {
			got = append(got, bytes.Clone(v))
		}
		return nil
	}, 1, log.LvlError, log.New())
	returned.Store(true)
	require.ErrorIs(t, err, errCursor)
	require.ErrorContains(t, err, "block: 1")
	require.Len(t, got, 260)
	for i, v := range got {
		require.Equal(t, records[i], v[1+20:], "record %d", i)
	}
}

func TestDumpTxsReleasesRowsOfFlushedGroups(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	records := signedDumpRecordsWithData(t, []int{200 << 10, 200 << 10, 200 << 10, 300 << 10, 300 << 10, 0})
	var thirdRow weak.Pointer[byte]
	reachableAtRow5 := true
	db := forAmountObserverDB{
		RoDB: storedDumpBlock(t, records...),
		onRow: func(row int) error {
			if row == 5 {
				runtime.GC()
				runtime.GC()
				reachableAtRow5 = thirdRow.Value() != nil
			}
			return nil
		},
		heapCopy: func(row int, v []byte) {
			if row == 2 {
				thirdRow = weak.Make(&v[0])
			}
		},
	}
	_, err := freezeblocks.DumpTxs(t.Context(), db, chain.AllProtocolChanges, 1, 2, nil, func([]byte) error { return nil }, 1, log.LvlError, log.New())
	require.NoError(t, err)
	require.False(t, reachableAtRow5, "the last row of a flushed group is still reachable after a shorter group was dispatched")
}

func TestDumpTxsGroupsSmallRowsOnlyWithFourLaneKernel(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	records := signedDumpRecords(t, 3)
	var collected atomic.Int64
	collectedAtRow := int64(-1)
	db := forAmountObserverDB{RoDB: storedDumpBlock(t, records...), onRow: func(row int) error {
		if row == 2 {
			collectedAtRow = collected.Load()
		}
		return nil
	}}
	_, err := freezeblocks.DumpTxs(t.Context(), db, chain.AllProtocolChanges, 1, 2, nil, func(v []byte) error {
		if v != nil {
			collected.Add(1)
		}
		return nil
	}, 1, log.LvlError, log.New())
	require.NoError(t, err)
	if keccak.SumManyLanes() > 1 {
		require.Zero(t, collectedAtRow, "small rows are grouped with a four-lane kernel")
	} else {
		require.Positive(t, collectedAtRow, "rows are dispatched at once without a four-lane kernel")
	}
	require.EqualValues(t, len(records), collected.Load())
}

func TestDumpTxsPrefersRowErrorOverCursorError(t *testing.T) {
	valid := signedDumpRecords(t, 260)
	records := slices.Concat(valid[:259], [][]byte{{types.DynamicFeeTxType, 0xc0}}, valid[259:])
	errCursor := errors.New("cursor failed")
	db := forAmountObserverDB{RoDB: storedDumpBlock(t, records...), onRow: func(row int) error {
		if row == 260 {
			return errCursor
		}
		return nil
	}}
	var got int
	_, err := freezeblocks.DumpTxs(t.Context(), db, chain.AllProtocolChanges, 1, 2, nil, func(v []byte) error {
		if v != nil {
			got++
		}
		return nil
	}, 1, log.LvlError, log.New())
	require.Error(t, err)
	require.NotErrorIs(t, err, errCursor)
	require.ErrorContains(t, err, "block: 1")
	require.Equal(t, 259, got)
}
