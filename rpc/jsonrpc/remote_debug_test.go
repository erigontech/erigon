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

package jsonrpc

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/erigontech/erigon/cmd/rpcdaemon/rpcdaemontest"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/kv/prune"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/execution/chain"
	tracersConfig "github.com/erigontech/erigon/execution/tracing/tracers/config"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/ethapi"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/rpccfg"
)

func TestReadWithStableTxViewRetryLimit(t *testing.T) {
	for _, tc := range []struct {
		name     string
		renewals int
		wantErr  bool
	}{
		{"stable_on_last_attempt", 2, false},
		{"keeps_renewing", 3, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tx := &stableViewTestTx{}
			calls := 0
			result, err := readWithStableTxView(t.Context(), tx, func() (int, error) {
				calls++
				if calls <= tc.renewals {
					tx.viewID++
				}
				return 42, nil
			})
			require.Equal(t, 3, calls)
			if tc.wantErr {
				require.ErrorContains(t, err, "database view changed")
				require.Zero(t, result)
			} else {
				require.NoError(t, err)
				require.Equal(t, 42, result)
			}
		})
	}
}

func TestReadWithStableTxViewCancellation(t *testing.T) {
	for _, tc := range []struct {
		name        string
		cancelAfter int
	}{
		{"before_read", 0},
		{"during_retry", 1},
		{"on_last_attempt", 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.cancelAfter == 0 {
				cancel()
			}
			tx := &stableViewTestTx{}
			calls := 0
			result, err := readWithStableTxView(ctx, tx, func() (int, error) {
				calls++
				tx.viewID++
				if calls == tc.cancelAfter {
					cancel()
				}
				return 42, nil
			})
			require.ErrorIs(t, err, context.Canceled)
			require.Zero(t, result)
			require.Equal(t, tc.cancelAfter, calls)
		})
	}
}

type stableViewTestTx struct {
	kv.TemporalTx
	viewID uint64
}

func (tx *stableViewTestTx) ViewID() uint64 { return tx.viewID }

func (tx *stableViewTestTx) Debug() kv.TemporalDebugTx { return nil }

// The returned function transfers rollback ownership to the RPC endpoint.
// Remote rollback releases a limiter permit on every call, so it must run only once.
func beginRemoteTxForRPC(t *testing.T, ctx context.Context, db kv.TemporalRoDB) (kv.TemporalTx, func()) {
	t.Helper()
	tx, err := db.BeginTemporalRo(ctx) //nolint:gocritic // Test cleanup owns tx until handoff.
	require.NoError(t, err)
	handedOff := false
	t.Cleanup(func() {
		if !handedOff {
			tx.Rollback()
		}
	})
	return tx, func() { handedOff = true }
}

func TestIndexedStateReadUsesPinnedCanonicalBlock(t *testing.T) {
	for _, endpoint := range []string{"account", "accountInfo", "storage", "traceCall", "traceCallMany"} {
		for _, requested := range []string{"original", "replacement", "missing_canonical_mapping"} {
			t.Run(endpoint+"/"+requested, func(t *testing.T) {
				m, blocks, _ := rpcdaemontest.CreateTestExecModule(t)
				block := blocks.Blocks[0]
				ctx, conn := rpcdaemontest.CreateTestGrpcConn(t, m)
				reader := freezeblocks.NewRemoteBlockReader(remoteproto.NewETHBACKENDClient(conn))
				db, _ := remoteHistoryDB(t, m.DB)
				api := NewPrivateDebugAPI(newBaseApiForTest(m), db, nil, &rpccfg.DebugApiConfig{})
				api._pruneMode.Store(&prune.ArchiveMode)
				api._blockReader = reader
				api.remoteBlocks = true
				api._txNumReader = reader.TxnumReader()
				read := func(hash common.Hash) (any, error) {
					switch endpoint {
					case "account":
						return api.AccountAt(ctx, hash, 0, m.Address)
					case "accountInfo":
						return api.AccountInfoAt(ctx, rpc.BlockNumberOrHashWithHash(hash, true), 0, m.Address)
					case "storage":
						return api.StorageRangeAt(ctx, hash, 0, m.Address, nil, 10)
					}
					block := rpc.BlockNumberOrHashWithHash(hash, true)
					args := ethapi.CallArgs{From: &m.Address, To: &common.Address{1}, Gas: new(hexutil.Uint64(21000))}
					config := &tracersConfig.TraceConfig{Tracer: new("callTracer"), TxIndex: new(hexutil.Uint(0))}
					return streamedResult(func(stream *jsonstream.Stream) error {
						if endpoint == "traceCall" {
							return api.TraceCall(ctx, args, &block, (*DebugTraceCallConfig)(config), stream)
						}
						return api.TraceCallMany(ctx, []Bundle{{Transactions: []ethapi.CallArgs{args}}}, StateContext{BlockNumber: block, TransactionIndex: new(0)}, config, stream)
					})
				}
				want, err := read(block.Hash())
				require.NoError(t, err)

				if requested == "missing_canonical_mapping" {
					require.NoError(t, m.DB.Update(ctx, func(tx kv.RwTx) error {
						return tx.Delete(kv.HeaderCanonical, hexutil.EncodeTs(block.NumberU64()))
					}))
				}
				tx, handOff := beginRemoteTxForRPC(t, ctx, db)
				viewID := tx.ViewID()
				replacement := block.Header()
				replacement.Extra = []byte("replacement")
				require.NoError(t, m.DB.Update(ctx, func(tx kv.RwTx) error {
					if err := rawdb.WriteHeader(tx, replacement); err != nil {
						return err
					}
					return rawdb.WriteCanonicalHash(tx, replacement.Hash(), block.NumberU64())
				}))
				pinnedHash, err := rawdb.ReadCanonicalHash(tx, block.NumberU64())
				require.NoError(t, err)
				if requested == "missing_canonical_mapping" {
					require.Zero(t, pinnedHash)
				} else {
					require.Equal(t, block.Hash(), pinnedHash)
				}
				liveHash, ok, err := reader.CanonicalHash(ctx, tx, block.NumberU64())
				require.NoError(t, err)
				require.True(t, ok)
				require.Equal(t, replacement.Hash(), liveHash)

				api.db = historyViewDB{TemporalRoDB: db, tx: tx}
				hash := block.Hash()
				if requested != "original" {
					hash = replacement.Hash()
				}
				handOff()
				got, err := read(hash)
				require.Equal(t, viewID, tx.ViewID(), "the KV transaction did not renew")
				if requested != "original" {
					require.ErrorContains(t, err, "canonical", "the replacement block is not canonical in the state view")
				} else {
					require.NoError(t, err)
					require.Equal(t, want, got)
				}
			})
		}
	}
}

func TestIndexedTraceBlockHashUsesPinnedView(t *testing.T) {
	for _, endpoint := range []string{"traceCall", "traceCallMany"} {
		t.Run(endpoint, func(t *testing.T) {
			m, chain, _ := rpcdaemontest.CreateTestExecModule(t)
			ctx, conn := rpcdaemontest.CreateTestGrpcConn(t, m)
			reader := freezeblocks.NewRemoteBlockReader(remoteproto.NewETHBACKENDClient(conn))
			db, _ := remoteHistoryDB(t, m.DB)
			tx, handOff := beginRemoteTxForRPC(t, ctx, db)
			viewID := tx.ViewID()
			target := chain.Blocks[len(chain.Blocks)-1]
			parent := chain.Blocks[len(chain.Blocks)-2]
			replacementParent := parent.Header()
			replacementParent.Extra = []byte("replacement")
			replacementTarget := target.Header()
			replacementTarget.ParentHash = replacementParent.Hash()
			require.NoError(t, m.DB.Update(ctx, func(tx kv.RwTx) error {
				require.NoError(t, rawdb.WriteHeader(tx, replacementParent))
				require.NoError(t, rawdb.WriteBody(tx, replacementParent.Hash(), parent.NumberU64(), parent.Body()))
				require.NoError(t, rawdb.WriteCanonicalHash(tx, replacementParent.Hash(), parent.NumberU64()))
				require.NoError(t, rawdb.WriteHeader(tx, replacementTarget))
				require.NoError(t, rawdb.WriteBody(tx, replacementTarget.Hash(), target.NumberU64(), target.Body()))
				return rawdb.WriteCanonicalHash(tx, replacementTarget.Hash(), target.NumberU64())
			}))
			pinnedHash, err := rawdb.ReadCanonicalHash(tx, parent.NumberU64())
			require.NoError(t, err)
			require.Equal(t, parent.Hash(), pinnedHash)
			liveHash, found, err := reader.CanonicalHash(ctx, tx, parent.NumberU64())
			require.NoError(t, err)
			require.True(t, found)
			require.Equal(t, replacementParent.Hash(), liveHash)
			require.NotEqual(t, pinnedHash, liveHash)

			api := NewPrivateDebugAPI(newBaseApiForTest(m), historyViewDB{TemporalRoDB: db, tx: tx}, nil, &rpccfg.DebugApiConfig{})
			api._pruneMode.Store(&prune.ArchiveMode)
			api._blockReader = reader
			api.remoteBlocks = true
			api._txNumReader = reader.TxnumReader()
			contract := common.HexToAddress("0xc0ffee30")
			// Return BLOCKHASH(NUMBER - 1), the parent of the selected block.
			code := hexutil.Bytes{0x60, 0x01, 0x43, 0x03, 0x40, 0x60, 0x00, 0x52, 0x60, 0x20, 0x60, 0x00, 0xf3}
			config := &tracersConfig.TraceConfig{
				Tracer:         new("callTracer"),
				TxIndex:        new(hexutil.Uint(0)),
				StateOverrides: &ethapi.StateOverrides{accounts.InternAddress(contract): {Code: &code}},
			}
			block := rpc.BlockNumberOrHashWithHash(target.Hash(), true)
			args := ethapi.CallArgs{From: &m.Address, To: &contract, Gas: new(hexutil.Uint64(100_000))}
			handOff()
			if endpoint == "traceCall" {
				var trace struct{ Output string }
				readGasTrace(t, &trace, func(stream *jsonstream.Stream) error {
					return api.TraceCall(ctx, args, &block, (*DebugTraceCallConfig)(config), stream)
				})
				require.Equal(t, parent.Hash().Hex(), trace.Output)
			} else {
				var traces [][]struct{ Output string }
				readGasTrace(t, &traces, func(stream *jsonstream.Stream) error {
					return api.TraceCallMany(ctx, []Bundle{{Transactions: []ethapi.CallArgs{args}}}, StateContext{BlockNumber: block, TransactionIndex: new(0)}, config, stream)
				})
				require.Len(t, traces, 1)
				require.Len(t, traces[0], 1)
				require.Equal(t, parent.Hash().Hex(), traces[0][0].Output)
			}
			require.Equal(t, viewID, tx.ViewID(), "the KV view must remain pinned throughout tracing")
		})
	}
}

func TestCanonicalViewReaderFrozenFallback(t *testing.T) {
	_, tx := mdbxtest.NewTestTx(t)
	viewHash, backendHash := common.Hash{0x11}, common.Hash{0x22}
	require.NoError(t, rawdb.WriteCanonicalHash(tx, viewHash, 12))
	require.NoError(t, rawdb.WriteCanonicalHash(tx, viewHash, 15))
	for _, tc := range []struct {
		name     string
		block    uint64
		frozen   uint64
		observed bool
		want     common.Hash
		wantErr  bool
	}{
		{name: "unknown_range", block: 5, wantErr: true},
		{name: "no_snapshots", block: 5, observed: true},
		{name: "frozen_block", block: 5, frozen: 10, observed: true, want: backendHash},
		{name: "last_frozen_block", block: 10, frozen: 10, observed: true, want: backendHash},
		{name: "above_frozen_range", block: 11, frozen: 10, observed: true},
		{name: "hole_between_rows", block: 14, frozen: 10, observed: true},
		{name: "present_in_view", block: 12, want: viewHash},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backend := &canonicalFrozenBackend{frozen: tc.frozen, hash: backendHash}
			if !tc.observed {
				backend.err = errors.New("backend unavailable")
			}
			reader := canonicalViewReader{freezeblocks.NewRemoteBlockReader(backend)}
			hash, found, err := reader.CanonicalHash(t.Context(), tx, tc.block)
			if tc.wantErr {
				require.ErrorContains(t, err, "frozen block range is unavailable")
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.want, hash)
			require.Equal(t, tc.want != (common.Hash{}), found)
		})
	}
}

type canonicalFrozenBackend struct {
	remoteproto.ETHBACKENDClient
	frozen      uint64
	hash        common.Hash
	err         error
	frozenCalls int
}

func (b *canonicalFrozenBackend) FrozenBlocks(ctx context.Context, _ *emptypb.Empty, _ ...grpc.CallOption) (*remoteproto.FrozenBlocksReply, error) {
	b.frozenCalls++
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &remoteproto.FrozenBlocksReply{FrozenBlocks: b.frozen}, b.err
}

func (b *canonicalFrozenBackend) CanonicalHash(context.Context, *remoteproto.CanonicalHashRequest, ...grpc.CallOption) (*remoteproto.CanonicalHashReply, error) {
	return &remoteproto.CanonicalHashReply{Hash: gointerfaces.ConvertHashToH256(b.hash)}, nil
}

func TestCanonicalViewReaderRefreshesFrozenRange(t *testing.T) {
	for _, tc := range []struct {
		name   string
		cached uint64
	}{
		{name: "cached_zero"},
		{name: "cached_below_block", cached: 500_000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, tx := mdbxtest.NewTestTx(t)
			backend := &canonicalFrozenBackend{frozen: tc.cached, hash: common.Hash{0x77}}
			remote := freezeblocks.NewRemoteBlockReader(backend)
			frozen, observed := remote.FrozenBlocksObserved()
			require.Equal(t, tc.cached, frozen)
			require.True(t, observed)
			backend.frozen = 1_000_000

			reader := canonicalViewReader{remote}
			for range 2 {
				hash, found, err := reader.CanonicalHash(t.Context(), tx, 750_000)
				require.NoError(t, err)
				require.True(t, found)
				require.Equal(t, backend.hash, hash)
			}
			require.Equal(t, 2, backend.frozenCalls, "reuse the refreshed range once it covers the block")
		})
	}
}

func TestCanonicalViewReaderFrozenRangeFailure(t *testing.T) {
	backendErr := errors.New("backend unavailable")
	for _, wantErr := range []error{backendErr, context.Canceled} {
		t.Run(wantErr.Error(), func(t *testing.T) {
			_, tx := mdbxtest.NewTestTx(t)
			backend := &canonicalFrozenBackend{hash: common.Hash{0x77}}
			remote := freezeblocks.NewRemoteBlockReader(backend)
			_, observed := remote.FrozenBlocksObserved()
			require.True(t, observed)
			backend.err = backendErr
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if errors.Is(wantErr, context.Canceled) {
				cancel()
			}

			hash, found, err := (canonicalViewReader{remote}).CanonicalHash(ctx, tx, 750_000)
			require.ErrorIs(t, err, wantErr)
			require.ErrorContains(t, err, "frozen block range is unavailable")
			require.False(t, found)
			require.Zero(t, hash)
		})
	}
}

func TestRemoteDBMethodsNeedingDomainsReturnError(t *testing.T) {
	// Before Byzantium, receipts carry the post-state root, which the commitment trie computes.
	config := chain.TestChainBerlinConfig.Copy()
	config.ByzantiumBlock, config.ConstantinopleBlock, config.PetersburgBlock, config.IstanbulBlock, config.MuirGlacierBlock, config.BerlinBlock = nil, nil, nil, nil, nil, nil
	m, blocks := intermediateRootsTransferChain(t, config)
	db, _ := remoteHistoryDB(t, m.DB)
	base := NewBaseApi(nil, m.StateCache, rpcdaemonBlockReader(t, m, true), m.Engine, &rpccfg.BaseApiConfig{})
	server := rpc.NewServer(50, false, false, true, log.New(), 100)
	require.NoError(t, server.RegisterName("eth", EthAPI(newEthApiForTest(base, db, nil, nil))))
	require.NoError(t, server.RegisterName("debug", PrivateDebugAPI(NewPrivateDebugAPI(base, db, nil, &rpccfg.DebugApiConfig{}))))
	client := rpc.DialInProc(server, log.New())
	t.Cleanup(func() { client.Close(); server.Stop() })

	simulate := map[string]any{"blockStateCalls": []any{map[string]any{"calls": []any{map[string]any{"from": testAddr, "to": common.Address{0xaa}, "value": "0x1"}}}}}
	for _, tc := range []struct {
		method string
		params []any
	}{
		{"eth_getProof", []any{testAddr, []string{}, "latest"}},
		{"eth_getProof", []any{testAddr, []string{}, "0x1"}},
		{"eth_getAccount", []any{testAddr, "latest"}},
		{"eth_getAccount", []any{testAddr, "0x1"}},
		{"eth_simulateV1", []any{simulate, "latest"}},
		{"eth_simulateV1", []any{simulate, "0x1"}},
		{"eth_getWitness", []any{"0x2"}},
		{"eth_getTxWitness", []any{"0x2", "0x0"}},
		{"eth_getBlockReceipts", []any{"0x2"}},
		{"eth_getTransactionReceipt", []any{blocks.Blocks[1].Transactions()[0].Hash()}},
		{"debug_intermediateRoots", []any{blocks.Blocks[1].Hash()}},
		{"debug_executionWitness", []any{"0x2"}},
		{"debug_executionWitness", []any{"0x2", nil, "mpt"}},
		{"debug_executionWitness", []any{"0x2", nil, "pbt"}},
	} {
		t.Run(tc.method, func(t *testing.T) {
			var result any
			err := client.CallContext(t.Context(), &result, tc.method, tc.params...)
			coded, ok := errors.AsType[rpc.Error](err)
			require.True(t, ok, "error carries no RPC code: %v", err)
			require.Equal(t, rpc.ErrCodeDefault, coded.ErrorCode())
			require.Equal(t, execctx.ErrRemoteDB.Error(), coded.Error())
		})
	}
}
