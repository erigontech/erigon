// Copyright 2025 The Erigon Authors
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

package engineapi

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	goethkzg "github.com/crate-crypto/go-eth-kzg"
	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cmd/rpcdaemon/cli/httpcfg"
	"github.com/erigontech/erigon/cmd/rpcdaemon/rpcdaemontest"
	"github.com/erigontech/erigon/cmd/rpcdaemon/rpcservices"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/crypto/kzg"
	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/kvcache"
	"github.com/erigontech/erigon/db/kv/temporal"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/engineapi/engine_block_downloader"
	"github.com/erigontech/erigon/execution/engineapi/engine_types"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/execmodule"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/direct"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/node/gointerfaces/txpoolproto"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/jsonrpc"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/rpccfg"
	"github.com/erigontech/erigon/rpc/rpchelper"
	"github.com/erigontech/erigon/txnprovider/txpool"
)

func TestEngineRejectsMissingRequiredObjects(t *testing.T) {
	t.Parallel()

	srv := NewEngineServer(log.New(), &chain.Config{}, nil, nil, false, false, false, true, nil, nil, 0, 0)
	client := newEngineInProcClient(t, srv)

	for _, test := range []struct {
		method string
		params []any
	}{
		{"engine_newPayloadV1", []any{nil}},
		{"engine_newPayloadV2", []any{nil}},
		{"engine_newPayloadV3", []any{nil, []common.Hash{}, common.Hash{}}},
		{"engine_newPayloadV4", []any{nil, []common.Hash{}, common.Hash{}, []hexutil.Bytes{}}},
		{"engine_newPayloadV5", []any{nil, []common.Hash{}, common.Hash{}, []hexutil.Bytes{}}},
		{"engine_forkchoiceUpdatedV1", []any{nil, nil}},
		{"engine_forkchoiceUpdatedV2", []any{nil, nil}},
		{"engine_forkchoiceUpdatedV3", []any{nil, nil}},
		{"engine_forkchoiceUpdatedV4", []any{nil, nil, nil}},
	} {
		t.Run(test.method, func(t *testing.T) {
			for _, params := range []struct {
				name string
				args []any
			}{
				{"null", test.params},
				{"empty", []any{}},
				{"omitted", nil},
			} {
				t.Run(params.name, func(t *testing.T) {
					err := client.CallContext(t.Context(), new(any), test.method, params.args...)
					var rpcErr rpc.Error
					require.ErrorAs(t, err, &rpcErr)
					require.Equal(t, -32602, rpcErr.ErrorCode())
				})
			}
		})
	}
}

func TestForkchoiceUpdatedRejectsIncompleteForkchoiceState(t *testing.T) {
	t.Parallel()

	srv := NewEngineServer(log.New(), &chain.Config{}, nil, nil, false, false, false, true, nil, nil, 0, 0)
	client := newEngineInProcClient(t, srv)

	hash := common.Hash{1}.Hex()
	call := func(t *testing.T, method string, state map[string]any) rpc.Error {
		t.Helper()
		err := client.CallContext(t.Context(), new(any), method, state, nil)
		var rpcErr rpc.Error
		require.ErrorAs(t, err, &rpcErr)
		return rpcErr
	}
	for _, method := range []string{"engine_forkchoiceUpdatedV1", "engine_forkchoiceUpdatedV2", "engine_forkchoiceUpdatedV3", "engine_forkchoiceUpdatedV4"} {
		t.Run(method, func(t *testing.T) {
			for _, field := range []string{"headBlockHash", "safeBlockHash", "finalizedBlockHash"} {
				state := map[string]any{"headBlockHash": hash, "safeBlockHash": hash, "finalizedBlockHash": hash}
				state[field] = common.Hash{}
				require.NotEqual(t, -32602, call(t, method, state).ErrorCode(), "zero %s", field)

				delete(state, field)
				rpcErr := call(t, method, state)
				require.Equal(t, -32602, rpcErr.ErrorCode(), "omitted %s", field)
				require.ErrorContains(t, rpcErr, "missing required field '"+field+"'")

				state[field] = nil
				rpcErr = call(t, method, state)
				require.Equal(t, -32602, rpcErr.ErrorCode(), "null %s", field)
				require.ErrorContains(t, rpcErr, "missing required field '"+field+"'")
			}
		})
	}
}

func newBALPayload(t *testing.T, raw []byte) (payload *engine_types.ExecutionPayload, beaconRoot *common.Hash, parent *types.Header) {
	t.Helper()
	parent = makeParentHeader(0)
	header := makeParentHeader(1)
	header.ParentHash = parent.Hash()
	header.UncleHash = empty.UncleHash
	header.TxHash = empty.RootHash
	header.GasLimit = types.BalItemCost
	withdrawals := types.Withdrawals{}
	withdrawalsHash := types.DeriveSha(withdrawals)
	header.WithdrawalsHash = &withdrawalsHash
	header.BlobGasUsed = new(uint64)
	header.ExcessBlobGas = new(uint64)
	header.ParentBeaconBlockRoot = &common.Hash{}
	header.RequestsHash = (types.FlatRequests{}).Hash()
	balHash := crypto.Keccak256Hash(raw)
	header.BlockAccessListHash = &balHash
	header.SlotNumber = new(uint64)
	block := types.NewBlockFromStorage(header.Hash(), header, nil, nil, withdrawals, nil)
	payload, err := engine_types.ExecutionPayloadFromBlock(block)
	require.NoError(t, err)
	balBytes := hexutil.Bytes(raw)
	payload.BlockAccessList = &balBytes
	return payload, header.ParentBeaconBlockRoot, parent
}

func TestNewPayloadV5BoundsBALAllocations(t *testing.T) {
	reads := make([]uint64, 100_000)
	for i := range reads {
		reads[i] = uint64(i)
	}
	raw, err := rlp.EncodeToBytes([]any{[]any{
		common.Address{}, []any{}, reads, []any{}, []any{}, []any{},
	}})
	require.NoError(t, err)

	payload, beaconRoot, _ := newBALPayload(t, raw)
	srv := NewEngineServer(log.New(), allForksChainConfig(), &stubExecutionModule{}, nil, false, false, false, true, nil, nil, 0, 0)

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	status, err := srv.NewPayloadV5(t.Context(), payload, []common.Hash{}, beaconRoot, []hexutil.Bytes{})
	runtime.ReadMemStats(&after)
	require.NoError(t, err)
	require.NotNil(t, status)
	require.Equal(t, engine_types.InvalidStatus, status.Status)
	require.NotNil(t, status.ValidationError)
	require.ErrorContains(t, status.ValidationError.Error(), "block access list too large")
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(1<<20))
}

func TestNewPayloadV5AppliesTheBogotaBALAllowance(t *testing.T) {
	raw, err := types.EncodeBlockAccessListBytes(types.BlockAccessList{{Address: common.Address{1}}, {Address: common.Address{2}}})
	require.NoError(t, err)
	payload, beaconRoot, parent := newBALPayload(t, raw)

	for _, bogota := range []bool{false, true} {
		cfg := allForksChainConfig()
		if bogota {
			cfg.BogotaTime = common.NewUint64(0)
		}
		srv := newBlobValidationTestServer(t, cfg, &stubExecutionModule{
			getHeaderFunc:   getHeaderReturning(payload.ParentHash, parent),
			isValidatedFunc: func(hash common.Hash) bool { return hash == payload.ParentHash },
		})
		status, err := srv.NewPayloadV5(t.Context(), payload, []common.Hash{}, beaconRoot, []hexutil.Bytes{})
		require.NoError(t, err)
		if !bogota {
			require.Equal(t, engine_types.InvalidStatus, status.Status)
			require.ErrorContains(t, status.ValidationError.Error(), "block access list too large")
			continue
		}
		require.NotNil(t, status.ValidationError)
		require.EqualError(t, status.ValidationError.Error(), "invalid block number")
	}
}

func newBlobValidationTestServer(t *testing.T, cfg *chain.Config, module execmodule.ExecutionModule) *EngineServer {
	downloader := engine_block_downloader.NewEngineBlockDownloader(t.Context(), log.New(), module, nil, nil, cfg, ethconfig.Sync{}, nil)
	return NewEngineServer(log.New(), cfg, module, downloader, false, false, false, true, nil, nil, 0, 0)
}

func TestNewPayloadBoundsSSZBlobHashAllocations(t *testing.T) {
	const hashCount = 2048
	cfg := prePragueChainConfig()
	cfg.BlobSchedule = map[string]*params.BlobConfig{"cancun": {Max: hashCount}}
	hashes := slices.Repeat([]common.Hash{{kzg.BlobCommitmentVersionKZG}}, hashCount)
	// Spread the hashes across small transactions so a copy of the full list stands out.
	const hashesPerTx = 32
	tx := &types.BlobTx{BlobVersionedHashes: hashes[:hashesPerTx]}
	tx.To = &common.Address{1}
	tx.GasLimit = 21_000
	txs := slices.Repeat(types.Transactions{tx}, hashCount/hashesPerTx)

	// A parent at the same height skips sender recovery and ends the request after blob validation.
	parent := makeParentHeader(0)
	header := makeParentHeader(1)
	header.ParentHash = parent.Hash()
	header.BlobGasUsed = common.NewUint64(misc.GetBlobGasUsed(len(hashes)))
	header.ExcessBlobGas = new(uint64)
	header.ParentBeaconBlockRoot = new(common.Hash)
	block := types.NewBlock(header, txs, nil, nil, types.Withdrawals{}, nil)
	payload, err := engine_types.ExecutionPayloadFromBlock(block)
	require.NoError(t, err)

	srv := newBlobValidationTestServer(t, cfg, &stubExecutionModule{
		getHeaderFunc:   getHeaderReturning(header.ParentHash, parent),
		isValidatedFunc: func(hash common.Hash) bool { return hash == header.ParentHash },
	})
	requestBytes := func(expected []common.Hash) uint64 {
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		status, err := srv.newPayload(t.Context(), payload, expected, header.ParentBeaconBlockRoot, nil, clparams.DenebVersion, expected == nil, nil)
		runtime.ReadMemStats(&after)
		require.NoError(t, err)
		require.NotNil(t, status.ValidationError)
		require.EqualError(t, status.ValidationError.Error(), "invalid block number")
		return after.TotalAlloc - before.TotalAlloc
	}
	// A pool miss can add allocations to any request, and the race detector forces random misses.
	// Use the smallest of several readings for each format.
	jsonBytes, sszBytes := uint64(math.MaxUint64), uint64(math.MaxUint64)
	for range 10 {
		jsonBytes = min(jsonBytes, requestBytes(hashes))
		sszBytes = min(sszBytes, requestBytes(nil))
	}
	const hashListBytes = uint64(hashCount * len(common.Hash{}))
	require.Less(t, sszBytes, jsonBytes+hashListBytes/2, "SSZ must not copy the hash list")
}

func TestNewPayloadV2WithdrawalsValidation(t *testing.T) {
	t.Parallel()

	const withdrawal = `{"index":"0x0","validatorIndex":"0x1","address":"0x1111111111111111111111111111111111111111","amount":"0x1"}`
	for _, test := range []struct {
		name        string
		withdrawals string
		wantError   string
	}{
		{"null entry", `[null]`, "null withdrawal at index 0"},
		{"null after valid entry", `[` + withdrawal + `,null]`, "null withdrawal at index 1"},
		{"missing list", `null`, "missing withdrawals list"},
		{"empty list", `[]`, ""},
		{"valid entry", `[` + withdrawal + `]`, ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			var decoded struct {
				Withdrawals []*types.Withdrawal `json:"withdrawals"`
			}
			require.NoError(t, json.Unmarshal([]byte(`{"withdrawals":`+test.withdrawals+`}`), &decoded))
			header := makeParentHeader(1001)
			header.ParentHash = common.Hash{0x1}
			header.UncleHash = empty.UncleHash
			header.TxHash = empty.RootHash
			if decoded.Withdrawals != nil {
				root := types.DeriveSha(types.Withdrawals(decoded.Withdrawals))
				header.WithdrawalsHash = &root
			}
			block := types.NewBlockFromStorage(header.Hash(), header, nil, nil, decoded.Withdrawals, nil)
			payload, err := engine_types.ExecutionPayloadFromBlock(block)
			require.NoError(t, err)

			cfg := preCancunChainConfig()
			stub := &stubExecutionModule{}
			downloader := engine_block_downloader.NewEngineBlockDownloader(t.Context(), log.New(), stub, nil, nil, cfg, ethconfig.Sync{}, nil)
			srv := NewEngineServer(log.New(), cfg, stub, downloader, false, false, false, true, nil, nil, 0, 0)
			srv.test = true

			status, err := srv.NewPayloadV2(t.Context(), payload)
			if test.wantError != "" {
				require.Nil(t, status)
				var invalidParams *rpc.InvalidParamsError
				require.ErrorAs(t, err, &invalidParams)
				require.Equal(t, -32602, invalidParams.ErrorCode())
				require.Equal(t, test.wantError, invalidParams.Message)
				return
			}
			require.NoError(t, err)
			require.Equal(t, engine_types.SyncingStatus, status.Status)
		})
	}
}

func TestNewPayloadRequiredFields(t *testing.T) {
	t.Parallel()

	withdrawals := types.Withdrawals{{Index: 0, Validator: 1, Address: common.Address{1}, Amount: 1}}
	for _, tc := range []struct {
		method      string
		cfg         *chain.Config
		withdrawals types.Withdrawals
	}{
		{"engine_newPayloadV1", preShanghaiChainConfig(), nil},
		{"engine_newPayloadV2", preShanghaiChainConfig(), nil},
		{"engine_newPayloadV2", preCancunChainConfig(), types.Withdrawals{}},
		{"engine_newPayloadV2", preCancunChainConfig(), withdrawals},
		{"engine_newPayloadV3", prePragueChainConfig(), withdrawals},
		{"engine_newPayloadV4", preAmsterdamChainConfig(), withdrawals},
		{"engine_newPayloadV5", allForksChainConfig(), withdrawals},
	} {
		t.Run(tc.method, func(t *testing.T) {
			header := makeParentHeader(1)
			var bal *types.BlockAccessListSidecar
			args := []any{nil}
			if tc.cfg.IsCancun(header.Time) {
				header.BlobGasUsed = new(uint64)
				header.ExcessBlobGas = new(uint64)
				header.ParentBeaconBlockRoot = new(common.Hash)
				args = append(args, []common.Hash{}, header.ParentBeaconBlockRoot)
			}
			if tc.cfg.IsPrague(header.Time) {
				header.RequestsHash = types.FlatRequests{}.Hash()
				args = append(args, []hexutil.Bytes{})
			}
			if tc.cfg.IsAmsterdam(header.Time) {
				header.SlotNumber = new(uint64)
				bal = types.NewBlockAccessListSidecar(types.BlockAccessList{})
				header.BlockAccessListHash = new(empty.BlockAccessListHash)
			}
			block := types.NewBlock(header, nil, nil, nil, tc.withdrawals, bal)
			payload, err := engine_types.ExecutionPayloadFromBlock(block)
			require.NoError(t, err)
			srv := newBlobValidationTestServer(t, tc.cfg, &stubExecutionModule{
				getHeaderFunc:   getHeaderReturning(block.Hash(), block.Header()),
				isValidatedFunc: func(hash common.Hash) bool { return hash == block.Hash() },
			})
			client := newEngineInProcClient(t, srv)
			data, err := json.Marshal(payload)
			require.NoError(t, err)
			var fields map[string]any
			require.NoError(t, json.Unmarshal(data, &fields))
			args[0] = fields
			var status engine_types.PayloadStatus
			require.NoError(t, client.CallContext(t.Context(), &status, tc.method, args...))
			require.Equal(t, engine_types.ValidStatus, status.Status)

			checkFields := func(prefix string, object map[string]any) {
				for key, value := range object {
					if value == nil {
						continue
					}
					name := prefix + key
					requireInvalidParams := func(t *testing.T) {
						var result engine_types.PayloadStatus
						err := client.CallContext(t.Context(), &result, tc.method, args...)
						var rpcErr rpc.Error
						require.ErrorAs(t, err, &rpcErr, "payload status %s", result.Status)
						require.Equal(t, -32602, rpcErr.ErrorCode())
						require.ErrorContains(t, err, name)
					}
					delete(object, key)
					t.Run(name+"/missing", requireInvalidParams)
					object[key] = nil
					t.Run(name+"/null", requireInvalidParams)
					wrongCase := strings.ToLower(key)
					if wrongCase == key {
						wrongCase = strings.ToUpper(key[:1]) + key[1:]
					}
					object[wrongCase] = value
					t.Run(name+"/nullWithWrongCase", requireInvalidParams)
					delete(object, key)
					t.Run(name+"/wrongCase", requireInvalidParams)
					delete(object, wrongCase)
					object[key] = value
				}
			}
			checkFields("", fields)
			if len(tc.withdrawals) > 0 {
				checkFields("withdrawals[0].", fields["withdrawals"].([]any)[0].(map[string]any))
			}

			duplicates := map[string][]byte{"blockHash": append(data[:len(data)-1:len(data)-1], `,"blockHash":"`+block.Hash().Hex()+`"}`...)}
			if len(tc.withdrawals) > 0 {
				duplicates["withdrawals[0].amount"] = bytes.Replace(data, []byte(`"amount":"0x1"`), []byte(`"amount":"0x1","amount":"0x1"`), 1)
			}
			for name, input := range duplicates {
				t.Run(name+"/duplicate", func(t *testing.T) {
					var result engine_types.PayloadStatus
					err := client.CallContext(t.Context(), &result, tc.method, append([]any{json.RawMessage(input)}, args[1:]...)...)
					var rpcErr rpc.Error
					require.ErrorAs(t, err, &rpcErr, "payload status %s", result.Status)
					require.Equal(t, -32602, rpcErr.ErrorCode())
					require.ErrorContains(t, err, "duplicate")
				})
			}
		})
	}
}

// newValidPayloadServer returns a server whose stub module accepts the returned Capella payload as VALID.
func newValidPayloadServer(t *testing.T) (*EngineServer, *stubExecutionModule, *engine_types.ExecutionPayload) {
	parent := makeParentHeader(1000)
	parent.Number.SetUint64(99)
	header := makeParentHeader(1001)
	header.ParentHash = parent.Hash()
	header.UncleHash = empty.UncleHash
	header.TxHash = empty.RootHash
	withdrawalsHash := types.DeriveSha(types.Withdrawals{})
	header.WithdrawalsHash = &withdrawalsHash
	block := types.NewBlockFromStorage(header.Hash(), header, nil, nil, types.Withdrawals{}, nil)
	payload, err := engine_types.ExecutionPayloadFromBlock(block)
	require.NoError(t, err)

	cfg := preCancunChainConfig()
	stub := &stubExecutionModule{
		getHeaderFunc:     getHeaderReturning(parent.Hash(), parent),
		currentHeaderFunc: func(context.Context) (*types.Header, error) { return parent, nil },
	}
	downloader := engine_block_downloader.NewEngineBlockDownloader(t.Context(), log.New(), stub, nil, nil, cfg, ethconfig.Sync{}, nil)
	srv := NewEngineServer(log.New(), cfg, stub, downloader, false, false, false, true, nil, nil, 0, 64)
	return srv, stub, payload
}

func TestNewPayloadRejectsKnownBadParentBeforeCheckingReadiness(t *testing.T) {
	srv, stub, payload := newValidPayloadServer(t)
	ancestor := makeParentHeader(998)
	ancestor.Number.SetUint64(97)
	latestValidHash := ancestor.Hash()
	stub.getHeaderFunc = getHeaderReturning(latestValidHash, ancestor)

	// A cached reply can name only the failed header. The downloader must also
	// remember the rejected forkchoice head, which is this payload's parent.
	rejection := execmodule.ForkChoiceResult{
		Status:          execmodule.ExecutionStatusBadBlock,
		ValidationError: "forkchoice rejected ancestor",
		LatestValidHash: latestValidHash,
		RejectedHeaders: &execmodule.RejectedHeaders{Hashes: []common.Hash{{0x22}}, ParentHash: latestValidHash},
	}
	_, err := srv.blockDownloader.ReportForkChoiceRejection(t.Context(), rejection, payload.ParentHash, common.Hash{})
	require.NoError(t, err)
	stub.readyFunc = func(context.Context) (bool, error) {
		t.Fatal("newPayload checked execution readiness for a known bad parent")
		return false, nil
	}

	status, err := srv.NewPayloadV2(t.Context(), payload)
	require.NoError(t, err)
	require.Equal(t, engine_types.InvalidStatus, status.Status)
	require.Equal(t, &latestValidHash, status.LatestValidHash)
}

// The witness view and onValid run after the engine lock is released, so a slow witness build delays no other
// engine call.
func TestNewPayloadBuildsTheWitnessAfterTheEngineLock(t *testing.T) {
	srv, stub, payload := newValidPayloadServer(t)
	engineLockFree := func() bool {
		if srv.lock.TryLock() {
			srv.lock.Unlock()
			return true
		}
		return false
	}
	var viewRan, freeInView bool
	stub.witnessView = func() error {
		viewRan, freeInView = true, engineLockFree()
		return nil
	}

	var validHash common.Hash
	var freeInOnValid bool
	status, err := srv.newPayload(t.Context(), payload, nil, nil, nil, clparams.CapellaVersion, false, func(blockHash common.Hash, _ *jsonrpc.ExecutionWitnessResult) {
		validHash, freeInOnValid = blockHash, engineLockFree()
	})
	require.NoError(t, err)
	require.Equal(t, engine_types.ValidStatus, status.Status)
	require.Equal(t, payload.BlockHash, validHash)
	require.True(t, viewRan)
	require.True(t, freeInView)
	require.True(t, freeInOnValid)
}

// The readiness wait of the witness route runs before the engine lock is taken, so a busy module does not stall a
// forkchoice update.
func TestNewPayloadWaitsForReadinessWithoutTheEngineLock(t *testing.T) {
	srv, stub, payload := newValidPayloadServer(t)
	var lockHeldInReady bool
	stub.readyFunc = func(context.Context) (bool, error) {
		if srv.lock.TryLock() {
			srv.lock.Unlock()
		} else {
			lockHeldInReady = true
		}
		return true, nil
	}

	status, err := srv.newPayload(t.Context(), payload, nil, nil, nil, clparams.CapellaVersion, false, func(common.Hash, *jsonrpc.ExecutionWitnessResult) {})
	require.NoError(t, err)
	require.Equal(t, engine_types.ValidStatus, status.Status)
	require.False(t, lockHeldInReady)
}

func TestNewPayloadRechecksRejectionsBeforeInsertion(t *testing.T) {
	for _, tc := range []struct {
		name            string
		rejectParent    bool
		removeParent    bool
		waitingToInsert bool
	}{
		{name: "block during readiness"},
		{name: "block while waiting to insert", waitingToInsert: true},
		{name: "parent while waiting to insert", rejectParent: true, waitingToInsert: true},
		{name: "parent already removed", rejectParent: true, removeParent: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, stub, payload := newValidPayloadServer(t)
			// At the reorg depth, insertion alone would return ACCEPTED.
			srv.maxReorgDepth = 1
			srv.test = true
			rejected, latestValid := payload.BlockHash, payload.ParentHash
			const reason = "forkchoice rejected header"
			wantReason := reason
			if tc.rejectParent {
				rejected, latestValid = payload.ParentHash, common.Hash{0x11}
				wantReason = fmt.Sprintf("ancestor %s rejected: %s", rejected, reason)
			}
			reject := func() {
				srv.blockDownloader.ReportBadHeader(rejected, &latestValid, reason)
				if tc.removeParent {
					stub.getHeaderFunc = nil
				}
			}
			if tc.waitingToInsert {
				stub.beforeInsert = reject
			} else {
				stub.readyFunc = func(context.Context) (bool, error) {
					reject()
					return true, nil
				}
			}
			inserted := false
			stub.insertBlocksFunc = func(context.Context, []*types.Block) (execmodule.ExecutionStatus, error) {
				inserted = true
				return execmodule.ExecutionStatusSuccess, nil
			}

			status, err := srv.NewPayloadV2(t.Context(), payload)
			require.NoError(t, err)
			require.Equal(t, engine_types.InvalidStatus, status.Status)
			require.Equal(t, &latestValid, status.LatestValidHash)
			require.EqualError(t, status.ValidationError.Error(), wantReason)
			require.False(t, inserted)
		})
	}
}

func TestNewPayloadRejectsMoreTransactionsThanGasLimitAllows(t *testing.T) {
	t.Parallel()

	const gasLimit = 4 * 16_800 // the per-transaction minimum after London
	for _, test := range []struct {
		name          string
		txCount       int
		txGasLimit    uint64
		cfg           *chain.Config
		frame         bool
		noWithdrawals bool
		nilBlobHashes bool
		prague        bool
		amsterdam     bool
		wantStatus    engine_types.EngineStatus
		wantErr       string
		wantErrCode   int
	}{
		{name: "4 txs", txCount: 4, cfg: preCancunChainConfig(), wantStatus: engine_types.SyncingStatus},
		{name: "5 txs", txCount: 5, cfg: preCancunChainConfig(), wantStatus: engine_types.InvalidStatus, wantErr: "gas limit reached: 5 transactions use at least 16800 gas each"},
		{name: "1 tx above the gas limit", txCount: 1, txGasLimit: gasLimit + 1, cfg: preCancunChainConfig(), wantStatus: engine_types.InvalidStatus, wantErr: "gas limit reached"},
		{name: "5 frame txs on Bogota", txCount: 5, cfg: allForksChainConfig(), frame: true, amsterdam: true, wantStatus: engine_types.SyncingStatus},
		{name: "6 frame txs on Bogota", txCount: 6, cfg: allForksChainConfig(), frame: true, amsterdam: true, wantStatus: engine_types.InvalidStatus, wantErr: "gas limit reached: 6 transactions use at least 12000 gas each"},
		{name: "4 txs on Prague", txCount: 4, cfg: preOsakaChainConfig(), prague: true, wantStatus: engine_types.InvalidStatus, wantErr: "gas limit reached: 4 transactions use at least 21000 gas each"},
		{name: "5 txs on Amsterdam", txCount: 5, cfg: allForksChainConfig(), amsterdam: true, wantStatus: engine_types.SyncingStatus},
		{name: "5 txs without withdrawals", txCount: 5, cfg: preCancunChainConfig(), noWithdrawals: true, wantErrCode: -32602},
		{name: "5 txs after Cancun", txCount: 5, cfg: prePragueChainConfig(), wantErrCode: -38005},
		{name: "5 txs with null blob hashes", txCount: 5, cfg: prePragueChainConfig(), nilBlobHashes: true, wantErrCode: -32602},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			if test.frame {
				test.cfg.BogotaTime = common.NewUint64(0)
			}
			to := common.Address{0x1}
			txs := make(types.Transactions, test.txCount)
			for i := range txs {
				txs[i] = &types.LegacyTx{CommonTx: types.CommonTx{Nonce: uint64(i), To: &to, GasLimit: cmp.Or(test.txGasLimit, 21_000)}}
				if test.frame {
					txs[i] = &types.FrameTransaction{
						ChainID: *test.cfg.ChainID, Nonce: uint64(i), SenderAddress: to,
						Frames: []types.Frame{{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 1_000, State: gasLimit}}},
					}
				}
			}
			header := makeParentHeader(1001)
			header.ParentHash = common.Hash{0x1}
			header.UncleHash = empty.UncleHash
			header.GasLimit = gasLimit
			header.TxHash = types.DeriveSha(txs)
			withdrawals := types.Withdrawals{}
			withdrawalsHash := types.DeriveSha(withdrawals)
			header.WithdrawalsHash = &withdrawalsHash
			if test.nilBlobHashes || test.prague || test.amsterdam {
				header.BlobGasUsed = new(uint64)
				header.ExcessBlobGas = new(uint64)
				header.ParentBeaconBlockRoot = &common.Hash{}
			}
			if test.prague || test.amsterdam {
				header.RequestsHash = (types.FlatRequests{}).Hash()
			}
			if test.amsterdam {
				balHash := empty.BlockAccessListHash
				header.BlockAccessListHash = &balHash
				header.SlotNumber = new(uint64)
			}
			block := types.NewBlockFromStorage(header.Hash(), header, txs, nil, withdrawals, nil)
			payload, err := engine_types.ExecutionPayloadFromBlock(block)
			require.NoError(t, err)
			if test.noWithdrawals {
				payload.Withdrawals = nil
			}

			stub := &stubExecutionModule{}
			downloader := engine_block_downloader.NewEngineBlockDownloader(t.Context(), log.New(), stub, nil, nil, test.cfg, ethconfig.Sync{}, nil)
			srv := NewEngineServer(log.New(), test.cfg, stub, downloader, false, false, false, true, nil, nil, 0, 0)
			srv.test = true

			var status *engine_types.PayloadStatus
			switch {
			case test.amsterdam:
				payload.BlockAccessList = &hexutil.Bytes{0xc0}
				status, err = srv.NewPayloadV5(t.Context(), payload, []common.Hash{}, header.ParentBeaconBlockRoot, []hexutil.Bytes{})
			case test.prague:
				status, err = srv.NewPayloadV4(t.Context(), payload, []common.Hash{}, header.ParentBeaconBlockRoot, []hexutil.Bytes{})
			case test.nilBlobHashes:
				status, err = srv.NewPayloadV3(t.Context(), payload, nil, header.ParentBeaconBlockRoot)
			default:
				status, err = srv.NewPayloadV2(t.Context(), payload)
			}
			if test.wantErrCode != 0 {
				var rpcErr rpc.Error
				require.ErrorAs(t, err, &rpcErr)
				require.Equal(t, test.wantErrCode, rpcErr.ErrorCode())
				return
			}
			require.NoError(t, err)
			require.Equal(t, test.wantStatus, status.Status)
			if test.wantErr != "" {
				require.EqualError(t, status.ValidationError.Error(), test.wantErr)
			}
		})
	}
}

// testRegisteredTxType decodes like a blob transaction, so a test can tell whether its blob hashes are counted.
const testRegisteredTxType = 0x7d

var registerTestTxType = sync.OnceFunc(func() {
	types.RegisterTxType(testRegisteredTxType, types.TxTypeSpec{New: func() types.Transaction { return &types.BlobTx{} }})
})

// A payload with more transactions than its gas limit allows is INVALID. Once its block hash and blob hashes are
// checked, it reports its latest valid ancestor like a blob block error, and caches the rejection.
func TestNewPayloadGasLimitRejectionReportsLatestValidAncestor(t *testing.T) {
	t.Parallel()
	registerTestTxType()

	const gasLimit = 21_000                                         // one transaction fits, two do not
	gasLimitErr := "gas limit reached: 2 transactions use at least" // 16800 gas before Prague, 21000 after
	parent := makeParentHeader(1000)
	parent.Number.SetUint64(1000)
	parentHash := parent.Hash()
	to := common.Address{0x1}
	blobHash := common.Hash{kzg.BlobCommitmentVersionKZG, 0x1}
	// payload builds a two-transaction payload. On Prague the second transaction carries one blob.
	payload := func(t *testing.T, prague bool, raw []hexutil.Bytes) (*engine_types.ExecutionPayload, *types.Header) {
		txs := types.Transactions{&types.LegacyTx{CommonTx: types.CommonTx{To: &to, GasLimit: 21_000}}}
		if prague {
			txs = append(txs, &types.BlobTx{
				DynamicFeeTransaction: types.DynamicFeeTransaction{CommonTx: types.CommonTx{Nonce: 1, To: &to, GasLimit: 21_000}},
				BlobVersionedHashes:   []common.Hash{blobHash},
			})
		} else {
			txs = append(txs, &types.LegacyTx{CommonTx: types.CommonTx{Nonce: 1, To: &to, GasLimit: 21_000}})
		}
		header := makeParentHeader(1001)
		header.Number.SetUint64(1001)
		header.ParentHash = parentHash
		header.UncleHash = empty.UncleHash
		header.GasLimit = gasLimit
		header.TxHash = types.DeriveSha(txs)
		withdrawals := types.Withdrawals{}
		withdrawalsHash := types.DeriveSha(withdrawals)
		header.WithdrawalsHash = &withdrawalsHash
		if prague {
			header.BlobGasUsed = common.NewUint64(misc.GetBlobGasUsed(1))
			header.ExcessBlobGas = new(uint64)
			header.ParentBeaconBlockRoot = &common.Hash{}
			header.RequestsHash = (types.FlatRequests{}).Hash()
		}
		block := types.NewBlockFromStorage(header.Hash(), header, txs, nil, withdrawals, nil)
		p, err := engine_types.ExecutionPayloadFromBlock(block)
		require.NoError(t, err)
		if raw != nil {
			p.Transactions = raw
			binary := make([][]byte, len(raw))
			for i := range raw {
				binary[i] = raw[i]
			}
			header.TxHash = types.DeriveSha(types.BinaryTransactions(binary))
			p.BlockHash = types.RlpHash(header) // Hash() would return the hash cached above
		}
		return p, header
	}
	newPayload := func(srv *EngineServer, p *engine_types.ExecutionPayload, header *types.Header, prague bool, blobHashes []common.Hash) (*engine_types.PayloadStatus, error) {
		if prague {
			return srv.NewPayloadV4(context.Background(), p, blobHashes, header.ParentBeaconBlockRoot, []hexutil.Bytes{})
		}
		return srv.NewPayloadV2(context.Background(), p)
	}
	validParent := func() *stubExecutionModule {
		return &stubExecutionModule{
			getHeaderFunc:   getHeaderReturning(parentHash, parent),
			isValidatedFunc: func(hash common.Hash) bool { return hash == parentHash },
		}
	}
	marshal := func(txn types.Transaction) hexutil.Bytes {
		var buf bytes.Buffer
		require.NoError(t, txn.MarshalBinary(&buf))
		return buf.Bytes()
	}
	legacy := func(nonce, gas uint64) hexutil.Bytes {
		return marshal(&types.LegacyTx{CommonTx: types.CommonTx{Nonce: nonce, To: &to, GasLimit: gas}})
	}
	overflowingFrame := marshal(&types.FrameTransaction{Nonce: 1, SenderAddress: to, Frames: []types.Frame{
		{Mode: types.FrameSender, Limits: mdgas.MdGas{Execution: math.MaxUint64}},
		{Mode: types.FrameSender, Limits: mdgas.MdGas{Execution: 1}},
	}})
	registeredBlob := marshal(&types.BlobTx{
		DynamicFeeTransaction: types.DynamicFeeTransaction{CommonTx: types.CommonTx{Nonce: 1, To: &to, GasLimit: 21_000}},
		BlobVersionedHashes:   []common.Hash{blobHash},
	})
	registeredBlob[0] = testRegisteredTxType
	nonceList := hexutil.Bytes{0xc9, 0xc0, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80}

	for _, test := range []struct {
		name            string
		prague          bool
		blobHashes      []common.Hash
		raw             []hexutil.Bytes // replaces the payload's transactions, keeping the block hash right
		wrongBlockHash  bool
		module          func() *stubExecutionModule
		badParent       *common.Hash // caches the parent as bad with this latest valid ancestor
		wantErr         string
		wantLatestValid *common.Hash
		wantCached      bool
	}{
		{name: "validated parent", module: validParent, wantErr: gasLimitErr, wantLatestValid: &parentHash, wantCached: true},
		{name: "parent awaiting validation", module: func() *stubExecutionModule {
			return &stubExecutionModule{getHeaderFunc: getHeaderReturning(parentHash, parent)}
		}, wantErr: gasLimitErr, wantCached: true},
		{name: "unknown parent", module: func() *stubExecutionModule { return &stubExecutionModule{} }, wantErr: gasLimitErr, wantCached: true},
		{name: "known bad parent", module: func() *stubExecutionModule { return &stubExecutionModule{} }, badParent: &common.Hash{0x9}, wantErr: gasLimitErr, wantLatestValid: &common.Hash{0x9}, wantCached: true},
		{name: "wrong block hash", module: validParent, wrongBlockHash: true, wantErr: "invalid block hash"},
		{name: "blob hashes on Prague", prague: true, blobHashes: []common.Hash{blobHash}, module: validParent, wantErr: gasLimitErr, wantLatestValid: &parentHash, wantCached: true},
		{name: "wrong blob hash on Prague", prague: true, blobHashes: []common.Hash{{kzg.BlobCommitmentVersionKZG, 0x2}}, module: validParent, wantErr: misc.ErrMismatchBlobHashes.Error(), wantCached: true},
		{name: "missing blob hash on Prague", prague: true, blobHashes: []common.Hash{}, module: validParent, wantErr: misc.ErrMismatchBlobHashes.Error(), wantCached: true},
		{name: "extra expected blob hash on Prague", prague: true, blobHashes: []common.Hash{blobHash, {kzg.BlobCommitmentVersionKZG, 0x2}}, module: validParent, wantErr: misc.ErrMismatchBlobHashes.Error(), wantCached: true},
		{name: "transaction over the block gas limit", raw: []hexutil.Bytes{legacy(0, 1_000_000), legacy(1, 1_000_000)}, module: validParent, wantErr: gasLimitErr, wantLatestValid: &parentHash, wantCached: true},
		{name: "registered transaction type on Prague", prague: true, blobHashes: []common.Hash{blobHash}, raw: []hexutil.Bytes{legacy(0, 21_000), registeredBlob}, module: validParent, wantErr: gasLimitErr, wantLatestValid: &parentHash, wantCached: true},
		{name: "registered transaction blob hash on Prague", prague: true, blobHashes: []common.Hash{}, raw: []hexutil.Bytes{legacy(0, 21_000), registeredBlob}, module: validParent, wantErr: misc.ErrMismatchBlobHashes.Error(), wantCached: true},
		{name: "empty transaction", raw: []hexutil.Bytes{{}, {}}, module: validParent, wantErr: "short input"},
		{name: "empty legacy list", raw: []hexutil.Bytes{{0xc0}, {0xc0}}, module: validParent, wantErr: "short input"},
		{name: "empty dynamic fee transaction", raw: []hexutil.Bytes{{types.DynamicFeeTxType, 0xc0}, {types.DynamicFeeTxType, 0xc0}}, module: validParent, wantErr: rlp.EOL.Error()},
		{name: "empty access list transaction", raw: []hexutil.Bytes{{types.AccessListTxType, 0xc0}, {types.AccessListTxType, 0xc0}}, module: validParent, wantErr: rlp.EOL.Error()},
		{name: "legacy nonce as a list", raw: []hexutil.Bytes{nonceList, nonceList}, module: validParent, wantErr: rlp.ErrExpectedString.Error()},
		{name: "frame gas limits overflow", raw: []hexutil.Bytes{legacy(0, 21_000), overflowingFrame}, module: validParent, wantErr: "frame gas limit overflow"},
		{name: "typed transaction as RLP string", raw: []hexutil.Bytes{{0x81, 0x02}, {0x81, 0x02}}, module: validParent, wantErr: "typed txn marshalled as RLP string"},
		{name: "unknown transaction type", raw: []hexutil.Bytes{{0x7e, 0xc0}, {0x7e, 0xc0}}, module: validParent, wantErr: "transaction type not supported"},
		{name: "malformed blob transaction on Prague", prague: true, blobHashes: []common.Hash{blobHash}, raw: []hexutil.Bytes{{0xc9, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80}, {types.BlobTxType, 0xc0}}, module: validParent, wantErr: "rlp"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			cfg := preCancunChainConfig()
			if test.prague {
				cfg = preOsakaChainConfig()
			}
			p, header := payload(t, test.prague, test.raw)
			if test.wrongBlockHash {
				p.BlockHash = common.Hash{0x2}
			}
			stub := test.module()
			srv := newBlobValidationTestServer(t, cfg, stub)
			srv.test = true
			var purged []common.Hash
			stub.scheduleBadBlockPurge = func(hash common.Hash, _ uint64) {
				_, bad := srv.blockDownloader.BadHeader(hash)
				require.True(t, bad, "purge scheduled before the rejection was cached")
				purged = append(purged, hash)
			}
			if test.badParent != nil {
				srv.blockDownloader.ReportBadHeader(parentHash, test.badParent, "invalid parent")
			}
			status, err := newPayload(srv, p, header, test.prague, test.blobHashes)
			require.NoError(t, err)
			require.Equal(t, engine_types.InvalidStatus, status.Status)
			require.ErrorContains(t, status.ValidationError.Error(), test.wantErr)
			require.Equal(t, test.wantLatestValid, status.LatestValidHash)
			entry, bad := srv.blockDownloader.BadHeader(p.BlockHash)
			require.Equal(t, test.wantCached, bad)
			if test.wantCached {
				require.Contains(t, entry.ValidationErr, gasLimitErr)
				require.Equal(t, []common.Hash{p.BlockHash}, purged)
			} else {
				require.Empty(t, purged)
			}
		})
	}

	t.Run("parent validated after the rejection", func(t *testing.T) {
		t.Parallel()

		stub := &stubExecutionModule{getHeaderFunc: getHeaderReturning(parentHash, parent)}
		p, header := payload(t, false, nil)
		srv := newBlobValidationTestServer(t, preCancunChainConfig(), stub)
		srv.test = true
		status, err := newPayload(srv, p, header, false, nil)
		require.NoError(t, err)
		require.Nil(t, status.LatestValidHash)

		stub.isValidatedFunc = func(hash common.Hash) bool { return hash == parentHash }
		fcu, err := srv.ForkchoiceUpdatedV2(context.Background(), &engine_types.ForkChoiceState{HeadHash: p.BlockHash}, nil)
		require.NoError(t, err)
		require.Equal(t, engine_types.InvalidStatus, fcu.PayloadStatus.Status)
		require.Equal(t, &parentHash, fcu.PayloadStatus.LatestValidHash)
	})
}

// On Amsterdam, a payload over its gas limit whose block access list is only over the item limit that the gas limit
// sets reports its latest valid ancestor. A list that is also malformed keeps a null latestValidHash.
func TestNewPayloadV5GasLimitRejectionWithBlockAccessListOverItemLimit(t *testing.T) {
	t.Parallel()

	parent := makeParentHeader(1000)
	parent.Number.SetUint64(1000)
	parentHash := parent.Hash()
	to := common.Address{0x1}
	for _, test := range []struct {
		name            string
		bal             types.BlockAccessList
		wantErr         string
		wantLatestValid *common.Hash
	}{
		{name: "valid list", bal: types.BlockAccessList{{Address: common.Address{1}}}, wantErr: "gas limit reached: 1 transactions", wantLatestValid: &parentHash},
		{name: "unsorted accounts", bal: types.BlockAccessList{{Address: common.Address{2}}, {Address: common.Address{1}}}, wantErr: "account addresses must be strictly increasing"},
		{name: "index beyond the transactions", bal: types.BlockAccessList{{Address: common.Address{1}, BalanceChanges: []*types.BalanceChange{{Index: 3}}}}, wantErr: "exceeds len(transactions)+1"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			raw, err := types.EncodeBlockAccessListBytes(test.bal)
			require.NoError(t, err)
			txs := types.Transactions{&types.LegacyTx{CommonTx: types.CommonTx{To: &to, GasLimit: 21_000}}}
			header := makeParentHeader(1001)
			header.Number.SetUint64(1001)
			header.ParentHash = parentHash
			header.UncleHash = empty.UncleHash
			header.GasLimit = 1 // no transaction fits, and no block access list item
			header.TxHash = types.DeriveSha(txs)
			withdrawals := types.Withdrawals{}
			withdrawalsHash := types.DeriveSha(withdrawals)
			header.WithdrawalsHash = &withdrawalsHash
			header.BlobGasUsed = new(uint64)
			header.ExcessBlobGas = new(uint64)
			header.ParentBeaconBlockRoot = &common.Hash{}
			header.RequestsHash = (types.FlatRequests{}).Hash()
			balHash := crypto.Keccak256Hash(raw)
			header.BlockAccessListHash = &balHash
			header.SlotNumber = new(uint64)
			block := types.NewBlockFromStorage(header.Hash(), header, txs, nil, withdrawals, nil)
			payload, err := engine_types.ExecutionPayloadFromBlock(block)
			require.NoError(t, err)
			balBytes := hexutil.Bytes(raw)
			payload.BlockAccessList = &balBytes

			srv := newBlobValidationTestServer(t, allForksChainConfig(), &stubExecutionModule{
				getHeaderFunc:   getHeaderReturning(parentHash, parent),
				isValidatedFunc: func(hash common.Hash) bool { return hash == parentHash },
			})
			srv.test = true
			status, err := srv.NewPayloadV5(t.Context(), payload, []common.Hash{}, header.ParentBeaconBlockRoot, []hexutil.Bytes{})
			require.NoError(t, err)
			require.Equal(t, engine_types.InvalidStatus, status.Status)
			require.ErrorContains(t, status.ValidationError.Error(), test.wantErr)
			require.Equal(t, test.wantLatestValid, status.LatestValidHash)
		})
	}
}

func TestNewPayloadOverBlobLimit(t *testing.T) {
	t.Parallel()

	cfg := prePragueChainConfig()
	parent := makeParentHeader(1000)
	parent.Number.SetUint64(99)
	header := makeParentHeader(1001)
	header.ParentHash = parent.Hash()
	blobHashes := make([]common.Hash, cfg.GetMaxBlobsPerBlock(header.Time)+1)
	for i := range blobHashes {
		blobHashes[i] = common.Hash{kzg.BlobCommitmentVersionKZG, byte(i)}
	}
	txs := types.Transactions{&types.BlobTx{
		DynamicFeeTransaction: types.DynamicFeeTransaction{
			CommonTx: types.CommonTx{GasLimit: 21_000, To: &common.Address{0x1}},
			ChainID:  *uint256.NewInt(1),
			TipCap:   *uint256.NewInt(1),
			FeeCap:   *uint256.NewInt(1),
		},
		MaxFeePerBlobGas:    *uint256.NewInt(1),
		BlobVersionedHashes: blobHashes,
	}}
	header.BlobGasUsed = common.NewUint64(misc.GetBlobGasUsed(len(blobHashes)))
	header.ExcessBlobGas = new(uint64)
	header.ParentBeaconBlockRoot = &common.Hash{}
	block := types.NewBlock(header, txs, nil, nil, types.Withdrawals{}, nil)
	payload, err := engine_types.ExecutionPayloadFromBlock(block)
	require.NoError(t, err)
	t.Run("validated noncanonical parent", func(t *testing.T) {
		stub := &stubExecutionModule{
			getHeaderFunc:   getHeaderReturning(header.ParentHash, parent),
			isValidatedFunc: func(hash common.Hash) bool { return hash == header.ParentHash },
		}
		srv := newBlobValidationTestServer(t, cfg, stub)
		status, err := srv.NewPayloadV3(t.Context(), payload, blobHashes, header.ParentBeaconBlockRoot)
		require.NoError(t, err)
		require.Equal(t, engine_types.InvalidStatus, status.Status)
		require.Equal(t, &header.ParentHash, status.LatestValidHash)
		require.EqualError(t, status.ValidationError.Error(), misc.ErrMaxBlobGasUsed.Error())
		require.True(t, srv.isKnownBadBlock(payload.BlockHash))

		wrongLastHash := slices.Clone(blobHashes)
		wrongLastHash[len(wrongLastHash)-1][1] ^= 1
		for _, tc := range []struct {
			name   string
			hashes []common.Hash
		}{
			{"missing last hash", blobHashes[:len(blobHashes)-1]},
			{"wrong last hash", wrongLastHash},
		} {
			t.Run(tc.name, func(t *testing.T) {
				srv := newBlobValidationTestServer(t, cfg, stub)
				status, err := srv.NewPayloadV3(t.Context(), payload, tc.hashes, header.ParentBeaconBlockRoot)
				require.NoError(t, err)
				require.Equal(t, engine_types.InvalidStatus, status.Status)
				require.Nil(t, status.LatestValidHash)
				require.EqualError(t, status.ValidationError.Error(), misc.ErrMismatchBlobHashes.Error())
				entry, bad := srv.blockDownloader.BadHeader(block.Hash())
				require.True(t, bad)
				require.Equal(t, misc.ErrMaxBlobGasUsed.Error(), entry.ValidationErr)
			})
		}
	})
	t.Run("stored parent awaiting validation", func(t *testing.T) {
		stub := &stubExecutionModule{getHeaderFunc: getHeaderReturning(header.ParentHash, parent)}
		srv := newBlobValidationTestServer(t, cfg, stub)
		status, err := srv.NewPayloadV3(t.Context(), payload, blobHashes, header.ParentBeaconBlockRoot)
		require.NoError(t, err)
		require.Equal(t, engine_types.InvalidStatus, status.Status)
		require.Nil(t, status.LatestValidHash)

		stub.isValidatedFunc = func(hash common.Hash) bool { return hash == header.ParentHash }
		fcu, err := srv.ForkchoiceUpdatedV3(t.Context(), &engine_types.ForkChoiceState{HeadHash: payload.BlockHash}, nil)
		require.NoError(t, err)
		require.Equal(t, engine_types.InvalidStatus, fcu.PayloadStatus.Status)
		require.Equal(t, &header.ParentHash, fcu.PayloadStatus.LatestValidHash)
	})

	srv := newBlobValidationTestServer(t, cfg, &stubExecutionModule{})
	srv.blockDownloader.ReportBadHeader(header.ParentHash, nil, "invalid block")
	srv.test = true

	status, err := srv.NewPayloadV3(t.Context(), payload, blobHashes, header.ParentBeaconBlockRoot)
	require.NoError(t, err)
	require.Equal(t, engine_types.InvalidStatus, status.Status)
	require.Nil(t, status.LatestValidHash)
	require.EqualError(t, status.ValidationError.Error(), misc.ErrMaxBlobGasUsed.Error())
	entry, bad := srv.blockDownloader.BadHeader(block.Hash())
	require.True(t, bad)
	require.Equal(t, misc.ErrMaxBlobGasUsed.Error(), entry.ValidationErr)
}

func TestNewPayloadBlobGasRejectionCachesBeforeCleanup(t *testing.T) {
	t.Parallel()

	header := makeParentHeader(1001)
	header.ParentHash = common.Hash{0x42}
	header.BlobGasUsed = common.NewUint64(misc.GetBlobGasUsed(1))
	header.ExcessBlobGas = new(uint64)
	header.ParentBeaconBlockRoot = new(common.Hash)
	block := types.NewBlock(header, nil, nil, nil, types.Withdrawals{}, nil)
	payload, err := engine_types.ExecutionPayloadFromBlock(block)
	require.NoError(t, err)

	t.Run("hash mismatch caches the block before scheduling cleanup", func(t *testing.T) {
		stub := &stubExecutionModule{
			isCanonicalHashFunc: func(context.Context, common.Hash) (bool, error) {
				t.Error("unexpected ancestor lookup for a hash mismatch")
				return false, nil
			},
		}
		srv := newBlobValidationTestServer(t, prePragueChainConfig(), stub)
		var scheduled []common.Hash
		stub.scheduleBadBlockPurge = func(hash common.Hash, number uint64) {
			scheduled = append(scheduled, hash)
			require.Equal(t, header.Number.Uint64(), number)
			entry, bad := srv.blockDownloader.BadHeader(hash)
			require.True(t, bad)
			require.Contains(t, entry.ValidationErr, "blobGasUsed")
		}
		status, err := srv.NewPayloadV3(t.Context(), payload, []common.Hash{{0x01}}, header.ParentBeaconBlockRoot)
		require.NoError(t, err)
		require.Equal(t, engine_types.InvalidStatus, status.Status)
		require.EqualError(t, status.ValidationError.Error(), misc.ErrMismatchBlobHashes.Error())
		require.Nil(t, status.LatestValidHash)
		require.Equal(t, []common.Hash{payload.BlockHash}, scheduled)
	})

	lookupErr := errors.New("parent lookup failed")
	stub := &stubExecutionModule{isCanonicalHashFunc: func(_ context.Context, hash common.Hash) (bool, error) {
		require.Equal(t, header.ParentHash, hash)
		return false, lookupErr
	}}
	srv := newBlobValidationTestServer(t, prePragueChainConfig(), stub)

	var scheduled []common.Hash
	stub.scheduleBadBlockPurge = func(hash common.Hash, _ uint64) {
		require.True(t, srv.isKnownBadBlock(hash))
		scheduled = append(scheduled, hash)
	}
	status, err := srv.NewPayloadV3(t.Context(), payload, []common.Hash{}, header.ParentBeaconBlockRoot)
	require.ErrorIs(t, err, lookupErr)
	require.Nil(t, status)

	require.Equal(t, []common.Hash{payload.BlockHash}, scheduled)
	srv.blockDownloader.ReportBadHeader(payload.BlockHash, new(common.Hash), "invalid blob gas")
	status, err = srv.NewPayloadV3(t.Context(), payload, []common.Hash{}, header.ParentBeaconBlockRoot)
	require.NoError(t, err)
	require.Equal(t, engine_types.InvalidStatus, status.Status)
	require.Equal(t, new(common.Hash), status.LatestValidHash)
	require.ErrorContains(t, status.ValidationError.Error(), "blobGasUsed")
	require.Equal(t, []common.Hash{payload.BlockHash, payload.BlockHash}, scheduled)
}

func TestKnownBadPayloadWithoutStoredHeader(t *testing.T) {
	t.Parallel()

	srv, stub, payload := newValidPayloadServer(t)
	srv.blockDownloader.ReportBadHeader(payload.BlockHash, nil, "invalid block")
	lookupErr := errors.New("parent lookup failed")
	stub.isCanonicalHashFunc = func(_ context.Context, hash common.Hash) (bool, error) {
		require.Equal(t, payload.ParentHash, hash)
		return false, lookupErr
	}

	state := &engine_types.ForkChoiceState{HeadHash: payload.BlockHash}
	fcu, err := srv.ForkchoiceUpdatedV2(t.Context(), state, nil)
	require.NoError(t, err)
	require.Equal(t, engine_types.InvalidStatus, fcu.PayloadStatus.Status)
	require.Nil(t, fcu.PayloadStatus.LatestValidHash)

	status, err := srv.NewPayloadV2(t.Context(), payload)
	require.ErrorIs(t, err, lookupErr)
	require.Nil(t, status)

	stub.isCanonicalHashFunc = nil
	stub.isValidatedFunc = func(hash common.Hash) bool { return hash == payload.ParentHash }
	getHeader := stub.getHeaderFunc
	headerErr := errors.New("parent header read failed")
	stub.getHeaderFunc = func(ctx context.Context, hash *common.Hash, number *uint64) (*types.Header, error) {
		if common.Deref(hash) == payload.ParentHash {
			return nil, headerErr
		}
		return getHeader(ctx, hash, number)
	}
	_, err = srv.ForkchoiceUpdatedV2(t.Context(), state, nil)
	require.ErrorIs(t, err, headerErr)

	// The validation cache evicts the parent before its header is available again.
	stub.isValidatedFunc = nil
	_, err = srv.ForkchoiceUpdatedV2(t.Context(), state, nil)
	require.ErrorIs(t, err, headerErr)

	stub.getHeaderFunc = getHeader
	status, err = srv.NewPayloadV2(t.Context(), payload)
	require.NoError(t, err)
	require.Equal(t, engine_types.InvalidStatus, status.Status)
	require.Equal(t, &payload.ParentHash, status.LatestValidHash)
	require.EqualError(t, status.ValidationError.Error(), "invalid block")
}

func TestBadDescendantsRefreshLatestValidHash(t *testing.T) {
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(&types.Genesis{Config: preCancunChainConfig()}))
	chain, err := m.GenerateChain(4, nil)
	require.NoError(t, err)
	ancestor, rejected, child, grandchild := chain.Blocks[0], chain.Blocks[1], chain.Blocks[2], chain.Blocks[3]
	srv := newEngineServerWithReorgDepth(t, m, m.ExecModule, 2)
	srv.blockDownloader.ReportBadHeaderWithParent(rejected.Hash(), ancestor.Hash(), engine_block_downloader.ValidAncestor{}, "invalid block")

	status := newPayloadV2(t, srv, child)
	require.Equal(t, engine_types.InvalidStatus, status.Status)
	require.Nil(t, status.LatestValidHash)
	status = forkchoiceV2AndWait(t, srv, child.Hash())
	require.Equal(t, engine_types.InvalidStatus, status.Status)
	require.Nil(t, status.LatestValidHash)
	require.Equal(t, engine_types.ValidStatus, newPayloadV2(t, srv, ancestor).Status)

	// Refreshing the child first would let the grandchild reuse its parent's cached answer.
	status = newPayloadV2(t, srv, grandchild)
	require.Equal(t, engine_types.InvalidStatus, status.Status)
	require.Equal(t, new(ancestor.Hash()), status.LatestValidHash)

	status = forkchoiceV2AndWait(t, srv, child.Hash())
	require.Equal(t, engine_types.InvalidStatus, status.Status)
	require.Equal(t, new(ancestor.Hash()), status.LatestValidHash)
}

func TestForkchoiceRefreshesLatestValidHashAcrossUncachedParent(t *testing.T) {
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(&types.Genesis{Config: preCancunChainConfig()}))
	chain, err := m.GenerateChain(4, nil)
	require.NoError(t, err)
	ancestor, rejected, intermediate, head := chain.Blocks[0], chain.Blocks[1], chain.Blocks[2], chain.Blocks[3]
	srv := newEngineServerWithReorgDepth(t, m, m.ExecModule, 2)
	srv.blockDownloader.ReportBadHeaderWithParent(rejected.Hash(), ancestor.Hash(), engine_block_downloader.ValidAncestor{}, "invalid block")

	require.NoError(t, m.DB.Update(t.Context(), func(tx kv.RwTx) error {
		if err := rawdb.WriteBlock(tx, intermediate); err != nil {
			return err
		}
		return rawdb.WriteBlock(tx, head)
	}))
	// The first call walks the stored headers to the rejected block. The second uses the cached head.
	for range 2 {
		status := forkchoiceV2AndWait(t, srv, head.Hash())
		require.Equal(t, engine_types.InvalidStatus, status.Status)
		require.Nil(t, status.LatestValidHash)
	}

	require.Equal(t, engine_types.ValidStatus, newPayloadV2(t, srv, ancestor).Status)
	status := forkchoiceV2AndWait(t, srv, head.Hash())
	require.Equal(t, engine_types.InvalidStatus, status.Status)
	require.Equal(t, new(ancestor.Hash()), status.LatestValidHash)
}

func TestForkchoiceRetriesDownloadedAncestorLookup(t *testing.T) {
	m := execmoduletester.New(t,
		execmoduletester.WithGenesisSpec(&types.Genesis{Config: preCancunChainConfig(), Difficulty: uint256.NewInt(1)}),
		execmoduletester.WithLoopBlockLimit(2),
	)
	chain, err := m.GenerateChain(4, nil)
	require.NoError(t, err)
	// Execution rejects the first batch before the downloader reaches the requested head.
	batchTip, requested, payloadTip := chain.Blocks[1], chain.Blocks[2], chain.Blocks[3]
	readErr := errors.New("temporary header read failure")

	for _, tc := range []struct {
		name      string
		ancestor  *types.Block
		headerErr error
		want      common.Hash
	}{
		{"proof of stake parent read error", chain.Blocks[0], readErr, chain.Blocks[0].Hash()},
		{"proof of work ancestor header missing", m.Genesis, nil, common.Hash{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ancestorHash := tc.ancestor.Hash()
			var headerAvailable atomic.Bool
			stub := &stubExecutionModule{
				validateChainBlockFunc: func(context.Context, *types.Block) (execmodule.ValidationResult, error) {
					return execmodule.ValidationResult{ValidationStatus: execmodule.ExecutionStatusBadBlock, LatestValidHash: ancestorHash, ValidationError: "invalid block"}, nil
				},
				getHeaderFunc: func(_ context.Context, hash *common.Hash, _ *uint64) (*types.Header, error) {
					if hash == nil || *hash != ancestorHash {
						return nil, nil
					}
					if !headerAvailable.Load() {
						return nil, tc.headerErr
					}
					return tc.ancestor.HeaderNoCopy(), nil
				},
			}
			srv := newDownloadingEngineServer(t, m, stub, chain.Blocks)
			download := func(tip *types.Block, trigger engine_block_downloader.Trigger) {
				t.Helper()
				require.True(t, srv.blockDownloader.StartDownloading(requested.Hash(), tip, trigger))
				require.Eventually(t, func() bool { return srv.blockDownloader.Status() == engine_block_downloader.Idle }, 5*time.Second, time.Millisecond)
			}
			download(nil, engine_block_downloader.FcuTrigger)
			download(payloadTip, engine_block_downloader.NewPayloadTrigger)

			resp, err := srv.ForkchoiceUpdatedV2(t.Context(), &engine_types.ForkChoiceState{HeadHash: requested.Hash()}, nil)
			if tc.headerErr != nil {
				require.ErrorIs(t, err, tc.headerErr)
			} else {
				require.NoError(t, err)
				require.Equal(t, engine_types.InvalidStatus, resp.PayloadStatus.Status)
				require.Nil(t, resp.PayloadStatus.LatestValidHash)
			}

			headerAvailable.Store(true)
			for _, block := range []*types.Block{batchTip, requested, payloadTip} {
				require.True(t, srv.isKnownBadBlock(block.Hash()))
				resp, err := srv.ForkchoiceUpdatedV2(t.Context(), &engine_types.ForkChoiceState{HeadHash: block.Hash()}, nil)
				require.NoError(t, err)
				require.Equal(t, engine_types.InvalidStatus, resp.PayloadStatus.Status)
				require.Equal(t, &tc.want, resp.PayloadStatus.LatestValidHash)
			}
		})
	}
}

func TestNewPayloadInvalidBlockNumberWithStoredParent(t *testing.T) {
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(&types.Genesis{Config: preCancunChainConfig()}))
	chain, err := m.GenerateChain(2, func(int, *blockgen.BlockGen) {})
	require.NoError(t, err)
	parent := chain.Blocks[0]
	child := withHeaderChange(chain.Blocks[1], func(h *types.Header) { h.Number.AddUint64(&h.Number, 1) })
	srv := newEngineServerWithReorgDepth(t, m, m.ExecModule, 2)
	require.NoError(t, srv.chainRW.InsertBlocks(t.Context(), []*types.Block{parent}))

	status := newPayloadV2(t, srv, child)
	require.Equal(t, engine_types.InvalidStatus, status.Status)
	require.EqualError(t, status.ValidationError.Error(), "invalid block number")
	require.Nil(t, status.LatestValidHash)

	status = newPayloadV2(t, srv, parent)
	require.Equal(t, engine_types.ValidStatus, status.Status)
	require.Equal(t, new(parent.Hash()), status.LatestValidHash)
	status = forkchoiceV2AndWait(t, srv, child.Hash())
	require.Equal(t, engine_types.InvalidStatus, status.Status)
	require.Equal(t, new(parent.Hash()), status.LatestValidHash)
	status = newPayloadV2(t, srv, child)
	require.Equal(t, engine_types.InvalidStatus, status.Status)
	require.Equal(t, new(parent.Hash()), status.LatestValidHash)
}

type failingPurgeDB struct {
	*temporal.DB
	failNextWrite atomic.Bool
}

func (db *failingPurgeDB) wrap(store kv.TemporalRwDB) kv.TemporalRwDB {
	db.DB = store.(*temporal.DB)
	return db
}

func (db *failingPurgeDB) UpdateNosync(ctx context.Context, f func(kv.RwTx) error) error {
	if db.failNextWrite.Swap(false) {
		return errors.New("bad block cleanup failed")
	}
	return db.DB.UpdateNosync(ctx, f)
}

func TestNewPayloadBlobGasRejectionHidesStoredBody(t *testing.T) {
	var db failingPurgeDB
	m := execmoduletester.New(t,
		execmoduletester.WithGenesisSpec(&types.Genesis{Config: prePragueChainConfig(), Difficulty: uint256.NewInt(1)}),
		execmoduletester.WithExecModuleDBWrap(db.wrap))
	blocks, err := m.GenerateChain(2, func(int, *blockgen.BlockGen) {})
	require.NoError(t, err)
	valid := blocks.Blocks[0]
	invalid := withHeaderChange(valid, func(h *types.Header) { h.BlobGasUsed = common.NewUint64(misc.GetBlobGasUsed(1)) })
	srv := newEngineServerWithReorgDepth(t, m, m.ExecModule, 2)
	// A downloaded block can be in the database, in the insertion overlay, or both.
	require.NoError(t, m.DB.Update(t.Context(), func(tx kv.RwTx) error {
		return rawdb.WriteBlock(tx, invalid)
	}))
	require.NoError(t, srv.chainRW.InsertBlocks(t.Context(), []*types.Block{valid, invalid}))

	submit := func(t *testing.T, block *types.Block, expectedHashes []common.Hash) *engine_types.PayloadStatus {
		t.Helper()
		payload, err := engine_types.ExecutionPayloadFromBlock(block)
		require.NoError(t, err)
		status, err := srv.NewPayloadV3(t.Context(), payload, expectedHashes, block.HeaderNoCopy().ParentBeaconBlockRoot)
		require.NoError(t, err)
		return status
	}

	t.Run("hash-list mismatch keeps the body available", func(t *testing.T) {
		status := submit(t, valid, []common.Hash{{0x01}})
		require.Equal(t, engine_types.InvalidStatus, status.Status)
		require.Nil(t, status.LatestValidHash)
		m.ExecModule.Drain()
		requireBodiesServedByHash(t, srv, []bool{true}, valid.Hash())
	})

	t.Run("invalid versioned hash and incorrect blob gas remove the stored body", func(t *testing.T) {
		hashes := []common.Hash{{0x02}}
		blobTx := &types.BlobTx{
			DynamicFeeTransaction: types.DynamicFeeTransaction{CommonTx: types.CommonTx{GasLimit: 21_000, To: &common.Address{1}}},
			BlobVersionedHashes:   hashes,
		}
		block := types.NewBlock(valid.HeaderNoCopy(), types.Transactions{blobTx}, nil, nil, valid.Withdrawals(), nil)
		require.NotEqual(t, blobTx.GetBlobGas(), *block.HeaderNoCopy().BlobGasUsed)
		require.NoError(t, m.DB.Update(t.Context(), func(tx kv.RwTx) error { return rawdb.WriteBlock(tx, block) }))

		status := submit(t, block, hashes)
		require.Equal(t, engine_types.InvalidStatus, status.Status)
		require.EqualError(t, status.ValidationError.Error(), misc.ErrInvalidVersionedHash.Error())
		require.Equal(t, new(common.Hash), status.LatestValidHash)

		m.ExecModule.Drain()
		fresh := newEngineServerWithReorgDepth(t, m, m.ExecModule, 2)
		requireBodiesServedByHash(t, fresh, []bool{false}, block.Hash())

		resp, err := srv.ForkchoiceUpdatedV3(t.Context(), &engine_types.ForkChoiceState{HeadHash: block.Hash()}, nil)
		require.NoError(t, err)
		require.Equal(t, engine_types.InvalidStatus, resp.PayloadStatus.Status)
		require.Equal(t, new(common.Hash), resp.PayloadStatus.LatestValidHash)
		require.Equal(t, resp.PayloadStatus.LatestValidHash, submit(t, block, hashes).LatestValidHash)

		kzgHash := types.KZGCommitment{0xc0}.ComputeVersionedHash()
		status = submit(t, block, []common.Hash{kzgHash})
		require.Equal(t, engine_types.InvalidStatus, status.Status)
		require.EqualError(t, status.ValidationError.Error(), misc.ErrMismatchBlobHashes.Error())
		require.Nil(t, status.LatestValidHash, "a list mismatch requires null even with a known ancestor")
		m.ExecModule.Drain()
	})

	t.Run("blob-gas mismatch hides the body even if cleanup needs a retry", func(t *testing.T) {
		db.failNextWrite.Store(true)
		status := submit(t, invalid, []common.Hash{})
		require.Equal(t, engine_types.InvalidStatus, status.Status)
		require.Equal(t, new(common.Hash), status.LatestValidHash)
		m.ExecModule.Drain()
		require.NoError(t, m.DB.View(t.Context(), func(tx kv.Tx) error {
			body, err := rawdb.ReadRawBody(tx, invalid.Hash(), invalid.NumberU64())
			require.NotNil(t, body, "the failed cleanup leaves the body on disk")
			return err
		}))
		requireBodiesServedByHash(t, srv, []bool{false}, invalid.Hash())

		require.Equal(t, engine_types.InvalidStatus, submit(t, invalid, []common.Hash{}).Status)
		m.ExecModule.Drain()
		requireNotStored(t, m, invalid)
		require.NoError(t, m.DB.View(t.Context(), func(tx kv.Tx) error {
			body, err := rawdb.ReadRawBody(tx, invalid.Hash(), invalid.NumberU64())
			require.Nil(t, body)
			return err
		}))

		resp, err := srv.ForkchoiceUpdatedV3(t.Context(), &engine_types.ForkChoiceState{HeadHash: invalid.Hash()}, nil)
		require.NoError(t, err)
		require.Equal(t, engine_types.InvalidStatus, resp.PayloadStatus.Status)
		require.Equal(t, new(common.Hash), resp.PayloadStatus.LatestValidHash)

		// A fresh server reads the same storage with no cached rejection to hide the body.
		fresh := newEngineServerWithReorgDepth(t, m, m.ExecModule, 2)
		requireBodiesServedByHash(t, fresh, []bool{true, false}, valid.Hash(), invalid.Hash())
	})

	t.Run("forkchoice finds the parent after the rejected header is removed", func(t *testing.T) {
		child := withHeaderChange(blocks.Blocks[1], func(h *types.Header) { h.BlobGasUsed = common.NewUint64(misc.GetBlobGasUsed(1)) })
		require.NoError(t, srv.chainRW.InsertBlock(t.Context(), child))
		status := submit(t, child, []common.Hash{})
		require.Equal(t, engine_types.InvalidStatus, status.Status)
		require.Nil(t, status.LatestValidHash)
		m.ExecModule.Drain()
		requireNotStored(t, m, child)
		requireBodiesServedByHash(t, srv, []bool{true}, valid.Hash())

		require.Equal(t, engine_types.ValidStatus, submit(t, valid, []common.Hash{}).Status)
		resp, err := srv.ForkchoiceUpdatedV3(t.Context(), &engine_types.ForkChoiceState{HeadHash: child.Hash()}, nil)
		require.NoError(t, err)
		require.Equal(t, engine_types.InvalidStatus, resp.PayloadStatus.Status)
		require.Equal(t, new(valid.Hash()), resp.PayloadStatus.LatestValidHash)
	})
}

// With the stub, a payload that takes the normal path is ACCEPTED, as beyond the reorg depth.
func TestNewPayloadVerifiesTheHeaderAgainstTheParent(t *testing.T) {
	t.Parallel()

	parent := makeParentHeader(1000)
	parent.Number.SetUint64(99)
	parent.GasLimit = 1 << 20
	parentHash := parent.Hash()
	for _, test := range []struct {
		name             string
		gasLimit         uint64
		time             uint64
		parentValidated  bool
		headerCheckFails bool
		blobHashes       []common.Hash
		l2               bool
	}{
		{name: "gas limit above the parent's", gasLimit: 2 * parent.GasLimit, time: 1001, parentValidated: true, headerCheckFails: true},
		{name: "time of the parent", gasLimit: parent.GasLimit, time: 1000, parentValidated: true, headerCheckFails: true},
		{name: "smallest gas limit above an unvalidated parent's bound", gasLimit: parent.GasLimit + parent.GasLimit/1024, time: 1001, headerCheckFails: true},
		{name: "time of an unvalidated parent", gasLimit: parent.GasLimit, time: 1000},
		{name: "valid header on a validated parent", gasLimit: parent.GasLimit, time: 1001, parentValidated: true},
		{name: "valid Cancun header on a validated parent", gasLimit: parent.GasLimit, time: 1001, parentValidated: true, blobHashes: []common.Hash{}},
		{name: "L2 chain, gas limit above the parent's", gasLimit: 2 * parent.GasLimit, time: 1001, parentValidated: true, l2: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			to := common.Address{0x1}
			txs := make(types.Transactions, 4)
			for i := range txs {
				txs[i] = &types.LegacyTx{CommonTx: types.CommonTx{Nonce: uint64(i), To: &to, GasLimit: 21_000}}
			}
			header := makeParentHeader(test.time)
			header.ParentHash = parentHash
			header.UncleHash = empty.UncleHash
			header.GasLimit = test.gasLimit
			header.TxHash = types.DeriveSha(txs)
			withdrawals := types.Withdrawals{}
			withdrawalsHash := types.DeriveSha(withdrawals)
			header.WithdrawalsHash = &withdrawalsHash
			cfg := preCancunChainConfig()
			if test.blobHashes != nil {
				cfg = prePragueChainConfig()
				header.BlobGasUsed = new(uint64)
				header.ExcessBlobGas = new(uint64)
				header.ParentBeaconBlockRoot = &common.Hash{}
			}
			if test.l2 {
				cfg.L2 = testL2Config{}
			}
			header.BaseFee = misc.CalcBaseFee(cfg, parent)
			block := types.NewBlockFromStorage(header.Hash(), header, txs, nil, withdrawals, nil)
			payload, err := engine_types.ExecutionPayloadFromBlock(block)
			require.NoError(t, err)

			var recovered bool
			stub := &stubExecutionModule{
				getHeaderFunc:          getHeaderReturning(parentHash, parent),
				currentHeaderFunc:      func(context.Context) (*types.Header, error) { return parent, nil },
				isValidatedFunc:        func(hash common.Hash) bool { return test.parentValidated && hash == parentHash },
				addSendersRecoveryFunc: func(common.Hash, *exec.SendersRecovery) { recovered = true },
			}
			downloader := engine_block_downloader.NewEngineBlockDownloader(t.Context(), log.New(), stub, nil, nil, cfg, ethconfig.Sync{}, nil)
			srv := NewEngineServer(log.New(), cfg, stub, downloader, false, false, false, true, nil, nil, 0, 0)
			srv.test = true

			var status *engine_types.PayloadStatus
			if test.blobHashes != nil {
				status, err = srv.NewPayloadV3(t.Context(), payload, test.blobHashes, header.ParentBeaconBlockRoot)
			} else {
				status, err = srv.NewPayloadV2(t.Context(), payload)
			}
			require.NoError(t, err)
			require.Equal(t, engine_types.AcceptedStatus, status.Status)
			require.Equal(t, !test.headerCheckFails, recovered, "senders are recovered early only for a payload that can be valid")
		})
	}
}

type testL2Config struct{}

func (testL2Config) Name() string                                { return "test" }
func (testL2Config) ResolveRules(_, _, _ uint64, _ *chain.Rules) {}

// A new payload looks its stored parent up by hash once. A hash-only lookup of a header that is not
// stored searches every header snapshot file.
func TestNewPayloadLooksUpTheParentOnce(t *testing.T) {
	t.Parallel()

	parent := makeParentHeader(1000)
	parent.Number.SetUint64(99)
	parentHash := parent.Hash()
	header := makeParentHeader(1001)
	header.ParentHash = parentHash
	header.UncleHash = empty.UncleHash
	header.TxHash = empty.RootHash
	withdrawals := types.Withdrawals{}
	withdrawalsHash := types.DeriveSha(withdrawals)
	header.WithdrawalsHash = &withdrawalsHash
	cfg := preCancunChainConfig()
	header.BaseFee = misc.CalcBaseFee(cfg, parent)
	block := types.NewBlockFromStorage(header.Hash(), header, nil, nil, withdrawals, nil)
	payload, err := engine_types.ExecutionPayloadFromBlock(block)
	require.NoError(t, err)

	var lookups int
	stub := &stubExecutionModule{
		getHeaderFunc: func(ctx context.Context, hash *common.Hash, number *uint64) (*types.Header, error) {
			if hash != nil && *hash == parentHash && number == nil {
				lookups++
			}
			return getHeaderReturning(parentHash, parent)(ctx, hash, number)
		},
		currentHeaderFunc: func(context.Context) (*types.Header, error) { return parent, nil },
		isValidatedFunc:   func(hash common.Hash) bool { return hash == parentHash },
	}
	downloader := engine_block_downloader.NewEngineBlockDownloader(t.Context(), log.New(), stub, nil, nil, cfg, ethconfig.Sync{}, nil)
	srv := NewEngineServer(log.New(), cfg, stub, downloader, false, false, false, true, nil, nil, 0, 0)
	srv.test = true

	status, err := srv.NewPayloadV2(t.Context(), payload)
	require.NoError(t, err)
	require.Equal(t, engine_types.AcceptedStatus, status.Status)
	require.Equal(t, 1, lookups)
}

// A block with more transactions than its parent's gas limit allows is stored, as a download stores
// it, right after the request first looks it up. The first answer must already leave the block
// neither stored nor served.
func TestNewPayloadRemovesABlockWithTooManyTransactionsStoredDuringTheRequest(t *testing.T) {
	m, block1, block2 := sideChainWithTooManyTransactions(t)
	module := &storingAfterLookup{ExecutionModule: m.ExecModule, t: t, block: block2}
	srv := newEngineServerWithReorgDepth(t, m, module, ethconfig.Defaults.Sync.MaxReorgDepth)
	_, err := m.InsertBlocks(t.Context(), []*types.Block{block1})
	require.NoError(t, err)

	status := newPayloadV2(t, srv, block2)
	require.True(t, module.stored.Load())
	require.Equal(t, engine_types.InvalidStatus, status.Status)
	require.ErrorContains(t, status.ValidationError.Error(), "invalid block: invalid gas limit")
	require.Equal(t, block1.Hash(), *status.LatestValidHash)
	requireNotStored(t, m, block2)
	requireBodiesServedByHash(t, srv, []bool{false}, block2.Hash())
}

// sideChainWithTooManyTransactions builds a canonical chain of four blocks and a side chain of two
// blocks on the genesis. The second side block has a doubled gas limit, which is invalid for its
// parent, and as many transactions as that gas limit allows.
func sideChainWithTooManyTransactions(t *testing.T) (*execmoduletester.ExecModuleTester, *types.Block, *types.Block) {
	t.Helper()
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(&types.Genesis{Config: preCancunChainConfig()}))
	canonical, err := m.GenerateChain(4, func(int, *blockgen.BlockGen) {})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(canonical))
	side, err := m.GenerateChain(2, func(_ int, b *blockgen.BlockGen) { b.SetCoinbase(common.Address{1}) })
	require.NoError(t, err)
	header2 := types.CopyHeader(side.Blocks[1].HeaderNoCopy())
	header2.GasLimit *= 2
	minTxBlockGas := mdgas.MinTxBlockGas(m.ChainConfig.IsLondon(header2.Number.Uint64()), m.ChainConfig.IsPrague(header2.Time), m.ChainConfig.IsAmsterdam(header2.Time))
	to := common.Address{0x1}
	txs := make(types.Transactions, header2.GasLimit/minTxBlockGas)
	for i := range txs {
		txs[i] = &types.LegacyTx{CommonTx: types.CommonTx{Nonce: uint64(i), To: &to, GasLimit: 21_000}}
	}
	header2.TxHash = types.DeriveSha(txs)
	return m, side.Blocks[0], types.NewBlockFromStorage(header2.Hash(), header2, txs, nil, side.Blocks[1].Withdrawals(), nil)
}

func requireNotStored(t *testing.T, m *execmoduletester.ExecModuleTester, block *types.Block) {
	t.Helper()
	hash, number := block.Hash(), block.NumberU64()
	header, err := m.ExecModule.GetHeader(t.Context(), &hash, &number)
	require.NoError(t, err)
	require.Nil(t, header, "an invalid block must be removed")
}

// storingAfterLookup is an execution module that stores its block right after the first lookup of
// the block's header, as a download that runs during the request can.
type storingAfterLookup struct {
	execmodule.ExecutionModule
	t      *testing.T
	block  *types.Block
	stored atomic.Bool
}

func (m *storingAfterLookup) GetHeader(ctx context.Context, hash *common.Hash, number *uint64) (*types.Header, error) {
	header, err := m.ExecutionModule.GetHeader(ctx, hash, number)
	if hash != nil && *hash == m.block.Hash() && m.stored.CompareAndSwap(false, true) {
		_, insertErr := m.ExecutionModule.InsertBlocks(ctx, []*types.Block{m.block})
		require.NoError(m.t, insertErr)
	}
	return header, err
}

func TestForkchoiceUpdatedV2RejectsNullWithdrawalWhenSyncing(t *testing.T) {
	t.Parallel()

	var attributes engine_types.PayloadAttributes
	require.NoError(t, json.Unmarshal([]byte(`{"timestamp":"0x3e9","withdrawals":[null]}`), &attributes))
	cfg := preCancunChainConfig()
	stub := &stubExecutionModule{}
	downloader := engine_block_downloader.NewEngineBlockDownloader(t.Context(), log.New(), stub, nil, nil, cfg, ethconfig.Sync{}, nil)
	srv := NewEngineServer(log.New(), cfg, stub, downloader, false, false, false, true, nil, nil, 0, 0)
	srv.test = true

	response, err := srv.ForkchoiceUpdatedV2(t.Context(), &engine_types.ForkChoiceState{HeadHash: common.Hash{0x1}}, &attributes)
	require.Nil(t, response)
	var rpcErr rpc.Error
	require.ErrorAs(t, err, &rpcErr)
	require.Equal(t, -38003, rpcErr.ErrorCode())
}

// Do 1 step to start txPool
func oneBlockSteps(m *execmoduletester.ExecModuleTester, require *require.Assertions, blocks int) {
	chain, err := m.GenerateChain(blocks, func(i int, b *blockgen.BlockGen) {
		b.SetCoinbase(common.Address{1})
	})
	require.NoError(err)
	err = m.InsertChain(chain)
	require.NoError(err)
}

// Do 1 step to start txPool
func oneBlockStep(mockSentry *execmoduletester.ExecModuleTester, require *require.Assertions) {
	oneBlockSteps(mockSentry, require, 1)
}

func newBaseApiForTest(m *execmoduletester.ExecModuleTester) *jsonrpc.BaseAPI {
	stateCache := kvcache.New(kvcache.DefaultCoherentConfig)
	return jsonrpc.NewBaseApi(nil, stateCache, m.BlockReader, m.Engine, &rpccfg.BaseApiConfig{Dirs: m.Dirs})
}

func newEthApiForTest(base *jsonrpc.BaseAPI, db kv.TemporalRoDB, txPool txpoolproto.TxpoolClient) *jsonrpc.APIImpl {
	cfg := &rpccfg.EthApiConfig{
		GasCap:                      5000000,
		FeeCap:                      ethconfig.Defaults.RPCTxFeeCap,
		ReturnDataLimit:             100_000,
		AllowUnprotectedTxs:         false,
		MaxGetProofRewindBlockCount: 100_000,
		SubscribeLogsChannelSize:    128,
		RpcTxSyncDefaultTimeout:     20 * time.Second,
		RpcTxSyncMaxTimeout:         1 * time.Minute,
	}
	return jsonrpc.NewEthAPI(base, db, nil, txPool, nil, cfg, log.New())
}

func TestGetBlobsV1(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	buf := bytes.NewBuffer(nil)
	funds := big.NewInt(1 * common.Ether)
	key, _ := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	address := crypto.PubkeyToAddress(key.PublicKey)

	chainConfig := chain.AllProtocolChanges.Copy()
	chainConfig.PragueTime = nil
	chainConfig.OsakaTime = nil
	chainConfig.AmsterdamTime = nil
	gspec := &types.Genesis{
		Config: chainConfig,
		Alloc: types.GenesisAlloc{
			address: {Balance: funds},
		},
	}
	mockSentry := execmoduletester.New(
		t,
		execmoduletester.WithGenesisSpec(gspec),
		execmoduletester.WithKey(key),
		execmoduletester.WithTxPool(),
	)
	require := require.New(t)
	oneBlockStep(mockSentry, require)

	wrappedTxn := types.MakeWrappedBlobTxn(mockSentry.ChainConfig.ChainID)
	txn, err := types.SignTx(wrappedTxn, *types.LatestSignerForChainID(mockSentry.ChainConfig.ChainID), mockSentry.Key)
	require.NoError(err)
	dt := &wrappedTxn.Tx.DynamicFeeTransaction
	v, r, s := txn.RawSignatureValues()
	dt.V.Set(v)
	dt.R.Set(r)
	dt.S.Set(s)

	ctx, conn := rpcdaemontest.CreateTestGrpcConn(t, mockSentry)
	txPool := direct.NewTxPoolClient(mockSentry.TxPoolGrpcServer)

	ff := rpchelper.New(ctx, rpchelper.DefaultFiltersConfig, nil, txPool, txpoolproto.NewMiningClient(conn), func() {}, mockSentry.Log, nil)
	api := newEthApiForTest(newBaseApiForTest(mockSentry), mockSentry.DB, txPool)

	executionRpc := mockSentry.ExecModule
	eth := rpcservices.NewRemoteBackend(nil, mockSentry.DB, mockSentry.BlockReader)
	fcuTimeout := ethconfig.Defaults.FcuTimeout
	maxReorgDepth := ethconfig.Defaults.MaxReorgDepth
	engineServer := NewEngineServer(mockSentry.Log, mockSentry.ChainConfig, executionRpc, nil, false, false, false, true, txPool, mockSentry.TxPool, fcuTimeout, maxReorgDepth)
	ctx, cancel := context.WithCancel(ctx)
	var eg errgroup.Group
	t.Cleanup(func() {
		err := eg.Wait() // wait for clean exit
		require.ErrorIs(err, context.Canceled)
	})
	t.Cleanup(cancel)
	eg.Go(func() error {
		return engineServer.Start(ctx, &httpcfg.HttpCfg{}, mockSentry.DB, mockSentry.BlockReader, ff, nil, mockSentry.Engine, eth, nil, nil, make(chan struct{}))
	})

	err = wrappedTxn.MarshalBinaryWrapped(buf)
	require.NoError(err)
	_, err = api.SendRawTransaction(ctx, buf.Bytes())
	require.NoError(err)

	blobHashes := append([]common.Hash{{}}, wrappedTxn.Tx.BlobVersionedHashes...)
	blobsResp, err := engineServer.GetBlobsV1(ctx, blobHashes)
	require.NoError(err)
	require.True(blobsResp[0] == nil)
	require.Equal(blobsResp[1].Blob, hexutil.Bytes(wrappedTxn.Blobs[0][:]))
	require.Equal(blobsResp[2].Blob, hexutil.Bytes(wrappedTxn.Blobs[1][:]))
	require.Equal(blobsResp[1].Proof, hexutil.Bytes(wrappedTxn.Proofs[0][:]))
	require.Equal(blobsResp[2].Proof, hexutil.Bytes(wrappedTxn.Proofs[1][:]))
}

func TestGetBlobsV2(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	buf := bytes.NewBuffer(nil)
	mockSentry := execmoduletester.New(t, execmoduletester.WithTxPool(), execmoduletester.WithChainConfig(chain.AllProtocolChanges))
	require := require.New(t)
	oneBlockStep(mockSentry, require)

	wrappedTxn := types.MakeV1WrappedBlobTxn(mockSentry.ChainConfig.ChainID)
	txn, err := types.SignTx(wrappedTxn, *types.LatestSignerForChainID(mockSentry.ChainConfig.ChainID), mockSentry.Key)
	require.NoError(err)
	dt := &wrappedTxn.Tx.DynamicFeeTransaction
	v, r, s := txn.RawSignatureValues()
	dt.V.Set(v)
	dt.R.Set(r)
	dt.S.Set(s)

	ctx, conn := rpcdaemontest.CreateTestGrpcConn(t, mockSentry)
	txPool := direct.NewTxPoolClient(mockSentry.TxPoolGrpcServer)

	ff := rpchelper.New(ctx, rpchelper.DefaultFiltersConfig, nil, txPool, txpoolproto.NewMiningClient(conn), func() {}, mockSentry.Log, nil)
	api := newEthApiForTest(newBaseApiForTest(mockSentry), mockSentry.DB, txPool)

	executionRpc := mockSentry.ExecModule
	eth := rpcservices.NewRemoteBackend(nil, mockSentry.DB, mockSentry.BlockReader)
	fcuTimeout := ethconfig.Defaults.FcuTimeout
	maxReorgDepth := ethconfig.Defaults.MaxReorgDepth
	engineServer := NewEngineServer(mockSentry.Log, mockSentry.ChainConfig, executionRpc, nil, false, false, false, true, txPool, mockSentry.TxPool, fcuTimeout, maxReorgDepth)
	ctx, cancel := context.WithCancel(ctx)
	var eg errgroup.Group
	t.Cleanup(func() {
		err := eg.Wait() // wait for clean exit
		require.ErrorIs(err, context.Canceled)
	})
	t.Cleanup(cancel)
	eg.Go(func() error {
		return engineServer.Start(ctx, &httpcfg.HttpCfg{}, mockSentry.DB, mockSentry.BlockReader, ff, nil, mockSentry.Engine, eth, nil, nil, make(chan struct{}))
	})

	err = wrappedTxn.MarshalBinaryWrapped(buf)
	require.NoError(err)
	hh, err := api.SendRawTransaction(ctx, buf.Bytes())
	require.NoError(err)
	require.NotEmpty(hh)

	blobHashes := append([]common.Hash{{}}, wrappedTxn.Tx.BlobVersionedHashes...)
	blobsResp, err := engineServer.GetBlobsV2(ctx, blobHashes)
	require.NoError(err)
	require.Nil(blobsResp) // Any one blob not found makes the whole response nil

	blobHashes = blobHashes[1:]
	blobsResp, err = engineServer.GetBlobsV2(ctx, blobHashes)
	require.NoError(err)
	require.Len(blobsResp, 2)
	require.Equal(blobsResp[0].Blob, hexutil.Bytes(wrappedTxn.Blobs[0][:]))
	require.Equal(blobsResp[1].Blob, hexutil.Bytes(wrappedTxn.Blobs[1][:]))

	for i := range 128 {
		require.Equal(blobsResp[0].CellProofs[i], hexutil.Bytes(wrappedTxn.Proofs[i][:]))
		require.Equal(blobsResp[1].CellProofs[i], hexutil.Bytes(wrappedTxn.Proofs[i+128][:]))
	}
}

func newGetBlobsTxPoolFixture(t *testing.T) (context.Context, *EngineServer, *types.BlobTxWrapper) {
	t.Helper()
	buf := bytes.NewBuffer(nil)
	mockSentry := execmoduletester.New(t, execmoduletester.WithTxPool(), execmoduletester.WithChainConfig(chain.AllProtocolChanges))
	require := require.New(t)
	oneBlockStep(mockSentry, require)

	wrappedTxn := types.MakeV1WrappedBlobTxn(mockSentry.ChainConfig.ChainID)
	txn, err := types.SignTx(wrappedTxn, *types.LatestSignerForChainID(mockSentry.ChainConfig.ChainID), mockSentry.Key)
	require.NoError(err)
	dt := &wrappedTxn.Tx.DynamicFeeTransaction
	v, r, s := txn.RawSignatureValues()
	dt.V.Set(v)
	dt.R.Set(r)
	dt.S.Set(s)

	ctx, conn := rpcdaemontest.CreateTestGrpcConn(t, mockSentry)
	txPool := direct.NewTxPoolClient(mockSentry.TxPoolGrpcServer)

	ff := rpchelper.New(ctx, rpchelper.DefaultFiltersConfig, nil, txPool, txpoolproto.NewMiningClient(conn), func() {}, mockSentry.Log, nil)
	api := newEthApiForTest(newBaseApiForTest(mockSentry), mockSentry.DB, txPool)

	executionRpc := mockSentry.ExecModule
	eth := rpcservices.NewRemoteBackend(nil, mockSentry.DB, mockSentry.BlockReader)
	fcuTimeout := ethconfig.Defaults.FcuTimeout
	maxReorgDepth := ethconfig.Defaults.MaxReorgDepth
	engineServer := NewEngineServer(mockSentry.Log, mockSentry.ChainConfig, executionRpc, nil, false, false, false, true, txPool, mockSentry.TxPool, fcuTimeout, maxReorgDepth)
	ctx, cancel := context.WithCancel(ctx)
	var eg errgroup.Group
	t.Cleanup(func() {
		err := eg.Wait() // wait for clean exit
		require.ErrorIs(err, context.Canceled)
	})
	t.Cleanup(cancel)
	eg.Go(func() error {
		return engineServer.Start(ctx, &httpcfg.HttpCfg{}, mockSentry.DB, mockSentry.BlockReader, ff, nil, mockSentry.Engine, eth, nil, nil, make(chan struct{}))
	})

	err = wrappedTxn.MarshalBinaryWrapped(buf)
	require.NoError(err)
	hh, err := api.SendRawTransaction(ctx, buf.Bytes())
	require.NoError(err)
	require.NotEmpty(hh)

	return ctx, engineServer, wrappedTxn
}

func TestGetBlobsV3(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	ctx, engineServer, wrappedTxn := newGetBlobsTxPoolFixture(t)
	require := require.New(t)

	blobHashes := append([]common.Hash{{}}, wrappedTxn.Tx.BlobVersionedHashes...)
	blobsResp, err := engineServer.GetBlobsV3(ctx, blobHashes)
	require.NoError(err)
	require.Len(blobsResp, 3) // Unlike GetBlobsV2, only the missing blob should be nil
	require.Nil(blobsResp[0])
	require.Equal(blobsResp[1].Blob, hexutil.Bytes(wrappedTxn.Blobs[0][:]))
	require.Equal(blobsResp[2].Blob, hexutil.Bytes(wrappedTxn.Blobs[1][:]))

	blobHashes = blobHashes[1:]
	blobsResp, err = engineServer.GetBlobsV3(ctx, blobHashes)
	require.NoError(err)
	require.Len(blobsResp, 2)
	require.Equal(blobsResp[0].Blob, hexutil.Bytes(wrappedTxn.Blobs[0][:]))
	require.Equal(blobsResp[1].Blob, hexutil.Bytes(wrappedTxn.Blobs[1][:]))

	for i := range 128 {
		require.Equal(blobsResp[0].CellProofs[i], hexutil.Bytes(wrappedTxn.Proofs[i][:]))
		require.Equal(blobsResp[1].CellProofs[i], hexutil.Bytes(wrappedTxn.Proofs[i+128][:]))
	}
}

func TestGetBlobsV4WithTxPool(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	ctx, engineServer, wrappedTxn := newGetBlobsTxPoolFixture(t)
	require := require.New(t)

	blobHashes := append([]common.Hash{{}}, wrappedTxn.Tx.BlobVersionedHashes...)
	indices := []uint64{0, 64, 127}
	mask := hexutil.MustDecodeHex("0x01000000000000000100000000000080")
	cellBundles, err := engineServer.GetBlobsV4(ctx, blobHashes, mask)
	require.NoError(err)
	require.Len(cellBundles, 3)
	require.Nil(cellBundles[0])
	for i, bundle := range cellBundles[1:] {
		require.NotNil(bundle)
		require.Len(bundle.BlobCells, len(indices))
		require.Len(bundle.Proofs, len(indices))
		cells := make([]*goethkzg.Cell, len(indices))
		proofs := make([]goethkzg.KZGProof, len(indices))
		commitments := make([]goethkzg.KZGCommitment, len(indices))
		for j := range indices {
			require.NotNil(bundle.BlobCells[j])
			require.NotNil(bundle.Proofs[j])
			require.Len(*bundle.BlobCells[j], len(goethkzg.Cell{}))
			require.Len(*bundle.Proofs[j], len(goethkzg.KZGProof{}))
			cells[j] = (*goethkzg.Cell)(*bundle.BlobCells[j])
			proofs[j] = goethkzg.KZGProof(*bundle.Proofs[j])
			commitments[j] = goethkzg.KZGCommitment(wrappedTxn.Commitments[i])
		}
		require.NoError(kzg.Ctx().VerifyCellKZGProofBatch(commitments, indices, cells, proofs))
	}
}

// engine_getBlobsV2, V3 and V4 return null while syncing or when the blob pool is disabled.
func TestGetBlobsReturnNullWhileSyncing(t *testing.T) {
	hash, bundle, _ := getBlobsV4Fixture(t, 1)
	// The download waits in the current header lookup until cleanup, so the
	// downloader stays in the Syncing state during the test.
	release := make(chan struct{})
	stub := &stubExecutionModule{currentHeaderFunc: func(context.Context) (*types.Header, error) {
		<-release
		return &types.Header{}, nil
	}}
	downloader := engine_block_downloader.NewEngineBlockDownloader(t.Context(), log.New(), stub, nil, nil, allForksChainConfig(), ethconfig.Sync{}, nil)
	srv := &EngineServer{logger: log.New(), blockDownloader: downloader}

	requireNull := func(t *testing.T, hashes []common.Hash) {
		t.Helper()
		v2, err := srv.GetBlobsV2(t.Context(), hashes)
		require.NoError(t, err)
		require.Nil(t, v2)
		v3, err := srv.GetBlobsV3(t.Context(), hashes)
		require.NoError(t, err)
		require.Nil(t, v3)
		v4, err := srv.GetBlobsV4(t.Context(), hashes, make(hexutil.Bytes, 16))
		require.NoError(t, err)
		require.Nil(t, v4)
	}

	// Not syncing, with the blob pool disabled.
	requireNull(t, []common.Hash{hash})

	// The chain tip is far from the current head, so after the release the
	// gap check ends the download and the downloader returns to Idle.
	chainTip := types.NewBlockWithHeader(&types.Header{Number: *uint256.NewInt(10)}, nil)
	require.True(t, downloader.StartDownloading(common.Hash{0x1}, chainTip, engine_block_downloader.NewPayloadTrigger))
	t.Cleanup(func() {
		close(release)
		require.Eventually(t, func() bool { return downloader.Status() == engine_block_downloader.Idle }, 10*time.Second, time.Millisecond)
	})
	require.Equal(t, engine_block_downloader.Syncing, downloader.Status())
	for _, blobGetter := range []txpool.BlobGetter{blobGetterMap{hash: bundle}, nil} {
		srv.blobGetter = blobGetter
		for _, hashes := range [][]common.Hash{{hash}, {}} {
			requireNull(t, hashes)
		}
	}
}

// A forkchoice update answered SYNCING, quickly or by the execution module, while the block
// downloader is idle, makes engine_getBlobsV2 return null until an update is answered VALID.
func TestGetBlobsV2NullAfterForkchoiceSyncing(t *testing.T) {
	hash, bundle, _ := getBlobsV4Fixture(t, 1)
	head := makeParentHeader(1000)
	headHash := head.Hash()
	ready := false
	fcuStatus := execmodule.ExecutionStatusSuccess
	module := &stubExecutionModule{
		getHeaderFunc:    getHeaderReturning(headHash, head),
		headerNumberFunc: func(context.Context, common.Hash) (*uint64, error) { return common.NewUint64(1), nil },
		readyFunc:        func(context.Context) (bool, error) { return ready, nil },
		updateForkChoiceFunc: func(context.Context, common.Hash, common.Hash, common.Hash) (execmodule.ForkChoiceResult, error) {
			return execmodule.ForkChoiceResult{Status: fcuStatus, LatestValidHash: headHash}, nil
		},
	}
	cfg := allForksChainConfig()
	downloader := engine_block_downloader.NewEngineBlockDownloader(t.Context(), log.New(), module, nil, nil, cfg, ethconfig.Sync{}, nil)
	srv := NewEngineServer(log.New(), cfg, module, downloader, false, false, false, true, nil, blobGetterMap{hash: bundle}, 0, 0)

	forkchoiceUpdated := func(t *testing.T, want engine_types.EngineStatus, blobs int) {
		t.Helper()
		resp, err := srv.ForkchoiceUpdatedV1(t.Context(), &engine_types.ForkChoiceState{HeadHash: headHash}, nil)
		require.NoError(t, err)
		require.Equal(t, want, resp.PayloadStatus.Status)
		require.NotEqual(t, engine_block_downloader.Syncing, downloader.Status())
		got, err := srv.GetBlobsV2(t.Context(), []common.Hash{hash})
		require.NoError(t, err)
		if blobs == 0 {
			require.Nil(t, got)
		} else {
			require.Len(t, got, blobs)
		}
	}

	// Quick SYNCING answer: the execution module is not ready.
	forkchoiceUpdated(t, engine_types.SyncingStatus, 0)
	ready = true
	forkchoiceUpdated(t, engine_types.ValidStatus, 1)
	// SYNCING answer of the execution module.
	fcuStatus = execmodule.ExecutionStatusTooFarAway
	forkchoiceUpdated(t, engine_types.SyncingStatus, 0)
	fcuStatus = execmodule.ExecutionStatusSuccess
	forkchoiceUpdated(t, engine_types.ValidStatus, 1)
}

type blobGetterFunc func([]common.Hash) []txpool.PoolBlobBundle

func (f blobGetterFunc) GetBlobs(hashes []common.Hash) []txpool.PoolBlobBundle {
	return f(hashes)
}

type blobGetterMap map[common.Hash]txpool.PoolBlobBundle

func (m blobGetterMap) GetBlobs(hashes []common.Hash) []txpool.PoolBlobBundle {
	bundles := make([]txpool.PoolBlobBundle, len(hashes))
	for i, hash := range hashes {
		bundles[i] = m[hash]
	}
	return bundles
}

func getBlobsV4Fixture(t *testing.T, value byte) (common.Hash, txpool.PoolBlobBundle, []*goethkzg.Cell) {
	t.Helper()
	var blob goethkzg.Blob
	blob[31] = value
	cells, proofs, err := kzg.Ctx().ComputeCellsAndKZGProofs(&blob, 2)
	require.NoError(t, err)
	commitment, err := kzg.Ctx().BlobToKZGCommitment(&blob, 2)
	require.NoError(t, err)
	return common.Hash(kzg.KZGToVersionedHash(commitment)), txpool.PoolBlobBundle{
		Commitment: commitment,
		Blob:       blob[:],
		Proofs:     proofs[:],
	}, cells[:]
}

func newGetBlobsV4Client(t *testing.T, getter txpool.BlobGetter) *rpc.Client {
	t.Helper()
	return newEngineInProcClient(t, &EngineServer{logger: log.New(), blobGetter: getter})
}

func TestGetBlobsV4(t *testing.T) {
	hash, bundle, cells := getBlobsV4Fixture(t, 1)
	client := newGetBlobsV4Client(t, blobGetterMap{hash: bundle})
	allIndices := make([]int, goethkzg.CellsPerExtBlob)
	for i := range allIndices {
		allIndices[i] = i
	}
	for _, tc := range []struct {
		name    string
		mask    hexutil.Bytes
		indices []int
	}{
		{"selected_cells", hexutil.MustDecodeHex("0x81010000000000800100000000000080"), []int{0, 7, 8, 63, 64, 127}},
		{"all_cells", bytes.Repeat([]byte{0xff}, 16), allIndices},
		{"no_cells", make(hexutil.Bytes, 16), nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var result []struct {
				BlobCells []hexutil.Bytes `json:"blob_cells"`
				Proofs    []hexutil.Bytes `json:"proofs"`
			}
			require.NoError(t, client.CallContext(t.Context(), &result, "engine_getBlobsV4", []common.Hash{hash}, tc.mask))
			require.Len(t, result, 1)
			require.NotNil(t, result[0].BlobCells)
			require.NotNil(t, result[0].Proofs)
			require.Len(t, result[0].BlobCells, len(tc.indices))
			require.Len(t, result[0].Proofs, len(tc.indices))
			for i, index := range tc.indices {
				require.Equal(t, hexutil.Bytes(cells[index][:]), result[0].BlobCells[i])
				require.Equal(t, hexutil.Bytes(bundle.Proofs[index][:]), result[0].Proofs[i])
			}
		})
	}
}

func TestGetBlobsV4UsesPoolCells(t *testing.T) {
	hash, bundle, _ := getBlobsV4Fixture(t, 1)
	_, _, poolCells := getBlobsV4Fixture(t, 2)
	bundle.Cells = (*[goethkzg.CellsPerExtBlob]*goethkzg.Cell)(poolCells)
	client := newGetBlobsV4Client(t, blobGetterMap{hash: bundle})
	var result []struct {
		BlobCells []hexutil.Bytes `json:"blob_cells"`
	}
	require.NoError(t, client.CallContext(t.Context(), &result, "engine_getBlobsV4", []common.Hash{hash}, hexutil.Bytes(hexutil.MustDecodeHex("0x01000000000000000000000000000000"))))
	require.Len(t, result, 1)
	require.Len(t, result[0].BlobCells, 1)
	require.Equal(t, hexutil.Bytes(poolCells[0][:]), result[0].BlobCells[0], "served cell 0 must be the pool's, not recomputed from the blob")
}

func TestGetBlobsV4FastJSON(t *testing.T) {
	hash, bundle, _ := getBlobsV4Fixture(t, 1)
	server := &EngineServer{logger: log.New(), blobGetter: blobGetterMap{hash: bundle}}
	result, err := server.GetBlobsV4(t.Context(), []common.Hash{hash, {}}, hexutil.MustDecodeHex("0x01000000000000000100000000000080"))
	require.NoError(t, err)
	marshaler, ok := any(result).(interface {
		MarshalFastJSONTo(*jsonstream.Stream) error
	})
	require.True(t, ok, "GetBlobsV4 must return a fast JSON result")
	want, err := json.Marshal(result)
	require.NoError(t, err)
	got, err := jsonstream.Marshal(marshaler)
	require.NoError(t, err)
	require.Equal(t, string(want), string(got))
}

func TestGetBlobsV4PartialResponse(t *testing.T) {
	hashA, bundleA, cellsA := getBlobsV4Fixture(t, 1)
	hashB, bundleB, cellsB := getBlobsV4Fixture(t, 2)
	pool := blobGetterMap{hashA: bundleA, hashB: bundleB}
	cells := map[common.Hash][]*goethkzg.Cell{hashA: cellsA, hashB: cellsB}
	client := newGetBlobsV4Client(t, pool)
	hashes := []common.Hash{hashB, {}, hashA, hashB}
	mask := hexutil.Bytes(hexutil.MustDecodeHex("0x80010000000000000000000000000080"))
	var result []*engine_types.BlobCellsAndProofsV1
	require.NoError(t, client.CallContext(t.Context(), &result, "engine_getBlobsV4", hashes, mask))
	require.Len(t, result, len(hashes))
	for i, hash := range hashes {
		bundle, available := pool[hash]
		if !available {
			require.Nil(t, result[i])
			continue
		}
		require.NotNil(t, result[i])
		require.Len(t, result[i].BlobCells, 3)
		require.Len(t, result[i].Proofs, 3)
		for j, index := range []int{7, 8, 127} {
			require.NotNil(t, result[i].BlobCells[j])
			require.NotNil(t, result[i].Proofs[j])
			require.Equal(t, hexutil.Bytes(cells[hash][index][:]), *result[i].BlobCells[j])
			require.Equal(t, hexutil.Bytes(bundle.Proofs[index][:]), *result[i].Proofs[j])
		}
	}
}

func TestGetBlobsV4InvalidMask(t *testing.T) {
	client := newGetBlobsV4Client(t, blobGetterFunc(func(hashes []common.Hash) []txpool.PoolBlobBundle {
		return make([]txpool.PoolBlobBundle, len(hashes))
	}))
	for _, tc := range []struct {
		name string
		mask any
	}{
		{"long", "0x" + strings.Repeat("00", 17)},
		{"short", "0x" + strings.Repeat("00", 15)},
		{"empty", "0x"},
		{"null", nil},
		{"missing_prefix", strings.Repeat("00", 16)},
		{"invalid_hex", "0x" + strings.Repeat("gg", 16)},
		{"wrong_type", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var result any
			err := client.CallContext(t.Context(), &result, "engine_getBlobsV4", []common.Hash{}, tc.mask)
			var rpcErr rpc.Error
			require.ErrorAs(t, err, &rpcErr)
			require.Equal(t, -32602, rpcErr.ErrorCode())
		})
	}
}

func TestGetBlobsV4RequestLimit(t *testing.T) {
	client := newGetBlobsV4Client(t, blobGetterFunc(func(hashes []common.Hash) []txpool.PoolBlobBundle {
		return make([]txpool.PoolBlobBundle, len(hashes))
	}))
	for _, count := range []int{0, 128, 129} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			var result []*engine_types.BlobCellsAndProofsV1
			err := client.CallContext(t.Context(), &result, "engine_getBlobsV4", make([]common.Hash, count), make(hexutil.Bytes, 16))
			if count > 128 {
				var rpcErr rpc.Error
				require.ErrorAs(t, err, &rpcErr)
				require.Equal(t, -38004, rpcErr.ErrorCode())
				return
			}
			require.NoError(t, err)
			require.NotNil(t, result)
			require.Equal(t, make([]*engine_types.BlobCellsAndProofsV1, count), result)
		})
	}
}

func TestGetBlobsV4PoolDisabled(t *testing.T) {
	client := newGetBlobsV4Client(t, nil)
	var result json.RawMessage
	require.NoError(t, client.CallContext(t.Context(), &result, "engine_getBlobsV4", []common.Hash{{1}}, make(hexutil.Bytes, 16)))
	require.JSONEq(t, "null", string(result))
}

func TestGetBlobsV4Unavailable(t *testing.T) {
	for _, tc := range []struct {
		name   string
		getter txpool.BlobGetter
	}{
		{"unavailable", blobGetterFunc(func([]common.Hash) []txpool.PoolBlobBundle { return nil })},
		{"invalid_response_length", blobGetterFunc(func([]common.Hash) []txpool.PoolBlobBundle {
			return make([]txpool.PoolBlobBundle, 2)
		})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := newGetBlobsV4Client(t, tc.getter)
			var result json.RawMessage
			err := client.CallContext(t.Context(), &result, "engine_getBlobsV4", []common.Hash{{1}}, make(hexutil.Bytes, 16))
			require.NoError(t, err)
			require.JSONEq(t, "null", string(result))
		})
	}
}

func TestGetBlobsV4JSONRPCClient(t *testing.T) {
	client := &JsonRpcClient{rpcClient: newGetBlobsV4Client(t, blobGetterFunc(func(hashes []common.Hash) []txpool.PoolBlobBundle {
		return make([]txpool.PoolBlobBundle, len(hashes))
	}))}
	result, err := client.GetBlobsV4(t.Context(), []common.Hash{{1}, {2}}, make(hexutil.Bytes, 16))
	require.NoError(t, err)
	require.Equal(t, []*engine_types.BlobCellsAndProofsV1{nil, nil}, result)
}

func TestGetBlobsV4InvalidBlobLength(t *testing.T) {
	for _, size := range []int{1, len(goethkzg.Blob{}) - 1, len(goethkzg.Blob{}) + 1} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			hash := common.Hash{1}
			client := newGetBlobsV4Client(t, blobGetterMap{hash: {
				Blob:   make([]byte, size),
				Proofs: make([]goethkzg.KZGProof, goethkzg.CellsPerExtBlob),
			}})
			var result []*engine_types.BlobCellsAndProofsV1
			err := client.CallContext(t.Context(), &result, "engine_getBlobsV4", []common.Hash{hash}, make(hexutil.Bytes, 16))
			require.NoError(t, err)
			require.Equal(t, []*engine_types.BlobCellsAndProofsV1{nil}, result)
		})
	}
}

func TestGetBlobsV4Canceled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	server := &EngineServer{logger: log.New(), blobGetter: blobGetterMap{}}
	result, err := server.GetBlobsV4(ctx, []common.Hash{{1}}, make(hexutil.Bytes, 16))
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, result)
}

func canonicalHashAt(t *testing.T, db kv.TemporalRoDB, blockNum uint64) common.Hash {
	t.Helper()
	var hash common.Hash
	err := db.View(context.Background(), func(tx kv.Tx) error {
		var err error
		hash, err = rawdb.ReadCanonicalHash(tx, blockNum)
		return err
	})
	require.NoError(t, err)
	return hash
}

func writeBlockAccessListBytes(t *testing.T, db kv.TemporalRwDB, blockHash common.Hash, blockNum uint64, balBytes []byte) {
	t.Helper()
	err := db.Update(context.Background(), func(tx kv.RwTx) error {
		return rawdb.WriteBlockAccessListBytes(tx, blockHash, blockNum, balBytes)
	})
	require.NoError(t, err)
}

func TestGetPayloadBodiesByHashV2(t *testing.T) {
	mockSentry := execmoduletester.New(t, execmoduletester.WithTxPool(), execmoduletester.WithChainConfig(chain.AllProtocolChanges))
	req := require.New(t)
	oneBlockStep(mockSentry, req)

	executionRpc := mockSentry.ExecModule
	maxReorgDepth := ethconfig.Defaults.MaxReorgDepth
	downloader := engine_block_downloader.NewEngineBlockDownloader(t.Context(), mockSentry.Log, executionRpc, nil, nil, mockSentry.ChainConfig, ethconfig.Sync{}, nil)
	engineServer := NewEngineServer(mockSentry.Log, mockSentry.ChainConfig, executionRpc, downloader, false, false, false, true, nil, nil, ethconfig.Defaults.FcuTimeout, maxReorgDepth)

	const blockNum = 1
	blockHash := canonicalHashAt(t, mockSentry.DB, blockNum)
	req.NotEqual(common.Hash{}, blockHash)

	ctx := context.Background()

	// Amsterdam-enabled chains always have a BAL written by GenerateChain
	bodies, err := engineServer.GetPayloadBodiesByHashV2(ctx, []common.Hash{blockHash})
	req.NoError(err)
	req.Len(bodies, 1)
	req.NotNil(bodies[0])
	req.NotNil(bodies[0].BlockAccessList)
	req.NotEmpty(*bodies[0].BlockAccessList)

	// Overwrite with a non-empty BAL and verify it's returned
	balBytes := []byte{0x01, 0x02, 0x03}
	writeBlockAccessListBytes(t, mockSentry.DB, blockHash, blockNum, balBytes)

	bodies, err = engineServer.GetPayloadBodiesByHashV2(ctx, []common.Hash{blockHash})
	req.NoError(err)
	req.Len(bodies, 1)
	req.NotNil(bodies[0])
	req.NotNil(bodies[0].BlockAccessList)
	req.Equal(hexutil.Bytes(balBytes), *bodies[0].BlockAccessList)
}

func TestGetPayloadBodiesByRangeV2(t *testing.T) {
	mockSentry := execmoduletester.New(t, execmoduletester.WithTxPool(), execmoduletester.WithChainConfig(chain.AllProtocolChanges))
	req := require.New(t)
	oneBlockSteps(mockSentry, req, 2)

	executionRpc := mockSentry.ExecModule
	maxReorgDepth := ethconfig.Defaults.MaxReorgDepth
	engineServer := NewEngineServer(mockSentry.Log, mockSentry.ChainConfig, executionRpc, nil, false, false, false, true, nil, nil, ethconfig.Defaults.FcuTimeout, maxReorgDepth)

	const (
		start = 1
		count = 2
	)
	blockHash1 := canonicalHashAt(t, mockSentry.DB, start)
	blockHash2 := canonicalHashAt(t, mockSentry.DB, start+1)
	req.NotEqual(common.Hash{}, blockHash1)
	req.NotEqual(common.Hash{}, blockHash2)

	ctx := context.Background()

	// Amsterdam-enabled chains always have a BAL written by GenerateChain
	bodies, err := engineServer.GetPayloadBodiesByRangeV2(ctx, start, count)
	req.NoError(err)
	req.Len(bodies, 2)
	req.NotNil(bodies[0])
	req.NotNil(bodies[1])
	req.NotNil(bodies[0].BlockAccessList)
	req.NotNil(bodies[1].BlockAccessList)
	req.NotEmpty(*bodies[0].BlockAccessList)
	req.NotEmpty(*bodies[1].BlockAccessList)

	// Overwrite with non-empty BALs and verify they're returned
	balBytes1 := []byte{0x01, 0x02, 0x03}
	balBytes2 := []byte{0x04, 0x05, 0x06}
	writeBlockAccessListBytes(t, mockSentry.DB, blockHash1, start, balBytes1)
	writeBlockAccessListBytes(t, mockSentry.DB, blockHash2, start+1, balBytes2)

	bodies, err = engineServer.GetPayloadBodiesByRangeV2(ctx, start, count)
	req.NoError(err)
	req.Len(bodies, 2)
	req.NotNil(bodies[0])
	req.NotNil(bodies[1])
	req.NotNil(bodies[0].BlockAccessList)
	req.NotNil(bodies[1].BlockAccessList)
	req.Equal(hexutil.Bytes(balBytes1), *bodies[0].BlockAccessList)
	req.Equal(hexutil.Bytes(balBytes2), *bodies[1].BlockAccessList)
}

// TestQuickStatusHeaderLookup pins how the known-block check looks up its block. A new payload
// passes its number: a hash-only lookup of a block that is not stored yet searches every header
// snapshot file before it misses. A forkchoice update does not know its head's number (it passes
// 0), so it must look the head up by hash only.
func TestQuickStatusHeaderLookup(t *testing.T) {
	t.Parallel()

	parent := makeParentHeader(1000)
	parentHash := parent.Hash()
	blockHash := common.Hash{0x42}
	payloadNumber := parent.Number.Uint64() + 1

	for _, test := range []struct {
		name       string
		newPayload bool
		number     uint64
		wantNumber *uint64
	}{
		{name: "newPayload", newPayload: true, number: payloadNumber, wantNumber: &payloadNumber},
		{name: "forkchoiceUpdated"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			var lookups int
			stub := &stubExecutionModule{
				getHeaderFunc: func(_ context.Context, hash *common.Hash, number *uint64) (*types.Header, error) {
					if hash != nil && *hash == blockHash {
						lookups++
						require.Equal(t, test.wantNumber, number)
						return nil, nil
					}
					return getHeaderReturning(parentHash, parent)(context.Background(), hash, number)
				},
			}

			cfg := preCancunChainConfig()
			ctx := context.Background()
			downloader := engine_block_downloader.NewEngineBlockDownloader(ctx, log.New(), stub, nil, nil, cfg, ethconfig.Sync{}, nil)
			srv := NewEngineServer(log.New(), cfg, stub, downloader, false, false, true, true, nil, nil, 0, 0)

			var knownParent *types.Header
			if test.newPayload {
				knownParent = parent
			}
			_, err := srv.getQuickPayloadStatusIfPossible(ctx, blockHash, test.number, parentHash, knownParent, test.newPayload, defaultReadinessWait)
			require.NoError(t, err)
			require.Equal(t, 1, lookups)
		})
	}
}

func TestQuickStatusCanonicalLookup(t *testing.T) {
	t.Parallel()

	header := makeParentHeader(1000)
	blockHash := header.Hash()
	lookupErr := errors.New("canonical hash lookup failed")
	for _, test := range []struct {
		name       string
		newPayload bool
	}{
		{name: "newPayload", newPayload: true},
		{name: "forkchoiceUpdated"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			var lookedUp bool
			module := &stubExecutionModule{
				getHeaderFunc: getHeaderReturning(blockHash, header),
				isCanonicalHashFunc: func(context.Context, common.Hash) (bool, error) {
					lookedUp = true
					return false, lookupErr
				},
			}
			cfg := preCancunChainConfig()
			downloader := engine_block_downloader.NewEngineBlockDownloader(t.Context(), log.New(), module, nil, nil, cfg, ethconfig.Sync{}, nil)
			srv := NewEngineServer(log.New(), cfg, module, downloader, false, false, false, true, nil, nil, 0, 0)

			status, err := srv.getQuickPayloadStatusIfPossible(t.Context(), blockHash, header.Number.Uint64(), header.ParentHash, nil, test.newPayload, defaultReadinessWait)
			if test.newPayload {
				require.ErrorIs(t, err, lookupErr)
			} else {
				require.NoError(t, err)
			}
			require.Nil(t, status)
			require.Equal(t, test.newPayload, lookedUp)
		})
	}
}

func TestValidatedPayloadStatusAnswersSyncingWhenTooFarAway(t *testing.T) {
	var e EngineServer
	result := execmodule.ValidationResult{ValidationStatus: execmodule.ExecutionStatusTooFarAway}
	resp, err := e.validatedPayloadStatus(t.Context(), types.NewBlockWithHeader(&types.Header{}, nil), result)
	require.NoError(t, err)
	require.Equal(t, engine_types.SyncingStatus, resp.Status)
	require.Nil(t, resp.LatestValidHash)
	require.Nil(t, resp.ValidationError)
}

func newEngineServerWithReorgDepth(t *testing.T, m *execmoduletester.ExecModuleTester, module execmodule.ExecutionModule, maxReorgDepth uint64) *EngineServer {
	downloader := engine_block_downloader.NewEngineBlockDownloader(t.Context(), m.Log, module, nil, nil, m.ChainConfig, ethconfig.Sync{}, nil)
	srv := NewEngineServer(m.Log, m.ChainConfig, module, downloader, false, false, false, true, nil, nil, 0, maxReorgDepth)
	srv.test = true
	return srv
}

func newPayloadV2(t *testing.T, srv *EngineServer, block *types.Block) *engine_types.PayloadStatus {
	t.Helper()
	payload, err := engine_types.ExecutionPayloadFromBlock(block)
	require.NoError(t, err)
	status, err := srv.NewPayloadV2(t.Context(), payload)
	require.NoError(t, err)
	return status
}

// forkchoiceV2AndWait also waits for the background commit, after which the execution module is
// idle and validates the next payload.
func forkchoiceV2AndWait(t *testing.T, srv *EngineServer, head common.Hash) *engine_types.PayloadStatus {
	t.Helper()
	r, err := srv.ForkchoiceUpdatedV2(t.Context(), &engine_types.ForkChoiceState{HeadHash: head}, nil)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		ready, err := srv.executionService.Ready(t.Context())
		return err == nil && ready
	}, time.Minute, time.Millisecond)
	return r.PayloadStatus
}

func payloadStatusJSON(t *testing.T, status *engine_types.PayloadStatus) string {
	t.Helper()
	encoded, err := json.Marshal(status)
	require.NoError(t, err)
	return string(encoded)
}

func requireBodiesServedByHash(t *testing.T, srv *EngineServer, wantPresent []bool, hashes ...common.Hash) {
	t.Helper()
	require.Len(t, wantPresent, len(hashes), "each requested hash needs an expectation")
	bodiesV1, err := srv.GetPayloadBodiesByHashV1(t.Context(), hashes)
	require.NoError(t, err, "GetPayloadBodiesByHashV1")
	require.Len(t, bodiesV1, len(hashes), "V1")
	bodiesV2, err := srv.GetPayloadBodiesByHashV2(t.Context(), hashes)
	require.NoError(t, err, "GetPayloadBodiesByHashV2")
	require.Len(t, bodiesV2, len(hashes), "V2")
	for i, hash := range hashes {
		require.Equal(t, wantPresent[i], bodiesV1[i] != nil, "V1 body for %s", hash)
		require.Equal(t, wantPresent[i], bodiesV2[i] != nil, "V2 body for %s", hash)
	}
}

// storingAfterValidation stores the block again right after the first validation of its hash, as
// a concurrent insertion of the same block can.
type storingAfterValidation struct {
	execmodule.ExecutionModule
	t      *testing.T
	block  *types.Block
	stored atomic.Bool
}

func (m *storingAfterValidation) ValidateChain(ctx context.Context, block *types.Block) (execmodule.ValidationResult, error) {
	result, err := m.ExecutionModule.ValidateChain(ctx, block)
	m.storeAfterFirstValidation(ctx, block)
	return result, err
}

func (m *storingAfterValidation) ValidateChainAndView(ctx context.Context, block *types.Block, wait time.Duration, fn execmodule.BlockStateView) (execmodule.ValidationResult, func() error, error) {
	result, view, err := m.ExecutionModule.ValidateChainAndView(ctx, block, wait, fn)
	m.storeAfterFirstValidation(ctx, block)
	return result, view, err
}

func (m *storingAfterValidation) storeAfterFirstValidation(ctx context.Context, block *types.Block) {
	if block.Hash() == m.block.Hash() && m.stored.CompareAndSwap(false, true) {
		_, insertErr := m.ExecutionModule.InsertBlocks(ctx, []*types.Block{m.block})
		require.NoError(m.t, insertErr)
	}
}

func withHeaderChange(block *types.Block, change func(*types.Header)) *types.Block {
	header := types.CopyHeader(block.HeaderNoCopy())
	change(header)
	return types.NewBlockFromStorage(header.Hash(), header, block.Transactions(), block.Uncles(), block.Withdrawals(), nil)
}

func withInvalidGasLimit(block *types.Block) *types.Block {
	return withHeaderChange(block, func(header *types.Header) { header.GasLimit *= 2 })
}

func TestGetPayloadBodiesByHashOmitsAnInvalidBlockStoredAfterItsValidation(t *testing.T) {
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(&types.Genesis{Config: preCancunChainConfig()}))
	chain, err := m.GenerateChain(2, func(int, *blockgen.BlockGen) {})
	require.NoError(t, err)
	block1, block2 := chain.Blocks[0], withInvalidGasLimit(chain.Blocks[1])
	srv := newEngineServerWithReorgDepth(t, m, &storingAfterValidation{ExecutionModule: m.ExecModule, t: t, block: block2}, 2)

	require.Equal(t, engine_types.ValidStatus, newPayloadV2(t, srv, block1).Status)
	require.Equal(t, engine_types.ValidStatus, forkchoiceV2AndWait(t, srv, block1.Hash()).Status)
	for _, request := range []string{"first", "repeated"} {
		t.Logf("%s newPayload request", request)
		require.Equal(t, engine_types.InvalidStatus, newPayloadV2(t, srv, block2).Status)
		require.NotNil(t, srv.chainRW.GetHeader(t.Context(), block2.Hash(), block2.NumberU64()), "the test needs the invalid block stored")

		requireBodiesServedByHash(t, srv, []bool{true, false}, block1.Hash(), block2.Hash())
	}
}

// witnessChain is a committed genesis with a four-block chain of transfers and a three-block side fork on it, none of
// them sent to the server yet.
type witnessChain struct {
	t      *testing.T
	srv    *EngineServer
	blocks []*types.Block
	side   []*types.Block
}

func newWitnessChain(t *testing.T, wrap func(*execmoduletester.ExecModuleTester, []*types.Block) execmodule.ExecutionModule, opts ...execmoduletester.Option) *witnessChain {
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	sender := crypto.PubkeyToAddress(key.PublicKey)
	genesis := &types.Genesis{Config: preCancunChainConfig(), Alloc: types.GenesisAlloc{sender: {Balance: big.NewInt(1e18)}}}
	m := execmoduletester.New(t, append([]execmoduletester.Option{execmoduletester.WithGenesisSpec(genesis), execmoduletester.WithKey(key)}, opts...)...)
	transfer := func(to common.Address) func(int, *blockgen.BlockGen) {
		return func(i int, b *blockgen.BlockGen) {
			txn, err := types.SignTx(types.NewTransaction(uint64(i), to, uint256.NewInt(uint64(i+1)), 21_000, uint256.NewInt(m.Genesis.BaseFee().Uint64()), nil), *types.LatestSignerForChainID(nil), key)
			require.NoError(t, err)
			b.AddTx(txn)
		}
	}
	chain, err := m.GenerateChain(4, transfer(common.Address{0x01}))
	require.NoError(t, err)
	side, err := m.GenerateChain(3, func(i int, b *blockgen.BlockGen) {
		b.SetCoinbase(common.Address{0x99})
		transfer(common.Address{0x02})(i, b)
	})
	require.NoError(t, err)
	var module execmodule.ExecutionModule = m.ExecModule
	if wrap != nil {
		module = wrap(m, chain.Blocks)
	}
	srv := newEngineServerWithReorgDepth(t, m, module, 16)
	srv.witnessBuilder = jsonrpc.NewPrivateDebugAPI(jsonrpc.NewBaseApi(nil, m.StateCache, m.BlockReader, m.Engine, &rpccfg.BaseApiConfig{Dirs: m.Dirs}), m.DB, nil, &rpccfg.DebugApiConfig{})
	return &witnessChain{t: t, srv: srv, blocks: chain.Blocks, side: side.Blocks}
}

// witness sends block as the witness route does.
func (c *witnessChain) witness(block *types.Block) (*engine_types.PayloadStatus, *jsonrpc.ExecutionWitnessResult, error) {
	payload, err := engine_types.ExecutionPayloadFromBlock(block)
	require.NoError(c.t, err)
	var witness *jsonrpc.ExecutionWitnessResult
	var witnessErr error
	status, err := c.srv.newPayload(c.t.Context(), payload, nil, nil, nil, clparams.CapellaVersion, false, func(blockHash common.Hash, built *jsonrpc.ExecutionWitnessResult) {
		witness, witnessErr = c.srv.payloadWitness(c.t.Context(), blockHash, built)
	})
	require.NoError(c.t, err)
	return status, witness, witnessErr
}

func (c *witnessChain) requireWitness(block *types.Block) *jsonrpc.ExecutionWitnessResult {
	c.t.Helper()
	status, witness, err := c.witness(block)
	require.Equal(c.t, engine_types.ValidStatus, status.Status)
	require.NoError(c.t, err)
	require.NotEmpty(c.t, witness.State)
	return witness
}

func (c *witnessChain) dropCachedWitnesses() {
	c.srv.payloadWitnesses = jsonrpc.NewWitnessResultCache(payloadWitnessCacheSize, payloadWitnessCacheBytes)
}

// requireCommittedWitnesses checks each witness against the one rebuilt from the committed changesets of its block.
func (c *witnessChain) requireCommittedWitnesses(blocks []*types.Block, witnesses []*jsonrpc.ExecutionWitnessResult) {
	c.t.Helper()
	c.dropCachedWitnesses()
	for i, witness := range witnesses {
		committed := c.requireWitness(blocks[i])
		require.Equal(c.t, committed.State, witness.State, "block %d", blocks[i].NumberU64())
		require.Equal(c.t, committed.Codes, witness.Codes, "block %d", blocks[i].NumberU64())
		require.Equal(c.t, committed.Headers, witness.Headers, "block %d", blocks[i].NumberU64())
	}
}

// commitWithWitnesses commits blocks one by one through the witness route.
func (c *witnessChain) commitWithWitnesses(blocks []*types.Block) []*jsonrpc.ExecutionWitnessResult {
	c.t.Helper()
	var witnesses []*jsonrpc.ExecutionWitnessResult
	for _, block := range blocks {
		witnesses = append(witnesses, c.requireWitness(block))
		require.Equal(c.t, engine_types.ValidStatus, forkchoiceV2AndWait(c.t, c.srv, block.Hash()).Status)
	}
	return witnesses
}

func storingFirstBlockAfterValidation(t *testing.T) func(*execmoduletester.ExecModuleTester, []*types.Block) execmodule.ExecutionModule {
	return func(m *execmoduletester.ExecModuleTester, blocks []*types.Block) execmodule.ExecutionModule {
		return &storingAfterValidation{ExecutionModule: m.ExecModule, t: t, block: blocks[0]}
	}
}

// A block insertion that takes the execution module as soon as the validation releases it, as the background block
// downloader can, drops the validated state; the payload witness must still be built from that state.
func TestNewPayloadWitnessSurvivesAnInsertionAfterValidation(t *testing.T) {
	c := newWitnessChain(t, storingFirstBlockAfterValidation(t))

	c.requireWitness(c.blocks[0])
}

// A payload validated by a plain newPayload whose retained state a block insertion drops is still a VALID payload with
// a witness.
func TestNewPayloadWitnessForAValidPayloadWhoseStateWasDropped(t *testing.T) {
	c := newWitnessChain(t, storingFirstBlockAfterValidation(t))
	require.Equal(t, engine_types.ValidStatus, newPayloadV2(t, c.srv, c.blocks[0]).Status)

	c.requireWitness(c.blocks[0])
}

// onValid gets the witness the validation built, so an eviction from the shared cache before onValid loses nothing.
func TestNewPayloadWitnessSurvivesAnEvictionBeforeOnValid(t *testing.T) {
	c := newWitnessChain(t, nil)
	payload, err := engine_types.ExecutionPayloadFromBlock(c.blocks[0])
	require.NoError(t, err)
	var witness *jsonrpc.ExecutionWitnessResult
	var witnessErr error
	status, err := c.srv.newPayload(t.Context(), payload, nil, nil, nil, clparams.CapellaVersion, false, func(blockHash common.Hash, built *jsonrpc.ExecutionWitnessResult) {
		c.dropCachedWitnesses()
		witness, witnessErr = c.srv.payloadWitness(t.Context(), blockHash, built)
	})
	require.NoError(t, err)
	require.Equal(t, engine_types.ValidStatus, status.Status)
	require.NoError(t, witnessErr)
	require.NotEmpty(t, witness.State)
}

func TestNewPayloadWitnessForAValidPayloadThatIsNoLongerTheRetainedTip(t *testing.T) {
	c := newWitnessChain(t, nil)
	witnesses := []*jsonrpc.ExecutionWitnessResult{c.requireWitness(c.blocks[0]), c.requireWitness(c.blocks[1])}
	c.dropCachedWitnesses()

	for i, witness := range witnesses {
		require.Equal(t, witness, c.requireWitness(c.blocks[i]), "block %d", c.blocks[i].NumberU64())
	}
}

func TestNewPayloadWitnessForChildrenOfUncommittedPayloads(t *testing.T) {
	c := newWitnessChain(t, nil)
	c.requireWitness(c.blocks[0])
	forkchoiceV2AndWait(t, c.srv, c.blocks[0].Hash())

	uncommitted := []*jsonrpc.ExecutionWitnessResult{c.requireWitness(c.blocks[1]), c.requireWitness(c.blocks[2]), c.requireWitness(c.blocks[3])}

	require.Equal(t, engine_types.ValidStatus, forkchoiceV2AndWait(t, c.srv, c.blocks[3].Hash()).Status)
	c.requireCommittedWitnesses(c.blocks[1:], uncommitted)
}

func TestNewPayloadWitnessForASideFork(t *testing.T) {
	c := newWitnessChain(t, nil)
	c.commitWithWitnesses(c.blocks[:2])

	side := []*jsonrpc.ExecutionWitnessResult{c.requireWitness(c.side[0]), c.requireWitness(c.side[1]), c.requireWitness(c.side[2])}

	require.Equal(t, engine_types.ValidStatus, forkchoiceV2AndWait(t, c.srv, c.side[2].Hash()).Status)
	c.requireCommittedWitnesses(c.side, side)
}

func TestNewPayloadWitnessForAReorgedOutPayload(t *testing.T) {
	c := newWitnessChain(t, nil)
	canonical := c.commitWithWitnesses(c.blocks[:2])
	for _, block := range c.side {
		require.Equal(t, engine_types.ValidStatus, newPayloadV2(t, c.srv, block).Status)
	}
	require.Equal(t, engine_types.ValidStatus, forkchoiceV2AndWait(t, c.srv, c.side[2].Hash()).Status)
	c.dropCachedWitnesses()

	for i, witness := range canonical {
		require.Equal(t, witness, c.requireWitness(c.blocks[i]), "block %d", c.blocks[i].NumberU64())
	}
}

// The background commit of a forkchoice update holds the execution module after the update is answered; a witness
// request for the new head right after it must not wait for the module.
func TestNewPayloadWitnessForACommittedPayloadWhileTheModuleIsBusy(t *testing.T) {
	var hold atomic.Bool
	committed, release := make(chan struct{}), make(chan struct{})
	observer := func(ctx context.Context, p execmodule.StateTransitionPoint) {
		if p == execmodule.StateTransitionCommitComplete && hold.CompareAndSwap(true, false) {
			close(committed)
			select {
			case <-release:
			case <-ctx.Done():
			}
		}
	}
	c := newWitnessChain(t, nil, execmoduletester.WithParallelStateFlushing(true), execmoduletester.WithStateTransitionObserver(observer))
	t.Cleanup(func() { close(release) })
	require.Equal(t, engine_types.ValidStatus, newPayloadV2(t, c.srv, c.blocks[0]).Status)
	hold.Store(true)
	r, err := c.srv.ForkchoiceUpdatedV2(t.Context(), &engine_types.ForkChoiceState{HeadHash: c.blocks[0].Hash()}, nil)
	require.NoError(t, err)
	require.Equal(t, engine_types.ValidStatus, r.PayloadStatus.Status)
	<-committed

	c.requireWitness(c.blocks[0])
}

// A known VALID payload whose state must be rebuilt gets SYNCING while the module is busy, as /payloads answers.
func TestNewPayloadWitnessAnswersSyncingWhenTheModuleIsBusy(t *testing.T) {
	srv, stub, payload := newValidPayloadServer(t)
	parentHeader := stub.getHeaderFunc
	stub.getHeaderFunc = func(ctx context.Context, blockHash *common.Hash, blockNumber *uint64) (*types.Header, error) {
		if blockHash != nil && *blockHash == payload.BlockHash {
			return &types.Header{Number: *uint256.NewInt(uint64(payload.BlockNumber))}, nil
		}
		return parentHeader(ctx, blockHash, blockNumber)
	}
	stub.isValidatedFunc = func(hash common.Hash) bool { return hash == payload.BlockHash }
	stub.validateChainBlockFunc = func(context.Context, *types.Block) (execmodule.ValidationResult, error) {
		return execmodule.ValidationResult{ValidationStatus: execmodule.ExecutionStatusBusy}, nil
	}

	onValidCalled := false
	status, err := srv.newPayload(t.Context(), payload, nil, nil, nil, clparams.CapellaVersion, false, func(common.Hash, *jsonrpc.ExecutionWitnessResult) { onValidCalled = true })
	require.NoError(t, err)
	require.Equal(t, engine_types.SyncingStatus, status.Status)
	require.False(t, onValidCalled)
}

func TestGetPayloadBodiesByHashOmitsABlockRejectedByAForkchoiceUpdate(t *testing.T) {
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(&types.Genesis{Config: preCancunChainConfig()}))
	chain, err := m.GenerateChain(1, func(int, *blockgen.BlockGen) {})
	require.NoError(t, err)
	block := withHeaderChange(chain.Blocks[0], func(header *types.Header) { header.Root = common.Hash{0x01} })
	srv := newEngineServerWithReorgDepth(t, m, m.ExecModule, 1)

	require.Equal(t, engine_types.AcceptedStatus, newPayloadV2(t, srv, block).Status, "the block must be stored without a validation")
	require.Equal(t, engine_types.InvalidStatus, forkchoiceV2AndWait(t, srv, block.Hash()).Status)
	require.NotNil(t, srv.chainRW.GetHeader(t.Context(), block.Hash(), block.NumberU64()), "the test needs the rejected block stored")

	requireBodiesServedByHash(t, srv, []bool{true, false}, m.Genesis.Hash(), block.Hash())
}

func TestGetPayloadBodiesByHashOmitsABlockRejectedForABadAncestor(t *testing.T) {
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(&types.Genesis{Config: preCancunChainConfig()}))
	chain, err := m.GenerateChain(5, func(int, *blockgen.BlockGen) {})
	require.NoError(t, err)
	block1, bad := chain.Blocks[0], withInvalidGasLimit(chain.Blocks[1])
	child := withHeaderChange(chain.Blocks[2], func(header *types.Header) { header.ParentHash = bad.Hash() })
	head := withHeaderChange(chain.Blocks[3], func(header *types.Header) { header.ParentHash = child.Hash() })
	headChild := withHeaderChange(chain.Blocks[4], func(header *types.Header) { header.ParentHash = head.Hash() })
	srv := newEngineServerWithReorgDepth(t, m, m.ExecModule, 2)

	require.Equal(t, engine_types.ValidStatus, newPayloadV2(t, srv, block1).Status)
	for _, block := range []*types.Block{bad, child, head} {
		require.Equal(t, engine_types.AcceptedStatus, newPayloadV2(t, srv, block).Status, "the block must be stored without a validation")
	}
	require.Equal(t, engine_types.ValidStatus, forkchoiceV2AndWait(t, srv, block1.Hash()).Status)
	badStatus := newPayloadV2(t, srv, bad)
	require.Equal(t, engine_types.InvalidStatus, badStatus.Status)
	require.Nil(t, srv.chainRW.GetHeader(t.Context(), bad.Hash(), bad.NumberU64()), "the test needs the bad ancestor removed")

	rejected := forkchoiceV2AndWait(t, srv, head.Hash())
	require.Equal(t, engine_types.InvalidStatus, rejected.Status)
	require.Equal(t, block1.Hash(), *rejected.LatestValidHash)
	require.EqualError(t, rejected.ValidationError.Error(), fmt.Sprintf("ancestor %s rejected: %s", bad.Hash(), badStatus.ValidationError.Error()))
	require.NotNil(t, srv.chainRW.GetHeader(t.Context(), head.Hash(), head.NumberU64()), "the test needs the rejected block stored")
	requireBodiesServedByHash(t, srv, []bool{true, false}, block1.Hash(), head.Hash())

	require.JSONEq(t, payloadStatusJSON(t, rejected), payloadStatusJSON(t, forkchoiceV2AndWait(t, srv, head.Hash())), "a repeated forkchoice update")
	require.JSONEq(t, payloadStatusJSON(t, rejected), payloadStatusJSON(t, newPayloadV2(t, srv, head)), "a later newPayload")

	headChildStatus := newPayloadV2(t, srv, headChild)
	require.Equal(t, engine_types.InvalidStatus, headChildStatus.Status)
	require.Equal(t, block1.Hash(), *headChildStatus.LatestValidHash)
	require.EqualError(t, headChildStatus.ValidationError.Error(), fmt.Sprintf("ancestor %s rejected: %s", head.Hash(), rejected.ValidationError.Error()))
}
