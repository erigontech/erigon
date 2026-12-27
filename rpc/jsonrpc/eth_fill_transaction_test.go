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
	"encoding/json"
	"errors"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/erigontech/erigon/cmd/rpcdaemon/rpcdaemontest"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/gointerfaces/txpoolproto"
	"github.com/erigontech/erigon/rpc/ethapi"
)

// errPoolClient simulates a txpool gRPC call failure.
type errPoolClient struct{ stubTxPoolClient }

func (errPoolClient) Nonce(_ context.Context, _ *txpoolproto.NonceRequest, _ ...grpc.CallOption) (*txpoolproto.NonceReply, error) {
	return nil, errors.New("pool unavailable")
}

// fixedNoncePoolClient always reports a specific pending nonce for the sender.
type fixedNoncePoolClient struct {
	stubTxPoolClient
	nonce uint64
}

func (c fixedNoncePoolClient) Nonce(_ context.Context, _ *txpoolproto.NonceRequest, _ ...grpc.CallOption) (*txpoolproto.NonceReply, error) {
	return &txpoolproto.NonceReply{Found: true, Nonce: c.nonce}, nil
}

// newLondonApiForTest returns an API backed by a fresh London-activated chain (genesis only).
// The genesis baseFee is params.InitialBaseFee (1_000_000_000 wei).
func newLondonApiForTest(t *testing.T) *APIImpl {
	londonCfg := &chain.Config{
		ChainID:               uint256.NewInt(1337),
		Rules:                 chain.EtHashRules,
		HomesteadBlock:        common.NewUint64(0),
		TangerineWhistleBlock: common.NewUint64(0),
		SpuriousDragonBlock:   common.NewUint64(0),
		ByzantiumBlock:        common.NewUint64(0),
		ConstantinopleBlock:   common.NewUint64(0),
		PetersburgBlock:       common.NewUint64(0),
		IstanbulBlock:         common.NewUint64(0),
		MuirGlacierBlock:      common.NewUint64(0),
		BerlinBlock:           common.NewUint64(0),
		LondonBlock:           common.NewUint64(0),
		Ethash:                new(chain.EthashConfig),
	}
	m := execmoduletester.New(t, execmoduletester.WithChainConfig(londonCfg))
	return newEthApiForTest(newBaseApiForTest(m), m.DB, stubTxPoolClient{}, nil)
}

func testJsonAuthorization(addr common.Address) types.JsonAuthorization {
	return types.JsonAuthorization{}.FromAuthorization(types.Authorization{
		ChainID: *uint256.NewInt(1337),
		Address: addr,
		Nonce:   1,
		YParity: 1,
		R:       *uint256.NewInt(0x1111),
		S:       *uint256.NewInt(0x2222),
	})
}

func TestFillTransactionFillsDefaults(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, stubTxPoolClient{}, nil)

	from := common.HexToAddress("0x71562b71999873db5b286df957af199ec94617f7")
	to := common.HexToAddress("0x0d3ab14bbad3d99f4203bd7a11acb94882050e7e")

	result, err := api.FillTransaction(context.Background(), ethapi.CallArgs{
		From: &from,
		To:   &to,
	})
	require.NoError(t, err)
	require.NotNil(t, result)
	require.NotEmpty(t, result.Raw)
	require.NotNil(t, result.Tx)
	require.Greater(t, uint64(result.Tx.Gas), uint64(0))
	require.NotNil(t, result.Tx.GasPrice)
	require.True(t, !(*uint256.Int)(result.Tx.GasPrice).IsZero() || result.Tx.MaxFeePerGas != nil)
}

func TestFillTransactionConflictingFees(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, stubTxPoolClient{}, nil)

	from := common.HexToAddress("0x71562b71999873db5b286df957af199ec94617f7")
	to := common.HexToAddress("0x0d3ab14bbad3d99f4203bd7a11acb94882050e7e")
	gasPrice := (*hexutil.U256)(uint256.NewInt(1e9))
	maxFeePerGas := (*hexutil.U256)(uint256.NewInt(2e9))

	_, err := api.FillTransaction(context.Background(), ethapi.CallArgs{
		From:         &from,
		To:           &to,
		GasPrice:     gasPrice,
		MaxFeePerGas: maxFeePerGas,
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "gasPrice")
}

func TestFillTransactionChainIDMismatch(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, stubTxPoolClient{}, nil)

	from := common.HexToAddress("0x71562b71999873db5b286df957af199ec94617f7")
	to := common.HexToAddress("0x0d3ab14bbad3d99f4203bd7a11acb94882050e7e")
	wrongChainID := (*hexutil.U256)(uint256.NewInt(999999))

	_, err := api.FillTransaction(context.Background(), ethapi.CallArgs{
		From:    &from,
		To:      &to,
		ChainID: wrongChainID,
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "chainId")
}

func TestFillTransactionContractCreationNoData(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, stubTxPoolClient{}, nil)

	from := common.HexToAddress("0x71562b71999873db5b286df957af199ec94617f7")

	_, err := api.FillTransaction(context.Background(), ethapi.CallArgs{
		From: &from,
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "contract creation")
}

func TestFillTransactionNoFrom(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, stubTxPoolClient{}, nil)

	to := common.HexToAddress("0x0d3ab14bbad3d99f4203bd7a11acb94882050e7e")

	result, err := api.FillTransaction(context.Background(), ethapi.CallArgs{
		To: &to,
	})
	require.NoError(t, err)
	require.NotNil(t, result)
	require.Equal(t, hexutil.Uint64(0), result.Tx.Nonce, "nonce must default to 0 when From is absent")
}

func TestFillTransactionExplicitNoncePreserved(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, stubTxPoolClient{}, nil)

	from := common.HexToAddress("0x71562b71999873db5b286df957af199ec94617f7")
	to := common.HexToAddress("0x0d3ab14bbad3d99f4203bd7a11acb94882050e7e")
	nonce := hexutil.Uint64(7)

	result, err := api.FillTransaction(context.Background(), ethapi.CallArgs{
		From:  &from,
		To:    &to,
		Nonce: &nonce,
	})
	require.NoError(t, err)
	require.Equal(t, nonce, result.Tx.Nonce, "explicit nonce must not be overwritten")
}

func TestFillTransactionExplicitGasPreserved(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, stubTxPoolClient{}, nil)

	from := common.HexToAddress("0x71562b71999873db5b286df957af199ec94617f7")
	to := common.HexToAddress("0x0d3ab14bbad3d99f4203bd7a11acb94882050e7e")
	gas := hexutil.Uint64(50000)

	result, err := api.FillTransaction(context.Background(), ethapi.CallArgs{
		From: &from,
		To:   &to,
		Gas:  &gas,
	})
	require.NoError(t, err)
	require.Equal(t, gas, result.Tx.Gas, "explicit gas must not be overwritten by estimation")
}

func TestFillTransactionLoneBlobFeeCapDoesNotFailEstimation(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, stubTxPoolClient{}, nil)

	from := common.HexToAddress("0x71562b71999873db5b286df957af199ec94617f7")
	to := common.HexToAddress("0x0d3ab14bbad3d99f4203bd7a11acb94882050e7e")
	supplied := hexutil.Uint64(21000)

	for name, gas := range map[string]*hexutil.Uint64{"estimated gas": nil, "supplied gas": &supplied} {
		t.Run(name, func(t *testing.T) {
			_, err := api.FillTransaction(context.Background(), ethapi.CallArgs{
				From:             &from,
				To:               &to,
				Gas:              gas,
				MaxFeePerBlobGas: (*hexutil.U256)(uint256.NewInt(1)),
			})
			require.NoError(t, err)
		})
	}
}

func TestFillTransactionBlobPreCancun(t *testing.T) {
	// TestChainBerlinConfig has no Cancun (ExcessBlobGas == nil on head).
	// A blob tx request must return a clear error, not panic.
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, stubTxPoolClient{}, nil)

	from := common.HexToAddress("0x71562b71999873db5b286df957af199ec94617f7")
	to := common.HexToAddress("0x0d3ab14bbad3d99f4203bd7a11acb94882050e7e")
	blobHash := common.HexToHash("0x0100000000000000000000000000000000000000000000000000000000000001")

	_, err := api.FillTransaction(context.Background(), ethapi.CallArgs{
		From:                &from,
		To:                  &to,
		BlobVersionedHashes: []common.Hash{blobHash},
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "Cancun")
}

func TestFillTransactionBlobPreCancunExplicitBlobFee(t *testing.T) {
	// Even with an explicit maxFeePerBlobGas, blob txs on a pre-Cancun chain must error.
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, stubTxPoolClient{}, nil)

	from := common.HexToAddress("0x71562b71999873db5b286df957af199ec94617f7")
	to := common.HexToAddress("0x0d3ab14bbad3d99f4203bd7a11acb94882050e7e")
	blobHash := common.HexToHash("0x0100000000000000000000000000000000000000000000000000000000000001")
	gas := hexutil.Uint64(21000)

	_, err := api.FillTransaction(context.Background(), ethapi.CallArgs{
		From:                &from,
		To:                  &to,
		Gas:                 &gas,
		BlobVersionedHashes: []common.Hash{blobHash},
		MaxFeePerBlobGas:    (*hexutil.U256)(uint256.NewInt(1e9)),
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "Cancun")
}

func TestFillTransactionPoolErrorPropagates(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, errPoolClient{}, nil)

	from := common.HexToAddress("0x71562b71999873db5b286df957af199ec94617f7")
	to := common.HexToAddress("0x0d3ab14bbad3d99f4203bd7a11acb94882050e7e")

	_, err := api.FillTransaction(context.Background(), ethapi.CallArgs{From: &from, To: &to})
	require.Error(t, err, "pool gRPC error must propagate to the caller")
	require.Contains(t, err.Error(), "pool unavailable")
}

func TestFillTransactionGasPriceWithAccessListIsTypeOne(t *testing.T) {
	api := newLondonApiForTest(t)
	to := common.HexToAddress("0x0d3ab14bbad3d99f4203bd7a11acb94882050e7e")
	gas := hexutil.Uint64(21000)
	al := types.AccessList{{Address: to, StorageKeys: nil}}

	// Erigon preserves an explicit accessList even when gasPrice is set (type 1),
	// unlike Geth which silently drops it to a LegacyTx (type 0).
	result, err := api.FillTransaction(context.Background(), ethapi.CallArgs{
		To:         &to,
		Gas:        &gas,
		GasPrice:   (*hexutil.U256)(uint256.NewInt(10_000_000_000)),
		AccessList: &al,
	})
	require.NoError(t, err)
	require.Equal(t, hexutil.Uint64(types.AccessListTxType), result.Tx.Type)
}

func TestFillTransactionGasPriceWithAuthorizationList(t *testing.T) {
	api := newLondonApiForTest(t)
	to := common.HexToAddress("0x0d3ab14bbad3d99f4203bd7a11acb94882050e7e")
	gas := hexutil.Uint64(46000)

	_, err := api.FillTransaction(context.Background(), ethapi.CallArgs{
		To:                &to,
		Gas:               &gas,
		GasPrice:          (*hexutil.U256)(uint256.NewInt(10_000_000_000)),
		AuthorizationList: []types.JsonAuthorization{testJsonAuthorization(to)},
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "both gasPrice and authorizationList specified")
}

func TestFillTransactionGasPriceWithBlobs(t *testing.T) {
	api, _ := newBlobApiForTest(t, false, 0)
	withBlobs := testBlobCallArgs()
	withHashes := testBlobCallArgs()
	withHashes.Blobs = nil
	withHashes.BlobVersionedHashes = []common.Hash{{1}}

	for name, args := range map[string]ethapi.CallArgs{"blobs": withBlobs, "hashes": withHashes} {
		t.Run(name, func(t *testing.T) {
			args.MaxFeePerGas, args.MaxPriorityFeePerGas = nil, nil
			args.GasPrice = (*hexutil.U256)(uint256.NewInt(10_000_000_000))
			_, err := api.FillTransaction(context.Background(), args)
			require.ErrorContains(t, err, "both gasPrice and blobVersionedHashes specified")
		})
	}
}

// The gasPrice guard must not reject an authorizationList paired with 1559 fees.
func TestFillTransactionAuthorizationListIsTypeFour(t *testing.T) {
	api := newLondonApiForTest(t)
	to := common.HexToAddress("0x0d3ab14bbad3d99f4203bd7a11acb94882050e7e")
	gas := hexutil.Uint64(46000)

	result, err := api.FillTransaction(context.Background(), ethapi.CallArgs{
		To:                   &to,
		Gas:                  &gas,
		MaxFeePerGas:         (*hexutil.U256)(uint256.NewInt(10_000_000_000)),
		MaxPriorityFeePerGas: (*hexutil.U256)(uint256.NewInt(1_000_000_000)),
		AuthorizationList:    []types.JsonAuthorization{testJsonAuthorization(to)},
	})
	require.NoError(t, err)
	require.Equal(t, hexutil.Uint64(types.SetCodeTxType), result.Tx.Type)
	require.Len(t, result.Tx.Authorizations, 1)
}

func TestFillTransactionEmptyAuthorizationList(t *testing.T) {
	api := newLondonApiForTest(t)
	to := common.HexToAddress("0x0d3ab14bbad3d99f4203bd7a11acb94882050e7e")
	gas := hexutil.Uint64(46000)

	_, err := api.FillTransaction(context.Background(), ethapi.CallArgs{
		To:                   &to,
		Gas:                  &gas,
		MaxFeePerGas:         (*hexutil.U256)(uint256.NewInt(10_000_000_000)),
		MaxPriorityFeePerGas: (*hexutil.U256)(uint256.NewInt(1_000_000_000)),
		AuthorizationList:    []types.JsonAuthorization{},
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "need at least one authorization")
}

func TestFillTransactionUserGasAboveCapPreserved(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, stubTxPoolClient{}, nil)

	from := common.HexToAddress("0x71562b71999873db5b286df957af199ec94617f7")
	to := common.HexToAddress("0x0d3ab14bbad3d99f4203bd7a11acb94882050e7e")
	// FillTransaction passes globalGasCap=0 to ToTransaction, so no capping occurs.
	userGas := hexutil.Uint64(10_000_000)

	result, err := api.FillTransaction(context.Background(), ethapi.CallArgs{
		From: &from,
		To:   &to,
		Gas:  &userGas,
	})
	require.NoError(t, err)
	require.Equal(t, userGas, result.Tx.Gas, "user-provided gas must not be silently capped")
}

func TestFillTransactionPoolNonce(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	const pendingNonce = uint64(5)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, fixedNoncePoolClient{nonce: pendingNonce}, nil)

	from := common.HexToAddress("0x71562b71999873db5b286df957af199ec94617f7")
	to := common.HexToAddress("0x0d3ab14bbad3d99f4203bd7a11acb94882050e7e")

	result, err := api.FillTransaction(context.Background(), ethapi.CallArgs{From: &from, To: &to})
	require.NoError(t, err)
	require.Equal(t, hexutil.Uint64(pendingNonce+1), result.Tx.Nonce, "nonce must be pool nonce + 1")
}

func TestFillTransactionOnlyMaxFeePerGas(t *testing.T) {
	api := newLondonApiForTest(t)
	to := common.HexToAddress("0x0d3ab14bbad3d99f4203bd7a11acb94882050e7e")
	gas := hexutil.Uint64(21000)
	maxFee := (*hexutil.U256)(uint256.NewInt(1_000_000_000_000_000_000)) // 1e18 wei

	result, err := api.FillTransaction(context.Background(), ethapi.CallArgs{
		To:           &to,
		Gas:          &gas,
		MaxFeePerGas: maxFee,
	})
	require.NoError(t, err)
	require.NotNil(t, result.Tx.MaxPriorityFeePerGas, "oracle must fill maxPriorityFeePerGas")
	require.GreaterOrEqual(t, result.Tx.MaxFeePerGas.ToInt().Cmp(result.Tx.MaxPriorityFeePerGas.ToInt()), 0)
	require.Equal(t, hexutil.Uint64(types.DynamicFeeTxType), result.Tx.Type)
}

func TestFillTransactionOnlyMaxPriorityFeePerGas(t *testing.T) {
	api := newLondonApiForTest(t)
	to := common.HexToAddress("0x0d3ab14bbad3d99f4203bd7a11acb94882050e7e")
	gas := hexutil.Uint64(21000)
	const userTip = int64(1_000_000_000) // 1 gwei
	// London genesis baseFee = params.InitialBaseFee = 1_000_000_000
	const initialBaseFee = int64(1_000_000_000)

	result, err := api.FillTransaction(context.Background(), ethapi.CallArgs{
		To:                   &to,
		Gas:                  &gas,
		MaxPriorityFeePerGas: (*hexutil.U256)(uint256.NewInt(uint64(userTip))),
	})
	require.NoError(t, err)
	require.NotNil(t, result.Tx.MaxFeePerGas, "oracle must fill maxFeePerGas")
	require.Equal(t, userTip+2*initialBaseFee, result.Tx.MaxFeePerGas.ToInt().Int64())
	require.Equal(t, hexutil.Uint64(types.DynamicFeeTxType), result.Tx.Type)
}

// maxPriorityFeePerGas near the 256-bit ceiling makes the derived maxFeePerGas
// wrap. The wrap must be reported as such, not silently produce a small fee or
// surface as a comparison against a field the caller never set.
func TestFillTransactionMaxPriorityFeePerGasOverflows(t *testing.T) {
	api := newLondonApiForTest(t)
	to := common.HexToAddress("0x0d3ab14bbad3d99f4203bd7a11acb94882050e7e")
	gas := hexutil.Uint64(21000)

	_, err := api.FillTransaction(context.Background(), ethapi.CallArgs{
		To:                   &to,
		Gas:                  &gas,
		MaxPriorityFeePerGas: (*hexutil.U256)(new(uint256.Int).SetAllOne()),
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "overflow")
}

func TestFillTransactionMaxFeePerGasTooLow(t *testing.T) {
	api := newLondonApiForTest(t)
	to := common.HexToAddress("0x0d3ab14bbad3d99f4203bd7a11acb94882050e7e")
	gas := hexutil.Uint64(21000)

	_, err := api.FillTransaction(context.Background(), ethapi.CallArgs{
		To:                   &to,
		Gas:                  &gas,
		MaxFeePerGas:         (*hexutil.U256)(uint256.NewInt(1)),
		MaxPriorityFeePerGas: (*hexutil.U256)(uint256.NewInt(1_000_000_000)),
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "maxFeePerGas")
}

func TestFillTransactionGasPricePostLondon(t *testing.T) {
	api := newLondonApiForTest(t)
	to := common.HexToAddress("0x0d3ab14bbad3d99f4203bd7a11acb94882050e7e")
	gas := hexutil.Uint64(21000)

	result, err := api.FillTransaction(context.Background(), ethapi.CallArgs{
		To:       &to,
		Gas:      &gas,
		GasPrice: (*hexutil.U256)(uint256.NewInt(10_000_000_000)), // 10 gwei
	})
	require.NoError(t, err)
	require.Equal(t, hexutil.Uint64(types.LegacyTxType), result.Tx.Type, "explicit gasPrice must produce a legacy tx")
}

func TestFillTransactionBlobFeeUsesHeadExcess(t *testing.T) {
	const headExcessBlobGas = uint64(10_000_000)
	api, m := newBlobApiForTest(t, false, headExcessBlobGas)

	to := common.HexToAddress("0x0d3ab14bbad3d99f4203bd7a11acb94882050e7e")
	gas := hexutil.Uint64(21000)
	blobHash := common.HexToHash("0x0100000000000000000000000000000000000000000000000000000000000001")

	result, err := api.FillTransaction(context.Background(), ethapi.CallArgs{
		To:                   &to,
		Gas:                  &gas,
		BlobVersionedHashes:  []common.Hash{blobHash},
		MaxFeePerGas:         (*hexutil.U256)(uint256.NewInt(10_000_000_000)),
		MaxPriorityFeePerGas: (*hexutil.U256)(uint256.NewInt(1_000_000_000)),
	})
	require.NoError(t, err)
	require.NotNil(t, result.Tx.MaxFeePerBlobGas)

	head := m.Genesis.HeaderNoCopy()
	expectedFee, err := misc.GetBlobGasPrice(m.ChainConfig, *head.ExcessBlobGas, head.Time)
	require.NoError(t, err)
	b := expectedFee.ToBig()
	require.Equal(t, b.Lsh(b, 1), result.Tx.MaxFeePerBlobGas.ToInt())
}

func newBlobApiForTest(t *testing.T, osaka bool, excessBlobGas uint64) (*APIImpl, *execmoduletester.ExecModuleTester) {
	cfg := &chain.Config{
		ChainID:               uint256.NewInt(1337),
		Rules:                 chain.EtHashRules,
		HomesteadBlock:        common.NewUint64(0),
		TangerineWhistleBlock: common.NewUint64(0),
		SpuriousDragonBlock:   common.NewUint64(0),
		ByzantiumBlock:        common.NewUint64(0),
		ConstantinopleBlock:   common.NewUint64(0),
		PetersburgBlock:       common.NewUint64(0),
		IstanbulBlock:         common.NewUint64(0),
		MuirGlacierBlock:      common.NewUint64(0),
		BerlinBlock:           common.NewUint64(0),
		LondonBlock:           common.NewUint64(0),
		ShanghaiTime:          common.NewUint64(0),
		CancunTime:            common.NewUint64(0),
		Ethash:                new(chain.EthashConfig),
	}
	if osaka {
		cfg.PragueTime = common.NewUint64(0)
		cfg.OsakaTime = common.NewUint64(0)
	}
	blobUsed := uint64(0)
	gspec := &types.Genesis{Config: cfg, ExcessBlobGas: &excessBlobGas, BlobGasUsed: &blobUsed}
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(gspec))
	return newEthApiForTest(newBaseApiForTest(m), m.DB, stubTxPoolClient{}, nil), m
}

func testBlobCallArgs() ethapi.CallArgs {
	to := common.HexToAddress("0x0d3ab14bbad3d99f4203bd7a11acb94882050e7e")
	gas := hexutil.Uint64(21000)
	blob := make(hexutil.Bytes, params.BlobSize)
	blob[31] = 1
	return ethapi.CallArgs{
		To:                   &to,
		Gas:                  &gas,
		MaxFeePerGas:         (*hexutil.U256)(uint256.NewInt(10_000_000_000)),
		MaxPriorityFeePerGas: (*hexutil.U256)(uint256.NewInt(1_000_000_000)),
		Blobs:                []hexutil.Bytes{blob},
	}
}

func decodeFilledBlobTx(t *testing.T, raw []byte) *types.BlobTxWrapper {
	t.Helper()
	txn, err := types.DecodeWrappedTransaction(raw)
	require.NoError(t, err)
	wrapper, ok := txn.(*types.BlobTxWrapper)
	require.True(t, ok, "raw is not a blob transaction with sidecar: %T", txn)
	return wrapper
}

// argsWithFilledSidecar returns blob args carrying the commitments and proofs
// that FillTransaction computed on api, along with the filled transaction.
func argsWithFilledSidecar(t *testing.T, api *APIImpl) (ethapi.CallArgs, *types.BlobTxWrapper) {
	t.Helper()
	filled, err := api.FillTransaction(context.Background(), testBlobCallArgs())
	require.NoError(t, err)
	wrapper := decodeFilledBlobTx(t, filled.Raw)
	args := testBlobCallArgs()
	args.Commitments = []hexutil.Bytes{wrapper.Commitments[0][:]}
	for i := range wrapper.Proofs {
		args.Proofs = append(args.Proofs, wrapper.Proofs[i][:])
	}
	return args, wrapper
}

func TestFillTransactionBlobsBuildSidecar(t *testing.T) {
	api, _ := newBlobApiForTest(t, false, 0)

	result, err := api.FillTransaction(context.Background(), testBlobCallArgs())
	require.NoError(t, err)

	wrapper := decodeFilledBlobTx(t, result.Raw)
	require.Zero(t, wrapper.WrapperVersion)
	require.Len(t, wrapper.Proofs, 1)
	require.NoError(t, wrapper.ValidateBlobTransactionWrapper())
	require.Equal(t, wrapper.Tx.BlobVersionedHashes, result.Tx.BlobVersionedHashes)

	data, err := json.Marshal(result)
	require.NoError(t, err)
	var out struct {
		Tx struct {
			Blobs       []hexutil.Bytes `json:"blobs"`
			Commitments []hexutil.Bytes `json:"commitments"`
			Proofs      []hexutil.Bytes `json:"proofs"`
		} `json:"tx"`
	}
	require.NoError(t, json.Unmarshal(data, &out))
	require.Equal(t, []hexutil.Bytes{wrapper.Blobs[0][:]}, out.Tx.Blobs)
	require.Equal(t, []hexutil.Bytes{wrapper.Commitments[0][:]}, out.Tx.Commitments)
	require.Equal(t, []hexutil.Bytes{wrapper.Proofs[0][:]}, out.Tx.Proofs)
}

func TestFillTransactionBlobsOsakaCellProofs(t *testing.T) {
	api, _ := newBlobApiForTest(t, true, 0)

	result, err := api.FillTransaction(context.Background(), testBlobCallArgs())
	require.NoError(t, err)

	wrapper := decodeFilledBlobTx(t, result.Raw)
	require.Equal(t, byte(1), wrapper.WrapperVersion)
	require.Len(t, wrapper.Proofs, int(params.CellsPerExtBlob))
	require.NoError(t, wrapper.VerifyProofs())
}

func TestFillTransactionBlobsLegacyProofsRecomputedOnOsaka(t *testing.T) {
	legacyApi, _ := newBlobApiForTest(t, false, 0)
	args, _ := argsWithFilledSidecar(t, legacyApi)

	osakaApi, _ := newBlobApiForTest(t, true, 0)
	result, err := osakaApi.FillTransaction(context.Background(), args)
	require.NoError(t, err)

	wrapper := decodeFilledBlobTx(t, result.Raw)
	require.Equal(t, byte(1), wrapper.WrapperVersion)
	require.Len(t, wrapper.Proofs, int(params.CellsPerExtBlob))
}

func TestFillTransactionBlobsWithCommitmentsAndProofs(t *testing.T) {
	api, _ := newBlobApiForTest(t, false, 0)
	args, want := argsWithFilledSidecar(t, api)
	args.BlobVersionedHashes = want.Tx.BlobVersionedHashes

	result, err := api.FillTransaction(context.Background(), args)
	require.NoError(t, err)
	require.Equal(t, want, decodeFilledBlobTx(t, result.Raw))
}

func TestFillTransactionBlobsInvalidProof(t *testing.T) {
	api, _ := newBlobApiForTest(t, false, 0)
	args, _ := argsWithFilledSidecar(t, api)
	args.Proofs = args.Commitments

	_, err := api.FillTransaction(context.Background(), args)
	require.ErrorContains(t, err, "failed to verify blob proof")
}

func TestFillTransactionBlobsWithCellProofsOnOsaka(t *testing.T) {
	api, _ := newBlobApiForTest(t, true, 0)
	args, want := argsWithFilledSidecar(t, api)

	result, err := api.FillTransaction(context.Background(), args)
	require.NoError(t, err)
	require.Equal(t, want, decodeFilledBlobTx(t, result.Raw))
}

func TestFillTransactionBlobsInvalidCellProofOnOsaka(t *testing.T) {
	api, _ := newBlobApiForTest(t, true, 0)
	args, _ := argsWithFilledSidecar(t, api)
	args.Proofs[0], args.Proofs[1] = args.Proofs[1], args.Proofs[0]

	_, err := api.FillTransaction(context.Background(), args)
	require.ErrorContains(t, err, "failed to verify blob proof")
}

func TestFillTransactionBlobsHashMismatch(t *testing.T) {
	api, _ := newBlobApiForTest(t, false, 0)
	args := testBlobCallArgs()
	args.BlobVersionedHashes = []common.Hash{common.HexToHash("0x0100000000000000000000000000000000000000000000000000000000000001")}
	_, err := api.FillTransaction(context.Background(), args)
	require.ErrorContains(t, err, "blob hash verification failed")
}

func TestFillTransactionBlobsCommitmentsWithoutProofs(t *testing.T) {
	api, _ := newBlobApiForTest(t, false, 0)
	args := testBlobCallArgs()
	args.Commitments = []hexutil.Bytes{make(hexutil.Bytes, 48)}
	_, err := api.FillTransaction(context.Background(), args)
	require.ErrorContains(t, err, "blob commitments provided while proofs were not")
}

func TestFillTransactionBlobsWrongBlobSize(t *testing.T) {
	api, _ := newBlobApiForTest(t, false, 0)
	args := testBlobCallArgs()
	args.Blobs = []hexutil.Bytes{make(hexutil.Bytes, 32)}
	_, err := api.FillTransaction(context.Background(), args)
	require.ErrorContains(t, err, "blobs[0]")
}

func TestFillTransactionBlobsWithAuthorizationList(t *testing.T) {
	api, _ := newBlobApiForTest(t, false, 0)
	args := testBlobCallArgs()
	args.AuthorizationList = []types.JsonAuthorization{testJsonAuthorization(common.HexToAddress("0x01"))}
	_, err := api.FillTransaction(context.Background(), args)
	require.ErrorContains(t, err, "both blobs and authorizationList specified")
}
