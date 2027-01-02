// Copyright 2027 The Erigon Authors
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

package execmodule_test

import (
	"context"
	"crypto/ecdsa"
	"math/big"
	"slices"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/execmodule"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
)

var sendersTestConfigs = []struct {
	name   string
	config *chain.Config
}{{"bal", chain.AllProtocolChanges}, {"nobal", chain.TestChainOsakaConfig}}

func newSendersTester(t *testing.T, config *chain.Config) (*execmoduletester.ExecModuleTester, *ecdsa.PrivateKey) {
	t.Helper()
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	genesis := &types.Genesis{
		Config: config,
		Alloc:  types.GenesisAlloc{crypto.PubkeyToAddress(key.PublicKey): {Balance: new(big.Int).Exp(big.NewInt(10), big.NewInt(18), nil)}},
	}
	return execmoduletester.New(t, execmoduletester.WithGenesisSpec(genesis), execmoduletester.WithKey(key)), key
}

// payloadBlock returns a block of transfers whose txs carry no senders, as newPayload decodes them.
func payloadBlock(t *testing.T, m *execmoduletester.ExecModuleTester, key *ecdsa.PrivateKey, txs int) *types.Block {
	t.Helper()
	pack, err := m.GenerateChain(1, func(_ int, b *blockgen.BlockGen) {
		for nonce := range uint64(txs) {
			txn, err := types.SignTx(
				types.NewTransaction(nonce, common.Address{0xaa}, uint256.NewInt(1), 50_000, uint256.NewInt(m.Genesis.BaseFee().Uint64()), nil),
				*types.LatestSignerForChainID(nil), key,
			)
			require.NoError(t, err)
			b.AddTx(txn)
		}
	})
	require.NoError(t, err)
	enc, err := rlp.EncodeToBytes(pack.Blocks[0])
	require.NoError(t, err)
	block := new(types.Block)
	require.NoError(t, rlp.DecodeBytes(enc, block))
	return block
}

func validateWithSendersRecovery(t *testing.T, m *execmoduletester.ExecModuleTester, config *chain.Config, block *types.Block) execmodule.ValidationResult {
	t.Helper()
	signer := types.MakeSigner(config, block.NumberU64(), block.Time())
	m.ExecModule.AddSendersRecovery(block.Hash(), exec.StartSendersRecovery(t.Context(), nil, signer, block.Transactions()))
	status, err := m.InsertBlocks(t.Context(), []*types.Block{block})
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusSuccess, status)
	result, err := m.ValidateChain(t.Context(), block)
	require.NoError(t, err)
	return result
}

func TestValidateChainWritesTheSendersOfARegisteredRecovery(t *testing.T) {
	for _, tc := range sendersTestConfigs {
		t.Run(tc.name, func(t *testing.T) {
			m, key := newSendersTester(t, tc.config)
			block := payloadBlock(t, m, key, 64)

			result := validateWithSendersRecovery(t, m, tc.config, block)
			require.Equal(t, execmodule.ExecutionStatusSuccess, result.ValidationStatus, result.ValidationError)
			fcu, err := m.UpdateForkChoice(t.Context(), block.Header())
			require.NoError(t, err)
			require.Equal(t, execmodule.ExecutionStatusSuccess, fcu.Status)

			want := slices.Repeat([]common.Address{crypto.PubkeyToAddress(key.PublicKey)}, len(block.Transactions()))
			require.NoError(t, m.DB.View(t.Context(), func(tx kv.Tx) error {
				senders, err := rawdb.ReadSenders(tx, block.Hash(), block.NumberU64())
				require.NoError(t, err)
				require.Equal(t, want, senders)
				return nil
			}))
		})
	}
}

func TestValidateChainRejectsABadSignatureOfARegisteredRecovery(t *testing.T) {
	for _, tc := range sendersTestConfigs {
		t.Run(tc.name, func(t *testing.T) {
			m, key := newSendersTester(t, tc.config)
			valid := payloadBlock(t, m, key, 8)
			txs := slices.Clone(valid.Transactions())
			to := common.Address{0xaa}
			bad := &types.LegacyTx{CommonTx: types.CommonTx{Nonce: 3, To: &to, Value: *uint256.NewInt(1), GasLimit: 50_000}, GasPrice: *uint256.NewInt(m.Genesis.BaseFee().Uint64())}
			bad.V.SetUint64(27)
			bad.S.SetOne()
			txs[3] = bad
			header := types.CopyHeader(valid.HeaderNoCopy())
			header.TxHash = types.DeriveSha(types.Transactions(txs))
			block := types.NewBlockFromNetwork(header, &types.Body{Transactions: txs, Withdrawals: valid.Withdrawals()}, valid.BlockAccessListSidecar())

			result := validateWithSendersRecovery(t, m, tc.config, block)
			require.Equal(t, execmodule.ExecutionStatusBadBlock, result.ValidationStatus)
			require.Contains(t, result.ValidationError, "error recovering sender for tx="+bad.Hash().Hex()[2:])
			require.Nil(t, m.ReadAheader.DeferredSenders(block.Hash()), "a fork-validation run releases the recovery it deferred on every exit")
		})
	}
}

func TestValidateChainFallsBackFromAFailedRecovery(t *testing.T) {
	for _, tc := range sendersTestConfigs {
		t.Run(tc.name, func(t *testing.T) {
			m, key := newSendersTester(t, tc.config)
			block := payloadBlock(t, m, key, 64)
			cancelled, cancel := context.WithCancel(t.Context())
			cancel()
			recovery := exec.StartSendersRecovery(cancelled, nil, types.MakeSigner(tc.config, block.NumberU64(), block.Time()), block.Transactions())
			_, err := recovery.Wait(t.Context())
			require.ErrorIs(t, err, context.Canceled)
			m.ExecModule.AddSendersRecovery(block.Hash(), recovery)

			status, err := m.InsertBlocks(t.Context(), []*types.Block{block})
			require.NoError(t, err)
			require.Equal(t, execmodule.ExecutionStatusSuccess, status)
			result, err := m.ValidateChain(t.Context(), block)
			require.NoError(t, err)
			require.Equal(t, execmodule.ExecutionStatusSuccess, result.ValidationStatus, result.ValidationError)
			fcu, err := m.UpdateForkChoice(t.Context(), block.Header())
			require.NoError(t, err)
			require.Equal(t, execmodule.ExecutionStatusSuccess, fcu.Status)

			want := slices.Repeat([]common.Address{crypto.PubkeyToAddress(key.PublicKey)}, len(block.Transactions()))
			require.NoError(t, m.DB.View(t.Context(), func(tx kv.Tx) error {
				senders, err := rawdb.ReadSenders(tx, block.Hash(), block.NumberU64())
				require.NoError(t, err)
				require.Equal(t, want, senders)
				return nil
			}))
		})
	}
}
