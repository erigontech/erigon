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

package txpool

import (
	"context"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv/kvcache"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/txnprovider/txpool/txpoolcfg"
)

func TestNewPeerAnnouncementsSkipQueuedTxns(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	coreDB := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	pool, err := New(ctx, make(chan Announcements, 100), mdbxtest.NewTestPoolDB(t), coreDB, txpoolcfg.DefaultConfig,
		kvcache.New(kvcache.DefaultCoherentConfig), chain.AllProtocolChanges, nil, nil, func() {}, nil, nil, log.New())
	require.NoError(t, err)
	pool.started.Store(true)

	const pendingBaseFee = 200_000
	var sender [20]byte
	sender[0] = 0x42
	acc := accounts.Account{Nonce: 5, Balance: *uint256.NewInt(common.Ether), CodeHash: accounts.EmptyCodeHash}
	require.NoError(t, pool.OnNewBlock(ctx, &remoteproto.StateChangeBatch{
		PendingBlockBaseFee: pendingBaseFee,
		BlockGasLimit:       1_000_000,
		ChangeBatch: []*remoteproto.StateChange{{
			BlockHash: gointerfaces.ConvertHashToH256([32]byte{}),
			Changes: []*remoteproto.AccountChange{{
				Action:  remoteproto.Action_UPSERT,
				Address: gointerfaces.ConvertAddressToH160(sender),
				Data:    accounts.SerialiseV3(&acc),
			}},
		}},
	}, TxnSlots{}, TxnSlots{}, TxnSlots{}))

	executable := newTestTxnSlot(5, 0, 300_000, 300_000, 100_000)
	executable.IDHash[0] = 0x01
	underpriced := newTestTxnSlot(6, 0, 1, pendingBaseFee-1, 100_000)
	underpriced.IDHash[0] = 0x02
	gapped := newTestTxnSlot(9, 0, 300_000, 300_000, 100_000)
	gapped.IDHash[0] = 0x03
	var txns TxnSlots
	for _, slot := range []*TxnSlot{executable, underpriced, gapped} {
		txns.Append(slot, sender[:], true)
	}
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.Success, txpoolcfg.Success}, reasons)
	require.Equal(t, PendingSubPool, pool.byHash[string(executable.IDHash[:])].currentSubPool)
	require.Equal(t, BaseFeeSubPool, pool.byHash[string(underpriced.IDHash[:])].currentSubPool)
	require.Equal(t, QueuedSubPool, pool.byHash[string(gapped.IDHash[:])].currentSubPool)

	_, _, hashes := pool.AppendAllAnnouncements(nil, nil, nil)
	var announced [][32]byte
	for i := 0; i < len(hashes); i += 32 {
		announced = append(announced, [32]byte(hashes[i:i+32]))
	}
	require.ElementsMatch(t, [][32]byte{executable.IDHash, underpriced.IDHash}, announced)
}
