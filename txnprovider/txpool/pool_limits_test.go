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
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv/kvcache"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/txnprovider/txpool/txpoolcfg"
)

func TestNewSubPoolLimits(t *testing.T) {
	coreDB := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))

	for _, tc := range []struct {
		name                     string
		pending, baseFee, queued int
		wantErr                  bool
	}{
		{name: "negative pending", pending: -1, baseFee: 1, queued: 1, wantErr: true},
		{name: "negative base fee", pending: 1, baseFee: -1, queued: 1, wantErr: true},
		{name: "negative queued", pending: 1, baseFee: 1, queued: -1, wantErr: true},
		{name: "zero"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := txpoolcfg.DefaultConfig
			cfg.PendingSubPoolLimit, cfg.BaseFeeSubPoolLimit, cfg.QueuedSubPoolLimit = tc.pending, tc.baseFee, tc.queued

			_, err := New(t.Context(), make(chan Announcements, 1), mdbxtest.NewTestPoolDB(t), coreDB, cfg,
				kvcache.New(kvcache.DefaultCoherentConfig), chain.AllProtocolChanges, nil, nil, func() {}, nil, nil, log.New())
			if tc.wantErr {
				require.ErrorContains(t, err, "must not be negative")
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestEnforceTotalCapacityLimits(t *testing.T) {
	d := txpoolcfg.DefaultConfig

	for _, tc := range []struct {
		name                     string
		pending, baseFee, queued int
		wantKept                 bool
	}{
		{name: "max pending", pending: math.MaxInt, baseFee: d.BaseFeeSubPoolLimit, queued: d.QueuedSubPoolLimit, wantKept: true},
		{name: "max base fee", pending: d.PendingSubPoolLimit, baseFee: math.MaxInt, queued: d.QueuedSubPoolLimit, wantKept: true},
		{name: "max queued", pending: d.PendingSubPoolLimit, baseFee: d.BaseFeeSubPoolLimit, queued: math.MaxInt, wantKept: true},
		{name: "max pending and base fee", pending: math.MaxInt, baseFee: math.MaxInt, wantKept: true},
		{name: "zero"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, pool, sender := keyedFramePoolEnv(t)
			frame := framePoolSlot(t, sender, 1, 2)
			var txns TxnSlots
			txns.Append(frame, sender[:], true)
			reasons, err := pool.AddLocalTxns(ctx, txns)
			require.NoError(t, err)
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)

			pool.lock.Lock()
			defer pool.lock.Unlock()
			pool.parkFrameLocked(pool.byHash[string(frame.IDHash[:])], "test")
			pool.pending.limit, pool.baseFee.limit, pool.queued.limit = tc.pending, tc.baseFee, tc.queued
			pool.enforceTotalCapacity(0)

			_, kept := pool.byHash[string(frame.IDHash[:])]
			require.Equal(t, tc.wantKept, kept)
		})
	}
}
