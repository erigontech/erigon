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
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/txnprovider/txpool/txpoolcfg"
)

func BenchmarkAppendNewPeerAnnouncementsFullBaseFee(b *testing.B) {
	const baseFeeTxns = 30_000
	rng := rand.New(rand.NewPCG(1, 2))
	for _, limit := range []uint64{1, 4096, 0} {
		cfg := txpoolcfg.DefaultConfig
		cfg.NewPeerAnnouncementsLimit = limit
		p := &TxPool{cfg: cfg, pending: NewPendingSubPool(PendingSubPool, 1), baseFee: NewSubPool(BaseFeeSubPool, baseFeeTxns)}
		for i := range baseFeeTxns {
			mt := newMetaTxn(newTestTxnSlot(uint64(i), uint64(i), 1, 1, 21_000), false, rng.Uint64N(100))
			mt.minFeeCap.SetUint64(rng.Uint64N(1_000))
			mt.nonceDistance = rng.Uint64N(16)
			p.baseFee.Add(mt, "bench", log.New())
		}
		b.Run(fmt.Sprintf("limit=%d", limit), func(b *testing.B) {
			var types []byte
			var sizes []uint32
			var hashes []byte
			b.ReportAllocs()
			for b.Loop() {
				types, sizes, hashes = p.AppendNewPeerAnnouncements(types[:0], sizes[:0], hashes[:0])
			}
		})
	}
}
