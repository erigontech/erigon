package antiquary

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common/log/v3"
)

func BenchmarkCollectBalanceDiffs(b *testing.B) {
	bench := func(name string, oldVal, newVal []byte, effective bool) {
		b.Run(name, func(b *testing.B) {
			c := newBeaconStatesCollector(&clparams.MainnetBeaconConfig, b.TempDir(), log.New())
			defer c.close()
			collect := c.collectBalancesDiffs
			if effective {
				collect = c.collectEffectiveBalancesDiffs
			}
			b.ReportAllocs()
			var slot uint64
			for b.Loop() {
				if err := collect(slot, oldVal, newVal); err != nil {
					b.Fatal(err)
				}
				slot++
			}
			b.ReportMetric(float64(c.buf.Len()), "encoded-B/op")
		})
	}

	const validators = 2_307_854
	const balance = 32_000_000_000
	oldVal := bytes.Repeat(binary.LittleEndian.AppendUint64(nil, balance), validators)
	newVal := bytes.Clone(oldVal)
	for i := 0; i < validators; i += 4507 {
		binary.LittleEndian.PutUint64(newVal[i*8:], balance-1)
	}
	bench("Sparse", oldVal, newVal, false)

	for i := range validators {
		v := uint64(balance)
		if i%1000 < 380 {
			v += 1000
		}
		binary.LittleEndian.PutUint64(newVal[i*8:], v)
	}
	bench("EpochRuns", oldVal, newVal, false)

	for i := range validators {
		binary.LittleEndian.PutUint64(newVal[i*8:], balance+uint64(i%2))
	}
	bench("Alternating", oldVal, newVal, false)

	copy(newVal, oldVal)
	bench("EffectiveGrowth", oldVal, binary.LittleEndian.AppendUint64(newVal, balance), true)

	_, pre, post := tests.GetElectraRandom()
	bench("Electra", pre.RawBalances(nil), post.RawBalances(nil), false)
}
