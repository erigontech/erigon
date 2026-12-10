package exec

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
)

func TestReadMissAggregate(t *testing.T) {
	rmRecs = nil
	sender, to, other, coinbase := common.Address{1}, common.Address{2}, common.Address{3}, common.Address{9}
	slot := append(to[:], make([]byte, 32)...)
	rmMarkWarm(kv.StorageDomain, slot)
	t.Cleanup(func() { rmRecs = nil; clear(rmWarm) })

	run := func(blk uint64, tx, inc int32, reads func(r *missRun)) {
		r := &missRun{blk: blk, tx: tx, inc: inc, sender: sender, to: to, hasSender: true, hasTo: true, coinbase: coinbase}
		reads(r)
		r.end()
	}
	run(5, 3, 0, func(r *missRun) {
		r.add(kv.AccountsDomain, sender[:], false, 100)
		r.add(kv.StorageDomain, slot, true, 50)
	})
	run(5, 3, 1, func(r *missRun) { r.add(kv.AccountsDomain, sender[:], false, 70) })
	run(5, 60, 0, func(r *missRun) {
		r.add(kv.AccountsDomain, other[:], false, 10)
		r.add(kv.CodeDomain, to[:], false, 20)
		r.add(kv.AccountsDomain, coinbase[:], true, 5)
	})
	run(4, 0, 0, func(r *missRun) { r.add(kv.AccountsDomain, other[:], false, 1) })
	run(6, 0, 0, func(r *missRun) { r.add(kv.AccountsDomain, other[:], false, 1) })

	var out bytes.Buffer
	rmWrite(&out, 5, 62, rmTake(5))
	require.Equal(t, `B 5 62
R sender 0 0 0-9 0 1 100
R sender 0 0 0-9 1 1 70
R to_code 0 0 50-199 1 1 20
R to_slot 1 1 0-9 0 1 50
R acct 0 0 50-199 1 1 10
R coinbase 1 0 50-199 1 1 5
`, out.String())
	require.Len(t, rmRecs, 1)
	require.Equal(t, uint64(6), rmRecs[0].blk)
}
