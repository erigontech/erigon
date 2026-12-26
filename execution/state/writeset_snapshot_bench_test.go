package state

import (
	"testing"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func BenchmarkWriteSetSnapshot(b *testing.B) {
	for _, n := range []int{4, 256} {
		b.Run(map[int]string{4: "4addr", 256: "256addr"}[n], func(b *testing.B) {
			var ws WriteSet
			for i := range n {
				a := accounts.InternAddress(common.BigToAddress(uint256.NewInt(uint64(i + 1)).ToBig()))
				ws.SetBalance(a, &VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: a, Path: BalancePath}})
				ws.SetNonce(a, &VersionedWrite[uint64]{WriteHeader: WriteHeader{Address: a, Path: NoncePath}})
				for k := range 2 {
					key := accounts.InternKey(common.BigToHash(uint256.NewInt(uint64(k)).ToBig()))
					ws.SetStorage(a, key, &VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: a, Path: StoragePath, Key: key}})
				}
			}
			for b.Loop() {
				ws.Snapshot()
			}
		})
	}
}
