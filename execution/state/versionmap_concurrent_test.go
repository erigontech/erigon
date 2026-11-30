package state

import (
	"sync"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/execution/types/accounts"
)

// The parallel executor writes each committed tx's cells into a shared VersionMap
// while other workers read and validate against it concurrently. This exercises
// that surface with real goroutines so the race detector can catch unsynchronised
// access to the per-address entries (run under -race in CI's race shards).
func TestVersionMap_ConcurrentWriteReadValidate(t *testing.T) {
	t.Parallel()
	vm := NewVersionMap(nil)
	const workers = 16
	addrs := make([]accounts.Address, workers)
	for i := range addrs {
		addrs[i] = accounts.InternAddress([20]byte{0xab, byte(i)})
	}

	var wg sync.WaitGroup
	// Writers: each publishes a balance cell for its own tx index, then a few
	// shared addresses so writers and readers contend on the same entries.
	for w := range workers {
		wg.Add(1)
		go func(txIdx int) {
			defer wg.Done()
			v := Version{TxIndex: txIdx, Incarnation: 0}
			vm.WriteBalance(addrs[txIdx], v, *uint256.NewInt(uint64(txIdx + 1)), true)
			vm.WriteBalance(addrs[0], v, *uint256.NewInt(uint64(txIdx + 1)), true)
			vm.WriteNonce(addrs[txIdx], v, uint64(txIdx), true)
		}(w)
	}
	// Readers: concurrently read balances across all addresses at varying floors.
	for r := range workers {
		wg.Add(1)
		go func(txIdx int) {
			defer wg.Done()
			for i := range workers {
				vm.ReadBalance(addrs[i], txIdx+workers)
				vm.ReadNonce(addrs[i], txIdx+workers)
			}
		}(r)
	}
	wg.Wait()

	// Each writer's own-address balance must be its published value (last writer
	// wins per address; own addresses have a single writer).
	for i := 1; i < workers; i++ {
		got, res, ok := vm.ReadBalance(addrs[i], workers)
		require.True(t, ok && res.Status() == MVReadResultDone)
		require.Equal(t, uint64(i+1), got.Uint64())
	}
}

// A flush waiting for an entry's readers must not stop new readers of that entry:
// the in-order commit loop flushes into the hot sender and coinbase entries that
// workers keep reading.
func TestVersionMap_FlushWaitingForReadersDoesNotBlockNewReaders(t *testing.T) {
	t.Parallel()
	vm := NewVersionMap(nil)
	addr := accounts.InternAddress([20]byte{0xcd})
	vm.WriteBalance(addr, Version{TxIndex: 0}, *uint256.NewInt(1), true)
	e := vm.load(addr)
	require.NotNil(t, e)

	e.mu.RLock()
	ws := &WriteSet{}
	ws.SetBalance(addr, &VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: addr, Path: BalancePath, Version: Version{TxIndex: 1}, valStatus: ValueChanged}, Val: *uint256.NewInt(2)})
	flushed := make(chan struct{})
	go func() {
		vm.FlushWrites(ws, false)
		close(flushed)
	}()
	time.Sleep(20 * time.Millisecond)

	read := make(chan struct{})
	go func() {
		vm.ReadBalance(addr, 0)
		close(read)
	}()
	select {
	case <-read:
	case <-time.After(time.Second):
		e.mu.RUnlock()
		t.Fatal("a reader waited for a flush that waits for readers")
	}
	e.mu.RUnlock()
	<-flushed
	got, _, ok := vm.ReadBalance(addr, 2)
	require.True(t, ok)
	require.Equal(t, uint64(2), got.Uint64())
}
