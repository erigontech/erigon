package stagedsync

import (
	"bufio"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"

	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// Probe only: DAGPROBE_FILE=<path> writes one line per finalized tx:
// "D blk tx inc durUs edges", edges = writerTx:class[:addr] for every read the final run took from an
// earlier tx of the block. Classes: cb coinbase, ss same sender, sys system contract, st storage, ob other
// balance, on other nonce, oa other account field.
var dagProbe = func() *dagProbeFile {
	p := dbg.EnvString("DAGPROBE_FILE", "")
	if p == "" {
		return nil
	}
	f, err := os.Create(p)
	if err != nil {
		panic(err)
	}
	return &dagProbeFile{w: bufio.NewWriterSize(f, 1<<20)}
}()

type dagProbeFile struct {
	mu sync.Mutex
	w  *bufio.Writer
}

var dagSystemAddrs = map[string]bool{
	"0x000f3df6d732807ef1319fb7b8bb8522d0beac02": true, // EIP-4788 beacon roots
	"0x0000f90827f1c53a10cb7a02335b175320002935": true, // EIP-2935 history
	"0x00000961ef480eb55e80d19ad83579a64c007002": true, // EIP-7002 withdrawals
	"0x0000bbddc7ce488642fb579f8b00f3a590007251": true, // EIP-7251 consolidations
}

func (be *blockExecutor) logDag(txTask *exec.TxTask, res *execResult, v state.Version) {
	if txTask.IsBlockEnd() {
		dagProbe.mu.Lock()
		_ = dagProbe.w.Flush()
		dagProbe.mu.Unlock()
		return
	}
	if v.TxIndex < 0 {
		return
	}
	sender, _ := txTask.TxSender()
	edges := map[string]struct{}{}
	res.TxIn.RangeFullHeaders(func(addr accounts.Address, path state.AccountPath, _ accounts.StorageKey, h state.ReadHeader) bool {
		if h.Source != state.MapRead || h.Version.TxIndex < 0 || h.Version.TxIndex >= v.TxIndex {
			return true
		}
		a := strings.ToLower(addr.Value().Hex())
		var cls string
		switch {
		case addr == be.coinbase:
			cls = "cb"
		case addr == sender:
			cls = "ss"
		case dagSystemAddrs[a]:
			cls = "sys"
		case path == state.StoragePath:
			cls = "st:" + a
		case path == state.BalancePath:
			cls = "ob:" + a
		case path == state.NoncePath:
			cls = "on"
		default:
			cls = "oa"
		}
		edges[fmt.Sprintf("%d:%s", h.Version.TxIndex, cls)] = struct{}{}
		return true
	})
	list := make([]string, 0, len(edges))
	for e := range edges {
		list = append(list, e)
	}
	sort.Strings(list)
	dagProbe.mu.Lock()
	fmt.Fprintf(dagProbe.w, "D %d %d %d %d %s\n", be.blockNum, v.TxIndex, v.Incarnation, res.Duration.Microseconds(), strings.Join(list, " "))
	dagProbe.mu.Unlock()
}
