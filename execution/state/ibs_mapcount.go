package state

import (
	"fmt"
	"os"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/erigontech/erigon/execution/types/accounts"
)

// Map-lookup counting probe (dbg only). Counts are exact only with one call in flight.

const (
	mcRS = iota
	mcRSst
	mcWS
	mcWSst
	mcJ
	mcAL
	mcSD
	mcCB
	mcVM
	mcVMo
	mcKinds
)

var mcKindNames = [mcKinds]string{"RS", "RSst", "WS", "WSst", "J", "AL", "SD", "CB", "VM", "VMo"}

var mcOpNames = []string{"other",
	"GetBalance", "GetNonce", "GetCode", "GetCodeSize", "GetCodeHash", "ReadCodeSegmentTo", "ResolveCode",
	"GetDelegatedDesignation", "GetState", "GetCommittedState", "Exist", "Empty", "HasSelfdestructed",
	"AddBalance", "SubBalance", "SetBalance", "SetNonce", "SetCode", "SetState", "CreateAccount", "Selfdestruct",
	"TouchAccount", "AddAddressToAccessList", "AddSlotToAccessList", "AddressInAccessList", "SlotInAccessList",
	"SlotKnownWarm", "MarkAddressAccess", "Prepare", "FinalizedWrites", "GetIncarnation", "IsNewContract",
	"GetCommittedCodeHash", "RevertToSnapshot", "Reset", "GetTransientState", "SetTransientState", "PushSnapshot"}

var (
	mcOn    = os.Getenv("IBS_MAPCOUNT") != ""
	mcDepth atomic.Int32
	mcCur   atomic.Int32
	mcCnt   [64][mcKinds]atomic.Uint64
	mcCalls [64]atomic.Uint64
	// per finished IBS (one eth_call): calls, distinct accounts, distinct slots
	mcIBS, mcAccts, mcSlots atomic.Uint64
)

var mcOpIdx = func() map[string]int32 {
	m := map[string]int32{}
	for i, n := range mcOpNames {
		m[n] = int32(i)
	}
	return m
}()

func mcOp(name string) func() {
	if !mcOn {
		return mcNop
	}
	if mcDepth.Add(1) == 1 {
		op := mcOpIdx[name]
		mcCur.Store(op)
		mcCalls[op].Add(1)
	}
	return mcExit
}

func mcNop() {}

func mcExit() {
	if mcDepth.Add(-1) == 0 {
		mcCur.Store(0)
	}
}

func mcHit(k int) {
	if mcOn {
		mcCnt[mcCur.Load()][k].Add(1)
	}
}

func (ibs *IntraBlockState) mcFinish() {
	if !mcOn {
		return
	}
	accts := map[accounts.Address]struct{}{}
	slots := 0
	r := &ibs.reads
	for a := range r.address {
		accts[a] = struct{}{}
	}
	for a := range r.balance {
		accts[a] = struct{}{}
	}
	for a := range r.nonce {
		accts[a] = struct{}{}
	}
	for a := range r.code {
		accts[a] = struct{}{}
	}
	for a := range r.codeHash {
		accts[a] = struct{}{}
	}
	for a := range r.codeSize {
		accts[a] = struct{}{}
	}
	for a, m := range r.storage {
		accts[a] = struct{}{}
		slots += len(m)
	}
	for a := range ibs.accessList.addresses {
		accts[a] = struct{}{}
	}
	if w := &ibs.writes; true {
		w.forEachAddr(func(a accounts.Address) { accts[a] = struct{}{} })
		for _, m := range w.storage {
			slots += len(m) // shortcut: slot read and written counts twice, fine for a probe
		}
	}
	mcIBS.Add(1)
	mcAccts.Add(uint64(len(accts)))
	mcSlots.Add(uint64(slots))
}

func init() {
	if !mcOn {
		return
	}
	path := os.Getenv("IBS_MAPCOUNT")
	go func() {
		for range time.Tick(time.Second) {
			var b strings.Builder
			fmt.Fprintf(&b, "ibs %d accts %d slots %d\n", mcIBS.Load(), mcAccts.Load(), mcSlots.Load())
			type row struct {
				name string
				line string
			}
			var rows []row
			for op, n := range mcOpNames {
				var parts []string
				var tot uint64
				for k := 0; k < mcKinds; k++ {
					v := mcCnt[op][k].Load()
					tot += v
					parts = append(parts, fmt.Sprintf("%s=%d", mcKindNames[k], v))
				}
				if tot == 0 && mcCalls[op].Load() == 0 {
					continue
				}
				rows = append(rows, row{n, fmt.Sprintf("op %s calls=%d total=%d %s\n", n, mcCalls[op].Load(), tot, strings.Join(parts, " "))})
			}
			sort.Slice(rows, func(i, j int) bool { return rows[i].name < rows[j].name })
			for _, r := range rows {
				b.WriteString(r.line)
			}
			_ = os.WriteFile(path+".tmp", []byte(b.String()), 0o644)
			_ = os.Rename(path+".tmp", path)
		}
	}()
}
