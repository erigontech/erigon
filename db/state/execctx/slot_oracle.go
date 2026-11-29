package execctx

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"maps"
	"os"
	"sync"
	"sync/atomic"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
)

// Bound probe: STUB_SLOT_RECORD=path records every storage read that falls below the mem layers and the
// state cache, keyed by the executing block; STUB_SLOT_ORACLE=path answers those reads from the record.
var (
	slotOracleBlock atomic.Uint64
	slotRec         *slotRecorder
	slotOracle      map[string]slotAnswer
	slotHits        atomic.Uint64
	slotMisses      atomic.Uint64
)

type slotAnswer struct {
	v    []byte
	step kv.Step
}

type slotRecorder struct {
	mu sync.Mutex
	w  *bufio.Writer
}

func init() {
	if p := os.Getenv("STUB_SLOT_RECORD"); p != "" {
		f, err := os.Create(p)
		if err != nil {
			panic(err)
		}
		slotRec = &slotRecorder{w: bufio.NewWriterSize(f, 1<<20)}
	}
	if p := os.Getenv("STUB_SLOT_ORACLE"); p != "" {
		f, err := os.Open(p)
		if err != nil {
			panic(err)
		}
		m, recs, conflicts, err := loadSlotOracle(bufio.NewReaderSize(f, 1<<20))
		f.Close()
		if err != nil {
			panic(err)
		}
		switch os.Getenv("STUB_SLOT_ORACLE_ONLY") {
		case "absent":
			maps.DeleteFunc(m, func(_ string, a slotAnswer) bool { return len(a.v) > 0 })
		case "present":
			maps.DeleteFunc(m, func(_ string, a slotAnswer) bool { return len(a.v) == 0 })
		}
		slotOracle = m
		fmt.Fprintf(os.Stderr, "[slot-oracle] loaded records=%d keys=%d conflicts=%d\n", recs, len(m), conflicts)
	}
}

// SetSlotOracleBlock sets the block that keys recorded and served storage reads.
func SetSlotOracleBlock(bn uint64) {
	if slotOracleBlock.Swap(bn) == bn {
		return
	}
	if slotRec != nil {
		slotRec.mu.Lock()
		if err := slotRec.w.Flush(); err != nil {
			panic(err)
		}
		slotRec.mu.Unlock()
	}
	if slotOracle != nil && bn%100 == 0 {
		log.Info("[slot-oracle]", "block", bn, "hits", slotHits.Load(), "misses", slotMisses.Load())
	}
}

func slotOracleKey(buf []byte, bn uint64, k []byte) []byte {
	return append(binary.BigEndian.AppendUint64(buf[:0], bn), k...)
}

func slotOracleGet(k []byte) ([]byte, kv.Step, bool) {
	var buf [8 + 64]byte
	a, ok := slotOracle[string(slotOracleKey(buf[:], slotOracleBlock.Load(), k))]
	if !ok {
		slotMisses.Add(1)
		return nil, 0, false
	}
	slotHits.Add(1)
	return a.v, a.step, true
}

func (r *slotRecorder) add(k, v []byte, step kv.Step) {
	var hdr [8 + 8 + 2 + 4]byte
	binary.BigEndian.PutUint64(hdr[0:], slotOracleBlock.Load())
	binary.BigEndian.PutUint64(hdr[8:], uint64(step))
	binary.BigEndian.PutUint16(hdr[16:], uint16(len(k)))
	binary.BigEndian.PutUint32(hdr[18:], uint32(len(v)))
	r.mu.Lock()
	defer r.mu.Unlock()
	r.w.Write(hdr[:])
	r.w.Write(k)
	r.w.Write(v)
}

// loadSlotOracle keeps the first answer per (block, key) and drops keys whose answers differ within a block.
func loadSlotOracle(r io.Reader) (m map[string]slotAnswer, recs, conflicts int, err error) {
	m = map[string]slotAnswer{}
	bad := map[string]struct{}{}
	var hdr [8 + 8 + 2 + 4]byte
	for {
		if _, err = io.ReadFull(r, hdr[:]); err == io.EOF {
			break
		} else if err != nil {
			return nil, 0, 0, err
		}
		kl, vl := int(binary.BigEndian.Uint16(hdr[16:])), int(binary.BigEndian.Uint32(hdr[18:]))
		kv_ := make([]byte, 8+kl+vl)
		copy(kv_, hdr[:8])
		if _, err = io.ReadFull(r, kv_[8:]); err != nil {
			return nil, 0, 0, err
		}
		recs++
		key, a := string(kv_[:8+kl]), slotAnswer{step: kv.Step(binary.BigEndian.Uint64(hdr[8:]))}
		if vl > 0 {
			a.v = kv_[8+kl:]
		}
		if prev, ok := m[key]; !ok {
			m[key] = a
		} else if prev.step != a.step || !bytes.Equal(prev.v, a.v) {
			bad[key] = struct{}{}
		}
	}
	for key := range bad {
		delete(m, key)
	}
	return m, recs, len(bad), nil
}
