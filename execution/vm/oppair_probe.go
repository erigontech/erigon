package vm

import (
	"encoding/binary"
	"os"
	"sync/atomic"
	"time"
)

var (
	opPairOn = os.Getenv("OPPAIRS") != ""
	opPairs  [65536]atomic.Uint64
	opShapes [8]atomic.Uint64
)

func isCmp(b byte) bool {
	switch OpCode(b) {
	case LT, GT, SLT, SGT, EQ, ISZERO:
		return true
	}
	return false
}

func probeOp(hist *uint64, op OpCode) {
	h := *hist<<8 | uint64(op)
	*hist = h
	opPairs[h&0xffff].Add(1)
	if op == JUMPI && byte(h>>8) == byte(PUSH2) {
		if isCmp(byte(h >> 16)) {
			opShapes[0].Add(1)
		}
		if byte(h>>16) == byte(ISZERO) && isCmp(byte(h>>24)) {
			opShapes[1].Add(1)
		}
		if h&0xffffffffff == uint64(DUP1)<<32|uint64(PUSH4)<<24|uint64(EQ)<<16|uint64(PUSH2)<<8|uint64(JUMPI) {
			opShapes[2].Add(1)
		}
	}
	if op == POP && byte(h>>8) == byte(POP) && byte(h>>16) == byte(POP) {
		opShapes[3].Add(1)
		if byte(h>>24) == byte(POP) {
			opShapes[4].Add(1)
		}
	}
}

func init() {
	if !opPairOn {
		return
	}
	path := os.Getenv("OPPAIRS")
	go func() {
		buf := make([]byte, 8*(65536+8))
		for range time.Tick(10 * time.Second) {
			for i := range opPairs {
				binary.LittleEndian.PutUint64(buf[8*i:], opPairs[i].Load())
			}
			for i := range opShapes {
				binary.LittleEndian.PutUint64(buf[8*(65536+i):], opShapes[i].Load())
			}
			_ = os.WriteFile(path+".tmp", buf, 0o644)
			_ = os.Rename(path+".tmp", path)
		}
	}()
}
