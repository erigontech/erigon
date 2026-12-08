package state

import (
	"bufio"
	"encoding/binary"
	"os"
	"sync"
)

// iiRecord appends every inverted-index writer Add and Flush to the file named by II_RECORD:
// 'A' nameLen name txNum(8) keyLen(2) key | 'F' nameLen name. Probe only.
var iiRecord = struct {
	sync.Mutex
	w *bufio.Writer
}{}

func init() {
	if p := os.Getenv("II_RECORD"); p != "" {
		f, err := os.Create(p)
		if err != nil {
			panic(err)
		}
		iiRecord.w = bufio.NewWriterSize(f, 1<<20)
	}
}

func iiRecordOp(op byte, name string, txNum uint64, key []byte) {
	if iiRecord.w == nil {
		return
	}
	iiRecord.Lock()
	defer iiRecord.Unlock()
	w := iiRecord.w
	w.WriteByte(op)
	w.WriteByte(byte(len(name)))
	w.WriteString(name)
	if op == 'A' {
		var b [10]byte
		binary.BigEndian.PutUint64(b[:8], txNum)
		binary.BigEndian.PutUint16(b[8:], uint16(len(key)))
		w.Write(b[:])
		w.Write(key)
	} else {
		w.Flush()
	}
}
