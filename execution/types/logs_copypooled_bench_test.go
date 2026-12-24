package types

import (
	"testing"

	"github.com/erigontech/erigon/common"
)

func benchLogs(n int) Logs {
	logs := make(Logs, n)
	for i := range logs {
		logs[i] = &Log{
			Address: common.Address{byte(i)},
			Topics:  []common.Hash{{0x01}, {0x02}},
			Data:    []byte{0xaa, 0xbb, 0xcc, 0xdd},
		}
	}
	return logs
}

func BenchmarkLogsCopy(b *testing.B) {
	src := benchLogs(8)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sinkLogs = src.Copy()
	}
}

func BenchmarkLogsCopyPooled(b *testing.B) {
	src := benchLogs(8)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out, buf := src.CopyPooled()
		sinkLogs = out
		RecycleLogs(buf)
	}
}

var sinkLogs Logs
