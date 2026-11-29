package runtime

import (
	"bytes"
	"encoding/hex"
	"testing"

	"github.com/erigontech/erigon/execution/protocol/mdgas"
)

// BenchmarkMemAccessRows runs the hot loops of EEST test_memory_access (probe).
func BenchmarkMemAccessRows(b *testing.B) {
	row := func(pre, body string) []byte {
		p, _ := hex.DecodeString(pre)
		t, _ := hex.DecodeString(body)
		jd := byte(len(p) - 1)
		n := (65536 - len(p) - 3) / len(t)
		return append(append(p, bytes.Repeat(t, n)...), 0x60, jd, 0x56)
	}
	gas := mdgas.MdGas{Execution: 1 << 24}
	benchmarkNonModifyingCode(gas, row("60016127ff53602b600152602a60015b", "805150"), "mload-10240-off1-init", "", b)
	benchmarkNonModifyingCode(gas, row("602a60005b", "805150"), "mload-0-off0", "", b)
	benchmarkNonModifyingCode(gas, row("600160ff53602a60015b", "818152"), "mstore-256-off1", "", b)
	benchmarkNonModifyingCode(gas, row("602a60005b", "818152"), "mstore-0-off0", "", b)
	benchmarkNonModifyingCode(gas, row("602a60005b", "818153"), "mstore8-0-off0", "", b)
	benchmarkNonModifyingCode(gas, row("602a60005b", "8050"), "ctl-dup1-pop", "", b)
	benchmarkNonModifyingCode(gas, row("602a60005b", "81815050"), "ctl-dup2-dup2-pop-pop", "", b)
	benchmarkNonModifyingCode(gas, row("602a60005b", "80015050"), "ctl-dup1-add-pop", "", b)
}
