package main

import (
	"fmt"
	"log"
	"slices"
	"strings"

	"github.com/erigontech/erigon/execution/vm"
)

// caseWeight is each op's share of EVM.run cycles on a mainnet newPayload replay.
// treeSwitch places the heavy cases near the root of its compare tree.
var caseWeight = map[string]float64{
	"SWAP1": 24.76, "JUMPI": 6.58, "JUMP": 6.45, "PUSH2": 6.40, "DUP1": 5.41, "PUSH1": 5.03,
	"MSTORE": 4.58, "EQ": 3.90, "ADD": 3.43, "DUP2": 3.39, "PUSH3": 3.29, "DUP5": 2.63,
	"DUP3": 2.49, "ISZERO": 2.47, "MLOAD": 2.41, "AND": 2.29, "PUSH0": 2.23, "SUB": 2.19,
	"POP": 2.03, "DUP4": 1.46, "DUP7": 1.27, "DUP8": 1.03, "GT": 0.91, "LT": 0.85,
	"DUP6": 0.62, "KECCAK256": 0.54, "JUMPDEST": 0.53, "CALLVALUE": 0.46, "MUL": 0.44,
	"CALLDATASIZE": 0.43, "CALLER": 0.34, "SLT": 0.34, "NOT": 0.33, "OR": 0.32,
	"SIGNEXTEND": 0.28, "DIV": 0.26, "RETURNDATACOPY": 0.23, "XOR": 0.21, "MCOPY": 0.20,
	"GAS": 0.19, "ADDRESS": 0.18, "CALLDATACOPY": 0.17, "RETURNDATASIZE": 0.16, "SGT": 0.14,
	"CODECOPY": 0.11, "SAR": 0.09, "BYTE": 0.08, "SHL": 0.5, "SHR": 0.8, "CALLDATALOAD": 0.6,
}

const (
	defaultWeight = 0.02 // a fast-path op missing from caseWeight
	gapWeight     = 0.05 // a run of ops that go to the generic path
)

type treeLeaf struct {
	lo, hi int
	code   string
	w      float64
}

// treeSwitch dispatches ops to their cases through one compare tree whose leaves
// cover all 256 ops, so a leaf needs no check of its own. The tree minimises the
// weighted depth of the leaves.
func treeSwitch(srcs map[string][]byte, ops []fastOp) string {
	names, codes, caseOf := fastCases(srcs, ops)
	vals := make([][]int, len(names))
	w := make([]float64, len(names))
	for i, o := range ops {
		v := int(vm.StringToOp(o.name))
		c := caseOf[i]
		vals[c] = append(vals[c], v)
		w[c] += caseWeight[o.name]
	}
	var cases []treeLeaf
	for c := range names {
		slices.Sort(vals[c])
		lo, hi := vals[c][0], vals[c][len(vals[c])-1]
		if hi-lo+1 != len(vals[c]) {
			log.Fatalf("case %s: ops are not contiguous", names[c])
		}
		cases = append(cases, treeLeaf{lo: lo, hi: hi, code: fmt.Sprintf("// %s\n%s", names[c], codes[c]), w: max(w[c], defaultWeight)})
	}
	slices.SortFunc(cases, func(a, b treeLeaf) int { return a.lo - b.lo })
	var leaves []treeLeaf
	next := 0
	for _, c := range cases {
		if c.lo > next {
			leaves = append(leaves, treeLeaf{lo: next, hi: c.lo - 1, w: gapWeight})
		}
		leaves = append(leaves, c)
		next = c.hi + 1
	}
	if next <= 255 {
		leaves = append(leaves, treeLeaf{lo: next, hi: 255, w: gapWeight})
	}
	n := len(leaves)
	sum := make([]float64, n+1)
	for i, l := range leaves {
		sum[i+1] = sum[i] + l.w
	}
	cost := make([][]float64, n)
	root := make([][]int, n)
	for i := range cost {
		cost[i], root[i] = make([]float64, n), make([]int, n)
	}
	for span := 1; span < n; span++ {
		for i := 0; i+span < n; i++ {
			j := i + span
			best, bk := -1.0, i
			for k := i; k < j; k++ {
				if c := cost[i][k] + cost[k+1][j]; best < 0 || c < best {
					best, bk = c, k
				}
			}
			cost[i][j], root[i][j] = best+sum[j+1]-sum[i], bk
		}
	}
	var b strings.Builder
	var emit func(i, j int)
	emit = func(i, j int) {
		if i == j {
			b.WriteString(leaves[i].code)
			return
		}
		k := root[i][j]
		fmt.Fprintf(&b, "if op < %d {\n", leaves[k+1].lo)
		emit(i, k)
		b.WriteString("} else {\n")
		emit(k+1, j)
		b.WriteString("}\n")
	}
	emit(0, n-1)
	return b.String()
}
