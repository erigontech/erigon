// Copyright 2026 The Erigon Authors
// This file is part of Erigon.
//
// Erigon is free software: you can redistribute it and/or modify
// it under the terms of the GNU Lesser General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// Erigon is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU Lesser General Public License for more details.
//
// You should have received a copy of the GNU Lesser General Public License
// along with Erigon. If not, see <http://www.gnu.org/licenses/>.

// vmgen writes run in vm_run_gen.go from runTraced in interpreter.go: the
// same loop with anyTrace false and the fast-path switch, whose cases inline
// the fastOps' and coldOps' execute funcs from instructions.go and eips.go. It also writes
// runHooked in vm_run_hooked_gen.go, the same loop with the switch and the tracing
// code, and fast_path_gen_test.go. With -check it reports stale files instead of writing them.
package main

import (
	"bytes"
	"cmp"
	"fmt"
	"go/ast"
	"go/format"
	"go/parser"
	"go/printer"
	"go/token"
	"log"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"

	"golang.org/x/tools/go/ast/astutil"
)

// fastOp is one opcode the untraced loop runs inline, without the jump table.
// Every entry must charge only constant gas, plus copy gas per word for copies,
// and must not fail once its checks pass. TestFastPathMatchesJumpTables pins
// the constants against all forks, and TestRunMatchesRunTraced pins the inlined
// bodies against the jump-table ops.
type fastOp struct {
	name       string
	execute    string // jump-table execute func, inlined as the case body; "" for the makeDup and makePush closures
	gas        string
	pop, push  int
	memorySize string // set for memory ops, which take the fast path only when allocated holds or grow succeeds
	dynamicGas string // the jump-table gas func of a memory op
	allocated  string // a memory op's condition that memory need not grow
	grow       string // a memory op's call that grows memory when the gas covers it, run when allocated fails
	copyLen    string // the stack item a copy charges wordGas per word of
	wordGas    string // gas per word of copyLen
	jump       bool   // a taken jump also charges the JUMPDEST it lands on and steps over it
	fork       bool   // the op is not in every fork, so the case checks that jt has it
	index      string // for a DUP or SWAP that shares its case with its neighbours: the op's distance from DUP1 or SWAP1
	minStack   string // the stack height such a shared case needs, in terms of index
	repeat     bool   // a run of the same op stays in the case, without a dispatch per op
}

func fastOps() []fastOp {
	op := func(name, execute, gas string, pop, push int) fastOp {
		return fastOp{name: name, execute: execute, gas: gas, pop: pop, push: push}
	}
	ops := []fastOp{
		op("PUSH1", "opPush1", "GasFastestStep", 0, 1),
		op("PUSH2", "opPush2", "GasFastestStep", 0, 1),
		op("ADD", "opAdd", "GasFastestStep", 2, 1),
		{name: "POP", execute: "opPop", gas: "GasQuickStep", pop: 1, repeat: true},
		op("JUMPDEST", "opJumpdest", "params.JumpdestGas", 0, 0),
		{name: "JUMP", execute: "opJump", gas: "GasMidStep", pop: 1, jump: true},
		{name: "JUMPI", execute: "opJumpi", gas: "GasSlowStep", pop: 2, jump: true},
		op("SUB", "opSub", "GasFastestStep", 2, 1),
		op("MUL", "opMul", "GasFastStep", 2, 1),
		op("DIV", "opDiv", "GasFastStep", 2, 1),
		op("LT", "opLt", "GasFastestStep", 2, 1),
		op("GT", "opGt", "GasFastestStep", 2, 1),
		op("EQ", "opEq", "GasFastestStep", 2, 1),
		op("AND", "opAnd", "GasFastestStep", 2, 1),
		op("ISZERO", "opIszero", "GasFastestStep", 1, 1),
		op("CALLVALUE", "opCallValue", "GasQuickStep", 0, 1),
		{name: "MLOAD", execute: "opMload", gas: "GasFastestStep", pop: 1, push: 1, memorySize: "memoryMLoad", dynamicGas: "pureMemoryGascost", allocated: allocated32, grow: expand32},
		{name: "MSTORE", execute: "opMstore", gas: "GasFastestStep", pop: 2, memorySize: "memoryMStore", dynamicGas: "pureMemoryGascost", allocated: allocated32, grow: expand32},
		// PUSH0 (from Shanghai on) is one of the most frequent ops in compiled contracts.
		{name: "PUSH0", execute: "opPush0", gas: "GasQuickStep", push: 1, fork: true},
		// MCOPY is in the jump table only from Cancun on.
		{name: "MCOPY", execute: "opMcopy", gas: "GasFastestStep", pop: 3, memorySize: "memoryMcopy", dynamicGas: "gasMcopy", allocated: "jt[MCOPY].memorySize != nil && callContext.Memory.allocatedCopy(stack.peek(), stack.back(1), stack.back(2))", copyLen: "stack.back(2)", wordGas: "params.CopyGas"},
	}
	for n := 3; n <= 32; n++ {
		ops = append(ops, op(fmt.Sprintf("PUSH%d", n), "", "GasFastestStep", 0, 1))
	}
	for n := 1; n <= 8; n++ {
		ops = append(ops, op(fmt.Sprintf("DUP%d", n), "", "GasFastestStep", n, n+1))
	}
	for n := 1; n <= 16; n++ {
		ops = append(ops, fastOp{name: fmt.Sprintf("SWAP%d", n), execute: fmt.Sprintf("opSwap%d", n), gas: "GasFastestStep", pop: n + 1, push: n + 1, index: "int(op-SWAP1)", minStack: "int(op-SWAP1)+2"})
	}
	return ops
}

// coldOps are cheap constant-gas ops that run inline in a second switch after
// the fastOps one. A separate switch keeps the hot ops' compare tree as shallow
// as it was; DUP9-16 share one case, or Go compiles it to a jump table.
func coldOps() []fastOp {
	op := func(name, execute string) fastOp {
		return fastOp{name: name, execute: execute, gas: "GasQuickStep", push: 1}
	}
	forked := func(o fastOp) fastOp {
		o.fork = true
		return o
	}
	alu := func(name, execute string, pop int) fastOp {
		return fastOp{name: name, execute: execute, gas: "GasFastestStep", pop: pop, push: 1}
	}
	ops := []fastOp{
		{name: "SIGNEXTEND", execute: "opSignExtend", gas: "GasFastStep", pop: 2, push: 1},
		alu("SLT", "opSlt", 2),
		alu("SGT", "opSgt", 2),
		alu("OR", "opOr", 2),
		alu("XOR", "opXor", 2),
		{name: "NOT", execute: "opNot", gas: "GasFastestStep", pop: 1, push: 1, repeat: true},
		alu("BYTE", "opByte", 2),
		forked(alu("SHL", "opSHL", 2)),
		forked(alu("SHR", "opSHR", 2)),
		forked(alu("SAR", "opSAR", 2)),
		op("ADDRESS", "opAddress"),
		op("ORIGIN", "opOrigin"),
		op("CALLER", "opCaller"),
		{name: "CALLDATASIZE", execute: "opCallDataSize", gas: "GasQuickStep", push: 1, repeat: true},
		alu("CALLDATALOAD", "opCallDataLoad", 1),
		op("CODESIZE", "opCodeSize"),
		op("GASPRICE", "opGasprice"),
		forked(op("RETURNDATASIZE", "opReturnDataSize")),
		op("COINBASE", "opCoinbase"),
		op("TIMESTAMP", "opTimestamp"),
		op("NUMBER", "opNumber"),
		op("DIFFICULTY", "opDifficulty"),
		op("GASLIMIT", "opGasLimit"),
		forked(op("CHAINID", "opChainID")),
		forked(op("BASEFEE", "opBaseFee")),
		forked(op("BLOBBASEFEE", "opBlobBaseFee")),
		forked(op("SLOTNUM", "opSlotNum")),
		op("PC", "opPc"),
		op("MSIZE", "opMsize"),
		{name: "MSTORE8", execute: "opMstore8", gas: "GasFastestStep", pop: 2, memorySize: "memoryMStore8", dynamicGas: "gasMStore8", allocated: "stack.peek().LtUint64(uint64(len(callContext.Memory.store)))"},
		op("GAS", "opGas"),
		copyOp("CALLDATACOPY", "opCallDataCopy", "memoryCallDataCopy", "gasCallDataCopy"),
		copyOp("CODECOPY", "opCodeCopy", "memoryCodeCopy", "gasCodeCopy"),
		copyOp("RETURNDATACOPY", "opReturnDataCopy", "memoryReturnDataCopy", "gasReturnDataCopy"),
		// KECCAK256 of allocated memory, or of zero bytes at any offset.
		{name: "KECCAK256", execute: "opKeccak256", gas: "params.Keccak256Gas", pop: 2, push: 1, memorySize: "memoryKeccak256", dynamicGas: "gasKeccak256", allocated: "callContext.Memory.allocatedWrite(stack.peek(), stack.back(1))", copyLen: "stack.back(1)", wordGas: "params.Keccak256WordGas"},
		forked(alu("BLOBHASH", "opBlobHash", 1)),
		forked(fastOp{name: "CLZ", execute: "opCLZ", gas: "GasFastStep", pop: 1, push: 1}),
		forked(fastOp{name: "DUPN", execute: "opDupN", gas: "GasFastestStep", push: 1}),
		forked(fastOp{name: "SWAPN", execute: "opSwapN", gas: "GasFastestStep"}),
		forked(fastOp{name: "EXCHANGE", execute: "opExchange", gas: "GasFastestStep"}),
	}
	for n := 9; n <= 16; n++ {
		ops = append(ops, fastOp{name: fmt.Sprintf("DUP%d", n), gas: "GasFastestStep", pop: n, push: n + 1, index: "int(op-DUP1)", minStack: "int(op-DUP1)+1", repeat: true})
	}
	return ops
}

const (
	allocated32 = "callContext.Memory.allocated32(stack.peek())"
	expand32    = "callContext.Memory.expand32(stack.peek(), &callContext.gas, GasFastestStep)"
)

// copyOp is a copy into memory from outside it, which writes length bytes at the stack top.
func copyOp(name, execute, memorySize, dynamicGas string) fastOp {
	allocated := "callContext.Memory.allocatedWrite(stack.peek(), stack.back(2))"
	if name == "RETURNDATACOPY" {
		// RETURNDATACOPY is in the jump table only from Byzantium on.
		allocated = "jt[RETURNDATACOPY].memorySize != nil && " + allocated
	}
	return fastOp{name: name, execute: execute, gas: "GasFastestStep", pop: 3, memorySize: memorySize, dynamicGas: dynamicGas, allocated: allocated, copyLen: "stack.back(2)", wordGas: "params.CopyGas"}
}

const switchHere = "// execution/vm/vmgen inserts the fastOps switch here.\n"

// runLocals are run's variables an inlined body may use or the inliner writes.
var runLocals = []string{"pc", "evm", "callContext", "res", "err", "gasLeft", "sLen", "stack", "contract", "op"}

// inlineBody returns o's execute func body as statements of run's loop: its
// parameters renamed to run's pc, evm and callContext, and each return turned
// into a step to the next op or a break out of the loop.
func inlineBody(srcs map[string][]byte, o fastOp) string {
	fset := token.NewFileSet()
	var decls []ast.Decl
	for name, src := range srcs {
		f, err := parser.ParseFile(fset, name, src, parser.SkipObjectResolution)
		if err != nil {
			log.Fatal(err)
		}
		decls = append(decls, f.Decls...)
	}
	var typ *ast.FuncType
	var body *ast.BlockStmt
	rename := map[string]string{}
	for _, d := range decls {
		fn, ok := d.(*ast.FuncDecl)
		switch {
		case !ok:
		case fn.Name.Name == o.execute:
			typ, body = fn.Type, fn.Body
		case o.execute == "" && strings.HasPrefix(o.name, "DUP") && fn.Name.Name == "makeDup":
			// The DUP closure reads depth, which makeDup derives from the DUP number.
			n, _ := strconv.Atoi(strings.TrimPrefix(o.name, "DUP"))
			rename["depth"] = cmp.Or(o.index, strconv.Itoa(n-1))
			typ, body = closure(fn)
		case o.execute == "" && strings.HasPrefix(o.name, "PUSH") && fn.Name.Name == "makePush":
			// One body serves every PUSH size, so all of them share one case.
			rename["size"], rename["pushByteSize"] = "uint64(op-PUSH0)", "int(op-PUSH0)"
			typ, body = closure(fn)
		}
	}
	if body == nil {
		log.Fatalf("%s: execute func %q not found", o.name, o.execute)
	}
	i := 0
	for _, field := range typ.Params.List {
		for _, name := range field.Names {
			rename[name.Name] = runLocals[i]
			i++
		}
	}
	fields := map[*ast.Ident]bool{}
	for n := range ast.Preorder(body) {
		switch n := n.(type) {
		case *ast.FuncLit:
			log.Fatalf("%s: a closure in the body would take the inlined returns", o.name)
		case *ast.SelectorExpr:
			fields[n.Sel] = true
		case *ast.AssignStmt:
			for _, l := range n.Lhs {
				if id, ok := l.(*ast.Ident); ok && n.Tok == token.DEFINE && slices.Contains(runLocals, id.Name) {
					log.Fatalf("%s: the body declares %s, which shadows run's", o.name, id.Name)
				}
			}
		}
	}
	for n := range ast.Preorder(body) {
		if id, ok := n.(*ast.Ident); ok && !fields[id] && rename[id.Name] != "" {
			id.Name = rename[id.Name]
		}
	}
	astutil.Apply(body, nil, func(c *astutil.Cursor) bool {
		switch n := c.Node().(type) {
		case *ast.SelectorExpr:
			// run keeps the gas in gasLeft and the stack in stack.
			if x, ok := n.X.(*ast.Ident); ok && x.Name == "callContext" && n.Sel.Name == "gas" {
				c.Replace(ast.NewIdent("gasLeft"))
			}
			if x, ok := n.X.(*ast.Ident); ok && x.Name == "callContext" && n.Sel.Name == "Stack" {
				c.Replace(&ast.Ident{NamePos: n.Pos(), Name: "stack"})
			}
		case *ast.BasicLit:
			// A shared SWAP case swaps by the op's distance from SWAP1, not by its own constant.
			if o.index != "" && strings.HasPrefix(o.name, "SWAP") && n.Value == strings.TrimPrefix(o.name, "SWAP") {
				c.Replace(ast.NewIdent(o.index + "+1"))
			}
		}
		return true
	})
	saveAroundCalls(body)
	return inlineReturns(text(fset, body), o)
}

// outOfLine are the funcs run's inlined bodies call that Go does not inline.
var outOfLine = []string{"Mul", "Div", "SetBytes", "ILsh", "validJumpdest", "Copy", "addressWord", "Slt", "Sgt", "Byte", "Lsh", "Rsh", "SRsh", "SetFromData"}

// saveAroundCalls stores gasLeft and pc in callContext before each statement of body
// that calls an outOfLine func, and loads them back after it. Neither is then live
// across a call, so Go does not spill them at the top of run's loop, on every op.
func saveAroundCalls(body *ast.BlockStmt) {
	save := mustStmt("callContext.gas, callContext.savedPC = gasLeft, pc")
	load := mustStmt("gasLeft, pc = callContext.gas, callContext.savedPC")
	withSaves := func(body []ast.Stmt) []ast.Stmt {
		var list []ast.Stmt
		for _, s := range body {
			switch st := s.(type) {
			case *ast.ExprStmt, *ast.AssignStmt:
				if callsOutOfLine(s) {
					list = append(list, save, s, load)
					continue
				}
			case *ast.IfStmt:
				// A call in the condition: the branches must reach the load after the if.
				if st.Init == nil && callsOutOfLine(st.Cond) && !returns(st) {
					list = append(list, save, s, load)
					continue
				}
			}
			list = append(list, s)
		}
		return list
	}
	ast.Inspect(body, func(n ast.Node) bool {
		switch b := n.(type) {
		case *ast.BlockStmt:
			b.List = withSaves(b.List)
		case *ast.CaseClause:
			b.Body = withSaves(b.Body)
		}
		return true
	})
}

func returns(n ast.Node) (found bool) {
	ast.Inspect(n, func(n ast.Node) bool {
		if _, ok := n.(*ast.ReturnStmt); ok {
			found = true
		}
		return !found
	})
	return found
}

func callsOutOfLine(s ast.Node) (found bool) {
	ast.Inspect(s, func(n ast.Node) bool {
		if c, ok := n.(*ast.CallExpr); ok {
			if sel, ok := c.Fun.(*ast.SelectorExpr); ok && (slices.Contains(outOfLine, sel.Sel.Name) || sel.Sel.Name == "Set" && isMemory(sel.X)) {
				found = true
			}
		}
		return !found
	})
	return found
}

// isMemory reports whether x is a Memory field: uint256's inlined Set has the same name as Memory.Set.
func isMemory(x ast.Expr) bool {
	sel, ok := x.(*ast.SelectorExpr)
	return ok && sel.Sel.Name == "Memory"
}

// mustStmt parses src as a statement without positions, so the printer lays it
// out on its own line wherever it lands.
func mustStmt(src string) ast.Stmt {
	f, err := parser.ParseFile(token.NewFileSet(), "", "package p\nfunc _() {\n"+src+"\n}", 0)
	if err != nil {
		log.Fatal(err)
	}
	s := f.Decls[0].(*ast.FuncDecl).Body.List[0]
	ast.Inspect(s, func(n ast.Node) bool {
		if n == nil {
			return false
		}
		v := reflect.ValueOf(n).Elem()
		for _, f := range v.Fields() {
			if f.Type() == reflect.TypeFor[token.Pos]() {
				f.SetInt(int64(token.NoPos))
			}
		}
		return true
	})
	return s
}

// closure returns the type and body of the func literal that fn returns.
func closure(fn *ast.FuncDecl) (*ast.FuncType, *ast.BlockStmt) {
	for n := range ast.Preorder(fn.Body) {
		if lit, ok := n.(*ast.FuncLit); ok {
			return lit.Type, lit.Body
		}
	}
	return nil, nil
}

// inlineReturns replaces each `return pc, res, err` in the printed body block:
// a return without an error moves to the next op, one with an error leaves the
// loop. It returns the block's statements without the braces.
func inlineReturns(body string, o fastOp) string {
	const prefix = "package p\nfunc _() "
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "", prefix+body, 0)
	if err != nil {
		log.Fatal(err)
	}
	src := func(n ast.Node) string { return body[int(n.Pos())-1-len(prefix) : int(n.End())-1-len(prefix)] }
	var rets []*ast.ReturnStmt
	for n := range ast.Preorder(f) {
		if r, ok := n.(*ast.ReturnStmt); ok {
			rets = append(rets, r)
		}
	}
	for _, r := range slices.Backward(rets) {
		next, res, err := src(r.Results[0]), src(r.Results[1]), src(r.Results[2])
		var step string
		switch {
		case err != "nil":
			step = "res, err = " + res + ", " + err + "\nbreak run"
		case res != "nil":
			log.Fatalf("%s: a successful return with data cannot stay in the loop", o.name)
		case next == "pc" && o.name == "JUMPDEST":
			step = "pc++\nn := leadingJumpdests(callContext.Contract.Code[pc:], gasLeft/params.JumpdestGas)\ngasLeft -= n * params.JumpdestGas\npc += n\ncontinue run"
		case next == "pc":
			step = "pc++\ncontinue run"
		case o.jump:
			// A valid destination holds a JUMPDEST: charge it here and step over it.
			// min instead of an if: the if costs every jump a taken branch.
			step = "pc = " + next + "\nskip := min(gasLeft, params.JumpdestGas) / params.JumpdestGas\ngasLeft -= skip * params.JumpdestGas\npc += skip + 1\ncontinue run"
		default:
			step = "pc = " + next + "\npc++\ncontinue run"
		}
		body = body[:int(r.Pos())-1-len(prefix)] + step + body[int(r.End())-1-len(prefix):]
	}
	return strings.TrimSpace(strings.TrimSuffix(strings.TrimPrefix(body, "{"), "}"))
}

func text(fset *token.FileSet, n any) string {
	var b bytes.Buffer
	if err := format.Node(&b, fset, n); err != nil {
		log.Fatal(err)
	}
	return b.String()
}

// checks returns o's case condition, the same without the memory condition, and its gas.
func checks(o *fastOp) (cond, stackCond []string, gas string) {
	if o.fork {
		cond = append(cond, "jt["+o.name+"].constantGas != 0")
	}
	switch {
	case o.minStack != "":
		cond = append(cond, "sLen >= "+o.minStack)
	case o.pop > 0:
		cond = append(cond, fmt.Sprintf("sLen >= %d", o.pop))
	}
	switch o.push - o.pop {
	case 1:
		cond = append(cond, "sLen < stackLimit")
	case 0, -1, -2, -3:
	default:
		log.Fatalf("%s: stack growth %d needs its own bound", o.name, o.push-o.pop)
	}
	stackCond = slices.Clone(cond)
	if o.allocated != "" {
		cond = append(cond, o.allocated)
	}
	gas = o.gas
	if o.copyLen != "" {
		if o.wordGas == "" {
			log.Fatalf("%s: copyLen needs wordGas", o.name)
		}
		gas += " + " + o.wordGas + "*ToWordSize(" + o.copyLen + ".Uint64())"
	}
	cond = append(cond, "gasLeft >= "+gas)
	return cond, stackCond, gas
}

// fusedSeqs are op sequences that run without a dispatch per op: after an op of a
// sequence, the next op of any sequence that follows it runs in a shared block of
// that op, reached by goto. Each op still passes its own checks; a failed check
// dispatches the op as usual.
func fusedSeqs() [][]string {
	compares := []string{"LT", "GT", "SLT", "SGT", "EQ", "ISZERO"}
	seqs := make([][]string, 0, 2*len(compares))
	for _, c := range compares {
		seqs = append(seqs, []string{c, "PUSH2", "JUMPI"}, []string{c, "ISZERO", "PUSH2", "JUMPI"})
	}
	return seqs
}

// followers returns the ops that follow name in a fused sequence.
func followers(name string) (next []string) {
	for _, s := range fusedSeqs() {
		for i, o := range s[:len(s)-1] {
			if o == name && !slices.Contains(next, s[i+1]) {
				next = append(next, s[i+1])
			}
		}
	}
	return next
}

func isFollower(name string) bool {
	return slices.ContainsFunc(fusedSeqs(), func(s []string) bool { return slices.Contains(s[1:], name) })
}

// fastSwitch returns the switch of ops. The code of a case that holds a fused
// follower moves to a labelled block in blocks, which fusions reach by goto with
// op set; a failed check there jumps to the generic path. After a case's op, a
// goto leads to the block that looks for its followers at the next pc.
func fastSwitch(srcs map[string][]byte, ops []fastOp, labels map[string]string, blocks *strings.Builder) string {
	var names [][]string
	var codes []string
	for i := range ops {
		o := &ops[i]
		cond, stackCond, gas := checks(o)
		body := inlineBody(srcs, *o)
		code := fmt.Sprintf("if %s {\ngasLeft -= %s\n%s\n}\n", strings.Join(cond, " && "), gas, body)
		if o.repeat {
			// The loop re-checks stack and gas per op; a failed check falls through to the generic path at that op.
			body = strings.ReplaceAll(body, "pc++\ncontinue run", "pc++\nif pc < uint64(len(contract.Code)) && OpCode(contract.Code[pc]) == op {\nsLen = stack.len()\ncontinue\n}\ncontinue run")
			code = fmt.Sprintf("for %s {\ngasLeft -= %s\n%s\n}\n", strings.Join(cond, " && "), gas, body)
		}
		if o.grow != "" {
			// The grow call is out of line: gasLeft and pc go through callContext around it, as saveAroundCalls does.
			stackCond = append(stackCond, "gasLeft >= "+gas)
			code += fmt.Sprintf("if %s {\ncallContext.gas, callContext.savedPC = gasLeft, pc\ngrown := %s\ngasLeft, pc = callContext.gas, callContext.savedPC\nif grown {\ngasLeft -= %s\n%s\n}\n}\n", strings.Join(stackCond, " && "), o.grow, gas, body)
		}
		// Ops with the same code share a case: each case deepens run's compare tree.
		if n := len(codes); n > 0 && codes[n-1] == code {
			names[n-1] = append(names[n-1], o.name)
			continue
		}
		names, codes = append(names, []string{o.name}), append(codes, code)
	}
	var b strings.Builder
	b.WriteString("switch op {\n")
	for i, ns := range names {
		code := codes[i]
		var steps strings.Builder
		for _, n := range ns {
			next := followers(n)
			if len(next) == 0 {
				continue
			}
			step := "goto next" + strings.Join(next, "")
			if len(ns) > 1 {
				step = "if op == " + n + " {\n" + step + "\n}"
			}
			steps.WriteString(step + "\n")
		}
		if steps.Len() > 0 {
			if o := ops[slices.IndexFunc(ops, func(o fastOp) bool { return o.name == ns[0] })]; o.repeat || o.grow != "" {
				log.Fatalf("%s: a fused op needs a plain case", o.name)
			}
			// Only the first step: a push's later steps are its rare short-code paths.
			if len(ns) > 1 {
				steps.WriteString("continue run\n")
			}
			code = strings.Replace(code, "pc++\ncontinue run\n", "pc++\n"+steps.String(), 1)
		}
		if slices.ContainsFunc(ns, isFollower) {
			label := "fuse" + ns[0]
			for _, n := range ns {
				labels[n] = label
			}
			fmt.Fprintf(blocks, "%s:\nsLen = stack.len()\n%sgoto generic\n", label, code)
			code = "goto " + label + "\n"
		}
		fmt.Fprintf(&b, "case %s:\n%s", strings.Join(ns, ", "), code)
	}
	b.WriteString("}\n")
	return b.String()
}

// nextBlocks returns, for each follower set, the block that looks at the op at pc
// and jumps to the block of a follower with op set to it, or else dispatches pc.
func nextBlocks(labels map[string]string) string {
	var b strings.Builder
	var done []string
	for _, s := range fusedSeqs() {
		for _, n := range s[:len(s)-1] {
			next := followers(n)
			label := "next" + strings.Join(next, "")
			if slices.Contains(done, label) {
				continue
			}
			done = append(done, label)
			fmt.Fprintf(&b, "%s:\nif pc < uint64(len(contract.Code)) {\nswitch OpCode(contract.Code[pc]) {\n", label)
			for _, f := range next {
				fmt.Fprintf(&b, "case %s:\nop = %s\ngoto %s\n", f, f, labels[f])
			}
			b.WriteString("}\n}\ncontinue run\n")
		}
	}
	return b.String()
}

// coldSwitch is fastSwitch behind a lookup in isColdOp, so a generic op skips
// its compare tree with one branch.
func coldSwitch(srcs map[string][]byte, ops []fastOp, labels map[string]string, blocks *strings.Builder) string {
	return "if isColdOp[op] {\n" + fastSwitch(srcs, ops, labels, blocks) + "}\n"
}

// fastPathMaskDecl declares fastPathMask, which holds the ops of ops and STOP.
func fastPathMaskDecl(ops []fastOp) string {
	names := make([]string, 0, 1+len(ops))
	names = append(names, "byte(STOP)")
	for i := range ops {
		names = append(names, "byte("+ops[i].name+")")
	}
	return "\n// fastPathMask holds the ops runHooked runs without the opcode hook: the fast-path\n" +
		"// ops and the STOP past the end of the code.\n" +
		"var fastPathMask = tracing.NewOpcodeMask(" + strings.Join(names, ", ") + ")\n"
}

// coldTable declares isColdOp, which is true for the ops of coldSwitch.
func coldTable(ops []fastOp) string {
	var b strings.Builder
	b.WriteString("\n// isColdOp marks the ops of run's second fast-path switch.\nvar isColdOp = [256]bool{\n")
	for i := range ops {
		b.WriteString(ops[i].name + ": true,\n")
	}
	b.WriteString("}\n")
	return b.String()
}

// fastLoop returns runTraced in a file of its own, with fastPath set to true, fast
// in place of the switchHere comment, and decls after it: as run, with anyTrace set
// to false and without the code this makes dead, or, if hooked, as runHooked, which
// keeps the tracing code but not the debug prints, as Run takes it only without them.
func fastLoop(traced []byte, fast, decls string, hooked bool) []byte {
	if !bytes.Contains(traced, []byte(switchHere)) {
		log.Fatal("interpreter.go: the fast-path switch comment is missing")
	}
	src := bytes.Replace(traced, []byte(switchHere), []byte(fast), 1)
	name, doc := "runHooked", "// runHooked is runTraced with the fast path, whose ops emit no opcode hook.\n"
	if hooked {
		src = dropDeadCode(src, printOnly)
	} else {
		src = dropDeadCode(src, traceOnly)
		name, doc = "run", "// run is runTraced without the tracing code and with the fast path.\n"
	}
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "interpreter.go", src, parser.ParseComments)
	if err != nil {
		log.Fatal(err)
	}
	// interpreter.go holds more than runTraced: keep only it and the imports it uses.
	f.Decls = slices.DeleteFunc(f.Decls, func(d ast.Decl) bool {
		if d, ok := d.(*ast.FuncDecl); ok {
			return d.Name.Name != "runTraced"
		}
		return d.(*ast.GenDecl).Tok != token.IMPORT
	})
	for _, s := range slices.Clone(f.Imports) {
		if p, _ := strconv.Unquote(s.Path.Value); !astutil.UsesImport(f, p) {
			astutil.DeleteImport(fset, f, p)
		}
	}
	// The fast path charges params.JumpdestGas; runTraced itself does not use params.
	astutil.AddImport(fset, f, "github.com/erigontech/erigon/execution/protocol/params")
	if hooked {
		astutil.AddImport(fset, f, "github.com/erigontech/erigon/execution/tracing")
	}
	var b bytes.Buffer
	b.WriteString("// Code generated by execution/vm/vmgen from interpreter.go. DO NOT EDIT.\n\npackage vm\n\n")
	for _, d := range f.Decls {
		switch d := d.(type) {
		case *ast.GenDecl:
			b.WriteString(text(fset, d) + "\n\n")
		case *ast.FuncDecl:
			d.Doc, d.Name.Name = nil, name
			for n := range ast.Preorder(d) {
				if id, ok := n.(*ast.Ident); ok && id.Name == "fastPath" {
					id.Name = "true"
				} else if ok && id.Name == "anyTrace" && !hooked {
					id.Name = "false"
				}
			}
			b.WriteString(doc + text(fset, &printer.CommentedNode{Node: d, Comments: f.Comments}) + "\n")
		}
	}
	b.WriteString(decls)
	out, err := format.Source(b.Bytes())
	if err != nil {
		log.Fatal(err)
	}
	return out
}

// dropDeadCode returns src without runTraced's if statements whose condition is
// deadIf, the locals no other code reads, the assignments to them, and their
// comments. It edits the text, not the AST, so the printer leaves no gaps in their place.
func dropDeadCode(src []byte, deadIf func(ast.Expr) bool) []byte {
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "interpreter.go", src, parser.ParseComments)
	if err != nil {
		log.Fatal(err)
	}
	var body *ast.BlockStmt
	for _, d := range f.Decls {
		if fn, ok := d.(*ast.FuncDecl); ok && fn.Name.Name == "runTraced" {
			body = fn.Body
		}
	}
	var dead []ast.Node
	isDead := func(p token.Pos) bool {
		return slices.ContainsFunc(dead, func(n ast.Node) bool { return n.Pos() <= p && p < n.End() })
	}
	for n := range ast.Preorder(body) {
		if s, ok := n.(*ast.IfStmt); ok && s.Init == nil && s.Else == nil && deadIf(s.Cond) && !isDead(s.Pos()) {
			dead = append(dead, s)
		}
	}
	written := map[*ast.Ident]bool{}
	for n := range ast.Preorder(body) {
		if s, ok := n.(*ast.AssignStmt); ok {
			for _, l := range s.Lhs {
				written[assignedVar(l)] = true
			}
		}
	}
	reads := map[string]int{}
	for n := range ast.Preorder(body) {
		if id, ok := n.(*ast.Ident); ok && !isDead(id.Pos()) && !written[id] {
			reads[id.Name]++
		}
	}
	// Each name is read once by its own declaration.
	unread := map[string]bool{}
	for n := range ast.Preorder(body) {
		if s, ok := n.(*ast.ValueSpec); ok && !isDead(s.Pos()) &&
			!slices.ContainsFunc(s.Names, func(id *ast.Ident) bool { return reads[id.Name] > 1 }) {
			dead = append(dead, s)
			for _, id := range s.Names {
				unread[id.Name] = true
			}
		}
	}
	for n := range ast.Preorder(body) {
		if s, ok := n.(*ast.AssignStmt); ok && s.Tok != token.DEFINE && !isDead(s.Pos()) &&
			!slices.ContainsFunc(s.Lhs, func(l ast.Expr) bool { id := assignedVar(l); return id == nil || !unread[id.Name] }) {
			dead = append(dead, s)
		}
	}
	cmap := ast.NewCommentMap(fset, f, f.Comments)
	slices.SortFunc(dead, func(a, b ast.Node) int { return cmp.Compare(b.Pos(), a.Pos()) })
	for _, n := range dead {
		from, to := fset.Position(n.Pos()).Offset, fset.Position(n.End()).Offset
		for _, g := range cmap[n] {
			from, to = min(from, fset.Position(g.Pos()).Offset), max(to, fset.Position(g.End()).Offset)
		}
		from = bytes.LastIndexByte(src[:from], '\n') + 1
		to += bytes.IndexByte(src[to:], '\n') + 1
		src = append(src[:from:from], src[to:]...)
	}
	return src
}

// assignedVar returns the variable that l, the left side of an assignment, sets
// whole or in part, or nil.
func assignedVar(l ast.Expr) *ast.Ident {
	if sel, ok := l.(*ast.SelectorExpr); ok {
		l = sel.X
	}
	id, _ := l.(*ast.Ident)
	return id
}

// printOnly reports whether cond is a conjunction with trace or dbg.TraceDynamicGas,
// so is false in runHooked.
func printOnly(cond ast.Expr) bool {
	switch c := cond.(type) {
	case *ast.Ident:
		return c.Name == "trace"
	case *ast.SelectorExpr:
		return c.Sel.Name == "TraceDynamicGas"
	case *ast.BinaryExpr:
		return c.Op == token.LAND && (printOnly(c.X) || printOnly(c.Y))
	}
	return false
}

// traceOnly reports whether cond is anyTrace or anyTrace && x, so is false in run.
func traceOnly(cond ast.Expr) bool {
	switch c := cond.(type) {
	case *ast.Ident:
		return c.Name == "anyTrace"
	case *ast.BinaryExpr:
		return c.Op == token.LAND && traceOnly(c.X)
	}
	return false
}

func testTable(ops []fastOp) []byte {
	var b strings.Builder
	b.WriteString("// Code generated by execution/vm/vmgen. DO NOT EDIT.\n\npackage vm\n\n")
	b.WriteString("import \"github.com/erigontech/erigon/execution/protocol/params\"\n\n")
	b.WriteString("var fastPathOps = map[OpCode]fastPathWant{\n")
	for i := range ops {
		o := &ops[i]
		execute, memorySize, dynamicGas := cmp.Or(o.execute, "nil"), cmp.Or(o.memorySize, "nil"), cmp.Or(o.dynamicGas, "nil")
		fmt.Fprintf(&b, "%s: {%s, %s, %d, %d, %s, %s},\n", o.name, execute, o.gas, o.pop, o.push, memorySize, dynamicGas)
	}
	b.WriteString("}\n")
	out, err := format.Source([]byte(b.String()))
	if err != nil {
		log.Fatal(err)
	}
	return out
}

// read returns the file with LF line endings: Git checks it out with CRLF on Windows.
func read(name string) []byte {
	b, err := os.ReadFile(name)
	if err != nil {
		log.Fatal(err)
	}
	return bytes.ReplaceAll(b, []byte("\r\n"), []byte("\n"))
}

func main() {
	check := len(os.Args) > 1 && os.Args[1] == "-check"
	srcs := map[string][]byte{"instructions.go": read("instructions.go"), "eips.go": read("eips.go")}
	labels := map[string]string{}
	var blocks strings.Builder
	switches := "sLen := stack.len()\n" + fastSwitch(srcs, fastOps(), labels, &blocks) + coldSwitch(srcs, coldOps(), labels, &blocks)
	switches += "goto generic\n" + blocks.String() + nextBlocks(labels) + "generic:\n"
	ops := append(fastOps(), coldOps()...)
	files := []struct {
		name string
		data []byte
	}{
		{"vm_run_gen.go", fastLoop(read("interpreter.go"), switches, coldTable(coldOps()), false)},
		{"vm_run_hooked_gen.go", fastLoop(read("interpreter.go"), switches, fastPathMaskDecl(ops), true)},
		{"fast_path_gen_test.go", testTable(ops)},
	}
	var stale []string
	for _, f := range files {
		if !check {
			if err := os.WriteFile(f.name, f.data, 0o644); err != nil {
				log.Fatal(err)
			}
			continue
		}
		// Compare after formatting with this toolchain: gofmt output varies across Go versions.
		got, err := os.ReadFile(f.name)
		if err == nil {
			got, err = format.Source(got)
		}
		if err != nil || !bytes.Equal(got, f.data) {
			stale = append(stale, f.name)
		}
	}
	if len(stale) > 0 {
		log.Fatalf("stale %v: run go generate ./execution/vm", stale)
	}
}
