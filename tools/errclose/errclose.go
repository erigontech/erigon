// Copyright 2027 The Erigon Authors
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

package main

import (
	"go/ast"
	"go/token"
	"go/types"
	"regexp"
	"slices"
	"strings"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/analysis/passes/ctrlflow"
	"golang.org/x/tools/go/analysis/passes/inspect"
	"golang.org/x/tools/go/ast/inspector"
	"golang.org/x/tools/go/cfg"
	"golang.org/x/tools/go/types/typeutil"
)

var analyzer = &analysis.Analyzer{
	Name:     "errclose",
	Doc:      "a constructor that returns an error first closes what it opened",
	Requires: []*analysis.Analyzer{inspect.Analyzer, ctrlflow.Analyzer},
	Run:      run,
}

var (
	constructs = regexp.MustCompile(`(?i)^(new|open|create|dial|listen|begin|start|make|setup)`)
	releases   = regexp.MustCompile(`(?i)^(must)?(close|stop|unlock|rollback|commit|shutdown|release|destroy|cleanup|abort|discard|teardown|dispose|cancel)|andclose$`)
)

func run(pass *analysis.Pass) (any, error) {
	in := pass.ResultOf[inspect.Analyzer].(*inspector.Inspector)
	cfgs := pass.ResultOf[ctrlflow.Analyzer].(*ctrlflow.CFGs)
	in.Preorder([]ast.Node{(*ast.FuncDecl)(nil), (*ast.FuncLit)(nil)}, func(n ast.Node) {
		if strings.HasSuffix(pass.Fset.File(n.Pos()).Name(), "_test.go") {
			return
		}
		switch n := n.(type) {
		case *ast.FuncDecl:
			if n.Body != nil && isConstructor(pass, n.Name.Name, n.Type) {
				checkFunc(pass, cfgs.FuncDecl(n), n.Type, n.Body)
			}
		case *ast.FuncLit:
			if isConstructor(pass, "", n.Type) {
				checkFunc(pass, cfgs.FuncLit(n), n.Type, n.Body)
			}
		}
	})
	return nil, nil
}

// isConstructor reports whether the function returns an error, and next to it a resource that its caller closes.
func isConstructor(pass *analysis.Pass, name string, ft *ast.FuncType) bool {
	if ft.Results == nil || len(ft.Results.List) == 0 {
		return false
	}
	results := ft.Results.List
	return isError(pass.TypesInfo.TypeOf(results[len(results)-1].Type)) &&
		(constructs.MatchString(name) && ft.Results.NumFields() > 1 ||
			slices.ContainsFunc(results, func(f *ast.Field) bool { return closable(pass.TypesInfo.TypeOf(f.Type)) }))
}

func isError(t types.Type) bool {
	return t != nil && types.Identical(t, types.Universe.Lookup("error").Type())
}

func closable(t types.Type) bool {
	return slices.ContainsFunc([]string{"Close", "Rollback", "Stop"}, func(name string) bool {
		obj, _, _ := types.LookupFieldOrMethod(t, true, nil, name)
		f, ok := obj.(*types.Func)
		return ok && f.Signature().Params().Len() == 0
	})
}

func checkFunc(pass *analysis.Pass, g *cfg.CFG, ft *ast.FuncType, body *ast.BlockStmt) {
	for _, b := range g.Blocks {
		if !b.Live {
			continue
		}
		for i, n := range b.Nodes {
			for _, o := range openedBy(pass, n, ft, body) {
				if ret := o.leak(b, i+1); ret != nil {
					pass.ReportRangef(ret, "%s (line %d) stays open when this error returns: close it first", o.expr, pass.Fset.Position(o.call.Pos()).Line)
				}
			}
		}
	}
}

// open is one resource opened by a call: owner is the local variable that holds it, expr is where it was stored.
type open struct {
	pass  *analysis.Pass
	ft    *ast.FuncType
	body  *ast.BlockStmt
	stmt  ast.Node
	call  *ast.CallExpr
	owner *types.Var
	expr  string
	err   *types.Var
	// holders are the owner, the cleanup function returned next to it (db, closeDB, err := openDB()),
	// and every local variable built from them, such as s in s := &S{db: db}
	holders map[*types.Var]bool
	// gates are the other results, such as ok in db, ok, err := tryOpen(): they tell whether the resource is open
	gates map[*types.Var]bool
}

// assigned returns the two sides of x = y and var x = y.
func assigned(n ast.Node) (lhs, rhs []ast.Expr) {
	switch n := n.(type) {
	case *ast.AssignStmt:
		return n.Lhs, n.Rhs
	case *ast.ValueSpec:
		for _, name := range n.Names {
			lhs = append(lhs, name)
		}
		return lhs, n.Values
	}
	return nil, nil
}

func openedBy(pass *analysis.Pass, n ast.Node, ft *ast.FuncType, body *ast.BlockStmt) []*open {
	lhs, rhs := assigned(n)
	if len(rhs) != 1 {
		return nil
	}
	call, ok := ast.Unparen(rhs[0]).(*ast.CallExpr)
	if !ok || closedByTest(pass, call) {
		return nil
	}
	var opens []*open
	var err, cleanup *types.Var
	gates := map[*types.Var]bool{}
	for _, l := range lhs {
		v := rootVar(pass, l)
		if v == nil {
			continue
		}
		t := pass.TypesInfo.TypeOf(l)
		sig, isFunc := t.Underlying().(*types.Signature)
		switch {
		case isError(t):
			err = v
		case isFunc && sig.Params().Len() == 0:
			cleanup = v
		case !closable(t):
			gates[v] = true
		default:
			o := &open{pass: pass, ft: ft, body: body, stmt: n, call: call, owner: v, expr: types.ExprString(l)}
			// A parameter, receiver or outer variable outlives the function: its owner closes it.
			if o.isLocal(v) {
				opens = append(opens, o)
			}
		}
	}
	if err == nil {
		return nil
	}
	for _, o := range opens {
		o.err, o.gates = err, gates
		o.findHolders(cleanup)
	}
	return opens
}

func closedByTest(pass *analysis.Pass, call *ast.CallExpr) bool {
	return slices.ContainsFunc(call.Args, func(a ast.Expr) bool {
		obj, _, _ := types.LookupFieldOrMethod(pass.TypesInfo.TypeOf(a), true, nil, "Cleanup")
		_, ok := obj.(*types.Func)
		return ok
	})
}

// rootVar is x of x, (x), x.f and x.f[i].
func rootVar(pass *analysis.Pass, e ast.Expr) *types.Var {
	for {
		switch x := e.(type) {
		case *ast.Ident:
			v, _ := pass.TypesInfo.ObjectOf(x).(*types.Var)
			return v
		case *ast.ParenExpr:
			e = x.X
		case *ast.SelectorExpr:
			e = x.X
		case *ast.IndexExpr:
			e = x.X
		default:
			return nil
		}
	}
}

func (o *open) findHolders(cleanup *types.Var) {
	o.holders = map[*types.Var]bool{o.owner: true}
	if cleanup != nil {
		o.holders[cleanup] = true
	}
	for grown := true; grown; {
		grown = false
		ast.Inspect(o.body, func(n ast.Node) bool {
			lhs, rhs := assigned(n)
			if len(rhs) == 0 || n.Pos() < o.stmt.Pos() || n == o.stmt {
				return true
			}
			for i, l := range lhs {
				v := rootVar(o.pass, l)
				r := rhs[min(i, len(rhs)-1)]
				_, field := l.(*ast.SelectorExpr)
				holds := o.isLocal(v) && (closable(v.Type()) || field || isStructLit(r))
				if holds && !o.holders[v] && o.mentions(r, o.holders) {
					o.holders[v] = true
					grown = true
				}
			}
			return true
		})
	}
}

func isStructLit(e ast.Expr) bool {
	if u, ok := e.(*ast.UnaryExpr); ok {
		e = u.X
	}
	_, ok := e.(*ast.CompositeLit)
	return ok
}

func (o *open) isLocal(v *types.Var) bool {
	return v != nil && v.Pos() >= o.ft.Results.Pos() && v.Pos() < o.body.End()
}

func (o *open) isNamedResult(v *types.Var) bool { return o.isLocal(v) && v.Pos() < o.ft.Results.End() }

func (o *open) mentions(n ast.Node, vs map[*types.Var]bool) bool {
	return contains(n, func(n ast.Node) bool {
		id, ok := n.(*ast.Ident)
		if !ok {
			return false
		}
		v, ok := o.pass.TypesInfo.ObjectOf(id).(*types.Var)
		return ok && vs[v]
	})
}

func contains(n ast.Node, match func(ast.Node) bool) bool {
	found := false
	ast.Inspect(n, func(n ast.Node) bool {
		found = found || n != nil && match(n)
		return !found
	})
	return found
}

type state struct {
	// errOfOpen: err still holds the result of the open call
	errOfOpen bool
	// guard is the variable that a deferred close checks, when it is not the named error result:
	// the close runs only for a return of this variable
	guard *types.Var
}

// guardedBy records a deferred close. closed is true when it has no guard, or a second one: then assume that they cover every return.
func (st *state) guardedBy(guard *types.Var) (closed bool) {
	closed = guard == nil || st.guard != nil && st.guard != guard
	st.guard = guard
	return closed
}

// leak returns the first error return that o reaches while still open.
func (o *open) leak(start *cfg.Block, from int) *ast.ReturnStmt {
	st := state{errOfOpen: true}
	closed := contains(o.body, func(n ast.Node) bool {
		d, ok := n.(*ast.DeferStmt)
		if !ok || d.Pos() > o.stmt.Pos() || !contains(d, o.closes) {
			return false
		}
		return st.guardedBy(o.guardOf(d))
	})
	if closed {
		return nil
	}
	type visit struct {
		b *cfg.Block
		state
	}
	seen := map[visit]bool{}
	var walk func(b *cfg.Block, from int, st state) *ast.ReturnStmt
	walk = func(b *cfg.Block, from int, st state) *ast.ReturnStmt {
		for _, n := range b.Nodes[from:] {
			if n == o.stmt {
				return nil
			}
			if d, ok := n.(*ast.DeferStmt); ok && contains(d, o.closes) {
				if st.guardedBy(o.guardOf(d)) {
					return nil
				}
				continue
			}
			if o.handsOver(n) {
				return nil
			}
			switch n := n.(type) {
			case *ast.ReturnStmt:
				if o.returnsOpen(n, st.guard) {
					return n
				}
				return nil
			case ast.Expr:
				if o.mentions(n, o.gates) {
					return nil
				}
			case *ast.AssignStmt:
				if slices.ContainsFunc(n.Lhs, func(l ast.Expr) bool { return rootVar(o.pass, l) == o.err }) {
					st.errOfOpen = false
				}
			}
		}
		succs := b.Succs
		if len(succs) == 2 && len(b.Nodes) > 0 {
			if cond, ok := b.Nodes[len(b.Nodes)-1].(ast.Expr); ok {
				if value, known := o.valueWhenOpen(cond, st.errOfOpen); known && value {
					succs = succs[:1]
				} else if known {
					succs = succs[1:]
				}
			}
		}
		for _, s := range succs {
			if seen[visit{s, st}] {
				continue
			}
			seen[visit{s, st}] = true
			if r := walk(s, 0, st); r != nil {
				return r
			}
		}
		return nil
	}
	return walk(start, from, st)
}

// returnsOpen reports whether r returns an error and neither gives a holder to the caller nor runs the close that guard protects.
func (o *open) returnsOpen(r *ast.ReturnStmt, guard *types.Var) bool {
	if len(r.Results) == 0 {
		return false
	}
	last := r.Results[len(r.Results)-1]
	if isNil(last) || guard != nil && o.mentions(last, map[*types.Var]bool{guard: true}) {
		return false
	}
	values := r.Results[:max(1, len(r.Results)-1)]
	return !slices.ContainsFunc(values, func(e ast.Expr) bool { return o.mentions(e, o.holders) })
}

// guardOf returns err of defer func() { if err != nil { x.Close() } }(), unless err is the named result: every return sets that one.
func (o *open) guardOf(d *ast.DeferStmt) (guard *types.Var) {
	contains(d, func(n ast.Node) bool {
		s, ok := n.(*ast.IfStmt)
		if !ok || !contains(s.Body, o.closes) {
			return false
		}
		return contains(s.Cond, func(n ast.Node) bool {
			c, ok := n.(*ast.BinaryExpr)
			if !ok || c.Op != token.NEQ {
				return false
			}
			x, y := nilLast(c)
			if !isNil(y) || !isError(o.pass.TypesInfo.TypeOf(x)) {
				return false
			}
			if v := rootVar(o.pass, x); !o.isNamedResult(v) {
				guard = v
			}
			return true
		})
	})
	return guard
}

// valueWhenOpen evaluates cond for an open resource: the owner is not nil, and err is nil while errOfOpen holds.
// known is false when that does not decide cond.
func (o *open) valueWhenOpen(cond ast.Expr, errOfOpen bool) (value, known bool) {
	isErr := func(e ast.Expr) bool { return errOfOpen && rootVar(o.pass, e) == o.err }
	switch c := ast.Unparen(cond).(type) {
	case *ast.UnaryExpr:
		if c.Op == token.NOT {
			value, known = o.valueWhenOpen(c.X, errOfOpen)
			return !value, known
		}
	case *ast.BinaryExpr:
		switch c.Op {
		case token.LAND, token.LOR:
			x, xKnown := o.valueWhenOpen(c.X, errOfOpen)
			y, yKnown := o.valueWhenOpen(c.Y, errOfOpen)
			decisive := c.Op == token.LOR
			if xKnown && x == decisive || yKnown && y == decisive {
				return decisive, true
			}
			return !decisive, xKnown && yKnown
		case token.EQL, token.NEQ:
			x, y := nilLast(c)
			if types.ExprString(x) == o.expr && isNil(y) {
				return c.Op == token.NEQ, true
			}
			if isErr(x) {
				return isNil(y) == (c.Op == token.EQL), true
			}
		}
	case *ast.CallExpr:
		// errors.Is(err, target), os.IsNotExist(err)
		return false, slices.ContainsFunc(c.Args, isErr)
	}
	return false, false
}

// nilLast returns the operands of c with nil second: nil != err reads as err != nil.
func nilLast(c *ast.BinaryExpr) (x, y ast.Expr) {
	if isNil(c.X) {
		return c.Y, c.X
	}
	return c.X, c.Y
}

func isNil(e ast.Expr) bool {
	id, ok := ast.Unparen(e).(*ast.Ident)
	return ok && id.Name == "nil"
}

// handsOver reports whether n closes a holder, or gives it an owner that outlives the function.
func (o *open) handsOver(n ast.Node) bool {
	return contains(n, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.GoStmt, *ast.SendStmt, *ast.FuncLit:
			return o.mentions(n, o.holders)
		case *ast.SelectorExpr:
			// the close passed as a value: context.AfterFunc(ctx, db.Close)
			return releases.MatchString(n.Sel.Name) && !o.isSibling(n.X) && o.mentions(n.X, o.holders)
		case *ast.CallExpr:
			return o.closes(n) || calleeName(o.pass, n) == "append" && o.mentions(n, o.holders)
		case *ast.AssignStmt:
			for i, l := range n.Lhs {
				_, element := l.(*ast.IndexExpr)
				if (element || types.ExprString(l) != "_" && !o.isLocal(rootVar(o.pass, l))) && o.mentions(n.Rhs[min(i, len(n.Rhs)-1)], o.holders) {
					return true
				}
			}
		}
		return false
	})
}

func (o *open) releases(n ast.Node) bool {
	call, ok := n.(*ast.CallExpr)
	return ok && releases.MatchString(calleeName(o.pass, call))
}

// closes reports whether n is a call that closes a holder, or what the open call took: agg.Close() after db := New(agg).
func (o *open) closes(n ast.Node) bool {
	call, ok := n.(*ast.CallExpr)
	if !ok {
		return false
	}
	if id, ok := call.Fun.(*ast.Ident); ok && o.holders[rootVar(o.pass, id)] {
		return true
	}
	if lit, ok := call.Fun.(*ast.FuncLit); ok {
		// func(d *DB) { d.Close() }(db)
		return slices.ContainsFunc(call.Args, func(a ast.Expr) bool { return o.mentions(a, o.holders) }) && contains(lit.Body, o.releases)
	}
	if !o.releases(call) {
		return false
	}
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if ok && o.isSibling(sel.X) {
		return false
	}
	if o.mentions(call, o.holders) {
		return true
	}
	if !ok {
		return false
	}
	closed := rootVar(o.pass, sel.X)
	return closed != nil && closable(closed.Type()) && o.mentions(o.call, map[*types.Var]bool{closed: true})
}

// isSibling reports whether e is another field of the owner: s.extra when the call opened s.db.
func (o *open) isSibling(e ast.Expr) bool {
	field := types.ExprString(e)
	return strings.Contains(o.expr, ".") && rootVar(o.pass, e) == o.owner && !strings.HasPrefix(o.expr+".", field+".")
}

func calleeName(pass *analysis.Pass, call *ast.CallExpr) string {
	if f := typeutil.Callee(pass.TypesInfo, call); f != nil {
		return f.Name()
	}
	return ""
}
