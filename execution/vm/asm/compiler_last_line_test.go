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

package asm

import "testing"

func TestCompilerLastLineWithoutNewline(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		src, output string
		fails       bool
	}{
		{src: "push 1", output: "6001"},
		{src: "push 1 ;; c", output: "6001"},
		{src: "push 1\nadd", output: "600101"},
		{src: "jump", output: "56"},
		{src: "l:\njump @l", output: "5b630000000056"},
		{src: "jump @l\nl:", output: "6300000006565b"},
		{src: "push", fails: true},
		// The lexer stops at these characters, which is not the end of the source.
		{src: "push 1 #", fails: true},
		{src: "jump #", fails: true},
		{src: "add \x00", fails: true},
		{src: "add \"abc", fails: true},
	} {
		c := NewCompiler(false)
		c.Feed(Lex([]byte(test.src), false))
		output, errs := c.Compile()
		if test.fails {
			if len(errs) == 0 {
				t.Errorf("%q: got bytecode %q and no error", test.src, output)
			}
			continue
		}
		if len(errs) != 0 || output != test.output {
			t.Errorf("%q: got bytecode %q and errors %q, want %q", test.src, output, errs, test.output)
		}
	}
}
