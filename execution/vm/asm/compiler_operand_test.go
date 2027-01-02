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

import (
	"slices"
	"strings"
	"testing"
)

func TestCompilerOperands(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name, src, output string
		errs              []string
	}{
		{name: "hex-prefix-without-digits", src: "push 0x#\n", errs: []string{`0 type error: invalid number "0x"`}},
		{name: "non-ascii-digit", src: "push ½\n", errs: []string{`0 type error: invalid number "½"`}},
		{name: "letter-after-digits", src: "push 10a\n", errs: []string{`0 type error: invalid number "10a"`}},
		{name: "number-over-256-bits", src: "push 0x1" + strings.Repeat("0", 64) + "\n", errs: []string{`0 type error: invalid number "0x1` + strings.Repeat("0", 64) + `"`}},
		{name: "empty-jump-string", src: "jump \"\"\n", output: "5f56"},
		{name: "jump-string-operand", src: "jump \"ab\"\nl:\npush @l\n", output: "616162565b6300000004"},
		{name: "jump-number-operand", src: "jump 3\nl:\npush @l\n", output: "6003565b6300000003"},
		{name: "jump-operand-over-32-bytes", src: "jump \"" + strings.Repeat("a", 33) + "\"\n", errs: []string{"0 type error: unsupported string or number with size > 32", "0 syntax error: unexpected end of line, expected new line"}},
		{name: "label-after-push-0", src: "push 0\nl:\npush @l\n", output: "60005b6300000002"},
		{name: "several-bad-operands", src: "push 1\npush @a\npush 0x\n", errs: []string{`1 type error: undefined label "a"`, `2 type error: invalid number "0x"`}},
		{name: "comment-after-instruction", src: "push 1 ;; c\npush 2\n", output: "60016002"},
		{name: "line-number-after-comment", src: ";; c\npush\n", errs: []string{"1 syntax error: unexpected \n, expected number, string or label"}},
		{name: "line-number-after-multiline-string", src: "push \"a\nb\"\npush\n", output: "62610a62", errs: []string{"2 syntax error: unexpected \n, expected number, string or label"}},
		{name: "nul-in-comment", src: "push 1\n;; a\x00push 2\npush 3\n", output: "60016003"},
		{name: "push-without-label-name", src: "push @\n", errs: []string{`0 type error: undefined label ""`}},
		{name: "push-unknown-label", src: "push @nope\n", errs: []string{`0 type error: undefined label "nope"`}},
		{name: "jump-unknown-label", src: "jump @nope\n", errs: []string{`0 type error: undefined label "nope"`}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := NewCompiler(false)
			c.Feed(Lex([]byte(test.src), false))
			output, errs := c.Compile()
			var got []string
			for _, err := range errs {
				got = append(got, err.Error())
			}
			if output != test.output || !slices.Equal(got, test.errs) {
				t.Errorf("%q: got bytecode %q and errors %q, want %q and %q", test.src, output, got, test.output, test.errs)
			}
		})
	}
}
