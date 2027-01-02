// Copyright 2019 The go-ethereum Authors
// (original work)
// Copyright 2024 The Erigon Authors
// (modifications)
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
	"testing"
)

func TestCompiler(t *testing.T) {
	t.Parallel()
	tests := []struct {
		input, output string
	}{
		{
			input:  "SELFDESTRUCT\nselfdestruct\n",
			output: "ffff",
		},
		{
			input:  "STOP\nstop\n",
			output: "0000",
		},
		{
			input: `
	GAS
	label:
	PUSH @label
`,
			output: "5a5b6300000001",
		},
		{
			input: `
	PUSH @label
	label:
`,
			output: "63000000055b",
		},
		{
			input: `
	PUSH @label
	JUMP
	label:
`,
			output: "6300000006565b",
		},
		{
			input: `
	JUMP @label
	label:
`,
			output: "6300000006565b",
		},
		{
			input:  "push \"abc\"\n",
			output: "62616263",
		},
	}
	for _, test := range tests {
		ch := Lex([]byte(test.input), false)
		c := NewCompiler(false)
		c.Feed(ch)
		output, err := c.Compile()
		if len(err) != 0 {
			t.Errorf("compile error: %v\ninput: %s", err, test.input)
			continue
		}
		if output != test.output {
			t.Errorf("incorrect output\ninput: %sgot:  %s\nwant: %s\n", test.input, output, test.output)
		}
	}
}

func TestCompilerRejectsUnknownOpcode(t *testing.T) {
	t.Parallel()
	for _, mnemonic := range []string{"SENDALL", "sendall", "STPO"} {
		t.Run(mnemonic, func(t *testing.T) {
			c := NewCompiler(false)
			c.Feed(Lex([]byte(mnemonic+"\n"), false))
			output, errs := c.Compile()
			if len(errs) == 0 {
				t.Fatalf("expected compilation error for %q, got bytecode %q", mnemonic, output)
			}
			if output != "" {
				t.Errorf("unknown opcode emitted bytecode %q", output)
			}
		})
	}
}

func TestCompilerRejectsUnknownCharacter(t *testing.T) {
	t.Parallel()
	const (
		atLineStart = ", expected label definition or element"
		atLineEnd   = ", expected end of line"
		atOperand   = ", expected number, string or label"
	)
	for _, test := range []struct {
		src, err string
	}{
		{"push 1\n# comment\npush 2\n", "1 syntax error: unexpected #" + atLineStart},
		{"push 1\n; comment\npush 2\n", "1 syntax error: unexpected ;" + atLineStart},
		{"push 1\nadd\n,\npush 2\n", "2 syntax error: unexpected ," + atLineStart},
		{"push 1\n\"unterminated", "1 syntax error: unexpected \"unterminated" + atLineStart},
		{"\ufeffpush 1\n", "0 syntax error: unexpected \ufeff" + atLineStart},
		{"push 1\n\x00push 2\n", "1 syntax error: unexpected \x00" + atLineStart},
		{"push 1\n;", "1 syntax error: unexpected ;" + atLineStart},
		{";", "0 syntax error: unexpected ;" + atLineStart},
		{"add ,\n", "0 syntax error: unexpected ," + atLineEnd},
		{"push ,\n", "0 syntax error: unexpected ," + atOperand},
		{"jump ,\n", "0 syntax error: unexpected ," + atOperand},
		{"push \"abc\n", "0 syntax error: unexpected \"abc\n" + atOperand},
		{"push \"a\x00b\"\n", "0 syntax error: unexpected \"a\x00" + atOperand},
		{"AD#D\n", "0 syntax error: unexpected #" + atLineEnd},
		{"push 1\nfoo #\n", "1 syntax error: unexpected #" + atLineEnd},
		{"12#\n", "0 syntax error: unexpected #" + atLineEnd},
		{"push a#b\n", "0 syntax error: unexpected #" + atLineEnd},
	} {
		// A token with the same text but another type gives the same compile error.
		if tokens := lexAll(test.src); tokens[len(tokens)-2].typ != invalidStatement {
			t.Errorf("%q: the lexer gave no invalid statement: %v", test.src, tokens)
		}
		c := NewCompiler(false)
		c.Feed(Lex([]byte(test.src), false))
		output, errs := c.Compile()
		if len(errs) != 1 || errs[0].Error() != test.err {
			t.Errorf("%q: got bytecode %q and %d errors %q, want one error %q", test.src, output, len(errs), errs, test.err)
		}
	}
}

func TestCompilerKeepsErrorOfEarlierLine(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		src  string
		errs []string
	}{
		{"foo\n#\n", []string{"0 syntax error: unexpected foo, expected opcode", "0 syntax error: unexpected end of line, expected new line", "1 syntax error: unexpected #, expected label definition or element"}},
		{"push\n#\n", []string{"0 syntax error: unexpected \n, expected number, string or label", "1 syntax error: unexpected #, expected label definition or element"}},
	} {
		c := NewCompiler(false)
		c.Feed(Lex([]byte(test.src), false))
		_, errs := c.Compile()
		var got []string
		for _, err := range errs {
			got = append(got, err.Error())
		}
		if !slices.Equal(got, test.errs) {
			t.Errorf("%q: got errors %q, want %q", test.src, got, test.errs)
		}
	}
}
