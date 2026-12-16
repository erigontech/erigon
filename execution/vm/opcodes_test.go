// Copyright 2025 The Erigon Authors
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

package vm

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestIsPushWithImmediateArgs(t *testing.T) {
	assert.False(t, MCOPY.IsPushWithImmediateArgs())
	assert.False(t, PUSH0.IsPushWithImmediateArgs())
	assert.True(t, PUSH1.IsPushWithImmediateArgs())
	assert.True(t, PUSH10.IsPushWithImmediateArgs())
	assert.True(t, PUSH32.IsPushWithImmediateArgs())
	assert.False(t, DUP1.IsPushWithImmediateArgs())
}

// Every byte has a name: a defined opcode maps back to itself by its mnemonic, any other byte
// reads as not defined.
func TestOpCodeString(t *testing.T) {
	defined := 0
	for b := range 256 {
		op := OpCode(b)
		name := op.String()
		if StringToOp(name) == op {
			defined++
			continue
		}
		assert.Equal(t, fmt.Sprintf("opcode 0x%x not defined", b), name)
	}
	distinct := map[OpCode]struct{}{}
	for _, op := range stringToOp {
		distinct[op] = struct{}{}
	}
	assert.Len(t, distinct, defined)
	assert.Equal(t, SELFDESTRUCT, StringToOp("SENDALL"))
	assert.Equal(t, "STOP", STOP.String())
	assert.Equal(t, "SELFDESTRUCT", SELFDESTRUCT.String())
	assert.Equal(t, "opcode 0xc not defined", OpCode(0x0c).String())
}
