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

package seg

// Encoding fixes the bytes a given content is written as. A producer is told
// its encoding rather than choosing one, so that a file can be reproduced from
// its content by anyone who knows which encoding produced it. Cfg.Workers is
// not part of it: the worker count does not reach the bytes.
type Encoding struct {
	Compressed bool
	Cfg        Cfg
}

func (e Encoding) Add(c *Compressor, word []byte) error {
	if e.Compressed {
		return c.AddWord(word)
	}
	return c.AddUncompressedWord(word)
}
