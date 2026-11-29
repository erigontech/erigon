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

package fetch

import (
	"path/filepath"

	"github.com/erigontech/erigon/db/snaptype"
	_ "github.com/erigontech/erigon/db/snaptype2" // registers the block file types the names are parsed against
	"github.com/erigontech/erigon/db/version"
)

type BlockRange struct{ From, To uint64 }

type TxNumRange struct{ From, To uint64 }

// Want names the files needed to read a block range: its block segments and, once the range's
// txNums are known, the receipt cache and log indexes covering them.
type Want struct {
	Blocks   BlockRange
	TxNums   *TxNumRange
	StepSize uint64
}

var (
	blockTypes = map[string]bool{"headers": true, "bodies": true, "transactions": true, "transactions-to-block": true}
	stateTypes = map[string]bool{"rcache": true, "logaddrs": true, "logtopics": true}
)

func (w Want) Wanted(name string) bool {
	base := filepath.Base(name)
	if base == "erigondb.toml" {
		return true
	}
	info, _, ok := snaptype.ParseFileName("", base)
	switch {
	case !ok:
		return false
	case info.TypeString == "salt":
		return true
	case blockTypes[info.TypeString]:
		return info.From < w.Blocks.To && w.Blocks.From < info.To
	case stateTypes[info.TypeString] && w.TxNums != nil:
		from, to := info.From, info.To
		if !info.Version.GreaterOrEqual(version.TxNumNamingPivot) {
			from, to = from*w.StepSize, to*w.StepSize
		}
		return from < w.TxNums.To && w.TxNums.From < to
	}
	return false
}
