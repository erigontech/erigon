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

package execctx

import (
	"path/filepath"
	"sync"
	"sync/atomic"

	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datastruct/btindex"
	"github.com/erigontech/erigon/db/seg"
)

// codeByHashDir holds codehash.kv and codehash.bt (cmd/codehashscan build): every code in the code files once, keyed
// by keccak(code). Code reads that know the account's codeHash are served from it instead of the address-keyed files.
var codeByHashDir = dbg.EnvString("CODE_BY_HASH_DIR", "")

type codeByHashFile struct {
	bt           *btindex.BtIndex
	readers      sync.Pool
	hits, misses atomic.Uint64
}

var codeByHash = sync.OnceValue(func() *codeByHashFile {
	if codeByHashDir == "" {
		return nil
	}
	d, bt, err := btindex.OpenBtreeIndexAndDataFile(filepath.Join(codeByHashDir, "codehash.bt"), filepath.Join(codeByHashDir, "codehash.kv"), seg.CompressVals)
	if err != nil {
		log.Warn("[codebyhash] open failed", "dir", codeByHashDir, "err", err)
		return nil
	}
	log.Info("[codebyhash] opened", "dir", codeByHashDir, "codes", bt.KeyCount(), "bytes", d.Size())
	f := &codeByHashFile{bt: bt}
	f.readers.New = func() any { return seg.NewReader(d.MakeGetter(), seg.CompressVals) }
	return f
})

func (f *codeByHashFile) count(hit bool) {
	var n uint64
	if hit {
		n = f.hits.Add(1)
	} else {
		f.misses.Add(1)
	}
	if n&(1<<12-1) == 1 {
		log.Info("[codebyhash] reads", "hits", n, "misses", f.misses.Load())
	}
}

func (f *codeByHashFile) get(hash, buf []byte) ([]byte, bool) {
	r := f.readers.Get().(*seg.Reader)
	defer f.readers.Put(r)
	_, v, _, ok, err := f.bt.Get(hash, buf, r)
	ok = ok && err == nil
	f.count(ok)
	return v, ok
}

func (f *codeByHashFile) size(hash []byte) (int, bool) {
	r := f.readers.Get().(*seg.Reader)
	defer f.readers.Put(r)
	size, ok, err := f.bt.GetValSize(hash, r)
	ok = ok && err == nil
	f.count(ok)
	return size, ok
}
