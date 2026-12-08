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
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"

	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datastruct/btindex"
	"github.com/erigontech/erigon/db/recsplit"
	"github.com/erigontech/erigon/db/seg"
)

// codeByHashDir holds codehash.kv and its codehash.kvi or codehash.bt (cmd/codehashscan build|kvi): every code in the
// code files once, keyed by keccak(code). Code reads that know the account's codeHash are served from it instead of the
// address-keyed files. The .kvi is used when present.
var codeByHashDir = dbg.EnvString("CODE_BY_HASH_DIR", "")

type codeByHashFile struct {
	bt           *btindex.BtIndex
	idx          *recsplit.IndexReader
	readers      sync.Pool
	hits, misses atomic.Uint64
}

var codeByHash = sync.OnceValue(func() *codeByHashFile {
	if codeByHashDir == "" {
		return nil
	}
	return (&codeByHashFile{}).open()
})

func (f *codeByHashFile) open() *codeByHashFile {
	kvPath, kviPath := filepath.Join(codeByHashDir, "codehash.kv"), filepath.Join(codeByHashDir, "codehash.kvi")
	var d *seg.Decompressor
	var err error
	if _, statErr := os.Stat(kviPath); statErr == nil {
		var idx *recsplit.Index
		if idx, err = recsplit.OpenIndex(kviPath); err == nil {
			f.idx = recsplit.NewIndexReader(idx)
			d, err = seg.NewDecompressor(kvPath)
		}
	} else {
		d, f.bt, err = btindex.OpenBtreeIndexAndDataFile(filepath.Join(codeByHashDir, "codehash.bt"), kvPath, seg.CompressVals)
	}
	if err != nil {
		log.Warn("[codebyhash] open failed", "dir", codeByHashDir, "err", err)
		return nil
	}
	log.Info("[codebyhash] opened", "dir", codeByHashDir, "kvi", f.idx != nil, "codes", d.Count()/2, "bytes", d.Size())
	f.readers.New = func() any { return seg.NewReader(d.MakeGetter(), seg.CompressVals) }
	return f
}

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

// seek positions r at hash's value, or reports false.
func (f *codeByHashFile) seek(r *seg.Reader, hash []byte) bool {
	offset, ok := f.idx.Lookup(hash)
	if !ok {
		return false
	}
	r.Reset(offset)
	if r.MatchCmp(hash) != 0 {
		return false
	}
	return true
}

func (f *codeByHashFile) get(hash, buf []byte) ([]byte, bool) {
	r := f.readers.Get().(*seg.Reader)
	defer f.readers.Put(r)
	var v []byte
	var ok bool
	if f.idx != nil {
		if ok = f.seek(r, hash); ok {
			v, _ = r.Next(buf[:0])
		}
	} else {
		var err error
		_, v, _, ok, err = f.bt.Get(hash, buf, r)
		ok = ok && err == nil
	}
	f.count(ok)
	return v, ok
}

func (f *codeByHashFile) size(hash []byte) (int, bool) {
	r := f.readers.Get().(*seg.Reader)
	defer f.readers.Put(r)
	var size int
	var ok bool
	if f.idx != nil {
		if ok = f.seek(r, hash); ok {
			size = r.PeekSize()
		}
	} else {
		var err error
		size, ok, err = f.bt.GetValSize(hash, r)
		ok = ok && err == nil
	}
	f.count(ok)
	return size, ok
}
