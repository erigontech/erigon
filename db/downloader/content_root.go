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

package downloader

import (
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"sync"
	"time"

	"github.com/anacrolix/torrent/merkle"
)

// ContentRoot computes a file's content root: SHA-256 over 16 KiB blocks, the
// last block hashed at its real length, and the leaf layer padded to a power of
// two with zero hashes. It depends only on the bytes - no name, no piece
// length - which is what makes it an identity rather than a locator, and what
// lets two producers agree on it.
//
// A zero-length file is refused. It has no content to identify and the format
// does not define a root for one, and an undefined state is a specification
// fault rather than something to resolve here.
func ContentRoot(r io.Reader) (rootHex string, size int64, err error) {
	h := merkle.NewHash()
	size, err = io.Copy(h, r)
	if err != nil {
		return "", 0, fmt.Errorf("content root: %w", err)
	}
	if size == 0 {
		return "", 0, fmt.Errorf("content root: empty input has no root")
	}
	return hex.EncodeToString(h.Sum(nil)), size, nil
}

// ContentRootFile is ContentRoot for a file on disk.
func ContentRootFile(path string) (rootHex string, size int64, err error) {
	f, err := os.Open(path)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	return ContentRoot(f)
}

// ContentRootIndex computes content roots away from the publish path and
// remembers them. A root costs a full read of the file, which over a whole
// snapshot directory is minutes, so a publish round asks for a value and
// carries on without it: the entry gains its root in a later round.
//
// A record is keyed by the file's length and modification time as well as its
// path, because a file rebuilt in place keeps its name and must not keep its
// root.
type ContentRootIndex struct {
	mu      sync.Mutex
	known   map[string]contentRootRecord
	pending map[string]struct{}
	queue   []string
	wake    chan struct{}
	started bool
}

type contentRootRecord struct {
	root    string
	size    int64
	modTime time.Time
}

func NewContentRootIndex() *ContentRootIndex {
	return &ContentRootIndex{
		known:   map[string]contentRootRecord{},
		pending: map[string]struct{}{},
		wake:    make(chan struct{}, 1),
	}
}

// Start runs the hashing worker until ctx ends. Without it Lookup only ever
// reports a miss, so nothing publishes a root - which is the degraded reading
// of an unwired index, not a stalled publisher.
func (idx *ContentRootIndex) Start(ctx context.Context) {
	if idx == nil {
		return
	}
	idx.mu.Lock()
	if idx.started {
		idx.mu.Unlock()
		return
	}
	idx.started = true
	idx.mu.Unlock()
	go idx.run(ctx)
}

// Lookup reports the file's content root when one has been computed for the
// bytes currently on disk. On a miss the file is queued and false returned.
func (idx *ContentRootIndex) Lookup(path string) (root string, size int64, ok bool) {
	if idx == nil {
		return "", 0, false
	}
	st, err := os.Stat(path)
	if err != nil || !st.Mode().IsRegular() {
		return "", 0, false
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if rec, held := idx.known[path]; held && rec.size == st.Size() && rec.modTime.Equal(st.ModTime()) {
		return rec.root, rec.size, true
	}
	if _, queued := idx.pending[path]; !queued {
		idx.pending[path] = struct{}{}
		idx.queue = append(idx.queue, path)
		select {
		case idx.wake <- struct{}{}:
		default:
		}
	}
	return "", 0, false
}

func (idx *ContentRootIndex) run(ctx context.Context) {
	for {
		path, ok := idx.next()
		if !ok {
			select {
			case <-ctx.Done():
				return
			case <-idx.wake:
			}
			continue
		}
		if ctx.Err() != nil {
			return
		}
		idx.compute(path)
	}
}

func (idx *ContentRootIndex) next() (string, bool) {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if len(idx.queue) == 0 {
		return "", false
	}
	path := idx.queue[0]
	idx.queue = idx.queue[1:]
	delete(idx.pending, path)
	return path, true
}

// compute hashes the file and keeps the result only if the bytes did not move
// under it: a producer rewriting the file mid-read would otherwise be recorded
// as a root for a mixture of two generations.
func (idx *ContentRootIndex) compute(path string) {
	before, err := os.Stat(path)
	if err != nil {
		return
	}
	root, size, err := ContentRootFile(path)
	if err != nil {
		return
	}
	after, err := os.Stat(path)
	if err != nil || after.Size() != before.Size() || !after.ModTime().Equal(before.ModTime()) || size != before.Size() {
		return
	}
	idx.mu.Lock()
	idx.known[path] = contentRootRecord{root: root, size: size, modTime: after.ModTime()}
	idx.mu.Unlock()
}
