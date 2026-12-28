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

package blob_storage

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/golang/snappy"
	"github.com/spf13/afero"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/sentinel/communication/ssz_snappy"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/snappypool"
)

const (
	gloasColumnSidecarFixedSize = 8 + 4 + 4 + 8 + 32
	fuluColumnSidecarFixedSize  = 8 + 4 + 4 + 4 + 208 + 4*32
)

var errUnknownColumnLayout = errors.New("unknown data column sidecar layout")

var errCorruptPack = errors.New("corrupt column pack")

var maxFrame = uint32(binary.MaxVarintLen64 + snappy.MaxEncodedLen(int(clparams.MaxPayloadSize)))

type packFrame struct {
	off uint64
	n   uint32
}

// Pack layout: magic, version, width (u16 LE), the u32 LE frame length of each column (0 means absent) and a
// CRC32C of all these bytes, then the ssz_snappy frames of the present columns in column order.
const (
	packSuffix     = ".pack"
	packMagic      = "CLPK"
	packVersion    = 1
	packPrefixSize = 7
	packCRCSize    = 4
)

func packHeaderSize(width uint64) uint64 { return packPrefixSize + 4*width + packCRCSize }

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

func appendPackHeader(dst []byte, lengths []uint32) []byte {
	start := len(dst)
	dst = append(dst, packMagic...)
	dst = append(dst, packVersion)
	dst = binary.LittleEndian.AppendUint16(dst, uint16(len(lengths)))
	for _, n := range lengths {
		dst = binary.LittleEndian.AppendUint32(dst, n)
	}
	return binary.LittleEndian.AppendUint32(dst, crc32.Checksum(dst[start:], castagnoli))
}

func parsePackHeader(r io.ReaderAt, size int64, width uint64) ([]packFrame, error) {
	if size < packPrefixSize {
		return nil, errCorruptPack
	}
	var prefix [packPrefixSize]byte
	if _, err := io.ReadFull(io.NewSectionReader(r, 0, packPrefixSize), prefix[:]); err != nil {
		return nil, err
	}
	if string(prefix[:4]) != packMagic || prefix[4] != packVersion {
		return nil, errCorruptPack
	}
	if width > math.MaxUint16 || uint64(binary.LittleEndian.Uint16(prefix[5:])) != width {
		return nil, errCorruptPack
	}
	h := packHeaderSize(width)
	if h > uint64(size) {
		return nil, errCorruptPack
	}
	header := make([]byte, h)
	if _, err := io.ReadFull(io.NewSectionReader(r, 0, int64(h)), header); err != nil {
		return nil, err
	}
	body := header[:h-packCRCSize]
	if crc32.Checksum(body, castagnoli) != binary.LittleEndian.Uint32(header[h-packCRCSize:]) {
		return nil, errCorruptPack
	}
	frames := make([]packFrame, width)
	end := h
	for i := range frames {
		n := binary.LittleEndian.Uint32(header[packPrefixSize+4*i:])
		if n > maxFrame {
			return nil, errCorruptPack
		}
		frames[i] = packFrame{off: end, n: n}
		end += uint64(n)
	}
	if end == h || end != uint64(size) {
		return nil, errCorruptPack
	}
	return frames, nil
}

type pack struct {
	afero.File
	frames []packFrame
}

func (p *pack) frame(idx uint64) (packFrame, bool) {
	if p == nil || idx >= uint64(len(p.frames)) {
		return packFrame{}, false
	}
	frame := p.frames[idx]
	return frame, frame.n != 0
}

func (p *pack) Close() error {
	if p == nil || p.File == nil {
		return nil
	}
	return p.File.Close()
}

func writeFixed(w io.Writer, b []byte) error {
	_, err := bytes.NewReader(b).WriteTo(w)
	return err
}

func (s *dataColumnStorageImpl) writePackTemp(tmp string, writeFrames func(fh afero.File) ([]uint32, error)) (err error) {
	fh, err := s.fs.Create(tmp)
	if err != nil {
		return err
	}
	defer func() {
		fh.Close()
		if err != nil {
			s.removeTemp(tmp)
		}
	}()
	if err := writeFixed(fh, make([]byte, packHeaderSize(s.beaconChainConfig.NumberOfColumns))); err != nil {
		return err
	}
	lengths, err := writeFrames(fh)
	if err != nil {
		return err
	}
	if _, err := fh.Seek(0, io.SeekStart); err != nil {
		return err
	}
	if err := writeFixed(fh, appendPackHeader(nil, lengths)); err != nil {
		return err
	}
	if err := fh.Sync(); err != nil {
		return err
	}
	return fh.Close()
}

func (s *dataColumnStorageImpl) dropFromPack(slot uint64, root common.Hash, drop []bool) (bool, error) {
	if !slices.Contains(drop, true) {
		return false, nil
	}
	l := s.forBucket(slot / subdivisionSlot)
	l.RLock()
	defer l.RUnlock()
	pk, err := s.openPack(slot, root)
	if err != nil || pk == nil {
		return false, err
	}
	defer pk.Close()
	kept := make([]uint32, len(drop))
	dropped := false
	for i, frame := range pk.frames {
		if drop[i] {
			dropped = dropped || frame.n != 0
		} else {
			kept[i] = frame.n
		}
	}
	if !dropped {
		return false, nil
	}
	_, file := s.packPath(slot, root)
	if !slices.ContainsFunc(kept, func(n uint32) bool { return n != 0 }) {
		pk.Close()
		err := s.fs.Remove(file)
		return err == nil, err
	}
	tmp := file + tmpSuffix
	err = s.writePackTemp(tmp, func(fh afero.File) ([]uint32, error) {
		for i, frame := range pk.frames {
			if kept[i] == 0 {
				continue
			}
			if _, err := io.CopyN(fh, io.NewSectionReader(pk, int64(frame.off), int64(frame.n)), int64(frame.n)); err != nil {
				return nil, err
			}
		}
		return kept, nil
	})
	if err != nil {
		return false, err
	}
	pk.Close()
	if err := s.fs.Rename(tmp, file); err != nil {
		s.removeTemp(tmp)
		return false, err
	}
	return true, nil
}

func (s *dataColumnStorageImpl) packable(entries []batchEntry, missing []int) bool {
	return len(missing) >= 2 && s.beaconChainConfig.NumberOfColumns <= math.MaxUint16 &&
		!slices.ContainsFunc(missing, func(i int) bool { return uint64(entries[i].v.EncodingSizeSSZ()) > clparams.MaxPayloadSize })
}

func (s *dataColumnStorageImpl) packPath(slot uint64, root common.Hash) (dir, file string) {
	bucket, _ := s.path(slot, root, 0)
	dir = bucket + "/packs"
	return dir, fmt.Sprintf("%s/%s%s", dir, root.String(), packSuffix)
}

func (s *dataColumnStorageImpl) openPackFile(name string) (*pack, error) {
	fh, err := s.fs.Open(name)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	info, err := fh.Stat()
	if err != nil {
		fh.Close()
		return nil, err
	}
	frames, err := parsePackHeader(fh, info.Size(), s.beaconChainConfig.NumberOfColumns)
	if err != nil {
		fh.Close()
		return nil, err
	}
	return &pack{File: fh, frames: frames}, nil
}

// A corrupt pack comes back empty: it holds no column, and its presence keeps writes loose.
func (s *dataColumnStorageImpl) openPack(slot uint64, root common.Hash) (*pack, error) {
	_, file := s.packPath(slot, root)
	pk, err := s.openPackFile(file)
	if errors.Is(err, errCorruptPack) {
		lvl := log.LvlTrace
		if _, warned := s.warnedCorruptPacks.LoadOrStore(root, slot/subdivisionSlot); !warned {
			lvl = log.LvlWarn
		}
		log.Log(lvl, "[blob_storage] ignoring corrupt column pack", "slot", slot, "block_root", root.String())
		s.bitmaps.forget(root)
		return &pack{}, nil
	}
	return pk, err
}

// EarliestStoredSlot returns the slot of the earliest stored column; found is false when none is stored.
// The answer is cached: writes lower it in place, removals and prunes that may have touched it force a rescan,
// and an answer kept after a failed removal or prune is served for a bounded number of calls.
func (s *dataColumnStorageImpl) EarliestStoredSlot() (slot uint64, found bool, err error) {
	c := &s.earliest
	if slot, found, ok, err := c.cached(); ok {
		return slot, found, err
	}
	c.scanMu.Lock()
	defer c.scanMu.Unlock()
	if slot, found, ok, err := c.cached(); ok {
		return slot, found, err
	}
	c.beginScan()
	slot, found, err = s.earliestStoredSlot(s.lowestColumnSlot)
	return c.endScan(slot, found, err)
}

type slotRange struct{ lo, hi uint64 }

// earliestCache keeps EarliestStoredSlot's answer between scans. scanMu serializes scans; mu guards the rest.
type earliestCache struct {
	scanMu sync.Mutex
	mu     sync.Mutex
	slot   uint64
	found  bool
	valid  bool
	err    error

	scanning bool
	// scanMin is the lowest slot written while scanning, which the scan may have missed.
	scanMin uint64
	// scanRemoved holds the slot ranges that removals touched while scanning: the scan may have read a column that is gone.
	scanRemoved []slotRange
	// scanIncomplete marks a scan that could not read some entry or overlapped a failed removal, so its answer may
	// miss an earlier column.
	scanIncomplete bool
	// provisional marks a cached answer from an incomplete scan or kept after a failed removal; it is served for
	// rescansLeft more calls.
	provisional bool
	rescansLeft int

	beforeWritten func()
}

func (c *earliestCache) cached() (slot uint64, found, ok bool, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.valid && c.provisional {
		if c.rescansLeft == 0 {
			return 0, false, false, nil
		}
		c.rescansLeft--
	}
	return c.slot, c.found, c.valid, c.err
}

func (c *earliestCache) beginScan() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.scanning, c.scanMin, c.scanRemoved, c.scanIncomplete = true, math.MaxUint64, nil, false
}

func (c *earliestCache) markIncomplete() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.scanIncomplete = true
}

func (c *earliestCache) endScan(slot uint64, found bool, err error) (uint64, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.scanning = false
	incomplete := c.scanIncomplete || err != nil
	if c.scanMin != math.MaxUint64 && (!found || c.scanMin < slot) {
		slot, found, err = c.scanMin, true, nil
	}
	if err != nil {
		slot, found = 0, false
	}
	if !(found && slices.ContainsFunc(c.scanRemoved, func(r slotRange) bool { return r.lo <= slot && slot <= r.hi })) {
		c.slot, c.found, c.err, c.valid = slot, found, err, true
		c.provisional, c.rescansLeft = incomplete, earliestRescanCalls-1
	}
	return slot, found, err
}

// written lowers the cached answer to a column stored at slot.
func (c *earliestCache) written(slot uint64) {
	if c.beforeWritten != nil {
		c.beforeWritten()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.scanning {
		c.scanMin = min(c.scanMin, slot)
	}
	if c.valid && (!c.found || slot < c.slot) {
		c.slot, c.found, c.err = slot, true, nil
	}
}

// removed drops the cached answer unless it lies outside [lo, hi], the slots a removal may have touched.
func (c *earliestCache) removed(lo, hi uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.scanning {
		c.scanRemoved = append(c.scanRemoved, slotRange{lo, hi})
	}
	if c.valid && (!c.found || c.slot < lo || c.slot > hi) {
		return
	}
	c.valid = false
}

// removalFailed keeps the cached answer, but only for the rescan period, because a removal that failed may have
// left the column it names on disk or removed part of what it scanned. A running scan does not cache an answer in
// [lo, hi], the slots the removal may have touched.
func (c *earliestCache) removalFailed(lo, hi uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.scanning {
		c.scanRemoved = append(c.scanRemoved, slotRange{lo, hi})
		c.scanIncomplete = true
	}
	if c.valid && !c.provisional {
		c.provisional, c.rescansLeft = true, earliestRescanCalls-1
	}
}

// lowestColumnSlot returns the lowest slot of a column the bucket can serve. A root's loose files and its
// pack share one slot, so the scan of a root ends at its first readable column. A file that cannot be opened
// or read is skipped, which marks the scan incomplete, and its error is returned only when no other column is
// found; one that cannot be decoded holds nothing.
func (s *dataColumnStorageImpl) lowestColumnSlot(bucket string) (slot uint64, found bool, err error) {
	lowest := uint64(math.MaxUint64)
	var firstErr error
	bucketNum, _ := strconv.ParseUint(bucket, 10, 64)
	peek := func(r io.Reader) bool {
		slot, err := peekColumnSlot(r)
		if err != nil {
			if !isDecodeError(err) {
				s.earliest.markIncomplete()
				if firstErr == nil {
					firstErr = err
				}
			}
			return false
		}
		if slot/subdivisionSlot != bucketNum {
			return false
		}
		lowest = min(lowest, slot)
		return true
	}
	noteOpenErr := func(err error) {
		if errors.Is(err, os.ErrNotExist) {
			return
		}
		s.earliest.markIncomplete()
		if firstErr == nil {
			firstErr = err
		}
	}
	peeked := map[string]struct{}{}
	err = s.eachEntry(bucket, func(f os.FileInfo) {
		if !isStoredSidecar(f) {
			return
		}
		root, _, _ := strings.Cut(f.Name(), "_")
		if _, done := peeked[root]; done {
			return
		}
		fh, err := s.fs.Open(bucket + "/" + f.Name())
		if err != nil {
			noteOpenErr(err)
			return
		}
		defer fh.Close()
		if peek(fh) {
			peeked[root] = struct{}{}
		}
	})
	if err != nil {
		noteOpenErr(err)
	}
	packs := bucket + "/packs"
	err = s.eachEntry(packs, func(f os.FileInfo) {
		root, ok := packNameRoot(f.Name())
		if !ok {
			return
		}
		if _, done := peeked[root.String()]; done {
			// The pack may be corrupt and is not opened here, so the next lookup must check it.
			s.bitmaps.forget(root)
			return
		}
		pk, err := s.openPackFile(packs + "/" + f.Name())
		if errors.Is(err, errCorruptPack) {
			s.bitmaps.forget(root)
			return
		}
		if err != nil {
			noteOpenErr(err)
			return
		}
		if pk == nil {
			return
		}
		defer pk.Close()
		for idx, fr := range pk.frames {
			if fr.n == 0 {
				continue
			}
			// A loose file of the same column is read instead of its frame.
			shadowed, err := s.exists(bucketNum*subdivisionSlot, root, uint64(idx))
			if err != nil {
				noteOpenErr(err)
			}
			if shadowed || err != nil {
				continue
			}
			if peek(io.NewSectionReader(pk, int64(fr.off), int64(fr.n))) {
				break
			}
		}
	})
	if err != nil {
		noteOpenErr(err)
	}
	if lowest != math.MaxUint64 {
		return lowest, true, nil
	}
	return 0, false, firstErr
}

func isDecodeError(err error) bool {
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, snappy.ErrCorrupt) ||
		errors.Is(err, snappy.ErrUnsupported) || errors.Is(err, ssz_snappy.ErrVarintOverflow) ||
		errors.Is(err, errUnknownColumnLayout)
}

// eachEntry calls fn on every entry of dir; a missing dir has none.
func (s *dataColumnStorageImpl) eachEntry(dir string, fn func(os.FileInfo)) error {
	f, err := s.fs.Open(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer f.Close()
	for {
		files, err := f.Readdir(listBatch)
		for _, file := range files {
			fn(file)
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

// peekColumnSlot reads the slot of a stored sidecar from the first bytes of its ssz_snappy encoding. The
// layouts differ in where the slot sits, and the first offset, which equals the fixed part's size, tells them apart.
func peekColumnSlot(r io.Reader) (uint64, error) {
	if _, err := ssz_snappy.ReadUvarint(r); err != nil {
		return 0, err
	}
	sr := snappypool.Reader(r)
	defer snappypool.PutReader(sr)
	var head [28]byte
	if _, err := io.ReadFull(sr, head[:]); err != nil {
		return 0, err
	}
	switch binary.LittleEndian.Uint32(head[8:12]) {
	case gloasColumnSidecarFixedSize:
		return binary.LittleEndian.Uint64(head[16:24]), nil
	case fuluColumnSidecarFixedSize, legacyDataColumnSidecarFixedSize:
		return binary.LittleEndian.Uint64(head[20:28]), nil
	}
	return 0, errUnknownColumnLayout
}

func packNameRoot(name string) (common.Hash, bool) {
	hex, ok := strings.CutSuffix(name, packSuffix)
	var root common.Hash
	if !ok || root.UnmarshalText([]byte(hex)) != nil || root.String() != hex {
		return common.Hash{}, false
	}
	return root, true
}
