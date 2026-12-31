package blob_storage

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/sentinel/communication/ssz_snappy"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/ssz"
	"github.com/spf13/afero"
)

// SSZ sizes of a pre-Gloas DataColumnSidecar. Each blob adds a 2048-byte cell, a 48-byte commitment and a 48-byte
// proof. The fixed part is 8 + 3*4 offsets + 208 (signed header) + 32 per inclusion proof hash: 356 with the 4-hash
// proof, 772 with the 17-hash one. Both are below 2144, so length % 2144 tells the two layouts apart.
const (
	dataColumnSidecarBlobSize        = 2144
	legacyDataColumnSidecarFixedSize = 772
)

var ErrColumnUnreadable = fmt.Errorf("%w: stored column cannot be read", os.ErrNotExist)

//go:generate mockgen -typed=true -destination=./mock_services/data_column_storage_mock.go -package=mock_services . DataColumnStorage
type DataColumnStorage interface {
	WriteColumnSidecars(ctx context.Context, blockRoot common.Hash, columnIndex int64, columnData *cltypes.DataColumnSidecar) error
	// WriteColumnSidecarsWithoutEvent is WriteColumnSidecars for callers that send the data_column_sidecar event themselves.
	WriteColumnSidecarsWithoutEvent(ctx context.Context, blockRoot common.Hash, columnIndex int64, columnData *cltypes.DataColumnSidecar) error
	WriteColumnSidecarsBatch(ctx context.Context, blockRoot common.Hash, sidecars []*cltypes.DataColumnSidecar) error
	RemoveColumnSidecars(ctx context.Context, slot uint64, blockRoot common.Hash, columnIndices ...int64) error
	ReadColumnSidecarByColumnIndex(ctx context.Context, slot uint64, blockRoot common.Hash, columnIndex int64) (*cltypes.DataColumnSidecar, error)
	ColumnSidecarExists(ctx context.Context, slot uint64, blockRoot common.Hash, columnIndex int64) (bool, error)
	WriteStream(w io.Writer, slot uint64, blockRoot common.Hash, idx uint64) error // Used for P2P networking
	GetSavedColumnIndex(ctx context.Context, slot uint64, blockRoot common.Hash) ([]uint64, error)
	PruneBelow(ctx context.Context, slot uint64) error
	// EarliestStoredSlot returns the slot of the earliest stored column; found is false when none is stored.
	EarliestStoredSlot(ctx context.Context) (slot uint64, found bool, err error)
}

type dataColumnStorageImpl struct {
	bucketStore
	roots              keyedLocks[common.Hash]
	beaconChainConfig  *clparams.BeaconChainConfig
	emitters           *beaconevents.EventEmitter
	bitmaps            *columnBitmaps
	warnedCorruptPacks sync.Map
	packRevision       atomic.Uint64
	earliest           earliestCache
}

func NewDataColumnStore(fs afero.Fs, beaconChainConfig *clparams.BeaconChainConfig, emitters *beaconevents.EventEmitter) DataColumnStorage {
	return OpenDataColumnStore(fs, beaconChainConfig, emitters)
}

func OpenDataColumnStore(fs afero.Fs, beaconChainConfig *clparams.BeaconChainConfig, emitters *beaconevents.EventEmitter) *dataColumnStorageImpl {
	impl := &dataColumnStorageImpl{
		beaconChainConfig: beaconChainConfig,
		emitters:          emitters,
		bitmaps:           newColumnBitmaps(maxColumnBitmaps),
	}
	impl.bucketStore.init(fs)
	return impl
}

func (s *dataColumnStorageImpl) columnKey(slot uint64, root common.Hash) columnKey {
	return columnKey{root: root, bucket: slot / subdivisionSlot, width: s.beaconChainConfig.NumberOfColumns}
}

func sidecarSlot(sidecar *cltypes.DataColumnSidecar) uint64 {
	if sidecar.Version() < clparams.GloasVersion && sidecar.SignedBlockHeader != nil {
		return sidecar.SignedBlockHeader.Header.Slot
	}
	return sidecar.Slot
}

func (s *dataColumnStorageImpl) WriteColumnSidecars(ctx context.Context, blockRoot common.Hash, columnIndex int64, columnData *cltypes.DataColumnSidecar) error {
	return s.writeColumn(blockRoot, columnIndex, columnData, true)
}

func (s *dataColumnStorageImpl) WriteColumnSidecarsWithoutEvent(ctx context.Context, blockRoot common.Hash, columnIndex int64, columnData *cltypes.DataColumnSidecar) error {
	return s.writeColumn(blockRoot, columnIndex, columnData, false)
}

func (s *dataColumnStorageImpl) writeColumn(blockRoot common.Hash, columnIndex int64, columnData *cltypes.DataColumnSidecar, sendEvent bool) error {
	slot := sidecarSlot(columnData)
	columnData.BlockRoot = blockRoot
	columnData.Slot = slot
	return s.writeColumns(blockRoot, slot, []batchEntry{{idx: uint64(columnIndex), v: columnData}}, []*cltypes.DataColumnSidecar{columnData}, sendEvent)
}

// WriteColumnSidecarsBatch stores the sidecars of one block: it validates them all first, skips
// columns already on disk, and renames the new ones into place only after all of them are fsynced.
func (s *dataColumnStorageImpl) WriteColumnSidecarsBatch(ctx context.Context, blockRoot common.Hash, sidecars []*cltypes.DataColumnSidecar) error {
	if len(sidecars) == 0 {
		return nil
	}
	if slices.Contains(sidecars, nil) {
		return errors.New("nil column sidecar")
	}
	slot := sidecarSlot(sidecars[0])
	entries := make([]batchEntry, len(sidecars))
	seen := make(map[uint64]struct{}, len(sidecars))
	for i, sidecar := range sidecars {
		if got := sidecarSlot(sidecar); got != slot {
			return fmt.Errorf("column sidecars span slots %d and %d", slot, got)
		}
		if sidecar.Index >= s.beaconChainConfig.NumberOfColumns {
			return fmt.Errorf("column index %d out of range", sidecar.Index)
		}
		if _, dup := seen[sidecar.Index]; dup {
			return fmt.Errorf("duplicate column index %d", sidecar.Index)
		}
		seen[sidecar.Index] = struct{}{}
		entries[i] = batchEntry{idx: sidecar.Index, v: sidecar}
	}
	for _, sidecar := range sidecars {
		sidecar.BlockRoot = blockRoot
		sidecar.Slot = slot
	}
	return s.writeColumns(blockRoot, slot, entries, sidecars, true)
}

func (s *dataColumnStorageImpl) writeColumns(blockRoot common.Hash, slot uint64, entries []batchEntry, sidecars []*cltypes.DataColumnSidecar, sendEvent bool) error {
	created, err := func() ([]int, error) {
		defer s.roots.lock(blockRoot).unlock()
		if !s.startWrite(slot) {
			return nil, nil
		}
		defer s.finishWrite()
		if s.closed {
			return nil, io.ErrClosedPipe
		}
		existing, created, err := s.writeMissingAdmitted(slot, blockRoot, entries)
		key := s.columnKey(slot, blockRoot)
		for _, i := range slices.Concat(existing, created) {
			s.bitmaps.set(key, entries[i].idx)
		}
		if len(created) > 0 {
			s.earliest.written(slot)
		}
		return created, err
	}()
	if len(created) > 0 {
		s.emitters.NotifyDataColumnStored(blockRoot)
		for _, i := range created {
			if sendEvent {
				s.emitters.Operation().SendDataColumnSidecar(beaconevents.NewDataColumnSidecarData(sidecars[i]))
			}
			log.Trace("wrote data column sidecar", "slot", slot, "block_root", blockRoot.String(), "column_index", entries[i].idx)
		}
	}
	return err
}

type batchEntry struct {
	idx uint64
	v   ssz.Marshaler
}

// writeMissingAdmitted stores the entries that are not stored yet, skipping the rest: all in one new pack file
// when the root has no pack and the batch qualifies, else as loose files renamed into place only after all are
// fsynced. existing and created hold positions into entries, also when err is set; entries left out of both
// were not stored. The caller holds startWrite and the root lock.
func (s *dataColumnStorageImpl) writeMissingAdmitted(slot uint64, root common.Hash, entries []batchEntry) (existing, created []int, err error) {
	defer s.bucketLocks.rlock(slot / subdivisionSlot).runlock()
	pk, packErr := s.openPack(slot, root)
	if packErr != nil {
		pk = &pack{}
	}
	defer pk.Close()
	var missing []int
	for i, e := range entries {
		if _, ok := pk.frame(e.idx); ok {
			existing = append(existing, i)
			continue
		}
		_, file := s.path(slot, root, e.idx)
		if _, err := s.fs.Stat(file); err == nil {
			existing = append(existing, i)
		} else if errors.Is(err, os.ErrNotExist) {
			missing = append(missing, i)
		} else {
			return existing, nil, err
		}
	}
	if len(missing) == 0 {
		return existing, nil, nil
	}
	if pk == nil && s.packable(entries, missing) {
		if err := s.writePack(slot, root, entries, missing); err != nil {
			return existing, nil, err
		}
		return existing, missing, nil
	}
	dir, _ := s.path(slot, root, 0)
	if err := s.fs.MkdirAll(dir, 0o755); err != nil {
		return existing, nil, err
	}
	targets := make([]string, len(missing))
	temps := make([]string, len(missing))
	for j, i := range missing {
		_, targets[j] = s.path(slot, root, entries[i].idx)
		temps[j] = targets[j] + tmpSuffix
	}
	if err := s.encodeAll(temps, entries, missing); err != nil {
		for _, tmp := range temps {
			s.removeTemp(tmp)
		}
		return existing, nil, err
	}
	for j, i := range missing {
		if err := s.fs.Rename(temps[j], targets[j]); err != nil {
			for _, tmp := range temps[j:] {
				s.removeTemp(tmp)
			}
			return existing, created, err
		}
		created = append(created, i)
	}
	return existing, created, nil
}

func (s *dataColumnStorageImpl) writePack(slot uint64, root common.Hash, entries []batchEntry, missing []int) error {
	dir, file := s.packPath(slot, root)
	if err := s.fs.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp := file + tmpSuffix
	order := slices.Clone(missing)
	slices.SortFunc(order, func(a, b int) int { return cmp.Compare(entries[a].idx, entries[b].idx) })
	err := s.writePackTemp(tmp, func(fh afero.File) ([]uint32, error) {
		lengths := make([]uint32, s.beaconChainConfig.NumberOfColumns)
		for _, i := range order {
			before, err := fh.Seek(0, io.SeekCurrent)
			if err != nil {
				return nil, err
			}
			if err := ssz_snappy.EncodeAndWrite(fh, entries[i].v); err != nil {
				return nil, err
			}
			after, err := fh.Seek(0, io.SeekCurrent)
			if err != nil {
				return nil, err
			}
			lengths[entries[i].idx] = uint32(after - before)
		}
		return lengths, nil
	})
	if err != nil {
		return err
	}
	if err := s.fs.Rename(tmp, file); err != nil {
		s.removeTemp(tmp)
		return err
	}
	return nil
}

func (s *dataColumnStorageImpl) ReadColumnSidecarByColumnIndex(ctx context.Context, slot uint64, blockRoot common.Hash, columnIndex int64) (*cltypes.DataColumnSidecar, error) {
	column := uint64(columnIndex)
	r, closer, err := s.openColumn(slot, blockRoot, column)
	if errors.Is(err, os.ErrNotExist) {
		return nil, os.ErrNotExist
	}
	if err != nil {
		return nil, err
	}
	defer closer.Close()
	data := &cltypes.DataColumnSidecar{}
	version := s.beaconChainConfig.GetCurrentStateVersion(slot / s.beaconChainConfig.SlotsPerEpoch)
	err = ssz_snappy.DecodeAndReadNoForkDigest(r, data, version)
	if err == nil && data.Index != column {
		err = fmt.Errorf("%w: stored sidecar holds column %d", ssz_snappy.ErrDecode, data.Index)
	}
	if err != nil {
		if errors.Is(err, ssz_snappy.ErrDecode) {
			log.Warn("[blob_storage] discarding undecodable column sidecar", "slot", slot, "block_root", blockRoot.String(), "column", column, "err", err)
			return nil, os.ErrNotExist
		}
		return nil, fmt.Errorf("%w: %w", ErrColumnUnreadable, err)
	}
	data.BlockRoot = blockRoot
	data.Slot = slot
	return data, nil
}

type ColumnResponse struct {
	store    DataColumnStorage
	slot     uint64
	root     common.Hash
	revision uint64
	pk       *pack
}

func NewColumnResponse(store DataColumnStorage) *ColumnResponse {
	return &ColumnResponse{store: store}
}

func (r *ColumnResponse) Close() {
	r.pk.Close()
	r.pk = nil
}

func (r *ColumnResponse) openPack(s *dataColumnStorageImpl, slot uint64, root common.Hash) (*pack, error) {
	revision := s.packRevision.Load()
	if r.pk != nil && r.root == root && r.slot == slot && r.revision == revision &&
		slot/subdivisionSlot >= s.pruneFloor.Load()/subdivisionSlot {
		return r.pk, nil
	}
	r.Close()
	pk, err := s.openPack(slot, root)
	if pk != nil && pk.File != nil {
		r.pk, r.slot, r.root, r.revision = pk, slot, root, revision
	}
	return pk, err
}

func (s *dataColumnStorageImpl) openColumn(slot uint64, root common.Hash, idx uint64) (io.ReadSeeker, io.Closer, error) {
	var response ColumnResponse
	return response.openColumn(s, slot, root, idx)
}

// A loose file takes precedence over the pack.
func (r *ColumnResponse) openColumn(s *dataColumnStorageImpl, slot uint64, root common.Hash, idx uint64) (io.ReadSeeker, io.Closer, error) {
	_, file := s.path(slot, root, idx)
	fh, err := s.fs.Open(file)
	if err == nil {
		return fh, fh, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return nil, nil, err
	}
	pk, packErr := r.openPack(s, slot, root)
	if packErr != nil {
		return nil, nil, packErr
	}
	frame, ok := pk.frame(idx)
	if !ok {
		r.Close()
		return nil, nil, err
	}
	return io.NewSectionReader(pk, int64(frame.off), int64(frame.n)), pk, nil
}

func (s *dataColumnStorageImpl) ColumnSidecarExists(ctx context.Context, slot uint64, blockRoot common.Hash, columnIndex int64) (bool, error) {
	response := NewColumnResponse(s)
	defer response.Close()
	return response.Exists(ctx, slot, blockRoot, uint64(columnIndex))
}

func (r *ColumnResponse) Exists(ctx context.Context, slot uint64, blockRoot common.Hash, column uint64) (bool, error) {
	s, ok := r.store.(*dataColumnStorageImpl)
	if !ok {
		return r.store.ColumnSidecarExists(ctx, slot, blockRoot, int64(column))
	}
	// Called per column from gossip and peer-DAS, so it must not queue behind a prune waiting
	// on pruneMutex. A prune that raises the floor after this load removes the bucket after
	// the answer, as it would after a stat.
	if slot >= s.pruneFloor.Load() {
		if stored, known := s.bitmaps.has(s.columnKey(slot, blockRoot), column); known {
			return stored, nil
		}
	}
	if stored, err := s.exists(slot, blockRoot, column); stored || err != nil {
		return stored, err
	}
	pk, err := r.openPack(s, slot, blockRoot)
	if err != nil {
		return false, err
	}
	_, exists := pk.frame(column)
	return exists, nil
}

func (s *dataColumnStorageImpl) RemoveColumnSidecars(ctx context.Context, slot uint64, blockRoot common.Hash, columnIndices ...int64) error {
	if len(columnIndices) == 0 {
		return nil
	}
	defer s.roots.lock(blockRoot).unlock()
	s.pruneMutex.RLock()
	defer s.pruneMutex.RUnlock()
	if s.closed {
		return io.ErrClosedPipe
	}
	deleted := false
	defer func() {
		if deleted {
			// Any slot of the bucket names the same files, so the stored slot may differ from slot.
			start := slot / subdivisionSlot * subdivisionSlot
			s.earliest.removed(start, start+subdivisionSlot-1)
		}
	}()
	key := s.columnKey(slot, blockRoot)
	drop := make([]bool, key.width)
	for _, index := range columnIndices {
		if uint64(index) < key.width {
			drop[index] = true
		}
	}
	var firstErr error
	defer func() {
		if firstErr != nil {
			// A file that failed to go may still be there; let the files answer for this
			// root again.
			s.bitmaps.forget(blockRoot)
		}
	}()
	for _, index := range columnIndices {
		removed, err := s.removeFile(slot, blockRoot, uint64(index))
		deleted = deleted || removed
		if err != nil && firstErr == nil {
			firstErr = fmt.Errorf("failed to remove column sidecar: %w", err)
		}
	}
	if firstErr != nil {
		s.bitmaps.forget(blockRoot)
	}
	dropped, err := s.dropFromPack(slot, blockRoot, drop)
	if dropped {
		s.packRevision.Add(1)
	}
	deleted = deleted || dropped
	if err != nil && firstErr == nil {
		firstErr = fmt.Errorf("failed to remove column sidecars from the pack: %w", err)
	}
	if firstErr != nil {
		return firstErr
	}
	// The bits go after the loose file and the pack entry are gone, so ColumnSidecarExists,
	// which takes no root lock, never reports missing a column that a failed remove leaves in
	// place.
	for _, index := range columnIndices {
		s.bitmaps.clear(key, uint64(index))
		log.Trace("removed data column sidecar", "slot", slot, "block_root", blockRoot.String(), "column_index", index)
	}
	return nil
}

// WriteStream re-encodes a pre-Gloas sidecar stored with the 17-hash inclusion proof, so peers get the canonical layout,
// and copies every other file as stored.
func (s *dataColumnStorageImpl) WriteStream(w io.Writer, slot uint64, blockRoot common.Hash, idx uint64) error {
	response := NewColumnResponse(s)
	defer response.Close()
	return response.WriteStream(w, slot, blockRoot, idx)
}

func (r *ColumnResponse) WriteStream(w io.Writer, slot uint64, blockRoot common.Hash, idx uint64) error {
	s, ok := r.store.(*dataColumnStorageImpl)
	if !ok {
		return r.store.WriteStream(w, slot, blockRoot, idx)
	}
	fh, closer, err := r.openColumn(s, slot, blockRoot, idx)
	if err != nil {
		return err
	}
	if closer != r.pk {
		defer closer.Close()
	}
	version := s.beaconChainConfig.GetCurrentStateVersion(slot / s.beaconChainConfig.SlotsPerEpoch)
	if version < clparams.GloasVersion {
		length, err := ssz_snappy.ReadUvarint(fh)
		if err != nil {
			return err
		}
		if _, err := fh.Seek(0, io.SeekStart); err != nil {
			return err
		}
		if length%dataColumnSidecarBlobSize == legacyDataColumnSidecarFixedSize {
			sidecar := &cltypes.DataColumnSidecar{}
			if err := ssz_snappy.DecodeAndReadNoForkDigest(fh, sidecar, version); err != nil {
				return err
			}
			return ssz_snappy.EncodeAndWrite(w, sidecar)
		}
	}
	_, err = io.Copy(w, fh)
	return err
}

// GetSavedColumnIndex returns the list of saved column indices for the given slot and block root.
func (s *dataColumnStorageImpl) GetSavedColumnIndex(ctx context.Context, slot uint64, blockRoot common.Hash) ([]uint64, error) {
	defer s.roots.rlock(blockRoot).runlock()
	key := s.columnKey(slot, blockRoot)
	if !s.startWrite(slot) {
		return s.scanSavedColumns(slot, key)
	}
	defer s.finishWrite()
	if saved, ok := s.bitmaps.columns(key); ok {
		return saved, nil
	}
	saved, err := s.scanSavedColumns(slot, key)
	if err != nil {
		return nil, err
	}
	s.bitmaps.seed(key, saved)
	return saved, nil
}

func (s *dataColumnStorageImpl) scanSavedColumns(slot uint64, key columnKey) ([]uint64, error) {
	blockRoot := key.root
	pk, err := s.openPack(slot, blockRoot)
	if err != nil {
		return nil, err
	}
	defer pk.Close()
	var savedColumns []uint64
	for i := uint64(0); i < key.width; i++ {
		if _, ok := pk.frame(i); !ok {
			exists, err := s.exists(slot, blockRoot, i)
			if err != nil {
				return nil, err
			}
			if !exists {
				continue
			}
		}
		savedColumns = append(savedColumns, i)
	}
	return savedColumns, nil
}

func (s *dataColumnStorageImpl) PruneBelow(ctx context.Context, slot uint64) error {
	log.Debug("pruning data column sidecars", "cutoff_slot", slot)
	err := s.pruneBetween(ctx, 0, slot)
	floor := s.pruneFloor.Load() / subdivisionSlot
	if err != nil {
		s.earliest.removalFailed()
	} else if floor > 0 {
		s.earliest.removed(0, floor*subdivisionSlot-1)
	}
	s.bitmaps.dropBelow(floor)
	s.warnedCorruptPacks.Range(func(root, bucket any) bool {
		if bucket.(uint64) < floor {
			s.warnedCorruptPacks.Delete(root)
		}
		return true
	})
	return err
}
