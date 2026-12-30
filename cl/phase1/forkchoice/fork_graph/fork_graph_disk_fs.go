// Copyright 2024 The Erigon Authors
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

package fork_graph

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/spf13/afero"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/snappypool"
)

// maxSSZObjectSize leaves room for beacon-state growth while rejecting corrupt lengths before allocation.
const maxSSZObjectSize = 1 << 30 // 1 GiB

func getBeaconStateFilename(blockRoot common.Hash) string {
	return fmt.Sprintf("%x.snappy_ssz", blockRoot)
}

func getBeaconStatePatchFilename(blockRoot common.Hash) string {
	return fmt.Sprintf("%x.patch.snappy", blockRoot)
}

// stateBase is the full state that new patches point to.
type stateBase struct {
	root    common.Hash
	epoch   uint64
	version clparams.StateVersion
	spans   stateSpans
}

// getEnvelopeFilename returns the filename for execution payload envelopes.
// [New in Gloas:EIP7732]
func getEnvelopeFilename(blockRoot common.Hash) string {
	return fmt.Sprintf("%x.envelope.snappy_ssz", blockRoot)
}

func getEnvelopeTempFilename(blockRoot common.Hash) string {
	return getEnvelopeFilename(blockRoot) + ".tmp"
}

func (f *forkGraphDisk) readBeaconStateFromDisk(blockRoot common.Hash) (*state.CachingBeaconState, error) {
	bs, prevRoot, err := f.decodeBeaconStateFile(blockRoot)
	if err != nil {
		return nil, err
	}
	// Take the head view only after releasing stateDumpLock: states are dumped while the head view is held.
	shared, err := bs.InitBeaconStateSharing(f.viewHeadState)
	if err != nil {
		return nil, fmt.Errorf("failed to init beacon state: %w, root: %x", err, blockRoot)
	}
	sharedValidatorChunksCounter.AddInt(shared)
	if prevRoot != nil {
		bs.SetPreviousStateRoot(*prevRoot)
	}
	return bs, nil
}

func (f *forkGraphDisk) viewHeadState(use func(head *state.CachingBeaconState)) {
	if f.syncedData == nil {
		return
	}
	_ = f.syncedData.ViewHeadState(func(head *state.CachingBeaconState) error {
		use(head)
		return nil
	})
}

func (f *forkGraphDisk) decodeBeaconStateFile(blockRoot common.Hash) (bs *state.CachingBeaconState, prevRoot *common.Hash, err error) {
	f.stateDumpLock.Lock()
	defer f.stateDumpLock.Unlock()

	file, err := f.fs.Open(getBeaconStateFilename(blockRoot))
	if errors.Is(err, os.ErrNotExist) {
		return f.decodePatchedState(blockRoot)
	}
	if err != nil {
		return nil, nil, err
	}
	defer file.Close()

	sr := snappypool.Reader(file)
	defer snappypool.PutReader(sr)
	version, length, err := readStateHeader(sr)
	if err != nil {
		return nil, nil, fmt.Errorf("%w, root: %x", err, blockRoot)
	}
	bs = state.New(f.beaconCfg)
	if err = bs.BeaconState.DecodeCanonicalSSZFrom(sr, int(length), int(version)); err != nil {
		return nil, nil, fmt.Errorf("failed to decode beacon state: %w, root: %x, len: %d", err, blockRoot, length)
	}
	if prevRoot, err = readStateRootTrailer(sr); err != nil {
		return nil, nil, fmt.Errorf("%w, root: %x", err, blockRoot)
	}
	return bs, prevRoot, nil
}

// decodePatchedState streams the base of blockRoot's patch through the patch into a state.
func (f *forkGraphDisk) decodePatchedState(blockRoot common.Hash) (*state.CachingBeaconState, *common.Hash, error) {
	patchFile, err := f.fs.Open(getBeaconStatePatchFilename(blockRoot))
	if err != nil {
		return nil, nil, err
	}
	defer patchFile.Close()
	patch := snappypool.Reader(patchFile)
	defer snappypool.PutReader(patch)
	version, length, err := readStateHeader(patch)
	if err != nil {
		return nil, nil, fmt.Errorf("%w, root: %x", err, blockRoot)
	}
	var baseRoot, stateRoot common.Hash
	for _, root := range []*common.Hash{&baseRoot, &stateRoot} {
		if _, err := io.ReadFull(patch, root[:]); err != nil {
			return nil, nil, fmt.Errorf("failed to read patch header: %w, root: %x", err, blockRoot)
		}
	}

	baseFile, err := f.fs.Open(getBeaconStateFilename(baseRoot))
	if err != nil {
		return nil, nil, err
	}
	defer baseFile.Close()
	base := snappypool.Reader(baseFile)
	defer snappypool.PutReader(base)
	baseVersion, _, err := readStateHeader(base)
	if err != nil {
		return nil, nil, fmt.Errorf("%w, base: %x", err, baseRoot)
	}
	if baseVersion != version {
		return nil, nil, fmt.Errorf("patch has version %d, its base has %d, root: %x", version, baseVersion, blockRoot)
	}

	patched := &patchReader{base: base, patch: patch}
	bs := state.New(f.beaconCfg)
	if err := bs.BeaconState.DecodeCanonicalSSZFrom(patched, int(length), int(version)); err != nil {
		return nil, nil, fmt.Errorf("failed to decode patched beacon state: %w, root: %x, base: %x", err, blockRoot, baseRoot)
	}
	if !atEOF(patched) {
		return nil, nil, fmt.Errorf("corrupt beacon state patch: bad end, root: %x, base: %x", blockRoot, baseRoot)
	}
	trailer, err := readStateRootTrailer(base)
	if err != nil {
		return nil, nil, fmt.Errorf("%w, base: %x", err, baseRoot)
	}
	if trailer == nil {
		return nil, nil, fmt.Errorf("corrupt base beacon state file: no previous state root, base: %x", baseRoot)
	}
	return bs, &stateRoot, nil
}

func readStateHeader(r io.Reader) (version byte, length uint64, err error) {
	var header [9]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return 0, 0, fmt.Errorf("failed to read state header: %w", err)
	}
	length = binary.BigEndian.Uint64(header[1:])
	if length > maxSSZObjectSize {
		return 0, 0, fmt.Errorf("corrupt beacon state file: length %d exceeds max %d", length, maxSSZObjectSize)
	}
	return header[0], length, nil
}

// readStateRootTrailer reads the previous state root that follows the SSZ data. It returns nil for a file without one.
func readStateRootTrailer(r io.Reader) (*common.Hash, error) {
	var root common.Hash
	switch _, err := io.ReadFull(r, root[:]); {
	case errors.Is(err, io.EOF):
		return nil, nil
	case err != nil:
		return nil, fmt.Errorf("failed to read previous state root: %w", err)
	}
	var extra [1]byte
	switch _, err := io.ReadFull(r, extra[:]); {
	case err == nil:
		return nil, errors.New("corrupt beacon state file: bytes after the previous state root")
	case !errors.Is(err, io.EOF):
		return nil, fmt.Errorf("failed to read past the previous state root: %w", err)
	}
	return &root, nil
}

// DumpBeaconStateOnDisk streams a beacon state to disk in ssz snappy format.
// A forced dump writes the full state. Another dump does nothing for a stored root, and writes a patch only when the
// current base is on disk, has the same fork version and is not of an older epoch.
func (f *forkGraphDisk) DumpBeaconStateOnDisk(blockRoot common.Hash, bs *state.CachingBeaconState, forced bool) error {
	f.stateDumpLock.Lock()
	defer f.stateDumpLock.Unlock()
	if forced {
		_, err := f.writeFullState(blockRoot, bs)
		return err
	}
	if f.HasBeaconStateOnDisk(blockRoot) {
		return nil
	}
	epoch := state.Epoch(bs)
	if base := f.stateBase; base != nil && epoch <= base.epoch && bs.Version() == base.version && f.HasBeaconStateOnDisk(base.root) {
		return f.writeStatePatch(blockRoot, bs)
	}
	published, err := f.writeFullState(blockRoot, bs)
	if !published {
		return err
	}
	base := &stateBase{root: blockRoot, epoch: epoch, version: bs.Version()}
	if err := bs.BeaconState.EncodeSSZTo(&base.spans); err != nil {
		return err
	}
	f.stateBase = base
	return nil
}

func (f *forkGraphDisk) writeFullState(blockRoot common.Hash, bs *state.CachingBeaconState) (bool, error) {
	return f.publishStateFile(getBeaconStateFilename(blockRoot), blockRoot, bs, func(w io.Writer) error {
		if err := bs.EncodeSSZTo(w); err != nil {
			log.Error("failed to write ssz state", "err", err)
			return err
		}
		stateRoot := f.stateRootToWrite(blockRoot, bs)
		if _, err := w.Write(stateRoot[:]); err != nil {
			log.Error("failed to write previousStateRoot", "err", err)
			return err
		}
		return nil
	})
}

func (f *forkGraphDisk) writeStatePatch(blockRoot common.Hash, bs *state.CachingBeaconState) error {
	base := f.stateBase
	published, err := f.publishStateFile(getBeaconStatePatchFilename(blockRoot), blockRoot, bs, func(w io.Writer) error {
		stateRoot := f.stateRootToWrite(blockRoot, bs)
		for _, root := range []common.Hash{base.root, stateRoot} {
			if _, err := w.Write(root[:]); err != nil {
				return err
			}
		}
		patch := &patchWriter{w: w, base: &base.spans}
		if err := bs.EncodeSSZTo(patch); err != nil {
			return err
		}
		return patch.close()
	})
	if published {
		if f.patchBases == nil {
			f.patchBases = make(map[common.Hash]common.Hash)
		}
		f.patchBases[blockRoot] = base.root
	}
	return err
}

// publishStateFile writes a snappy state file under a temporary name and renames it, so a failed write keeps the
// previous file. It returns false, without an error, when the root is pruned.
func (f *forkGraphDisk) publishStateFile(filename string, blockRoot common.Hash, bs *state.CachingBeaconState, write func(io.Writer) error) (published bool, err error) {
	if f.isPrunedRoot(blockRoot, bs) {
		return false, nil
	}
	tempFilename := filename + ".tmp"
	dumpedFile, err := f.fs.OpenFile(tempFilename, os.O_TRUNC|os.O_CREATE|os.O_RDWR, 0o755)
	if err != nil {
		return false, err
	}
	closed, renamed := false, false
	defer func() {
		if !closed {
			err = errors.Join(err, dumpedFile.Close())
		}
		if !renamed {
			_ = f.fs.Remove(tempFilename)
		}
	}()

	sw := snappypool.Writer(dumpedFile)
	defer snappypool.PutWriter(sw)
	if err := writeStateHeader(sw, bs); err != nil {
		return false, err
	}
	if err := write(sw); err != nil {
		return false, err
	}
	if err := sw.Flush(); err != nil {
		log.Error("failed to flush snappy writer", "err", err)
		return false, err
	}
	closed = true
	if err := dumpedFile.Close(); err != nil {
		return false, err
	}
	if err := f.fs.Rename(tempFilename, filename); err != nil {
		return false, err
	}
	renamed = true
	// Prune raises the boundary before it removes state files, so either that Prune or this check removes the file.
	if f.isPrunedRoot(blockRoot, bs) {
		if err := f.fs.Remove(filename); err != nil && !errors.Is(err, os.ErrNotExist) {
			log.Debug("failed to remove pruned beacon state file", "root", blockRoot, "err", err)
		}
		return false, nil
	}
	return true, nil
}

func (f *forkGraphDisk) isPrunedRoot(blockRoot common.Hash, bs *state.CachingBeaconState) bool {
	return blockRoot != f.anchorRoot && isBelowPrunedBoundary(bs.LatestBlockHeader().Slot, f.lowestAvailableBlock.Load())
}

func writeStateHeader(w io.Writer, bs *state.CachingBeaconState) error {
	var header [9]byte
	header[0] = byte(bs.Version())
	binary.BigEndian.PutUint64(header[1:], uint64(bs.EncodingSizeSSZ()))
	_, err := w.Write(header[:])
	return err
}

func (f *forkGraphDisk) stateRootToWrite(blockRoot common.Hash, bs *state.CachingBeaconState) common.Hash {
	// A skipped-slot state root differs from the latest block header's state root.
	if bs.Version() >= clparams.GloasVersion && bs.LatestBlockHeader().Slot < bs.Slot() {
		return bs.PeekPreviousStateRoot()
	}
	if hdr, ok := f.GetHeader(blockRoot); ok {
		return hdr.Root
	}
	// Fallback for anchor state or cases where header isn't stored yet
	return bs.PeekPreviousStateRoot()
}

// HasEnvelope reports cached envelope availability for a retained root.
// [New in Gloas:EIP7732]
func (f *forkGraphDisk) HasEnvelope(blockRoot common.Hash) bool {
	f.lifecycleMu.RLock()
	defer f.lifecycleMu.RUnlock()
	if !f.retainedBlock(blockRoot) || f.IsEnvelopeRejected(blockRoot) {
		return false
	}
	if _, invalid := f.invalidEnvelopes.Load(blockRoot); invalid {
		return false
	}
	_, ok := f.envelopeExists.Load(blockRoot)
	return ok
}

func (f *forkGraphDisk) RejectEnvelope(blockRoot common.Hash) bool {
	f.lifecycleMu.RLock()
	defer f.lifecycleMu.RUnlock()
	if !f.retainedBlock(blockRoot) {
		return false
	}
	f.envelopeMu.Lock()
	defer f.envelopeMu.Unlock()
	f.rejectedEnvelopes.Store(blockRoot, struct{}{})
	f.envelopeExists.Delete(blockRoot)
	f.ClearPayloadAccepted(blockRoot)
	f.MarkPayloadUnavailable(blockRoot)
	return true
}

func (f *forkGraphDisk) IsEnvelopeRejected(blockRoot common.Hash) bool {
	_, rejected := f.rejectedEnvelopes.Load(blockRoot)
	return rejected
}

// ReadEnvelopeFromDisk reads an execution payload envelope from disk.
// [New in Gloas:EIP7732]
func (f *forkGraphDisk) ReadEnvelopeFromDisk(blockRoot common.Hash) (envelope *cltypes.SignedExecutionPayloadEnvelope, err error) {
	f.lifecycleMu.RLock()
	defer f.lifecycleMu.RUnlock()
	if !f.retainedBlock(blockRoot) {
		return nil, ErrStateNotFound
	}
	f.envelopeMu.Lock()
	defer f.envelopeMu.Unlock()
	return f.readEnvelopeFromDiskLocked(blockRoot)
}

func (f *forkGraphDisk) readEnvelopeFromDiskLocked(blockRoot common.Hash) (envelope *cltypes.SignedExecutionPayloadEnvelope, err error) {
	var file afero.File
	var corrupt bool
	if f.IsEnvelopeRejected(blockRoot) {
		return nil, fmt.Errorf("execution payload envelope rejected for root %x", blockRoot)
	}
	if _, invalid := f.invalidEnvelopes.Load(blockRoot); invalid {
		return nil, fmt.Errorf("cannot read known invalid envelope for root %x", blockRoot)
	}

	filename := getEnvelopeFilename(blockRoot)
	file, err = f.fs.Open(filename)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			f.envelopeExists.Delete(blockRoot)
		}
		return
	}
	defer func() {
		if closeErr := file.Close(); closeErr != nil {
			log.Warn("failed to close envelope after read", "root", blockRoot, "err", closeErr)
		}
		if corrupt {
			f.invalidEnvelopes.Store(blockRoot, struct{}{})
			f.envelopeExists.Delete(blockRoot)
		}
	}()

	readTracker := &envelopeReadTracker{Reader: file}
	sr := snappypool.Reader(readTracker)
	defer snappypool.PutReader(sr)

	versionBytes := []byte{0}
	if _, err = io.ReadFull(sr, versionBytes); err != nil {
		corrupt = isCorruptEnvelopeReadError(err, readTracker.err)
		return nil, fmt.Errorf("failed to read envelope version: %w, root: %x", err, blockRoot)
	}
	version := clparams.StateVersion(versionBytes[0])
	if versionErr := cltypes.ValidateExecutionPayloadEnvelopeVersion(version); versionErr != nil {
		corrupt = true
		return nil, fmt.Errorf("corrupt envelope file: %w, root: %x", versionErr, blockRoot)
	}

	// Read the length
	lengthBytes := make([]byte, 8)
	_, err = io.ReadFull(sr, lengthBytes)
	if err != nil {
		corrupt = isCorruptEnvelopeReadError(err, readTracker.err)
		return nil, fmt.Errorf("failed to read length: %w, root: %x", err, blockRoot)
	}
	envelopeLength := binary.BigEndian.Uint64(lengthBytes)
	if envelopeLength > clparams.MaxChunkSize {
		corrupt = true
		return nil, fmt.Errorf("corrupt envelope file: length %d exceeds max %d, root: %x", envelopeLength, clparams.MaxChunkSize, blockRoot)
	}
	if envelopeLength > uint64(cap(f.envelopeSSZBuffer)) {
		f.envelopeSSZBuffer = make([]byte, envelopeLength)
	} else {
		f.envelopeSSZBuffer = f.envelopeSSZBuffer[:envelopeLength]
	}
	n, err := io.ReadFull(sr, f.envelopeSSZBuffer)
	if err != nil {
		corrupt = isCorruptEnvelopeReadError(err, readTracker.err)
		return nil, fmt.Errorf("failed to read snappy buffer: %w, root: %x", err, blockRoot)
	}
	var trailing [1]byte
	if _, readErr := io.ReadFull(sr, trailing[:]); readErr == nil {
		corrupt = true
		return nil, fmt.Errorf("corrupt envelope file: trailing data after declared payload, root: %x", blockRoot)
	} else if !errors.Is(readErr, io.EOF) {
		corrupt = isCorruptEnvelopeReadError(readErr, readTracker.err)
		return nil, fmt.Errorf("failed to verify envelope end: %w, root: %x", readErr, blockRoot)
	}
	envelope = &cltypes.SignedExecutionPayloadEnvelope{
		Message: cltypes.NewExecutionPayloadEnvelopeWithVersion(f.beaconCfg, version),
	}
	if err = envelope.DecodeSSZStrict(f.envelopeSSZBuffer, int(version)); err != nil {
		corrupt = true
		return nil, fmt.Errorf("failed to decode envelope: %w, root: %x, len: %d", err, blockRoot, n)
	}
	if err = envelope.ValidateForConfig(f.beaconCfg); err != nil {
		corrupt = true
		return nil, fmt.Errorf("invalid persisted envelope: %w, root: %x", err, blockRoot)
	}
	if err = envelope.ValidateForPersistence(f.beaconCfg); err != nil {
		corrupt = true
		return nil, fmt.Errorf("invalid persisted envelope: %w, root: %x", err, blockRoot)
	}
	if envelope.Message.BeaconBlockRoot != blockRoot {
		corrupt = true
		return nil, fmt.Errorf("corrupt envelope file: embedded root %x does not match filename root %x", envelope.Message.BeaconBlockRoot, blockRoot)
	}
	transactions := envelope.Message.Payload.Transactions.UnderlyngReference()
	ownedTransactions := make([][]byte, len(transactions))
	for i, transaction := range transactions {
		ownedTransactions[i] = bytes.Clone(transaction)
	}
	// TransactionsSSZ decode aliases its input, so detach it before reusing the shared buffer.
	envelope.Message.Payload.Transactions = solid.NewProgressiveTransactionsSSZFromTransactions(ownedTransactions)
	f.envelopeExists.Store(blockRoot, struct{}{})
	f.invalidEnvelopes.Delete(blockRoot)

	return
}

type envelopeReadTracker struct {
	io.Reader
	err error
}

func (r *envelopeReadTracker) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if err != nil && !errors.Is(err, io.EOF) {
		r.err = err
	}
	return n, err
}

func isCorruptEnvelopeReadError(err, sourceErr error) bool {
	return sourceErr == nil || !errors.Is(err, sourceErr)
}

// DumpEnvelopeOnDisk dumps an execution payload envelope to disk.
// [New in Gloas:EIP7732]
func (f *forkGraphDisk) DumpEnvelopeOnDisk(blockRoot common.Hash, envelope *cltypes.SignedExecutionPayloadEnvelope) (err error) {
	if validateErr := envelope.ValidateForConfig(f.beaconCfg); validateErr != nil {
		return fmt.Errorf("cannot persist invalid envelope: %w", validateErr)
	}
	if validateErr := envelope.ValidateForPersistence(f.beaconCfg); validateErr != nil {
		return fmt.Errorf("cannot persist invalid envelope: %w", validateErr)
	}
	if envelope.Message.BeaconBlockRoot != blockRoot {
		return fmt.Errorf("cannot persist envelope for root %x with embedded root %x", blockRoot, envelope.Message.BeaconBlockRoot)
	}
	envelopeSize := envelope.EncodingSizeSSZ()
	if envelopeSize < 0 || uint64(envelopeSize) > clparams.MaxChunkSize {
		return fmt.Errorf("cannot persist envelope: length %d exceeds max %d", envelopeSize, clparams.MaxChunkSize)
	}
	f.lifecycleMu.RLock()
	defer f.lifecycleMu.RUnlock()
	header, ok := f.GetHeader(blockRoot)
	if !ok || header == nil {
		return fmt.Errorf("cannot dump envelope for unknown block root %x", blockRoot)
	}
	if blockRoot != f.anchorRoot && isBelowPrunedBoundary(header.Slot, f.lowestAvailableBlock.Load()) {
		return fmt.Errorf("cannot dump envelope for pruned block root %x at slot %d", blockRoot, header.Slot)
	}
	f.envelopeMu.Lock()
	defer f.envelopeMu.Unlock()

	if f.IsEnvelopeRejected(blockRoot) {
		return fmt.Errorf("execution payload envelope rejected for root %x", blockRoot)
	}

	// Populate in-memory cache on successful write
	defer func() {
		if err == nil {
			f.envelopeExists.Store(blockRoot, struct{}{})
			f.envelopeMissing.Delete(blockRoot)
			f.invalidEnvelopes.Delete(blockRoot)
		}
	}()

	// Encode the envelope
	f.envelopeSSZBuffer, err = envelope.EncodeSSZ(f.envelopeSSZBuffer[:0])
	if err != nil {
		return
	}
	if uint64(len(f.envelopeSSZBuffer)) > clparams.MaxChunkSize {
		return fmt.Errorf("cannot persist envelope: length %d exceeds max %d", len(f.envelopeSSZBuffer), clparams.MaxChunkSize)
	}

	filename := getEnvelopeFilename(blockRoot)
	tempFilename := getEnvelopeTempFilename(blockRoot)
	dumpedFile, err := f.fs.OpenFile(tempFilename, os.O_TRUNC|os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	closed := false
	defer func() {
		if !closed {
			err = errors.Join(err, dumpedFile.Close())
		}
		if err != nil {
			f.envelopeExists.Delete(blockRoot)
			_ = f.fs.Remove(tempFilename)
		}
	}()

	sw := snappypool.Writer(dumpedFile)
	err = func() error {
		defer snappypool.PutWriter(sw)
		length := make([]byte, 8)
		binary.BigEndian.PutUint64(length, uint64(len(f.envelopeSSZBuffer)))
		if _, writeErr := sw.Write([]byte{byte(envelope.Message.Payload.Version())}); writeErr != nil {
			log.Error("failed to write envelope version", "err", writeErr)
			return writeErr
		}
		if _, writeErr := sw.Write(length); writeErr != nil {
			log.Error("failed to write length", "err", writeErr)
			return writeErr
		}
		if _, writeErr := sw.Write(f.envelopeSSZBuffer); writeErr != nil {
			log.Error("failed to write ssz buffer", "err", writeErr)
			return writeErr
		}
		if flushErr := sw.Flush(); flushErr != nil {
			log.Error("failed to flush snappy writer", "err", flushErr)
			return flushErr
		}
		return nil
	}()
	if err != nil {
		return err
	}

	if err = dumpedFile.Close(); err != nil {
		closed = true
		return
	}
	closed = true
	if err = f.fs.Rename(tempFilename, filename); err != nil {
		return
	}

	return
}
