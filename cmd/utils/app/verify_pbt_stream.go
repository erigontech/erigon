// Copyright 2026 The Erigon Authors
// This file is part of Erigon.
//
// Erigon is free software: you can redistribute it and/or modify
// it under the terms of the GNU Lesser General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.

package app

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/etl"
	dbstate "github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/execution/commitment/eip8297"
	"github.com/erigontech/erigon/execution/commitment/eip8297/artifact"
	"github.com/erigontech/erigon/execution/commitment/trie"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types/accounts"
)

var errPBTVerifyScratchIO = errors.New("verify-pbt: scratch I/O")

type pbtVerifyProgress struct {
	logger log.Logger
	msg    string
	phase  string
	count  uint64
	next   time.Time
}

func (p *pbtVerifyProgress) add(key []byte) {
	p.count++
	now := time.Now()
	if now.Before(p.next) {
		return
	}
	p.next = now.Add(30 * time.Second)
	p.logger.Info(p.msg, "phase", p.phase, "records", p.count, "key_prefix", hex.EncodeToString(key[:min(len(key), 8)]))
}

type pbtVerifyKVReader struct {
	r    *bufio.Reader
	path string
}

func (r *pbtVerifyKVReader) next() ([]byte, []byte, bool, error) {
	var lengths [8]byte
	if _, err := io.ReadFull(r.r, lengths[:]); err != nil {
		if err == io.EOF {
			return nil, nil, false, nil
		}
		return nil, nil, false, fmt.Errorf("%w: %s: %w", errPBTVerifyScratchIO, r.path, err)
	}
	key := make([]byte, binary.BigEndian.Uint32(lengths[:4]))
	value := make([]byte, binary.BigEndian.Uint32(lengths[4:]))
	if _, err := io.ReadFull(r.r, key); err != nil {
		return nil, nil, false, fmt.Errorf("%w: %s: %w", errPBTVerifyScratchIO, r.path, err)
	}
	if _, err := io.ReadFull(r.r, value); err != nil {
		return nil, nil, false, fmt.Errorf("%w: %s: %w", errPBTVerifyScratchIO, r.path, err)
	}
	return key, value, true, nil
}

func pbtVerifyWriteKV(w *bufio.Writer, key, value []byte) error {
	var lengths [8]byte
	binary.BigEndian.PutUint32(lengths[:4], uint32(len(key)))
	binary.BigEndian.PutUint32(lengths[4:], uint32(len(value)))
	if _, err := w.Write(lengths[:]); err != nil {
		return err
	}
	if _, err := w.Write(key); err != nil {
		return err
	}
	_, err := w.Write(value)
	return err
}

func pbtVerifyOpenKV(path string) (*os.File, *pbtVerifyKVReader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, nil, err
	}
	return f, &pbtVerifyKVReader{r: bufio.NewReaderSize(f, 1<<20), path: path}, nil
}

func pbtVerifyNewCollector(name, scratch string) *etl.Collector {
	return etl.NewCollector(name, scratch, etl.NewSortableBuffer(etl.BufferOptimalSize), log.Root()).SortAndFlushInBackground(true)
}

func pbtVerifyFlushCollector(collector *etl.Collector, path, phase string) error {
	f, err := os.Create(path)
	if err != nil {
		collector.Close()
		return err
	}
	w := bufio.NewWriterSize(f, 1<<20)
	progress := pbtVerifyProgress{logger: log.Root(), msg: "PBT verify progress", phase: phase, next: time.Now().Add(30 * time.Second)}
	err = collector.Load(nil, "", func(key, value []byte, _ etl.CurrentTableReader, _ etl.LoadNextFunc) error {
		progress.add(key)
		return pbtVerifyWriteKV(w, key, value)
	}, etl.TransformArgs{})
	collector.Close()
	if err == nil {
		err = w.Flush()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	return err
}

func verifyPBTStreamingState(snapshot io.ReaderAt, snapshotSize int64, preimages io.ReaderAt, preimageSize int64, scratch string, maxCodeSize uint64) (_ common.Hash, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("malformed input: %v", recovered)
		}
	}()
	addresses := pbtVerifyNewCollector("pbt-verify-addresses", scratch)
	defer addresses.Close()
	if err := pbtVerifyCollectAddresses(preimages, preimageSize, addresses); err != nil {
		return common.Hash{}, fmt.Errorf("preimage records: %w", err)
	}
	addressPath := filepath.Join(scratch, "addresses.sorted")
	if err := pbtVerifyFlushCollector(addresses, addressPath, "verify addresses"); err != nil {
		return common.Hash{}, err
	}
	addressFile, addressReader, err := pbtVerifyOpenKV(addressPath)
	if err != nil {
		return common.Hash{}, err
	}
	defer addressFile.Close()
	accountFacts := pbtVerifyNewCollector("pbt-verify-mpt-accounts", scratch)
	defer accountFacts.Close()
	accountsPath := filepath.Join(scratch, "mpt-accounts.sorted")
	codeRequirements := pbtVerifyNewCollector("pbt-verify-code-requirements", scratch)
	defer codeRequirements.Close()
	leavesPath := filepath.Join(scratch, "leaves.sorted")
	codePath := filepath.Join(scratch, "code-actual.sorted")
	err = pbtVerifySplitLeaves(snapshot, snapshotSize, leavesPath, codePath, func(header artifact.Header) error {
		if header.Kind == 1 {
			size := dbstate.PBinIntegerUint64(header.CodeSize)
			if size > maxCodeSize {
				return fmt.Errorf("%w: code size %d exceeds --max-code-size=%d", errVerifyPBTConfig, size, maxCodeSize)
			}
			var codeSize [8]byte
			binary.BigEndian.PutUint64(codeSize[:], size)
			if err := codeRequirements.Collect(header.CodeHash[:], codeSize[:]); err != nil {
				return err
			}
		}
		key, address, ok, err := addressReader.next()
		if err != nil {
			return err
		}
		if !ok || !bytes.Equal(key, header.AddressHash[:]) || len(address) != length.Addr {
			return fmt.Errorf("missing address preimage for %x", header.AddressHash)
		}
		account, err := pbtVerifyAccount(header, accountsPath)
		if err != nil {
			return err
		}
		return accountFacts.Collect(crypto.Keccak256(address), accounts.SerialiseV3(&account))
	})
	if err != nil {
		return common.Hash{}, fmt.Errorf("snapshot records: %w", err)
	}
	if _, _, more, err := addressReader.next(); err != nil {
		return common.Hash{}, err
	} else if more {
		return common.Hash{}, fmt.Errorf("surplus address row")
	}
	if err := pbtVerifyFlushCollector(accountFacts, accountsPath, "verify MPT accounts"); err != nil {
		return common.Hash{}, err
	}
	requirementsPath := filepath.Join(scratch, "code-requirements.sorted")
	if err := pbtVerifyFlushCollector(codeRequirements, requirementsPath, "verify code requirements"); err != nil {
		return common.Hash{}, err
	}
	codeExpectedPath := filepath.Join(scratch, "code-expected.sorted")
	if err := pbtVerifyGenerateCodeExpected(requirementsPath, codeExpectedPath, scratch); err != nil {
		return common.Hash{}, err
	}
	if err := pbtVerifyCode(codePath, codeExpectedPath, scratch); err != nil {
		return common.Hash{}, err
	}
	return pbtVerifyMPT(snapshot, snapshotSize, preimages, preimageSize, leavesPath, accountsPath, scratch)
}

func pbtVerifySplitLeaves(snapshot io.ReaderAt, size int64, leavesPath, codePath string, onHeader func(artifact.Header) error) error {
	storage, err := os.Create(leavesPath)
	if err != nil {
		return err
	}
	code, err := os.Create(codePath)
	if err != nil {
		return errors.Join(err, storage.Close())
	}
	slots := bufio.NewWriterSize(storage, 1<<20)
	chunks := bufio.NewWriterSize(code, 1<<20)
	progress := pbtVerifyProgress{logger: log.Root(), msg: "PBT verify progress", phase: "snapshot leaves", next: time.Now()}
	_, err = dbstate.WalkPBinArtifact(snapshot, size, pbtVerifyHash, onHeader, func(leaf dbstate.PBinLeaf) error {
		progress.add(leaf.Key)
		switch leaf.Key[0] {
		case eip8297.CodeZone:
			return pbtVerifyWriteKV(chunks, leaf.Key, leaf.Value)
		case eip8297.AccountZone:
			if leaf.Key[len(leaf.Key)-1] < eip8297.HeaderStorageOffset {
				return nil
			}
		}
		return pbtVerifyWriteKV(slots, leaf.Key, leaf.Value)
	})
	if err == nil {
		err = errors.Join(slots.Flush(), chunks.Flush())
	}
	return errors.Join(err, storage.Close(), code.Close())
}

func pbtVerifyCollectAddresses(src io.ReaderAt, size int64, collector *etl.Collector) error {
	return artifact.ReadPreimagesStream(src, size, func(address common.Address, slots func(func([32]byte) error) error) error {
		address32 := eip8297.RightAlign32(address[:])
		stem := pbtVerifyHash(address32[:])
		if err := collector.Collect(stem[:], address[:]); err != nil {
			return err
		}
		return slots(func([32]byte) error { return nil })
	})
}

func pbtVerifyGenerateCodeExpected(requirementPath, expectedPath, scratch string) error {
	requirementsFile, requirementsReader, err := pbtVerifyOpenKV(requirementPath)
	if err != nil {
		return err
	}
	defer requirementsFile.Close()
	expected := pbtVerifyNewCollector("pbt-verify-code-expected", scratch)
	defer expected.Close()
	var lastHash []byte
	var lastSize uint64
	for {
		codeHash, value, ok, err := requirementsReader.next()
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		if len(codeHash) != length.Hash || len(value) != 8 {
			return fmt.Errorf("invalid code requirement")
		}
		codeSize := binary.BigEndian.Uint64(value)
		if bytes.Equal(lastHash, codeHash) {
			if codeSize != lastSize {
				return fmt.Errorf("code size disagreement for %x", codeHash)
			}
			continue
		}
		lastHash = bytes.Clone(codeHash)
		lastSize = codeSize
		if codeSize == 0 {
			return fmt.Errorf("code size is zero for %x", codeHash)
		}
		chunks := (codeSize + eip8297.ChunkDataLen - 1) / eip8297.ChunkDataLen
		currentCodeHash := common.BytesToHash(codeHash)
		for index := range chunks {
			key := (&eip8297.DigestCache{Sum: pbtVerifyHash}).CodeChunkKey(currentCodeHash, int(index))
			metadata := make([]byte, 48)
			copy(metadata, codeHash)
			binary.BigEndian.PutUint64(metadata[32:], codeSize)
			binary.BigEndian.PutUint64(metadata[40:], index)
			if err := expected.Collect(key, metadata); err != nil {
				return err
			}
		}
	}
	return pbtVerifyFlushCollector(expected, expectedPath, "verify code expected")
}

func pbtVerifyCode(actualPath, requirementPath, scratch string) error {
	requirementFile, requirementReader, err := pbtVerifyOpenKV(requirementPath)
	if err != nil {
		return err
	}
	defer requirementFile.Close()
	actualFile, actualReader, err := pbtVerifyOpenKV(actualPath)
	if err != nil {
		return err
	}
	defer actualFile.Close()
	codeRows := pbtVerifyNewCollector("pbt-verify-code-rows", scratch)
	defer codeRows.Close()
	codeProgress := pbtVerifyProgress{logger: log.Root(), msg: "PBT verify progress", phase: "code check", next: time.Now()}
	wantKey, wantValue, wantOK, err := requirementReader.next()
	if err != nil {
		return err
	}
	gotKey, gotValue, gotOK, err := actualReader.next()
	if err != nil {
		return err
	}
	for wantOK || gotOK {
		if !wantOK {
			return fmt.Errorf("surplus code group leaf %x", gotKey)
		}
		codeProgress.add(wantKey)
		if !gotOK || bytes.Compare(wantKey, gotKey) < 0 {
			if err := pbtVerifyCollectCodeRow(codeRows, wantKey, wantValue, nil); err != nil {
				return err
			}
			wantKey, wantValue, wantOK, err = requirementReader.next()
			if err != nil {
				return err
			}
			continue
		}
		if bytes.Compare(wantKey, gotKey) > 0 {
			return fmt.Errorf("surplus code group leaf %x before expected %x", gotKey, wantKey)
		}
		if err := pbtVerifyCollectCodeRow(codeRows, wantKey, wantValue, gotValue); err != nil {
			return err
		}
		wantKey, wantValue, wantOK, err = requirementReader.next()
		if err != nil {
			return err
		}
		gotKey, gotValue, gotOK, err = actualReader.next()
		if err != nil {
			return err
		}
	}
	if err := pbtVerifyFlushCollector(codeRows, filepath.Join(scratch, "code-rows.sorted"), "verify code"); err != nil {
		return err
	}
	return pbtVerifyCheckCodeRows(filepath.Join(scratch, "code-rows.sorted"))
}

func pbtVerifyCollectCodeRow(collector *etl.Collector, key, metadata, chunk []byte) error {
	if len(metadata) != 48 || len(key) != eip8297.CodeKeyLength {
		return fmt.Errorf("invalid code requirement for %x", key)
	}
	rowValue := make([]byte, 8, 8+len(chunk))
	copy(rowValue, metadata[32:40])
	rowValue = append(rowValue, chunk...)
	codeHash := common.BytesToHash(metadata[:32])
	index := binary.BigEndian.Uint64(metadata[40:])
	rowKey := slices.Concat(codeHash[:], make([]byte, 8))
	binary.BigEndian.PutUint64(rowKey[32:], index)
	return collector.Collect(rowKey, rowValue)
}

func pbtVerifyCheckCodeRows(path string) error {
	f, reader, err := pbtVerifyOpenKV(path)
	if err != nil {
		return err
	}
	defer f.Close()
	next := func() ([]byte, []byte, bool, error) {
		key, value, ok, err := reader.next()
		if ok && (len(key) != 40 || len(value) < 8 || len(value) > 8+eip8297.ValueLength || binary.BigEndian.Uint64(value) > uint64(^uint32(0))) {
			return nil, nil, false, fmt.Errorf("%w: %s: invalid code row", errPBTVerifyScratchIO, path)
		}
		return key, value, ok, err
	}
	key, value, ok, err := next()
	if err != nil {
		return err
	}
	for ok {
		codeHash := common.BytesToHash(key[:32])
		codeSize := binary.BigEndian.Uint64(value[:8])
		chunks := (codeSize + eip8297.ChunkDataLen - 1) / eip8297.ChunkDataLen
		var code []byte
		actualChunks := make([][eip8297.ValueLength]byte, 0, chunks)
		var codeRead uint64
		for ok && bytes.Equal(key[:32], codeHash[:]) {
			index := binary.BigEndian.Uint64(key[32:])
			if index >= chunks || index != codeRead/eip8297.ChunkDataLen {
				return fmt.Errorf("code chunks for %x are out of order", codeHash)
			}
			data := value[8:]
			var full [eip8297.ValueLength]byte
			copy(full[:], data)
			actualChunks = append(actualChunks, full)
			if codeRead >= codeSize {
				return fmt.Errorf("code chunks for %x exceed code size", codeHash)
			}
			written := min(uint64(eip8297.ChunkDataLen), codeSize-codeRead)
			code = append(code, full[1:1+written]...)
			codeRead += written
			key, value, ok, err = next()
			if err != nil {
				return err
			}
		}
		if codeRead != codeSize {
			return fmt.Errorf("code chunks for %x end at %d, want %d", codeHash, codeRead, codeSize)
		}
		got := crypto.Keccak256Hash(code)
		if got != codeHash {
			return fmt.Errorf("code hash mismatch: account %x code %x", codeHash, got)
		}
		wantChunks := eip8297.ChunkifyCode(code)
		if len(wantChunks) != len(actualChunks) {
			return fmt.Errorf("code chunks for %x do not match code size", codeHash)
		}
		for index := range wantChunks {
			if wantChunks[index] != actualChunks[index] {
				return fmt.Errorf("code chunk %x at index %d does not match re-chunked code", codeHash, index)
			}
		}
		if codeSize == eip8297.DelegationCodeLength && len(code) >= len(eip8297.DelegationMarker) && bytes.Equal(code[:len(eip8297.DelegationMarker)], eip8297.DelegationMarker[:]) {
			return fmt.Errorf("kind-1 account %x contains a delegation indicator", codeHash)
		}
	}
	return nil
}

func pbtVerifyMPT(snapshot io.ReaderAt, snapshotSize int64, preimages io.ReaderAt, preimageSize int64, leavesPath, accountsPath, scratch string) (common.Hash, error) {
	leafFile, leafReader, err := pbtVerifyOpenKV(leavesPath)
	if err != nil {
		return common.Hash{}, err
	}
	defer leafFile.Close()
	storageRows := pbtVerifyNewCollector("pbt-verify-mpt-storage", scratch)
	defer storageRows.Close()
	cache := eip8297.DigestCache{Sum: pbtVerifyHash}
	err = artifact.JoinAt(snapshot, snapshotSize, preimages, preimageSize, pbtVerifyHash, func(address common.Address, slot [32]byte) error {
		leafKey, value, ok, err := leafReader.next()
		if err != nil {
			return err
		}
		key := cache.StorageKey(address[:], slot[:])
		if !ok || !bytes.Equal(leafKey, key) || len(value) != eip8297.ValueLength {
			return fmt.Errorf("%w: %s: invalid joined leaf %x", errPBTVerifyScratchIO, leavesPath, key)
		}
		mptKey := slices.Concat(crypto.Keccak256(address[:]), crypto.Keccak256(slot[:]))
		return storageRows.Collect(mptKey, bytes.TrimLeft(value, "\x00"))
	}, scratch)
	if err != nil {
		return common.Hash{}, fmt.Errorf("join preimages: %w", err)
	}
	if _, _, more, err := leafReader.next(); err != nil {
		return common.Hash{}, err
	} else if more {
		return common.Hash{}, fmt.Errorf("%w: %s: surplus storage leaf", errPBTVerifyScratchIO, leavesPath)
	}
	storagePath := filepath.Join(scratch, "mpt-storage.sorted")
	if err := pbtVerifyFlushCollector(storageRows, storagePath, "verify storage"); err != nil {
		return common.Hash{}, err
	}
	return pbtVerifyHashMPT(accountsPath, storagePath)
}

func pbtVerifyHashMPT(accountsPath, storagePath string) (common.Hash, error) {
	accountFile, accountsIn, err := pbtVerifyOpenKV(accountsPath)
	if err != nil {
		return common.Hash{}, err
	}
	defer accountFile.Close()
	storageFile, slots, err := pbtVerifyOpenKV(storagePath)
	if err != nil {
		return common.Hash{}, err
	}
	defer storageFile.Close()
	var accountRoot, storageRoot trie.StateRoot
	var encoded [1 + length.Hash]byte
	progress := pbtVerifyProgress{logger: log.Root(), msg: "PBT verify progress", phase: "MPT storage roots", next: time.Now()}
	slot, value, more, err := slots.next()
	if err != nil {
		return common.Hash{}, err
	}
	for {
		key, data, ok, err := accountsIn.next()
		if err != nil {
			return common.Hash{}, err
		}
		if !ok {
			break
		}
		if len(key) != length.Hash {
			return common.Hash{}, fmt.Errorf("%w: %s: invalid account key", errPBTVerifyScratchIO, accountsPath)
		}
		progress.add(key)
		var account accounts.Account
		if err := accounts.DeserialiseV3(&account, data); err != nil {
			return common.Hash{}, fmt.Errorf("%w: %s: %w", errPBTVerifyScratchIO, accountsPath, err)
		}
		if account.Balance.ByteLen() > 16 || account.Incarnation != 0 || !bytes.Equal(data, accounts.SerialiseV3(&account)) {
			return common.Hash{}, fmt.Errorf("%w: %s: invalid account encoding", errPBTVerifyScratchIO, accountsPath)
		}
		for more && bytes.HasPrefix(slot, key) {
			if len(slot) != 2*length.Hash || len(value) == 0 || len(value) > length.Hash {
				return common.Hash{}, fmt.Errorf("%w: %s: invalid storage row", errPBTVerifyScratchIO, storagePath)
			}
			n := rlp.EncodeStringToBuf(value, encoded[:])
			if err := storageRoot.Add(slot[length.Hash:], encoded[:n]); err != nil {
				return common.Hash{}, fmt.Errorf("%w: %s: %w", errPBTVerifyScratchIO, storagePath, err)
			}
			slot, value, more, err = slots.next()
			if err != nil {
				return common.Hash{}, err
			}
		}
		account.Root = storageRoot.Root()
		if err := accountRoot.Add(key, account.RLP()); err != nil {
			return common.Hash{}, fmt.Errorf("%w: %s: %w", errPBTVerifyScratchIO, accountsPath, err)
		}
	}
	if more {
		return common.Hash{}, fmt.Errorf("%w: %s: surplus storage row for %x", errPBTVerifyScratchIO, storagePath, slot)
	}
	return accountRoot.Root(), nil
}

func pbtVerifyAccount(header artifact.Header, path string) (accounts.Account, error) {
	if len(header.Nonce) > 8 {
		return accounts.Account{}, fmt.Errorf("%w: %s: header nonce has width %d", errPBTVerifyScratchIO, path, len(header.Nonce))
	}
	if len(header.CodeSize) > 4 {
		return accounts.Account{}, fmt.Errorf("%w: %s: header code size has width %d", errPBTVerifyScratchIO, path, len(header.CodeSize))
	}
	if len(header.Balance) > 16 {
		return accounts.Account{}, fmt.Errorf("%w: %s: header balance has width %d", errPBTVerifyScratchIO, path, len(header.Balance))
	}
	account := accounts.Account{Nonce: dbstate.PBinIntegerUint64(header.Nonce)}
	account.Balance.SetBytes(header.Balance)
	switch header.Kind {
	case 0:
		account.CodeHash = accounts.EmptyCodeHash
	case 1:
		account.CodeHash = accounts.InternCodeHash(header.CodeHash)
	case 2:
		code := slices.Concat(eip8297.DelegationMarker[:], header.Target[:])
		account.CodeHash = accounts.InternCodeHash(common.BytesToHash(crypto.Keccak256(code)))
	default:
		return accounts.Account{}, fmt.Errorf("%w: %s: unknown account kind %d", errPBTVerifyScratchIO, path, header.Kind)
	}
	return account, nil
}
