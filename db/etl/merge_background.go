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

package etl

import "github.com/erigontech/erigon/common"

const (
	mergeBatchEntries = 4096
	mergeBatchBytes   = 4 * 1024 * 1024
	mergeBatchRing    = 4
)

type mergeBatchEntry struct {
	keyOffset   int
	keyLength   int
	valueOffset int
	valueLength int
	keyNil      bool
	valueNil    bool
}

type mergeBatch struct {
	entries []mergeBatchEntry
	arena   []byte
}

func (b *mergeBatch) full(key, value []byte) bool {
	return len(b.entries) >= mergeBatchEntries || len(b.entries) > 0 && len(b.arena)+len(key)+len(value) > mergeBatchBytes
}

func (b *mergeBatch) add(key, value []byte) {
	entry := mergeBatchEntry{
		keyOffset:   len(b.arena),
		keyLength:   len(key),
		valueOffset: len(b.arena) + len(key),
		valueLength: len(value),
		keyNil:      key == nil,
		valueNil:    value == nil,
	}
	b.arena = append(b.arena, key...)
	b.arena = append(b.arena, value...)
	b.entries = append(b.entries, entry)
}

func (b *mergeBatch) row(index int) ([]byte, []byte) {
	entry := b.entries[index]
	var key, value []byte
	if !entry.keyNil {
		key = b.arena[entry.keyOffset : entry.keyOffset+entry.keyLength : entry.keyOffset+entry.keyLength]
	}
	if !entry.valueNil {
		value = b.arena[entry.valueOffset : entry.valueOffset+entry.valueLength : entry.valueOffset+entry.valueLength]
	}
	return key, value
}

func mergeSortFilesInBackground(logPrefix string, providers []dataProvider, loadFunc simpleLoadFunc, args TransformArgs) error {
	free := make(chan []mergeBatchEntry, mergeBatchRing)
	ready := make(chan mergeBatch, mergeBatchRing)
	stop := make(chan struct{})
	args.stop = stop
	for range mergeBatchRing {
		free <- nil
	}

	var producerErr error
	go func() {
		defer close(ready)
		current := mergeBatch{entries: <-free, arena: []byte{}}
		publish := func() error {
			select {
			case ready <- current:
				return nil
			case <-stop:
				return common.ErrStopped
			}
		}
		emit := func(key, value []byte) error {
			select {
			case <-stop:
				return common.ErrStopped
			default:
			}
			if current.full(key, value) {
				if err := publish(); err != nil {
					return err
				}
				select {
				case entries := <-free:
					current = mergeBatch{entries: entries, arena: make([]byte, 0, len(current.arena))}
				case <-stop:
					return common.ErrStopped
				}
			}
			current.add(key, value)
			return nil
		}
		producerErr = mergeSortFiles(logPrefix, providers, emit, args)
		if len(current.entries) != 0 {
			if err := publish(); producerErr == nil {
				producerErr = err
			}
		}
	}()
	defer func() {
		close(stop)
		for range ready {
		}
	}()

	var consumed uint64
	for batch := range ready {
		for i := range batch.entries {
			consumed++
			if consumed%1024 == 0 {
				if err := common.Stopped(args.Quit); err != nil {
					return err
				}
			}
			if err := loadFunc(batch.row(i)); err != nil {
				return err
			}
		}
		free <- batch.entries[:0]
	}
	if producerErr != nil {
		return producerErr
	}
	return common.Stopped(args.Quit)
}
