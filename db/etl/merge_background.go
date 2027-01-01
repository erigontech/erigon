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

import (
	"slices"

	"github.com/erigontech/erigon/common"
)

const (
	mergeBatchEntries = 4096
	mergeBatchBytes   = 4 * 1024 * 1024
	mergeBatchRing    = 4
)

func mergeSortFilesInBackground(logPrefix string, providers []dataProvider, loadFunc simpleLoadFunc, args TransformArgs) error {
	free := make(chan []sortableBufferEntry, mergeBatchRing)
	ready := make(chan []sortableBufferEntry, mergeBatchRing)
	stop := make(chan struct{})
	args.stop = stop
	for range mergeBatchRing {
		free <- nil
	}

	var producerErr error
	go func() {
		defer close(ready)
		current := <-free
		currentBytes := 0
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
			if len(current) >= mergeBatchEntries || len(current) > 0 && currentBytes+len(key)+len(value) > mergeBatchBytes {
				if err := publish(); err != nil {
					return err
				}
				select {
				case entries := <-free:
					current = entries
					currentBytes = 0
				case <-stop:
					return common.ErrStopped
				}
			}
			current = append(current, sortableBufferEntry{key: slices.Clip(key), value: slices.Clip(value)})
			currentBytes += len(key) + len(value)
			return nil
		}
		producerErr = mergeSortFiles(logPrefix, providers, emit, args)
		if len(current) != 0 {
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
		for i := range batch {
			consumed++
			if consumed%1024 == 0 {
				if err := common.Stopped(args.Quit); err != nil {
					return err
				}
			}
			if err := loadFunc(batch[i].key, batch[i].value); err != nil {
				return err
			}
		}
		clear(batch)
		free <- batch[:0]
	}
	if producerErr != nil {
		return producerErr
	}
	return common.Stopped(args.Quit)
}
