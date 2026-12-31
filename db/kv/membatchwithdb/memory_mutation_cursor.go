// Copyright 2022 The Erigon Authors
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

package membatchwithdb

import (
	"bytes"
	"errors"

	"github.com/erigontech/erigon/db/kv"
)

type NextType int

const (
	Normal NextType = iota
	Dup
	NoDup
)

// entry for the cursor
type cursorEntry struct {
	key   []byte
	value []byte
}

// cursor
type memoryMutationCursor struct {
	// entry history
	cursor    kv.CursorDupSort
	memCursor kv.RwCursorDupSort
	// we keep the mining mutation so that we can insert new elements in db
	mutation        *MemoryMutation
	deletions       *tableDeletions
	deletionTables  *map[string]*tableDeletions
	table           string
	currentPair     cursorEntry
	currentDbEntry  cursorEntry
	currentMemEntry cursorEntry
	afterDupSeek    []byte
	isPrevFromDb    bool
	pureDupSort     bool
	// positioned reports whether the last First, Last or seek selected a row.
	positioned bool
	// clears is the table's clear count from before that move: a later clear drops the position.
	clears uint64
}

func (m *memoryMutationCursor) tableDeletions() *tableDeletions {
	if m.deletions == nil {
		tables := m.mutation.deletions.Load()
		if tables != nil && tables != m.deletionTables {
			m.deletionTables = tables
			m.deletions = (*tables)[m.table]
		}
	}
	return m.deletions
}

func (m *memoryMutationCursor) isTableCleared() bool {
	return m.tableDeletions().isTableCleared()
}

func (m *memoryMutationCursor) beginMove() {
	m.clears = m.tableDeletions().clearCount()
}

func (m *memoryMutationCursor) endMove(k, v []byte, err error) ([]byte, []byte, error) {
	m.positioned = k != nil && err == nil
	return k, v, err
}

func (m *memoryMutationCursor) isPositioned() bool {
	return m.positioned && m.clears == m.tableDeletions().clearCount()
}

func (m *memoryMutationCursor) isEntryDeleted(key []byte, value []byte) bool {
	d := m.tableDeletions()
	return d.isEntryDeleted(key) || d.isDupDeleted(key, value)
}

// First move cursor to first position and return key and value accordingly.
func (m *memoryMutationCursor) First() ([]byte, []byte, error) {
	m.beginMove()
	return m.endMove(m.first())
}

func (m *memoryMutationCursor) first() ([]byte, []byte, error) {
	memKey, memValue, err := m.memCursor.First()
	if err != nil || m.isTableCleared() {
		return memKey, memValue, err
	}

	dbKey, dbValue, err := m.cursor.First()
	if err != nil {
		return nil, nil, err
	}

	if dbKey != nil && m.isEntryDeleted(dbKey, dbValue) {
		if dbKey, dbValue, err = m.getNextOnDb(m.afterDeletion(dbKey)); err != nil {
			return nil, nil, err
		}
	}

	return m.resolveCursorPriority(memKey, memValue, dbKey, dbValue, Normal)
}

func (m *memoryMutationCursor) afterDeletion(key []byte) NextType {
	if m.pureDupSort && m.tableDeletions().isEntryDeleted(key) {
		return NoDup
	}
	return Normal
}

func (m *memoryMutationCursor) getNextOnDb(t NextType) (key []byte, value []byte, err error) {
	for {
		switch t {
		case Normal:
			key, value, err = m.cursor.Next()
		case Dup:
			key, value, err = m.cursor.NextDup()
		case NoDup:
			key, value, err = m.cursor.NextNoDup()
		default:
			return nil, nil, errors.New("invalid next type")
		}
		if err != nil || key == nil || !m.isEntryDeleted(key, value) {
			return
		}
		if t != Dup {
			t = m.afterDeletion(key)
		}
	}
}

// Current return the current key and values the cursor is on.
func (m *memoryMutationCursor) Current() ([]byte, []byte, error) {
	if !m.isPositioned() {
		return nil, nil, nil
	}
	if m.isTableCleared() {
		return m.memCursor.Current()
	}
	return bytes.Clone(m.currentPair.key), bytes.Clone(m.currentPair.value), nil
}

func (m *memoryMutationCursor) saveNextKey(key []byte) {
	m.afterDupSeek = append(m.afterDupSeek[:0], key...)
	m.afterDupSeek = append(m.afterDupSeek, 0)
}

func (m *memoryMutationCursor) resolveCursorPriority(memKey, memValue, dbKey, dbValue []byte, t NextType) ([]byte, []byte, error) {
	if t != Dup {
		m.afterDupSeek = m.afterDupSeek[:0]
	}
	if memKey == nil && dbKey == nil {
		return nil, nil, nil
	}
	if memKey != nil && dbKey != nil && bytes.Equal(memKey, dbKey) {
		cfg, known := kv.ChaindataTablesCfg[m.table]
		dupSort := cfg.Flags&kv.DupSort != 0 || !known && t != Normal
		if dupSort && t != Dup {
			m.saveNextKey(memKey)
		}
		if t != Dup && !dupSort || bytes.Equal(memValue, dbValue) {
			if t == NoDup {
				t = Normal
			}
			var err error
			dbKey, dbValue, err = m.getNextOnDb(t)
			if err != nil {
				return nil, nil, err
			}
		}
	}

	m.currentDbEntry = cursorEntry{dbKey, dbValue}
	m.currentMemEntry = cursorEntry{memKey, memValue}
	// compare entries
	if memKey != nil && dbKey != nil && bytes.Equal(memKey, dbKey) {
		m.isPrevFromDb = bytes.Compare(memValue, dbValue) > 0
	} else {
		m.isPrevFromDb = dbKey != nil && (memKey == nil || bytes.Compare(memKey, dbKey) > 0)
	}
	if m.isPrevFromDb {
		m.currentPair = cursorEntry{dbKey, dbValue}
		return dbKey, dbValue, nil
	}

	m.currentPair = cursorEntry{memKey, memValue}
	return memKey, memValue, nil
}

// Next returns the next element of the mutation.
func (m *memoryMutationCursor) Next() ([]byte, []byte, error) {
	if !m.isPositioned() {
		return nil, nil, nil
	}
	if m.isTableCleared() {
		return m.memCursor.Next()
	}
	if len(m.afterDupSeek) > 0 && (m.currentDbEntry.key == nil || m.currentMemEntry.key == nil) {
		if m.currentDbEntry.key == nil && m.currentMemEntry.key == nil {
			return m.seek(m.afterDupSeek, NoDup)
		}
		k, v, err := m.NextDup()
		if err != nil || k != nil {
			return k, v, err
		}
		return m.seek(m.afterDupSeek, NoDup)
	}

	if m.isPrevFromDb {
		k, v, err := m.getNextOnDb(Normal)
		if err != nil {
			return nil, nil, err
		}
		return m.resolveCursorPriority(m.currentMemEntry.key, m.currentMemEntry.value, k, v, Normal)
	}

	memK, memV, err := m.memCursor.Next()
	if err != nil {
		return nil, nil, err
	}

	return m.resolveCursorPriority(memK, memV, m.currentDbEntry.key, m.currentDbEntry.value, Normal)
}

// NextDup returns the next element of the mutation.
func (m *memoryMutationCursor) NextDup() ([]byte, []byte, error) {
	if !m.isPositioned() {
		return nil, nil, nil
	}
	if m.isTableCleared() {
		return m.memCursor.NextDup()
	}

	if m.isPrevFromDb {
		k, v, err := m.getNextOnDb(Dup)
		if err != nil {
			return nil, nil, err
		}
		if k == nil && !bytes.Equal(m.currentMemEntry.key, m.currentDbEntry.key) {
			return nil, nil, nil
		}
		return m.resolveCursorPriority(m.currentMemEntry.key, m.currentMemEntry.value, k, v, Dup)
	}

	memK, memV, err := m.memCursor.NextDup()
	if err != nil {
		return nil, nil, err
	}
	if memK == nil && !bytes.Equal(m.currentMemEntry.key, m.currentDbEntry.key) {
		return nil, nil, nil
	}

	return m.resolveCursorPriority(memK, memV, m.currentDbEntry.key, m.currentDbEntry.value, Dup)
}

// Seek move pointer to a key at a certain position.
func (m *memoryMutationCursor) Seek(seek []byte) ([]byte, []byte, error) {
	m.beginMove()
	return m.endMove(m.seek(seek, Normal))
}

func (m *memoryMutationCursor) seek(seek []byte, step NextType) ([]byte, []byte, error) {
	if m.isTableCleared() {
		return m.memCursor.Seek(seek)
	}

	dbKey, dbValue, err := m.cursor.Seek(seek)
	if err != nil {
		return nil, nil, err
	}

	// If the entry is marked as deleted find one that is not
	if dbKey != nil && m.isEntryDeleted(dbKey, dbValue) {
		dbKey, dbValue, err = m.getNextOnDb(m.afterDeletion(dbKey))
		if err != nil {
			return nil, nil, err
		}
	}

	memKey, memValue, err := m.memCursor.Seek(seek)
	if err != nil {
		return nil, nil, err
	}

	return m.resolveCursorPriority(memKey, memValue, dbKey, dbValue, step)
}

// Seek move pointer to a key at a certain position.
func (m *memoryMutationCursor) SeekExact(seek []byte) ([]byte, []byte, error) {
	k, v, err := m.Seek(seek)
	if err != nil {
		return nil, nil, err
	}
	if k != nil && bytes.Equal(k, seek) {
		return k, v, nil
	}
	m.positioned = false
	return nil, nil, nil
}

func (m *memoryMutationCursor) Put(k, v []byte) error {
	return m.mutation.Put(m.table, bytes.Clone(k), bytes.Clone(v))
}

func (m *memoryMutationCursor) Append(k []byte, v []byte) error {
	return m.mutation.Append(m.table, bytes.Clone(k), bytes.Clone(v))
}

func (m *memoryMutationCursor) AppendDup(k []byte, v []byte) error {
	return m.memCursor.AppendDup(bytes.Clone(k), bytes.Clone(v))
}

func (m *memoryMutationCursor) PutNoDupData(key, value []byte) error {
	panic("Not implemented")
}

func (m *memoryMutationCursor) PutCurrent(key, value []byte) error {
	panic("Not implemented")
}

func (m *memoryMutationCursor) Delete(k []byte) error {
	return m.mutation.Delete(m.table, k)
}

func (m *memoryMutationCursor) DeleteCurrent() error {
	m.mutation.mu.Lock()
	defer m.mutation.mu.Unlock()
	if !m.isPositioned() {
		return nil
	}
	if m.isTableCleared() {
		return m.memCursor.DeleteCurrent()
	}
	if !m.pureDupSort {
		return m.mutation.deleteLocked(m.table, m.currentPair.key)
	}
	return m.mutation.deleteDupLocked(m.table, m.currentPair.key, m.currentPair.value)
}

func (m *memoryMutationCursor) DeleteExact(k, v []byte) error {
	return m.mutation.deleteDup(m.table, k, v)
}

func (m *memoryMutationCursor) DeleteCurrentDuplicates() error {
	m.mutation.mu.Lock()
	defer m.mutation.mu.Unlock()
	k, _, err := m.Current()
	if err != nil {
		return err
	}
	if k == nil {
		return nil
	}
	if err := m.mutation.deleteLocked(m.table, k); err != nil {
		return err
	}
	if len(m.afterDupSeek) > 0 {
		m.currentDbEntry = cursorEntry{}
		m.currentMemEntry = cursorEntry{}
	}
	return nil
}

// Seek move pointer to a key at a certain position.
func (m *memoryMutationCursor) SeekBothRange(key, value []byte) ([]byte, error) {
	_, v, err := m.seekBoth(key, value, false)
	return v, err
}

func (m *memoryMutationCursor) SeekBothExact(key, value []byte) ([]byte, []byte, error) {
	return m.seekBoth(key, value, true)
}

func seekDup(c kv.CursorDupSort, key, value []byte) ([]byte, []byte, error) {
	if len(value) == 0 {
		if parent, ok := c.(*memoryMutationCursor); ok && !parent.isTableCleared() {
			return parent.seekBoth(key, value, false)
		}
		return c.SeekExact(key)
	}
	v, err := c.SeekBothRange(key, value)
	if err != nil || bytes.Compare(v, value) < 0 {
		return nil, nil, err
	}
	return key, v, nil
}

func (m *memoryMutationCursor) seekBoth(key, value []byte, exact bool) ([]byte, []byte, error) {
	m.beginMove()
	return m.endMove(m.seekBothLayers(key, value, exact))
}

func (m *memoryMutationCursor) seekBothLayers(key, value []byte, exact bool) ([]byte, []byte, error) {
	if key == nil {
		key = []byte{}
	}
	if m.isTableCleared() {
		if exact {
			return m.memCursor.SeekBothExact(key, value)
		}
		return seekDup(m.memCursor, key, value)
	}
	memKey, memValue, err := seekDup(m.memCursor, key, value)
	if err != nil {
		return nil, nil, err
	}
	var dbKey, dbValue []byte
	if exact && (memKey == nil || !bytes.Equal(memValue, value)) {
		if m.isEntryDeleted(key, value) {
			return nil, nil, nil
		}
		dbKey, dbValue, err = m.cursor.SeekBothExact(key, value)
		if err != nil || dbKey == nil {
			return nil, nil, err
		}
	} else if !m.tableDeletions().isEntryDeleted(key) {
		dbKey, dbValue, err = seekDup(m.cursor, key, value)
		if err != nil {
			return nil, nil, err
		}
		if dbKey != nil && m.isEntryDeleted(key, dbValue) {
			dbKey, dbValue, err = m.getNextOnDb(Dup)
			if err != nil {
				return nil, nil, err
			}
		}
	}
	if memKey == nil && dbKey == nil {
		return nil, nil, nil
	}
	key = bytes.Clone(key)
	m.saveNextKey(key)
	if memKey != nil {
		memKey = key
	}
	if dbKey != nil {
		dbKey = key
	}
	return m.resolveCursorPriority(memKey, memValue, dbKey, dbValue, Dup)
}

func (m *memoryMutationCursor) Last() ([]byte, []byte, error) {
	m.beginMove()
	return m.endMove(m.last())
}

func (m *memoryMutationCursor) last() ([]byte, []byte, error) {
	memKey, memValue, err := m.memCursor.Last()
	if err != nil || m.isTableCleared() {
		return memKey, memValue, err
	}

	dbKey, dbValue, err := m.cursor.Last()
	if err != nil {
		return nil, nil, err
	}
	if dbKey != nil && m.isEntryDeleted(dbKey, dbValue) {
		if dbKey, dbValue, err = m.lastLiveOnDb(); err != nil {
			return nil, nil, err
		}
	}

	m.afterDupSeek = m.afterDupSeek[:0]
	m.currentDbEntry, m.currentMemEntry = cursorEntry{}, cursorEntry{}
	cmp := bytes.Compare(memKey, dbKey)
	m.isPrevFromDb = dbKey != nil && (memKey == nil || cmp < 0 || cmp == 0 && m.pureDupSort && bytes.Compare(memValue, dbValue) < 0)
	if m.isPrevFromDb {
		m.currentPair = cursorEntry{dbKey, dbValue}
		m.currentDbEntry = m.currentPair
	} else {
		m.currentPair = cursorEntry{memKey, memValue}
		m.currentMemEntry = m.currentPair
	}
	return m.currentPair.key, m.currentPair.value, nil
}

// lastLiveOnDb returns the last backing-db entry that is not deleted on this overlay.
// Cursors of nested memory batches do not implement Prev, so for them it falls back
// to a forward scan.
func (m *memoryMutationCursor) lastLiveOnDb() ([]byte, []byte, error) {
	if _, nested := m.cursor.(*memoryMutationCursor); !nested {
		k, v, err := m.cursor.Last()
		for k != nil && err == nil && m.isEntryDeleted(k, v) {
			k, v, err = m.cursor.Prev()
		}
		return k, v, err
	}
	lastK, lastV, found := []byte{}, []byte{}, false
	k, v, err := m.cursor.First()
	for ; k != nil && err == nil; k, v, err = m.cursor.Next() {
		if !m.isEntryDeleted(k, v) {
			lastK, lastV, found = append(lastK[:0], k...), append(lastV[:0], v...), true
		}
	}
	if err != nil || !found {
		return nil, nil, err
	}
	return lastK, lastV, nil
}

func (m *memoryMutationCursor) Prev() ([]byte, []byte, error) {
	panic("Prev is not implemented!")
}

func (m *memoryMutationCursor) PrevDup() ([]byte, []byte, error) {
	panic("Prev is not implemented!")
}

func (m *memoryMutationCursor) PrevNoDup() ([]byte, []byte, error) {
	panic("Prev is not implemented!")
}

func (m *memoryMutationCursor) Close() {
	if m.cursor != nil {
		m.cursor.Close()
	}
	if m.memCursor != nil {
		m.memCursor.Close()
	}
}

func (m *memoryMutationCursor) FirstDup() ([]byte, error) {
	panic("Not implemented")
}

func (m *memoryMutationCursor) NextNoDup() ([]byte, []byte, error) {
	if !m.isPositioned() {
		return nil, nil, nil
	}
	if m.isTableCleared() {
		return m.memCursor.NextNoDup()
	}

	if len(m.afterDupSeek) > 0 {
		return m.seek(m.afterDupSeek, NoDup)
	}

	if m.isPrevFromDb {
		k, v, err := m.getNextOnDb(NoDup)
		if err != nil {
			return nil, nil, err
		}
		return m.resolveCursorPriority(m.currentMemEntry.key, m.currentMemEntry.value, k, v, NoDup)
	}

	memK, memV, err := m.memCursor.NextNoDup()
	if err != nil {
		return nil, nil, err
	}

	return m.resolveCursorPriority(memK, memV, m.currentDbEntry.key, m.currentDbEntry.value, NoDup)
}

func (m *memoryMutationCursor) LastDup() ([]byte, error) {
	panic("Not implemented")
}

func (m *memoryMutationCursor) CountDuplicates() (uint64, error) {
	panic("Not implemented")
}
