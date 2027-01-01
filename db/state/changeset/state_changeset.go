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

package changeset

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/node/ethconfig"
)

type StateChangeSet struct {
	Diffs [kv.DomainLen]kv.DomainDiff
}

const (
	diffSetMagic         = byte(0xff)
	diffSetFormatVersion = byte(1)
	legacyDomainCount    = 6
)

func SerializeDiffSet(diffSet []kv.DomainEntryDiff, out []byte) []byte {
	out = slices.Grow(out, serializeDiffSetBufLen(diffSet))

	// Version prefix: [0, 1]. Two bytes so we can distinguish from the old format where
	// byte[0] is dictLen (>=1 for non-empty, 0 only when diffSetLen is also 0).
	// New format: byte[0]==0, byte[1]>0 (version). Old format: byte[0]>=1 or both bytes==0.
	out = append(out, 0, 1)

	if len(diffSet) == 0 {
		return append(out, 0, 0, 0, 0) // diffSet len (4) = 0
	}
	ret := out

	// Write diffSet length
	ret = binary.BigEndian.AppendUint32(ret, uint32(len(diffSet)))

	for i := range diffSet {
		// write key
		ret = binary.BigEndian.AppendUint32(ret, uint32(len(diffSet[i].Key)))
		ret = append(ret, diffSet[i].Key...)
		// write hasValue flag + optional value
		if diffSet[i].Value == nil {
			ret = append(ret, 0) // delete only
		} else {
			ret = append(ret, 1) // has value to restore
			ret = binary.BigEndian.AppendUint32(ret, uint32(len(diffSet[i].Value)))
			ret = append(ret, diffSet[i].Value...)
		}
	}
	return ret
}

func serializeDiffSetBufLen(diffSet []kv.DomainEntryDiff) int {
	totalSize := 2 + 4 // version prefix + uint32 length prefix
	for i := range diffSet {
		totalSize += 4 + len(diffSet[i].Key) + 1 // keyLen + key + hasValue flag
		if diffSet[i].Value != nil {
			totalSize += 4 + len(diffSet[i].Value) // valLen + val
		}
	}
	return totalSize
}

func DeserializeDiffSet(in []byte) []kv.DomainEntryDiff {
	if len(in) < 2 {
		return nil
	}

	// Format detection:
	//   New versioned format starts with [0, version] where version > 0
	//   Old empty format: [0, 0, 0, 0, 0] (dictLen=0, diffSetLen=0)
	//   Old dictionary format: first byte >= 1 (dictLen >= 1)
	if in[0] == 0 && in[1] > 0 {
		// New versioned format: in[1] is the version number
		return deserializeDiffSetV1(in[2:])
	}
	if in[0] == 0 {
		// Old empty format (dictLen=0 implies diffSetLen=0)
		return nil
	}
	// Old dictionary format (dictLen >= 1)
	return deserializeDiffSetV0(in)
}

// deserializeDiffSetV1 parses the current format (without version prefix):
// uint32(diffSetLen) + per entry: uint32(keyLen) + key + uint8(hasValue) + [uint32(valLen) + val]
func deserializeDiffSetV1(in []byte) []kv.DomainEntryDiff {
	if len(in) < 4 {
		return nil
	}
	diffSetLen := binary.BigEndian.Uint32(in)
	in = in[4:]
	if diffSetLen == 0 {
		return nil
	}
	diffSet := make([]kv.DomainEntryDiff, diffSetLen)
	for i := 0; i < int(diffSetLen); i++ {
		keyLen := binary.BigEndian.Uint32(in)
		in = in[4:]
		key := in[:keyLen]
		in = in[keyLen:]
		hasValue := in[0]
		in = in[1:]
		if hasValue == 1 {
			valueLen := binary.BigEndian.Uint32(in)
			in = in[4:]
			value := in[:valueLen]
			in = in[valueLen:]
			diffSet[i] = kv.DomainEntryDiff{
				Key:   common.ToStringZeroCopy(key),
				Value: value,
			}
		} else {
			diffSet[i] = kv.DomainEntryDiff{
				Key:   common.ToStringZeroCopy(key),
				Value: nil, // delete only
			}
		}
	}
	return diffSet
}

// deserializeDiffSetV0 parses the old dictionary-based format:
// uint8(dictLen) + dictLen * (8 bytes step + 1 byte dictIdx) +
// uint32(diffSetLen) + per entry: uint32(keyLen) + key + uint32(valLen) + val + uint8(dictIdx)
func deserializeDiffSetV0(in []byte) []kv.DomainEntryDiff {
	dictLen := int(in[0])
	in = in[1:]
	// Skip dictionary entries: each is 8 bytes (step) + 1 byte (unused)
	in = in[dictLen*9:]

	if len(in) < 4 {
		return nil
	}
	diffSetLen := binary.BigEndian.Uint32(in)
	in = in[4:]
	if diffSetLen == 0 {
		return nil
	}
	diffSet := make([]kv.DomainEntryDiff, diffSetLen)
	for i := 0; i < int(diffSetLen); i++ {
		keyLen := binary.BigEndian.Uint32(in)
		in = in[4:]
		key := in[:keyLen]
		in = in[keyLen:]
		valueLen := binary.BigEndian.Uint32(in)
		in = in[4:]
		var value []byte
		if valueLen > 0 {
			value = in[:valueLen]
			in = in[valueLen:]
		}
		// Skip dictIdx (1 byte) — PrevStepBytes is discarded
		in = in[1:]
		diffSet[i] = kv.DomainEntryDiff{
			Key:   common.ToStringZeroCopy(key),
			Value: value, // nil when valueLen == 0 (don't restore)
		}
	}
	return diffSet
}

func MergeDiffSets(newer, older []kv.DomainEntryDiff) []kv.DomainEntryDiff {
	// Algorithm
	// Iterate over the newer diffSet
	// If the key in older[i] < key in newer[i] then add older[i] to the result
	// If the key in older[i] == key in newer[i] then add older[i] to the result
	// Else add newer[i] to the result

	// We assume that both diffSets are sorted by key
	var result []kv.DomainEntryDiff
	i, j := 0, 0
	for i < len(newer) && j < len(older) {
		cmp := strings.Compare(older[j].Key, newer[i].Key)
		switch {
		case cmp < 0:
			result = append(result, older[j])
			j++
		case cmp == 0:
			result = append(result, older[j])
			i++
			j++
		default:
			result = append(result, newer[i])
			i++
		}
	}
	for i < len(newer) {
		result = append(result, newer[i])
		i++
	}
	for j < len(older) {
		result = append(result, older[j])
		j++
	}
	return result
}

func diffKeyStep(key string) kv.Step {
	return kv.Step(^binary.BigEndian.Uint64([]byte(key[len(key)-8:])))
}

func appendDomainDiff(out []byte, entries []kv.DomainEntryDiff) []byte {
	lengthOffset := len(out)
	out = binary.BigEndian.AppendUint32(out, 0)
	out = SerializeDiffSet(entries, out)
	binary.BigEndian.PutUint32(out[lengthOffset:], uint32(len(out)-lengthOffset-4))
	return out
}

func (s *StateChangeSet) serializeKeys(out []byte, blockNumber uint64) []byte {
	count := legacyDomainCount
	if s.Diffs[kv.CommitmentBinDomain].Len() > 0 {
		count = len(s.Diffs)
		out = append(out, diffSetMagic, diffSetFormatVersion, byte(count))
	}
	for i := range count {
		diffSet := s.Diffs[i].GetDiffSet()

		if dbg.TraceUnwinds {
			if i == int(kv.AccountsDomain) && dbg.TraceDomain(uint16(kv.AccountsDomain)) {
				for _, entry := range diffSet {
					address := entry.Key[:len(entry.Key)-8]
					keyStep := diffKeyStep(entry.Key)
					switch {
					case len(entry.Value) > 0:
						var account accounts.Account
						if err := accounts.DeserialiseV3(&account, entry.Value); err == nil {
							fmt.Printf("diffset (Block:%d): acc %x: {Balance: %d, Nonce: %d, Inc: %d, CodeHash: %x}, step: %d\n", blockNumber, address, &account.Balance, account.Nonce, account.Incarnation, account.CodeHash, keyStep)
						}
					case entry.Value == nil:
						fmt.Printf("diffset (Block:%d): acc %x: [different step], step: %d\n", blockNumber, address, keyStep)
					default:
						fmt.Printf("diffset (Block:%d): del acc: %x, step: %d\n", blockNumber, address, keyStep)
					}
				}
			}
			if i == int(kv.StorageDomain) && dbg.TraceDomain(uint16(kv.StorageDomain)) {
				for _, entry := range diffSet {
					var address common.Address
					var location common.Hash
					copy(address[:], entry.Key[:length.Addr])
					copy(location[:], entry.Key[length.Addr:len(entry.Key)-8])
					keyStep := diffKeyStep(entry.Key)
					switch {
					case len(entry.Value) > 0:
						fmt.Printf("diffset (Block:%d): storage [%x %x] => [%x]\n", blockNumber, address, location, entry.Value)
					case entry.Value == nil:
						fmt.Printf("diffset (Block:%d): storage [%x %x] => [different step], step: %d\n", blockNumber, address, location, keyStep)
					default:
						fmt.Printf("diffset (Block:%d): storage [%x %x] => [empty], step: %d\n", blockNumber, address, location, keyStep)
					}
				}
			}
			if i == int(kv.CommitmentDomain) && dbg.TraceDomain(uint16(kv.CommitmentDomain)) {
				for _, entry := range diffSet {
					if entry.Value == nil {
						fmt.Printf("diffset (Block:%d): commitment [%x] => [empty]\n", blockNumber, entry.Key[:len(entry.Key)-8])
					} else {
						if entry.Key[:len(entry.Key)-8] == "state" {
							fmt.Printf("diffset (Block:%d): commitment [%s] => [%x]\n", blockNumber, entry.Key[:len(entry.Key)-8], entry.Value)
						} else {
							fmt.Printf("diffset (Block:%d): commitment [%x] => [%x]\n", blockNumber, entry.Key[:len(entry.Key)-8], entry.Value)
						}
					}
				}
			}
		}
		out = appendDomainDiff(out, diffSet)
	}
	return out
}

func diffSetFields(in []byte) (fields [kv.DomainLen][]byte, err error) {
	count := legacyDomainCount
	if len(in) > 0 && in[0] == diffSetMagic {
		if len(in) < 3 || in[1] != diffSetFormatVersion {
			return fields, fmt.Errorf("unsupported changeset framing %x", in[:min(len(in), 3)])
		}
		count = int(in[2])
		in = in[3:]
	}
	if count > len(fields) {
		return fields, fmt.Errorf("changeset domain count %d exceeds supported count %d", count, len(fields))
	}
	for i := range count {
		if len(in) < 4 {
			return fields, fmt.Errorf("truncated changeset domain %d length", i)
		}
		n := binary.BigEndian.Uint32(in)
		in = in[4:]
		if uint64(n) > uint64(len(in)) {
			return fields, fmt.Errorf("truncated changeset domain %d: need %d bytes, have %d", i, n, len(in))
		}
		fields[i], in = in[:n], in[n:]
	}
	if len(in) != 0 {
		return fields, fmt.Errorf("changeset has %d trailing bytes after %d domains", len(in), count)
	}
	return fields, nil
}

// The chunk count is stored under the block key. Each chunk uses the same key with its index appended.
const (
	diffSetKeyLen   = dbutils.NumberLength + length.Hash
	DiffChunkKeyLen = diffSetKeyLen + dbutils.NumberLength
)

// DiffChunkLen keeps 2 chunks inline in one mdbx leaf page - values bigger than half a page go to
// overflow pages, which cost extra FreeList maintenance. See TestNoOverflowPages.
const DiffChunkLen = int(ethconfig.DefaultChainDBPageSize)/2 - DiffChunkKeyLen - 32

type threadSafeBuf struct {
	b []byte
	sync.Mutex
}

var writeDiffsetBuf = &threadSafeBuf{}

func diffChunkCount(size int) int { return (size + DiffChunkLen - 1) / DiffChunkLen }

func newDiffChunkKey(blockNumber uint64, blockHash common.Hash) []byte {
	key := make([]byte, DiffChunkKeyLen)
	copy(key, dbutils.BlockBodyKey(blockNumber, blockHash))
	return key
}

func writeDiffSetBytes(tx kv.RwTx, blockNumber uint64, blockHash common.Hash, storedChunks [][]byte, data []byte) error {
	c, err := tx.RwCursor(kv.ChangeSets3)
	if err != nil {
		return err
	}
	defer c.Close()

	key := newDiffChunkKey(blockNumber, blockHash)
	chunkCount := diffChunkCount(len(data))
	if chunkCount != len(storedChunks) {
		if err := tx.Put(kv.ChangeSets3, key[:diffSetKeyLen], dbutils.EncodeBlockNumber(uint64(chunkCount))); err != nil {
			return err
		}
	}

	for i := range chunkCount {
		start := i * DiffChunkLen
		end := (i + 1) * DiffChunkLen
		chunk := data[start:min(end, len(data))]
		if i < len(storedChunks) && bytes.Equal(chunk, storedChunks[i]) {
			continue
		}
		binary.BigEndian.PutUint64(key[diffSetKeyLen:], uint64(i))
		if err := c.Put(key, chunk); err != nil {
			return err
		}
	}

	for i := chunkCount; i < len(storedChunks); i++ {
		binary.BigEndian.PutUint64(key[diffSetKeyLen:], uint64(i))
		if err := tx.Delete(kv.ChangeSets3, key); err != nil {
			return err
		}
	}
	return nil
}

func WriteDiffSet(tx kv.RwTx, blockNumber uint64, blockHash common.Hash, diffSet *StateChangeSet) error {
	writeDiffsetBuf.Lock()
	defer writeDiffsetBuf.Unlock()

	writeDiffsetBuf.b = diffSet.serializeKeys(writeDiffsetBuf.b[:0], blockNumber)
	if err := writeDiffSetBytes(tx, blockNumber, blockHash, nil, writeDiffsetBuf.b); err != nil {
		return err
	}
	if dbg.TraceUnwinds {
		var diffStats strings.Builder
		if diffSet != nil {
			first := true
			for d, diff := range &diffSet.Diffs {
				if first {
					diffStats.WriteString(" ")
					first = false
				} else {
					diffStats.WriteString(", ")
				}
				diffStats.WriteString(fmt.Sprintf("%s: %d", kv.Domain(d), diff.Len()))
			}
		}
		fmt.Printf("[dbg] diffset (Block:%d) %x:%s chunkCount: %d, %s\n", blockNumber, blockHash, diffStats.String(), diffChunkCount(len(writeDiffsetBuf.b)), dbg.Stack())
	}
	return nil
}

func ReadDiffSet(tx kv.Tx, blockNumber uint64, blockHash common.Hash) ([kv.DomainLen][]kv.DomainEntryDiff, bool, error) {
	data, _, found, err := readDiffSetBytes(tx, blockNumber, blockHash, false)
	if err != nil || !found {
		return [kv.DomainLen][]kv.DomainEntryDiff{}, found, err
	}
	var diffs [kv.DomainLen][]kv.DomainEntryDiff
	fields, err := diffSetFields(data)
	if err != nil {
		return diffs, false, err
	}
	for i, field := range fields {
		diffs[i] = DeserializeDiffSet(field)
	}
	return diffs, true, nil
}

// RewriteDiffSet updates one block's changeset. For each domain in first, it removes
// stored undo entries from first[domain] through last, inclusive. It then merges all
// of the writer's undo entries for that domain, including entries outside that range.
// The writer's previous value wins when the key and step match.
// A domain keeps its on-disk encoding unless the rewrite removes or merges entries for it.
// Pruned changesets stay pruned.
func RewriteDiffSet(tx kv.RwTx, blockNumber uint64, hash common.Hash, first map[kv.Domain]kv.Step, last kv.Step, writes *StateChangeSet) error {
	data, storedChunks, found, err := readDiffSetBytes(tx, blockNumber, hash, true)
	if err != nil || !found {
		return err
	}
	fields, err := diffSetFields(data)
	if err != nil {
		return err
	}
	count := legacyDomainCount
	if data[0] == diffSetMagic {
		count = int(data[2])
	}
	var replacements [kv.DomainLen][]kv.DomainEntryDiff
	changed := false
	for domain := range kv.DomainLen {
		from, selected := first[domain]
		if !selected {
			continue
		}
		stored := DeserializeDiffSet(fields[domain])
		entries := slices.DeleteFunc(stored, func(entry kv.DomainEntryDiff) bool {
			step := diffKeyStep(entry.Key)
			return from <= step && step <= last
		})
		if writes != nil && writes.Diffs[domain].Len() > 0 {
			entries = MergeDiffSets(entries, writes.Diffs[domain].GetDiffSet())
		} else if len(entries) == len(stored) {
			continue
		}
		replacements[domain] = entries
		count = max(count, int(domain)+1)
		changed = true
	}
	if !changed {
		return nil
	}
	updated := make([]byte, 0, len(data))
	if count != legacyDomainCount || data[0] == diffSetMagic {
		updated = append(updated, diffSetMagic, diffSetFormatVersion, byte(count))
	}
	for i := range count {
		if replacements[i] != nil || fields[i] == nil {
			updated = appendDomainDiff(updated, replacements[i])
		} else {
			updated = binary.BigEndian.AppendUint32(updated, uint32(len(fields[i])))
			updated = append(updated, fields[i]...)
		}
	}
	if bytes.Equal(updated, data) {
		return nil
	}
	return writeDiffSetBytes(tx, blockNumber, hash, storedChunks, updated)
}

// ClearDomainDiffs visits every retained block hash, including hashes on competing forks.
// For each domain in first, it removes undo entries at or above that domain's starting step.
func ClearDomainDiffs(ctx context.Context, tx kv.RwTx, first map[kv.Domain]kv.Step) error {
	if len(first) == 0 {
		return nil
	}
	return walkDiffSets(tx, nil, func(block uint64, hash common.Hash) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		return RewriteDiffSet(tx, block, hash, first, kv.NoStepBound, nil)
	})
}

// A rewrite needs the original row boundaries because older writers used larger chunks.
// The chunk slices share the copy in Go memory and stay valid across MDBX writes.
func readDiffSetBytes(tx kv.Tx, blockNumber uint64, blockHash common.Hash, collectChunks bool) ([]byte, [][]byte, bool, error) {
	key := newDiffChunkKey(blockNumber, blockHash)
	chunkCountBytes, err := tx.GetOne(kv.ChangeSets3, key[:diffSetKeyLen])
	if err != nil {
		return nil, nil, false, err
	}
	if len(chunkCountBytes) == 0 {
		return nil, nil, false, nil
	}
	chunkCount, err := dbutils.DecodeBlockNumber(chunkCountBytes)
	if err != nil {
		return nil, nil, false, err
	}

	var data []byte
	var chunks [][]byte
	if collectChunks {
		chunks = make([][]byte, chunkCount)
	}
	for i := range chunkCount {
		binary.BigEndian.PutUint64(key[diffSetKeyLen:], i)
		chunk, err := tx.GetOne(kv.ChangeSets3, key)
		if err != nil {
			return nil, nil, false, err
		}
		if len(chunk) == 0 {
			return nil, nil, false, nil
		}
		if i == 0 {
			data = make([]byte, 0, len(chunk)*int(chunkCount))
		}
		start := len(data)
		data = append(data, chunk...)
		if collectChunks {
			chunks[i] = data[start:]
		}
	}

	return data, chunks, true, nil
}

// ReadDiffSetHashes returns the hashes of the blocks at blockNumber that have a diffset.
func ReadDiffSetHashes(tx kv.Tx, blockNumber uint64) ([]common.Hash, error) {
	var hashes []common.Hash
	err := walkDiffSets(tx, dbutils.EncodeBlockNumber(blockNumber), func(_ uint64, hash common.Hash) error {
		hashes = append(hashes, hash)
		return nil
	})
	return hashes, err
}

func walkDiffSets(tx kv.Tx, prefix []byte, visit func(uint64, common.Hash) error) error {
	c, err := tx.Cursor(kv.ChangeSets3)
	if err != nil {
		return err
	}
	defer c.Close()
	k, _, err := c.Seek(prefix)
	for err == nil && k != nil && bytes.HasPrefix(k, prefix) {
		// Seek past all chunks for this block hash. Compute the key before calling visit
		// because the callback can write to the table and invalidate the current MDBX key.
		next, more := kv.NextSubtree(k[:diffSetKeyLen])
		if len(k) == diffSetKeyLen { // A count row marks a retained changeset.
			if visitErr := visit(binary.BigEndian.Uint64(k), common.BytesToHash(k[dbutils.NumberLength:])); visitErr != nil {
				return visitErr
			}
		}
		if !more {
			break
		}
		k, _, err = c.Seek(next)
	}
	return err
}

// ReadLowestUnwindableBlock returns the block number of the first changeset count row,
// or math.MaxUint64 if none remain. Pruning deletes rows in key order, removing each
// count row before its chunks. The scan skips orphan chunks left by a partial prune.
func ReadLowestUnwindableBlock(tx kv.Tx) (uint64, error) {
	// TODO: move this function somewhere from `commitment`/`state` pkg
	changesetsCursor, err := tx.Cursor(kv.ChangeSets3)
	if err != nil {
		return 0, err
	}
	defer changesetsCursor.Close()

	var first []byte
	for first, _, err = changesetsCursor.First(); first != nil; first, _, err = changesetsCursor.Next() {
		if err != nil {
			return 0, err
		}
		if len(first) == diffSetKeyLen {
			break
		}
	}
	if len(first) < 8 {
		return math.MaxUint64, nil
	}

	blockNumber, err := dbutils.DecodeBlockNumber(first[:8])
	if err != nil {
		return 0, err
	}
	return blockNumber, nil
}
