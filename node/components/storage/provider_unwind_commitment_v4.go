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

package storage

import (
	"bytes"
	"context"
	"fmt"
	"strings"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/etl"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/commitment/commitmentdb"
)

// WriteCommitmentBoundaryFileV4 emits a v4-named commitment .kv file
// whose content is the fresh branch set from a mode-C compute plus a
// KeyCommitmentState anchor blob — both authored at lastTxNum.
//
// The v4 file's advertised endTxN is lastTxN+1 (honest raw-txN naming
// per TxNumNamingPivot), so its content matches its horizon. This
// replaces the 2026-06-03 "regen in place at same step coordinates"
// hack that produced files whose filename advertised a step boundary
// but whose content was as-of-lastTxN — silently corrupting reads for
// state domains and surfacing as G7 for commitment (see memory/
// mode-c-subversion-and-v4-supersede-2026-08-03.md).
//
// Ordering: a branch key is hex nibbles (bytes 0x00-0x0F) or a v3 node record
// (tagged 0x40/0x41), and either codec's state key sorts after both, so the
// emit is: drain branches in sorted order (etl.Collector.Load guarantee) then
// append the state record.
//
// The caller (Provider.Unwind's regen phase) provides:
//   - branches: mode-C compute's captured branch set at lastTxNum.
//     Populated by ensureCommitmentAtBlockApply's drain-fork.
//   - anchor: the encoded commitment state record at
//     (blockNum=toBlock, txNum=lastTxNum) — the same blob the
//     writable-shadow apply writes.
//   - newKVPath: destination for the .regen file. FinalizeUnwind
//     atomically renames <path>.regen → <path>.
//   - accessors: builds the .kvi (or .bt/.kvei under AGG_COMMITMENT_BT)
//     sidecar post-Compress. Required — see AccessorBuilder doc for the
//     invisibility failure mode this fixes.
func WriteCommitmentBoundaryFileV4(
	ctx context.Context,
	branches *etl.Collector,
	anchor []byte,
	newKVPath string,
	tmpDir string,
	compression seg.FileCompression,
	accessors AccessorBuilder,
	logger log.Logger,
) (state.StagedAccessors, error) {
	return writeCommitmentFileV4(ctx, branches, nil, anchor, newKVPath, tmpDir, compression, accessors, logger)
}

// CommitmentShadow names the file a stub emit is layered directly on top of,
// and how to read the value its compute measured against.
type CommitmentShadow struct {
	KVPath      string
	Compression seg.FileCompression
	Baseline    func(key []byte) ([]byte, error)
}

// WriteCommitmentStubFileV4 emits the head-step stub of a split straddler.
//
// The stub and its aligned peer both hold only what their compute found to
// differ from the same baseline, and the stub is read first. A key the stub
// leaves out therefore resolves to the peer's value, which is a different
// point in time — so every key the peer carries and the stub does not has to be
// restated here at its baseline value, or tombstoned when the baseline has none.
func WriteCommitmentStubFileV4(
	ctx context.Context,
	branches *etl.Collector,
	shadow *CommitmentShadow,
	anchor []byte,
	newKVPath string,
	tmpDir string,
	compression seg.FileCompression,
	accessors AccessorBuilder,
	logger log.Logger,
) (state.StagedAccessors, error) {
	if shadow == nil {
		return nil, fmt.Errorf("WriteCommitmentStubFileV4: shadow is required")
	}
	if shadow.KVPath == "" {
		return nil, fmt.Errorf("WriteCommitmentStubFileV4: shadow.KVPath is required")
	}
	if shadow.Baseline == nil {
		return nil, fmt.Errorf("WriteCommitmentStubFileV4: shadow.Baseline is required")
	}
	return writeCommitmentFileV4(ctx, branches, shadow, anchor, newKVPath, tmpDir, compression, accessors, logger)
}

func writeCommitmentFileV4(
	ctx context.Context,
	branches *etl.Collector,
	shadow *CommitmentShadow,
	anchor []byte,
	newKVPath string,
	tmpDir string,
	compression seg.FileCompression,
	accessors AccessorBuilder,
	logger log.Logger,
) (state.StagedAccessors, error) {
	if branches == nil {
		return nil, fmt.Errorf("WriteCommitmentBoundaryFileV4: branches collector is required")
	}
	if len(anchor) == 0 {
		return nil, fmt.Errorf("WriteCommitmentBoundaryFileV4: anchor blob is required")
	}
	if newKVPath == "" {
		return nil, fmt.Errorf("WriteCommitmentBoundaryFileV4: newKVPath is required")
	}
	if accessors == nil {
		return nil, fmt.Errorf("WriteCommitmentBoundaryFileV4: accessors builder is required (v4 .kv without accessors is invisible to state reads)")
	}

	comp, err := seg.NewCompressor(ctx, "mode-C commitment v4 emit", newKVPath, tmpDir, seg.DefaultCfg, log.LvlInfo, logger)
	if err != nil {
		return nil, fmt.Errorf("create %s: %w", newKVPath, err)
	}
	defer comp.Close()
	writer := seg.NewWriter(comp, compression)

	var branchCount, restatedCount uint64
	emit := func(k, v []byte) error {
		if _, writeErr := writer.Write(k); writeErr != nil {
			return fmt.Errorf("write branch key: %w", writeErr)
		}
		if _, writeErr := writer.Write(v); writeErr != nil {
			return fmt.Errorf("write branch value: %w", writeErr)
		}
		branchCount++
		return nil
	}

	var peer *shadowCursor
	if shadow != nil {
		peer, err = openShadowCursor(shadow)
		if err != nil {
			return nil, err
		}
		defer peer.Close()
	}

	loadErr := branches.Load(nil, "", func(k, v []byte, _ etl.CurrentTableReader, _ etl.LoadNextFunc) error {
		if peer != nil {
			if restateErr := peer.restateBefore(k, emit); restateErr != nil {
				return restateErr
			}
			if skipErr := peer.skip(k); skipErr != nil {
				return skipErr
			}
		}
		return emit(k, v)
	}, etl.TransformArgs{})
	if loadErr != nil {
		return nil, fmt.Errorf("drain branches into v4 file: %w", loadErr)
	}
	if peer != nil {
		if restateErr := peer.restateRest(emit); restateErr != nil {
			return nil, restateErr
		}
		restatedCount = peer.restated
	}

	stateKey := commitmentdb.CommitmentStateKey(commitmentdb.CommitmentTrieVariant())
	if _, writeErr := writer.Write(stateKey); writeErr != nil {
		return nil, fmt.Errorf("write commitment state key: %w", writeErr)
	}
	if _, writeErr := writer.Write(anchor); writeErr != nil {
		return nil, fmt.Errorf("write commitment state anchor: %w", writeErr)
	}

	if compressErr := comp.Compress(); compressErr != nil {
		return nil, fmt.Errorf("compress %s: %w", newKVPath, compressErr)
	}

	finalKVPath := strings.TrimSuffix(newKVPath, ".regen")
	staged, err := accessors.BuildKVAccessors(ctx, kv.CommitmentDomain, newKVPath, finalKVPath)
	if err != nil {
		return nil, fmt.Errorf("build v4 commitment accessors for %s (final=%s): %w", newKVPath, finalKVPath, err)
	}

	if logger != nil {
		logger.Info("[storage] mode-C commitment v4 emit",
			"path", newKVPath, "branches", branchCount, "restatedFromPeer", restatedCount)
	}
	return staged, nil
}

// shadowCursor streams the keys of the layer a stub sits on, in the sorted
// order both it and the stub's collector produce, so the two can be merged in
// one pass.
type shadowCursor struct {
	decomp   *seg.Decompressor
	reader   *seg.Reader
	baseline func(key []byte) ([]byte, error)
	key      []byte
	value    []byte
	live     bool
	restated uint64
}

func openShadowCursor(shadow *CommitmentShadow) (*shadowCursor, error) {
	decomp, err := seg.NewDecompressor(shadow.KVPath)
	if err != nil {
		return nil, fmt.Errorf("open shadowed %s: %w", shadow.KVPath, err)
	}
	c := &shadowCursor{
		decomp:   decomp,
		reader:   seg.NewReader(decomp.MakeGetter(), shadow.Compression),
		baseline: shadow.Baseline,
	}
	if err := c.advance(); err != nil {
		decomp.Close()
		return nil, err
	}
	return c, nil
}

func (c *shadowCursor) Close() { c.decomp.Close() }

// advance moves to the next branch key, skipping the shadowed file's own
// anchor: restating it would plant that file's trie state over the emit's.
func (c *shadowCursor) advance() error {
	for c.reader.HasNext() {
		c.key, _ = c.reader.Next(c.key[:0])
		if !c.reader.HasNext() {
			return fmt.Errorf("shadowed %s: trailing key with no value", c.decomp.FileName())
		}
		c.value, _ = c.reader.Next(c.value[:0])
		if commitment.IsCommitmentStateKey(c.key) {
			continue
		}
		c.live = true
		return nil
	}
	c.live = false
	return nil
}

func (c *shadowCursor) restate(emit func(k, v []byte) error) error {
	v, err := c.baseline(c.key)
	if err != nil {
		return fmt.Errorf("baseline value for shadowed key %x: %w", c.key, err)
	}
	c.restated++
	return emit(c.key, v)
}

// restateBefore restates every shadowed key that sorts below limit — the keys
// the emit itself will never reach.
func (c *shadowCursor) restateBefore(limit []byte, emit func(k, v []byte) error) error {
	for c.live && bytes.Compare(c.key, limit) < 0 {
		if err := c.restate(emit); err != nil {
			return err
		}
		if err := c.advance(); err != nil {
			return err
		}
	}
	return nil
}

func (c *shadowCursor) restateRest(emit func(k, v []byte) error) error {
	for c.live {
		if err := c.restate(emit); err != nil {
			return err
		}
		if err := c.advance(); err != nil {
			return err
		}
	}
	return nil
}

// skip drops a shadowed key the emit states itself.
func (c *shadowCursor) skip(key []byte) error {
	if !c.live || !bytes.Equal(c.key, key) {
		return nil
	}
	return c.advance()
}
