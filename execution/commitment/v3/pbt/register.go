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

package pbt

import (
	"context"
	"errors"
	"io"

	"github.com/erigontech/erigon/execution/commitment"
)

type CommitmentTrie struct {
	*Trie
	workers int
	stats   commitment.PBinCodeStats
}

func NewCommitmentTrie(tmpdir string, cfg commitment.TrieConfig) (commitment.Trie, *commitment.Updates) {
	return &CommitmentTrie{Trie: NewTrie(nil), workers: cfg.PBinWorkersOrDefault()}, commitment.NewUpdates(commitment.ModeDirect, tmpdir, commitment.KeyToHexNibbleHash)
}

func (t *CommitmentTrie) RootHash() ([]byte, error) {
	hash, err := t.Trie.RootHash()
	if err != nil {
		return nil, err
	}
	return hash[:], nil
}

func (t *CommitmentTrie) SetTraceWriter(io.Writer) {}

func (t *CommitmentTrie) Variant() commitment.TrieVariant { return commitment.VariantBinPatriciaTrie }

func (t *CommitmentTrie) Process(context.Context, *commitment.Updates, string, func(*commitment.CommitProgress), commitment.WarmupConfig) ([]byte, error) {
	return nil, errors.New("pbin: binary rows require a PBinFeed")
}

func (t *CommitmentTrie) ProcessPBinFeed(ctx context.Context, feed *commitment.PBinFeed, onProgress func(*commitment.CommitProgress)) ([]byte, error) {
	ops, err := TranslateFeed(feed)
	if err != nil {
		return nil, err
	}
	t.stats = feedCodeStats(feed)
	return t.ProcessPBinOps(ctx, ops, onProgress)
}

func (t *CommitmentTrie) ProcessPBinOps(ctx context.Context, ops []Op, onProgress func(*commitment.CommitProgress)) ([]byte, error) {
	hash, err := t.Trie.ProcessParallelContext(ctx, ops, t.workers)
	if err != nil {
		return nil, err
	}
	if onProgress != nil {
		onProgress(&commitment.CommitProgress{KeyIndex: uint64(len(ops)), UpdateCount: uint64(len(ops))})
	}
	return hash[:], nil
}

func (t *CommitmentTrie) CodeStats() commitment.PBinCodeStats { return t.stats }
