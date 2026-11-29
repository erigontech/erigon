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

// Package extract feeds the blocks of a datadir to maps.
package extract

import (
	"context"
	"io"

	"github.com/erigontech/erigon/db/snapshotsync/snapread"
	"github.com/erigontech/erigon/otto/bundle"
	"github.com/erigontech/erigon/otto/mapreduce"
)

const blocksPerBatch = 1024

// MapRange runs m over the blocks rng of r and returns the path of its partial in dir.
func MapRange(ctx context.Context, r *snapread.Reader, m mapreduce.Runner, rng mapreduce.Range, dir string) (string, error) {
	return mapreduce.Map(ctx, m, rng, func(w io.Writer) error {
		return Stream(ctx, r, snapread.BlockNum(rng.From), snapread.BlockNum(rng.To), w)
	}, dir)
}

// Stream writes the blocks [from, to) of r with their receipts as a bundle stream.
func Stream(ctx context.Context, r *snapread.Reader, from, to snapread.BlockNum, w io.Writer) error {
	bw := bundle.NewWriter(w, blocksPerBatch)
	for b, err := range r.Bundles(ctx, from, to) {
		if err != nil {
			return err
		}
		if err := bw.Write(b.Block, b.Receipts); err != nil {
			return err
		}
	}
	return bw.Close()
}
