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

package integrity_test

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/integrity"
	"github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/statecfg"
)

func TestCheckKviMappedFiles(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	for _, tc := range []struct {
		name string
		part int
		want string
	}{
		{"grow", 0, "changed since open"},
		{"late", 0, "changed since open"},
		{"data", 0, "reading "},
		{"index", 1, "looking up key"},
	} {
		for _, standalone := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/standalone=%t", tc.name, standalone), func(t *testing.T) {
				_, db, files := buildCacheCheckDB(t, false, 70)
				require.GreaterOrEqual(t, len(files), 4)
				agg := db.(state.HasAgg).Agg().(*state.Aggregator)
				if standalone {
					agg.CloseFilesNoReopen()
				}
				path := files[tc.part]
				info, err := os.Stat(path)
				require.NoError(t, err)
				var size int64
				if tc.name == "grow" || tc.name == "late" {
					size = info.Size() + 1
				}

				var changed, completed bool
				var changeErr error
				logger := log.New()
				logger.SetHandler(log.SyncHandler(log.FilterHandler(func(r *log.Record) bool {
					if r.Lvl == log.LvlInfo && r.Msg == "[integrity] CommitmentKvi" {
						final := slices.Contains(r.Ctx, any("dur"))
						if final && slices.Contains(r.Ctx, any(filepath.Base(files[2]))) {
							completed = true
						}
						if !changed && final == (tc.name == "late") && slices.Contains(r.Ctx, any(filepath.Base(files[0]))) {
							changed = true
							changeErr = os.Truncate(path, size)
						}
					}
					return false
				}, log.StreamHandler(io.Discard, log.LogfmtFormat()))))
				sc := integrity.SamplerCfg{SampleRatio: 1}
				if standalone {
					_, err = integrity.CheckKvi(t.Context(), files[1], files[0], statecfg.Schema.CommitmentDomain.Compression, sc, true, logger)
				} else {
					err = integrity.CheckCommitmentKvi(t.Context(), sc, db, nil, false, logger)
					agg.CloseFilesNoReopen()
					require.True(t, completed)
				}
				require.True(t, changed)
				require.NoError(t, changeErr)
				require.ErrorIs(t, err, integrity.ErrIntegrity)
				require.ErrorContains(t, err, filepath.Base(path))
				require.ErrorContains(t, err, tc.want)
			})
		}
	}
}
