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

package state_test

import (
	"context"
	"encoding/binary"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/db/state/statecfg"
)

func TestIntegrityAccessorSalt(t *testing.T) {
	saved := statecfg.Schema.RCacheDomain
	statecfg.EnableHistoricalRCache()
	t.Cleanup(func() { statecfg.Schema.RCacheDomain = saved })

	cfg := &testAggConfig{stepSize: 10}
	txCount := int(cfg.stepSize) * 32
	db, agg := testDbAggregatorWithNoFiles(t, txCount, cfg)
	ctx := t.Context()

	rwTx, err := db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer rwTx.Rollback()
	domains, err := execctx.NewSharedDomains(ctx, rwTx, log.New(), execctx.WithParaTrieDB(db))
	require.NoError(t, err)
	defer domains.Close()
	for txNum := range uint64(txCount) {
		require.NoError(t, domains.DomainPut(kv.RCacheDomain, rwTx, binary.BigEndian.AppendUint64(nil, txNum), []byte("receipt"), txNum, nil))
	}
	require.NoError(t, domains.Flush(ctx, rwTx))
	require.NoError(t, rwTx.Commit())
	require.NoError(t, agg.BuildFiles(db, uint64(txCount), collateAll))

	check := func(failFast bool) error {
		ac := agg.BeginFilesRo()
		defer ac.Close()
		return ac.IntegrityAccessorSalt(ctx, failFast, 0)
	}
	require.NoError(t, check(false))

	saltPath := filepath.Join(agg.Dirs().Snap, "salt-state.txt")
	salt, err := os.ReadFile(saltPath)
	require.NoError(t, err)
	require.Len(t, salt, 4)
	salt[0] ^= 0xff
	require.NoError(t, os.WriteFile(saltPath, salt, 0o644))
	require.NoError(t, agg.OpenFolder(db))

	err = check(false)
	require.Error(t, err)
	for _, accessor := range []string{"-rcache.0-16.kvi", "-accounts.0-16.efi", "-logaddrs.0-16.efi", "-accounts.0-16.kvei"} {
		require.Contains(t, err.Error(), accessor)
	}
	require.Greater(t, strings.Count(err.Error(), "\n"), 1)

	err = check(true)
	require.Error(t, err)
	require.NotContains(t, err.Error(), "\n")

	ac := agg.BeginFilesRo()
	defer ac.Close()
	require.NoError(t, ac.IntegrityAccessorSalt(ctx, false, 32))
	err = ac.IntegrityAccessorSalt(ctx, false, 16)
	require.ErrorContains(t, err, "-accounts.16-24.kvei")
	require.NotContains(t, err.Error(), ".0-16.")

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	err = ac.IntegrityAccessorSalt(canceled, false, 0)
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorContains(t, err, "-accounts.0-16.kvei")
}

func TestIntegrityAccessorSaltReportsATruncatedKv(t *testing.T) {
	db, agg := testDbAggregatorWithFiles(t, &testAggConfig{stepSize: 10})

	matches, err := filepath.Glob(filepath.Join(agg.Dirs().SnapDomain, "*-accounts.0-16.kv"))
	require.NoError(t, err)
	require.Len(t, matches, 1)
	kvPath := matches[0]
	d, err := seg.NewDecompressor(kvPath)
	require.NoError(t, err)
	dataLen := int64(d.MakeGetter().DataLen())
	cut := d.Size() - dataLen + dataLen/16 + 3
	d.Close()
	agg.Close()
	require.NoError(t, os.Truncate(kvPath, cut))
	agg = state.NewTest(agg.Dirs()).StepSize(10).Logger(log.New()).MustOpen(t.Context())
	t.Cleanup(agg.Close)
	require.NoError(t, agg.OpenFolder(db))

	ac := agg.BeginFilesRo()
	defer ac.Close()
	err = ac.IntegrityAccessorSalt(t.Context(), false, 0)
	require.ErrorContains(t, err, filepath.Base(kvPath))
}

func TestIntegrityAccessorSaltWithoutSalt(t *testing.T) {
	agg, err := state.New(datadir.New(t.TempDir())).StepSize(10).Logger(log.New()).Open(t.Context())
	require.NoError(t, err)
	defer agg.Close()
	ac := agg.BeginFilesRo()
	defer ac.Close()
	require.ErrorContains(t, ac.IntegrityAccessorSalt(t.Context(), false, 0), "salt-state.txt")
}
