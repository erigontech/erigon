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
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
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
		return ac.IntegrityAccessorSalt(ctx, failFast)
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
	require.Error(t, check(true))
}
