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

package app

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/rawdb"
)

func requireNoDeleteAdvice(t *testing.T, dirs datadir.Dirs, err error) {
	t.Helper()
	require.NotRegexp(t, "(?i)remove|delet", strings.ReplaceAll(err.Error(), dirs.DataDir, ""))
}

func TestResetRequiresExplicitChainForPolygon(t *testing.T) {
	for _, flag := range []string{"", "mainnet"} {
		resetCase(t, "flag_"+flag, func(t *testing.T, dirs datadir.Dirs) {
			hash := common.HexToHash("0xb0b0")
			writeResetDB(t, dirs, func(tx kv.RwTx) error {
				if err := rawdb.WriteCanonicalHash(tx, hash, 0); err != nil {
					return err
				}
				return tx.Put(kv.ConfigTable, hash[:], []byte(`{"chainName":"bor-mainnet","chainId":137,"bor":{"period":{}}}`))
			})
			if flag != "" {
				requireResetByChain(t, dirs, flag, flag)
				return
			}
			err := runSnapshotsReset(t, dirs, flag)
			require.ErrorContains(t, err, "Polygon is not supported")
			requireNoDeleteAdvice(t, dirs, err)
			requireNoReset(t, dirs, true)
		})
	}
}

func TestResetGivesNoDeleteAdviceForChaindataFile(t *testing.T) {
	resetCase(t, "file", func(t *testing.T, dirs datadir.Dirs) {
		require.NoError(t, os.WriteFile(dirs.Chaindata, []byte("not a directory"), 0o600))
		err := runSnapshotsReset(t, dirs, "mainnet")
		require.ErrorContains(t, err, "not a directory")
		requireNoDeleteAdvice(t, dirs, err)
		requireResetFile(t, dirs.Chaindata, "not a directory")
		requireResetFile(t, filepath.Join(dirs.Snap, localHeaders), "local headers")
	})
}

func TestResetReportsUnreadableChaindataOnce(t *testing.T) {
	resetCase(t, "invalid_config", func(t *testing.T, dirs datadir.Dirs) {
		writeUnreadableResetDB(t, dirs, true)
		var logged bytes.Buffer
		defer log.Root().SetHandler(log.Root().GetHandler())
		log.Root().SetHandler(log.StreamHandler(&logged, log.LogfmtFormat()))
		err := newTestResetCommand().Run(t.Context(), []string{"reset", "--datadir", dirs.DataDir, "--chain", "mainnet", "--preverified", "local"})
		require.ErrorContains(t, err, "invalid chain config JSON")
		require.NotContains(t, logged.String(), "invalid chain config JSON")
	})
}

func TestResetAdvisesRemovalOfMalformedGenesis(t *testing.T) {
	resetCase(t, "saved_genesis", func(t *testing.T, dirs datadir.Dirs) {
		writeResetDB(t, dirs, func(tx kv.RwTx) error {
			return tx.Put(kv.ConfigTable, kv.GenesisKey, []byte("{"))
		})
		err := runSnapshotsReset(t, dirs, "mainnet")
		require.ErrorContains(t, err, "remove "+dirs.Chaindata)
		requireNoReset(t, dirs, true)
	})
}
