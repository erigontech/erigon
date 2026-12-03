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
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v3"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
)

func TestDomainStatRejectsLegacyRows(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	mdbx.New(dbcfg.ChainDB, log.New()).Path(dirs.Chaindata).WithTableCfg(mdbxtest.LegacyDomainVals).MustOpen().Close()

	cmd := &cli.Command{Flags: []cli.Flag{
		&cli.StringFlag{Name: "datadir", Value: dirs.DataDir},
		&cli.UintFlag{Name: "domain", Value: uint(kv.ReceiptDomain)},
	}, Action: domainStat}
	require.ErrorContains(t, cmd.Run(t.Context(), []string{"stat"}), "start Erigon once to upgrade it")
}
