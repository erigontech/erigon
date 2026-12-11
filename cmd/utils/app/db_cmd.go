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
	"context"
	"fmt"

	"github.com/c2h5oh/datasize"
	"github.com/urfave/cli/v3"

	"github.com/erigontech/erigon/cmd/utils"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv/backup"
	"github.com/erigontech/erigon/node/debug"
)

// compactPageSizeFlag is not utils.DbPageSizeFlag: a config file sets that one, and it must not convert chaindata.
var compactPageSizeFlag = cli.StringFlag{
	Name:  utils.DbPageSizeFlag.Name,
	Usage: "Rewrite chaindata with this page size: a power of 2 from 4kb to 64kb. Without the flag chaindata keeps its page size",
}

// parseCompactPageSize returns 0 for an empty s.
func parseCompactPageSize(s string) (datasize.ByteSize, error) {
	if s == "" {
		return 0, nil
	}
	size, err := datasize.ParseString(s)
	if err != nil || size < 4*datasize.KB || size > 64*datasize.KB || size&(size-1) != 0 {
		return 0, fmt.Errorf("invalid --%s: %q, must be a power of 2 from 4kb to 64kb", compactPageSizeFlag.Name, s)
	}
	return size, nil
}

var dbCommand = cli.Command{
	Name:  "db",
	Usage: "Managing the mdbx databases of a datadir",
	Commands: []*cli.Command{
		{
			Name:  "compact",
			Usage: "Rewrite every mdbx db of --datadir without its free pages. With --db.pagesize, chaindata is rewritten with that page size. Erigon must be stopped. WARNING: may take hours and needs free disk space for the biggest db",
			Before: func(ctx context.Context, cliCtx *cli.Command) (context.Context, error) {
				_, err := debug.SetupSimple(ctx, cliCtx, true /* rootLogger */)
				return ctx, err
			},
			Action: func(ctx context.Context, cliCtx *cli.Command) error {
				dirs := datadir.Open(cliCtx.String(utils.DataDirFlag.Name))
				pageSize, err := parseCompactPageSize(cliCtx.String(compactPageSizeFlag.Name))
				if err != nil {
					return err
				}
				return backup.CompactDatadir(ctx, dirs, pageSize, log.Root())
			},
			Flags: joinFlags([]cli.Flag{&utils.DataDirFlag, &compactPageSizeFlag}),
		},
	},
}
