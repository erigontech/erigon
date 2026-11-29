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
	"os"

	"github.com/urfave/cli/v3"

	"github.com/erigontech/erigon/cmd/utils"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/snapcfg"
)

var genesisLocationFlag = cli.StringFlag{
	Name:  "location",
	Usage: "Path to the preverified.toml to pin as canonical genesis v0. When omitted, the binary's embedded preverified set for --chain is used.",
}

// doSnapshotGenesis is the action body for `erigon snapshots genesis`.
// It pins canonical genesis v0 — a deliberate, segregated act, like
// `erigon init` for chain state — recording <snapDir>/canonical.v0.toml
// so the node anchors its canonical view on a fixed v0 that no runtime
// flag can change (docs/plans/20260520-chaintoml-ucan-flow-spec.md).
// resolveGenesisItems picks the set to pin as canonical genesis v0.
//
// An explicit location wins and needs nothing else. Otherwise the chain's own
// preverified.toml is used — the static set a node bootstraps from before the
// quorum view takes over. The registry holding it is filled at runtime rather
// than compiled in, so it has to be loaded here; reading KnownCfg straight
// away finds it empty.
func resolveGenesisItems(ctx context.Context, dirs datadir.Dirs, chain, location, preverified string) (snapcfg.PreverifiedItems, string, error) {
	var (
		items snapcfg.PreverifiedItems
		src   string
	)
	if location != "" {
		data, err := os.ReadFile(location)
		if err != nil {
			return nil, "", fmt.Errorf("reading genesis source %q: %w", location, err)
		}
		if items, err = snapcfg.ParsePreverifiedItems(data); err != nil {
			return nil, "", fmt.Errorf("parsing genesis source %q: %w", location, err)
		}
		src = location
	} else {
		if err := snapcfg.LoadPreverified(ctx, preverified, &dirs, chain, ""); err != nil {
			return nil, "", err
		}
		cfg, ok := snapcfg.KnownCfg(chain)
		if !ok || cfg == nil {
			return nil, "", fmt.Errorf("no preverified set for chain %q; pass --location", chain)
		}
		items = cfg.Preverified.Items
		src = preverified + " preverified for " + chain
	}
	if len(items) == 0 {
		return nil, "", fmt.Errorf("genesis source %s is empty", src)
	}
	return items, src, nil
}

// doSnapshotGenesis is the action body for `erigon snapshots genesis`.
// It pins canonical genesis v0 — a deliberate, segregated act, like
// `erigon init` for chain state — recording <snapDir>/canonical.v0.toml
// so the node anchors its canonical view on a fixed v0 that no runtime
// flag can change (docs/plans/20260520-chaintoml-ucan-flow-spec.md).
func doSnapshotGenesis(ctx context.Context, cliCtx *cli.Command) error {
	dirs := datadir.New(cliCtx.String(utils.DataDirFlag.Name))

	items, src, err := resolveGenesisItems(ctx, dirs,
		cliCtx.String(utils.ChainFlag.Name),
		cliCtx.String(genesisLocationFlag.Name),
		cliCtx.String(PreverifiedFlag.Name),
	)
	if err != nil {
		return err
	}

	if err := snapcfg.WritePinnedGenesis(dirs.Snap, items); err != nil {
		return err
	}
	fmt.Fprintf(os.Stdout, "pinned canonical genesis v0 (%d entries from %s) to %s\n",
		len(items), src, dirs.Snap)
	return nil
}
