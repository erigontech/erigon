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

package commands

import (
	"fmt"
	"os"
	"time"

	"github.com/spf13/cobra"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/node/components/snapshotauth"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
	"github.com/erigontech/erigon/node/debug"
)

var (
	mintRootChain       string
	mintRootGenesisHash string
	mintRootSeedFile    string
	mintRootOutFile     string
)

func init() {
	mintSnapshotRootCmd.Flags().StringVar(&mintRootChain, "chain", "", "the chain this root vouches for")
	mintSnapshotRootCmd.Flags().StringVar(&mintRootGenesisHash, "genesis-hash", "", "that chain's genesis hash, which is what anchors the root")
	mintSnapshotRootCmd.Flags().StringVar(&mintRootSeedFile, "seed", "", "where the root's authority seed is kept; created when absent")
	mintSnapshotRootCmd.Flags().StringVar(&mintRootOutFile, "out", "", "write the root's log here")
	must(mintSnapshotRootCmd.MarkFlagRequired("chain"))
	must(mintSnapshotRootCmd.MarkFlagRequired("genesis-hash"))
	must(mintSnapshotRootCmd.MarkFlagRequired("seed"))
	must(mintSnapshotRootCmd.MarkFlagRequired("out"))
	rootCmd.AddCommand(mintSnapshotRootCmd)
}

var mintSnapshotRootCmd = &cobra.Command{
	Use:   "mint_snapshot_root",
	Short: "Create a snapshot trust root for a chain",
	Long: `Writes a root identity's log and the seed its authority keys come
from. The seed is the whole secret: whoever holds it speaks for this
root, and losing it means the root can never rotate or grant again.

Keep the seed off the nodes. A root is meant to stay cold — consumers
learn its log from whoever carries one, held to the anchor this command
prints, so the root itself never has to be online.

Prints the anchor consumers pin with --snapshot.trust-roots on stdout.
Grant a node authority under it with 'integration
grant_snapshot_authority'.`,
	Run: func(cmd *cobra.Command, args []string) {
		logger := debug.SetupCobra(cmd, "integration")

		if _, err := os.Stat(mintRootOutFile); err == nil {
			logger.Error("refusing to mint over an existing root log; a second root is a second identity",
				"path", mintRootOutFile)
			os.Exit(1)
		}
		seed, err := snapshotauth.AuthoritySeedStore{Path: mintRootSeedFile}.LoadOrCreate()
		if err != nil {
			logger.Error("load or create seed", "path", mintRootSeedFile, "err", err)
			os.Exit(1)
		}

		rootLog, err := snapshotauth.MintRoot(cmd.Context(), seed, mintRootChain,
			common.HexToHash(mintRootGenesisHash), time.Now())
		if err != nil {
			logger.Error("mint root", "chain", mintRootChain, "err", err)
			os.Exit(1)
		}
		raw, err := scid.MarshalLog(rootLog)
		if err != nil {
			logger.Error("render root log", "err", err)
			os.Exit(1)
		}
		if err := os.WriteFile(mintRootOutFile, raw, 0o600); err != nil {
			logger.Error("write root log", "path", mintRootOutFile, "err", err)
			os.Exit(1)
		}

		anchor, err := snapshotauth.AnchorSpelling(rootLog)
		if err != nil {
			logger.Error("derive anchor", "err", err)
			os.Exit(1)
		}
		logger.Info("[mint_snapshot_root] wrote root log", "path", mintRootOutFile, "seed", mintRootSeedFile)
		fmt.Println(anchor)
	},
}
